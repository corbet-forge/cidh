//! `cidh-events follow KIND NAMESPACE CRONJOB [ENV [VALUE]]`: one container of the Deployment (for example
//! `eventjobs`). It waits for the keys of KIND in the ConfigMap named by `CIDH_EVENTS_CONFIGMAP` in
//! `CIDH_EVENTS_NAMESPACE` (for example forge-bridge/eventjobs; written by `record`), takes them (removes exactly
//! those keys), then starts ONE Job from the CronJob template NAMESPACE/CRONJOB and waits for its end (`run`).
//! ENV: VALUE when given (store: STORE_PREFIXES=packages, storel: STORE_PREFIXES=lfs); else the repositories of the taken `KIND.*` keys,
//! space-separated, each checked again: the Job acts ONLY on those.
//! Coalescing: every event recorded before the keys are taken is covered by the Job started after it; an event
//! during the run sets a key again and makes exactly one more run.
//! Waiting is a watch on the API (one stream on that one object, renewed when the server ends it), never a poll.
//! A failed Job is logged and the loop goes on.

use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::kube::{Kube, lines};
use crate::names::valid_repo;
use crate::run::plain;
use crate::settings::Settings;

pub const USAGE: &str = "usage: cidh-events follow KIND NAMESPACE CRONJOB [ENV [VALUE]]";
const MINUTE: Duration = Duration::from_secs(60);

/// How one Job run is started: a program called with `NAMESPACE CRONJOB [ENV VALUE]`.
pub enum Runner {
    /// This executable's `run` subcommand.
    SelfRun,
    /// Another program (`CIDH_EVENTS_JOB_RUN`; the proof against the old shell test uses it).
    Program(String),
}

impl Runner {
    pub fn from_env() -> Runner {
        match std::env::var("CIDH_EVENTS_JOB_RUN") {
            Ok(p) if !p.is_empty() => Runner::Program(p),
            _ => Runner::SelfRun,
        }
    }

    fn run(&self, args: &[&str]) -> i32 {
        let mut cmd = match self {
            Runner::SelfRun => match std::env::current_exe() {
                Ok(exe) => {
                    let mut c = Command::new(exe);
                    c.arg("run");
                    c
                }
                Err(e) => {
                    eprintln!("{e}");
                    return 1;
                }
            },
            Runner::Program(p) => Command::new(p),
        };
        match cmd.args(args).status() {
            Ok(s) => s.code().unwrap_or(1),
            Err(e) => {
                eprintln!("{e}");
                127
            }
        }
    }
}

/// An entry of the ConfigMap: key and value.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub key: String,
    pub value: String,
}

/// The keys of `kind` in a ConfigMap object: KIND itself or KIND.<anything>, in the object's order.
pub fn mine(obj: &Value, kind: &str) -> Vec<Entry> {
    let prefix = format!("{kind}.");
    obj.get("data")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(k, _)| k.as_str() == kind || k.starts_with(&prefix))
        .map(|(k, v)| Entry {
            key: k.clone(),
            value: plain(v),
        })
        .collect()
}

/// The repositories of the taken entries: values of the keys other than KIND, sorted in the C locale, unique, split
/// on blanks like the shell did; each checked again. The refused words are returned for the log.
pub fn repositories(taken: &[Entry], kind: &str) -> (String, usize) {
    let text: String = taken
        .iter()
        .filter(|e| e.key != kind)
        .map(|e| format!("{}\n", e.value))
        .collect();
    let mut rows: Vec<&str> = text.split('\n').collect();
    rows.sort_unstable();
    rows.dedup();
    let mut value = String::new();
    let mut refused = 0;
    for word in rows
        .iter()
        .flat_map(|r| r.split([' ', '\t']))
        .filter(|w| !w.is_empty())
    {
        if valid_repo(word) {
            if !value.is_empty() {
                value.push(' ');
            }
            value.push_str(word);
        } else {
            refused += 1;
        }
    }
    (value, refused)
}

pub struct Follow<'a> {
    pub kube: &'a Kube,
    pub settings: &'a Settings,
    pub runner: Runner,
    /// A watch that ends sooner than this with no event at all is a failure (the kubelet's back-off restarts us).
    pub guard: Duration,
}

impl Follow<'_> {
    /// The loop. It returns only with the exit code of a failure (the old script never ended otherwise).
    pub fn follow(&self, kind: &str, ns: &str, cj: &str, envname: &str, fixed: &str) -> i32 {
        println!(
            "eventjobs: {kind} -> {ns}/{cj}, following {}/{}",
            self.settings.namespace, self.settings.configmap
        );
        loop {
            match self.step(kind, ns, cj, envname, fixed) {
                Ok(None) => {}
                Ok(Some(code)) => return code,
                Err(e) => {
                    eprintln!("{e}");
                    return 1;
                }
            }
        }
    }

    /// One turn of the loop: `Some(code)` ends the program.
    fn step(
        &self,
        kind: &str,
        ns: &str,
        cj: &str,
        envname: &str,
        fixed: &str,
    ) -> Result<Option<i32>, String> {
        let kube = self.kube;
        let cm = format!("/api/v1/namespaces/{}/configmaps", self.settings.namespace);
        let obj = kube.get_json(&format!("{cm}/{}", self.settings.configmap), Some(MINUTE))?;
        let taken = mine(&obj, kind);
        if taken.is_empty() {
            let rv = obj
                .pointer("/metadata/resourceVersion")
                .map(plain)
                .unwrap_or_else(|| "null".into());
            let path = format!(
                "{cm}?watch=1&fieldSelector=metadata.name%3D{}&resourceVersion={rv}&timeoutSeconds=1800",
                self.settings.configmap
            );
            let started = Instant::now();
            let mut count = 0u64;
            match kube.watch(&path) {
                Ok(stream) => {
                    for line in lines(stream) {
                        count += 1;
                        if let Ok(event) = serde_json::from_str::<Value>(&line) {
                            let is_error =
                                event.get("type") == Some(&Value::String("ERROR".into()));
                            let hit =
                                !mine(event.get("object").unwrap_or(&Value::Null), kind).is_empty();
                            if is_error || hit {
                                break;
                            }
                        }
                    }
                }
                Err(e) => eprintln!("{e}"),
            }
            // A watch that ends at once with nothing (refused, API gone) must not become a tight loop.
            if count == 0 && started.elapsed() < self.guard {
                eprintln!("eventjobs: {kind}: the watch ended at once without an event");
                return Ok(Some(1));
            }
            return Ok(None);
        }

        // Take exactly these keys (one JSON patch: removing a key that is gone fails, so two takers can never both run it).
        let ops: Vec<Value> = taken
            .iter()
            .map(|e| json!({"op": "remove", "path": format!("/data/{}", e.key)}))
            .collect();
        kube.send_json(
            "PATCH",
            &format!("{cm}/{}", self.settings.configmap),
            "application/json-patch+json",
            &Value::Array(ops).to_string(),
            Some(MINUTE),
        )?;

        let mut value = fixed.to_string();
        if value.is_empty() && !envname.is_empty() {
            let (v, refused) = repositories(&taken, kind);
            for _ in 0..refused {
                println!("eventjobs: {kind}: refused repository name");
            }
            if v.is_empty() {
                println!("eventjobs: {kind}: no valid repository in the taken keys");
                return Ok(None);
            }
            value = v;
        }
        let keys: Vec<&str> = taken.iter().map(|e| e.key.as_str()).collect();
        println!("eventjobs: {kind}: took {}", keys.join(" "));
        let code = if envname.is_empty() {
            self.runner.run(&[ns, cj])
        } else {
            self.runner.run(&[ns, cj, envname, &value])
        };
        println!("eventjobs: {kind}: run ended rc={code}");
        Ok(None)
    }
}
