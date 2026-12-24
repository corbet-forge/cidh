//! Ported from workloads `ci/tests/eventjobs.test.sh`: the record writes one key per kind (one per repository,
//! coalesced), refuses bad input; the follower takes exactly the keys of its kind, hands the job runner the fixed
//! arguments (the checked repositories), and fails instead of spinning when the watch is refused.

mod support;

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

const BIN: &str = env!("CARGO_BIN_EXE_cidh-events");
const P: &str = "/api/v1/namespaces/forge-bridge/configmaps";

type Data = Arc<Mutex<Map<String, Value>>>;

fn h(s: &str) -> String {
    let d = Sha256::digest(s.as_bytes());
    d.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

fn sa_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cidh-events-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("token"), "tok\n").unwrap();
    std::fs::write(dir.join("ca.crt"), "").unwrap();
    dir
}

/// The fake ConfigMap API of the old test: GET, a refused watch (403), merge patch, JSON patch (remove only).
fn fake(initial: Value) -> (support::Fake, Data) {
    let data: Data = Arc::new(Mutex::new(initial.as_object().unwrap().clone()));
    let d = data.clone();
    let f = support::start(move |r| {
        let mut data = d.lock().unwrap();
        if r.method == "GET" && r.path == format!("{P}/eventjobs") {
            return (
                200,
                json!({"metadata": {"name": "eventjobs", "resourceVersion": "5"}, "data": *data})
                    .to_string(),
            );
        }
        if r.method == "GET"
            && r.path.starts_with(&format!(
                "{P}?watch=1&fieldSelector=metadata.name%3Deventjobs&resourceVersion=5"
            ))
        {
            return (403, "{}".into());
        }
        if r.method == "PATCH" {
            if r.path != format!("{P}/eventjobs") || r.header("Authorization") != Some("Bearer tok")
            {
                return (404, "{}".into());
            }
            let body: Value = serde_json::from_str(&r.body).unwrap();
            match r.header("Content-Type") {
                Some("application/merge-patch+json")
                    if body
                        .as_object()
                        .is_some_and(|o| o.len() == 1 && o.contains_key("data")) =>
                {
                    for (k, v) in body["data"].as_object().unwrap() {
                        data.insert(k.clone(), v.clone());
                    }
                    return (200, "{}".into());
                }
                Some("application/json-patch+json") => {
                    let mut keys = Vec::new();
                    for op in body.as_array().unwrap() {
                        let k = op["path"]
                            .as_str()
                            .unwrap()
                            .strip_prefix("/data/")
                            .unwrap()
                            .to_string();
                        if op["op"] != "remove" || !data.contains_key(&k) {
                            return (422, "{}".into());
                        }
                        keys.push(k);
                    }
                    for k in keys {
                        data.shift_remove(&k);
                    }
                    return (200, "{}".into());
                }
                _ => return (415, "{}".into()),
            }
        }
        (404, "{}".into())
    });
    (f, data)
}

fn settings(cmd: &mut Command) -> &mut Command {
    cmd.env("CIDH_EVENTS_NAMESPACE", "forge-bridge")
        .env("CIDH_EVENTS_CONFIGMAP", "eventjobs")
        .env("CIDH_EVENTS_TEMPLATE_LABEL", "example.org/template")
        // the forge question of `record rebasered`: no token to read, so it records
        .env("EVENT_FORGE_API", "http://forge.invalid/api/v1")
        .env("EVENT_FORGE_TOKEN", "/nonexistent/token")
        .env("EVENT_FORGE_CA", "/nonexistent/ca.crt")
}

fn record(f: &support::Fake, sa: &PathBuf, args: &[&str]) -> Output {
    settings(
        Command::new(BIN)
            .arg("record")
            .args(args)
            .env("EVENT_API", &f.url)
            .env("EVENT_SA_DIR", sa),
    )
    .output()
    .unwrap()
}

fn keys(data: &Data) -> Vec<String> {
    let mut k: Vec<String> = data.lock().unwrap().keys().cloned().collect();
    k.sort();
    k
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

#[test]
fn record_writes_one_key_per_kind_and_refuses_bad_input() {
    let sa = sa_dir("record");
    let (f, data) = fake(json!({}));
    for a in [
        "rebasered o/r",
        "rebasered o/r",
        "rebasered o2/r.2",
        "replicate o/r",
        "replicate o/r",
        "replicate o3/r3",
        "ciswitch o/r",
        "ciswitch o/r",
        "ciswitch o4/r4",
        "store",
    ] {
        let args: Vec<&str> = a.split(' ').collect();
        let out = record(&f, &sa, &args);
        assert!(
            out.status.success(),
            "record {a}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let (a, b) = (
        format!("rebasered.{}", h("o/r")),
        format!("rebasered.{}", h("o2/r.2")),
    );
    let (c, d) = (
        format!("replicate.{}", h("o/r")),
        format!("replicate.{}", h("o3/r3")),
    );
    let (e, g) = (
        format!("ciswitch.{}", h("o/r")),
        format!("ciswitch.{}", h("o4/r4")),
    );
    assert_eq!(
        keys(&data),
        sorted(vec![
            a.clone(),
            b.clone(),
            c.clone(),
            d.clone(),
            e.clone(),
            g.clone(),
            "store".into()
        ])
    );
    let m = data.lock().unwrap();
    for (k, v) in [
        (&a, "o/r"),
        (&b, "o2/r.2"),
        (&c, "o/r"),
        (&d, "o3/r3"),
        (&e, "o/r"),
        (&g, "o4/r4"),
    ] {
        assert_eq!(m[k], v);
    }
    drop(m);
    for bad in [
        "rebasered ../x",
        "rebasered o/r/x",
        "rebasered o",
        "replicate",
        "replicate ../x",
        "replicate o/r/x",
        "ciswitch",
        "ciswitch ../x",
        "ciswitch o/r/x",
        "store o/r",
        "other",
        "",
    ] {
        let args: Vec<&str> = bad.split(' ').filter(|s| !s.is_empty()).collect();
        let out = record(&f, &sa, &args);
        assert_eq!(out.status.code(), Some(2), "record '{bad}'");
    }
}

#[test]
fn record_prints_the_key_and_the_repository() {
    let sa = sa_dir("line");
    let (f, _) = fake(json!({}));
    let out = record(&f, &sa, &["rebasered", "o/r"]);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        format!("event-record: rebasered.{} (o/r)\n", h("o/r"))
    );
    let out = record(&f, &sa, &["store"]);
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "event-record: store\n"
    );
    let out = record(&f, &sa, &["rebasered", "../x"]);
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "event-record: refused repository name\n"
    );
    // The merge patch the old script sent, byte for byte.
    let log = f.log.lock().unwrap();
    assert_eq!(
        log[0],
        format!(
            "PATCH {P}/eventjobs {{\"data\":{{\"rebasered.{}\":\"o/r\"}}}}",
            h("o/r")
        )
    );
}

struct Run {
    out: String,
    code: i32,
    runs: String,
}

fn follow(f: &support::Fake, sa: &PathBuf, tag: &str, args: &[&str]) -> Run {
    // The job runner of the old test: a script that appends its arguments to a file.
    let dir = sa.join(tag);
    std::fs::create_dir_all(&dir).unwrap();
    let runs = dir.join("runs");
    std::fs::write(&runs, "").unwrap();
    let script = dir.join("job-run.sh");
    std::fs::write(
        &script,
        format!("#!/bin/sh\necho \"$*\" >> \"{}\"\n", runs.display()),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let out = settings(
        Command::new(BIN)
            .arg("follow")
            .args(args)
            .env("EVENT_API", &f.url)
            .env("EVENT_SA_DIR", sa)
            .env("CIDH_EVENTS_JOB_RUN", &script),
    )
    .output()
    .unwrap();
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&out.stderr));
    Run {
        out: text,
        code: out.status.code().unwrap(),
        runs: std::fs::read_to_string(&runs).unwrap(),
    }
}

fn wanted(run: &Run, runs: &str) {
    assert_eq!(run.code, 1, "refused watch: {}", run.out);
    assert!(run.out.contains("the watch ended at once"), "{}", run.out);
    assert_eq!(run.runs.trim_end(), runs, "{}", run.out);
}

#[test]
fn follow_takes_exactly_the_keys_of_its_kind() {
    let sa = sa_dir("follow");
    let (f, data) = fake(json!({}));
    for a in [
        "rebasered o/r",
        "rebasered o/r",
        "rebasered o2/r.2",
        "replicate o/r",
        "replicate o/r",
        "replicate o3/r3",
        "ciswitch o/r",
        "ciswitch o/r",
        "ciswitch o4/r4",
        "store",
    ] {
        let args: Vec<&str> = a.split(' ').collect();
        assert!(record(&f, &sa, &args).status.success());
    }
    wanted(
        &follow(
            &f,
            &sa,
            "a",
            &[
                "rebasered",
                "forge-bridge",
                "renovate-rebase-red",
                "REBASE_ONLY",
            ],
        ),
        "forge-bridge renovate-rebase-red REBASE_ONLY o/r o2/r.2",
    );
    let (c, d) = (
        format!("replicate.{}", h("o/r")),
        format!("replicate.{}", h("o3/r3")),
    );
    let (e, g) = (
        format!("ciswitch.{}", h("o/r")),
        format!("ciswitch.{}", h("o4/r4")),
    );
    assert_eq!(
        keys(&data),
        sorted(vec![c, d, e, g, "store".into()]),
        "rebasered took the wrong keys"
    );
    wanted(
        &follow(
            &f,
            &sa,
            "b",
            &[
                "store",
                "forgejo",
                "cfrg-store",
                "STORE_PREFIXES",
                "packages",
            ],
        ),
        "forgejo cfrg-store STORE_PREFIXES packages",
    );
    wanted(
        &follow(
            &f,
            &sa,
            "c",
            &[
                "replicate",
                "forge-state",
                "ccid-forge-reconcile",
                "REPLICATE_ONLY",
            ],
        ),
        "forge-state ccid-forge-reconcile REPLICATE_ONLY o/r o3/r3",
    );
    wanted(
        &follow(
            &f,
            &sa,
            "d",
            &[
                "ciswitch",
                "forge-state",
                "forge-state-ci",
                "FORGE_STATE_ONLY",
            ],
        ),
        "forge-state forge-state-ci FORGE_STATE_ONLY o/r o4/r4",
    );
    assert!(data.lock().unwrap().is_empty(), "keys left");
    // nothing recorded: no run
    wanted(
        &follow(
            &f,
            &sa,
            "e",
            &[
                "replicate",
                "forge-state",
                "ccid-forge-reconcile",
                "REPLICATE_ONLY",
            ],
        ),
        "",
    );
}

#[test]
fn follow_refuses_values_written_by_someone_else() {
    let sa = sa_dir("invalid");
    let (f, data) = fake(
        json!({"rebasered.x": "not a repo", "rebasered.y": "o/../x/y", "rebasered.z": "../x"}),
    );
    let r = follow(
        &f,
        &sa,
        "a",
        &[
            "rebasered",
            "forge-bridge",
            "renovate-rebase-red",
            "REBASE_ONLY",
        ],
    );
    wanted(&r, "");
    assert!(r.out.contains("no valid repository"), "{}", r.out);
    assert!(data.lock().unwrap().is_empty(), "invalid keys left");

    let (f, data) = fake(json!({"replicate.a": "o/..", "replicate.b": "no slash"}));
    let r = follow(
        &f,
        &sa,
        "b",
        &[
            "replicate",
            "forge-state",
            "ccid-forge-reconcile",
            "REPLICATE_ONLY",
        ],
    );
    wanted(&r, "");
    assert!(r.out.contains("no valid repository"), "{}", r.out);
    assert!(
        data.lock().unwrap().is_empty(),
        "invalid replicate keys left"
    );
}

#[test]
fn follow_messages_and_usage() {
    let sa = sa_dir("msg");
    let (f, _) = fake(json!({"store": "t"}));
    let r = follow(
        &f,
        &sa,
        "a",
        &[
            "store",
            "forgejo",
            "cfrg-store",
            "STORE_PREFIXES",
            "packages",
        ],
    );
    assert!(r.out.starts_with("eventjobs: store -> forgejo/cfrg-store, following forge-bridge/eventjobs\neventjobs: store: took store\neventjobs: store: run ended rc=0\n"), "{}", r.out);
    assert_eq!(
        Command::new(BIN)
            .args(["follow", "store", "a"])
            .status()
            .unwrap()
            .code(),
        Some(2)
    );
    assert_eq!(
        Command::new(BIN)
            .args(["follow", "other", "a", "b"])
            .status()
            .unwrap()
            .code(),
        Some(2)
    );
    assert_eq!(
        Command::new(BIN).arg("nothing").status().unwrap().code(),
        Some(2)
    );
}

/// The production path: `follow` starts its own `run` as a child (no `CIDH_EVENTS_JOB_RUN`), which creates one Job
/// from the CronJob's template with the taken repositories and waits for it.
#[test]
fn follow_runs_its_own_run_child_when_no_other_runner_is_named() {
    let sa = sa_dir("selfrun");
    let key = format!("replicate.{}", h("o/r"));
    let data: Data = Arc::new(Mutex::new(
        json!({(key.clone()): "o/r"}).as_object().unwrap().clone(),
    ));
    let d = data.clone();
    let posts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let p = posts.clone();
    let job = |state: &str| {
        let cond = if state.is_empty() {
            json!([])
        } else {
            json!([{"type": state, "status": "True"}])
        };
        json!({"metadata": {"name": "tmpl-abc", "resourceVersion": "9"}, "status": {"conditions": cond}})
    };
    let f = support::start(move |r| {
        let path = r.path.as_str();
        if path.contains("/configmaps") {
            if r.method == "PATCH" {
                let body: Value = serde_json::from_str(&r.body).unwrap();
                let mut data = d.lock().unwrap();
                for op in body.as_array().unwrap() {
                    data.shift_remove(op["path"].as_str().unwrap().strip_prefix("/data/").unwrap());
                }
                return (200, "{}".into());
            }
            if path.contains("watch=1") {
                return (403, "{}".into());
            }
            let data = d.lock().unwrap();
            return (
                200,
                json!({"metadata": {"resourceVersion": "5"}, "data": *data}).to_string(),
            );
        }
        if r.method == "POST" {
            p.lock()
                .unwrap()
                .push(serde_json::from_str(&r.body).unwrap());
            return (200, json!({"metadata": {"name": "tmpl-abc"}}).to_string());
        }
        if path.ends_with("/cronjobs/tmpl") {
            return (
                200,
                json!({"spec": {"jobTemplate": {"spec": {"template": {"spec": {"containers": [{"name": "c"}]}}}}}})
                    .to_string(),
            );
        }
        if path.ends_with("/jobs") {
            return (200, json!({"items": []}).to_string());
        }
        if path.contains("watch=1") {
            return (
                200,
                format!(
                    "{}\n",
                    json!({"type": "MODIFIED", "object": job("Complete")})
                ),
            );
        }
        if path.ends_with("/jobs/tmpl-abc") {
            return (200, job("").to_string());
        }
        (404, "{}".into())
    });
    let out = settings(
        Command::new(BIN)
            .args(["follow", "replicate", "ns", "tmpl", "REPLICATE_ONLY"])
            .env("EVENT_API", &f.url)
            .env("EVENT_SA_DIR", &sa)
            .env("JOB_RUN_API", &f.url)
            .env("JOB_RUN_SA_DIR", &sa)
            .env_remove("CIDH_EVENTS_JOB_RUN")
            .env_remove("JOB_RUN_ALSO_WAIT"),
    )
    .output()
    .unwrap();
    let text =
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    // the follower ends with 1 on the refused watch once the run is over
    assert_eq!(out.status.code(), Some(1), "{text}");
    assert!(text.contains("job-run: ns/tmpl-abc Complete"), "{text}");
    let posts = posts.lock().unwrap();
    assert_eq!(posts.len(), 1, "{text}");
    assert_eq!(
        posts[0]["spec"]["template"]["spec"]["containers"][0]["env"],
        json!([{"name": "REPLICATE_ONLY", "value": "o/r"}])
    );
    assert!(data.lock().unwrap().is_empty(), "key left");
}

/// The Kubernetes client over HTTPS with the pod's CA (`ca.crt` of the service account): a local TLS 1.3 server with
/// a throwaway CA. The client takes a ConfigMap write and a read through it, and refuses a server of another CA.
#[test]
fn the_api_client_trusts_the_service_account_ca_and_only_that() {
    let tmp = std::env::temp_dir().join(format!("cidh-events-tls-{}", std::process::id()));
    let (ca, chain, key) = support::throwaway_ca(&tmp.join("a"));
    let (other_ca, _, _) = support::throwaway_ca(&tmp.join("b"));
    let (f, data) = {
        let data: Data = Arc::new(Mutex::new(Map::new()));
        let d = data.clone();
        let f = support::start_tls(
            move |r| {
                if r.method == "PATCH" && r.header("Authorization") == Some("Bearer tok") {
                    let body: Value = serde_json::from_str(&r.body).unwrap();
                    for (k, v) in body["data"].as_object().unwrap() {
                        d.lock().unwrap().insert(k.clone(), v.clone());
                    }
                    return (200, "{}".into());
                }
                (404, "{}".into())
            },
            &chain,
            &key,
        );
        (f, data)
    };
    let sa = sa_dir("tls");
    std::fs::copy(&ca, sa.join("ca.crt")).unwrap();
    let out = record(&f, &sa, &["replicate", "o/r"]);
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{text}");
    assert_eq!(
        keys(&data),
        vec![format!("replicate.{}", h("o/r"))],
        "{text}"
    );
    // a server whose certificate the pod's CA did not sign is refused: nothing is written
    let sa2 = sa_dir("tls-other");
    std::fs::copy(&other_ca, sa2.join("ca.crt")).unwrap();
    data.lock().unwrap().clear();
    let out = record(&f, &sa2, &["replicate", "o/r"]);
    assert!(!out.status.success());
    assert!(data.lock().unwrap().is_empty());
}

#[test]
fn record_without_a_namespace_refuses_before_any_request() {
    let sa = sa_dir("no-namespace");
    let (f, _) = fake(json!({}));
    let out = Command::new(BIN)
        .args(["record", "store"])
        .env("EVENT_API", &f.url)
        .env("EVENT_SA_DIR", &sa)
        .env_remove("CIDH_EVENTS_NAMESPACE")
        .env("CIDH_EVENTS_CONFIGMAP", "eventjobs")
        .env("CIDH_EVENTS_TEMPLATE_LABEL", "example.org/template")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "CIDH_EVENTS_NAMESPACE: names the namespace holding the event ConfigMap; there is no default\n"
    );
    assert!(f.log.lock().unwrap().is_empty());
}

#[test]
fn record_without_a_configmap_refuses_before_any_request() {
    let sa = sa_dir("no-configmap");
    let (f, _) = fake(json!({}));
    let out = Command::new(BIN)
        .args(["record", "store"])
        .env("EVENT_API", &f.url)
        .env("EVENT_SA_DIR", &sa)
        .env("CIDH_EVENTS_NAMESPACE", "forge-bridge")
        .env_remove("CIDH_EVENTS_CONFIGMAP")
        .env("CIDH_EVENTS_TEMPLATE_LABEL", "example.org/template")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "CIDH_EVENTS_CONFIGMAP: names the event ConfigMap; there is no default\n"
    );
    assert!(f.log.lock().unwrap().is_empty());
}

#[test]
fn record_without_a_template_label_refuses_before_any_request() {
    let sa = sa_dir("no-label");
    let (f, _) = fake(json!({}));
    let out = Command::new(BIN)
        .args(["record", "store"])
        .env("EVENT_API", &f.url)
        .env("EVENT_SA_DIR", &sa)
        .env("CIDH_EVENTS_NAMESPACE", "forge-bridge")
        .env("CIDH_EVENTS_CONFIGMAP", "eventjobs")
        .env_remove("CIDH_EVENTS_TEMPLATE_LABEL")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "CIDH_EVENTS_TEMPLATE_LABEL: names the label key that marks a Job's CronJob template; there is no default\n"
    );
    assert!(f.log.lock().unwrap().is_empty());
}

#[test]
fn record_key_and_value_storel_and_store() {
    use cidh_events::record::{USAGE as RECORD_USAGE, key_and_value};

    let ts = 1_766_131_995;
    let stamp = "2025-12-19T08:13:15Z";
    assert_eq!(
        key_and_value(&["storel".into()], ts),
        Ok(("storel".into(), stamp.into()))
    );
    assert_eq!(
        key_and_value(&["storel".into(), "lfs".into()], ts),
        Ok(("storel".into(), stamp.into()))
    );
    let err = key_and_value(&["storel".into(), "lfs".into(), "extra".into()], ts).unwrap_err();
    assert_eq!(err.code, 2);
    assert_eq!(err.message, RECORD_USAGE);
    let err = key_and_value(&["store".into(), "extra".into()], ts).unwrap_err();
    assert_eq!(err.code, 2);
    assert_eq!(err.message, RECORD_USAGE);
}

#[test]
fn record_storel_writes_key_and_formats_output() {
    let sa = sa_dir("storel-record");
    let (f, data) = fake(json!({}));

    let out = record(&f, &sa, &["storel", "lfs"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "event-record: storel (lfs)\n"
    );
    let stamp1 = data.lock().unwrap()["storel"].as_str().unwrap().to_string();
    assert_eq!(stamp1.len(), 20, "{stamp1}");
    assert!(stamp1.ends_with('Z'), "{stamp1}");

    let out = record(&f, &sa, &["storel"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "event-record: storel\n"
    );
    let stamp2 = data.lock().unwrap()["storel"].as_str().unwrap().to_string();
    assert_eq!(stamp2.len(), 20, "{stamp2}");
    assert!(stamp2.ends_with('Z'), "{stamp2}");

    let log = f.log.lock().unwrap();
    assert_eq!(
        log[0],
        format!("PATCH {P}/eventjobs {{\"data\":{{\"storel\":\"{stamp1}\"}}}}")
    );
    assert_eq!(
        log[1],
        format!("PATCH {P}/eventjobs {{\"data\":{{\"storel\":\"{stamp2}\"}}}}")
    );
    drop(log);

    let out = record(&f, &sa, &["storel", "lfs", "extra"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn follow_store_and_storel_are_independent() {
    let sa = sa_dir("storel-follow");
    let (f, data) = fake(json!({}));

    assert!(record(&f, &sa, &["store"]).status.success());
    assert!(record(&f, &sa, &["storel", "lfs"]).status.success());
    assert_eq!(keys(&data), vec!["store", "storel"]);

    let r = follow(
        &f,
        &sa,
        "storel",
        &["storel", "forgejo", "cfrg-store", "STORE_PREFIXES", "lfs"],
    );
    wanted(&r, "forgejo cfrg-store STORE_PREFIXES lfs");
    assert_eq!(keys(&data), vec!["store"], "storel touched store");
    {
        let log = f.log.lock().unwrap();
        assert!(
            log.iter().any(|l| l
                == &format!(
                    "PATCH {P}/eventjobs [{{\"op\":\"remove\",\"path\":\"/data/storel\"}}]"
                )),
            "expected /data/storel remove patch in {log:?}"
        );
    }

    assert!(record(&f, &sa, &["storel", "lfs"]).status.success());
    assert_eq!(keys(&data), vec!["store", "storel"]);

    let r = follow(
        &f,
        &sa,
        "store",
        &[
            "store",
            "forgejo",
            "cfrg-store",
            "STORE_PREFIXES",
            "packages",
        ],
    );
    wanted(&r, "forgejo cfrg-store STORE_PREFIXES packages");
    assert_eq!(keys(&data), vec!["storel"], "store touched storel");
}

/// The cases of `event-record.sh`'s own test: no record only on a complete answer without a `renovate/` head.
#[test]
fn rebasered_is_skipped_only_on_a_complete_answer_without_a_proposal() {
    let sa = sa_dir("skip");
    let token = sa.join("forge-token");
    std::fs::write(&token, "ftok\n").unwrap();
    let (f, data) = fake(json!({}));
    let forge = support::start(|r| {
        if r.header("Authorization") != Some("token ftok") {
            return (401, "{}".into());
        }
        let Some(repo) = r
            .path
            .strip_prefix("/api/v1/repos/o/")
            .and_then(|p| p.strip_suffix("/pulls?state=open&limit=50"))
        else {
            return (404, "{}".into());
        };
        let list = |heads: &[&str]| {
            Value::from(
                heads
                    .iter()
                    .map(|h| json!({"head": {"ref": h}}))
                    .collect::<Vec<_>>(),
            )
            .to_string()
        };
        match repo {
            "none" => (200, list(&[])),
            "other" => (200, list(&["feature/x"])),
            "bot" => (200, list(&["feature/x", "renovate/all"])),
            "full" => (200, list(&["feature/x"; 50])),
            "odd" => (200, json!({"message": "no"}).to_string()),
            _ => (404, "{}".into()),
        }
    });
    let api = format!("{}/api/v1", forge.url);
    let ask = |kind: &str, repo: &str, api: &str| {
        let mut cmd = Command::new(BIN);
        let out = settings(cmd.args(["record", kind, repo]))
            .env("EVENT_API", &f.url)
            .env("EVENT_SA_DIR", &sa)
            .env("EVENT_FORGE_API", api)
            .env("EVENT_FORGE_TOKEN", &token)
            .output()
            .unwrap();
        assert!(out.status.success(), "{kind} {repo}: {out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    for repo in ["o/none", "o/other"] {
        assert_eq!(
            ask("rebasered", repo, &api),
            format!("event-record: rebasered skipped ({repo}): no open renovate proposal\n")
        );
    }
    assert!(keys(&data).is_empty(), "a skipped repository was recorded");
    for repo in ["o/bot", "o/full", "o/odd", "o/gone"] {
        ask("rebasered", repo, &api);
        assert!(
            keys(&data).contains(&format!("rebasered.{}", h(repo))),
            "{repo}"
        );
    }
    ask("replicate", "o/none", &api);
    assert!(keys(&data).contains(&format!("replicate.{}", h("o/none"))));
    // a missing setting refuses and records nothing (the other kinds do not ask)
    for missing in ["EVENT_FORGE_API", "EVENT_FORGE_TOKEN", "EVENT_FORGE_CA"] {
        let run = |kind: &str| {
            let mut cmd = Command::new(BIN);
            cmd.args(["record", kind, "o/none"])
                .env("EVENT_API", &f.url)
                .env("EVENT_SA_DIR", &sa);
            settings(&mut cmd).env_remove(missing).output().unwrap()
        };
        let out = run("rebasered");
        assert_eq!(out.status.code(), Some(1), "{missing}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(missing),
            "{out:?}"
        );
        assert!(!keys(&data).contains(&format!("rebasered.{}", h("o/none"))));
        assert!(run("replicate").status.success(), "{missing}");
    }
    // a refused read: recorded
    std::fs::write(&token, "wrong\n").unwrap();
    ask("rebasered", "o/other", &api);
    assert!(keys(&data).contains(&format!("rebasered.{}", h("o/other"))));
}
