//! `cidh-events run NAMESPACE CRONJOB [ENV VALUE]`: start ONE Job from the CronJob's own `jobTemplate` (the CronJob
//! stays as the template and the by-hand fallback), with `ENV=VALUE` added to its first container, and wait for its
//! end: exit 0 = Complete, 1 = Failed or gone. A Job of the same template that is still active (the CronJob's own, or
//! an earlier event's) is waited for first, so two runs never overlap. `JOB_RUN_ALSO_WAIT` (space-separated CronJob
//! names of the same namespace) names templates that must not run at the same time as this one either.
//! An event run keeps its finished Job at most an hour (the template's own, if shorter).
//! Waiting is a watch on the API (one stream, renewed when the server ends it), never a poll.

use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::kube::{Kube, lines};
use crate::settings::Settings;

pub const USAGE: &str = "usage: cidh-events run NAMESPACE CRONJOB [ENV VALUE]";
const MINUTE: Duration = Duration::from_secs(60);

/// The end state of one Job object: `Complete`, `Failed`, or empty while it runs.
pub fn state_of(job: &Value) -> &'static str {
    let conds = job.pointer("/status/conditions").and_then(Value::as_array);
    for c in conds.into_iter().flatten() {
        if c.get("status") == Some(&Value::String("True".into())) {
            match c.get("type").and_then(Value::as_str) {
                Some("Complete") => return "Complete",
                Some("Failed") => return "Failed",
                _ => {}
            }
        }
    }
    ""
}

/// How many watches in a row may deliver nothing before the Job counts as gone.
const WATCH_FAILURES: u32 = 10;

/// The first pause after a watch that delivered nothing (doubled each time up to 60 times this); the environment
/// variable is for the tests.
fn first_pause() -> Duration {
    let ms = std::env::var("JOB_RUN_WATCH_PAUSE_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1000);
    Duration::from_millis(ms)
}

/// Block until the Job has ended: `Complete`, `Failed` or `gone`. A watch that is refused or ends without a line is
/// retried after a pause that starts at one second and doubles up to a minute; ten such turns in a row end the wait
/// as `gone`. A watch that delivered a line resets the count and the pause.
pub fn wait_job(kube: &Kube, ns: &str, name: &str) -> String {
    let first = first_pause();
    let mut pause = first;
    let mut failures = 0u32;
    loop {
        let job = match kube.get_json(
            &format!("/apis/batch/v1/namespaces/{ns}/jobs/{name}"),
            Some(MINUTE),
        ) {
            Ok(j) => j,
            Err(e) => {
                eprintln!("{e}");
                return "gone".to_string();
            }
        };
        let state = state_of(&job);
        if !state.is_empty() {
            return state.to_string();
        }
        // `jq -r .metadata.resourceVersion` prints `null` for a missing one.
        let rv = job
            .pointer("/metadata/resourceVersion")
            .map(plain)
            .unwrap_or_else(|| "null".into());
        let path = format!(
            "/apis/batch/v1/namespaces/{ns}/jobs?watch=1&fieldSelector=metadata.name%3D{name}&resourceVersion={rv}&timeoutSeconds=1800"
        );
        let mut delivered = false;
        match kube.watch(&path) {
            Ok(stream) => {
                for line in lines(stream) {
                    delivered = true;
                    if let Ok(event) = serde_json::from_str::<Value>(&line) {
                        let state = state_of(event.get("object").unwrap_or(&Value::Null));
                        if !state.is_empty() {
                            return state.to_string();
                        }
                    }
                }
            }
            Err(e) => eprintln!("{e}"),
        }
        if delivered {
            failures = 0;
            pause = first;
            continue;
        }
        failures += 1;
        if failures >= WATCH_FAILURES {
            eprintln!(
                "job-run: the watch of {ns}/{name} delivered nothing {WATCH_FAILURES} times, giving up"
            );
            return "gone".to_string();
        }
        std::thread::sleep(pause);
        pause = (pause * 2).min(first * 60);
    }
}

/// `jq -r` of a value: strings raw, anything else as JSON.
pub fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The names of the active Jobs whose owner is one of the CronJobs `cj` and `also`, or which carry their template label.
pub fn active_jobs(list: &Value, cj: &str, also: &str, template_label: &str) -> Vec<String> {
    let mut names: Vec<&str> = also.split(' ').filter(|s| !s.is_empty()).collect();
    names.push(cj);
    let items = list.get("items").and_then(Value::as_array);
    let mut out = Vec::new();
    for item in items.into_iter().flatten() {
        let owned = item
            .pointer("/metadata/ownerReferences")
            .and_then(Value::as_array)
            .is_some_and(|refs| {
                refs.iter().any(|r| {
                    r.get("kind").and_then(Value::as_str) == Some("CronJob")
                        && r.get("name")
                            .and_then(Value::as_str)
                            .is_some_and(|n| names.contains(&n))
                })
            });
        let labelled = item
            .pointer("/metadata/labels")
            .and_then(|l| l.get(template_label))
            .and_then(Value::as_str)
            .is_some_and(|n| names.contains(&n));
        let active = item
            .pointer("/status/active")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        if (owned || labelled)
            && active > 0.0
            && let Some(name) = item.pointer("/metadata/name")
        {
            out.push(plain(name));
        }
    }
    out
}

/// The Job to create from a CronJob object.
pub fn job_body(
    cronjob: &Value,
    cj: &str,
    envname: &str,
    value: &str,
    template_label: &str,
) -> Value {
    let template = cronjob.pointer("/spec/jobTemplate");
    let mut labels = template
        .and_then(|t| t.pointer("/metadata/labels"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    labels.insert(template_label.into(), Value::String(cj.into()));

    let mut spec = match template.and_then(|t| t.get("spec")) {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    // ttlSecondsAfterFinished = min(template's (default 3600), 3600)
    let ttl = match spec.get("ttlSecondsAfterFinished") {
        Some(Value::Number(n)) if n.as_f64().is_some_and(|f| f < 3600.0) => {
            Value::Number(n.clone())
        }
        _ => json!(3600),
    };
    spec.insert("ttlSecondsAfterFinished".into(), ttl);

    if !envname.is_empty() {
        let template_spec = spec
            .entry("template")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .map(|t| t.entry("spec").or_insert_with(|| json!({})));
        if let Some(Value::Object(pod)) = template_spec
            && let Value::Array(containers) = pod.entry("containers").or_insert_with(|| json!([]))
        {
            if containers.is_empty() {
                containers.push(json!({}));
            }
            if let Value::Object(first) = &mut containers[0]
                && let Value::Array(env) = first.entry("env").or_insert_with(|| json!([]))
            {
                env.push(json!({"name": envname, "value": value}));
            }
        }
    }

    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "generateName": format!("{cj}-"),
            "labels": labels,
            "annotations": {"cronjob.kubernetes.io/instantiate": "event"}
        },
        "spec": spec
    })
}

/// Run one Job and wait for it; the exit code of the command (0 Complete, 1 otherwise).
pub fn run(
    kube: &Kube,
    settings: &Settings,
    ns: &str,
    cj: &str,
    envname: &str,
    value: &str,
) -> i32 {
    match run_inner(kube, settings, ns, cj, envname, value) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

fn run_inner(
    kube: &Kube,
    settings: &Settings,
    ns: &str,
    cj: &str,
    envname: &str,
    value: &str,
) -> Result<i32, String> {
    let jobs = format!("/apis/batch/v1/namespaces/{ns}/jobs");
    let also = std::env::var("JOB_RUN_ALSO_WAIT").unwrap_or_default();
    // A failed listing waits for nothing (the old script's `for ... in $(...)` did the same).
    let list = kube.get_json(&jobs, Some(MINUTE)).unwrap_or_else(|e| {
        eprintln!("{e}");
        Value::Null
    });
    for active in active_jobs(&list, cj, &also, &settings.template_label) {
        println!("job-run: waiting for the running {ns}/{active} first");
        wait_job(kube, ns, &active);
    }

    let cronjob = kube.get_json(
        &format!("/apis/batch/v1/namespaces/{ns}/cronjobs/{cj}"),
        Some(MINUTE),
    )?;
    let body = job_body(&cronjob, cj, envname, value, &settings.template_label);
    let created = kube.send_json(
        "POST",
        &jobs,
        "application/json",
        &body.to_string(),
        Some(MINUTE),
    )?;
    let name = created
        .pointer("/metadata/name")
        .map(plain)
        .unwrap_or_else(|| "null".into());
    if envname.is_empty() {
        println!("job-run: started {ns}/{name}");
    } else {
        println!("job-run: started {ns}/{name} ({envname}={value})");
    }
    let state = wait_job(kube, ns, &name);
    println!("job-run: {ns}/{name} {state}");
    Ok(i32::from(state != "Complete"))
}
