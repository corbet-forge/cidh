//! Ported from workloads `ci/tests/job-run.test.sh`: `run` waits for the template's running Job first, starts one Job
//! from the CronJob's jobTemplate with the label, annotation and extra env, waits on the watch and maps
//! Complete -> 0, Failed -> 1.

mod support;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex;

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_cidh-events");

fn job(name: &str, state: &str, active: u32) -> Value {
    let cond = if state.is_empty() {
        json!([])
    } else {
        json!([{"type": state, "status": "True"}])
    };
    json!({"metadata": {"name": name, "resourceVersion": "7"}, "status": {"active": active, "conditions": cond}})
}

fn sa_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cidh-run-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("token"), "tok\n").unwrap();
    std::fs::write(dir.join("ca.crt"), "").unwrap();
    dir
}

struct Outcome {
    code: i32,
    out: String,
    log: Vec<String>,
}

/// The fake of the old test; `end` is the end state of the Job it creates (`tmpl-abc`).
fn run(tag: &str, end: &'static str, also: Option<&str>, args: &[&str]) -> Outcome {
    let cron = json!({"spec": {"jobTemplate": {"metadata": {"labels": {"app": "x"}},
        "spec": {"ttlSecondsAfterFinished": 86400, "template": {"spec": {"containers": [{"name": "c", "env": [{"name": "A", "value": "1"}]}]}}}}}});
    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let ev = events.clone();
    let f = support::start(move |r| {
        let p = r.path.as_str();
        if r.method == "POST" {
            ev.lock().unwrap().push(format!("POST {p} {}", r.body));
            return (200, json!({"metadata": {"name": "tmpl-abc"}}).to_string());
        }
        ev.lock().unwrap().push(format!("GET {p}"));
        if p.ends_with("/cronjobs/tmpl") {
            return (200, cron.to_string());
        }
        if p.ends_with("/jobs") {
            return (
                200,
                json!({"items": [
                    {"metadata": {"name": "tmpl-cron", "ownerReferences": [{"kind": "CronJob", "name": "tmpl"}]}, "status": {"active": 1}},
                    {"metadata": {"name": "daily-1", "ownerReferences": [{"kind": "CronJob", "name": "daily"}]}, "status": {"active": 1}},
                    {"metadata": {"name": "daily-old", "ownerReferences": [{"kind": "CronJob", "name": "daily"}]}, "status": {"active": 0}},
                    {"metadata": {"name": "other"}, "status": {"active": 1}}]})
                .to_string(),
            );
        }
        if p.contains("watch=1") {
            let name = if p.contains("tmpl-cron") {
                "tmpl-cron"
            } else if p.contains("daily-1") {
                "daily-1"
            } else {
                "tmpl-abc"
            };
            let st = if name != "tmpl-abc" { "Complete" } else { end };
            if name == "daily-1" {
                ev.lock().unwrap().push("DAILY-ENDED".into());
            }
            return (
                200,
                format!(
                    "{}\n",
                    json!({"type": "MODIFIED", "object": job(name, st, 0)})
                ),
            );
        }
        if p.ends_with("/jobs/tmpl-cron")
            || p.ends_with("/jobs/tmpl-abc")
            || p.ends_with("/jobs/daily-1")
        {
            return (200, job(p.rsplit('/').next().unwrap(), "", 1).to_string());
        }
        (404, "{}".into())
    });
    let sa = sa_dir(tag);
    let mut cmd = Command::new(BIN);
    cmd.arg("run")
        .args(args)
        .env("CIDH_EVENTS_NAMESPACE", "forge-bridge")
        .env("CIDH_EVENTS_CONFIGMAP", "eventjobs")
        .env("CIDH_EVENTS_TEMPLATE_LABEL", "example.org/template")
        .env("JOB_RUN_API", &f.url)
        .env("JOB_RUN_SA_DIR", &sa);
    match also {
        Some(a) => cmd.env("JOB_RUN_ALSO_WAIT", a),
        None => cmd.env_remove("JOB_RUN_ALSO_WAIT"),
    };
    let o = cmd.output().unwrap();
    let mut out = String::from_utf8_lossy(&o.stdout).into_owned();
    out.push_str(&String::from_utf8_lossy(&o.stderr));
    let log = events.lock().unwrap().clone();
    Outcome {
        code: o.status.code().unwrap(),
        out,
        log,
    }
}

fn posts(o: &Outcome) -> Vec<Value> {
    o.log
        .iter()
        .filter_map(|l| l.strip_prefix("POST "))
        .map(|l| serde_json::from_str(l.split_once(' ').unwrap().1).unwrap())
        .collect()
}

#[test]
fn run_starts_one_job_from_the_template_and_waits_for_the_running_one() {
    let o = run("a", "Complete", None, &["ns", "tmpl", "REBASE_ONLY", "o/r"]);
    assert_eq!(o.code, 0, "{}", o.out);
    assert!(
        o.out
            .contains("job-run: waiting for the running ns/tmpl-cron first"),
        "{}",
        o.out
    );
    assert!(!o.out.contains("other"), "waited for a foreign Job");
    let p = posts(&o);
    assert_eq!(p.len(), 1);
    let body = &p[0];
    assert_eq!(body["metadata"]["generateName"], "tmpl-");
    assert_eq!(
        body["metadata"]["labels"],
        json!({"app": "x", "example.org/template": "tmpl"})
    );
    assert_eq!(
        body["metadata"]["annotations"]["cronjob.kubernetes.io/instantiate"],
        "event"
    );
    assert_eq!(body["spec"]["ttlSecondsAfterFinished"], 3600);
    assert_eq!(
        body["spec"]["template"]["spec"]["containers"][0]["env"],
        json!([{"name": "A", "value": "1"}, {"name": "REBASE_ONLY", "value": "o/r"}])
    );
    assert!(
        o.out
            .contains("job-run: started ns/tmpl-abc (REBASE_ONLY=o/r)"),
        "{}",
        o.out
    );
    assert!(o.out.contains("job-run: ns/tmpl-abc Complete"), "{}", o.out);
    // Without JOB_RUN_ALSO_WAIT the daily pass is not waited for.
    assert!(
        !o.out.contains("daily-1"),
        "waited for the daily Job without being told to"
    );
}

#[test]
fn run_also_waits_for_the_named_templates() {
    let o = run(
        "b",
        "Complete",
        Some("daily"),
        &["ns", "tmpl", "REBASE_ONLY", "o/r"],
    );
    assert_eq!(o.code, 0, "{}", o.out);
    assert!(
        o.out.contains("waiting for the running ns/daily-1 first"),
        "{}",
        o.out
    );
    assert!(
        !o.out.contains("daily-old"),
        "waited for a finished daily Job"
    );
    let ended = o.log.iter().position(|l| l == "DAILY-ENDED").unwrap();
    let created = o.log.iter().position(|l| l.starts_with("POST ")).unwrap();
    assert!(
        ended < created,
        "the event Job was created before the daily pass ended"
    );
    assert_eq!(posts(&o).len(), 1);
}

#[test]
fn run_maps_failed_to_one_and_adds_no_env_without_one() {
    let o = run("c", "Failed", None, &["ns", "tmpl"]);
    assert_eq!(o.code, 1, "{}", o.out);
    assert_eq!(
        posts(&o)[0]["spec"]["template"]["spec"]["containers"][0]["env"],
        json!([{"name": "A", "value": "1"}])
    );
    assert!(
        o.out.contains("job-run: started ns/tmpl-abc\n"),
        "{}",
        o.out
    );
    assert!(o.out.contains("job-run: ns/tmpl-abc Failed"), "{}", o.out);
}

#[test]
fn run_usage_is_exit_two() {
    let o = run("d", "Complete", None, &["ns"]);
    assert_eq!(o.code, 2, "{}", o.out);
}

#[test]
fn a_watch_that_delivers_nothing_ten_times_ends_as_gone() {
    let watches = Arc::new(Mutex::new(0u32));
    let w = watches.clone();
    let f = support::start(move |r| {
        let p = r.path.as_str();
        if p.contains("watch=1") {
            *w.lock().unwrap() += 1;
            return (403, "{}".into());
        }
        if p.ends_with("/jobs/tmpl-abc") {
            return (200, job("tmpl-abc", "", 1).to_string());
        }
        if r.method == "POST" {
            return (200, json!({"metadata": {"name": "tmpl-abc"}}).to_string());
        }
        if p.ends_with("/cronjobs/tmpl") {
            return (200, json!({"spec": {"jobTemplate": {"spec": {"template": {"spec": {"containers": [{"name": "c"}]}}}}}}).to_string());
        }
        if p.ends_with("/jobs") {
            return (200, json!({"items": []}).to_string());
        }
        (404, "{}".into())
    });
    let o = Command::new(BIN)
        .args(["run", "ns", "tmpl"])
        .env("CIDH_EVENTS_NAMESPACE", "forge-bridge")
        .env("CIDH_EVENTS_CONFIGMAP", "eventjobs")
        .env("CIDH_EVENTS_TEMPLATE_LABEL", "example.org/template")
        .env("JOB_RUN_API", &f.url)
        .env("JOB_RUN_SA_DIR", sa_dir("refused"))
        .env("JOB_RUN_WATCH_PAUSE_MS", "1")
        .env_remove("JOB_RUN_ALSO_WAIT")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&o.stderr).into_owned();
    assert_eq!(o.status.code(), Some(1), "{text}");
    assert_eq!(*watches.lock().unwrap(), 10, "{text}");
    assert!(
        text.contains("job-run: the watch of ns/tmpl-abc delivered nothing 10 times, giving up"),
        "{text}"
    );
}
