//! `/hooks/gate`: the GitHub write gate on the forge's own push event instead of a 15-minute timer.
//!
//! Forgejo system webhook event `push`. The job is the configured `gate` command with the repository appended: the
//! command enqueues that repository into the gate's queue and runs ONE paced `cfrg gate flush`. The gate itself
//! (budgets of `cfrg gate`, its ledger, the paused directories, the kill switch) decides what is written, so a burst of
//! pushes queues at most one waiting job per repository and can never exceed the budget; a repository the gate does not
//! list is refused by `enqueue` and costs nothing. Whether the flush really writes is the gate configuration's
//! `execute` flag, not this module. Nothing that failed is retried (R30): the next push, or the daily run, repairs it.
//!
//! One thing has no event to bring it on: work that only a wait holds, such as the next creation after the gap. The command
//! says so with exit [`RUN_AGAIN`] and is queued once more, without a repository, after [`wait`]. `start_commands` queues
//! the same job when the process starts, because a restart drops the waiting one.
use super::{event, valid_repo, Job};
use http::HeaderMap;
use serde_json::Value;

pub const PATH: &str = "/hooks/gate";

/// The gate left work that a wait releases (`EX_TEMPFAIL`).
pub const RUN_AGAIN: i32 = 75;

/// The gate's own creation gap when its configuration names none.
const CREATE_GAP: u64 = 300;

/// Seconds until the gate can write again: until the time GitHub named when it asked for a pause (`<paused_dir>/pace.json`),
/// else the gap between two creations. Both are read from the configuration the command names (`--config`); `None` when
/// there is none to read, and then nothing is waited for.
pub fn wait(argv: &[String], now: u64) -> Option<u64> {
    let config = argv.iter().skip_while(|a| *a != "--config").nth(1)?;
    let config: Value = serde_json::from_slice(&std::fs::read(config).ok()?).ok()?;
    let pause = config["paused_dir"]
        .as_str()
        .and_then(|dir| std::fs::read(std::path::Path::new(dir).join("pace.json")).ok())
        .and_then(|bytes| serde_json::from_slice::<Vec<Value>>(&bytes).ok())
        .into_iter()
        .flatten()
        .filter_map(|signal| signal["wait_until"].as_u64())
        .max()
        .filter(|until| *until > now);
    Some(match pause {
        Some(until) => until - now,
        None => config["budgets"]["create_min_gap_secs"]
            .as_u64()
            .unwrap_or(CREATE_GAP)
            .max(1),
    })
}

pub fn plan(headers: &HeaderMap, payload: &Value) -> Option<Job> {
    if event(headers) != "push" {
        return None;
    }
    // A push that deletes its ref carries the all-zero "after" commit: nothing to publish.
    if payload["after"]
        .as_str()
        .is_some_and(|a| a.bytes().all(|b| b == b'0'))
    {
        return None;
    }
    let repo = payload["repository"]["full_name"].as_str()?;
    valid_repo(repo).then(|| Job {
        command: "gate",
        key: format!("gate:{repo}"),
        args: vec![repo.to_owned()],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn h(e: &str) -> HeaderMap {
        let mut m = HeaderMap::new();
        m.insert("x-forgejo-event", e.parse().unwrap());
        m
    }

    #[test]
    fn a_push_plans_a_gate_job() {
        let p = json!({"after": "abc123", "repository": {"full_name": "o/r"}});
        let job = plan(&h("push"), &p).unwrap();
        assert_eq!(
            (job.command, job.key.as_str(), job.args),
            ("gate", "gate:o/r", vec!["o/r".to_owned()])
        );
    }

    #[test]
    fn deletes_other_events_and_bad_names_plan_nothing() {
        let del = json!({"after": "0000000000000000000000000000000000000000", "repository": {"full_name": "o/r"}});
        assert!(plan(&h("push"), &del).is_none());
        let p = json!({"after": "abc", "repository": {"full_name": "o/r"}});
        assert!(plan(&h("release"), &p).is_none());
        let bad = json!({"after": "abc", "repository": {"full_name": "../x"}});
        assert!(plan(&h("push"), &bad).is_none());
    }

    #[test]
    fn the_wait_is_the_creation_gap_or_the_time_github_named() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("gate.json");
        let argv = |path: &std::path::Path| {
            [
                "cidg-hook",
                "--config",
                path.to_str().unwrap(),
                "--state",
                "s",
            ]
            .map(String::from)
        };
        assert_eq!(wait(&argv(&config), 1000), None, "no configuration");
        assert_eq!(wait(&["cidg-hook".to_owned()], 1000), None);
        let write = |budgets: Value| {
            let body = json!({"budgets": budgets, "paused_dir": dir.path()});
            std::fs::write(&config, body.to_string()).unwrap();
        };
        write(json!({"create_min_gap_secs": 120}));
        assert_eq!(wait(&argv(&config), 1000), Some(120));
        write(json!({}));
        assert_eq!(wait(&argv(&config), 1000), Some(300));
        let pace = json!([{"at": 900, "wait_until": 4600, "cause": "HTTP 429"}, {"at": 1, "wait_until": 2, "cause": "old"}]);
        std::fs::write(dir.path().join("pace.json"), pace.to_string()).unwrap();
        assert_eq!(wait(&argv(&config), 1000), Some(3600));
        assert_eq!(wait(&argv(&config), 5000), Some(300), "the pause is over");
    }
}
