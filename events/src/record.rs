//! `cidh-events record KIND [OWNER/REPO]`: the command of cfrg-serve's `/hooks/replicate`, `/hooks/rebasered`,
//! `/hooks/ciswitch` and `/hooks/store`. It only RECORDS the event: one key in the ConfigMap named by
//! `CIDH_EVENTS_CONFIGMAP` in `CIDH_EVENTS_NAMESPACE` (for example forge-bridge/eventjobs; a JSON merge patch).
//! Keys: `store` and `storel` (value: the time of the last event; `storel` accepts an optional second argument
//! such as `lfs` from `cfrg-serve` `/hooks/store`), and
//! `<kind>.<16 hex of sha256(OWNER/REPO)>` for replicate, rebasered and ciswitch (value: OWNER/REPO).
//! `rebasered` is not recorded for a repository the forge says has no open Renovate proposal (`forge.rs`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;

use crate::forge::Forge;
use crate::kube::Kube;
use crate::names::{key_for, utc_stamp, valid_repo};
use crate::settings::Settings;

pub const USAGE: &str = "usage: cidh-events record store|storel | cidh-events record replicate|rebasered|ciswitch OWNER/REPO";

/// What went wrong: the exit code and the message for stderr.
#[derive(Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: i32,
    pub message: String,
}

fn usage() -> Failure {
    Failure {
        code: 2,
        message: USAGE.to_string(),
    }
}

/// The key and value for the arguments after `record`.
pub fn key_and_value(args: &[String], now_secs: u64) -> Result<(String, String), Failure> {
    let a: Vec<&str> = args.iter().map(String::as_str).collect();
    match a.as_slice() {
        ["store"] => Ok(("store".to_string(), utc_stamp(now_secs))),
        ["storel"] | ["storel", _] => Ok(("storel".to_string(), utc_stamp(now_secs))),
        [kind @ ("replicate" | "rebasered" | "ciswitch"), repo] => {
            if !valid_repo(repo) {
                return Err(Failure {
                    code: 2,
                    message: "event-record: refused repository name".to_string(),
                });
            }
            Ok((key_for(kind, repo), (*repo).to_string()))
        }
        _ => Err(usage()),
    }
}

/// Record the event; the line for stdout on success.
pub fn record(kube: &Kube, settings: &Settings, args: &[String]) -> Result<String, Failure> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (key, value) = key_and_value(args, now)?;
    if args.first().is_some_and(|k| k == "rebasered") {
        // a missing setting refuses: without it every event would start the Job, and nobody would notice
        let forge = Forge::from_env().map_err(|message| Failure { code: 1, message })?;
        if forge.no_open_proposal(&value) {
            return Ok(format!(
                "event-record: rebasered skipped ({value}): no open renovate proposal"
            ));
        }
    }
    let body = json!({"data": {key.clone(): value}}).to_string();
    kube.send_json(
        "PATCH",
        &format!(
            "/api/v1/namespaces/{}/configmaps/{}",
            settings.namespace, settings.configmap
        ),
        "application/merge-patch+json",
        &body,
        Some(Duration::from_secs(30)),
    )
    .map_err(|message| Failure { code: 1, message })?;
    Ok(match args.get(1) {
        Some(arg) if !arg.is_empty() => format!("event-record: {key} ({arg})"),
        _ => format!("event-record: {key}"),
    })
}
