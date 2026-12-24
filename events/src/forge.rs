//! The one question `record rebasered` asks the forge: does the repository have an open Renovate proposal (a head
//! branch `renovate/*`)? The Job a `rebasered` record starts acts on those only, so without one there is nothing to
//! record. Only a complete answer says no: one page under the limit, every head readable and none of them a
//! proposal. No setting, no token, no answer, a full page or anything unexpected keeps the record.
//!
//! `EVENT_FORGE_API` (the API base), `EVENT_FORGE_TOKEN` (the file holding a read token) and `EVENT_FORGE_CA` (the
//! authority of an `https` base) have no default.

use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::kube::tls_for;

const PAGE: usize = 50;

/// True only when the forge gave a complete list of open pull requests and none has a `renovate/` head.
pub fn no_open_proposal(repo: &str) -> bool {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let (Some(api), Some(token)) = (var("EVENT_FORGE_API"), var("EVENT_FORGE_TOKEN")) else {
        return false;
    };
    let Ok(token) = std::fs::read_to_string(token) else {
        return false;
    };
    let ca = var("EVENT_FORGE_CA");
    let url = format!("{api}/repos/{repo}/pulls?state=open&limit={PAGE}");
    open_pulls(&url, token.trim_end_matches('\n'), ca.as_deref())
        .is_some_and(|pulls| none_is_a_proposal(&pulls))
}

fn open_pulls(url: &str, token: &str, ca: Option<&str>) -> Option<Value> {
    let mut cfg = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(10)))
        .max_redirects(0)
        .max_redirects_will_error(false);
    if url.starts_with("https://") {
        cfg = cfg.tls_config(tls_for(Path::new(ca?)).ok()?);
    }
    let agent: ureq::Agent = cfg.build().into();
    let mut resp = agent
        .get(url)
        .header("Authorization", format!("token {token}"))
        .call()
        .ok()?;
    if resp.status().as_u16() != 200 {
        return None;
    }
    let text = resp
        .body_mut()
        .with_config()
        .limit(64 * 1024 * 1024)
        .read_to_string()
        .ok()?;
    serde_json::from_str(&text).ok()
}

fn none_is_a_proposal(pulls: &Value) -> bool {
    pulls.as_array().is_some_and(|list| {
        list.len() < PAGE
            && list.iter().all(|p| {
                p["head"]["ref"]
                    .as_str()
                    .is_some_and(|r| !r.starts_with("renovate/"))
            })
    })
}
