//! The one question `record rebasered` asks the forge: does the repository have an open Renovate proposal (a head
//! branch `renovate/*`)? The Job a `rebasered` record starts acts on those only, so without one there is nothing to
//! record. Only a complete answer says no: one page under the limit, every head readable and none of them a
//! proposal. No setting, no token, no answer, a full page or anything unexpected keeps the record.
//!
//! `EVENT_FORGE_API` (the API base), `EVENT_FORGE_TOKEN` (the file holding a read token) and `EVENT_FORGE_CA` (the
//! authority of an `https` base) have no default: `record rebasered` refuses to start without each of them.

use std::path::Path;
use std::time::Duration;

use serde_json::Value;

use crate::kube::tls_for;
use crate::settings::{EVENT_FORGE_API, EVENT_FORGE_CA, EVENT_FORGE_TOKEN, required};

const PAGE: usize = 50;

/// Where the question is asked: the three settings.
pub struct Forge {
    api: String,
    token_file: String,
    ca: String,
}

impl Forge {
    pub fn from_env() -> Result<Forge, String> {
        Self::from_lookup(&|n| std::env::var(n).ok())
    }

    /// `from_env` with the environment replaced by a lookup.
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Forge, String> {
        Ok(Forge {
            api: required(get, &EVENT_FORGE_API)?,
            token_file: required(get, &EVENT_FORGE_TOKEN)?,
            ca: required(get, &EVENT_FORGE_CA)?,
        })
    }

    /// True only when the forge gave a complete list of open pull requests and none has a `renovate/` head.
    pub fn no_open_proposal(&self, repo: &str) -> bool {
        let Ok(token) = std::fs::read_to_string(&self.token_file) else {
            return false;
        };
        let url = format!("{}/repos/{repo}/pulls?state=open&limit={PAGE}", self.api);
        open_pulls(&url, token.trim_end_matches('\n'), &self.ca)
            .is_some_and(|pulls| none_is_a_proposal(&pulls))
    }
}

fn open_pulls(url: &str, token: &str, ca: &str) -> Option<Value> {
    let mut cfg = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(10)))
        .max_redirects(0)
        .max_redirects_will_error(false);
    if url.starts_with("https://") {
        cfg = cfg.tls_config(tls_for(Path::new(ca)).ok()?);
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
