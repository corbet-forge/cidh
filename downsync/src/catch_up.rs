//! `catch-up`: what the hooks missed (a delivery lost while the service was down, a dispatch that failed). It runs as a
//! step of the daily run and once by hand after a switch, and it decides from the forge alone:
//!
//! * downsync: for each downstream of the catalog, the newest commit of the upstream's branch with a successful `ci.yml`
//!   run. A downstream whose `main` already holds it is left alone; otherwise its `upstream-sync.yml` is dispatched.
//!   Nothing is dispatched while a `release.yml` run of the upstream or the downstream runs, waits or is blocked;
//!   the dispatch stays owed.
//! * handoff: nothing is sent. A release of a repository of the release catalog that was published in the last
//!   `DOWNSYNC_CATCH_UP_HOURS` and carries no `release-publish` status is reported (packaging tags `aur/...` have no
//!   release and are not seen). A release that left the look-back within the last day, so since the daily run before,
//!   and still has no status is named one last time in the output; it no longer fails the run. The release host sets
//!   that status on every release it took, whoever sent it, so releases from before a switch do not ring.
//!
//! A run sends at most one dispatch per downstream of the catalog, one after the other without a pause.
//!
//! Exit 1 when something is owed and was not made, or could not be told: the last line names every such repository.
//! With `dry` everything is read the same way and nothing is dispatched: each repository that is behind is named with
//! the time it is behind since, a count closes the output, and the exit is 0 (nothing behind), 3 (something behind)
//! or 1 (something could not be asked).

use std::time::{SystemTime, UNIX_EPOCH};

use cidf::http::{Http, Method, Request};
use serde_json::{Value, json};

use crate::dispatch::{Out, downstreams};
use crate::hook::{Paths, Prepared, Transports, prepare};
use crate::names;
use crate::required;

/// Commits of the upstream branch looked through for a green one.
const DEPTH: usize = 10;

/// Releases of one repository looked through.
const RELEASES: usize = 50;

/// The interval of the daily run: what left the look-back within it is named a last time.
const DAY: i64 = 86_400;

struct Forge<'a> {
    http: &'a dyn Http,
    api: &'a str,
    /// the dispatch token, then the catalog's read token
    tokens: [String; 2],
}

impl Forge<'_> {
    fn send(
        &self,
        method: Method,
        path: &str,
        token: &str,
        data: Option<&Value>,
    ) -> (u16, Vec<u8>) {
        let mut req = Request::new(method, format!("{}{path}", self.api))
            .header("Authorization", format!("token {token}"));
        if let Some(d) = data {
            req = req.bytes("application/json", d.to_string().into_bytes());
        }
        match self.http.send(&req) {
            Ok(r) => (r.status, r.body),
            Err(_) => (0, Vec::new()),
        }
    }

    /// One read with the first token the forge answers 200 to; the error is the first status.
    fn get(&self, path: &str) -> Result<Value, u16> {
        let mut first = None;
        for token in self.tokens.iter().filter(|t| !t.is_empty()) {
            let (status, body) = self.send(Method::Get, path, token, None);
            if status == 200 {
                return serde_json::from_slice(&body).map_err(|_| status);
            }
            first.get_or_insert(status);
        }
        Err(first.unwrap_or(0))
    }

    /// The number of runs a filter of the repository's Actions runs matches.
    fn runs(&self, repo: &str, filter: &str) -> Result<u64, String> {
        let v = self
            .get(&format!("/repos/{repo}/actions/runs?{filter}&limit=1"))
            .map_err(|s| format!("the runs of {repo} are unreadable (HTTP {s})"))?;
        v["total_count"]
            .as_u64()
            .or_else(|| v["workflow_runs"].as_array().map(|a| a.len() as u64))
            .ok_or_else(|| format!("the runs of {repo} are not a run list"))
    }

    fn release_running(&self, repo: &str) -> Result<bool, String> {
        for status in ["running", "waiting", "blocked"] {
            if self.runs(repo, &format!("workflow_id=release.yml&status={status}"))? > 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The exit of a dry run that found something behind.
pub const BEHIND: i32 = 3;

/// A commit the downstream lacks.
struct Lag {
    sha: String,
    upstream: String,
    /// the oldest time among the commits it lacks, as the forge writes it
    since: String,
}

impl Lag {
    fn short(&self) -> &str {
        self.sha.get(..12).unwrap_or(&self.sha)
    }
}

/// What one downstream is owed.
enum Owed {
    Nothing(String),
    Dispatch(Lag),
    /// behind, and not to be dispatched now: the release of this repository that runs
    Held(Lag, String),
}

/// The time of a commit as the forge's commit and comparison answers write it.
fn commit_time(commit: &Value) -> Option<&str> {
    commit["commit"]["committer"]["date"]
        .as_str()
        .or_else(|| commit["created"].as_str())
}

fn owed(forge: &Forge, paths: &Paths, downstream: &str) -> Result<Owed, String> {
    let declaration = match forge.get(&format!(
        "/repos/{downstream}/raw/ccvl-downstream.json?ref=main"
    )) {
        Ok(v) => v,
        Err(404) => return Ok(Owed::Nothing("no declaration".into())),
        Err(s) => return Err(format!("declaration unreadable (HTTP {s})")),
    };
    let upstream = declaration
        .pointer("/upstream/url")
        .and_then(Value::as_str)
        .map(|u| names::normalise(u, &paths.forge_hosts))
        .unwrap_or_default();
    if upstream.is_empty() {
        return Ok(Owed::Nothing("declares no upstream url".into()));
    }
    let branch = declaration
        .pointer("/upstream/branch")
        .and_then(Value::as_str)
        .unwrap_or("main");
    if !names::owner_repo(&upstream) || !names::tag(branch) {
        return Err("the declared upstream has an unexpected shape".into());
    }
    let commits = forge
        .get(&format!(
            "/repos/{upstream}/commits?sha={branch}&limit={DEPTH}&stat=false&verification=false&files=false"
        ))
        .map_err(|s| format!("the commits of {upstream} are unreadable (HTTP {s})"))?;
    let mut green = None;
    let commits = commits
        .as_array()
        .ok_or_else(|| format!("the commits of {upstream} are not a list"))?;
    for commit in commits {
        let sha = commit["sha"].as_str().unwrap_or_default();
        if !names::commit(sha) {
            return Err(format!("{upstream} named no commit"));
        }
        if forge.runs(
            &upstream,
            &format!("head_sha={sha}&workflow_id=ci.yml&status=success"),
        )? > 0
        {
            let time = commit_time(commit).unwrap_or("unknown").to_string();
            green = Some((sha.to_string(), time));
            break;
        }
    }
    let Some((sha, mut since)) = green else {
        return Ok(Owed::Nothing(format!(
            "no green commit among the newest of {upstream}"
        )));
    };
    let short = sha.get(..12).unwrap_or(&sha).to_string();
    // the commits of the upstream commit that main lacks; a commit the repository does not have answers 404
    match forge.get(&format!("/repos/{downstream}/compare/main...{sha}")) {
        Ok(v) => match v["total_commits"].as_u64() {
            Some(0) => return Ok(Owed::Nothing(format!("already holds {upstream} {short}"))),
            Some(_) => {
                let lacked = v["commits"].as_array().map(Vec::as_slice);
                let oldest = lacked
                    .unwrap_or_default()
                    .iter()
                    .filter_map(commit_time)
                    .filter_map(|t| Some((epoch(t)?, t)))
                    .min();
                if let Some((_, t)) = oldest {
                    since = t.to_string();
                }
            }
            None => return Err("the comparison names no count".into()),
        },
        Err(404) => {}
        Err(s) => return Err(format!("cannot compare with {short} (HTTP {s})")),
    }
    let lag = Lag {
        sha,
        upstream,
        since,
    };
    for repo in [lag.upstream.clone(), downstream.to_string()] {
        if forge.release_running(&repo)? {
            return Ok(Owed::Held(lag, repo));
        }
    }
    Ok(Owed::Dispatch(lag))
}

/// Seconds since 1970 of `YYYY-MM-DDTHH:MM:SS` followed by `Z` or `+hh:mm`, as the forge writes times.
fn epoch(t: &str) -> Option<i64> {
    let n = |a: usize, b: usize| t.get(a..b)?.parse::<i64>().ok();
    let (y, m, d) = (n(0, 4)?, n(5, 7)?, n(8, 10)?);
    let time = n(11, 13)? * 3600 + n(14, 16)? * 60 + n(17, 19)?;
    let zone = t.get(19..)?;
    let offset = if zone == "Z" {
        0
    } else {
        let sign = match zone.get(..1)? {
            "+" => 1,
            "-" => -1,
            _ => return None,
        };
        sign * (n(20, 22)? * 3600 + n(23, 25)? * 60)
    };
    // days from civil date (Howard Hinnant)
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some(days * 86_400 + time - offset)
}

fn code_release_tag(tag: &str) -> bool {
    let Some(rest) = tag.strip_prefix('v') else {
        return false;
    };
    let version = rest.split_once('-').map_or(rest, |(v, _)| v);
    let parts: Vec<&str> = version.split('.').collect();
    names::tag(tag)
        && parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()))
}

/// The releases of a repository that the release host has left no status on.
#[derive(Default)]
struct Missed {
    /// published within the look-back: owed
    owed: Vec<(String, String)>,
    /// left the look-back within the last day: named, no longer owed
    last: Vec<String>,
}

fn not_handed_over(forge: &Forge, repo: &str, since: i64) -> Result<Missed, String> {
    let releases = forge
        .get(&format!(
            "/repos/{repo}/releases?draft=false&limit={RELEASES}"
        ))
        .map_err(|s| format!("the releases are unreadable (HTTP {s})"))?;
    let mut missed = Missed::default();
    let releases = releases
        .as_array()
        .ok_or_else(|| "the releases are not a list".to_string())?;
    for release in releases {
        let tag = release["tag_name"].as_str().unwrap_or_default();
        if release["draft"].as_bool() == Some(true) || !code_release_tag(tag) {
            continue;
        }
        let published = release["published_at"]
            .as_str()
            .and_then(epoch)
            .ok_or_else(|| format!("release {tag} has no readable time"))?;
        if published < since - DAY {
            continue;
        }
        let sha = forge
            .get(&format!("/repos/{repo}/tags/{tag}"))
            .map_err(|s| format!("the tag {tag} is unreadable (HTTP {s})"))?["commit"]["sha"]
            .as_str()
            .filter(|s| names::commit(s))
            .ok_or_else(|| format!("the tag {tag} names no commit"))?
            .to_string();
        let status = forge
            .get(&format!("/repos/{repo}/commits/{sha}/status"))
            .map_err(|s| format!("the status of {tag} is unreadable (HTTP {s})"))?;
        let handed = status["statuses"].as_array().is_some_and(|list| {
            list.iter()
                .any(|s| s["context"].as_str() == Some("release-publish"))
        });
        if !handed && !forge.release_running(repo)? {
            if published < since {
                missed.last.push(tag.to_string());
            } else {
                let at = release["published_at"].as_str().unwrap_or_default();
                missed.owed.push((tag.to_string(), at.to_string()));
            }
        }
    }
    Ok(missed)
}

/// Run the command; the exit is described at the head of this file.
pub fn run(t: &Transports, paths: &Paths, hours: Option<String>, dry: bool, o: &mut Out) -> i32 {
    if let Err(e) = paths.require(false) {
        o.log_err_raw(&e);
        return 1;
    }
    let r = &required::DOWNSYNC_CATCH_UP_HOURS;
    let Some(hours) = hours.and_then(|h| h.parse::<u32>().ok()).filter(|h| *h > 0) else {
        o.log_err_raw(&format!("{}: {}", r.name, r.what));
        return 1;
    };
    let Some(Prepared {
        catalog,
        credentials,
        private,
    }) = prepare(t, paths, o)
    else {
        return 1;
    };
    // A token that is not there is none; one that cannot be read is a fault.
    let token = |name: &str| match std::fs::read_to_string(credentials.join(name)) {
        Ok(text) => Ok(text.trim_end_matches('\n').to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(format!(
            "catch-up: the credential {name} cannot be read: {e}"
        )),
    };
    let tokens = match (token("dispatch_token"), token("FORGEJO_TOKEN")) {
        (Ok(dispatch), Ok(read)) => [dispatch, read],
        (Err(e), _) | (_, Err(e)) => {
            o.log_err_raw(&e);
            return 1;
        }
    };
    let forge = Forge {
        http: &*t.dispatch,
        api: &paths.api,
        tokens,
    };
    drop(private);
    if forge.tokens[0].is_empty() {
        o.log_err_raw("catch-up: no dispatch token: nothing can be made up");
        return 1;
    }
    // behind: owed and not made; unknown: the forge could not be asked
    let mut behind: Vec<String> = Vec::new();
    let mut unknown: Vec<String> = Vec::new();

    let followers = downstreams(&catalog).unwrap_or_else(|| {
        unknown.push(format!("{}: the catalog is unreadable", paths.catalog_repo));
        Vec::new()
    });
    for downstream in followers.iter().filter(|d| names::owner_repo(d)) {
        match owed(&forge, paths, downstream) {
            Ok(Owed::Nothing(why)) => o.log_raw(&format!("catch-up: {downstream}: {why}")),
            Ok(Owed::Held(lag, repo)) => behind.push(format!(
                "{downstream}: lacks {} of {} since {}, held back while a release of {repo} runs",
                lag.short(),
                lag.upstream,
                lag.since
            )),
            Ok(Owed::Dispatch(lag)) if dry => {
                let line = format!(
                    "{downstream}: would dispatch {} of {}, behind since {}",
                    lag.short(),
                    lag.upstream,
                    lag.since
                );
                o.log_raw(&format!("catch-up: {line}"));
                behind.push(line);
            }
            Ok(Owed::Dispatch(lag)) => {
                let (status, _) = forge.send(
                    Method::Post,
                    &format!("/repos/{downstream}/actions/workflows/upstream-sync.yml/dispatches"),
                    &forge.tokens[0],
                    Some(&json!({"ref": "main", "inputs": {"upstream_commit": lag.sha}})),
                );
                if matches!(status, 200 | 201 | 204) {
                    o.log_raw(&format!(
                        "catch-up: {downstream}: dispatched {}",
                        lag.short()
                    ));
                } else {
                    behind.push(format!(
                        "{downstream}: dispatch of {} HTTP {status}",
                        lag.short()
                    ));
                }
            }
            Err(why) => unknown.push(format!("{downstream}: {why}")),
        }
    }

    let published: Option<Vec<String>> = std::fs::read_to_string(&paths.release_catalog)
        .ok()
        .and_then(|t| serde_json::from_str::<Value>(&t).ok())
        .and_then(|v| Some(v["repos"].as_object()?.keys().cloned().collect()));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default();
    let since = now - i64::from(hours) * 3600;
    let published = published.unwrap_or_else(|| {
        unknown.push("release catalog: unreadable".into());
        Vec::new()
    });
    for repo in published.iter().filter(|r| names::owner_repo(r)) {
        match not_handed_over(&forge, repo, since) {
            Ok(missed) => {
                for tag in missed.last {
                    o.log_raw(&format!(
                        "catch-up: {repo}: release {tag} has no release-publish status and left the look-back: named for the last time"
                    ));
                }
                for (tag, at) in missed.owed {
                    let line = format!(
                        "{repo}: release {tag}, published {at}, has no release-publish status (hand it to the release host by hand)"
                    );
                    if dry {
                        o.log_raw(&format!("catch-up: {line}"));
                    }
                    behind.push(line);
                }
            }
            Err(why) => unknown.push(format!("{repo}: {why}")),
        }
    }
    o.log_raw(&format!(
        "catch-up: {} downstream(s), {} release repositories: {} behind, {} could not be asked{}",
        followers.len(),
        published.len(),
        behind.len(),
        unknown.len(),
        if dry {
            " (dry run, nothing dispatched)"
        } else {
            ""
        }
    ));
    let code = match (unknown.is_empty(), behind.is_empty()) {
        (true, true) => return 0,
        (true, false) if dry => BEHIND,
        _ => 1,
    };
    let what = if dry { "behind" } else { "owed and not made" };
    unknown.extend(behind);
    o.log_err_raw(&format!("catch-up: {what}: {}", unknown.join("; ")));
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forge_times_and_release_tags() {
        assert_eq!(epoch("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(epoch("2026-12-24T19:46:03+01:00"), Some(1_798_137_963));
        assert_eq!(epoch("2024-02-29T00:00:00Z"), Some(1_709_164_800));
        assert_eq!(epoch("yesterday"), None);
        assert!(code_release_tag("v1.2.3") && code_release_tag("v1.2.3-rc.1"));
        for tag in ["1.2.3", "v1.2", "aur/1-1", "build-abc", "v1.2.x"] {
            assert!(!code_release_tag(tag), "{tag}");
        }
    }
}
