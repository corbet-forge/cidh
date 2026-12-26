//! The first-party lock refresh on a published release.
//!
//! When one of the fleet's own crates publishes a release, the repositories that depend on it should move their
//! committed `Cargo.lock` to it, without a schedule (never poll). For each request `OWNER/REPO TAG`:
//!
//! 1. the released repository must be a Rust crate: its root `Cargo.toml` exists on its default branch. The crate
//!    names the release publishes are the release catalog's entries for the repository; a crate that is not on a
//!    registry has no names, and its dependents hold it as a branch-tracking git dependency that the refresh moves
//!    anyway.
//! 2. the dependents: every other, non-archived, non-empty repository the credential can see whose root
//!    `Cargo.lock` on its default branch names the released repository as a git source (any owner spelling) or
//!    holds a registry package of one of the crate names. The root lock only.
//! 3. each dependent gets the workflow `lock-refresh.yml` dispatched on its default branch with the input
//!    `package` (the crate names, space separated, possibly empty). A repository that has not been re-rendered
//!    yet has no such workflow: the dispatch answers 404, is logged, and costs nothing.
//! 4. at most `max` dispatches per release (default 40; one verify run per dependent follows): the rest is
//!    listed in the log and left to the release preflight. Nothing is retried.
//!
//! The transport is cidf's `http::Http`; the token is read from `FORGEJO_TOKEN` in the credentials directory when
//! one is configured and is never logged or passed as an argument.

use std::fs;
use std::path::{Path, PathBuf};

use cidf::http::{Http, Method, Request};
use serde_json::{Value, json};

use crate::dispatch::Out;
use crate::names;
use crate::required;

/// The user agent the transport sends with every call.
pub const USER_AGENT: &str = "corbet-release-lock-refresh";

/// The workflow dispatched in each dependent.
pub const WORKFLOW: &str = "lock-refresh.yml";

/// What the lock refresh takes from its environment. There is no compiled-in API base: the caller names it.
#[derive(Clone, Debug)]
pub struct LockRefreshConfig {
    /// The Forgejo API base, trimmed of trailing `/`.
    pub api: String,
    /// `RP_CATALOG`: the release catalog JSON file (crate names of a repository).
    pub catalog: PathBuf,
    /// `CREDENTIALS_DIRECTORY` (or the hooks credentials directory): holds `FORGEJO_TOKEN`.
    pub credentials_dir: Option<PathBuf>,
    /// `RELEASE_LOCK_REFRESH_MAX`: the cap of dispatches per release (default 40).
    pub max: usize,
    /// The workflow file to dispatch (default `lock-refresh.yml`).
    pub workflow: String,
}

impl LockRefreshConfig {
    /// Build from a lookup of the environment, with the API base, the catalog and the credentials directory
    /// already resolved by the caller (the spool command reads them from its own variables; the hook mode takes
    /// the API and credentials from the hooks' paths).
    pub fn from_lookup(
        get: &dyn Fn(&str) -> Option<String>,
        api: String,
        catalog: PathBuf,
        credentials_dir: Option<PathBuf>,
    ) -> Result<LockRefreshConfig, String> {
        let api = api.trim_end_matches('/').to_string();
        if api.is_empty() {
            let r = &required::RELEASE_LOCK_REFRESH_API;
            return Err(format!("{}: {}", r.name, r.what));
        }
        let max = match get("RELEASE_LOCK_REFRESH_MAX")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
        {
            Some(v) => v.parse::<usize>().map_err(|_| {
                format!("RELEASE_LOCK_REFRESH_MAX: {v} is not a number of dispatches")
            })?,
            None => 40,
        };
        Ok(LockRefreshConfig {
            api,
            catalog,
            credentials_dir,
            max,
            workflow: WORKFLOW.into(),
        })
    }
}

fn log(o: &mut Out, text: &str) {
    let _ = writeln!(o.out, "release-lock-refresh: {text}");
}

fn log_err(o: &mut Out, text: &str) {
    let _ = writeln!(o.err, "release-lock-refresh: {text}");
}

/// The token of the credentials directory, when one is configured and holds a non-empty `FORGEJO_TOKEN`.
fn token(cfg: &LockRefreshConfig) -> Option<String> {
    let dir = cfg.credentials_dir.as_ref()?;
    let raw = fs::read(dir.join("FORGEJO_TOKEN")).ok()?;
    if raw.is_empty() {
        return None;
    }
    let t = String::from_utf8_lossy(&raw)
        .trim_end_matches('\n')
        .to_string();
    if t.is_empty() { None } else { Some(t) }
}

/// One API call: the HTTP status as the old script printed it (`000` for a transport failure) and the body.
fn send(
    http: &dyn Http,
    method: Method,
    url: &str,
    token: Option<&str>,
    body: Option<&Value>,
) -> (String, Vec<u8>) {
    let mut req = Request::new(method, url);
    if let Some(t) = token {
        req = req.header("Authorization", format!("token {t}"));
    }
    if let Some(b) = body {
        req = req.json(b);
    }
    match http.send(&req) {
        Ok(r) => (r.status.to_string(), r.body),
        Err(_) => ("000".to_string(), Vec::new()),
    }
}

fn valid_repo(repo: &str) -> bool {
    names::owner_repo(repo) && repo.split('/').all(|c| c != "." && c != "..")
}

/// Every repository the credential can see: `full_name` and its default branch, archived and empty ones left
/// out. Paginates 50 at a time, up to 40 pages.
fn all_repos(
    http: &dyn Http,
    cfg: &LockRefreshConfig,
    token: Option<&str>,
    o: &mut Out,
) -> Result<Vec<(String, String)>, ()> {
    let mut repos = Vec::new();
    let mut page = 1usize;
    loop {
        let url = format!(
            "{}/repos/search?archived=false&limit=50&page={page}",
            cfg.api
        );
        let (code, body) = send(http, Method::Get, &url, token, None);
        if code != "200" {
            log_err(
                o,
                &format!("the repository search answered {code} (page {page})"),
            );
            return Err(());
        }
        // A body without its list is not "no repositories": nothing would be dispatched and nothing said.
        let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let Some(data) = v.get("data").and_then(Value::as_array) else {
            log_err(
                o,
                &format!("the repository search answered no list (page {page})"),
            );
            return Err(());
        };
        let count = data.len();
        for entry in data {
            if entry.get("archived").and_then(Value::as_bool) == Some(true)
                || entry.get("empty").and_then(Value::as_bool) == Some(true)
            {
                continue;
            }
            let Some(full_name) = entry.get("full_name").and_then(Value::as_str) else {
                continue;
            };
            let branch = entry
                .get("default_branch")
                .and_then(Value::as_str)
                .unwrap_or("main");
            repos.push((full_name.to_string(), branch.to_string()));
        }
        if count < 50 {
            return Ok(repos);
        }
        page += 1;
        if page > 40 {
            log_err(o, "the repository search has more than 40 pages: stopping");
            return Ok(repos);
        }
    }
}

/// The crate names the release catalog names for `repo`, and the same names joined with spaces.
fn catalog_crates(path: &Path, repo: &str) -> (Vec<String>, String) {
    let Some(text) = fs::read_to_string(path).ok() else {
        return (Vec::new(), String::new());
    };
    let Ok(v) = serde_json::from_str::<Value>(&text) else {
        return (Vec::new(), String::new());
    };
    let crates: Vec<String> = v
        .get("repos")
        .and_then(|repos| repos.get(repo))
        .and_then(|entry| entry.get("crates"))
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|c| c.get("name").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let joined = crates.join(" ");
    (crates, joined)
}

/// Whether `lock` (a root `Cargo.lock`) depends on the repository named `repo_name`: a `git+` source line whose
/// URL holds `/<repo_name>` or `/<repo_name>.git` immediately followed by `?`, `#` or the closing quote (so a
/// repository whose name merely contains it does not match), or a registry package of one of the crate names.
fn lock_depends(lock: &str, repo_name: &str, crates: &[String]) -> bool {
    let needle = format!("/{repo_name}");
    for line in lock.lines() {
        let Some(rest) = line.strip_prefix("source = \"git+") else {
            continue;
        };
        // only the quoted source string itself may hold the repository name
        let quoted = rest.split('"').next().unwrap_or(rest).len();
        let mut from = 0usize;
        while from < rest.len() {
            let Some(pos) = rest[from..].find(&needle) else {
                break;
            };
            let mut after = from + pos + needle.len();
            if rest[after..].starts_with(".git") {
                after += ".git".len();
            }
            if after <= quoted && matches!(rest[after..].chars().next(), Some('?' | '#' | '"')) {
                return true;
            }
            from += pos + 1;
        }
    }
    crates
        .iter()
        .any(|c| lock.contains(&format!("name = \"{c}\"")))
}

/// Handle one `OWNER/REPO TAG` request: dispatch the lock refresh in every dependent, up to the cap. `false`
/// when something could not be listed, read or dispatched, so a dependent may have been left out; nothing is
/// repeated.
pub fn handle_one(
    http: &dyn Http,
    cfg: &LockRefreshConfig,
    repo: &str,
    tag: &str,
    o: &mut Out,
) -> bool {
    if !valid_repo(repo) {
        log(o, "refused: the repository name has an unexpected shape");
        return true;
    }
    if !names::tag(tag) {
        log(o, "refused: the tag has an unexpected shape");
        return true;
    }
    let repo_name = repo.split_once('/').map(|(_, n)| n).unwrap_or(repo);
    let token = token(cfg);
    let token = token.as_deref();

    // 1. a Rust crate: the released repository is in the credential's list, and its Cargo.toml is there
    let repos = match all_repos(http, cfg, token, o) {
        Ok(repos) => repos,
        Err(()) => {
            log(
                o,
                &format!("{repo} {tag}: the repositories could not be listed; nothing dispatched"),
            );
            return false;
        }
    };
    let Some(branch) = repos
        .iter()
        .find(|(full_name, _)| full_name == repo)
        .map(|(_, branch)| branch.clone())
    else {
        log(
            o,
            &format!(
                "{repo} {tag}: the credential does not see this repository; nothing dispatched"
            ),
        );
        return true;
    };
    let (code, _) = send(
        http,
        Method::Get,
        &format!("{}/repos/{repo}/raw/Cargo.toml?ref={branch}", cfg.api),
        token,
        None,
    );
    if code == "404" {
        log(
            o,
            &format!(
                "{repo} {tag}: no Cargo.toml on {branch} ({code}): not a crate, nothing to refresh"
            ),
        );
        return true;
    }
    if code != "200" {
        log_err(
            o,
            &format!(
                "{repo} {tag}: Cargo.toml on {branch} unreadable ({code}); nothing dispatched"
            ),
        );
        return false;
    }
    let (crates, package) = catalog_crates(&cfg.catalog, repo);

    // 2. the dependents, 3. the dispatch, 4. the cap
    let mut dispatched = 0usize;
    let mut skipped = 0usize;
    let mut complete = true;
    for (cand, cbranch) in &repos {
        if cand == repo {
            continue;
        }
        let (code, body) = send(
            http,
            Method::Get,
            &format!("{}/repos/{cand}/raw/Cargo.lock?ref={cbranch}", cfg.api),
            token,
            None,
        );
        if code == "404" {
            continue;
        }
        if code != "200" {
            log_err(
                o,
                &format!("{repo} {tag}: {cand}: Cargo.lock unreadable ({code}): not dispatched"),
            );
            complete = false;
            continue;
        }
        let lock = String::from_utf8_lossy(&body);
        if !lock_depends(&lock, repo_name, &crates) {
            continue;
        }
        if dispatched >= cfg.max {
            skipped += 1;
            log(
                o,
                &format!(
                    "{repo} {tag}: {cand} depends on it; over the cap of {}, left to its release preflight",
                    cfg.max
                ),
            );
            continue;
        }
        let payload = json!({"ref": cbranch, "inputs": {"package": package}});
        let (code, _) = send(
            http,
            Method::Post,
            &format!(
                "{}/repos/{cand}/actions/workflows/{}/dispatches",
                cfg.api, cfg.workflow
            ),
            token,
            Some(&payload),
        );
        match code.as_str() {
            "200" | "201" | "204" => {
                log(
                    o,
                    &format!("{repo} {tag}: {cand}: {} dispatched ({code})", cfg.workflow),
                );
                dispatched += 1;
            }
            "404" => log(
                o,
                &format!(
                    "{repo} {tag}: {cand} depends on it; no {} there yet (404): not re-rendered",
                    cfg.workflow
                ),
            ),
            _ => {
                log(
                    o,
                    &format!("{repo} {tag}: {cand}: dispatch HTTP {code} (not repeated)"),
                );
                complete = false;
            }
        }
    }
    log(
        o,
        &format!("{repo} {tag}: {dispatched} dependent(s) dispatched, {skipped} over the cap"),
    );
    complete
}

/// The spool runner: handle every request in `spool_dir` once, in sorted order. Each file is deleted as it is
/// read (handled once), a request without a repository and a tag is dropped.
pub fn run_spool(http: &dyn Http, cfg: &LockRefreshConfig, spool_dir: &Path, o: &mut Out) -> i32 {
    let mut paths: Vec<PathBuf> = match fs::read_dir(spool_dir) {
        Ok(entries) => entries.filter_map(Result::ok).map(|e| e.path()).collect(),
        Err(e) => {
            log_err(o, &format!("the spool could not be read: {e}"));
            return 1;
        }
    };
    paths.sort();
    let mut count = 0usize;
    let mut status = 0;
    for path in paths {
        if !path.is_file() {
            continue;
        }
        // A request that cannot be read stays for the next run; bytes that are no text are a
        // malformed request, dropped like any other.
        let text = match fs::read(&path) {
            Ok(bytes) => String::from_utf8(bytes).unwrap_or_default(),
            Err(e) => {
                log_err(o, &format!("a request could not be read: {e}"));
                status = 1;
                continue;
            }
        };
        let first_line = text.lines().next().unwrap_or("");
        let mut words = first_line.split_whitespace();
        let (repo, tag) = (words.next(), words.next());
        let _ = fs::remove_file(&path); // handled once
        count += 1;
        match (repo, tag) {
            (Some(repo), Some(tag)) => {
                if !handle_one(http, cfg, repo, tag, o) {
                    status = 1;
                }
            }
            _ => log(o, "a request without a repository and a tag was dropped"),
        }
    }
    log(o, &format!("{count} request(s) handled"));
    status
}

#[cfg(test)]
mod lock_tests {
    use super::lock_depends;

    #[test]
    fn a_git_source_counts_with_and_without_dot_git() {
        let source = |url: &str| format!("source = \"git+https://git.example/o/{url}\"\n");
        for url in [
            "tool.git?branch=main#1",
            "tool.git#1",
            "tool?branch=main#1",
            "tool#1",
            "tool",
        ] {
            assert!(lock_depends(&source(url), "tool", &[]), "{url}");
        }
        for url in [
            "tool-extra?branch=main#1",
            "tool.github#1",
            "tool/sub#1",
            "a-tool#1",
        ] {
            assert!(!lock_depends(&source(url), "tool", &[]), "{url}");
        }
    }
}
