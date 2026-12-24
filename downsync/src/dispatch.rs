//! The downsync receiver's dispatch command.
//!
//! ONE entry, two forms told apart by the number of arguments. Both end in the same fan-out: find the downstreams that
//! declare the repository of the event as their upstream and dispatch their `upstream-sync.yml` with the exact upstream commit.
//!
//! * 5 arguments `REPOSITORY COMMIT WORKFLOW REF ACTION`: a successful run of the workflow `ci.yml` on main of some repository.
//! * 2 arguments `REPOSITORY TAG`: a published release; the tag is resolved to its commit by the forge (anonymously first,
//!   then with the dispatch token) and THAT commit is dispatched.
//!
//! A refused request exits 2. A dispatch that was owed and not made exits 1: a dispatch the forge did not accept, no
//! token, or a catalog, declaration or tag that could not be read. One log line per decision. A failed dispatch is not
//! repeated here: `catch-up` (the daily run), the next green upstream commit or a manual dispatch makes it up.

use std::io::Write;
use std::path::PathBuf;

use cidf::http::{Http, Method, Request};
use serde_json::{Value, json};

use crate::names;
use crate::required;

/// The transport sets this user agent (`Settings::user_agent`); the old script sent `corbet-downsync/1` with every call.
pub const USER_AGENT: &str = "corbet-downsync/1";

/// What the old script took from its environment.
#[derive(Clone, Debug)]
pub struct Config {
    /// `DOWNSYNC_DOWNSTREAMS`: the catalog file (JSON: `{"downstreams": ["owner/repo", ...]}`).
    pub catalog: PathBuf,
    /// `DOWNSYNC_API`: the Forgejo API base.
    pub api: String,
    /// `DOWNSYNC_FORGE_HOSTS`: the primary forge's URL prefixes, each ending in `/`.
    pub forge_hosts: Vec<String>,
    /// `CREDENTIALS_DIRECTORY`: holds `dispatch_token`.
    pub credentials: PathBuf,
    /// `DOWNSYNC_WORKFLOW`: the workflow file to dispatch.
    pub workflow: String,
}

impl Config {
    /// `DOWNSYNC_FORGE_HOSTS` split on commas, entries trimmed, empty entries dropped, a `/` appended where missing.
    pub fn forge_hosts_from(value: &str) -> Vec<String> {
        value
            .split(',')
            .map(str::trim)
            .filter(|e| !e.is_empty())
            .map(|e| {
                if e.ends_with('/') {
                    e.to_string()
                } else {
                    format!("{e}/")
                }
            })
            .collect()
    }

    pub fn from_env() -> Result<Config, String> {
        Self::from_lookup(&|n| std::env::var(n).ok())
    }

    /// `from_env` with the environment replaced by a lookup (a test needs no process environment).
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Config, String> {
        let r = &required::DOWNSYNC_DOWNSTREAMS;
        let catalog = get(r.name)
            .ok_or_else(|| format!("{}: {}", required::DOWNSYNC_DOWNSTREAMS.name, r.what))?;
        let r = &required::DOWNSYNC_API;
        let api = get(r.name)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| format!("{}: {}", required::DOWNSYNC_API.name, r.what))?;
        let r = &required::DOWNSYNC_FORGE_HOSTS;
        let forge_hosts = Self::forge_hosts_from(&get(r.name).unwrap_or_default());
        if forge_hosts.is_empty() {
            return Err(format!(
                "{}: {}",
                required::DOWNSYNC_FORGE_HOSTS.name,
                r.what
            ));
        }
        let r = &required::CREDENTIALS_DIRECTORY;
        let credentials = get(r.name)
            .ok_or_else(|| format!("{}: {}", required::CREDENTIALS_DIRECTORY.name, r.what))?;
        Ok(Config {
            catalog: catalog.into(),
            api,
            forge_hosts,
            credentials: credentials.into(),
            workflow: get("DOWNSYNC_WORKFLOW")
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "upstream-sync.yml".into()),
        })
    }
}

/// The two output streams: the log (stdout) and the refusals and token notice (stderr).
pub struct Out<'a> {
    pub out: &'a mut dyn Write,
    pub err: &'a mut dyn Write,
}

impl Out<'_> {
    /// A line on stderr as it is (the wrappers' own messages).
    pub fn log_err_raw(&mut self, text: &str) {
        let _ = writeln!(self.err, "{text}");
    }
    pub(crate) fn log_raw(&mut self, text: &str) {
        let _ = writeln!(self.out, "{text}");
    }
    fn log(&mut self, text: &str) {
        let _ = writeln!(self.out, "downsync: {text}");
    }
    fn log_err(&mut self, text: &str) {
        let _ = writeln!(self.err, "downsync: {text}");
    }
}

/// One API call: the HTTP status as the old script printed it (`000` for a transport failure) and the body.
struct Call<'a> {
    http: &'a dyn Http,
    token: Option<&'a str>,
}

impl Call<'_> {
    fn send(
        &self,
        method: Method,
        url: &str,
        data: Option<&Value>,
        anonymous: bool,
    ) -> (String, Vec<u8>) {
        let mut req = Request::new(method, url);
        if !anonymous && let Some(t) = self.token {
            req = req.header("Authorization", format!("token {t}"));
        }
        if let Some(d) = data {
            // `jq -n ... > file` wrote the JSON pretty-printed with a final newline, and curl sent the file as it was.
            let mut text = serde_json::to_string_pretty(d).unwrap_or_default();
            text.push('\n');
            req = req.bytes("application/json", text.into_bytes());
        }
        match self.http.send(&req) {
            Ok(r) => (r.status.to_string(), r.body),
            Err(_) => ("000".to_string(), Vec::new()),
        }
    }
}

fn first12(s: &str) -> &str {
    s.get(..12).unwrap_or(s)
}

pub(crate) fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Run the command; the exit code (2 for a refused request, 1 for an owed dispatch that was not made, 0 otherwise).
pub fn run(http: &dyn Http, cfg: &Config, args: &[String], o: &mut Out) -> i32 {
    // 1. the shape of the arguments
    let refuse = |o: &mut Out, why: &str| {
        let _ = writeln!(o.err, "downsync: refused: {why}");
        2
    };
    let (release, event_repo, tag, mut commit) = match args.len() {
        5 => {
            let (repo, commit, workflow, git_ref, action) =
                (&args[0], &args[1], &args[2], &args[3], &args[4]);
            if !names::owner_repo(repo) {
                return refuse(o, "the repository name has an unexpected shape");
            }
            if !names::commit(commit) {
                return refuse(o, "the commit is not 40 hex characters");
            }
            if workflow != "ci.yml" {
                return refuse(o, "not the ci workflow");
            }
            if git_ref != "main" {
                return refuse(o, "not main");
            }
            if action != "success" {
                return refuse(o, "not a success");
            }
            (false, repo.clone(), String::new(), commit.clone())
        }
        2 => {
            if !names::owner_repo(&args[0]) {
                return refuse(o, "the repository name has an unexpected shape");
            }
            if !names::tag(&args[1]) {
                return refuse(o, "the tag has an unexpected shape");
            }
            (true, args[0].clone(), args[1].clone(), String::new())
        }
        n => {
            return refuse(
                o,
                &format!("expected 5 arguments (a ci event) or 2 (a release), got {n}"),
            );
        }
    };

    let token_file = cfg.credentials.join("dispatch_token");
    let token = match std::fs::read(&token_file) {
        Ok(raw) if !raw.is_empty() => String::from_utf8_lossy(&raw)
            .trim_end_matches('\n')
            .to_string(),
        _ => {
            let what = if release {
                tag.clone()
            } else {
                first12(&commit).to_string()
            };
            o.log_err(&format!(
                "no dispatch token: nothing dispatched for {event_repo} {what}"
            ));
            return 1;
        }
    };
    let api = &cfg.api;
    let call = Call {
        http,
        token: Some(&token),
    };
    let event_key = event_repo.to_ascii_lowercase();

    if release {
        o.log(&format!("release {event_repo} {tag}"));
    } else {
        o.log(&format!(
            "event {event_repo} {} (ci success on main)",
            first12(&commit)
        ));
    }

    // 1. Which enrolled downstreams follow the repository of the event?
    let mut failed = false;
    let downstreams = downstreams(&cfg.catalog).unwrap_or_else(|| {
        o.log("the catalog is unreadable, nothing dispatched");
        failed = true;
        Vec::new()
    });
    let mut followers = Vec::new();
    for downstream in &downstreams {
        if !names::owner_repo(downstream) {
            o.log("catalog entry with an unexpected shape skipped");
            continue;
        }
        let (status, body) = call.send(
            Method::Get,
            &format!("{api}/repos/{downstream}/raw/ccvl-downstream.json?ref=main"),
            None,
            false,
        );
        if status != "200" {
            o.log(&format!(
                "downstream {downstream}: declaration unreadable (HTTP {status}), skipped"
            ));
            // 404 is an answer (no declaration); anything else may hide a follower
            failed |= status != "404";
            continue;
        }
        let upstream = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| {
                v.pointer("/upstream/url")
                    .filter(|u| !matches!(u, Value::Null | Value::Bool(false)))
                    .map(plain)
            })
            .map(|u| names::normalise(&u, &cfg.forge_hosts))
            .unwrap_or_default();
        if upstream.is_empty() {
            o.log(&format!(
                "downstream {downstream}: declares no upstream url, skipped"
            ));
            continue;
        }
        if upstream != event_key {
            o.log(&format!(
                "downstream {downstream}: follows {upstream}, not {event_key}"
            ));
            continue;
        }
        followers.push(downstream.clone());
    }

    // 2. A release names a tag; the commit to dispatch is the tag's. Only asked when somebody follows. A public upstream
    // answers anyone; the dispatch token is the fallback.
    if release && !followers.is_empty() {
        let url = format!("{api}/repos/{event_repo}/tags/{tag}");
        let (mut status, mut body) = call.send(Method::Get, &url, None, true);
        if status != "200" {
            (status, body) = call.send(Method::Get, &url, None, false);
        }
        if status != "200" {
            o.log(&format!("release {event_repo} {tag}: the tag is unreadable (HTTP {status}), nothing dispatched"));
            return 1;
        }
        let sha = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| {
                v.pointer("/commit/sha")
                    .filter(|u| !matches!(u, Value::Null | Value::Bool(false)))
                    .map(plain)
            })
            .unwrap_or_default();
        if !names::commit(&sha) {
            o.log(&format!("release {event_repo} {tag}: the forge named no commit for the tag, nothing dispatched"));
            return 1;
        }
        commit = sha;
        o.log(&format!(
            "release {event_repo} {tag} is commit {}",
            first12(&commit)
        ));
    }

    // 3. Dispatch.
    for downstream in &followers {
        let body = json!({"ref": "main", "inputs": {"upstream_commit": commit}});
        let (status, _) = call.send(
            Method::Post,
            &format!(
                "{api}/repos/{downstream}/actions/workflows/{}/dispatches",
                cfg.workflow
            ),
            Some(&body),
            false,
        );
        match status.as_str() {
            "200" | "201" | "204" => o.log(&format!("downstream {downstream}: dispatch {status}")),
            "404" => o.log(&format!(
                "downstream {downstream}: dispatch 404 (workflow not present yet)"
            )),
            _ => {
                failed = true;
                o.log(&format!(
                    "downstream {downstream}: dispatch HTTP {status} (not repeated)"
                ));
            }
        }
    }
    if release {
        o.log(&format!(
            "release {tag} of {event_repo}: {} downstream(s) follow it",
            followers.len()
        ));
    } else {
        o.log(&format!(
            "event {event_repo} {}: {} downstream(s) follow it",
            first12(&commit),
            followers.len()
        ));
    }
    i32::from(failed)
}

/// The downstreams of a catalog file; `None` when it is not one.
pub(crate) fn downstreams(catalog: &std::path::Path) -> Option<Vec<String>> {
    std::fs::read_to_string(catalog)
        .ok()
        .and_then(|t| serde_json::from_str::<Value>(&t).ok())
        .and_then(|v| {
            v.get("downstreams")
                .and_then(Value::as_array)
                .map(|a| a.iter().map(plain).collect())
        })
}
