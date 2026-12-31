//! Ported from the configuration repository's `scripts/downsync-enroll.test.py` (the same cases, the same numbers): discovery, apply,
//! the unattended `apply --only` + `prune`, check and the command line, against an in-process fake forge behind
//! cidf's `Http` and a stub `sops` script. Tokens are real in the sense that matters: a repository-limited
//! token reads exactly its repositories. Synthetic names only; token-like values are assembled at run time.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cidf::http::{Http, Method, Request, Response};
use cidf::url;
use downsync::dispatch::Config as DispatchConfig;
use downsync::enroll::{
    self, DRIFT_EXIT, Enroller, FileCatalog, FileStore, SopsStore, Store, renders_catalog,
};
use downsync::hook::{self, Paths};
use serde_json::{Value, json};

fn assembled(parts: &[&str]) -> String {
    parts.concat()
}

fn password() -> String {
    assembled(&["admin-", "password-", "value"])
}
fn admin_token() -> String {
    assembled(&["admin-", "read-", "token-", "value"])
}
fn user_name() -> String {
    assembled(&["enroll-", "admin"])
}

const API: &str = "https://forge.example/api/v1";
const CATALOG_REPO: &str = "example-org/example-config";
const APP: &str = "org-a/repo-1";
const SECOND: &str = "org-a/repo-2";
const QUEUE: &str = "queue/downsync/enroll";
const CATALOG_PATH: &str = "configs/ci/downsync.json";

fn declaration(url: &str) -> String {
    json!({
        "schema_version": 1,
        "upstream": {"remote": "upstream", "branch": "main", "url": url},
        "allowed_paths": [],
    })
    .to_string()
}

fn upstream_url() -> String {
    "https://git.example/org-b/upstream-cli.git".into()
}

#[derive(Clone, Debug)]
struct TokenRec {
    scopes: Vec<String>,
    repos: Vec<String>, // full names
}

struct WorldState {
    repos: BTreeMap<String, Value>,
    files: HashMap<String, String>,
    tokens: BTreeMap<String, TokenRec>,
    values: HashMap<String, TokenRec>,
    minted: Vec<(Value, String)>,
    deleted: Vec<String>,
    requests: Vec<(String, String, String)>,
    broaden: bool,
    leak: bool,
    branches: BTreeMap<String, BTreeMap<String, String>>,
    commits: Vec<Value>,
    vanish_after: HashMap<String, usize>,
    raw_reads: Vec<String>,
}

struct World {
    state: Mutex<WorldState>,
    clock: AtomicUsize,
}

impl World {
    fn new() -> World {
        let mut branches = BTreeMap::new();
        let mut main = BTreeMap::new();
        main.insert(CATALOG_PATH.into(), renders_catalog(&[]));
        branches.insert("main".into(), main);
        World {
            state: Mutex::new(WorldState {
                repos: BTreeMap::new(),
                files: HashMap::new(),
                tokens: BTreeMap::new(),
                values: HashMap::new(),
                minted: Vec::new(),
                deleted: Vec::new(),
                requests: Vec::new(),
                broaden: false,
                leak: false,
                branches,
                commits: Vec::new(),
                vanish_after: HashMap::new(),
                raw_reads: Vec::new(),
            }),
            clock: AtomicUsize::new(1000),
        }
    }

    fn now(&self) -> i64 {
        self.clock.fetch_add(1, Ordering::SeqCst) as i64
    }

    fn add(&self, full: &str, private: bool, declares: Option<String>) {
        self.add_extra(full, private, declares, &[]);
    }

    fn add_extra(
        &self,
        full: &str,
        private: bool,
        declares: Option<String>,
        extra: &[(&str, Value)],
    ) {
        let mut rec = json!({
            "full_name": full,
            "private": private,
            "empty": false,
            "archived": false,
            "mirror": false,
            "default_branch": "main",
        });
        for (k, v) in extra {
            rec[k] = v.clone();
        }
        let mut s = self.state.lock().unwrap();
        s.repos.insert(full.into(), rec);
        if let Some(text) = declares {
            s.files.insert(full.into(), text);
        }
    }

    fn populate(&self) {
        self.add(APP, true, Some(declaration(&upstream_url())));
        self.add("org-b/upstream-cli", true, None);
        self.add("example-org/secrets", true, None);
        self.add(CATALOG_REPO, true, None);
        self.add("someone/public-thing", false, None);
        self.add_extra(
            "org-c/mirror-of-downstream",
            true,
            Some(declaration(&upstream_url())),
            &[("mirror", json!(true))],
        );
        self.add_extra(
            "org-c/old-downstream",
            true,
            Some(declaration(&upstream_url())),
            &[("archived", json!(true))],
        );
        self.add("org-c/broken", true, Some("{not json".into()));
        self.add(
            "org-c/no-url",
            true,
            Some(json!({"schema_version": 1}).to_string()),
        );
    }

    fn token_body(name: &str, rec: &TokenRec) -> Value {
        json!({
            "name": name,
            "scopes": rec.scopes,
            "repositories": rec.repos.iter().map(|full| {
                let (_owner, repo) = full.split_once('/').unwrap_or((full.as_str(), ""));
                json!({"name": repo, "full_name": full})
            }).collect::<Vec<_>>(),
        })
    }
}

fn parse_url(raw: &str) -> (String, Vec<(String, String)>) {
    let (_, rest) = raw.split_once("://").unwrap_or(("", raw));
    let path_start = rest.find('/').unwrap_or(rest.len());
    let target = &rest[path_start..];
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (
            p.to_string(),
            q.split('&')
                .filter(|s| !s.is_empty())
                .map(|kv| {
                    let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
                    (url::decode(k), url::decode(v))
                })
                .collect(),
        ),
        None => (target.to_string(), Vec::new()),
    };
    (path, query)
}

fn query_get<'a>(query: &'a [(String, String)], key: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

impl Http for World {
    fn send(&self, r: &Request) -> cidf::Result<Response> {
        let (path_part, query) = parse_url(&r.url);
        let path = path_part
            .strip_prefix("/api/v1")
            .unwrap_or(&path_part)
            .to_string();
        let auth = r
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        let kind = auth.split(' ').next().unwrap_or("").to_string();
        let body: Value = r
            .body
            .as_ref()
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(Value::Null);
        let mut s = self.state.lock().unwrap();
        s.requests
            .push((r.method.as_str().into(), path.clone(), kind.clone()));

        let reply = |status: u16, value: Value| -> cidf::Result<Response> {
            Ok(Response {
                status,
                headers: vec![],
                body: value.to_string().into_bytes(),
                url: r.url.clone(),
            })
        };
        let reply_raw = |status: u16, bytes: Vec<u8>| -> cidf::Result<Response> {
            Ok(Response {
                status,
                headers: vec![],
                body: bytes,
                url: r.url.clone(),
            })
        };

        // Token endpoints: Basic only.
        if path.starts_with("/users/") && path.contains("/tokens") {
            if kind != "Basic" {
                return reply(401, json!({}));
            }
            return match r.method {
                Method::Get => {
                    let list: Vec<Value> = s
                        .tokens
                        .iter()
                        .map(|(name, rec)| World::token_body(name, rec))
                        .collect();
                    reply(200, json!(list))
                }
                Method::Post => {
                    let name = body
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let scopes: Vec<String> = body
                        .get("scopes")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    let mut limits: Vec<String> = body
                        .get("repositories")
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(|rec| {
                                    Some(format!(
                                        "{}/{}",
                                        rec.get("owner")?.as_str()?,
                                        rec.get("name")?.as_str()?
                                    ))
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    if s.broaden {
                        limits.push("example-org/secrets".into());
                    }
                    let value = format!("{:040x}", s.minted.len() + 7);
                    let rec = TokenRec {
                        scopes: scopes.clone(),
                        repos: limits,
                    };
                    s.tokens.insert(name.clone(), rec.clone());
                    s.values.insert(value.clone(), rec);
                    s.minted.push((body.clone(), value.clone()));
                    let mut out = World::token_body(&name, &s.tokens[&name]);
                    out["sha1"] = json!(value);
                    reply(201, out)
                }
                Method::Delete => {
                    let tail = path.rsplit('/').next().unwrap_or("");
                    let name = url::decode(tail);
                    s.deleted.push(name.clone());
                    if s.tokens.remove(&name).is_some() {
                        reply(204, Value::Null)
                    } else {
                        reply(404, json!({}))
                    }
                }
                _ => reply(405, json!({})),
            };
        }

        if kind != "token" {
            return reply(401, json!({}));
        }
        let token = auth.split(' ').nth(1).unwrap_or_default().to_string();

        if path == "/repos/search" && r.method == Method::Get {
            let page: usize = query_get(&query, "page")
                .and_then(|p| p.parse().ok())
                .unwrap_or(1);
            let all: Vec<Value> = s.repos.values().cloned().collect();
            let slice: Vec<Value> = all
                .iter()
                .skip((page.saturating_sub(1)) * 50)
                .take(50)
                .cloned()
                .collect();
            return reply(200, json!({"ok": true, "data": slice}));
        }

        if let Some(rest) = path.strip_prefix("/repos/")
            && let Some((full, _name)) = rest.split_once("/raw/")
            && r.method == Method::Get
        {
            if token != admin_token() {
                return reply(403, json!({}));
            }
            let name = rest.split_once("/raw/").map(|(_, n)| n).unwrap_or("");
            if name == enroll::DECLARATION
                && let Some(text) = s.files.get(full).cloned()
            {
                s.raw_reads.push(full.to_string());
                let count = s.raw_reads.iter().filter(|f| *f == full).count();
                if s.vanish_after.get(full) == Some(&count) {
                    s.files.remove(full);
                }
                return reply_raw(200, text.into_bytes());
            }
            return reply(404, json!({}));
        }

        let infra_prefix = format!("/repos/{CATALOG_REPO}");
        if path.starts_with(&infra_prefix) {
            let rest = &path[infra_prefix.len()..];
            let branch_of = |s: &WorldState, reference: &str| -> Option<String> {
                s.branches
                    .get(reference)
                    .and_then(|files| files.get(CATALOG_PATH))
                    .cloned()
            };
            if let Some(_f) = rest.strip_prefix("/contents/") {
                return match r.method {
                    Method::Get => {
                        let reference = query_get(&query, "ref").unwrap_or("main");
                        match branch_of(&s, reference) {
                            Some(text) => reply(
                                200,
                                json!({
                                    "content": url::base64(text.as_bytes()),
                                    "sha": fake_sha(&text),
                                }),
                            ),
                            None => reply(404, json!({})),
                        }
                    }
                    Method::Put => {
                        let branch = body
                            .get("branch")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if branch == "main" {
                            s.commits.push(json!({"branch": "main", "refused": true}));
                            return reply(403, json!({}));
                        }
                        let current = branch_of(&s, &branch);
                        let content = body
                            .get("content")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let text = url::base64_decode(content)
                            .map(|b| String::from_utf8_lossy(&b).into_owned())
                            .unwrap_or_default();
                        if current.as_deref().is_none_or(|c| {
                            body.get("sha").and_then(Value::as_str) != Some(fake_sha(c).as_str())
                        }) {
                            return reply(409, json!({}));
                        }
                        if let Some(files) = s.branches.get_mut(&branch) {
                            files.insert(CATALOG_PATH.into(), text);
                        }
                        s.commits.push(json!({
                            "branch": branch,
                            "path": CATALOG_PATH,
                            "message": body.get("message").cloned().unwrap_or_default(),
                            "author": body.get("author").cloned().unwrap_or_default(),
                            "committer": body.get("committer").cloned().unwrap_or_default(),
                        }));
                        reply(200, json!({"commit": {}}))
                    }
                    _ => reply(405, json!({})),
                };
            }
            if let Some(branch) = rest.strip_prefix("/branches/") {
                return match r.method {
                    Method::Get => {
                        if s.branches.contains_key(branch) {
                            reply(200, json!({}))
                        } else {
                            reply(404, json!({}))
                        }
                    }
                    Method::Delete => {
                        if s.branches.remove(branch).is_some() {
                            reply(204, Value::Null)
                        } else {
                            reply(404, json!({}))
                        }
                    }
                    _ => reply(405, json!({})),
                };
            }
            if rest == "/branches" && r.method == Method::Post {
                let new_branch = body
                    .get("new_branch_name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let old_ref = body
                    .get("old_ref")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if s.branches.contains_key(&new_branch) || !s.branches.contains_key(&old_ref) {
                    return reply(409, json!({}));
                }
                let copy = s.branches[&old_ref].clone();
                s.branches.insert(new_branch, copy);
                return reply(201, json!({}));
            }
            return reply(404, json!({}));
        }

        if let Some(full) = path.strip_prefix("/repos/")
            && r.method == Method::Get
        {
            if token == admin_token() {
                let rec = s.repos.get(full).cloned().unwrap_or(Value::Null);
                if rec.is_null() {
                    return reply(404, Value::Null);
                }
                return reply(200, rec);
            }
            let Some(record) = s.values.get(&token).cloned() else {
                return reply(401, json!({}));
            };
            if s.leak || record.repos.iter().any(|f| f == full) {
                let rec = s.repos.get(full).cloned().unwrap_or_else(|| json!({}));
                return reply(200, rec);
            }
            return reply(404, json!({}));
        }

        reply(404, json!({}))
    }
}

fn fake_sha(text: &str) -> String {
    // contents-API sha stand-in (the Python fake used a hex digest of the text)
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in text.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    format!("{h:016x}{h:016x}{:08x}", text.len())
}

static TEMP_N: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = TEMP_N.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "cidh-downsync-enroll-{tag}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Rig {
    world: Arc<World>,
    base: PathBuf,
    state_dir: PathBuf,
    catalog: PathBuf,
    secret: PathBuf,
    sops: PathBuf,
    sops_log: PathBuf,
    tmpfs: PathBuf,
    env: HashMap<String, String>,
}

fn fake_sops(log: &Path, tmpfs: &Path) -> String {
    format!(
        r#"#!/usr/bin/env python3
import json, os, stat, sys
args = sys.argv[1:]
LOG = {log:?}
TMPFS = {tmpfs:?}
if "--decrypt" in args:
    data = json.load(open(args[-1]))
    assert data.get("sealed") is True, "not a sealed file"
    json.dump(data["data"], sys.stdout)
elif "--encrypt" in args:
    source = args[-1]
    mode = stat.S_IMODE(os.stat(source).st_mode)
    directory = stat.S_IMODE(os.stat(os.path.dirname(source)).st_mode)
    call = {{"config": args[args.index("--config") + 1], "override": args[args.index("--filename-override") + 1],
            "source_dir_is_tmpfs_dir": os.path.dirname(source).startswith(TMPFS),
            "source_mode": oct(mode), "dir_mode": oct(directory), "types": [args[args.index("--input-type") + 1], args[args.index("--output-type") + 1]]}}
    open(LOG, "a").write(json.dumps(call) + "\n")
    json.dump({{"sealed": True, "data": json.load(open(source))}}, sys.stdout)
else:
    sys.exit(2)
"#,
        log = log.display().to_string(),
        tmpfs = tmpfs.display().to_string(),
    )
}

impl Rig {
    fn new() -> Rig {
        let base = temp_dir("rig");
        let tmpfs = base.join("tmpfs");
        let bin = base.join("bin");
        std::fs::create_dir_all(&tmpfs).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        let sops = bin.join("sops");
        std::fs::write(&sops, fake_sops(&base.join("sops.log"), &tmpfs)).unwrap();
        std::fs::set_permissions(&sops, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut env: HashMap<String, String> = HashMap::new();
        env.insert(
            "FAKE_SOPS_LOG".into(),
            base.join("sops.log").display().to_string(),
        );
        env.insert("DOWNSYNC_TMPDIR".into(), tmpfs.display().to_string());
        env.insert("SOPS".into(), sops.display().to_string());
        Rig {
            world: Arc::new(World::new()),
            base: base.clone(),
            state_dir: base.join("state"),
            catalog: base.join("downsync.json"),
            secret: base.join("downsync.yml"),
            sops,
            sops_log: base.join("sops.log"),
            tmpfs,
            env,
        }
    }

    fn enroller(&self) -> Enroller {
        Enroller::new(
            self.world.clone() as Arc<dyn Http>,
            API.into(),
            user_name(),
            &password(),
            &admin_token(),
            Box::new(SopsStore::new(
                self.secret.clone(),
                self.base.join("sops.yaml"),
                self.sops.display().to_string(),
                self.tmpfs.clone(),
            )),
            Box::new(FileCatalog::new(self.catalog.clone())),
            self.forge_hosts(),
            Duration::ZERO,
            Box::new({
                let w = self.world.clone();
                move || w.now()
            }),
        )
        .with_world(self.world.clone())
    }

    fn unit(&self) -> Enroller {
        self.enroller_unit()
    }

    fn enroller_unit(&self) -> Enroller {
        let w = self.world.clone();
        Enroller::new(
            self.world.clone() as Arc<dyn Http>,
            API.into(),
            user_name(),
            &password(),
            &admin_token(),
            Box::new(FileStore::new(self.state_dir.clone())),
            Box::new(enroll::InfraCatalog::new(
                self.world.clone() as Arc<dyn Http>,
                API.into(),
                &admin_token(),
                CATALOG_REPO.into(),
                QUEUE.into(),
                "Example Maintainer".into(),
                "maint@example.invalid".into(),
            )),
            self.forge_hosts(),
            Duration::ZERO,
            Box::new(move || w.now()),
        )
        .with_world(self.world.clone())
    }

    fn forge_hosts(&self) -> Vec<String> {
        vec![
            "https://git.example/".into(),
            "https://forge.example/".into(),
        ]
    }

    fn unit_state(&self) -> Option<Value> {
        FileStore::new(self.state_dir.clone()).read().unwrap()
    }

    fn state(&self) -> Option<Value> {
        if !self.secret.exists() {
            return None;
        }
        let text = std::fs::read_to_string(&self.secret).ok()?;
        let v: Value = serde_json::from_str(&text).ok()?;
        v.get("data").cloned()
    }

    fn sops_calls(&self) -> Vec<Value> {
        match std::fs::read_to_string(&self.sops_log) {
            Ok(text) => text
                .lines()
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn run_lines<F: FnOnce(&mut Vec<u8>) -> Result<T, String>, T>(
        f: F,
    ) -> (Result<T, String>, Vec<Value>, String) {
        let mut out: Vec<u8> = Vec::new();
        let result = f(&mut out);
        let text = String::from_utf8_lossy(&out).into_owned();
        let lines: Vec<Value> = text
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect();
        (result, lines, text)
    }
}

fn catalog_of(world: &World, branch: &str) -> Vec<String> {
    let s = world.state.lock().unwrap();
    let text = &s.branches[branch][CATALOG_PATH];
    let v: Value = serde_json::from_str(text).unwrap();
    v["downstreams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect()
}

// ---------- Discovery ----------

#[test]
fn discovery_only_valid_declarations_on_live_default_branches_count() {
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    let (declared, problems) = e.discover().unwrap();
    let _ = &mut out;
    let map: BTreeMap<String, String> = declared.into_iter().collect();
    assert_eq!(
        map,
        BTreeMap::from([(APP.to_string(), "org-b/upstream-cli".to_string())])
    );
    let mut repos: Vec<String> = problems
        .iter()
        .filter_map(|p| p.get("repository").and_then(Value::as_str))
        .map(str::to_string)
        .collect();
    repos.sort();
    assert_eq!(repos, ["org-c/broken", "org-c/no-url"]);
}

#[test]
fn discovery_both_spellings_and_cases_of_the_upstream_url_normalise() {
    let hosts = vec![
        "https://git.example/".to_string(),
        "https://forge.example/".to_string(),
    ];
    for url in [
        "https://git.example/Org-B/Upstream-CLI.git",
        "https://forge.example/org-b/upstream-cli",
        "https://git.example/org-b/upstream-cli/",
    ] {
        assert_eq!(
            enroll::names_normalise(url, &hosts),
            "org-b/upstream-cli",
            "{url}"
        );
    }
    assert_eq!(
        enroll::names_normalise("https://github.com/org-b/upstream-cli.git", &hosts),
        "https://github.com/org-b/upstream-cli"
    );
}

// ---------- Apply ----------

#[test]
fn apply_a_fresh_enrollment_makes_one_limited_token_stores_it_and_leaks_nothing() {
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let (result, lines, text) = Rig::run_lines(|out| e.apply(out));
    result.unwrap();
    let s = rig.world.state.lock().unwrap();
    assert_eq!(s.minted.len(), 1);
    let (body, _value) = &s.minted[0];
    assert_eq!(body["name"], "downsync-dispatch-1000");
    assert_eq!(body["scopes"], json!(["write:repository"]));
    assert_eq!(
        body["repositories"],
        json!([{"owner": "org-a", "name": "repo-1"}])
    );
    assert!(
        !body.to_string().contains("expiry"),
        "no expiry is ever asked for"
    );
    drop(s);
    let state = rig.state().unwrap();
    assert_eq!(state["repositories"], json!([APP]));
    let secret_value = state["webhook_secret"].as_str().unwrap().to_string();
    assert!(secret_value.len() == 64 && secret_value.bytes().all(|b| b.is_ascii_hexdigit()));
    let catalog: Value =
        serde_json::from_str(&std::fs::read_to_string(&rig.catalog).unwrap()).unwrap();
    assert_eq!(catalog, json!({"schema": 1, "downstreams": [APP]}));
    let calls = rig.sops_calls();
    let call = &calls[0];
    assert_eq!(call["source_dir_is_tmpfs_dir"], true);
    assert_eq!(call["source_mode"], "0o600");
    assert_eq!(call["dir_mode"], "0o700");
    assert_eq!(call["types"], json!(["json", "yaml"]));
    assert_eq!(call["override"], rig.secret.display().to_string());
    assert_eq!(
        std::fs::read_dir(&rig.tmpfs).unwrap().count(),
        0,
        "no plaintext is left behind"
    );
    let token_value = state["dispatch_token"].as_str().unwrap().to_string();
    for secret in [password(), admin_token(), token_value, secret_value] {
        assert!(!text.contains(&secret), "a secret leaked into the output");
    }
    assert_eq!(lines.last().unwrap()["state"], "enrolled");
    assert_eq!(lines.last().unwrap()["webhook_secret"], "generated");
    let s = rig.world.state.lock().unwrap();
    for (_method, path, kind) in &s.requests {
        assert_eq!(kind == "Basic", path.contains("/tokens"), "{path} {kind}");
    }
}

#[test]
fn apply_a_second_run_changes_nothing() {
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    e.apply(&mut out).unwrap();
    let snapshot = |rig: &Rig| {
        let counts = {
            let s = rig.world.state.lock().unwrap();
            (s.minted.len(), s.deleted.clone())
        };
        (
            counts.0,
            counts.1,
            std::fs::read_to_string(&rig.secret).unwrap(),
            rig.sops_calls().len(),
        )
    };
    let before = snapshot(&rig);
    let mut out2: Vec<u8> = Vec::new();
    e.apply(&mut out2).unwrap();
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let after = snapshot(&rig);
    assert_eq!(before, after);
    assert_eq!(lines.last().unwrap()["state"], "enrolled");
    assert_eq!(lines.last().unwrap()["changed"], false);
}

#[test]
fn apply_a_new_downstream_replaces_the_token_after_the_secret_is_stored_and_keeps_the_hmac_secret()
{
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    e.apply(&mut out).unwrap();
    let hmac = rig.state().unwrap()["webhook_secret"]
        .as_str()
        .unwrap()
        .to_string();
    let old_token = rig.state().unwrap()["dispatch_token"]
        .as_str()
        .unwrap()
        .to_string();
    rig.world.add(
        SECOND,
        true,
        Some(declaration("https://forge.example/org-c/other.git")),
    );
    let mut out2: Vec<u8> = Vec::new();
    e.apply(&mut out2).unwrap();
    let state = rig.state().unwrap();
    assert_eq!(state["repositories"], json!([APP, SECOND]));
    assert_ne!(state["dispatch_token"].as_str().unwrap(), old_token);
    assert_eq!(
        state["webhook_secret"].as_str().unwrap(),
        hmac,
        "the HMAC secret is never regenerated behind the hook's back"
    );
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.tokens.keys().cloned().collect::<Vec<_>>(),
        ["downsync-dispatch-1001"],
        "exactly one token of ours remains"
    );
    assert_eq!(s.deleted, ["downsync-dispatch-1000"]);
    drop(s);
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["webhook_secret"], "kept");
    let catalog: Value =
        serde_json::from_str(&std::fs::read_to_string(&rig.catalog).unwrap()).unwrap();
    assert_eq!(catalog["downstreams"], state["repositories"]);
    assert!(!text.contains(state["dispatch_token"].as_str().unwrap()));
}

#[test]
fn apply_a_token_that_is_not_limited_is_deleted_and_nothing_is_stored() {
    let rig = Rig::new();
    rig.world.populate();
    rig.world.state.lock().unwrap().broaden = true;
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    let err = e.apply(&mut out).unwrap_err();
    assert!(err.contains("not limited"), "{err}");
    let s = rig.world.state.lock().unwrap();
    assert!(s.tokens.is_empty());
    drop(s);
    assert!(rig.state().is_none());
    assert!(!rig.catalog.exists());
}

#[test]
fn apply_a_token_that_reaches_outside_the_set_is_deleted_and_the_old_secret_survives() {
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    e.apply(&mut out).unwrap();
    let stored = std::fs::read_to_string(&rig.secret).unwrap();
    rig.world
        .add(SECOND, true, Some(declaration(&upstream_url())));
    rig.world.state.lock().unwrap().leak = true;
    let mut out2: Vec<u8> = Vec::new();
    let err = e.apply(&mut out2).unwrap_err();
    assert!(err.contains("outside the set"), "{err}");
    assert_eq!(std::fs::read_to_string(&rig.secret).unwrap(), stored);
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.tokens.keys().cloned().collect::<Vec<_>>(),
        ["downsync-dispatch-1000"],
        "the new token is gone, the working one stays"
    );
}

#[test]
fn apply_nothing_to_follow_means_no_token_at_all() {
    let rig = Rig::new();
    rig.world.populate();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    e.apply(&mut out).unwrap();
    rig.world.state.lock().unwrap().files.clear();
    let mut out2: Vec<u8> = Vec::new();
    e.apply(&mut out2).unwrap();
    let s = rig.world.state.lock().unwrap();
    assert!(s.tokens.is_empty());
    assert!(
        !s.minted.iter().any(|(b, _)| b["repositories"] == json!([])),
        "an empty repository list would not limit a token"
    );
    drop(s);
    let state = rig.state().unwrap();
    assert_eq!(state["dispatch_token"], "");
    assert_eq!(state["repositories"], json!([]));
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["token"], "none");
}

// ---------- Unattended ----------

fn unit_rig() -> Rig {
    let rig = Rig::new();
    rig.world.add(APP, true, Some(declaration(&upstream_url())));
    rig.world
        .add(SECOND, true, Some(declaration(&upstream_url())));
    rig.world.add("org-b/upstream-cli", true, None);
    rig.world.add("example-org/secrets", true, None);
    rig.world.add(CATALOG_REPO, true, None);
    rig
}

#[test]
fn unattended_the_event_of_a_new_downstream_mints_a_limited_token_into_unit_state_and_queues_the_catalog()
 {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let (body, value) = {
        let s = rig.world.state.lock().unwrap();
        assert_eq!(s.minted.len(), 1);
        s.minted[0].clone()
    };
    assert_eq!(body["name"], "downsync-dispatch-1000");
    assert_eq!(body["scopes"], json!(["write:repository"]));
    assert_eq!(
        body["repositories"],
        json!([{"owner": "org-a", "name": "repo-1"}])
    );
    let state = rig.unit_state().unwrap();
    assert_eq!(state["dispatch_token"].as_str().unwrap(), value);
    assert_eq!(state["token_name"], "downsync-dispatch-1000");
    assert_eq!(state["repositories"], json!([APP]));
    assert_eq!(
        std::fs::metadata(rig.state_dir.join("dispatch_token"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(&rig.state_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert!(rig.sops_calls().is_empty());
    assert!(!rig.secret.exists());
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP]);
    assert_eq!(catalog_of(&rig.world, "main"), Vec::<String>::new());
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.commits
            .iter()
            .map(|c| c["branch"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [QUEUE]
    );
    drop(s);
    let text = String::from_utf8_lossy(&out).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["catalog"], "queued");
    for secret in [password(), admin_token(), value] {
        assert!(!text.contains(&secret));
    }
}

#[test]
fn unattended_the_commit_is_the_enrolled_identity_and_carries_no_gate_trailer() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let s = rig.world.state.lock().unwrap();
    let commit = &s.commits[0];
    let identity = json!({"name": "Example Maintainer", "email": "maint@example.invalid"});
    assert_eq!(commit["author"], identity);
    assert_eq!(commit["committer"], identity);
    assert_eq!(commit["path"], CATALOG_PATH);
    let message = commit["message"].as_str().unwrap();
    assert!(
        !message.contains("Srv-Allow-Units"),
        "no host unit depends on the catalog any more"
    );
    let lower = message.to_ascii_lowercase();
    for word in ["co-authored", "generated", "claude", "anthropic"] {
        assert!(!lower.contains(word), "{word} in the commit message");
    }
}

#[test]
fn unattended_only_the_event_repository_is_read_and_the_forge_is_never_scanned() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let s = rig.world.state.lock().unwrap();
    let raw: BTreeSet<&str> = s.raw_reads.iter().map(String::as_str).collect();
    assert_eq!(raw, BTreeSet::from([APP]));
    let searches = s
        .requests
        .iter()
        .filter(|(_, p, _)| *p == "/repos/search")
        .count();
    assert_eq!(
        searches, 1,
        "one page of the search, for the proof that the token is limited"
    );
}

#[test]
fn unattended_a_second_downstream_extends_the_set_updates_the_same_ref_and_leaves_the_old_token_for_prune()
 {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    assert_eq!(
        rig.unit_state().unwrap()["repositories"],
        json!([APP, SECOND])
    );
    assert_eq!(
        rig.unit_state().unwrap()["token_name"],
        "downsync-dispatch-1001"
    );
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP, SECOND]);
    {
        let s = rig.world.state.lock().unwrap();
        let queue_refs: Vec<&String> = s
            .branches
            .keys()
            .filter(|k| k.starts_with("queue/"))
            .collect();
        assert_eq!(queue_refs.len(), 1, "one ref, never two conflicting ones");
        assert_eq!(
            s.commits
                .iter()
                .map(|c| c["branch"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [QUEUE, QUEUE]
        );
        let tokens: Vec<&String> = s.tokens.keys().collect();
        assert_eq!(tokens, ["downsync-dispatch-1000", "downsync-dispatch-1001"]);
        assert!(s.deleted.is_empty());
    }
    let mut out3: Vec<u8> = Vec::new();
    e.prune(&mut out3).unwrap();
    {
        let s = rig.world.state.lock().unwrap();
        assert_eq!(
            s.tokens.keys().cloned().collect::<Vec<_>>(),
            ["downsync-dispatch-1001"]
        );
    }
    let text = String::from_utf8_lossy(&out3).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["prune"], "done");
    assert_eq!(
        lines.last().unwrap()["kept"],
        json!(["downsync-dispatch-1001"])
    );
    assert_eq!(
        lines.last().unwrap()["removed"],
        json!(["downsync-dispatch-1000"])
    );
    let s = rig.world.state.lock().unwrap();
    for (_m, path, kind) in &s.requests {
        assert_eq!(kind == "Basic", path.contains("/tokens"), "{path} {kind}");
    }
}

#[test]
fn unattended_prune_keeps_the_token_the_running_receiver_was_last_given() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    std::fs::write(rig.state_dir.join("installed"), "downsync-dispatch-1000\n").unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    let mut out3: Vec<u8> = Vec::new();
    e.prune(&mut out3).unwrap();
    {
        let s = rig.world.state.lock().unwrap();
        assert_eq!(
            s.tokens.keys().cloned().collect::<Vec<_>>(),
            ["downsync-dispatch-1000", "downsync-dispatch-1001"],
            "the token the receiver holds is not deleted"
        );
    }
    std::fs::write(rig.state_dir.join("installed"), "downsync-dispatch-1001\n").unwrap();
    let mut out4: Vec<u8> = Vec::new();
    e.prune(&mut out4).unwrap();
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.tokens.keys().cloned().collect::<Vec<_>>(),
        ["downsync-dispatch-1001"]
    );
}

#[test]
fn unattended_a_repeated_event_changes_nothing() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let snapshot = |rig: &Rig| {
        let counts = {
            let s = rig.world.state.lock().unwrap();
            (s.minted.len(), s.commits.len())
        };
        (counts.0, counts.1, rig.unit_state().unwrap())
    };
    let before = snapshot(&rig);
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out2).unwrap();
    let after = snapshot(&rig);
    assert_eq!(before, after);
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["changed"], false);
    assert_eq!(lines.last().unwrap()["catalog"], "queued");
}

#[test]
fn unattended_an_event_of_a_repository_that_declares_nothing_changes_nothing() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let snapshot = |rig: &Rig| {
        let counts = {
            let s = rig.world.state.lock().unwrap();
            (s.minted.len(), s.commits.len())
        };
        (counts.0, counts.1, rig.unit_state().unwrap())
    };
    let before = snapshot(&rig);
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only("org-b/upstream-cli", &mut out2).unwrap();
    let after = snapshot(&rig);
    assert_eq!(before, after);
}

#[test]
fn unattended_removing_a_declaration_shrinks_the_token_and_the_pending_catalog() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    rig.world.state.lock().unwrap().files.remove(SECOND);
    let mut out3: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out3).unwrap();
    assert_eq!(rig.unit_state().unwrap()["repositories"], json!([APP]));
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP]);
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.minted.last().unwrap().0["repositories"],
        json!([{"owner": "org-a", "name": "repo-1"}])
    );
}

#[test]
fn unattended_a_pending_change_that_main_already_has_is_withdrawn() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    {
        let mut s = rig.world.state.lock().unwrap();
        s.branches.get_mut("main").unwrap().insert(
            CATALOG_PATH.into(),
            enroll::renders_catalog(&[APP.to_string()]),
        );
        s.files.remove(SECOND);
    }
    let mut out3: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out3).unwrap();
    let text = String::from_utf8_lossy(&out3).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["catalog"], "withdrawn");
    let s = rig.world.state.lock().unwrap();
    assert!(!s.branches.contains_key(QUEUE));
}

#[test]
fn unattended_a_landed_ref_is_followed_by_a_fresh_one_not_a_push_to_a_missing_branch() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    {
        let mut s = rig.world.state.lock().unwrap();
        let landed = s
            .branches
            .remove(QUEUE)
            .unwrap()
            .remove(CATALOG_PATH)
            .unwrap();
        s.branches
            .get_mut("main")
            .unwrap()
            .insert(CATALOG_PATH.into(), landed);
    }
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP, SECOND]);
    assert_eq!(catalog_of(&rig.world, "main"), [APP]);
}

#[test]
fn unattended_the_last_downstream_leaving_leaves_no_token_and_an_empty_catalog() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    rig.world.state.lock().unwrap().files.remove(APP);
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out2).unwrap();
    {
        let s = rig.world.state.lock().unwrap();
        assert!(s.tokens.is_empty());
    }
    assert_eq!(
        rig.unit_state().unwrap(),
        json!({"dispatch_token": "", "token_name": "", "repositories": []})
    );
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["token"], "none");
    assert_eq!(catalog_of(&rig.world, "main"), Vec::<String>::new());
}

#[test]
fn unattended_a_repository_the_forge_no_longer_has_leaves_the_set() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    rig.world.state.lock().unwrap().repos.remove(SECOND);
    let mut out3: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out3).unwrap();
    assert_eq!(rig.unit_state().unwrap()["repositories"], json!([APP]));
}

#[test]
fn unattended_a_declaration_that_vanishes_while_the_unit_runs_is_seen_by_the_second_look() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    rig.world
        .state
        .lock()
        .unwrap()
        .vanish_after
        .insert(SECOND.into(), 1);
    let mut out2: Vec<u8> = Vec::new();
    e.apply_only(SECOND, &mut out2).unwrap();
    assert_eq!(rig.unit_state().unwrap()["repositories"], json!([APP]));
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP]);
}

#[test]
fn unattended_a_forged_name_is_refused_before_any_call() {
    let rig = unit_rig();
    let mut e = rig.unit();
    for bad in ["a/b/c", "../x", "x y/z", "", "x/y;rm", "./x"] {
        let mut out: Vec<u8> = Vec::new();
        let err = e.apply_only(bad, &mut out).unwrap_err();
        assert!(err.contains("unexpected shape"), "{bad}: {err}");
    }
    let s = rig.world.state.lock().unwrap();
    assert!(s.requests.is_empty());
}

#[test]
fn unattended_a_token_that_is_not_limited_is_deleted_and_neither_state_nor_catalog_change() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let stored = (rig.unit_state().unwrap(), catalog_of(&rig.world, QUEUE));
    rig.world.state.lock().unwrap().broaden = true;
    let mut out2: Vec<u8> = Vec::new();
    let err = e.apply_only(SECOND, &mut out2).unwrap_err();
    assert!(err.contains("not limited"), "{err}");
    assert_eq!(
        (rig.unit_state().unwrap(), catalog_of(&rig.world, QUEUE)),
        stored
    );
    let s = rig.world.state.lock().unwrap();
    assert_eq!(
        s.tokens.keys().cloned().collect::<Vec<_>>(),
        ["downsync-dispatch-1000"],
        "the failed token is gone, the working one stays"
    );
}

#[test]
fn unattended_the_full_scan_works_in_unit_mode_too_and_defers_the_prune() {
    let rig = unit_rig();
    let mut e = rig.unit();
    let mut out: Vec<u8> = Vec::new();
    e.apply_only(APP, &mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.apply(&mut out2).unwrap();
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(lines.last().unwrap()["declaring"], json!([APP, SECOND]));
    assert_eq!(
        lines.last().unwrap()["to_prune"],
        json!(["downsync-dispatch-1000"])
    );
    assert_eq!(catalog_of(&rig.world, QUEUE), [APP, SECOND]);
}

fn hook_paths(rig: &Rig) -> Paths {
    let creds = rig.base.join("creds");
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("FORGEJO_USER"), user_name()).unwrap();
    std::fs::write(creds.join("FORGEJO_PASSWORD"), password()).unwrap();
    std::fs::write(creds.join("FORGEJO_TOKEN"), format!("{}\n", admin_token())).unwrap();
    Paths {
        hooks: rig.base.join("hooks"),
        credentials: creds,
        state: rig.state_dir.clone(),
        work: rig.base.join("work"),
        shm: rig.base.join("shm"),
        api: API.into(),
        release_catalog: rig.base.join("hooks/release-catalog.json"),
        forge_hosts: vec![
            "https://git.example/".into(),
            "https://forge.example/".into(),
        ],
        catalog_repo: CATALOG_REPO.into(),
        target: "user@release.example".into(),
        commit_name: "Example Maintainer".into(),
        commit_email: "maint@example.invalid".into(),
    }
}

#[test]
fn unattended_the_command_line_reads_credentials_from_the_unit_and_leaves_a_verdict() {
    let rig = unit_rig();
    let paths = hook_paths(&rig);
    let get = |name: &str| -> Option<String> {
        match name {
            "FORGEJO_URL" => Some("https://forge.example".into()),
            "FAKE_SOPS_LOG" => Some(rig.sops_log.display().to_string()),
            "DOWNSYNC_TMPDIR" => Some(rig.tmpfs.display().to_string()),
            "SOPS" => Some(rig.sops.display().to_string()),
            _ => rig.env.get(name).cloned(),
        }
    };
    let mut out: Vec<u8> = Vec::new();
    let mut err: Vec<u8> = Vec::new();
    let args: Vec<String> = [
        "apply",
        "--only",
        APP,
        "--state-dir",
        &rig.state_dir.display().to_string(),
        "--infra-repo",
        CATALOG_REPO,
        "--forge-url",
        "https://forge.example",
        "--forge-hosts",
        "https://git.example/,https://forge.example/",
        "--commit-name",
        "Example Maintainer",
        "--commit-email",
        "maint@example.invalid",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let code = enroll::run(
        &args,
        rig.world.clone() as Arc<dyn Http>,
        &get,
        Some(paths.credentials.clone()),
        &mut out,
        &mut err,
    );
    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err));
    let status: Value =
        serde_json::from_str(&std::fs::read_to_string(rig.state_dir.join("status.json")).unwrap())
            .unwrap();
    assert_eq!(status["state"], "healthy");
    assert_eq!(status["repository"], APP);
    assert_eq!(rig.unit_state().unwrap()["repositories"], json!([APP]));
    // a failing run is a verdict, not a silence
    rig.world.state.lock().unwrap().branches.remove("main");
    let mut out2: Vec<u8> = Vec::new();
    let mut err2: Vec<u8> = Vec::new();
    let code = enroll::run(
        &args,
        rig.world.clone() as Arc<dyn Http>,
        &get,
        Some(paths.credentials.clone()),
        &mut out2,
        &mut err2,
    );
    assert_eq!(code, 1);
    let status: Value =
        serde_json::from_str(&std::fs::read_to_string(rig.state_dir.join("status.json")).unwrap())
            .unwrap();
    assert_eq!(status["state"], "failing");
    assert!(String::from_utf8_lossy(&out2).contains("\"error\""));
    // a prune that works does not hide the apply that failed (status.json is only written by apply)
    let mut out3: Vec<u8> = Vec::new();
    let mut err3: Vec<u8> = Vec::new();
    let prune_args: Vec<String> = [
        "prune",
        "--state-dir",
        &rig.state_dir.display().to_string(),
        "--forge-url",
        "https://forge.example",
        "--forge-hosts",
        "https://git.example/,https://forge.example/",
        "--commit-name",
        "Example Maintainer",
        "--commit-email",
        "maint@example.invalid",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let code = enroll::run(
        &prune_args,
        rig.world.clone() as Arc<dyn Http>,
        &get,
        Some(paths.credentials.clone()),
        &mut out3,
        &mut err3,
    );
    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err3));
    let status: Value =
        serde_json::from_str(&std::fs::read_to_string(rig.state_dir.join("status.json")).unwrap())
            .unwrap();
    assert_eq!(
        status["state"], "failing",
        "a prune that works does not hide an apply that failed"
    );
    // --only is the unattended mode and nothing else
    let mut sink: Vec<u8> = Vec::new();
    let mut sink_err: Vec<u8> = Vec::new();
    assert_eq!(
        enroll::run(
            &["apply".into(), "--only".into(), APP.into()],
            rig.world.clone() as Arc<dyn Http>,
            &get,
            Some(paths.credentials.clone()),
            &mut sink,
            &mut sink_err,
        ),
        2
    );
    assert_eq!(
        enroll::run(
            &["prune".into()],
            rig.world.clone() as Arc<dyn Http>,
            &get,
            Some(paths.credentials.clone()),
            &mut sink,
            &mut sink_err,
        ),
        2
    );
}

// ---------- Check ----------

#[test]
fn check_reports_a_downstream_that_is_not_enrolled_and_writes_nothing() {
    let rig = Rig::new();
    rig.world.populate();
    std::fs::write(
        &rig.catalog,
        json!({"schema": 1, "downstreams": []}).to_string(),
    )
    .unwrap();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    let differences = e.check(false, &mut out).unwrap();
    let text = String::from_utf8_lossy(&out).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        lines.iter().any(|l| *l == json!({"drift": {"repository": APP, "problem": "declares an upstream but is not in the catalog"}})),
        "{lines:?}"
    );
    assert_eq!(
        lines.last().unwrap()["differences"].as_u64().unwrap() as usize,
        differences.len()
    );
    assert!(!differences.is_empty());
    let s = rig.world.state.lock().unwrap();
    assert!(s.minted.is_empty() && s.deleted.is_empty());
    assert!(s.requests.iter().all(|(m, _, _)| m == "GET"));
}

#[test]
fn check_is_quiet_when_everything_agrees_and_flags_a_retired_entry() {
    let rig = Rig::new();
    rig.world.populate();
    {
        let mut s = rig.world.state.lock().unwrap();
        s.files.remove("org-c/broken");
        s.files.remove("org-c/no-url");
    }
    std::fs::write(
        &rig.catalog,
        json!({"schema": 1, "downstreams": [APP]}).to_string(),
    )
    .unwrap();
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    assert!(e.check(false, &mut out).unwrap().is_empty());
    std::fs::write(
        &rig.catalog,
        json!({"schema": 1, "downstreams": [APP, "gone/repo"]}).to_string(),
    )
    .unwrap();
    let mut out2: Vec<u8> = Vec::new();
    e.check(false, &mut out2).unwrap();
    let text = String::from_utf8_lossy(&out2).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        lines.iter().any(|l| *l == json!({"drift": {"repository": "gone/repo", "problem": "is in the catalog but declares no upstream"}})),
        "{lines:?}"
    );
}

#[test]
fn check_can_compare_the_secret_file_too() {
    let rig = Rig::new();
    rig.world.populate();
    {
        let mut s = rig.world.state.lock().unwrap();
        s.files.remove("org-c/broken");
        s.files.remove("org-c/no-url");
    }
    let mut e = rig.enroller();
    let mut out: Vec<u8> = Vec::new();
    e.apply(&mut out).unwrap();
    let mut out2: Vec<u8> = Vec::new();
    assert!(e.check(true, &mut out2).unwrap().is_empty());
    // doctor the sealed repositories to []
    let sealed_text = std::fs::read_to_string(&rig.secret).unwrap();
    let mut sealed: Value = serde_json::from_str(&sealed_text).unwrap();
    sealed["data"]["repositories"] = json!([]);
    std::fs::write(&rig.secret, sealed.to_string()).unwrap();
    let mut out3: Vec<u8> = Vec::new();
    e.check(true, &mut out3).unwrap();
    let text = String::from_utf8_lossy(&out3).into_owned();
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        lines.iter().any(|l| *l == json!({"drift": {"repository": APP, "problem": "declares an upstream but is not in the secret"}})),
        "{lines:?}"
    );
}

// ---------- Command ----------

#[test]
fn command_needs_its_credentials_and_exits_3_on_drift() {
    let rig = Rig::new();
    rig.world.populate();
    {
        let mut s = rig.world.state.lock().unwrap();
        s.files.remove("org-c/broken");
        s.files.remove("org-c/no-url");
    }
    std::fs::write(
        &rig.catalog,
        json!({"schema": 1, "downstreams": []}).to_string(),
    )
    .unwrap();
    let get = |name: &str| -> Option<String> {
        match name {
            "FORGEJO_TOKEN" => Some(admin_token()),
            "FORGEJO_USER" => Some(user_name()),
            "FORGEJO_PASSWORD" => Some(password()),
            "FORGEJO_URL" => Some("https://forge.example".into()),
            "SOPS" => Some(rig.sops.display().to_string()),
            "DOWNSYNC_TMPDIR" => Some(rig.tmpfs.display().to_string()),
            _ => rig.env.get(name).cloned(),
        }
    };
    let args: Vec<String> = vec![
        "check".into(),
        "--catalog".into(),
        rig.catalog.display().to_string(),
        "--secret-file".into(),
        rig.secret.display().to_string(),
        "--sops-config".into(),
        "x".into(),
        "--forge-url".into(),
        "https://forge.example".into(),
        "--forge-hosts".into(),
        "https://git.example/,https://forge.example/".into(),
    ];
    let mut out: Vec<u8> = Vec::new();
    let mut err: Vec<u8> = Vec::new();
    assert_eq!(
        enroll::run(
            &args,
            rig.world.clone() as Arc<dyn Http>,
            &get,
            None,
            &mut out,
            &mut err
        ),
        DRIFT_EXIT
    );
    std::fs::write(
        &rig.catalog,
        json!({"schema": 1, "downstreams": [APP]}).to_string(),
    )
    .unwrap();
    let mut out2: Vec<u8> = Vec::new();
    let mut err2: Vec<u8> = Vec::new();
    assert_eq!(
        enroll::run(
            &args,
            rig.world.clone() as Arc<dyn Http>,
            &get,
            None,
            &mut out2,
            &mut err2
        ),
        0
    );
    let get_no_token = |name: &str| -> Option<String> {
        if name == "FORGEJO_TOKEN" {
            None
        } else {
            get(name)
        }
    };
    let mut out3: Vec<u8> = Vec::new();
    let mut err3: Vec<u8> = Vec::new();
    assert_eq!(
        enroll::run(
            &args,
            rig.world.clone() as Arc<dyn Http>,
            &get_no_token,
            None,
            &mut out3,
            &mut err3
        ),
        2
    );
    assert!(String::from_utf8_lossy(&err3).contains("FORGEJO_TOKEN is not set"));
}

// ---------- enroll hook ----------

#[test]
fn hook_enrolls_installed_and_prunes() {
    let rig = unit_rig();
    let paths = hook_paths(&rig);
    // The credentials come from the credentials directory: the hook's own environment is empty.
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::enroll_hook(
        rig.world.clone() as Arc<dyn Http>,
        &paths,
        &|_| None,
        &[APP.to_string()],
        &mut downsync::dispatch::Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
    let state = rig.unit_state().unwrap();
    let token_name = state["token_name"].as_str().unwrap().to_string();
    assert!(token_name.starts_with("downsync-dispatch-"), "{token_name}");
    let installed = std::fs::read_to_string(rig.state_dir.join("installed")).unwrap();
    assert_eq!(installed, format!("{token_name}\n"));
    assert_eq!(state["repositories"], json!([APP]));
    let s = rig.world.state.lock().unwrap();
    assert!(s.tokens.contains_key(&token_name));
}

#[test]
fn hook_prune_still_runs_when_apply_fails() {
    let rig = unit_rig();
    // Seed a previous enrollment, then break the catalog repo's main so apply fails; prune must still run
    // (it keeps the stored token and drops nothing else) and the hook exits 1.
    let paths = hook_paths(&rig);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::enroll_hook(
        rig.world.clone() as Arc<dyn Http>,
        &paths,
        &|_| None,
        &[APP.to_string()],
        &mut downsync::dispatch::Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 0, "{}", String::from_utf8_lossy(&err));
    let token_name = rig.unit_state().unwrap()["token_name"]
        .as_str()
        .unwrap()
        .to_string();
    rig.world.state.lock().unwrap().branches.remove("main");
    let (mut out2, mut err2) = (Vec::new(), Vec::new());
    let status = hook::enroll_hook(
        rig.world.clone() as Arc<dyn Http>,
        &paths,
        &|_| None,
        &[APP.to_string()],
        &mut downsync::dispatch::Out {
            out: &mut out2,
            err: &mut err2,
        },
    );
    assert_eq!(status, 1, "apply failed (main gone) so the hook fails");
    // installed was still written from the (previous) state.json
    let installed = std::fs::read_to_string(rig.state_dir.join("installed")).unwrap();
    assert_eq!(installed, format!("{token_name}\n"));
    // prune ran: the stored token survived
    let s = rig.world.state.lock().unwrap();
    assert!(s.tokens.contains_key(&token_name));
}

#[test]
fn hook_refuses_without_required_settings_before_any_call() {
    let rig = unit_rig();
    let mut paths = hook_paths(&rig);
    paths.catalog_repo = String::new();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::enroll_hook(
        rig.world.clone() as Arc<dyn Http>,
        &paths,
        &|_| None,
        &[APP.to_string()],
        &mut downsync::dispatch::Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    assert!(String::from_utf8_lossy(&err).contains("DOWNSYNC_CATALOG_REPO"));
    let s = rig.world.state.lock().unwrap();
    assert!(s.requests.is_empty(), "a refusal makes no request");
}

#[test]
fn hook_refuses_without_a_repository() {
    let rig = unit_rig();
    let paths = hook_paths(&rig);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::enroll_hook(
        rig.world.clone() as Arc<dyn Http>,
        &paths,
        &|_| None,
        &[],
        &mut downsync::dispatch::Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let s = rig.world.state.lock().unwrap();
    assert!(s.requests.is_empty());
}

// Silence unused warnings for helpers kept for parity with the Python rig.
#[allow(dead_code)]
fn _unused(_: &DispatchConfig, _: &Path) {}
