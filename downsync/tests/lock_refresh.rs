//! Ported from the configuration repository's `scripts/release-lock-refresh.test.sh` (the same cases): both kinds of dependent are found
//! (a git source under any owner spelling, a registry package on its own default branch), nothing else is
//! dispatched, a 404 costs nothing, a non-crate and an unseen repository dispatch nothing, the cap holds, an
//! unreadable repository list changes nothing, malformed requests are dropped and deleted, and the token never
//! reaches a log or an argument. The forge is a fake behind cidf's `Http`.

use std::collections::HashMap;
use std::sync::Mutex;

use cidf::http::{Http, Request, Response};
use downsync::dispatch::Out;
use downsync::hook::{Paths, lock_refresh_spool, lockrefresh};
use downsync::lock_refresh::{LockRefreshConfig, handle_one};
use serde_json::Value;

const TOKEN_A: &str = "SECRET-forge";
const TOKEN_B: &str = "-token-must-not-leak";
const API: &str = "https://forge.test/api/v1";

fn token() -> String {
    format!("{TOKEN_A}{TOKEN_B}")
}

#[derive(Default)]
struct Fake {
    routes: HashMap<String, (u16, String)>,
    calls: Mutex<Vec<String>>,
    bodies: Mutex<Vec<String>>,
    auths: Mutex<Vec<bool>>,
}

impl Fake {
    fn route(&mut self, method: &str, url: &str, status: u16, body: &str) {
        self.routes
            .insert(format!("{method} {url}"), (status, body.to_string()));
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn posts(&self) -> Vec<String> {
        self.calls()
            .iter()
            .filter(|c| c.starts_with("POST"))
            .cloned()
            .collect()
    }
    fn bodies(&self) -> Vec<String> {
        self.bodies.lock().unwrap().clone()
    }
}

impl Http for Fake {
    fn send(&self, r: &Request) -> cidf::Result<Response> {
        let key = format!("{} {}", r.method.as_str(), r.url);
        let tok = token();
        let auth = r
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("authorization") && *v == format!("token {tok}"));
        self.auths.lock().unwrap().push(auth);
        let mut line = format!("{key} auth={}", if auth { "ok" } else { "none" });
        if let Some(b) = &r.body {
            let v: Value = serde_json::from_slice(b).unwrap();
            line.push_str(&format!(" data={v}"));
        }
        self.calls.lock().unwrap().push(line);
        if let Some(b) = &r.body {
            self.bodies
                .lock()
                .unwrap()
                .push(String::from_utf8_lossy(b).into_owned());
        }
        match self.routes.get(&key) {
            // a file a repository does not have: the forge answers 404
            None if r.url.contains("/raw/") => Ok(Response {
                status: 404,
                headers: Vec::new(),
                body: Vec::new(),
                url: r.url.clone(),
            }),
            None => Err(cidf::Error::Transport {
                kind: cidf::TransportKind::Connect,
                detail: "no route".into(),
            }),
            Some((status, body)) => Ok(Response {
                status: *status,
                headers: vec![],
                body: body.clone().into_bytes(),
                url: r.url.clone(),
            }),
        }
    }
}

fn temp(tag: &str) -> std::path::PathBuf {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("cidh-downsync-lr-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

struct Rig {
    dir: std::path::PathBuf,
    spool: std::path::PathBuf,
    creds: std::path::PathBuf,
    catalog: std::path::PathBuf,
    fake: Fake,
}

fn search_page(entries: &[(&str, &str, bool, bool)]) -> String {
    let data: Vec<Value> = entries
        .iter()
        .map(|(full, branch, archived, empty)| {
            serde_json::json!({
                "full_name": full,
                "default_branch": branch,
                "archived": archived,
                "empty": empty,
            })
        })
        .collect();
    serde_json::json!({"data": data}).to_string()
}

const SEARCH: &[(&str, &str, bool, bool)] = &[
    ("o/pkg", "main", false, false),
    ("a/gitdep", "main", false, false),
    ("b/regdep", "trunk", false, false),
    ("c/unrelated", "main", false, false),
    ("d/nolock", "main", false, false),
    ("e/archived", "main", true, false),
    ("f/empty", "main", false, true),
    ("g/lookalike", "main", false, false),
    ("o/jslib", "main", false, false),
];

fn rig() -> Rig {
    let dir = temp("rig");
    let spool = dir.join("spool");
    let creds = dir.join("creds");
    std::fs::create_dir_all(&spool).unwrap();
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("FORGEJO_TOKEN"), format!("{}\n", token())).unwrap();
    let catalog = dir.join("catalog.json");
    std::fs::write(
        &catalog,
        r#"{"repos": {"o/pkg": {"crates": [{"name": "tpkg", "path": "."}]}}}"#,
    )
    .unwrap();
    let mut f = Fake::default();
    f.route(
        "GET",
        &format!("{API}/repos/search?archived=false&limit=50&page=1"),
        200,
        &search_page(SEARCH),
    );
    f.route(
        "GET",
        &format!("{API}/repos/o/pkg/raw/Cargo.toml?ref=main"),
        200,
        "[package]\nname = \"tpkg\"\n",
    );
    f.route(
        "GET",
        &format!("{API}/repos/a/gitdep/raw/Cargo.lock?ref=main"),
        200,
        "[[package]]\nname = \"tpkg\"\nversion = \"1.0.0\"\nsource = \"git+https://git.example/corbet-old/pkg.git?branch=main#aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"\n",
    );
    f.route(
        "GET",
        &format!("{API}/repos/b/regdep/raw/Cargo.lock?ref=trunk"),
        200,
        "[[package]]\nname = \"tpkg\"\nversion = \"1.0.0\"\nsource = \"registry+https://github.com/rust-lang/crates.io-index\"\n",
    );
    f.route(
        "GET",
        &format!("{API}/repos/c/unrelated/raw/Cargo.lock?ref=main"),
        200,
        "[[package]]\nname = \"serde\"\nversion = \"1.0.0\"\nsource = \"registry+https://github.com/rust-lang/crates.io-index\"\n",
    );
    f.route(
        "GET",
        &format!("{API}/repos/e/archived/raw/Cargo.lock?ref=main"),
        200,
        "[[package]]\nname = \"tpkg\"\nsource = \"git+https://git.example/corbet-old/pkg.git?branch=main#bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"\n",
    );
    f.route(
        "GET",
        &format!("{API}/repos/g/lookalike/raw/Cargo.lock?ref=main"),
        200,
        "[[package]]\nname = \"other\"\nsource = \"git+https://git.example/x/pkg-other.git?branch=main#cccccccccccccccccccccccccccccccccccccccc\"\n[[package]]\nname = \"y\"\nsource = \"git+https://git.example/x/xpkg.git#dddddddddddddddddddddddddddddddddddddddd\"\n",
    );
    f.route(
        "POST",
        &format!("{API}/repos/a/gitdep/actions/workflows/lock-refresh.yml/dispatches"),
        204,
        "",
    );
    f.route(
        "POST",
        &format!("{API}/repos/b/regdep/actions/workflows/lock-refresh.yml/dispatches"),
        404,
        "",
    );
    Rig {
        dir,
        spool,
        creds,
        catalog,
        fake: f,
    }
}

fn env_of(r: &Rig, max: Option<&str>) -> impl Fn(&str) -> Option<String> + use<> {
    let spool = r.spool.display().to_string();
    let catalog = r.catalog.display().to_string();
    let creds = r.creds.display().to_string();
    let max = max.map(str::to_string);
    move |name: &str| match name {
        "RELEASE_LOCK_REFRESH_SPOOL" => Some(spool.clone()),
        "RP_CATALOG" => Some(catalog.clone()),
        "RELEASE_LOCK_REFRESH_API" => Some(API.into()),
        "CREDENTIALS_DIRECTORY" => Some(creds.clone()),
        "RELEASE_LOCK_REFRESH_MAX" => max.clone(),
        _ => None,
    }
}

fn ask(r: &Rig, name: &str, text: &str) {
    std::fs::write(r.spool.join(name), format!("{text}\n")).unwrap();
}

struct Ran {
    status: i32,
    log: String,
    err: String,
}

fn run_spool(r: &Rig, max: Option<&str>) -> Ran {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = lock_refresh_spool(
        &r.fake,
        &env_of(r, max),
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    Ran {
        status,
        log: String::from_utf8(out).unwrap(),
        err: String::from_utf8(err).unwrap(),
    }
}

fn all_log(rn: &Ran) -> String {
    format!("{}{}", rn.log, rn.err)
}

#[test]
fn t1_a_released_crate_dispatches_both_kinds_of_dependent_and_nothing_else() {
    let r = rig();
    ask(&r, "r1", "o/pkg v1.2.0");
    let rn = run_spool(&r, None);
    assert_eq!(
        rn.status,
        0,
        "{rn:?}",
        rn = format!("log={} err={}", rn.log, rn.err)
    );
    let posts = r.fake.posts();
    assert_eq!(posts.len(), 2, "{posts:?}");
    assert!(
        posts.iter().any(|p| p
            .contains("/repos/a/gitdep/actions/workflows/lock-refresh.yml/dispatches")
            && p.contains(r#"data={"ref":"main","inputs":{"package":"tpkg"}}"#)),
        "{posts:?}"
    );
    assert!(
        posts.iter().any(|p| p
            .contains("/repos/b/regdep/actions/workflows/lock-refresh.yml/dispatches")
            && p.contains(r#"data={"ref":"trunk","inputs":{"package":"tpkg"}}"#)),
        "{posts:?}"
    );
    for bad in [
        "e/archived",
        "g/lookalike",
        "c/unrelated",
        "d/nolock",
        "f/empty",
    ] {
        assert!(
            !posts.iter().any(|p| p.contains(bad)),
            "a non-dependent was dispatched: {posts:?}"
        );
    }
    let text = all_log(&rn);
    assert!(
        text.contains(
            "b/regdep depends on it; no lock-refresh.yml there yet (404): not re-rendered"
        ),
        "{text}"
    );
    assert!(text.contains("1 dependent(s) dispatched"), "{text}");
    assert!(text.contains("1 request(s) handled"), "{text}");
    assert_eq!(
        std::fs::read_dir(&r.spool).unwrap().count(),
        0,
        "the spool is not empty"
    );
    assert!(!text.contains(&token()), "the token leaked into the log");
    for c in r.fake.calls() {
        assert!(!c.contains(&token()), "the token is in a call record: {c}");
    }
    for b in r.fake.bodies() {
        assert!(!b.contains(&token()), "the token is in a body");
    }
    assert!(
        r.fake.auths.lock().unwrap().iter().all(|a| *a),
        "a request went out without the token"
    );
}

#[test]
fn t2_a_repository_without_a_cargo_toml_is_not_a_crate() {
    let r = rig();
    ask(&r, "r2", "o/jslib v0.1.0");
    let rn = run_spool(&r, None);
    assert!(r.fake.posts().is_empty());
    assert!(all_log(&rn).contains("not a crate"), "{}", all_log(&rn));
    assert!(
        all_log(&rn).contains("no Cargo.toml on main (404)"),
        "{}",
        all_log(&rn)
    );
}

#[test]
fn t3_the_cap_dispatches_one_and_reports_the_rest() {
    let r = rig();
    ask(&r, "r3", "o/pkg v1.2.0");
    let rn = run_spool(&r, Some("1"));
    assert_eq!(r.fake.posts().len(), 1, "{:?}", r.fake.posts());
    assert!(
        all_log(&rn).contains("over the cap of 1, left to its release preflight"),
        "{}",
        all_log(&rn)
    );
    assert!(
        all_log(&rn).contains("1 dependent(s) dispatched, 1 over the cap"),
        "{}",
        all_log(&rn)
    );
}

#[test]
fn t4_an_unseen_repository_and_an_unreadable_list_dispatch_nothing() {
    let r = rig();
    ask(&r, "r4", "x/unseen v1.0.0");
    let rn = run_spool(&r, None);
    assert!(r.fake.posts().is_empty());
    assert!(
        all_log(&rn).contains("does not see this repository"),
        "{}",
        all_log(&rn)
    );

    let mut r2 = rig();
    r2.fake.routes.insert(
        format!("GET {API}/repos/search?archived=false&limit=50&page=1"),
        (404, String::new()),
    );
    ask(&r2, "r4b", "o/pkg v1.2.0");
    let rn2 = run_spool(&r2, None);
    assert!(r2.fake.posts().is_empty());
    assert!(
        all_log(&rn2).contains("the repository search answered 404 (page 1)"),
        "err={} log={}",
        rn2.err,
        rn2.log
    );
    assert!(
        rn2.err
            .contains("release-lock-refresh: the repository search answered 404 (page 1)"),
        "{}",
        rn2.err
    );
}

#[test]
fn t5_malformed_requests_are_dropped_and_deleted_and_the_empty_spool_is_a_no_op() {
    let r = rig();
    std::fs::write(r.spool.join("bad1"), "garbage\n").unwrap();
    std::fs::write(r.spool.join("bad2"), "../../etc o/pkg\n").unwrap();
    std::fs::write(r.spool.join("empty"), "").unwrap();
    let rn = run_spool(&r, None);
    assert!(r.fake.posts().is_empty(), "{:?}", r.fake.posts());
    assert_eq!(
        std::fs::read_dir(&r.spool).unwrap().count(),
        0,
        "a malformed request stayed in the spool"
    );
    assert!(
        all_log(&rn).contains("a request without a repository and a tag was dropped"),
        "{}",
        all_log(&rn)
    );
    // `../../etc o/pkg` has two words, so it reaches handle_one and is refused by shape instead of dropped.
    assert!(
        all_log(&rn).contains("refused: the repository name has an unexpected shape"),
        "{}",
        all_log(&rn)
    );
    let rn2 = run_spool(&r, None);
    assert!(
        all_log(&rn2).contains("0 request(s) handled"),
        "{}",
        all_log(&rn2)
    );
}

#[test]
fn pagination_reads_the_second_page() {
    let dir = temp("page");
    let creds = dir.join("creds");
    std::fs::create_dir_all(&creds).unwrap();
    std::fs::write(creds.join("FORGEJO_TOKEN"), format!("{}\n", token())).unwrap();
    let catalog = dir.join("catalog.json");
    std::fs::write(&catalog, r#"{"repos": {}}"#).unwrap();
    let mut page1: Vec<(&str, &str, bool, bool)> = (0..50)
        .map(|i| {
            let owned: &'static str = Box::leak(format!("o/r{i}").into_boxed_str());
            (owned, "main", false, false)
        })
        .collect();
    page1.push(("o/pkg", "main", false, false));
    // page 1 must be exactly 50 entries for the walk to continue: the first 50 here.
    let page1 = &page1[..50];
    let mut f = Fake::default();
    f.route(
        "GET",
        &format!("{API}/repos/search?archived=false&limit=50&page=1"),
        200,
        &search_page(page1),
    );
    f.route(
        "GET",
        &format!("{API}/repos/search?archived=false&limit=50&page=2"),
        200,
        &search_page(&[("o/pkg", "main", false, false)]),
    );
    f.route(
        "GET",
        &format!("{API}/repos/o/pkg/raw/Cargo.toml?ref=main"),
        404,
        "",
    );
    let cfg = LockRefreshConfig {
        api: API.into(),
        catalog,
        credentials_dir: Some(creds),
        max: 40,
        workflow: "lock-refresh.yml".into(),
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    handle_one(
        &f,
        &cfg,
        "o/pkg",
        "v1.0.0",
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    let text = format!(
        "{}{}",
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap()
    );
    assert!(
        f.calls().iter().any(|c| c.contains("page=2")),
        "{:?}",
        f.calls()
    );
    assert!(text.contains("not a crate"), "{text}");
    assert!(text.contains("no Cargo.toml on main (404)"), "{text}");
}

fn hook_paths(r: &Rig) -> Paths {
    Paths {
        hooks: r.dir.join("hooks"),
        credentials: r.creds.clone(),
        state: r.dir.join("state"),
        work: r.dir.join("work"),
        shm: r.dir.join("shm"),
        api: API.into(),
        release_catalog: r.catalog.clone(),
        forge_hosts: vec!["https://git.example/".into()],
        catalog_repo: "example-org/example-config".into(),
        target: "user@release.example".into(),
        commit_name: "Example Maintainer".into(),
        commit_email: "maint@example.invalid".into(),
    }
}

#[test]
fn lockrefresh_hook_mode_handles_one_request() {
    let r = rig();
    let paths = hook_paths(&r);
    let get = |name: &str| match name {
        "DOWNSYNC_FORGE_API" => Some(API.to_string()),
        _ => None,
    };
    let args: Vec<String> = vec!["o/pkg".into(), "v1.2.0".into()];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = lockrefresh(
        &r.fake,
        &paths,
        &args,
        &get,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 0);
    assert_eq!(r.fake.posts().len(), 2, "{:?}", r.fake.posts());
    let text = format!(
        "{}{}",
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap()
    );
    assert!(text.contains("1 dependent(s) dispatched"), "{text}");
    assert!(!text.contains(&token()));
}

#[test]
fn lockrefresh_hook_mode_wrong_arg_count_exits_two() {
    let r = rig();
    let paths = hook_paths(&r);
    let get = |_name: &str| Some(API.to_string());
    for args in [
        vec![],
        vec!["o/pkg".to_string()],
        vec!["o/pkg".to_string(), "v1".to_string(), "extra".to_string()],
    ] {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let status = lockrefresh(
            &r.fake,
            &paths,
            &args,
            &get,
            &mut Out {
                out: &mut out,
                err: &mut err,
            },
        );
        assert_eq!(status, 2, "{args:?}");
    }
    assert!(r.fake.calls().is_empty(), "a refused hook mode made a call");
}

#[test]
fn lockrefresh_hook_mode_without_an_api_refuses_before_any_call() {
    let r = rig();
    let paths = hook_paths(&r);
    let get = |_name: &str| None;
    let args: Vec<String> = vec!["o/pkg".into(), "v1.2.0".into()];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = lockrefresh(
        &r.fake,
        &paths,
        &args,
        &get,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let err = String::from_utf8(err).unwrap();
    assert!(err.contains("RELEASE_LOCK_REFRESH_API"), "{err}");
    assert!(r.fake.calls().is_empty());
}

const BIN: &str = env!("CARGO_BIN_EXE_cidh-downsync");

#[test]
fn lockrefresh_binary_without_an_api_exits_one_and_makes_no_request() {
    let out = std::process::Command::new(BIN)
        .args(["lockrefresh", "o/pkg", "v1.2.0"])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("RELEASE_LOCK_REFRESH_API"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn lock_refresh_binary_without_a_spool_exits_one() {
    let out = std::process::Command::new(BIN)
        .args(["lock-refresh"])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("RELEASE_LOCK_REFRESH_SPOOL"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn a_search_answer_without_its_list_is_a_failed_listing() {
    let mut r = rig();
    r.fake.routes.insert(
        format!("GET {API}/repos/search?archived=false&limit=50&page=1"),
        (200, "<html>signed out</html>".to_string()),
    );
    ask(&r, "r1", "o/pkg v1.2.0");
    let rn = run_spool(&r, None);
    assert!(r.fake.posts().is_empty());
    assert!(
        rn.err.contains("answered no list (page 1)"),
        "{}",
        all_log(&rn)
    );
    assert!(!all_log(&rn).contains("does not see"), "{}", all_log(&rn));
}

#[test]
fn a_request_that_cannot_be_read_stays_and_the_run_fails() {
    use std::os::unix::fs::PermissionsExt;
    let r = rig();
    ask(&r, "r1", "o/pkg v1.2.0");
    let closed = std::fs::Permissions::from_mode(0o000);
    std::fs::set_permissions(r.spool.join("r1"), closed).unwrap();
    // Root reads a closed file all the same: there the case cannot be made.
    if std::fs::read(r.spool.join("r1")).is_ok() {
        return;
    }
    let rn = run_spool(&r, None);
    assert_eq!(rn.status, 1, "{}", all_log(&rn));
    assert!(r.spool.join("r1").exists());
    std::fs::remove_dir_all(&r.spool).unwrap();
    assert_eq!(run_spool(&r, None).status, 1);
}

#[test]
fn a_lock_that_cannot_be_read_and_a_refused_dispatch_fail_the_run() {
    let base = run_spool_of(&[]);
    assert_eq!(base.0, 0);
    for part in ["/raw/Cargo.lock", "/dispatches"] {
        let (status, log) = run_spool_of(&[part]);
        assert_eq!(status, 1, "{part}: {log}");
    }
}

/// One release request with every route whose key holds one of `broken` answering 500.
fn run_spool_of(broken: &[&str]) -> (i32, String) {
    let mut r = rig();
    for (key, answer) in &mut r.fake.routes {
        if broken.iter().any(|part| key.contains(part)) {
            *answer = (500, String::new());
        }
    }
    ask(&r, "r1", "o/pkg v1.2.0");
    let rn = run_spool(&r, None);
    (rn.status, all_log(&rn))
}
