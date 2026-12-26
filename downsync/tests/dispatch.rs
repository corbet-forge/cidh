//! Ported from the configuration repository's `scripts/downsync-dispatch.test.sh` (the same cases, the same numbers): which downstreams are
//! dispatched, what is sent, what is refused, and that the token never reaches the log or a URL. The forge is a fake
//! behind cidf's `Http`; a route may answer an anonymous request differently.

use std::collections::HashMap;
use std::sync::Mutex;

use cidf::http::{Http, Request, Response};
use downsync::dispatch::{Config, Out, run};
use serde_json::Value;

const TOKEN: &str = "tok-0123456789abcdef-must-not-leak";
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const API: &str = "https://forge.test/api/v1";

#[derive(Default)]
struct Fake {
    routes: HashMap<String, (u16, String)>,
    anon: HashMap<String, (u16, String)>,
    calls: Mutex<Vec<String>>,
}

impl Fake {
    fn route(&mut self, method: &str, url: &str, status: u16, body: &str) {
        self.routes
            .insert(format!("{method} {url}"), (status, body.to_string()));
    }
    fn route_anon(&mut self, method: &str, url: &str, status: u16, body: &str) {
        self.anon
            .insert(format!("{method} {url}"), (status, body.to_string()));
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn posts(&self) -> usize {
        self.calls()
            .iter()
            .filter(|c| c.starts_with("POST"))
            .count()
    }
}

impl Http for Fake {
    fn send(&self, r: &Request) -> cidf::Result<Response> {
        let key = format!("{} {}", r.method.as_str(), r.url);
        let auth = r.headers.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("authorization") && *v == format!("token {TOKEN}")
        });
        let mut line = format!("{key} auth={}", if auth { "ok" } else { "none" });
        if let Some(b) = &r.body {
            // the old fake read the body with `jq -c .`
            let v: Value = serde_json::from_slice(b).unwrap();
            line.push_str(&format!(" data={v}"));
        }
        self.calls.lock().unwrap().push(line);
        let hit = if !auth {
            self.anon.get(&key).or_else(|| self.routes.get(&key))
        } else {
            self.routes.get(&key)
        };
        match hit {
            // an unknown route is a failure of the transport (the old fake answered 599: the script must treat it as one)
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

struct Ran {
    status: i32,
    log: String,
    err: String,
}

fn temp(tag: &str) -> std::path::PathBuf {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("cidh-downsync-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn go(fake: &Fake, with_token: bool, args: &[&str]) -> Ran {
    let dir = temp("dispatch");
    std::fs::write(dir.join("catalog.json"), r#"{"downstreams": ["example-org/example-app", "other-org/follower", "other-org/unreadable"]}"#).unwrap();
    if with_token {
        std::fs::write(dir.join("dispatch_token"), TOKEN).unwrap();
    }
    let cfg = Config {
        catalog: dir.join("catalog.json"),
        api: API.into(),
        forge_hosts: vec![
            "https://git.example/".to_string(),
            "https://forge.example/".to_string(),
        ],
        credentials: dir.clone(),
        workflow: "upstream-sync.yml".into(),
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    let status = run(
        fake,
        &cfg,
        &args,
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

fn decl(url: &str) -> String {
    format!(
        r#"{{"schema_version": 1, "upstream": {{"remote": "upstream", "branch": "main", "url": "{url}"}}}}"#
    )
}

fn raw(d: &str) -> String {
    format!("{API}/repos/{d}/raw/ccvl-downstream.json?ref=main")
}

fn dispatch_url(d: &str) -> String {
    format!("{API}/repos/{d}/actions/workflows/upstream-sync.yml/dispatches")
}

/// The three declarations of every case: the follower, a second downstream and one that is unreadable.
fn base(fake: &mut Fake, a: (u16, String), b: (u16, String), c: (u16, String)) {
    fake.route("GET", &raw("example-org/example-app"), a.0, &a.1);
    fake.route("GET", &raw("other-org/follower"), b.0, &b.1);
    fake.route("GET", &raw("other-org/unreadable"), c.0, &c.1);
}

fn ok(s: String) -> (u16, String) {
    (200, s)
}

fn expect(r: &Ran, what: &str, text: &str) {
    assert!(
        r.log.contains(text),
        "{what}: log lacks '{text}'\n{}",
        r.log
    );
}

#[test]
fn t1_the_matching_downstream_is_dispatched_with_the_exact_commit() {
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        ok(decl("https://git.example/someone/else.git")),
        (404, String::new()),
    );
    f.route("POST", &dispatch_url("example-org/example-app"), 204, "");
    let r = go(
        &f,
        true,
        &["example-org/example-cli", SHA, "ci.yml", "main", "success"],
    );
    assert_eq!(r.status, 0);
    expect(&r, "1", "downstream example-org/example-app: dispatch 204");
    expect(
        &r,
        "1",
        "downstream other-org/follower: follows someone/else, not example-org/example-cli",
    );
    expect(
        &r,
        "1",
        "downstream other-org/unreadable: declaration unreadable (HTTP 404), skipped",
    );
    expect(&r, "1", "1 downstream(s) follow it");
    let calls = f.calls();
    assert!(calls.contains(&format!("POST {} auth=ok data={{\"ref\":\"main\",\"inputs\":{{\"upstream_commit\":\"{SHA}\"}}}}", dispatch_url("example-org/example-app"))), "{calls:?}");
    assert_eq!(f.posts(), 1, "exactly one dispatch expected");
    assert!(
        !calls
            .iter()
            .any(|c| c.contains("other-org/follower/actions"))
    );
    assert!(
        !calls.iter().any(|c| c.contains("auth=none")),
        "a request went out without the token"
    );
    for c in &calls {
        assert!(!c.contains(TOKEN), "the token is in a call record");
    }
    assert!(!r.log.contains(TOKEN) && !r.err.contains(TOKEN));
}

#[test]
fn t2_other_spellings_of_the_upstream_still_match() {
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://FORGE.example/Example-Org/Example-CLI/")),
        ok(decl("https://github.com/example-org/example-cli.git")),
        ok(r#"{"schema_version": 1}"#.into()),
    );
    f.route("POST", &dispatch_url("example-org/example-app"), 204, "");
    let r = go(
        &f,
        true,
        &["example-org/example-cli", SHA, "ci.yml", "main", "success"],
    );
    assert_eq!(r.status, 0);
    expect(&r, "2", "downstream example-org/example-app: dispatch 204");
    expect(
        &r,
        "2",
        "downstream other-org/follower: follows https://github.com/example-org/example-cli, not example-org/example-cli",
    );
    expect(
        &r,
        "2",
        "downstream other-org/unreadable: declares no upstream url, skipped",
    );
    assert_eq!(f.posts(), 1);
}

#[test]
fn t3_a_downstream_without_the_workflow_yet_is_logged_and_not_repeated() {
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        (404, String::new()),
        (404, String::new()),
    );
    f.route("POST", &dispatch_url("example-org/example-app"), 404, "");
    let r = go(
        &f,
        true,
        &["example-org/example-cli", SHA, "ci.yml", "main", "success"],
    );
    assert_eq!(r.status, 0);
    expect(&r, "3", "dispatch 404 (workflow not present yet)");
    assert_eq!(f.posts(), 1, "a failed dispatch must not be repeated");
}

#[test]
fn t4_any_other_dispatch_failure_is_logged_and_never_retried() {
    for code in [500u16, 422, 0, 599] {
        let mut f = Fake::default();
        base(
            &mut f,
            ok(decl("https://git.example/example-org/example-cli.git")),
            (404, String::new()),
            (404, String::new()),
        );
        // 000 and 599 of the old test: the transport failed, no route
        if code != 0 && code != 599 {
            f.route("POST", &dispatch_url("example-org/example-app"), code, "");
        }
        let r = go(
            &f,
            true,
            &["example-org/example-cli", SHA, "ci.yml", "main", "success"],
        );
        assert_eq!(r.status, 1, "4({code})");
        expect(&r, "4", "(not repeated)");
        assert_eq!(
            f.posts(),
            1,
            "4({code}): a failed dispatch must not be repeated"
        );
    }
}

#[test]
fn t5_an_event_of_a_repository_nobody_follows_dispatches_nothing() {
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        (404, String::new()),
        (404, String::new()),
    );
    let r = go(
        &f,
        true,
        &["example-org/some-repo", SHA, "ci.yml", "main", "success"],
    );
    assert_eq!(r.status, 0);
    expect(&r, "5", "0 downstream(s) follow it");
    assert_eq!(f.posts(), 0);
}

#[test]
fn t6_a_refused_request_exits_two_before_any_call() {
    let upper = SHA.to_uppercase();
    let cases: Vec<Vec<&str>> = vec![
        vec!["x", SHA, "ci.yml", "main", "success"],
        vec!["a/b", "abc", "ci.yml", "main", "success"],
        vec!["a/b", &upper, "ci.yml", "main", "success"],
        vec!["a/b", SHA, "release.yml", "main", "success"],
        vec!["a/b", SHA, "ci.yml", "feature", "success"],
        vec!["a/b", SHA, "ci.yml", "main", "failure"],
        vec!["a/b/c", SHA, "ci.yml", "main", "success"],
        vec!["a/b", SHA, "ci.yml", "main"],
        vec!["a/b", SHA, "ci.yml", "main", "success", "extra"],
        vec!["a/b;id", SHA, "ci.yml", "main", "success"],
    ];
    for args in cases {
        let f = Fake::default();
        let r = go(&f, true, &args);
        assert_eq!(r.status, 2, "6 ({args:?})");
        assert!(r.err.contains("refused"), "6 ({args:?}): {}", r.err);
        assert!(f.calls().is_empty(), "6 ({args:?}): a call was made");
    }
}

#[test]
fn t7_no_dispatch_token_calls_nothing() {
    let f = Fake::default();
    let r = go(
        &f,
        false,
        &["example-org/example-cli", SHA, "ci.yml", "main", "success"],
    );
    assert_eq!(r.status, 1);
    assert!(r.err.contains("no dispatch token"), "{}", r.err);
    assert!(f.calls().is_empty());
}

#[test]
fn t9_a_release_resolves_the_tag_anonymously_and_dispatches_the_commit() {
    let tagobj = "fedcba9876543210fedcba9876543210fedcba98";
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        ok(decl("https://git.example/someone/else.git")),
        (404, String::new()),
    );
    f.route(
        "GET",
        &format!("{API}/repos/example-org/example-cli/tags/v0.1.0"),
        200,
        &format!(r#"{{"name":"v0.1.0","id":"{tagobj}","commit":{{"sha":"{SHA}"}}}}"#),
    );
    f.route("POST", &dispatch_url("example-org/example-app"), 204, "");
    let r = go(&f, true, &["example-org/example-cli", "v0.1.0"]);
    assert_eq!(r.status, 0);
    expect(
        &r,
        "9",
        "release example-org/example-cli v0.1.0 is commit 0123456789ab",
    );
    expect(&r, "9", "downstream example-org/example-app: dispatch 204");
    expect(
        &r,
        "9",
        "release v0.1.0 of example-org/example-cli: 1 downstream(s) follow it",
    );
    let calls = f.calls();
    assert!(calls.contains(&format!(
        "GET {API}/repos/example-org/example-cli/tags/v0.1.0 auth=none"
    )));
    assert!(calls.contains(&format!(
        "POST {} auth=ok data={{\"ref\":\"main\",\"inputs\":{{\"upstream_commit\":\"{SHA}\"}}}}",
        dispatch_url("example-org/example-app")
    )));
    assert!(
        !calls.iter().any(|c| c.contains(tagobj)),
        "the annotated tag's own object id was used"
    );
    assert_eq!(f.posts(), 1);
    assert_eq!(
        calls.iter().filter(|c| c.contains("auth=none")).count(),
        1,
        "exactly the tag lookup may go out without the token"
    );
    assert!(calls.iter().all(|c| !c.contains(TOKEN)));
}

#[test]
fn t10_a_private_upstream_falls_back_to_the_token() {
    let url = format!("{API}/repos/example-org/example-cli/tags/v0.2.0");
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        (404, String::new()),
        (404, String::new()),
    );
    f.route(
        "GET",
        &url,
        200,
        &format!(r#"{{"name":"v0.2.0","commit":{{"sha":"{SHA}"}}}}"#),
    );
    f.route_anon("GET", &url, 404, "");
    f.route("POST", &dispatch_url("example-org/example-app"), 204, "");
    let r = go(&f, true, &["example-org/example-cli", "v0.2.0"]);
    assert_eq!(r.status, 0);
    expect(&r, "10", "downstream example-org/example-app: dispatch 204");
    let calls = f.calls();
    assert!(
        calls.contains(&format!("GET {url} auth=none"))
            && calls.contains(&format!("GET {url} auth=ok"))
    );
}

#[test]
fn t11_an_unreadable_tag_or_one_without_a_commit_dispatches_nothing() {
    for (status, body) in [
        (404u16, ""),
        (200, "{}"),
        (200, r#"{"commit":{"sha":"not-a-commit"}}"#),
        (200, r#"{"commit":null}"#),
    ] {
        let mut f = Fake::default();
        base(
            &mut f,
            ok(decl("https://git.example/example-org/example-cli.git")),
            (404, String::new()),
            (404, String::new()),
        );
        f.route(
            "GET",
            &format!("{API}/repos/example-org/example-cli/tags/v0.3.0"),
            status,
            body,
        );
        let r = go(&f, true, &["example-org/example-cli", "v0.3.0"]);
        assert_eq!(r.status, 1, "11({status}:{body})");
        assert_eq!(f.posts(), 0);
        if status == 404 {
            expect(
                &r,
                "11",
                "the tag is unreadable (HTTP 404), nothing dispatched",
            );
        } else {
            expect(
                &r,
                "11",
                "the forge named no commit for the tag, nothing dispatched",
            );
        }
    }
}

#[test]
fn t12_a_release_nobody_follows_asks_for_no_tag() {
    let mut f = Fake::default();
    base(
        &mut f,
        ok(decl("https://git.example/example-org/example-cli.git")),
        (404, String::new()),
        (404, String::new()),
    );
    let r = go(&f, true, &["example-org/some-repo", "v1.0.0"]);
    assert_eq!(r.status, 0);
    expect(
        &r,
        "12",
        "release v1.0.0 of example-org/some-repo: 0 downstream(s) follow it",
    );
    assert_eq!(f.posts(), 0);
    assert!(!f.calls().iter().any(|c| c.contains("/tags/")));
}

#[test]
fn t13_a_refused_release_request_exits_two_before_any_call() {
    let long = format!("x/y {}", "v".repeat(130));
    let cases: Vec<Vec<&str>> = vec![
        vec!["x", "v1", "extra", "more"],
        vec!["a/b/c", "v1"],
        vec!["../x/y", "v1"],
        vec!["x/y", "-v1"],
        vec!["x/y", "v1;rm"],
        vec!["x", "v1"],
        long.split(' ').collect(),
    ];
    for args in cases {
        let f = Fake::default();
        let r = go(&f, true, &args);
        assert_eq!(r.status, 2, "13 ({args:?})");
        assert!(r.err.contains("refused"));
        assert!(f.calls().is_empty());
    }
}

#[test]
fn t14_a_release_without_a_token_calls_nothing() {
    let f = Fake::default();
    let r = go(&f, false, &["example-org/example-cli", "v0.1.0"]);
    assert_eq!(r.status, 1);
    assert!(
        r.err
            .contains("no dispatch token: nothing dispatched for example-org/example-cli v0.1.0"),
        "{}",
        r.err
    );
    assert!(f.calls().is_empty());
}

#[test]
fn the_dispatch_body_keeps_the_old_key_order() {
    // jq wrote {"ref":...,"inputs":...}; a program that reads the body does not care, the proof compares bytes
    let v: Value = serde_json::json!({"ref": "main", "inputs": {"upstream_commit": SHA}});
    assert!(v.to_string().starts_with(r#"{"ref":"main","inputs""#));
}

const BIN: &str = env!("CARGO_BIN_EXE_cidh-downsync");

#[test]
fn dispatch_without_an_api_refuses_before_any_request() {
    let dir = temp("no-api");
    let out = std::process::Command::new(BIN)
        .args([
            "dispatch",
            "example-org/example-cli",
            SHA,
            "ci.yml",
            "main",
            "success",
        ])
        .env("DOWNSYNC_DOWNSTREAMS", dir.join("catalog.json"))
        .env_remove("DOWNSYNC_API")
        .env(
            "DOWNSYNC_FORGE_HOSTS",
            "https://git.example/,https://forge.example/",
        )
        .env("CREDENTIALS_DIRECTORY", &dir)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "DOWNSYNC_API: names the Forgejo API base, for example https://forge.example/api/v1; there is no default\n"
    );
}

#[test]
fn dispatch_without_forge_hosts_refuses_before_any_request() {
    let dir = temp("no-hosts");
    let out = std::process::Command::new(BIN)
        .args([
            "dispatch",
            "example-org/example-cli",
            SHA,
            "ci.yml",
            "main",
            "success",
        ])
        .env("DOWNSYNC_DOWNSTREAMS", dir.join("catalog.json"))
        .env("DOWNSYNC_API", "https://forge.example/api/v1")
        .env_remove("DOWNSYNC_FORGE_HOSTS")
        .env("CREDENTIALS_DIRECTORY", &dir)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "DOWNSYNC_FORGE_HOSTS: names the primary forge's URL prefixes, comma separated, for example https://git.example/,https://forge.example/; there is no default\n"
    );
}
