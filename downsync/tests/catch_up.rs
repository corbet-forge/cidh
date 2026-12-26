//! `catch-up` against a stand-in forge: what it dispatches, what it leaves alone and what it only reports.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use cidf::http::{Http, Request, Response};
use downsync::catch_up;
use downsync::dispatch::Out;
use downsync::hook::{Paths, Transports};

const UP: &str = "example-org/example-app";
const DOWN: &str = "other-org/follower";
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const RED: &str = "1111111111111111111111111111111111111111";

#[derive(Default)]
struct Forge {
    /// (part of the address, status, body); the first that matches answers
    routes: Vec<(String, u16, String)>,
    calls: Mutex<Vec<String>>,
}

impl Http for Forge {
    fn send(&self, r: &Request) -> cidf::Result<Response> {
        let call = format!("{} {}", r.method.as_str(), r.url);
        self.calls.lock().unwrap().push(call.clone());
        let (status, body) = self
            .routes
            .iter()
            .find(|(part, ..)| call.contains(part.as_str()))
            .map_or((404, String::new()), |(_, s, b)| (*s, b.clone()));
        Ok(Response {
            status,
            headers: vec![],
            body: body.into_bytes(),
            url: r.url.clone(),
        })
    }
}

/// A forge on which the follower is behind by one green commit (the branch tip is not green) and `UP` released
/// `v1.0.0` without a status; `first` overrides.
fn forge(first: &[(&str, u16, &str)]) -> Forge {
    let none = r#"{"total_count":0,"workflow_runs":[]}"#;
    let declaration = format!(r#"{{"upstream":{{"url":"https://git.example/{UP}.git"}}}}"#);
    let commits = format!(r#"[{{"sha":"{RED}"}},{{"sha":"{SHA}"}}]"#);
    let green = format!("head_sha={SHA}&workflow_id=ci.yml");
    let now = published(0);
    let releases = format!(r#"[{{"tag_name":"v1.0.0","draft":false,"published_at":"{now}"}}]"#);
    let tag = format!(r#"{{"commit":{{"sha":"{SHA}"}}}}"#);
    let mut f = Forge::default();
    let mut add = |part: &str, status: u16, body: &str| {
        f.routes.push((part.into(), status, body.into()));
    };
    for (part, status, body) in first {
        add(part, *status, body);
    }
    add("raw/ccvl-downstream.json", 200, &declaration);
    add("/commits?sha=main", 200, &commits);
    add(&green, 200, r#"{"total_count":1}"#);
    add("/actions/runs?", 200, none);
    add("/compare/main...", 200, r#"{"total_commits":3}"#);
    add("/dispatches", 204, "");
    add("/releases?", 200, &releases);
    add("/tags/v1.0.0", 200, &tag);
    add("/status", 200, r#"{"statuses":[{"context":"ci"}]}"#);
    f
}

/// Now less `hours`, as the forge writes it (days only move back, so the date stays valid).
fn published(hours: u64) -> String {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - hours * 3600;
    let (days, secs) = (t / 86_400, t % 86_400);
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + u64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

fn run(name: &str, forge: Forge) -> (i32, String, String, Vec<String>) {
    run_as(name, forge, false)
}

fn run_as(name: &str, forge: Forge, dry: bool) -> (i32, String, String, Vec<String>) {
    let dir = std::env::temp_dir().join(format!("catch-up-{name}-{}", std::process::id()));
    for sub in ["hooks", "credentials", "work"] {
        std::fs::create_dir_all(dir.join(sub)).unwrap();
    }
    std::fs::write(
        dir.join("hooks/downsync.json"),
        format!(r#"{{"downstreams":["{DOWN}"]}}"#),
    )
    .unwrap();
    std::fs::write(
        dir.join("hooks/release-catalog.json"),
        format!(r#"{{"repos":{{"{UP}":{{}}}}}}"#),
    )
    .unwrap();
    std::fs::write(dir.join("credentials/dispatch_token"), "dtok\n").unwrap();
    std::fs::write(dir.join("credentials/FORGEJO_TOKEN"), "ftok\n").unwrap();
    let paths = Paths {
        hooks: dir.join("hooks"),
        credentials: dir.join("credentials"),
        state: dir.join("state"),
        work: dir.join("work"),
        shm: dir.join("shm"),
        api: "http://forge.invalid/api/v1".into(),
        release_catalog: dir.join("hooks/release-catalog.json"),
        forge_hosts: vec!["https://git.example/".into()],
        catalog_repo: "example-org/example-config".into(),
        target: String::new(),
        commit_name: String::new(),
        commit_email: String::new(),
    };
    let forge = Arc::new(forge);
    let t = Transports {
        catalog: forge.clone(),
        dispatch: forge.clone(),
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = catch_up::run(
        &t,
        &paths,
        Some("48".into()),
        dry,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    std::fs::remove_dir_all(&dir).unwrap();
    let posts = forge
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("POST"))
        .cloned()
        .collect();
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
        posts,
    )
}

const HANDED: (&str, u16, &str) = (
    "/status",
    200,
    r#"{"statuses":[{"context":"release-publish"}]}"#,
);

#[test]
fn a_downstream_that_is_behind_is_dispatched_the_newest_green_commit() {
    let (code, out, err, posts) = run("behind", forge(&[HANDED]));
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(posts.len(), 1, "{out}");
    assert!(posts[0].contains(&format!(
        "/repos/{DOWN}/actions/workflows/upstream-sync.yml/dispatches"
    )));
    assert!(
        out.contains(&format!("{DOWN}: dispatched 0123456789ab")),
        "{out}"
    );
}

#[test]
fn a_dry_run_names_the_dispatch_and_sends_nothing() {
    let (code, out, err, posts) = run_as("dry", forge(&[HANDED]), true);
    assert_eq!((code, posts.len()), (catch_up::BEHIND, 0), "{out}{err}");
    assert!(
        out.contains(&format!(
            "{DOWN}: would dispatch 0123456789ab of {UP}, behind since"
        )),
        "{out}"
    );
    assert!(out.contains("1 behind, 0 could not be asked"), "{out}");
}

#[test]
fn a_dry_run_tells_nothing_behind_from_behind_and_from_not_asked() {
    let taken = ("/compare/main...", 200, r#"{"total_commits":0}"#);
    let (code, out, err, _) = run_as("dry-none", forge(&[taken, HANDED]), true);
    assert_eq!(code, 0, "{out}{err}");
    let since = r#"{"total_commits":2,"commits":[{"commit":{"committer":{"date":"2026-12-02T00:00:00Z"}}},{"commit":{"committer":{"date":"2026-12-01T00:00:00Z"}}}]}"#;
    let (code, out, _, _) = run_as(
        "dry-since",
        forge(&[("/compare/main...", 200, since), HANDED]),
        true,
    );
    assert_eq!(code, catch_up::BEHIND, "{out}");
    assert!(out.contains("behind since 2026-12-01T00:00:00Z"), "{out}");
    let (code, _, err, _) = run_as(
        "dry-refused",
        forge(&[("/commits?sha=main", 403, "")]),
        true,
    );
    assert_eq!(code, 1, "{err}");
}

#[test]
fn a_downstream_that_took_the_commit_is_not_dispatched_again() {
    let taken = ("/compare/main...", 200, r#"{"total_commits":0}"#);
    let (code, out, err, posts) = run("taken", forge(&[taken, HANDED]));
    assert_eq!((code, posts.len()), (0, 0), "{out}{err}");
    assert!(out.contains("already holds"), "{out}");
}

#[test]
fn nothing_is_dispatched_while_a_release_of_either_repository_runs() {
    for (name, repo) in [("run-up", UP), ("run-down", DOWN)] {
        for status in ["running", "waiting", "blocked"] {
            let at = format!("/repos/{repo}/actions/runs?workflow_id=release.yml&status={status}");
            let (code, out, err, posts) =
                run(name, forge(&[(&at, 200, r#"{"total_count":1}"#), HANDED]));
            assert_eq!((code, posts.len()), (1, 0), "{repo} {status}: {out}{err}");
            assert!(
                err.contains(DOWN) && err.contains("held back"),
                "{out}{err}"
            );
        }
    }
}

#[test]
fn what_cannot_be_told_or_made_fails_and_names_the_repository() {
    for (name, route) in [
        ("no-compare", ("/compare/main...", 500, "")),
        ("no-commits", ("/commits?sha=main", 403, "")),
        ("no-runs", ("/actions/runs?", 500, "")),
        ("no-declaration", ("raw/ccvl-downstream.json", 500, "")),
        ("refused", ("/dispatches", 500, "")),
    ] {
        let (code, _, err, _) = run(name, forge(&[route, HANDED]));
        assert_eq!(code, 1, "{name}: {err}");
        assert!(err.contains(DOWN), "{name}: {err}");
    }
}

#[test]
fn a_release_that_was_not_handed_over_is_reported_and_nothing_is_sent_for_it() {
    let taken = ("/compare/main...", 200, r#"{"total_commits":0}"#);
    let (code, _, err, posts) = run("missed", forge(&[taken]));
    assert_eq!((code, posts.len()), (1, 0), "{err}");
    assert!(
        err.contains(&format!("{UP}: release v1.0.0, published ")),
        "{err}"
    );
}

#[test]
fn a_release_that_just_left_the_look_back_is_named_a_last_time_and_fails_nothing() {
    let taken = ("/compare/main...", 200, r#"{"total_commits":0}"#);
    let list = format!(
        r#"[{{"tag_name":"v0.9.0","draft":false,"published_at":"{}"}}]"#,
        published(60)
    );
    let tag = format!(r#"{{"commit":{{"sha":"{SHA}"}}}}"#);
    let (code, out, err, _) = run(
        "left",
        forge(&[
            taken,
            ("/releases?", 200, &list),
            ("/tags/v0.9.0", 200, &tag),
        ]),
    );
    assert_eq!(code, 0, "{out}{err}");
    assert!(
        out.contains(&format!("{UP}: release v0.9.0")) && out.contains("for the last time"),
        "{out}"
    );
}

#[test]
fn an_old_release_a_draft_and_a_running_release_are_not_reported() {
    let taken = ("/compare/main...", 200, r#"{"total_commits":0}"#);
    let old = format!(
        r#"[{{"tag_name":"v0.9.0","draft":false,"published_at":"{}"}},{{"tag_name":"v2.0.0","draft":true}}]"#,
        published(73)
    );
    let (code, out, err, _) = run("old", forge(&[taken, ("/releases?", 200, &old)]));
    assert_eq!(code, 0, "{out}{err}");
    assert!(!out.contains("v0.9.0"), "{out}");
    let at = format!("/repos/{UP}/actions/runs?workflow_id=release.yml&status=running");
    let (code, out, err, _) = run(
        "releasing",
        forge(&[taken, (&at, 200, r#"{"total_count":1}"#)]),
    );
    assert_eq!(code, 0, "{out}{err}");
}

#[test]
fn an_answer_that_is_no_list_is_not_an_empty_one() {
    for (name, route) in [
        ("commits-object", ("/commits?sha=main", 200, "{}")),
        ("releases-object", ("/releases?", 200, "{}")),
    ] {
        let (code, _, err, _) = run(name, forge(&[route, HANDED]));
        assert_eq!(code, 1, "{name}: {err}");
        assert!(err.contains("not a list"), "{name}: {err}");
    }
}
