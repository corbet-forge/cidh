//! The hooks refuse to start without the catalog repository or (for handoff) the release host: there is no default
//! for either, and a refusal makes no request.

use std::sync::Arc;

use cidf::http::{Http, Request, Response};
use downsync::dispatch::Out;
use downsync::hook::{self, Paths, Transports};

struct Fake {
    calls: std::sync::Mutex<Vec<String>>,
}

impl Http for Fake {
    fn send(&self, r: &Request) -> cidf::Result<Response> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("{} {}", r.method.as_str(), r.url));
        Ok(Response {
            status: 200,
            headers: vec![],
            body: b"{}".to_vec(),
            url: r.url.clone(),
        })
    }
}

fn paths(catalog_repo: &str, target: &str) -> Paths {
    let dir =
        std::path::PathBuf::from(format!("/nonexistent-downsync-test-{}", std::process::id()));
    Paths {
        hooks: dir.join("hooks"),
        credentials: dir.join("credentials"),
        state: dir.join("state"),
        work: dir.join("work"),
        shm: dir.join("shm"),
        api: "http://forge.invalid/api/v1".into(),
        release_catalog: dir.join("release-catalog.json"),
        forge_hosts: vec![
            "https://git.example/".into(),
            "https://forge.example/".into(),
        ],
        catalog_repo: catalog_repo.into(),
        target: target.into(),
        commit_name: "Example Maintainer".into(),
        commit_email: "maint@example.invalid".into(),
    }
}

fn transports(fake: &Arc<Fake>) -> Transports {
    Transports {
        catalog: fake.clone(),
        dispatch: fake.clone(),
    }
}

#[test]
fn handoff_without_a_target_refuses_before_any_request() {
    let fake = Arc::new(Fake {
        calls: Default::default(),
    });
    let t = transports(&fake);
    let p = paths("example-org/example-config", "");
    let args = vec!["example-org/example-app".to_string(), "v1.0.0".to_string()];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::handoff(
        &t,
        &p,
        &args,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let err = String::from_utf8(err).unwrap();
    assert_eq!(
        err,
        "DOWNSYNC_HANDOFF_TARGET: names the release host as user@address; there is no default\n"
    );
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[test]
fn downsync_without_a_catalog_repo_refuses_before_any_request() {
    let fake = Arc::new(Fake {
        calls: Default::default(),
    });
    let t = transports(&fake);
    let p = paths("", "user@release.example");
    let args = vec![
        "example-org/example-app".to_string(),
        "0123456789abcdef0123456789abcdef01234567".to_string(),
        "ci.yml".to_string(),
        "main".to_string(),
        "success".to_string(),
    ];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::downsync(
        &t,
        &p,
        &args,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let err = String::from_utf8(err).unwrap();
    assert_eq!(
        err,
        "DOWNSYNC_CATALOG_REPO: names the repository (owner/repo) of the live catalog; there is no default\n"
    );
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[test]
fn downsync_without_a_forge_api_refuses_before_any_request() {
    let fake = Arc::new(Fake {
        calls: Default::default(),
    });
    let t = transports(&fake);
    let mut p = paths("example-org/example-config", "user@release.example");
    p.api = String::new();
    let args = vec![
        "example-org/example-app".to_string(),
        "0123456789abcdef0123456789abcdef01234567".to_string(),
        "ci.yml".to_string(),
        "main".to_string(),
        "success".to_string(),
    ];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::downsync(
        &t,
        &p,
        &args,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let err = String::from_utf8(err).unwrap();
    assert_eq!(
        err,
        "DOWNSYNC_FORGE_API: names the Forgejo API base (or FORGEJO_URL), for example https://forge.example/api/v1; there is no default\n"
    );
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[test]
fn downsync_without_forge_hosts_refuses_before_any_request() {
    let fake = Arc::new(Fake {
        calls: Default::default(),
    });
    let t = transports(&fake);
    let mut p = paths("example-org/example-config", "user@release.example");
    p.forge_hosts = Vec::new();
    let args = vec![
        "example-org/example-app".to_string(),
        "0123456789abcdef0123456789abcdef01234567".to_string(),
        "ci.yml".to_string(),
        "main".to_string(),
        "success".to_string(),
    ];
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = hook::downsync(
        &t,
        &p,
        &args,
        &mut Out {
            out: &mut out,
            err: &mut err,
        },
    );
    assert_eq!(status, 1);
    let err = String::from_utf8(err).unwrap();
    assert_eq!(
        err,
        "DOWNSYNC_FORGE_HOSTS: names the primary forge's URL prefixes, comma separated, for example https://git.example/,https://forge.example/; there is no default\n"
    );
    assert!(fake.calls.lock().unwrap().is_empty());
}
