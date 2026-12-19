//! The production transport: cidf's HTTP client over HTTPS, trusting what the bridge image trusts (`SSL_CERT_FILE`).
//! A local TLS 1.3 forge with a throwaway CA answers a release's fan-out; the same run against a forge of another CA
//! dispatches nothing.

mod support;

use std::process::Command;
use std::sync::{Arc, Mutex};

const BIN: &str = env!("CARGO_BIN_EXE_cidh-downsync");
const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

fn run(url: &str, ca: &std::path::Path, dir: &std::path::Path) -> (i32, String) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(
        dir.join("catalog.json"),
        r#"{"downstreams": ["down/stream"]}"#,
    )
    .unwrap();
    std::fs::write(dir.join("dispatch_token"), "not-a-real-token").unwrap();
    let o = Command::new(BIN)
        .args(["dispatch", "up/stream", "v1.0.0"])
        .env("DOWNSYNC_DOWNSTREAMS", dir.join("catalog.json"))
        .env("DOWNSYNC_API", format!("{url}/api/v1"))
        .env(
            "DOWNSYNC_FORGE_HOSTS",
            "https://git.example/,https://forge.example/",
        )
        .env("CREDENTIALS_DIRECTORY", dir)
        .env("SSL_CERT_FILE", ca)
        .output()
        .unwrap();
    (
        o.status.code().unwrap(),
        String::from_utf8_lossy(&o.stdout).into_owned() + &String::from_utf8_lossy(&o.stderr),
    )
}

#[test]
fn a_release_fan_out_runs_over_https_with_the_trusted_ca_only() {
    let tmp = std::env::temp_dir().join(format!("cidh-downsync-tls-{}", std::process::id()));
    let (ca, chain, key) = support::throwaway_ca(&tmp.join("a"));
    let (other_ca, _, _) = support::throwaway_ca(&tmp.join("b"));
    let posts = Arc::new(Mutex::new(0u32));
    let p = posts.clone();
    let f = support::start_tls(
        move |r| {
            if r.method == "POST"
                && r.path
                    .ends_with("/actions/workflows/upstream-sync.yml/dispatches")
            {
                *p.lock().unwrap() += 1;
                return (204, String::new());
            }
            if r.path
                .contains("/repos/down/stream/raw/ccvl-downstream.json")
            {
                return (
                    200,
                    r#"{"schema_version": 1, "upstream": {"remote": "upstream", "branch": "main", "url": "https://git.example/up/stream.git"}}"#.into(),
                );
            }
            if r.path.ends_with("/repos/up/stream/tags/v1.0.0") {
                return (
                    200,
                    format!(r#"{{"name":"v1.0.0","commit":{{"sha":"{SHA}"}}}}"#),
                );
            }
            (404, String::new())
        },
        &chain,
        &key,
    );
    let (code, text) = run(&f.url, &ca, &tmp.join("run-a"));
    assert_eq!(code, 0, "{text}");
    assert!(
        text.contains("release up/stream v1.0.0 is commit 0123456789ab"),
        "{text}"
    );
    assert!(
        text.contains("downstream down/stream: dispatch 204"),
        "{text}"
    );
    assert_eq!(*posts.lock().unwrap(), 1);
    // a forge of another CA is not trusted: no dispatch
    let (_, text) = run(&f.url, &other_ca, &tmp.join("run-b"));
    assert_eq!(*posts.lock().unwrap(), 1, "{text}");
    assert!(!text.contains("dispatch 204"), "{text}");
}
