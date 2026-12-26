//! Ported from the configuration repository's `tools/tests/webhook-relay-wake.test.py` (the relay half; the `wake-drain` half is the receiving
//! side and belongs to the runner dispatcher): the wake-up, the push path with its forward, the Flux poke, and the
//! confirmation against a fake Kubernetes API that plays source-controller.

mod support;

use std::net::UdpSocket;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use hmac::{Hmac, KeyInit, Mac};
use relay::config::Config;
use relay::core::{Request, Response};
use relay::flux::{Code, Flux};
use relay::http::{HttpForwarder, UdpWaker};
use relay::{Forwarder, Logger, Relay, WakeProbe, Waker};
use serde_json::{Value, json};
use sha2::Sha256;

const OLD: &str = "87046c3d00000000000000000000000000000000";
const NEW: &str = "e0467efa11111111111111111111111111111111";
const NEWER: &str = "f00dcafe22222222222222222222222222222222";

/// Collects the relay's own lines (`log`) and the handler's (`access`).
#[derive(Default)]
struct Lines {
    log: Mutex<Vec<String>>,
    access: Mutex<Vec<String>>,
}

impl Logger for Lines {
    fn log(&self, text: &str) {
        self.log.lock().unwrap().push(text.to_string());
    }
    fn access(&self, _peer: &str, text: &str) {
        self.access.lock().unwrap().push(text.to_string());
    }
}

impl Lines {
    fn logs(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
    fn has(&self, f: impl Fn(&str) -> bool) -> bool {
        self.log.lock().unwrap().iter().any(|l| f(l))
    }
}

/// The fake Kubernetes API that plays source-controller: every poke is a fetch, and what the fetch reads decides the revision.
/// `reads(n, commit)`: the commit the n-th fetch of this commit's push reads, or None to keep the revision.
type Reads = Box<dyn Fn(usize, &str) -> Option<String> + Send + Sync>;

struct FakeKube {
    state: Mutex<KubeState>,
    reads: Reads,
    get_code: u16,
}

struct KubeState {
    revision: String,
    pokes: Vec<String>,
    gets: usize,
}

impl FakeKube {
    fn new(
        reads: impl Fn(usize, &str) -> Option<&'static str> + Send + Sync + 'static,
        get_code: u16,
    ) -> Arc<FakeKube> {
        Arc::new(FakeKube {
            state: Mutex::new(KubeState {
                revision: format!("green@sha1:{OLD}"),
                pokes: vec![],
                gets: 0,
            }),
            reads: Box::new(move |n, c| reads(n, c).map(String::from)),
            get_code,
        })
    }
    fn commit_of(value: &str) -> &'static str {
        let short = value.rsplit('-').next().unwrap();
        [OLD, NEW, NEWER]
            .into_iter()
            .find(|c| c.starts_with(short))
            .unwrap_or(OLD)
    }
    fn pokes_of(&self, commit: &str) -> usize {
        let s = self.state.lock().unwrap();
        s.pokes
            .iter()
            .filter(|v| v.ends_with(&format!("-{}", &commit[..12])))
            .count()
    }
    fn pokes(&self) -> Vec<String> {
        self.state.lock().unwrap().pokes.clone()
    }
    fn gets(&self) -> usize {
        self.state.lock().unwrap().gets
    }
    fn revision(&self) -> String {
        self.state.lock().unwrap().revision.clone()
    }
}

impl Flux for FakeKube {
    fn call(&self, body: Option<&[u8]>) -> (Code, Vec<u8>) {
        let mut s = self.state.lock().unwrap();
        match body {
            Some(b) => {
                let v: Value = serde_json::from_slice(b).unwrap();
                let value = v["metadata"]["annotations"]["reconcile.fluxcd.io/requestedAt"]
                    .as_str()
                    .unwrap()
                    .to_string();
                s.pokes.push(value.clone());
                let n = s
                    .pokes
                    .iter()
                    .filter(|p| p.ends_with(&value[value.len() - 12..]))
                    .count();
                if let Some(read) = (self.reads)(n, Self::commit_of(&value)) {
                    s.revision = format!("green@sha1:{read}");
                }
                (Code::Http(200), b"{}".to_vec())
            }
            None => {
                s.gets += 1;
                if self.get_code != 200 {
                    return (Code::Http(self.get_code), b"{}".to_vec());
                }
                (
                    Code::Http(200),
                    json!({"status": {"artifact": {"revision": s.revision}}})
                        .to_string()
                        .into_bytes(),
                )
            }
        }
    }
}

struct NoFlux;
impl Flux for NoFlux {
    fn call(&self, _: Option<&[u8]>) -> (Code, Vec<u8>) {
        (Code::Net("unused".into()), vec![])
    }
}

/// A `Flux` that records the pokes only (`flux_server` of the old test: `flux_fetch` replaced by a recorder).
struct PokeRecorder(Mutex<Vec<String>>);
impl Flux for PokeRecorder {
    fn call(&self, body: Option<&[u8]>) -> (Code, Vec<u8>) {
        if let Some(b) = body {
            let v: Value = serde_json::from_slice(b).unwrap();
            self.0.lock().unwrap().push(
                v["metadata"]["annotations"]["reconcile.fluxcd.io/requestedAt"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        (Code::Http(200), b"{}".to_vec())
    }
}

fn config(env: &[(&str, &str)]) -> Config {
    let mut cfg = Config {
        upstream: "http://127.0.0.1:9/".into(),
        from_prefix: "a".into(),
        to_prefix: "b".into(),
        wake_host: String::new(),
        wake_port: 0,
        flux_source: String::new(),
        flux_ref: String::new(),
        api: String::new(),
        sa_dir: Default::default(),
        confirm_first: 2.0,
        confirm_cap: 64.0,
        confirm_total: 300.0,
        wake_confirm_first: 1.0,
        wake_confirm_cap: 8.0,
        wake_confirm_total: 0.0,
    };
    for (k, v) in env {
        match *k {
            "UPSTREAM" => cfg.upstream = (*v).into(),
            "FROM_PREFIX" => cfg.from_prefix = (*v).into(),
            "TO_PREFIX" => cfg.to_prefix = (*v).into(),
            "WAKE_HOST" => cfg.wake_host = (*v).into(),
            "WAKE_PORT" => cfg.wake_port = v.parse().unwrap(),
            "FLUX_SOURCE" => cfg.flux_source = (*v).into(),
            "FLUX_REF" => cfg.flux_ref = (*v).into(),
            "CONFIRM_FIRST" => cfg.confirm_first = v.parse().unwrap(),
            "CONFIRM_CAP" => cfg.confirm_cap = v.parse().unwrap(),
            "CONFIRM_TOTAL" => cfg.confirm_total = v.parse().unwrap(),
            "WAKE_CONFIRM_FIRST" => cfg.wake_confirm_first = v.parse().unwrap(),
            "WAKE_CONFIRM_CAP" => cfg.wake_confirm_cap = v.parse().unwrap(),
            "WAKE_CONFIRM_TOTAL" => cfg.wake_confirm_total = v.parse().unwrap(),
            other => panic!("{other}"),
        }
    }
    cfg
}

fn relay_with(
    env: &[(&str, &str)],
    flux: Arc<dyn Flux>,
    waker: Box<dyn Waker>,
    forwarder: Box<dyn Forwarder>,
) -> (Arc<Relay>, Arc<Lines>) {
    let lines = Arc::new(Lines::default());
    (
        Relay::new(
            config(env),
            b"s3cret\n",
            flux,
            waker,
            forwarder,
            lines.clone(),
        ),
        lines,
    )
}

fn relay_with_probe(
    env: &[(&str, &str)],
    flux: Arc<dyn Flux>,
    waker: Box<dyn Waker>,
    probe: Box<dyn WakeProbe>,
    forwarder: Box<dyn Forwarder>,
) -> (Arc<Relay>, Arc<Lines>) {
    let lines = Arc::new(Lines::default());
    (
        Relay::with_wake_probe(
            config(env),
            b"s3cret\n",
            flux,
            waker,
            probe,
            forwarder,
            lines.clone(),
        ),
        lines,
    )
}

fn req(path: &str, event: &str, body: &[u8], sig: Option<&str>) -> Request {
    let mut headers = vec![("X-Forgejo-Event".to_string(), event.to_string())];
    if let Some(s) = sig {
        headers.push(("X-Forgejo-Signature".to_string(), s.to_string()));
    }
    Request {
        line: String::new(),
        method: "POST".into(),
        path: path.into(),
        headers,
        length: Some(body.len() as i64),
        body: body.to_vec(),
    }
}

fn post(r: &Arc<Relay>, path: &str, event: &str) -> u16 {
    r.handle(&req(path, event, b"{}", None), "peer").status
}

fn signed_push(r: &Arc<Relay>, git_ref: &str, html_url: &str, after: &str) -> Response {
    let body = json!({"ref": git_ref, "after": after, "repository": {"html_url": html_url}})
        .to_string()
        .into_bytes();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"s3cret").unwrap();
    mac.update(&body);
    let sig: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    r.handle(&req("/api/webhook", "push", &body, Some(&sig)), "peer")
}

fn push(r: &Arc<Relay>, git_ref: &str, after: &str) -> u16 {
    signed_push(r, git_ref, "a/x", after).status
}

fn until(lines: &Lines, what: &str, pred: impl Fn(&Lines) -> bool) {
    let end = Instant::now() + Duration::from_secs(8);
    while !pred(lines) {
        assert!(
            Instant::now() < end,
            "timed out waiting for {what} (log: {:?})",
            lines.logs()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn plain_relay(env: &[(&str, &str)]) -> (Arc<Relay>, Arc<Lines>) {
    relay_with(
        env,
        Arc::new(NoFlux),
        Box::new(UdpWaker),
        Box::new(HttpForwarder),
    )
}

#[test]
fn wake_sends_one_data_free_datagram_and_other_events_send_nothing() {
    let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
    let port = rx.local_addr().unwrap().port().to_string();
    let (r, lines) = plain_relay(&[("WAKE_HOST", "127.0.0.1"), ("WAKE_PORT", &port)]);
    rx.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    assert_eq!(
        post(&r, "/wake", "workflow_job_waiting"),
        202,
        "wake answers 202"
    );
    let mut buf = [0u8; 64];
    let n = rx.recv(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"w", "one data-free datagram");
    assert_eq!(lines.access.lock().unwrap().as_slice(), ["wake sent"]);
    rx.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    for ev in ["push", "workflow_job_running", ""] {
        assert_eq!(post(&r, "/wake", ev), 202, "{ev:?} answers 202");
    }
    assert!(
        rx.recv(&mut buf).is_err(),
        "an event other than workflow_job_waiting sent a datagram"
    );
    assert_eq!(
        post(&r, "/api/webhook", "push"),
        403,
        "the unsigned Argo CD path is still refused"
    );
    assert_eq!(post(&r, "/nope", "push"), 404, "other paths are 404");
    let (r2, _) = plain_relay(&[("WAKE_HOST", ""), ("WAKE_PORT", "0")]);
    assert_eq!(
        post(&r2, "/wake", "workflow_job_waiting"),
        202,
        "no target configured: 202, nothing sent"
    );
}

#[test]
fn the_door_refuses_what_it_should() {
    let (r, lines) = plain_relay(&[]);
    let get = |p: &str| {
        r.handle(
            &Request {
                line: String::new(),
                method: "GET".into(),
                path: p.into(),
                headers: vec![],
                length: Some(0),
                body: vec![],
            },
            "p",
        )
    };
    let h = get("/healthz");
    assert_eq!((h.status, h.text.as_str()), (200, "ok"));
    assert_eq!(get("/other").status, 404);
    // too long, not signed, not JSON
    let mut big = req("/api/webhook", "push", b"x", None);
    big.length = Some(4 << 20 | 1);
    assert_eq!(r.handle(&big, "p").status, 413);
    assert_eq!(
        r.handle(&req("/api/webhook", "push", b"", None), "p")
            .status,
        413
    );
    let mut wake_big = req("/wake", "workflow_job_waiting", b"", None);
    wake_big.length = Some((4 << 20) + 1);
    assert_eq!(r.handle(&wake_big, "p").status, 413);
    assert_eq!(
        r.handle(&req("/api/webhook", "push", b"{}", Some("deadbeef")), "p")
            .status,
        403
    );
    assert!(
        lines
            .access
            .lock()
            .unwrap()
            .iter()
            .any(|l| l == "refused: bad signature")
    );
    // no signature header, and an empty one
    for signature in [None, Some("")] {
        assert_eq!(
            r.handle(&req("/api/webhook", "push", b"{}", signature), "p")
                .status,
            403
        );
    }
    // a correctly signed body that is not JSON
    let mut mac = Hmac::<Sha256>::new_from_slice(b"s3cret").unwrap();
    mac.update(b"nope");
    let sig: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        r.handle(&req("/api/webhook", "push", b"nope", Some(&sig)), "p")
            .status,
        400
    );
    // another event is ignored (signed)
    let mut mac = Hmac::<Sha256>::new_from_slice(b"s3cret").unwrap();
    mac.update(b"{}");
    let sig: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        r.handle(&req("/api/webhook", "issues", b"{}", Some(&sig)), "p")
            .status,
        202
    );
}

#[test]
fn a_signed_push_is_forwarded_with_the_host_rewritten_and_signed_again() {
    let got = Arc::new(Mutex::new(
        Vec::<(Option<String>, Option<String>, String)>::new(),
    ));
    let g = got.clone();
    let up = support::start(move |r| {
        g.lock().unwrap().push((
            r.header("X-Gogs-Event").map(String::from),
            r.header("X-Gogs-Signature").map(String::from),
            r.body.clone(),
        ));
        (200, String::new())
    });
    let url = format!("{}/api/webhook", up.url);
    let (r, _) = plain_relay(&[
        ("UPSTREAM", &url),
        ("FROM_PREFIX", "https://forge.example/"),
        ("TO_PREFIX", "https://git.example/"),
    ]);
    let resp = signed_push(
        &r,
        "refs/heads/main",
        "https://forge.example/o/r",
        "abc123def4567890",
    );
    assert_eq!(
        resp.status, 200,
        "a signed push is forwarded and the upstream's 200 passed on"
    );
    let got = got.lock().unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0.as_deref(), Some("push"), "one forward, event push");
    let body: Value = serde_json::from_str(&got[0].2).unwrap();
    assert_eq!(
        body["repository"]["html_url"], "https://git.example/o/r",
        "the host is rewritten"
    );
    assert_eq!(
        got[0].1.as_deref(),
        Some(r.sign(got[0].2.as_bytes()).as_str()),
        "the forward is signed again with the same secret"
    );
    // the bytes are what json.dumps writes
    assert_eq!(
        got[0].2,
        r#"{"ref": "refs/heads/main", "after": "abc123def4567890", "repository": {"html_url": "https://git.example/o/r"}}"#
    );
}

fn flux_relay(env: &[(&str, &str)]) -> (Arc<Relay>, Arc<PokeRecorder>) {
    let rec = Arc::new(PokeRecorder(Mutex::new(vec![])));
    let mut all = vec![("CONFIRM_TOTAL", "0")];
    all.extend_from_slice(env);
    let (r, _) = relay_with(
        &all,
        rec.clone(),
        Box::new(UdpWaker),
        Box::new(HttpForwarder),
    );
    (r, rec)
}

fn commits(rec: &PokeRecorder) -> Vec<String> {
    rec.0
        .lock()
        .unwrap()
        .iter()
        .map(|v| v.rsplit('-').next().unwrap().to_string())
        .collect()
}

#[test]
fn a_push_of_the_flux_ref_asks_flux_once() {
    let green = [
        ("FLUX_SOURCE", "flux-system/flux-system"),
        ("FLUX_REF", "refs/heads/green"),
    ];
    let (r, rec) = flux_relay(&green);
    assert_eq!(
        push(&r, "refs/heads/green", "abc123def4567890"),
        502,
        "a signed push with the upstream unreachable still answers 502"
    );
    assert_eq!(
        commits(&rec),
        ["abc123def456"],
        "a push of green asked Flux to fetch once, with the commit"
    );
    assert_eq!(push(&r, "refs/heads/main", "abc123def4567890"), 502);
    assert_eq!(commits(&rec).len(), 1, "a push of main does not ask Flux");
    let (r, rec) = flux_relay(&[("FLUX_SOURCE", ""), ("FLUX_REF", "refs/heads/green")]);
    assert_eq!(push(&r, "refs/heads/green", "abc123def4567890"), 502);
    assert!(
        commits(&rec).is_empty(),
        "FLUX_SOURCE unset: Flux is never asked"
    );
    let mut env = green.to_vec();
    env.push(("UPSTREAM", ""));
    let (r, rec) = flux_relay(&env);
    assert_eq!(push(&r, "refs/heads/green", "abc123def4567890"), 202);
    assert_eq!(
        commits(&rec),
        ["abc123def456"],
        "UPSTREAM unset: Flux is asked, nothing is forwarded, 202"
    );
    assert_eq!(push(&r, "refs/heads/main", "abc123def4567890"), 202);
    assert_eq!(
        commits(&rec).len(),
        1,
        "UPSTREAM unset: a push of another ref is answered 202"
    );
    assert_eq!(
        post(&r, "/api/webhook", "push"),
        403,
        "UPSTREAM unset: an unsigned post is still refused"
    );
}

fn confirming(kube: Arc<FakeKube>, env: &[(&str, &str)]) -> (Arc<Relay>, Arc<Lines>) {
    let mut all = vec![
        ("FLUX_SOURCE", "flux-system/flux-system"),
        ("FLUX_REF", "refs/heads/green"),
        ("UPSTREAM", ""),
        ("CONFIRM_FIRST", "0.05"),
        ("CONFIRM_CAP", "0.2"),
        ("CONFIRM_TOTAL", "5"),
    ];
    all.extend_from_slice(env);
    relay_with(&all, kube, Box::new(UdpWaker), Box::new(HttpForwarder))
}

fn second_read(n: usize, commit: &str) -> Option<&'static str> {
    // tonight, exactly: the first fetch after the poke reads the OLD green, the second the new one
    (n >= 2).then(|| {
        [OLD, NEW, NEWER]
            .into_iter()
            .find(|c| *c == commit)
            .unwrap()
    })
}

#[test]
fn tonight_the_event_alone_stops_after_one_poke() {
    let kube = FakeKube::new(second_read, 200);
    let (r, _) = confirming(kube.clone(), &[("CONFIRM_TOTAL", "0")]);
    assert_eq!(
        push(&r, "refs/heads/green", NEW),
        202,
        "the push is answered"
    );
    std::thread::sleep(Duration::from_millis(400));
    assert!(
        kube.pokes().len() == 1 && kube.gets() == 0,
        "ONE poke and no look at the state ({} pokes, {} reads)",
        kube.pokes().len(),
        kube.gets()
    );
    assert_eq!(
        kube.revision(),
        format!("green@sha1:{OLD}"),
        "Flux still reports the old green, and nothing will change that"
    );
}

#[test]
fn the_confirmation_retries_and_arrives() {
    let kube = FakeKube::new(second_read, 200);
    let (r, lines) = confirming(kube.clone(), &[]);
    let t0 = Instant::now();
    assert_eq!(push(&r, "refs/heads/green", NEW), 202);
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "the answer to Forgejo does not wait for it"
    );
    until(&lines, "the confirmation line", |l| {
        l.has(|x| x.contains(&format!("reports green@sha1:{NEW}")))
    });
    assert_eq!(
        kube.revision(),
        format!("green@sha1:{NEW}"),
        "Flux reports the new green"
    );
    assert_eq!(
        kube.pokes_of(NEW),
        2,
        "the poke was repeated once, not more"
    );
    assert!(
        lines.has(
            |l| l.contains("poked again") && l.contains(&format!("reports 'green@sha1:{OLD}'"))
        ),
        "the miss is logged: {:?}",
        lines.logs()
    );
    let mut values = kube.pokes();
    values.sort();
    values.dedup();
    assert_eq!(
        values.len(),
        2,
        "every poke carries a new requestedAt value"
    );
    let n = kube.pokes().len();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(kube.pokes().len(), n, "once confirmed nothing pokes again");
    assert!(r.nothing_pending(), "nothing stays pending");
}

#[test]
fn a_fetch_that_reads_right_is_poked_once() {
    let kube = FakeKube::new(
        |_, c| Some([OLD, NEW, NEWER].into_iter().find(|x| *x == c).unwrap()),
        200,
    );
    let (r, lines) = confirming(kube.clone(), &[]);
    push(&r, "refs/heads/green", NEW);
    until(&lines, "an immediate confirmation", |l| {
        l.has(|x| x.contains("after 0 more poke"))
    });
    assert_eq!(kube.pokes_of(NEW), 1);
}

#[test]
fn a_newer_push_of_the_ref_supersedes_the_older_wait() {
    let kube = FakeKube::new(|n, c| (c == NEWER && n >= 2).then_some(NEWER), 200);
    let (r, lines) = confirming(kube.clone(), &[]);
    assert!(
        push(&r, "refs/heads/green", NEW) == 202 && push(&r, "refs/heads/green", NEWER) == 202,
        "two pushes"
    );
    until(&lines, "the newer push's confirmation", |l| {
        l.has(|x| x.contains(&format!("reports green@sha1:{NEWER}")))
    });
    assert!(
        lines.has(|l| l.contains(&NEW[..12]) && l.contains("newer push of the ref took over")),
        "the older wait says it ended: {:?}",
        lines.logs()
    );
    assert_eq!(
        kube.pokes_of(NEW),
        1,
        "the older commit was poked once and never again"
    );
    assert_eq!(
        kube.pokes_of(NEWER),
        2,
        "the newer commit was poked until Flux had it"
    );
    assert!(!lines.has(|l| l.contains("FAILED")), "no failure line");
    let before = (kube.pokes().len(), kube.gets());
    assert!(
        push(&r, "refs/heads/main", NEW) == 202 && (kube.pokes().len(), kube.gets()) == before,
        "a push of main neither pokes nor reads"
    );
}

#[test]
fn the_bound_is_respected_and_fails_loudly_once() {
    let kube = FakeKube::new(|_, _| None, 200);
    let (r, lines) = confirming(
        kube.clone(),
        &[
            ("CONFIRM_FIRST", "0.02"),
            ("CONFIRM_CAP", "0.08"),
            ("CONFIRM_TOTAL", "0.6"),
        ],
    );
    let t0 = Instant::now();
    push(&r, "refs/heads/green", NEW);
    assert!(
        !lines.has(|l| l.contains("FAILED")),
        "the answer came before the failure"
    );
    until(&lines, "the failure line", |l| {
        l.has(|x| x.contains("FAILED"))
    });
    let took = t0.elapsed().as_secs_f64();
    assert!(
        (0.55..2.0).contains(&took),
        "the failure comes at CONFIRM_TOTAL ({took:.2} s)"
    );
    let n = kube.pokes_of(NEW);
    assert!((3..=12).contains(&n), "repeated, but bounded ({n} pokes)");
    let fail: Vec<String> = lines
        .logs()
        .into_iter()
        .filter(|l| l.contains("FAILED"))
        .collect();
    assert!(
        fail.len() == 1
            && fail[0].contains("still reports")
            && fail[0].contains(OLD)
            && fail[0].contains("interval"),
        "one clear failure line ({fail:?})"
    );
    let (n, g) = (kube.pokes().len(), kube.gets());
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        (kube.pokes().len(), kube.gets()),
        (n, g),
        "after the failure nothing pokes or reads any more"
    );
    let mut times: Vec<u128> = kube
        .pokes()
        .iter()
        .map(|v| v.split('-').next().unwrap().parse().unwrap())
        .collect();
    times.sort();
    assert!(
        times.windows(2).all(|w| w[1] - w[0] < 500_000_000),
        "no pause beyond the cap"
    );
}

#[test]
fn an_unreadable_gitrepository_is_said_once() {
    let kube = FakeKube::new(|_, _| None, 403);
    let (r, lines) = confirming(kube.clone(), &[]);
    push(&r, "refs/heads/green", NEW);
    until(&lines, "the refusal line", |l| {
        l.has(|x| x.contains("FAILED"))
    });
    assert!(
        kube.pokes().len() == 1 && kube.gets() == 1,
        "one poke, one read"
    );
    assert!(
        lines
            .logs()
            .last()
            .unwrap()
            .contains("cannot be read (403)"),
        "{:?}",
        lines.logs()
    );
}

#[test]
fn a_deleted_branch_starts_no_confirmation() {
    let kube = FakeKube::new(|_, _| None, 200);
    let (r, _) = confirming(kube.clone(), &[]);
    push(&r, "refs/heads/green", &"0".repeat(40));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(kube.gets(), 0, "a deleted branch starts no confirmation");
    assert!(r.nothing_pending());
}

#[test]
fn the_http_client_pokes_and_reads_the_gitrepository() {
    use relay::flux::HttpFlux;
    let seen = Arc::new(Mutex::new(Vec::<(
        String,
        String,
        Option<String>,
        Option<String>,
        String,
    )>::new()));
    let s = seen.clone();
    let api = support::start(move |r| {
        s.lock().unwrap().push((
            r.method.clone(),
            r.path.clone(),
            r.header("Authorization").map(String::from),
            r.header("Content-Type").map(String::from),
            r.body.clone(),
        ));
        (
            200,
            json!({"status": {"artifact": {"revision": "green@sha1:abc"}}}).to_string(),
        )
    });
    let dir = std::env::temp_dir().join(format!("cidh-relay-sa-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("token"), "tok\n").unwrap();
    let f = HttpFlux {
        api: api.url.clone(),
        sa_dir: dir,
        source: "flux-system/flux-system".into(),
    };
    let (code, _) = f.call(Some(b"{}"));
    assert_eq!(code, Code::Http(200));
    let (code, raw) = f.call(None);
    assert_eq!(
        relay::flux::parse_revision(code, &raw),
        (Code::Http(200), "green@sha1:abc".to_string())
    );
    let seen = seen.lock().unwrap();
    let path =
        "/apis/source.toolkit.fluxcd.io/v1/namespaces/flux-system/gitrepositories/flux-system";
    assert_eq!(
        (
            seen[0].0.as_str(),
            seen[0].1.as_str(),
            seen[0].2.as_deref(),
            seen[0].3.as_deref()
        ),
        (
            "PATCH",
            path,
            Some("Bearer tok"),
            Some("application/merge-patch+json")
        )
    );
    assert_eq!(
        (seen[1].0.as_str(), seen[1].1.as_str(), seen[1].2.as_deref()),
        ("GET", path, Some("Bearer tok"))
    );
    // an unreachable API is a name, not a panic
    let down = HttpFlux {
        api: "http://127.0.0.1:9".into(),
        sa_dir: std::env::temp_dir().join(format!("cidh-relay-sa-{}", std::process::id())),
        source: "a/b".into(),
    };
    assert!(matches!(down.call(None).0, Code::Net(_)));
}

#[test]
fn an_empty_or_missing_secret_stops_the_start() {
    let dir = std::env::temp_dir().join(format!("cidh-relay-secret-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, content) in [
        ("empty", Some("")),
        ("blank", Some(" \n\t\n")),
        ("none", None),
    ] {
        let file = dir.join(name);
        if let Some(c) = content {
            std::fs::write(&file, c).unwrap();
        }
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_cidh-relay"))
            .env("SECRET_FILE", &file)
            .env("LISTEN", "127.0.0.1:0")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "{name}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("cidh-relay:") && err.contains(name),
            "{name}: {err}"
        );
    }
}

#[test]
fn the_flux_client_trusts_the_service_account_ca_over_https() {
    let tmp = std::env::temp_dir().join(format!("cidh-relay-tls-{}", std::process::id()));
    let (ca, chain, key) = support::throwaway_ca(&tmp.join("a"));
    let (other_ca, _, _) = support::throwaway_ca(&tmp.join("b"));
    let f = support::start_tls(
        |r| {
            if r.header("Authorization") == Some("Bearer tok")
                && r.path.ends_with("/gitrepositories/flux-system")
            {
                return (
                    200,
                    json!({"status": {"artifact": {"revision": "main@sha1:abc"}}}).to_string(),
                );
            }
            (403, "{}".into())
        },
        &chain,
        &key,
    );
    let sa = tmp.join("sa");
    std::fs::create_dir_all(&sa).unwrap();
    std::fs::write(sa.join("token"), "tok\n").unwrap();
    std::fs::copy(&ca, sa.join("ca.crt")).unwrap();
    let flux = relay::flux::HttpFlux {
        api: f.url.clone(),
        sa_dir: sa.clone(),
        source: "flux-system/flux-system".into(),
    };
    let (code, body) = flux.call(None);
    assert!(matches!(code, Code::Http(200)), "{code:?}");
    assert!(String::from_utf8_lossy(&body).contains("main@sha1:abc"));
    // the merge patch goes over the same channel
    let (code, _) = flux.call(Some(b"{}"));
    assert!(matches!(code, Code::Http(200)), "{code:?}");
    // a server of another CA is a network failure, not an answer
    std::fs::copy(&other_ca, sa.join("ca.crt")).unwrap();
    assert!(matches!(flux.call(None).0, Code::Net(_)));
}

// ---------------------------------------------------------------------------
// The shared confirmation loop (`cevt::run_until_confirmed`) and the bounded
// `/wake` re-send. All clocks here are fakes; nothing sleeps for real.

/// A fake `RetryClock`: `sleep` only records the wait and advances `elapsed`
/// by it, so a whole schedule runs instantly and the sleeps can be asserted.
#[derive(Default)]
struct FakeClock {
    sleeps: Vec<Duration>,
    elapsed: Duration,
}

impl cevt::RetryClock for FakeClock {
    fn elapsed(&self) -> Duration {
        self.elapsed
    }
    fn sleep(&mut self, d: Duration) {
        self.sleeps.push(d);
        self.elapsed += d;
    }
}

#[test]
fn confirmed_after_two_pokes_reproduces_the_relay_waits_prefix() {
    // The relay schedule's first two waits are 2 s and 4 s; the announcer is
    // confirmed on the third read (after two re-pokes).
    let policy = cevt::RetryPolicy::relay();
    let mut clock = FakeClock::default();
    let mut reads = 0u32;
    let mut pokes: Vec<u32> = Vec::new();
    let outcome = cevt::run_until_confirmed(
        &policy,
        "green",
        &mut clock,
        || {
            reads += 1;
            if reads >= 3 {
                cevt::CheckState::Reported("green")
            } else {
                cevt::CheckState::Reported("old")
            }
        },
        |n| pokes.push(n),
    );
    assert_eq!(
        &clock.sleeps[..2],
        [Duration::from_secs(2), Duration::from_secs(4)].as_slice(),
        "the first waits are the [2, 4] prefix of the relay schedule"
    );
    assert_eq!(pokes, [1, 2], "two re-pokes before confirmation");
    assert_eq!(
        outcome,
        cevt::RunOutcome::Confirmed {
            attempts: 2,
            elapsed: Duration::from_secs(14),
        }
    );
}

#[test]
fn a_superseded_token_stops_with_no_further_poke() {
    let policy = cevt::RetryPolicy::new(
        Duration::from_secs(1),
        Duration::from_secs(8),
        Duration::from_secs(30),
    )
    .unwrap();
    let mut clock = FakeClock::default();
    let mut pokes = 0u32;
    let outcome = cevt::run_until_confirmed(
        &policy,
        "green",
        &mut clock,
        || cevt::CheckState::Superseded,
        |_n| pokes += 1,
    );
    assert_eq!(pokes, 0, "supersession pokes nothing");
    assert_eq!(clock.sleeps, [Duration::from_secs(1)]);
    assert_eq!(
        outcome,
        cevt::RunOutcome::Superseded {
            attempts: 0,
            elapsed: Duration::from_secs(1),
        }
    );
}

#[test]
fn an_exhausted_policy_returns_the_record_with_attempts_and_elapsed() {
    // Waits 20, 40, 80, 10 (ms) sum to the 150 ms bound: four sleeps, three
    // re-pokes, then the record. Nothing confirmed, nothing superseded.
    let policy = cevt::RetryPolicy::new(
        Duration::from_millis(20),
        Duration::from_millis(80),
        Duration::from_millis(150),
    )
    .unwrap();
    let mut clock = FakeClock::default();
    let mut pokes = 0u32;
    let outcome = cevt::run_until_confirmed(
        &policy,
        "green",
        &mut clock,
        || cevt::CheckState::Reported("old"),
        |_n| pokes += 1,
    );
    assert_eq!(pokes, 3);
    match outcome {
        cevt::RunOutcome::Exhausted(e) => {
            assert_eq!(e.announced, "green");
            assert_eq!(e.last_reported, Some("old"));
            assert_eq!(e.attempts, 3);
            assert_eq!(e.elapsed_ms, 150);
        }
        other => panic!("expected Exhausted, got {other:?}"),
    }
    assert_eq!(
        clock.sleeps.iter().copied().sum::<Duration>(),
        Duration::from_millis(150)
    );
}

/// A `Waker` that only counts the datagrams (and where they were aimed).
#[derive(Default)]
struct CountWaker {
    sent: Mutex<Vec<(String, u16)>>,
}

impl CountWaker {
    fn count(&self) -> usize {
        self.sent.lock().unwrap().len()
    }
    fn targets(&self) -> Vec<(String, u16)> {
        self.sent.lock().unwrap().clone()
    }
}

impl Waker for CountWaker {
    fn wake(&self, host: &str, port: u16) -> Result<(), String> {
        self.sent.lock().unwrap().push((host.to_string(), port));
        Ok(())
    }
}

/// A `WakeProbe` answering from a script: `waiting` on each poll, the last
/// answer repeated once the script runs out. `None` counts as a read miss.
struct ScriptProbe {
    answers: Mutex<Vec<Option<bool>>>,
    polls: Mutex<usize>,
}

impl ScriptProbe {
    fn new(answers: Vec<Option<bool>>) -> ScriptProbe {
        ScriptProbe {
            answers: Mutex::new(answers),
            polls: Mutex::new(0),
        }
    }
    fn polls(&self) -> usize {
        *self.polls.lock().unwrap()
    }
}

impl WakeProbe for ScriptProbe {
    fn waiting(&self) -> Option<bool> {
        let mut n = self.polls.lock().unwrap();
        let mut answers = self.answers.lock().unwrap();
        *n += 1;
        if answers.is_empty() {
            return None;
        }
        let first = answers.remove(0);
        if answers.is_empty() {
            answers.push(first);
        }
        first
    }
}

fn wake_relay(
    env: &[(&str, &str)],
    waker: Arc<CountWaker>,
    probe: Arc<ScriptProbe>,
) -> (Arc<Relay>, Arc<Lines>) {
    relay_with_probe(
        env,
        Arc::new(NoFlux),
        Box::new(CountWakerShim(waker)),
        Box::new(ScriptProbeShim(probe)),
        Box::new(HttpForwarder),
    )
}

// `Box<dyn Waker>`/`Box<dyn WakeProbe>` cannot hold a second handle to the
// counters the test asserts on, so these shims share them by `Arc`.
struct CountWakerShim(Arc<CountWaker>);
impl Waker for CountWakerShim {
    fn wake(&self, host: &str, port: u16) -> Result<(), String> {
        self.0.wake(host, port)
    }
}

struct ScriptProbeShim(Arc<ScriptProbe>);
impl WakeProbe for ScriptProbeShim {
    fn waiting(&self) -> Option<bool> {
        self.0.waiting()
    }
}

#[test]
fn wake_resends_until_the_dispatcher_is_no_longer_waiting() {
    // Waiting, waiting, clear: the first datagram plus two re-sends is 3.
    let waker = Arc::new(CountWaker::default());
    let probe = Arc::new(ScriptProbe::new(vec![Some(true), Some(true), Some(false)]));
    let (r, lines) = wake_relay(
        &[
            ("WAKE_HOST", "127.0.0.1"),
            ("WAKE_PORT", "9"),
            ("WAKE_CONFIRM_FIRST", "0.01"),
            ("WAKE_CONFIRM_CAP", "0.08"),
            ("WAKE_CONFIRM_TOTAL", "5"),
        ],
        waker.clone(),
        probe.clone(),
    );
    // The handler itself never waits for the confirmation: it answers at once.
    let t0 = Instant::now();
    assert_eq!(post(&r, "/wake", "workflow_job_waiting"), 202);
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "the /wake answer does not wait for confirmation"
    );
    assert_eq!(
        lines.access.lock().unwrap().as_slice(),
        ["wake sent"],
        "the first datagram is the access line, as before"
    );
    until(&lines, "three datagrams", |_| waker.count() >= 3);
    // Settle: a confirmed wake sends nothing more and polls nothing more.
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(waker.count(), 3, "exactly 3 datagrams: first + 2 re-sends");
    assert_eq!(
        waker.targets(),
        vec![
            ("127.0.0.1".to_string(), 9),
            ("127.0.0.1".to_string(), 9),
            ("127.0.0.1".to_string(), 9),
        ],
        "every datagram is the same data-free wake to WAKE_HOST:WAKE_PORT"
    );
    assert!(
        !lines.has(|l| l.contains("wake unconfirmed")),
        "a confirmed wake logs no unconfirmed line: {:?}",
        lines.logs()
    );
    assert_eq!(probe.polls(), 3, "the queue was read once per check");
}

#[test]
fn wake_with_a_zero_total_sends_exactly_one_datagram() {
    let waker = Arc::new(CountWaker::default());
    let probe = Arc::new(ScriptProbe::new(vec![Some(true)]));
    let (r, _lines) = wake_relay(
        &[
            ("WAKE_HOST", "127.0.0.1"),
            ("WAKE_PORT", "9"),
            ("WAKE_CONFIRM_FIRST", "0.01"),
            ("WAKE_CONFIRM_CAP", "0.08"),
            ("WAKE_CONFIRM_TOTAL", "0"),
        ],
        waker.clone(),
        probe.clone(),
    );
    assert_eq!(post(&r, "/wake", "workflow_job_waiting"), 202);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        waker.count(),
        1,
        "WAKE_CONFIRM_TOTAL=0: today's single send"
    );
    assert_eq!(probe.polls(), 0, "the queue is never read");
}

#[test]
fn an_unconfirmed_wake_is_logged_with_attempts_and_elapsed() {
    // Always waiting past a short bound: the loop exhausts, the answer is
    // still 202 `woken`, and one `wake unconfirmed:` line carries the record.
    let waker = Arc::new(CountWaker::default());
    let probe = Arc::new(ScriptProbe::new(vec![Some(true)]));
    let (r, lines) = wake_relay(
        &[
            ("WAKE_HOST", "127.0.0.1"),
            ("WAKE_PORT", "9"),
            ("WAKE_CONFIRM_FIRST", "0.01"),
            ("WAKE_CONFIRM_CAP", "0.04"),
            ("WAKE_CONFIRM_TOTAL", "0.12"),
        ],
        waker.clone(),
        probe.clone(),
    );
    assert_eq!(post(&r, "/wake", "workflow_job_waiting"), 202);
    until(&lines, "the wake unconfirmed line", |l| {
        l.has(|x| x.contains("wake unconfirmed:"))
    });
    let line = lines
        .logs()
        .into_iter()
        .find(|l| l.contains("wake unconfirmed:"))
        .expect("one wake unconfirmed line");
    assert!(
        line.contains("attempts") && line.contains("elapsed_ms"),
        "the exhausted record is exposed on the line: {line:?}"
    );
    let datagrams = waker.count();
    assert!(
        datagrams >= 2,
        "the wake was re-sent ({datagrams} datagrams)"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(waker.count(), datagrams, "nothing is sent after the bound");
}
