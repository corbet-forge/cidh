//! The relay's behaviour, pure over `Flux`, `Waker`, `Forwarder` and `Logger`: `Relay::handle` maps one request to
//! one response, and starts the confirmation of a push of `FLUX_REF` in a thread of its own.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cevt::{CheckState, RetryClock as _, RunOutcome};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::Value;
use sha2::Sha256;

use crate::config::{Config, MAX};
use crate::flux::{Code, Flux, parse_revision, poke_body, revision_commit};
use crate::pyjson;
use crate::util::{ct_eq, py_repr};

/// Where the lines go: `log` for the relay's own lines, `access` for the handler's (`ip - - [time] text` in the old relay).
pub trait Logger: Send + Sync {
    fn log(&self, text: &str);
    fn access(&self, peer: &str, text: &str);
}

/// The one data-free datagram of the wake-up.
pub trait Waker: Send + Sync {
    fn wake(&self, host: &str, port: u16) -> Result<(), String>;
}

/// Whether the runner dispatcher still has a job waiting: the acknowledgement of a wake-up. The dispatcher
/// drains `workflow_job_waiting` from the forge queue by starting work, so "no longer waiting" is the
/// confirmed state. `None` when the queue state cannot be read: the read is a miss, never a confirmation.
pub trait WakeProbe: Send + Sync {
    fn waiting(&self) -> Option<bool>;
}

/// Production `WakeProbe`: the deployed runner dispatcher (socket unit at `WAKE_HOST:WAKE_PORT`) exposes no
/// queue-state endpoint, so it reads nothing. The wake confirmation is therefore off by default
/// (`WAKE_CONFIRM_TOTAL` 0) and `/wake` keeps its single datagram; a deployment that gains such an endpoint
/// supplies its own probe and a positive `WAKE_CONFIRM_TOTAL`.
pub struct NoWakeProbe;

impl WakeProbe for NoWakeProbe {
    fn waiting(&self) -> Option<bool> {
        None
    }
}

/// The relay's clock for `cevt::run_until_confirmed`: elapsed since the wait started, and a real sleep.
pub struct RelayClock {
    start: Instant,
}

impl RelayClock {
    pub fn new() -> RelayClock {
        RelayClock {
            start: Instant::now(),
        }
    }
}

impl Default for RelayClock {
    fn default() -> Self {
        Self::new()
    }
}

impl cevt::RetryClock for RelayClock {
    fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }
}

/// The signed forward to Argo CD: the status code, or the name of the network error.
pub trait Forwarder: Send + Sync {
    fn forward(&self, url: &str, body: &[u8], signature: &str) -> Result<u16, String>;
}

pub struct Request {
    /// The request line as the client sent it (`POST /wake HTTP/1.1`), for the access line.
    pub line: String,
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    /// `int(Content-Length or 0)`; `None` when the header is not a number.
    pub length: Option<i64>,
    /// The body when `0 < length <= MAX` (the server reads it before the call).
    pub body: Vec<u8>,
}

impl Request {
    /// The first of the named headers that is present and not empty (`a or b or ""`).
    fn header(&self, names: &[&str]) -> &str {
        for name in names {
            for (k, v) in &self.headers {
                if k.eq_ignore_ascii_case(name) && !v.is_empty() {
                    return v;
                }
            }
        }
        ""
    }
}

pub struct Response {
    pub status: u16,
    pub text: String,
}

fn reply(status: u16, text: &str) -> Response {
    Response {
        status,
        text: text.to_string(),
    }
}

pub struct Relay {
    pub cfg: Config,
    secret: Vec<u8>,
    flux: Arc<dyn Flux>,
    waker: Box<dyn Waker>,
    wake_probe: Box<dyn WakeProbe>,
    forwarder: Box<dyn Forwarder>,
    logger: Arc<dyn Logger>,
    /// The newest push of each ref that waits for its confirmation (ref -> token); a newer push replaces the entry.
    pending: Mutex<HashMap<String, u64>>,
}

impl Relay {
    pub fn new(
        cfg: Config,
        secret: &[u8],
        flux: Arc<dyn Flux>,
        waker: Box<dyn Waker>,
        forwarder: Box<dyn Forwarder>,
        logger: Arc<dyn Logger>,
    ) -> Arc<Relay> {
        Self::with_wake_probe(
            cfg,
            secret,
            flux,
            waker,
            Box::new(NoWakeProbe),
            forwarder,
            logger,
        )
    }

    /// As `new`, with the queue-state reader the wake confirmation polls: `NoWakeProbe` in production today
    /// (confirmation off by default), a fake in the proofs.
    pub fn with_wake_probe(
        cfg: Config,
        secret: &[u8],
        flux: Arc<dyn Flux>,
        waker: Box<dyn Waker>,
        wake_probe: Box<dyn WakeProbe>,
        forwarder: Box<dyn Forwarder>,
        logger: Arc<dyn Logger>,
    ) -> Arc<Relay> {
        Arc::new(Relay {
            cfg,
            secret: secret.trim_ascii().to_vec(),
            flux,
            waker,
            wake_probe,
            forwarder,
            logger,
            pending: Mutex::new(HashMap::new()),
        })
    }

    /// The handler's own line: `ip - - [time] text`.
    pub fn access(&self, peer: &str, text: &str) {
        self.logger.access(peer, text);
    }

    pub fn sign(&self, body: &[u8]) -> String {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).expect("HMAC takes any key length");
        mac.update(body);
        mac.finalize()
            .into_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Nothing waits for a confirmation (the proofs read this).
    pub fn nothing_pending(&self) -> bool {
        self.pending().is_empty()
    }

    /// The poke: ask the GitRepository to fetch now; the status code, or the name of the network error.
    fn flux_fetch(&self, after: &str) -> Code {
        self.flux.call(Some(&poke_body(after))).0
    }

    fn flux_revision(&self) -> (Code, String) {
        let (code, raw) = self.flux.call(None);
        parse_revision(code, &raw)
    }

    /// Register this push as the newest of its ref; `None` when there is no commit to wait for (a deleted branch).
    fn flux_expect(&self, git_ref: &str, after: &str) -> Option<u64> {
        if after.trim_matches('0').is_empty() {
            return None;
        }
        let mut pending = self.pending();
        let token = pending.get(git_ref).copied().unwrap_or(0) + 1;
        pending.insert(git_ref.to_string(), token);
        Some(token)
    }

    /// Until the GitRepository reports `after` (a newer push of the ref is its own wait and ends this one): read, and on a miss poke again.
    /// One shared loop (`cevt::run_until_confirmed`): the `read_state` closure reports the revision (the announced
    /// state is the pushed commit), a superseded token, or a miss; the `poke` closure re-pokes Flux. A fatal
    /// 403/404 read keeps its FAILED line and ends the wait at once (as superseded), with no poke. The outcome
    /// lines are the old loop's, byte for byte — the exhausted one gains `attempts`/`elapsed_ms` at its end.
    pub fn flux_confirm(&self, git_ref: &str, after: &str, token: u64) {
        let cfg = &self.cfg;
        let Some(policy) = cfg.confirm_policy() else {
            return;
        };
        let short: String = after.chars().take(12).collect();
        let mut clock = RelayClock::new();
        // Shared between the two closures (`run_until_confirmed` owns both): the last read, for the `poked again`
        // line and the exhausted line, and whether a fatal read already logged its FAILED line.
        let last: RefCell<(Code, String)> =
            RefCell::new((Code::Net("unused".into()), String::new()));
        let poke_failed = RefCell::new(false);
        let outcome = cevt::run_until_confirmed(
            &policy,
            after.to_string(),
            &mut clock,
            || {
                if self.pending().get(git_ref) != Some(&token) {
                    return CheckState::Superseded;
                }
                let (code, rev) = self.flux_revision();
                if code == Code::Http(403) || code == Code::Http(404) {
                    *poke_failed.borrow_mut() = true;
                    self.logger.log(&format!(
                        "confirm {git_ref} {short}: FAILED, flux {} cannot be read ({code}): no Role with get, or no such GitRepository",
                        cfg.flux_source
                    ));
                    return CheckState::Superseded;
                }
                if code != Code::Http(200) {
                    *last.borrow_mut() = (code, rev);
                    return CheckState::Unavailable;
                }
                let commit = revision_commit(&rev).to_string();
                *last.borrow_mut() = (code, rev);
                CheckState::Reported(commit)
            },
            |_tries| {
                let (code, rev) = last.borrow().clone();
                let poked = self.flux_fetch(after);
                self.logger.log(&format!(
                    "confirm {git_ref} {short}: flux {} reports {} ({code}), poked again: {poked}",
                    cfg.flux_source,
                    py_repr(&rev)
                ));
            },
        );
        let last = last.into_inner();
        let poke_failed = poke_failed.into_inner();
        match outcome {
            RunOutcome::Confirmed { attempts, .. } => {
                let mut pending = self.pending();
                if pending.get(git_ref) == Some(&token) {
                    pending.remove(git_ref);
                }
                drop(pending);
                self.logger.log(&format!(
                    "confirm {git_ref} {short}: flux {} reports {} after {attempts} more poke(s), {:.1} s",
                    cfg.flux_source,
                    last.1,
                    clock.elapsed().as_secs_f64()
                ));
            }
            RunOutcome::Superseded { .. } => {
                if poke_failed {
                    return;
                }
                self.logger.log(&format!(
                    "confirm {git_ref} {short}: ended, a newer push of the ref took over"
                ));
            }
            RunOutcome::Exhausted(e) => {
                let (code, rev) = &last;
                self.logger.log(&format!(
                    "confirm {git_ref} {short}: FAILED after {} s and {} more poke(s): flux {} still reports {} ({code}); only its interval will fetch now (attempts {}, elapsed_ms {})",
                    (e.elapsed_ms as f64 / 1000.0).round_ties_even() as i64,
                    e.attempts,
                    cfg.flux_source,
                    py_repr(rev),
                    e.attempts,
                    e.elapsed_ms,
                ));
            }
        }
    }

    /// Re-send the wake datagram until the dispatcher is no longer waiting (`cevt::run_until_confirmed` over
    /// `wake_policy`; the announced state is `false`, not waiting). Runs in its own thread, like `flux_confirm`:
    /// the `/wake` answer never waits for it. Confirmed: nothing more to say (the first datagram was answered
    /// `202 woken`). Exhausted: one `wake unconfirmed:` line with the record; the datagram was sent and the
    /// dispatcher's forge-queue fallback remains the net. An unreadable probe is a miss (`Unavailable`), never
    /// a supersession, so this loop has no superseded arm to log.
    fn wake_confirm(self: &Arc<Self>) {
        let Some(policy) = self.cfg.wake_policy() else {
            return;
        };
        let (host, port) = (self.cfg.wake_host.clone(), self.cfg.wake_port);
        let mut clock = RelayClock::new();
        let outcome = cevt::run_until_confirmed(
            &policy,
            false,
            &mut clock,
            || match self.wake_probe.waiting() {
                Some(false) => CheckState::Reported(false),
                Some(true) => CheckState::Reported(true),
                None => CheckState::Unavailable,
            },
            |_attempts| {
                if let Err(name) = self.waker.wake(&host, port) {
                    self.logger
                        .log(&format!("wake unconfirmed: resend not sent: {name}"));
                }
            },
        );
        if let RunOutcome::Exhausted(e) = outcome {
            self.logger.log(&format!(
                "wake unconfirmed: still waiting after {} resend(s) (attempts {}, elapsed_ms {})",
                e.attempts, e.attempts, e.elapsed_ms
            ));
        }
    }

    pub fn handle(self: &Arc<Self>, req: &Request, peer: &str) -> Response {
        match req.method.as_str() {
            "GET" => {
                if req.path == "/healthz" {
                    reply(200, "ok")
                } else {
                    reply(404, "not found")
                }
            }
            "POST" => match req.path.as_str() {
                "/wake" => self.wake(req, peer),
                "/api/webhook" => self.webhook(req, peer),
                _ => reply(404, "not found"),
            },
            _ => reply(501, "unsupported method"),
        }
    }

    /// Forgejo's system webhook for `workflow_job_waiting`. Unsigned on purpose: the wake carries no data and no authority.
    /// One data-free datagram now; when `WAKE_CONFIRM_TOTAL` is positive, `wake_confirm` re-sends on its own
    /// thread until the dispatcher is no longer waiting (the answer never waits for it, `202 woken` either way).
    fn wake(self: &Arc<Self>, req: &Request, peer: &str) -> Response {
        let Some(n) = req.length else {
            return reply(400, "bad length");
        };
        if !(0..=MAX).contains(&n) {
            return reply(413, "bad length");
        }
        let event = req.header(&["X-Forgejo-Event", "X-Gitea-Event", "X-Gogs-Event"]);
        if event != "workflow_job_waiting"
            || self.cfg.wake_host.is_empty()
            || self.cfg.wake_port == 0
        {
            return reply(202, "ignored");
        }
        if let Err(name) = self.waker.wake(&self.cfg.wake_host, self.cfg.wake_port) {
            self.logger.access(peer, &format!("wake not sent: {name}"));
            return reply(502, "wake not sent");
        }
        self.logger.access(peer, "wake sent");
        if self.cfg.wake_policy().is_some() {
            let me = Arc::clone(self);
            std::thread::spawn(move || me.wake_confirm());
        }
        reply(202, "woken")
    }

    fn webhook(self: &Arc<Self>, req: &Request, peer: &str) -> Response {
        let Some(n) = req.length else {
            return reply(400, "bad length");
        };
        if n <= 0 || n > MAX {
            return reply(413, "bad length");
        }
        let body = &req.body;
        let sig = req.header(&["X-Forgejo-Signature", "X-Gogs-Signature"]);
        if !ct_eq(sig.as_bytes(), self.sign(body).as_bytes()) {
            self.logger.access(peer, "refused: bad signature");
            return reply(403, "bad signature");
        }
        if req.header(&["X-Forgejo-Event", "X-Gogs-Event"]) != "push" {
            return reply(202, "ignored");
        }
        let Ok(mut payload) = serde_json::from_slice::<Value>(body) else {
            return reply(400, "not json");
        };
        if !payload.is_object() {
            return reply(400, "not json");
        }
        let text = |v: Option<&Value>| match v {
            Some(Value::String(s)) => s.clone(),
            None | Some(Value::Null) => "None".to_string(),
            Some(other) => other.to_string(),
        };
        let full = payload
            .get("after")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let after: String = full.chars().take(12).collect();
        let git_ref = text(payload.get("ref"));
        let cfg = &self.cfg;
        // Flux first and independent of Argo CD: an unreachable argocd-server must not hold back Flux's fetch
        if !cfg.flux_source.is_empty()
            && payload.get("ref").and_then(Value::as_str) == Some(cfg.flux_ref.as_str())
        {
            let token = if cfg.confirm_policy().is_some() {
                self.flux_expect(&cfg.flux_ref, &full)
            } else {
                None
            };
            let poked = self.flux_fetch(&full);
            self.logger.access(
                peer,
                &format!(
                    "push {} {after}: flux {} {poked}",
                    cfg.flux_ref, cfg.flux_source
                ),
            );
            if let Some(token) = token {
                // the answer to Forgejo does not wait for it: the confirmation runs on its own, bounded by CONFIRM_TOTAL
                let me = Arc::clone(self);
                let (r, a) = (cfg.flux_ref.clone(), full.clone());
                std::thread::spawn(move || me.flux_confirm(&r, &a, token));
            }
        }
        if cfg.upstream.is_empty() {
            self.logger
                .access(peer, &format!("push {git_ref} {after}: no forward"));
            return reply(202, "accepted");
        }
        let web = payload
            .pointer("/repository/html_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !cfg.from_prefix.is_empty()
            && web.starts_with(&cfg.from_prefix)
            && let Some(repo) = payload.get_mut("repository").and_then(Value::as_object_mut)
        {
            repo.insert(
                "html_url".into(),
                Value::String(format!(
                    "{}{}",
                    cfg.to_prefix,
                    &web[cfg.from_prefix.len()..]
                )),
            );
        }
        let out = pyjson::dumps(&payload);
        let signature = self.sign(&out);
        let code = match self.forwarder.forward(&cfg.upstream, &out, &signature) {
            Ok(c) => c,
            Err(name) => {
                self.logger
                    .access(peer, &format!("upstream unreachable: {name}"));
                return reply(502, "upstream unreachable");
            }
        };
        let html_url = text(payload.pointer("/repository/html_url"));
        self.logger.access(
            peer,
            &format!("push {git_ref} {after} -> {html_url}: argocd-server {code}"),
        );
        reply(if code < 500 { code } else { 502 }, "forwarded")
    }
}
