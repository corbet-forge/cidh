//! The relay's behaviour, pure over `Flux`, `Waker`, `Forwarder` and `Logger`: `Relay::handle` maps one request to
//! one response, and starts the confirmation of a push of `FLUX_REF` in a thread of its own.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cevt::Decision;
use hmac::{Hmac, Mac};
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
        Arc::new(Relay {
            cfg,
            secret: secret.trim_ascii().to_vec(),
            flux,
            waker,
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
    pub fn flux_confirm(&self, git_ref: &str, after: &str, token: u64) {
        let cfg = &self.cfg;
        let Some(policy) = cfg.confirm_policy() else {
            return;
        };
        let short: String = after.chars().take(12).collect();
        let t0 = Instant::now();
        let mut tries = 0u32;
        loop {
            let elapsed = t0.elapsed();
            let wait = policy.next_wait(tries, elapsed).unwrap_or(Duration::ZERO);
            let last = policy.wait_for(tries) >= policy.bound().saturating_sub(elapsed);
            std::thread::sleep(wait);
            if self.pending().get(git_ref) != Some(&token) {
                return self.logger.log(&format!(
                    "confirm {git_ref} {short}: ended, a newer push of the ref took over"
                ));
            }
            let (code, rev) = self.flux_revision();
            let confirmed = code == Code::Http(200) && revision_commit(&rev) == after;
            let decision = policy.decide(tries, t0.elapsed(), confirmed);
            if decision == Decision::Done {
                let mut pending = self.pending();
                if pending.get(git_ref) == Some(&token) {
                    pending.remove(git_ref);
                }
                drop(pending);
                return self.logger.log(&format!(
                    "confirm {git_ref} {short}: flux {} reports {rev} after {tries} more poke(s), {:.1} s",
                    cfg.flux_source,
                    t0.elapsed().as_secs_f64()
                ));
            }
            if code == Code::Http(403) || code == Code::Http(404) {
                return self.logger.log(&format!(
                    "confirm {git_ref} {short}: FAILED, flux {} cannot be read ({code}): no Role with get, or no such GitRepository",
                    cfg.flux_source
                ));
            }
            if last || decision == Decision::GiveUp {
                return self.logger.log(&format!(
                    "confirm {git_ref} {short}: FAILED after {} s and {tries} more poke(s): flux {} still reports {} ({code}); only its interval will fetch now",
                    t0.elapsed().as_secs_f64().round_ties_even() as i64,
                    cfg.flux_source,
                    py_repr(&rev)
                ));
            }
            tries += 1;
            let poked = self.flux_fetch(after);
            self.logger.log(&format!(
                "confirm {git_ref} {short}: flux {} reports {} ({code}), poked again: {poked}",
                cfg.flux_source,
                py_repr(&rev)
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
    fn wake(&self, req: &Request, peer: &str) -> Response {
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
