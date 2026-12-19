//! The two calls on the GitRepository: the poke (PATCH of `reconcile.fluxcd.io/requestedAt`) and the read of
//! `status.artifact.revision`. `Flux` is the trait the core uses; `HttpFlux` is the Kubernetes API behind it.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

/// A status code, or the name of the network error (the old relay printed Python's class name).
#[derive(Clone, Debug, PartialEq)]
pub enum Code {
    Http(u16),
    Net(String),
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Code::Http(c) => write!(f, "{c}"),
            Code::Net(n) => write!(f, "{n}"),
        }
    }
}

pub trait Flux: Send + Sync {
    /// One call on the GitRepository: the body is merge-patched when given (PATCH), else the object is read (GET).
    fn call(&self, body: Option<&[u8]>) -> (Code, Vec<u8>);
}

/// `flux_fetch`: the body of the poke for the pushed commit.
pub fn poke_body(after: &str) -> Vec<u8> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    poke_body_at(nanos, after)
}

/// The same with the clock given: `json.dumps` of the annotation, `<time_ns>-<first 12 characters of the commit>`.
pub fn poke_body_at(nanos: u128, after: &str) -> Vec<u8> {
    let short: String = after.chars().take(12).collect();
    let value = serde_json::to_string(&format!("{nanos}-{short}")).unwrap_or_default();
    format!(r#"{{"metadata": {{"annotations": {{"reconcile.fluxcd.io/requestedAt": {value}}}}}}}"#)
        .into_bytes()
}

/// The commit of a revision such as `green@sha1:<commit>`: the last piece of a split at `:`, `/` and `@`.
pub fn revision_commit(rev: &str) -> &str {
    rev.rsplit([':', '/', '@']).next().unwrap_or("")
}

/// `flux_revision`: (200 or the failure, status.artifact.revision). `bad json` when the answer is not what it should be.
pub fn parse_revision(code: Code, raw: &[u8]) -> (Code, String) {
    if code != Code::Http(200) {
        return (code, String::new());
    }
    let bad = || (Code::Net("bad json".into()), String::new());
    let Ok(value) = serde_json::from_slice::<Value>(raw) else {
        return bad();
    };
    // `(x.get("status") or {}).get("artifact") or {}).get("revision") or ""`: a falsy value is an empty object.
    fn step<'a>(v: &'a Value, key: &str) -> Result<Option<&'a Value>, ()> {
        match v {
            Value::Object(m) => Ok(m.get(key).filter(|x| truthy(x))),
            _ => Err(()),
        }
    }
    let Ok(status) = step(&value, "status") else {
        return bad();
    };
    let Some(status) = status else {
        return (Code::Http(200), String::new());
    };
    let Ok(artifact) = step(status, "artifact") else {
        return bad();
    };
    let Some(artifact) = artifact else {
        return (Code::Http(200), String::new());
    };
    let Ok(rev) = step(artifact, "revision") else {
        return bad();
    };
    match rev {
        Some(Value::String(s)) => (Code::Http(200), s.clone()),
        Some(other) => (Code::Http(200), other.to_string()),
        None => (Code::Http(200), String::new()),
    }
}

fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// The Kubernetes API behind `Flux`.
pub struct HttpFlux {
    pub api: String,
    pub sa_dir: PathBuf,
    pub source: String,
}

impl Flux for HttpFlux {
    fn call(&self, body: Option<&[u8]>) -> (Code, Vec<u8>) {
        match self.try_call(body) {
            Ok(r) => r,
            Err(code) => (code, Vec::new()),
        }
    }
}

impl HttpFlux {
    fn try_call(&self, body: Option<&[u8]>) -> Result<(Code, Vec<u8>), Code> {
        let (ns, name) = self
            .source
            .split_once('/')
            .ok_or_else(|| Code::Net("ValueError".into()))?;
        let token = std::fs::read_to_string(self.sa_dir.join("token"))
            .map_err(|e| Code::Net(format!("{:?}", e.kind())))?;
        let url = format!(
            "{}/apis/source.toolkit.fluxcd.io/v1/namespaces/{ns}/gitrepositories/{name}",
            self.api
        );
        let mut cfg = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .max_redirects(0);
        if self.api.starts_with("https:") {
            cfg = cfg.tls_config(
                crate::tls::client_config(&self.sa_dir.join("ca.crt")).map_err(Code::Net)?,
            );
        }
        let agent: ureq::Agent = cfg.build().into();
        let auth = format!("Bearer {}", token.trim());
        let sent = match body {
            Some(b) => agent
                .patch(&url)
                .header("Authorization", &auth)
                .header("Content-Type", "application/merge-patch+json")
                .send(b),
            None => agent.get(&url).header("Authorization", &auth).call(),
        };
        let mut resp = sent.map_err(net_error)?;
        let code = Code::Http(resp.status().as_u16());
        let raw = resp
            .body_mut()
            .with_config()
            .limit(16 << 20)
            .read_to_vec()
            .unwrap_or_default();
        Ok((code, raw))
    }
}

/// A short name for a network failure, in the spirit of the old relay's Python class names.
pub fn net_error(e: ureq::Error) -> Code {
    Code::Net(match e {
        ureq::Error::Timeout(_) => "TimeoutError".to_string(),
        ureq::Error::Io(io) => format!("{:?}", io.kind()),
        _ => "URLError".to_string(),
    })
}

pub fn shared(f: HttpFlux) -> Arc<dyn Flux> {
    Arc::new(f)
}
