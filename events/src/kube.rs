//! A minimal Kubernetes API client: GET, PATCH, POST and a streamed watch, with the service account's token and CA.
//! Nothing here is a controller framework; a watch is one streamed GET that the caller renews.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

/// The default service account directory of a pod.
pub const DEFAULT_SA_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

pub struct Kube {
    api: String,
    sa_dir: PathBuf,
}

impl Kube {
    pub fn new(api: impl Into<String>, sa_dir: impl Into<PathBuf>) -> Self {
        Kube {
            api: api.into(),
            sa_dir: sa_dir.into(),
        }
    }

    /// The service account directory from `sa_var` (default: the pod's) and the API address from `api_var`
    /// (default: `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT`).
    pub fn from_env(sa_var: &str, api_var: &str) -> Result<Self, String> {
        let sa = std::env::var(sa_var).unwrap_or_else(|_| DEFAULT_SA_DIR.to_string());
        let api = match std::env::var(api_var) {
            Ok(v) => v,
            Err(_) => {
                let host = std::env::var("KUBERNETES_SERVICE_HOST")
                    .map_err(|_| "KUBERNETES_SERVICE_HOST: unbound variable".to_string())?;
                let port = std::env::var("KUBERNETES_SERVICE_PORT")
                    .map_err(|_| "KUBERNETES_SERVICE_PORT: unbound variable".to_string())?;
                format!("https://{host}:{port}")
            }
        };
        Ok(Kube::new(api, sa))
    }

    pub fn api(&self) -> &str {
        &self.api
    }

    fn token(&self) -> Result<String, String> {
        let path = self.sa_dir.join("token");
        let raw = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        // `$(cat token)` drops trailing newlines.
        Ok(raw.trim_end_matches('\n').to_string())
    }

    fn agent(&self, timeout: Option<Duration>) -> Result<ureq::Agent, String> {
        let mut cfg = ureq::Agent::config_builder().timeout_global(timeout);
        if self.api.starts_with("https://") {
            cfg = cfg.tls_config(tls_for(&self.sa_dir.join("ca.crt"))?);
        }
        Ok(cfg.build().into())
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.api)
    }

    fn auth(&self) -> Result<String, String> {
        Ok(format!("Bearer {}", self.token()?))
    }

    /// GET and parse the JSON answer. `timeout` is curl's `-m`.
    pub fn get_json(&self, path: &str, timeout: Option<Duration>) -> Result<Value, String> {
        let url = self.url(path);
        let mut resp = self
            .agent(timeout)?
            .get(&url)
            .header("Authorization", self.auth()?)
            .call()
            .map_err(|e| format!("GET {url}: {e}"))?;
        let text = resp
            .body_mut()
            .with_config()
            .limit(64 * 1024 * 1024)
            .read_to_string()
            .map_err(|e| format!("GET {url}: {e}"))?;
        serde_json::from_str(&text).map_err(|e| format!("GET {url}: not JSON: {e}"))
    }

    /// PATCH or POST a body and return the JSON answer (`Null` when the answer is empty).
    pub fn send_json(
        &self,
        method: &str,
        path: &str,
        content_type: &str,
        body: &str,
        timeout: Option<Duration>,
    ) -> Result<Value, String> {
        let url = self.url(path);
        let agent = self.agent(timeout)?;
        let req = match method {
            "PATCH" => agent.patch(&url),
            "POST" => agent.post(&url),
            other => return Err(format!("unsupported method {other}")),
        };
        let mut resp = req
            .header("Authorization", self.auth()?)
            .header("Content-Type", content_type)
            .send(body.as_bytes())
            .map_err(|e| format!("{method} {url}: {e}"))?;
        let text = resp
            .body_mut()
            .with_config()
            .limit(64 * 1024 * 1024)
            .read_to_string()
            .map_err(|e| format!("{method} {url}: {e}"))?;
        Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    /// One streamed GET (a watch), without a total timeout: the server ends it (`timeoutSeconds`).
    pub fn watch(&self, path: &str) -> Result<Box<dyn BufRead + Send>, String> {
        let url = self.url(path);
        let resp = self
            .agent(None)?
            .get(&url)
            .header("Authorization", self.auth()?)
            .call()
            .map_err(|e| format!("GET {url}: {e}"))?;
        Ok(Box::new(std::io::BufReader::new(
            resp.into_body().into_reader(),
        )))
    }
}

// ring's provider has no post-quantum key exchange; inside the cluster that does not matter and it avoids a C toolchain build.
#[allow(deprecated)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

fn tls_for(ca: &Path) -> Result<ureq::tls::TlsConfig, String> {
    use ureq::tls::{PemItem, RootCerts, TlsConfig, parse_pem};
    let pem = std::fs::read(ca).map_err(|e| format!("{}: {e}", ca.display()))?;
    let mut certs = Vec::new();
    for item in parse_pem(&pem) {
        if let PemItem::Certificate(c) = item.map_err(|e| format!("{}: {e}", ca.display()))? {
            certs.push(c);
        }
    }
    if certs.is_empty() {
        return Err(format!("{}: no certificate", ca.display()));
    }
    Ok(TlsConfig::builder()
        .root_certs(RootCerts::new_with_certs(&certs))
        .unversioned_rustls_crypto_provider(Arc::new(ring_provider()))
        .build())
}

/// Read the watch's lines (without the newline). A read error ends the stream like curl's end of output.
pub fn lines(mut r: Box<dyn BufRead + Send>) -> impl Iterator<Item = String> {
    std::iter::from_fn(move || {
        let mut buf = Vec::new();
        match r.read_until(b'\n', &mut buf) {
            Ok(0) | Err(_) => None,
            Ok(_) => {
                if buf.last() == Some(&b'\n') {
                    buf.pop();
                }
                Some(String::from_utf8_lossy(&buf).into_owned())
            }
        }
    })
}
