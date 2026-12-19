//! The relay's configuration: the old script's environment variables, with the same names and defaults.

use std::path::PathBuf;

pub const MAX: i64 = 4 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    /// Argo CD's webhook endpoint; empty: no forward (the push is answered 202 after the Flux event).
    pub upstream: String,
    pub from_prefix: String,
    pub to_prefix: String,
    /// The wake-up of the runner dispatcher: the node's address and the port of its socket unit.
    pub wake_host: String,
    pub wake_port: u16,
    /// `<namespace>/<name>` of the GitRepository a push of `flux_ref` asks to fetch.
    pub flux_source: String,
    pub flux_ref: String,
    pub api: String,
    pub sa_dir: PathBuf,
    /// Seconds: the first read after the poke, the cap of the doubling pause, the bound from the first poke (0: no confirmation).
    pub confirm_first: f64,
    pub confirm_cap: f64,
    pub confirm_total: f64,
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

fn float(name: &str, default: f64) -> Result<f64, String> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(v) => v
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .ok_or_else(|| format!("{name}: not a number: {v:?}")),
    }
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        let wake_port = match std::env::var("WAKE_PORT") {
            Err(_) => 0,
            Ok(v) => v
                .trim()
                .parse::<u16>()
                .map_err(|_| format!("WAKE_PORT: not a port: {v:?}"))?,
        };
        let cfg = Config {
            upstream: var("UPSTREAM"),
            from_prefix: var("FROM_PREFIX"),
            to_prefix: var("TO_PREFIX"),
            wake_host: var("WAKE_HOST"),
            wake_port,
            flux_source: var("FLUX_SOURCE"),
            flux_ref: var("FLUX_REF"),
            api: std::env::var("KUBE_API")
                .unwrap_or_else(|_| "https://kubernetes.default.svc".into()),
            sa_dir: std::env::var("SA_DIR")
                .unwrap_or_else(|_| "/var/run/secrets/kubernetes.io/serviceaccount".into())
                .into(),
            confirm_first: float("CONFIRM_FIRST", 2.0)?,
            confirm_cap: float("CONFIRM_CAP", 64.0)?,
            confirm_total: float("CONFIRM_TOTAL", 300.0)?,
        };
        if !cfg.flux_source.is_empty() && !cfg.flux_source.contains('/') {
            return Err(format!(
                "FLUX_SOURCE: expected <namespace>/<name>, got {:?}",
                cfg.flux_source
            ));
        }
        Ok(cfg)
    }
}
