//! The relay's configuration: the old script's environment variables, with the same names and defaults.

use std::path::PathBuf;
use std::time::Duration;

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

    /// Build the confirmation retry policy from `confirm_first`, `confirm_cap`, `confirm_total`.
    /// Returns `None` when confirmation is disabled (`confirm_total <= 0.0`).
    pub fn confirm_policy(&self) -> Option<cevt::RetryPolicy> {
        if self.confirm_total <= 0.0 || !self.confirm_total.is_finite() {
            return None;
        }
        let bound = Duration::try_from_secs_f64(self.confirm_total).ok()?;
        if bound.is_zero() {
            return None;
        }
        let initial = if self.confirm_first > 0.0 && self.confirm_first.is_finite() {
            Duration::try_from_secs_f64(self.confirm_first)
                .unwrap_or(Duration::MAX)
                .max(Duration::from_nanos(1))
        } else {
            Duration::from_nanos(1)
        };
        let cap = if self.confirm_cap > 0.0 && self.confirm_cap.is_finite() {
            Duration::try_from_secs_f64(self.confirm_cap).unwrap_or(Duration::MAX)
        } else {
            Duration::ZERO
        };
        let max_wait = cap.max(initial);
        cevt::RetryPolicy::new(initial, max_wait, bound).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with(first: f64, cap: f64, total: f64) -> Config {
        Config {
            upstream: String::new(),
            from_prefix: String::new(),
            to_prefix: String::new(),
            wake_host: String::new(),
            wake_port: 0,
            flux_source: String::new(),
            flux_ref: String::new(),
            api: String::new(),
            sa_dir: PathBuf::new(),
            confirm_first: first,
            confirm_cap: cap,
            confirm_total: total,
        }
    }

    #[test]
    fn default_config_matches_relay_retry_policy() {
        let cfg = cfg_with(2.0, 64.0, 300.0);
        let policy = cfg.confirm_policy().expect("default policy is enabled");
        assert_eq!(policy, cevt::RetryPolicy::relay());
        let waits: Vec<Duration> = policy.waits().collect();
        assert_eq!(waits.len(), 9);
        assert_eq!(
            waits.iter().copied().sum::<Duration>(),
            Duration::from_secs(300)
        );
    }

    #[test]
    fn zero_or_negative_confirm_total_disables_confirmation() {
        assert_eq!(cfg_with(2.0, 64.0, 0.0).confirm_policy(), None);
        assert_eq!(cfg_with(2.0, 64.0, -5.0).confirm_policy(), None);
    }

    #[test]
    fn subsecond_confirm_schedule_sums_to_bound() {
        let cfg = cfg_with(0.02, 0.08, 0.15);
        let policy = cfg.confirm_policy().expect("sub-second policy is valid");
        let waits: Vec<Duration> = policy.waits().collect();
        assert_eq!(
            waits,
            [
                Duration::from_millis(20),
                Duration::from_millis(40),
                Duration::from_millis(80),
                Duration::from_millis(10),
            ]
        );
        assert_eq!(
            waits.iter().copied().sum::<Duration>(),
            Duration::from_millis(150)
        );
    }

    #[test]
    fn edge_case_confirm_values_do_not_panic() {
        let zero_first = cfg_with(0.0, 1.0, 5.0)
            .confirm_policy()
            .expect("zero confirm_first clamps to 1 ns");
        assert_eq!(zero_first.initial(), Duration::from_nanos(1));
        assert_eq!(zero_first.max_wait(), Duration::from_secs(1));
        assert_eq!(zero_first.bound(), Duration::from_secs(5));

        let cap_below_first = cfg_with(10.0, 2.0, 30.0)
            .confirm_policy()
            .expect("cap below initial clamps to initial");
        assert_eq!(cap_below_first.initial(), Duration::from_secs(10));
        assert_eq!(cap_below_first.max_wait(), Duration::from_secs(10));
        assert_eq!(cap_below_first.bound(), Duration::from_secs(30));
    }
}
