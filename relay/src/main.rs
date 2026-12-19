use std::net::TcpListener;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use relay::config::Config;
use relay::flux::{HttpFlux, shared};
use relay::http::{HttpForwarder, StderrLogger, UdpWaker};
use relay::{Relay, tls};

fn env_path(name: &str, default: &str) -> PathBuf {
    std::env::var(name)
        .unwrap_or_else(|_| default.into())
        .into()
}

fn run() -> Result<(), String> {
    let secret_file = env_path("SECRET_FILE", "/secret/secret");
    let secret =
        std::fs::read(&secret_file).map_err(|e| format!("{}: {e}", secret_file.display()))?;
    // The signature is an HMAC under this secret: an empty one would let anyone compute it.
    if secret.trim_ascii().is_empty() {
        return Err(format!("{}: the secret is empty", secret_file.display()));
    }
    let cfg = Config::from_env()?;
    let flux = shared(HttpFlux {
        api: cfg.api.clone(),
        sa_dir: cfg.sa_dir.clone(),
        source: cfg.flux_source.clone(),
    });
    let listen = std::env::var("LISTEN").unwrap_or_else(|_| "0.0.0.0:8443".into());
    let relay = Relay::new(
        cfg,
        &secret,
        flux,
        Box::new(UdpWaker),
        Box::new(HttpForwarder),
        Arc::new(StderrLogger),
    );
    let listener = TcpListener::bind(&listen).map_err(|e| format!("{listen}: {e}"))?;
    #[cfg(feature = "plain")]
    if std::env::var("RELAY_PLAIN").is_ok_and(|v| v == "1") {
        tls::serve(relay, listener, None);
    }
    let server = tls::server_config(
        &env_path("TLS_CERT", "/tls/tls.crt"),
        &env_path("TLS_KEY", "/tls/tls.key"),
    )?;
    tls::serve(relay, listener, Some(server))
}

const USAGE: &str = "usage: cidh-relay | settings --required [--json]";

fn main() -> ExitCode {
    // The one subcommand: every other invocation starts the relay as before.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "settings") {
        return ExitCode::from(
            u8::try_from(relay::required::settings_command(&args[1..], USAGE)).unwrap_or(1),
        );
    }
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cidh-relay: {e}");
            ExitCode::FAILURE
        }
    }
}
