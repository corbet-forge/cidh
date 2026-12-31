use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cidf::http::{Client, Redirects, Settings};
use downsync::catch_up;
use downsync::dispatch::{self, Config, Out, USER_AGENT as DISPATCH_AGENT};
use downsync::enroll;
use downsync::hook::{self, Paths, Transports};
use downsync::lock_refresh;

const USAGE: &str = "usage: cidh-downsync dispatch|downsync ARGS... | handoff OWNER/REPO TAG | enroll check|apply|prune [OPTIONS] | enroll hook OWNER/REPO [AFTER] | lock-refresh | lockrefresh OWNER/REPO TAG | catch-up [--dry] | settings --required [--json]";

fn client(secs: u64) -> Arc<Client> {
    Arc::new(Client::with(Settings {
        user_agent: DISPATCH_AGENT.into(),
        timeout: Duration::from_secs(secs),
        redirects: Redirects::None,
        ..Settings::default()
    }))
}

fn lock_refresh_client() -> Arc<Client> {
    Arc::new(Client::with(Settings {
        user_agent: lock_refresh::USER_AGENT.into(),
        timeout: Duration::from_secs(30),
        redirects: Redirects::None,
        ..Settings::default()
    }))
}

fn enroll_client() -> Arc<Client> {
    Arc::new(Client::with(Settings {
        user_agent: enroll::USER_AGENT.into(),
        timeout: Duration::from_secs(60),
        redirects: Redirects::None,
        ..Settings::default()
    }))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((cmd, rest)) = args.split_first() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let (mut out, mut err) = (std::io::stdout(), std::io::stderr());
    let mut o = Out {
        out: &mut out,
        err: &mut err,
    };
    let code = match cmd.as_str() {
        "settings" => downsync::required::settings_command(rest, USAGE),
        "dispatch" => match Config::from_env() {
            Ok(cfg) => dispatch::run(&*client(20), &cfg, rest, &mut o),
            Err(e) => {
                eprintln!("{e}");
                1
            }
        },
        "downsync" => hook::downsync(
            &Transports {
                catalog: client(30),
                dispatch: client(20),
            },
            &Paths::from_env(),
            rest,
            &mut o,
        ),
        "handoff" => hook::handoff(
            &Transports {
                catalog: client(30),
                dispatch: client(20),
            },
            &Paths::from_env(),
            rest,
            &mut o,
        ),
        "catch-up" if rest.is_empty() || rest == ["--dry"] => catch_up::run(
            &Transports {
                catalog: client(30),
                dispatch: client(20),
            },
            &Paths::from_env(),
            std::env::var(downsync::required::DOWNSYNC_CATCH_UP_HOURS.name).ok(),
            !rest.is_empty(),
            &mut o,
        ),
        "lock-refresh" => {
            let get = |name: &str| std::env::var(name).ok();
            hook::lock_refresh_spool(&*lock_refresh_client(), &get, &mut o)
        }
        "lockrefresh" => {
            let get = |name: &str| std::env::var(name).ok();
            hook::lockrefresh(
                &*lock_refresh_client(),
                &Paths::from_env(),
                rest,
                &get,
                &mut o,
            )
        }
        "enroll" => match rest.first().map(String::as_str) {
            Some("hook") => {
                let get = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
                let paths = Paths::from_env();
                hook::enroll_hook(enroll_client(), &paths, &get, &rest[1..], &mut o)
            }
            _ => {
                let get = |name: &str| std::env::var(name).ok();
                enroll::run(rest, enroll_client(), &get, None, &mut out, &mut err)
            }
        },
        _ => {
            eprintln!("{USAGE}");
            2
        }
    };
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
