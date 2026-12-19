use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cidf::http::{Client, Redirects, Settings};
use downsync::dispatch::{self, Config, Out, USER_AGENT};
use downsync::hook::{self, Paths, Transports};

const USAGE: &str = "usage: cidh-downsync dispatch|downsync ARGS... | handoff OWNER/REPO TAG | settings --required [--json]";

fn client(secs: u64) -> Arc<Client> {
    Arc::new(Client::with(Settings {
        user_agent: USER_AGENT.into(),
        timeout: Duration::from_secs(secs),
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
        _ => {
            eprintln!("{USAGE}");
            2
        }
    };
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
