use std::process::ExitCode;
use std::time::Duration;

use cidh_events::follow::{self, Follow, Runner};
use cidh_events::kube::Kube;
use cidh_events::settings::Settings;
use cidh_events::{record, run};

const USAGE: &str = "usage: cidh-events record|follow|run ARGS... | settings --required [--json]";

fn main() -> ExitCode {
    // The TLS provider is chosen per client (aws-lc-rs); nothing global to install.
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((cmd, rest)) = args.split_first() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let code = match cmd.as_str() {
        "settings" => cidh_events::settings::settings_command(rest, USAGE),
        "record" => cmd_record(rest),
        "follow" => cmd_follow(rest),
        "run" => cmd_run(rest),
        _ => {
            eprintln!("{USAGE}");
            2
        }
    };
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

fn cmd_record(args: &[String]) -> i32 {
    // The arguments are checked before the API is looked up, as the shell script did.
    if let Err(f) = record::key_and_value(args, 0) {
        eprintln!("{}", f.message);
        return f.code;
    }
    let settings = match Settings::from_env() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let kube = match Kube::from_env("EVENT_SA_DIR", "EVENT_API") {
        Ok(k) => k,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    match record::record(&kube, &settings, args) {
        Ok(line) => {
            println!("{line}");
            0
        }
        Err(f) => {
            eprintln!("{}", f.message);
            f.code
        }
    }
}

fn cmd_follow(args: &[String]) -> i32 {
    if !(3..=5).contains(&args.len()) {
        eprintln!("{}", follow::USAGE);
        return 2;
    }
    let (kind, ns, cj) = (&args[0], &args[1], &args[2]);
    let envname = args.get(3).map_or("", String::as_str);
    let fixed = args.get(4).map_or("", String::as_str);
    if !matches!(
        kind.as_str(),
        "replicate" | "rebasered" | "ciswitch" | "store" | "storel"
    ) {
        eprintln!("eventjobs: unknown kind {kind}");
        return 2;
    }
    let settings = match Settings::from_env() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let kube = match Kube::from_env("EVENT_SA_DIR", "EVENT_API") {
        Ok(k) => k,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    Follow {
        kube: &kube,
        settings: &settings,
        runner: Runner::from_env(),
        guard: Duration::from_secs(60),
    }
    .follow(kind, ns, cj, envname, fixed)
}

fn cmd_run(args: &[String]) -> i32 {
    if args.len() != 2 && args.len() != 4 {
        eprintln!("{}", run::USAGE);
        return 2;
    }
    let settings = match Settings::from_env() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let kube = match Kube::from_env("JOB_RUN_SA_DIR", "JOB_RUN_API") {
        Ok(k) => k,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let envname = args.get(2).map_or("", String::as_str);
    let value = args.get(3).map_or("", String::as_str);
    run::run(&kube, &settings, &args[0], &args[1], envname, value)
}
