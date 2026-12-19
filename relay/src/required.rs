//! The settings `cidh-relay` requires: the environment variables whose absence or emptiness makes it refuse
//! to start. It requires none: every variable in [`crate::config`] and in `main` has a default or may be
//! empty (an empty `UPSTREAM` forwards nothing, an empty `FLUX_SOURCE` never pokes Flux, an empty
//! `WAKE_HOST` wakes nobody), and the startup refusals are for a malformed value the variable was given
//! (`WAKE_PORT`, `CONFIRM_*`, a `FLUX_SOURCE` without a `/`) or for a file that is missing or empty
//! (`SECRET_FILE` and its default, `TLS_CERT`, `TLS_KEY`) — never for a variable being unset. That is the
//! table `settings --required` prints; it is data here so the list cannot drift from the reading code,
//! which names no required variable.

use std::io::Write;

/// One required setting: its environment variable name, the commands that need it, and what it names.
pub struct Required {
    pub name: &'static str,
    pub commands: &'static [&'static str],
    pub what: &'static str,
}

/// Every required setting, in the order `settings --required` prints them (each name once): none today.
pub const REQUIRED: &[Required] = &[];

/// The `settings` subcommand: `--required` lists every required setting's name, one per line (none);
/// `--required --json` prints them as a JSON array. Anything else is refused with the usage line.
pub fn settings_command(args: &[String], usage: &str) -> i32 {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["--required"] => {
            let mut out = std::io::stdout();
            for r in REQUIRED {
                let _ = writeln!(out, "{}", r.name);
            }
            0
        }
        ["--required", "--json"] => {
            let list: Vec<serde_json::Value> = REQUIRED
                .iter()
                .map(
                    |r| serde_json::json!({"name": r.name, "commands": r.commands, "what": r.what}),
                )
                .collect();
            let _ = writeln!(std::io::stdout(), "{}", serde_json::Value::Array(list));
            0
        }
        _ => {
            eprintln!("{usage}");
            2
        }
    }
}
