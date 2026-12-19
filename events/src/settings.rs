//! The event ConfigMap's namespace and name and the Job template label key: deployment values taken only from the
//! environment, with no compiled-in default. The required settings are listed as data ([`REQUIRED`]) and the
//! reading code takes each variable's name from its entry, so `settings --required` cannot drift from what the
//! program reads.
//!
//! Every command (`record`, `follow`, `run`) reads the settings the same way and refuses to start without each
//! of them.

use std::io::Write;

/// One required setting: its environment variable name, the commands that need it, and what it names.
pub struct Required {
    pub name: &'static str,
    pub commands: &'static [&'static str],
    pub what: &'static str,
}

/// `CIDH_EVENTS_NAMESPACE`: the namespace holding the event ConfigMap.
pub const CIDH_EVENTS_NAMESPACE: Required = Required {
    name: "CIDH_EVENTS_NAMESPACE",
    commands: &["record", "follow", "run"],
    what: "the namespace holding the event ConfigMap",
};

/// `CIDH_EVENTS_CONFIGMAP`: the event ConfigMap.
pub const CIDH_EVENTS_CONFIGMAP: Required = Required {
    name: "CIDH_EVENTS_CONFIGMAP",
    commands: &["record", "follow", "run"],
    what: "the event ConfigMap",
};

/// `CIDH_EVENTS_TEMPLATE_LABEL`: the label key that marks a Job's CronJob template.
pub const CIDH_EVENTS_TEMPLATE_LABEL: Required = Required {
    name: "CIDH_EVENTS_TEMPLATE_LABEL",
    commands: &["record", "follow", "run"],
    what: "the label key that marks a Job's CronJob template",
};

/// Every required setting, in the order `settings --required` prints them (each name once).
pub const REQUIRED: &[Required] = &[
    CIDH_EVENTS_NAMESPACE,
    CIDH_EVENTS_CONFIGMAP,
    CIDH_EVENTS_TEMPLATE_LABEL,
];

/// The `settings` subcommand: `--required` lists every required setting's name, one per line;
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

/// The deployment names of `cidh-events`, read from the environment.
#[derive(Clone, Debug)]
pub struct Settings {
    /// `CIDH_EVENTS_NAMESPACE`.
    pub namespace: String,
    /// `CIDH_EVENTS_CONFIGMAP`.
    pub configmap: String,
    /// `CIDH_EVENTS_TEMPLATE_LABEL`.
    pub template_label: String,
}

impl Settings {
    pub fn from_env() -> Result<Settings, String> {
        Self::from_lookup(&|n| std::env::var(n).ok())
    }

    /// `from_env` with the environment replaced by a lookup (a test needs no process environment).
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Settings, String> {
        let required = |r: &Required| {
            get(r.name)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("{}: names {}; there is no default", r.name, r.what))
        };
        Ok(Settings {
            namespace: required(&CIDH_EVENTS_NAMESPACE)?,
            configmap: required(&CIDH_EVENTS_CONFIGMAP)?,
            template_label: required(&CIDH_EVENTS_TEMPLATE_LABEL)?,
        })
    }
}
