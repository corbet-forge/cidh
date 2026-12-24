//! The settings `cidh-downsync` requires: the environment variables whose absence (or, where the code filters
//! empty values, emptiness) makes a command refuse to start. There is no default for any of them. The reading
//! code takes each variable's name from its entry here (`DOWNSYNC_API.name`), so `settings --required` cannot
//! drift from what the program reads; `what` is the explanation of its refusal message.

use std::io::Write;

/// One required setting: its environment variable name, the commands that need it, and what it names.
pub struct Required {
    pub name: &'static str,
    pub commands: &'static [&'static str],
    pub what: &'static str,
}

/// `DOWNSYNC_DOWNSTREAMS`: the catalog file.
pub const DOWNSYNC_DOWNSTREAMS: Required = Required {
    name: "DOWNSYNC_DOWNSTREAMS",
    commands: &["dispatch"],
    what: "DOWNSYNC_DOWNSTREAMS names the catalog file",
};

/// `DOWNSYNC_API`: the Forgejo API base of the `dispatch` command.
pub const DOWNSYNC_API: Required = Required {
    name: "DOWNSYNC_API",
    commands: &["dispatch"],
    what: "names the Forgejo API base, for example https://forge.example/api/v1; there is no default",
};

/// `DOWNSYNC_FORGE_HOSTS`: the primary forge's URL prefixes.
pub const DOWNSYNC_FORGE_HOSTS: Required = Required {
    name: "DOWNSYNC_FORGE_HOSTS",
    commands: &[
        "dispatch",
        "downsync",
        "handoff",
        "enroll",
        "enroll hook",
        "catch-up",
    ],
    what: "names the primary forge's URL prefixes, comma separated, for example https://git.example/,https://forge.example/; there is no default",
};

/// `CREDENTIALS_DIRECTORY`: holds `dispatch_token`.
pub const CREDENTIALS_DIRECTORY: Required = Required {
    name: "CREDENTIALS_DIRECTORY",
    commands: &["dispatch"],
    what: "no credentials directory",
};

/// `DOWNSYNC_FORGE_API`: the Forgejo API base of the hooks (or `FORGEJO_URL`).
pub const DOWNSYNC_FORGE_API: Required = Required {
    name: "DOWNSYNC_FORGE_API",
    commands: &[
        "downsync",
        "handoff",
        "enroll",
        "enroll hook",
        "lockrefresh",
        "catch-up",
    ],
    what: "names the Forgejo API base (or FORGEJO_URL), for example https://forge.example/api/v1; there is no default",
};

/// `RELEASE_LOCK_REFRESH_SPOOL`: the spool directory of the `lock-refresh` command.
pub const RELEASE_LOCK_REFRESH_SPOOL: Required = Required {
    name: "RELEASE_LOCK_REFRESH_SPOOL",
    commands: &["lock-refresh"],
    what: "names the spool directory; there is no default",
};

/// `RP_CATALOG`: the release catalog JSON file of the lock refresh.
pub const RP_CATALOG: Required = Required {
    name: "RP_CATALOG",
    commands: &["lock-refresh"],
    what: "names the release catalog JSON file; there is no default for lock-refresh (lockrefresh falls back to <DOWNSYNC_HOOKS>/release-catalog.json)",
};

/// `RELEASE_LOCK_REFRESH_API`: the Forgejo API base of the `lock-refresh` command.
pub const RELEASE_LOCK_REFRESH_API: Required = Required {
    name: "RELEASE_LOCK_REFRESH_API",
    commands: &["lock-refresh"],
    what: "names the Forgejo API base, for example https://forge.example/api/v1; there is no default",
};

/// `DOWNSYNC_CATCH_UP_HOURS`: how far back `catch-up` looks for releases that were not handed over.
pub const DOWNSYNC_CATCH_UP_HOURS: Required = Required {
    name: "DOWNSYNC_CATCH_UP_HOURS",
    commands: &["catch-up"],
    what: "names the hours back catch-up looks for releases, a whole number above 0; there is no default",
};

/// `DOWNSYNC_CATALOG_REPO`: `owner/repo` holding the live catalog.
pub const DOWNSYNC_CATALOG_REPO: Required = Required {
    name: "DOWNSYNC_CATALOG_REPO",
    commands: &["downsync", "handoff", "enroll hook", "catch-up"],
    what: "names the repository (owner/repo) of the live catalog; there is no default",
};

/// `DOWNSYNC_COMMIT_NAME`: the name of the catalog commit `enroll` makes on the queue ref.
pub const DOWNSYNC_COMMIT_NAME: Required = Required {
    name: "DOWNSYNC_COMMIT_NAME",
    commands: &["enroll", "enroll hook"],
    what: "names the author of the catalog commit on the queue ref; there is no default",
};

/// `DOWNSYNC_COMMIT_EMAIL`: the email of the catalog commit `enroll` makes on the queue ref.
pub const DOWNSYNC_COMMIT_EMAIL: Required = Required {
    name: "DOWNSYNC_COMMIT_EMAIL",
    commands: &["enroll", "enroll hook"],
    what: "names the email of the catalog commit on the queue ref; there is no default",
};

/// `DOWNSYNC_HANDOFF_TARGET`: the user and address of the release host.
pub const DOWNSYNC_HANDOFF_TARGET: Required = Required {
    name: "DOWNSYNC_HANDOFF_TARGET",
    commands: &["handoff"],
    what: "names the release host as user@address; there is no default",
};

/// Every required setting, in the order `settings --required` prints them (each name once).
pub const REQUIRED: &[Required] = &[
    DOWNSYNC_DOWNSTREAMS,
    DOWNSYNC_API,
    DOWNSYNC_FORGE_HOSTS,
    CREDENTIALS_DIRECTORY,
    DOWNSYNC_FORGE_API,
    DOWNSYNC_CATALOG_REPO,
    DOWNSYNC_COMMIT_NAME,
    DOWNSYNC_COMMIT_EMAIL,
    DOWNSYNC_HANDOFF_TARGET,
    RELEASE_LOCK_REFRESH_SPOOL,
    RP_CATALOG,
    RELEASE_LOCK_REFRESH_API,
    DOWNSYNC_CATCH_UP_HOURS,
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
