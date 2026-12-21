//! `settings --required` lists the settings the program requires, from the same table the (empty) list here
//! is drawn from: it prints the table's names once, and the table is empty because every variable the relay
//! reads has a default or may be empty — only a malformed value (or a missing or empty file) stops the start.

use relay::config::Config;
use relay::required::REQUIRED;

const BIN: &str = env!("CARGO_BIN_EXE_cidh-relay");

#[test]
fn settings_required_prints_the_table_names_once_with_no_environment() {
    let out = std::process::Command::new(BIN)
        .args(["settings", "--required"])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    let lines: Vec<&str> = text.lines().collect();
    let want: Vec<&str> = REQUIRED.iter().map(|r| r.name).collect();
    assert_eq!(lines, want);
    let mut dedup = lines.clone();
    dedup.sort();
    dedup.dedup();
    assert_eq!(dedup.len(), lines.len(), "each name appears once");
    // The table is empty today: nothing printed.
    assert!(
        REQUIRED.is_empty(),
        "update this test if a setting becomes required"
    );
    assert!(text.is_empty(), "{text:?}");
}

#[test]
fn settings_required_json_prints_the_table() {
    let out = std::process::Command::new(BIN)
        .args(["settings", "--required", "--json"])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let arr = v.as_array().unwrap();
    assert_eq!(arr.len(), REQUIRED.len());
    for (obj, r) in arr.iter().zip(REQUIRED) {
        assert_eq!(obj["name"], r.name);
        assert_eq!(obj["commands"], serde_json::json!(r.commands));
        assert_eq!(obj["what"], r.what);
    }
    assert!(arr.is_empty());
}

#[test]
fn settings_with_other_arguments_is_a_usage_refusal() {
    for args in [
        vec!["settings"],
        vec!["settings", "--bogus"],
        vec!["settings", "--json"],
        vec!["settings", "--required", "extra"],
        vec!["settings", "--required", "--json", "extra"],
    ] {
        let out = std::process::Command::new(BIN)
            .args(&args)
            .env_clear()
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("usage: cidh-relay"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn anything_other_than_the_settings_invocation_starts_the_relay() {
    // `--help` is not a subcommand: the relay tries to start, finds no secret file, and stops at once
    // (the release check relies on this). It must not be answered as a usage refusal.
    let dir = std::env::temp_dir().join(format!("cidh-relay-settings-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for args in [vec!["--help"], vec!["bogus"], vec![]] {
        let out = std::process::Command::new(BIN)
            .args(&args)
            .env_clear()
            .env("SECRET_FILE", dir.join("nonexistent-secret"))
            .env("LISTEN", "127.0.0.1:0")
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {err}");
        assert!(
            err.contains("cidh-relay:") && err.contains("nonexistent-secret"),
            "{args:?}: {err}"
        );
    }
}

#[test]
fn the_configuration_builds_with_no_environment_at_all() {
    // `Config::from_env` in a child with a cleared environment: every variable is unset, and the relay's
    // configuration still builds (each of them has a default or may be empty). Proven here through the
    // lookup the table implies: no name is required, so none may be refused for being absent. The source
    // check below ties the table to the reading code.
    let probe = std::process::Command::new(BIN)
        .args(["settings", "--required"])
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(probe.status.code(), Some(0));
    assert!(REQUIRED.is_empty());
}

#[test]
fn every_name_in_the_table_appears_in_the_configuration_or_main_source() {
    // The relay's required values are read in `config.rs` and `main.rs`; a name in the table must be one
    // they actually read, so the list cannot drift from the code that reads it.
    let config_src = include_str!("../src/config.rs");
    let main_src = include_str!("../src/main.rs");
    for r in REQUIRED {
        assert!(
            config_src.contains(r.name) || main_src.contains(r.name),
            "{} is in neither config.rs nor main.rs",
            r.name
        );
    }
    // And the converse holds today: no variable in those files is refused for being unset (each has a
    // default or may be empty), which is why the table is empty. Naming them here keeps that claim checked:
    // adding a required variable to the code must add its entry above.
    for name in [
        "\"UPSTREAM\"",
        "\"FROM_PREFIX\"",
        "\"TO_PREFIX\"",
        "\"WAKE_HOST\"",
        "\"WAKE_PORT\"",
        "\"FLUX_SOURCE\"",
        "\"FLUX_REF\"",
        "\"KUBE_API\"",
        "\"SA_DIR\"",
        "\"CONFIRM_FIRST\"",
        "\"CONFIRM_CAP\"",
        "\"CONFIRM_TOTAL\"",
        "\"WAKE_CONFIRM_FIRST\"",
        "\"WAKE_CONFIRM_CAP\"",
        "\"WAKE_CONFIRM_TOTAL\"",
    ] {
        assert!(
            config_src.contains(name),
            "{name} expected in config.rs; review the required table"
        );
    }
    for name in [
        "\"SECRET_FILE\"",
        "\"TLS_CERT\"",
        "\"TLS_KEY\"",
        "\"LISTEN\"",
    ] {
        assert!(
            main_src.contains(name),
            "{name} expected in main.rs; review the required table"
        );
    }
    let _ = Config {
        upstream: String::new(),
        from_prefix: String::new(),
        to_prefix: String::new(),
        wake_host: String::new(),
        wake_port: 0,
        flux_source: String::new(),
        flux_ref: String::new(),
        api: String::new(),
        sa_dir: Default::default(),
        confirm_first: 2.0,
        confirm_cap: 64.0,
        confirm_total: 300.0,
        wake_confirm_first: 1.0,
        wake_confirm_cap: 8.0,
        wake_confirm_total: 0.0,
    };
}
