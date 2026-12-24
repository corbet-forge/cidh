//! `settings --required` lists the settings the program requires, from the same table its reading code uses:
//! it prints the table's names once, gives the configuration when all of them are present, refuses (naming the
//! variable) when any one is missing, and needs nothing else.

use std::collections::HashMap;

use cidh_events::forge::Forge;
use cidh_events::settings::{REQUIRED, Settings};

const BIN: &str = env!("CARGO_BIN_EXE_cidh-events");

fn dummy(name: &str) -> String {
    match name {
        "CIDH_EVENTS_NAMESPACE" => "forge-bridge".into(),
        "CIDH_EVENTS_CONFIGMAP" => "eventjobs".into(),
        "CIDH_EVENTS_TEMPLATE_LABEL" => "example.org/template".into(),
        "EVENT_FORGE_API" => "https://forge.example/api/v1".into(),
        "EVENT_FORGE_TOKEN" => "/dummy/token".into(),
        "EVENT_FORGE_CA" => "/dummy/ca.crt".into(),
        other => panic!("no dummy value for {other}"),
    }
}

/// A lookup that answers only the given names (each with a dummy value) and `None` for everything else.
fn lookup(names: &[&str]) -> impl Fn(&str) -> Option<String> + use<> {
    let given: HashMap<String, String> = names.iter().map(|n| (n.to_string(), dummy(n))).collect();
    move |n| given.get(n).cloned()
}

fn names() -> Vec<&'static str> {
    REQUIRED.iter().map(|r| r.name).collect()
}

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
    assert_eq!(lines, names());
    let mut dedup = lines.clone();
    dedup.sort();
    dedup.dedup();
    assert_eq!(dedup.len(), lines.len(), "each name appears once");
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
            String::from_utf8_lossy(&out.stderr).contains("usage: cidh-events"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn builds_with_all_its_settings_and_refuses_without_each_for_every_command() {
    // `record`, `follow` and `run` each read `Settings::from_env` before anything else; the table says which
    // settings each of them needs.
    for cmd in ["record", "follow", "run"] {
        let want: Vec<&str> = REQUIRED
            .iter()
            .filter(|r| r.commands.contains(&cmd))
            .map(|r| r.name)
            .collect();
        assert!(
            Settings::from_lookup(&lookup(&want)).is_ok(),
            "{cmd} with all its settings"
        );
        for missing in &want {
            let some: Vec<&str> = want.iter().filter(|n| *n != missing).copied().collect();
            let err = Settings::from_lookup(&lookup(&some)).unwrap_err();
            assert!(err.contains(missing), "{cmd} without {missing}: {err}");
        }
    }
}

#[test]
fn nothing_else_is_required() {
    // Every other variable the commands read (`EVENT_API`, `JOB_RUN_API`, `CIDH_EVENTS_JOB_RUN`, …) has a
    // default or another path to its value: the "all given" lookup answers `None` for each of them, and the
    // settings still build.
    let optional = [
        "EVENT_SA_DIR",
        "EVENT_API",
        "JOB_RUN_SA_DIR",
        "JOB_RUN_API",
        "KUBERNETES_SERVICE_HOST",
        "KUBERNETES_SERVICE_PORT",
        "CIDH_EVENTS_JOB_RUN",
        "JOB_RUN_WATCH_PAUSE_MS",
        "JOB_RUN_ALSO_WAIT",
    ];
    let get = lookup(&names());
    for name in optional {
        assert_eq!(get(name), None, "{name}");
        assert!(!names().contains(&name), "{name}");
    }
    assert!(Settings::from_lookup(&get).is_ok());
}

#[test]
fn record_rebasered_needs_the_three_forge_settings() {
    let want: Vec<&str> = REQUIRED
        .iter()
        .filter(|r| r.commands.contains(&"record rebasered"))
        .map(|r| r.name)
        .collect();
    assert_eq!(
        want,
        ["EVENT_FORGE_API", "EVENT_FORGE_TOKEN", "EVENT_FORGE_CA"]
    );
    assert!(Forge::from_lookup(&lookup(&want)).is_ok());
    for missing in &want {
        let some: Vec<&str> = want.iter().filter(|n| *n != missing).copied().collect();
        let err = Forge::from_lookup(&lookup(&some)).err().unwrap();
        assert!(err.contains(missing), "without {missing}: {err}");
    }
}
