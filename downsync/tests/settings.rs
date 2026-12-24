//! `settings --required` lists the settings the program requires, from the same table its reading code uses:
//! it prints the table's names once, gives every command's configuration when all of them are present, refuses
//! (naming the variable) when any one is missing, and needs nothing else.

use std::collections::HashMap;

use downsync::dispatch::Config;
use downsync::hook::Paths;
use downsync::required::REQUIRED;

const BIN: &str = env!("CARGO_BIN_EXE_cidh-downsync");

fn dummy(name: &str) -> String {
    match name {
        "DOWNSYNC_DOWNSTREAMS" => "/nonexistent/catalog.json".into(),
        "DOWNSYNC_API" | "DOWNSYNC_FORGE_API" => "https://forge.example/api/v1".into(),
        "DOWNSYNC_FORGE_HOSTS" => "https://git.example/,https://forge.example/".into(),
        "CREDENTIALS_DIRECTORY" => "/nonexistent/credentials".into(),
        "DOWNSYNC_CATALOG_REPO" => "example-org/example-config".into(),
        "DOWNSYNC_COMMIT_NAME" => "Example Maintainer".into(),
        "DOWNSYNC_COMMIT_EMAIL" => "maint@example.invalid".into(),
        "DOWNSYNC_HANDOFF_TARGET" => "user@release.example".into(),
        "DOWNSYNC_CATCH_UP_HOURS" => "48".into(),
        "RELEASE_LOCK_REFRESH_SPOOL" => "/nonexistent/spool".into(),
        "RP_CATALOG" => "/nonexistent/release-catalog.json".into(),
        "RELEASE_LOCK_REFRESH_API" => "https://forge.example/api/v1".into(),
        other => panic!("no dummy value for {other}"),
    }
}

/// A lookup that answers only the given names (each with a dummy value) and `None` for everything else.
fn lookup(names: &[&str]) -> impl Fn(&str) -> Option<String> + use<> {
    let given: HashMap<String, String> = names.iter().map(|n| (n.to_string(), dummy(n))).collect();
    move |n| given.get(n).cloned()
}

fn for_command(cmd: &str) -> Vec<&'static str> {
    REQUIRED
        .iter()
        .filter(|r| r.commands.contains(&cmd))
        .map(|r| r.name)
        .collect()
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
    let want: Vec<&str> = REQUIRED.iter().map(|r| r.name).collect();
    assert_eq!(lines, want);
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
            String::from_utf8_lossy(&out.stderr).contains("usage: cidh-downsync"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?}");
    }
}

#[test]
fn dispatch_builds_with_all_its_settings_and_refuses_without_each() {
    let names = for_command("dispatch");
    assert!(Config::from_lookup(&lookup(&names)).is_ok());
    for missing in &names {
        let some: Vec<&str> = names.iter().filter(|n| *n != missing).copied().collect();
        let err = Config::from_lookup(&lookup(&some)).unwrap_err();
        assert!(err.contains(missing), "without {missing}: {err}");
    }
}

#[test]
fn the_hooks_build_with_all_their_settings_and_refuse_without_each() {
    for (cmd, handoff) in [("downsync", false), ("handoff", true)] {
        let names = for_command(cmd);
        let paths = Paths::from_lookup(&lookup(&names));
        assert_eq!(paths.require(handoff), Ok(()), "{cmd}");
        for missing in &names {
            let some: Vec<&str> = names.iter().filter(|n| *n != missing).copied().collect();
            let paths = Paths::from_lookup(&lookup(&some));
            let err = paths.require(handoff).unwrap_err();
            assert!(err.contains(missing), "{cmd} without {missing}: {err}");
        }
    }
    // handoff alone needs its target: downsync's settings do not include it and do not refuse without it.
    let downsync_names = for_command("downsync");
    let paths = Paths::from_lookup(&lookup(&downsync_names));
    assert_eq!(paths.require(false), Ok(()));
    assert!(
        paths
            .require(true)
            .unwrap_err()
            .contains("DOWNSYNC_HANDOFF_TARGET")
    );
}

#[test]
fn enroll_hook_builds_with_all_its_settings_and_refuses_without_each() {
    let names = for_command("enroll hook");
    let paths = Paths::from_lookup(&lookup(&names));
    assert_eq!(paths.require_enroll(), Ok(()), "enroll hook");
    for missing in &names {
        let some: Vec<&str> = names.iter().filter(|n| *n != missing).copied().collect();
        let paths = Paths::from_lookup(&lookup(&some));
        let err = paths.require_enroll().unwrap_err();
        assert!(
            err.contains(missing),
            "enroll hook without {missing}: {err}"
        );
    }
    // The enroll command needs the forge hosts and the commit identity, but not the catalog repository
    // (it arrives as --infra-repo); the hook needs all of them.
    let enroll_names = for_command("enroll");
    for want in [
        "DOWNSYNC_FORGE_HOSTS",
        "DOWNSYNC_FORGE_API",
        "DOWNSYNC_COMMIT_NAME",
        "DOWNSYNC_COMMIT_EMAIL",
    ] {
        assert!(enroll_names.contains(&want), "enroll needs {want}");
    }
    assert!(!enroll_names.contains(&"DOWNSYNC_CATALOG_REPO"));
    assert!(
        for_command("enroll hook").contains(&"DOWNSYNC_CATALOG_REPO"),
        "enroll hook needs the catalog repo"
    );
}

#[test]
fn nothing_else_is_required() {
    // Every other variable the program reads has a default: the "all given" lookup answers `None` for each of
    // them, and both configurations still build.
    let optional = [
        "DOWNSYNC_WORKFLOW",
        "DOWNSYNC_HOOKS",
        "DOWNSYNC_HOOKS_CREDENTIALS",
        "DOWNSYNC_STATE",
        "DOWNSYNC_WORK",
        "DOWNSYNC_SHM",
    ];
    let dispatch = lookup(&for_command("dispatch"));
    for name in optional {
        assert_eq!(dispatch(name), None, "{name}");
    }
    assert!(Config::from_lookup(&dispatch).is_ok());
    let hooks = lookup(&for_command("handoff"));
    for name in optional {
        assert_eq!(hooks(name), None, "{name}");
    }
    assert_eq!(Paths::from_lookup(&hooks).require(true), Ok(()));
    // And no table entry is an optional variable in disguise: every name is refused when missing (above).
    for r in REQUIRED {
        assert!(!optional.contains(&r.name), "{}", r.name);
    }
}

#[test]
fn lock_refresh_builds_with_all_its_settings_and_refuses_without_each() {
    use downsync::hook::lock_refresh_spool;
    use downsync::lock_refresh::LockRefreshConfig;
    let names = for_command("lock-refresh");
    for want in [
        "RELEASE_LOCK_REFRESH_SPOOL",
        "RP_CATALOG",
        "RELEASE_LOCK_REFRESH_API",
    ] {
        assert!(names.contains(&want), "lock-refresh needs {want}");
    }
    let cfg = LockRefreshConfig::from_lookup(
        &lookup(&names),
        lookup(&names)("RELEASE_LOCK_REFRESH_API").unwrap(),
        "/nonexistent/release-catalog.json".into(),
        None,
    );
    assert!(cfg.is_ok(), "{cfg:?}");
    struct NoCall;
    impl cidf::http::Http for NoCall {
        fn send(&self, _r: &cidf::http::Request) -> cidf::Result<cidf::http::Response> {
            panic!("a refused spool command made a request")
        }
    }
    for missing in &names {
        let some: Vec<&str> = names.iter().filter(|n| *n != missing).copied().collect();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let get = lookup(&some);
        let status = lock_refresh_spool(
            &NoCall,
            &get,
            &mut downsync::dispatch::Out {
                out: &mut out,
                err: &mut err,
            },
        );
        assert_eq!(status, 1, "lock-refresh without {missing}");
        let err = String::from_utf8(err).unwrap();
        assert!(
            err.contains(missing),
            "lock-refresh without {missing}: {err}"
        );
    }
    // lockrefresh (hook mode) needs the hooks' API base; its catalog falls back to the hooks file.
    let hook_names = for_command("lockrefresh");
    assert!(
        hook_names.contains(&"DOWNSYNC_FORGE_API"),
        "lockrefresh needs DOWNSYNC_FORGE_API"
    );
    assert!(
        !hook_names.contains(&"RP_CATALOG"),
        "lockrefresh catalog has the hooks fallback"
    );
    assert!(!hook_names.contains(&"RELEASE_LOCK_REFRESH_SPOOL"));
    // The hooks paths build either way: without RP_CATALOG the catalog is the hooks directory file.
    let mut names2 = hook_names.clone();
    names2.push("DOWNSYNC_FORGE_HOSTS");
    names2.push("DOWNSYNC_CATALOG_REPO");
    let paths = Paths::from_lookup(&lookup(&names2));
    assert_eq!(
        paths.release_catalog,
        std::path::PathBuf::from("/hooks/release-catalog.json")
    );
}
