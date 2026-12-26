//! `hook_journal`: an accepted event outlives the process that accepted it.
mod common;
use cfrg_serve::{config::Credentials, hooks, server::Bridge};
use http::HeaderMap;
use serde_json::{json, Value};
use std::{fs, path::Path, sync::Arc, time::Duration};

fn bridge(dir: &Path, command: &str) -> (Arc<Bridge>, cfrg_serve::server::Workers) {
    // the placement document the release side needs to start; the hooks do not read it
    let placements = tempfile::tempdir().unwrap();
    let placement = placements.path().join("placement.json");
    fs::write(&placement, common::placement_text()).unwrap();
    let cfg = serde_json::from_value(json!({
        "placement": placement,
        "forge_api": "https://forge.example.org/api/v1",
        "forge_web": "https://forge.example.org",
        "github": {"api": "https://api.example.org", "uploads": "https://up.example.org", "orgs": []},
        "gitlab": {"api": "https://gl.example.org/api/v4", "groups": []},
        "hook_journal": dir.join("journal.json"),
        "hook_commands": {"place": ["/bin/sh", "-c", command, "place"]},
    }))
    .unwrap();
    Bridge::new(cfg, Credentials::from_pairs(&[]), None).unwrap()
}

fn created(bridge: &Arc<Bridge>) -> (u16, &'static str) {
    let mut headers = HeaderMap::new();
    headers.insert("x-forgejo-event", "repository".parse().unwrap());
    let payload = json!({"action": "created", "repository": {"full_name": "o/r"}});
    hooks::accept(bridge, "/hooks/place", &headers, &payload)
}

fn kept(dir: &Path) -> usize {
    let bytes = fs::read(dir.join("journal.json")).unwrap();
    serde_json::from_slice::<Value>(&bytes)
        .unwrap()
        .as_array()
        .unwrap()
        .len()
}

async fn until(what: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_event_accepted_and_not_done_runs_once_after_the_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("ran");
    let command = format!("echo \"$@\" >> {}", ran.display());

    // accepted, and the process goes before the command ran: nothing but the file is left
    let (first, workers) = bridge(dir.path(), &command);
    assert_eq!(created(&first), (202, "queued"));
    assert_eq!(kept(dir.path()), 1, "written before the answer");
    drop((first, workers));

    let (second, workers) = bridge(dir.path(), &command);
    second.run_workers(workers);
    until(|| kept(dir.path()) == 0).await;
    assert_eq!(fs::read_to_string(&ran).unwrap(), "--repository o/r\n");
    // the same event again is a new one
    assert_eq!(created(&second), (202, "queued"));
    until(|| kept(dir.path()) == 0).await;

    // nothing is left for a third start
    let (third, workers) = bridge(dir.path(), &command);
    third.run_workers(workers);
    assert_eq!(kept(dir.path()), 0);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fs::read_to_string(&ran).unwrap().lines().count(), 2);
}

#[tokio::test]
async fn a_key_that_waits_behind_its_own_run_is_one_run_after_the_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("ran");
    // two kept entries of one key, as a running job and a waiting one leave them
    fs::write(
        dir.path().join("journal.json"),
        r#"[{"command":"place","key":"o/r","args":["--repository","o/r"]},{"command":"place","key":"o/r","args":["--repository","o/r"]},{"command":"gone","key":"o/r","args":[]}]"#,
    )
    .unwrap();
    let (bridge, workers) = bridge(dir.path(), &format!("echo \"$@\" >> {}", ran.display()));
    bridge.run_workers(workers);
    until(|| kept(dir.path()) == 0).await;
    assert_eq!(fs::read_to_string(&ran).unwrap().lines().count(), 1);
}

#[tokio::test]
async fn a_journal_that_cannot_be_written_answers_no_accept() {
    let dir = tempfile::tempdir().unwrap();
    let (bridge, _workers) = bridge(&dir.path().join("absent"), "true");
    assert_eq!(
        created(&bridge),
        (503, "the event could not be written down")
    );
}

#[tokio::test]
async fn a_failed_command_leaves_the_journal() {
    let dir = tempfile::tempdir().unwrap();
    let (bridge, workers) = bridge(dir.path(), "exit 7");
    bridge.run_workers(workers);
    assert_eq!(created(&bridge), (202, "queued"));
    until(|| kept(dir.path()) == 0).await;
}

#[tokio::test]
async fn a_command_killed_by_a_signal_stays_in_the_journal() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("ran");
    let (bridge, workers) = bridge(
        dir.path(),
        &format!("echo >> {}; kill -9 $$", ran.display()),
    );
    bridge.run_workers(workers);
    assert_eq!(created(&bridge), (202, "queued"));
    until(|| ran.exists()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(kept(dir.path()), 1);
}

#[tokio::test]
async fn a_key_without_an_exit_code_keeps_one_entry_however_often_its_event_comes() {
    let dir = tempfile::tempdir().unwrap();
    let ran = dir.path().join("ran");
    let (bridge, workers) = bridge(
        dir.path(),
        &format!("echo >> {}; kill -9 $$", ran.display()),
    );
    bridge.run_workers(workers);
    for runs in 1..=3 {
        assert_eq!(created(&bridge), (202, "queued"));
        until(|| fs::read_to_string(&ran).is_ok_and(|t| t.lines().count() == runs)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(kept(dir.path()), 1);
    }
}

#[tokio::test]
async fn a_relay_or_wiki_entry_stays_while_nothing_here_serves_it() {
    let dir = tempfile::tempdir().unwrap();
    // neither a relay nor a wiki leg in this process
    let entries = r#"[{"command":"relay","key":"a","args":["forgejo","8","issue","2","changed"]},{"command":"wiki","key":"8","args":["8"]}]"#;
    fs::write(dir.path().join("journal.json"), entries).unwrap();
    let (bridge, workers) = bridge(dir.path(), "true");
    bridge.run_workers(workers);
    assert_eq!(created(&bridge), (202, "queued"));
    until(|| kept(dir.path()) == 2).await;
}
