//! The hooks around the dispatch: `downsync` (the live catalog with a fallback, the dispatch token in a private
//! directory that goes away with the run) and `handoff` (the dispatch for a code release, then one request line to the
//! release host over ssh). Paths are the pod's; each can be set by an environment variable (the proofs do).

use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use cidf::http::{Http, Method, Request};

use crate::dispatch::{self, Config, Out};
use crate::enroll;
use crate::lock_refresh::{self, LockRefreshConfig};
use crate::required;

#[derive(Clone, Debug)]
pub struct Paths {
    /// `/hooks`: the files of the hooks ConfigMap (`downsync.json`, `known_hosts`).
    pub hooks: PathBuf,
    /// `/hooks-credentials`: the Secret (`FORGEJO_TOKEN`, `dispatch_token`, `handoff-key`).
    pub credentials: PathBuf,
    /// `/state/downsync-enroll`: where the enrollment keeps the dispatch token it minted last.
    pub state: PathBuf,
    /// `/work`: the pod's scratch directory.
    pub work: PathBuf,
    /// `/dev/shm`: preferred for the private credentials directory.
    pub shm: PathBuf,
    /// The forge's API base.
    pub api: String,
    /// `DOWNSYNC_FORGE_HOSTS`: the primary forge's URL prefixes, each ending in `/`.
    pub forge_hosts: Vec<String>,
    /// `RP_CATALOG` when set, else `<hooks>/release-catalog.json`: the release catalog of the lock refresh.
    pub release_catalog: PathBuf,
    /// `owner/repo` holding `configs/ci/downsync.json`, the live catalog.
    pub catalog_repo: String,
    /// The user and address of the release host.
    pub target: String,
    /// `DOWNSYNC_COMMIT_NAME`: the author of the enrollment's catalog commit.
    pub commit_name: String,
    /// `DOWNSYNC_COMMIT_EMAIL`: the email of the enrollment's catalog commit.
    pub commit_email: String,
}

impl Paths {
    pub fn from_env() -> Paths {
        Self::from_lookup(&|n| std::env::var(n).ok())
    }

    /// `from_env` with the environment replaced by a lookup (a test needs no process environment).
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Paths {
        let var = |name: &str, default: &str| {
            get(name)
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| default.to_string())
        };
        Paths {
            hooks: var("DOWNSYNC_HOOKS", "/hooks").into(),
            credentials: var("DOWNSYNC_HOOKS_CREDENTIALS", "/hooks-credentials").into(),
            state: var("DOWNSYNC_STATE", "/state/downsync-enroll").into(),
            work: var("DOWNSYNC_WORK", "/work").into(),
            shm: var("DOWNSYNC_SHM", "/dev/shm").into(),
            api: var(required::DOWNSYNC_FORGE_API.name, ""),
            release_catalog: match get(required::RP_CATALOG.name).filter(|v| !v.is_empty()) {
                Some(c) => c.into(),
                None => PathBuf::from(var("DOWNSYNC_HOOKS", "/hooks")).join("release-catalog.json"),
            },
            forge_hosts: crate::dispatch::Config::forge_hosts_from(
                &get(required::DOWNSYNC_FORGE_HOSTS.name).unwrap_or_default(),
            ),
            catalog_repo: var(required::DOWNSYNC_CATALOG_REPO.name, ""),
            target: var(required::DOWNSYNC_HANDOFF_TARGET.name, ""),
            commit_name: var(required::DOWNSYNC_COMMIT_NAME.name, ""),
            commit_email: var(required::DOWNSYNC_COMMIT_EMAIL.name, ""),
        }
    }

    pub fn require(&self, handoff: bool) -> Result<(), String> {
        if self.api.is_empty() {
            let r = &required::DOWNSYNC_FORGE_API;
            return Err(format!("{}: {}", r.name, r.what));
        }
        if self.forge_hosts.is_empty() {
            let r = &required::DOWNSYNC_FORGE_HOSTS;
            return Err(format!("{}: {}", r.name, r.what));
        }
        if self.catalog_repo.is_empty() {
            let r = &required::DOWNSYNC_CATALOG_REPO;
            return Err(format!("{}: {}", r.name, r.what));
        }
        if handoff && self.target.is_empty() {
            let r = &required::DOWNSYNC_HANDOFF_TARGET;
            return Err(format!("{}: {}", r.name, r.what));
        }
        Ok(())
    }

    /// The enrollment hook refuses to start without its commit identity as well (it lands the catalog).
    pub fn require_enroll(&self) -> Result<(), String> {
        self.require(false)?;
        if self.commit_name.is_empty() {
            let r = &required::DOWNSYNC_COMMIT_NAME;
            return Err(format!("{}: {}", r.name, r.what));
        }
        if self.commit_email.is_empty() {
            let r = &required::DOWNSYNC_COMMIT_EMAIL;
            return Err(format!("{}: {}", r.name, r.what));
        }
        Ok(())
    }
}

/// The two transports of the old script's two `curl` limits: 30 s for the catalog, 20 s for the dispatch.
pub struct Transports {
    pub catalog: Arc<dyn Http>,
    pub dispatch: Arc<dyn Http>,
}

fn cat(path: &Path) -> String {
    match fs::read(path) {
        Ok(raw) => String::from_utf8_lossy(&raw)
            .trim_end_matches('\n')
            .to_string(),
        Err(e) => {
            eprintln!("cat: {}: {e}", path.display());
            String::new()
        }
    }
}

/// `curl -fsS --max-time 30 -H "Authorization: token ..." -o FILE URL`: true when the catalog was written.
fn read_live_catalog(http: &dyn Http, paths: &Paths, file: &Path) -> bool {
    let token = cat(&paths.credentials.join("FORGEJO_TOKEN"));
    let url = format!(
        "{}/repos/{}/raw/configs/ci/downsync.json?ref=main",
        paths.api, paths.catalog_repo
    );
    let req = Request::new(Method::Get, url).header("Authorization", format!("token {token}"));
    match http.send(&req) {
        Ok(r) if r.status < 400 => fs::write(file, &r.body).is_ok(),
        _ => false,
    }
}

/// A private directory (0700) that is removed when the run ends, and on HUP, INT and TERM.
pub(crate) struct PrivateDir(PathBuf);

impl PrivateDir {
    fn create(base: &Path) -> std::io::Result<PrivateDir> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for n in 0..100u32 {
            let dir = base.join(format!(
                "downsync-credentials.{:x}{n}",
                nanos ^ u128::from(std::process::id())
            ));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Ok(PrivateDir(dir)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(std::io::Error::other(
            "no free name for the private directory",
        ))
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn remove_on_signals(dir: &Path) {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
    use signal_hook::iterator::Signals;
    let Ok(mut signals) = Signals::new([SIGHUP, SIGINT, SIGTERM]) else {
        return;
    };
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        if let Some(sig) = signals.forever().next() {
            let _ = fs::remove_dir_all(&dir);
            std::process::exit(128 + sig);
        }
    });
}

/// The catalog (the live one, else the copy beside the script) and the credentials directory of a run: the pod's,
/// or a private one holding the dispatch token the enrollment minted last.
pub(crate) struct Prepared {
    pub catalog: PathBuf,
    pub credentials: PathBuf,
    /// removed when dropped
    pub private: Option<PrivateDir>,
}

pub(crate) fn prepare(t: &Transports, paths: &Paths, o: &mut Out) -> Option<Prepared> {
    let live = paths.work.join("downsync.json");
    let catalog = if read_live_catalog(&*t.catalog, paths, &live) {
        live
    } else {
        o.log_err_raw("downsync: the live catalog was not read; using the copy beside the script");
        paths.hooks.join("downsync.json")
    };
    let mut credentials = paths.credentials.clone();
    let mut private = None;
    if paths.state.join("dispatch_token").is_file() {
        let base = if paths.shm.is_dir() && writable(&paths.shm) {
            &paths.shm
        } else {
            &paths.work
        };
        let dir = match PrivateDir::create(base) {
            Ok(d) => d,
            Err(e) => {
                o.log_err_raw(&format!("mktemp: {e}"));
                return None;
            }
        };
        remove_on_signals(&dir.0);
        for (from, name) in [
            (paths.credentials.join("FORGEJO_TOKEN"), "FORGEJO_TOKEN"),
            (paths.state.join("dispatch_token"), "dispatch_token"),
        ] {
            if let Err(e) = fs::copy(&from, dir.0.join(name)) {
                o.log_err_raw(&format!("cp: {}: {e}", from.display()));
                return None;
            }
        }
        credentials = dir.0.clone();
        private = Some(dir);
    }
    Some(Prepared {
        catalog,
        credentials,
        private,
    })
}

/// `/hooks/downsync`: `REPOSITORY COMMIT ci.yml main success`, or `REPOSITORY TAG`, into the dispatch.
pub fn downsync(t: &Transports, paths: &Paths, args: &[String], o: &mut Out) -> i32 {
    if let Err(e) = paths.require(false) {
        o.log_err_raw(&e);
        return 1;
    }
    let Some(Prepared {
        catalog,
        credentials,
        private,
    }) = prepare(t, paths, o)
    else {
        return 1;
    };
    let cfg = Config {
        catalog,
        api: paths.api.clone(),
        forge_hosts: paths.forge_hosts.clone(),
        credentials,
        workflow: std::env::var("DOWNSYNC_WORKFLOW")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "upstream-sync.yml".into()),
    };
    let rc = dispatch::run(&*t.dispatch, &cfg, args, o);
    drop(private);
    rc
}

fn writable(dir: &Path) -> bool {
    let probe = dir.join(format!(".downsync-probe-{}", std::process::id()));
    let ok = fs::write(&probe, b"").is_ok();
    let _ = fs::remove_file(&probe);
    ok
}

/// `/hooks/handoff`: `OWNER/REPO TAG`. A code release dispatches the declared downstreams' upstream-sync (a packaging tag
/// `aur/...` never does), and both kinds are handed to the release host: one request line `OWNER/REPO TAG` over ssh, the
/// key's forced command on that host queues it. Each leg is independent: a failure of the first never skips the second.
pub fn handoff(t: &Transports, paths: &Paths, args: &[String], o: &mut Out) -> i32 {
    if let Err(e) = paths.require(true) {
        o.log_err_raw(&e);
        return 1;
    }
    let (Some(repo), Some(tag)) = (args.first(), args.get(1)) else {
        o.log_err_raw(&format!("handoff: ${}: unbound variable", args.len() + 1));
        return 1;
    };
    let mut rc = 0;
    if !tag.starts_with("aur/") && downsync(t, paths, &[repo.clone(), tag.clone()], o) != 0 {
        rc = 1;
    }
    let key = paths.work.join("handoff-key");
    // install -m 0600: ssh insists on an owner-only key
    let _ = fs::remove_file(&key);
    let copied = fs::read(paths.credentials.join("handoff-key")).and_then(|raw| {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&key)?;
        f.write_all(&raw)
    });
    if let Err(e) = copied {
        o.log_err_raw(&format!("install: {e}"));
    }
    let status = Command::new("ssh")
        .args(ssh_args(paths, &key))
        .arg(format!("{repo} {tag}"))
        .status();
    match status {
        Ok(s) if s.success() => {}
        Ok(_) => rc = 1,
        Err(e) => {
            o.log_err_raw(&format!("ssh: {e}"));
            rc = 1;
        }
    }
    rc
}

/// The ssh options, in the old script's order, up to and including the target.
pub fn ssh_args(paths: &Paths, key: &Path) -> Vec<String> {
    let known = paths.hooks.join("known_hosts");
    vec![
        "-i".into(),
        key.display().to_string(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "StrictHostKeyChecking=yes".into(),
        "-o".into(),
        format!("UserKnownHostsFile={}", known.display()),
        "-o".into(),
        "HostKeyAlgorithms=ssh-ed25519".into(),
        "-o".into(),
        "ConnectTimeout=20".into(),
        // ssh itself ends a dead connection, a slow one goes on
        "-o".into(),
        "ServerAliveInterval=30".into(),
        "-o".into(),
        "ServerAliveCountMax=4".into(),
        paths.target.clone(),
    ]
}

/// `/hooks/enroll`: `OWNER/REPO [AFTER]`. One push event: enroll (or drop) that one repository against the
/// catalog repository, record which token the receiver was last given (`installed`), then prune the tokens
/// the receiver no longer holds. Each leg is independent: an `apply` failure never skips the `installed`
/// write or the `prune`, and a `prune` failure never hides that the `apply` was attempted; exit 1 if either
/// failed. The credentials are read from the hooks credentials directory.
///
/// `get` is the hook's own environment (`FORGEJO_URL` and friends), which wins over the credentials directory. It is handed in and not read here, because a
/// forge job has a `FORGEJO_TOKEN` of its own: a test that read it asked with that one and failed wherever its result did not come from the cache.
pub fn enroll_hook(
    http: Arc<dyn Http>,
    paths: &Paths,
    get: &dyn Fn(&str) -> Option<String>,
    args: &[String],
    o: &mut Out,
) -> i32 {
    if let Err(e) = paths.require_enroll() {
        o.log_err_raw(&e);
        return 1;
    }
    let Some(repo) = args.first().filter(|r| !r.is_empty()) else {
        o.log_err_raw(&format!("enroll: ${}: unbound variable", args.len() + 1));
        return 1;
    };
    let repo = repo.clone();
    let state = paths.state.clone();
    let hosts = paths.forge_hosts.join(",");
    let apply_args: Vec<String> = vec![
        "apply".into(),
        "--only".into(),
        repo,
        "--infra-repo".into(),
        paths.catalog_repo.clone(),
        "--state-dir".into(),
        state.display().to_string(),
        "--forge-url".into(),
        paths.api.clone(),
        "--forge-hosts".into(),
        hosts.clone(),
        "--commit-name".into(),
        paths.commit_name.clone(),
        "--commit-email".into(),
        paths.commit_email.clone(),
    ];
    let mut rc = 0;
    if let Err(e) = fs::create_dir_all(&state) {
        o.log_err_raw(&format!("enroll: cannot create {}: {e}", state.display()));
        return 1;
    }
    if enroll::run(
        &apply_args,
        http.clone(),
        get,
        Some(paths.credentials.clone()),
        o.out,
        o.err,
    ) != 0
    {
        rc = 1;
    }
    let token_name = {
        let text = fs::read_to_string(state.join("state.json")).unwrap_or_default();
        serde_json::from_str::<serde_json::Value>(&text)
            .ok()
            .and_then(|v| {
                v.get("token_name")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default()
    };
    if let Err(e) = enroll::atomic_write(&state, "installed", &format!("{token_name}\n")) {
        o.log_err_raw(&format!("enroll: {e}"));
        rc = 1;
    }
    let prune_args: Vec<String> = vec![
        "prune".into(),
        "--state-dir".into(),
        state.display().to_string(),
        "--forge-url".into(),
        paths.api.clone(),
        "--forge-hosts".into(),
        hosts,
        "--commit-name".into(),
        paths.commit_name.clone(),
        "--commit-email".into(),
        paths.commit_email.clone(),
    ];
    if enroll::run(
        &prune_args,
        http,
        get,
        Some(paths.credentials.clone()),
        o.out,
        o.err,
    ) != 0
    {
        rc = 1;
    }
    rc
}

/// `/hooks/lockrefresh`: `OWNER/REPO TAG`. One published release, handled in-process: the dependents of the
/// released crate get their `lock-refresh.yml` dispatched. The API base is the hooks' (`DOWNSYNC_FORGE_API`, or
/// `FORGEJO_URL` where that is set), falling back to `RELEASE_LOCK_REFRESH_API`; the catalog is `RP_CATALOG`,
/// else `<DOWNSYNC_HOOKS>/release-catalog.json`; the credentials are the hooks credentials directory.
/// A wrong number of arguments exits 2.
pub fn lockrefresh(
    http: &dyn Http,
    paths: &Paths,
    args: &[String],
    get: &dyn Fn(&str) -> Option<String>,
    o: &mut Out,
) -> i32 {
    if args.len() != 2 {
        o.log_err_raw(&format!(
            "lockrefresh: expected OWNER/REPO TAG, got {} argument(s)",
            args.len()
        ));
        return 2;
    }
    let api = get("FORGEJO_URL")
        .filter(|v| !v.is_empty())
        .or_else(|| get(required::DOWNSYNC_FORGE_API.name).filter(|v| !v.is_empty()))
        .or_else(|| get(required::RELEASE_LOCK_REFRESH_API.name).filter(|v| !v.is_empty()))
        .unwrap_or_default();
    let cfg = match LockRefreshConfig::from_lookup(
        get,
        api,
        paths.release_catalog.clone(),
        Some(paths.credentials.clone()),
    ) {
        Ok(cfg) => cfg,
        Err(e) => {
            o.log_err_raw(&e);
            return 1;
        }
    };
    i32::from(!lock_refresh::handle_one(http, &cfg, &args[0], &args[1], o))
}

/// The `lock-refresh` spool command: handle every request in `RELEASE_LOCK_REFRESH_SPOOL` once each. Its API
/// base is `RELEASE_LOCK_REFRESH_API`, its catalog is `RP_CATALOG`, its credentials are
/// `CREDENTIALS_DIRECTORY`; all three are required with no default.
pub fn lock_refresh_spool(
    http: &dyn Http,
    get: &dyn Fn(&str) -> Option<String>,
    o: &mut Out,
) -> i32 {
    let spool = match get(required::RELEASE_LOCK_REFRESH_SPOOL.name).filter(|v| !v.is_empty()) {
        Some(s) => PathBuf::from(s),
        None => {
            let r = &required::RELEASE_LOCK_REFRESH_SPOOL;
            o.log_err_raw(&format!("{}: {}", r.name, r.what));
            return 1;
        }
    };
    let catalog = match get(required::RP_CATALOG.name).filter(|v| !v.is_empty()) {
        Some(c) => PathBuf::from(c),
        None => {
            let r = &required::RP_CATALOG;
            o.log_err_raw(&format!("{}: {}", r.name, r.what));
            return 1;
        }
    };
    let credentials = get(required::CREDENTIALS_DIRECTORY.name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let api = get(required::RELEASE_LOCK_REFRESH_API.name)
        .filter(|v| !v.is_empty())
        .unwrap_or_default();
    let cfg = match LockRefreshConfig::from_lookup(get, api, catalog, credentials) {
        Ok(cfg) => cfg,
        Err(e) => {
            o.log_err_raw(&e);
            return 1;
        }
    };
    lock_refresh::run_spool(http, &cfg, &spool, o)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_handoff_ssh_sends_keepalives_and_the_target_stays_last() {
        let paths = Paths::from_lookup(&|_| None);
        let args = ssh_args(&paths, Path::new("/work/handoff-key"));
        let joined = args.join(" ");
        assert!(
            joined.contains(" -o ServerAliveInterval=30 -o ServerAliveCountMax=4 "),
            "{joined}"
        );
        assert_eq!(args.last(), Some(&paths.target));
    }
}
