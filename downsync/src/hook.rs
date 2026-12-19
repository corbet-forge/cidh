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
    /// `owner/repo` holding `configs/ci/downsync.json`, the live catalog.
    pub catalog_repo: String,
    /// The user and address of the release host.
    pub target: String,
}

impl Paths {
    pub fn from_env() -> Paths {
        let var = |name: &str, default: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| default.to_string())
        };
        Paths {
            hooks: var("DOWNSYNC_HOOKS", "/hooks").into(),
            credentials: var("DOWNSYNC_HOOKS_CREDENTIALS", "/hooks-credentials").into(),
            state: var("DOWNSYNC_STATE", "/state/downsync-enroll").into(),
            work: var("DOWNSYNC_WORK", "/work").into(),
            shm: var("DOWNSYNC_SHM", "/dev/shm").into(),
            api: var("DOWNSYNC_FORGE_API", ""),
            forge_hosts: crate::dispatch::Config::forge_hosts_from(
                &std::env::var("DOWNSYNC_FORGE_HOSTS").unwrap_or_default(),
            ),
            catalog_repo: var("DOWNSYNC_CATALOG_REPO", ""),
            target: var("DOWNSYNC_HANDOFF_TARGET", ""),
        }
    }

    pub fn require(&self, handoff: bool) -> Result<(), String> {
        if self.api.is_empty() {
            return Err(
                "DOWNSYNC_FORGE_API: names the Forgejo API base, for example https://forge.example/api/v1; there is no default"
                    .into(),
            );
        }
        if self.forge_hosts.is_empty() {
            return Err(
                "DOWNSYNC_FORGE_HOSTS: names the primary forge's URL prefixes, comma separated, for example https://git.example/,https://forge.example/; there is no default"
                    .into(),
            );
        }
        if self.catalog_repo.is_empty() {
            return Err(
                "DOWNSYNC_CATALOG_REPO: names the repository (owner/repo) of the live catalog; there is no default"
                    .into(),
            );
        }
        if handoff && self.target.is_empty() {
            return Err(
                "DOWNSYNC_HANDOFF_TARGET: names the release host as user@address; there is no default"
                    .into(),
            );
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
struct PrivateDir(PathBuf);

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

/// `/hooks/downsync`: `REPOSITORY COMMIT ci.yml main success`, or `REPOSITORY TAG`, into the dispatch.
pub fn downsync(t: &Transports, paths: &Paths, args: &[String], o: &mut Out) -> i32 {
    if let Err(e) = paths.require(false) {
        o.log_err_raw(&e);
        return 1;
    }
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
                return 1;
            }
        };
        remove_on_signals(&dir.0);
        for (from, name) in [
            (paths.credentials.join("FORGEJO_TOKEN"), "FORGEJO_TOKEN"),
            (paths.state.join("dispatch_token"), "dispatch_token"),
        ] {
            if let Err(e) = fs::copy(&from, dir.0.join(name)) {
                o.log_err_raw(&format!("cp: {}: {e}", from.display()));
                return 1;
            }
        }
        credentials = dir.0.clone();
        private = Some(dir);
    }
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
        paths.target.clone(),
    ]
}
