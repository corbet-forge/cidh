//! Enrollment of the one dispatch token: the declaring repositories (each carries a `ccvl-downstream.json` on its
//! default branch) are derived from the forge, a token limited to exactly them is made and proved, the set is stored
//! (a SOPS file by hand, plain unit state unattended) and the catalog is landed — a local file, or one commit on a
//! queue ref of the catalog repository, never a push to main. `enroll` is `check`, `apply` or `prune` here.
//!
//! Credentials come from `FORGEJO_USER`, `FORGEJO_PASSWORD` and `FORGEJO_TOKEN`, else one file per name in the
//! credentials directory, and for the token also `<CI_CREDENTIALS_DIR>/forgejo-token`. They are headers only: never
//! arguments, never log lines, never error texts. There is no compiled-in forge address, host list or commit
//! identity: `FORGEJO_URL` (or `DOWNSYNC_FORGE_API`), `DOWNSYNC_FORGE_HOSTS`, `DOWNSYNC_COMMIT_NAME` and
//! `DOWNSYNC_COMMIT_EMAIL` are read from the environment (or their flags) and a missing one refuses to start.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cidf::http::{Http, Method, Request};
use serde_json::{Value, json};

use crate::names;
use crate::required;

/// The declaration every downstream carries on its default branch.
pub const DECLARATION: &str = "ccvl-downstream.json";
/// The prefix of the token this program makes (`downsync-dispatch-<unix time>`).
pub const TOKEN_PREFIX: &str = "downsync-dispatch";
/// The scope of that token, and no other.
pub const SCOPES: [&str; 1] = ["write:repository"];
/// The `User-Agent` of every call (the transport is built with it in `main`).
pub const USER_AGENT: &str = "downsync-enroll/1";
/// `check` exits with this when the declared set and a stored set differ.
pub const DRIFT_EXIT: i32 = 3;
/// The catalog's path in the catalog repository.
pub const CATALOG_PATH: &str = "configs/ci/downsync.json";
/// The ref the catalog change is committed on (never main).
pub const QUEUE_REF: &str = "queue/downsync/enroll";

const USAGE: &str =
    "usage: cidh-downsync enroll check|apply|prune [OPTIONS] | enroll hook OWNER/REPO [AFTER]";

/// The API base of a forge address: one already ending in `/api/v1` stays, any other gets it appended.
pub fn api_base(forge_url: &str) -> String {
    let url = forge_url.trim_end_matches('/');
    if url.ends_with("/api/v1") {
        url.to_string()
    } else {
        format!("{url}/api/v1")
    }
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// `YYYY-MM-DDTHH:MM:SS+0000` of a unix time (UTC; `status.json`'s `lastCheckedAt`).
fn format_ts(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    // Civil date from days (Howard Hinnant's algorithm), epoch 1970-01-01.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}+0000",
        tod / 3600,
        tod / 60 % 60,
        tod % 60
    )
}

fn random_hex_secret() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("no randomness: {e}"))?;
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    Ok(out)
}

/// One API exchange over `cidf::http::Http`, in the old script's error shape:
/// `<METHOD> <path without query> answered HTTP <status>`. Credentials are a header and never reach the text.
fn forge_raw(
    http: &dyn Http,
    api: &str,
    auth: Option<&str>,
    method: Method,
    path: &str,
    body: Option<&Value>,
    ok: &[u16],
) -> Result<(u16, Vec<u8>), String> {
    let mut req = Request::new(method, format!("{api}{path}"))
        .header("User-Agent", USER_AGENT)
        .header("Accept", "application/json");
    if let Some(auth) = auth {
        req = req.header("Authorization", auth);
    }
    if let Some(body) = body {
        req = req.bytes("application/json", body.to_string().into_bytes());
    }
    let bare = path.split('?').next().unwrap_or(path);
    match http.send(&req) {
        Ok(resp) => {
            if ok.contains(&resp.status) {
                Ok((resp.status, resp.body))
            } else {
                Err(format!(
                    "{} {bare} answered HTTP {}",
                    method.as_str(),
                    resp.status
                ))
            }
        }
        Err(e) => Err(format!("{} {bare} failed: {e}", method.as_str())),
    }
}

fn forge_call(
    http: &dyn Http,
    api: &str,
    auth: Option<&str>,
    method: Method,
    path: &str,
    body: Option<&Value>,
    ok: &[u16],
) -> Result<(u16, Value), String> {
    let (status, content) = forge_raw(http, api, auth, method, path, body, ok)?;
    let value = if content.iter().all(u8::is_ascii_whitespace) {
        Value::Null
    } else {
        serde_json::from_slice(&content)
            .map_err(|e| format!("{} {} answered without JSON: {e}", method.as_str(), path))?
    };
    Ok((status, value))
}

fn str_array(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Write `text` as `<dir>/<name>` through `<name>.new` (0600), then rename over the target.
pub fn atomic_write(dir: &Path, name: &str, text: &str) -> Result<(), String> {
    let tmp = dir.join(format!("{name}.new"));
    let target = dir.join(name);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| format!("cannot write {}: {e}", tmp.display()))?;
    file.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("cannot chmod {}: {e}", tmp.display()))?;
    file.write_all(text.as_bytes())
        .and_then(|()| file.flush())
        .map_err(|e| format!("cannot write {}: {e}", tmp.display()))?;
    drop(file);
    fs::rename(&tmp, &target).map_err(|e| format!("cannot rename {}: {e}", target.display()))
}

fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("cannot chmod {}: {e}", dir.display()))
}

/// Where the token and its set live. `read` yields the stored object (`dispatch_token`, `repositories`,
/// `token_name`, and for the SOPS store also `webhook_secret`) or `None` when nothing is stored yet.
pub trait Store {
    fn read(&self) -> Result<Option<Value>, String>;
    fn write(&self, data: &Value) -> Result<(), String>;
    /// The name of the token the unit last copied into the running receiver (`installed`), or empty.
    fn installed(&self) -> String {
        String::new()
    }
    /// The SOPS file also holds the HMAC secret; plain unit state does not.
    fn manages_secret(&self) -> bool {
        false
    }
    /// Plain unit state: older tokens are removed by `prune`, not by `apply`.
    fn unattended(&self) -> bool {
        false
    }
    /// The unit's verdict file (`status.json`); only the plain store writes one.
    fn status(&self, _fields: &Value) -> Result<(), String> {
        Ok(())
    }
}

/// The token as plain state of the unit: `dispatch_token` and `state.json` (0600 in a 0700 directory),
/// `installed` (written by the unit's root step) and `status.json`.
pub struct FileStore {
    pub dir: PathBuf,
}

impl FileStore {
    pub fn new(dir: impl Into<PathBuf>) -> FileStore {
        FileStore { dir: dir.into() }
    }
}

impl Store for FileStore {
    fn read(&self) -> Result<Option<Value>, String> {
        let (token, state) = (self.dir.join("dispatch_token"), self.dir.join("state.json"));
        if !token.is_file() || !state.is_file() {
            return Ok(None);
        }
        let text = fs::read_to_string(&state).map_err(|e| e.to_string())?;
        let mut value: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => return Ok(None),
        };
        let token = fs::read_to_string(&token)
            .map(|t| t.trim().to_string())
            .unwrap_or_default();
        if let Value::Object(map) = &mut value {
            map.insert("dispatch_token".into(), Value::String(token));
        }
        Ok(Some(value))
    }

    fn write(&self, data: &Value) -> Result<(), String> {
        ensure_private_dir(&self.dir)?;
        let state = json!({
            "token_name": data.get("token_name").cloned().unwrap_or_default(),
            "repositories": data.get("repositories").cloned().unwrap_or_else(|| json!([])),
        });
        atomic_write(&self.dir, "state.json", &state.to_string())?;
        let token = data
            .get("dispatch_token")
            .and_then(Value::as_str)
            .unwrap_or_default();
        atomic_write(&self.dir, "dispatch_token", token)
    }

    fn installed(&self) -> String {
        let marker = self.dir.join("installed");
        if marker.is_file() {
            fs::read_to_string(&marker)
                .map(|t| t.trim().to_string())
                .unwrap_or_default()
        } else {
            String::new()
        }
    }

    fn unattended(&self) -> bool {
        true
    }

    fn status(&self, fields: &Value) -> Result<(), String> {
        ensure_private_dir(&self.dir)?;
        // Sorted keys plus a trailing newline, as the other reconcilers write it.
        let sorted: BTreeMap<&String, &Value> = match fields {
            Value::Object(map) => map.iter().collect(),
            _ => BTreeMap::new(),
        };
        let mut text = String::from("{");
        for (i, (k, v)) in sorted.iter().enumerate() {
            if i > 0 {
                text.push_str(", ");
            }
            text.push_str(&format!(
                "{}: {}",
                serde_json::Value::String((*k).clone()),
                serde_json::to_string(v).unwrap_or_default()
            ));
        }
        text.push_str("}\n");
        atomic_write(&self.dir, "status.json", &text)
    }
}

/// A private temp directory under `tmp`, removed (with anything in it) when the guard drops.
struct TempDir(PathBuf);

impl TempDir {
    fn create(base: &Path) -> Result<TempDir, String> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for n in 0..100u32 {
            let dir = base.join(format!(
                "downsync-enroll-{}-{nanos:x}{n}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Ok(TempDir(dir)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(format!("cannot create {}: {e}", dir.display())),
            }
        }
        Err("no free name for the private directory".into())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn shred_or_remove(path: &Path) {
    if path.exists() {
        let _ = Command::new("shred").arg("-u").arg(path).status();
    }
    if path.exists() {
        let _ = fs::remove_file(path);
    }
}

/// The brain's secret file, through the `sops` binary: the plaintext exists only in a private directory of
/// the tmpfs while sops runs, and no plaintext is left behind.
pub struct SopsStore {
    pub path: PathBuf,
    pub config: PathBuf,
    pub binary: String,
    pub tmp: PathBuf,
}

impl SopsStore {
    pub fn new(
        path: impl Into<PathBuf>,
        config: impl Into<PathBuf>,
        binary: impl Into<String>,
        tmp: impl Into<PathBuf>,
    ) -> SopsStore {
        SopsStore {
            path: path.into(),
            config: config.into(),
            binary: binary.into(),
            tmp: tmp.into(),
        }
    }

    fn file_name(&self) -> String {
        self.path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    }
}

impl Store for SopsStore {
    fn read(&self) -> Result<Option<Value>, String> {
        if !self.path.exists() {
            return Ok(None);
        }
        let out = Command::new(&self.binary)
            .args(["--decrypt", "--output-type", "json"])
            .arg(&self.path)
            .output()
            .map_err(|e| format!("cannot decrypt {}: {e}", self.file_name()))?;
        if !out.status.success() {
            return Err(format!("cannot decrypt {}", self.file_name()));
        }
        serde_json::from_slice(&out.stdout)
            .map(Some)
            .map_err(|e| format!("cannot decrypt {}: {e}", self.file_name()))
    }

    fn write(&self, data: &Value) -> Result<(), String> {
        let dir = TempDir::create(&self.tmp)?;
        let plain = dir.0.join("plain.json");
        let sealed = self
            .path
            .with_file_name(format!("{}.new", self.file_name()));
        let result = (|| -> Result<(), String> {
            {
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&plain)
                    .map_err(|e| format!("cannot write the plaintext: {e}"))?;
                file.write_all(data.to_string().as_bytes())
                    .map_err(|e| format!("cannot write the plaintext: {e}"))?;
            }
            let target = fs::File::create(&sealed)
                .map_err(|e| format!("cannot write {}: {e}", sealed.display()))?;
            let made = Command::new(&self.binary)
                .arg("--config")
                .arg(&self.config)
                .args(["--encrypt", "--input-type", "json", "--output-type", "yaml"])
                .arg("--filename-override")
                .arg(&self.path)
                .arg(&plain)
                .stdout(Stdio::from(target))
                .status()
                .map_err(|e| format!("cannot run sops: {e}"))?;
            if !made.success() {
                return Err(
                    "sops could not encrypt the secret file (is there a creation rule for it in .sops.yaml?)"
                        .into(),
                );
            }
            fs::set_permissions(&sealed, fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("cannot chmod {}: {e}", sealed.display()))?;
            fs::rename(&sealed, &self.path)
                .map_err(|e| format!("cannot rename {}: {e}", self.path.display()))
        })();
        shred_or_remove(&plain);
        shred_or_remove(&sealed);
        result
    }

    fn manages_secret(&self) -> bool {
        true
    }
}

/// The catalog: the set of declaring repositories, read and landed.
pub trait Catalog {
    fn members(&self) -> Result<Vec<String>, String>;
    /// Land `members` and name how (`written`, `queued`, `updated`, `unchanged`, `withdrawn`).
    fn land(&self, members: &[String], reason: &str) -> Result<String, String>;
}

/// `configs/ci/downsync.json` as a local file (the hand run in a checkout).
pub struct FileCatalog {
    pub path: PathBuf,
}

impl FileCatalog {
    pub fn new(path: impl Into<PathBuf>) -> FileCatalog {
        FileCatalog { path: path.into() }
    }
}

impl Catalog for FileCatalog {
    fn members(&self) -> Result<Vec<String>, String> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }
        let text = fs::read_to_string(&self.path)
            .map_err(|e| format!("cannot read {}: {e}", self.path.display()))?;
        let value: Value = serde_json::from_str(&text)
            .map_err(|e| format!("cannot read {}: {e}", self.path.display()))?;
        Ok(value
            .get("downstreams")
            .map(|d| {
                d.as_array()
                    .map(|a| a.iter().map(plain).collect())
                    .unwrap_or_default()
            })
            .unwrap_or_default())
    }

    fn land(&self, members: &[String], _reason: &str) -> Result<String, String> {
        fs::write(&self.path, render_catalog(members))
            .map_err(|e| format!("cannot write {}: {e}", self.path.display()))?;
        Ok("written".into())
    }
}

/// The catalog rendered as the file on main: schema 1, downstreams sorted, two-space indent, trailing newline.
pub fn renders_catalog(members: &[String]) -> String {
    render_catalog(members)
}

/// Upstream clone URL as `owner/repo` of the primary forge, lower case (see `names::normalise`).
pub fn names_normalise(url: &str, hosts: &[String]) -> String {
    names::normalise(url, hosts)
}

/// The catalog rendered as the file on main: schema 1, downstreams sorted, two-space indent, trailing newline.
pub fn render_catalog(members: &[String]) -> String {
    let mut sorted: Vec<&String> = members.iter().collect();
    sorted.sort();
    let value = json!({"schema": 1, "downstreams": sorted});
    let mut text = serde_json::to_string_pretty(&value).unwrap_or_default();
    text.push('\n');
    text
}

/// The catalog of the catalog repository, read from its main and changed only through one queue ref: the ref
/// always holds the whole wanted set, so two events before the queue lands the first do not conflict.
pub struct InfraCatalog {
    pub http: Arc<dyn Http>,
    pub api: String,
    read_auth: String,
    pub repo: String,
    pub path: String,
    pub queue_ref: String,
    pub commit_name: String,
    pub commit_email: String,
}

impl InfraCatalog {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        http: Arc<dyn Http>,
        api: String,
        read_token: &str,
        repo: String,
        queue_ref: String,
        commit_name: String,
        commit_email: String,
    ) -> InfraCatalog {
        InfraCatalog {
            http,
            api,
            read_auth: format!("token {read_token}"),
            repo,
            path: CATALOG_PATH.into(),
            queue_ref,
            commit_name,
            commit_email,
        }
    }

    fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        ok: &[u16],
    ) -> Result<(u16, Value), String> {
        forge_call(
            &*self.http,
            &self.api,
            Some(&self.read_auth),
            method,
            path,
            body,
            ok,
        )
    }

    /// (text, blob sha) of the catalog file at a ref.
    fn file(&self, git_ref: &str) -> Result<(String, String), String> {
        let (_, found) = self.call(
            Method::Get,
            &format!(
                "/repos/{}/contents/{}?ref={}",
                self.repo,
                self.path,
                cidf::url::encode_path(git_ref)
            ),
            None,
            &[200],
        )?;
        let coded = found
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(|| "the catalog file has no content".to_string())?;
        let bytes = cidf::url::base64_decode(coded)
            .ok_or_else(|| "the catalog file is not base64".to_string())?;
        let text = String::from_utf8(bytes).map_err(|e| format!("the catalog is not text: {e}"))?;
        let sha = found
            .get("sha")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        Ok((text, sha))
    }

    fn pending(&self) -> Result<bool, String> {
        let (status, _) = self.call(
            Method::Get,
            &format!(
                "/repos/{}/branches/{}",
                self.repo,
                cidf::url::encode_path(&self.queue_ref)
            ),
            None,
            &[200, 404],
        )?;
        Ok(status == 200)
    }
}

impl Catalog for InfraCatalog {
    fn members(&self) -> Result<Vec<String>, String> {
        let (text, _) = self.file("main")?;
        let value: Value = serde_json::from_str(&text).map_err(|e| format!("the catalog: {e}"))?;
        Ok(value
            .get("downstreams")
            .map(|d| {
                d.as_array()
                    .map(|a| a.iter().map(plain).collect())
                    .unwrap_or_default()
            })
            .unwrap_or_default())
    }

    fn land(&self, members: &[String], reason: &str) -> Result<String, String> {
        let wanted = render_catalog(members);
        let (on_main, _) = self.file("main")?;
        let pending = self.pending()?;
        if wanted == on_main {
            if pending {
                self.call(
                    Method::Delete,
                    &format!(
                        "/repos/{}/branches/{}",
                        self.repo,
                        cidf::url::encode_path(&self.queue_ref)
                    ),
                    None,
                    &[204, 404],
                )?;
                return Ok("withdrawn".into());
            }
            return Ok("unchanged".into());
        }
        let blob = if pending {
            let (text, blob) = self.file(&self.queue_ref)?;
            if text == wanted {
                return Ok("queued".into());
            }
            blob
        } else {
            let body = json!({"new_branch_name": self.queue_ref, "old_ref": "main"});
            self.call(
                Method::Post,
                &format!("/repos/{}/branches", self.repo),
                Some(&body),
                &[201],
            )?;
            self.file(&self.queue_ref)?.1
        };
        let why = if reason.is_empty() {
            "a declaration changed"
        } else {
            reason
        };
        let message = format!(
            "downsync: the catalog follows the declarations ({why})\n\n\
             configs/ci/downsync.json lists the repositories that declare an upstream in \
             ccvl-downstream.json; the downstream dispatch reads it from main at every run. This commit \
             was made after a push event, together with a new dispatch token limited to exactly this set. \
             No host unit depends on the catalog, so the commit carries no gate trailer.\n"
        );
        let identity = json!({"name": self.commit_name, "email": self.commit_email});
        let body = json!({
            "branch": self.queue_ref,
            "sha": blob,
            "message": message,
            "content": cidf::url::base64(wanted.as_bytes()),
            "author": identity,
            "committer": identity,
        });
        self.call(
            Method::Put,
            &format!("/repos/{}/contents/{}", self.repo, self.path),
            Some(&body),
            &[200, 201],
        )?;
        Ok(if pending { "updated" } else { "queued" }.into())
    }
}

/// The credentials, resolved from the environment (or one file per name in the credentials directory).
pub fn resolve_credentials(
    get: &dyn Fn(&str) -> Option<String>,
    credentials_dir: Option<&Path>,
) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = HashMap::new();
    let directory: Option<PathBuf> = match credentials_dir {
        Some(d) => Some(d.to_path_buf()),
        None => get("CREDENTIALS_DIRECTORY")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from),
    };
    for name in ["FORGEJO_USER", "FORGEJO_PASSWORD", "FORGEJO_TOKEN"] {
        let mut value = get(name).unwrap_or_default();
        if value.is_empty()
            && let Some(dir) = &directory
            && let Ok(text) = fs::read_to_string(dir.join(name))
        {
            value = text.trim_end_matches('\n').to_string();
        }
        if !value.is_empty() {
            env.insert(name.into(), value);
        }
    }
    // In CI the read token is a file of the job's credentials directory.
    if !env.contains_key("FORGEJO_TOKEN") {
        let dir = get("CI_CREDENTIALS_DIR").unwrap_or_else(|| "/nonexistent".into());
        if let Ok(text) = fs::read_to_string(Path::new(&dir).join("forgejo-token")) {
            let value = text.trim().to_string();
            if !value.is_empty() {
                env.insert("FORGEJO_TOKEN".into(), value);
            }
        }
    }
    env
}

fn print_line(out: &mut dyn Write, value: &Value) {
    let _ = writeln!(out, "{value}");
}

/// One enrollment: discovery over the read client, token making over the basic client, proof over a client
/// carrying only the candidate token.
pub struct Enroller {
    http: Arc<dyn Http>,
    api: String,
    user: String,
    read_auth: String,
    basic_auth: String,
    store: Box<dyn Store>,
    catalog: Box<dyn Catalog>,
    forge_hosts: Vec<String>,
    pause: Duration,
    now: Box<dyn Fn() -> i64 + Send + Sync>,
    repos: Vec<Value>,
}

impl Enroller {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        http: Arc<dyn Http>,
        api: String,
        user: String,
        password: &str,
        read_token: &str,
        store: Box<dyn Store>,
        catalog: Box<dyn Catalog>,
        forge_hosts: Vec<String>,
        pause: Duration,
        now: Box<dyn Fn() -> i64 + Send + Sync>,
    ) -> Enroller {
        let basic = cidf::url::base64(format!("{user}:{password}").as_bytes());
        Enroller {
            http,
            api,
            user,
            read_auth: format!("token {read_token}"),
            basic_auth: format!("Basic {basic}"),
            store,
            catalog,
            forge_hosts,
            pause,
            now,
            repos: Vec::new(),
        }
    }

    /// The transport this enroller was built with (tests keep their own handle to the same world).
    pub fn with_world(self, _world: Arc<dyn Http>) -> Enroller {
        self
    }

    fn read(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), String> {
        forge_call(
            &*self.http,
            &self.api,
            Some(&self.read_auth),
            method,
            path,
            body,
            &[200],
        )
    }

    fn read_ok(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        ok: &[u16],
    ) -> Result<(u16, Value), String> {
        forge_call(
            &*self.http,
            &self.api,
            Some(&self.read_auth),
            method,
            path,
            body,
            ok,
        )
    }

    fn basic(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), String> {
        forge_call(
            &*self.http,
            &self.api,
            Some(&self.basic_auth),
            method,
            path,
            body,
            &[200],
        )
    }

    fn basic_ok(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        ok: &[u16],
    ) -> Result<(u16, Value), String> {
        forge_call(
            &*self.http,
            &self.api,
            Some(&self.basic_auth),
            method,
            path,
            body,
            ok,
        )
    }

    // -- discovery --------------------------------------------------------------------------------------------

    pub fn search(&mut self) -> Result<Vec<Value>, String> {
        let mut page = 1u32;
        let mut repos: Vec<Value> = Vec::new();
        loop {
            let (_, found) = self.read(
                Method::Get,
                &format!("/repos/search?limit=50&page={page}"),
                None,
            )?;
            let data = found
                .get("data")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let count = data.len();
            repos.extend(data);
            if count < 50 {
                self.repos = repos.clone();
                return Ok(repos);
            }
            page += 1;
        }
    }

    /// (upstream repository, problem) of one repository record, from its default branch's declaration. An
    /// empty, archived or mirror repository declares nothing; an unparseable declaration is a problem.
    pub fn declaration_of(&self, repo: &Value) -> Result<(Option<String>, Option<Value>), String> {
        let flag = |name: &str| repo.get(name) == Some(&Value::Bool(true));
        if flag("empty") || flag("archived") || flag("mirror") {
            return Ok((None, None));
        }
        let full = repo
            .get("full_name")
            .and_then(Value::as_str)
            .ok_or_else(|| "a repository without a full name".to_string())?
            .to_string();
        let branch = repo
            .get("default_branch")
            .and_then(Value::as_str)
            .filter(|b| !b.is_empty())
            .unwrap_or("main");
        let (status, content) = forge_raw(
            &*self.http,
            &self.api,
            Some(&self.read_auth),
            Method::Get,
            &format!(
                "/repos/{full}/raw/{DECLARATION}?ref={}",
                cidf::url::encode(branch)
            ),
            None,
            &[200, 404],
        )?;
        if status == 404 {
            return Ok((None, None));
        }
        let url = serde_json::from_slice::<Value>(&content)
            .ok()
            .and_then(|v| {
                v.get("upstream")
                    .and_then(|u| u.get("url"))
                    .and_then(Value::as_str)
                    .filter(|u| !u.is_empty())
                    .map(str::to_string)
            });
        match url {
            Some(url) => Ok((Some(names::normalise(&url, &self.forge_hosts)), None)),
            None => Ok((None, Some(problem(&full)))),
        }
    }

    /// `{repository: upstream}` of every repository whose default branch carries a valid declaration, and the
    /// problems found along the way.
    #[allow(clippy::type_complexity)]
    pub fn discover(&mut self) -> Result<(Vec<(String, String)>, Vec<Value>), String> {
        let mut declared: Vec<(String, String)> = Vec::new();
        let mut problems = Vec::new();
        for repo in self.search()? {
            let (upstream, problem) = self.declaration_of(&repo)?;
            if !self.pause.is_zero() {
                std::thread::sleep(self.pause);
            }
            let full = repo
                .get("full_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if let Some(problem) = problem {
                problems.push(problem);
            } else if let Some(upstream) = upstream {
                declared.push((full, upstream));
            }
        }
        Ok((declared, problems))
    }

    // -- the token ----------------------------------------------------------------------------------------------

    pub fn tokens(&self) -> Result<BTreeMap<String, Value>, String> {
        let mut found = BTreeMap::new();
        let mut page = 1u32;
        loop {
            let (_, tokens) = self.basic(
                Method::Get,
                &format!("/users/{}/tokens?limit=50&page={page}", self.user),
                None,
            )?;
            let list = tokens.as_array().cloned().unwrap_or_default();
            let count = list.len();
            for token in list {
                if let Some(name) = token.get("name").and_then(Value::as_str) {
                    found.insert(name.to_string(), token);
                }
            }
            if count < 50 {
                return Ok(found);
            }
            page += 1;
        }
    }

    pub fn ours(&self) -> Result<BTreeMap<String, Value>, String> {
        Ok(self
            .tokens()?
            .into_iter()
            .filter(|(name, _)| {
                name == TOKEN_PREFIX || name.starts_with(&format!("{TOKEN_PREFIX}-"))
            })
            .collect())
    }

    pub fn drop(&self, name: &str) -> Result<(), String> {
        self.basic_ok(
            Method::Delete,
            &format!("/users/{}/tokens/{}", self.user, cidf::url::encode(name)),
            None,
            &[204, 404],
        )?;
        Ok(())
    }

    /// Why `token` does not prove the limit, or `None` when it reads every member and no outside repository.
    pub fn proves(&self, token: &str, members: &[String], outside: &[String]) -> Option<String> {
        let auth = format!("token {token}");
        for full in members {
            match forge_raw(
                &*self.http,
                &self.api,
                Some(&auth),
                Method::Get,
                &format!("/repos/{full}"),
                None,
                &[200, 401, 403, 404],
            ) {
                Ok((200, _)) => {}
                Ok((status, _)) => {
                    return Some(format!("the token does not reach {full} (HTTP {status})"));
                }
                Err(e) => return Some(e),
            }
        }
        for full in outside {
            match forge_raw(
                &*self.http,
                &self.api,
                Some(&auth),
                Method::Get,
                &format!("/repos/{full}"),
                None,
                &[200, 401, 403, 404],
            ) {
                Ok((200, _)) => {
                    return Some(format!(
                        "the token reaches {full}, which is outside the set"
                    ));
                }
                Ok(_) => {}
                Err(e) => return Some(e),
            }
        }
        None
    }

    /// Make the limited token for `members`, read its limits back, and delete it again when they are not
    /// exactly the scope and the set. Returns (name, value).
    pub fn mint(&self, members: &[String]) -> Result<(String, String), String> {
        let name = format!("{}-{}", TOKEN_PREFIX, (self.now)());
        let repositories: Vec<Value> = members
            .iter()
            .map(|full| {
                let (owner, repo) = full.split_once('/').unwrap_or((full.as_str(), ""));
                json!({"owner": owner, "name": repo})
            })
            .collect();
        let body = json!({"name": name, "scopes": SCOPES, "repositories": repositories});
        let (_, made) = self.basic_ok(
            Method::Post,
            &format!("/users/{}/tokens", self.user),
            Some(&body),
            &[201],
        )?;
        let value = made
            .get("sha1")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let verify = (|| -> Result<(), String> {
            let listed = self.tokens()?;
            let record = listed.get(&name).cloned().unwrap_or(Value::Null);
            let scopes = record.get("scopes").map_or_else(Vec::new, str_array);
            let mut reaches: Vec<String> = record
                .get("repositories")
                .map(|rs| {
                    rs.as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|r| r.get("full_name").and_then(Value::as_str))
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            reaches.sort();
            let mut wanted: Vec<String> = members.to_vec();
            wanted.sort();
            if scopes != SCOPES.to_vec() || reaches != wanted {
                return Err("the token that was made is not limited to the declared repositories with the scope write:repository".into());
            }
            Ok(())
        })();
        if let Err(e) = verify {
            let _ = self.drop(&name);
            return Err(e);
        }
        Ok((name, value))
    }

    // -- the modes ------------------------------------------------------------------------------------------------

    pub fn catalog_set(&self) -> Result<Vec<String>, String> {
        self.catalog.members()
    }

    pub fn write_catalog(&self, members: &[String], reason: &str) -> Result<String, String> {
        self.catalog.land(members, reason)
    }

    /// GET only: the declaring repositories against the catalog (and the secret store when `with_secret`).
    /// Prints one JSON line per difference and a summary; returns the differences.
    pub fn check(&mut self, with_secret: bool, out: &mut dyn Write) -> Result<Vec<Value>, String> {
        let (declared, problems) = self.discover()?;
        let mut members: Vec<String> = declared.iter().map(|(full, _)| full.clone()).collect();
        members.sort();
        let mut differences: Vec<Value> = problems;
        let mut sources: Vec<(&str, Option<Vec<String>>)> =
            vec![("catalog", Some(self.catalog_set()?))];
        if with_secret {
            let state = self.store.read()?;
            sources.push((
                "secret",
                state.map(|s| s.get("repositories").map(str_array).unwrap_or_default()),
            ));
        }
        for (source, listed) in sources {
            let Some(listed) = listed else {
                differences.push(json!({"source": source, "problem": "does not exist"}));
                continue;
            };
            let listed_set: BTreeSet<&String> = listed.iter().collect();
            let member_set: BTreeSet<&String> = members.iter().collect();
            for full in member_set.difference(&listed_set) {
                differences.push(json!({
                    "repository": full,
                    "problem": format!("declares an upstream but is not in the {source}"),
                }));
            }
            for full in listed_set.difference(&member_set) {
                differences.push(json!({
                    "repository": full,
                    "problem": format!("is in the {source} but declares no upstream"),
                }));
            }
        }
        for line in &differences {
            print_line(out, &json!({"drift": line}));
        }
        print_line(
            out,
            &json!({"declaring": members, "differences": differences.len()}),
        );
        Ok(differences)
    }

    /// The full reconciliation: the declarations of the whole forge are the wanted set.
    pub fn apply(&mut self, out: &mut dyn Write) -> Result<Value, String> {
        let (declared, problems) = self.discover()?;
        for problem in &problems {
            print_line(out, &json!({"drift": problem}));
        }
        let declared_names: BTreeSet<&str> =
            declared.iter().map(|(full, _)| full.as_str()).collect();
        let outside: Vec<String> = self
            .repos
            .iter()
            .filter(|r| r.get("private") == Some(&Value::Bool(true)))
            .filter_map(|r| r.get("full_name").and_then(Value::as_str))
            .filter(|full| !declared_names.contains(full))
            .take(3)
            .map(str::to_string)
            .collect();
        let mut members: Vec<String> = declared.into_iter().map(|(full, _)| full).collect();
        members.sort();
        self.reconcile(&members, &outside, "", out)
    }

    /// A few private repositories outside the set, from the first page of the search (one call).
    pub fn sample_outside(&self, members: &[String]) -> Result<Vec<String>, String> {
        let (_, found) = self.read(Method::Get, "/repos/search?limit=50&page=1", None)?;
        let member_set: BTreeSet<&str> = members.iter().map(String::as_str).collect();
        Ok(found
            .get("data")
            .and_then(Value::as_array)
            .map(|data| {
                data.iter()
                    .filter(|r| r.get("private") == Some(&Value::Bool(true)))
                    .filter_map(|r| r.get("full_name").and_then(Value::as_str))
                    .filter(|full| !member_set.contains(full))
                    .take(3)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Does this one repository declare an upstream now? (upstream or None, problem or None).
    pub fn declares(&self, full: &str) -> Result<(Option<String>, Option<Value>), String> {
        let (status, repo) =
            self.read_ok(Method::Get, &format!("/repos/{full}"), None, &[200, 404])?;
        if status == 404 || repo.is_null() {
            return Ok((None, None));
        }
        self.declaration_of(&repo)
    }

    /// One event: this repository's declaration changed. The wanted set is the last one (the state; else the
    /// catalog on main) with the repository added or removed; a declaration that changes while this runs is
    /// read once more. A forged name is refused before any call.
    pub fn apply_only(&mut self, full: &str, out: &mut dyn Write) -> Result<Value, String> {
        if !names::owner_repo(full) || full.split('/').any(|part| part == "." || part == "..") {
            return Err("the repository name has an unexpected shape".into());
        }
        let mut result = json!({});
        for _ in 0..2 {
            let (upstream, problem) = self.declares(full)?;
            if let Some(problem) = &problem {
                print_line(out, &json!({"drift": problem}));
            }
            let state = self.store.read()?;
            let current: BTreeSet<String> = match state
                .as_ref()
                .and_then(|s| s.get("repositories"))
                .filter(|r| !r.is_null())
            {
                Some(repos) => str_array(repos).into_iter().collect(),
                None => self.catalog_set()?.into_iter().collect(),
            };
            let mut wanted: BTreeSet<String> = current;
            if upstream.is_some() {
                wanted.insert(full.to_string());
            } else {
                wanted.remove(full);
            }
            let members: Vec<String> = wanted.into_iter().collect();
            let reason = format!(
                "{}{full}",
                if upstream.is_some() {
                    "enrol "
                } else {
                    "drop "
                }
            );
            result = self.reconcile(&members, &self.sample_outside(&members)?, &reason, out)?;
            let (again, _) = self.declares(full)?;
            if again.is_some() == upstream.is_some() {
                break;
            }
        }
        Ok(result)
    }

    /// Make the token, the store and the catalog say exactly `members`.
    pub fn reconcile(
        &self,
        members: &[String],
        outside: &[String],
        reason: &str,
        out: &mut dyn Write,
    ) -> Result<Value, String> {
        let state = self.store.read()?;
        let manages_secret = self.store.manages_secret();
        let generated = manages_secret
            && state
                .as_ref()
                .and_then(|s| s.get("webhook_secret"))
                .and_then(Value::as_str)
                .is_none_or(|s| s.is_empty());
        let secret: Option<String> = if generated {
            Some(random_hex_secret()?)
        } else {
            state
                .as_ref()
                .and_then(|s| s.get("webhook_secret"))
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        let existing = self.ours()?;
        if members.is_empty() {
            // An empty `repositories` list would not limit a token: with nothing to follow there is no token.
            let mut removed: Vec<String> = existing.keys().cloned().collect();
            removed.sort();
            for name in &removed {
                self.drop(name)?;
            }
            let landed = self.write_catalog(&[], reason)?;
            self.store.write(&json!({
                "webhook_secret": secret.clone().map(Value::String).unwrap_or(Value::Null),
                "dispatch_token": "",
                "repositories": [],
                "token_name": "",
            }))?;
            print_line(
                out,
                &json!({"declaring": [], "token": "none", "removed": removed, "catalog": landed}),
            );
            return Ok(json!({"declaring": [], "changed": true}));
        }
        let usable = state.as_ref().is_some_and(|s| {
            s.get("dispatch_token")
                .and_then(Value::as_str)
                .is_some_and(|t| !t.is_empty())
                && {
                    let mut have = s.get("repositories").map(str_array).unwrap_or_default();
                    have.sort();
                    have == members
                }
                && (self.store.unattended() || existing.len() == 1)
                && self
                    .proves(
                        s.get("dispatch_token")
                            .and_then(Value::as_str)
                            .unwrap_or_default(),
                        members,
                        outside,
                    )
                    .is_none()
        });
        if usable && !(manages_secret && generated) {
            let state = state.expect("usable implies a stored state");
            let landed = self.write_catalog(members, reason)?;
            let token_name = state
                .get("token_name")
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty())
                .map(str::to_string)
                .or_else(|| existing.keys().next().cloned())
                .unwrap_or_default();
            print_line(
                out,
                &json!({"declaring": members, "token": token_name, "state": "enrolled", "changed": false, "catalog": landed}),
            );
            return Ok(json!({"declaring": members, "changed": false}));
        }
        let (name, value) = self.mint(members)?;
        let stored = (|| -> Result<(), String> {
            if let Some(failure) = self.proves(&value, members, outside) {
                return Err(failure);
            }
            self.store.write(&json!({
                "webhook_secret": secret.clone().map(Value::String).unwrap_or(Value::Null),
                "dispatch_token": value,
                "repositories": members,
                "token_name": name,
            }))
        })();
        if let Err(e) = stored {
            let _ = self.drop(&name);
            return Err(e);
        }
        let landed = self.write_catalog(members, reason)?;
        let removed: Vec<String> = existing
            .keys()
            .filter(|old| *old != &name)
            .cloned()
            .collect();
        let unattended = self.store.unattended();
        if !unattended {
            for old in &removed {
                self.drop(old)?;
            }
        }
        let mut summary = json!({
            "declaring": members,
            "token": name,
            "scopes": SCOPES,
            "state": "enrolled",
            "changed": true,
            "catalog": landed,
        });
        if manages_secret {
            summary["webhook_secret"] = json!(if generated { "generated" } else { "kept" });
        }
        summary[if unattended { "to_prune" } else { "replaced" }] = json!(removed);
        print_line(out, &summary);
        Ok(json!({"declaring": members, "changed": true}))
    }

    /// Remove every dispatch token but the one the store names and the one the receiver was last given.
    pub fn prune(&self, out: &mut dyn Write) -> Result<(), String> {
        let state = self.store.read()?;
        let token_name = state
            .as_ref()
            .and_then(|s| s.get("token_name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if token_name.is_empty() {
            print_line(
                out,
                &json!({"prune": "skipped", "why": "no token in the store"}),
            );
            return Ok(());
        }
        let mut keep: BTreeSet<String> = BTreeSet::new();
        keep.insert(token_name.to_string());
        let installed = self.store.installed();
        if !installed.is_empty() {
            keep.insert(installed);
        }
        let removed: Vec<String> = self
            .ours()?
            .keys()
            .filter(|name| !keep.contains(*name))
            .cloned()
            .collect();
        for name in &removed {
            self.drop(name)?;
        }
        let kept: Vec<String> = keep.into_iter().collect();
        print_line(
            out,
            &json!({"prune": "done", "kept": kept, "removed": removed}),
        );
        Ok(())
    }
}

fn problem(full: &str) -> Value {
    json!({"repository": full, "problem": format!("{DECLARATION} has no upstream url")})
}

struct Options {
    catalog: Option<String>,
    secret_file: Option<String>,
    sops_config: Option<String>,
    with_secret: bool,
    only: Option<String>,
    infra_repo: Option<String>,
    queue_ref: String,
    state_dir: Option<String>,
    forge_url: Option<String>,
    forge_hosts: Option<String>,
    commit_name: Option<String>,
    commit_email: Option<String>,
}

fn parse_options(args: &[String]) -> Result<Options, String> {
    let mut o = Options {
        catalog: None,
        secret_file: None,
        sops_config: None,
        with_secret: false,
        only: None,
        infra_repo: None,
        queue_ref: QUEUE_REF.into(),
        state_dir: None,
        forge_url: None,
        forge_hosts: None,
        commit_name: None,
        commit_email: None,
    };
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let value = |i: &mut usize| -> Result<String, String> {
            if let Some(v) = &inline {
                return Ok(v.clone());
            }
            *i += 1;
            args.get(*i).cloned().ok_or_else(|| USAGE.to_string())
        };
        match flag.as_str() {
            "--catalog" => o.catalog = Some(value(&mut i)?),
            "--secret-file" => o.secret_file = Some(value(&mut i)?),
            "--sops-config" => o.sops_config = Some(value(&mut i)?),
            "--only" => o.only = Some(value(&mut i)?),
            "--infra-repo" => o.infra_repo = Some(value(&mut i)?),
            "--queue-ref" => o.queue_ref = value(&mut i)?,
            "--state-dir" => o.state_dir = Some(value(&mut i)?),
            "--forge-url" => o.forge_url = Some(value(&mut i)?),
            "--forge-hosts" => o.forge_hosts = Some(value(&mut i)?),
            "--commit-name" => o.commit_name = Some(value(&mut i)?),
            "--commit-email" => o.commit_email = Some(value(&mut i)?),
            "--with-secret" => o.with_secret = true,
            _ => return Err(USAGE.into()),
        }
        i += 1;
    }
    Ok(o)
}

fn lookup_nonempty(get: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    get(name).filter(|v| !v.is_empty())
}

fn status_fields(mode: &str, only: &str, state: &str, started: &str, error: Option<&str>) -> Value {
    let mut fields = json!({
        "lastCheckedAt": started,
        "mode": mode,
        "repository": only,
        "state": state,
    });
    if let Some(error) = error {
        fields["error"] = json!(error);
    }
    fields
}

/// `cidh-downsync enroll check|apply|prune [OPTIONS]`: the exit code (0, `DRIFT_EXIT` on check drift, 1 on a
/// failed unattended run, 2 on a refusal). `credentials_dir` overrides `$CREDENTIALS_DIRECTORY` (the hook
/// passes its credentials directory); `get` is the environment lookup.
pub fn run(
    args: &[String],
    http: Arc<dyn Http>,
    get: &dyn Fn(&str) -> Option<String>,
    credentials_dir: Option<PathBuf>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    let Some((mode, rest)) = args.split_first() else {
        let _ = writeln!(err, "{USAGE}");
        return 2;
    };
    if !matches!(mode.as_str(), "check" | "apply" | "prune") {
        let _ = writeln!(err, "{USAGE}");
        return 2;
    }
    let opts = match parse_options(rest) {
        Ok(o) => o,
        Err(e) => {
            let _ = writeln!(err, "{e}");
            return 2;
        }
    };
    let creds = resolve_credentials(get, credentials_dir.as_deref());
    let needed: &[&str] = if mode == "check" {
        &["FORGEJO_TOKEN"]
    } else {
        &["FORGEJO_USER", "FORGEJO_PASSWORD", "FORGEJO_TOKEN"]
    };
    for name in needed {
        if creds.get(*name).is_none_or(|v| v.is_empty()) {
            let _ = writeln!(err, "downsync-enroll: {name} is not set");
            return 2;
        }
    }
    if mode == "prune" && opts.state_dir.is_none() {
        let _ = writeln!(err, "downsync-enroll: prune needs --state-dir");
        return 2;
    }
    if opts.only.is_some()
        && !(mode == "apply" && opts.state_dir.is_some() && opts.infra_repo.is_some())
    {
        let _ = writeln!(
            err,
            "downsync-enroll: --only is the unattended mode: apply, with --state-dir and --infra-repo"
        );
        return 2;
    }
    let forge_url = opts
        .forge_url
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, "FORGEJO_URL"))
        .or_else(|| lookup_nonempty(get, required::DOWNSYNC_FORGE_API.name));
    let Some(forge_url) = forge_url else {
        let r = &required::DOWNSYNC_FORGE_API;
        let _ = writeln!(err, "downsync-enroll: {}: {}", r.name, r.what);
        return 2;
    };
    let api = api_base(&forge_url);
    let forge_hosts_raw = opts
        .forge_hosts
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, required::DOWNSYNC_FORGE_HOSTS.name))
        .unwrap_or_default();
    let forge_hosts = crate::dispatch::Config::forge_hosts_from(&forge_hosts_raw);
    if mode != "prune" && forge_hosts.is_empty() {
        let r = &required::DOWNSYNC_FORGE_HOSTS;
        let _ = writeln!(err, "downsync-enroll: {}: {}", r.name, r.what);
        return 2;
    }
    let commit_name = opts
        .commit_name
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, required::DOWNSYNC_COMMIT_NAME.name))
        .unwrap_or_default();
    let commit_email = opts
        .commit_email
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, required::DOWNSYNC_COMMIT_EMAIL.name))
        .unwrap_or_default();
    if opts.infra_repo.is_some() {
        if commit_name.is_empty() {
            let r = &required::DOWNSYNC_COMMIT_NAME;
            let _ = writeln!(err, "downsync-enroll: {}: {}", r.name, r.what);
            return 2;
        }
        if commit_email.is_empty() {
            let r = &required::DOWNSYNC_COMMIT_EMAIL;
            let _ = writeln!(err, "downsync-enroll: {}: {}", r.name, r.what);
            return 2;
        }
    }
    let secret_file = opts
        .secret_file
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, "DOWNSYNC_SECRET_FILE"));
    let sops_config = opts
        .sops_config
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| lookup_nonempty(get, "DOWNSYNC_SOPS_CONFIG"));
    let needs_secret = opts.state_dir.is_none() && (mode == "apply" || opts.with_secret);
    if needs_secret && secret_file.is_none() {
        let _ = writeln!(err, "downsync-enroll: DOWNSYNC_SECRET_FILE is not set");
        return 2;
    }
    if needs_secret && sops_config.is_none() {
        let _ = writeln!(err, "downsync-enroll: DOWNSYNC_SOPS_CONFIG is not set");
        return 2;
    }

    let store: Box<dyn Store> = if let Some(dir) = &opts.state_dir {
        Box::new(FileStore::new(PathBuf::from(dir)))
    } else {
        let binary = lookup_nonempty(get, "SOPS").unwrap_or_else(|| "sops".into());
        let tmp = lookup_nonempty(get, "DOWNSYNC_TMPDIR").unwrap_or_else(|| "/dev/shm".into());
        Box::new(SopsStore::new(
            secret_file.clone().unwrap_or_default(),
            sops_config.clone().unwrap_or_default(),
            binary,
            tmp,
        ))
    };
    let catalog_path = opts
        .catalog
        .clone()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "configs/ci/downsync.json".into());
    let catalog: Box<dyn Catalog> = if let Some(repo) = &opts.infra_repo {
        Box::new(InfraCatalog::new(
            http.clone(),
            api.clone(),
            creds
                .get("FORGEJO_TOKEN")
                .map(String::as_str)
                .unwrap_or_default(),
            repo.clone(),
            opts.queue_ref.clone(),
            commit_name,
            commit_email,
        ))
    } else {
        Box::new(FileCatalog::new(catalog_path))
    };
    let mut enroller = Enroller::new(
        http,
        api,
        creds.get("FORGEJO_USER").cloned().unwrap_or_default(),
        creds
            .get("FORGEJO_PASSWORD")
            .map(String::as_str)
            .unwrap_or_default(),
        creds
            .get("FORGEJO_TOKEN")
            .map(String::as_str)
            .unwrap_or_default(),
        store,
        catalog,
        forge_hosts,
        Duration::from_millis(100),
        Box::new(now_unix),
    );
    let unattended = opts.state_dir.is_some();
    if mode == "check" {
        return match enroller.check(opts.with_secret, out) {
            Ok(differences) if differences.is_empty() => 0,
            Ok(_) => DRIFT_EXIT,
            Err(e) => {
                let _ = writeln!(err, "downsync-enroll: {e}");
                1
            }
        };
    }
    if !unattended {
        return match enroller.apply(out) {
            Ok(_) => 0,
            Err(e) => {
                let _ = writeln!(err, "downsync-enroll: {e}");
                1
            }
        };
    }
    // The unit's run: a verdict in status.json either way.
    let started = format_ts(now_unix());
    let only = opts.only.as_deref().unwrap_or_default();
    let result = if mode == "prune" {
        enroller.prune(out)
    } else if opts.only.is_some() {
        enroller.apply_only(only, out).map(|_| ())
    } else {
        enroller.apply(out).map(|_| ())
    };
    match result {
        Ok(()) => {
            if mode != "prune"
                && let Err(e) = enroller
                    .store
                    .status(&status_fields(mode, only, "healthy", &started, None))
            {
                let _ = writeln!(err, "downsync-enroll: {e}");
                return 1;
            }
            0
        }
        Err(e) => {
            let message: String = e.chars().take(200).collect();
            print_line(
                out,
                &json!({"error": message, "mode": mode, "repository": only}),
            );
            let _ = enroller.store.status(&status_fields(
                mode,
                only,
                "failing",
                &started,
                Some(&message),
            ));
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_and_api_bases() {
        assert_eq!(format_ts(0), "1970-01-01T00:00:00+0000");
        assert_eq!(format_ts(1_700_000_000), "2023-11-14T22:13:20+0000");
        assert_eq!(
            api_base("https://forge.example"),
            "https://forge.example/api/v1"
        );
        assert_eq!(
            api_base("https://forge.example/api/v1"),
            "https://forge.example/api/v1"
        );
        assert_eq!(
            api_base("https://forge.example/api/v1/"),
            "https://forge.example/api/v1"
        );
    }

    #[test]
    fn a_rendered_catalog_is_sorted_pretty_and_terminated() {
        assert_eq!(
            render_catalog(&["b/r".into(), "a/r".into()]),
            "{\n  \"schema\": 1,\n  \"downstreams\": [\n    \"a/r\",\n    \"b/r\"\n  ]\n}\n"
        );
    }
}
