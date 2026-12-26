//! Configuration (`config.json`) and credentials (one file per key in a directory, like a mounted Secret).
//!
//! The file also names the placement document that declares the contributed projects.
use serde::Deserialize;
use std::{collections::BTreeMap, fs, path::Path};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub listeners: BTreeMap<String, ListenerConfig>,
    /// CA bundle of the cluster: the ONLY trust anchor of the Forgejo client (the providers keep the public roots).
    pub forge_ca: Option<String>,
    pub forge_api: String,
    pub forge_web: String,
    pub github: GithubConfig,
    pub gitlab: GitlabConfig,
    /// provider -> primary path -> copy path, for the few renamed copies.
    #[serde(default)]
    pub aliases: BTreeMap<String, BTreeMap<String, String>>,
    /// The placement document that declares the contributed projects (R10, R11). Absent = none are declared.
    pub placement: Option<String>,
    /// The public spellings of the primary forge (the first is the web host of the primary). Absent = the host of `forge_web`.
    #[serde(default = "default_forge_hosts")]
    pub forge_hosts: Vec<String>,
    /// The wiki leg (R40). Absent = a wiki hook is refused.
    pub wiki: Option<WikiConfig>,
    /// Event hooks (src/hooks): command key (`copy`, `downsync`, `lockrefresh`) -> argv; the job's arguments are appended.
    /// A hook whose key is absent answers 503.
    #[serde(default)]
    pub hook_commands: BTreeMap<String, Vec<String>>,
    /// Hook command keys queued ONCE when the service starts, with no arguments (the key's whole scope: `copy` = every
    /// repository). The catch-up for events sent while the service was down: Forgejo never retries a delivery.
    /// A key `hook_commands` does not configure is logged and skipped.
    #[serde(default)]
    pub start_commands: Vec<String>,
    /// File on a volume that outlives the pod: every accepted hook job, relay dispatch and wiki hint is in it until it has ended, and what is left
    /// is queued again at start. Unset: the queue lives in memory only and a restart drops it.
    #[serde(default)]
    pub hook_journal: Option<std::path::PathBuf>,
    /// The repositories `/hooks/replicate` acts on: the path of a JSON file, an array of `OWNER/REPO` (the deployment generates it
    /// from the same facts as the replication itself). A push to any other repository is logged as `filtered` and never queued.
    /// Absent, unreadable, malformed or empty = no filter: every repository is queued, so a missing list can never lose a replication.
    pub replicate_list: Option<String>,
    /// The in-process relay (cfrg-relay): its configuration, the placement and the credentials directory.
    pub relay: Option<RelayConfig>,
    #[serde(default)]
    pub replay: ReplayConfig,
}

fn default_forge_hosts() -> Vec<String> {
    Vec::new()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenerConfig {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default)]
    pub port: u16,
    /// Directory with `tls.crt` and `tls.key`: the listener speaks TLS 1.3 only.
    pub tls_dir: Option<String>,
    #[serde(default = "yes")]
    pub enabled: bool,
}

fn default_listen() -> String {
    "0.0.0.0".into()
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubConfig {
    pub api: String,
    pub uploads: String,
    pub web: Option<String>,
    #[serde(default = "three")]
    pub min_write_interval_s: f64,
    pub orgs: Vec<String>,
    /// The write gate's configuration (`gate-config.json`): the list of the GitHub copies that are to exist. With it, a release
    /// of a repository whose copy GitHub does not know and the list does not name is done, not waiting.
    pub gate_config: Option<std::path::PathBuf>,
}

fn three() -> f64 {
    3.0
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitlabConfig {
    pub api: String,
    pub groups: Vec<String>,
}

/// The relay of `cfrg-relay`: files of the image/ConfigMap and the credentials directory (a Kubernetes Secret volume).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayConfig {
    /// The relay configuration (identities, limits); no repository list.
    pub config: String,
    /// The placement document the repository set is derived from.
    pub placement: String,
    /// Holds the database files (`host`, `port`, `dbname`, `username`, `password`) and the provider credentials.
    #[serde(default = "credentials")]
    pub credentials_dir: String,
    /// CA file the database connection is verified against (`sslmode=verify-full`).
    pub database_ca: Option<String>,
}

fn credentials() -> String {
    "/credentials".into()
}

/// Where the wiki leg keeps its state and finds its deploy key (the key's private half is a mounted Secret file,
/// its public half sits beside it as `<key>.pub`). The API tokens come from the credentials directory, by the
/// placement's `token_env` names.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WikiConfig {
    pub state: String,
    pub key: String,
    pub known_hosts: String,
    /// The id of the deploy key on GitLab (copies that do not have it yet enable it by id).
    pub key_id: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayConfig {
    /// How long a delivery id is remembered, in seconds.
    #[serde(default = "a_day")]
    pub ttl_seconds: u64,
    #[serde(default = "ten_thousand")]
    pub capacity: usize,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            ttl_seconds: a_day(),
            capacity: ten_thousand(),
        }
    }
}

fn a_day() -> u64 {
    86_400
}

fn ten_thousand() -> usize {
    10_000
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let mut config: Self = serde_json::from_slice(&fs::read(path)?)?;
        if config.forge_hosts.is_empty() {
            let host = config
                .forge_web
                .split("://")
                .last()
                .and_then(|rest| rest.split('/').next())
                .unwrap_or_default();
            config.forge_hosts.push(host.to_owned());
        }
        Ok(config)
    }

    pub fn copy_path(&self, provider: &str, repo: &str) -> String {
        self.aliases
            .get(provider)
            .and_then(|map| map.get(repo))
            .cloned()
            .unwrap_or_else(|| repo.to_owned())
    }
}

/// The credentials, by key name. One HMAC key per forge: a key that leaks from one provider signs nothing for another.
#[derive(Debug, Clone, Default)]
pub struct Credentials(BTreeMap<String, cfrgl::leaf::Secret>);

/// (file name, key): the HMAC keys keep their names; the provider files are the names of `docs/relay.md`.
pub const CREDENTIAL_KEYS: [(&str, &str); 9] = [
    (cfrgl::leaf::names::HMAC_FORGEJO, "hmac_forgejo"),
    (cfrgl::leaf::names::HMAC_GITHUB, "hmac_github"),
    (cfrgl::leaf::names::HMAC_GITLAB, "hmac_gitlab"),
    (cfrgl::leaf::names::FORGEJO_TOKEN, "forge_token"),
    (cfrgl::leaf::names::GITLAB_TOKEN, "gitlab_token"),
    (cfrgl::leaf::names::GITHUB_TOKEN, "github_token"),
    (cfrgl::leaf::names::GITHUB_APP_ID, "github_app_id"),
    (cfrgl::leaf::names::GITHUB_APP_KEY, "github_app_key"),
    (cfrgl::leaf::names::WIKI_FORGEJO_TOKEN, "wiki_forgejo_token"),
];

impl Credentials {
    pub fn load(directory: &Path) -> Self {
        let dir = cfrgl::leaf::Directory::in_dir(directory);
        let mut map = BTreeMap::new();
        for (file, key) in CREDENTIAL_KEYS {
            if let Ok(secret) = dir.read(file, cfrgl::leaf::Mode::Trim) {
                map.insert(key.to_owned(), secret);
            }
        }
        Self(map)
    }

    /// Add what `directory` holds (keys already present stay).
    pub fn merge(mut self, directory: &Path) -> Self {
        for (key, value) in Self::load(directory).0 {
            self.0.entry(key).or_insert(value);
        }
        self
    }

    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        Self(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), cfrgl::leaf::Secret::new(*v)))
                .collect(),
        )
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(cfrgl::leaf::Secret::expose)
    }

    pub fn names(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, contents: &str) {
        fs::write(dir.join(name), contents).unwrap();
    }

    #[test]
    fn load_trims_and_maps_all_keys_skipping_empty_whitespace_missing() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        write(d, cfrgl::leaf::names::HMAC_FORGEJO, "  fj-secret\n");
        write(d, cfrgl::leaf::names::HMAC_GITHUB, "\tgh-secret \n\n");
        write(d, cfrgl::leaf::names::HMAC_GITLAB, "gl-secret");
        write(d, cfrgl::leaf::names::FORGEJO_TOKEN, " ft\n");
        write(d, cfrgl::leaf::names::GITLAB_TOKEN, "gt ");
        write(d, cfrgl::leaf::names::GITHUB_TOKEN, "  ghtok\n");
        write(d, cfrgl::leaf::names::GITHUB_APP_ID, "");
        write(d, cfrgl::leaf::names::GITHUB_APP_KEY, "   \n\t ");
        // WIKI_FORGEJO_TOKEN intentionally missing.
        let creds = Credentials::load(d);
        assert_eq!(creds.get("hmac_forgejo"), Some("fj-secret"));
        assert_eq!(creds.get("hmac_github"), Some("gh-secret"));
        assert_eq!(creds.get("hmac_gitlab"), Some("gl-secret"));
        assert_eq!(creds.get("forge_token"), Some("ft"));
        assert_eq!(creds.get("gitlab_token"), Some("gt"));
        assert_eq!(creds.get("github_token"), Some("ghtok"));
        assert_eq!(creds.get("github_app_id"), None);
        assert_eq!(creds.get("github_app_key"), None);
        assert_eq!(creds.get("wiki_forgejo_token"), None);
        assert_eq!(
            creds.names(),
            vec![
                "forge_token",
                "github_token",
                "gitlab_token",
                "hmac_forgejo",
                "hmac_github",
                "hmac_gitlab"
            ]
        );
        // Verify all 9 CREDENTIAL_KEYS file names are the cfrgl::leaf::names values expected.
        let files: Vec<&str> = CREDENTIAL_KEYS.iter().map(|(f, _)| *f).collect();
        assert_eq!(
            files,
            vec![
                cfrgl::leaf::names::HMAC_FORGEJO,
                cfrgl::leaf::names::HMAC_GITHUB,
                cfrgl::leaf::names::HMAC_GITLAB,
                cfrgl::leaf::names::FORGEJO_TOKEN,
                cfrgl::leaf::names::GITLAB_TOKEN,
                cfrgl::leaf::names::GITHUB_TOKEN,
                cfrgl::leaf::names::GITHUB_APP_ID,
                cfrgl::leaf::names::GITHUB_APP_KEY,
                cfrgl::leaf::names::WIKI_FORGEJO_TOKEN,
            ]
        );
    }

    #[test]
    fn merge_preserves_present_keys_and_adds_missing() {
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();
        write(d1.path(), cfrgl::leaf::names::HMAC_FORGEJO, "first-fj");
        write(d2.path(), cfrgl::leaf::names::HMAC_FORGEJO, "second-fj");
        write(d2.path(), cfrgl::leaf::names::HMAC_GITHUB, "second-gh");
        let merged = Credentials::load(d1.path()).merge(d2.path());
        assert_eq!(merged.get("hmac_forgejo"), Some("first-fj"));
        assert_eq!(merged.get("hmac_github"), Some("second-gh"));
    }

    #[test]
    fn debug_redacts_secret_values() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            cfrgl::leaf::names::HMAC_FORGEJO,
            "fj-secret-value",
        );
        write(
            dir.path(),
            cfrgl::leaf::names::GITHUB_TOKEN,
            "gh-token-value",
        );
        let creds = Credentials::load(dir.path());
        let dbg = format!("{creds:?}");
        assert!(
            !dbg.contains("fj-secret-value"),
            "Debug leaked secret: {dbg}"
        );
        assert!(
            !dbg.contains("gh-token-value"),
            "Debug leaked secret: {dbg}"
        );
        // Also from_pairs values must not leak.
        let creds2 = Credentials::from_pairs(&[("k", "pair-secret-value")]);
        assert!(!format!("{creds2:?}").contains("pair-secret-value"));
    }
}
