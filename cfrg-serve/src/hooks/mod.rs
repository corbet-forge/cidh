//! Event hooks that run an external command per event (slot-a consolidation, R56: cfrg-serve is the ONE receiver).
//!
//! Each hook is its own module: it knows its path and turns a verified Forgejo payload into a [`Job`] (a command key and
//! the arguments to append). The command itself is configuration (`hook_commands`, argv by key), so the service stays
//! free of provider code. Jobs run one at a time in a worker; the release hand-off has a worker of its own, so a minutes-long
//! copy or gate backlog never holds a published release back (or loses it with the pod), and so has `place`, which talks to
//! every copy service and must not hold the git copy of the next push back. The gate and the downstream dispatch have one each. A job already queued for the same
//! key is dropped as a duplicate. One attempt per event (R30): nothing is retried; the next event, or the daily drift run, repairs a failure.
//! With `hook_journal` a restart is no lost attempt: a job that had not ended is queued again at start. A job ends when its
//! command returns an exit code, good or bad; a command killed by a signal has not ended. The relay dispatches and the wiki
//! hints of `server` are written in the same journal and run again the same way.
use crate::server::{log, Bridge};
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::mpsc;

pub mod ciswitch;
pub mod copy;
pub mod downsync;
pub mod enroll;
pub mod gate;
pub mod handoff;
pub mod lockrefresh;
pub mod place;
pub mod rebasered;
pub mod replicate;
pub mod store;

/// The journal's names for the work `server` queues itself; neither is a `hook_commands` key.
pub(crate) const RELAY: &str = "relay";
pub(crate) const WIKI: &str = "wiki";

/// One unit of work: run `hook_commands[command]` with `args` appended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub command: &'static str,
    /// Identity for de-duplication of queued jobs.
    pub key: String,
    pub args: Vec<String>,
}

type Planner = fn(&HeaderMap, &Value) -> Option<Job>;

/// path -> planner. THE registration point: one row per hook module.
const HOOKS: &[(&str, Planner)] = &[
    (ciswitch::PATH, ciswitch::plan),
    (copy::PATH, copy::plan),
    (downsync::PATH, downsync::plan),
    (enroll::PATH, enroll::plan),
    (gate::PATH, gate::plan),
    (handoff::PATH, handoff::plan),
    (lockrefresh::PATH, lockrefresh::plan),
    (place::PATH, place::plan),
    (rebasered::PATH, rebasered::plan),
    (replicate::PATH, replicate::plan),
    (store::PATH, store::plan),
];

pub fn lookup(path: &str) -> Option<&'static str> {
    HOOKS.iter().find(|(p, _)| *p == path).map(|(p, _)| *p)
}

pub fn plan(path: &str, headers: &HeaderMap, payload: &Value) -> Option<Job> {
    HOOKS
        .iter()
        .find(|(p, _)| *p == path)
        .and_then(|(_, f)| f(headers, payload))
}

pub(crate) fn event(headers: &HeaderMap) -> &str {
    ["x-forgejo-event", "x-gitea-event"]
        .iter()
        .find_map(|n| headers.get(*n).and_then(|v| v.to_str().ok()))
        .unwrap_or("")
}

/// `OWNER/REPO` as the forge spells it.
pub(crate) fn valid_repo(s: &str) -> bool {
    let part = |p: &str| {
        !p.is_empty()
            && p != "."
            && p != ".."
            && p.len() <= 100
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };
    matches!(s.split_once('/'), Some((o, r)) if part(o) && part(r) && !r.contains('/'))
}

/// Green runs dropped by [`rebasered::plan`] since the process started; every `filtered` log line carries the running total.
static FILTERED: AtomicU64 = AtomicU64::new(0);
/// Pushes dropped by [`replicate::decide`] (a repository the replication does not cover) since the process started.
static REPLICATE_FILTERED: AtomicU64 = AtomicU64::new(0);

/// Commands with their own worker (seconds-long, time-critical): the rest share the one slow worker.
const FAST: &[&str] = &["handoff"];
/// Commands that hand an event on to the cluster (the deployment's command records it for a separate job starter, so the
/// internet-facing service never holds the right to start a Job): their own worker, so a slow or unreachable cluster API
/// never delays a copy or a handoff.
const JOBS: &[&str] = &["ciswitch", "rebasered", "replicate", "store", "storel"];
/// The placement of a new repository, a worker of its own: it takes minutes (other services' pace), a copy takes seconds.
const PLACE: &[&str] = &["place"];
/// The gate and the downstream dispatch: each a worker of its own, so a long copy holds neither. The gate is the one hook
/// command of the former shared line that writes to GitHub (the copy goes to our own git copy, the dispatch to our forge), and
/// it still runs one at a time at its own pace.
const GATE: &[&str] = &["gate"];
const DOWNSYNC: &[&str] = &["downsync"];

/// The receiving end of one worker.
type Rx = mpsc::Receiver<Job>;

/// The queue: a bounded channel per worker plus the set of keys waiting in them.
pub struct Queue {
    tx: mpsc::Sender<Job>,
    fast_tx: mpsc::Sender<Job>,
    jobs_tx: mpsc::Sender<Job>,
    place_tx: mpsc::Sender<Job>,
    gate_tx: mpsc::Sender<Job>,
    downsync_tx: mpsc::Sender<Job>,
    pending: Mutex<HashSet<String>>,
    /// A follow-up of the gate is waiting.
    following: std::sync::atomic::AtomicBool,
    /// The accepted jobs that have not ended, as in the file; `None` without `hook_journal`.
    journal: Mutex<Option<(PathBuf, Vec<Kept>)>>,
}

/// A job as the journal file holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Kept {
    command: String,
    key: String,
    args: Vec<String>,
}

impl From<&Job> for Kept {
    fn from(job: &Job) -> Self {
        Self {
            command: job.command.into(),
            key: job.key.clone(),
            args: job.args.clone(),
        }
    }
}

/// Replaces the file whole: a kill at any point leaves the old list or the new one.
fn save(path: &Path, jobs: &[Kept]) -> std::io::Result<()> {
    let next = path.with_extension("next");
    let mut file = std::fs::File::create(&next)?;
    file.write_all(&serde_json::to_vec(jobs)?)?;
    file.sync_all()?;
    std::fs::rename(&next, path)
}

impl Queue {
    /// The queue and its receivers: the slow worker's, the fast worker's, the jobs worker's, the placement worker's, the
    /// gate's and the downstream dispatch's.
    pub fn new() -> (Self, Rx, Rx, Rx, Rx, Rx, Rx) {
        let (tx, rx) = mpsc::channel(256);
        let (fast_tx, fast_rx) = mpsc::channel(256);
        let (jobs_tx, jobs_rx) = mpsc::channel(256);
        let (place_tx, place_rx) = mpsc::channel(256);
        let (gate_tx, gate_rx) = mpsc::channel(256);
        let (downsync_tx, downsync_rx) = mpsc::channel(256);
        (
            Self {
                tx,
                fast_tx,
                jobs_tx,
                place_tx,
                gate_tx,
                downsync_tx,
                pending: Mutex::new(HashSet::new()),
                following: Default::default(),
                journal: Mutex::new(None),
            },
            rx,
            fast_rx,
            jobs_rx,
            place_rx,
            gate_rx,
            downsync_rx,
        )
    }

    /// Reads the journal and queues what it holds, the same keys merged; `commands` are the configured ones (a kept job of
    /// another command is dropped, one log line). Jobs of the names in `served` are returned for the caller to queue.
    /// Called once, before the first event is accepted.
    pub fn resume<'a>(
        &self,
        path: &Path,
        commands: impl Iterator<Item = &'a String>,
        served: &[&'static str],
    ) -> Vec<Job> {
        let found: Vec<Kept> = match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                log(
                    "journal-unreadable",
                    json!({"file": path, "error": error.to_string()}),
                );
                Vec::new()
            }),
            Err(error) => {
                if error.kind() != std::io::ErrorKind::NotFound {
                    log(
                        "journal-unreadable",
                        json!({"file": path, "error": error.to_string()}),
                    );
                }
                Vec::new()
            }
        };
        // once per process and bounded by the configuration: the static lifetime `Job` wants
        let commands: Vec<&'static str> = commands
            .map(|c| &*Box::leak(c.clone().into_boxed_str()))
            .chain([RELAY, WIKI])
            .collect();
        let mut jobs: Vec<Job> = Vec::new();
        for kept in found {
            let Some(command) = commands.iter().find(|c| **c == kept.command) else {
                log(
                    "refused",
                    json!({"kind": "resumed", "command": kept.command, "key": kept.key, "reason": "no command configured"}),
                );
                continue;
            };
            if !jobs
                .iter()
                .any(|j| j.command == *command && j.key == kept.key)
            {
                jobs.push(Job {
                    command,
                    key: kept.key,
                    args: kept.args,
                });
            }
        }
        *self.journal.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((path.to_owned(), jobs.iter().map(Kept::from).collect()));
        let (own, hooks): (Vec<Job>, Vec<Job>) = jobs
            .into_iter()
            .partition(|j| j.command == RELAY || j.command == WIKI);
        // what is not served in this process (the relay login is missing, say) stays in the file for one that serves it
        let own = own
            .into_iter()
            .filter(|j| {
                let here = served.contains(&j.command);
                if !here {
                    log(
                        "held",
                        json!({"kind": "resumed", "command": j.command, "key": j.key, "reason": "not served now"}),
                    );
                }
                here
            })
            .collect();
        for job in hooks {
            let (command, key) = (job.command, job.key.clone());
            let id = format!("{command}/{key}");
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone());
            // a full queue keeps the job in the file for the next start
            let state = if self.sender(command).try_send(job).is_ok() {
                "queued"
            } else {
                self.forget(&id);
                "busy"
            };
            log(
                "accepted",
                json!({"kind": "resumed", "command": command, "key": key, "state": state}),
            );
        }
        own
    }

    /// Takes one entry of this job out of the journal: its command has ended, or it was never queued.
    pub fn done(&self, job: &Job) {
        let mut journal = self.journal.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((path, jobs)) = journal.as_mut() {
            let kept = Kept::from(job);
            if let Some(at) = jobs.iter().position(|j| *j == kept) {
                jobs.remove(at);
                if let Err(error) = save(path, jobs) {
                    log(
                        "journal-unwritten",
                        json!({"file": path, "error": error.to_string()}),
                    );
                }
            }
        }
    }

    /// A job without an exit code keeps one entry, however often its key comes: a second one goes.
    fn unended(&self, job: &Job) {
        let kept = Kept::from(job);
        let twice = self
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|(_, jobs)| jobs.iter().filter(|j| **j == kept).count() > 1);
        if twice {
            self.done(job);
        }
    }

    /// Writes the job down; `false` when a configured journal cannot be written, so that nothing is answered "accepted".
    pub(crate) fn keep(&self, job: &Job) -> bool {
        let mut journal = self.journal.lock().unwrap_or_else(|e| e.into_inner());
        let Some((path, jobs)) = journal.as_mut() else {
            return true;
        };
        jobs.push(Kept::from(job));
        let saved = save(path, jobs);
        if let Err(error) = &saved {
            jobs.pop();
            log(
                "journal-unwritten",
                json!({"file": path, "error": error.to_string()}),
            );
        }
        saved.is_ok()
    }

    fn sender(&self, command: &str) -> &mpsc::Sender<Job> {
        if FAST.contains(&command) {
            &self.fast_tx
        } else if JOBS.contains(&command) {
            &self.jobs_tx
        } else if PLACE.contains(&command) {
            &self.place_tx
        } else if GATE.contains(&command) {
            &self.gate_tx
        } else if DOWNSYNC.contains(&command) {
            &self.downsync_tx
        } else {
            &self.tx
        }
    }

    /// "queued", "duplicate", "busy" or "unwritten".
    pub fn enqueue(&self, job: Job) -> &'static str {
        let id = format!("{}/{}", job.command, job.key);
        if !self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone())
        {
            return "duplicate";
        }
        // in the file before a worker can take it and report it done
        if !self.keep(&job) {
            self.forget(&id);
            return "unwritten";
        }
        if let Err(refused) = self.sender(job.command).try_send(job) {
            let job = match refused {
                mpsc::error::TrySendError::Full(job) | mpsc::error::TrySendError::Closed(job) => {
                    job
                }
            };
            self.done(&job);
            self.forget(&id);
            return "busy";
        }
        "queued"
    }

    pub fn forget(&self, id: &str) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }
}

/// A verified event for `path`: plan it, check the command is configured, queue it. -> (status, text)
pub fn accept(
    bridge: &Arc<Bridge>,
    path: &str,
    headers: &HeaderMap,
    payload: &Value,
) -> (u16, &'static str) {
    let Some(job) = plan(path, headers, payload) else {
        if path == rebasered::PATH {
            if let Some((repository, reference)) = rebasered::filtered(headers, payload) {
                // a green run that can change nothing: not queued, so it cannot shadow a real event of the same key
                let total = FILTERED.fetch_add(1, Ordering::Relaxed) + 1;
                log(
                    "filtered",
                    json!({"kind": "hook", "command": "rebasered", "repository": repository, "ref": reference, "filtered_total": total}),
                );
            }
        }
        return (200, "ignored"); // another event or action: the sender must not retry
    };
    if path == replicate::PATH {
        match replicate::decide(bridge.ctx().cfg.replicate_list.as_deref(), &job.key) {
            replicate::Verdict::Queue => {}
            replicate::Verdict::Unfiltered(reason) => log(
                "unfiltered",
                json!({"kind": "hook", "command": "replicate", "repository": job.key, "reason": reason}),
            ),
            replicate::Verdict::Filtered => {
                // a push to a repository the replication does not cover: not queued, so it starts no run
                let total = REPLICATE_FILTERED.fetch_add(1, Ordering::Relaxed) + 1;
                log(
                    "filtered",
                    json!({"kind": "hook", "command": "replicate", "repository": job.key, "filtered_total": total}),
                );
                return (200, "ignored");
            }
        }
    }
    if !bridge.ctx().cfg.hook_commands.contains_key(job.command) {
        log(
            "refused",
            json!({"path": path, "reason": "no command configured"}),
        );
        return (503, "hook is not configured");
    }
    let (command, key) = (job.command, job.key.clone());
    let state = bridge.hooks.enqueue(job);
    log(
        "accepted",
        json!({"kind": "hook", "command": command, "key": key, "state": state}),
    );
    match state {
        "busy" => (503, "busy"),
        "unwritten" => (503, "the event could not be written down"),
        s => (202, s),
    }
}

/// The jobs `start_commands` asks for: one per configured key, no arguments, key `start`. Unconfigured keys are skipped.
pub fn start_jobs(cfg: &crate::config::Config) -> Vec<Job> {
    let mut jobs = Vec::new();
    for name in &cfg.start_commands {
        if !cfg.hook_commands.contains_key(name) {
            log(
                "refused",
                json!({"kind": "start", "command": name, "reason": "no command configured"}),
            );
            continue;
        }
        // Once per process start and bounded by the configuration: leaking the name is the static lifetime `Job` wants.
        let command: &'static str = Box::leak(name.clone().into_boxed_str());
        jobs.push(Job {
            command,
            key: "start".into(),
            args: vec![],
        });
    }
    jobs
}

/// Queue the start jobs (see `start_jobs`); one log line each.
pub fn queue_start(bridge: &Arc<Bridge>) {
    for job in start_jobs(&bridge.ctx().cfg) {
        let command = job.command;
        let state = bridge.hooks.enqueue(job);
        log(
            "accepted",
            json!({"kind": "start", "command": command, "key": "start", "state": state}),
        );
    }
}

/// A worker: jobs in order, each a child process, one log line with the exit status.
pub fn run(bridge: Arc<Bridge>, mut rx: mpsc::Receiver<Job>) {
    tokio::spawn(async move {
        while let Some(job) = rx.recv().await {
            bridge.hooks.forget(&format!("{}/{}", job.command, job.key));
            // `None`: killed by a signal, or never started
            let code = match bridge.ctx().cfg.hook_commands.get(job.command) {
                Some(argv) if !argv.is_empty() => tokio::process::Command::new(&argv[0])
                    .args(&argv[1..])
                    .args(&job.args)
                    .status()
                    .await
                    .ok()
                    .and_then(|s| s.code()),
                _ => Some(1),
            };
            // one attempt per event: a failed command leaves the journal too, one without an exit code stays for the next start
            if code.is_some() {
                bridge.hooks.done(&job);
            } else {
                bridge.hooks.unended(&job);
            }
            let exit = code.unwrap_or(1);
            log(
                "done",
                json!({"kind": "hook", "command": job.command, "key": job.key, "exit": exit}),
            );
            if job.command == "gate" && exit == gate::RUN_AGAIN {
                follow_up(&bridge);
            }
        }
    });
}

/// Queues ONE further run of the gate, without a repository, when its wait is over. The wait is a task of its own: the
/// worker goes on with the pushes that arrive meanwhile, and their runs ask again if work is left.
fn follow_up(bridge: &Arc<Bridge>) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let Some(seconds) = bridge
        .ctx()
        .cfg
        .hook_commands
        .get("gate")
        .and_then(|argv| gate::wait(argv, now))
    else {
        log(
            "refused",
            json!({"kind": "follow-up", "command": "gate", "reason": "no gate configuration to read the wait from"}),
        );
        return;
    };
    if bridge.hooks.following.swap(true, Ordering::SeqCst) {
        return;
    }
    log(
        "waiting",
        json!({"kind": "follow-up", "command": "gate", "seconds": seconds}),
    );
    let bridge = Arc::clone(bridge);
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
        bridge.hooks.following.store(false, Ordering::SeqCst);
        let state = bridge.hooks.enqueue(Job {
            command: "gate",
            key: "follow-up".into(),
            args: vec![],
        });
        log(
            "accepted",
            json!({"kind": "follow-up", "command": "gate", "key": "follow-up", "state": state}),
        );
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_jobs_queue_only_configured_keys_without_arguments() {
        let cfg: crate::config::Config = serde_json::from_value(json!({
            "forge_api": "https://forge.example.org/api/v1",
            "forge_web": "https://forge.example.org",
            "github": {"api": "https://api.example.org", "uploads": "https://up.example.org", "orgs": []},
            "gitlab": {"api": "https://gl.example.org/api/v4", "groups": []},
            "hook_commands": {"copy": ["/hooks/copy.sh"]},
            "start_commands": ["copy", "absent"],
        }))
        .unwrap();
        let jobs = start_jobs(&cfg);
        assert_eq!(
            jobs,
            vec![Job {
                command: "copy",
                key: "start".into(),
                args: vec![],
            }]
        );
        let (q, mut rx, _fast, _jobs, _place, _gate, _downsync) = Queue::new();
        assert_eq!(q.enqueue(jobs[0].clone()), "queued");
        assert_eq!(rx.try_recv().unwrap().command, "copy");
    }

    #[test]
    fn cluster_job_commands_have_their_own_lane() {
        let (q, mut rx, mut fast, mut jobs, _place, _gate, _downsync) = Queue::new();
        let job = |command| Job {
            command,
            key: "all".into(),
            args: vec![],
        };
        assert_eq!(q.enqueue(job("replicate")), "queued");
        assert_eq!(q.enqueue(job("replicate")), "duplicate");
        assert_eq!(q.enqueue(job("rebasered")), "queued");
        assert_eq!(q.enqueue(job("copy")), "queued");
        assert_eq!(jobs.try_recv().unwrap().command, "replicate");
        assert_eq!(jobs.try_recv().unwrap().command, "rebasered");
        assert_eq!(rx.try_recv().unwrap().command, "copy");
        assert!(fast.try_recv().is_err());
    }

    /// One delivery of each event to the copy and the place hook, as the forge's system webhooks send them: what each worker gets.
    fn delivered(events: &[(&str, Value)]) -> (Vec<Job>, Vec<Job>) {
        let (q, mut rx, _fast, _jobs, mut place, _gate, _downsync) = Queue::new();
        for (name, payload) in events {
            let mut headers = HeaderMap::new();
            headers.insert("x-forgejo-event", name.parse().unwrap());
            for path in [copy::PATH, place::PATH] {
                if let Some(job) = plan(path, &headers, payload) {
                    q.enqueue(job);
                }
            }
        }
        let copies = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let places = std::iter::from_fn(|| place.try_recv().ok()).collect();
        (copies, places)
    }

    #[test]
    fn a_renamed_and_a_transferred_repository_queue_exactly_one_copy() {
        for action in ["renamed", "transferred"] {
            let event = json!({"action": action, "repository": {"full_name": "o/new"}});
            // delivered twice: a repeat of a queued job is dropped
            let (copies, places) =
                delivered(&[("repository", event.clone()), ("repository", event)]);
            let keys = |jobs: &[Job]| {
                jobs.iter()
                    .map(|j| (j.command, j.key.clone()))
                    .collect::<Vec<_>>()
            };
            assert_eq!(keys(&copies), [("copy", "o/new".to_string())], "{action}");
            assert_eq!(keys(&places), [("place", "o/new".to_string())], "{action}");
        }
    }

    /// The forge's copy of a new repository is written by the copy job alone: its creation and first push queue one of it, and the
    /// placement beside it is a run of one repository, which cfrg keeps off the copy (`daily --repository` skips it).
    #[test]
    fn a_first_push_to_a_new_repository_queues_one_copy_and_one_placement() {
        let repository = json!({"full_name": "o/r", "default_branch": "main"});
        let (copies, places) = delivered(&[
            (
                "repository",
                json!({"action": "created", "repository": repository}),
            ),
            (
                "push",
                json!({"ref": "refs/heads/main", "before": "0".repeat(40), "after": "1".repeat(40), "repository": repository}),
            ),
        ]);
        assert_eq!(copies.len(), 1);
        assert_eq!(places.len(), 1);
        assert_eq!(copies[0].args, ["--repository", "o/r"]);
        assert_eq!(places[0].command, "place");
    }

    #[test]
    fn a_placement_never_holds_a_copy_back() {
        let (q, mut rx, _fast, _jobs, mut place, _gate, _downsync) = Queue::new();
        for command in ["place", "copy"] {
            let job = Job {
                command,
                key: "o/r".into(),
                args: vec![],
            };
            assert_eq!(q.enqueue(job), "queued");
        }
        assert_eq!(place.try_recv().unwrap().command, "place");
        assert_eq!(rx.try_recv().unwrap().command, "copy");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn no_start_commands_means_no_start_jobs() {
        let cfg: crate::config::Config = serde_json::from_value(json!({
            "forge_api": "https://forge.example.org/api/v1",
            "forge_web": "https://forge.example.org",
            "github": {"api": "https://api.example.org", "uploads": "https://up.example.org", "orgs": []},
            "gitlab": {"api": "https://gl.example.org/api/v4", "groups": []},
            "hook_commands": {"copy": ["/hooks/copy.sh"]},
        }))
        .unwrap();
        assert!(start_jobs(&cfg).is_empty());
    }

    #[test]
    fn queue_drops_a_duplicate_until_taken() {
        let (q, mut rx, _fast, _jobs, _place, _gate, _downsync) = Queue::new();
        let job = || Job {
            command: "copy",
            key: "a/b".into(),
            args: vec![],
        };
        assert_eq!(q.enqueue(job()), "queued");
        assert_eq!(q.enqueue(job()), "duplicate");
        let taken = rx.try_recv().unwrap();
        q.forget(&format!("{}/{}", taken.command, taken.key));
        assert_eq!(q.enqueue(job()), "queued");
    }

    #[test]
    fn handoff_has_its_own_lane() {
        let (q, mut rx, mut fast, _jobs, _place, _gate, _downsync) = Queue::new();
        let job = |command| Job {
            command,
            key: "a/b".into(),
            args: vec![],
        };
        assert_eq!(q.enqueue(job("copy")), "queued");
        assert_eq!(q.enqueue(job("handoff")), "queued");
        assert_eq!(rx.try_recv().unwrap().command, "copy");
        assert_eq!(fast.try_recv().unwrap().command, "handoff");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn repo_shape() {
        assert!(valid_repo("corbet-cid/cfrg"));
        assert!(!valid_repo("a/b/c") && !valid_repo("../x") && !valid_repo("a/"));
    }

    /// A long copy holds neither the gate nor the dispatch, and two lanes that end at once leave the journal whole.
    #[tokio::test(flavor = "multi_thread")]
    async fn gate_and_downsync_run_beside_a_long_copy() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        let wait = |name: &str, go: &str| {
            let script = format!(
                "touch {}; while [ ! -e {} ]; do sleep 0.01; done",
                at(name).display(),
                at(go).display()
            );
            json!(["/bin/sh", "-c", script])
        };
        let cfg: crate::config::Config = serde_json::from_value(json!({
            "forge_api": "https://forge.example.org/api/v1",
            "forge_web": "https://forge.example.org",
            "forge_hosts": ["forge.example.org"],
            "github": {"api": "https://api.example.org", "uploads": "https://up.example.org", "orgs": []},
            "gitlab": {"api": "https://gl.example.org/api/v4", "groups": []},
            "hook_journal": at("journal.json"),
            "hook_commands": {
                "copy": wait("copy", "copy-go"),
                "gate": wait("gate", "go"),
                "downsync": wait("downsync", "go"),
            },
        }))
        .unwrap();
        let (bridge, workers) =
            Bridge::new(cfg, crate::config::Credentials::from_pairs(&[]), None).unwrap();
        bridge.run_workers(workers);
        for command in ["copy", "gate", "downsync"] {
            let job = Job {
                command,
                key: "o/r".into(),
                args: vec![],
            };
            assert_eq!(bridge.hooks.enqueue(job), "queued");
        }
        let kept = || {
            let bytes = std::fs::read(at("journal.json")).unwrap();
            serde_json::from_slice::<Vec<Value>>(&bytes).unwrap().len()
        };
        let until = |what: &dyn Fn() -> bool| {
            for _ in 0..1000 {
                if what() {
                    return true;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            false
        };
        let all = tokio::task::block_in_place(|| {
            until(&|| at("copy").exists() && at("gate").exists() && at("downsync").exists())
        });
        std::fs::write(at("go"), "").unwrap();
        let two_left = tokio::task::block_in_place(|| until(&|| kept() == 1));
        std::fs::write(at("copy-go"), "").unwrap();
        assert!(all, "all three run at once");
        assert!(two_left, "the two that ended are out of the journal");
        assert!(tokio::task::block_in_place(|| until(&|| kept() == 0)));
    }

    /// Exit 75 of the gate runs it once more, without the repository, after the gap its configuration names.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_gate_that_leaves_work_runs_again_after_the_wait() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        std::fs::write(
            at("gate.json"),
            json!({"budgets": {"create_min_gap_secs": 1}}).to_string(),
        )
        .unwrap();
        // leaves work the first time only; records how many arguments it was given after `--config FILE`
        let script = format!(
            "shift 2; echo \"$#\" >> {runs}; [ -e {asked} ] || {{ touch {asked}; exit 75; }}",
            runs = at("runs").display(),
            asked = at("asked").display(),
        );
        let cfg: crate::config::Config = serde_json::from_value(json!({
            "forge_api": "https://forge.example.org/api/v1",
            "forge_web": "https://forge.example.org",
            "forge_hosts": ["forge.example.org"],
            "github": {"api": "https://api.example.org", "uploads": "https://up.example.org", "orgs": []},
            "gitlab": {"api": "https://gl.example.org/api/v4", "groups": []},
            "hook_commands": {"gate": ["/bin/sh", "-c", script, "hook", "--config", at("gate.json")]},
        }))
        .unwrap();
        let (bridge, workers) =
            Bridge::new(cfg, crate::config::Credentials::from_pairs(&[]), None).unwrap();
        bridge.run_workers(workers);
        let started = std::time::Instant::now();
        let job = Job {
            command: "gate",
            key: "gate:o/r".into(),
            args: vec!["o/r".into()],
        };
        assert_eq!(bridge.hooks.enqueue(job), "queued");
        let runs = || std::fs::read_to_string(at("runs")).unwrap_or_default();
        tokio::task::block_in_place(|| {
            for _ in 0..1000 {
                if runs().lines().count() == 2 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        assert_eq!(runs(), "1\n0\n");
        assert!(started.elapsed() >= std::time::Duration::from_secs(1));
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(runs().lines().count(), 2, "nothing left, nothing runs");
    }
}
