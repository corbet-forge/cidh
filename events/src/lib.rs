//! Forge events become Jobs.
//!
//! Three commands that replace the bridge's `event-record.sh`, `eventjobs.sh` and `job-run.sh`:
//! `record` writes one key into the ConfigMap named by `CIDH_EVENTS_CONFIGMAP` in `CIDH_EVENTS_NAMESPACE`
//! (for example forge-bridge/eventjobs), `follow` watches that ConfigMap, takes the keys of one kind and runs
//! a Job for them, `run` starts ONE Job from a CronJob's own `jobTemplate` and waits for its end. The log
//! lines, the key scheme, the Job's labels and the exit codes are the old scripts'.

pub mod follow;
pub mod forge;
pub mod kube;
pub mod names;
pub mod record;
pub mod run;
pub mod settings;
