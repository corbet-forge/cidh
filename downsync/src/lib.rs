//! The release and downstream hooks of the forge bridge.
//!
//! `dispatch` finds the downstream repositories that declare an upstream and dispatches their `upstream-sync.yml`
//! on a green main run (5 arguments) or on a published release (2 arguments). `downsync` is the hook around it (the
//! live catalog with a fallback, the dispatch token in a private directory), `handoff` runs the dispatch for a code
//! release and then hands `OWNER/REPO TAG` to the release host over ssh. `lock-refresh` (the spool) and
//! `lockrefresh` (one request) dispatch the lock refresh of the dependents of a released crate. The transport is
//! cidf's `http::Http`, so a proof can put a fake forge behind it.

pub mod catch_up;
pub mod dispatch;
pub mod enroll;
pub mod hook;
pub mod lock_refresh;
pub mod names;
pub mod required;
