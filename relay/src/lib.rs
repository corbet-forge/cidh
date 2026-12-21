//! The webhook relay of the forge at home.
//!
//! Three doors on one TLS 1.3 port: `POST /wake` (the runner dispatcher's wake-up: one data-free UDP datagram),
//! `POST /api/webhook` (Forgejo's signed push: ask Flux to fetch now, confirm that it reports the pushed commit,
//! optionally forward to Argo CD) and `GET /healthz`. The core, `Relay::handle`, is pure over three small traits
//! (`Flux`, `Waker`, `Forwarder`) and a `Logger`; `http` and `tls` are the shell around it.

pub mod config;
pub mod core;
pub mod flux;
pub mod http;
pub mod pyjson;
pub mod required;
pub mod tls;
pub mod util;

pub use core::{Forwarder, Logger, Relay, RelayClock, WakeProbe, Waker};
pub use flux::{Code, Flux};
