//! The DSH channel Mac bridge (CHANNEL-DSH section 3).
//!
//! The bridge is the only process that touches the DSH local database on the
//! Mac: DSH writes inbound messages into it and the kernel adapter polls
//! /v1/updates, posts /v1/send, and the panel reads /v1/panel/updates. The
//! contract lives in kian-runtime design/CHANNEL-DSH.md; this crate carries the
//! ABI (protocol 1) and no channel policy of its own.
//!
//! * [`config`]: the 0600 config + token files and their fail-closed checks.
//! * [`store`]: SQLite WAL rows, the generation marker, the exclusive-seq
//!   cursor discipline and retention pruning.
//! * [`abi`]: route paths, request/response shapes, the error envelope and the
//!   ABI sample fixtures under abi/.
//! * [`routes`]: the five routes, bearer auth, long-poll and health.

pub mod abi;
pub mod config;
pub mod routes;
pub mod store;

#[cfg(test)]
mod tests;

pub use config::{BridgeConfig, ConfigError, Retention};
pub use routes::{App, AppError};
pub use store::StoreError;
