//! The opaque `dsh:` config section (CHANNEL-DSH §7.1; ADR-133).
//!
//! The kernel keeps the channel semantics and the `ChannelAdapter` seam but
//! does not own this block: the extension host parses it and hands the
//! adapter its runtime config. The bridge token stays out of the section —
//! `KIAN_DSH_BRIDGE_TOKEN` is read from the environment at assembly.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{
    DEFAULT_BRIDGE_URL, DEFAULT_POLL_INTERVAL, DEFAULT_POLL_TIMEOUT, DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_SPOOL_RETENTION, DshConfig, DshError, POLL_DEADLINE_GRACE,
};

/// The YAML block a `type: dsh` channel carries under `dsh:`
/// (CHANNEL-DSH §7.1): the Mac bridge base URL, the conversation → routing
/// topic table (both allowlists), where the adapter keeps its outbound
/// spool, and the timing knobs. The bridge token is deliberately absent:
/// `KIAN_DSH_BRIDGE_TOKEN` is read at assembly (the secrets discipline).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DshSection {
    /// The Mac bridge base URL (`http(s)://`, loopback or a tunnel).
    #[serde(default = "default_bridge_url")]
    pub bridge_url: String,
    /// Conversation → routing topic. The keys are the receive allowlist and
    /// the only conversations a delivery may target.
    pub topics: BTreeMap<String, String>,
    /// Where the adapter keeps its durable outbound spool
    /// (`outbox.sqlite`); created on assembly.
    pub state_dir: PathBuf,
    /// Long-poll hold requested from the bridge, ms (the bridge caps at
    /// 25 s).
    #[serde(default = "default_poll_timeout_ms")]
    pub poll_timeout_ms: u64,
    /// One-shot send deadline, ms.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// How long an undelivered spool row may live before it is dropped with
    /// an audit line, days.
    #[serde(default = "default_spool_retention_days")]
    pub spool_retention_days: u64,
}

fn default_bridge_url() -> String {
    DEFAULT_BRIDGE_URL.to_string()
}

fn default_poll_timeout_ms() -> u64 {
    DEFAULT_POLL_TIMEOUT.as_millis() as u64
}

fn default_request_timeout_ms() -> u64 {
    DEFAULT_REQUEST_TIMEOUT.as_millis() as u64
}

fn default_spool_retention_days() -> u64 {
    DEFAULT_SPOOL_RETENTION.as_secs() / (24 * 60 * 60)
}

/// A section that is structurally valid but fails closed at runtime config
/// construction (bad URL, empty allowlist, bad timing, …) or lacks the
/// env-only bridge token.
#[derive(Debug, thiserror::Error)]
pub enum DshSectionError {
    /// A configured `type: dsh` channel without `KIAN_DSH_BRIDGE_TOKEN`:
    /// the token is an assembly input (env-only) and never lives in
    /// `kian.yaml`.
    #[error(
        "superagent.channels `{channel}` (type dsh) requires KIAN_DSH_BRIDGE_TOKEN in the environment — the bridge token never lives in kian.yaml"
    )]
    MissingToken { channel: String },
    /// The runtime config refused to assemble (bad URL, empty allowlist, bad
    /// timing, …).
    #[error("superagent.channels `{channel}` (type dsh): {source}")]
    Invalid {
        channel: String,
        #[source]
        source: DshError,
    },
}

impl DshSection {
    /// Converts to the adapter's runtime config. The bridge token is an
    /// assembly input (env-only): a configured `type: dsh` channel without
    /// `KIAN_DSH_BRIDGE_TOKEN` refuses startup — the token never lives in
    /// `kian.yaml` and is never logged.
    pub fn to_runtime(
        &self,
        name: &str,
        token: Option<String>,
    ) -> Result<DshConfig, DshSectionError> {
        let token = token
            .filter(|token| !token.trim().is_empty())
            .ok_or_else(|| DshSectionError::MissingToken {
                channel: name.to_string(),
            })?;
        let mut config = DshConfig::new(
            self.bridge_url.trim(),
            token,
            self.topics.clone(),
            self.state_dir.clone(),
        );
        config.poll_timeout = Duration::from_millis(self.poll_timeout_ms);
        config.poll_interval = DEFAULT_POLL_INTERVAL;
        config.request_timeout = Duration::from_millis(self.request_timeout_ms);
        config.spool_retention =
            Duration::from_secs(self.spool_retention_days.saturating_mul(24 * 60 * 60));
        config
            .validate()
            .map_err(|source| DshSectionError::Invalid {
                channel: name.to_string(),
                source,
            })
    }
}

/// Exposed so the host's assembly code and the tests agree on the deadline
/// the adapter derives from `poll_timeout_ms`.
pub fn poll_deadline(poll_timeout: Duration) -> Duration {
    poll_timeout + POLL_DEADLINE_GRACE
}
