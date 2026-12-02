//! The out-of-tree `superagent.channels.<name>.imessage:` section
//! (CHANNEL-IMESSAGE §7; ADR-103).
//!
//! The kernel keeps the channel semantics and the `ChannelAdapter` seam but
//! no longer owns this block: the extension host parses it and hands the
//! adapter its runtime config. The bridge token stays out of the section —
//! `KIAN_IMESSAGE_BRIDGE_TOKEN` is read from the environment at assembly
//! (the secrets discipline).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{ImessageAttachments, ImessageConfig, ImessageError, ImessageService};

/// The YAML block a `type: imessage` channel carries under `imessage:`
/// (CHANNEL-IMESSAGE §7): the macOS bridge base URL, the topic table that is
/// both allowlists, the service selector and the timing knobs. The bridge
/// token is deliberately absent: `KIAN_IMESSAGE_BRIDGE_TOKEN` is read at
/// assembly (the secrets discipline).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImessageSection {
    /// The macOS bridge base URL (`http(s)://`, loopback/tunnel).
    pub bridge_url: String,
    /// Handle → routing topic. The keys are the receive allowlist and
    /// the only handles a delivery may target.
    pub topics: BTreeMap<String, String>,
    /// Send service selection: `auto` | `imessage` (phase 1).
    #[serde(default = "default_imessage_service")]
    pub service: String,
    /// Client long-poll deadline, ms (above the bridge's 25 s hold).
    #[serde(default = "default_imessage_poll_timeout_ms")]
    pub poll_timeout_ms: u64,
    /// Long-poll hold requested from the bridge, ms (0 = short poll).
    #[serde(default = "default_imessage_wait_ms")]
    pub wait_ms: u64,
    /// One-shot send deadline, ms.
    #[serde(default = "default_imessage_send_timeout_ms")]
    pub send_timeout_ms: u64,
    /// Defensive split point for outbound text.
    #[serde(default = "default_imessage_max_send_chars")]
    pub max_send_chars: usize,
    /// Attachment handling: `metadata` (the default) projects
    /// name/type/size only and never calls the bridge's bytes route;
    /// `bytes` also fetches image/audio items so the media edge can
    /// turn them into transcripts, and requires a `media:` section
    /// (ADR-064).
    #[serde(default)]
    pub attachments: AttachmentMode,
    /// Outbound voice (ADR-067): `true` mounts the `reply_voice` tool
    /// on the channel and synthesizes each reply through the media edge
    /// before the adapter sends it — requires a `media:` section (with
    /// `artifacts:`), because the edge is what turns text into audio.
    /// `false` (the default) keeps the tool surface byte-identical.
    #[serde(default)]
    pub voice: bool,
}

/// `attachments: metadata | bytes` (ADR-064).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttachmentMode {
    #[default]
    Metadata,
    Bytes,
}

fn default_imessage_service() -> String {
    "auto".into()
}

fn default_imessage_poll_timeout_ms() -> u64 {
    crate::DEFAULT_POLL_TIMEOUT.as_millis() as u64
}

fn default_imessage_wait_ms() -> u64 {
    crate::DEFAULT_WAIT.as_millis() as u64
}

fn default_imessage_send_timeout_ms() -> u64 {
    crate::DEFAULT_SEND_TIMEOUT.as_millis() as u64
}

fn default_imessage_max_send_chars() -> usize {
    crate::SEND_SPLIT_CHARS
}

/// A section that is structurally valid but fails closed at runtime config
/// construction (bad URL, empty allowlist, bad timing, …) or lacks the
/// env-only bridge token.
#[derive(Debug, thiserror::Error)]
pub enum ImessageSectionError {
    /// A configured `type: imessage` channel without `KIAN_IMESSAGE_BRIDGE_TOKEN`:
    /// the token is an assembly input (env-only) and never lives in
    /// `kian.yaml`.
    #[error(
        "superagent.channels `{channel}` (type imessage) requires KIAN_IMESSAGE_BRIDGE_TOKEN in the environment — the bridge token never lives in kian.yaml"
    )]
    MissingToken { channel: String },
    /// The runtime config refused to assemble (bad URL, empty allowlist, bad
    /// service/timing/split, …).
    #[error("superagent.channels `{channel}` (type imessage): {source}")]
    Invalid {
        channel: String,
        #[source]
        source: ImessageError,
    },
}

impl ImessageSection {
    /// Converts to the adapter's runtime config. The bridge token is an
    /// assembly input (env-only): a configured `type: imessage` channel
    /// without `KIAN_IMESSAGE_BRIDGE_TOKEN` refuses startup — the token
    /// never lives in `kian.yaml` and is never logged.
    pub fn to_runtime(
        &self,
        name: &str,
        token: Option<String>,
    ) -> Result<ImessageConfig, ImessageSectionError> {
        let token = token.ok_or_else(|| ImessageSectionError::MissingToken {
            channel: name.to_string(),
        })?;
        let mut config = ImessageConfig::new(self.bridge_url.trim(), token, self.topics.clone());
        config.service = ImessageService::parse(&self.service).map_err(|source| {
            ImessageSectionError::Invalid {
                channel: name.to_string(),
                source,
            }
        })?;
        config.poll_timeout = std::time::Duration::from_millis(self.poll_timeout_ms);
        config.wait = std::time::Duration::from_millis(self.wait_ms);
        config.send_timeout = std::time::Duration::from_millis(self.send_timeout_ms);
        config.max_send_chars = self.max_send_chars;
        config.attachments = match self.attachments {
            AttachmentMode::Metadata => ImessageAttachments::Metadata,
            AttachmentMode::Bytes => ImessageAttachments::Bytes,
        };
        config
            .validate()
            .map_err(|source| ImessageSectionError::Invalid {
                channel: name.to_string(),
                source,
            })
    }
}
