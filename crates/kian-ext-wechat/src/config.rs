//! The out-of-tree `superagent.channels.<name>.wechat:` section
//! (CHANNEL-WECHAT §7; ADR-102).
//!
//! The kernel keeps the channel semantics and the `ChannelAdapter` seam but
//! no longer owns this block: the extension host parses it and hands the
//! adapter its runtime config. Credentials stay out of the section — the bot
//! token is issued by the QR flow and lives only in the 0600 file at
//! `credentials_file`, written by `kian-ext-host wechat login`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{DEFAULT_API_BASE, WechatConfig, WechatError};

/// The YAML block a `type: wechat` channel carries under `wechat:`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WechatSection {
    /// iLink API base (overridable for private deployments and local mocks;
    /// must be an http(s) URL).
    #[serde(default = "default_api_base")]
    pub api_base: String,
    /// Path of the credential file written by `kian-ext-host wechat login`
    /// (required, fail-closed at serve assembly: a missing/unreadable/
    /// malformed file refuses startup naming the command).
    pub credentials_file: String,
    /// `from_user_id` → routing topic. The keys are exactly the senders the
    /// receive loop admits (the allowlist); at least one entry is required
    /// (fail-closed).
    pub topics: BTreeMap<String, String>,
    /// Client long-poll deadline, milliseconds (the server holds the request
    /// ~35 s; the client waits longer).
    #[serde(default = "default_poll_timeout_ms")]
    pub poll_timeout_ms: u64,
    /// Optional best-effort reply-token state file (ADR-026); defaults to
    /// `<credentials_file>.context-state.json`.
    #[serde(default)]
    pub context_state_file: Option<String>,
    /// How long a persisted reply token stays usable (default 1 h).
    #[serde(default = "default_context_ttl_ms")]
    pub context_ttl_ms: u64,
}

fn default_api_base() -> String {
    DEFAULT_API_BASE.to_string()
}

fn default_poll_timeout_ms() -> u64 {
    crate::DEFAULT_POLL_TIMEOUT.as_millis() as u64
}

fn default_context_ttl_ms() -> u64 {
    crate::context_state::DEFAULT_CONTEXT_TTL.as_millis() as u64
}

/// A section that is structurally valid but fails closed at runtime config
/// construction (bad URL, empty allowlist, missing credential file, …).
#[derive(Debug, thiserror::Error)]
pub enum WechatSectionError {
    #[error("superagent.channels `{channel}` (type wechat): {source}")]
    Invalid {
        channel: String,
        #[source]
        source: WechatError,
    },
}

impl WechatSection {
    /// Converts to the runtime config, fail-closed on the credential file: a
    /// missing/unreadable/malformed file is a startup error naming the login
    /// command (the operator action) — never a silent default, never a token
    /// in `kian.yaml`.
    pub fn to_runtime(&self, name: &str) -> Result<WechatConfig, WechatSectionError> {
        let mut config = WechatConfig::new(
            self.api_base.trim(),
            self.credentials_file.trim(),
            self.topics.clone(),
        );
        config.poll_timeout = std::time::Duration::from_millis(self.poll_timeout_ms);
        config.context_ttl = std::time::Duration::from_millis(self.context_ttl_ms);
        if let Some(path) = self
            .context_state_file
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            config.context_state_file = path.into();
        }
        config
            .validate()
            .map(|_| ())
            .map_err(|source| WechatSectionError::Invalid {
                channel: name.to_string(),
                source,
            })?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn section(yaml: &str) -> WechatSection {
        serde_yaml::from_str(yaml).expect("section parses")
    }

    #[test]
    fn the_section_is_deny_unknown_fields() {
        let err = serde_yaml::from_str::<WechatSection>(
            "credentials_file: /tmp/c.json\ntopics: {u1: t}\napi_base_typo: http://x\n",
        )
        .expect_err("an unknown field must fail closed");
        assert!(err.to_string().contains("api_base_typo"), "{err}");
    }

    #[test]
    fn defaults_are_the_contract_defaults() {
        let parsed = section("credentials_file: /tmp/c.json\ntopics: {u1: t}\n");
        assert_eq!(parsed.api_base, DEFAULT_API_BASE);
        assert_eq!(parsed.poll_timeout_ms, 45_000);
        assert_eq!(parsed.context_ttl_ms, 3_600_000);
        assert!(parsed.context_state_file.is_none());
    }

    #[test]
    fn a_missing_credential_file_fails_closed_naming_the_login_command() {
        let parsed = section("credentials_file: /nonexistent/c.json\ntopics: {u1: t}\n");
        let err = parsed.to_runtime("ops").expect_err("no credential file");
        let text = err.to_string();
        assert!(
            text.contains("superagent.channels `ops` (type wechat)"),
            "{text}"
        );
        assert!(text.contains("credential file"), "{text}");
    }

    #[test]
    fn a_degenerate_allowlist_fails_closed() {
        let parsed = section("credentials_file: /tmp/c.json\ntopics: {}\n");
        let err = parsed.to_runtime("ops").expect_err("empty topics");
        assert!(err.to_string().contains("at least one user id"), "{err}");
    }
}
