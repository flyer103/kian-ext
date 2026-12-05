//! The bridge configuration file (~/.config/kian/dsh-bridge.json, mode 0600)
//! and its fail-closed validation (CHANNEL-DSH section 3.1).
//!
//! The bearer token is read from a separate 0600 file (the same secret the
//! adapter holds in KIAN_DSH_BRIDGE_TOKEN); a missing, blank, short, group- or
//! world-readable token file refuses startup rather than being silently
//! trusted. The listener must be loopback: the ABI has no TLS story because it
//! is never exposed off-host.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use thiserror::Error;

/// Config version this binary understands.
pub const CONFIG_VERSION: u32 = 1;

/// The token file must hold at least this many bytes (CHANNEL-DSH section 3.1).
pub const MIN_TOKEN_BYTES: usize = 32;

/// max_text_bytes default (CHANNEL-DSH section 3.1).
pub const DEFAULT_MAX_TEXT_BYTES: u64 = 65_536;

/// Retention defaults (CHANNEL-DSH section 3.1).
pub const DEFAULT_IN_DAYS: u32 = 7;
pub const DEFAULT_OUT_DAYS: u32 = 30;
pub const DEFAULT_MAX_ROWS_PER_DIRECTION: u32 = 5_000;

/// The bridge config file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    #[serde(default = "default_version")]
    pub version: u32,
    /// host:port; loopback only.
    pub listen: String,
    /// Path to the one-line bearer token file (0600, at least 32 bytes).
    pub token_file: String,
    /// Durable bridge state (bridge.db and generation).
    pub state_dir: String,
    /// The conversations this bridge may carry. Exact-match allowlist.
    pub conversations: Vec<String>,
    #[serde(default = "default_max_text_bytes")]
    pub max_text_bytes: u64,
    #[serde(default)]
    pub retention: RetentionConfig,
}

const fn default_version() -> u32 {
    CONFIG_VERSION
}

const fn default_max_text_bytes() -> u64 {
    DEFAULT_MAX_TEXT_BYTES
}

/// The retention block.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    #[serde(default = "default_in_days")]
    pub in_days: u32,
    #[serde(default = "default_out_days")]
    pub out_days: u32,
    #[serde(default = "default_max_rows_per_direction")]
    pub max_rows_per_direction: u32,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            in_days: default_in_days(),
            out_days: default_out_days(),
            max_rows_per_direction: default_max_rows_per_direction(),
        }
    }
}

const fn default_in_days() -> u32 {
    DEFAULT_IN_DAYS
}

const fn default_out_days() -> u32 {
    DEFAULT_OUT_DAYS
}

const fn default_max_rows_per_direction() -> u32 {
    DEFAULT_MAX_ROWS_PER_DIRECTION
}

/// The validated retention policy the store applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    pub in_days: u32,
    pub out_days: u32,
    pub max_rows_per_direction: u32,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            in_days: DEFAULT_IN_DAYS,
            out_days: DEFAULT_OUT_DAYS,
            max_rows_per_direction: DEFAULT_MAX_ROWS_PER_DIRECTION,
        }
    }
}

impl Retention {
    /// The age cutoff for in rows, in epoch milliseconds.
    #[must_use]
    pub fn in_cutoff_ms(self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(i64::from(self.in_days) * 86_400_000)
    }

    /// The age cutoff for out rows, in epoch milliseconds.
    #[must_use]
    pub fn out_cutoff_ms(self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(i64::from(self.out_days) * 86_400_000)
    }
}

/// A validated bridge config (paths expanded, token loaded, loopback enforced).
#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub listen: SocketAddr,
    pub token: String,
    pub state_dir: PathBuf,
    pub conversations: Vec<String>,
    pub max_text_bytes: usize,
    pub retention: Retention,
}

impl BridgeConfig {
    /// The database path inside state_dir (CHANNEL-DSH section 3.1).
    #[must_use]
    pub fn database_path(&self) -> PathBuf {
        self.state_dir.join("bridge.db")
    }

    /// Loads and validates the config file.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&text)
    }

    /// Validates an already-read config document.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let file: FileConfig = serde_json::from_str(text)?;
        if file.version != CONFIG_VERSION {
            return Err(ConfigError::Invalid(format!(
                "bridge config version {} is not supported (this bridge speaks version {CONFIG_VERSION})",
                file.version
            )));
        }
        let listen: SocketAddr = file.listen.trim().parse().map_err(|_| {
            ConfigError::Invalid(format!("listen {} is not a host:port address", file.listen))
        })?;
        if !listen.ip().is_loopback() {
            return Err(ConfigError::Invalid(format!(
                "listen {listen} is not loopback: the bridge must never be exposed off-host; use an SSH remote-forward (CHANNEL-DSH section 3.3)"
            )));
        }
        let token_file = expand(&file.token_file)
            .ok_or_else(|| ConfigError::Invalid("token_file must be a non-empty path".into()))?;
        let token = read_token(&token_file)?;
        let state_dir = expand(&file.state_dir)
            .ok_or_else(|| ConfigError::Invalid("state_dir must be a non-empty path".into()))?;
        let conversations = validate_conversations(&file.conversations)?;
        let max_text_bytes = usize::try_from(file.max_text_bytes).map_err(|_| {
            ConfigError::Invalid("max_text_bytes does not fit this platform".into())
        })?;
        if max_text_bytes == 0 {
            return Err(ConfigError::Invalid(
                "max_text_bytes must be greater than zero".into(),
            ));
        }
        if file.retention.in_days == 0 {
            return Err(ConfigError::Invalid(
                "retention.in_days must be greater than zero".into(),
            ));
        }
        if file.retention.out_days == 0 {
            return Err(ConfigError::Invalid(
                "retention.out_days must be greater than zero".into(),
            ));
        }
        if file.retention.max_rows_per_direction == 0 {
            return Err(ConfigError::Invalid(
                "retention.max_rows_per_direction must be greater than zero".into(),
            ));
        }
        Ok(Self {
            listen,
            token,
            state_dir,
            conversations,
            max_text_bytes,
            retention: Retention {
                in_days: file.retention.in_days,
                out_days: file.retention.out_days,
                max_rows_per_direction: file.retention.max_rows_per_direction,
            },
        })
    }
}

fn validate_conversations(raw: &[String]) -> Result<Vec<String>, ConfigError> {
    if raw.is_empty() {
        return Err(ConfigError::Invalid(
            "conversations must list at least one conversation".into(),
        ));
    }
    let mut conversations = Vec::with_capacity(raw.len());
    for conversation in raw {
        if conversation.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "conversations must not contain a blank name".into(),
            ));
        }
        if conversation.trim() != conversation {
            return Err(ConfigError::Invalid(
                "conversation names are matched exactly and must not carry surrounding whitespace"
                    .into(),
            ));
        }
        if conversations.iter().any(|known| known == conversation) {
            return Err(ConfigError::Invalid(format!(
                "conversation {conversation} is listed twice"
            )));
        }
        conversations.push(conversation.clone());
    }
    Ok(conversations)
}

/// Expands a leading tilde-slash against HOME (a launchd agent has no shell to
/// do it for us).
#[must_use]
pub fn expand(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        let home = std::env::var("HOME").ok()?;
        return Some(PathBuf::from(home).join(rest));
    }
    Some(PathBuf::from(trimmed))
}

/// Reads the bearer token, refusing a missing, blank, short or
/// group/world-readable token file.
fn read_token(path: &Path) -> Result<String, ConfigError> {
    let token = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err(ConfigError::Invalid(format!(
            "token file {} is blank; write the shared secret to it (openssl rand -hex 32 > path)",
            path.display()
        )));
    }
    if token.len() < MIN_TOKEN_BYTES {
        return Err(ConfigError::Invalid(format!(
            "token file {} must hold a token of at least {MIN_TOKEN_BYTES} bytes (openssl rand -hex 32 > path)",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .map_err(|source| ConfigError::Io {
                path: path.to_path_buf(),
                source,
            })?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            return Err(ConfigError::Invalid(format!(
                "token file {} is group/world-accessible (mode {:o}); chmod 600 it",
                path.display(),
                mode & 0o777
            )));
        }
    }
    Ok(token)
}

/// Every reason a config refuses startup.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read the bridge config {}: {source}", path.display())]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("malformed bridge config: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Invalid(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, body: &str, mode: u32) -> PathBuf {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        let mut file = std::fs::File::create(&path).expect("create");
        file.write_all(body.as_bytes()).expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("mode");
        path
    }

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kian-dsh-config-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn doc(dir: &Path, listen: &str, extra: serde_json::Value) -> String {
        let token = write(dir, "token", &"a".repeat(64), 0o600);
        let mut body = serde_json::json!({
            "version": 1,
            "listen": listen,
            "token_file": token.to_string_lossy(),
            "state_dir": dir.join("state").to_string_lossy(),
            "conversations": ["main"],
        });
        if let (Some(base), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                base.insert(key.clone(), value.clone());
            }
        }
        serde_json::to_string(&body).expect("json")
    }

    fn token_only_doc(dir: &Path, token_file: &Path) -> String {
        serde_json::json!({
            "version": 1,
            "listen": "127.0.0.1:7421",
            "token_file": token_file.to_string_lossy(),
            "state_dir": dir.join("state").to_string_lossy(),
            "conversations": ["main"],
        })
        .to_string()
    }

    #[test]
    fn a_loopback_config_loads_with_the_documented_defaults() {
        let dir = temp_dir();
        let config = BridgeConfig::parse(&doc(&dir, "127.0.0.1:7421", serde_json::json!({})))
            .expect("loads");
        assert_eq!(config.listen.to_string(), "127.0.0.1:7421");
        assert_eq!(config.token.len(), 64);
        assert_eq!(config.conversations, vec!["main".to_string()]);
        assert_eq!(config.max_text_bytes, 65_536);
        assert_eq!(config.retention, Retention::default());
        assert_eq!(config.database_path(), dir.join("state").join("bridge.db"));
    }

    #[test]
    fn a_non_loopback_listener_refuses() {
        let dir = temp_dir();
        let err = BridgeConfig::parse(&doc(&dir, "0.0.0.0:7421", serde_json::json!({})))
            .unwrap_err()
            .to_string();
        assert!(err.contains("not loopback"), "{err}");
    }

    #[test]
    fn a_world_readable_token_refuses() {
        let dir = temp_dir();
        let token = write(&dir, "token", &"a".repeat(64), 0o644);
        let err = BridgeConfig::parse(&token_only_doc(&dir, &token))
            .unwrap_err()
            .to_string();
        assert!(err.contains("group/world-accessible"), "{err}");
    }

    #[test]
    fn a_short_token_refuses() {
        let dir = temp_dir();
        let token = write(&dir, "token", &"a".repeat(MIN_TOKEN_BYTES - 1), 0o600);
        let err = BridgeConfig::parse(&token_only_doc(&dir, &token))
            .unwrap_err()
            .to_string();
        assert!(err.contains("at least 32 bytes"), "{err}");
    }

    #[test]
    fn a_blank_token_refuses() {
        let dir = temp_dir();
        let token = write(&dir, "token", "   ", 0o600);
        let err = BridgeConfig::parse(&token_only_doc(&dir, &token))
            .unwrap_err()
            .to_string();
        assert!(err.contains("blank"), "{err}");
    }

    #[test]
    fn a_missing_token_file_refuses() {
        let dir = temp_dir();
        let err = BridgeConfig::parse(&token_only_doc(&dir, &dir.join("missing.token")))
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot read the bridge config"), "{err}");
    }

    #[test]
    fn a_future_config_version_refuses() {
        let dir = temp_dir();
        let token = write(&dir, "token", &"a".repeat(64), 0o600);
        let mut body: serde_json::Value =
            serde_json::from_str(&token_only_doc(&dir, &token)).expect("json");
        body["version"] = serde_json::json!(2);
        let err = BridgeConfig::parse(&body.to_string())
            .unwrap_err()
            .to_string();
        assert!(err.contains("version 2 is not supported"), "{err}");
    }

    #[test]
    fn an_unknown_key_refuses() {
        let dir = temp_dir();
        let text = doc(&dir, "127.0.0.1:7421", serde_json::json!({ "tls": true }));
        let err = BridgeConfig::parse(&text).unwrap_err().to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn retention_and_text_caps_are_validated() {
        let dir = temp_dir();
        let zero_cap = doc(
            &dir,
            "127.0.0.1:7421",
            serde_json::json!({ "max_text_bytes": 0 }),
        );
        assert!(
            BridgeConfig::parse(&zero_cap)
                .unwrap_err()
                .to_string()
                .contains("max_text_bytes")
        );
        let zero_retention = doc(
            &dir,
            "127.0.0.1:7421",
            serde_json::json!({ "retention": {"in_days": 0} }),
        );
        assert!(
            BridgeConfig::parse(&zero_retention)
                .unwrap_err()
                .to_string()
                .contains("retention.in_days")
        );
        let empty_conversations = doc(
            &dir,
            "127.0.0.1:7421",
            serde_json::json!({ "conversations": [] }),
        );
        assert!(
            BridgeConfig::parse(&empty_conversations)
                .unwrap_err()
                .to_string()
                .contains("at least one conversation")
        );
        let duplicate_conversations = doc(
            &dir,
            "127.0.0.1:7421",
            serde_json::json!({ "conversations": ["main", "main"] }),
        );
        assert!(
            BridgeConfig::parse(&duplicate_conversations)
                .unwrap_err()
                .to_string()
                .contains("listed twice")
        );
    }

    #[test]
    fn expand_handles_home_and_absolute_paths() {
        let home = std::env::var("HOME").expect("HOME");
        assert_eq!(
            expand("~/x").expect("home").to_string_lossy(),
            format!("{home}/x")
        );
        assert_eq!(expand("/abs").expect("abs"), PathBuf::from("/abs"));
        assert_eq!(expand("  "), None);
    }

    #[test]
    fn retention_cutoffs_are_in_days() {
        let retention = Retention {
            in_days: 7,
            out_days: 30,
            max_rows_per_direction: 5_000,
        };
        let now = 1_000_000_000_000_i64;
        assert_eq!(retention.in_cutoff_ms(now), now - 7 * 86_400_000);
        assert_eq!(retention.out_cutoff_ms(now), now - 30 * 86_400_000);
    }
}
