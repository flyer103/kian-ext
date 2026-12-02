//! The `media:` section the extension host parses (ADR-061, ADR-104).
//!
//! The kernel's config parser keeps the `media:` key opaque: presence still
//! gates `superagent.shaping.vision` at boot, but the shape is this section,
//! parsed fail-closed by the host that owns the media tools. Defaults, the
//! provider key environment variable and the closed synthesis-format set are
//! the transport's contract, not the kernel's.

use serde::{Deserialize, Serialize};

use crate::{MediaToolsConfig, SPEECH_FORMATS};

/// Default provider origin; the adapter appends `/v1/tools/ocr`,
/// `/v1/tools/transcribe` and `/v1/tools/synthesize`.
pub const DEFAULT_BASE_URL: &str = "https://api.deepseek.com";
/// Default environment variable holding the provider key.
pub const DEFAULT_API_KEY_ENV: &str = "DEEPSEEK_API_KEY";
/// Default per-request HTTP timeout.
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
/// Default largest artifact the adapter sends in one request (25 MiB).
pub const DEFAULT_MAX_INPUT_BYTES: u64 = 25 * 1024 * 1024;
/// Default synthesis container.
pub const DEFAULT_FORMAT: &str = "mp3";

/// The host-owned `media:` section: the ADR-061 client-side media tools.
///
/// ```yaml
/// media:
///   base_url: https://api.deepseek.com
///   api_key_env: DEEPSEEK_API_KEY
///   timeout_ms: 30000
///   max_input_bytes: 26214400
///   default_voice: alloy
///   default_format: mp3
/// ```
///
/// Absent = media tools off. Present requires an `artifacts:` section in the
/// kernel config: the input bytes and the synthesized speech both live in
/// the content-addressed store.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSection {
    /// Provider origin. The adapter appends `/v1/tools/ocr`,
    /// `/v1/tools/transcribe` and `/v1/tools/synthesize`.
    #[serde(default = "default_base_url")]
    pub base_url: String,
    /// Environment variable holding the provider key, read at assembly; a
    /// missing value refuses boot (ADR-061 decision 2).
    #[serde(default = "default_api_key_env")]
    pub api_key_env: String,
    /// Per-request HTTP timeout, milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Largest artifact the adapter will send in one request, bytes.
    #[serde(default = "default_max_input_bytes")]
    pub max_input_bytes: u64,
    /// Default voice for `speech_synthesize` when a call omits one.
    #[serde(default)]
    pub default_voice: Option<String>,
    /// Default synthesis container: mp3, wav or pcm (closed set).
    #[serde(default = "default_format")]
    pub default_format: String,
}

#[derive(Debug, thiserror::Error)]
pub enum MediaSectionError {
    /// The configured provider-key environment variable is absent.
    #[error("{0}")]
    MissingKey(String),
    /// The section itself is invalid.
    #[error("{0}")]
    Invalid(String),
}

impl MediaSection {
    /// The environment variable the host reads the provider key from.
    #[must_use]
    pub fn api_key_env_name(&self) -> &str {
        self.api_key_env.trim()
    }

    /// Validates the section and resolves the provider key into an
    /// assembly-time [`MediaToolsConfig`]. `api_key` is the value the host
    /// read from [`Self::api_key_env_name`]; `None` means the variable was
    /// absent.
    pub fn to_runtime(
        &self,
        api_key: Option<String>,
    ) -> Result<MediaToolsConfig, MediaSectionError> {
        let env_name = self.api_key_env_name();
        if env_name.is_empty() {
            return Err(MediaSectionError::Invalid(
                "media.api_key_env must not be blank".to_string(),
            ));
        }
        let api_key = match api_key {
            Some(key) if !key.trim().is_empty() => key,
            Some(_) => {
                return Err(MediaSectionError::Invalid(format!(
                    "media.api_key_env {env_name} is set but empty"
                )));
            }
            None => {
                return Err(MediaSectionError::MissingKey(format!(
                    "media.api_key_env {env_name} is not set - the client-side media tools need a provider key"
                )));
            }
        };
        let parsed = reqwest::Url::parse(&self.base_url).map_err(|error| {
            MediaSectionError::Invalid(format!(
                "media.base_url {} is not a valid URL: {error}",
                self.base_url
            ))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
            return Err(MediaSectionError::Invalid(format!(
                "media.base_url {} must be an absolute http(s) URL with a host",
                self.base_url
            )));
        }
        if self.timeout_ms == 0 {
            return Err(MediaSectionError::Invalid(
                "media.timeout_ms must be > 0".to_string(),
            ));
        }
        if self.max_input_bytes == 0 {
            return Err(MediaSectionError::Invalid(
                "media.max_input_bytes must be > 0 (a zero bound refuses every artifact)"
                    .to_string(),
            ));
        }
        let format = self.default_format.trim().to_ascii_lowercase();
        if !SPEECH_FORMATS.contains(&format.as_str()) {
            return Err(MediaSectionError::Invalid(format!(
                "media.default_format {} is not a supported synthesis container (known: {})",
                self.default_format,
                SPEECH_FORMATS.join(", ")
            )));
        }
        Ok(MediaToolsConfig {
            base_url: self.base_url.clone(),
            api_key,
            timeout_ms: self.timeout_ms,
            max_input_bytes: self.max_input_bytes,
            default_voice: self.default_voice.clone(),
            default_format: self.default_format.clone(),
        })
    }
}

fn default_base_url() -> String {
    DEFAULT_BASE_URL.to_string()
}
fn default_api_key_env() -> String {
    DEFAULT_API_KEY_ENV.to_string()
}
fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}
fn default_max_input_bytes() -> u64 {
    DEFAULT_MAX_INPUT_BYTES
}
fn default_format() -> String {
    DEFAULT_FORMAT.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> MediaSection {
        serde_yaml::from_str(yaml).expect("media section parses")
    }

    #[test]
    fn an_empty_section_takes_every_default() {
        let section = parse("{}");
        assert_eq!(section.base_url, DEFAULT_BASE_URL);
        assert_eq!(section.api_key_env, DEFAULT_API_KEY_ENV);
        assert_eq!(section.timeout_ms, DEFAULT_TIMEOUT_MS);
        assert_eq!(section.max_input_bytes, DEFAULT_MAX_INPUT_BYTES);
        assert!(section.default_voice.is_none());
        assert_eq!(section.default_format, DEFAULT_FORMAT);
        let runtime = section.to_runtime(Some("secret".into())).expect("runtime");
        assert_eq!(runtime.api_key, "secret");
        assert_eq!(runtime.default_format, "mp3");
    }

    #[test]
    fn a_missing_key_environment_value_refuses_and_names_the_variable() {
        let section = parse("api_key_env: MY_MEDIA_KEY");
        let error = section.to_runtime(None).expect_err("missing key refuses");
        assert!(matches!(error, MediaSectionError::MissingKey(_)));
        assert!(error.to_string().contains("MY_MEDIA_KEY"));
    }

    #[test]
    fn a_blank_key_environment_value_refuses() {
        let section = parse("{}");
        let error = section
            .to_runtime(Some("   ".into()))
            .expect_err("blank key refuses");
        assert!(error.to_string().contains("is set but empty"));
    }

    #[test]
    fn misconfigurations_refuse_fail_closed() {
        let cases = [
            ("base_url: api.deepseek.com", "media.base_url"),
            ("base_url: ftp://api.deepseek.com", "media.base_url"),
            ("timeout_ms: 0", "media.timeout_ms"),
            ("api_key_env: '  '", "media.api_key_env"),
            ("max_input_bytes: 0", "media.max_input_bytes"),
            ("default_format: flac", "media.default_format"),
        ];
        for (yaml, expected) in cases {
            let error = parse(yaml)
                .to_runtime(Some("secret".into()))
                .expect_err("misconfiguration refuses");
            assert!(error.to_string().contains(expected), "{yaml}: {error}");
        }
    }

    #[test]
    fn unknown_keys_are_refused() {
        let error = serde_yaml::from_str::<MediaSection>("base_ur: https://example.com")
            .expect_err("a typo is refused");
        assert!(error.to_string().contains("unknown field"), "{error}");
    }
}
