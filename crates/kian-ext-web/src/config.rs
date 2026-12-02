//! The `extensions.web:` entry (ADR-098): the web tools' host-side config.
//!
//! The kernel treats `extensions:` as opaque; this module is the host that
//! gives the kernel's first retired capability its config back. The shape is
//! the one the in-tree section had before it moved out (ADR-057), so a
//! deployment migrating to the extension host moves the block verbatim:
//!
//! ```yaml
//! extensions:
//!   web:
//!     base_url: https://api.deepseek.com
//!     api_key_env: DEEPSEEK_API_KEY
//!     timeout_ms: 30000
//!     search:
//!       max_results: 10
//!       need_content: false
//! ```

use serde::{Deserialize, Serialize};

use crate::{WebTools, WebToolsConfig};

/// The web tools' configuration, parsed from one `extensions.web:` entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebConfig {
    /// Provider origin. The adapter appends `/v1/tools/search` and
    /// `/v1/tools/fetch`.
    #[serde(default = "default_base_url")]
    pub base_url: String,
    /// Environment variable holding the provider key — read once, at host
    /// assembly; a missing value refuses boot (ADR-057 decision 2).
    #[serde(default = "default_api_key_env")]
    pub api_key_env: String,
    /// Per-request HTTP timeout, milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Search defaults (a call may override them within the closed range).
    #[serde(default)]
    pub search: WebSearchConfig,
}

impl WebConfig {
    /// Fail-closed shape check: a parseable http(s) origin, a positive
    /// timeout, a search page size inside the provider's documented 1–50
    /// range, and a named (non-blank) key env. The key **value** is checked
    /// by [`Self::api_key`] when the tools are built.
    pub fn validate(&self) -> Result<(), String> {
        let parsed = reqwest::Url::parse(&self.base_url)
            .map_err(|e| format!("web.base_url `{}` is not a valid URL: {e}", self.base_url))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
            return Err(format!(
                "web.base_url `{}` must be an absolute http(s) URL with a host",
                self.base_url
            ));
        }
        if self.timeout_ms == 0 {
            return Err("web.timeout_ms must be > 0".into());
        }
        if self.api_key_env.trim().is_empty() {
            return Err("web.api_key_env must not be blank".into());
        }
        if !(1..=50).contains(&self.search.max_results) {
            return Err(format!(
                "web.search.max_results must be between 1 and 50 (got {})",
                self.search.max_results
            ));
        }
        Ok(())
    }

    /// Reads the provider key from the configured env name, fail-closed.
    pub fn api_key(&self) -> Result<String, String> {
        let key = std::env::var(&self.api_key_env).map_err(|_| {
            format!(
                "web.api_key_env `{}` is not set — the client-side web tools need a provider key",
                self.api_key_env
            )
        })?;
        if key.trim().is_empty() {
            return Err(format!(
                "web.api_key_env `{}` is set but empty",
                self.api_key_env
            ));
        }
        Ok(key)
    }

    /// Builds the provider this entry configures (validating first).
    pub fn tools(&self) -> Result<WebTools, String> {
        self.validate()?;
        let api_key = self.api_key()?;
        WebTools::new(WebToolsConfig {
            base_url: self.base_url.clone(),
            api_key,
            timeout_ms: self.timeout_ms,
            max_results: self.search.max_results,
            need_content: self.search.need_content,
        })
        .map_err(|e| e.to_string())
    }
}

/// The `web.search:` sub-section: defaults a `web_search` call inherits when
/// it omits `count` / `need_content`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebSearchConfig {
    /// Default result page size (1–50; the tool may override it).
    #[serde(default = "default_max_results")]
    pub max_results: u64,
    /// Default whether each result carries its extracted page content.
    #[serde(default)]
    pub need_content: bool,
}

impl Default for WebSearchConfig {
    fn default() -> Self {
        Self {
            max_results: default_max_results(),
            need_content: false,
        }
    }
}

fn default_base_url() -> String {
    "https://api.deepseek.com".into()
}
fn default_api_key_env() -> String {
    "DEEPSEEK_API_KEY".into()
}
fn default_timeout_ms() -> u64 {
    30_000
}
fn default_max_results() -> u64 {
    10
}

/// Builds the web tools from one `extensions.web:` entry.
pub fn tools_from_value(value: &serde_yaml::Value) -> Result<WebTools, String> {
    let config: WebConfig = serde_yaml::from_value(value.clone())
        .map_err(|e| format!("cannot parse the web entry: {e}"))?;
    config.tools()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_retired_section_shape_still_parses() {
        let value: serde_yaml::Value = serde_yaml::from_str("web: {}\n").unwrap();
        let config: WebConfig = serde_yaml::from_value(value["web"].clone()).unwrap();
        assert_eq!(config.base_url, "https://api.deepseek.com");
        assert_eq!(config.api_key_env, "DEEPSEEK_API_KEY");
        assert_eq!(config.timeout_ms, 30_000);
        assert_eq!(config.search.max_results, 10);
        assert!(!config.search.need_content);
    }

    #[test]
    fn misconfigurations_are_refused() {
        let mut config = WebConfig {
            base_url: "api.deepseek.com".into(),
            ..WebConfig::default_for_tests()
        };
        assert!(config.validate().unwrap_err().contains("web.base_url"));
        config.base_url = "ftp://api.deepseek.com".into();
        assert!(config.validate().unwrap_err().contains("absolute http(s)"));
        config.base_url = "https://api.deepseek.com".into();
        config.timeout_ms = 0;
        assert!(config.validate().unwrap_err().contains("web.timeout_ms"));
        config.timeout_ms = 30_000;
        config.search.max_results = 0;
        assert!(config.validate().unwrap_err().contains("max_results"));
        config.search.max_results = 10;
        config.api_key_env = "  ".into();
        assert!(config.validate().unwrap_err().contains("api_key_env"));
    }

    #[test]
    fn a_missing_provider_key_refuses_to_build() {
        let value: serde_yaml::Value =
            serde_yaml::from_str("api_key_env: KIAN_EXT_WEB_TEST_MISSING_KEY\n").unwrap();
        let Err(err) = tools_from_value(&value) else {
            panic!("a missing provider key must refuse to build the tools");
        };
        assert!(err.contains("not set"), "{err}");
    }

    impl WebConfig {
        fn default_for_tests() -> Self {
            Self {
                base_url: default_base_url(),
                api_key_env: default_api_key_env(),
                timeout_ms: default_timeout_ms(),
                search: WebSearchConfig::default(),
            }
        }
    }
}
