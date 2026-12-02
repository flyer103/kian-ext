//! `kian-ext-host` — the out-of-tree composition root (ADR-098).
//!
//! The binary links the kernel's assembly crate (`kian-cli`) as a library,
//! hands [`Server::from_config_with`] its [`KianExtHost`], and owns `main`
//! and `serve`. The kernel binary itself carries no extension capability:
//! with this host, `extensions.web:` mounts `web_search` / `web_fetch`, a
//! `type: lark` channel is served by the lark transport, a `type: wechat`
//! channel by the WeChat iLink transport (whose QR login runs through
//! `kian-ext-host wechat login`) and a `type: imessage` channel by the
//! iMessage bridge transport (whose preflight is
//! `kian-ext-host imessage check`); without it those entries are inert
//! (ADR-098/100/101/102/103).

pub mod channels;
pub mod imessage_check;
pub mod wechat_login;

use std::sync::Arc;

use kian_abi::seams::ToolProvider;
use kian_cli::config::ServeConfig;
use kian_cli::host::{ChannelContribution, ExtensionHost};
use kian_cli::server::ServeError;

pub use imessage_check::ImessageCheckArgs;
pub use wechat_login::WechatLoginArgs;

/// The extension host: it gives the kernel's opaque entries their meaning
/// back — `extensions.web:` mounts the web tools (ADR-057's tools, out of the
/// kernel by ADR-098), and a `type: lark` / `type: wechat` channel gets its
/// transport (ADR-101/102).
pub struct KianExtHost;

impl ExtensionHost for KianExtHost {
    fn name(&self) -> &str {
        "kian-ext"
    }

    fn tools(&self, config: &ServeConfig) -> Result<Vec<Arc<dyn ToolProvider>>, ServeError> {
        let Some(value) = config.extensions.get("web") else {
            return Ok(Vec::new());
        };
        let tools = kian_ext_web::tools_from_value(value)
            .map_err(|e| ServeError::Assembly(format!("extensions.web: {e}")))?;
        Ok(vec![Arc::new(tools)])
    }

    fn channels(&self, config: &ServeConfig) -> Result<ChannelContribution, ServeError> {
        channels::contribution(config, |name| std::env::var(name).ok())
    }

    fn secret_env_names(&self) -> Vec<String> {
        vec![
            channels::LARK_APP_ID_ENV.to_string(),
            channels::LARK_APP_SECRET_ENV.to_string(),
            channels::IMESSAGE_TOKEN_ENV.to_string(),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal valid kernel config (the shape the kernel's own config tests
    /// use), so the host is exercised against the real parser.
    const VALID: &str = r#"listen: "127.0.0.1:7331"
storage:
  sqlite: "/tmp/kian-ext-host-test.sqlite"
agent:
  id: default
  model_slots:
    main:
      provider: openai
      model: gpt-test
      fallback:
        - provider: openai
          model: gpt-fallback
  tools: ["fs_read", "fs_write", "exec"]
  budgets:
    tokens: 100000
providers:
  openai:
    base_url: "http://127.0.0.1:9/v1"
    api_key_env: KIAN_API_KEY
drain:
  max_iterations: 8
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: rate_limited
      action: {backoff_retry: {delay_ms: 500}}
    - class: unknown
      action: fail
"#;

    #[test]
    fn an_absent_entry_contributes_nothing() {
        let config = ServeConfig::parse(VALID).expect("config parses");
        let tools = KianExtHost
            .tools(&config)
            .expect("a config without extensions is valid");
        assert!(tools.is_empty());
    }

    #[test]
    fn a_misconfigured_entry_refuses_boot() {
        let yaml = format!(
            "{}extensions:
  web:
    base_url: api.deepseek.com
",
            VALID
        );
        let config = ServeConfig::parse(&yaml).expect("config parses");
        let Err(err) = KianExtHost.tools(&config) else {
            panic!("a misconfigured web entry must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("extensions.web"), "{err}");
    }
}
