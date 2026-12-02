//! Channel transports contributed by this host (ADR-100/101/102).
//!
//! The kernel keeps channel *semantics* (admission, dedupe, receipts, the
//! outbox, routing); this crate keeps the per-platform *transport*. A
//! translation unit below turns one opaque `superagent.channels.<name>:`
//! section into an adapter, using only [`kian_abi`] seams.

use std::collections::BTreeMap;
use std::sync::Arc;

use kian_abi::seams::ChannelAdapter;
use kian_cli::config::ServeConfig;
use kian_cli::server::ServeError;

/// The Feishu/Lark app id, read from the environment (never kian.yaml).
pub const LARK_APP_ID_ENV: &str = "KIAN_LARK_APP_ID";
/// The Feishu/Lark app secret, read from the environment (never kian.yaml).
pub const LARK_APP_SECRET_ENV: &str = "KIAN_LARK_APP_SECRET";

/// Build every contributed channel adapter from the config.
///
/// `env` is injected so the translation is testable without touching the
/// process environment. Unknown channel types are ignored: another host may
/// claim them, and the kernel fails closed on a declared name nobody claims.
pub fn adapters(
    config: &ServeConfig,
    env: impl Fn(&str) -> Option<String>,
) -> Result<BTreeMap<String, Arc<dyn ChannelAdapter>>, ServeError> {
    let mut adapters: BTreeMap<String, Arc<dyn ChannelAdapter>> = BTreeMap::new();
    let Some(superagent) = config.superagent.as_ref() else {
        return Ok(adapters);
    };
    for (name, channel) in &superagent.channels {
        if channel.channel_type != kian_ext_lark::LARK_CHANNEL_TYPE {
            continue;
        }
        let section = channel.extension.get("lark").ok_or_else(|| {
            ServeError::Assembly(format!(
                "superagent.channels `{name}` (type lark): the out-of-tree lark host owns the `lark:` section, and it is missing"
            ))
        })?;
        let section: kian_ext_lark::LarkSection =
            serde_yaml::from_value(section.clone()).map_err(|e| {
                ServeError::Assembly(format!("superagent.channels `{name}` (type lark): {e}"))
            })?;
        let runtime = section
            .to_runtime(name, env(LARK_APP_ID_ENV), env(LARK_APP_SECRET_ENV))
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        let adapter = kian_ext_lark::LarkChannel::new(name.clone(), runtime)
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        adapters.insert(name.clone(), Arc::new(adapter));
    }
    for (name, channel) in &superagent.channels {
        if channel.channel_type != kian_ext_wechat::WECHAT_CHANNEL_TYPE {
            continue;
        }
        let section = channel.extension.get("wechat").ok_or_else(|| {
            ServeError::Assembly(format!(
                "superagent.channels `{name}` (type wechat): the out-of-tree wechat host owns the `wechat:` section, and it is missing"
            ))
        })?;
        let section: kian_ext_wechat::config::WechatSection =
            serde_yaml::from_value(section.clone()).map_err(|e| {
                ServeError::Assembly(format!("superagent.channels `{name}` (type wechat): {e}"))
            })?;
        let runtime = section
            .to_runtime(name)
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        let adapter = kian_ext_wechat::WechatChannel::new(name.clone(), runtime)
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        adapters.insert(name.clone(), Arc::new(adapter));
    }
    Ok(adapters)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal config without the superagent bundle.
    const BARE: &str = r#"listen: "127.0.0.1:7331"
storage:
  sqlite: "/tmp/kian-ext-host-channels-test.sqlite"
agent:
  id: default
  model_slots:
    main:
      provider: openai
      model: gpt-test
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

    /// The superagent bundle pinned to mock providers, with the channel
    /// section substituted in and the subscription pinned to that channel.
    fn with_channels(channel: &str) -> ServeConfig {
        with_named_channel("lark", channel)
    }

    fn with_named_channel(name: &str, channel: &str) -> ServeConfig {
        let yaml = format!(
            r#"{BARE}plugins: ["openai-compat", "local-tools", "superagent"]
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: openai
        model: gpt-router
    tools: ["reply"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: openai
        model: gpt-worker
    tools: ["fs_read"]
superagent:
  router:
    session_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    agent: router
    slot: router
  worker:
    agent: worker
  subscriptions:
    - channel: {name}
      match: always
      route: router
  channels:
{channel}"#
        );
        ServeConfig::parse(&yaml).expect("config parses")
    }

    fn lark_env(name: &str) -> Option<String> {
        match name {
            LARK_APP_ID_ENV => Some("app-id".into()),
            LARK_APP_SECRET_ENV => Some("app-secret".into()),
            _ => None,
        }
    }

    #[test]
    fn one_lark_channel_becomes_one_adapter() {
        let config = with_channels(
            r#"    lark:
      type: lark
      lark:
        topics:
          chat-1: ops
"#,
        );
        let adapters = adapters(&config, lark_env).expect("a complete lark section builds");
        assert_eq!(adapters.len(), 1);
        assert!(!adapters["lark"].supports_delivery_idempotency());
    }

    #[test]
    fn a_missing_lark_section_refuses_boot() {
        let config = with_channels("    lark:\n      type: lark\n");
        let Err(err) = adapters(&config, lark_env) else {
            panic!("a lark channel without its section must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("the `lark:` section"), "{err}");
    }

    #[test]
    fn missing_credentials_refuse_boot() {
        let config = with_channels(
            r#"    lark:
      type: lark
      lark:
        topics:
          chat-1: ops
"#,
        );
        let Err(err) = adapters(&config, |_| None) else {
            panic!("lark credentials are env-only and must fail closed");
        };
        let err = err.to_string();
        assert!(err.contains(LARK_APP_ID_ENV), "{err}");
    }

    #[test]
    fn an_absent_superagent_bundle_contributes_nothing() {
        let config = ServeConfig::parse(BARE).expect("config parses");
        let adapters = adapters(&config, lark_env).expect("no superagent, no adapters");
        assert!(adapters.is_empty());
    }

    fn write_wechat_credentials() -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kian-ext-wechat-creds-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("credentials.json");
        kian_ext_wechat::credentials::save(
            &path,
            &kian_ext_wechat::credentials::WechatCredentials::new(
                "https://ilinkai.weixin.qq.com",
                "fake-bot-token-1",
                "fake-bot-1",
                "fake-user-1",
                1730000000000,
            ),
        )
        .expect("write credential fixture");
        path
    }

    fn wechat_channel_yaml(credentials: &std::path::Path) -> String {
        format!(
            "    wechat:\n      type: wechat\n      wechat:\n        api_base: \"http://127.0.0.1:9\"\n        credentials_file: \"{}\"\n        topics:\n          user-1: wechat\n",
            credentials.display()
        )
    }

    #[test]
    fn one_wechat_channel_becomes_one_adapter() {
        let credentials = write_wechat_credentials();
        let config = with_named_channel("wechat", &wechat_channel_yaml(&credentials));
        let adapters = adapters(&config, |_| None).expect("a complete wechat section builds");
        assert_eq!(adapters.len(), 1);
        assert!(!adapters["wechat"].supports_delivery_idempotency());
    }

    #[test]
    fn a_missing_wechat_section_refuses_boot() {
        let config = with_named_channel("wechat", "    wechat:\n      type: wechat\n");
        let Err(err) = adapters(&config, |_| None) else {
            panic!("a wechat channel without its section must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("owns the `wechat:` section"), "{err}");
    }

    #[test]
    fn a_missing_wechat_credential_file_refuses_boot_naming_the_host_command() {
        let config = with_named_channel(
            "wechat",
            "    wechat:\n      type: wechat\n      wechat:\n        credentials_file: /nonexistent/c.json\n        topics: {u1: wechat}\n",
        );
        let Err(err) = adapters(&config, |_| None) else {
            panic!("a missing credential file must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("kian-ext-host wechat login"), "{err}");
    }
}
