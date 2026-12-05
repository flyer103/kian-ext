//! Channel transports contributed by this host (ADR-100/101/102/103).
//!
//! The kernel keeps channel *semantics* (admission, dedupe, receipts, the
//! outbox, routing); this crate keeps the per-platform *transport*. A
//! translation unit below turns one opaque `superagent.channels.<name>:`
//! section into an adapter, using only [`kian_abi`] seams.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kian_abi::seams::ChannelAdapter;
use kian_cli::config::ServeConfig;
use kian_cli::host::ChannelContribution;
use kian_cli::server::ServeError;

/// The Feishu/Lark app id, read from the environment (never kian.yaml).
pub const LARK_APP_ID_ENV: &str = "KIAN_LARK_APP_ID";
/// The Feishu/Lark app secret, read from the environment (never kian.yaml).
pub const LARK_APP_SECRET_ENV: &str = "KIAN_LARK_APP_SECRET";
/// The iMessage bridge token, read from the environment (never kian.yaml).
pub const IMESSAGE_TOKEN_ENV: &str = "KIAN_IMESSAGE_BRIDGE_TOKEN";
/// The DSH bridge token, read from the environment (never kian.yaml).
pub const DSH_TOKEN_ENV: &str = "KIAN_DSH_BRIDGE_TOKEN";

/// Build every contributed channel adapter from the config.
///
/// `env` is injected so the translation is testable without touching the
/// process environment. Unknown channel types are ignored: another host may
/// claim them, and the kernel fails closed on a declared name nobody claims.
pub fn contribution(
    config: &ServeConfig,
    env: impl Fn(&str) -> Option<String>,
) -> Result<ChannelContribution, ServeError> {
    let mut adapters: BTreeMap<String, Arc<dyn ChannelAdapter>> = BTreeMap::new();
    let mut voice: BTreeSet<String> = BTreeSet::new();
    let mut trusted: BTreeSet<String> = BTreeSet::new();
    let mut answer_types: BTreeSet<String> = BTreeSet::new();
    let Some(superagent) = config.superagent.as_ref() else {
        return Ok(ChannelContribution::default());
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
    for (name, channel) in &superagent.channels {
        if channel.channel_type != kian_ext_imessage::IMESSAGE_CHANNEL_TYPE {
            continue;
        }
        let section = channel.extension.get("imessage").ok_or_else(|| {
            ServeError::Assembly(format!(
                "superagent.channels `{name}` (type imessage): the out-of-tree imessage host owns the `imessage:` section, and it is missing"
            ))
        })?;
        let section: kian_ext_imessage::config::ImessageSection =
            serde_yaml::from_value(section.clone()).map_err(|e| {
                ServeError::Assembly(format!("superagent.channels `{name}` (type imessage): {e}"))
            })?;
        let runtime = section
            .to_runtime(name, env(IMESSAGE_TOKEN_ENV))
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        let adapter = kian_ext_imessage::ImessageChannel::new(name.clone(), runtime)
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        if section.voice {
            voice.insert(name.clone());
        }
        answer_types.insert(kian_ext_imessage::IMESSAGE_CHANNEL_TYPE.to_string());
        adapters.insert(name.clone(), Arc::new(adapter));
    }
    for (name, channel) in &superagent.channels {
        if channel.channel_type != kian_ext_dsh_channel::DSH_CHANNEL_TYPE {
            continue;
        }
        let section = channel.extension.get("dsh").ok_or_else(|| {
            ServeError::Assembly(format!(
                "superagent.channels `{name}` (type dsh): the out-of-tree dsh host owns the `dsh:` section, and it is missing"
            ))
        })?;
        let section: kian_ext_dsh_channel::DshSection = serde_yaml::from_value(section.clone())
            .map_err(|e| {
                ServeError::Assembly(format!("superagent.channels `{name}` (type dsh): {e}"))
            })?;
        let runtime = section
            .to_runtime(name, env(DSH_TOKEN_ENV))
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        let adapter = kian_ext_dsh_channel::DshChannel::new(name.clone(), runtime)
            .map_err(|e| ServeError::Assembly(e.to_string()))?;
        trusted.insert(name.clone());
        answer_types.insert(kian_ext_dsh_channel::DSH_CHANNEL_TYPE.to_string());
        adapters.insert(name.clone(), Arc::new(adapter));
    }
    Ok(ChannelContribution {
        adapters,
        trusted,
        voice,
        answer_types,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The adapter map the kernel would receive; voice/answer declarations
    /// are asserted separately through the full contribution.
    fn adapters(
        config: &ServeConfig,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<BTreeMap<String, Arc<dyn ChannelAdapter>>, ServeError> {
        contribution(config, env).map(|contribution| contribution.adapters)
    }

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

    fn imessage_channel_yaml() -> String {
        "    imessage:\n      type: imessage\n      imessage:\n        bridge_url: \"http://127.0.0.1:9\"\n        topics:\n          \"+14155551212\": imessage\n"
            .to_string()
    }

    fn imessage_env(name: &str) -> Option<String> {
        (name == IMESSAGE_TOKEN_ENV).then(|| "fake-bridge-token".to_string())
    }

    #[test]
    fn one_imessage_channel_becomes_one_adapter() {
        let config = with_named_channel("imessage", &imessage_channel_yaml());
        let contribution =
            contribution(&config, imessage_env).expect("a complete imessage section builds");
        assert_eq!(contribution.adapters.len(), 1);
        assert!(contribution.adapters["imessage"].supports_delivery_idempotency());
        assert!(contribution.voice.is_empty());
        assert!(contribution.answer_types.contains("imessage"));
    }

    #[test]
    fn a_voice_enabled_imessage_channel_opts_into_the_voice_edge() {
        let channel = imessage_channel_yaml()
            .replace("        topics:", "        voice: true\n        topics:");
        let config = with_named_channel("imessage", &channel);
        let contribution = contribution(&config, imessage_env).expect("the section builds");
        assert!(contribution.voice.contains("imessage"));
    }

    #[test]
    fn a_missing_imessage_section_refuses_boot() {
        let config = with_named_channel("imessage", "    imessage:\n      type: imessage\n");
        let Err(err) = adapters(&config, imessage_env) else {
            panic!("an imessage channel without its section must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("owns the `imessage:` section"), "{err}");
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

    fn dsh_channel_yaml() -> String {
        let state_dir =
            std::env::temp_dir().join(format!("kian-ext-dsh-channels-{}", uuid::Uuid::new_v4()));
        let state_dir = state_dir.display();
        format!(
            r#"    dsh:
      type: dsh
      dsh:
        bridge_url: "http://127.0.0.1:9"
        topics:
          main: dsh
        state_dir: "{state_dir}"
"#
        )
    }

    fn dsh_env(name: &str) -> Option<String> {
        (name == DSH_TOKEN_ENV).then(|| "fake-dsh-token".to_string())
    }

    #[test]
    fn one_dsh_channel_becomes_one_trusted_adapter() {
        let config = with_named_channel("dsh", &dsh_channel_yaml());
        let contribution = contribution(&config, dsh_env).expect("a complete dsh section builds");
        assert_eq!(contribution.adapters.len(), 1);
        assert!(contribution.adapters["dsh"].supports_delivery_idempotency());
        assert!(!contribution.adapters["dsh"].supports_media("text/plain"));
        assert!(contribution.voice.is_empty());
        assert!(contribution.trusted.contains("dsh"));
        assert!(contribution.answer_types.contains("dsh"));
    }

    #[test]
    fn a_missing_dsh_section_refuses_boot() {
        let config = with_named_channel("dsh", "    dsh:\n      type: dsh\n");
        let Err(err) = adapters(&config, dsh_env) else {
            panic!("a dsh channel without its section must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("owns the `dsh:` section"), "{err}");
    }

    #[test]
    fn a_missing_dsh_token_refuses_boot() {
        let config = with_named_channel("dsh", &dsh_channel_yaml());
        let Err(err) = adapters(&config, |_| None) else {
            panic!("the dsh bridge token is env-only and must fail closed");
        };
        let err = err.to_string();
        assert!(err.contains(DSH_TOKEN_ENV), "{err}");
    }
}
