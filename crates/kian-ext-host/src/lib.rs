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
//! (ADR-098/100/101/102/103/104).

pub mod capture;
pub mod channels;
pub mod dsh_check;
pub mod harnesses;
pub mod imessage_check;
pub mod wechat_login;

use std::sync::Arc;

use kian_abi::seams::ToolProvider;
use kian_cli::config::ServeConfig;
use kian_cli::host::{ChannelContribution, ExtensionHost};
use kian_cli::server::ServeError;

pub use dsh_check::DshCheckArgs;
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

    /// The named harness bridges (ADR-119): the kernel resolves the
    /// `superagent.harness.*` sections into adapter-neutral launch plans and
    /// keeps the selection and marker bytes; the host owns the drivers.
    fn harnesses(
        &self,
        config: &ServeConfig,
        hooks: &kian_plugin::hooks::HookBus,
    ) -> Result<kian_cli::host::HarnessContribution, ServeError> {
        harnesses::contribution(config, hooks)
    }

    /// The media tools take a dedicated contribution point: the kernel
    /// builds the artifact store after tools(), so the store is handed in
    /// here (ADR-104). A section that does not parse is a boot failure.
    fn media(
        &self,
        config: &ServeConfig,
        artifacts: Arc<kian_store::ArtifactStore>,
    ) -> Result<Option<Arc<dyn ToolProvider>>, ServeError> {
        let Some(value) = config.media.as_ref() else {
            return Ok(None);
        };
        let section = media_section(value)?;
        let api_key = std::env::var(section.api_key_env_name()).ok();
        let runtime = section
            .to_runtime(api_key)
            .map_err(|e| ServeError::Assembly(format!("media: {e}")))?;
        let tools = kian_ext_media::MediaTools::new(runtime, artifacts)
            .map_err(|e| ServeError::Assembly(format!("media: {e}")))?;
        Ok(Some(Arc::new(tools)))
    }

    fn secret_env_names(&self, config: &ServeConfig) -> Vec<String> {
        let mut names = vec![
            channels::LARK_APP_ID_ENV.to_string(),
            channels::LARK_APP_SECRET_ENV.to_string(),
            channels::IMESSAGE_TOKEN_ENV.to_string(),
            channels::DSH_TOKEN_ENV.to_string(),
        ];
        if let Some(value) = config.media.as_ref() {
            if let Ok(section) = media_section(value) {
                names.push(section.api_key_env_name().to_string());
            }
        }
        names
    }

    /// The host-owned bundle assembly (ADR-112/113): a superagent: config served
    /// through this composition root boots the reference bundle, exactly as the
    /// in-tree kian binary does.
    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, kian_cli::server::ServeError>,
    > {
        Box::pin(kian_bundle::assembly::assemble(input))
    }
}

/// One parsed media: section (ADR-104).
fn media_section(value: &serde_yaml::Value) -> Result<kian_ext_media::MediaSection, ServeError> {
    serde_yaml::from_value(value.clone()).map_err(|e| ServeError::Assembly(format!("media: {e}")))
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

#[cfg(test)]
mod media_contribution_tests {
    use super::*;

    /// VALID is private to the other test module; repeat the minimal shape.
    const VALID: &str = r#"listen: "127.0.0.1:7331"
storage:
  sqlite: "/tmp/kian-ext-host-media-unit.sqlite"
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

    fn artifacts() -> Arc<kian_store::ArtifactStore> {
        let dir =
            std::env::temp_dir().join(format!("kian-ext-host-media-unit-{}", uuid::Uuid::new_v4()));
        Arc::new(kian_store::ArtifactStore::open(dir).expect("artifact store"))
    }

    #[test]
    fn an_absent_media_section_contributes_nothing() {
        let config = ServeConfig::parse(VALID).expect("config parses");
        assert!(
            KianExtHost
                .media(&config, artifacts())
                .expect("no media means no failure")
                .is_none()
        );
        assert!(
            !KianExtHost
                .secret_env_names(&config)
                .iter()
                .any(|name| name == "DEEPSEEK_API_KEY"),
            "the default media key must not enter the redactor when no media section exists"
        );
    }

    #[test]
    fn a_media_section_becomes_the_three_tools() {
        const KEY: &str = "KIAN_EXT_MEDIA_UNIT_KEY";
        unsafe { std::env::set_var(KEY, "unit-key") };
        let yaml = format!(
            "{}media:
  base_url: http://127.0.0.1:9
  api_key_env: {}
",
            VALID, KEY
        );
        let config = ServeConfig::parse(&yaml).expect("config parses");
        let tools = KianExtHost
            .media(&config, artifacts())
            .expect("a valid media section assembles")
            .expect("media tools are contributed");
        let mut names: Vec<String> = tools.schemas().iter().map(|s| s.name.clone()).collect();
        names.sort();
        assert_eq!(
            names,
            ["audio_transcribe", "image_ocr", "speech_synthesize"]
        );
        assert!(
            KianExtHost
                .secret_env_names(&config)
                .iter()
                .any(|name| name == KEY),
            "the media key must enter the redactor"
        );
        unsafe { std::env::remove_var(KEY) };
    }

    #[test]
    fn a_media_section_without_its_key_refuses_boot() {
        const KEY: &str = "KIAN_EXT_MEDIA_UNIT_UNSET_KEY";
        unsafe { std::env::remove_var(KEY) };
        let yaml = format!(
            "{}media:
  api_key_env: {}
",
            VALID, KEY
        );
        let config = ServeConfig::parse(&yaml).expect("config parses");
        let Err(err) = KianExtHost.media(&config, artifacts()) else {
            panic!("a media section without its key must refuse boot");
        };
        let err = err.to_string();
        assert!(err.contains("media:"), "{err}");
        assert!(err.contains(KEY), "{err}");
    }

    #[test]
    fn a_malformed_media_section_refuses_boot() {
        let yaml = format!(
            "{}media: 5
",
            VALID
        );
        let config = ServeConfig::parse(&yaml).expect("config parses");
        let Err(err) = KianExtHost.media(&config, artifacts()) else {
            panic!("a malformed media section must refuse boot");
        };
        assert!(err.to_string().contains("media:"), "{err}");
    }
}

#[cfg(test)]
mod harness_contribution_tests {
    use super::*;

    /// A full superagent config (router + worker + one mock channel), so the
    /// kernel grammar and the harness validation run for real.
    const VALID: &str = r#"listen: "127.0.0.1:7331"
storage:
  sqlite: "/tmp/kian-ext-host-harness-unit.sqlite"
agent:
  id: default
  model_slots:
    main:
      provider: openai
      model: gpt-test
  tools: ["fs_read"]
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: openai
        model: gpt-router
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: openai
        model: gpt-worker
    tools: ["fs_read", "fs_write", "exec"]
superagent:
  router:
    session_id: "11111111-1111-1111-1111-111111111111"
    agent: router
    slot: router
  worker:
    agent: worker
    pinned_version: 7
  subscriptions:
    - channel: mock-im
      match: always
      route: router
  channels:
    mock-im:
      type: mock-im
providers:
  openai:
    base_url: "http://127.0.0.1:9/v1"
    api_key_env: KIAN_API_KEY
plugins: ["openai-compat", "local-tools", "superagent"]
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

    fn host_contribution(yaml: &str) -> kian_cli::host::HarnessContribution {
        let config = ServeConfig::parse(yaml).expect("config parses");
        KianExtHost
            .harnesses(&config, &kian_plugin::hooks::HookBus::new())
            .expect("a valid harness section assembles")
    }

    #[test]
    fn no_harness_section_contributes_nothing() {
        assert!(host_contribution(VALID).drivers.is_empty());
    }

    #[test]
    fn a_declared_claude_harness_becomes_one_named_driver() {
        let yaml = VALID.replace(
            "superagent:\n",
            "superagent:\n  harness:\n    claude:\n      command: /usr/bin/true\n",
        );
        let contributed = host_contribution(&yaml);
        assert_eq!(
            contributed.drivers.keys().cloned().collect::<Vec<_>>(),
            vec!["claude".to_owned()]
        );
    }

    #[test]
    fn a_declared_codex_harness_becomes_one_named_driver() {
        let yaml = VALID.replace(
            "superagent:\n",
            "superagent:\n  harness:\n    codex:\n      command: /usr/bin/true\n",
        );
        let contributed = host_contribution(&yaml);
        assert_eq!(
            contributed.drivers.keys().cloned().collect::<Vec<_>>(),
            vec!["codex".to_owned()]
        );
    }
}
