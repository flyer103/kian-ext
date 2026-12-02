//! `kian-ext-host` — the out-of-tree composition root (ADR-098).
//!
//! The binary links the kernel's assembly crate (`kian-cli`) as a library,
//! hands [`Server::from_config_with`] its [`KianExtHost`], and owns `main`
//! and `serve`. The kernel binary itself carries no extension capability:
//! with this host, `extensions.web:` mounts `web_search` / `web_fetch` and a
//! `type: lark` channel is served by the lark transport; without it those
//! entries are inert (ADR-098/100/101).

mod channels;

use std::process::ExitCode;
use std::sync::Arc;

use kian_abi::seams::ToolProvider;
use kian_cli::config::ServeConfig;
use kian_cli::host::{ChannelContribution, ExtensionHost};
use kian_cli::server::{ServeError, Server};

const USAGE: &str = "usage: kian-ext-host serve [--config <path>]";

/// The extension host: it gives the kernel's opaque entries their meaning
/// back — `extensions.web:` mounts the web tools (ADR-057's tools, out of the
/// kernel by ADR-098) and a `type: lark` channel gets its transport (ADR-101).
struct KianExtHost;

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
        let adapters = channels::adapters(config, |name| std::env::var(name).ok())?;
        Ok(ChannelContribution {
            adapters,
            ..ChannelContribution::default()
        })
    }

    fn secret_env_names(&self) -> Vec<String> {
        vec![
            channels::LARK_APP_ID_ENV.to_string(),
            channels::LARK_APP_SECRET_ENV.to_string(),
        ]
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("serve") => serve(&args[1..]),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn serve(args: &[String]) -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    let mut config_path = std::path::PathBuf::from("kian.yaml");
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--config" => match iter.next() {
                Some(p) => config_path = p.into(),
                None => {
                    eprintln!("kian-ext-host: --config requires a path\n{USAGE}");
                    return ExitCode::from(2);
                }
            },
            other => {
                eprintln!("kian-ext-host: unknown serve option `{other}`\n{USAGE}");
                return ExitCode::from(2);
            }
        }
    }

    let config = match ServeConfig::load(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("kian-ext-host: refusing to start — {e}");
            return ExitCode::from(2);
        }
    };
    let addr = match config.listen() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("kian-ext-host: refusing to start — {e}");
            return ExitCode::from(2);
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("kian-ext-host: cannot start async runtime: {e}");
            return ExitCode::from(1);
        }
    };

    runtime.block_on(async move {
        let server = match Server::from_config_with(config, Arc::new(KianExtHost)).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("kian-ext-host: refusing to start — {e}");
                std::process::exit(2);
            }
        };
        if let Err(e) = std::sync::Arc::new(server)
            .serve_with_shutdown(addr, kian_cli::host::shutdown_signal())
            .await
        {
            eprintln!("kian-ext-host: {e}");
            std::process::exit(1);
        }
    });
    ExitCode::SUCCESS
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
            "{}extensions:\n  web:\n    base_url: api.deepseek.com\n",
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
