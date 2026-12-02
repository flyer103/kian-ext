//! `kian-ext-host` — the out-of-tree composition root's CLI (ADR-098).
//!
//! `serve` hands the kernel's assembly crate this host's [`KianExtHost`]
//! (see the library half); `wechat login` runs the out-of-tree transport's
//! QR credential flow (ADR-102). The kernel binary itself carries no
//! extension capability: without this host, `extensions.web:` and a
//! `type: lark` / `type: wechat` channel are inert (ADR-098/100/101/102).

use std::process::ExitCode;
use std::sync::Arc;

use kian_cli::config::ServeConfig;
use kian_cli::server::Server;
use kian_ext_host::{ImessageCheckArgs, KianExtHost, WechatLoginArgs};

const USAGE: &str = "usage: kian-ext-host serve [--config <path>]\n       kian-ext-host wechat login [--config <path>] [--channel <name>] [--json]\n       kian-ext-host imessage check [--config <path>] [--channel <name>] [--json]";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("serve") => serve(&args[1..]),
        Some("wechat") => wechat(&args[1..]),
        Some("imessage") => imessage(&args[1..]),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

/// `kian-ext-host wechat login [--config <path>] [--channel <name>] [--json]`
/// — the WeChat iLink QR login (writes the channel's 0600 credential file;
/// prints account/user ids, never the token; non-zero exit on any failure).
fn wechat(args: &[String]) -> ExitCode {
    let Some(sub) = args.first().map(String::as_str) else {
        eprintln!("kian-ext-host: `wechat` requires a subcommand (login)\n{USAGE}");
        return ExitCode::from(2);
    };
    if sub != "login" {
        eprintln!("kian-ext-host: unknown wechat subcommand `{sub}`\n{USAGE}");
        return ExitCode::from(2);
    }
    let mut login_args = WechatLoginArgs::default();
    let mut iter = args[1..].iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--config" => match iter.next() {
                Some(p) => login_args.config = p.into(),
                None => {
                    eprintln!("kian-ext-host: --config requires a path\n{USAGE}");
                    return ExitCode::from(2);
                }
            },
            "--channel" => match iter.next() {
                Some(c) => login_args.channel = Some(c.clone()),
                None => {
                    eprintln!("kian-ext-host: --channel requires a channel name\n{USAGE}");
                    return ExitCode::from(2);
                }
            },
            "--json" => login_args.json = true,
            other => {
                eprintln!("kian-ext-host: unknown wechat login option `{other}`\n{USAGE}");
                return ExitCode::from(2);
            }
        }
    }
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
    match runtime.block_on(kian_ext_host::wechat_login::run_login(&login_args)) {
        Ok(summary) => {
            print!("{summary}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            if login_args.json {
                println!("{}", serde_json::json!({"status": "error", "error": e}));
            } else {
                eprintln!("kian-ext-host: wechat login failed — {e}");
            }
            ExitCode::from(2)
        }
    }
}

/// `kian-ext-host imessage check [--config <path>] [--channel <name>] [--json]`
/// — the read-only iMessage bridge preflight (CHANNEL-IMESSAGE §7.1): it
/// resolves the channel, proves the env-only bridge token, calls the bridge
/// health, and reports the macOS gates (Full Disk Access, imsg rpc,
/// Automation) plus the `watch.participants` ↔ `topics` diff. It never sends
/// a message and never prints the token; any failed gate exits non-zero.
fn imessage(args: &[String]) -> ExitCode {
    let Some(sub) = args.first().map(String::as_str) else {
        eprintln!("kian-ext-host: `imessage` requires a subcommand (check)\n{USAGE}");
        return ExitCode::from(2);
    };
    if sub != "check" {
        eprintln!("kian-ext-host: unknown imessage subcommand `{sub}`\n{USAGE}");
        return ExitCode::from(2);
    }
    let mut check_args = ImessageCheckArgs::default();
    let mut iter = args[1..].iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--config" => match iter.next() {
                Some(p) => check_args.config = p.into(),
                None => {
                    eprintln!("kian-ext-host: --config requires a path\n{USAGE}");
                    return ExitCode::from(2);
                }
            },
            "--channel" => match iter.next() {
                Some(c) => check_args.channel = Some(c.clone()),
                None => {
                    eprintln!("kian-ext-host: --channel requires a channel name\n{USAGE}");
                    return ExitCode::from(2);
                }
            },
            "--json" => check_args.json = true,
            other => {
                eprintln!("kian-ext-host: unknown imessage check option `{other}`\n{USAGE}");
                return ExitCode::from(2);
            }
        }
    }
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
    match runtime.block_on(kian_ext_host::imessage_check::run_check(&check_args)) {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(report) => {
            // Text mode already rendered a human report; JSON mode renders
            // the machine-readable object (never the token).
            if check_args.json {
                println!("{report}");
            } else {
                eprint!("{report}");
            }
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
