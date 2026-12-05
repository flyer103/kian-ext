//! kian-dsh-bridge: the DSH channel Mac bridge binary (CHANNEL-DSH section 3).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use kian_dsh_bridge::config::BridgeConfig;
use kian_dsh_bridge::routes::App;
use tracing_subscriber::EnvFilter;

const PRUNE_INTERVAL: Duration = Duration::from_secs(60);

fn main() -> ExitCode {
    match Cli::parse(std::env::args().skip(1)) {
        Ok(Cli::Run(config_path)) => run(&config_path),
        Ok(Cli::Help) => {
            print!("{HELP}");
            ExitCode::SUCCESS
        }
        Ok(Cli::Version) => {
            println!("kian-dsh-bridge {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("kian-dsh-bridge: {message}");
            eprintln!("{HELP}");
            ExitCode::from(2)
        }
    }
}

enum Cli {
    Run(PathBuf),
    Help,
    Version,
}

impl Cli {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut config_path = None;
        let mut args = args.peekable();
        while let Some(argument) = args.next() {
            match argument.as_str() {
                "--config" => {
                    let value = args.next().ok_or("--config needs a path")?;
                    config_path = Some(PathBuf::from(value));
                }
                "--version" | "-V" => return Ok(Self::Version),
                "--help" | "-h" => return Ok(Self::Help),
                other if other.starts_with("--config=") => {
                    config_path = Some(PathBuf::from(&other["--config=".len()..]));
                }
                other => return Err(format!("unexpected argument {other}")),
            }
        }
        config_path
            .map(Self::Run)
            .ok_or_else(|| "--config <path> is required".to_string())
    }
}

const HELP: &str = "usage: kian-dsh-bridge --config <path>\n\
\n\
  --config <path>  the bridge config file (default location:\n\
                   ~/.config/kian/dsh-bridge.json)\n\
  --version, -V    print the version\n\
  --help, -h       print this help\n";

fn run(config_path: &Path) -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let config = match BridgeConfig::load(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("kian-dsh-bridge: refusing to start: {error}");
            return ExitCode::FAILURE;
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("kian-dsh-bridge: cannot start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };

    runtime.block_on(async move {
        let app = match App::open(config.clone()) {
            Ok(app) => app,
            Err(error) => {
                eprintln!("kian-dsh-bridge: refusing to start: {error}");
                return ExitCode::FAILURE;
            }
        };
        let listener = match tokio::net::TcpListener::bind(config.listen).await {
            Ok(listener) => listener,
            Err(error) => {
                eprintln!("kian-dsh-bridge: cannot bind {}: {error}", config.listen);
                return ExitCode::FAILURE;
            }
        };
        let address = listener
            .local_addr()
            .map_or_else(|_| config.listen.to_string(), |address| address.to_string());
        eprintln!("kian-dsh-bridge: listening on http://{address}");
        let prune_app = Arc::clone(&app);
        let pruner = tokio::spawn(async move {
            loop {
                tokio::time::sleep(PRUNE_INTERVAL).await;
                let app = Arc::clone(&prune_app);
                let now_ms = chrono::Utc::now().timestamp_millis();
                let result = tokio::task::spawn_blocking(move || app.prune(now_ms)).await;
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(error = %error, "retention prune failed"),
                    Err(error) => tracing::warn!(error = %error, "retention prune task failed"),
                }
            }
        });
        let result = axum::serve(listener, app.router())
            .with_graceful_shutdown(shutdown_signal())
            .await;
        pruner.abort();
        match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("kian-dsh-bridge: server error: {error}");
                ExitCode::FAILURE
            }
        }
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                let _ = stream.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
