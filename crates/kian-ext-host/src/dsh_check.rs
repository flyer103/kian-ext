//! `kian-ext-host dsh check` — the DSH bridge preflight
//! (CHANNEL-DSH §7.4; out of the kernel by ADR-133).
//!
//! Read-only: it resolves the configured `type: dsh` channel, proves the env-only
//! bridge token is present, calls the bridge's `GET /v1/health`, and reports the
//! gates the operator must fix — the protocol version, the spool database, and the
//! bridge conversations ↔ channel topics allowlist diff. A configured conversation
//! the bridge does not serve is a silent inbound drop, so a set mismatch is a
//! failure, not a warning: exit 0 means the two sets match.
//!
//! It never sends a message, never writes the bridge state, and never prints the
//! token — on stdout or stderr, in text or `--json` mode.

use std::path::PathBuf;
use std::time::Duration;

use kian_ext_dsh_channel::bridge::BridgeClient;
use kian_ext_dsh_channel::{BRIDGE_TOKEN_ENV, DSH_CHANNEL_TYPE, DshSection};
use serde_json::json;

use kian_cli::config::ServeConfig;

/// `kian-ext-host dsh check [--config <path>] [--channel <name>] [--json]`.
pub struct DshCheckArgs {
    pub config: PathBuf,
    pub channel: Option<String>,
    pub json: bool,
}

impl Default for DshCheckArgs {
    fn default() -> Self {
        Self {
            config: PathBuf::from("kian.yaml"),
            channel: None,
            json: false,
        }
    }
}

/// The `type: dsh` channel to check: the one named by `--channel`, or the
/// config's single dsh channel.
fn resolve_channel(
    config: &ServeConfig,
    wanted: Option<&str>,
) -> Result<(String, DshSection), String> {
    let superagent = config.superagent.as_ref().ok_or_else(|| {
        "the config has no `superagent:` section — a `type: dsh` channel is required for `kian-ext-host dsh check`"
            .to_string()
    })?;
    let mut channels: Vec<(String, DshSection)> = Vec::new();
    for (name, channel) in &superagent.channels {
        if channel.channel_type != DSH_CHANNEL_TYPE {
            continue;
        }
        let value = channel.extension.get("dsh").ok_or_else(|| {
            format!(
                "channel `{name}` (type dsh): the out-of-tree dsh host owns the `dsh:` section, and it is missing"
            )
        })?;
        let section: DshSection = serde_yaml::from_value(value.clone())
            .map_err(|e| format!("channel `{name}` (type dsh): {e}"))?;
        channels.push((name.clone(), section));
    }
    match wanted {
        Some(wanted) => channels
            .into_iter()
            .find(|(name, _)| name == wanted)
            .ok_or_else(|| {
                format!(
                    "channel `{wanted}` is not a `type: dsh` channel in the config (found: none)"
                )
            }),
        None => match channels.len() {
            0 => Err("the config declares no `type: dsh` channel —
                 `kian-ext-host dsh check` needs one"
                .to_string()),
            1 => Ok(channels.pop().expect("length checked")),
            _ => {
                let names = channels
                    .iter()
                    .map(|(name, _)| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(format!(
                    "the config declares more than one `type: dsh` channel ({names}) —
                     name one with `--channel`"
                ))
            }
        },
    }
}

/// Runs the preflight and returns the rendered report (stdout text or one JSON
/// object). `Err` means at least one gate failed.
pub async fn run_check(args: &DshCheckArgs) -> Result<String, String> {
    let token = std::env::var(BRIDGE_TOKEN_ENV)
        .ok()
        .filter(|value| !value.trim().is_empty());
    run_check_with_token(args, token).await
}

/// `run_check` with the token injected, so a test does not have to mutate the
/// process environment. Production always goes through `run_check`.
pub async fn run_check_with_token(
    args: &DshCheckArgs,
    token: Option<String>,
) -> Result<String, String> {
    let config = ServeConfig::load(&args.config).map_err(|e| e.to_string())?;
    let (name, section) = resolve_channel(&config, args.channel.as_deref())?;

    // The token is env-only. `to_runtime` is the assembly's single conversion
    // point; the check runs it so the operator sees the same fail-closed errors
    // serve would raise.
    let runtime = section
        .to_runtime(&name, token)
        .map_err(|e| e.to_string())?;

    let mut topics: Vec<String> = runtime.topics.keys().cloned().collect();
    topics.sort();

    let client = BridgeClient::new(runtime.bridge_url.clone(), runtime.token.clone())
        .map_err(|e| e.to_string())?;
    let health = client
        .health(Duration::from_secs(10))
        .await
        .map_err(|e| format!("dsh bridge health failed: {e}"))?;

    let mut conversations: Vec<String> = health.conversations.clone();
    conversations.sort();
    conversations.dedup();

    let conversations_only: Vec<String> = conversations
        .iter()
        .filter(|conversation| !topics.contains(conversation))
        .cloned()
        .collect();
    let topics_only: Vec<String> = topics
        .iter()
        .filter(|topic| !conversations.contains(topic))
        .cloned()
        .collect();

    let mut failures: Vec<String> = Vec::new();
    if !health.database.ready {
        let detail = if health.database.path.is_empty() {
            String::new()
        } else {
            format!(" ({})", health.database.path)
        };
        failures.push(format!(
            "the bridge cannot read its spool database{detail} — nothing can be queued or \
             delivered until it can; check the bridge state directory permissions and its log"
        ));
    }
    if !topics_only.is_empty() {
        failures.push(format!(
            "configured conversations the bridge does not serve: {} — inbound for them is never \
             emitted (a silent drop); add them to the bridge or remove them from the channel \
             topics",
            topics_only.join(", ")
        ));
    }
    if !conversations_only.is_empty() {
        failures.push(format!(
            "the bridge serves conversations this channel does not declare: {} — their inbound \
             text is dropped at the adapter; declare them in the channel topics or stop the \
             bridge emitting them",
            conversations_only.join(", ")
        ));
    }

    let warnings: Vec<String> = {
        let mut warnings = Vec::new();
        if health.queue.in_pending > 0 {
            warnings.push(format!(
                "{} inbound panel message(s) are waiting for the kernel to poll (normal while \
                 the channel is not serving)",
                health.queue.in_pending
            ));
        }
        if health.retention.max_rows_per_direction == 0 {
            warnings.push(
                "the bridge declares no row bound (max_rows_per_direction = 0): a long outage \
                 will hit its cap and answer a truthful gap instead of replaying"
                    .to_string(),
            );
        }
        warnings
    };

    let report = json!({
        "ok": failures.is_empty(),
        "channel": name,
        "bridge_url": runtime.bridge_url,
        "protocol": health.protocol,
        "bridge_version": health.bridge_version,
        "instance_id": health.instance_id,
        "database_ready": health.database.ready,
        "database_generation": health.database.generation,
        "database_path": health.database.path,
        "conversations": conversations,
        "topics": topics,
        "topics_only": topics_only,
        "conversations_only": conversations_only,
        "queue": {
            "in_pending": health.queue.in_pending,
            "out_pending": health.queue.out_pending,
            "oldest_in_missing_since_ms": health.queue.oldest_in_missing_since_ms,
        },
        "retention": {
            "in_days": health.retention.in_days,
            "out_days": health.retention.out_days,
            "max_rows_per_direction": health.retention.max_rows_per_direction,
        },
        "counters": {
            "in_total": health.counters.in_total,
            "out_total": health.counters.out_total,
            "deduplicated": health.counters.deduplicated,
            "gap_answers": health.counters.gap_answers,
        },
        "failures": failures,
        "warnings": warnings,
    });

    if args.json {
        let rendered =
            serde_json::to_string_pretty(&report).map_err(|e| format!("render report: {e}"))?;
        if failures.is_empty() {
            Ok(format!("{rendered}\n"))
        } else {
            Err(rendered)
        }
    } else {
        let mut out = String::new();
        out.push_str(&format!(
            "DSH channel `{name}` → {} (protocol {}, bridge {})\n",
            runtime.bridge_url, health.protocol, health.bridge_version
        ));
        if !health.instance_id.is_empty() {
            out.push_str(&format!("  instance: {}\n", health.instance_id));
        }
        let database = if health.database.path.is_empty() {
            health.database.generation.clone()
        } else {
            format!(
                "{} (generation {})",
                health.database.path, health.database.generation
            )
        };
        out.push_str(&format!(
            "  database: {} ({database})\n",
            health.database.ready
        ));
        out.push_str(&format!(
            "  conversations: {}\n",
            join_or_none(&conversations)
        ));
        out.push_str(&format!("  topics: {}\n", join_or_none(&topics)));
        out.push_str(&format!(
            "  queue: in_pending={} out_pending={}\n",
            health.queue.in_pending, health.queue.out_pending
        ));
        out.push_str(&format!(
            "  retention: in={}d out={}d max_rows_per_direction={}\n",
            health.retention.in_days,
            health.retention.out_days,
            health.retention.max_rows_per_direction
        ));
        for warning in &warnings {
            out.push_str(&format!("  WARNING: {warning}\n"));
        }
        if failures.is_empty() {
            out.push_str("  OK\n");
            Ok(out)
        } else {
            for failure in &failures {
                out.push_str(&format!("  FAILED: {failure}\n"));
            }
            Err(out)
        }
    }
}

fn join_or_none(values: &[String]) -> String {
    if values.is_empty() {
        "(none)".to_string()
    } else {
        values.join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal valid super-agent config with the given extra channel entry
    /// spliced into `superagent.channels` (4-space indented).
    fn config_with(channel: &str) -> ServeConfig {
        let base = r#"listen: "127.0.0.1:7433"
storage:
  sqlite: ":memory:"
providers:
  p:
    base_url: "http://127.0.0.1:1/v1"
    api_key_env: P_KEY
agent:
  id: a
  model_slots:
    main: { provider: p, model: m }
  tools: [fs_read]
agents:
  router:
    id: router
    version: 1
    model_slots:
      router: { provider: p, model: m }
    tools: [spawn_worker, reply, deliver_structured]
  worker:
    id: worker
    version: 2
    model_slots:
      main: { provider: p, model: m }
    tools: [fs_list]
plugins: ["openai-compat", "local-tools", "superagent"]
superagent:
  router:
    session_id: "69d9e9b0-028c-4720-ae91-1f75fd8d472a"
    agent: router
    slot: router
  worker:
    agent: worker
  channels:
    mock-im:
      type: mock-im
recovery:
  rules:
    - class: unknown
      action: fail
"#;
        let yaml = base.replace(
            "    mock-im:\n      type: mock-im",
            &format!("{channel}    mock-im:\n      type: mock-im"),
        );
        ServeConfig::parse(&yaml).expect("config parses")
    }

    #[test]
    fn resolves_the_single_dsh_channel() {
        let config = config_with(
            "    dsh:\n      type: dsh\n      dsh:\n        bridge_url: \"http://127.0.0.1:7421\"\n        topics:\n          main: dsh\n        state_dir: /tmp/kian-dsh-check-test\n",
        );
        let (name, section) = resolve_channel(&config, None).expect("resolves");
        assert_eq!(name, "dsh");
        assert_eq!(section.bridge_url, "http://127.0.0.1:7421");
    }

    #[test]
    fn a_named_channel_must_be_dsh() {
        let config = config_with("");
        let err = resolve_channel(&config, Some("mock-im")).expect_err("refused");
        assert!(err.contains("not a `type: dsh` channel"), "{err}");
    }

    #[test]
    fn no_dsh_channel_is_an_honest_error() {
        let config = config_with("");
        let err = resolve_channel(&config, None).expect_err("refused");
        assert!(err.contains("declares no `type: dsh` channel"), "{err}");
    }

    #[test]
    fn a_missing_dsh_section_is_an_honest_error() {
        let config = config_with("    dsh:\n      type: dsh\n");
        let err = resolve_channel(&config, None).expect_err("refused");
        assert!(err.contains("owns the `dsh:` section"), "{err}");
    }
}
