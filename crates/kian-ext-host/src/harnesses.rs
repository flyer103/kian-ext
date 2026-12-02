//! The host-owned harness bridges (HARNESS-BRIDGE, ADR-119/120/121/122).
//!
//! The kernel config resolves the `superagent.harness.*` sections into
//! adapter-neutral launch plans; this module turns them into concrete drivers,
//! erases them behind the kernel's out-of-tree loop port and returns them as the
//! host's [`HarnessContribution`]. The kernel keeps the grammar, validation,
//! per-agent selection and the `session/created.bridge` marker bytes.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use kian_abi::seams::ExtensionLoopDriver;
use kian_cli::config::{
    BridgeApprovalPolicy, BridgeDecision, BridgeKind, DshHarnessConfig, HarnessKey, ServeConfig,
};
use kian_cli::host::HarnessContribution;
use kian_cli::server::ServeError;
use kian_ext_harness::{
    BridgeDriver, BridgeDriverConfig, CaptureSource, MapLabels, SessionFactory, ToolPreCall,
    ToolPrePort, ToolPreVerdict,
};
use kian_plugin::hooks::{
    FrameInfo, HookBus, PermissionView, ToolCallView, ToolVerdict, bounded_value, serialized,
    sha256_hex,
};

use crate::capture::CaptureHub;

/// Builds the host harness contribution for the config's declared bridges.
pub fn contribution(
    config: &ServeConfig,
    hooks: &HookBus,
) -> Result<HarnessContribution, ServeError> {
    let Some(sa) = config.superagent.as_ref() else {
        return Ok(HarnessContribution::default());
    };
    let capture_hub = match sa.harness.capture_settings() {
        Some(settings) => Some(CaptureHub::bind(settings).map_err(ServeError::Assembly)?),
        None => None,
    };
    let capture_base = capture_hub.as_ref().map(|hub| hub.base_url());
    let mut drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>> = BTreeMap::new();

    for mount in sa.harness.bridge_mounts().map_err(ServeError::Config)? {
        let (key, factory, labels): (HarnessKey, Arc<dyn SessionFactory>, MapLabels) =
            match mount.kind {
                BridgeKind::Claude(launch) => {
                    let config = kian_ext_claude::ClaudeConfig {
                        command: launch.command,
                        args: launch.args,
                        model: launch.model,
                        env: launch.env,
                        capture_base: capture_base.clone(),
                    };
                    let labels = MapLabels {
                        slot: "main".to_owned(),
                        provider: "claude-code".to_owned(),
                        model: config
                            .model
                            .clone()
                            .unwrap_or_else(|| "harness-default".to_owned()),
                    };
                    (
                        HarnessKey::Claude,
                        Arc::new(kian_ext_claude::ClaudeAdapter::new(config)),
                        labels,
                    )
                }
                BridgeKind::Codex(launch) => {
                    let config = kian_ext_codex::CodexConfig {
                        command: launch.command,
                        args: launch.args,
                        model: launch.model,
                        cwd: launch.cwd,
                        approval_policy: launch
                            .approval_policy
                            .unwrap_or_else(|| "on-request".to_owned()),
                        env: launch.env,
                        startup_timeout: std::time::Duration::from_millis(
                            launch.startup_timeout_ms.unwrap_or(15_000),
                        ),
                        capture_base: capture_base.clone(),
                    };
                    let labels = MapLabels {
                        slot: "main".to_owned(),
                        provider: "codex".to_owned(),
                        model: config
                            .model
                            .clone()
                            .unwrap_or_else(|| "harness-default".to_owned()),
                    };
                    (
                        HarnessKey::Codex,
                        Arc::new(kian_ext_codex::CodexAdapter::new(config)),
                        labels,
                    )
                }
            };
        let mut driver = BridgeDriver::new(
            factory,
            BridgeDriverConfig {
                policy: convert_policy(mount.policy),
                max_steps: mount.max_steps,
                labels,
                step_timeout_ms: mount.step_timeout_ms,
            },
        )
        .with_tool_pre_port(Arc::new(BusToolPre::new(hooks.clone())) as Arc<dyn ToolPrePort>);
        if let Some(hub) = capture_hub.as_ref() {
            driver = driver.with_capture_source(Arc::clone(hub) as Arc<dyn CaptureSource>);
        }
        drivers.insert(
            key.config_key().to_owned(),
            Arc::new(kian_ext_harness::erased::ErasedBridgeDriver::new(Arc::new(
                driver,
            ))),
        );
    }

    if let Some(spec) = sa
        .harness
        .dsh
        .as_ref()
        .map(DshHarnessConfig::to_runtime)
        .transpose()?
    {
        let config = kian_ext_dsh::DshDriverConfig {
            command: spec.command,
            args: spec.args,
            map: kian_ext_dsh::MapCtx {
                slot: spec.slot,
                provider: spec.provider,
                model: spec.model,
            },
            max_steps: spec.max_steps,
            startup_timeout: std::time::Duration::from_millis(spec.startup_timeout_ms),
            step_timeout_ms: spec.step_timeout_ms,
        };
        drivers.insert(
            HarnessKey::Dsh.config_key().to_owned(),
            Arc::new(kian_ext_dsh::erased::ErasedDshDriver::new(Arc::new(
                kian_ext_dsh::DshDriver::new(config),
            ))),
        );
    }

    Ok(HarnessContribution { drivers })
}

/// Converts the kernel's adapter-neutral policy into the skeleton's decision policy.
fn convert_policy(policy: BridgeApprovalPolicy) -> kian_ext_harness::approval::ApprovalPolicy {
    fn decision(value: BridgeDecision) -> kian_ext_harness::approval::Decision {
        match value {
            BridgeDecision::Allow => kian_ext_harness::approval::Decision::Allow,
            BridgeDecision::Deny => kian_ext_harness::approval::Decision::Deny,
            BridgeDecision::Ask => kian_ext_harness::approval::Decision::Ask,
        }
    }
    kian_ext_harness::approval::ApprovalPolicy {
        default: decision(policy.default),
        rules: policy
            .rules
            .into_iter()
            .map(|rule| kian_ext_harness::approval::Rule {
                tool: rule.tool,
                args_glob: rule.args_glob,
                decision: decision(rule.decision),
            })
            .collect(),
    }
}

/// The `tool/pre` port over the process's one hook bus (ADR-045).
struct BusToolPre {
    bus: HookBus,
}

impl BusToolPre {
    fn new(bus: HookBus) -> Self {
        Self { bus }
    }
}

impl ToolPrePort for BusToolPre {
    fn tool_pre(&self, call: ToolPreCall) -> BoxFuture<'static, ToolPreVerdict> {
        let bus = self.bus.clone();
        Box::pin(async move {
            let view = view_for(&call);
            match bus.tool_pre(&view).await {
                ToolVerdict::Allow => ToolPreVerdict::Allow,
                ToolVerdict::Deny { plugin, reason } => ToolPreVerdict::Deny { plugin, reason },
            }
        })
    }
}

/// The plugin contract's view for one harness-gated call: the same bounds, digest and
/// permission shape the ReAct site uses, with `surface:"harness"` and the honest floor
/// frame (the bridge holds no worker binding).
fn view_for(call: &ToolPreCall) -> ToolCallView {
    let bytes = serialized(&call.arguments);
    let (arguments, arguments_truncated) = bounded_value(&call.arguments);
    ToolCallView {
        call_id: call.call_id.clone(),
        name: call.name.clone(),
        iteration: call.iteration,
        arguments,
        arguments_bytes: bytes.len() as u64,
        arguments_sha256: sha256_hex(&bytes),
        arguments_truncated,
        permission: PermissionView {
            evaluated: call.config_evaluated.to_owned(),
            policy: "configured".to_owned(),
            matched: call.config_matched.clone(),
            reason: None,
        },
        surface: "harness".to_owned(),
        frame: Some(FrameInfo::new(call.session)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kian_abi::model::SessionId;
    use serde_json::json;

    #[test]
    fn a_harness_call_becomes_a_surface_harness_view() {
        let session = SessionId::new();
        let call = ToolPreCall {
            session,
            call_id: "t1".into(),
            name: "Bash".into(),
            iteration: 3,
            arguments: json!({"command": "git status"}),
            config_evaluated: "allow",
            config_matched: "Bash(*git status*)".into(),
        };
        let view = view_for(&call);
        assert_eq!(view.surface, "harness");
        assert_eq!(view.call_id, "t1");
        assert_eq!(view.name, "Bash");
        assert_eq!(view.iteration, 3);
        assert_eq!(view.permission.evaluated, "allow");
        assert_eq!(view.permission.policy, "configured");
        assert_eq!(view.permission.matched, "Bash(*git status*)");
        assert!(!view.arguments_truncated);
        assert_eq!(view.arguments_sha256.len(), 64);
        assert_eq!(view.frame.as_ref().map(|f| f.session), Some(session));
    }
}
