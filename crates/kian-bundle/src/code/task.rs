use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use kian_cli::superagent::CombinedTools;
use kian_core::agent::{AgentCommand, AgentKind};
use kian_core::model::SessionId;
use kian_core::seams::{ToolCall, ToolError, ToolProvider, ToolResult, ToolSchema};
use kian_endpoint::AgentSettings;
use kian_loop::ToolScope;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::git;
use super::{
    CODE_TASK_TOOL, CodeConfig, CodeReceipt, GateRecord, LOCK_STALE, LockError, PullRequestRecord,
    ReceiptState, TaskPaths, acquire_lock, commit_subject, now, pull_request_title, receipt_body,
};

const MAX_TASK_BYTES: usize = 65_536;
const MAX_PATHS: usize = 64;

const ARTIFACT_DIRS: [&str; 11] = [
    ".agents",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "node_modules",
    "target",
    ".venv",
    "venv",
    "dist",
    "build",
];
const ARTIFACT_SUFFIXES: [&str; 5] = [".log", ".pyc", ".pyo", ".o", ".tmp"];

/// A tool scope that serves one provider unchanged; it lets the code scope
/// stack on a session that has no self-dev publish scope.
pub(crate) struct WorkerToolScope(pub(crate) Arc<dyn ToolProvider>);

impl ToolScope for WorkerToolScope {
    fn tools_for(&self, _session: SessionId) -> Arc<dyn ToolProvider> {
        Arc::clone(&self.0)
    }
}

/// Mounts the code task tool over the scope below it (base, then publish).
pub(crate) struct CodeTaskScope {
    base: Arc<dyn ToolScope>,
    config: Arc<CodeConfig>,
    slots: Arc<Semaphore>,
    agent: Arc<AgentSettings>,
}

impl CodeTaskScope {
    pub(crate) fn new(base: Arc<dyn ToolScope>, config: Arc<CodeConfig>) -> Self {
        let slots = Arc::new(Semaphore::new(config.max_concurrent.max(1) as usize));
        let agent = Arc::new(agent_settings(&config));
        Self {
            base,
            config,
            slots,
            agent,
        }
    }
}

impl ToolScope for CodeTaskScope {
    fn tools_for(&self, session: SessionId) -> Arc<dyn ToolProvider> {
        let base = self.base.tools_for(session);
        let tool = CodeTaskTool {
            config: Arc::clone(&self.config),
            session,
            slots: Arc::clone(&self.slots),
            agent: Arc::clone(&self.agent),
        };
        Arc::new(CombinedTools::new(vec![base, Arc::new(tool)]))
    }
}

/// The agent environment: everything the serve process has, except the
/// push credential, which only push and gh children see.
#[must_use]
pub(crate) fn agent_settings(config: &CodeConfig) -> AgentSettings {
    let env_passthrough = std::env::vars_os()
        .map(|(name, _)| name.to_string_lossy().to_string())
        .filter(|name| config.token_env.as_deref() != Some(name.as_str()))
        .collect();
    AgentSettings {
        env_passthrough,
        timeout_ms: config.timeout_ms.max(1_000),
        ..AgentSettings::default()
    }
}

/// The ToolProvider a worker session calls as code_task.
pub(crate) struct CodeTaskTool {
    config: Arc<CodeConfig>,
    session: SessionId,
    slots: Arc<Semaphore>,
    agent: Arc<AgentSettings>,
}

impl ToolProvider for CodeTaskTool {
    fn schemas(&self) -> Vec<ToolSchema> {
        vec![code_task_schema()]
    }

    fn invoke(&self, call: ToolCall) -> BoxFuture<'static, Result<ToolResult, ToolError>> {
        let tool = CodeTaskTool {
            config: Arc::clone(&self.config),
            session: self.session,
            slots: Arc::clone(&self.slots),
            agent: Arc::clone(&self.agent),
        };
        Box::pin(async move { tool.dispatch(call).await })
    }
}

fn code_task_schema() -> ToolSchema {
    ToolSchema {
        name: CODE_TASK_TOOL.to_string(),
        description: "Run one local coding task in an isolated git worktree. A coding agent \
            does the work; the tool runs the configured gate, commits, then returns a patch \
            or opens exactly one pull request. A repeated call returns the existing receipt."
            .to_string(),
        parameters: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "task": {
                    "type": "string",
                    "description": "The coding task, verbatim."
                },
                "agent": {
                    "type": "string",
                    "enum": ["codex", "claude", "dsh", "hermes", "kimi"],
                    "description": "Coding adapter; defaults to the configured one."
                },
                "base": {
                    "type": "string",
                    "description": "Local base branch; defaults to the configured one."
                },
                "mode": {
                    "type": "string",
                    "enum": ["pr", "diff"],
                    "description": "pr opens one pull request; diff returns a patch; defaults to pr."
                },
                "paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "maxItems": MAX_PATHS,
                    "description": "Repository-relative write scope (files or directory prefixes)."
                }
            },
            "required": ["task"]
        }),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskRequest {
    task: String,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    base: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    paths: Option<Vec<String>>,
}

impl TaskRequest {
    fn parse(arguments: &Value) -> Result<Self, String> {
        let request: Self = serde_json::from_value(arguments.clone())
            .map_err(|error| format!("invalid arguments: {error}"))?;
        if request.task.is_empty() || request.task.len() > MAX_TASK_BYTES {
            return Err(format!(
                "task must be 1 to {MAX_TASK_BYTES} bytes, not {}",
                request.task.len()
            ));
        }
        if let Some(agent) = &request.agent
            && AgentKind::parse(agent).is_none()
        {
            return Err(format!("agent {agent} is not a coding adapter"));
        }
        if let Some(base) = &request.base
            && (base.is_empty() || base.starts_with('-') || base.chars().any(char::is_whitespace))
        {
            return Err(format!("base {base} is not a branch name"));
        }
        if let Some(mode) = &request.mode
            && mode != "pr"
            && mode != "diff"
        {
            return Err(format!("mode {mode} is not pr or diff"));
        }
        if let Some(paths) = &request.paths {
            if paths.len() > MAX_PATHS {
                return Err(format!("at most {MAX_PATHS} paths, not {}", paths.len()));
            }
            for path in paths {
                normalize_scope(path)?;
            }
        }
        Ok(request)
    }
}

fn normalize_scope(path: &str) -> Result<String, String> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err("paths must not be empty".to_string());
    }
    if Path::new(trimmed).is_absolute() {
        return Err(format!("path {trimmed} is absolute"));
    }
    for component in trimmed.split('/') {
        match component {
            ".." => return Err(format!("path {trimmed} escapes the repository")),
            "." => return Err(format!("path {trimmed} is not normalized")),
            ".git" => return Err(format!("path {trimmed} names .git")),
            ".agents" => return Err(format!("path {trimmed} names .agents")),
            _ => {}
        }
    }
    let normalized = trimmed.trim_end_matches('/');
    if normalized.is_empty() {
        return Err(format!("path {trimmed} is not normalized"));
    }
    Ok(normalized.to_string())
}

fn in_scope(path: &str, scopes: &[String]) -> bool {
    scopes.iter().any(|scope| {
        path == scope
            || path
                .strip_prefix(scope.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

fn is_artifact(path: &str) -> bool {
    let mut components = path.split('/').peekable();
    while let Some(component) = components.next() {
        if components.peek().is_some() && ARTIFACT_DIRS.contains(&component) {
            return true;
        }
    }
    let name = path.rsplit('/').next().unwrap_or(path);
    name == ".DS_Store"
        || ARTIFACT_SUFFIXES
            .iter()
            .any(|suffix| name.ends_with(suffix))
}

struct Failure {
    status: &'static str,
    state: ReceiptState,
    message: String,
    receipt: CodeReceipt,
    extra: Value,
}

impl CodeTaskTool {
    fn refusal(call_id: &str, status: &str, message: impl Into<String>) -> ToolResult {
        ToolResult {
            call_id: call_id.to_string(),
            output: json!({"status": status, "error": message.into()}),
            is_error: true,
            redactions: Vec::new(),
        }
    }

    fn report(call_id: &str, receipt: &CodeReceipt, is_error: bool, extra: Value) -> ToolResult {
        let mut output = json!({
            "status": receipt.state.as_str(),
            "state": receipt.state.as_str(),
            "task_id": receipt.task_id,
            "receipt": receipt_body(receipt),
        });
        if let Some(object) = output.as_object_mut()
            && let Some(extra) = extra.as_object()
        {
            for (key, value) in extra {
                object.insert(key.clone(), value.clone());
            }
        }
        ToolResult {
            call_id: call_id.to_string(),
            output,
            is_error,
            redactions: Vec::new(),
        }
    }

    async fn dispatch(self, call: ToolCall) -> Result<ToolResult, ToolError> {
        if call.name != CODE_TASK_TOOL {
            return Err(ToolError::InvalidCall(format!(
                "code task tool cannot serve {}",
                call.name
            )));
        }
        let call_id = call.id.clone();
        let request = match TaskRequest::parse(&call.arguments) {
            Ok(request) => request,
            Err(error) => return Ok(Self::refusal(&call_id, "invalid_input", error)),
        };
        let paths = self.config.paths(self.session, &call_id);
        if paths.receipt.exists() {
            return match CodeReceipt::read(&paths.receipt) {
                Ok(receipt) => Ok(Self::report(
                    &call_id,
                    &receipt,
                    receipt.state != ReceiptState::PrOpen
                        && receipt.state != ReceiptState::DiffReady,
                    json!({"status": "receipt_exists"}),
                )),
                Err(error) => Ok(Self::refusal(
                    &call_id,
                    "receipt_unreadable",
                    format!(
                        "{} exists but is unreadable: {error}",
                        paths.receipt.display()
                    ),
                )),
            };
        }
        let guard = match acquire_lock(&paths.lock, LOCK_STALE) {
            Ok(guard) => guard,
            Err(LockError::Conflict(pid)) => {
                return Ok(Self::refusal(
                    &call_id,
                    "task_in_progress",
                    match pid {
                        Some(pid) => format!("task runs in pid {pid}"),
                        None => "task runs elsewhere".to_string(),
                    },
                ));
            }
            Err(LockError::Failed(error)) => {
                return Ok(Self::refusal(&call_id, "lock_failed", error));
            }
        };
        let deadline = Instant::now() + Duration::from_millis(self.config.timeout_ms.max(1_000));
        let permit = match tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            self.slots.acquire(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => {
                return Ok(Self::refusal(
                    &call_id,
                    "internal",
                    "the code task slot pool closed",
                ));
            }
            Err(_) => {
                return Ok(Self::refusal(
                    &call_id,
                    "agent_timeout",
                    "timed out waiting for a code task slot",
                ));
            }
        };
        let result = self
            .execute(&call_id, request, paths.clone(), deadline)
            .await;
        drop(permit);
        drop(guard);
        match result {
            Ok(receipt) => {
                let status = receipt.state.as_str();
                Ok(Self::report(
                    &call_id,
                    &receipt,
                    false,
                    json!({"status": status}),
                ))
            }
            Err(mut failure) => {
                failure.receipt.state = failure.state;
                failure.receipt.blocker = Some(failure.message.clone());
                failure.receipt.updated_at = now();
                if let Err(error) = failure.receipt.write(&paths.receipt) {
                    tracing::warn!(error = %error, "could not write code receipt");
                }
                let mut extra = failure.extra;
                if !extra.is_object() {
                    extra = json!({});
                }
                if let Some(object) = extra.as_object_mut() {
                    object.insert("status".to_string(), json!(failure.status));
                    object.insert("error".to_string(), json!(failure.message));
                }
                Ok(Self::report(&call_id, &failure.receipt, true, extra))
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn execute(
        &self,
        call_id: &str,
        request: TaskRequest,
        paths: TaskPaths,
        deadline: Instant,
    ) -> Result<CodeReceipt, Failure> {
        let config = self.config.as_ref();
        let repo = config.repo.as_path();
        let base = request.base.clone().unwrap_or_else(|| config.base.clone());
        let mode = request.mode.clone().unwrap_or_else(|| "pr".to_string());
        let agent_name = request
            .agent
            .clone()
            .unwrap_or_else(|| config.agent.clone());
        let kind = AgentKind::parse(&agent_name).ok_or_else(|| Failure {
            status: "invalid_input",
            state: ReceiptState::NeedsOperator,
            message: format!("agent {agent_name} is not a coding adapter"),
            receipt: CodeReceipt::new(
                &paths,
                self.session,
                call_id,
                &request.task,
                &agent_name,
                &mode,
                &base,
            ),
            extra: Value::Null,
        })?;
        let base_ref = format!("refs/heads/{base}");
        let base_commit = match git::line(
            repo,
            &[
                "rev-parse".to_string(),
                "--verify".to_string(),
                "--quiet".to_string(),
                format!("{base_ref}^{{commit}}"),
            ],
            None,
            "base resolution",
        )
        .await
        {
            Ok(commit) => commit,
            Err(_) => {
                return Err(Failure {
                    status: "base_missing",
                    state: ReceiptState::NeedsOperator,
                    message: format!("base branch {base} does not exist"),
                    receipt: CodeReceipt::new(
                        &paths,
                        self.session,
                        call_id,
                        &request.task,
                        &agent_name,
                        &mode,
                        &base,
                    ),
                    extra: Value::Null,
                });
            }
        };
        if ref_exists(repo, &format!("refs/heads/{}", paths.branch)).await {
            return Err(Failure {
                status: "branch_exists",
                state: ReceiptState::NeedsOperator,
                message: format!("branch {} already exists", paths.branch),
                receipt: CodeReceipt::new(
                    &paths,
                    self.session,
                    call_id,
                    &request.task,
                    &agent_name,
                    &mode,
                    &base,
                ),
                extra: Value::Null,
            });
        }
        if paths.worktree.exists() {
            return Err(Failure {
                status: "worktree_exists",
                state: ReceiptState::NeedsOperator,
                message: format!("worktree {} already exists", paths.worktree.display()),
                receipt: CodeReceipt::new(
                    &paths,
                    self.session,
                    call_id,
                    &request.task,
                    &agent_name,
                    &mode,
                    &base,
                ),
                extra: Value::Null,
            });
        }
        if mode == "pr" && config.token_env.is_none() {
            return Err(Failure {
                status: "credential_missing",
                state: ReceiptState::NeedsOperator,
                message: "mode pr needs code.token_env configured".to_string(),
                receipt: CodeReceipt::new(
                    &paths,
                    self.session,
                    call_id,
                    &request.task,
                    &agent_name,
                    &mode,
                    &base,
                ),
                extra: Value::Null,
            });
        }
        let mut receipt = CodeReceipt::new(
            &paths,
            self.session,
            call_id,
            &request.task,
            &agent_name,
            &mode,
            &base,
        );
        receipt.base_commit = Some(base_commit.clone());
        if let Err(error) = receipt.write(&paths.receipt) {
            return Err(Failure {
                status: "internal",
                state: ReceiptState::NeedsOperator,
                message: error,
                receipt,
                extra: Value::Null,
            });
        }

        let worktree = paths.worktree.display().to_string();
        let branch = paths.branch.clone();
        let base_ref_owned = base_ref.clone();
        if let Err(error) = git::ok(
            repo,
            &[
                "worktree".to_string(),
                "add".to_string(),
                "-b".to_string(),
                branch.clone(),
                worktree.clone(),
                base_ref_owned,
            ],
            None,
            "worktree add",
        )
        .await
        {
            return Err(Failure {
                status: "worktree_failed",
                state: ReceiptState::NeedsOperator,
                message: error,
                receipt,
                extra: Value::Null,
            });
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        let command = AgentCommand {
            agent: agent_name.clone(),
            prompt: request.task.clone(),
            cwd: Some(worktree.clone()),
            timeout_ms: Some((remaining.as_millis() as u64).max(1_000)),
            session_id: None,
            priority: 0,
        };
        let outcome = match kian_endpoint::agent::run(kind, &command, &self.agent).await {
            Ok(outcome) => outcome,
            Err(error) => {
                return Err(Failure {
                    status: "agent_failed",
                    state: ReceiptState::NeedsOperator,
                    message: format!("agent {agent_name} did not run: {error}"),
                    receipt,
                    extra: json!({"exit_code": Value::Null, "timed_out": false}),
                });
            }
        };
        let agent_extra = json!({
            "exit_code": outcome.exit_code,
            "timed_out": outcome.timed_out,
            "text": git::tail_text(outcome.text.as_bytes()),
            "stderr_tail": outcome.stderr_tail,
        });
        if outcome.timed_out {
            return Err(Failure {
                status: "agent_timeout",
                state: ReceiptState::NeedsOperator,
                message: "agent timed out; the worktree is kept".to_string(),
                receipt,
                extra: agent_extra,
            });
        }
        if outcome.exit_code != Some(0) {
            return Err(Failure {
                status: "agent_failed",
                state: ReceiptState::NeedsOperator,
                message: format!(
                    "agent exited with {}",
                    outcome
                        .exit_code
                        .map_or_else(|| "no status".to_string(), |code| code.to_string())
                ),
                receipt,
                extra: agent_extra,
            });
        }

        let worktree_path = paths.worktree.as_path();
        let commit_count = match git::line(
            worktree_path,
            &[
                "rev-list".to_string(),
                "--count".to_string(),
                format!("{base_commit}..HEAD"),
            ],
            None,
            "commit count",
        )
        .await
        {
            Ok(count) => count.parse::<u64>().unwrap_or(0),
            Err(error) => {
                return Err(Failure {
                    status: "internal",
                    state: ReceiptState::NeedsOperator,
                    message: error,
                    receipt,
                    extra: Value::Null,
                });
            }
        };
        let dirty = is_dirty(worktree_path).await.map_err(|error| Failure {
            status: "internal",
            state: ReceiptState::NeedsOperator,
            message: error,
            receipt: receipt.clone(),
            extra: Value::Null,
        })?;
        if commit_count > 1 || (commit_count == 1 && dirty) {
            return Err(Failure {
                status: "agent_left_history",
                state: ReceiptState::NeedsOperator,
                message: format!(
                    "agent left {commit_count} commits{}; the worktree is kept",
                    if dirty {
                        " and uncommitted changes"
                    } else {
                        ""
                    }
                ),
                receipt: {
                    let mut receipt = receipt;
                    receipt.commit = some_head(worktree_path).await;
                    receipt
                },
                extra: Value::Null,
            });
        }
        let commit = if commit_count == 1 {
            match git::line(worktree_path, &["rev-parse", "HEAD"], None, "head").await {
                Ok(commit) => commit,
                Err(error) => {
                    return Err(Failure {
                        status: "internal",
                        state: ReceiptState::NeedsOperator,
                        message: error,
                        receipt,
                        extra: Value::Null,
                    });
                }
            }
        } else {
            if !dirty {
                let cleanup = cleanup_task(repo, worktree_path, &branch).await;
                receipt.state = ReceiptState::Cleaned;
                if let Err(error) = cleanup {
                    receipt.blocker = Some(error);
                }
                receipt.updated_at = now();
                let _ = receipt.write(&paths.receipt);
                return Err(Failure {
                    status: "no_changes",
                    state: ReceiptState::Cleaned,
                    message: "the agent left no changes".to_string(),
                    receipt,
                    extra: Value::Null,
                });
            }
            match stage_and_commit(config, worktree_path, &request).await {
                Ok(commit) => commit,
                Err(staging) => {
                    return Err(Failure {
                        status: staging.status,
                        state: ReceiptState::NeedsOperator,
                        message: staging.message,
                        receipt,
                        extra: json!({"paths": staging.paths}),
                    });
                }
            }
        };
        receipt.commit = Some(commit.clone());
        receipt.staged = changed_paths(worktree_path, &base_commit, &commit)
            .await
            .unwrap_or_default();
        let gate = match run_gate(config, worktree_path).await {
            Ok(gate) => gate,
            Err(error) => {
                return Err(Failure {
                    status: "gate_failed",
                    state: ReceiptState::GateFailed,
                    message: error,
                    receipt,
                    extra: Value::Null,
                });
            }
        };
        let gate_failed = gate.exit_code != 0 || gate.timed_out;
        receipt.gate = Some(gate);
        if gate_failed {
            let gate = receipt.gate.clone().unwrap_or(GateRecord {
                command: config.gate.clone(),
                exit_code: -1,
                timed_out: false,
                output_tail: String::new(),
            });
            return Err(Failure {
                status: "gate_failed",
                state: ReceiptState::GateFailed,
                message: format!(
                    "gate exited with {}{}: {}",
                    gate.exit_code,
                    if gate.timed_out { " (timed out)" } else { "" },
                    gate.output_tail
                ),
                receipt,
                extra: json!({"gate": gate}),
            });
        }

        if mode == "diff" {
            let mut args: Vec<String> = vec!["diff".to_string(), "--binary".to_string()];
            args.push(format!("{base_commit}..{commit}"));
            let output = git::run(worktree_path, &args, None, "diff")
                .await
                .map_err(|error| Failure {
                    status: "internal",
                    state: ReceiptState::NeedsOperator,
                    message: error,
                    receipt: receipt.clone(),
                    extra: Value::Null,
                })?;
            if output.stdout.len() as u64 > config.diff_max_bytes {
                return Err(Failure {
                    status: "diff_too_large",
                    state: ReceiptState::NeedsOperator,
                    message: format!(
                        "the patch is {} bytes, above code.diff_max_bytes {}; use mode pr",
                        output.stdout.len(),
                        config.diff_max_bytes
                    ),
                    receipt,
                    extra: json!({"patch_bytes": output.stdout.len()}),
                });
            }
            if let Some(parent) = paths.patch.parent()
                && let Err(error) = std::fs::create_dir_all(parent)
            {
                return Err(Failure {
                    status: "internal",
                    state: ReceiptState::NeedsOperator,
                    message: format!("create {}: {error}", parent.display()),
                    receipt,
                    extra: Value::Null,
                });
            }
            if let Err(error) = std::fs::write(&paths.patch, &output.stdout) {
                return Err(Failure {
                    status: "internal",
                    state: ReceiptState::NeedsOperator,
                    message: format!("write {}: {error}", paths.patch.display()),
                    receipt,
                    extra: Value::Null,
                });
            }
            receipt.state = ReceiptState::DiffReady;
            receipt.patch = Some(paths.patch.display().to_string());
            receipt.patch_bytes = Some(output.stdout.len() as u64);
            receipt.updated_at = now();
            if let Err(error) = cleanup_task(repo, worktree_path, &branch).await {
                receipt.blocker = Some(format!("cleanup deferred: {error}"));
            }
            receipt.updated_at = now();
            let _ = receipt.write(&paths.receipt);
            return Ok(receipt);
        }

        let token_name = config.token_env.clone().unwrap_or_default();
        let token = std::env::var(&token_name)
            .ok()
            .filter(|value| !value.is_empty());
        let Some(token) = token else {
            return Err(Failure {
                status: "push_failed",
                state: ReceiptState::NeedsOperator,
                message: format!(
                    "credential {token_name} is not set; commit {} and the worktree are kept",
                    receipt.commit.as_deref().unwrap_or_default()
                ),
                receipt,
                extra: Value::Null,
            });
        };
        let mut push = git::git(worktree_path);
        push.args([
            "push".to_string(),
            config.remote.clone(),
            format!("HEAD:refs/heads/{branch}"),
        ])
        .env(&token_name, &token);
        if let Err(error) = match git::capture(push, "push").await {
            Ok(output) if output.status.success() => Ok(()),
            Ok(output) => Err(format!("push: {}", git::tail(&output))),
            Err(error) => Err(error),
        } {
            return Err(Failure {
                status: "push_failed",
                state: ReceiptState::NeedsOperator,
                message: format!(
                    "{error}; commit {} and the worktree are kept",
                    receipt.commit.as_deref().unwrap_or_default()
                ),
                receipt,
                extra: Value::Null,
            });
        }
        let pull_request =
            match open_pull_request(config, worktree_path, &base, &branch, &receipt).await {
                Ok(pull_request) => pull_request,
                Err(error) => {
                    return Err(Failure {
                        status: "pull_request_failed",
                        state: ReceiptState::NeedsOperator,
                        message: format!(
                            "{error}; branch {branch} and commit {} are pushed, open the pull \
                             request by hand (the tool never pushes twice)",
                            receipt.commit.as_deref().unwrap_or_default()
                        ),
                        receipt,
                        extra: Value::Null,
                    });
                }
            };
        receipt.pull_request = Some(pull_request);
        receipt.state = ReceiptState::PrOpen;
        receipt.updated_at = now();
        if let Err(error) = receipt.write(&paths.receipt) {
            return Err(Failure {
                status: "internal",
                state: ReceiptState::PrOpen,
                message: error,
                receipt,
                extra: Value::Null,
            });
        }
        Ok(receipt)
    }
}

async fn some_head(dir: &Path) -> Option<String> {
    git::line(dir, &["rev-parse", "HEAD"], None, "head")
        .await
        .ok()
}

pub(crate) async fn is_dirty(dir: &Path) -> Result<bool, String> {
    let output = git::run(dir, &["status", "--porcelain"], None, "status").await?;
    Ok(!String::from_utf8_lossy(&output.stdout).trim().is_empty())
}

async fn ref_exists(repo: &Path, refname: &str) -> bool {
    git::run(
        repo,
        &["show-ref", "--verify", "--quiet", refname],
        None,
        "show-ref",
    )
    .await
    .is_ok_and(|output| output.status.success())
}

struct StagingFailure {
    status: &'static str,
    message: String,
    paths: Vec<String>,
}

async fn stage_and_commit(
    config: &CodeConfig,
    worktree: &Path,
    request: &TaskRequest,
) -> Result<String, StagingFailure> {
    let changes = status_changes(worktree)
        .await
        .map_err(|error| StagingFailure {
            status: "internal",
            message: error,
            paths: Vec::new(),
        })?;
    let scopes: Option<Vec<String>> = request.paths.as_ref().map(|paths| {
        paths
            .iter()
            .filter_map(|path| normalize_scope(path).ok())
            .collect()
    });
    let mut tracked: Vec<String> = Vec::new();
    let mut untracked: Vec<String> = Vec::new();
    let mut outside: Vec<String> = Vec::new();
    for change in &changes {
        if change.untracked {
            untracked.push(change.path.clone());
        } else {
            tracked.push(change.path.clone());
        }
        if let Some(old) = &change.original {
            if change.untracked {
                untracked.push(old.clone());
            } else {
                tracked.push(old.clone());
            }
        }
    }
    if let Some(scopes) = &scopes {
        for path in tracked.iter().chain(untracked.iter()) {
            if !in_scope(path, scopes) {
                outside.push(path.clone());
            }
        }
        if !outside.is_empty() {
            outside.sort();
            outside.dedup();
            return Err(StagingFailure {
                status: "scope_violation",
                message: format!(
                    "changes outside paths {}: {}",
                    scopes.join(", "),
                    outside.join(", ")
                ),
                paths: outside,
            });
        }
    }
    let mut artifacts: Vec<String> = Vec::new();
    if scopes.is_none() {
        for path in &untracked {
            if is_artifact(path) {
                artifacts.push(path.clone());
            }
        }
        if !artifacts.is_empty() {
            artifacts.sort();
            artifacts.dedup();
            return Err(StagingFailure {
                status: "artifact_present",
                message: format!("refusing to stage artifacts: {}", artifacts.join(", ")),
                paths: artifacts,
            });
        }
    }
    let mut add: Vec<String> = vec!["add".to_string(), "-u".to_string()];
    git::ok(worktree, &add, None, "git add -u")
        .await
        .map_err(|error| StagingFailure {
            status: "staging_failed",
            message: error,
            paths: Vec::new(),
        })?;
    for path in &untracked {
        add = vec!["add".to_string(), "--".to_string(), path.clone()];
        git::ok(worktree, &add, None, "git add")
            .await
            .map_err(|error| StagingFailure {
                status: "staging_failed",
                message: error,
                paths: Vec::new(),
            })?;
    }
    let staged = git::run(
        worktree,
        &["diff", "--cached", "--name-only"],
        None,
        "staged",
    )
    .await
    .map_err(|error| StagingFailure {
        status: "internal",
        message: error,
        paths: Vec::new(),
    })?;
    if String::from_utf8_lossy(&staged.stdout).trim().is_empty() {
        return Err(StagingFailure {
            status: "no_changes",
            message: "nothing to commit after staging".to_string(),
            paths: Vec::new(),
        });
    }
    let subject = commit_subject(&request.task);
    let mut args: Vec<String> = Vec::new();
    if let Some((name, email)) = &config.author {
        args.push("-c".to_string());
        args.push(format!("user.name={name}"));
        args.push("-c".to_string());
        args.push(format!("user.email={email}"));
    }
    args.push("commit".to_string());
    args.push("-m".to_string());
    args.push(subject);
    git::ok(worktree, &args, None, "commit")
        .await
        .map_err(|error| StagingFailure {
            status: "commit_failed",
            message: error,
            paths: Vec::new(),
        })?;
    git::line(worktree, &["rev-parse", "HEAD"], None, "head")
        .await
        .map_err(|error| StagingFailure {
            status: "internal",
            message: error,
            paths: Vec::new(),
        })
}

struct StatusChange {
    untracked: bool,
    path: String,
    original: Option<String>,
}

async fn status_changes(dir: &Path) -> Result<Vec<StatusChange>, String> {
    let output = git::run(dir, &["status", "--porcelain", "-z"], None, "status").await?;
    let bytes = output.stdout;
    let mut entries = bytes.split(|byte| *byte == 0);
    let mut changes = Vec::new();
    while let Some(entry) = entries.next() {
        if entry.is_empty() {
            continue;
        }
        if entry.len() < 3 {
            return Err("git status entry is malformed".to_string());
        }
        let index = entry[0] as char;
        let work = entry[1] as char;
        let path = String::from_utf8_lossy(&entry[3..]).to_string();
        let renamed = matches!(index, 'R' | 'C') || matches!(work, 'R' | 'C');
        let original = if renamed {
            entries
                .next()
                .map(|value| String::from_utf8_lossy(value).to_string())
        } else {
            None
        };
        changes.push(StatusChange {
            untracked: index == '?' && work == '?',
            path,
            original,
        });
    }
    Ok(changes)
}

async fn changed_paths(dir: &Path, base_commit: &str, commit: &str) -> Result<Vec<String>, String> {
    let output = git::run(
        dir,
        &["diff", "--name-only", &format!("{base_commit}..{commit}")],
        None,
        "changed paths",
    )
    .await?;
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToString::to_string)
        .collect())
}

async fn cleanup_task(repo: &Path, worktree: &Path, branch: &str) -> Result<(), String> {
    remove_worktree(repo, worktree).await?;
    delete_branch(repo, branch).await
}

pub(crate) async fn remove_worktree(repo: &Path, worktree: &Path) -> Result<(), String> {
    if !worktree.exists() {
        return git::ok(repo, &["worktree", "prune"], None, "worktree prune").await;
    }
    git::ok(
        repo,
        &[
            "worktree".to_string(),
            "remove".to_string(),
            worktree.display().to_string(),
        ],
        None,
        "worktree remove",
    )
    .await
}

pub(crate) async fn delete_branch(repo: &Path, branch: &str) -> Result<(), String> {
    if !ref_exists(repo, &format!("refs/heads/{branch}")).await {
        return Ok(());
    }
    git::ok(repo, &["branch", "-D", branch], None, "branch delete").await
}

async fn run_gate(config: &CodeConfig, worktree: &Path) -> Result<GateRecord, String> {
    let mut command = tokio::process::Command::new("sh");
    command
        .arg("-c")
        .arg(&config.gate)
        .current_dir(worktree)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(target_dir) = &config.target_dir {
        command.env("CARGO_TARGET_DIR", target_dir);
    }
    if let Some(variable) = &config.token_env {
        command.env_remove(variable);
    }
    #[cfg(unix)]
    command.process_group(0);
    let child = command
        .spawn()
        .map_err(|error| format!("gate did not start: {error}"))?;
    let pid = child.id();
    let handle = tokio::spawn(async move { child.wait_with_output().await });
    match tokio::time::timeout(
        Duration::from_millis(config.gate_timeout_ms.max(1_000)),
        handle,
    )
    .await
    {
        Ok(Ok(Ok(output))) => Ok(GateRecord {
            command: config.gate.clone(),
            exit_code: output.status.code().unwrap_or(-1),
            timed_out: false,
            output_tail: git::tail(&output),
        }),
        Ok(Ok(Err(error))) => Err(format!("gate: {error}")),
        Ok(Err(error)) => Err(format!("gate: {error}")),
        Err(_) => {
            if let Some(pid) = pid {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL".to_string(), format!("-{pid}")])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status();
            }
            Ok(GateRecord {
                command: config.gate.clone(),
                exit_code: -1,
                timed_out: true,
                output_tail: String::new(),
            })
        }
    }
}

pub(crate) fn gh(config: &CodeConfig) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(&config.gh);
    command.env("GIT_TERMINAL_PROMPT", "0");
    if let Some(variable) = &config.token_env
        && let Ok(value) = std::env::var(variable)
    {
        command.env(variable, value);
    }
    command
}

pub(crate) async fn gh_output(
    config: &CodeConfig,
    args: &[&str],
    body: Option<&str>,
    what: &str,
) -> Result<std::process::Output, String> {
    let mut command = gh(config);
    command.args(args);
    match body {
        Some(body) => {
            use tokio::io::AsyncWriteExt as _;
            command.stdin(std::process::Stdio::piped());
            command.stdout(std::process::Stdio::piped());
            command.stderr(std::process::Stdio::piped());
            let mut child = command
                .spawn()
                .map_err(|error| format!("{what}: {error}"))?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin
                    .write_all(body.as_bytes())
                    .await
                    .map_err(|error| format!("{what}: stdin: {error}"))?;
                drop(stdin);
            }
            child
                .wait_with_output()
                .await
                .map_err(|error| format!("{what}: {error}"))
        }
        None => git::capture(command, what).await,
    }
}

#[derive(Debug, Deserialize)]
struct PrSummary {
    number: u64,
    url: String,
    #[serde(rename = "headRefName")]
    head_ref_name: String,
    #[serde(rename = "baseRefName")]
    base_ref_name: String,
}

async fn open_pull_request(
    config: &CodeConfig,
    worktree: &Path,
    base: &str,
    branch: &str,
    receipt: &CodeReceipt,
) -> Result<PullRequestRecord, String> {
    let listing = gh_output(
        config,
        &[
            "pr",
            "list",
            "--head",
            branch,
            "--state",
            "open",
            "--json",
            "number,url,headRefName,baseRefName",
        ],
        None,
        "gh pr list",
    )
    .await?;
    if !listing.status.success() {
        return Err(format!("gh pr list: {}", git::tail(&listing)));
    }
    let existing: Vec<PrSummary> =
        serde_json::from_slice(&listing.stdout).map_err(|error| format!("gh pr list: {error}"))?;
    if let Some(existing) = existing
        .into_iter()
        .find(|existing| existing.head_ref_name == branch)
    {
        return Ok(PullRequestRecord {
            number: Some(existing.number),
            url: Some(existing.url),
            base: existing.base_ref_name,
            head: branch.to_string(),
        });
    }
    let title = pull_request_title(&receipt.task);
    let body = pull_request_body(receipt);
    let created = gh_output(
        config,
        &[
            "pr",
            "create",
            "--base",
            base,
            "--head",
            branch,
            "--title",
            &title,
            "--body-file",
            "-",
        ],
        Some(&body),
        "gh pr create",
    )
    .await?;
    if !created.status.success() {
        return Err(format!("gh pr create: {}", git::tail(&created)));
    }
    let url = String::from_utf8_lossy(&created.stdout)
        .lines()
        .map(str::trim)
        .rfind(|line| line.starts_with("http"))
        .map(ToString::to_string)
        .ok_or_else(|| {
            format!(
                "gh pr create printed no url: {}",
                git::tail_text(&created.stdout)
            )
        })?;
    let number = url
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .and_then(|value| value.parse::<u64>().ok());
    let _ = worktree;
    Ok(PullRequestRecord {
        number,
        url: Some(url),
        base: base.to_string(),
        head: branch.to_string(),
    })
}

fn pull_request_body(receipt: &CodeReceipt) -> String {
    let mut body = String::new();
    body.push_str(&receipt.task);
    body.push_str("\n\n");
    body.push_str(&format!("- agent: {}\n", receipt.agent));
    body.push_str(&format!(
        "- commit: {}\n",
        receipt.commit.as_deref().unwrap_or_default()
    ));
    body.push_str(&format!("- base: {}\n", receipt.base));
    body.push_str("- staged:\n");
    for path in &receipt.staged {
        body.push_str(&format!("  - {path}\n"));
    }
    if let Some(gate) = &receipt.gate {
        body.push_str(&format!(
            "\nGate {} exited with {}{}\n\n{}\n",
            gate.command,
            gate.exit_code,
            if gate.timed_out { " (timed out)" } else { "" },
            gate.output_tail
        ));
    }
    body.push_str(&format!("\nKian-Code: {}\n", receipt.task_id));
    body
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::test_support::git as test_git;
    use crate::code::test_support::{
        Scratch, branch_tip, commit_file, config, connect_remote, init_remote, init_repo, write,
        write_script,
    };
    use std::path::PathBuf;

    fn adapter(scratch: &Scratch, name: &str, body: &str) -> PathBuf {
        let path = scratch.path().join(name);
        write_script(&path, &format!("#!/bin/sh\nset -e\n{body}\n"));
        path
    }

    fn settings(config: &CodeConfig, adapter: &Path) -> AgentSettings {
        let mut settings = agent_settings(config);
        settings
            .bins
            .insert("claude".to_string(), adapter.display().to_string());
        settings
    }

    fn tool_with_session(config: &CodeConfig, adapter: &Path, session: SessionId) -> CodeTaskTool {
        CodeTaskTool {
            config: Arc::new(config.clone()),
            session,
            slots: Arc::new(Semaphore::new(1)),
            agent: Arc::new(settings(config, adapter)),
        }
    }

    fn tool_for(config: &CodeConfig, adapter: &Path) -> (CodeTaskTool, SessionId) {
        let session = SessionId(uuid::Uuid::new_v4());
        (tool_with_session(config, adapter, session), session)
    }

    struct BaseScope(Arc<dyn ToolProvider>);

    impl ToolScope for BaseScope {
        fn tools_for(&self, _session: SessionId) -> Arc<dyn ToolProvider> {
            Arc::clone(&self.0)
        }
    }

    struct ReadTools;

    impl ToolProvider for ReadTools {
        fn schemas(&self) -> Vec<ToolSchema> {
            vec![ToolSchema {
                name: "read".to_string(),
                description: "read a file".to_string(),
                parameters: json!({"type": "object"}),
            }]
        }

        fn invoke(&self, call: ToolCall) -> BoxFuture<'static, Result<ToolResult, ToolError>> {
            Box::pin(async move {
                Ok(ToolResult {
                    call_id: call.id,
                    output: json!({}),
                    is_error: false,
                    redactions: Vec::new(),
                })
            })
        }
    }

    #[test]
    fn the_scope_mounts_the_code_tool_beside_the_base_tools() {
        let scratch = Scratch::new("code-scope");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let scope = CodeTaskScope::new(Arc::new(BaseScope(Arc::new(ReadTools))), Arc::new(config));
        let schemas = scope.tools_for(SessionId(uuid::Uuid::new_v4())).schemas();
        let names = schemas
            .iter()
            .map(|schema| schema.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["read".to_string(), CODE_TASK_TOOL.to_string()]);
        let code_task = schemas
            .iter()
            .find(|schema| schema.name == CODE_TASK_TOOL)
            .expect("the code tool is mounted");
        assert!(code_task.parameters["properties"].get("model").is_none());
        assert!(code_task.parameters["properties"].get("agent").is_some());
    }

    async fn call(tool: &CodeTaskTool, call_id: &str, arguments: Value) -> ToolResult {
        tool.invoke(ToolCall {
            id: call_id.to_string(),
            name: CODE_TASK_TOOL.to_string(),
            arguments,
        })
        .await
        .expect("a code task call")
    }

    fn status(result: &ToolResult) -> &str {
        result.output["status"].as_str().unwrap_or_default()
    }

    fn receipt_of(result: &ToolResult) -> CodeReceipt {
        serde_json::from_value(result.output["receipt"].clone()).expect("receipt json")
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap_or_default()
    }

    fn fake_gh(scratch: &Scratch, token: &str) -> PathBuf {
        let dir = scratch.path().join("gh");
        std::fs::create_dir_all(&dir).expect("gh marker dir");
        let script = scratch.path().join("gh.sh");
        let body = format!(
            "#!/bin/sh\ndir={dir}\nprintf '%s\\n' \"$*\" >> \"$dir/args\"\n\
             verb=\"$2\"\n\
             if [ \"$verb\" = \"list\" ]; then\n  cat \"$dir/list.json\"\n  exit 0\nfi\n\
             if [ \"$verb\" = \"create\" ]; then\n  cat > \"$dir/body\"\n  printenv {token} > \"$dir/gh-token\" || true\n  printf 'https://example.invalid/pull/42\\n'\n  exit 0\nfi\n\
             if [ \"$verb\" = \"view\" ]; then\n  cat \"$dir/view.json\"\n  exit 0\nfi\nexit 1\n",
            dir = dir.display(),
            token = token,
        );
        write_script(&script, &body);
        write(&dir.join("list.json"), "[]\n");
        script
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_that_leaves_no_changes_is_cleaned_up() {
        let scratch = Scratch::new("code-no-changes");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let config = config(&repo);
        let adapter = adapter(&scratch, "no-changes.sh", "exit 0");
        let (tool, session) = tool_for(&config, &adapter);
        let result = call(
            &tool,
            "c1",
            json!({"task": "nothing to do", "mode": "diff"}),
        )
        .await;
        assert!(result.is_error, "{}", result.output);
        assert_eq!(status(&result), "no_changes");
        let receipt = receipt_of(&result);
        assert_eq!(receipt.state, ReceiptState::Cleaned);
        let paths = config.paths(session, "c1");
        assert!(!paths.worktree.exists(), "the worktree is removed");
        assert!(
            branch_tip(&repo, &paths.branch).is_none(),
            "the branch is deleted"
        );
        assert!(paths.receipt.exists(), "the receipt is evidence");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tool_stages_tracked_and_new_files_then_returns_a_patch() {
        let scratch = Scratch::new("code-diff");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        commit_file(&repo, ".gitignore", "secret.txt\n", "ignore secret.txt");
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "diff.sh",
            "printf 'two\\n' >> README.md\nmkdir -p notes\nprintf 'note\\n' > notes/new.md\nprintf 'secret\\n' > secret.txt",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let result = call(
            &tool,
            "d1",
            json!({"task": "Add notes\n\nwith detail", "mode": "diff"}),
        )
        .await;
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(status(&result), "diff_ready");
        let receipt = receipt_of(&result);
        assert_eq!(receipt.state, ReceiptState::DiffReady);
        let paths = config.paths(session, "d1");
        let patch = read(&paths.patch);
        assert!(patch.contains("notes/new.md"), "{patch}");
        assert!(patch.contains("README.md"), "{patch}");
        assert!(
            !patch.contains("secret.txt"),
            "ignored files are never staged"
        );
        assert_eq!(
            receipt.staged,
            vec!["README.md".to_string(), "notes/new.md".to_string()]
        );
        assert_eq!(receipt.patch_bytes, Some(patch.len() as u64));
        let commit = receipt.commit.clone().expect("commit");
        assert_eq!(
            test_git(&repo, &["show", "-s", "--format=%s", &commit]),
            "kian: Add notes"
        );
        assert_eq!(
            test_git(&repo, &["show", "-s", "--format=%an <%ae>", &commit]),
            "Kian Code <code@kian.dev>"
        );
        assert_eq!(
            test_git(&repo, &["show", "--name-only", "--format=", &commit]),
            "README.md\nnotes/new.md"
        );
        assert!(!paths.worktree.exists(), "diff mode removes the worktree");
        assert!(branch_tip(&repo, &paths.branch).is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tool_stages_only_changes_inside_paths() {
        let scratch = Scratch::new("code-scope");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "scope.sh",
            "mkdir -p src\nprintf 'outside\\n' > other.txt\nprintf 'inside\\n' > src/lib.rs",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(
            &tool,
            "s1",
            json!({"task": "change src", "mode": "diff", "paths": ["src/"]}),
        )
        .await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "scope_violation");
        assert_eq!(refused.output["paths"], json!(["other.txt"]));
        let receipt = receipt_of(&refused);
        assert_eq!(receipt.state, ReceiptState::NeedsOperator);
        let paths = config.paths(session, "s1");
        assert!(paths.worktree.exists(), "the worktree is kept as evidence");
        assert_eq!(
            branch_tip(&repo, &paths.branch),
            branch_tip(&repo, "main"),
            "nothing is committed past the base"
        );
        assert!(receipt.commit.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tool_commits_only_files_inside_paths() {
        let scratch = Scratch::new("code-scope-ok");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "scope-ok.sh",
            "mkdir -p src\nprintf 'inside\\n' > src/lib.rs",
        );
        let (tool, _) = tool_for(&config, &adapter);
        let result = call(
            &tool,
            "s2",
            json!({"task": "add src/lib.rs", "mode": "diff", "paths": ["src"]}),
        )
        .await;
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(status(&result), "diff_ready");
        let receipt = receipt_of(&result);
        assert_eq!(receipt.staged, vec!["src/lib.rs".to_string()]);
        let commit = receipt.commit.clone().expect("commit");
        assert_eq!(
            test_git(&repo, &["show", "--name-only", "--format=", &commit]),
            "src/lib.rs"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tool_refuses_untracked_artifacts() {
        let scratch = Scratch::new("code-artifact");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "artifact.sh",
            "mkdir -p target/debug\nprintf 'bin\\n' > target/debug/out.bin",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(&tool, "a1", json!({"task": "build it", "mode": "diff"})).await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "artifact_present");
        assert_eq!(refused.output["paths"], json!(["target/"]));
        let paths = config.paths(session, "a1");
        assert!(paths.worktree.exists(), "the worktree is kept as evidence");
        assert_eq!(branch_tip(&repo, &paths.branch), branch_tip(&repo, "main"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_that_commits_once_keeps_its_commit() {
        let scratch = Scratch::new("code-agent-commit");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "commit.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
        );
        let (tool, _) = tool_for(&config, &adapter);
        let result = call(&tool, "ac1", json!({"task": "add a line", "mode": "diff"})).await;
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(status(&result), "diff_ready");
        let receipt = receipt_of(&result);
        let commit = receipt.commit.clone().expect("commit");
        assert_eq!(
            test_git(&repo, &["show", "-s", "--format=%s", &commit]),
            "agent commit"
        );
        assert_eq!(receipt.staged, vec!["README.md".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_that_leaves_history_needs_an_operator() {
        let scratch = Scratch::new("code-history");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "history.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'first'\nprintf 'three\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'second'",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(&tool, "h1", json!({"task": "two commits", "mode": "diff"})).await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "agent_left_history");
        let receipt = receipt_of(&refused);
        assert_eq!(receipt.state, ReceiptState::NeedsOperator);
        let paths = config.paths(session, "h1");
        let tip = branch_tip(&repo, &paths.branch).expect("branch");
        assert_eq!(receipt.commit.as_deref(), Some(tip.as_str()));
        assert!(paths.worktree.exists(), "the worktree is kept");
        assert_eq!(
            test_git(
                &repo,
                &["rev-list", "--count", &format!("main..{}", paths.branch)]
            ),
            "2"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_that_commits_then_edits_needs_an_operator() {
        let scratch = Scratch::new("code-history-dirty");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "dirty.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'first'\nprintf 'three\\n' >> README.md",
        );
        let (tool, _) = tool_for(&config, &adapter);
        let refused = call(
            &tool,
            "h2",
            json!({"task": "commit then edit", "mode": "diff"}),
        )
        .await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "agent_left_history");
        assert!(
            refused.output["error"]
                .as_str()
                .unwrap_or_default()
                .contains("uncommitted")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_failure_keeps_the_worktree() {
        let scratch = Scratch::new("code-agent-fail");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(
            &scratch,
            "fail.sh",
            "printf 'adapter exploded\\n' >&2\nexit 3",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(&tool, "f1", json!({"task": "fail", "mode": "diff"})).await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "agent_failed");
        assert_eq!(refused.output["exit_code"], json!(3));
        let receipt = receipt_of(&refused);
        assert_eq!(receipt.state, ReceiptState::NeedsOperator);
        assert!(config.paths(session, "f1").worktree.exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_gate_failure_keeps_the_commit_and_the_worktree() {
        let scratch = Scratch::new("code-gate");
        let repo = init_repo(scratch.path());
        let mut config = config(&repo);
        config.gate = "printf 'boom\\n'; exit 7".to_string();
        let adapter = adapter(
            &scratch,
            "gate.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(&tool, "g1", json!({"task": "gate me", "mode": "diff"})).await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "gate_failed");
        let receipt = receipt_of(&refused);
        assert_eq!(receipt.state, ReceiptState::GateFailed);
        assert_eq!(receipt.gate.as_ref().map(|gate| gate.exit_code), Some(7));
        assert!(receipt.gate.as_ref().unwrap().output_tail.contains("boom"));
        assert!(receipt.commit.is_some());
        let paths = config.paths(session, "g1");
        assert!(paths.worktree.exists(), "the worktree is kept");
        assert!(!paths.patch.exists(), "no patch on a failed gate");
        assert!(branch_tip(&repo, &paths.branch).is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_patch_above_the_cap_is_refused() {
        let scratch = Scratch::new("code-cap");
        let repo = init_repo(scratch.path());
        let mut config = config(&repo);
        config.diff_max_bytes = 10;
        let adapter = adapter(
            &scratch,
            "cap.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
        );
        let (tool, session) = tool_for(&config, &adapter);
        let refused = call(&tool, "cap1", json!({"task": "too big", "mode": "diff"})).await;
        assert!(refused.is_error);
        assert_eq!(status(&refused), "diff_too_large");
        assert!(refused.output["patch_bytes"].as_u64().unwrap_or(0) > 10);
        let paths = config.paths(session, "cap1");
        assert!(paths.worktree.exists());
        assert!(!paths.patch.exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pr_mode_pushes_once_and_opens_one_pull_request() {
        let scratch = Scratch::new("code-pr");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let token = "KIAN_CODE_TOKEN_PUSH";
        unsafe { std::env::set_var(token, "secret-token-value") };
        let mut config = config(&repo);
        config.token_env = Some(token.to_string());
        config.gh = fake_gh(&scratch, token);
        let marker = scratch.path().join("gh");
        let adapter = adapter(
            &scratch,
            "pr.sh",
            &format!(
                "printenv {token} > \"{}/agent-token\" || true\nprintf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
                scratch.path().display()
            ),
        );
        let (tool, session) = tool_for(&config, &adapter);
        let result = call(&tool, "p1", json!({"task": "Open a pull request"})).await;
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(status(&result), "pr_open");
        let receipt = receipt_of(&result);
        assert_eq!(receipt.state, ReceiptState::PrOpen);
        let paths = config.paths(session, "p1");
        let pull_request = receipt.pull_request.clone().expect("pull request");
        assert_eq!(pull_request.number, Some(42));
        assert_eq!(
            pull_request.url.as_deref(),
            Some("https://example.invalid/pull/42")
        );
        assert_eq!(read(&marker.join("gh-token")).trim(), "secret-token-value");
        assert_eq!(
            read(&scratch.path().join("agent-token")),
            "",
            "the agent never sees the push credential"
        );
        let body = read(&marker.join("body"));
        assert!(body.contains("Kian-Code: "), "{body}");
        assert!(body.contains(&receipt.task_id), "{body}");
        let args = read(&marker.join("args"));
        assert!(args.contains("create"), "{args}");
        let remote_branch = test_git(&repo, &["ls-remote", "--heads", "origin", &paths.branch]);
        assert!(
            remote_branch.starts_with(receipt.commit.as_deref().unwrap_or_default()),
            "the pushed tip is the receipt commit: {remote_branch}"
        );
        assert!(
            paths.worktree.exists(),
            "pr mode keeps the worktree until merge"
        );
        unsafe { std::env::remove_var(token) };
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pr_mode_adopts_an_existing_pull_request_for_the_head() {
        let scratch = Scratch::new("code-pr-adopt");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let token = "KIAN_CODE_TOKEN_ADOPT";
        unsafe { std::env::set_var(token, "adopt-token") };
        let mut config = config(&repo);
        config.token_env = Some(token.to_string());
        config.gh = fake_gh(&scratch, token);
        let marker = scratch.path().join("gh");
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, "p2");
        write(
            &marker.join("list.json"),
            &format!(
                "[{{\"number\":9,\"url\":\"https://example.invalid/pull/9\",\"headRefName\":\"{}\",\"baseRefName\":\"main\"}}]\n",
                paths.branch
            ),
        );
        let adapter = adapter(
            &scratch,
            "adopt.sh",
            "printf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
        );
        let tool = tool_with_session(&config, &adapter, session);
        let result = call(&tool, "p2", json!({"task": "Adopt the pull request"})).await;
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(status(&result), "pr_open");
        let receipt = receipt_of(&result);
        assert_eq!(
            receipt.pull_request.as_ref().and_then(|pr| pr.number),
            Some(9)
        );
        let args = read(&marker.join("args"));
        assert!(!args.contains("create"), "{args}");
        unsafe { std::env::remove_var(token) };
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_repeated_call_returns_the_existing_receipt_without_a_second_agent() {
        let scratch = Scratch::new("code-existing");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let counter = scratch.path().join("counter");
        let adapter = adapter(
            &scratch,
            "existing.sh",
            &format!(
                "printf 'run\\n' >> \"{}\"\nprintf 'two\\n' >> README.md\ngit add README.md\ngit -c user.name=Agent -c user.email=agent@kian.dev commit -q -m 'agent commit'",
                counter.display()
            ),
        );
        let (tool, _) = tool_for(&config, &adapter);
        let first = call(&tool, "r1", json!({"task": "one run", "mode": "diff"})).await;
        assert_eq!(status(&first), "diff_ready");
        let second = call(&tool, "r1", json!({"task": "one run", "mode": "diff"})).await;
        assert!(!second.is_error);
        assert_eq!(status(&second), "receipt_exists");
        assert_eq!(receipt_of(&second).task_id, receipt_of(&first).task_id);
        assert_eq!(read(&counter), "run\n");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn preflight_refusals_leave_no_worktree_behind() {
        let scratch = Scratch::new("code-preflight");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let adapter = adapter(&scratch, "preflight.sh", "exit 0");
        let (tool, session) = tool_for(&config, &adapter);
        let missing = call(
            &tool,
            "b0",
            json!({"task": "no base", "base": "missing", "mode": "diff"}),
        )
        .await;
        assert_eq!(status(&missing), "base_missing");
        assert!(!config.paths(session, "b0").worktree.exists());

        let branch_paths = config.paths(session, "b1");
        test_git(&repo, &["branch", &branch_paths.branch, "main"]);
        let exists = call(&tool, "b1", json!({"task": "branch", "mode": "diff"})).await;
        assert_eq!(status(&exists), "branch_exists");

        let worktree_paths = config.paths(session, "b2");
        std::fs::create_dir_all(&worktree_paths.worktree).expect("worktree path");
        let occupied = call(&tool, "b2", json!({"task": "worktree", "mode": "diff"})).await;
        assert_eq!(status(&occupied), "worktree_exists");

        let credential = call(&tool, "b3", json!({"task": "push it"})).await;
        assert_eq!(status(&credential), "credential_missing");

        let invalid = call(&tool, "b4", json!({"task": ""})).await;
        assert_eq!(status(&invalid), "invalid_input");
        assert!(!config.paths(session, "b4").receipt.exists());
    }
}
