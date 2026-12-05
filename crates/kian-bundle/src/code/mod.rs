//! Local coding tasks (ADR-129, ADR-001): a worktree, a coding agent, a gate,
//! a commit, a pull request and the reconcile receipt.

mod git;
mod reconcile;
mod task;

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use kian_cli::config::CodeSection;
use kian_core::model::SessionId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use reconcile::{Options, Report, reconcile};
pub(crate) use task::{CodeTaskScope, WorkerToolScope};

/// The one tool a configured deployment adds to every worker session.
pub(crate) const CODE_TASK_TOOL: &str = "code_task";

/// How much child output a receipt or a refusal carries.
pub(crate) const OUTPUT_TAIL_BYTES: usize = 4096;

/// A lock older than this, or one whose pid is gone, is reclaimed.
pub(crate) const LOCK_STALE: Duration = Duration::from_secs(3600);

const BRANCH_PREFIX: &str = "kian/code/";

/// The typed view of the code section (ADR-129 D6).
#[derive(Debug, Clone)]
pub struct CodeConfig {
    pub repo: PathBuf,
    pub base: String,
    pub remote: String,
    pub gate: String,
    pub target_dir: Option<PathBuf>,
    pub author: Option<(String, String)>,
    pub token_env: Option<String>,
    pub diff_max_bytes: u64,
    pub timeout_ms: u64,
    pub gate_timeout_ms: u64,
    pub max_concurrent: u32,
    pub agent: String,
    pub gh: PathBuf,
}

impl CodeConfig {
    #[must_use]
    pub fn from_section(section: &CodeSection) -> Self {
        Self {
            repo: PathBuf::from(&section.repo),
            base: section.base.clone(),
            remote: section.remote.clone(),
            gate: section.gate.clone(),
            target_dir: section.target_dir.as_ref().map(PathBuf::from),
            author: section
                .author
                .as_ref()
                .map(|author| (author.name.clone(), author.email.clone())),
            token_env: section.token_env.clone(),
            diff_max_bytes: section.diff_max_bytes,
            timeout_ms: section.timeout_ms,
            gate_timeout_ms: section.gate_timeout_ms,
            max_concurrent: section.max_concurrent,
            agent: section.agent.clone(),
            gh: PathBuf::from("gh"),
        }
    }

    pub(crate) fn paths(&self, session: SessionId, call_id: &str) -> TaskPaths {
        TaskPaths::new(&self.repo, task_id(session, call_id))
    }
}

/// The repository objects one tool call derives; a model never names them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskPaths {
    pub task_id: String,
    pub branch: String,
    pub worktree: PathBuf,
    pub receipt: PathBuf,
    pub patch: PathBuf,
    pub lock: PathBuf,
}

impl TaskPaths {
    pub(crate) fn new(repo: &Path, task_id: String) -> Self {
        let code = repo.join(".agents").join("code");
        Self {
            branch: format!("{BRANCH_PREFIX}{task_id}"),
            worktree: repo
                .join(".agents")
                .join("worktrees")
                .join(format!("code-{task_id}")),
            receipt: code.join(format!("{task_id}.json")),
            patch: code.join(format!("{task_id}.patch")),
            lock: code.join(format!("{task_id}.lock")),
            task_id,
        }
    }
}

/// task_id = uuid_v5(NAMESPACE_URL, "kian:code:{session_id}:{call_id}").
#[must_use]
pub(crate) fn task_id(session: SessionId, call_id: &str) -> String {
    let key = format!("kian:code:{}:{call_id}", session.0);
    Uuid::new_v5(&Uuid::NAMESPACE_URL, key.as_bytes()).to_string()
}

/// The receipt state machine (ADR-129 D5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptState {
    Running,
    PrOpen,
    DiffReady,
    Cleaned,
    Merged,
    NeedsOperator,
    GateFailed,
}

impl ReceiptState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::PrOpen => "pr_open",
            Self::DiffReady => "diff_ready",
            Self::Cleaned => "cleaned",
            Self::Merged => "merged",
            Self::NeedsOperator => "needs_operator",
            Self::GateFailed => "gate_failed",
        }
    }

    #[must_use]
    pub fn is_waiting(self) -> bool {
        matches!(self, Self::Running | Self::PrOpen)
    }
}

impl std::fmt::Display for ReceiptState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One gate run, as evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateRecord {
    pub command: String,
    pub exit_code: i32,
    pub timed_out: bool,
    pub output_tail: String,
}

/// The pull request a receipt tracks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequestRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub base: String,
    pub head: String,
}

impl PullRequestRecord {
    #[must_use]
    pub fn is_this_head(&self, head: &str) -> bool {
        self.head == head
    }
}

/// The durable task receipt at <repo>/.agents/code/<task_id>.json.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeReceipt {
    pub task_id: String,
    pub session_id: String,
    pub call_id: String,
    pub task: String,
    pub agent: String,
    pub mode: String,
    pub base: String,
    pub branch: String,
    pub worktree: String,
    pub state: ReceiptState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub staged: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<GateRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<PullRequestRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl CodeReceipt {
    pub(crate) fn new(
        paths: &TaskPaths,
        session: SessionId,
        call_id: &str,
        task: &str,
        agent: &str,
        mode: &str,
        base: &str,
    ) -> Self {
        let now = now();
        Self {
            task_id: paths.task_id.clone(),
            session_id: session.0.to_string(),
            call_id: call_id.to_string(),
            task: task.to_string(),
            agent: agent.to_string(),
            mode: mode.to_string(),
            base: base.to_string(),
            branch: paths.branch.clone(),
            worktree: paths.worktree.display().to_string(),
            state: ReceiptState::Running,
            commit: None,
            base_commit: None,
            staged: Vec::new(),
            gate: None,
            patch: None,
            patch_bytes: None,
            pull_request: None,
            blocker: None,
            created_at: now.clone(),
            updated_at: now,
        }
    }

    pub(crate) fn write(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("create {}: {error}", parent.display()))?;
        }
        let body = serde_json::to_vec_pretty(self)
            .map_err(|error| format!("serialize receipt: {error}"))?;
        let temporary = path.with_extension("json.tmp");
        std::fs::write(&temporary, &body)
            .map_err(|error| format!("write {}: {error}", temporary.display()))?;
        std::fs::rename(&temporary, path).map_err(|error| {
            format!(
                "rename {} -> {}: {error}",
                temporary.display(),
                path.display()
            )
        })
    }

    pub(crate) fn read(path: &Path) -> Result<Self, String> {
        let body =
            std::fs::read(path).map_err(|error| format!("read {}: {error}", path.display()))?;
        serde_json::from_slice(&body).map_err(|error| format!("parse {}: {error}", path.display()))
    }

    /// Reconcile trusts a receipt only when its names derive from its task id.
    pub(crate) fn validate(&self, repo: &Path) -> Result<(), String> {
        if Uuid::parse_str(&self.task_id).is_err() {
            return Err(format!("task id {} is not a uuid", self.task_id));
        }
        let expected = TaskPaths::new(repo, self.task_id.clone());
        if self.branch != expected.branch {
            return Err(format!(
                "branch {} does not derive from task id {}",
                self.branch, self.task_id
            ));
        }
        let worktree = Path::new(&self.worktree);
        if worktree != expected.worktree {
            return Err(format!(
                "worktree {} does not derive from task id {}",
                worktree.display(),
                self.task_id
            ));
        }
        if self.base.trim().is_empty() || self.base.chars().any(char::is_whitespace) {
            return Err(format!("base {} is not a branch name", self.base));
        }
        match self.mode.as_str() {
            "pr" | "diff" => Ok(()),
            other => Err(format!("mode {other} is not pr or diff")),
        }
    }
}

pub(crate) fn receipt_body(receipt: &CodeReceipt) -> serde_json::Value {
    serde_json::to_value(receipt).unwrap_or_else(|_| serde_json::json!({}))
}

pub(crate) fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// The first non-empty line of the task, with control characters stripped.
#[must_use]
pub(crate) fn first_line(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    line.chars().filter(|c| !c.is_control()).collect()
}

/// kian: <first line>, at most 72 bytes on a char boundary.
#[must_use]
pub(crate) fn commit_subject(task: &str) -> String {
    let mut subject = format!("kian: {}", first_line(task));
    while subject.len() > 72 {
        subject.pop();
    }
    subject
}

/// The pull request title: the task first line, at most 72 bytes.
#[must_use]
pub(crate) fn pull_request_title(task: &str) -> String {
    let mut title = first_line(task);
    if title.is_empty() {
        title = "kian code task".to_string();
    }
    while title.len() > 72 {
        title.pop();
    }
    title
}

/// The advisory locks the tool and the reconciler take.
#[derive(Debug)]
pub(crate) enum LockError {
    Conflict(Option<u32>),
    Failed(String),
}

pub(crate) struct LockGuard {
    path: PathBuf,
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct LockContent {
    pid: u32,
    created: Option<chrono::DateTime<chrono::Utc>>,
}

impl LockContent {
    fn is_stale(&self, stale: Duration) -> bool {
        if !pid_alive(self.pid) {
            return true;
        }
        self.created.is_some_and(|created| {
            chrono::Utc::now()
                .signed_duration_since(created)
                .to_std()
                .is_ok_and(|age| age > stale)
        })
    }
}

pub(crate) fn acquire_lock(path: &Path, stale: Duration) -> Result<LockGuard, LockError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| LockError::Failed(format!("create {}: {error}", parent.display())))?;
    }
    for _ in 0..4 {
        match create_lock(path) {
            Ok(()) => {
                return Ok(LockGuard {
                    path: path.to_path_buf(),
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let held = read_lock(path);
                let reclaim = match &held {
                    Some(lock) => lock.is_stale(stale),
                    None => file_age(path).is_some_and(|age| age > Duration::from_secs(60)),
                };
                if reclaim {
                    let _ = std::fs::remove_file(path);
                    tracing::info!(lock = %path.display(), "reclaimed a stale code lock");
                    continue;
                }
                return Err(LockError::Conflict(held.map(|lock| lock.pid)));
            }
            Err(error) => {
                return Err(LockError::Failed(format!(
                    "lock {}: {error}",
                    path.display()
                )));
            }
        }
    }
    Err(LockError::Conflict(None))
}

fn create_lock(path: &Path) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    writeln!(file, "{}", std::process::id())?;
    writeln!(file, "{}", now())?;
    Ok(())
}

fn read_lock(path: &Path) -> Option<LockContent> {
    let body = std::fs::read_to_string(path).ok()?;
    let mut lines = body.lines();
    let pid = lines.next()?.trim().parse().ok()?;
    let created = lines
        .next()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value.trim()).ok())
        .map(|value| value.with_timezone(&chrono::Utc));
    Some(LockContent { pid, created })
}

fn file_age(path: &Path) -> Option<Duration> {
    std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
}

fn pid_alive(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    std::process::Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(true)
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::path::{Path, PathBuf};

    use super::CodeConfig;

    pub(crate) struct Scratch {
        pub(crate) root: PathBuf,
    }

    impl Scratch {
        pub(crate) fn new(name: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("kian-code-{name}-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&root).expect("create scratch root");
            Self { root }
        }

        pub(crate) fn path(&self) -> &Path {
            &self.root
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    pub(crate) fn git(dir: &Path, args: &[&str]) -> String {
        let output = kian_cli::git_command::git_command()
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .unwrap_or_else(|error| panic!("git {}: {error}", args.join(" ")));
        assert!(
            output.status.success(),
            "git {} failed: {}{}",
            args.join(" "),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    pub(crate) fn write(path: &Path, body: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(path, body).expect("write file");
    }

    pub(crate) fn commit_file(repo: &Path, name: &str, body: &str, message: &str) {
        write(&repo.join(name), body);
        git(repo, &["add", "--", name]);
        git(repo, &["commit", "-m", message]);
    }

    /// A scratch repository with one commit on main and a configured identity.
    pub(crate) fn init_repo(root: &Path) -> PathBuf {
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).expect("create repo");
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["config", "user.name", "Kian Test"]);
        git(&repo, &["config", "user.email", "test@kian.dev"]);
        commit_file(&repo, "README.md", "one\n", "initial");
        repo
    }

    pub(crate) fn init_remote(root: &Path) -> PathBuf {
        let remote = root.join("remote.git");
        std::fs::create_dir_all(&remote).expect("create remote");
        git(&remote, &["init", "-q", "--bare"]);
        remote
    }

    pub(crate) fn connect_remote(repo: &Path, remote: &Path) {
        git(
            repo,
            &[
                "remote",
                "add",
                "origin",
                remote.to_str().expect("remote path"),
            ],
        );
        git(repo, &["push", "-q", "-u", "origin", "main"]);
    }

    pub(crate) fn write_script(path: &Path, body: &str) {
        write(path, body);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mut permissions = std::fs::metadata(path)
                .expect("script metadata")
                .permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(path, permissions).expect("script permissions");
        }
    }

    pub(crate) fn config(repo: &Path) -> CodeConfig {
        CodeConfig {
            repo: repo.to_path_buf(),
            base: "main".to_string(),
            remote: "origin".to_string(),
            gate: "true".to_string(),
            target_dir: None,
            author: Some(("Kian Code".to_string(), "code@kian.dev".to_string())),
            token_env: None,
            diff_max_bytes: 2 * 1024 * 1024,
            timeout_ms: 60_000,
            gate_timeout_ms: 60_000,
            max_concurrent: 1,
            agent: "claude".to_string(),
            gh: PathBuf::from("gh"),
        }
    }

    pub(crate) fn branch_tip(repo: &Path, branch: &str) -> Option<String> {
        let output = kian_cli::git_command::git_command()
            .arg("-C")
            .arg(repo)
            .args(["rev-parse", "--verify", "--quiet", branch])
            .output()
            .expect("git rev-parse");
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::test_support::*;

    fn section() -> CodeSection {
        serde_yaml::from_str("repo: /srv/kian/repo\nbase: main\nremote: origin\ngate: cargo test\n")
            .expect("code section")
    }

    fn receipt() -> CodeReceipt {
        let session = SessionId(uuid::Uuid::nil());
        let config = CodeConfig::from_section(&section());
        let paths = config.paths(session, "c1");
        let mut receipt = CodeReceipt::new(&paths, session, "c1", "fix it", "claude", "pr", "main");
        receipt.state = ReceiptState::PrOpen;
        receipt.commit = Some("a".repeat(40));
        receipt.pull_request = Some(PullRequestRecord {
            number: Some(7),
            url: Some("https://example.invalid/pull/7".to_string()),
            base: "main".to_string(),
            head: receipt.branch.clone(),
        });
        receipt
    }

    #[test]
    fn the_section_defaults_and_converts_to_the_typed_config() {
        let section = section();
        assert_eq!(section.diff_max_bytes, 2 * 1024 * 1024);
        assert_eq!(section.timeout_ms, 30 * 60 * 1000);
        assert_eq!(section.gate_timeout_ms, 30 * 60 * 1000);
        assert_eq!(section.max_concurrent, 1);
        assert_eq!(section.agent, "claude");
        let config = CodeConfig::from_section(&section);
        assert_eq!(config.repo, std::path::PathBuf::from("/srv/kian/repo"));
        assert_eq!(config.base, "main");
        assert_eq!(config.remote, "origin");
        assert_eq!(config.gate, "cargo test");
        assert_eq!(config.author, None);
        assert_eq!(config.token_env, None);
        assert_eq!(config.gh, std::path::PathBuf::from("gh"));
    }

    #[test]
    fn the_section_carries_author_and_token() {
        let section: CodeSection = serde_yaml::from_str(
            "repo: /srv/kian/repo\nbase: main\nremote: origin\ngate: cargo test\n\
             author:\n  name: kian\n  email: kian@example.invalid\ntoken_env: GH_TOKEN\n",
        )
        .expect("code section");
        let config = CodeConfig::from_section(&section);
        assert_eq!(
            config.author,
            Some(("kian".to_string(), "kian@example.invalid".to_string()))
        );
        assert_eq!(config.token_env, Some("GH_TOKEN".to_string()));
    }

    #[test]
    fn the_task_id_is_a_uuid_v5_of_the_session_and_call() {
        let session = SessionId(uuid::Uuid::nil());
        let first = task_id(session, "call-1");
        assert_eq!(first, task_id(session, "call-1"));
        assert_ne!(first, task_id(session, "call-2"));
        let expected = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            format!("kian:code:{}:call-1", session.0).as_bytes(),
        )
        .to_string();
        assert_eq!(first, expected);
        assert!(uuid::Uuid::parse_str(&first).is_ok());
    }

    #[test]
    fn the_paths_derive_from_the_task_id() {
        let repo = std::path::Path::new("/srv/kian/repo");
        let paths = TaskPaths::new(repo, "abc".to_string());
        assert_eq!(paths.branch, "kian/code/abc");
        assert_eq!(paths.worktree, repo.join(".agents/worktrees/code-abc"));
        assert_eq!(paths.receipt, repo.join(".agents/code/abc.json"));
        assert_eq!(paths.patch, repo.join(".agents/code/abc.patch"));
        assert_eq!(paths.lock, repo.join(".agents/code/abc.lock"));
    }

    #[test]
    fn the_receipt_schema_round_trips_and_names_every_state() {
        let receipt = receipt();
        let value = serde_json::to_value(&receipt).expect("receipt json");
        assert_eq!(value["state"], "pr_open");
        assert_eq!(value["task_id"], receipt.task_id);
        assert_eq!(value["pull_request"]["number"], 7);
        let parsed: CodeReceipt = serde_json::from_value(value).expect("receipt parse");
        assert_eq!(parsed, receipt);
        let states = [
            (ReceiptState::Running, "running"),
            (ReceiptState::PrOpen, "pr_open"),
            (ReceiptState::DiffReady, "diff_ready"),
            (ReceiptState::Cleaned, "cleaned"),
            (ReceiptState::Merged, "merged"),
            (ReceiptState::NeedsOperator, "needs_operator"),
            (ReceiptState::GateFailed, "gate_failed"),
        ];
        for (state, name) in states {
            assert_eq!(
                serde_json::to_value(state).expect("state json"),
                serde_json::Value::String(name.to_string())
            );
            assert_eq!(state.as_str(), name);
        }
        assert!(ReceiptState::Running.is_waiting());
        assert!(ReceiptState::PrOpen.is_waiting());
        assert!(!ReceiptState::Merged.is_waiting());
    }

    #[test]
    fn a_receipt_writes_atomically_and_reads_back() {
        let scratch = Scratch::new("receipt");
        let session = SessionId(uuid::Uuid::nil());
        let mut config = CodeConfig::from_section(&section());
        config.repo = scratch.path().join("repo");
        let paths = config.paths(session, "c1");
        let mut receipt = CodeReceipt::new(&paths, session, "c1", "fix it", "claude", "pr", "main");
        receipt.state = ReceiptState::PrOpen;
        receipt.commit = Some("a".repeat(40));
        receipt.write(&paths.receipt).expect("write receipt");
        assert!(
            !paths.receipt.with_extension("json.tmp").exists(),
            "the temporary file is renamed"
        );
        assert_eq!(
            CodeReceipt::read(&paths.receipt).expect("read receipt"),
            receipt
        );
        receipt.validate(&config.repo).expect("valid receipt");
        assert!(receipt.validate(Path::new("/elsewhere")).is_err());
        let mut tampered = receipt.clone();
        tampered.branch = "kian/code/other".to_string();
        assert!(tampered.validate(&config.repo).is_err());
        let mut tampered = receipt;
        tampered.task_id = "not-a-uuid".to_string();
        assert!(tampered.validate(&config.repo).is_err());
    }

    #[test]
    fn the_lock_excludes_a_second_holder_and_is_reclaimed_when_stale() {
        let scratch = Scratch::new("lock");
        let path = scratch.path().join("reconcile.lock");
        let guard = acquire_lock(&path, LOCK_STALE).expect("first lock");
        assert!(path.exists());
        assert!(matches!(
            acquire_lock(&path, LOCK_STALE),
            Err(LockError::Conflict(Some(pid))) if pid == std::process::id()
        ));
        drop(guard);
        assert!(!path.exists(), "the guard removes its lock");
        let guard = acquire_lock(&path, LOCK_STALE).expect("lock after release");
        drop(guard);

        write(
            &path,
            &format!("{}\n2020-01-01T00:00:00Z\n", std::process::id()),
        );
        let guard = acquire_lock(&path, LOCK_STALE).expect("stale lock reclaimed");
        drop(guard);

        write(&path, &format!("{}\n{}\n", std::process::id(), now()));
        assert!(matches!(
            acquire_lock(&path, LOCK_STALE),
            Err(LockError::Conflict(Some(_)))
        ));
        std::fs::remove_file(&path).expect("cleanup lock");

        write(&path, &format!("{}\n{}\n", 4_000_000u32, now()));
        let guard = acquire_lock(&path, LOCK_STALE).expect("dead pid reclaimed");
        drop(guard);
    }

    #[test]
    fn the_subject_is_the_task_first_line_within_72_bytes() {
        assert_eq!(commit_subject("Fix it\n\nmore"), "kian: Fix it");
        assert_eq!(
            commit_subject("\u{1b}[31mfail\u{1b}[0m"),
            "kian: [31mfail[0m"
        );
        let long = commit_subject(&"x".repeat(200));
        assert!(long.len() <= 72, "{long}");
        assert_eq!(pull_request_title(""), "kian code task");
        assert_eq!(pull_request_title("Fix it\nmore"), "Fix it");
    }
}
