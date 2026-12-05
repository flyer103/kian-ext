use std::path::{Path, PathBuf};

use kian_cli::commands::CmdResult;
use kian_cli::config::ServeConfig;
use serde::Deserialize;
use serde_json::json;

use super::git;
use super::task::{delete_branch, gh_output, is_dirty, remove_worktree};
use super::{CodeConfig, CodeReceipt, LOCK_STALE, LockError, ReceiptState, acquire_lock, now};

pub struct Options {
    pub config: PathBuf,
    pub json: bool,
}

pub struct Report {
    pub ok: bool,
    pub locked: bool,
    pub stdout: String,
    pub stderr: String,
}

pub async fn reconcile(options: Options) -> CmdResult<Report> {
    let config = ServeConfig::load(&options.config)
        .map_err(|error| format!("config {}: {error}", options.config.display()))?;
    let Some(section) = config.code.as_ref() else {
        return Err("coding is not configured".to_string());
    };
    let reconciler = CodeReconciler::new(CodeConfig::from_section(section));
    reconciler.sweep(options.json).await
}

pub(crate) struct CodeReconciler {
    config: CodeConfig,
}

struct Row {
    task_id: String,
    previous: String,
    state: Option<ReceiptState>,
    action: String,
    blocker: Option<String>,
    merge_state: Option<String>,
    pull_request: Option<u64>,
    blocked: bool,
}

impl CodeReconciler {
    pub(crate) fn new(config: CodeConfig) -> Self {
        Self { config }
    }

    pub(crate) async fn sweep(&self, json_output: bool) -> CmdResult<Report> {
        let code_dir = self.config.repo.join(".agents").join("code");
        let lock_path = code_dir.join("reconcile.lock");
        let guard = match acquire_lock(&lock_path, LOCK_STALE) {
            Ok(guard) => guard,
            Err(LockError::Conflict(pid)) => {
                let detail = match pid {
                    Some(pid) => format!("pid {pid}"),
                    None => "another process".to_string(),
                };
                return Ok(Report {
                    ok: false,
                    locked: true,
                    stdout: format!(
                        "kian code reconcile: another reconcile holds {} ({detail})\n",
                        lock_path.display()
                    ),
                    stderr: String::new(),
                });
            }
            Err(LockError::Failed(error)) => return Err(error),
        };
        let mut rows = Vec::new();
        let entries = match std::fs::read_dir(&code_dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                drop(guard);
                return self.report(rows, json_output);
            }
            Err(error) => return Err(format!("list {}: {error}", code_dir.display())),
        };
        let mut paths: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "json")
            })
            .collect();
        paths.sort();
        for path in paths {
            rows.push(self.sweep_one(&path).await);
        }
        drop(guard);
        self.report(rows, json_output)
    }

    async fn sweep_one(&self, path: &Path) -> Row {
        let receipt = match CodeReceipt::read(path) {
            Ok(receipt) => receipt,
            Err(error) => {
                return Row {
                    task_id: path.display().to_string(),
                    previous: "unreadable".to_string(),
                    state: None,
                    action: "left untouched".to_string(),
                    blocker: Some(error),
                    merge_state: None,
                    pull_request: None,
                    blocked: true,
                };
            }
        };
        let stem = path.file_stem().and_then(|value| value.to_str());
        if stem != Some(receipt.task_id.as_str()) {
            return Row {
                task_id: receipt.task_id.clone(),
                previous: receipt.state.as_str().to_string(),
                state: Some(receipt.state),
                action: "left untouched".to_string(),
                blocker: Some(format!(
                    "receipt file name does not derive from task id {}",
                    receipt.task_id
                )),
                merge_state: None,
                pull_request: receipt.pull_request.as_ref().and_then(|pr| pr.number),
                blocked: true,
            };
        }
        if let Err(error) = receipt.validate(&self.config.repo) {
            return Row {
                task_id: receipt.task_id.clone(),
                previous: receipt.state.as_str().to_string(),
                state: Some(receipt.state),
                action: "left untouched".to_string(),
                blocker: Some(error),
                merge_state: None,
                pull_request: receipt.pull_request.as_ref().and_then(|pr| pr.number),
                blocked: true,
            };
        }
        let previous = receipt.state;
        let mut receipt = receipt;
        let mut row = Row {
            task_id: receipt.task_id.clone(),
            previous: previous.as_str().to_string(),
            state: Some(previous),
            action: "left untouched".to_string(),
            blocker: receipt.blocker.clone(),
            merge_state: None,
            pull_request: receipt.pull_request.as_ref().and_then(|pr| pr.number),
            blocked: matches!(
                previous,
                ReceiptState::NeedsOperator | ReceiptState::GateFailed
            ),
        };
        match previous {
            ReceiptState::Running => {
                row.action = "waiting".to_string();
                if task_lock_live(path) {
                    row.blocked = false;
                } else {
                    row.blocker = Some(
                        "receipt is running but no task holds its lock; the task was not \
                         resumed"
                            .to_string(),
                    );
                    row.blocked = true;
                }
            }
            ReceiptState::DiffReady => {
                let worktree = Path::new(&receipt.worktree);
                let dirty = if worktree.exists() {
                    is_dirty(worktree).await.unwrap_or(true)
                } else {
                    false
                };
                if dirty {
                    row.blocker =
                        Some("the worktree has uncommitted changes; left untouched".to_string());
                    row.blocked = true;
                } else {
                    let cleanup = match remove_worktree(&self.config.repo, worktree).await {
                        Ok(()) => delete_branch(&self.config.repo, &receipt.branch).await,
                        Err(error) => Err(error),
                    };
                    match cleanup {
                        Ok(()) => {
                            receipt.state = ReceiptState::Cleaned;
                            receipt.updated_at = now();
                            match receipt.write(path) {
                                Ok(()) => {
                                    row.state = Some(ReceiptState::Cleaned);
                                    row.action = "removed worktree and branch".to_string();
                                    row.blocker = None;
                                }
                                Err(error) => {
                                    row.blocker = Some(error);
                                    row.blocked = true;
                                }
                            }
                        }
                        Err(error) => {
                            row.blocker = Some(error);
                            row.blocked = true;
                        }
                    }
                }
            }
            ReceiptState::PrOpen => self.sweep_pull_request(path, &mut receipt, &mut row).await,
            ReceiptState::Cleaned | ReceiptState::Merged => {
                row.action = "settled".to_string();
            }
            ReceiptState::NeedsOperator | ReceiptState::GateFailed => {
                row.action = "needs operator".to_string();
                row.blocked = true;
            }
        }
        row
    }

    async fn sweep_pull_request(&self, path: &Path, receipt: &mut CodeReceipt, row: &mut Row) {
        let Some(number) = receipt.pull_request.as_ref().and_then(|pr| pr.number) else {
            row.action = "needs operator".to_string();
            row.blocker = Some("receipt has no pull request number".to_string());
            row.blocked = true;
            return;
        };
        let number_string = number.to_string();
        let view = gh_output(
            &self.config,
            &[
                "pr",
                "view",
                &number_string,
                "--json",
                "state,mergedAt,headRefName,baseRefName,isCrossRepository,mergeStateStatus",
            ],
            None,
            "gh pr view",
        )
        .await;
        let output = match view {
            Ok(output) => output,
            Err(error) => {
                row.action = "needs operator".to_string();
                row.blocker = Some(error);
                row.blocked = true;
                return;
            }
        };
        if !output.status.success() {
            row.action = "needs operator".to_string();
            row.blocker = Some(format!("gh pr view: {}", git::tail(&output)));
            row.blocked = true;
            return;
        }
        let view: PrView = match serde_json::from_slice(&output.stdout) {
            Ok(view) => view,
            Err(error) => {
                row.action = "needs operator".to_string();
                row.blocker = Some(format!("gh pr view: {error}"));
                row.blocked = true;
                return;
            }
        };
        row.merge_state = Some(view.merge_state_status.clone());
        match view.state.as_str() {
            "OPEN" => {
                row.action = "waiting".to_string();
                row.blocker = None;
                row.blocked = false;
            }
            "MERGED" => {
                if let Err(error) = self.merged_checks(receipt, &view).await {
                    row.action = "needs operator".to_string();
                    row.blocker = Some(error);
                    row.blocked = true;
                    return;
                }
                match self.finish_merged(receipt).await {
                    Ok(notes) => {
                        receipt.state = ReceiptState::Merged;
                        receipt.updated_at = now();
                        let write = receipt.write(path);
                        row.state = Some(ReceiptState::Merged);
                        row.action = notes;
                        row.blocker = None;
                        if let Err(error) = write {
                            row.blocker = Some(error);
                            row.blocked = true;
                        }
                    }
                    Err(error) => {
                        row.action = "needs operator".to_string();
                        row.blocker = Some(error);
                        row.blocked = true;
                    }
                }
            }
            "CLOSED" => {
                let blocker = "the pull request was closed without merging; the branch and \
                    worktree are kept for the operator"
                    .to_string();
                receipt.state = ReceiptState::NeedsOperator;
                receipt.blocker = Some(blocker.clone());
                receipt.updated_at = now();
                row.state = Some(ReceiptState::NeedsOperator);
                row.action = "left branch and worktree".to_string();
                row.blocker = Some(blocker);
                row.blocked = true;
                if let Err(error) = receipt.write(path) {
                    row.blocker = Some(error);
                }
            }
            other => {
                row.action = "needs operator".to_string();
                row.blocker = Some(format!("pull request state {other} is not settleable"));
                row.blocked = true;
            }
        }
    }

    async fn merged_checks(&self, receipt: &CodeReceipt, view: &PrView) -> Result<(), String> {
        if view.head_ref_name != receipt.branch {
            return Err(format!(
                "pull request head {} is not branch {}",
                view.head_ref_name, receipt.branch
            ));
        }
        if view.base_ref_name != receipt.base {
            return Err(format!(
                "pull request base {} is not {}",
                view.base_ref_name, receipt.base
            ));
        }
        if view.is_cross_repository {
            return Err("the pull request is cross-repository".to_string());
        }
        let worktree = Path::new(&receipt.worktree);
        if worktree.exists() && is_dirty(worktree).await.unwrap_or(true) {
            return Err(format!("worktree {} is not clean", worktree.display()));
        }
        if let Some(tip) = branch_tip(&self.config.repo, &receipt.branch).await {
            match &receipt.commit {
                Some(commit) if commit == &tip => {}
                Some(commit) => {
                    return Err(format!(
                        "branch {} is at {tip}, not the receipt commit {commit}",
                        receipt.branch
                    ));
                }
                None => {
                    return Err("the receipt has no commit".to_string());
                }
            }
        }
        Ok(())
    }

    async fn finish_merged(&self, receipt: &CodeReceipt) -> Result<String, String> {
        let repo = self.config.repo.as_path();
        let worktree = Path::new(&receipt.worktree);
        let mut notes = Vec::new();
        remove_worktree(repo, worktree).await?;
        notes.push("removed worktree");
        delete_branch(repo, &receipt.branch).await?;
        notes.push("deleted branch");
        delete_remote_branch(&self.config, &receipt.branch).await?;
        notes.push("deleted remote branch");
        if current_branch(repo).await.as_deref() == Some(self.config.base.as_str())
            && !is_dirty(repo).await.unwrap_or(true)
        {
            let args: Vec<String> = vec![
                "pull".to_string(),
                "--ff-only".to_string(),
                self.config.remote.clone(),
                self.config.base.clone(),
            ];
            git::ok(
                repo,
                &args,
                self.config.token_env.as_deref(),
                "pull --ff-only",
            )
            .await?;
            notes.push("pulled base");
        } else {
            notes.push("pull skipped: main checkout is not on the base branch or is dirty");
        }
        Ok(notes.join(", "))
    }

    fn report(&self, rows: Vec<Row>, json_output: bool) -> CmdResult<Report> {
        let blocked = rows.iter().any(|row| row.blocked);
        let waiting = rows.iter().filter(|row| row.action == "waiting").count();
        let settled = rows
            .iter()
            .filter(|row| row.action == "settled" || row.action.starts_with("removed"))
            .count();
        let ok = !blocked;
        let needs_operator = rows.iter().filter(|row| row.blocked).count();
        let stdout = if json_output {
            let receipts: Vec<serde_json::Value> = rows
                .iter()
                .map(|row| {
                    json!({
                        "task_id": row.task_id,
                        "previous": row.previous,
                        "state": row.state.map(ReceiptState::as_str),
                        "action": row.action,
                        "blocker": row.blocker,
                        "merge_state": row.merge_state,
                        "pull_request": row.pull_request,
                    })
                })
                .collect();
            let body = json!({
                "repo": self.config.repo.display().to_string(),
                "base": self.config.base,
                "locked": false,
                "ok": ok,
                "waiting": waiting,
                "settled": settled,
                "needs_operator": needs_operator,
                "receipts": receipts,
            });
            format!(
                "{}\n",
                serde_json::to_string_pretty(&body).unwrap_or_default()
            )
        } else {
            let mut text = String::new();
            for row in &rows {
                let state = row
                    .state
                    .map_or_else(|| "unknown".to_string(), |state| state.to_string());
                text.push_str(&format!(
                    "{}: {} -> {} ({})",
                    row.task_id, row.previous, state, row.action
                ));
                if let Some(merge_state) = &row.merge_state {
                    text.push_str(&format!(" merge_state={merge_state}"));
                }
                if let Some(number) = row.pull_request {
                    text.push_str(&format!(" pr=#{number}"));
                }
                if let Some(blocker) = &row.blocker {
                    text.push_str(&format!(" blocker: {blocker}"));
                }
                text.push('\n');
            }
            text.push_str(&format!(
                "{}: {} receipts, {waiting} waiting, {settled} settled, {needs_operator} need operator\n",
                self.config.repo.display(),
                rows.len(),
            ));
            text
        };
        Ok(Report {
            ok,
            locked: false,
            stdout,
            stderr: String::new(),
        })
    }
}

#[derive(Deserialize)]
struct PrView {
    state: String,
    #[serde(rename = "mergedAt")]
    #[allow(dead_code)]
    merged_at: Option<String>,
    #[serde(rename = "headRefName")]
    head_ref_name: String,
    #[serde(rename = "baseRefName")]
    base_ref_name: String,
    #[serde(rename = "isCrossRepository")]
    is_cross_repository: bool,
    #[serde(rename = "mergeStateStatus")]
    merge_state_status: String,
}

fn task_lock_live(receipt_path: &Path) -> bool {
    let Some(stem) = receipt_path.file_stem().and_then(|value| value.to_str()) else {
        return false;
    };
    let code_dir = receipt_path.parent().unwrap_or(Path::new("."));
    let lock = code_dir.join(format!("{stem}.lock"));
    match acquire_lock(&lock, LOCK_STALE) {
        Ok(guard) => {
            drop(guard);
            false
        }
        Err(LockError::Conflict(_)) => true,
        Err(LockError::Failed(_)) => true,
    }
}

async fn delete_remote_branch(config: &CodeConfig, branch: &str) -> Result<(), String> {
    let mut command = git::git(&config.repo);
    command.args([
        "push".to_string(),
        config.remote.clone(),
        "--delete".to_string(),
        branch.to_string(),
    ]);
    if let Some(variable) = &config.token_env
        && let Ok(value) = std::env::var(variable)
    {
        command.env(variable, value);
    }
    let output = git::capture(command, "push --delete").await?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    if stderr.contains("remote ref does not exist") || stderr.contains("unable to delete") {
        return Ok(());
    }
    Err(format!("push --delete: {}", git::tail_text(&output.stderr)))
}

async fn branch_tip(repo: &Path, branch: &str) -> Option<String> {
    git::line(
        repo,
        &[
            "rev-parse".to_string(),
            "--verify".to_string(),
            "--quiet".to_string(),
            format!("refs/heads/{branch}"),
        ],
        None,
        "branch tip",
    )
    .await
    .ok()
}

async fn current_branch(repo: &Path) -> Option<String> {
    git::line(
        repo,
        &["rev-parse", "--abbrev-ref", "HEAD"],
        None,
        "current branch",
    )
    .await
    .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::PullRequestRecord;
    use crate::code::test_support::git as test_git;
    use crate::code::test_support::{
        Scratch, branch_tip, commit_file, config, connect_remote, init_remote, init_repo, write,
        write_script,
    };
    use kian_core::model::SessionId;
    use serde_json::Value;
    use std::path::Path;

    fn fake_gh(scratch: &Scratch) -> (PathBuf, PathBuf) {
        let dir = scratch.path().join("views");
        std::fs::create_dir_all(&dir).expect("views");
        let script = scratch.path().join("gh-view.sh");
        write_script(
            &script,
            &format!("#!/bin/sh\ncat \"{}/$3.json\"\n", dir.display()),
        );
        (script, dir)
    }

    fn view_state(dir: &Path, number: u64, state: &str, head: &str, base: &str, cross: bool) {
        let body = json!({
            "state": state,
            "mergedAt": if state == "MERGED" { json!("2026-12-05T00:00:00Z") } else { Value::Null },
            "headRefName": head,
            "baseRefName": base,
            "isCrossRepository": cross,
            "mergeStateStatus": "CLEAN",
        });
        write(&dir.join(format!("{number}.json")), &format!("{body}\n"));
    }

    fn receipt_path(config: &CodeConfig, receipt: &CodeReceipt) -> PathBuf {
        config
            .repo
            .join(".agents/code")
            .join(format!("{}.json", receipt.task_id))
    }

    fn pr_receipt(config: &CodeConfig, call_id: &str, number: u64) -> CodeReceipt {
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, call_id);
        let repo = &config.repo;
        test_git(repo, &["branch", &paths.branch, "main"]);
        let worktree = paths.worktree.display().to_string();
        test_git(repo, &["worktree", "add", &worktree, &paths.branch]);
        commit_file(&paths.worktree, "feature.txt", "feature\n", "agent commit");
        let tip = test_git(&paths.worktree, &["rev-parse", "HEAD"]);
        let base_commit = test_git(repo, &["rev-parse", "main"]);
        test_git(repo, &["push", "-q", "origin", &paths.branch]);
        let mut receipt = CodeReceipt::new(
            &paths,
            session,
            call_id,
            "ship the feature",
            "claude",
            "pr",
            "main",
        );
        receipt.state = ReceiptState::PrOpen;
        receipt.commit = Some(tip);
        receipt.base_commit = Some(base_commit);
        receipt.pull_request = Some(PullRequestRecord {
            number: Some(number),
            url: Some(format!("https://example.invalid/pull/{number}")),
            base: "main".to_string(),
            head: paths.branch.clone(),
        });
        receipt.updated_at = now();
        receipt.write(&paths.receipt).expect("receipt");
        receipt
    }

    fn task_receipt(config: &CodeConfig, call_id: &str) -> CodeReceipt {
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, call_id);
        let repo = &config.repo;
        test_git(repo, &["branch", &paths.branch, "main"]);
        let worktree = paths.worktree.display().to_string();
        test_git(repo, &["worktree", "add", &worktree, &paths.branch]);
        commit_file(&paths.worktree, "feature.txt", "feature\n", "agent commit");
        let tip = test_git(&paths.worktree, &["rev-parse", "HEAD"]);
        let mut receipt = CodeReceipt::new(
            &paths,
            session,
            call_id,
            "ship the feature",
            "claude",
            "diff",
            "main",
        );
        receipt.state = ReceiptState::DiffReady;
        receipt.commit = Some(tip);
        receipt.base_commit = Some(test_git(repo, &["rev-parse", "main"]));
        receipt.updated_at = now();
        receipt.write(&paths.receipt).expect("receipt");
        receipt
    }

    async fn sweep(config: &CodeConfig) -> Report {
        CodeReconciler::new(config.clone())
            .sweep(false)
            .await
            .expect("a sweep")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_pull_request_is_reported_and_left_alone() {
        let scratch = Scratch::new("reconcile-open");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "open", 7);
        view_state(&dir, 7, "OPEN", &receipt.branch, "main", false);
        let report = sweep(&config).await;
        assert!(report.ok, "{}", report.stdout);
        assert!(!report.locked);
        assert!(report.stdout.contains("waiting"), "{}", report.stdout);
        assert!(report.stdout.contains("pr=#7"), "{}", report.stdout);
        let kept = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(kept.state, ReceiptState::PrOpen);
        assert!(Path::new(&receipt.worktree).exists());
        assert!(branch_tip(&repo, &receipt.branch).is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_closed_pull_request_needs_an_operator_and_keeps_the_evidence() {
        let scratch = Scratch::new("reconcile-closed");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "closed", 8);
        view_state(&dir, 8, "CLOSED", &receipt.branch, "main", false);
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(
            report.stdout.contains("closed without merging"),
            "{}",
            report.stdout
        );
        let kept = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(kept.state, ReceiptState::NeedsOperator);
        assert!(
            kept.blocker
                .as_deref()
                .is_some_and(|blocker| blocker.contains("closed")),
            "{:?}",
            kept.blocker
        );
        assert!(Path::new(&receipt.worktree).exists());
        assert!(branch_tip(&repo, &receipt.branch).is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_is_cleaned_up_and_the_second_sweep_is_idempotent() {
        let scratch = Scratch::new("reconcile-merged");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "merged", 9);
        view_state(&dir, 9, "MERGED", &receipt.branch, "main", false);
        let report = sweep(&config).await;
        assert!(report.ok, "{}", report.stdout);
        assert!(report.stdout.contains("merged"), "{}", report.stdout);
        let merged = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(merged.state, ReceiptState::Merged);
        assert!(
            !Path::new(&receipt.worktree).exists(),
            "the worktree is removed"
        );
        assert!(
            branch_tip(&repo, &receipt.branch).is_none(),
            "the branch is deleted"
        );
        let remote_branch = test_git(&repo, &["ls-remote", "--heads", "origin", &receipt.branch]);
        assert!(
            remote_branch.is_empty(),
            "the remote branch is deleted: {remote_branch}"
        );
        assert_eq!(
            test_git(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]),
            "main"
        );
        let second = sweep(&config).await;
        assert!(second.ok, "{}", second.stdout);
        assert!(second.stdout.contains("settled"), "{}", second.stdout);
        assert_eq!(
            CodeReceipt::read(&receipt_path(&config, &receipt))
                .expect("receipt")
                .state,
            ReceiptState::Merged
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_with_a_dirty_worktree_needs_an_operator() {
        let scratch = Scratch::new("reconcile-merged-dirty");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "dirty", 10);
        write(
            &Path::new(&receipt.worktree).join("dirty.txt"),
            "uncommitted\n",
        );
        view_state(&dir, 10, "MERGED", &receipt.branch, "main", false);
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("not clean"), "{}", report.stdout);
        let kept = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(kept.state, ReceiptState::PrOpen);
        assert!(Path::new(&receipt.worktree).exists());
        assert!(branch_tip(&repo, &receipt.branch).is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_with_a_tip_mismatch_needs_an_operator() {
        let scratch = Scratch::new("reconcile-merged-tip");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "tip", 11);
        commit_file(
            Path::new(&receipt.worktree),
            "later.txt",
            "later\n",
            "later commit",
        );
        view_state(&dir, 11, "MERGED", &receipt.branch, "main", false);
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(
            report.stdout.contains("needs operator"),
            "{}",
            report.stdout
        );
        assert!(
            report.stdout.contains("commit"),
            "the mismatch names the commit: {}",
            report.stdout
        );
        let kept = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(kept.state, ReceiptState::PrOpen);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_with_a_mismatched_head_or_base_needs_an_operator() {
        let scratch = Scratch::new("reconcile-merged-mismatch");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "mismatch", 12);
        view_state(&dir, 12, "MERGED", "kian/code/elsewhere", "main", false);
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("head"), "{}", report.stdout);
        view_state(&dir, 12, "MERGED", &receipt.branch, "trunk", false);
        let base_report = sweep(&config).await;
        assert!(!base_report.ok);
        assert!(
            base_report.stdout.contains("base"),
            "{}",
            base_report.stdout
        );
        view_state(&dir, 12, "MERGED", &receipt.branch, "main", true);
        let cross_report = sweep(&config).await;
        assert!(!cross_report.ok);
        assert!(
            cross_report.stdout.contains("cross"),
            "{}",
            cross_report.stdout
        );
        assert_eq!(
            CodeReceipt::read(&receipt_path(&config, &receipt))
                .expect("receipt")
                .state,
            ReceiptState::PrOpen
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_pull_request_view_needs_an_operator_without_touching_the_receipt() {
        let scratch = Scratch::new("reconcile-gh-fail");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, _dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "gh-fail", 13);
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("gh"), "{}", report.stdout);
        let kept = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(kept.state, ReceiptState::PrOpen);
        assert!(Path::new(&receipt.worktree).exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_diff_ready_receipt_is_cleaned_up() {
        let scratch = Scratch::new("reconcile-diff");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let receipt = task_receipt(&config, "diff");
        let report = sweep(&config).await;
        assert!(report.ok, "{}", report.stdout);
        assert!(
            report.stdout.contains("removed worktree and branch"),
            "{}",
            report.stdout
        );
        let cleaned = CodeReceipt::read(&receipt_path(&config, &receipt)).expect("receipt");
        assert_eq!(cleaned.state, ReceiptState::Cleaned);
        assert!(!Path::new(&receipt.worktree).exists());
        assert!(branch_tip(&repo, &receipt.branch).is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_diff_ready_receipt_with_a_dirty_worktree_needs_an_operator() {
        let scratch = Scratch::new("reconcile-diff-dirty");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let receipt = task_receipt(&config, "diff-dirty");
        write(
            &Path::new(&receipt.worktree).join("dirty.txt"),
            "uncommitted\n",
        );
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("uncommitted"), "{}", report.stdout);
        assert!(Path::new(&receipt.worktree).exists());
        assert!(branch_tip(&repo, &receipt.branch).is_some());
        assert_eq!(
            CodeReceipt::read(&receipt_path(&config, &receipt))
                .expect("receipt")
                .state,
            ReceiptState::DiffReady
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_running_receipt_with_a_live_task_lock_waits() {
        let scratch = Scratch::new("reconcile-running");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, "running");
        let mut receipt = CodeReceipt::new(
            &paths,
            session,
            "running",
            "still working",
            "claude",
            "diff",
            "main",
        );
        receipt.state = ReceiptState::Running;
        receipt.write(&paths.receipt).expect("receipt");
        let guard = acquire_lock(&paths.lock, LOCK_STALE).expect("task lock");
        let report = sweep(&config).await;
        assert!(report.ok, "{}", report.stdout);
        assert!(report.stdout.contains("waiting"), "{}", report.stdout);
        assert_eq!(
            CodeReceipt::read(&paths.receipt).expect("receipt").state,
            ReceiptState::Running
        );
        drop(guard);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_running_receipt_without_a_lock_needs_an_operator() {
        let scratch = Scratch::new("reconcile-running-lost");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, "running-lost");
        let mut receipt = CodeReceipt::new(
            &paths,
            session,
            "running-lost",
            "still working",
            "claude",
            "diff",
            "main",
        );
        receipt.state = ReceiptState::Running;
        receipt.write(&paths.receipt).expect("receipt");
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("not resumed"), "{}", report.stdout);
        assert_eq!(
            CodeReceipt::read(&paths.receipt).expect("receipt").state,
            ReceiptState::Running
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn another_reconcile_holding_the_lock_locks_the_run_out() {
        let scratch = Scratch::new("reconcile-locked");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let lock = repo.join(".agents/code/reconcile.lock");
        let guard = acquire_lock(&lock, LOCK_STALE).expect("reconcile lock");
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.locked);
        assert!(
            report.stdout.contains("another reconcile"),
            "{}",
            report.stdout
        );
        drop(guard);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_malformed_receipt_is_left_untouched() {
        let scratch = Scratch::new("reconcile-malformed");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let dir = repo.join(".agents/code");
        std::fs::create_dir_all(&dir).expect("code dir");
        let path = dir.join(format!("{}.json", uuid::Uuid::new_v4()));
        std::fs::write(&path, "{not json").expect("malformed receipt");
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(report.stdout.contains("unreadable"), "{}", report.stdout);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{not json");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_receipt_file_name_must_derive_from_the_task_id() {
        let scratch = Scratch::new("reconcile-name");
        let repo = init_repo(scratch.path());
        let remote = init_remote(scratch.path());
        connect_remote(&repo, &remote);
        let mut config = config(&repo);
        let (script, _dir) = fake_gh(&scratch);
        config.gh = script;
        let receipt = pr_receipt(&config, "name", 14);
        let original = receipt_path(&config, &receipt);
        let renamed = original
            .parent()
            .unwrap()
            .join(format!("{}.json", uuid::Uuid::new_v4()));
        std::fs::rename(&original, &renamed).expect("rename");
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(
            report.stdout.contains("does not derive"),
            "{}",
            report.stdout
        );
        assert!(renamed.exists());
        let kept = CodeReceipt::read(&renamed).expect("receipt");
        assert_eq!(kept.state, ReceiptState::PrOpen);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn needs_operator_receipts_are_never_cleaned() {
        let scratch = Scratch::new("reconcile-needs");
        let repo = init_repo(scratch.path());
        let config = config(&repo);
        let session = SessionId(uuid::Uuid::new_v4());
        let paths = config.paths(session, "needs");
        let mut receipt = CodeReceipt::new(
            &paths,
            session,
            "needs",
            "blocked task",
            "claude",
            "diff",
            "main",
        );
        receipt.state = ReceiptState::NeedsOperator;
        receipt.blocker = Some("operator attention".to_string());
        receipt.write(&paths.receipt).expect("receipt");
        let report = sweep(&config).await;
        assert!(!report.ok);
        assert!(
            report.stdout.contains("needs operator"),
            "{}",
            report.stdout
        );
        let kept = CodeReceipt::read(&paths.receipt).expect("receipt");
        assert_eq!(kept.state, ReceiptState::NeedsOperator);
        assert_eq!(kept.blocker.as_deref(), Some("operator attention"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_config_file_is_reported() {
        let scratch = Scratch::new("reconcile-config");
        let result = reconcile(Options {
            config: scratch.path().join("missing.yaml"),
            json: false,
        })
        .await;
        match result {
            Err(error) => assert!(error.starts_with("config "), "{error}"),
            Ok(report) => panic!("a missing config must fail, got {}", report.stdout),
        }
    }
}
