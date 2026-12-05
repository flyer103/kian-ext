//! E2E tests for the 'kian code reconcile' verb.
//!
//! Run through the REAL binary: the verb loads the serve config, sweeps
//! the code receipts and maps the report to an exit code (0 settled or
//! waiting, 2 needs_operator or invalid config).

use std::path::{Path, PathBuf};

use kian_testkit as common;
use serde_json::Value;

const TASK_ID: &str = "11111111-1111-5111-8111-111111111111";

fn git(dir: &Path, args: &[&str]) -> String {
    let output = kian_cli::git_command::git_command()
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn temp_repo(dir: &Path) -> PathBuf {
    let repo = dir.join("repo");
    std::fs::create_dir_all(&repo).expect("repo dir");
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.name", "Kian Test"]);
    git(&repo, &["config", "user.email", "test@kian.dev"]);
    std::fs::write(repo.join("README.md"), "one\n").expect("readme");
    git(&repo, &["add", "README.md"]);
    git(&repo, &["commit", "-q", "-m", "initial"]);
    repo
}

fn config_with_code(dir: &Path, repo: &Path) -> PathBuf {
    let config = common::write_config(
        dir,
        &dir.join("kian.sqlite"),
        "http://127.0.0.1:1",
        "127.0.0.1:0",
    );
    let mut body = std::fs::read_to_string(&config).expect("read config");
    body.push_str(&format!(
        "code:\n  repo: \"{}\"\n  base: main\n  remote: origin\n  gate: \"true\"\n",
        repo.display()
    ));
    std::fs::write(&config, body).expect("write config");
    config
}

fn receipt_path(repo: &Path) -> PathBuf {
    repo.join(".agents/code").join(format!("{TASK_ID}.json"))
}

fn write_needs_operator_receipt(repo: &Path) {
    let branch = format!("kian/code/{TASK_ID}");
    let worktree = repo
        .join(".agents/worktrees")
        .join(format!("code-{TASK_ID}"));
    let now = "2026-12-05T00:00:00Z";
    let body = serde_json::json!({
        "task_id": TASK_ID,
        "session_id": "22222222-2222-4222-8222-222222222222",
        "call_id": "call-1",
        "task": "ship it",
        "agent": "claude",
        "mode": "pr",
        "base": "main",
        "branch": branch,
        "worktree": worktree.display().to_string(),
        "state": "needs_operator",
        "blocker": "operator attention",
        "created_at": now,
        "updated_at": now,
    });
    let path = receipt_path(repo);
    std::fs::create_dir_all(path.parent().expect("code dir")).expect("code dir");
    std::fs::write(&path, serde_json::to_vec_pretty(&body).expect("json")).expect("receipt");
}

fn run(config: &Path, extra: &[&str]) -> std::process::Output {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_kian-ext-host"));
    command
        .arg("code")
        .arg("reconcile")
        .arg("--config")
        .arg(config)
        .args(extra);
    command.output().expect("run kian code reconcile")
}

fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

#[test]
fn an_empty_code_directory_settles_and_exits_zero() {
    let dir = common::temp_dir("code-cli-empty");
    let repo = temp_repo(&dir);
    let config = config_with_code(&dir, &repo);
    let output = run(&config, &["--json"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}{}",
        stdout(&output),
        stderr(&output)
    );
    let report: Value = serde_json::from_str(stdout(&output).trim()).expect("json report");
    assert_eq!(report["ok"], Value::Bool(true));
    assert_eq!(report["receipts"], Value::Array(Vec::new()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn once_is_the_default_and_only_mode() {
    let dir = common::temp_dir("code-cli-once");
    let repo = temp_repo(&dir);
    let config = config_with_code(&dir, &repo);
    let output = run(&config, &["--once"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}{}",
        stdout(&output),
        stderr(&output)
    );
    assert!(stdout(&output).contains("receipts"));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_needs_operator_receipt_exits_two_and_names_the_state_and_blocker() {
    let dir = common::temp_dir("code-cli-needs");
    let repo = temp_repo(&dir);
    let config = config_with_code(&dir, &repo);
    write_needs_operator_receipt(&repo);
    let output = run(&config, &[]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}{}",
        stdout(&output),
        stderr(&output)
    );
    let text = stdout(&output);
    assert!(text.contains(TASK_ID), "{text}");
    assert!(text.contains("needs_operator"), "{text}");
    assert!(text.contains("operator attention"), "{text}");
    let json = run(&config, &["--json"]);
    assert_eq!(json.status.code(), Some(2));
    let report: Value = serde_json::from_str(stdout(&json).trim()).expect("json report");
    assert_eq!(report["ok"], Value::Bool(false));
    assert_eq!(report["needs_operator"], Value::from(1));
    assert_eq!(report["receipts"][0]["task_id"], Value::from(TASK_ID));
    assert_eq!(
        report["receipts"][0]["blocker"],
        Value::from("operator attention")
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_missing_config_file_exits_two() {
    let dir = common::temp_dir("code-cli-missing");
    let output = run(&dir.join("missing.yaml"), &[]);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("config"), "{}", stderr(&output));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_config_without_the_code_section_exits_two() {
    let dir = common::temp_dir("code-cli-nocode");
    let config = common::write_config(
        &dir,
        &dir.join("kian.sqlite"),
        "http://127.0.0.1:1",
        "127.0.0.1:0",
    );
    let output = run(&config, &[]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("coding is not configured"),
        "{}",
        stderr(&output)
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_code_repository_that_is_not_a_work_tree_exits_two() {
    let dir = common::temp_dir("code-cli-notgit");
    let repo = dir.join("plain");
    std::fs::create_dir_all(&repo).expect("plain dir");
    let config = config_with_code(&dir, &repo);
    let output = run(&config, &[]);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("config"), "{}", stderr(&output));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn an_unknown_option_exits_two() {
    let dir = common::temp_dir("code-cli-unknown");
    let repo = temp_repo(&dir);
    let config = config_with_code(&dir, &repo);
    let output = run(&config, &["--watch"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(stderr(&output).contains("unknown"), "{}", stderr(&output));
    std::fs::remove_dir_all(&dir).ok();
}
