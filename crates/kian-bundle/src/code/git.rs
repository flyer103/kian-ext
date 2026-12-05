use std::ffi::OsStr;
use std::path::Path;
use std::process::{Output, Stdio};

use super::OUTPUT_TAIL_BYTES;

/// Every git and gh spawn goes through here: no inherited stdin, terminal
/// prompts off, and only the tail the caller keeps.
pub(crate) async fn capture(
    mut command: tokio::process::Command,
    what: &str,
) -> Result<Output, String> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
        .output()
        .await
        .map_err(|error| format!("{what}: {error}"))
}

pub(crate) fn git(dir: &Path) -> tokio::process::Command {
    let mut command = tokio::process::Command::from(kian_cli::git_command::git_command());
    command.arg("-C").arg(dir).env("GIT_TERMINAL_PROMPT", "0");
    command
}

pub(crate) fn strip_credential(command: &mut tokio::process::Command, variable: Option<&str>) {
    if let Some(variable) = variable {
        command.env_remove(variable);
    }
}

pub(crate) async fn run<S: AsRef<OsStr>>(
    dir: &Path,
    args: &[S],
    strip: Option<&str>,
    what: &str,
) -> Result<Output, String> {
    let mut command = git(dir);
    command.args(args);
    strip_credential(&mut command, strip);
    capture(command, what).await
}

pub(crate) async fn ok<S: AsRef<OsStr>>(
    dir: &Path,
    args: &[S],
    strip: Option<&str>,
    what: &str,
) -> Result<(), String> {
    let output = run(dir, args, strip, what).await?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!("{what}: {}", tail(&output)))
    }
}

pub(crate) async fn line<S: AsRef<OsStr>>(
    dir: &Path,
    args: &[S],
    strip: Option<&str>,
    what: &str,
) -> Result<String, String> {
    let output = run(dir, args, strip, what).await?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    } else {
        Err(format!("{what}: {}", tail(&output)))
    }
}

pub(crate) fn tail(output: &Output) -> String {
    let mut text = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&stderr);
    }
    tail_text(text.as_bytes())
}

pub(crate) fn tail_text(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if text.len() <= OUTPUT_TAIL_BYTES {
        return text.to_string();
    }
    let mut start = text.len() - OUTPUT_TAIL_BYTES;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tail_is_the_last_four_kibibytes() {
        let text = "a".repeat(OUTPUT_TAIL_BYTES + 10);
        let tail = tail_text(text.as_bytes());
        assert_eq!(tail.len(), OUTPUT_TAIL_BYTES);
        assert_eq!(tail_text(b"short"), "short");
    }
}
