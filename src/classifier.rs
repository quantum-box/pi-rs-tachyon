//! Submit a single tool call to an independent, on-device reviewer.
use crate::review::Verdict;
use serde_json::{Value, json};
use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

const HELPER: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/classifier"));
const LIMIT: Duration = Duration::from_secs(10);

pub(crate) async fn classify(intent: &str, tool: &str, args: &Value) -> Verdict {
    if intent.trim().is_empty() || tool.is_empty() || !args.is_object() {
        return Verdict::Ask;
    }
    let input = json!({"intent":intent, "tool":tool, "args":args}).to_string();
    match tokio::time::timeout(LIMIT, run(HELPER, &input)).await {
        Ok(Ok(verdict)) => verdict,
        _ => Verdict::Ask,
    }
}

async fn run(binary: &[u8], input: &str) -> std::io::Result<Verdict> {
    if binary.is_empty() || input.len() > 8192 {
        return Ok(Verdict::Ask);
    }
    // Use the bundled executable, never a program from the project or PATH.
    let dir = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in("/private/tmp")?;
    let path = dir.path().join("classifier");
    fs::write(&path, binary)?;
    fs::set_permissions(&path, Permissions::from_mode(0o500))?;
    let mut child = tokio::process::Command::new(path)
        .env_clear()
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .await?;
    let output = child.wait_with_output().await?;
    Ok(decision(output.status.success(), &output.stdout))
}

fn decision(success: bool, stdout: &[u8]) -> Verdict {
    match (success, stdout) {
        (true, b"allow\n") => Verdict::Allow,
        (true, b"deny\n") => Verdict::Deny,
        _ => Verdict::Ask,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_an_exact_verdict_and_successful_exit() {
        assert_eq!(decision(true, b"allow\n"), Verdict::Allow);
        assert_eq!(decision(true, b"deny\n"), Verdict::Deny);
        assert_eq!(decision(false, b"allow\n"), Verdict::Ask);
        for output in ["", "ask\n", "allow", "allow\nask\n", "ALLOW\n"] {
            assert_eq!(decision(true, output.as_bytes()), Verdict::Ask);
        }
    }

    #[tokio::test]
    async fn unavailable_or_oversize_never_approves() {
        assert_eq!(run(&[], "input").await.unwrap(), Verdict::Ask);
        assert_eq!(
            run(b"unused", &"x".repeat(8193)).await.unwrap(),
            Verdict::Ask
        );
    }
}
