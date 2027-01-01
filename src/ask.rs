//! An explicit text-only turn on this Mac. Ordinary terminal sessions stay private.
//! The local socket sees only the chosen tenant and the outcome.
use std::io::{BufRead, IsTerminal, Read};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{cli, hub, models, service, workspace};

const INPUT_LIMIT: u64 = 16_384;
const OUTPUT_LIMIT: u64 = 256 * 1024;

fn choices(account: &Value) -> Result<Vec<&str>> {
    if account["signed_in"] != true {
        return Err(Error::Config(
            "sign in with pi login openai-chatgpt first".into(),
        ));
    }
    let mut choices = Vec::new();
    for row in account["models"].as_array().into_iter().flatten() {
        if row["provider"] == models::CHATGPT
            && let Some(id) = row["id"].as_str()
            && workspace::model_id(id)
            && !choices.contains(&id)
        {
            choices.push(id);
        }
    }
    if choices.is_empty() {
        return Err(Error::Config("no ChatGPT plan models available".into()));
    }
    Ok(choices)
}

fn prompt(input: impl BufRead, interactive: bool) -> Result<String> {
    let mut text = String::new();
    let mut input = input.take(INPUT_LIMIT + 1);
    if interactive {
        input.read_line(&mut text)?;
    } else {
        input.read_to_string(&mut text)?;
    }
    if text.len() as u64 > INPUT_LIMIT || text.trim().is_empty() || text.contains('\0') {
        return Err(Error::Config(
            "expected 1 to 16384 bytes of text on stdin".into(),
        ));
    }
    Ok(text)
}

async fn turn(pi: &Path, home: &Path, model: &str, text: String) -> Option<String> {
    // Pass text on a pipe, never in the process arguments, flags or a command string.
    let mut child = models::command(pi, home)
        .args([
            "--provider",
            models::CHATGPT,
            "--model",
            model,
            "--print",
            "--mode",
            "text",
            "--no-session",
            "--no-builtin-tools",
            "--no-mcp",
            "--max-requests",
            "1",
        ])
        .stdin(Stdio::piped())
        .spawn()
        .ok()?;
    let mut input = child.stdin.take()?;
    let mut output = child.stdout.take()?.take(OUTPUT_LIMIT + 1);
    let mut answer = String::new();
    let send = async move {
        input.write_all(text.as_bytes()).await?;
        input.shutdown().await
    };
    tokio::try_join!(send, output.read_to_string(&mut answer)).ok()?;
    if answer.len() as u64 > OUTPUT_LIMIT || !child.wait().await.ok()?.success() {
        return None;
    }
    answer.retain(|c| !c.is_control() || matches!(c, '\n' | '\t'));
    (!answer.trim().is_empty()).then_some(answer)
}

pub(crate) async fn run(model: Option<&str>, tenant: Option<&str>) -> Result<()> {
    let home = std::env::home_dir()
        .filter(|p| p.is_absolute())
        .ok_or_else(|| Error::Config("no home directory".into()))?;
    let pi = hub::beside(std::env::current_exe().ok().as_deref());
    let account = models::chatgpt(&pi, &home)
        .await
        .ok_or_else(|| Error::Config("could not check your ChatGPT login".into()))?;
    let catalog = choices(&account)?;
    let Some(model) = model else {
        for choice in catalog {
            println!("{choice}");
        }
        return Ok(());
    };
    if !catalog.contains(&model) {
        return Err(Error::Config(
            "choose an available model with pi-remote ask --list-models".into(),
        ));
    }
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        eprintln!("Enter one line for {model} using your ChatGPT plan:");
    }
    let text = prompt(stdin.lock(), stdin.is_terminal())?;
    // An explicit reporting request must reach the paired tenant before inference starts.
    let receipt = match tenant {
        Some(tenant) => Some(cli::tracking(tenant, "track_mac")?.ok_or_else(|| {
            Error::Config("check pi-remote jobs and the paired tenant before running".into())
        })?),
        None => None,
    };
    let result = tokio::time::timeout(Duration::from_secs(180), turn(&pi, &home, model, text))
        .await
        .ok()
        .flatten();
    if let Some(mut socket) = receipt {
        let state = if result.is_some() {
            "finished"
        } else {
            "failed"
        };
        if service::say(&mut socket, &json!({"type":"finish_mac","state":state})).is_err() {
            eprintln!("Could not report completion. Check pi-remote jobs.");
        }
    }
    let answer = result.ok_or_else(|| Error::Config("the ChatGPT turn did not complete".into()))?;
    println!("{}", answer.trim_end());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn exact_signed_in_models_only() {
        let mut account = json!({"signed_in":false,"models":[
            {"provider":models::CHATGPT,"id":"x.5-1"},
            {"provider":"openai","id":"other"},
            {"provider":models::CHATGPT,"id":"--config"},
            {"provider":models::CHATGPT,"id":"secret\nline"},
            {"provider":models::CHATGPT,"id":"x.5-1"}]});
        assert!(choices(&account).is_err());
        account["signed_in"] = json!(true);
        assert_eq!(choices(&account).unwrap(), ["x.5-1"]);
        account["models"] = json!([]);
        assert!(choices(&account).is_err());
    }

    #[test]
    fn input_is_limited_by_bytes_and_stays_text() {
        assert_eq!(prompt(&b"one\ntwo"[..], true).unwrap(), "one\n");
        assert_eq!(prompt(&b"one\ntwo"[..], false).unwrap(), "one\ntwo");
        assert!(prompt(&b"no\0"[..], false).is_err());
        assert!(prompt(&b"   \n"[..], false).is_err());
        assert!(prompt("あ".repeat(5462).as_bytes(), false).is_err());
        assert!(prompt("a".repeat(16384).as_bytes(), false).is_ok());
    }

    #[tokio::test]
    async fn text_stays_off_the_command_line_and_the_session_is_ephemeral() {
        let temp = tempfile::tempdir().unwrap();
        let pi = temp.path().join("pi");
        let script = r#"#!/bin/sh
set -eu
case "$*" in *secret*) exit 1 ;; esac
for flag in --no-session --no-trust --no-skills --no-context-files --no-extensions --no-builtin-tools --no-mcp; do
    case " $* " in *" $flag "*) ;; *) exit 2 ;; esac
done
test "$(cat)" = "secret"
printf 'ok\033\n'
"#;
        std::fs::write(&pi, script).unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            turn(&pi, temp.path(), "fixture", "secret".into())
                .await
                .as_deref(),
            Some("ok\n")
        );
        assert!(
            turn(&pi, temp.path(), "fixture", "other".into())
                .await
                .is_none()
        );
    }
}
