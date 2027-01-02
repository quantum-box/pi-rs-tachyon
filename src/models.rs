//! The Mac owns the provider login. Only a provider, a model ID and its
//! display name may cross the connection to the phone.
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tokio::time::timeout;

pub(crate) const CHATGPT: &str = "openai-chatgpt";
const BEDROCK: &str = "amazon-bedrock";
const MAX_BYTES: u64 = 16 * 1024 * 1024;
static PROBES: Semaphore = Semaphore::const_new(4);
// Every fixture represents a different Mac, but the process-wide limit
// would otherwise make parallel tests compete for the same four slots.
#[cfg(test)]
pub(crate) static PROBE_FIXTURE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The legacy phone already understands models.list. Give it the same
/// checked choices as a new phone, without trusting a configured ChatGPT row.
pub(crate) fn combined(general: Option<Value>, account: Option<Value>) -> Value {
    let mut result = general.unwrap_or_else(|| json!({"models":[],"other_unavailable":true}));
    let account = account.unwrap_or_default();
    result["signed_in"] = account["signed_in"].clone();
    let rows = result["models"]
        .as_array_mut()
        .expect("normalized model list");
    rows.retain(|row| row["provider"] != CHATGPT);
    if account["signed_in"] == true
        && let Some(verified) = account["models"].as_array()
    {
        rows.extend(
            verified
                .iter()
                .filter(|row| row["provider"] == CHATGPT)
                .cloned(),
        );
    }
    result
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Choice {
    pub provider: String,
    pub id: String,
}

impl Choice {
    pub fn read(value: &Value) -> Option<Self> {
        fn field(value: &Value) -> Option<String> {
            let value = value.as_str()?;
            (!value.trim().is_empty() && value.len() <= 1024 && !value.contains(char::is_control))
                .then(|| value.to_owned())
        }
        Some(Self {
            provider: field(&value["provider"])?,
            id: field(&value["id"])?,
        })
    }

    fn row(&self, name: &Value) -> Value {
        json!({"provider":self.provider,"id":self.id,"name":name.as_str().unwrap_or(&self.id)})
    }
}

pub(crate) fn command(pi: &Path, folder: &Path) -> Command {
    let mut cmd = Command::new(pi);
    cmd.current_dir(folder)
        .env(crate::hooks::CHILD_ENV, "1")
        .env_remove("PI_RS_MODEL_TOKEN")
        .args([
            "--no-trust",
            "--no-extensions",
            "--no-skills",
            "--no-context-files",
            "--no-prompt-templates",
            "--no-themes",
        ])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    cmd
}

async fn read_output(cmd: &mut Command) -> Option<(i32, Vec<u8>)> {
    let mut child = cmd.spawn().ok()?;
    let mut bytes = Vec::new();
    child
        .stdout
        .take()?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() as u64 > MAX_BYTES {
        return None;
    }
    Some((child.wait().await.ok()?.code()?, bytes))
}

/// A key saved under the same provider ID is not a ChatGPT plan.
pub(crate) async fn signed_in(pi: &Path, home: &Path) -> bool {
    login_status(pi, home).await == Some(true)
}

async fn login_status(pi: &Path, home: &Path) -> Option<bool> {
    let _permit = PROBES.try_acquire().ok()?;
    let (code, status) = timeout(Duration::from_secs(15), auth_check(pi, home, CHATGPT))
        .await
        .ok()??;
    Some(
        code == 0
            && status["provider"] == CHATGPT
            && status["status"] == "ready"
            && status["authType"] == "oauth",
    )
}

/// What pi says about one provider's sign-in. It never prints the secret.
async fn auth_check(pi: &Path, folder: &Path, provider: &str) -> Option<(i32, Value)> {
    let mut cmd = command(pi, folder);
    cmd.args([
        "--offline",
        "--provider",
        provider,
        "auth",
        "check",
        "--json",
    ]);
    let (code, bytes) = read_output(&mut cmd).await?;
    Some((code, serde_json::from_slice(&bytes).ok()?))
}

/// pi leaves out a provider whose key is missing, except Amazon Bedrock: its
/// whole built-in list appears on a computer that never connected to AWS.
/// Providers that need no key, such as Ollama, are also "not ready" to pi, so
/// only Bedrock is asked about. Its models stay when pi gives no clear answer
/// or the conversation uses one of them.
pub(crate) async fn connected(
    pi: &Path,
    folder: &Path,
    general: Option<Value>,
    current: Option<&str>,
) -> Option<Value> {
    let mut general = general?;
    let rows = general["models"].as_array_mut()?;
    if current == Some(BEDROCK) || !rows.iter().any(|row| row["provider"] == BEDROCK) {
        return Some(general);
    }
    let status = timeout(Duration::from_secs(5), async {
        let _permit = PROBES.acquire().await.ok()?;
        auth_check(pi, folder, BEDROCK).await
    })
    .await
    .ok()
    .flatten();
    // An answer about another provider says nothing about this one.
    if status.is_some_and(|(_, status)| {
        status["provider"] == BEDROCK && status["reason"] == "credentials_not_configured"
    }) {
        rows.retain(|row| row["provider"] != BEDROCK);
    }
    Some(general)
}

/// A new conversation has no session worker yet. Listing must not create one.
pub(crate) async fn for_folder(pi: &Path, folder: &Path) -> Option<Value> {
    let _permit = PROBES.try_acquire().ok()?;
    let mut cmd = command(pi, folder);
    cmd.args(["--mode", "json", "--list-models"]);
    let (code, bytes) = timeout(Duration::from_secs(40), read_output(&mut cmd))
        .await
        .ok()??;
    if code != 0 {
        return None;
    }
    let models: Vec<_> = bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| {
            let mut row = serde_json::from_slice::<Value>(line).ok()?;
            if row["type"] != "model" || row["provider"] == CHATGPT {
                return None;
            }
            row["id"] = row["model"].take();
            Some(Choice::read(&row)?.row(&row["name"]))
        })
        .collect();
    Some(json!({"models":models}))
}

/// Normal listings deliberately skip live account lookups. Start pi for
/// this account, with no session file, and read its startup catalog via RPC.
/// Neither a prompt nor an OAuth token passes through this process.
pub(crate) async fn chatgpt(pi: &Path, home: &Path) -> Option<Value> {
    if !login_status(pi, home).await? {
        return Some(json!({"models":[], "signed_in":false}));
    }
    let _permit = PROBES.try_acquire().ok()?;
    timeout(Duration::from_secs(35), live_catalog(pi, home))
        .await
        .ok()?
}

async fn live_catalog(pi: &Path, home: &Path) -> Option<Value> {
    let mut child = command(pi, home)
        .args(["--provider", CHATGPT, "--no-session", "--mode", "rpc"])
        .stdin(Stdio::piped())
        .spawn()
        .ok()?;
    let mut input = child.stdin.take()?;
    input
        .write_all(b"{\"type\":\"get_available_models\",\"id\":\"catalog\"}\n")
        .await
        .ok()?;
    let mut lines = BufReader::new(child.stdout.take()?.take(MAX_BYTES)).lines();
    while let Some(line) = lines.next_line().await.ok()? {
        let Ok(answer) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if answer["type"] != "response" || answer["id"] != "catalog" {
            continue;
        }
        if answer["success"] != true {
            return None;
        }
        let models: Vec<_> = answer["data"]["models"]
            .as_array()?
            .iter()
            .filter_map(|row| {
                let choice = Choice::read(row)?;
                (choice.provider == CHATGPT).then(|| choice.row(&row["name"]))
            })
            .collect();
        drop(input);
        let _ = timeout(Duration::from_secs(1), child.wait()).await;
        return Some(json!({"models":models, "signed_in":true}));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn script(dir: &Path, script: &str) -> PathBuf {
        let pi = dir.join("pi");
        std::fs::write(&pi, format!("#!/bin/sh\nset -eu\n{script}\n")).unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        pi
    }

    #[test]
    fn legacy_list_keeps_each_identity_and_cannot_use_cached_plan_rows() {
        let normal = json!({"models":[
            {"provider":"openai","id":"same"},
            {"provider":CHATGPT,"id":"stale"}
        ],"current":{"provider":"openai","id":"same"}});
        let account = json!({"signed_in":true,"models":[{"provider":CHATGPT,"id":"same"}]});
        let result = combined(Some(normal.clone()), Some(account.clone()));
        assert_eq!(result["models"].as_array().unwrap().len(), 2);
        assert_eq!(result["models"][1], account["models"][0]);
        assert_eq!(result["current"], normal["current"]);
        let signed_out = combined(Some(normal), Some(json!({"signed_in":false})));
        assert_eq!(
            signed_out["models"],
            json!([{"provider":"openai","id":"same"}])
        );
        assert_eq!(combined(None, Some(account))["other_unavailable"], true);
    }

    #[test]
    fn a_model_requires_both_fields() {
        for value in [
            json!({"provider":CHATGPT}),
            json!({"id":"x"}),
            json!({"provider":"", "id":"gpt-test"}),
            json!({"provider":CHATGPT, "id":"\n"}),
            json!({"provider":CHATGPT, "id":"a\0b"}),
            json!({"provider":CHATGPT, "id":"a".repeat(1025)}),
        ] {
            assert_eq!(Choice::read(&value), None);
        }
    }

    #[tokio::test]
    async fn the_account_catalog_only_exposes_chatgpt_names() {
        let _fixture = PROBE_FIXTURE.lock().await;
        let folder = tempfile::tempdir().unwrap();
        let pi = script(
            folder.path(),
            r#"
            case "$*" in
                *"--no-trust --no-extensions"*) ;;
                *) exit 1;;
            esac
            case "$*" in
                *"--offline --provider openai-chatgpt auth check --json")
                    echo '{"status":"ready","provider":"openai-chatgpt","authType":"oauth"}';;
                *"--provider openai-chatgpt --no-session --mode rpc")
                    read -r request
                    case "$request" in *'"type":"get_available_models"'*) ;; *) exit 2;; esac
                    echo '{"type":"response","id":"other","success":false}'
                    echo '{"type":"response","id":"catalog","success":true,"data":{"models":[{"provider":"openai","id":"same"},{"provider":"openai-codex","id":"same"},{"provider":"openai-chatgpt","id":"same","name":"Shown","extra":"private"},{"provider":"openai-chatgpt","id":"unnamed"},{"provider":"openai-chatgpt","id":""}]}}';;
                *) exit 3;;
            esac
        "#,
        );
        assert_eq!(
            chatgpt(&pi, folder.path()).await.unwrap(),
            json!({"signed_in":true,"models":[
                {"provider":CHATGPT,"id":"same","name":"Shown"},
                {"provider":CHATGPT,"id":"unnamed","name":"unnamed"}
            ]})
        );
    }

    #[tokio::test]
    async fn a_key_or_another_account_cannot_advertise_a_plan() {
        let _fixture = PROBE_FIXTURE.lock().await;
        let folder = tempfile::tempdir().unwrap();
        let pi = script(
            folder.path(),
            r#"
            case "$*" in
                *"auth check --json") cat status;;
                *) touch unauthorized; exit 1;;
            esac
        "#,
        );
        for status in [
            json!({"status":"ready","provider":CHATGPT,"authType":"api_key"}),
            json!({"status":"ready","provider":"openai-codex","authType":"oauth"}),
            json!({"status":"not_ready","provider":CHATGPT,"authType":"oauth"}),
            json!({"status":"ready","provider":CHATGPT}),
        ] {
            std::fs::write(folder.path().join("status"), status.to_string()).unwrap();
            assert_eq!(
                chatgpt(&pi, folder.path()).await,
                Some(json!({"models":[], "signed_in":false}))
            );
        }
        assert!(!folder.path().join("unauthorized").exists());
    }

    #[tokio::test]
    async fn a_folder_listing_never_confers_plan_access() {
        let _fixture = PROBE_FIXTURE.lock().await;
        let folder = tempfile::tempdir().unwrap();
        let pi = script(
            folder.path(),
            r#"
            case "$*" in *"--mode json --list-models") ;; *) exit 1;; esac
            echo '{"type":"model","provider":"openai","model":"abc","name":"Display","extra":"private"}'
            echo '{"type":"model","provider":"openai-chatgpt","model":"abc"}'
            echo '{"type":"message","provider":"x","model":"text"}'
            echo 'other output'
        "#,
        );
        assert_eq!(
            for_folder(&pi, folder.path()).await,
            Some(json!({"models":[
                {"provider":"openai","id":"abc","name":"Display"}
            ]}))
        );
    }

    #[tokio::test]
    async fn bedrock_is_offered_only_where_it_is_connected() {
        let _fixture = PROBE_FIXTURE.lock().await;
        let folder = tempfile::tempdir().unwrap();
        let pi = script(
            folder.path(),
            r#"
            case "$*" in
                *"--offline --provider amazon-bedrock auth check --json") touch asked; cat status; exit 1;;
                *) touch unexpected; exit 2;;
            esac
        "#,
        );
        let all = json!({"models":[
            {"provider":BEDROCK,"id":"a"},
            {"provider":"ollama","id":"local"},
            {"provider":BEDROCK,"id":"b"}
        ],"current":{"provider":"ollama","id":"local"}});
        let offered = async |status: Value, current| {
            std::fs::write(folder.path().join("status"), status.to_string()).unwrap();
            connected(&pi, folder.path(), Some(all.clone()), current).await
        };
        let missing = json!({
            "status":"not_ready","provider":BEDROCK,"reason":"credentials_not_configured"
        });
        // Ollama needs no key, so pi is not asked about it.
        assert_eq!(
            offered(missing.clone(), Some("ollama")).await,
            Some(json!({
                "models":[{"provider":"ollama","id":"local"}],"current":all["current"]
            }))
        );
        for unclear in [
            json!({"status":"ready","provider":BEDROCK,"authType":"api_key"}),
            json!({"status":"invalid","provider":BEDROCK,"reason":"invalid_state"}),
            json!({"status":"not_ready","provider":"other","reason":"credentials_not_configured"}),
            json!("no answer"),
        ] {
            assert_eq!(offered(unclear, None).await, Some(all.clone()));
        }
        std::fs::remove_file(folder.path().join("asked")).unwrap();
        assert_eq!(offered(missing, Some(BEDROCK)).await, Some(all.clone()));
        assert!(!folder.path().join("asked").exists());
        assert!(!folder.path().join("unexpected").exists());
        assert_eq!(connected(&pi, folder.path(), None, None).await, None);
    }
}
