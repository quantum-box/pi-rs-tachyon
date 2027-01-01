//! A single capability: one JSON message to the Mac owner's installed Garden helper.
use std::ffi::OsString;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::{Mode, model_id};
use crate::models::CHATGPT;

const MAX_INPUT: usize = 262_144;
const MAX_OUTPUT: usize = 524_288;
const RUN_TIMEOUT: Duration = Duration::from_secs(20 * 60);
const MODELS_TIMEOUT: Duration = Duration::from_secs(100);
const GRACE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct Garden {
    home: PathBuf,
    user: OsString,
    temp: PathBuf,
}

impl Garden {
    pub fn system() -> Option<Self> {
        if !cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            return None;
        }
        let garden = Self {
            home: std::env::var_os("HOME")?.into(),
            user: std::env::var_os("USER").or_else(|| std::env::var_os("LOGNAME"))?,
            temp: std::env::temp_dir(),
        };
        garden.resolve()?;
        Some(garden)
    }

    #[cfg(test)]
    pub fn fixture(home: &Path, program: &str) -> Self {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = home.join(".local/share/garden-workspace");
        let release = root.join("release.test");
        std::fs::create_dir_all(release.join("bin")).unwrap();
        symlink("release.test", root.join("current")).unwrap();
        for (file, body) in [
            ("vm_phone.py", program),
            ("bin/workspace-executor-linux-arm64", "fixture"),
        ] {
            let path = release.join(file);
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        Self {
            home: home.to_owned(),
            user: "fixture".into(),
            temp: home.to_owned(),
        }
    }

    fn resolve(&self) -> Option<PathBuf> {
        if !self.home.is_absolute() || !self.temp.is_absolute() || self.user.is_empty() {
            return None;
        }
        // SAFETY: geteuid has no arguments and no failure mode.
        let uid = unsafe { libc::geteuid() };
        let owned = |path: &Path, dir: bool, required: u32| {
            let meta = path.symlink_metadata().ok()?;
            (meta.uid() == uid
                && meta.mode() & 0o022 == 0
                && meta.mode() & required == required
                && if dir { meta.is_dir() } else { meta.is_file() })
            .then_some(())
        };
        let mut root = self.home.canonicalize().ok()?;
        owned(&root, true, 0o100)?;
        for name in [".local", "share", "garden-workspace"] {
            root.push(name);
            owned(&root, true, 0o100)?;
        }
        let current = root.join("current");
        if current.symlink_metadata().ok()?.uid() != uid {
            return None;
        }
        let release = current.canonicalize().ok()?;
        if release.parent() != Some(root.as_path()) {
            return None;
        }
        owned(&release, true, 0o100)?;
        let script = release.join("vm_phone.py");
        owned(&script, false, 0o400)?;
        owned(&release.join("bin"), true, 0o100)?;
        owned(
            &release.join("bin/workspace-executor-linux-arm64"),
            false,
            0o100,
        )?;
        Some(script)
    }

    pub fn available(&self) -> bool {
        self.resolve().is_some()
    }

    fn command(&self) -> Option<Command> {
        let script = self.resolve()?;
        let mut cmd = Command::new("/usr/bin/python3");
        cmd.arg("-I")
            .arg(script)
            .current_dir("/")
            .env_clear()
            .env("HOME", &self.home)
            .env("USER", &self.user)
            .env("LOGNAME", &self.user)
            .env("LANG", "en_US.UTF-8")
            .env(
                "PATH",
                "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
            )
            .env("TMPDIR", &self.temp)
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        Some(cmd)
    }

    pub(super) async fn execute(
        self,
        request: Request,
        mut stop: oneshot::Receiver<()>,
    ) -> Outcome {
        let mode = match &request {
            Request::Models => None,
            Request::Run { mode, .. } => Some(*mode),
        };
        let limit = if mode.is_some() {
            RUN_TIMEOUT
        } else {
            MODELS_TIMEOUT
        };
        let Ok(input) = serde_json::to_vec(&request) else {
            return Outcome::Failed(Failure::Failed);
        };
        drop(request);
        if input.len() > MAX_INPUT {
            return Outcome::Failed(Failure::Failed);
        }
        let command = tokio::select! {
            biased;
            _ = &mut stop => return Outcome::Cancelled,
            result = tokio::task::spawn_blocking(move ||self.command()) => result.ok().flatten(),
        };
        let Some(mut command) = command else {
            return Outcome::Failed(Failure::Unavailable);
        };
        let Ok(mut child) = command.spawn() else {
            return Outcome::Failed(Failure::Unavailable);
        };
        let result = tokio::select! {
            biased;
            _ = &mut stop => None,
            result = timeout(limit,exchange(&mut child,input)) => Some(result),
        };
        match result {
            Some(Ok(Ok(bytes))) => decode(mode, &bytes),
            failed => {
                terminate(&mut child).await;
                if failed.is_none() {
                    Outcome::Cancelled
                } else {
                    Outcome::Failed(Failure::Failed)
                }
            }
        }
    }
}

async fn exchange(child: &mut Child, input: Vec<u8>) -> io::Result<Vec<u8>> {
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("stdin"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("stdout"))?
        .take((MAX_OUTPUT + 1) as u64);
    let write = async move {
        stdin.write_all(&input).await?;
        stdin.shutdown().await
    };
    let read = async move {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).await?;
        if bytes.len() > MAX_OUTPUT {
            return Err(io::Error::other("oversize"));
        }
        Ok(bytes)
    };
    let ((), bytes, status) = tokio::try_join!(write, read, child.wait())?;
    if !status.success() {
        return Err(io::Error::other("worker failed"));
    }
    Ok(bytes)
}

async fn terminate(child: &mut Child) {
    let Some(pid) = child.id() else { return };
    // SAFETY: signal the still-owned, unreaped Python child alone. It owns VM disposal.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    if timeout(GRACE, child.wait()).await.is_err() {
        // The child is its own process-group leader. Do not leave helper processes behind.
        // SAFETY: the leader still belongs to this child and has not been reaped.
        unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
        let _ = child.kill().await;
    }
}

#[derive(Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(super) enum Request {
    Models,
    Run {
        mode: Mode,
        text: String,
        prompt: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Failure {
    ChatgptLogin,
    ModelUnavailable,
    Busy,
    Unavailable,
    Failed,
}

pub(super) enum Outcome {
    Models(Value),
    Completed {
        answer: String,
        edited: Option<String>,
    },
    Failed(Failure),
    Cancelled,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    provider: String,
    id: String,
    name: String,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Response {
    Failure { failure: Failure },
    Models { signed_in: bool, models: Vec<Model> },
    Edited { answer: String, edited: String },
    Answer { answer: String },
}

fn decode(mode: Option<Mode>, bytes: &[u8]) -> Outcome {
    let valid = |value: &str, limit| value.len() <= limit && !value.contains('\0');
    let valid_answer = |value: &str| valid(value, 65_536) && !value.trim().is_empty();
    match serde_json::from_slice::<Response>(bytes) {
        Ok(Response::Failure { failure }) => Outcome::Failed(failure),
        Ok(Response::Models { signed_in, models })
            if mode.is_none()
                && models.len() <= 128
                && (signed_in || models.is_empty())
                && models.iter().all(|m| {
                    m.provider == CHATGPT
                        && model_id(&m.id)
                        && !m.name.trim().is_empty()
                        && m.name.len() <= 128
                        && m.name.bytes().all(|b| matches!(b, 32..=126))
                }) =>
        {
            Outcome::Models(json!({"signed_in":signed_in,"models":models}))
        }
        Ok(Response::Answer { answer })
            if matches!(mode, Some(Mode::Read | Mode::Verify)) && valid_answer(&answer) =>
        {
            Outcome::Completed {
                answer,
                edited: None,
            }
        }
        Ok(Response::Edited { answer, edited })
            if mode == Some(Mode::Edit) && valid_answer(&answer) && valid(&edited, 16_384) =>
        {
            Outcome::Completed {
                answer,
                edited: Some(edited),
            }
        }
        _ => Outcome::Failed(Failure::Failed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn read_request() -> Request {
        Request::Run {
            mode: Mode::Read,
            text: "fixture body".into(),
            prompt: "fixture request".into(),
            model: None,
        }
    }

    #[test]
    fn workspace_installation_is_an_owned_local_opt_in() {
        let folder = tempfile::tempdir().unwrap();
        let garden = Garden::fixture(folder.path(), "pass");
        let script = garden.resolve().unwrap();
        let release = script.parent().unwrap();
        let executor = release.join("bin/workspace-executor-linux-arm64");
        for path in [
            script.as_path(),
            executor.as_path(),
            release,
            release.parent().unwrap(),
        ] {
            let original = path.metadata().unwrap().permissions();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o770)).unwrap();
            assert!(!garden.available());
            std::fs::set_permissions(path, original).unwrap();
            assert!(garden.available());
        }
        std::fs::remove_file(&executor).unwrap();
        assert!(!garden.available());
        symlink(&script, &executor).unwrap();
        assert!(!garden.available());
        let current = release.parent().unwrap().join("current");
        std::fs::remove_file(&current).unwrap();
        let outside = tempfile::tempdir().unwrap();
        let other = Garden::fixture(outside.path(), "pass");
        symlink(other.resolve().unwrap().parent().unwrap(), current).unwrap();
        assert!(!garden.available());
    }

    #[tokio::test]
    async fn workspace_uses_a_fixed_command_minimal_environment_and_one_bounded_stdin_message() {
        let folder = tempfile::tempdir().unwrap();
        let garden = Garden::fixture(
            folder.path(),
            r#"
import json,os,sys
assert len(sys.argv) == 1 and sys.flags.isolated and os.getcwd() == "/"
assert json.load(sys.stdin) == {"action":"run","mode":"read","text":"fixture body","prompt":"fixture request"}
print(json.dumps({"answer":"ok"}))
"#,
        );
        let cmd = garden.command().unwrap();
        let raw = cmd.as_std();
        assert_eq!(raw.get_program(), "/usr/bin/python3");
        let args: Vec<_> = raw.get_args().collect();
        assert_eq!(args.len(), 2);
        assert_eq!(args[0], "-I");
        assert_eq!(args[1], garden.resolve().unwrap());
        let mut names: Vec<_> = raw
            .get_envs()
            .map(|(name, _)| name.to_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(names, ["HOME", "LANG", "LOGNAME", "PATH", "TMPDIR", "USER"]);
        let (_cancel, rx) = oneshot::channel();
        assert!(
            matches!(garden.execute(read_request(),rx).await,Outcome::Completed{answer,edited:None} if answer=="ok")
        );
    }

    #[tokio::test]
    async fn workspace_discards_failed_oversized_and_multi_message_worker_output() {
        for body in [
            r#"print('{"answer":"private"}'); raise SystemExit(1)"#,
            r#"print('{"answer":"private"}'); print('{"answer":"more"}')"#,
            r#"print('{"answer":"private","unknown":"private"}')"#,
            r#"print("X"*524289)"#,
            r#"print("not JSON")"#,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let garden = Garden::fixture(
                directory.path(),
                &format!("import sys\nsys.stdin.read()\n{body}\n"),
            );
            let (_send, rx) = oneshot::channel();
            let result = timeout(Duration::from_secs(10), garden.execute(read_request(), rx))
                .await
                .unwrap();
            assert!(matches!(result, Outcome::Failed(Failure::Failed)));
        }
    }

    #[tokio::test]
    async fn workspace_term_waits_for_garden_cleanup() {
        let directory = tempfile::tempdir().unwrap();
        let garden = Garden::fixture(
            directory.path(),
            r#"
import os, signal, sys
def mark(name):
    open(os.path.join(os.environ["HOME"],name),"w").close()
def stop(sig,frame):
    mark("cleaned")
    sys.exit(0)
signal.signal(signal.SIGTERM,stop)
sys.stdin.read()
mark("ready")
signal.pause()
"#,
        );
        let (stop, rx) = oneshot::channel();
        let task = tokio::spawn(garden.execute(read_request(), rx));
        timeout(Duration::from_secs(10), async {
            while !directory.path().join("ready").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        stop.send(()).unwrap();
        assert!(matches!(
            timeout(Duration::from_secs(10), task)
                .await
                .unwrap()
                .unwrap(),
            Outcome::Cancelled
        ));
        assert!(directory.path().join("cleaned").exists());
    }

    #[test]
    fn workspace_rejects_unexpected_fields_providers_and_byte_lengths() {
        let parse = |mode, row: Value| decode(mode, &serde_json::to_vec(&row).unwrap());
        for row in [
            json!({"answer":" "}),
            json!({"answer":"a\0"}),
            json!({"answer":"q".repeat(65_537)}),
            json!({"answer":"ok","edited":"private"}),
            json!({"answer":"ok","path":"/tmp/file"}),
            json!({"failure":"busy","details":"private"}),
            json!({"failure":"unknown"}),
        ] {
            assert!(matches!(
                parse(Some(Mode::Read), row),
                Outcome::Failed(Failure::Failed)
            ));
        }
        assert!(
            matches!(parse(Some(Mode::Edit),json!({"answer":"ok","edited":""})),Outcome::Completed{edited:Some(text),..} if text.is_empty())
        );
        assert!(matches!(
            parse(
                Some(Mode::Edit),
                json!({"answer":"ok","edited":"あ".repeat(5462)})
            ),
            Outcome::Failed(Failure::Failed)
        ));
        assert!(matches!(
            parse(Some(Mode::Verify), json!({"failure":"chatgpt_login"})),
            Outcome::Failed(Failure::ChatgptLogin)
        ));
        let row = json!({"provider":CHATGPT,"name":"Fixture model","id":"gpt-fixture"});
        assert!(matches!(
            parse(None, json!({"signed_in":true,"models":[row]})),
            Outcome::Models(_)
        ));
        for invalid in [
            json!({"signed_in":false,"models":[row]}),
            json!({"signed_in":true,"models":[{"provider":"openai","name":"a","id":"a"}]}),
            json!({"signed_in":true,"models":[{"provider":CHATGPT,"name":"a","id":"a","secret":"a"}]}),
            json!({"signed_in":true,"models":vec![row;129]}),
            json!({"signed_in":true,"models":[],"token":"private"}),
        ] {
            assert!(matches!(
                parse(None, invalid),
                Outcome::Failed(Failure::Failed)
            ));
        }
    }
}
