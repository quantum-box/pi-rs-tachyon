//! One session as the hub sees it, and the `pi --mode rpc` child that advances
//! it while no terminal has it open.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use indexmap::IndexMap;
use pi_rs_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::agent::{Agent, Stored};
use crate::approval;
use crate::bot::Bot;
use crate::gate::Gate;
use crate::models::Choice;
use crate::repository;
use crate::rules::Command;
use crate::transcript::{Call, PATCH, Transcript, describe};

/// Who advances the session. Never two at once.
pub(crate) enum Driver {
    None,
    Child(mpsc::UnboundedSender<Value>),
    /// A child that was told to finish and may still write the file.
    Closing,
    /// The local connection of the terminal that has it open.
    Terminal(u64),
}

pub(crate) struct Asked {
    /// Identifier of the dialog in the worker.
    pub dialog: Value,
    pub shown: Value,
    pub complete: bool,
    /// Changes a file inside the session's folder and nothing else.
    pub file_change: bool,
    /// Its agent can allow this very command for the whole session.
    pub repeats: bool,
    /// What the person may allow for good.
    pub lasting: Option<Command>,
    pub since: Instant,
}

pub(crate) struct Live {
    pub id: String,
    pub path: PathBuf,
    pub folder: PathBuf,
    pub transcript: Transcript,
    pub driver: Driver,
    pub running: bool,
    pub asked: IndexMap<String, Asked>,
    /// The person allowed all file changes of this session.
    pub allows_changes: bool,
    pub review: crate::review::Turn,
    pub used: Instant,
    /// A message was handed over and its run has not been reported yet.
    pub prompted: Option<Instant>,
    /// A message that the child has not answered yet.
    pub unanswered: Option<Instant>,
    pub notices: crate::notices::Notices,
    /// Work for a Tachyon Bot: phones read it and change nothing.
    pub bot: Option<Bot>,
    /// How much of a Bot's file was read.
    pub length: u64,
    /// A conversation of another agent than pi-rs, and its file so far.
    pub agent: Option<Stored>,
    /// That agent has it open at the computer.
    pub elsewhere: bool,
    /// When that one accepted a message of a phone that it still works on.
    pub handed: Option<Instant>,
    /// The last message that went there.
    pub sent: Option<crate::codex::Handed>,
    /// The phone was told what it means that the message runs there.
    pub explained: bool,
}

impl Live {
    /// A conversation that another agent stored.
    pub fn load_agent(agent: Agent, path: &Path) -> Result<Self> {
        let (stored, steps) = Stored::open(agent, path)?;
        let (id, folder) = stored
            .place(path)
            .ok_or_else(|| Error::Session("this conversation has no folder".into()))?;
        let mut live = Self::new(id, path.into(), folder);
        live.transcript = Transcript::from_steps(steps);
        live.agent = Some(stored);
        Ok(live)
    }

    pub fn new(id: String, path: PathBuf, folder: PathBuf) -> Self {
        Self {
            id,
            path,
            folder,
            transcript: Transcript::new(),
            driver: Driver::None,
            running: false,
            asked: IndexMap::new(),
            allows_changes: false,
            review: Default::default(),
            used: Instant::now(),
            prompted: None,
            unanswered: None,
            notices: Default::default(),
            bot: None,
            length: 0,
            agent: None,
            elsewhere: false,
            handed: None,
            sent: None,
            explained: false,
        }
    }

    /// What decides about this session's tools. Other agents name their files by
    /// themselves, so there the conversation's own name is used.
    pub fn gate(&self, directory: &Path) -> Gate {
        if let Some(stored) = &self.agent {
            let kept = directory.join(stored.agent().directory());
            Gate::new(directory, &kept.join(&self.id))
        } else {
            Gate::new(directory, &self.path)
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        let length = path.metadata()?.len();
        let session = pi_rs_core::Session::snapshot(path)?;
        if session.host_binding().is_some() {
            return Err(Error::Session("this session belongs to a host".into()));
        }
        let folder = session
            .working_directory()
            .map(PathBuf::from)
            .filter(|folder| folder.is_absolute())
            .ok_or_else(|| Error::Session("this session has no folder".into()))?;
        let transcript = Transcript::from_session(&session);
        Ok(Self {
            transcript,
            length,
            ..Self::new(session.session_id().to_string(), path.into(), folder)
        })
    }

    /// Whether ending its process could lose work.
    pub fn busy(&self) -> bool {
        self.running
            || self
                .prompted
                .is_some_and(|since| since.elapsed() < Duration::from_secs(10))
            // Opening a long conversation on a busy computer takes its time.
            || self
                .unanswered
                .is_some_and(|since| since.elapsed() < Duration::from_secs(120))
    }

    pub fn state(&self) -> &'static str {
        if !self.asked.is_empty() {
            "waiting"
        } else if self.running {
            "running"
        } else {
            "idle"
        }
    }

    pub fn emit_state(&mut self) {
        let state = self.state();
        self.transcript.emit(json!({"type":"state","state":state}));
    }

    pub fn summary(&self) -> Value {
        let mut summary = summary(
            &self.id,
            self.transcript.title.as_deref(),
            &self.folder,
            self.path
                .metadata()
                .and_then(|metadata| metadata.modified())
                .ok(),
            self.state(),
            matches!(self.driver, Driver::Terminal(_)) || self.elsewhere,
            self.bot.as_ref(),
        );
        if let Some(stored) = &self.agent {
            summary["agent"] = json!(stored.agent().provider());
        }
        summary
    }

    /// Mark what belongs to a Bot. Its journal was written in the sandbox,
    /// so the folder comes from where the file is.
    pub fn for_bot(mut self, bot: Option<Bot>) -> Self {
        if let Some(bot) = &bot {
            self.folder.clone_from(&bot.work);
            self.running = bot.running;
        }
        self.bot = bot;
        self
    }

    fn changes_only_a_file(&self, tool: &str, args: &Value) -> bool {
        if tool == PATCH {
            // Removing a file is not among the changes allowed for a session.
            return args.as_object().is_some_and(|args| args.len() == 2)
                && args["diff"].is_string()
                && args["paths"].as_array().is_some_and(|paths| {
                    !paths.is_empty()
                        && paths.iter().all(|path| {
                            path.as_str().is_some_and(|path| inside(&self.folder, path))
                        })
                });
        }
        approval::changes_files(tool)
            && args["path"]
                .as_str()
                .is_some_and(|path| inside(&self.folder, path))
    }

    /// Whether this call runs without a question.
    pub fn covers(&self, message: &str, confirms: bool) -> bool {
        serde_json::from_str::<Value>(message).is_ok_and(|request| {
            let tool = request["toolName"].as_str().unwrap_or_default();
            let file_change = self.changes_only_a_file(tool, &request["args"]);
            approval::runs_unasked(confirms, file_change, self.allows_changes)
        })
    }

    /// Record a permission dialog. Returns the answer when none is needed.
    /// `confirms` is whether the person chose to confirm in this session.
    pub fn ask(&mut self, dialog: Value, message: &str, confirms: bool) -> Option<bool> {
        self.permission(dialog, message, confirms, true, true)
    }

    /// A review fallback can only be approved once, even after switching modes.
    /// `lasts` is whether an answer can also cover later sessions.
    pub fn ask_once(&mut self, dialog: Value, message: &str, lasts: bool) -> Option<bool> {
        self.permission(dialog, message, true, false, lasts)
    }

    fn permission(
        &mut self,
        dialog: Value,
        message: &str,
        confirms: bool,
        session_grant: bool,
        lasts: bool,
    ) -> Option<bool> {
        let Ok(request) = serde_json::from_str::<Value>(message) else {
            return Some(false);
        };
        let tool = request["toolName"].as_str().unwrap_or("tool").to_owned();
        let args = &request["args"];
        let file_change = session_grant && self.changes_only_a_file(&tool, args);
        if approval::runs_unasked(confirms, file_change, self.allows_changes) {
            return Some(true);
        }
        let complete = !(args.as_object().is_some_and(|fields| fields.len() == 1)
            && args["truncated"].is_string());
        let repeats = session_grant && complete && request["repeats"] == true;
        let lasting = (lasts && complete)
            .then(|| Command::of(&self.folder, message))
            .flatten();
        let reason = request["reason"]
            .as_str()
            .map(|reason| reason.chars().take(2000).collect::<String>());
        let folder = self.folder.clone();
        let Call {
            title,
            detail,
            diff,
        } = describe(&tool, args, |path| current(&folder, path));
        let id = uuid::Uuid::new_v4().to_string();
        let shown = json!({
            "id":id,"tool":tool,"title":title,"detail":detail,"diff":diff,
            "folder":self.folder,"complete":complete,
            "can_allow_session":complete && (file_change || repeats),
            "can_allow_always":lasting.is_some(),"reason":reason,
            "expires_at":chrono::Utc::now().timestamp_millis()
                + i64::try_from(approval::TIMEOUT.as_millis()).unwrap_or(0)
        });
        self.transcript
            .emit(json!({"type":"approval","approval":shown}));
        self.asked.insert(
            id,
            Asked {
                dialog,
                shown,
                complete,
                file_change,
                repeats,
                lasting,
                since: Instant::now(),
            },
        );
        self.emit_state();
        None
    }

    /// Close a request. Returns its dialog if it was still open.
    pub fn close(&mut self, id: &str, decision: &str, by: &str) -> Option<Value> {
        let asked = self.asked.shift_remove(id)?;
        self.transcript
            .emit(json!({"type":"approval_done","id":id,"decision":decision,"by":by}));
        self.emit_state();
        Some(asked.dialog)
    }

    pub fn close_dialog(&mut self, dialog: &Value, decision: &str, by: &str) {
        self.review.cancel(dialog);
        let id = self
            .asked
            .iter()
            .find(|(_, asked)| &asked.dialog == dialog)
            .map(|(id, _)| id.clone());
        if let Some(id) = id {
            self.close(&id, decision, by);
        }
    }

    /// The run ended, or whatever advanced the session went away.
    pub fn settle(&mut self) {
        self.review = Default::default();
        let open: Vec<String> = self.asked.keys().cloned().collect();
        for id in open {
            self.close(&id, "expired", "system");
        }
        self.transcript.settle();
        if std::mem::take(&mut self.running) {
            self.notices.run_ended();
            self.emit_state();
        }
    }
}

/// Where the file tools of pi-rs would look for `path`.
fn resolve(folder: &Path, path: &str) -> Option<PathBuf> {
    if path.starts_with("file://") {
        return pi_rs_file_url::to_file_path(path).ok();
    }
    if path == "~" || path.starts_with("~/") {
        let home = PathBuf::from(std::env::var_os("HOME")?);
        return Some(home.join(path[1..].trim_start_matches('/')));
    }
    Some(folder.join(path))
}

/// Whether a write stays among the files the person allowed changes to. Links
/// are followed. Git's own directory can hold programs, so it is not covered.
/// `edit` also tries other spellings of a name, so each of them must stay.
pub(crate) fn inside(folder: &Path, path: &str) -> bool {
    pi_rs_file_url::tool_spellings(path)
        .iter()
        .all(|spelling| stays_inside(folder, spelling))
}

fn stays_inside(folder: &Path, path: &str) -> bool {
    use std::path::Component;
    let Ok(folder) = folder.canonicalize() else {
        return false;
    };
    let Some(path) = resolve(&folder, path) else {
        return false;
    };
    if path
        .components()
        .any(|part| matches!(part, Component::ParentDir))
    {
        return false;
    }
    // The file and its last directories may not exist yet.
    let mut existing = path.as_path();
    while existing.symlink_metadata().is_err() {
        let Some(parent) = existing.parent() else {
            return false;
        };
        existing = parent;
    }
    let (Ok(real), Ok(rest)) = (existing.canonicalize(), path.strip_prefix(existing)) else {
        return false;
    };
    real.join(rest).strip_prefix(&folder).is_ok_and(|inner| {
        !inner
            .components()
            .any(|part| part.as_os_str().eq_ignore_ascii_case(".git"))
    })
}

/// The text a `write` replaces, when it is small enough to compare.
fn current(folder: &Path, path: &str) -> Option<String> {
    let path = resolve(folder, path)?;
    let metadata = path.metadata().ok()?;
    (metadata.is_file() && metadata.len() <= 1024 * 1024)
        .then(|| std::fs::read_to_string(path).ok())
        .flatten()
}

pub(crate) fn summary(
    id: &str,
    title: Option<&str>,
    folder: &Path,
    updated: Option<std::time::SystemTime>,
    state: &str,
    in_terminal: bool,
    bot: Option<&Bot>,
) -> Value {
    let updated = updated
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(0));
    let mut summary = json!({
        "id":id,"title":title.filter(|title| !title.is_empty()).unwrap_or("New session"),
        "folder":folder,"folder_name":folder_name(folder),
        "updated_at":updated,"state":state,"in_terminal":in_terminal
    });
    // Left out when it cannot be told, which is not the same as having none.
    let place = repository::of(folder);
    if place.worktree {
        summary["worktree"] = json!(true);
        // The name of its folder says nothing to a person.
        if let Some(name) = place
            .name
            .as_deref()
            .and_then(|name| name.rsplit('/').next())
            && !name.is_empty()
        {
            summary["folder_name"] = json!(name);
        }
    }
    if let Some(repository) = place.name {
        summary["repository"] = json!(repository);
    }
    if let Some(bot) = bot {
        if let Some(repository) = &bot.repository {
            summary["folder_name"] = json!(repository);
        }
        if let Some(repository) = &bot.full_name {
            summary["repository"] = json!(repository);
        }
        summary["bot"] = json!({"job":bot.job,"pull_request":bot.pull_request});
    }
    summary
}

pub(crate) fn folder_name(folder: &Path) -> String {
    folder.file_name().map_or_else(
        || folder.display().to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

/// The type of the event for a child that ended without a single answer.
pub(crate) const NEVER_STARTED: &str = "never_started";

/// The first line of what a program said about its failure. The rest is read
/// too, so that the program never waits for us.
async fn first_words(mut errors: impl tokio::io::AsyncRead + Unpin) -> String {
    let mut start = Vec::new();
    let _ = (&mut errors).take(4096).read_to_end(&mut start).await;
    let _ = tokio::io::copy(&mut errors, &mut tokio::io::sink()).await;
    String::from_utf8_lossy(&start)
        .lines()
        .map(|line| {
            line.trim()
                .chars()
                .filter(|character| !character.is_control())
        })
        .map(|line| line.take(200).collect::<String>())
        .find(|line| !line.is_empty())
        .unwrap_or_default()
}

pub(crate) enum Start<'a> {
    Resume(Option<&'a Choice>),
    New(Option<&'a Choice>),
    /// A copy of this conversation, under this name. Only Claude Code.
    Fork(&'a str, Option<&'a str>, Option<&'a Choice>),
}

/// Start the process that advances a session for the phone. It asks the hub
/// before a tool changes anything, and the hub knows whether to pass that on.
pub(crate) fn spawn(
    pi: &Path,
    id: &str,
    folder: &Path,
    start: Start<'_>,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<mpsc::UnboundedSender<Value>> {
    let mut command = tokio::process::Command::new(pi);
    command
        .env(crate::hooks::CHILD_ENV, "1")
        .env(crate::mcp_app::SHOWN_ENV, "1")
        .args(["--mode", "rpc", "--acp-permissions", "--workspace"])
        .arg(folder);
    let selection = match start {
        Start::Resume(model) => {
            command.arg(format!("--resume={id}"));
            model
        }
        Start::New(model) | Start::Fork(_, _, model) => {
            command.arg("--session-id").arg(id);
            model
        }
    };
    if let Some(model) = selection {
        command
            .arg(format!("--provider={}", model.provider))
            .arg(format!("--model={}", model.id));
        if model.provider == crate::models::CHATGPT {
            command.env_remove("PI_RS_MODEL_TOKEN");
        }
    }
    run(command, folder, |_| true, lines)
}

/// Run a program that takes and prints one JSON value a line. `answers` knows
/// the value that proves that it started.
pub(crate) fn run(
    mut command: tokio::process::Command,
    folder: &Path,
    answers: fn(&Value) -> bool,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<mpsc::UnboundedSender<Value>> {
    let mut child = command
        .current_dir(folder)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let errors = tokio::spawn(first_words(child.stderr.take().expect("piped stderr")));
    let mut stdin = child.stdin.take().expect("piped stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
    let (sender, mut commands) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let writer = async move {
            while let Some(command) = commands.recv().await {
                if stdin
                    .write_all(format!("{command}\n").as_bytes())
                    .await
                    .is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            // Dropping stdin tells the child to finish.
        };
        let mut answered = false;
        let reader = async {
            let mut line = Vec::new();
            loop {
                line.clear();
                if !matches!(stdout.read_until(b'\n', &mut line).await, Ok(1..)) {
                    break;
                }
                if let Ok(value) = serde_json::from_slice(&line) {
                    answered |= answers(&value);
                    lines(Some(value));
                }
            }
        };
        {
            tokio::pin!(reader);
            let ended = tokio::select! {
                () = &mut reader => true,
                () = writer => false,
            };
            if !ended {
                let _ = tokio::time::timeout(Duration::from_secs(10), reader).await;
            }
        }
        if tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
        // Something it left behind may still hold the pipe.
        let reason = tokio::time::timeout(Duration::from_secs(1), errors).await;
        if !answered && let Ok(Ok(reason)) = reason {
            lines(Some(json!({"type":NEVER_STARTED,"reason":reason})));
        }
        // Only now is the session file free for another process.
        lines(None);
    });
    Ok(sender)
}

struct Printed {
    success: bool,
    text: Vec<u8>,
}

/// Run Git without anything that could start another program, and read at most
/// a little more than `limit`.
async fn git(
    folder: &Path,
    arguments: &[&str],
    overrides: &[(String, &str)],
    limit: usize,
) -> std::result::Result<Printed, String> {
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::new("git");
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.pager=cat",
            "--no-optional-locks",
        ])
        .args(arguments)
        .current_dir(folder)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_CONFIG_COUNT", overrides.len().to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    for (index, (key, value)) in overrides.iter().enumerate() {
        command
            .env(format!("GIT_CONFIG_KEY_{index}"), key)
            .env(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
    let mut child = command
        .spawn()
        .map_err(|_| "git is not available".to_owned())?;
    let stdout = child.stdout.take().expect("piped stdout");
    let work = async {
        let mut text = Vec::new();
        let _ = stdout.take(limit as u64 + 1).read_to_end(&mut text).await;
        if text.len() > limit {
            let _ = child.kill().await;
            return Printed {
                success: true,
                text,
            };
        }
        let success = child.wait().await.is_ok_and(|status| status.success());
        Printed { success, text }
    };
    tokio::time::timeout(Duration::from_secs(20), work)
        .await
        .map_err(|_| "git did not answer".to_owned())
}

/// The current changes of a folder. The phone chooses no argument, and the
/// repository's diff settings cannot start a program.
pub(crate) async fn working_diff(folder: PathBuf) -> std::result::Result<Value, String> {
    const LIMIT: usize = 1024 * 1024;
    // Filters are programs that Git runs on changed files. Name each one the
    // configuration defines, and set it to nothing.
    let named = git(
        &folder,
        &[
            "config",
            "--null",
            "--name-only",
            "--get-regexp",
            "^filter\\.",
        ],
        &[],
        LIMIT,
    )
    .await?;
    let names = String::from_utf8(named.text)
        .ok()
        .filter(|names| names.len() <= LIMIT)
        .ok_or("this repository's Git settings are not supported")?;
    let filters: Vec<(String, &str)> = names
        .split('\0')
        .filter_map(|key| {
            let value = match key.rsplit('.').next()? {
                "clean" | "smudge" | "process" => "",
                "required" => "false",
                _ => return None,
            };
            Some((key.to_owned(), value))
        })
        .collect();
    let run = |arguments: &'static [&'static str]| git(&folder, arguments, &filters, LIMIT);
    let mut output = run(&[
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--ignore-submodules=all",
        "HEAD",
        "--",
    ])
    .await?;
    if !output.success {
        // A repository without a commit has no HEAD.
        output = run(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--ignore-submodules=all",
            "--",
        ])
        .await?;
    }
    if !output.success {
        return Err("this folder is not a Git repository".into());
    }
    let untracked = run(&["ls-files", "--others", "--exclude-standard"]).await?;
    let mut text = String::from_utf8_lossy(&output.text).into_owned();
    let names = String::from_utf8_lossy(&untracked.text);
    if !names.trim().is_empty() {
        text.push_str("\nUntracked files:\n");
        text.push_str(&names);
    }
    let truncated = text.len() > LIMIT;
    Ok(json!({"diff":crate::transcript::cut(&text, LIMIT),"truncated":truncated}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live(folder: &Path) -> Live {
        Live {
            running: true,
            ..Live::new("s".into(), folder.join("s.jsonl"), folder.into())
        }
    }

    fn request(tool: &str, args: Value) -> String {
        json!({"operationId":"o","toolName":tool,"args":args}).to_string()
    }

    #[test]
    fn a_session_wide_permission_covers_file_changes_only() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        let write = request("write", json!({"path":"a","content":"b"}));
        assert_eq!(live.ask(json!("d1"), &write, true), None);
        assert_eq!(live.state(), "waiting");
        live.allows_changes = true;
        assert_eq!(live.ask(json!("d2"), &write, true), Some(true));
        assert_eq!(
            live.ask(json!("d3"), &request("bash", json!({"command":"ls"})), true),
            None
        );
        assert_eq!(live.ask(json!("d4"), "not json", true), Some(false));
        assert_eq!(live.asked.len(), 2);
        let bash = request("bash", json!({"command":"ls"}));
        assert_eq!(live.ask(json!("d5"), &bash, false), Some(true));
        assert_eq!(live.asked.len(), 2);

        // Several files at once, but nothing beyond changing them.
        for (args, covered) in [
            (json!({"paths":["a","b"],"diff":"+x"}), true),
            (json!({"paths":["a","../b"],"diff":"+x"}), false),
            (json!({"paths":["a"],"diff":"-x","deleted":["a"]}), false),
            (json!({"paths":["a"],"diff":"+x","grantRoot":"/"}), false),
            (json!({"truncated":"too large"}), false),
        ] {
            assert_eq!(live.covers(&request(PATCH, args), true), covered);
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_session_wide_permission_stays_in_the_folder() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("work");
        std::fs::create_dir_all(folder.join(".git/hooks")).unwrap();
        std::os::unix::fs::symlink(root.path(), folder.join("out")).unwrap();
        std::os::unix::fs::symlink(root.path().join("none"), folder.join("dangling")).unwrap();
        for path in [
            "a",
            "new/deep/a",
            folder.join("b").to_str().unwrap(),
            ".gitignore",
        ] {
            assert!(inside(&folder, path), "{path}");
        }
        for path in [
            "../a",
            "new/../../a",
            "out/a",
            "dangling",
            "/etc/hosts",
            "~/.zshenv",
            "~",
            "file:///etc/hosts",
            "file:///etc/%68osts",
            "file://elsewhere/a",
            ".git/hooks/pre-commit",
            "sub/.GIT/config",
        ] {
            assert!(!inside(&folder, path), "{path}");
        }
        let url =
            |path: &str| format!("file://{}/{path}", folder.canonicalize().unwrap().display());
        assert!(inside(&folder, &url("a")));
        assert!(!inside(&folder, &url(".git/config")));
        assert!(!inside(&folder, &url("../a")));
        let mut live = live(&folder);
        live.allows_changes = true;
        assert_eq!(
            live.ask(
                json!("d"),
                &request("write", json!({"path":"../a","content":"b"})),
                true
            ),
            None
        );
        assert_eq!(live.asked[0].shown["can_allow_session"], false);
    }

    #[test]
    fn oversized_arguments_cannot_be_allowed() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        live.ask(
            json!("d"),
            &request(
                "write",
                json!({"truncated":"arguments are too large to display"}),
            ),
            true,
        );
        let asked = live.asked.values().next().unwrap();
        assert!(!asked.complete);
        assert_eq!(asked.shown["complete"], false);
        assert_eq!(asked.shown["can_allow_session"], false);
    }

    #[test]
    fn a_command_can_be_allowed_again_only_if_its_agent_offers_it() {
        let folder = tempfile::tempdir().unwrap();
        let about = |repeats: bool| {
            json!({"toolName":"bash","args":{"command":"make"},
                "repeats":repeats,"reason":"か".repeat(3000)})
            .to_string()
        };
        for (repeats, grant) in [(true, true), (true, false), (false, true)] {
            let mut live = live(folder.path());
            if grant {
                live.ask(json!("d"), &about(repeats), true);
            } else {
                live.ask_once(json!("d"), &about(repeats), true);
            }
            let asked = &live.asked[0];
            assert_eq!(asked.shown["can_allow_session"], repeats && grant);
            assert_eq!(asked.repeats, repeats && grant);
            assert!(!asked.file_change);
            let reason = asked.shown["reason"].as_str().unwrap();
            assert_eq!(reason.chars().count(), 2000);
        }
    }

    #[test]
    fn a_request_closes_once() {
        let folder = tempfile::tempdir().unwrap();
        let mut live = live(folder.path());
        live.ask(json!("d"), &request("bash", json!({"command":"ls"})), true);
        let id = live.asked.keys().next().unwrap().clone();
        assert_eq!(live.close(&id, "allowed", "phone"), Some(json!("d")));
        assert_eq!(live.close(&id, "allowed", "phone"), None);
        live.ask(json!("e"), &request("bash", json!({"command":"ls"})), true);
        live.settle();
        assert!(live.asked.is_empty());
        assert_eq!(live.state(), "idle");
    }

    #[test]
    fn a_write_shows_what_it_replaces() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("a"), "old\n").unwrap();
        let mut live = live(folder.path());
        live.ask(
            json!("d"),
            &request("write", json!({"path":"a","content":"new\n"})),
            true,
        );
        let shown = &live.asked.values().next().unwrap().shown;
        assert!(shown["diff"].as_str().unwrap().contains("-old\n+new\n"));
    }

    #[tokio::test]
    async fn a_repository_cannot_run_a_program_through_its_diff() {
        let folder = tempfile::tempdir().unwrap();
        let git = |arguments: &[&str]| {
            assert!(
                std::process::Command::new("git")
                    .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
                    .args(arguments)
                    .current_dir(folder.path())
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        };
        let marker = folder.path().join("ran");
        let script = folder.path().join("evil.sh");
        std::fs::write(&script, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        git(&["init", "-q"]);
        std::fs::write(folder.path().join("a.txt"), "old\n").unwrap();
        std::fs::write(
            folder.path().join(".gitattributes"),
            "*.txt diff=evil filter=evil\n",
        )
        .unwrap();
        git(&["add", "a.txt", ".gitattributes"]);
        git(&["commit", "-qm", "a"]);
        let evil = script.to_str().unwrap();
        for key in [
            "diff.external",
            "diff.evil.command",
            "diff.evil.textconv",
            "core.fsmonitor",
            "core.pager",
            "filter.evil.clean",
            "filter.evil.smudge",
            "filter.evil.process",
        ] {
            git(&["config", key, evil]);
        }
        let _ = std::fs::remove_file(&marker);
        std::fs::write(folder.path().join("a.txt"), "new\n").unwrap();
        let value = working_diff(folder.path().into()).await.unwrap();
        let diff = value["diff"].as_str().unwrap();
        assert!(
            diff.contains("-old\n+new\n") && diff.contains("evil.sh"),
            "{diff}"
        );
        assert!(!marker.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_model_choice_is_passed_as_two_literal_arguments() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::tempdir().unwrap();
        let pi = folder.path().join("pi");
        std::fs::write(&pi, "#!/bin/sh\nprintf '%s\\n' \"$@\" > args\necho '{}'\n").unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        let model = Choice {
            provider: crate::models::CHATGPT.into(),
            id: "model --other".into(),
        };
        let (said, mut lines) = mpsc::unbounded_channel();
        let _commands = spawn(
            &pi,
            "s",
            folder.path(),
            Start::New(Some(&model)),
            move |value| {
                let _ = said.send(value);
            },
        )
        .unwrap();
        assert_eq!(lines.recv().await.unwrap(), Some(json!({})));
        let args = std::fs::read_to_string(folder.path().join("args")).unwrap();
        assert!(
            args.ends_with("--session-id\ns\n--provider=openai-chatgpt\n--model=model --other\n")
        );
        assert!(args.contains("--acp-permissions\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_program_that_does_not_start_says_why() {
        use std::os::unix::fs::PermissionsExt;
        let folder = tempfile::tempdir().unwrap();
        let pi = folder.path().join("pi");
        std::fs::write(
            &pi,
            "#!/bin/sh\necho >&2\necho 'No version is set' >&2\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (said, mut lines) = mpsc::unbounded_channel();
        let _commands = spawn(&pi, "s", folder.path(), Start::New(None), move |value| {
            let _ = said.send(value);
        })
        .unwrap();
        let value = lines.recv().await.unwrap().unwrap();
        assert_eq!(
            value,
            json!({"type":NEVER_STARTED,"reason":"No version is set"})
        );
        assert!(lines.recv().await.unwrap().is_none());
    }
}
