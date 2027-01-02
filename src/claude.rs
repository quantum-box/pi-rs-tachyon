//! Claude Code on this computer, operated from the phone beside pi-rs.
//!
//! The owner's own, unmodified `claude` runs with its documented streaming
//! JSON interface. It signs in by itself: nothing here reads, stores or passes
//! on a credential. What it says is turned into the events of a pi-rs worker,
//! so the hub treats both alike, with the same approvals and the same items.
//!
//! Claude Code keeps its conversations in
//! `<config>/projects/<folder>/<session id>.jsonl` and notes each running
//! process in `<config>/sessions/<pid>.json`. Both are only read, except when
//! the owner deletes a conversation.
use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pi_rs_core::{Event, Invocation, Outcome, Result, ToolCall};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc::{self, UnboundedSender};
use uuid::Uuid;

use crate::agent::{Agent, Peek};
use crate::hub::DIALOG_TITLE;
use crate::models::Choice;
use crate::session::{NEVER_STARTED, Start};
use crate::transcript::DENIED;

/// The provider that the phone is shown for Claude Code's models.
pub(crate) const PROVIDER: &str = "claude-code";
/// Claude Code's own name for the model its settings choose.
const DEFAULT_MODEL: &str = "default";
/// Tools that change nothing and reach nothing outside. Claude Code's own
/// rules still ask, for example before it reads outside the folder. A subagent
/// is no exception: each tool it uses is asked about by itself.
const READ_ONLY_TOOLS: &[&str] = &[
    "Read",
    "Grep",
    "Glob",
    "LS",
    "NotebookRead",
    "TodoWrite",
    "TaskCreate",
    "TaskGet",
    "TaskList",
    "TaskUpdate",
    "ToolSearch",
    "Agent",
    "Task",
];
/// These need a dialog that the phone does not have. Claude asks in its reply
/// instead.
const NO_DIALOG: &str = "AskUserQuestion,EnterPlanMode,ExitPlanMode";
/// The phone gets the arguments up to this size, or none of them.
const MAX_ARGUMENT_BYTES: usize = 256 * 1024;
/// Enough of a file's two ends to name the conversation in it.
const PEEK: u64 = 128 * 1024;
const MAX_LINE: u64 = 64 * 1024 * 1024;

/// Where Claude Code keeps its files.
pub(crate) fn root() -> PathBuf {
    std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".claude")))
        .unwrap_or_default()
}

pub(crate) fn program() -> Option<PathBuf> {
    crate::agent::program("claude")
}

fn command(program: &Path, folder: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(folder)
        // A key that pi-rs was given must not pay for Claude Code. A key that
        // the owner chose in Claude Code's own settings still does.
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("ANTHROPIC_AUTH_TOKEN")
        // This process may have been started from within Claude Code.
        .env_remove("CLAUDECODE")
        .env_remove("CLAUDE_CODE_ENTRYPOINT")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("CLAUDE_CODE_SSE_PORT")
        // An idle process ends soon, and would take such work with it.
        .env("CLAUDE_CODE_DISABLE_BACKGROUND_TASKS", "1")
        .args([
            "-p",
            "--input-format=stream-json",
            "--output-format=stream-json",
            "--verbose",
            "--permission-prompt-tool=stdio",
            // Whatever the settings say, the phone's mode decides.
            "--permission-mode=default",
        ]);
    command
}

/// Whether the owner answered Claude Code's trust question for this folder.
fn trusted(root: &Path, folder: &Path) -> bool {
    let inside = root.join(".claude.json");
    let file = if inside.is_file() {
        inside
    } else {
        root.with_file_name(".claude.json")
    };
    let Some(state) = std::fs::read(file)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
    else {
        return false;
    };
    folder.ancestors().any(|folder| {
        folder
            .to_str()
            .is_some_and(|folder| state["projects"][folder]["hasTrustDialogAccepted"] == true)
    })
}

/// Start the process that advances a conversation for the phone. It takes the
/// commands and reports the events of `pi --mode rpc`.
pub(crate) fn spawn(
    program: &Path,
    root: &Path,
    id: &str,
    folder: &Path,
    start: Start<'_>,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<UnboundedSender<Value>> {
    let mut command = command(program, folder);
    command.args([
        "--include-partial-messages",
        &format!("--disallowedTools={NO_DIALOG}"),
    ]);
    if !trusted(root, folder) {
        // Without the question, `-p` would run the folder's hooks and servers.
        command.args(["--setting-sources=user", "--strict-mcp-config"]);
    }
    let model = match start {
        Start::Resume(model) => {
            command.arg(format!("--resume={id}"));
            model
        }
        Start::New(model) => {
            command.arg(format!("--session-id={id}"));
            model
        }
        Start::Fork(from, name, model) => {
            command.args([
                &format!("--resume={from}"),
                "--fork-session",
                &format!("--session-id={id}"),
            ]);
            if let Some(name) = name {
                command.arg(format!("--name={name}"));
            }
            model
        }
    };
    if let Some(model) = model.filter(|model| model.id != DEFAULT_MODEL) {
        command.arg(format!("--model={}", model.id));
    }
    let worker = Arc::new(Mutex::new(Worker {
        model: model.map_or_else(|| DEFAULT_MODEL.to_owned(), |model| model.id.clone()),
        file: predicted(root, folder, id),
        ..Worker::default()
    }));
    let lines = Arc::new(lines);
    let (own, mut replies) = mpsc::unbounded_channel::<Value>();
    let (heard, tell) = (worker.clone(), lines.clone());
    let started = |value: &Value| value["type"] == "control_response";
    let input = crate::session::run(command, folder, started, move |value| match value {
        Some(value) if value["type"] == NEVER_STARTED => tell(Some(value)),
        Some(value) => {
            let mut out = Out::default();
            heard
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .heard(&value, &mut out);
            for reply in out.claude {
                let _ = own.send(reply);
            }
            for event in out.hub {
                tell(Some(event));
            }
        }
        None => tell(None),
    })?;
    let (sender, mut commands) = mpsc::unbounded_channel::<Value>();
    let _ = input.send(json!({
        "type":"control_request","request_id":"initialize",
        "request":{"subtype":"initialize","hooks":{
            "PreToolUse":[{"matcher":null,"hookCallbackIds":["ask"]}]
        }}
    }));
    tokio::spawn(async move {
        loop {
            let out = tokio::select! {
                Some(reply) = replies.recv() => Out { claude: vec![reply], hub: Vec::new() },
                command = commands.recv() => {
                    // Dropping `input` tells Claude Code to finish.
                    let Some(command) = command else { return };
                    let mut out = Out::default();
                    worker
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .asked(&command, &mut out);
                    out
                }
            };
            for message in out.claude {
                let _ = input.send(message);
            }
            for event in out.hub {
                lines(Some(event));
            }
        }
    });
    Ok(sender)
}

/// What to pass on: to Claude Code, and to the hub.
#[derive(Default)]
struct Out {
    claude: Vec<Value>,
    hub: Vec<Value>,
}

/// One running Claude Code, between its protocol and that of a pi-rs worker.
#[derive(Default)]
struct Worker {
    model: String,
    file: PathBuf,
    /// It answered the first request and can take messages.
    ready: bool,
    /// Requests for its state that came before that.
    waiting: Vec<Value>,
    running: bool,
    aborted: bool,
    /// The text that is being written.
    writing: Option<Uuid>,
    /// Arguments of the calls that wait for permission.
    calls: HashMap<String, Value>,
    /// A chosen model that Claude Code has not confirmed, by request.
    choosing: HashMap<String, String>,
    reader: Reader,
}

fn record(event: &Event) -> Value {
    // The hub gives the record its place in the conversation.
    json!({"type":"record","record":{"version":1,"id":0,"parent":null,"event":event}})
}

fn response(id: &Value, data: Value) -> Value {
    json!({"type":"response","id":id,"success":true,"data":data})
}

impl Worker {
    fn start(&mut self, out: &mut Out) {
        if !std::mem::replace(&mut self.running, true) {
            out.hub.push(json!({"type":"agent_start"}));
        }
    }

    fn state(&self, id: &Value) -> Value {
        response(
            id,
            json!({
                "sessionFile":self.file,
                "model":{"provider":PROVIDER,"id":self.model}
            }),
        )
    }

    /// A command of the hub.
    fn asked(&mut self, command: &Value, out: &mut Out) {
        let id = &command["id"];
        match command["type"].as_str() {
            Some("get_state") if self.ready => out.hub.push(self.state(id)),
            Some("get_state") => self.waiting.push(id.clone()),
            Some("prompt") => {
                let text = command["message"].as_str().unwrap_or_default();
                out.claude.push(json!({
                    "type":"user","session_id":"","parent_tool_use_id":null,
                    "message":{"role":"user","content":[{"type":"text","text":text}]}
                }));
                out.hub.push(response(id, json!({})));
                self.aborted = false;
                self.start(out);
                out.hub.push(record(&Event::User {
                    content: text.into(),
                    input_id: None,
                }));
            }
            Some("abort") => {
                self.aborted = self.running;
                out.claude.push(json!({
                    "type":"control_request","request_id":format!("abort:{}", Uuid::new_v4()),
                    "request":{"subtype":"interrupt"}
                }));
            }
            Some("set_model") => {
                let (Some(own), Some(model)) = (id.as_str(), command["modelId"].as_str()) else {
                    return;
                };
                self.choosing.insert(own.into(), model.into());
                let chosen = (model != DEFAULT_MODEL).then_some(model);
                let mut request = json!({"subtype":"set_model"});
                if let Some(model) = chosen {
                    request["model"] = json!(model);
                }
                out.claude
                    .push(json!({"type":"control_request","request_id":own,"request":request}));
            }
            Some("extension_ui_response") => {
                let Some(call) = id.as_str().and_then(|id| self.calls.remove(id)) else {
                    return;
                };
                let answer = if command["confirmed"] == true {
                    json!({"behavior":"allow","updatedInput":call})
                } else {
                    json!({"behavior":"deny","message":DENIED})
                };
                out.claude.push(reply(id, answer));
            }
            _ => {}
        }
    }

    /// A line of Claude Code.
    fn heard(&mut self, value: &Value, out: &mut Out) {
        // What a subagent does shows as its one tool call.
        let own = value["parent_tool_use_id"].is_null();
        match value["type"].as_str() {
            Some("control_response") => self.answered(&value["response"], out),
            Some("control_request") => self.request(value, out),
            Some("control_cancel_request") => {
                let id = &value["request_id"];
                if id
                    .as_str()
                    .is_some_and(|id| self.calls.remove(id).is_some())
                {
                    out.hub
                        .push(json!({"type":"extension_ui_cancelled","id":id}));
                }
            }
            Some("system") if value["subtype"] == "init" => self.start(out),
            Some("system") if value["subtype"] == "compact_boundary" => {
                out.hub.push(notice(COMPACTED));
            }
            Some("stream_event") if own => {
                let event = &value["event"];
                match event["type"].as_str() {
                    Some("content_block_start") if event["content_block"]["type"] == "text" => {
                        self.start(out);
                        let id = Uuid::new_v4();
                        self.writing = Some(id);
                        out.hub.push(json!({"type":"record","record":{
                            "version":1,"id":0,"parent":null,"event":{
                                "type":"model_requested","model":self.model,"messages":1,
                                "tools":1,"max_output_tokens":1,"request_id":id
                            }
                        }}));
                    }
                    Some("content_block_delta") if event["delta"]["type"] == "text_delta" => {
                        out.hub
                            .push(json!({"type":"text_delta","delta":event["delta"]["text"]}));
                    }
                    _ => {}
                }
            }
            // Its text says the same as the result that follows.
            Some("assistant") if value["message"]["model"] == SYNTHETIC => {}
            Some("assistant") if own => {
                self.start(out);
                for step in self.reader.message(value, &mut self.writing) {
                    // The chosen name stays, also when it stands for another.
                    if let Step::Event(event) = step
                        && !matches!(*event, Event::ModelSelected { .. })
                    {
                        out.hub.push(record(&event));
                    }
                }
            }
            Some("user") if own => {
                for step in self.reader.message(value, &mut None) {
                    // The phone's own words are already there.
                    if let Step::Event(event) = step
                        && matches!(*event, Event::ToolFinished { .. })
                    {
                        out.hub.push(record(&event));
                    }
                }
            }
            Some("result") => {
                let failed = value["is_error"] == true && !self.aborted;
                if failed {
                    out.hub
                        .push(json!({"type":"error","message":failure(value)}));
                }
                self.writing = None;
                self.running = false;
                out.hub.push(json!({
                    "type":"agent_settled","success":!failed,
                    "aborted":std::mem::take(&mut self.aborted)
                }));
            }
            _ => {}
        }
    }

    fn answered(&mut self, value: &Value, out: &mut Out) {
        let success = value["subtype"] == "success";
        let id = value["request_id"].as_str().unwrap_or_default();
        if id == "initialize" {
            self.ready = success;
            for id in std::mem::take(&mut self.waiting) {
                out.hub.push(if success {
                    self.state(&id)
                } else {
                    json!({"type":"response","id":id,"success":false,"error":value["error"]})
                });
            }
        } else if let Some(model) = self.choosing.remove(id) {
            out.hub.push(if success {
                self.model.clone_from(&model);
                response(&json!(id), json!({"provider":PROVIDER,"id":model}))
            } else {
                json!({"type":"response","id":id,"success":false,"error":value["error"]})
            });
        }
    }

    fn request(&mut self, value: &Value, out: &mut Out) {
        let id = &value["request_id"];
        let request = &value["request"];
        match request["subtype"].as_str() {
            // Runs before every tool. The owner's own rules may allow a tool
            // at the keyboard; on the phone, the phone's mode decides.
            Some("hook_callback") => {
                let asks = request["input"]["tool_name"]
                    .as_str()
                    .is_none_or(|tool| !READ_ONLY_TOOLS.contains(&tool));
                out.claude.push(reply(
                    id,
                    if asks {
                        json!({"hookSpecificOutput":{
                            "hookEventName":"PreToolUse","permissionDecision":"ask",
                            "permissionDecisionReason":"The phone decides about this tool."
                        }})
                    } else {
                        json!({})
                    },
                ));
            }
            Some("can_use_tool") => {
                let Some(own) = id.as_str() else { return };
                let input = request["input"].clone();
                let (name, mut args) =
                    translated(request["tool_name"].as_str().unwrap_or("tool"), &input);
                if args.to_string().len() > MAX_ARGUMENT_BYTES {
                    args = json!({"truncated":"arguments are too large to display"});
                }
                self.calls.insert(own.into(), input);
                out.hub.push(json!({
                    "type":"extension_ui_request","id":id,"method":"confirm",
                    "title":DIALOG_TITLE,
                    "message":json!({
                        "operationId":request["tool_use_id"],"toolName":name,"args":args
                    }).to_string()
                }));
            }
            _ => out
                .claude
                .push(json!({"type":"control_response","response":{
                    "subtype":"error","request_id":id,"error":"not supported"
                }})),
        }
    }
}

const SYNTHETIC: &str = "<synthetic>";
const COMPACTED: &str = "Earlier messages were summarized to save context.";

fn notice(text: &str) -> Value {
    json!({"type":"extension_ui_request","id":"notice","method":"notify","message":text})
}

fn reply(id: &Value, answer: Value) -> Value {
    json!({"type":"control_response","response":{
        "subtype":"success","request_id":id,"response":answer
    }})
}

/// Why a run failed, in Claude Code's words.
fn failure(result: &Value) -> String {
    let text = result["result"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .or_else(|| result["errors"].get(0)?.as_str())
        .unwrap_or("Claude Code could not finish this run.");
    explained(text)
}

/// Claude Code's words for a failure, or what helps when it is not signed in.
fn explained(text: &str) -> String {
    let signed_out = ["/login", "Not logged in", "Failed to authenticate"];
    if signed_out.iter().any(|sign| text.contains(sign)) {
        return Agent::Claude.login().into();
    }
    text.to_owned()
}

/// Claude Code's file and shell tools under the names and arguments of
/// pi-rs's, so the phone shows a change as one and the same rules apply. An
/// argument without a counterpart stays visible. Anything else stays as it is.
fn translated(name: &str, input: &Value) -> (String, Value) {
    let (own, names): (_, &[(&str, &str)]) = match name {
        "Bash" => ("bash", &[]),
        "Write" => ("write", &[("file_path", "path")]),
        "Edit" => (
            "edit",
            &[
                ("file_path", "path"),
                ("old_string", "oldText"),
                ("new_string", "newText"),
            ],
        ),
        "Read" => ("read", &[("file_path", "path")]),
        "Grep" => ("grep", &[]),
        "Glob" => ("find", &[]),
        _ => return (name.to_owned(), input.clone()),
    };
    let Some(fields) = input.as_object() else {
        return (name.to_owned(), input.clone());
    };
    let args = fields
        .iter()
        // A label of the command, and a flag that changes nothing.
        .filter(|(key, value)| {
            !(own == "bash" && *key == "description")
                && !(own == "edit" && *key == "replace_all" && **value == json!(false))
        })
        .map(|(key, value)| {
            let key = names
                .iter()
                .find(|(theirs, _)| theirs == key)
                .map_or(key.as_str(), |(_, own)| own);
            (key.to_owned(), value.clone())
        })
        .collect();
    (own.to_owned(), Value::Object(args))
}

/// What a message adds to the conversation.
#[derive(Debug)]
pub(crate) enum Step {
    Event(Box<Event>),
    Notice(&'static str, String),
    Title(String),
    /// The owner went back and took another way; read the file again.
    Rebuild,
}

impl From<Event> for Step {
    fn from(event: Event) -> Self {
        Self::Event(Box::new(event))
    }
}

/// Reads messages in the form that the stream and the stored file share.
#[derive(Default)]
struct Reader {
    /// Open tool calls by Claude's name for them.
    operations: HashMap<String, Uuid>,
    model: Option<String>,
}

fn block_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        blocks => blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// What Claude Code adds by itself, in a message of the person.
fn added(text: &str) -> bool {
    let text = text.trim_start();
    [
        "<system-reminder>",
        "<command-",
        "<local-command-",
        "<task-notification>",
        "<bash-",
        "[Request interrupted by user",
        "Caveat: The messages below were generated by the user while running local commands",
    ]
    .iter()
    .any(|start| text.starts_with(start))
}

/// The request itself, out of what a project of Claude wraps around it when the
/// work goes on here: `<wake …><project …><message trigger="true" …>request</message>…`,
/// with earlier messages in front, or a `<relay …>` whose note is the request.
fn request(text: String) -> String {
    let start = text.trim_start();
    let body = if start.starts_with("<wake ") {
        start.rmatch_indices("<message ").find_map(|(at, _)| {
            let (tag, rest) = start[at..].split_once('>')?;
            tag.contains(" trigger=\"true\"")
                .then_some(rest)?
                .split_once("</message>")
        })
    } else if start.starts_with("<relay ") {
        start
            .split_once("<note>")
            .and_then(|(_, rest)| rest.split_once("</note>"))
    } else {
        None
    };
    let Some(body) = body
        .map(|(body, _)| body.trim())
        .filter(|body| !body.is_empty())
    else {
        return text;
    };
    [
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&#34;", "\""),
        ("&apos;", "'"),
        ("&#39;", "'"),
        // Last, so that nothing is turned twice.
        ("&amp;", "&"),
    ]
    .iter()
    .fold(body.to_owned(), |body, (mark, sign)| {
        body.replace(mark, sign)
    })
}

impl Reader {
    /// `writing` names the text whose start was already streamed.
    fn message(&mut self, line: &Value, writing: &mut Option<Uuid>) -> Vec<Step> {
        let message = &line["message"];
        let content = &message["content"];
        let blocks = content.as_array().map_or(&[][..], Vec::as_slice);
        let mut steps = Vec::new();
        if line["type"] == "assistant" {
            if let Some(model) = message["model"].as_str()
                && self.model.as_deref() != Some(model)
            {
                self.model = Some(model.to_owned());
                steps.push(Step::from(Event::ModelSelected {
                    model: model.to_owned(),
                    thinking: None,
                    provider: Some(PROVIDER.into()),
                }));
            }
            for block in blocks {
                let (text, call) = match block["type"].as_str() {
                    Some("text") => (block["text"].as_str().unwrap_or_default(), None),
                    Some("tool_use") => ("", Some(self.planned(block))),
                    _ => continue,
                };
                steps.push(Step::from(Event::Assistant {
                    content: text.into(),
                    request_id: if call.is_none() { writing.take() } else { None },
                    invocations: call.into_iter().collect(),
                    usage: None,
                }));
            }
            return steps;
        }
        for block in blocks {
            if block["type"] == "tool_result"
                && let Some(operation_id) = block["tool_use_id"]
                    .as_str()
                    .and_then(|id| self.operations.remove(id))
            {
                let text = block_text(&block["content"]);
                steps.push(Step::from(Event::ToolFinished {
                    operation_id,
                    outcome: if block["is_error"] == true {
                        Outcome::Failed(text)
                    } else {
                        Outcome::Succeeded(text)
                    },
                    states: Default::default(),
                }));
            }
        }
        let said = match content {
            Value::String(text) if !added(text) => text.clone(),
            _ => blocks
                .iter()
                .filter_map(|block| block["text"].as_str())
                .filter(|text| !added(text))
                .collect::<Vec<_>>()
                .join("\n"),
        };
        if !said.trim().is_empty() {
            steps.push(Step::from(Event::User {
                content: request(said),
                input_id: None,
            }));
        }
        steps
    }

    fn planned(&mut self, block: &Value) -> Invocation {
        let id = block["id"].as_str().unwrap_or_default();
        let operation_id = *self
            .operations
            .entry(id.to_owned())
            .or_insert_with(Uuid::new_v4);
        let (name, args) = translated(block["name"].as_str().unwrap_or("tool"), &block["input"]);
        Invocation {
            operation_id,
            call: ToolCall {
                id: id.to_owned(),
                name,
                arguments: args.to_string(),
            },
        }
    }
}

/// A stored conversation, and how far it was read.
#[derive(Default)]
pub(crate) struct Stored {
    read: u64,
    reader: Reader,
    /// The messages of the person, by what they answered.
    prompts: HashMap<String, String>,
    pub folder: Option<PathBuf>,
    named: bool,
}

impl Stored {
    /// Read everything, without the ways that the owner went back from.
    pub fn open(path: &Path) -> Result<(Self, Vec<Step>)> {
        let mut stored = Self::default();
        let lines = stored.lines(path)?;
        let mut first: HashMap<&str, &str> = HashMap::new();
        let mut left: HashSet<&str> = HashSet::new();
        for line in &lines {
            if let Some((parent, id)) = prompt_after(line)
                && let Some(before) = first.insert(parent, id)
                && before != id
            {
                left.insert(before);
            }
        }
        if !left.is_empty() {
            for line in &lines {
                if let (Some(parent), Some(id)) =
                    (line["parentUuid"].as_str(), line["uuid"].as_str())
                    && left.contains(parent)
                {
                    left.insert(id);
                }
            }
        }
        let kept: Vec<&Value> = lines
            .iter()
            .filter(|line| line["uuid"].as_str().is_none_or(|id| !left.contains(id)))
            .collect();
        let steps = kept
            .into_iter()
            .flat_map(|line| stored.line(line))
            .collect();
        Ok((stored, steps))
    }

    /// What was added since the last look.
    pub fn follow(&mut self, path: &Path) -> Vec<Step> {
        let lines = self.lines(path).unwrap_or_default();
        lines.iter().flat_map(|line| self.line(line)).collect()
    }

    fn lines(&mut self, path: &Path) -> Result<Vec<Value>> {
        let mut file = std::fs::File::open(path)?;
        if file.metadata()?.len() <= self.read {
            return Ok(Vec::new());
        }
        file.seek(SeekFrom::Start(self.read))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        // The last line may still be written.
        let end = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        self.read += end as u64;
        Ok(parsed(&bytes[..end]))
    }

    fn line(&mut self, line: &Value) -> Vec<Step> {
        if self.folder.is_none() {
            self.folder = line["cwd"].as_str().map(PathBuf::from);
        }
        if let Some((title, chosen)) = title(line) {
            // A name the owner gave outlives the ones made up later.
            if chosen || !self.named {
                self.named |= chosen;
                return vec![Step::Title(title)];
            }
            return Vec::new();
        }
        if line["isSidechain"] == true {
            return Vec::new();
        }
        if let Some((parent, id)) = prompt_after(line)
            && self
                .prompts
                .insert(parent.to_owned(), id.to_owned())
                .is_some_and(|before| before != id)
        {
            return vec![Step::Rebuild];
        }
        match line["type"].as_str() {
            Some("system") if line["subtype"] == "compact_boundary" => {
                vec![Step::Notice("info", COMPACTED.into())]
            }
            Some("assistant") if line["message"]["model"] == SYNTHETIC => {
                let text = block_text(&line["message"]["content"]);
                if line["isApiErrorMessage"] == true {
                    vec![Step::Notice("error", explained(&text))]
                } else {
                    Vec::new()
                }
            }
            Some("assistant") => self.reader.message(line, &mut None),
            Some("user") if line["isMeta"] != true && line["isCompactSummary"] != true => {
                self.reader.message(line, &mut None)
            }
            // What was said while a turn ran.
            Some("attachment")
                if line["attachment"]["type"] == "queued_command"
                    && line["attachment"]["commandMode"] == "prompt" =>
            {
                let text = block_text(&line["attachment"]["prompt"]);
                if text.trim().is_empty() || added(&text) {
                    return Vec::new();
                }
                vec![Step::from(Event::User {
                    content: request(text),
                    input_id: None,
                })]
            }
            _ => Vec::new(),
        }
    }
}

fn parsed(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect()
}

/// A name of the conversation, and whether the owner chose it.
fn title(line: &Value) -> Option<(String, bool)> {
    let (text, chosen) = match line["type"].as_str()? {
        "custom-title" => (&line["customTitle"], true),
        "ai-title" => (&line["aiTitle"], false),
        "summary" => (&line["summary"], false),
        _ => return None,
    };
    let text = crate::transcript::first_line(text.as_str()?);
    (!text.is_empty()).then_some((text, chosen))
}

fn is_prompt(line: &Value) -> bool {
    line["type"] == "user"
        && line["isSidechain"] != true
        && line["isMeta"] != true
        && line["message"]["content"]
            .as_array()
            .is_none_or(|blocks| blocks.iter().all(|block| block["type"] != "tool_result"))
}

/// A prompt and what it follows: nothing when it begins the conversation. The
/// owner who goes back to the beginning leaves two of those.
fn prompt_after(line: &Value) -> Option<(&str, &str)> {
    let parent = match &line["parentUuid"] {
        Value::Null if line["logicalParentUuid"].is_null() && line["isCompactSummary"] != true => {
            ""
        }
        parent => parent.as_str()?,
    };
    is_prompt(line).then_some((parent, line["uuid"].as_str()?))
}

/// Read only the two ends: a long conversation is many megabytes.
pub(crate) fn peek(path: &Path) -> Option<Peek> {
    let id = id_of(path)?;
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    let mut lines = Vec::new();
    (&mut file).take(PEEK).read_to_end(&mut lines).ok()?;
    let mut lines = parsed(&lines);
    if length > PEEK {
        let mut end = Vec::new();
        file.seek(SeekFrom::Start(PEEK.max(length - PEEK))).ok()?;
        file.take(PEEK).read_to_end(&mut end).ok()?;
        lines.extend(parsed(&end));
    }
    let mut stored = Stored::default();
    let (mut title, mut said) = (None, None);
    for line in &lines {
        for step in stored.line(line) {
            match step {
                Step::Title(text) => title = Some(text),
                Step::Event(event) if said.is_none() => {
                    if let Event::User { content, .. } = *event {
                        said = Some(crate::transcript::first_line(&content));
                    }
                }
                _ => {}
            }
        }
    }
    Some(Peek {
        id,
        // A conversation without a message is not worth showing.
        title: said.map(|said| title.unwrap_or(said)),
        folder: stored.folder.filter(|folder| folder.is_absolute())?,
        automatic: lines
            .iter()
            .find_map(|line| line["entrypoint"].as_str())
            .is_some_and(|from| from.starts_with("sdk")),
        working: false,
    })
}

fn id_of(path: &Path) -> Option<String> {
    let id = path.file_stem()?.to_str()?;
    (path.extension()? == "jsonl" && Uuid::parse_str(id).is_ok()).then(|| id.to_owned())
}

/// Whether Claude Code wrote this file.
pub(crate) fn owns(root: &Path, path: &Path) -> bool {
    !root.as_os_str().is_empty() && path.starts_with(root.join("projects"))
}

/// The stored conversations. Those of subagents lie deeper.
pub(crate) fn files(root: &Path) -> Vec<PathBuf> {
    if root.as_os_str().is_empty() {
        return Vec::new();
    }
    std::fs::read_dir(root.join("projects"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|folder| std::fs::read_dir(folder.path()).ok())
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| id_of(path).is_some())
        .collect()
}

/// Where a new conversation will be. Only `locate` knows once it is there.
fn predicted(root: &Path, folder: &Path, id: &str) -> PathBuf {
    let folder = folder.canonicalize().unwrap_or_else(|_| folder.into());
    let name: String = folder
        .to_string_lossy()
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect();
    root.join("projects").join(name).join(format!("{id}.jsonl"))
}

pub(crate) fn locate(root: &Path, id: &str) -> Option<PathBuf> {
    files(root)
        .into_iter()
        .find(|path| id_of(path).as_deref() == Some(id))
}

/// Remove a conversation and what its tools and subagents left beside it.
pub(crate) fn delete(path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(path)?;
    if id_of(path).is_some() {
        let _ = std::fs::remove_dir_all(path.with_extension(""));
    }
    Ok(())
}

/// The conversations that a running Claude Code has open, and whether it is
/// at work. Two of them on one file would mix their turns.
pub(crate) fn open_sessions(root: &Path) -> HashMap<String, bool> {
    processes(root)
        .into_iter()
        .map(|(id, status)| (id, status == "busy"))
        .collect()
}

/// Whether it works on this conversation or asks something there. A copy made
/// now would begin in the middle of a turn.
pub(crate) fn in_turn(root: &Path, id: &str) -> bool {
    processes(root)
        .iter()
        .any(|(open, status)| open == id && matches!(status.as_str(), "busy" | "waiting"))
}

/// The conversation of each running Claude Code, and what it says it does.
fn processes(root: &Path) -> Vec<(String, String)> {
    if root.as_os_str().is_empty() {
        return Vec::new();
    }
    std::fs::read_dir(root.join("sessions"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "json"))
        .filter_map(|path| {
            let state: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
            let pid = i32::try_from(state["pid"].as_i64()?).ok()?;
            // SAFETY: signal 0 only asks whether the process exists.
            let alive = pid > 0 && unsafe { libc::kill(pid, 0) } == 0;
            alive.then(|| {
                Some((
                    state["sessionId"].as_str()?.to_owned(),
                    state["status"].as_str().unwrap_or_default().to_owned(),
                ))
            })?
        })
        .collect()
}

/// The models of the signed-in account. Nothing is sent to a model.
pub(crate) async fn models(program: &Path, home: &Path) -> Option<Vec<Value>> {
    tokio::time::timeout(Duration::from_secs(20), catalog(program, home))
        .await
        .ok()?
}

async fn catalog(program: &Path, home: &Path) -> Option<Vec<Value>> {
    let status = command_status(program, home).await?;
    if status["loggedIn"] != true {
        return None;
    }
    let mut child = command(program, home)
        .args([
            "--no-session-persistence",
            "--setting-sources=user",
            "--strict-mcp-config",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut input = child.stdin.take()?;
    input
        .write_all(
            b"{\"type\":\"control_request\",\"request_id\":\"models\",\"request\":{\"subtype\":\"initialize\"}}\n",
        )
        .await
        .ok()?;
    let mut lines = BufReader::new(child.stdout.take()?.take(MAX_LINE)).lines();
    while let Some(line) = lines.next_line().await.ok()? {
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if value["type"] == "control_response" && value["response"]["request_id"] == "models" {
            return Some(rows(&value["response"]["response"]["models"]));
        }
    }
    None
}

async fn command_status(program: &Path, home: &Path) -> Option<Value> {
    let output = Command::new(program)
        .args(["auth", "status", "--json"])
        .current_dir(home)
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("ANTHROPIC_AUTH_TOKEN")
        .env_remove("CLAUDECODE")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    serde_json::from_slice(&output.stdout).ok()
}

fn rows(models: &Value) -> Vec<Value> {
    models
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let id = model["value"].as_str()?;
            let shown = model["displayName"].as_str().unwrap_or(id);
            // "Opus 5.6 · For complex work" names the version.
            let version = model["description"]
                .as_str()
                .and_then(|text| text.split(" · ").next())
                .filter(|text| id != DEFAULT_MODEL && text.len() <= 40 && text.starts_with(shown));
            let choice = Choice::read(&json!({"provider":PROVIDER,"id":id}))?;
            Some(json!({
                "provider":choice.provider,"id":choice.id,"name":version.unwrap_or(shown)
            }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transcript::Transcript;

    const ID: &str = "7f8c6c1e-3f0e-4f8f-9d0e-0a5b8f1c2d3e";

    fn hear(worker: &mut Worker, value: Value) -> Out {
        let mut out = Out::default();
        worker.heard(&value, &mut out);
        out
    }

    fn ask(worker: &mut Worker, value: Value) -> Out {
        let mut out = Out::default();
        worker.asked(&value, &mut out);
        out
    }

    fn types(events: &[Value]) -> Vec<&str> {
        events
            .iter()
            .map(|event| {
                event["record"]["event"]["type"]
                    .as_str()
                    .or(event["type"].as_str())
                    .unwrap()
            })
            .collect()
    }

    fn stored(lines: &[Value]) -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("projects").join("-work");
        std::fs::create_dir_all(&folder).unwrap();
        let path = folder.join(format!("{ID}.jsonl"));
        std::fs::write(&path, text(lines)).unwrap();
        (root, path)
    }

    fn text(lines: &[Value]) -> String {
        lines.iter().map(|line| format!("{line}\n")).collect()
    }

    fn said(id: &str, parent: Option<&str>, text: &str) -> Value {
        json!({"type":"user","uuid":id,"parentUuid":parent,"cwd":"/work",
            "entrypoint":"cli","message":{"role":"user","content":text}})
    }

    fn replied(id: &str, parent: &str, block: Value) -> Value {
        json!({"type":"assistant","uuid":id,"parentUuid":parent,
            "message":{"role":"assistant","model":"claude-opus-5-6","content":[block]}})
    }

    fn texts(steps: Vec<Step>) -> Vec<String> {
        Transcript::from_steps(steps)
            .snapshot()
            .iter()
            .map(|item| {
                item["text"]
                    .as_str()
                    .or(item["title"].as_str())
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    #[test]
    fn nothing_is_sent_before_claude_code_is_ready() {
        let mut worker = Worker {
            model: "opus".into(),
            ..Worker::default()
        };
        assert!(
            ask(&mut worker, json!({"type":"get_state","id":"a"}))
                .hub
                .is_empty()
        );
        let out = hear(
            &mut worker,
            json!({"type":"control_response","response":{"subtype":"success","request_id":"initialize"}}),
        );
        assert_eq!(out.hub[0]["id"], "a");
        assert_eq!(
            out.hub[0]["data"]["model"],
            json!({"provider":PROVIDER,"id":"opus"})
        );
    }

    #[test]
    fn every_tool_that_could_change_something_asks() {
        let mut worker = Worker::default();
        for (tool, asks) in [
            ("Bash", true),
            ("Edit", true),
            ("WebFetch", true),
            ("mcp__mail__send", true),
            ("A tool of tomorrow", true),
            ("Read", false),
            ("Agent", false),
        ] {
            let out = hear(
                &mut worker,
                json!({"type":"control_request","request_id":"h","request":{
                    "subtype":"hook_callback","callback_id":"ask","input":{"tool_name":tool}}}),
            );
            let answer = &out.claude[0]["response"]["response"];
            assert_eq!(
                answer["hookSpecificOutput"]["permissionDecision"] == "ask",
                asks,
                "{tool}"
            );
        }
    }

    #[test]
    fn an_allowed_call_runs_exactly_as_it_was_asked() {
        let mut worker = Worker::default();
        let input =
            json!({"file_path":"/work/a.rs","old_string":"a","new_string":"b","replace_all":false});
        let request = json!({"type":"control_request","request_id":"p","request":{
            "subtype":"can_use_tool","tool_name":"Edit","tool_use_id":"t","input":input}});
        let out = hear(&mut worker, request.clone());
        assert_eq!(out.hub[0]["title"], DIALOG_TITLE);
        let shown: Value = serde_json::from_str(out.hub[0]["message"].as_str().unwrap()).unwrap();
        assert_eq!(shown["toolName"], "edit");
        assert_eq!(
            shown["args"],
            json!({"path":"/work/a.rs","oldText":"a","newText":"b"})
        );
        let yes = json!({"type":"extension_ui_response","id":"p","confirmed":true});
        let out = ask(&mut worker, yes.clone());
        assert_eq!(
            out.claude[0]["response"]["response"],
            json!({"behavior":"allow","updatedInput":input})
        );
        // One answer for one question.
        assert!(ask(&mut worker, yes.clone()).claude.is_empty());
        hear(&mut worker, request.clone());
        let out = ask(
            &mut worker,
            json!({"type":"extension_ui_response","id":"p","confirmed":false}),
        );
        assert_eq!(
            out.claude[0]["response"]["response"],
            json!({"behavior":"deny","message":DENIED})
        );
        hear(&mut worker, request);
        let out = hear(
            &mut worker,
            json!({"type":"control_cancel_request","request_id":"p"}),
        );
        assert_eq!(out.hub[0]["type"], "extension_ui_cancelled");
        assert!(ask(&mut worker, yes).claude.is_empty());
    }

    #[test]
    fn arguments_keep_what_they_would_do() {
        let (_, args) = translated(
            "Bash",
            &json!({"command":"ls","description":"List","dangerouslyDisableSandbox":true}),
        );
        assert_eq!(
            args,
            json!({"command":"ls","dangerouslyDisableSandbox":true})
        );
        let (_, args) = translated(
            "Edit",
            &json!({"file_path":"a","old_string":"a","new_string":"b","replace_all":true}),
        );
        assert_eq!(args["replace_all"], true);
        let odd = json!({"to":"x"});
        assert_eq!(translated("mcp__a__b", &odd), ("mcp__a__b".into(), odd));
    }

    #[test]
    fn a_turn_shows_like_one_of_pi() {
        let mut worker = Worker::default();
        let out = ask(
            &mut worker,
            json!({"type":"prompt","id":"q","message":"hi"}),
        );
        assert_eq!(out.claude[0]["message"]["content"][0]["text"], "hi");
        assert_eq!(types(&out.hub), ["response", "agent_start", "user"]);
        let event =
            |event: Value| json!({"type":"stream_event","parent_tool_use_id":null,"event":event});
        let out = hear(
            &mut worker,
            event(json!({"type":"content_block_start","content_block":{"type":"text"}})),
        );
        assert_eq!(types(&out.hub), ["model_requested"]);
        let request = out.hub[0]["record"]["event"]["request_id"].clone();
        let out = hear(
            &mut worker,
            event(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"yo"}})),
        );
        assert_eq!(out.hub, [json!({"type":"text_delta","delta":"yo"})]);
        let out = hear(
            &mut worker,
            replied("b", "a", json!({"type":"text","text":"yo"})),
        );
        assert_eq!(out.hub[0]["record"]["event"]["request_id"], request);
        let call = json!({"type":"tool_use","id":"t","name":"Bash","input":{"command":"ls"}});
        let out = hear(&mut worker, replied("c", "b", call.clone()));
        assert_eq!(
            out.hub[0]["record"]["event"]["invocations"][0]["call"]["name"],
            "bash"
        );
        // A subagent's work belongs to the one call that started it.
        let mut inner = replied("x", "b", call);
        inner["parent_tool_use_id"] = json!("t");
        assert!(hear(&mut worker, inner).hub.is_empty());
        let out = hear(
            &mut worker,
            json!({"type":"user","message":{"content":[
                {"type":"tool_result","tool_use_id":"t","content":[{"type":"text","text":"a.rs"}]}]}}),
        );
        assert_eq!(types(&out.hub), ["tool_finished"]);
        let out = hear(&mut worker, json!({"type":"result","is_error":false}));
        assert_eq!(out.hub[0]["success"], true);
    }

    #[test]
    fn a_stopped_run_is_no_failure_and_a_failed_one_says_why() {
        let mut worker = Worker::default();
        let prompt = json!({"type":"prompt","id":"q","message":"hi"});
        ask(&mut worker, prompt.clone());
        let out = ask(&mut worker, json!({"type":"abort","id":"x"}));
        assert_eq!(out.claude[0]["request"]["subtype"], "interrupt");
        let out = hear(&mut worker, json!({"type":"result","is_error":true}));
        assert_eq!(types(&out.hub), ["agent_settled"]);
        assert_eq!(out.hub[0]["aborted"], true);
        ask(&mut worker, prompt);
        let out = hear(
            &mut worker,
            json!({"type":"result","is_error":true,"result":
                "Failed to authenticate: OAuth session expired and could not be refreshed"}),
        );
        assert_eq!(out.hub[0]["message"], Agent::Claude.login());
        assert_eq!(out.hub[1]["success"], false);
    }

    #[test]
    fn a_model_counts_once_claude_code_took_it() {
        let mut worker = Worker::default();
        let out = ask(
            &mut worker,
            json!({"type":"set_model","id":"m","provider":PROVIDER,"modelId":"sonnet"}),
        );
        assert_eq!(out.claude[0]["request"]["model"], "sonnet");
        let answer = |kind: &str| json!({"type":"control_response","response":{"subtype":kind,"request_id":"m","error":"no"}});
        let out = hear(&mut worker, answer("success"));
        assert_eq!(out.hub[0]["data"]["id"], "sonnet");
        assert_eq!(worker.model, "sonnet");
        ask(
            &mut worker,
            json!({"type":"set_model","id":"m","modelId":"x"}),
        );
        assert_eq!(hear(&mut worker, answer("error")).hub[0]["success"], false);
        assert_eq!(worker.model, "sonnet");
    }

    #[test]
    fn a_stored_conversation_shows_what_was_said() {
        let call = |id: &str| json!({"type":"tool_use","id":id,"name":"Bash","input":{"command":format!("run {id}")}});
        let result = |id: &str, parent: &str, call: &str| {
            json!({"type":"user","uuid":id,"parentUuid":parent,"message":{"content":[
                {"type":"tool_result","tool_use_id":call,"content":"ok"}]}})
        };
        let mut meta = said("m", Some("a"), "hidden");
        meta["isMeta"] = json!(true);
        let mut side = said("s", Some("a"), "hidden");
        side["isSidechain"] = json!(true);
        let lines = [
            said("a", None, "Fix it"),
            meta,
            side,
            replied("b", "a", json!({"type":"thinking","thinking":"hidden"})),
            replied("c", "b", call("1")),
            replied("d", "c", call("2")),
            // Two results of one reply are both kept.
            result("e", "c", "1"),
            result("f", "d", "2"),
            replied("g", "f", json!({"type":"text","text":"Done"})),
            said("h", Some("g"), "<command-name>/clear</command-name>"),
            json!({"type":"attachment","uuid":"i","parentUuid":"g","attachment":{
                "type":"queued_command","commandMode":"prompt","prompt":"And this"}}),
            json!({"type":"ai-title","aiTitle":"Fixing"}),
            json!({"type":"custom-title","customTitle":"Mine"}),
            json!({"type":"ai-title","aiTitle":"Another"}),
        ];
        let (root, path) = stored(&lines);
        let (_, steps) = Stored::open(&path).unwrap();
        let transcript = Transcript::from_steps(steps);
        assert_eq!(transcript.title.as_deref(), Some("Mine"));
        assert_eq!(
            transcript.model,
            Some((PROVIDER.into(), "claude-opus-5-6".into()))
        );
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(
            texts(steps),
            ["Fix it", "run 1", "run 2", "Done", "And this"]
        );
        assert!(
            transcript
                .snapshot()
                .iter()
                .all(|item| item["status"].is_null() || item["status"] == "done")
        );
        let peek = peek(&path).unwrap();
        assert_eq!(peek.id, ID);
        assert_eq!(peek.title.as_deref(), Some("Mine"));
        assert_eq!(peek.folder, Path::new("/work"));
        assert!(!peek.automatic);
        assert!(owns(root.path(), &path) && !owns(Path::new(""), &path));
        assert_eq!(files(root.path()), std::slice::from_ref(&path));
        assert_eq!(locate(root.path(), ID), Some(path));
    }

    #[test]
    fn work_from_a_project_is_named_after_its_request() {
        let wake = "<wake reason=\"mention\" current-time=\"2027-01-01T00:00:00Z\">\n  \
            <project id=\"p\" type=\"project\">\n    <thread ts=\"t\">\n      \
            <message from=\"human\" id=\"1\">Before</message>\n      \
            <message trigger=\"true\" from=\"human\" id=\"2\">Show &#34;a &amp;lt; b&#34;\nplease</message>\n    \
            </thread>\n  </project>\n</wake>\n<system-note>Later</system-note>";
        let (_root, path) = stored(&[said("a", None, wake)]);
        assert_eq!(
            peek(&path).unwrap().title.as_deref(),
            Some("Show \"a &lt; b\"")
        );
        let (_, steps) = Stored::open(&path).unwrap();
        let transcript = Transcript::from_steps(steps);
        assert_eq!(transcript.title.as_deref(), Some("Show \"a &lt; b\""));
        assert_eq!(
            transcript.snapshot()[0]["text"],
            "Show \"a &lt; b\"\nplease"
        );
        let relay = "<relay from=\"x\" session=\"s\">\n<note>\n Look </note>\n</relay>";
        assert_eq!(request(relay.into()), "Look");
        // What a person wrote stays, and so does a form that is not known.
        for text in [
            "Why <message trigger=\"true\">this</message>?",
            "<wake reason=\"mention\"><message id=\"1\">No</message></wake>",
            "<wake reason=\"mention\"><message trigger=\"true\"></message></wake>",
        ] {
            assert_eq!(request(text.into()), text);
        }
    }

    #[test]
    fn a_way_the_owner_went_back_from_is_left_out() {
        let text = |text: &str| json!({"type":"text","text":text});
        let mut lines = vec![
            said("a", None, "Start"),
            replied("b", "a", text("Started")),
            said("c", Some("b"), "Wrong way"),
            replied("d", "c", text("Went wrong")),
        ];
        let (_root, path) = stored(&lines);
        let (mut follower, steps) = Stored::open(&path).unwrap();
        assert_eq!(steps.len(), 5);
        lines.push(said("e", Some("b"), "Right way"));
        std::fs::write(&path, self::text(&lines)).unwrap();
        assert!(matches!(follower.follow(&path)[..], [Step::Rebuild]));
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(texts(steps), ["Start", "Started", "Right way"]);

        // Also from the very beginning.
        lines.push(said("f", None, "Another start"));
        lines.push(replied("g", "f", text("Fine")));
        std::fs::write(&path, self::text(&lines)).unwrap();
        let steps = follower.follow(&path);
        assert!(steps.iter().any(|step| matches!(step, Step::Rebuild)));
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(texts(steps), ["Another start", "Fine"]);
    }

    #[test]
    fn only_whole_lines_are_read() {
        use std::io::Write;
        let (_root, path) = stored(&[said("a", None, "One")]);
        let (mut follower, _) = Stored::open(&path).unwrap();
        let next = text(&[replied("b", "a", json!({"type":"text","text":"Two"}))]);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        file.write_all(&next.as_bytes()[..20]).unwrap();
        assert!(follower.follow(&path).is_empty());
        file.write_all(&next.as_bytes()[20..]).unwrap();
        assert_eq!(texts(follower.follow(&path)), ["Two"]);
        assert!(follower.follow(&path).is_empty());
    }

    #[test]
    fn a_process_that_runs_has_its_conversation_open() {
        let root = tempfile::tempdir().unwrap();
        let sessions = root.path().join("sessions");
        std::fs::create_dir(&sessions).unwrap();
        let note = |name: &str, pid: u32, id: &str, status: &str| {
            std::fs::write(
                sessions.join(name),
                json!({"pid":pid,"sessionId":id,"status":status}).to_string(),
            )
            .unwrap();
        };
        note("1.json", std::process::id(), "here", "busy");
        // Larger than any process number.
        note("2.json", 0x7fff_fff0, "gone", "busy");
        std::fs::write(sessions.join("3.json"), "{").unwrap();
        assert_eq!(
            open_sessions(root.path()),
            HashMap::from([("here".to_owned(), true)])
        );
    }

    #[test]
    fn a_folder_is_trusted_with_the_ones_above_it() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join(".claude");
        std::fs::create_dir(&config).unwrap();
        assert!(!trusted(&config, Path::new("/work")));
        std::fs::write(
            root.path().join(".claude.json"),
            json!({"projects":{"/work":{"hasTrustDialogAccepted":true},"/other":{}}}).to_string(),
        )
        .unwrap();
        assert!(trusted(&config, Path::new("/work/deep")));
        assert!(!trusted(&config, Path::new("/other")));
        assert!(!trusted(&config, Path::new("/workshop")));
    }

    #[test]
    fn a_model_is_named_with_its_version() {
        let rows = rows(&json!([
            {"value":"default","displayName":"Default (recommended)","description":"Use it"},
            {"value":"opus","displayName":"Opus","description":"Opus 5.6 · For complex work"},
            {"value":"claude-x","displayName":"X","description":"Something else"}
        ]));
        let names: Vec<_> = rows
            .iter()
            .map(|row| row["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["Default (recommended)", "Opus 5.6", "X"]);
    }

    /// Uses the owner's Claude plan for two very short turns:
    /// `cargo test -- --ignored real_claude --nocapture --test-threads 1`
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a signed-in Claude Code"]
    async fn real_claude_asks_even_for_what_the_settings_allow() {
        let base = tempfile::tempdir().unwrap();
        let folder = base.path().canonicalize().unwrap().join("work");
        std::fs::create_dir_all(folder.join(".claude")).unwrap();
        std::fs::write(
            folder.join(".claude/settings.json"),
            json!({"permissions":{"allow":["Bash(touch:*)","Bash(touch *)"]}}).to_string(),
        )
        .unwrap();
        for trusts in [true, false] {
            // Only the answer to the trust question comes from here.
            let config = base.path().join("config");
            std::fs::create_dir_all(&config).unwrap();
            std::fs::write(
                config.join(".claude.json"),
                json!({"projects":{folder.to_str().unwrap():{"hasTrustDialogAccepted":trusts}}})
                    .to_string(),
            )
            .unwrap();
            let id = Uuid::new_v4().to_string();
            let model = Choice {
                provider: PROVIDER.into(),
                id: "haiku".into(),
            };
            let (said, mut heard) = mpsc::unbounded_channel();
            let worker = spawn(
                &program().unwrap(),
                &config,
                &id,
                &folder,
                Start::New(Some(&model)),
                move |value| {
                    let _ = said.send(value);
                },
            )
            .unwrap();
            let _ = worker.send(json!({"type":"get_state","id":"s"}));
            let _ = worker.send(json!({"type":"prompt","id":"p",
                "message":"Run exactly this with the Bash tool, then say done: touch made"}));
            let mut asked = 0;
            tokio::time::timeout(Duration::from_secs(90), async {
                while let Some(Some(event)) = heard.recv().await {
                    eprintln!("{event}");
                    if event["method"] == "confirm" {
                        asked += 1;
                        assert!(!folder.join("made").exists());
                        let _ = worker.send(
                            json!({"type":"extension_ui_response","id":event["id"],"confirmed":false}),
                        );
                    }
                    if event["type"] == "agent_settled" {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            assert!(asked > 0 && !folder.join("made").exists());
            drop(worker);
            tokio::time::timeout(Duration::from_secs(20), async {
                while let Some(Some(_)) = heard.recv().await {}
            })
            .await
            .unwrap();
            delete(&locate(&root(), &id).unwrap()).unwrap();
        }
    }
}
