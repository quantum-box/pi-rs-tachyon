//! Antigravity on this computer, operated from the phone beside pi-rs.
//!
//! The owner's own, unmodified `agy` runs with its documented server for
//! editors (`agy acp`, the Agent Client Protocol). It signs in by itself:
//! nothing here reads, stores or passes on a credential. What it says is turned
//! into the events of a pi-rs worker, so the hub treats both alike, with the
//! same approvals and the same items.
//!
//! By itself it changes files without a question, and does more where the owner
//! allowed it at the computer. So a hook, which is its documented way for
//! others to decide about tools, hands every call to this process first. The
//! hook lies in a folder of its own that only these conversations use; the
//! owner's settings stay as they are, and what they forbid stays forbidden.
//!
//! Antigravity keeps its conversations in `<root>/conversations/<id>.db`, which
//! it has open while it works on one, a readable copy in
//! `<root>/brain/<id>/.system_generated/logs/transcript_full.jsonl`, and the
//! list of all in `<root>/conversation_summaries.db`. All are only read;
//! Antigravity itself deletes a conversation.
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use pi_rs_core::{Error, Event, Outcome, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::agent::{Agent, Peek, finished, notice, planned, question, record, response, short};
use crate::claude::Step;
use crate::models::Choice;
use crate::rpc::{Process, refusal};
use crate::session::{NEVER_STARTED, Start, inside};
use crate::transcript::{DENIED, first_line};

/// The provider that the phone is shown for Antigravity's models.
pub(crate) const PROVIDER: &str = "antigravity";
/// A busy computer can need a long time to start it.
const STARTING: Duration = Duration::from_secs(120);
/// Tells the hook where this process listens. Without it, in a terminal, the
/// hook decides nothing.
const GATE: &str = "PI_REMOTE_GATE";
/// What cannot wait that long is denied by the hub before.
const HOOK_SECONDS: u32 = 24 * 60 * 60;
/// A key that pi-rs was given must not pay for Antigravity.
const KEYS: [&str; 3] = ["GEMINI_API_KEY", "GOOGLE_API_KEY", "ANTIGRAVITY_API_KEY"];
const UNGUARDED: &str =
    "Antigravity did not ask before it used a tool, so pi-remote stopped it. Update Antigravity.";

/// Where Antigravity keeps its files, and the folder of the hook.
#[derive(Clone, Default)]
pub(crate) struct Home {
    pub root: PathBuf,
    pub gate: PathBuf,
}

fn command(program: &Path) -> Command {
    let mut command = Command::new(program);
    for name in KEYS {
        command.env_remove(name);
    }
    command.env_remove(GATE);
    command
}

// --- The hook ---

/// What the hook tells this process.
enum Hooked {
    /// Antigravity waits for the answer with this number.
    Called(u64, Value, oneshot::Sender<Value>),
    /// It no longer waits.
    Left(u64),
}

/// Listens for the hooks of one process.
struct Gate {
    directory: tempfile::TempDir,
    calls: UnboundedReceiver<Hooked>,
    listening: tokio::task::JoinHandle<()>,
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.listening.abort();
    }
}

impl Gate {
    fn open() -> std::io::Result<Self> {
        // Only the owner can enter a temporary directory.
        let directory = tempfile::tempdir()?;
        let listener = tokio::net::UnixListener::bind(directory.path().join("s"))?;
        let (sender, calls) = mpsc::unbounded_channel();
        let listening = tokio::spawn(async move {
            let mut number = 0;
            while let Ok((stream, _)) = listener.accept().await {
                number += 1;
                tokio::spawn(answered(stream, number, sender.clone()));
            }
        });
        Ok(Self {
            directory,
            calls,
            listening,
        })
    }

    fn socket(&self) -> PathBuf {
        self.directory.path().join("s")
    }
}

async fn answered(stream: tokio::net::UnixStream, number: u64, calls: UnboundedSender<Hooked>) {
    let (input, mut output) = stream.into_split();
    let mut input = tokio::io::BufReader::new(input);
    let mut line = String::new();
    let Ok(1..) = input.read_line(&mut line).await else {
        return;
    };
    let Ok(value) = serde_json::from_str(&line) else {
        return;
    };
    let (sender, answer) = oneshot::channel();
    if calls.send(Hooked::Called(number, value, sender)).is_err() {
        return;
    }
    let mut rest = [0];
    tokio::select! {
        answer = answer => if let Ok(answer) = answer {
            let _ = output.write_all(format!("{answer}\n").as_bytes()).await;
        },
        // It says nothing more, so it was stopped.
        _ = input.read(&mut rest) => {
            let _ = calls.send(Hooked::Left(number));
        }
    }
}

/// `pi-remote antigravity-hook`, which Antigravity runs before it uses a tool.
/// Any failure leaves the answer to the command around it, which is no.
pub(crate) fn hook() -> Result<()> {
    let socket = std::env::var_os(GATE)
        .ok_or_else(|| Error::Config("only Antigravity runs this command".into()))?;
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let call: Value = serde_json::from_str(&input)
        .map_err(|_| Error::Config("Antigravity said something unknown".into()))?;
    let mut stream = std::os::unix::net::UnixStream::connect(socket)?;
    stream.write_all(format!("{call}\n").as_bytes())?;
    let mut answer = String::new();
    std::io::BufReader::new(stream).read_line(&mut answer)?;
    if serde_json::from_str::<Value>(&answer).is_err() {
        return Err(Error::Config("pi-remote did not answer".into()));
    }
    print!("{answer}");
    std::io::stdout().flush()?;
    Ok(())
}

/// This program, for the hook.
pub(crate) fn own() -> std::io::Result<PathBuf> {
    let own = std::env::current_exe()?;
    if cfg!(test) {
        // A test runs in a program of its own beside the real one.
        let built = own.ancestors().map(|folder| folder.join("pi-remote"));
        return Ok(built
            .into_iter()
            .find(|program| crate::agent::executable(program))
            .unwrap_or(own));
    }
    Ok(own)
}

/// Write the hook into its folder. A hook that fails counts as a yes for
/// Antigravity, so the shell itself says no then.
fn write_hook(folder: &Path, program: &Path) -> Result<()> {
    let program = program
        .to_str()
        .ok_or_else(|| Error::Config("the path of pi-remote is not readable".into()))?
        .replace('\'', r"'\''");
    let command = format!(
        "if [ -z \"${GATE}\" ]; then cat >/dev/null; echo '{{\"decision\":\"allow\"}}'; else \
         '{program}' antigravity-hook || \
         echo '{{\"decision\":\"deny\",\"reason\":\"pi-remote did not answer\"}}'; fi"
    );
    let handler = json!({"type":"command","command":command,"timeout":HOOK_SECONDS});
    let hooks = json!({"pi-remote":{
        "PreInvocation":[handler],
        "PreToolUse":[{"matcher":"*","hooks":[handler]}]
    }});
    let hooks = serde_json::to_vec_pretty(&hooks)?;
    let directory = folder.join(".agents");
    let file = directory.join("hooks.json");
    if std::fs::read(&file).is_ok_and(|held| held == hooks) {
        return Ok(());
    }
    crate::store::prepare(folder)?;
    std::fs::create_dir_all(&directory)?;
    let mut new = tempfile::NamedTempFile::new_in(&directory)?;
    new.write_all(&hooks)?;
    new.persist(file).map_err(|error| error.error)?;
    Ok(())
}

// --- A running conversation ---

/// A conversation that is ready for its first message.
struct Thread {
    id: String,
    file: PathBuf,
    model: String,
    folder: PathBuf,
}

/// A conversation and its process.
pub(crate) struct Begun {
    process: Process,
    gate: Gate,
    thread: Thread,
}

impl Begun {
    pub fn id(&self) -> &str {
        &self.thread.id
    }

    pub fn drive(
        self,
        lines: impl Fn(Option<Value>) + Send + Sync + 'static,
    ) -> UnboundedSender<Value> {
        let (sender, commands) = mpsc::unbounded_channel();
        tokio::spawn(drive(self, commands, lines));
        sender
    }
}

fn start(program: &Path, home: &Home, folder: &Path) -> Result<(Process, Gate)> {
    write_hook(&home.gate, &own()?)?;
    let gate = Gate::open()?;
    let mut command = command(program);
    command.arg("acp").env(GATE, gate.socket());
    Ok((Process::start("Antigravity", true, command, folder)?, gate))
}

async fn greet(process: &mut Process) -> std::result::Result<(), String> {
    let greeting = json!({
        "protocolVersion":1,"clientCapabilities":{},
        "clientInfo":{"name":"pi-remote","version":env!("CARGO_PKG_VERSION")}
    });
    let answer = process.call("initialize", greeting).await?;
    if answer["protocolVersion"] != 1 {
        return Err("This version of Antigravity is not supported".into());
    }
    Ok(())
}

/// Start or continue a conversation in which the phone decides.
async fn open(
    process: &mut Process,
    home: &Home,
    folder: &Path,
    resumed: Option<&str>,
    model: Option<&str>,
) -> std::result::Result<Thread, String> {
    greet(process).await?;
    let mut params = json!({
        "cwd":folder,"mcpServers":[],"additionalDirectories":[home.gate]
    });
    let method = match resumed {
        Some(id) => {
            params["sessionId"] = json!(id);
            "session/resume"
        }
        None => "session/new",
    };
    let opened = process.call(method, params).await?;
    let id = opened["sessionId"]
        .as_str()
        .or(resumed)
        .filter(|id| Uuid::parse_str(id).is_ok())
        .ok_or("Antigravity did not name the conversation")?
        .to_owned();
    // The owner may have left it in a mode that asks less.
    let mode = json!({"sessionId":id,"modeId":"default"});
    process.call("session/set_mode", mode).await?;
    let mut current = opened["models"]["currentModelId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    if let Some(model) = model
        && model != current
    {
        let choice = json!({"sessionId":id,"modelId":model});
        process.call("session/set_model", choice).await?;
        current = model.to_owned();
    }
    Ok(Thread {
        file: home.transcript(&id),
        id,
        model: current,
        folder: folder.into(),
    })
}

async fn ready(
    (mut process, gate): (Process, Gate),
    home: &Home,
    folder: &Path,
    resumed: Option<&str>,
    model: Option<&str>,
) -> std::result::Result<Begun, String> {
    let thread = open(&mut process, home, folder, resumed, model);
    let thread = tokio::time::timeout(STARTING, thread)
        .await
        .unwrap_or_else(|_| Err("Antigravity did not answer".into()));
    match thread {
        Ok(thread) => Ok(Begun {
            process,
            gate,
            thread,
        }),
        Err(reason) => {
            process.end().await;
            Err(explained(&reason))
        }
    }
}

/// Start a conversation. The list shows it once something was said in it.
pub(crate) async fn begin(
    program: &Path,
    home: &Home,
    folder: &Path,
    model: Option<&Choice>,
) -> std::result::Result<Begun, String> {
    let started = start(program, home, folder).map_err(|error| error.to_string())?;
    let model = model.map(|model| model.id.as_str());
    ready(started, home, folder, None, model).await
}

/// Start the process that advances a stored conversation for the phone.
pub(crate) fn resume(
    program: &Path,
    home: &Home,
    id: &str,
    folder: &Path,
    start: Start<'_>,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<UnboundedSender<Value>> {
    let (Start::Resume(model) | Start::New(model) | Start::Fork(_, _, model)) = start;
    let started = self::start(program, home, folder)?;
    let (sender, commands) = mpsc::unbounded_channel();
    let (id, home, folder) = (id.to_owned(), home.clone(), folder.to_owned());
    let model = model.map(|model| model.id.clone());
    tokio::spawn(async move {
        match ready(started, &home, &folder, Some(&id), model.as_deref()).await {
            Ok(begun) => drive(begun, commands, lines).await,
            Err(reason) => {
                lines(Some(json!({"type":NEVER_STARTED,"reason":reason})));
                lines(None);
            }
        }
    });
    Ok(sender)
}

async fn drive(
    begun: Begun,
    mut commands: UnboundedReceiver<Value>,
    lines: impl Fn(Option<Value>),
) {
    let Begun {
        mut process,
        mut gate,
        thread,
    } = begun;
    let mut worker = Worker::new(thread, process.requests);
    let mut waiting: HashMap<u64, oneshot::Sender<Value>> = HashMap::new();
    loop {
        let mut out = Out::default();
        tokio::select! {
            // What a hook said comes before what Antigravity says after it.
            biased;
            hooked = gate.calls.recv() => match hooked {
                Some(Hooked::Called(number, value, answer)) => {
                    waiting.insert(number, answer);
                    worker.hooked(number, &value, &mut out);
                }
                Some(Hooked::Left(number)) => {
                    waiting.remove(&number);
                    worker.left(number, &mut out);
                }
                None => break,
            },
            value = process.hear() => match value {
                Some(value) => worker.heard(&value, &mut out),
                None => break,
            },
            command = commands.recv() => match command {
                Some(command) => worker.asked(&command, &mut out),
                // The hub is done with it.
                None => {
                    process.end().await;
                    break;
                }
            },
        }
        for message in out.agent {
            process.tell(message);
        }
        for (number, answer) in out.answers {
            if let Some(waiting) = waiting.remove(&number) {
                let _ = waiting.send(answer);
            }
        }
        for event in out.hub {
            lines(Some(event));
        }
        if out.stop {
            waiting.clear();
            process.end().await;
            break;
        }
    }
    lines(None);
}

/// What to pass on: to Antigravity, to its hooks, and to the hub.
#[derive(Default)]
struct Out {
    agent: Vec<Value>,
    answers: Vec<(u64, Value)>,
    hub: Vec<Value>,
    /// It must not go on.
    stop: bool,
}

/// Who waits for a decision of the person, and for which call.
enum Waiting {
    Hook(u64, String),
    /// Antigravity's own question, with the names of a yes and a no.
    Agent(Value, Option<String>, Option<String>),
}

/// One running Antigravity, between its protocol and that of a pi-rs worker.
struct Worker {
    thread: Thread,
    requests: u64,
    /// Messages whose turn has not ended. A new one joins the turn that runs,
    /// and then the ones before it end at once.
    turns: HashSet<u64>,
    /// Changes of the model: the hub's name for the request, and the model.
    models: HashMap<u64, (Value, String)>,
    running: bool,
    aborted: bool,
    /// A hook reported, so none of the calls passes by this process.
    guarded: bool,
    /// The reply that is being written: Antigravity's and the phone's name.
    writing: Option<(String, Uuid, String)>,
    /// Open tool calls, by Antigravity's name for them.
    operations: HashMap<String, Uuid>,
    /// Calls that the person decided about.
    decided: HashMap<String, bool>,
    /// Questions that wait for the person.
    dialogs: HashMap<String, Waiting>,
}

/// What to do with a call before it runs.
#[derive(Debug, PartialEq)]
enum Verdict {
    /// As Antigravity does by itself. It asks where its own rules want that.
    Pass,
    Ask,
    Refuse(&'static str),
}

/// Calls that run nothing and change nothing of the owner's pass. Whatever is
/// not known asks.
fn verdict(call: &Value, artifacts: Option<&str>) -> Verdict {
    let action = call["args"]["Action"].as_str().unwrap_or_default();
    match call["name"].as_str().unwrap_or_default() {
        "read_file" | "search_web" | "update_steps" | "invoke_subagent" | "define_subagent"
        | "manage_subagents" | "send_message" | "swarm" => Verdict::Pass,
        "manage_task" if matches!(action, "list" | "status" | "kill") => Verdict::Pass,
        // Its plans and notes, beside the conversation.
        "write_file" | "edit_file"
            if artifacts
                .zip(call["args"]["Path"].as_str())
                .is_some_and(|(folder, path)| {
                    inside(Path::new(folder), path)
                        && !inside(&Path::new(folder).join(".system_generated"), path)
                }) =>
        {
            Verdict::Pass
        }
        "ask_question" => {
            Verdict::Refuse("The person cannot fill in forms here. Ask in your reply instead.")
        }
        _ => Verdict::Ask,
    }
}

impl Worker {
    fn new(thread: Thread, requests: u64) -> Self {
        Self {
            thread,
            requests,
            turns: HashSet::new(),
            models: HashMap::new(),
            running: false,
            aborted: false,
            guarded: false,
            writing: None,
            operations: HashMap::new(),
            decided: HashMap::new(),
            dialogs: HashMap::new(),
        }
    }

    fn send(&mut self, method: &str, mut params: Value, out: &mut Out) -> u64 {
        self.requests += 1;
        params["sessionId"] = json!(self.thread.id);
        out.agent
            .push(json!({"id":self.requests,"method":method,"params":params}));
        self.requests
    }

    /// A command of the hub.
    fn asked(&mut self, command: &Value, out: &mut Out) {
        let id = &command["id"];
        match command["type"].as_str() {
            Some("get_state") => out.hub.push(response(
                id,
                json!({
                    "sessionFile":self.thread.file,
                    "model":{"provider":PROVIDER,"id":self.thread.model}
                }),
            )),
            Some("prompt") => {
                let text = command["message"].as_str().unwrap_or_default();
                let params = json!({"prompt":[{"type":"text","text":text}]});
                let turn = self.send("session/prompt", params, out);
                self.turns.insert(turn);
                self.aborted = false;
                self.written(out);
                out.hub.push(response(id, json!({})));
                if !std::mem::replace(&mut self.running, true) {
                    out.hub.push(json!({"type":"agent_start"}));
                }
                out.hub.push(record(&Event::User {
                    content: text.into(),
                    input_id: None,
                }));
            }
            Some("abort") => {
                self.aborted = self.running;
                out.agent.push(json!({
                    "method":"session/cancel","params":{"sessionId":self.thread.id}
                }));
            }
            Some("set_model") => {
                let Some(model) = command["modelId"].as_str() else {
                    return;
                };
                let request = self.send("session/set_model", json!({"modelId":model}), out);
                self.models.insert(request, (id.clone(), model.to_owned()));
            }
            Some("extension_ui_response") => {
                if let Some(waiting) = id.as_str().and_then(|id| self.dialogs.remove(id)) {
                    self.decide(waiting, command["confirmed"] == true, out);
                }
            }
            _ => {}
        }
    }

    fn decide(&mut self, waiting: Waiting, yes: bool, out: &mut Out) {
        match waiting {
            Waiting::Hook(number, call) => {
                self.decided.insert(call, yes);
                out.answers.push((
                    number,
                    if yes {
                        // What the owner's own rules forbid stays forbidden.
                        json!({"decision":"auto_approve"})
                    } else {
                        json!({"decision":"deny","reason":DENIED})
                    },
                ));
            }
            Waiting::Agent(request, allow, deny) => {
                let option = if yes { allow } else { deny };
                let outcome = match option {
                    Some(option) => json!({"outcome":"selected","optionId":option}),
                    None => json!({"outcome":"cancelled"}),
                };
                out.agent
                    .push(json!({"id":request,"result":{"outcome":outcome}}));
            }
        }
    }

    /// A hook waits for an answer.
    fn hooked(&mut self, number: u64, value: &Value, out: &mut Out) {
        self.guarded = true;
        let call = &value["toolCall"];
        if value["hookEventName"] != "PreToolUse" {
            return out.answers.push((number, json!({})));
        }
        match verdict(call, value["artifactDirectoryPath"].as_str()) {
            Verdict::Pass => out.answers.push((number, json!({"decision":"allow"}))),
            Verdict::Refuse(reason) => out
                .answers
                .push((number, json!({"decision":"deny","reason":reason}))),
            Verdict::Ask => {
                let id = call["id"].as_str().unwrap_or_default().to_owned();
                let own = format!("antigravity:hook:{number}");
                let (name, args) = tool(call, &self.thread.folder);
                out.hub
                    .push(question(&own, &json!(id), &name, args, Default::default()));
                self.dialogs.insert(own, Waiting::Hook(number, id));
            }
        }
    }

    /// Nobody waits for this answer any more.
    fn left(&mut self, number: u64, out: &mut Out) {
        let own = format!("antigravity:hook:{number}");
        if self.dialogs.remove(&own).is_some() {
            out.hub
                .push(json!({"type":"extension_ui_cancelled","id":own}));
        }
    }

    /// A line of Antigravity.
    fn heard(&mut self, value: &Value, out: &mut Out) {
        let params = &value["params"];
        match value["method"].as_str() {
            None => self.answered(value, out),
            Some("session/request_permission") => self.permission(value, out),
            Some(_) if !value["id"].is_null() => out.agent.push(refusal(&value["id"])),
            // What a subagent does shows as its one tool call.
            Some("session/update") if params["sessionId"] == self.thread.id.as_str() => {
                self.update(&params["update"], out);
            }
            Some(_) => {}
        }
    }

    /// Antigravity's own rules want a question.
    fn permission(&mut self, value: &Value, out: &mut Out) {
        let params = &value["params"];
        let call = &params["toolCall"];
        let named = |kind: &str| {
            params["options"]
                .as_array()?
                .iter()
                .find(|option| option["kind"] == kind)?["optionId"]
                .as_str()
                .map(str::to_owned)
        };
        let request = value["id"].clone();
        let waiting = Waiting::Agent(request.clone(), named("allow_once"), named("reject_once"));
        // The person has just decided about this very call.
        let id = call["toolCallId"].as_str().unwrap_or_default();
        if let Some(yes) = self.decided.get(id).copied() {
            return self.decide(waiting, yes, out);
        }
        let own = format!("antigravity:{request}");
        let (name, args) = tool(call, &self.thread.folder);
        out.hub.push(question(
            &own,
            &call["toolCallId"],
            &name,
            args,
            Default::default(),
        ));
        self.dialogs.insert(own, waiting);
    }

    fn update(&mut self, update: &Value, out: &mut Out) {
        match update["sessionUpdate"].as_str() {
            Some("agent_message_chunk") => {
                let Some(text) = update["content"]["text"].as_str() else {
                    return;
                };
                let id = update["messageId"].as_str().unwrap_or_default();
                if self.writing.as_ref().is_none_or(|(held, ..)| held != id) {
                    self.written(out);
                    let request = Uuid::new_v4();
                    self.writing = Some((id.to_owned(), request, String::new()));
                    out.hub.push(json!({"type":"record","record":{
                        "version":1,"id":0,"parent":null,"event":{
                            "type":"model_requested","model":self.thread.model,"messages":1,
                            "tools":1,"max_output_tokens":1,"request_id":request
                        }
                    }}));
                }
                if let Some((.., whole)) = &mut self.writing {
                    whole.push_str(text);
                }
                out.hub.push(json!({"type":"text_delta","delta":text}));
            }
            // The model is done with this answer.
            Some("usage_update") => self.written(out),
            Some("tool_call" | "tool_call_update") => {
                self.written(out);
                if !self.guarded {
                    out.hub.push(json!({"type":"error","message":UNGUARDED}));
                    out.agent.push(json!({
                        "method":"session/cancel","params":{"sessionId":self.thread.id}
                    }));
                    out.stop = true;
                    return;
                }
                self.call(update, out);
            }
            _ => {}
        }
    }

    /// The reply is complete.
    fn written(&mut self, out: &mut Out) {
        if let Some((_, request, content)) = self.writing.take() {
            out.hub.push(record(&Event::Assistant {
                content,
                request_id: Some(request),
                invocations: Vec::new(),
                usage: None,
            }));
        }
    }

    fn call(&mut self, call: &Value, out: &mut Out) {
        let Some(id) = call["toolCallId"].as_str() else {
            return;
        };
        let operation = match self.operations.get(id) {
            Some(operation) => *operation,
            None => {
                let operation = Uuid::new_v4();
                self.operations.insert(id.into(), operation);
                let (name, args) = tool(call, &self.thread.folder);
                out.hub.push(record(&planned(operation, id, &name, &args)));
                operation
            }
        };
        let failed = match call["status"].as_str() {
            Some("completed") => false,
            Some("failed") => true,
            _ => return,
        };
        self.operations.remove(id);
        let denied = self.decided.remove(id) == Some(false);
        let text = call["rawOutput"]["output"]
            .as_str()
            .or_else(|| call["rawOutput"].as_str())
            .or_else(|| call["content"][0]["content"]["text"].as_str())
            .unwrap_or_default();
        let outcome = if denied {
            Outcome::Failed(DENIED.into())
        } else {
            outcome(failed, call["rawOutput"]["exit_code"].as_i64(), text)
        };
        out.hub.push(record(&finished(operation, outcome)));
    }

    fn answered(&mut self, value: &Value, out: &mut Out) {
        let Some(request) = value["id"].as_u64() else {
            return;
        };
        let error = value["error"]["message"].as_str();
        if let Some((id, model)) = self.models.remove(&request) {
            out.hub.push(match error {
                Some(error) => json!({
                    "type":"response","id":id,"success":false,"error":explained(error)
                }),
                None => {
                    self.thread.model = model;
                    response(&id, json!({"provider":PROVIDER,"id":self.thread.model}))
                }
            });
            return;
        }
        if !self.turns.remove(&request) {
            return;
        }
        if let Some(error) = error {
            out.hub
                .push(json!({"type":"error","message":explained(error)}));
        }
        // A later message goes on with the same turn.
        if !self.turns.is_empty() {
            return;
        }
        self.written(out);
        let reason = value["result"]["stopReason"].as_str().unwrap_or_default();
        if error.is_none() && !matches!(reason, "end_turn" | "cancelled") {
            let reason = reason.replace('_', " ");
            out.hub
                .push(notice(&format!("Antigravity stopped: {reason}")));
        }
        let aborted = std::mem::take(&mut self.aborted) || reason == "cancelled";
        if aborted {
            for (own, waiting) in std::mem::take(&mut self.dialogs) {
                self.decide(waiting, false, out);
                out.hub
                    .push(json!({"type":"extension_ui_cancelled","id":own}));
            }
        }
        self.running = false;
        out.hub.push(json!({
            "type":"agent_settled","success":error.is_none(),
            "aborted":aborted && error.is_none()
        }));
    }
}

/// Antigravity's words for a failure, and what helps.
fn explained(error: &str) -> String {
    if error.contains("Authentication required") {
        return Agent::Antigravity.login().into();
    }
    error.to_owned()
}

/// The name and arguments of pi-rs's tools for what Antigravity did or is about
/// to do, where nothing is lost by that.
fn tool(call: &Value, folder: &Path) -> (String, Value) {
    let name = call["name"]
        .as_str()
        .or_else(|| call["title"].as_str())
        .unwrap_or("tool");
    let args = [&call["args"], &call["rawInput"]]
        .into_iter()
        .find(|args| args.is_object())
        .cloned()
        .unwrap_or_else(|| json!({"truncated":"the arguments are unknown"}));
    translated(name, &args, folder).unwrap_or_else(|| (name.to_owned(), args))
}

fn translated(name: &str, args: &Value, folder: &Path) -> Option<(String, Value)> {
    let only = |known: &[&str]| {
        args.as_object()
            .is_some_and(|args| args.keys().all(|key| known.contains(&key.as_str())))
    };
    let text = |key: &str| args[key].as_str();
    let path = || text("Path").map(|path| short(path, folder));
    Some(match name {
        "run_command" => {
            let mut more = args.clone();
            let fields = more.as_object_mut()?;
            // How long it waits before it goes on beside the command, and how
            // it calls it.
            for plain in [
                "WaitMsBeforeAsync",
                "NotificationTimeoutSeconds",
                "toolSummary",
            ] {
                fields.shift_remove(plain);
            }
            let command = fields.shift_remove("CommandLine")?;
            command.as_str()?;
            let mut args = json!({"command":command});
            for (key, value) in fields {
                args[key.as_str()] = value.clone();
            }
            ("bash".into(), args)
        }
        "write_file" if only(&["Path", "Content", "Overwrite"]) => (
            "write".into(),
            json!({"path":path()?,"content":text("Content")?}),
        ),
        "edit_file" if only(&["Path", "Target", "Replacement"]) => (
            "edit".into(),
            json!({"path":path()?,"oldText":text("Target")?,"newText":text("Replacement")?}),
        ),
        "edit_file" if only(&["Path", "Edits"]) => {
            let edits: Option<Vec<Value>> = args["Edits"]
                .as_array()?
                .iter()
                .map(|edit| {
                    let (old, new) = (edit["Target"].as_str()?, edit["Replacement"].as_str()?);
                    (edit.as_object()?.len() == 2).then(|| json!({"oldText":old,"newText":new}))
                })
                .collect();
            ("edit".into(), json!({"path":path()?,"edits":edits?}))
        }
        "read_file" if only(&["Path"]) => ("read".into(), json!({"path":path()?})),
        "search_web" if only(&["query"]) => ("web_search".into(), args.clone()),
        "call_mcp_tool" if only(&["ServerName", "ToolName", "Arguments"]) => (
            format!("mcp__{}__{}", text("ServerName")?, text("ToolName")?),
            args["Arguments"].clone(),
        ),
        _ => return None,
    })
}

/// What a tool said, without what Antigravity adds for its model.
fn outcome(failed: bool, code: Option<i64>, text: &str) -> Outcome {
    let whole = text.replace("\r\n", "\n");
    let mut text = whole.as_str();
    let mut code = code;
    if let Some(rest) = text.strip_prefix("Command exited with code ")
        && let Some((number, rest)) = rest.split_once('.')
        && let Ok(number) = number.parse()
    {
        code = Some(number);
        let rest = rest.trim_start();
        text = rest.strip_prefix("Command output:\n").unwrap_or(rest);
        if text.trim() == "No output from the command." {
            text = "";
        }
    }
    let denied = ["denied by pre-tool hook", "user denied permission"];
    if failed && denied.iter().any(|words| text.contains(words)) {
        return Outcome::Failed(DENIED.into());
    }
    match code {
        Some(code) if code != 0 && text.trim().is_empty() => {
            Outcome::Failed(format!("exit code {code}"))
        }
        Some(code) if code != 0 => Outcome::Failed(text.into()),
        _ if failed => Outcome::Failed(text.into()),
        _ => Outcome::Succeeded(text.into()),
    }
}

// --- What Antigravity stored ---

/// What the list of conversations says about one.
#[derive(Default)]
struct Summary {
    title: String,
    preview: String,
    folder: Option<PathBuf>,
    /// Another conversation started it.
    inner: bool,
    running: bool,
}

impl Home {
    pub fn usual() -> Self {
        Self {
            root: std::env::var_os("HOME")
                .map(|home| PathBuf::from(home).join(".gemini/antigravity-cli"))
                .unwrap_or_default(),
            gate: crate::store::directory().join("antigravity-gate"),
        }
    }

    fn transcript(&self, id: &str) -> PathBuf {
        self.root
            .join("brain")
            .join(id)
            .join(".system_generated/logs/transcript_full.jsonl")
    }

    fn database(&self, id: &str) -> PathBuf {
        self.root.join("conversations").join(format!("{id}.db"))
    }

    pub fn owns(&self, path: &Path) -> bool {
        !self.root.as_os_str().is_empty() && path.starts_with(self.root.join("brain"))
    }

    /// The readable copy outlives a deleted conversation.
    pub fn locate(&self, id: &str) -> Option<PathBuf> {
        if self.root.as_os_str().is_empty() || Uuid::parse_str(id).is_err() {
            return None;
        }
        Some(self.transcript(id)).filter(|path| path.is_file() && self.database(id).is_file())
    }

    pub fn files(&self) -> Vec<PathBuf> {
        if self.root.as_os_str().is_empty() {
            return Vec::new();
        }
        std::fs::read_dir(self.root.join("brain"))
            .into_iter()
            .flatten()
            .filter_map(|entry| self.locate(entry.ok()?.file_name().to_str()?))
            .collect()
    }

    /// Whether a running Antigravity has this conversation open: then it holds
    /// SQLite's lock that says that a database is in use. Two at once would not
    /// see each other's messages.
    pub fn is_open(&self, id: &str) -> bool {
        use std::os::fd::AsRawFd;
        if self.root.as_os_str().is_empty() || Uuid::parse_str(id).is_err() {
            return false;
        }
        let shared = self.database(id).with_extension("db-shm");
        let Ok(file) = std::fs::File::open(shared) else {
            return false;
        };
        // SAFETY: all fields are plain numbers.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        lock.l_start = 128;
        lock.l_len = 1;
        // SAFETY: the file is open and `lock` lives until the call returns.
        let asked = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut lock) };
        asked == 0 && lock.l_type != libc::F_UNLCK as libc::c_short
    }

    /// The conversations at work.
    pub fn running(&self) -> HashSet<String> {
        summaries(&self.root, None)
            .into_iter()
            .filter(|(_, summary)| summary.running)
            .map(|(id, _)| id)
            .collect()
    }

    /// The names that the owner or Antigravity gave to conversations.
    pub fn names(&self) -> HashMap<String, String> {
        summaries(&self.root, None)
            .into_iter()
            .filter(|(_, summary)| !summary.title.trim().is_empty())
            .map(|(id, summary)| (id, first_line(&summary.title)))
            .collect()
    }

    pub fn peek(&self, path: &Path) -> Option<Peek> {
        let id = id_of(path)?;
        let summary = summaries(&self.root, Some(&id)).remove(&id)?;
        if summary.inner {
            return None;
        }
        let title = [&summary.title, &summary.preview]
            .into_iter()
            .find(|title| !title.trim().is_empty());
        Some(Peek {
            id,
            title: title.map(|title| first_line(title)),
            folder: summary.folder.filter(|folder| folder.is_absolute())?,
            automatic: false,
            working: summary.running,
        })
    }

    /// Let Antigravity remove a conversation.
    pub fn delete(&self, program: &Path, id: &str) -> std::io::Result<()> {
        let mut command = std::process::Command::new(program);
        command
            .args(["conversations", "clean", "--yes", id])
            .stdin(Stdio::null());
        for name in KEYS {
            command.env_remove(name);
        }
        let output = command.output()?;
        if output.status.success() && !self.database(id).exists() {
            return Ok(());
        }
        let said = String::from_utf8_lossy(&output.stderr);
        let reason = said.lines().rev().find(|line| !line.trim().is_empty());
        Err(std::io::Error::other(
            reason.unwrap_or("Antigravity did not delete it").to_owned(),
        ))
    }
}

pub(crate) fn id_of(path: &Path) -> Option<String> {
    let id = path.ancestors().nth(3)?.file_name()?.to_str()?;
    Uuid::parse_str(id).ok()?;
    Some(id.to_owned())
}

/// What the list says; empty when it cannot be read.
fn summaries(root: &Path, id: Option<&str>) -> HashMap<String, Summary> {
    let read = || -> rusqlite::Result<HashMap<String, Summary>> {
        let list = rusqlite::Connection::open_with_flags(
            root.join("conversation_summaries.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        list.busy_timeout(Duration::from_millis(500))?;
        let mut rows = list.prepare(
            "SELECT conversation_id, title, preview, workspace_uris, parent_conversation_id, \
             status FROM conversation_summaries WHERE ?1 IS NULL OR conversation_id = ?1",
        )?;
        rows.query_map([id], |row| {
            let folders: String = row.get(3)?;
            let parent: String = row.get(4)?;
            let status: String = row.get(5)?;
            Ok((
                row.get(0)?,
                Summary {
                    title: row.get(1)?,
                    preview: row.get(2)?,
                    folder: first_folder(&folders),
                    inner: !parent.is_empty(),
                    running: status.ends_with("_RUNNING"),
                },
            ))
        })?
        .collect()
    };
    if root.as_os_str().is_empty() {
        return HashMap::new();
    }
    read().unwrap_or_default()
}

fn first_folder(folders: &str) -> Option<PathBuf> {
    let folders: Vec<String> = serde_json::from_str(folders).ok()?;
    pi_rs_file_url::to_file_path(folders.first()?).ok()
}

/// A stored conversation, and how far it was read.
#[derive(Default)]
pub(crate) struct Stored {
    read: u64,
    pub folder: Option<PathBuf>,
    /// The number of the last line.
    last: Option<u64>,
    model: Option<String>,
    /// Calls whose result is still to come.
    calls: VecDeque<Uuid>,
}

impl Stored {
    pub fn open(path: &Path) -> Result<(Self, Vec<Step>)> {
        let id = id_of(path).ok_or_else(|| Error::Session("this is no conversation".into()))?;
        let summary = path
            .ancestors()
            .nth(5)
            .and_then(|root| summaries(root, Some(&id)).remove(&id))
            .unwrap_or_default();
        let mut stored = Self {
            folder: summary.folder,
            ..Self::default()
        };
        // Where the owner went back, the numbers start again from there.
        let mut kept: Vec<Value> = Vec::new();
        for line in stored.lines(path)? {
            let number = line["step_index"].as_u64();
            while kept
                .last()
                .is_some_and(|last| last["step_index"].as_u64() >= number)
            {
                kept.pop();
            }
            kept.push(line);
        }
        let mut steps: Vec<Step> = kept.iter().flat_map(|line| stored.line(line)).collect();
        if !summary.title.trim().is_empty() {
            steps.push(Step::Title(first_line(&summary.title)));
        }
        Ok((stored, steps))
    }

    /// What was added since the last look.
    pub fn follow(&mut self, path: &Path) -> Vec<Step> {
        if path.metadata().is_ok_and(|found| found.len() < self.read) {
            return vec![Step::Rebuild];
        }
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
        Ok(bytes[..end]
            .split(|byte| *byte == b'\n')
            .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
            .filter(|line| line["step_index"].is_u64())
            .collect())
    }

    fn line(&mut self, line: &Value) -> Vec<Step> {
        let number = line["step_index"].as_u64();
        if self.last >= number {
            return vec![Step::Rebuild];
        }
        self.last = number;
        let content = line["content"].as_str().unwrap_or_default();
        let kind = line["type"].as_str().unwrap_or_default();
        match (line["source"].as_str().unwrap_or_default(), kind) {
            ("USER_EXPLICIT", "USER_INPUT") => {
                self.calls.clear();
                let text = said(content);
                if text.is_empty() {
                    return Vec::new();
                }
                vec![Step::from(Event::User {
                    content: text.into(),
                    input_id: None,
                })]
            }
            ("MODEL", "PLANNER_RESPONSE") => self.reply(line, content),
            ("MODEL", _) => {
                let Some(operation) = self.calls.pop_front() else {
                    return Vec::new();
                };
                let failed = matches!(line["status"].as_str(), Some("ERROR" | "CANCELED"));
                let text = line["error"].as_str().unwrap_or_else(|| printed(content));
                let outcome = outcome(failed, line["exit_code"].as_i64(), text);
                vec![Step::from(finished(operation, outcome))]
            }
            _ => Vec::new(),
        }
    }

    fn reply(&mut self, line: &Value, content: &str) -> Vec<Step> {
        let mut steps = Vec::new();
        if let Some(model) = line["model"].as_str()
            && self.model.as_deref() != Some(model)
        {
            self.model = Some(model.to_owned());
            steps.push(Step::from(Event::ModelSelected {
                model: model.to_owned(),
                thinking: None,
                provider: Some(PROVIDER.into()),
            }));
        }
        if !content.trim().is_empty() {
            steps.push(Step::from(Event::Assistant {
                content: content.into(),
                request_id: None,
                invocations: Vec::new(),
                usage: None,
            }));
        }
        for (place, call) in line["tool_calls"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let folder = self.folder.clone().unwrap_or_default();
            let (name, args) = tool(call, &folder);
            let operation = Uuid::new_v4();
            let id = format!("{}:{place}", line["step_index"]);
            steps.push(Step::from(planned(operation, &id, &name, &args)));
            self.calls.push_back(operation);
        }
        steps
    }
}

/// The person's own words, without what Antigravity adds for its model.
fn said(content: &str) -> &str {
    content
        .split_once("<USER_REQUEST>")
        .and_then(|(_, rest)| rest.split_once("</USER_REQUEST>"))
        .map_or(content, |(own, _)| own)
        .trim()
}

/// A result without its times.
fn printed(content: &str) -> &str {
    let mut rest = content;
    for start in ["Created At: ", "Completed At: "] {
        if rest.starts_with(start) {
            rest = rest.split_once('\n').map_or("", |(_, rest)| rest);
        }
    }
    rest
}

/// The models of the signed-in account. Nothing is sent to a model.
pub(crate) async fn models(program: &Path, home: &Path) -> Option<Vec<Value>> {
    let mut command = command(program);
    command
        .arg("models")
        .current_dir(home)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(20), command.output()).await;
    let output = output.ok()?.ok()?;
    output
        .status
        .success()
        .then(|| rows(&String::from_utf8_lossy(&output.stdout)))
}

/// One model in each line: its name for commands, a tab or several spaces, and
/// its name for people.
fn rows(listed: &str) -> Vec<Value> {
    listed
        .lines()
        .filter_map(|line| {
            let (id, name) = line.trim().split_once(char::is_whitespace)?;
            // A single space only separates words.
            if !line.contains('\t') && !name.starts_with(' ') {
                return None;
            }
            let choice = Choice::read(&json!({"provider":PROVIDER,"id":id}))?;
            Some(json!({
                "provider":choice.provider,"id":choice.id,"name":name.trim()
            }))
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::hub::DIALOG_TITLE;
    use crate::transcript::Transcript;

    const ID: &str = "022b3f1f-1073-4cf2-b88f-179900dba4c4";

    fn worker() -> Worker {
        Worker::new(
            Thread {
                id: ID.into(),
                file: "/home/transcript_full.jsonl".into(),
                model: "gemini".into(),
                folder: "/work".into(),
            },
            3,
        )
    }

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

    fn update(worker: &mut Worker, update: Value) -> Out {
        hear(
            worker,
            json!({"method":"session/update","params":{"sessionId":ID,"update":update}}),
        )
    }

    fn hooked(worker: &mut Worker, number: u64, call: Value) -> Out {
        let mut out = Out::default();
        let value = json!({"hookEventName":"PreToolUse","toolCall":call});
        worker.hooked(number, &value, &mut out);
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

    fn shown(out: &Out) -> Value {
        assert_eq!(out.hub[0]["title"], DIALOG_TITLE);
        serde_json::from_str(out.hub[0]["message"].as_str().unwrap()).unwrap()
    }

    /// A worker in a turn that the phone started, with the hook in place.
    fn running() -> Worker {
        let mut worker = worker();
        let out = ask(
            &mut worker,
            json!({"type":"prompt","id":"p","message":"Hi"}),
        );
        assert_eq!(out.agent[0]["method"], "session/prompt");
        assert_eq!(out.agent[0]["params"]["sessionId"], ID);
        assert_eq!(types(&out.hub), ["response", "agent_start", "user"]);
        let mut out = Out::default();
        worker.hooked(1, &json!({"hookEventName":"PreInvocation"}), &mut out);
        assert_eq!(out.answers, [(1, json!({}))]);
        worker
    }

    fn command(id: &str) -> Value {
        json!({"id":id,"name":"run_command","args":{
            "CommandLine":"ls","WaitMsBeforeAsync":500,"toolSummary":"List"
        }})
    }

    #[test]
    fn a_command_waits_for_the_person() {
        let mut worker = running();
        let started = json!({"sessionUpdate":"tool_call","toolCallId":"c","name":"run_command",
            "args":{"CommandLine":"ls"},"status":"in_progress"});
        assert_eq!(types(&update(&mut worker, started).hub), ["assistant"]);
        let out = hooked(&mut worker, 2, command("c"));
        assert!(out.answers.is_empty());
        let asked = shown(&out);
        assert_eq!(asked["toolName"], "bash");
        assert_eq!(asked["args"], json!({"command":"ls"}));
        let dialog = out.hub[0]["id"].clone();
        let yes = json!({"type":"extension_ui_response","id":dialog,"confirmed":true});
        let out = ask(&mut worker, yes.clone());
        // The owner's own rules still forbid what they forbid.
        assert_eq!(out.answers, [(2, json!({"decision":"auto_approve"}))]);
        // Its own question about the same call is answered already.
        let question = |call: &str, id: &str| {
            json!({"id":id,"method":"session/request_permission","params":{
                "sessionId":ID,
                "toolCall":{"toolCallId":call,"name":"run_command","args":{"CommandLine":"ls"}},
                "options":[{"optionId":"a","kind":"allow_once"},{"optionId":"d","kind":"reject_once"}]
            }})
        };
        let out = hear(&mut worker, question("c", "1"));
        assert!(out.hub.is_empty());
        assert_eq!(out.agent[0]["result"]["outcome"]["optionId"], "a");
        // One about another call is not.
        let out = hear(&mut worker, question("e", "2"));
        assert!(out.agent.is_empty() && shown(&out)["args"]["command"] == "ls");
        let no = json!({"type":"extension_ui_response","id":out.hub[0]["id"],"confirmed":false});
        let out = ask(&mut worker, no);
        assert_eq!(out.agent[0]["result"]["outcome"]["optionId"], "d");
        // An answer counts once.
        assert!(ask(&mut worker, yes).answers.is_empty());
    }

    #[test]
    fn a_no_shows_as_one() {
        let mut worker = running();
        let out = hooked(&mut worker, 2, command("c"));
        let no = json!({"type":"extension_ui_response","id":out.hub[0]["id"],"cancelled":true});
        let out = ask(&mut worker, no);
        assert_eq!(out.answers[0].1["decision"], "deny");
        let out = update(
            &mut worker,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"c","name":"run_command",
                "args":{"CommandLine":"ls"},"status":"failed","rawOutput":"tool call denied"}),
        );
        assert_eq!(types(&out.hub), ["assistant", "tool_finished"]);
        assert!(out.hub[1].to_string().contains(DENIED));
    }

    #[test]
    fn only_what_changes_nothing_passes_without_a_question() {
        let directory = tempfile::tempdir().unwrap();
        let notes = directory.path().canonicalize().unwrap();
        std::fs::create_dir(notes.join(".system_generated")).unwrap();
        let judge =
            |name: &str, args: Value| verdict(&json!({"name":name,"args":args}), notes.to_str());
        let write = |path: PathBuf| judge("write_file", json!({"Path":path,"Content":""}));
        for (name, args) in [
            ("read_file", json!({"Path":"/x"})),
            ("manage_task", json!({"Action":"list"})),
            ("invoke_subagent", json!({"Prompt":"x"})),
        ] {
            assert_eq!(judge(name, args), Verdict::Pass, "{name}");
        }
        for (name, args) in [
            ("run_command", json!({"CommandLine":"ls"})),
            ("manage_task", json!({"Action":"send_input","Input":"y"})),
            ("run_workflow", json!({"Script":"x"})),
            ("schedule", json!({"Prompt":"x"})),
            ("call_mcp_tool", json!({})),
            ("something_new", json!({})),
            ("", json!({})),
        ] {
            assert_eq!(judge(name, args), Verdict::Ask, "{name}");
        }
        assert!(matches!(
            judge("ask_question", json!({})),
            Verdict::Refuse(_)
        ));
        assert_eq!(write(notes.join("plan.md")), Verdict::Pass);
        assert_eq!(write(notes.join("../plan.md")), Verdict::Ask);
        assert_eq!(write(notes.join(".system_generated/x")), Verdict::Ask);
        assert_eq!(write("/work/a".into()), Verdict::Ask);
    }

    #[test]
    fn changes_of_files_become_those_of_pi() {
        let folder = Path::new("/work");
        let of = |name: &str, args: Value| tool(&json!({"name":name,"args":args}), folder);
        assert_eq!(
            of(
                "write_file",
                json!({"Path":"/work/a","Content":"x","Overwrite":true})
            ),
            ("write".into(), json!({"path":"a","content":"x"}))
        );
        assert_eq!(
            of(
                "edit_file",
                json!({"Path":"/b","Target":"x","Replacement":"y"})
            ),
            (
                "edit".into(),
                json!({"path":"/b","oldText":"x","newText":"y"})
            )
        );
        assert_eq!(
            of(
                "edit_file",
                json!({"Path":"/work/a","Edits":[{"Target":"x","Replacement":"y"}]})
            ),
            (
                "edit".into(),
                json!({"path":"a","edits":[{"oldText":"x","newText":"y"}]})
            )
        );
        // Whatever says more is shown as it is, and is no plain change.
        for (name, args) in [
            (
                "write_file",
                json!({"Path":"/work/a","Content":"x","Append":true}),
            ),
            (
                "edit_file",
                json!({"Path":"/work/a","Edits":[{"Target":"x","Replacement":"y","Z":1}]}),
            ),
            ("edit_file", json!({"Path":"/work/a"})),
        ] {
            assert_eq!(of(name, args.clone()), (name.into(), args));
        }
        assert_eq!(
            of(
                "run_command",
                json!({"CommandLine":"top","IsDaemon":true,"toolSummary":"T"})
            ),
            ("bash".into(), json!({"command":"top","IsDaemon":true}))
        );
    }

    #[test]
    fn a_later_message_joins_the_turn() {
        let mut worker = running();
        let chunk = |text: &str| {
            json!({"sessionUpdate":"agent_message_chunk","messageId":"step-1",
                "content":{"type":"text","text":text}})
        };
        let out = update(&mut worker, chunk("He"));
        assert_eq!(types(&out.hub), ["model_requested", "text_delta"]);
        assert_eq!(types(&update(&mut worker, chunk("y")).hub), ["text_delta"]);
        let out = ask(
            &mut worker,
            json!({"type":"prompt","id":"q","message":"More"}),
        );
        assert_eq!(types(&out.hub), ["assistant", "response", "user"]);
        assert_eq!(out.hub[0]["record"]["event"]["content"], "Hey");
        let ended = |id: u64| json!({"id":id,"result":{"stopReason":"end_turn"}});
        assert!(hear(&mut worker, ended(4)).hub.is_empty());
        let out = hear(&mut worker, ended(5));
        assert_eq!(
            out.hub,
            [json!({"type":"agent_settled","success":true,"aborted":false})]
        );
    }

    #[test]
    fn a_stop_ends_the_questions_and_a_failure_says_why() {
        let mut worker = running();
        hooked(&mut worker, 2, command("c"));
        let out = ask(&mut worker, json!({"type":"abort","id":"a"}));
        assert_eq!(out.agent[0]["method"], "session/cancel");
        let out = hear(
            &mut worker,
            json!({"id":4,"result":{"stopReason":"cancelled"}}),
        );
        assert_eq!(types(&out.hub), ["extension_ui_cancelled", "agent_settled"]);
        assert_eq!(out.hub[1]["aborted"], true);
        assert_eq!(out.answers[0].1["decision"], "deny");
        // A hook that went away needs no answer, either.
        let mut worker = running();
        hooked(&mut worker, 2, command("c"));
        let mut out = Out::default();
        worker.left(2, &mut out);
        assert_eq!(types(&out.hub), ["extension_ui_cancelled"]);
        let out = hear(
            &mut worker,
            json!({"id":4,"error":{"code":-32000,"message":"Authentication required"}}),
        );
        assert_eq!(types(&out.hub), ["error", "agent_settled"]);
        assert!(
            out.hub[0]["message"]
                .as_str()
                .unwrap()
                .contains("agy login")
        );
        assert_eq!(out.hub[1]["success"], false);
    }

    #[test]
    fn it_stops_when_the_hook_does_not_report() {
        let mut worker = worker();
        ask(
            &mut worker,
            json!({"type":"prompt","id":"p","message":"Hi"}),
        );
        let out = update(
            &mut worker,
            json!({"sessionUpdate":"tool_call","toolCallId":"c","name":"run_command"}),
        );
        assert!(out.stop);
        assert_eq!(out.agent[0]["method"], "session/cancel");
    }

    #[test]
    fn a_model_changes_once_antigravity_agrees() {
        let mut worker = worker();
        let choose = json!({"type":"set_model","id":"m","modelId":"other"});
        let out = ask(&mut worker, choose.clone());
        assert!(out.hub.is_empty());
        let out = hear(
            &mut worker,
            json!({"id":4,"error":{"message":"no such model"}}),
        );
        assert_eq!(out.hub[0]["success"], false);
        assert_eq!(worker.thread.model, "gemini");
        ask(&mut worker, choose);
        let out = hear(&mut worker, json!({"id":5,"result":{}}));
        assert_eq!(out.hub[0]["data"]["id"], "other");
        assert_eq!(worker.thread.model, "other");
    }

    /// A home with one conversation, as Antigravity lists it.
    pub(crate) fn stored(root: &Path, folder: &Path, lines: &[Value]) -> (Home, String) {
        let home = Home {
            root: root.join("agy-home"),
            gate: root.join("gate"),
        };
        let id = Uuid::new_v4().to_string();
        let path = home.transcript(&id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::create_dir_all(home.root.join("conversations")).unwrap();
        std::fs::write(home.database(&id), "").unwrap();
        let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
        std::fs::write(path, text).unwrap();
        let list = rusqlite::Connection::open(home.root.join("conversation_summaries.db")).unwrap();
        list.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE conversation_summaries (conversation_id text, title text, preview text,
             workspace_uris text, parent_conversation_id text, status text);",
        )
        .unwrap();
        list.execute(
            "INSERT INTO conversation_summaries VALUES (?1, '', 'Earlier', ?2, '', 'RUN_STATUS_IDLE')",
            [&id, &json!([format!("file://{}", folder.display())]).to_string()],
        )
        .unwrap();
        (home, id)
    }

    fn spoken(number: u64, text: &str) -> Value {
        json!({"step_index":number,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE",
            "content":format!("<USER_REQUEST>\n{text}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nx")})
    }

    fn replied(number: u64, more: Value) -> Value {
        let mut line = json!({"step_index":number,"source":"MODEL","type":"PLANNER_RESPONSE",
            "status":"DONE","model":"gemini"});
        for (key, value) in more.as_object().unwrap() {
            line[key.as_str()] = value.clone();
        }
        line
    }

    #[test]
    fn a_stored_conversation_reads_like_a_live_one() {
        let directory = tempfile::tempdir().unwrap();
        let (home, id) = stored(
            directory.path(),
            Path::new("/work"),
            &[
                spoken(0, "Hi"),
                replied(
                    1,
                    json!({"content":"Look","tool_calls":[
                    {"name":"run_command","args":{"CommandLine":"ls","toolSummary":"x"}},
                    {"name":"read_file","args":{"Path":"/work/a"}}]}),
                ),
                json!({"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","exit_code":2,
                    "content":"Created At: 1\nCompleted At: 2\nCommand exited with code 2.\n\nCommand output:\nno\r\n"}),
                json!({"step_index":3,"source":"MODEL","type":"GENERIC","status":"ERROR",
                    "error":"tool call denied by pre-tool hook: x","content":"Created At: 1"}),
                replied(4, json!({"content":"Done"})),
            ],
        );
        assert_eq!(home.files(), [home.transcript(&id)]);
        assert!(home.owns(&home.transcript(&id)));
        let peek = home.peek(&home.transcript(&id)).unwrap();
        assert_eq!(peek.title.as_deref(), Some("Earlier"));
        assert_eq!(peek.folder, Path::new("/work"));
        let path = home.locate(&id).unwrap();
        let (mut stored, steps) = Stored::open(&path).unwrap();
        assert_eq!(stored.folder.as_deref(), Some(Path::new("/work")));
        let mut transcript = Transcript::new();
        transcript.add(steps);
        let items = transcript.snapshot();
        let kinds: Vec<_> = items.iter().map(|item| item["kind"].clone()).collect();
        assert_eq!(kinds, ["user", "assistant", "tool", "tool", "assistant"]);
        assert_eq!(items[0]["text"], "Hi");
        assert_eq!(items[2]["title"], "ls");
        assert_ne!(items[2]["status"], "done");
        // More is added, and then the owner goes back.
        let add = |line: &Value| {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{line}").unwrap();
        };
        add(&spoken(5, "More"));
        assert!(matches!(&stored.follow(&path)[..], [Step::Event(_)]));
        add(&spoken(4, "Instead"));
        assert!(matches!(&stored.follow(&path)[..], [Step::Rebuild]));
        let mut transcript = Transcript::new();
        transcript.add(Stored::open(&path).unwrap().1);
        let items = transcript.snapshot();
        assert_eq!(items.len(), 5);
        assert_eq!(items[4]["text"], "Instead");
        // What remains of a deleted conversation is not one.
        std::fs::remove_file(home.database(&id)).unwrap();
        assert!(home.files().is_empty() && home.locate(&id).is_none());
    }

    #[test]
    fn conversations_that_another_one_started_stay_out() {
        let directory = tempfile::tempdir().unwrap();
        let (home, id) = stored(directory.path(), Path::new("/work"), &[]);
        let list = rusqlite::Connection::open(home.root.join("conversation_summaries.db")).unwrap();
        let change = |what: &str| {
            list.execute(&format!("UPDATE conversation_summaries SET {what}"), [])
                .unwrap();
        };
        change("title = 'Named', status = 'RUN_STATUS_RUNNING'");
        assert_eq!(home.names()[&id], "Named");
        assert!(home.running().contains(&id));
        assert!(!home.is_open(&id));
        change("parent_conversation_id = 'x'");
        assert!(home.peek(&home.transcript(&id)).is_none());
    }

    /// Run what the hook's file says, as Antigravity does.
    fn run_hook(folder: &Path, socket: Option<&Path>) -> Value {
        let hooks: Value =
            serde_json::from_slice(&std::fs::read(folder.join(".agents/hooks.json")).unwrap())
                .unwrap();
        let handler = &hooks["pi-remote"]["PreToolUse"][0]["hooks"][0];
        assert_eq!(handler, &hooks["pi-remote"]["PreInvocation"][0]);
        let mut command = std::process::Command::new("sh");
        command
            .args(["-c", handler["command"].as_str().unwrap()])
            .env_remove(GATE)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(socket) = socket {
            command.env(GATE, socket);
        }
        let mut child = command.spawn().unwrap();
        let _ = child.stdin.take().unwrap().write_all(b"{}");
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        serde_json::from_slice(&output.stdout).unwrap()
    }

    #[test]
    fn the_hook_says_no_when_it_cannot_ask() {
        let directory = tempfile::tempdir().unwrap();
        let folder = directory.path().join("it's a gate");
        write_hook(&folder, Path::new("/nowhere/it's gone")).unwrap();
        // At the computer, without a phone, it decides nothing.
        assert_eq!(run_hook(&folder, None)["decision"], "allow");
        let nobody = directory.path().join("s");
        assert_eq!(run_hook(&folder, Some(&nobody))["decision"], "deny");
        write_hook(&folder, &own().unwrap()).unwrap();
        assert_eq!(run_hook(&folder, Some(&nobody))["decision"], "deny");
    }

    #[test]
    fn models_are_read_from_their_list() {
        let listed = "Fetching available models...\n\
                      gemini-4-neon-high\tGemini Neon (High)\n\
                      gemini-4-neon-low            Gemini Neon (Low)\nNot a model\n";
        assert_eq!(
            rows(listed),
            [
                json!({"provider":PROVIDER,"id":"gemini-4-neon-high","name":"Gemini Neon (High)"}),
                json!({"provider":PROVIDER,"id":"gemini-4-neon-low","name":"Gemini Neon (Low)"}),
            ]
        );
    }
}
