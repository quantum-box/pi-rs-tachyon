//! Codex on this computer, operated from the phone beside pi-rs.
//!
//! The owner's own, unmodified `codex` runs with its documented app server. It
//! signs in by itself: nothing here reads, stores or passes on a credential.
//! What it says is turned into the events of a pi-rs worker, so the hub treats
//! both alike, with the same approvals and the same items.
//!
//! Commands run in Codex's read-only sandbox. What needs more asks the phone.
//!
//! Codex keeps its conversations in
//! `<home>/sessions/<year>/<month>/<day>/rollout-<time>-<id>.jsonl`, their names
//! in `<home>/session_index.jsonl`, and locks
//! `<home>/thread-writer-locks/<id>.lock` while it has one open. All are only
//! read; Codex itself deletes a conversation.
use std::collections::{HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use pi_rs_core::{Event, Outcome, Result};
use serde_json::{Map, Value, json};
use tokio::process::Command;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use uuid::Uuid;

use crate::agent::{
    About, Agent, Peek, finished, notice, planned, question, record, response, short,
};
use crate::claude::Step;
use crate::models::Choice;
use crate::rpc::{Process, refusal};
use crate::session::{NEVER_STARTED, Start};
use crate::transcript::{DENIED, PATCH, first_line};

/// The provider that the phone is shown for Codex's models.
pub(crate) const PROVIDER: &str = "codex";
/// The first message follows long instructions.
const HEAD: u64 = 512 * 1024;
const TAIL: u64 = 128 * 1024;
/// A busy computer can need a long time to start it.
const STARTING: Duration = Duration::from_secs(120);
/// How often a conversation may be the continuation of another.
const MOST_BASES: usize = 20;
const COMPACTED: &str = "Earlier messages were summarized to save context.";

/// Where Codex keeps its files.
pub(crate) fn root() -> PathBuf {
    std::env::var_os("CODEX_HOME")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".codex")))
        .unwrap_or_default()
}

pub(crate) fn program() -> Option<PathBuf> {
    crate::agent::program("codex").or_else(|| {
        // The desktop app brings its own.
        let inside = PathBuf::from("/Applications/Codex.app/Contents/Resources/codex");
        crate::agent::executable(&inside).then_some(inside)
    })
}

/// The start of every command. Its search path finds what lies beside it: an
/// installation by npm needs its `node`.
fn prepared(program: &Path) -> (std::ffi::OsString, &'static [&'static str]) {
    let paths = std::env::var_os("PATH").unwrap_or_default();
    let beside = program.parent().map(Path::to_owned);
    let path = std::env::join_paths(beside.into_iter().chain(std::env::split_paths(&paths)));
    // A key that pi-rs was given must not pay for Codex.
    (
        path.unwrap_or(paths),
        &["OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN"],
    )
}

fn command(program: &Path) -> Command {
    let (path, removed) = prepared(program);
    let mut command = Command::new(program);
    command.env("PATH", path).arg("app-server");
    for name in removed {
        command.env_remove(name);
    }
    command
}

fn launch(program: &Path, folder: &Path) -> Result<Process> {
    Process::start("Codex", false, command(program), folder)
}

impl Process {
    async fn greet(&mut self) -> std::result::Result<(), String> {
        self.call(
            "initialize",
            json!({"clientInfo":{
                "name":"pi_remote","title":"pi-remote","version":env!("CARGO_PKG_VERSION")
            }}),
        )
        .await?;
        self.tell(json!({"method":"initialized"}));
        Ok(())
    }

    /// Start or continue a conversation in which the phone decides.
    async fn thread(
        &mut self,
        folder: &Path,
        resumed: Option<&str>,
        model: Option<&str>,
    ) -> std::result::Result<Thread, String> {
        self.greet().await?;
        let settings = self.call("config/read", json!({"cwd":folder})).await?;
        let mut params = json!({
            "cwd":folder,
            "sandbox":"read-only",
            "approvalPolicy":"on-request",
            "approvalsReviewer":"user",
            "config":overrides(&settings["config"])
        });
        if let Some(model) = model {
            params["model"] = json!(model);
        }
        let method = match resumed {
            Some(id) => {
                params["threadId"] = json!(id);
                params["excludeTurns"] = json!(true);
                "thread/resume"
            }
            None => "thread/start",
        };
        let started = self.call(method, params).await?;
        // Settings of an organization can overrule what was asked for.
        if started["approvalPolicy"] != "on-request"
            || started["approvalsReviewer"] != "user"
            || started["sandbox"]["type"] != "readOnly"
            || started["sandbox"]["networkAccess"] == true
        {
            return Err("Codex did not accept that the phone approves its work".into());
        }
        let text = |value: &Value| value.as_str().map(str::to_owned);
        let missing = || "Codex did not name the conversation".to_owned();
        Ok(Thread {
            id: text(&started["thread"]["id"])
                .filter(|id| Uuid::parse_str(id).is_ok())
                .ok_or_else(missing)?,
            file: text(&started["thread"]["path"]).ok_or_else(missing)?.into(),
            model: text(&started["model"]).unwrap_or_default(),
            folder: folder.into(),
        })
    }
}

/// Every server's tools ask, whatever the owner's settings say. Choices that
/// the owner made for a single tool or a command still hold: Codex offers no
/// way to set them aside.
fn overrides(settings: &Value) -> Value {
    let ask = json!({"default_tools_approval_mode":"prompt"});
    let all = |settings: &Value| -> Map<String, Value> {
        settings
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, value)| value.is_object())
            .map(|(name, _)| (name.clone(), ask.clone()))
            .collect()
    };
    let mut apps = all(&settings["apps"]);
    apps.insert("_default".into(), ask.clone());
    json!({
        "mcp_servers":all(&settings["mcp_servers"]),
        "apps":apps,
        // Nobody sees what is typed into a program that was allowed before.
        "features":{"unified_exec_tty":false}
    })
}

/// A conversation that is ready for its first message.
struct Thread {
    id: String,
    file: PathBuf,
    model: String,
    folder: PathBuf,
}

/// A new conversation, which Codex named, and its process.
pub(crate) struct Begun {
    process: Process,
    thread: Thread,
}

impl Begun {
    pub fn id(&self) -> &str {
        &self.thread.id
    }

    /// Takes the commands and reports the events of `pi --mode rpc`.
    pub fn drive(
        self,
        lines: impl Fn(Option<Value>) + Send + Sync + 'static,
    ) -> UnboundedSender<Value> {
        let (sender, commands) = mpsc::unbounded_channel();
        tokio::spawn(drive(self, commands, lines));
        sender
    }
}

async fn ready(
    mut process: Process,
    folder: &Path,
    resumed: Option<&str>,
    model: Option<&str>,
) -> std::result::Result<Begun, String> {
    let thread = process.thread(folder, resumed, model);
    let thread = tokio::time::timeout(STARTING, thread)
        .await
        .unwrap_or_else(|_| Err("Codex did not answer".into()));
    match thread {
        Ok(thread) => Ok(Begun { process, thread }),
        Err(reason) => {
            process.end().await;
            Err(reason)
        }
    }
}

/// Start a conversation. Codex stores nothing of it before its first message.
pub(crate) async fn begin(
    program: &Path,
    folder: &Path,
    model: Option<&Choice>,
) -> std::result::Result<Begun, String> {
    let process = launch(program, folder).map_err(|error| error.to_string())?;
    ready(process, folder, None, model.map(|model| model.id.as_str())).await
}

/// Give a message to the Codex at the computer that has the conversation open.
/// It runs there, with the settings and the approvals of that Codex. What
/// nobody accepts within `patience` is taken back: it must not run at some
/// later time. Codex looks every ten seconds.
pub(crate) async fn hand_over(
    program: &Path,
    folder: &Path,
    id: &str,
    sent: &Handed,
    text: &str,
    patience: Duration,
) -> std::result::Result<(), String> {
    let mut process = launch(program, folder).map_err(|error| error.to_string())?;
    let accepted = queue(&mut process, id, &sent.id, text, patience).await;
    process.end().await;
    accepted?;
    // The person can also remove it from the queue at the computer.
    for _ in 0..10 {
        if sent.turn().is_some() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(UNCERTAIN.into())
}

/// A message for the Codex at the computer.
#[derive(Clone)]
pub(crate) struct Handed {
    /// Codex stores it with the message.
    id: String,
    /// The conversation's file, and its length before.
    file: PathBuf,
    length: u64,
}

impl Handed {
    pub fn new(file: &Path) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            file: file.into(),
            length: file.metadata().map_or(0, |file| file.len()),
        }
    }

    #[cfg(test)]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The run that the message started, once the file tells of it.
    pub fn turn(&self) -> Option<String> {
        use std::io::{Read, Seek};
        let mut file = std::fs::File::open(&self.file).ok()?;
        file.seek(std::io::SeekFrom::Start(self.length)).ok()?;
        let mut added = Vec::new();
        file.read_to_end(&mut added).ok()?;
        String::from_utf8_lossy(&added)
            .lines()
            .filter(|line| line.contains(&self.id))
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|line| line["payload"]["item"]["client_id"] == self.id)
            .and_then(|line| Some(line["payload"]["turn_id"].as_str()?.to_owned()))
    }
}

async fn queue(
    process: &mut Process,
    id: &str,
    own: &str,
    text: &str,
    patience: Duration,
) -> std::result::Result<(), String> {
    let greeting = process.call(
        "initialize",
        json!({
            "clientInfo":{
                "name":"pi_remote","title":"pi-remote","version":env!("CARGO_PKG_VERSION")
            },
            "capabilities":{"experimentalApi":true}
        }),
    );
    tokio::time::timeout(patience, greeting)
        .await
        .unwrap_or_else(|_| Err("Codex did not answer".into()))?;
    process.tell(json!({"method":"initialized"}));
    let added = process.call(
        "thread/queue/add",
        json!({
            "threadId":id,
            "clientUserMessageId":own,
            "input":[{"type":"text","text":text}]
        }),
    );
    let added = tokio::time::timeout(patience, added)
        .await
        .unwrap_or_else(|_| Err(UNCERTAIN.into()))?;
    let queued = added["queuedSubmission"]["id"].as_str().ok_or(UNCERTAIN)?;
    accepted(process, id, queued, patience).await
}

const UNCERTAIN: &str =
    "送れたか確認できませんでした。コンピュータの Codex の画面を確認してください。";

/// Wait until a queued message has left the queue.
async fn accepted(
    process: &mut Process,
    id: &str,
    queued: &str,
    patience: Duration,
) -> std::result::Result<(), String> {
    let _ = tokio::time::timeout(patience, async {
        while waits(process, id, queued).await.unwrap_or(true) {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await;
    // Only this answer is certain: what is no longer there cannot run later.
    let removed = process.call(
        "thread/queue/delete",
        json!({"threadId":id,"queuedSubmissionId":queued}),
    );
    match tokio::time::timeout(patience, removed).await {
        Ok(Ok(answer)) if answer["deleted"] == false => Ok(()),
        Ok(Ok(_)) => Err(
            "コンピュータで開いている Codex が受け取らなかったので、送信を取り消しました。コンピュータの画面を確認してから、もう一度送ってください。"
                .into(),
        ),
        _ => Err(UNCERTAIN.into()),
    }
}

async fn waits(process: &mut Process, id: &str, queued: &str) -> std::result::Result<bool, String> {
    let mut cursor = Value::Null;
    loop {
        let page = process
            .call("thread/queue/list", json!({"threadId":id,"cursor":cursor}))
            .await?;
        let listed = page["data"].as_array().into_iter().flatten();
        if listed.into_iter().any(|waiting| waiting["id"] == queued) {
            return Ok(true);
        }
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            return Ok(false);
        }
    }
}

/// Start the process that advances a stored conversation for the phone.
pub(crate) fn resume(
    program: &Path,
    id: &str,
    folder: &Path,
    start: Start<'_>,
    lines: impl Fn(Option<Value>) + Send + Sync + 'static,
) -> Result<UnboundedSender<Value>> {
    let (Start::Resume(model) | Start::New(model) | Start::Fork(_, _, model)) = start;
    let process = launch(program, folder)?;
    let (sender, commands) = mpsc::unbounded_channel();
    let (id, folder) = (id.to_owned(), folder.to_owned());
    let model = model.map(|model| model.id.clone());
    tokio::spawn(async move {
        match ready(process, &folder, Some(&id), model.as_deref()).await {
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
        thread,
    } = begun;
    let mut worker = Worker::new(thread, process.requests);
    loop {
        let mut out = Out::default();
        tokio::select! {
            value = process.hear() => match value {
                Some(value) => worker.heard(&value, &mut out),
                None => break,
            },
            command = commands.recv() => match command {
                Some(command) => worker.asked(&command, &mut out),
                None => {
                    // The hub is done with it.
                    process.end().await;
                    break;
                }
            },
        }
        for message in out.codex {
            process.tell(message);
        }
        for event in out.hub {
            lines(Some(event));
        }
    }
    lines(None);
}

/// What to pass on: to Codex, and to the hub.
#[derive(Default)]
struct Out {
    codex: Vec<Value>,
    hub: Vec<Value>,
}

/// What an answer of Codex belongs to.
enum Sent {
    /// A message of the person, by the hub's name for the request.
    Turn(Value, String),
    Steer(Value, String),
    Other,
}

/// How Codex wants to hear a decision.
#[derive(Clone, Copy)]
enum Form {
    Decision,
    Elicitation,
}

/// One running Codex, between its protocol and that of a pi-rs worker.
struct Worker {
    thread: Thread,
    requests: u64,
    sent: HashMap<u64, Sent>,
    /// The turn that runs.
    turn: Option<String>,
    /// A message was sent and its turn has no name yet.
    beginning: bool,
    /// What the person said meanwhile.
    waiting: VecDeque<(Value, String)>,
    running: bool,
    aborted: bool,
    /// Replies that are being written.
    writing: HashMap<String, Uuid>,
    /// Open tool calls, by Codex's name for them.
    operations: HashMap<String, Uuid>,
    /// What a file change would do. The question does not repeat it.
    changes: HashMap<String, Value>,
    /// Questions that wait for the person.
    dialogs: HashMap<String, (Value, Form)>,
}

fn dialog(id: &Value) -> String {
    format!("codex:{id}")
}

impl Worker {
    fn new(thread: Thread, requests: u64) -> Self {
        Self {
            thread,
            requests,
            sent: HashMap::new(),
            turn: None,
            beginning: false,
            waiting: VecDeque::new(),
            running: false,
            aborted: false,
            writing: HashMap::new(),
            operations: HashMap::new(),
            changes: HashMap::new(),
            dialogs: HashMap::new(),
        }
    }

    fn start(&mut self, out: &mut Out) {
        if !std::mem::replace(&mut self.running, true) {
            out.hub.push(json!({"type":"agent_start"}));
        }
    }

    fn send(&mut self, method: &str, mut params: Value, sent: Sent, out: &mut Out) {
        self.requests += 1;
        params["threadId"] = json!(self.thread.id);
        out.codex
            .push(json!({"id":self.requests,"method":method,"params":params}));
        self.sent.insert(self.requests, sent);
    }

    /// Start a turn, or add to the one that runs.
    fn say(&mut self, id: Value, text: String, out: &mut Out) {
        let input = json!([{"type":"text","text":text}]);
        if self.beginning {
            self.waiting.push_back((id, text));
        } else if let Some(turn) = &self.turn {
            let params = json!({"input":input,"expectedTurnId":turn});
            self.send("turn/steer", params, Sent::Steer(id, text), out);
        } else {
            self.beginning = true;
            self.aborted = false;
            let params = json!({"input":input,"model":self.thread.model});
            self.send("turn/start", params, Sent::Turn(id, text), out);
        }
    }

    fn interrupt(&mut self, out: &mut Out) {
        if let Some(turn) = self.turn.clone() {
            let params = json!({"turnId":turn});
            self.send("turn/interrupt", params, Sent::Other, out);
        }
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
                self.say(id.clone(), text.to_owned(), out);
            }
            Some("abort") => {
                self.aborted = self.running || self.beginning;
                self.interrupt(out);
            }
            Some("set_model") => {
                let Some(model) = command["modelId"].as_str() else {
                    return;
                };
                // The next turn names it.
                self.thread.model = model.to_owned();
                out.hub
                    .push(response(id, json!({"provider":PROVIDER,"id":model})));
            }
            Some("extension_ui_response") => {
                let waiting = id.as_str().and_then(|id| self.dialogs.remove(id));
                if let Some((request, form)) = waiting {
                    let yes = command["confirmed"] == true;
                    let mut result = decision(form, yes);
                    if yes && command["repeats"] == true && matches!(form, Form::Decision) {
                        result["decision"] = json!("acceptForSession");
                    }
                    out.codex.push(json!({"id":request,"result":result}));
                }
            }
            _ => {}
        }
    }

    /// A line of Codex.
    fn heard(&mut self, value: &Value, out: &mut Out) {
        let Some(method) = value["method"].as_str() else {
            return self.answered(value, out);
        };
        if !value["id"].is_null() {
            return self.request(method, value, out);
        }
        let params = &value["params"];
        // What a subagent does shows as its one tool call. Its file changes
        // are needed for its questions.
        let own = params["threadId"] == self.thread.id.as_str();
        match method {
            "item/started" | "item/completed" => {
                let item = &params["item"];
                if item["type"] == "fileChange"
                    && let Some(id) = item["id"].as_str()
                {
                    if method == "item/started" {
                        self.changes.insert(id.into(), item["changes"].clone());
                    } else {
                        self.changes.remove(id);
                    }
                }
                if own {
                    self.start(out);
                    self.item(item, method == "item/completed", out);
                }
            }
            "item/agentMessage/delta" if own => out
                .hub
                .push(json!({"type":"text_delta","delta":params["delta"]})),
            "serverRequest/resolved" => {
                let id = dialog(&params["requestId"]);
                if self.dialogs.remove(&id).is_some() {
                    out.hub
                        .push(json!({"type":"extension_ui_cancelled","id":id}));
                }
            }
            "turn/started" if own => {
                self.named(&params["turn"], out);
                self.start(out);
            }
            "turn/completed" if own => self.ended(&params["turn"], out),
            _ => {}
        }
    }

    /// The turn that now runs has a name.
    fn named(&mut self, turn: &Value, out: &mut Out) {
        let Some(id) = turn["id"].as_str() else {
            return;
        };
        if self.turn.as_deref() == Some(id) {
            return;
        }
        self.turn = Some(id.to_owned());
        if self.aborted {
            self.interrupt(out);
        }
    }

    fn ended(&mut self, turn: &Value, out: &mut Out) {
        let failed = turn["status"] == "failed";
        if failed {
            out.hub
                .push(json!({"type":"error","message":failure(&turn["error"])}));
        }
        self.turn = None;
        self.writing.clear();
        self.operations.clear();
        self.running = false;
        let aborted = std::mem::take(&mut self.aborted) || turn["status"] == "interrupted";
        out.hub.push(json!({
            "type":"agent_settled","success":!failed,"aborted":aborted && !failed
        }));
    }

    fn item(&mut self, item: &Value, completed: bool, out: &mut Out) {
        let Some(id) = item["id"].as_str() else {
            return;
        };
        match item["type"].as_str() {
            Some("agentMessage") if completed => {
                out.hub.push(record(&Event::Assistant {
                    content: item["text"].as_str().unwrap_or_default().into(),
                    request_id: self.writing.remove(id),
                    invocations: Vec::new(),
                    usage: None,
                }));
            }
            Some("agentMessage") => {
                let request = Uuid::new_v4();
                self.writing.insert(id.into(), request);
                out.hub.push(json!({"type":"record","record":{
                    "version":1,"id":0,"parent":null,"event":{
                        "type":"model_requested","model":self.thread.model,"messages":1,
                        "tools":1,"max_output_tokens":1,"request_id":request
                    }
                }}));
            }
            Some("contextCompaction") if completed => out.hub.push(notice(COMPACTED)),
            _ => {
                let Some((name, args)) = tool(item, &self.thread.folder) else {
                    return;
                };
                let operation = match self.operations.get(id) {
                    Some(operation) => *operation,
                    None => {
                        let operation = Uuid::new_v4();
                        self.operations.insert(id.into(), operation);
                        out.hub.push(record(&planned(operation, id, &name, &args)));
                        operation
                    }
                };
                if completed {
                    self.operations.remove(id);
                    out.hub.push(record(&finished(operation, outcome(item))));
                }
            }
        }
    }

    fn answered(&mut self, value: &Value, out: &mut Out) {
        let Some(sent) = value["id"].as_u64().and_then(|id| self.sent.remove(&id)) else {
            return;
        };
        let error = value["error"]["message"].as_str();
        let (id, text) = match (sent, error) {
            (Sent::Other, _) => return,
            // The turn ended just before.
            (Sent::Steer(id, text), Some(_)) => {
                self.turn = None;
                return self.say(id, text, out);
            }
            (Sent::Steer(id, text), None) => (id, text),
            (Sent::Turn(id, _), Some(error)) => {
                self.beginning = false;
                self.aborted = false;
                out.hub
                    .push(json!({"type":"response","id":id,"success":false,"error":error}));
                return self.rest(out);
            }
            (Sent::Turn(id, text), None) => {
                self.beginning = false;
                self.named(&value["result"]["turn"], out);
                (id, text)
            }
        };
        out.hub.push(response(&id, json!({})));
        self.start(out);
        out.hub.push(record(&Event::User {
            content: text,
            input_id: None,
        }));
        self.rest(out);
    }

    /// Pass on what the person said while the turn began.
    fn rest(&mut self, out: &mut Out) {
        for (id, text) in std::mem::take(&mut self.waiting) {
            self.say(id, text, out);
        }
    }

    /// Codex asks for something.
    fn request(&mut self, method: &str, value: &Value, out: &mut Out) {
        let id = &value["id"];
        let params = &value["params"];
        let (form, name, args) = match method {
            "item/commandExecution/requestApproval" => {
                let (name, args) = self.wanted_command(params);
                (Form::Decision, name, args)
            }
            "item/fileChange/requestApproval" => {
                let changes = params["itemId"]
                    .as_str()
                    .and_then(|id| self.changes.get(id));
                let (mut name, mut args) = match changes {
                    Some(changes) => change(changes, &self.thread.folder),
                    None => (
                        PATCH.to_owned(),
                        json!({"truncated":"the change is unknown"}),
                    ),
                };
                // It asks for more than this change, so it must not pass for one:
                // only the other form is never allowed with more in it.
                if !params["grantRoot"].is_null() {
                    if let Some(changes) = changes {
                        (name, args) = combined(changes, &self.thread.folder);
                    }
                    args["grantRoot"] = params["grantRoot"].clone();
                }
                (Form::Decision, name, args)
            }
            "mcpServer/elicitation/request"
                if params["_meta"]["codex_approval_kind"] == "mcp_tool_call" =>
            {
                let meta = &params["_meta"];
                let server = params["serverName"].as_str().unwrap_or_default();
                let tool = meta["tool_name"].as_str().unwrap_or_default();
                let args = match &meta["tool_params"] {
                    Value::Null => json!({}),
                    args => args.clone(),
                };
                (Form::Elicitation, format!("mcp__{server}__{tool}"), args)
            }
            // The phone has no form to fill in.
            "mcpServer/elicitation/request" => {
                let result = decision(Form::Elicitation, false);
                return out.codex.push(json!({"id":id,"result":result}));
            }
            "item/permissions/requestApproval" => {
                return out.codex.push(json!({"id":id,"result":{"permissions":{}}}));
            }
            "item/tool/requestUserInput" => {
                return out.codex.push(json!({"id":id,"result":{"answers":{}}}));
            }
            _ => return out.codex.push(refusal(id)),
        };
        let own = dialog(id);
        self.dialogs.insert(own.clone(), (id.clone(), form));
        // Codex remembers exactly this command in this folder, and only while
        // this process runs.
        let about = About {
            reason: params["reason"].as_str().map(str::to_owned),
            repeats: method == "item/commandExecution/requestApproval"
                && args
                    .as_object()
                    .is_some_and(|args| args.keys().all(|key| key == "command" || key == "cwd"))
                && args["command"].is_string(),
        };
        out.hub
            .push(question(&own, &params["itemId"], &name, args, about));
    }

    /// Everything that an approval of this command allows.
    fn wanted_command(&self, params: &Value) -> (String, Value) {
        let network = &params["networkApprovalContext"];
        if network.is_object() {
            return ("network".into(), network.clone());
        }
        let Some(command) = params["command"].as_str() else {
            return ("bash".into(), json!({"truncated":"the command is unknown"}));
        };
        let mut args = json!({"command":unwrapped(command)});
        if let Some(folder) = params["cwd"].as_str()
            && Path::new(folder) != self.thread.folder
        {
            args["cwd"] = json!(folder);
        }
        for more in ["kind", "additionalPermissions"] {
            if !params[more].is_null() && params[more] != "command" {
                args[more] = params[more].clone();
            }
        }
        ("bash".into(), args)
    }
}

fn decision(form: Form, yes: bool) -> Value {
    match (form, yes) {
        (Form::Decision, true) => json!({"decision":"accept"}),
        (Form::Decision, false) => json!({"decision":"decline"}),
        (Form::Elicitation, true) => json!({"action":"accept","content":{}}),
        (Form::Elicitation, false) => json!({"action":"decline","content":null}),
    }
}

/// Why a turn failed, in Codex's words.
fn failure(error: &Value) -> String {
    let text = error["message"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .unwrap_or("Codex could not finish this run.");
    if error["codexErrorInfo"] == "unauthorized" {
        return Agent::Codex.login().into();
    }
    text.to_owned()
}

/// The command that a shell was started for: `/bin/zsh -lc 'ls -l'`. Anything
/// unusual stays as it is.
fn unwrapped(command: &str) -> String {
    let inner = || {
        let (shell, rest) = command.split_once(' ')?;
        let quoted = rest
            .strip_prefix("-lc ")
            .or_else(|| rest.strip_prefix("-c "))?;
        is_shell(shell).then(|| one_word(quoted)).flatten()
    };
    inner().unwrap_or_else(|| command.to_owned())
}

fn is_shell(program: &str) -> bool {
    matches!(
        Path::new(program)
            .file_name()
            .and_then(|name| name.to_str()),
        Some("sh" | "bash" | "zsh")
    )
}

/// The text of a single quoted word of a shell command, or nothing when it is
/// more than that.
fn one_word(quoted: &str) -> Option<String> {
    let mut word = String::new();
    let mut letters = quoted.chars();
    while let Some(letter) = letters.next() {
        match letter {
            '\'' => loop {
                match letters.next()? {
                    '\'' => break,
                    inside => word.push(inside),
                }
            },
            '"' => loop {
                match letters.next()? {
                    '"' => break,
                    '\\' => match letters.next()? {
                        escaped @ ('"' | '\\' | '$' | '`') => word.push(escaped),
                        other => {
                            word.push('\\');
                            word.push(other);
                        }
                    },
                    '$' | '`' => return None,
                    inside => word.push(inside),
                }
            },
            '\\' => word.push(letters.next()?),
            plain if plain.is_ascii_alphanumeric() || "_-./=:,+@%".contains(plain) => {
                word.push(plain);
            }
            _ => return None,
        }
    }
    Some(word)
}

/// The name and arguments of pi-rs's tools for what Codex did or is about to
/// do. `None` for what is no tool call.
fn tool(item: &Value, folder: &Path) -> Option<(String, Value)> {
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    Some(match item["type"].as_str()? {
        "commandExecution" => (
            "bash".into(),
            json!({"command":unwrapped(item["command"].as_str()?)}),
        ),
        "fileChange" => change(&item["changes"], folder),
        "mcpToolCall" => (
            format!("mcp__{}__{}", text(&item["server"]), text(&item["tool"])),
            item["arguments"].clone(),
        ),
        "dynamicToolCall" => (text(&item["tool"]), item["arguments"].clone()),
        "webSearch" => ("web_search".into(), json!({"query":item["query"]})),
        "collabAgentToolCall" => (
            text(&item["tool"]),
            match item["prompt"].as_str() {
                Some(prompt) => json!({"prompt":prompt}),
                None => json!({}),
            },
        ),
        "imageView" => ("view_image".into(), json!({"path":item["path"]})),
        _ => return None,
    })
}

fn outcome(item: &Value) -> Outcome {
    let content = |blocks: &Value| {
        blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let text = item["aggregatedOutput"]
        .as_str()
        .or_else(|| item["error"]["message"].as_str())
        .map_or_else(
            || {
                let result = content(&item["result"]["content"]);
                if result.is_empty() {
                    content(&item["contentItems"])
                } else {
                    result
                }
            },
            str::to_owned,
        );
    match item["status"].as_str() {
        Some("declined") => Outcome::Failed(DENIED.into()),
        Some("failed") if text.contains("rejected MCP tool call") => Outcome::Failed(DENIED.into()),
        Some("failed") => Outcome::Failed(match item["exitCode"].as_i64() {
            Some(code) if text.trim().is_empty() => format!("exit code {code}"),
            _ => text,
        }),
        _ => Outcome::Succeeded(text),
    }
}

/// A change of files as pi-rs's `write` or `edit` where it is one, so the
/// phone shows it and the same rules apply.
fn change(changes: &Value, folder: &Path) -> (String, Value) {
    if let Some([only]) = changes.as_array().map(Vec::as_slice)
        && let (Some(path), Some(diff)) = (only["path"].as_str(), only["diff"].as_str())
    {
        let path = short(path, folder);
        match only["kind"]["type"].as_str() {
            Some("add") => return ("write".into(), json!({"path":path,"content":diff})),
            Some("update") if only["kind"]["move_path"].is_null() => match &hunks(diff)[..] {
                [] => {}
                [(old, new)] => {
                    return (
                        "edit".into(),
                        json!({"path":path,"oldText":old,"newText":new}),
                    );
                }
                all => {
                    let edits: Vec<_> = all
                        .iter()
                        .map(|(old, new)| json!({"oldText":old,"newText":new}))
                        .collect();
                    return ("edit".into(), json!({"path":path,"edits":edits}));
                }
            },
            _ => {}
        }
    }
    combined(changes, folder)
}

/// Any number of changes as one call.
fn combined(changes: &Value, folder: &Path) -> (String, Value) {
    let (mut paths, mut deleted, mut text) = (Vec::new(), Vec::new(), String::new());
    for change in changes.as_array().into_iter().flatten() {
        let path = short(change["path"].as_str().unwrap_or_default(), folder);
        let to = change["kind"]["move_path"]
            .as_str()
            .map(|to| short(to, folder));
        let diff = change["diff"].as_str().unwrap_or_default();
        let (old, new) = match change["kind"]["type"].as_str() {
            Some("add") => ("/dev/null", path.as_str()),
            Some("delete") => (path.as_str(), "/dev/null"),
            _ => (path.as_str(), to.as_deref().unwrap_or(&path)),
        };
        text.push_str(&format!("--- {old}\n+++ {new}\n"));
        let whole = match change["kind"]["type"].as_str() {
            Some("add") => Some('+'),
            Some("delete") => Some('-'),
            _ => None,
        };
        for line in diff.lines() {
            text.extend(whole);
            text.push_str(line);
            text.push('\n');
        }
        // A file that moves is gone from where it was.
        if change["kind"]["type"] == "delete" || to.is_some() {
            deleted.push(path.clone());
        }
        paths.push(path);
        paths.extend(to);
    }
    let mut args = json!({"paths":paths,"diff":text});
    if !deleted.is_empty() {
        args["deleted"] = json!(deleted);
    }
    (PATCH.into(), args)
}

/// What each part of a unified diff replaces, and with what. Empty when it is
/// not understood to the last line.
fn hunks(diff: &str) -> Vec<(String, String)> {
    let mut hunks: Vec<(String, String)> = Vec::new();
    for line in diff.split_inclusive('\n') {
        if line.starts_with("@@") {
            hunks.push(Default::default());
            continue;
        }
        let Some((old, new)) = hunks.last_mut() else {
            return Vec::new();
        };
        match line.as_bytes().first() {
            Some(b' ') => {
                old.push_str(&line[1..]);
                new.push_str(&line[1..]);
            }
            Some(b'-') => old.push_str(&line[1..]),
            Some(b'+') => new.push_str(&line[1..]),
            Some(b'\\') => {}
            _ => return Vec::new(),
        }
    }
    hunks
}

// --- What Codex stored ---

/// A stored conversation, and how far it was read.
#[derive(Default)]
pub(crate) struct Stored {
    read: u64,
    pub folder: Option<PathBuf>,
    /// A run started and has not ended.
    pub working: bool,
    model: Option<String>,
    /// Calls whose result is still to come, as older versions store them.
    calls: HashMap<String, (String, Value)>,
    /// The last text, which some versions store twice.
    last: Option<(bool, String)>,
}

impl Stored {
    pub fn open(path: &Path) -> Result<(Self, Vec<Step>)> {
        let mut stored = Self::default();
        let lines = stored.lines(path)?;
        let mut before = lines
            .first()
            .map(|first| earlier(path, first, MOST_BASES))
            .unwrap_or_default();
        // The conversation's own beginning says where it works now.
        stored.folder = lines.first().and_then(folder_of);
        before.extend(lines);
        let mut steps: Vec<Step> = Vec::new();
        for line in &before {
            for step in stored.line(line) {
                if matches!(step, Step::Rebuild) {
                    let turns = line["payload"]["num_turns"].as_u64().unwrap_or(0);
                    for _ in 0..turns {
                        let start = steps.iter().rposition(|step| {
                            matches!(step, Step::Event(event) if matches!(**event, Event::User { .. }))
                        });
                        steps.truncate(start.unwrap_or(0));
                    }
                    stored.last = None;
                } else {
                    steps.push(step);
                }
            }
        }
        if let (Some(root), Some(id)) = (root_of(path), id_of(path))
            && let Some(name) = names(root).remove(&id)
        {
            steps.push(Step::Title(name));
        }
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

    fn text(&mut self, person: bool, text: &str) -> Vec<Step> {
        let text = if person { said(text) } else { text };
        let this = (person, text.to_owned());
        if text.trim().is_empty() || self.last.as_ref() == Some(&this) {
            return Vec::new();
        }
        self.last = Some(this);
        vec![Step::from(if person {
            Event::User {
                content: text.into(),
                input_id: None,
            }
        } else {
            Event::Assistant {
                content: text.into(),
                request_id: None,
                invocations: Vec::new(),
                usage: None,
            }
        })]
    }

    fn done(&mut self, id: &str, name: &str, args: &Value, outcome: Outcome) -> Vec<Step> {
        self.last = None;
        let operation = Uuid::new_v4();
        vec![
            Step::from(planned(operation, id, name, args)),
            Step::from(finished(operation, outcome)),
        ]
    }

    fn line(&mut self, line: &Value) -> Vec<Step> {
        let payload = &line["payload"];
        let kind = payload["type"].as_str().unwrap_or_default();
        match (line["type"].as_str().unwrap_or_default(), kind) {
            ("session_meta", _) => {
                if self.folder.is_none() {
                    self.folder = folder_of(line);
                }
                Vec::new()
            }
            ("turn_context", _) => {
                let Some(model) = payload["model"].as_str() else {
                    return Vec::new();
                };
                if self.model.as_deref() == Some(model) {
                    return Vec::new();
                }
                self.model = Some(model.to_owned());
                vec![Step::from(Event::ModelSelected {
                    model: model.to_owned(),
                    thinking: None,
                    provider: Some(PROVIDER.into()),
                })]
            }
            ("compacted", _) => vec![Step::Notice("info", COMPACTED.into())],
            ("event_msg", "task_started" | "turn_started") => {
                self.working = true;
                self.last = None;
                Vec::new()
            }
            ("event_msg", "task_complete" | "turn_complete" | "turn_aborted") => {
                self.working = false;
                Vec::new()
            }
            ("event_msg", "thread_rolled_back") => vec![Step::Rebuild],
            ("event_msg", "user_message") => {
                self.text(true, payload["message"].as_str().unwrap_or_default())
            }
            ("event_msg", "agent_message") => {
                self.text(false, payload["message"].as_str().unwrap_or_default())
            }
            ("event_msg", "item_completed") => self.completed(&payload["item"]),
            ("response_item", "function_call" | "custom_tool_call") => {
                if let (Some(id), Some(name)) =
                    (payload["call_id"].as_str(), payload["name"].as_str())
                    // These only wait for a command that is already shown, or
                    // are the script around calls that have their own items.
                    && !matches!((kind, name), (_, "write_stdin") | ("custom_tool_call", "exec"))
                    && !(name == "wait" && payload["arguments"].as_str().is_some_and(|args| args.contains("cell_id")))
                {
                    self.calls.insert(id.into(), called(name, payload));
                }
                Vec::new()
            }
            ("response_item", "function_call_output" | "custom_tool_call_output") => {
                let Some((id, (name, args))) = payload["call_id"]
                    .as_str()
                    .and_then(|id| Some((id, self.calls.remove(id)?)))
                else {
                    return Vec::new();
                };
                let outcome = printed(&payload["output"]);
                self.done(id, &name, &args, outcome)
            }
            _ => Vec::new(),
        }
    }

    fn completed(&mut self, item: &Value) -> Vec<Step> {
        let item = live(item);
        match item["type"].as_str() {
            Some(kind @ ("userMessage" | "agentMessage")) => {
                let text = item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|block| block["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                self.text(kind == "userMessage", &text)
            }
            _ => {
                let folder = self.folder.clone().unwrap_or_default();
                let (Some(id), Some((name, args))) = (item["id"].as_str(), tool(&item, &folder))
                else {
                    return Vec::new();
                };
                self.calls.remove(id);
                self.done(id, &name, &args, outcome(&item))
            }
        }
    }
}

/// A stored item in the form in which a running Codex tells it.
fn live(item: &Value) -> Value {
    let mut item = item.clone();
    if let Some(kind) = item["type"].as_str() {
        let mut letters = kind.chars();
        let kind: String = letters
            .next()
            .map(|first| first.to_ascii_lowercase())
            .into_iter()
            .chain(letters)
            .collect();
        item["type"] = json!(kind);
    }
    if let Some(command) = words(&item["command"]) {
        item["command"] = json!(command);
    }
    for (stored, told) in [
        ("aggregated_output", "aggregatedOutput"),
        ("exit_code", "exitCode"),
    ] {
        if !item[stored].is_null() {
            item[told] = item[stored].take();
        }
    }
    if let Some(changes) = item["changes"].as_object() {
        item["changes"] = changes
            .iter()
            .map(|(path, change)| {
                json!({
                    "path":path,
                    "kind":{"type":change["type"],"move_path":change["move_path"]},
                    "diff":change["unified_diff"].as_str().or(change["content"].as_str())
                })
            })
            .collect();
    }
    item
}

/// A command that is stored as a list of words.
fn words(command: &Value) -> Option<String> {
    let words: Vec<&str> = command
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    Some(match words[..] {
        [shell, "-lc" | "-c", inner] if is_shell(shell) => inner.to_owned(),
        _ => words.join(" "),
    })
}

/// A call as older versions store it.
fn called(name: &str, payload: &Value) -> (String, Value) {
    let input = payload["arguments"]
        .as_str()
        .or_else(|| payload["input"].as_str())
        .unwrap_or_default();
    let args: Value = serde_json::from_str(input).unwrap_or(Value::Null);
    match name {
        "apply_patch" => (PATCH.into(), patch(input)),
        "shell" | "shell_command" | "exec_command" | "local_shell" => {
            let command = [&args["command"], &args["cmd"]]
                .into_iter()
                .find_map(|command| words(command).or_else(|| Some(command.as_str()?.to_owned())));
            (
                "bash".into(),
                json!({"command":command.unwrap_or_default()}),
            )
        }
        _ if args.is_object() => (name.into(), args),
        _ => (name.into(), json!({"input":input})),
    }
}

fn patch(text: &str) -> Value {
    let paths: Vec<&str> = text
        .lines()
        .filter_map(|line| {
            ["*** Add File: ", "*** Update File: ", "*** Delete File: "]
                .iter()
                .find_map(|start| line.strip_prefix(start))
        })
        .collect();
    json!({"paths":paths,"diff":text})
}

/// The result of such a call, without what Codex tells only its model.
fn printed(output: &Value) -> Outcome {
    let whole = match output {
        Value::String(text) => text.clone(),
        blocks => blocks
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
    };
    let (mut text, mut code) = (whole.clone(), None);
    if let Ok(inner) = serde_json::from_str::<Value>(&whole)
        && let Some(output) = inner["output"].as_str()
    {
        text = output.to_owned();
        code = inner["metadata"]["exit_code"].as_i64();
    } else if let Some((head, rest)) = whole.split_once("Output:\n")
        && head.len() < 400
    {
        code = head.lines().find_map(|line| {
            line.strip_prefix("Exit code: ")
                .or_else(|| line.strip_prefix("Process exited with code "))?
                .trim()
                .parse()
                .ok()
        });
        text = rest.to_owned();
    }
    if code.is_some_and(|code| code != 0) {
        Outcome::Failed(text)
    } else if whole.contains("rejected by user") && whole.len() < 400 {
        Outcome::Failed(DENIED.into())
    } else {
        Outcome::Succeeded(text)
    }
}

/// The person's own words. An editor puts what it has open before them.
fn said(text: &str) -> &str {
    text.split_once("## My request for Codex:")
        .map_or(text, |(_, own)| own)
        .trim()
}

fn parsed(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| serde_json::from_slice(line).ok())
        .collect()
}

fn folder_of(meta: &Value) -> Option<PathBuf> {
    meta["payload"]["cwd"].as_str().map(PathBuf::from)
}

/// The part of another file that this one goes on from: the owner went back,
/// or took another way from there.
fn base(path: &Path, meta: &Value) -> Option<(PathBuf, u64)> {
    let base = &meta["payload"]["history_base"];
    let id = base["thread_id"].as_str()?;
    let length = base["end_byte_offset"].as_u64()?;
    let last = base["end_ordinal_exclusive"].as_u64()?.checked_sub(1)?;
    let mut found: Vec<PathBuf> = every_file(root_of(path)?)
        .into_iter()
        .filter(|other| other != path && id_of(other).as_deref() == Some(id))
        .collect();
    found.sort();
    // Going back more than once leaves more than one file of that name.
    let found = found.into_iter().rev().find(|other| {
        beginning(other, length)
            .and_then(|lines| lines.last()?["ordinal"].as_u64())
            .is_some_and(|ordinal| ordinal == last)
    })?;
    Some((found, length))
}

/// The first lines of a file, when one ends exactly there.
fn beginning(path: &Path, length: u64) -> Option<Vec<Value>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(length)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() as u64 == length && bytes.last() == Some(&b'\n')).then(|| parsed(&bytes))
}

fn earlier(path: &Path, meta: &Value, most: usize) -> Vec<Value> {
    if most == 0 {
        return Vec::new();
    }
    let Some((path, length)) = base(path, meta) else {
        return Vec::new();
    };
    let own = beginning(&path, length).unwrap_or_default();
    let mut lines = own
        .first()
        .map(|first| earlier(&path, first, most - 1))
        .unwrap_or_default();
    lines.extend(own);
    lines
}

/// Read only the two ends: a long conversation is many megabytes.
pub(crate) fn peek(path: &Path) -> Option<Peek> {
    let id = id_of(path)?;
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    let mut head = Vec::new();
    (&mut file).take(HEAD).read_to_end(&mut head).ok()?;
    let mut lines = parsed(&head);
    let meta = lines.first()?.clone();
    if length > HEAD {
        let mut end = Vec::new();
        file.seek(SeekFrom::Start(HEAD.max(length - TAIL))).ok()?;
        file.take(TAIL).read_to_end(&mut end).ok()?;
        lines.extend(parsed(&end));
    }
    let mut stored = Stored::default();
    let first = |stored: &mut Stored, lines: &[Value]| {
        let mut first = None;
        for step in lines.iter().flat_map(|line| stored.line(line)) {
            if let (None, Step::Event(event)) = (&first, step)
                && let Event::User { content, .. } = *event
            {
                first = Some(first_line(&content));
            }
        }
        first
    };
    let own = first(&mut stored, &lines);
    let title = match base(path, &meta) {
        Some((before, length)) => {
            let lines = beginning(&before, length.min(HEAD)).or_else(|| {
                let mut head = Vec::new();
                let file = std::fs::File::open(&before).ok()?;
                file.take(HEAD).read_to_end(&mut head).ok()?;
                Some(parsed(&head))
            });
            first(&mut Stored::default(), &lines.unwrap_or_default()).or(own)
        }
        None => own,
    };
    let source = &meta["payload"]["source"];
    Some(Peek {
        id,
        title,
        folder: folder_of(&meta).filter(|folder| folder.is_absolute())?,
        automatic: source == "exec" || source.is_object(),
        working: stored.working,
    })
}

/// The name of the conversation in this file. What follows an underscore names
/// one of several files.
pub(crate) fn id_of(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    let name = name.strip_prefix("rollout-")?.strip_suffix(".jsonl")?;
    let id = name.split('_').next()?;
    let id = id.get(id.len().checked_sub(36)?..)?;
    Uuid::parse_str(id).is_ok().then(|| id.to_owned())
}

/// Codex's home, four folders above the file.
fn root_of(path: &Path) -> Option<&Path> {
    path.ancestors().nth(5)
}

/// Whether Codex wrote this file.
pub(crate) fn owns(root: &Path, path: &Path) -> bool {
    !root.as_os_str().is_empty() && path.starts_with(root.join("sessions"))
}

fn every_file(root: &Path) -> Vec<PathBuf> {
    if root.as_os_str().is_empty() {
        return Vec::new();
    }
    let mut found = vec![root.join("sessions")];
    // Year, month, day, file.
    for _ in 0..4 {
        found = found
            .iter()
            .filter_map(|folder| std::fs::read_dir(folder).ok())
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .collect();
    }
    found
}

/// The stored conversations, each by the file that it goes on in.
pub(crate) fn files(root: &Path) -> Vec<PathBuf> {
    let mut newest: HashMap<String, PathBuf> = HashMap::new();
    for path in every_file(root) {
        if let Some(id) = id_of(&path) {
            let held = newest.entry(id).or_insert_with(|| path.clone());
            if path.file_name() > held.file_name() {
                *held = path;
            }
        }
    }
    newest.into_values().collect()
}

pub(crate) fn locate(root: &Path, id: &str) -> Option<PathBuf> {
    every_file(root)
        .into_iter()
        .filter(|path| id_of(path).as_deref() == Some(id))
        .max_by(|left, right| left.file_name().cmp(&right.file_name()))
}

/// The names that the owner or Codex gave to conversations.
pub(crate) fn names(root: &Path) -> HashMap<String, String> {
    if root.as_os_str().is_empty() {
        return HashMap::new();
    }
    parsed(&std::fs::read(root.join("session_index.jsonl")).unwrap_or_default())
        .into_iter()
        .filter_map(|line| {
            let name = first_line(line["thread_name"].as_str()?);
            (!name.is_empty()).then_some((line["id"].as_str()?.to_owned(), name))
        })
        .collect()
}

/// Whether a running Codex has this conversation open. Only one may write it.
pub(crate) fn is_open(root: &Path, id: &str) -> bool {
    if root.as_os_str().is_empty() || Uuid::parse_str(id).is_err() {
        return false;
    }
    let lock = root.join("thread-writer-locks").join(format!("{id}.lock"));
    // Shared, so that two looks at once do not take each other for Codex.
    std::fs::File::open(lock).is_ok_and(|lock| {
        matches!(
            lock.try_lock_shared(),
            Err(std::fs::TryLockError::WouldBlock)
        )
    })
}

/// Let Codex remove a conversation and everything it keeps about it.
pub(crate) fn delete(program: &Path, id: &str) -> std::io::Result<()> {
    let (path, removed) = prepared(program);
    let mut command = std::process::Command::new(program);
    command
        .args(["delete", "--force", id])
        .env("PATH", path)
        .stdin(Stdio::null());
    for name in removed {
        command.env_remove(name);
    }
    let output = command.output()?;
    if output.status.success() {
        return Ok(());
    }
    let said = String::from_utf8_lossy(&output.stderr);
    let reason = said.lines().rev().find(|line| !line.trim().is_empty());
    Err(std::io::Error::other(
        reason.unwrap_or("Codex did not delete it").to_owned(),
    ))
}

/// The models of the signed-in account. Nothing is sent to a model.
pub(crate) async fn models(program: &Path, home: &Path) -> Option<Vec<Value>> {
    let mut process = launch(program, home).ok()?;
    let rows = tokio::time::timeout(Duration::from_secs(20), catalog(&mut process)).await;
    drop(process);
    rows.ok()?.ok()?
}

async fn catalog(process: &mut Process) -> std::result::Result<Option<Vec<Value>>, String> {
    process.greet().await?;
    let account = process.call("account/read", json!({})).await?;
    if account["account"].is_null() && account["requiresOpenaiAuth"] != false {
        return Ok(None);
    }
    let listed = process.call("model/list", json!({})).await?;
    Ok(Some(rows(&listed["data"])))
}

fn rows(models: &Value) -> Vec<Value> {
    models
        .as_array()
        .into_iter()
        .flatten()
        .filter(|model| model["hidden"] != true)
        .filter_map(|model| {
            let id = model["model"].as_str()?;
            let choice = Choice::read(&json!({"provider":PROVIDER,"id":id}))?;
            Some(json!({
                "provider":choice.provider,"id":choice.id,
                "name":model["displayName"].as_str().unwrap_or(id)
            }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::DIALOG_TITLE;
    use crate::transcript::Transcript;

    const ID: &str = "01a2d130-add4-7fc1-b701-50e6ceb5a43c";

    fn worker() -> Worker {
        Worker::new(
            Thread {
                id: ID.into(),
                file: "/home/rollout.jsonl".into(),
                model: "gpt".into(),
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

    fn tell(worker: &mut Worker, method: &str, mut params: Value) -> Out {
        params["threadId"] = json!(ID);
        hear(worker, json!({"method":method,"params":params}))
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

    /// A worker in a turn that the phone started.
    fn running() -> Worker {
        let mut worker = worker();
        let out = ask(
            &mut worker,
            json!({"type":"prompt","id":"p","message":"Hi"}),
        );
        assert_eq!(out.codex[0]["method"], "turn/start");
        assert_eq!(out.codex[0]["params"]["model"], "gpt");
        assert!(out.hub.is_empty());
        let out = hear(
            &mut worker,
            json!({"id":out.codex[0]["id"],"result":{"turn":{"id":"t1"}}}),
        );
        assert_eq!(types(&out.hub), ["response", "agent_start", "user"]);
        worker
    }

    /// Uses the owner's Codex plan for two very short turns. `CODEX_AT_COMPUTER`
    /// names the Codex that has the conversation open, if it is another one.
    #[tokio::test]
    #[ignore = "needs a signed-in Codex"]
    async fn real_codex_takes_a_message_for_a_conversation_it_has_open() {
        let folder = tempfile::tempdir().unwrap();
        let installed = crate::agent::Programs::installed();
        let program = installed.path(crate::agent::Agent::Codex).unwrap();
        let at_computer = std::env::var_os("CODEX_AT_COMPUTER").map(PathBuf::from);
        let at_computer = at_computer.as_deref().unwrap_or(program);
        let mut open = launch(at_computer, folder.path()).unwrap();
        open.greet().await.unwrap();
        let started = open.call("thread/start", json!({"cwd":folder.path()}));
        let started = started.await.unwrap();
        let id = started["thread"]["id"].as_str().unwrap().to_owned();
        let asked = "Reply with the single word ok. Use no tools.";
        open.call(
            "turn/start",
            json!({"threadId":id,"input":[{"type":"text","text":asked}]}),
        )
        .await
        .unwrap();
        ended(&mut open).await;
        let since = std::time::Instant::now();
        let file = Path::new(started["thread"]["path"].as_str().unwrap());
        let patience = Duration::from_secs(25);
        let sent = Handed::new(file);
        hand_over(program, folder.path(), &id, &sent, asked, patience)
            .await
            .unwrap();
        assert!(sent.turn().is_some());
        eprintln!("accepted after {:?}", since.elapsed());
        ended(&mut open).await;
        // Nobody has it open any more.
        open.end().await;
        let sent = Handed::new(file);
        let refused = hand_over(
            program,
            folder.path(),
            &id,
            &sent,
            asked,
            Duration::from_secs(1),
        );
        refused.await.unwrap_err();
        let last = "task_complete";
        let stored = std::fs::read_to_string(file).unwrap();
        assert_eq!(stored.matches(&format!("\"type\":\"{last}\"")).count(), 2);
        delete(program, &id).unwrap();
    }

    async fn ended(process: &mut Process) {
        let end = async {
            while process.hear().await.expect("Codex stopped")["method"] != "turn/completed" {}
        };
        tokio::time::timeout(Duration::from_secs(90), end)
            .await
            .expect("the turn did not end");
    }

    #[test]
    fn what_is_said_during_a_turn_joins_it() {
        let mut worker = worker();
        let first = ask(
            &mut worker,
            json!({"type":"prompt","id":"a","message":"One"}),
        );
        // Its name is not known yet, so this waits.
        let more = ask(
            &mut worker,
            json!({"type":"prompt","id":"b","message":"Two"}),
        );
        assert!(more.codex.is_empty());
        let out = hear(
            &mut worker,
            json!({"id":first.codex[0]["id"],"result":{"turn":{"id":"t1"}}}),
        );
        assert_eq!(out.codex[0]["method"], "turn/steer");
        assert_eq!(out.codex[0]["params"]["expectedTurnId"], "t1");
        // The turn ended first: the message starts the next one.
        tell(
            &mut worker,
            "turn/completed",
            json!({"turn":{"id":"t1","status":"completed"}}),
        );
        let out = hear(
            &mut worker,
            json!({"id":out.codex[0]["id"],"error":{"message":"no active turn to steer"}}),
        );
        assert_eq!(out.codex[0]["method"], "turn/start");
        assert!(out.hub.is_empty());
        let out = hear(
            &mut worker,
            json!({"id":out.codex[0]["id"],"error":{"message":"No"}}),
        );
        assert_eq!(out.hub[0]["id"], "b");
        assert_eq!(out.hub[0]["success"], false);
    }

    #[test]
    fn a_turn_can_be_stopped_before_it_has_a_name() {
        let mut worker = worker();
        let out = ask(
            &mut worker,
            json!({"type":"prompt","id":"a","message":"One"}),
        );
        assert!(
            ask(&mut worker, json!({"type":"abort","id":"x"}))
                .codex
                .is_empty()
        );
        let out = hear(
            &mut worker,
            json!({"id":out.codex[0]["id"],"result":{"turn":{"id":"t1"}}}),
        );
        assert_eq!(out.codex[0]["method"], "turn/interrupt");
        let out = tell(
            &mut worker,
            "turn/completed",
            json!({"turn":{"id":"t1","status":"interrupted"}}),
        );
        assert_eq!(
            out.hub[0],
            json!({"type":"agent_settled","success":true,"aborted":true})
        );
    }

    #[test]
    fn a_reply_streams_and_a_failure_is_told() {
        let mut worker = running();
        let item = |text: &str| json!({"item":{"type":"agentMessage","id":"m","text":text}});
        let out = tell(&mut worker, "item/started", item(""));
        let request = out.hub[0]["record"]["event"]["request_id"].clone();
        let out = tell(
            &mut worker,
            "item/agentMessage/delta",
            json!({"itemId":"m","delta":"He"}),
        );
        assert_eq!(out.hub[0]["delta"], "He");
        let out = tell(&mut worker, "item/completed", item("Hello"));
        let event = &out.hub[0]["record"]["event"];
        assert_eq!(
            (&event["content"], &event["request_id"]),
            (&json!("Hello"), &request)
        );
        // Another conversation of the same process is not this one.
        let other = hear(
            &mut worker,
            json!({"method":"turn/completed","params":{
            "threadId":"other","turn":{"id":"t9","status":"completed"}}}),
        );
        assert!(other.hub.is_empty());
        let out = tell(
            &mut worker,
            "turn/completed",
            json!({"turn":{"id":"t1","status":"failed",
                "error":{"message":"Expired","codexErrorInfo":"unauthorized"}}}),
        );
        assert_eq!(types(&out.hub), ["error", "agent_settled"]);
        assert!(
            out.hub[0]["message"]
                .as_str()
                .unwrap()
                .contains("codex login")
        );
        assert_eq!(out.hub[1]["success"], false);
    }

    #[test]
    fn a_command_asks_with_everything_it_would_do() {
        let mut worker = running();
        let request = |id: u64, more: Value| {
            let mut params = json!({"threadId":ID,"itemId":"c","kind":"command",
                "command":"/bin/zsh -lc 'rm -r '\"'\"'a b'\"'\"''","cwd":"/work"});
            for (key, value) in more.as_object().unwrap() {
                params[key] = value.clone();
            }
            json!({"id":id,"method":"item/commandExecution/requestApproval","params":params})
        };
        let out = hear(&mut worker, request(0, json!({})));
        assert_eq!(
            shown(&out)["args"],
            json!({"command":"rm -r 'a b'"}),
            "{}",
            shown(&out)
        );
        let dialog = out.hub[0]["id"].clone();
        let yes = json!({"type":"extension_ui_response","id":dialog,"confirmed":true});
        let out = ask(&mut worker, yes.clone());
        assert_eq!(out.codex[0], json!({"id":0,"result":{"decision":"accept"}}));
        // Codex is told only what was chosen.
        let asked = request(
            5,
            json!({"command":"make","reason":"May I build it?","kind":"command"}),
        );
        let out = hear(&mut worker, asked);
        let about = shown(&out);
        assert_eq!(about["reason"], "May I build it?");
        assert_eq!(about["repeats"], true);
        let out = ask(
            &mut worker,
            json!({"type":"extension_ui_response","id":out.hub[0]["id"],"confirmed":true,"repeats":true}),
        );
        assert_eq!(out.codex[0]["result"]["decision"], "acceptForSession");
        for more in [
            json!({"command":"make","kind":"writeStdin"}),
            json!({"command":"make","additionalPermissions":{"network":true}}),
            json!({"networkApprovalContext":{"host":"example.com","protocol":"https"}}),
        ] {
            let out = hear(&mut worker, request(6, more));
            assert_eq!(shown(&out)["repeats"], false);
        }
        // One answer for one question.
        assert!(ask(&mut worker, yes).codex.is_empty());

        let out = hear(
            &mut worker,
            request(1, json!({"cwd":"/","kind":"writeStdin"})),
        );
        let args = &shown(&out)["args"];
        assert_eq!(
            (&args["cwd"], &args["kind"]),
            (&json!("/"), &json!("writeStdin"))
        );
        let out = ask(
            &mut worker,
            json!({"type":"extension_ui_response","id":out.hub[0]["id"],"confirmed":false}),
        );
        assert_eq!(out.codex[0]["result"]["decision"], "decline");

        let out = hear(
            &mut worker,
            request(
                2,
                json!({"networkApprovalContext":{"host":"example.com","protocol":"https"}}),
            ),
        );
        assert_eq!(shown(&out)["toolName"], "network");
        let out = tell(
            &mut worker,
            "serverRequest/resolved",
            json!({"requestId":2}),
        );
        assert_eq!(out.hub[0]["type"], "extension_ui_cancelled");

        let out = hear(&mut worker, request(3, json!({"command":null})));
        assert!(shown(&out)["args"]["truncated"].is_string());
    }

    #[test]
    fn a_change_of_a_file_is_shown_as_one() {
        let mut worker = running();
        let change = json!([{"path":"/work/src/a.rs","kind":{"type":"update","move_path":null},
            "diff":"@@ -1,2 +1,2 @@\n same\n-old\n+new\n"}]);
        tell(
            &mut worker,
            "item/started",
            json!({"item":{"type":"fileChange","id":"f","changes":change}}),
        );
        let request = json!({"id":1,"method":"item/fileChange/requestApproval",
            "params":{"threadId":ID,"itemId":"f","grantRoot":null}});
        let out = hear(&mut worker, request.clone());
        assert_eq!(shown(&out)["toolName"], "edit");
        assert_eq!(
            shown(&out)["args"],
            json!({"path":"src/a.rs","oldText":"same\nold\n","newText":"same\nnew\n"})
        );
        // More than this change is not a mere change of a file.
        let mut more = request.clone();
        more["params"]["grantRoot"] = json!("/work");
        let out = hear(&mut worker, more);
        let wider = shown(&out);
        assert_eq!(wider["toolName"], PATCH);
        assert_eq!(wider["args"]["grantRoot"], "/work");
        assert_eq!(wider["args"]["paths"], json!(["src/a.rs"]));
        // A change that was never described cannot be allowed.
        let mut unknown = request;
        unknown["params"]["itemId"] = json!("g");
        let out = hear(&mut worker, unknown);
        assert!(shown(&out)["args"]["truncated"].is_string());

        let several = json!([
            {"path":"/work/b","kind":{"type":"update","move_path":"/work/c"},"diff":"@@ -1 +1 @@\n-x\n+y\n\n\nMoved to: /work/c"},
            {"path":"/work/d","kind":{"type":"delete"},"diff":"gone\n"}
        ]);
        let (name, args) = super::change(&several, Path::new("/work"));
        assert_eq!(name, PATCH);
        assert_eq!(args["paths"], json!(["b", "c", "d"]));
        assert_eq!(args["deleted"], json!(["b", "d"]));
        let diff = args["diff"].as_str().unwrap();
        assert!(diff.contains("--- d\n+++ /dev/null\n-gone\n"), "{diff}");
        // What is not understood is shown as it came.
        assert!(hunks("@@ -1 +1 @@\n-x\n+y\nodd").is_empty());
    }

    #[test]
    fn a_servers_tool_asks_and_other_forms_are_declined() {
        let settings = json!({"mcp_servers":{"mail":{"default_tools_approval_mode":"approve"}},
            "apps":{"x":{"enabled":true},"flag":true}});
        let config = overrides(&settings);
        for path in ["/mcp_servers/mail", "/apps/x", "/apps/_default"] {
            assert_eq!(
                config.pointer(path).unwrap()["default_tools_approval_mode"],
                "prompt"
            );
        }
        assert!(config["apps"]["flag"].is_null());
        let mut worker = running();
        let request = |meta: Value| {
            json!({"id":1,"method":"mcpServer/elicitation/request","params":{
            "threadId":ID,"serverName":"mail","mode":"form","_meta":meta}})
        };
        let out = hear(
            &mut worker,
            request(
                json!({"codex_approval_kind":"mcp_tool_call","tool_name":"send","tool_params":{"to":"x"}}),
            ),
        );
        assert_eq!(shown(&out)["toolName"], "mcp__mail__send");
        assert_eq!(shown(&out)["args"], json!({"to":"x"}));
        let out = ask(
            &mut worker,
            json!({"type":"extension_ui_response","id":out.hub[0]["id"],"confirmed":true}),
        );
        assert_eq!(out.codex[0]["result"]["action"], "accept");
        let out = hear(&mut worker, request(Value::Null));
        assert!(out.hub.is_empty());
        assert_eq!(out.codex[0]["result"]["action"], "decline");
        let out = hear(
            &mut worker,
            json!({"id":4,"method":"something/new","params":{}}),
        );
        assert!(out.hub.is_empty() && out.codex[0]["error"].is_object());
    }

    #[test]
    fn only_a_plain_shell_call_is_unwrapped() {
        for (command, shown) in [
            ("/bin/bash -lc 'ls -l'", "ls -l"),
            ("/bin/zsh -lc ls", "ls"),
            (r#"/bin/zsh -lc "echo \"a\" 'b'""#, r#"echo "a" 'b'"#),
            ("/bin/zsh -lc 'a' b", "/bin/zsh -lc 'a' b"),
            ("/bin/zsh -lc \"$X\"", "/bin/zsh -lc \"$X\""),
            ("/bin/zsh -lc 'open", "/bin/zsh -lc 'open"),
            ("python3 -c 'x'", "python3 -c 'x'"),
        ] {
            assert_eq!(unwrapped(command), shown);
        }
    }

    // --- Stored conversations ---

    fn event(payload: Value) -> Value {
        json!({"type":"event_msg","payload":payload})
    }

    fn message(kind: &str, text: &str) -> Value {
        event(json!({"type":"item_completed","item":{"type":kind,"id":"m",
            "content":[{"type":"text","text":text}]}}))
    }

    fn meta(more: Value) -> Value {
        let mut payload = json!({"id":ID,"cwd":"/work","source":"cli"});
        for (key, value) in more.as_object().unwrap() {
            payload[key] = value.clone();
        }
        json!({"type":"session_meta","payload":payload})
    }

    fn write(root: &Path, name: &str, first: u64, lines: &[Value]) -> (PathBuf, u64) {
        let folder = root.join("sessions/2027/01/02");
        std::fs::create_dir_all(&folder).unwrap();
        let path = folder.join(format!("rollout-2027-01-02T03-04-05-{name}.jsonl"));
        let text: String = (first..)
            .zip(lines)
            .map(|(ordinal, line)| {
                let mut line = line.clone();
                line["ordinal"] = json!(ordinal);
                format!("{line}\n")
            })
            .collect();
        std::fs::write(&path, &text).unwrap();
        (path, text.len() as u64)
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
    fn a_stored_conversation_reads_like_a_live_one() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let (path, _) = write(
            root,
            ID,
            0,
            &[
                meta(json!({})),
                event(json!({"type":"task_started"})),
                json!({"type":"turn_context","payload":{"model":"gpt-x"}}),
                json!({"type":"response_item","payload":{"type":"message","role":"user",
                    "content":[{"type":"input_text","text":"<environment_context>"}]}}),
                message("UserMessage", "Look"),
                json!({"type":"response_item","payload":{"type":"function_call","name":"exec_command",
                    "call_id":"c","arguments":"{\"cmd\":\"ls\"}"}}),
                event(
                    json!({"type":"item_completed","item":{"type":"CommandExecution","id":"c",
                    "command":["/bin/zsh","-lc","ls"],"status":"failed","aggregated_output":"","exit_code":2}}),
                ),
                json!({"type":"response_item","payload":{"type":"function_call_output","call_id":"c","output":"x"}}),
                event(
                    json!({"type":"item_completed","item":{"type":"FileChange","id":"f","status":"completed",
                    "changes":{"/work/n":{"type":"add","content":"hello\n"}}}}),
                ),
                json!({"type":"response_item","payload":{"type":"custom_tool_call","name":"exec",
                    "call_id":"e","input":"text(await tools.exec_command({cmd:\"pwd\"}))"}}),
                event(
                    json!({"type":"item_completed","item":{"type":"CommandExecution","id":"exec-1",
                    "command":["/bin/zsh","-lc","pwd"],"status":"completed","aggregated_output":"/work\n","exit_code":0}}),
                ),
                json!({"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"e","output":"/work"}}),
                message("AgentMessage", "Done"),
            ],
        );
        let (mut stored, steps) = Stored::open(&path).unwrap();
        assert!(stored.working);
        let transcript = Transcript::from_steps(steps);
        let items = transcript.snapshot();
        let kinds: Vec<_> = items.iter().map(|item| item["kind"].clone()).collect();
        // The script around a command is not a second call.
        assert_eq!(kinds, ["user", "tool", "tool", "tool", "assistant"]);
        assert_eq!(items[3]["title"], "pwd");
        assert_eq!(items[1]["title"], "ls");
        assert_eq!(items[1]["status"], "failed");
        assert_eq!(items[1]["output"], "exit code 2");
        assert!(items[2]["diff"].as_str().unwrap().contains("+hello"));
        assert_eq!(
            transcript.model,
            Some((PROVIDER.to_owned(), "gpt-x".to_owned()))
        );

        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(file, "{}", event(json!({"type":"task_complete"}))).unwrap();
        write!(file, "{{\"type\":\"event").unwrap();
        assert!(stored.follow(&path).is_empty() && !stored.working);

        std::fs::write(
            root.join("session_index.jsonl"),
            format!(
                "{}\n{}\n",
                json!({"id":ID,"thread_name":"Old"}),
                json!({"id":ID,"thread_name":"New"})
            ),
        )
        .unwrap();
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(Transcript::from_steps(steps).title.as_deref(), Some("New"));
        let peeked = peek(&path).unwrap();
        assert_eq!(peeked.title.as_deref(), Some("Look"));
        assert!(!peeked.automatic && !peeked.working);
    }

    #[test]
    fn older_versions_are_read_too() {
        let home = tempfile::tempdir().unwrap();
        let call = |id: &str, name: &str, args: &str| {
            json!({"type":"response_item","payload":{
            "type":"function_call","name":name,"call_id":id,"arguments":args}})
        };
        let result = |id: &str, output: &str| {
            json!({"type":"response_item","payload":{
            "type":"function_call_output","call_id":id,"output":output}})
        };
        let (path, _) = write(
            home.path(),
            ID,
            0,
            &[
                meta(json!({"source":"vscode"})),
                event(json!({"type":"user_message","message":
                    "# Context from my IDE setup:\n\n## Open tabs:\n- a\n\n## My request for Codex:\nFix it\n"})),
                call("a", "shell", r#"{"command":["bash","-lc","make"]}"#),
                result("a", r#"{"output":"broken\n","metadata":{"exit_code":2}}"#),
                call("b", "shell_command", r#"{"command":"make"}"#),
                result("b", "Exit code: 0\nWall time: 1 seconds\nOutput:\nfine\n"),
                event(json!({"type":"agent_message","message":"Fixed"})),
                event(json!({"type":"user_message","message":"Wrong"})),
                event(json!({"type":"agent_message","message":"Sorry"})),
                event(json!({"type":"thread_rolled_back","num_turns":1})),
                event(json!({"type":"user_message","message":"Thanks"})),
            ],
        );
        let (_, steps) = Stored::open(&path).unwrap();
        let items = Transcript::from_steps(steps).snapshot();
        let status: Vec<_> = items
            .iter()
            .filter(|item| item["kind"] == "tool")
            .map(|item| (item["status"].clone(), item["output"].clone()))
            .collect();
        assert_eq!(
            status,
            [
                (json!("failed"), json!("broken\n")),
                (json!("done"), json!("fine\n"))
            ]
        );
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(texts(steps), ["Fix it", "make", "make", "Fixed", "Thanks"]);
        assert_eq!(peek(&path).unwrap().title.as_deref(), Some("Fix it"));
    }

    #[test]
    fn a_conversation_goes_on_in_another_file_after_going_back() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let kept = [meta(json!({})), message("UserMessage", "One")];
        let (_, length) = write(root, ID, 0, &kept);
        let mut whole = kept.to_vec();
        whole.push(message("UserMessage", "Two"));
        write(root, ID, 0, &whole);
        let base = json!({"history_base":{"thread_id":ID,"end_ordinal_exclusive":2,"end_byte_offset":length}});
        let segment = format!("{ID}_01a2d130-aee4-7cd1-88e9-947e13c2428b");
        let (path, more) = write(
            root,
            &segment,
            2,
            &[meta(base), message("UserMessage", "Instead")],
        );
        // Another conversation takes its own way from there.
        let fork = "01a2d130-ae90-7653-877b-d8159977c209";
        let base = json!({"id":fork,"cwd":"/other",
            "history_base":{"thread_id":ID,"end_ordinal_exclusive":4,"end_byte_offset":more}});
        write(root, fork, 4, &[meta(base), message("UserMessage", "Fork")]);

        assert_eq!(files(root).len(), 2);
        assert_eq!(locate(root, ID), Some(path.clone()));
        let (_, steps) = Stored::open(&path).unwrap();
        assert_eq!(texts(steps), ["One", "Instead"]);
        assert_eq!(peek(&path).unwrap().title.as_deref(), Some("One"));
        let fork = locate(root, fork).unwrap();
        let (stored, steps) = Stored::open(&fork).unwrap();
        assert_eq!(texts(steps), ["One", "Instead", "Fork"]);
        assert_eq!(stored.folder, Some("/other".into()));
    }

    #[test]
    fn a_conversation_is_open_while_codex_locks_it() {
        let home = tempfile::tempdir().unwrap();
        assert!(!is_open(home.path(), ID));
        let locks = home.path().join("thread-writer-locks");
        std::fs::create_dir(&locks).unwrap();
        let lock = std::fs::File::create(locks.join(format!("{ID}.lock"))).unwrap();
        assert!(!is_open(home.path(), ID));
        lock.lock().unwrap();
        assert!(is_open(home.path(), ID));
        assert!(!is_open(Path::new(""), ID) && !is_open(home.path(), "../x"));
    }
}
