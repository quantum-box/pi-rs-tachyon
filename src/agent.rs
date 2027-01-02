//! The other coding agents on this computer that a phone can use beside pi-rs.
//! The owner installed each and signed in to it; `claude`, `codex` and
//! `antigravity` only translate what they say.
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use pi_rs_core::{Error, Event, Invocation, Outcome, Result, ToolCall};
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;
use uuid::Uuid;

use crate::claude::{self, Step};
use crate::hub::DIALOG_TITLE;
use crate::models::Choice;
use crate::session::Start;
use crate::{antigravity, codex};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Agent {
    Claude,
    Codex,
    Antigravity,
}

impl Agent {
    pub const ALL: [Self; 3] = [Self::Claude, Self::Codex, Self::Antigravity];

    /// The one whose models have this provider.
    pub fn of(provider: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|agent| agent.provider() == provider)
    }

    /// The provider that the phone is shown for its models.
    pub fn provider(self) -> &'static str {
        match self {
            Self::Claude => claude::PROVIDER,
            Self::Codex => codex::PROVIDER,
            Self::Antigravity => antigravity::PROVIDER,
        }
    }

    /// Phones show these texts as they are.
    pub fn open(self) -> &'static str {
        match self {
            Self::Claude => {
                "この会話はコンピュータの Claude Code で開いています。そちらを閉じてから送ってください。"
            }
            Self::Codex => {
                "この会話はコンピュータの Codex で開いています。そちらを閉じてから送ってください。"
            }
            Self::Antigravity => {
                "この会話はコンピュータの Antigravity で開いています。そちらを閉じてから送ってください。"
            }
        }
    }

    pub fn login(self) -> &'static str {
        match self {
            Self::Claude => {
                "コンピュータの Claude Code にサインインできていません。コンピュータのターミナルで claude auth login を実行し、サインインしてから、もう一度送ってください。"
            }
            Self::Codex => {
                "コンピュータの Codex にサインインできていません。コンピュータのターミナルで codex login を実行し、サインインしてから、もう一度送ってください。"
            }
            Self::Antigravity => {
                "コンピュータの Antigravity にサインインできていません。コンピュータのターミナルで agy login を実行し、サインインしてから、もう一度送ってください。"
            }
        }
    }

    /// Where the phone's choices for its conversations are kept.
    pub fn directory(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Antigravity => "antigravity",
        }
    }
}

/// The installed programs.
#[derive(Clone, Default)]
pub(crate) struct Programs {
    pub claude: Option<PathBuf>,
    pub codex: Option<PathBuf>,
    pub antigravity: Option<PathBuf>,
}

impl Programs {
    pub fn installed() -> Self {
        Self {
            claude: claude::program(),
            codex: codex::program(),
            antigravity: program("agy"),
        }
    }

    pub fn path(&self, agent: Agent) -> Result<&Path> {
        match agent {
            Agent::Claude => self.claude.as_deref(),
            Agent::Codex => self.codex.as_deref(),
            Agent::Antigravity => self.antigravity.as_deref(),
        }
        .ok_or_else(|| Error::Config(format!("{} is not installed", agent.provider())))
    }

    /// The models of the signed-in account. `None` without one.
    pub async fn models(&self, agent: Agent, home: &Path) -> Option<Vec<Value>> {
        let program = self.path(agent).ok()?;
        match agent {
            Agent::Claude => claude::models(program, home).await,
            Agent::Codex => codex::models(program, home).await,
            Agent::Antigravity => antigravity::models(program, home).await,
        }
    }
}

/// A program of the owner's. This process may have a shorter search path than
/// the owner's shell.
pub(crate) fn program(name: &str) -> Option<PathBuf> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    std::env::var_os("PATH")
        .iter()
        .flat_map(std::env::split_paths)
        .chain(home.iter().map(|home| home.join(".local/bin")))
        .chain(home.iter().map(|home| home.join(".local/share/mise/shims")))
        .chain(["/opt/homebrew/bin".into(), "/usr/local/bin".into()])
        .filter(|folder| folder.is_absolute())
        .map(|folder| folder.join(name))
        .find(|program| executable(program))
}

pub(crate) fn executable(program: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    program
        .metadata()
        .is_ok_and(|found| found.is_file() && found.permissions().mode() & 0o111 != 0)
}

/// Where the agents keep their conversations; empty without one.
#[derive(Clone, Default)]
pub(crate) struct Roots {
    pub claude: PathBuf,
    pub codex: PathBuf,
    pub antigravity: antigravity::Home,
}

impl Roots {
    pub fn usual() -> Self {
        Self {
            claude: claude::root(),
            codex: codex::root(),
            antigravity: antigravity::Home::usual(),
        }
    }

    /// Which agent wrote this file.
    pub fn owner(&self, path: &Path) -> Option<Agent> {
        if claude::owns(&self.claude, path) {
            Some(Agent::Claude)
        } else if codex::owns(&self.codex, path) {
            Some(Agent::Codex)
        } else if self.antigravity.owns(path) {
            Some(Agent::Antigravity)
        } else {
            None
        }
    }

    pub fn files(&self, agent: Agent) -> Vec<PathBuf> {
        match agent {
            Agent::Claude => claude::files(&self.claude),
            Agent::Codex => codex::files(&self.codex),
            Agent::Antigravity => self.antigravity.files(),
        }
    }

    pub fn locate(&self, agent: Agent, id: &str) -> Option<PathBuf> {
        match agent {
            Agent::Claude => claude::locate(&self.claude, id),
            Agent::Codex => codex::locate(&self.codex, id),
            Agent::Antigravity => self.antigravity.locate(id),
        }
    }

    /// The conversations that are open at the computer.
    pub fn open(&self) -> Open<'_> {
        Open {
            claude: claude::open_sessions(&self.claude),
            codex: &self.codex,
            antigravity: &self.antigravity,
            running: self.antigravity.running(),
        }
    }

    pub fn spawn(
        &self,
        agent: Agent,
        programs: &Programs,
        id: &str,
        folder: &Path,
        start: Start<'_>,
        lines: impl Fn(Option<Value>) + Send + Sync + 'static,
    ) -> Result<UnboundedSender<Value>> {
        let program = programs.path(agent)?;
        match agent {
            Agent::Claude => claude::spawn(program, &self.claude, id, folder, start, lines),
            Agent::Codex => codex::resume(program, id, folder, start, lines),
            Agent::Antigravity => {
                antigravity::resume(program, &self.antigravity, id, folder, start, lines)
            }
        }
    }

    /// Start a conversation that its agent names.
    pub async fn begin(
        &self,
        agent: Agent,
        program: &Path,
        folder: &Path,
        model: Option<&Choice>,
    ) -> std::result::Result<Begun, String> {
        match agent {
            Agent::Claude => Err("Claude Code does not name conversations".into()),
            Agent::Codex => codex::begin(program, folder, model).await.map(Begun::Codex),
            Agent::Antigravity => antigravity::begin(program, &self.antigravity, folder, model)
                .await
                .map(Begun::Antigravity),
        }
    }
}

/// A new conversation that its agent named, and its process.
pub(crate) enum Begun {
    Codex(codex::Begun),
    Antigravity(antigravity::Begun),
}

impl Begun {
    pub fn agent(&self) -> Agent {
        match self {
            Self::Codex(_) => Agent::Codex,
            Self::Antigravity(_) => Agent::Antigravity,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::Codex(begun) => begun.id(),
            Self::Antigravity(begun) => begun.id(),
        }
    }

    /// Takes the commands and reports the events of `pi --mode rpc`.
    pub fn drive(
        self,
        lines: impl Fn(Option<Value>) + Send + Sync + 'static,
    ) -> UnboundedSender<Value> {
        match self {
            Self::Codex(begun) => begun.drive(lines),
            Self::Antigravity(begun) => begun.drive(lines),
        }
    }
}

pub(crate) struct Open<'a> {
    /// Whether each is at work.
    claude: HashMap<String, bool>,
    codex: &'a Path,
    antigravity: &'a antigravity::Home,
    /// What Antigravity says is at work.
    running: HashSet<String>,
}

impl Open<'_> {
    pub fn has(&self, agent: Agent, id: &str) -> bool {
        match agent {
            Agent::Claude => self.claude.contains_key(id),
            Agent::Codex => codex::is_open(self.codex, id),
            Agent::Antigravity => self.antigravity.is_open(id),
        }
    }

    /// `working` is what the conversation's file says about it.
    pub fn busy(&self, agent: Agent, id: &str, working: bool) -> Option<bool> {
        match agent {
            Agent::Claude => self.claude.get(id).copied(),
            Agent::Codex => self.has(agent, id).then_some(working),
            Agent::Antigravity => self.has(agent, id).then(|| self.running.contains(id)),
        }
    }
}

/// What a list shows of a conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Peek {
    pub id: String,
    pub title: Option<String>,
    pub folder: PathBuf,
    /// Another program started it and nobody typed in it.
    pub automatic: bool,
    /// Its last run did not end, as far as the file tells.
    pub working: bool,
}

/// A stored conversation, and how far it was read.
pub(crate) enum Stored {
    Claude(claude::Stored),
    Codex(codex::Stored),
    Antigravity(antigravity::Stored),
}

impl Stored {
    pub fn new(agent: Agent) -> Self {
        match agent {
            Agent::Claude => Self::Claude(claude::Stored::default()),
            Agent::Codex => Self::Codex(codex::Stored::default()),
            Agent::Antigravity => Self::Antigravity(antigravity::Stored::default()),
        }
    }

    pub fn open(agent: Agent, path: &Path) -> Result<(Self, Vec<Step>)> {
        Ok(match agent {
            Agent::Claude => {
                let (stored, steps) = claude::Stored::open(path)?;
                (Self::Claude(stored), steps)
            }
            Agent::Codex => {
                let (stored, steps) = codex::Stored::open(path)?;
                (Self::Codex(stored), steps)
            }
            Agent::Antigravity => {
                let (stored, steps) = antigravity::Stored::open(path)?;
                (Self::Antigravity(stored), steps)
            }
        })
    }

    pub fn agent(&self) -> Agent {
        match self {
            Self::Claude(_) => Agent::Claude,
            Self::Codex(_) => Agent::Codex,
            Self::Antigravity(_) => Agent::Antigravity,
        }
    }

    /// The conversation's name and its folder.
    pub fn place(&self, path: &Path) -> Option<(String, PathBuf)> {
        let (id, folder) = match self {
            Self::Claude(stored) => (path.file_stem()?.to_str()?.to_owned(), &stored.folder),
            Self::Codex(stored) => (codex::id_of(path)?, &stored.folder),
            Self::Antigravity(stored) => (antigravity::id_of(path)?, &stored.folder),
        };
        Some((id, folder.clone().filter(|folder| folder.is_absolute())?))
    }

    /// What was added since the last look.
    pub fn follow(&mut self, path: &Path) -> Vec<Step> {
        match self {
            Self::Claude(stored) => stored.follow(path),
            Self::Codex(stored) => stored.follow(path),
            Self::Antigravity(stored) => stored.follow(path),
        }
    }

    pub fn working(&self) -> bool {
        match self {
            Self::Claude(_) | Self::Antigravity(_) => false,
            Self::Codex(stored) => stored.working,
        }
    }
}

// --- What their workers tell the hub, in the form of a pi-rs worker ---

/// The phone gets the arguments up to this size, or none of them.
const MAX_ARGUMENT_BYTES: usize = 256 * 1024;

pub(crate) fn record(event: &Event) -> Value {
    // The hub gives the record its place in the conversation.
    json!({"type":"record","record":{"version":1,"id":0,"parent":null,"event":event}})
}

pub(crate) fn response(id: &Value, data: Value) -> Value {
    json!({"type":"response","id":id,"success":true,"data":data})
}

pub(crate) fn notice(text: &str) -> Value {
    json!({"type":"extension_ui_request","id":"notice","method":"notify","message":text})
}

pub(crate) fn planned(operation_id: Uuid, id: &str, name: &str, args: &Value) -> Event {
    Event::Assistant {
        content: String::new(),
        request_id: None,
        invocations: vec![Invocation {
            operation_id,
            call: ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: args.to_string(),
            },
        }],
        usage: None,
    }
}

pub(crate) fn finished(operation_id: Uuid, outcome: Outcome) -> Event {
    Event::ToolFinished {
        operation_id,
        outcome,
        states: Default::default(),
    }
}

/// The path as the folder sees it.
pub(crate) fn short(path: &str, folder: &Path) -> String {
    Path::new(path)
        .strip_prefix(folder)
        .ok()
        .and_then(Path::to_str)
        .filter(|inner| !inner.is_empty())
        .unwrap_or(path)
        .to_owned()
}

/// What an agent adds to a question.
#[derive(Default)]
pub(crate) struct About {
    /// Why it wants to do this, in its own words.
    pub reason: Option<String>,
    /// It can go on without a question for the very same command.
    pub repeats: bool,
}

/// Arguments that a phone can show, or that there are too many.
pub(crate) fn shown(args: Value) -> Value {
    if args.to_string().len() > MAX_ARGUMENT_BYTES {
        json!({"truncated":"arguments are too large to display"})
    } else {
        args
    }
}

/// Ask the person whether a tool may run.
pub(crate) fn question(
    id: &str,
    operation: &Value,
    name: &str,
    args: Value,
    about: About,
) -> Value {
    let args = shown(args);
    json!({
        "type":"extension_ui_request","id":id,"method":"confirm","title":DIALOG_TITLE,
        "message":json!({
            "operationId":operation,"toolName":name,"args":args,
            "reason":about.reason,"repeats":about.repeats
        }).to_string()
    })
}
