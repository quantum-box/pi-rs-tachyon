//! The other coding agents on this computer that a phone can use beside pi-rs.
//! The owner installed each and signed in to it; `claude` and `codex` only
//! translate what they say.
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use pi_rs_core::{Error, Result};
use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;

use crate::claude::{self, Step};
use crate::codex;
use crate::session::Start;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Agent {
    Claude,
    Codex,
}

impl Agent {
    /// The one whose models have this provider.
    pub fn of(provider: &str) -> Option<Self> {
        [Self::Claude, Self::Codex]
            .into_iter()
            .find(|agent| agent.provider() == provider)
    }

    /// The provider that the phone is shown for its models.
    pub fn provider(self) -> &'static str {
        match self {
            Self::Claude => claude::PROVIDER,
            Self::Codex => codex::PROVIDER,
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
        }
    }

    pub fn login(self) -> &'static str {
        match self {
            Self::Claude => "コンピュータで Claude Code にログインしてください: claude auth login",
            Self::Codex => "コンピュータで Codex にログインしてください: codex login",
        }
    }

    /// Where the phone's choices for its conversations are kept.
    pub fn directory(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }
}

/// The installed programs.
#[derive(Clone, Default)]
pub(crate) struct Programs {
    pub claude: Option<PathBuf>,
    pub codex: Option<PathBuf>,
}

impl Programs {
    pub fn installed() -> Self {
        Self {
            claude: claude::program(),
            codex: codex::program(),
        }
    }

    pub fn path(&self, agent: Agent) -> Result<&Path> {
        match agent {
            Agent::Claude => self.claude.as_deref(),
            Agent::Codex => self.codex.as_deref(),
        }
        .ok_or_else(|| Error::Config(format!("{} is not installed", agent.provider())))
    }

    /// The models of the signed-in account. `None` without one.
    pub async fn models(&self, agent: Agent, home: &Path) -> Option<Vec<Value>> {
        let program = self.path(agent).ok()?;
        match agent {
            Agent::Claude => claude::models(program, home).await,
            Agent::Codex => codex::models(program, home).await,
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
}

impl Roots {
    pub fn usual() -> Self {
        Self {
            claude: claude::root(),
            codex: codex::root(),
        }
    }

    /// Which agent wrote this file.
    pub fn owner(&self, path: &Path) -> Option<Agent> {
        if claude::owns(&self.claude, path) {
            Some(Agent::Claude)
        } else if codex::owns(&self.codex, path) {
            Some(Agent::Codex)
        } else {
            None
        }
    }

    pub fn files(&self, agent: Agent) -> Vec<PathBuf> {
        match agent {
            Agent::Claude => claude::files(&self.claude),
            Agent::Codex => codex::files(&self.codex),
        }
    }

    pub fn locate(&self, agent: Agent, id: &str) -> Option<PathBuf> {
        match agent {
            Agent::Claude => claude::locate(&self.claude, id),
            Agent::Codex => codex::locate(&self.codex, id),
        }
    }

    /// The conversations that are open at the computer.
    pub fn open(&self) -> Open<'_> {
        Open {
            claude: claude::open_sessions(&self.claude),
            codex: &self.codex,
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
        }
    }
}

pub(crate) struct Open<'a> {
    /// Whether each is at work.
    claude: HashMap<String, bool>,
    codex: &'a Path,
}

impl Open<'_> {
    pub fn has(&self, agent: Agent, id: &str) -> bool {
        match agent {
            Agent::Claude => self.claude.contains_key(id),
            Agent::Codex => codex::is_open(self.codex, id),
        }
    }

    /// `working` is what the conversation's file says about it.
    pub fn busy(&self, agent: Agent, id: &str, working: bool) -> Option<bool> {
        match agent {
            Agent::Claude => self.claude.get(id).copied(),
            Agent::Codex => self.has(agent, id).then_some(working),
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
}

impl Stored {
    pub fn new(agent: Agent) -> Self {
        match agent {
            Agent::Claude => Self::Claude(claude::Stored::default()),
            Agent::Codex => Self::Codex(codex::Stored::default()),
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
        })
    }

    pub fn agent(&self) -> Agent {
        match self {
            Self::Claude(_) => Agent::Claude,
            Self::Codex(_) => Agent::Codex,
        }
    }

    /// The conversation's name and its folder.
    pub fn place(&self, path: &Path) -> Option<(String, PathBuf)> {
        let (id, folder) = match self {
            Self::Claude(stored) => (path.file_stem()?.to_str()?.to_owned(), &stored.folder),
            Self::Codex(stored) => (codex::id_of(path)?, &stored.folder),
        };
        Some((id, folder.clone().filter(|folder| folder.is_absolute())?))
    }

    /// What was added since the last look.
    pub fn follow(&mut self, path: &Path) -> Vec<Step> {
        match self {
            Self::Claude(stored) => stored.follow(path),
            Self::Codex(stored) => stored.follow(path),
        }
    }

    pub fn working(&self) -> bool {
        match self {
            Self::Claude(_) => false,
            Self::Codex(stored) => stored.working,
        }
    }
}
