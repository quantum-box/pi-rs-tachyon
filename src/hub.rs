//! The background process that answers this Mac's paired phones.
//!
//! One task owns all state, so an answer, a repeated request and the action
//! they cause are handled one after the other.
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};

use crate::account::Account;
use crate::agent::{self, Agent, Programs, Roots, Stored};
use crate::approval::{self, Decision};
use crate::bot::{self, Bot};
use crate::cipher::{Channel, Handshake, Join};
use crate::codex;
use crate::codex_hook;
use crate::gate::{Gate, Mode};
use crate::here::{self, Offer};
use crate::jobs::{self, Jobs};
use crate::mcp_app;
use crate::models::{self, Choice};
use crate::notices::{self, Notice, Notices, session_ref};
use crate::power;
use crate::questions::{self, Question};
use crate::relay::{Ended, Heard, Said};
use crate::repository;
use crate::review::{self, Scope, Verdict};
use crate::rules::{Command, Rules};
use crate::session::{self, Driver, Live, NEVER_STARTED, Start, spawn};
use crate::store::{self, Host};
use crate::transcript::Applied;
use crate::workspace::{self, Workspace};
use crate::worktree::{self, Worktree};

const FLUSH: Duration = Duration::from_millis(100);
/// How the child's own permission gate (`--acp-permissions`) titles a question.
pub(crate) const DIALOG_TITLE: &str = "pi-rs:acp-permission";
const PAIRING_LIFETIME: Duration = Duration::from_secs(5 * 60);
/// A finished child keeps the session file; let go of it soon.
const IDLE_CHILD: Duration = Duration::from_secs(10);
/// A busy computer can take a while to start one.
const STARTING_CHILD: Duration = Duration::from_secs(120);
/// How long the agent at the computer may take to accept a message. The phone
/// waits for a minute.
const ACCEPTING: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 20 });
/// Tells the copy of a conversation from the one it was made of.
const FORKED: &str = "（続き）";
/// How long an accepted message may take to show in the conversation's file.
const HANDED_RUN: Duration = Duration::from_secs(5);
const STALE_WORKTREE: &str =
    "リモートから最新の変更を取得できなかったため、前回取得した時点のコードから始めています。";
const UNUSED_SESSION: Duration = Duration::from_secs(30 * 60);
const REMEMBERED: usize = 512;
const TEXT_LIMIT: usize = 256 * 1024;
/// Terminals that already run find this process within this time.
const TERMINALS_ARRIVE: Duration = Duration::from_secs(6);
const MOST_SHAKING: usize = 8;
/// How long a phone that came without a code waits for a yes on another one.
const JOIN_LIFETIME: Duration = Duration::from_secs(3 * 60);
/// So many requests to join may fail in a row before they must pause.
const MOST_FAILED_JOINS: usize = 5;
const JOINS_PAUSE: Duration = Duration::from_secs(10 * 60);
const SHAKING_LIFETIME: Duration = Duration::from_secs(10);

/// Other agents are used a lot more than a phone can list. Leave room for pi.
const MOST_OF_AGENT: usize = 50;

type Local = mpsc::UnboundedSender<Value>;
type Answer = std::result::Result<Value, (&'static str, String)>;

enum Input {
    /// What the owner's Bot asks, or nothing when that could not be read.
    Asked(Vec<Question>),
    LocalOpened(u64, Local),
    LocalSaid(u64, Value),
    LocalClosed(u64),
    Relay(Heard),
    RelayDown(Option<Ended>, Option<String>),
    /// What the server lists for this Mac, or that it no longer does.
    Listed(Option<jobs::Registration>, Option<Vec<String>>),
    Child(String, Option<Value>),
    Reviewed(String, uuid::Uuid, Verdict),
    JobsReported(uuid::Uuid, jobs::Delivery),
    JobsDenied(jobs::Registration, jobs::Delivery),
    Workspace(workspace::Event),
    ChatGptChecked(Later, PathBuf, bool),
    /// Codex started a conversation for this first message, or could not.
    Begun(Box<Begun>),
    /// The worktree for this first message, or why there is none.
    Apart(Box<Apart>),
    /// The result of work done beside the loop, for one phone's request.
    Finished {
        phone: String,
        id: Value,
        answer: Answer,
    },
    /// The Codex that has the session open accepted a phone's message, or not.
    HandedOver {
        session: String,
        phone: String,
        id: Value,
        result: std::result::Result<(), String>,
    },
    PairingReady(u64, std::result::Result<Host, String>),
    Paired(u64, u32, std::result::Result<store::Client, String>),
    /// The app on this computer, once the server knows it.
    PairedHere(u32, std::result::Result<store::Client, String>),
    /// The phone that a paired one let in to this host.
    Joined(String, u32, std::result::Result<store::Client, String>),
    Power(Value),
}

type Begun = (
    FirstMessage,
    Value,
    PathBuf,
    std::result::Result<agent::Begun, String>,
);

type Apart = (FirstMessage, Value, std::result::Result<Worktree, String>);

enum Phone {
    Shaking {
        handshake: Box<Handshake>,
        key: Option<String>,
        since: Instant,
    },
    /// Came without a code, and still has to show its number.
    Joining {
        channel: Channel,
        key: String,
        label: String,
        join: Join,
        since: Instant,
    },
    /// Waits for the owner's answer, on the Mac or on a paired phone.
    Confirming {
        channel: Channel,
        key: String,
        label: String,
        code: String,
    },
    Ready {
        channel: Channel,
        key: String,
        open: Option<Open>,
    },
}

/// The session a phone looks at, and the last event it was sent.
struct Open {
    session: String,
    seq: u64,
}

/// Something a session was asked for a phone.
struct Request {
    session: String,
    phone: String,
    id: Value,
    /// A message that joins the running turn, if there is one.
    steer: Option<String>,
    /// Run both catalog lookups in parallel, including for older phones.
    plan: Option<tokio::task::JoinHandle<Option<Value>>>,
}

/// A phone's request that waits until the session has one clear owner.
struct Later {
    phone: String,
    id: Value,
    method: String,
    params: Value,
}

struct FirstMessage {
    phone: String,
    id: Value,
    text: String,
    model: Option<Choice>,
    /// Who decides about its tools, when the phone chose that for a new session.
    mode: Option<Mode>,
    /// Made for this session, and taken back if it does not start.
    worktree: Option<Worktree>,
}

/// Nothing worked in it yet.
fn discard(worktree: Option<Worktree>) {
    if let Some(worktree) = worktree {
        tokio::spawn(worktree.remove());
    }
}

struct Pairing {
    local: u64,
    secret: [u8; 32],
    since: Instant,
    peer: Option<u32>,
}

/// A phone that came without a code and waits for a yes on a paired one.
struct JoinRequest {
    id: String,
    peer: u32,
    label: String,
    code: String,
    since: Instant,
    /// The phone that said yes, and its request, while the server is asked.
    allowed: Option<(String, Value)>,
}

/// Answers to requests that changed something, so a repeat changes nothing.
#[derive(Default)]
struct Replies {
    order: VecDeque<String>,
    answers: HashMap<String, Option<Value>>,
}

#[derive(Clone)]
struct Known {
    modified: SystemTime,
    id: String,
    title: Option<String>,
    folder: PathBuf,
    bot: Option<Bot>,
    /// A conversation of another agent than pi-rs.
    agent: Option<Agent>,
    /// Its last run did not end, as far as its file tells.
    working: bool,
}

/// What the stored sessions were when they were last read.
#[derive(Clone, Default)]
struct Catalog {
    read: Arc<Mutex<HashMap<PathBuf, Option<Known>>>>,
    /// Where the worker for Bots keeps its conversations.
    bots: PathBuf,
    /// Where other agents keep theirs.
    roots: Roots,
}

/// What is needed to list the stored sessions beside the hub's own work.
struct List {
    directory: PathBuf,
    catalog: Catalog,
    /// The sessions the hub holds, as they are now.
    live: HashMap<String, Value>,
}

impl List {
    /// The newest sessions, archived ones or the others.
    fn sessions(&self, archived: bool) -> Vec<Value> {
        // Showing too much beats hiding sessions behind an error.
        let archive = store::Archive::load(&self.directory).unwrap_or_default();
        let mut listed = self.live.clone();
        let open = self.catalog.roots.open();
        for known in sessions(&self.catalog) {
            if listed.contains_key(&known.id) {
                continue;
            }
            let mut summary = session::summary(
                &known.id,
                known.title.as_deref(),
                &known.folder,
                Some(known.modified),
                if known.bot.as_ref().is_some_and(|bot| bot.running) {
                    "running"
                } else {
                    "idle"
                },
                false,
                known.bot.as_ref(),
            );
            if let Some(agent) = known.agent {
                summary["agent"] = json!(agent.provider());
                if let Some(busy) = open.busy(agent, &known.id, known.working) {
                    summary["in_terminal"] = json!(true);
                    summary["state"] = json!(if busy { "running" } else { "idle" });
                }
            }
            listed.insert(known.id, summary);
        }
        let mut listed: Vec<Value> = listed
            .into_values()
            .filter(|session| archive.holds(session) == archived)
            .collect();
        listed.sort_by_key(|session| std::cmp::Reverse(session["updated_at"].as_u64()));
        listed.truncate(100);
        listed
    }

    /// The last messages of one session, without opening it for anyone.
    fn told(&self, id: &str) -> Option<Value> {
        uuid::Uuid::parse_str(id).ok()?;
        let path = path_of(&self.catalog, id).or_else(|| {
            sessions(&self.catalog);
            path_of(&self.catalog, id)
        })?;
        let live = match self.catalog.roots.owner(&path) {
            Some(agent) => Live::load_agent(agent, &path).ok()?,
            None => Live::load(&path)
                .ok()?
                .for_bot(Bot::of(&self.catalog.bots, &path)),
        };
        if live.id != id {
            return None;
        }
        // The list knows whether it works now, also at the computer.
        let summary = self
            .sessions(false)
            .into_iter()
            .find(|session| session["id"] == id)
            .unwrap_or_else(|| live.summary());
        Some(questions::transcript(&summary, &live.transcript.snapshot()))
    }
}

struct Hub {
    directory: PathBuf,
    account: Account,
    folders: store::Folders,
    host: Option<Host>,
    jobs: Jobs,
    workspace: Workspace,
    workspace_needs_inventory: bool,
    /// Asks the relay task to connect for this host, or not at all.
    wanted: watch::Sender<Option<Host>>,
    relay: mpsc::UnboundedSender<Said>,
    inputs: mpsc::UnboundedSender<Input>,
    locals: HashMap<u64, Local>,
    phones: HashMap<u32, Phone>,
    replies: HashMap<String, Replies>,
    sessions: HashMap<String, Live>,
    /// Questions that hooks announced, by title: session and request.
    announced: HashMap<String, (String, String)>,
    /// The pi-rs of the last terminal; it also runs sessions for the phone.
    pi: PathBuf,
    programs: Programs,
    /// Do not release the first message until pi confirms the chosen model.
    starting: HashMap<String, FirstMessage>,
    later: HashMap<String, Vec<Later>>,
    /// Terminals may still be on their way to this process.
    waits_for_terminals: Instant,
    /// Requests that wait for a child or a terminal, by the id it was given.
    asked: HashMap<String, Request>,
    pairing: Option<Pairing>,
    pairing_ended: Option<Instant>,
    join: Option<JoinRequest>,
    /// When the last requests to join failed, without a yes since.
    failed_joins: VecDeque<Instant>,
    /// Lets the app on this computer in without a code. Only macOS has one.
    here: Option<Offer>,
    catalog: Catalog,
    /// The conversations of Bots that phones were told of, and whether a
    /// change still has to be told.
    bots: (Vec<(PathBuf, Bot)>, bool),
    instance: String,
    connected: bool,
    problem: Option<String>,
    awake: Option<std::process::Child>,
    /// The battery as every phone knows it, and when it was last looked at.
    power: Option<Value>,
    power_read: Option<Instant>,
    /// Set while it takes what Bots ask: whether it was told of more.
    taking: Option<bool>,
    /// Answers to Bots that are being read or sent.
    answering: tokio::task::JoinSet<()>,
}

/// Tell the server of a phone that the owner let in.
async fn register(
    account: &Account,
    tenant: &str,
    host: &str,
    label: String,
    key: String,
    this_computer: bool,
) -> std::result::Result<store::Client, String> {
    let listed = account
        .pair(tenant, host, &label, &key)
        .await
        .map_err(|error| error.to_string())?;
    listed
        .clients
        .into_iter()
        .find(|client| client.public_key == key && valid_id("rhp_", &client.id))
        // The name the owner saw, whatever the server says.
        .map(|client| store::Client {
            id: client.id,
            label,
            public_key: key,
            this_computer,
        })
        .ok_or_else(|| "unexpected answer from Tachyon".into())
}

pub(crate) fn socket(directory: &Path) -> PathBuf {
    directory.join("hub.sock")
}

/// Serve until no phone is paired. Returns at once when another hub runs.
pub(crate) async fn serve(directory: PathBuf) -> Result<()> {
    store::prepare(&directory)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join("hub.lock"))?;
    if lock.try_lock().is_err() {
        return Ok(());
    }
    let path = socket(&directory);
    let _ = std::fs::remove_file(&path);
    // The directory is readable by its owner only, and so is the socket.
    let listener = UnixListener::bind(&path)?;
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    }
    let (inputs, mut received) = mpsc::unbounded_channel();
    let accepting = inputs.clone();
    tokio::spawn(async move {
        let mut next = 0;
        while let Ok((stream, _)) = listener.accept().await {
            next += 1;
            tokio::spawn(local(next, stream, accepting.clone()));
        }
    });
    let account = Account::new()?;
    let host = store::load(&directory)?;
    let (wanted, wants) = watch::channel(None);
    let (relay, said) = mpsc::unbounded_channel();
    tokio::spawn(stay_connected(account.clone(), wants, said, inputs.clone()));
    let folders = store::Folders::load(&directory)?;
    let mut hub = Hub {
        workspace: Workspace::new(workspace::Garden::system(), host.as_ref()),
        workspace_needs_inventory: false,
        jobs: Jobs::load(&directory, host.as_ref()),
        directory,
        account,
        folders,
        host,
        wanted,
        relay,
        inputs,
        locals: HashMap::new(),
        phones: HashMap::new(),
        replies: HashMap::new(),
        sessions: HashMap::new(),
        announced: HashMap::new(),
        pi: beside(std::env::current_exe().ok().as_deref()),
        programs: Programs::installed(),
        starting: HashMap::new(),
        later: HashMap::new(),
        waits_for_terminals: Instant::now(),
        asked: HashMap::new(),
        pairing: None,
        pairing_ended: None,
        join: None,
        failed_joins: VecDeque::new(),
        here: cfg!(target_os = "macos")
            .then(Offer::new)
            .and_then(Result::ok),
        catalog: Catalog {
            bots: bot::root(),
            roots: Roots::usual(),
            ..Catalog::default()
        },
        bots: Default::default(),
        instance: uuid::Uuid::new_v4().to_string(),
        connected: false,
        problem: None,
        awake: None,
        power: None,
        power_read: None,
        taking: None,
        answering: Default::default(),
    };
    hub.update_wanted();
    let mut flush = tokio::time::interval(FLUSH);
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    let mut unused_since = Instant::now();
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    loop {
        let streaming = hub
            .sessions
            .values()
            .any(|live| live.transcript.has_unsent());
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            Some(input) = received.recv() => {
                hub.handle(input);
                hub.publish();
            }
            _ = flush.tick(), if streaming => {
                for live in hub.sessions.values_mut() {
                    live.transcript.flush();
                }
                hub.publish();
            }
            _ = sweep.tick() => {
                hub.sweep();
                hub.look_at_power();
                hub.publish();
                let used = hub.pairing.is_some()
                    || hub.host.as_ref().is_some_and(|host| !host.clients.is_empty());
                if used {
                    unused_since = Instant::now();
                } else if unused_since.elapsed() > Duration::from_secs(30) {
                    break;
                }
            }
        }
        let inputs = hub.inputs.clone();
        hub.jobs.flush(&hub.account, move |id, result| {
            let _ = inputs.send(Input::JobsReported(id, result));
        });
    }
    let _ = std::fs::remove_file(path);
    here::hide(&hub.directory);
    hub.workspace.shutdown(&mut hub.jobs).await;
    drop(lock);
    Ok(())
}

async fn local(id: u64, stream: UnixStream, inputs: mpsc::UnboundedSender<Input>) {
    let (read, mut write) = stream.into_split();
    let (sender, mut lines) = mpsc::unbounded_channel::<Value>();
    if inputs.send(Input::LocalOpened(id, sender)).is_err() {
        return;
    }
    let writer = tokio::spawn(async move {
        while let Some(line) = lines.recv().await {
            if write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let mut lines = BufReader::new(read).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Ok(value) = serde_json::from_str(&line)
            && inputs.send(Input::LocalSaid(id, value)).is_err()
        {
            break;
        }
    }
    let _ = inputs.send(Input::LocalClosed(id));
    // The hub drops its sender, which ends the writer.
    let _ = writer.await;
}

async fn stay_connected(
    account: Account,
    mut wants: watch::Receiver<Option<Host>>,
    mut said: mpsc::UnboundedReceiver<Said>,
    inputs: mpsc::UnboundedSender<Input>,
) {
    let mut wait = Duration::from_secs(1);
    loop {
        let host = wants.borrow_and_update().clone();
        let Some((host, id)) = host.and_then(|host| host.id.clone().map(|id| (host, id))) else {
            if wants.changed().await.is_err() {
                return;
            }
            continue;
        };
        let attempt = async {
            let listed = account.hosts(&host.tenant).await?;
            if let Some(owner) = jobs::Registration::paired(Some(&host))
                && let Err(reason) = listed.check_jobs(&owner)
            {
                let _ = inputs.send(Input::JobsDenied(owner, reason));
            }
            if !listed.enabled {
                return Err(Error::Config(
                    "remote is not enabled for this tenant yet".into(),
                ));
            }
            let own = listed.hosts.into_iter().find(|listed| listed.id == id);
            let matches = own
                .as_ref()
                .is_some_and(|own| own.public_key == host.public_key);
            let keys = own.map(|own| {
                own.clients
                    .into_iter()
                    .filter(|client| {
                        host.client(&client.public_key)
                            .is_some_and(|known| known.id == client.id)
                    })
                    .map(|client| client.public_key)
                    .collect()
            });
            let _ = inputs.send(Input::Listed(
                jobs::Registration::paired(Some(&host)),
                keys.filter(|_| matches),
            ));
            if !matches {
                return Err(Error::Config(
                    "this computer is no longer registered".into(),
                ));
            }
            let ticket = account.ticket(&host.tenant, &id, &host.public_key).await?;
            // Frames for phones of an earlier connection mean nothing now.
            while said.try_recv().is_ok() {}
            let heard = inputs.clone();
            crate::relay::run(&account.relay, &ticket, &mut said, move |message| {
                let _ = heard.send(Input::Relay(message));
            })
            .await
        };
        let started = Instant::now();
        let result = tokio::select! {
            result = attempt => result,
            // The Mac left its account, or registered again.
            () = no_longer(&mut wants, &id) => Ok(Ended::Lost),
        };
        let (ended, problem) = match result {
            Ok(ended) => (Some(ended), None),
            Err(error) => (None, Some(error.to_string())),
        };
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        let _ = inputs.send(Input::RelayDown(ended, problem));
        if ended == Some(Ended::Renew) {
            continue;
        }
        let pause = if ended == Some(Ended::Replaced) {
            Duration::from_secs(30)
        } else {
            wait
        };
        wait = (wait * 2).min(Duration::from_secs(120));
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            changed = wants.changed() => if changed.is_err() { return; },
        }
    }
}

async fn no_longer(wants: &mut watch::Receiver<Option<Host>>, id: &str) {
    loop {
        if wants.changed().await.is_err()
            || wants
                .borrow_and_update()
                .as_ref()
                .and_then(|host| host.id.as_deref())
                != Some(id)
        {
            return;
        }
    }
}

impl Hub {
    fn handle(&mut self, input: Input) {
        match input {
            Input::Asked(questions) => self.asked_by_bot(questions),
            Input::LocalOpened(id, sender) => {
                self.locals.insert(id, sender);
            }
            Input::LocalSaid(id, value) => self.local(id, &value),
            Input::LocalClosed(id) => self.local_closed(id),
            Input::Power(power) => self.power_is(power),
            Input::Relay(Heard::Text(value)) => self.relay_text(&value),
            Input::Relay(Heard::Frame { peer, frame }) => self.frame(peer, &frame),
            Input::RelayDown(ended, problem) => {
                self.connected = false;
                self.phones.clear();
                self.problem = problem.or_else(|| {
                    (ended == Some(Ended::Replaced))
                        .then(|| "another pi-rs uses this computer's registration".into())
                });
                if let Some(pairing) = &mut self.pairing {
                    pairing.peer = None;
                }
                // The new phone is gone too. One that was just let in is
                // settled by `join_registered`.
                self.join = self.join.take().filter(|join| join.allowed.is_some());
                self.count_phones();
            }
            Input::Listed(registration, keys) => {
                if registration != jobs::Registration::paired(self.host.as_ref()) {
                    return;
                }
                self.workspace_needs_inventory = keys.is_none();
                self.listed(keys);
                self.bind_workspace();
            }
            Input::Child(id, value) => self.child(&id, value),
            Input::Reviewed(id, token, verdict) => self.reviewed(&id, token, verdict),
            Input::JobsReported(id, result) => {
                if result == jobs::Delivery::Revoked && self.jobs.owns_upload(id) {
                    self.suspend_workspace();
                    // Make the relay revalidate the registration before another VM request.
                    self.wanted.send_replace(None);
                }
                self.jobs.delivered(id, result)
            }
            Input::JobsDenied(owner, reason) => {
                if reason == jobs::Delivery::Revoked
                    && jobs::Registration::paired(self.host.as_ref()).as_ref() == Some(&owner)
                {
                    self.suspend_workspace();
                }
                self.jobs.denied(&owner, reason);
            }
            Input::Workspace(event) => {
                if let Some((phone, id, result)) = self.workspace.complete(event, &mut self.jobs)
                    && let Some(peer) = self.peer_of(&phone)
                {
                    self.send(peer, &Self::reply(&id, result));
                }
            }
            Input::ChatGptChecked(later, pi, ready) => {
                let Later {
                    phone,
                    id,
                    method,
                    params,
                } = later;
                if self
                    .host
                    .as_ref()
                    .and_then(|host| host.client(&phone))
                    .is_none()
                {
                    return;
                }
                let answer = if !ready || self.pi != pi {
                    Some(Err((
                        "chatgpt_login",
                        "check the ChatGPT login on the computer".into(),
                    )))
                } else {
                    self.choose(&phone, &id, &method, &params)
                };
                if let Some(answer) = answer {
                    self.answer(&phone, &id, answer);
                }
            }
            Input::Begun(begun) => {
                let (first, params, folder, begun) = *begun;
                self.begun(first, &params, folder, begun);
            }
            Input::Apart(apart) => {
                let (first, params, made) = *apart;
                self.apart(first, &params, made);
            }
            Input::Finished { phone, id, answer } => self.answer(&phone, &id, answer),
            Input::HandedOver {
                session,
                phone,
                id,
                result,
            } => self.handed_over(&session, &phone, &id, result),
            Input::PairingReady(local, result) => self.pairing_ready(local, result),
            Input::Paired(local, peer, result) => self.paired(local, peer, result),
            Input::PairedHere(peer, result) => self.paired_here(peer, result),
            Input::Joined(host, peer, result) => self.join_registered(&host, peer, result),
        }
    }

    fn tell(&self, local: u64, value: Value) {
        if let Some(sender) = self.locals.get(&local) {
            let _ = sender.send(value);
        }
    }

    fn save(&mut self) {
        if let Some(host) = &self.host
            && let Err(error) = store::save(&self.directory, host)
        {
            self.problem = Some(error.to_string());
        }
    }

    fn suspend_workspace(&mut self) {
        self.workspace_needs_inventory = true;
        self.bind_workspace();
    }

    fn bind_workspace(&mut self) {
        let host = self
            .host
            .as_ref()
            .filter(|_| !self.workspace_needs_inventory);
        for key in self.workspace.bind(host) {
            self.forget_phone(&key);
        }
    }

    /// Connect only while a phone is paired or being paired.
    fn update_wanted(&mut self) {
        self.jobs.bind(self.host.as_ref());
        self.bind_workspace();
        let host = self
            .host
            .clone()
            .filter(|host| self.pairing.is_some() || !host.clients.is_empty());
        self.stop_answers_unless_shared();
        self.wanted.send_if_modified(|held| {
            let id = |host: &Option<Host>| host.as_ref().and_then(|host| host.id.clone());
            let changed = id(held) != id(&host);
            *held = host;
            changed
        });
        self.offer_here();
    }

    /// The app on this computer may connect while this one is connected, unless
    /// the owner removed it here.
    fn offer_here(&mut self) {
        let Some(offer) = &mut self.here else { return };
        let link = self
            .host
            .as_ref()
            .filter(|host| {
                host.id.is_some()
                    && !host.refuses_this_computer
                    && (self.pairing.is_some() || !host.clients.is_empty())
            })
            .map(|host| {
                // A handshake opens with one secret, so a code that is shown decides it.
                let secret = self.pairing.as_ref().map_or(offer.secret, |p| p.secret);
                here::link(host, &secret)
            });
        if let Err(error) = offer.show(&self.directory, link) {
            self.problem = Some(error.to_string());
        }
    }

    /// The server may remove phones, never add them.
    fn listed(&mut self, keys: Option<Vec<String>>) {
        let Some(host) = &mut self.host else { return };
        let before = host.clients.len();
        match keys {
            Some(keys) => host.keep_clients(|client| keys.contains(&client.public_key)),
            None => {
                host.keep_clients(|_| false);
                host.id = None;
            }
        }
        if host.clients.len() != before || host.id.is_none() {
            self.save();
            self.drop_unknown_phones();
            self.update_wanted();
        }
    }

    fn drop_unknown_phones(&mut self) {
        let host = &self.host;
        let gone: Vec<u32> = self
            .phones
            .iter()
            .filter(|(_, phone)| match phone {
                Phone::Ready { key, .. } | Phone::Shaking { key: Some(key), .. } => {
                    host.as_ref().is_none_or(|host| host.client(key).is_none())
                }
                _ => false,
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in gone {
            self.drop_phone(peer);
        }
    }

    fn forget_phone(&mut self, key: &str) {
        self.replies.remove(key);
        let peers: Vec<_> = self
            .phones
            .iter()
            .filter_map(|(&peer, phone)| match phone {
                Phone::Ready { key: held, .. }
                | Phone::Shaking {
                    key: Some(held), ..
                } if held == key => Some(peer),
                _ => None,
            })
            .collect();
        for peer in peers {
            self.drop_phone(peer);
        }
    }

    fn drop_phone(&mut self, peer: u32) {
        self.phones.remove(&peer);
        let _ = self.relay.send(Said::Drop { peer });
        self.join_left(peer);
        self.count_phones();
    }

    /// Tell the terminals, so the person at the Mac sees that a phone watches.
    fn count_phones(&self) {
        let count = self
            .phones
            .values()
            .filter(|phone| matches!(phone, Phone::Ready { .. }))
            .count();
        for live in self.sessions.values() {
            if let Driver::Terminal(local) = live.driver {
                self.tell(local, json!({"type":"phones","count":count}));
            }
        }
    }

    // --- Local connections: terminals, hooks and `pi-remote` ---

    fn local(&mut self, id: u64, value: &Value) {
        match value["type"].as_str() {
            Some("ask") => self.announce(id, value),
            Some("steer") => {
                if let Some(key) = self.hook_session(value).map(|live| live.id.clone())
                    && let Some(live) = self.sessions.get_mut(&key)
                {
                    live.review.manual();
                }
                self.tell(id, json!({"type":"ack"}));
            }
            Some("codex_ask") => self.codex_asks(id, &value["asked"]),
            Some("open") => self.terminal_open(id, value),
            Some("event") => {
                if let Some(session) = self.held_by(id) {
                    self.worker_event(&session, &value["value"]);
                }
            }
            Some("model") => {
                if let Some(live) = self.held_by(id).and_then(|id| self.sessions.get_mut(&id))
                    && let (Some(provider), Some(model)) =
                        (value["provider"].as_str(), value["id"].as_str())
                {
                    live.transcript.select_model(provider, model);
                }
            }
            Some("answered") => {
                if let Some(live) = self.held_by(id).and_then(|id| self.sessions.get_mut(&id)) {
                    let decision = if value["allowed"] == true {
                        "allowed"
                    } else {
                        "denied"
                    };
                    live.close_dialog(&value["dialog"], decision, "terminal");
                }
            }
            Some("reply") => {
                let Some(own) = value["id"].as_str() else {
                    return;
                };
                if self
                    .asked
                    .get(own)
                    .is_none_or(|r| self.held_by(id).as_ref() != Some(&r.session))
                {
                    return;
                }
                if let Some(Request {
                    session,
                    phone,
                    id: request,
                    steer,
                    plan,
                }) = self.asked.remove(own)
                {
                    if steer.is_some() {
                        let accepted = value["error"].is_null()
                            && value["result"]["queued"] == false
                            && self
                                .host
                                .as_ref()
                                .and_then(|host| host.client(&phone))
                                .is_some();
                        self.jobs.acknowledge(&session, own, accepted);
                    }
                    if let Some(plan) = plan {
                        // Session services wrap the result. Older workers sent
                        // the rows at the top level instead.
                        let data = if value["result"]["models"].is_array() {
                            &value["result"]
                        } else {
                            value
                        };
                        let current = Choice::read(&data["current"])
                            .map(|choice| (choice.provider, choice.id));
                        let general = (value["error"].is_null() && data["models"].is_array())
                            .then(|| model_list(data, current));
                        self.finish_models(phone, request, general, plan);
                        return;
                    }
                    if steer.is_some()
                        && (value["result"]["queued"] != false || !value["error"].is_null())
                        && let Some(live) = self.sessions.get_mut(&session)
                    {
                        live.review.manual();
                        live.prompted = None;
                    }
                    // Refused, or it started a turn of its own.
                    if value["result"]["queued"] != true
                        && let Some(text) = steer
                        && let Some(live) = self.sessions.get(&session)
                    {
                        let _ = live.gate(&self.directory).not_a_steer(&text);
                    }
                    let answer = match value["error"].as_str() {
                        Some(error) => Err(("failed", error.to_owned())),
                        None => {
                            let mut result = value["result"].clone();
                            if result["queued"].is_boolean() {
                                result["session"] = json!(session);
                            }
                            Ok(result)
                        }
                    };
                    self.answer(&phone, &request, answer);
                }
            }
            Some("pair") => self.start_pairing(id, value),
            Some("jobs") => {
                if let Some(enabled) = value.get("enabled")
                    && enabled
                        .as_bool()
                        .is_none_or(|on| self.jobs.configure(on).is_err())
                {
                    self.tell(id, json!({"type":"unavailable"}));
                    return;
                }
                self.tell(id, self.jobs.local_status(self.account.uses_default_api()));
            }
            Some("bots") => {
                if let Some(enabled) = value.get("enabled")
                    && enabled
                        .as_bool()
                        .is_none_or(|on| self.share_with_bots(on).is_err())
                {
                    self.tell(id, json!({"type":"unavailable"}));
                    return;
                }
                let enabled = self.host.as_ref().is_some_and(Host::shares_with_bots);
                self.tell(id, json!({"type":"bots","enabled":enabled}));
            }
            Some(kind @ ("track_vm" | "track_mac")) => {
                let active = value["tenant"].as_str().is_some_and(|tenant| match kind {
                    "track_mac" => self.jobs.local_mac(id, tenant),
                    _ => self.jobs.garden(id, tenant),
                });
                self.tell(id, json!({"type":"tracking","active":active}));
            }
            Some(kind @ ("finish_vm" | "finish_mac")) => {
                let outcome = match value["state"].as_str() {
                    Some("finished") => jobs::State::Finished,
                    Some("failed") => jobs::State::Failed,
                    Some("cancelled") => jobs::State::Cancelled,
                    _ => jobs::State::Interrupted,
                };
                if kind == "finish_mac" {
                    self.jobs.local_mac_closed(id, outcome);
                } else {
                    self.jobs.garden_closed(id, outcome);
                }
            }
            Some("confirm") => self.confirm(id, value["code"].as_str(), value["accept"] == true),
            Some("status") => {
                let phones: Vec<_> = self
                    .phones
                    .values()
                    .filter_map(|phone| match phone {
                        Phone::Ready { key, .. } => Some(key.clone()),
                        _ => None,
                    })
                    .collect();
                self.tell(
                    id,
                    json!({
                        "type":"status","version":env!("CARGO_PKG_VERSION"),"aiReview":true,
                        "connected":self.connected,"problem":self.problem,"phones":phones
                    }),
                );
            }
            Some("reload") => {
                match store::load(&self.directory) {
                    Ok(host) => self.host = host,
                    Err(error) => self.problem = Some(error.to_string()),
                }
                self.drop_unknown_phones();
                self.update_wanted();
                self.tell(id, json!({"type":"reloaded"}));
            }
            // An updated pi-rs replaces an idle older hub.
            Some("replace") => {
                let idle = self.pairing.is_none()
                    && !self.workspace.busy()
                    && !self.jobs.running()
                    && self.sessions.values().all(|live| !live.busy());
                self.tell(id, json!({"type":"replacing","ok":idle}));
                if idle {
                    let _ = std::fs::remove_file(socket(&self.directory));
                    here::hide(&self.directory);
                    std::process::exit(0);
                }
            }
            _ => {}
        }
    }

    /// A Codex that is open at the computer is about to ask there. The phone
    /// answers instead while that Codex works on a message of the phone.
    fn codex_asks(&mut self, local: u64, asked: &Value) {
        let question = codex_hook::question(asked);
        let live = asked["session_id"]
            .as_str()
            .and_then(|id| self.sessions.get_mut(id))
            .filter(|live| {
                live.agent.as_ref().map(Stored::agent) == Some(Agent::Codex)
                    && matches!(live.driver, Driver::None)
                    // Not a run that the person at the computer started since.
                    && asked["turn_id"].is_string()
                    && live.sent.as_ref().and_then(codex::Handed::turn).as_deref()
                        == asked["turn_id"].as_str()
            });
        let (Some(live), Some(question)) = (live, question) else {
            return self.tell(local, json!({"type":"pass"}));
        };
        // Whatever the phone's mode is: it does not apply to that Codex.
        live.ask_once(json!({"hook":local}), &question, false);
        self.tell(local, json!({"type":"asking"}));
    }

    fn held_by(&self, local: u64) -> Option<String> {
        self.sessions
            .values()
            .find(|live| matches!(live.driver, Driver::Terminal(held) if held == local))
            .map(|live| live.id.clone())
    }

    fn hook_session(&self, value: &Value) -> Option<&Live> {
        let path = PathBuf::from(value["path"].as_str()?);
        let path = path.canonicalize().unwrap_or(path);
        self.sessions.values().find(|live| {
            matches!(live.driver, Driver::Terminal(_))
                && (live.path == path || live.path.canonicalize().is_ok_and(|real| real == path))
        })
    }

    /// A hook is about to ask in the terminal. It learns whether the phone
    /// already allowed this kind of call.
    fn announce(&mut self, local: u64, value: &Value) {
        let request = value["request"].to_string();
        let live = self.hook_session(value);
        let allowed = live.is_some_and(|live| {
            let mode = live.gate(&self.directory).mode();
            mode != Mode::Ai && live.covers(&request, mode == Mode::Confirm)
        });
        if let (false, Some(session), Some(title)) =
            (allowed, live.map(|v| v.id.clone()), value["title"].as_str())
        {
            if self.announced.len() >= REMEMBERED {
                self.announced.clear();
            }
            self.announced.insert(title.into(), (session, request));
        }
        self.tell(local, json!({"type":"announced","allowed":allowed}));
    }

    fn terminal_open(&mut self, local: u64, value: &Value) {
        self.terminal_left(local);
        let path = PathBuf::from(value["path"].as_str().unwrap_or_default());
        let root = self.catalog.bots.clone();
        let loaded = tokio::task::block_in_place(|| {
            Live::load(&path).map(|live| live.for_bot(Bot::of(&root, &path)))
        });
        let Ok(mut live) = loaded else {
            self.tell(local, json!({"type":"unavailable"}));
            return;
        };
        if let Some(pi) = value["pi"].as_str() {
            self.pi = pi.into();
        }
        if let Some(held) = self.sessions.get_mut(&live.id) {
            if matches!(held.driver, Driver::Child(_) | Driver::Closing) {
                if !held.busy() {
                    // Dropping its input ends the child.
                    held.driver = Driver::Closing;
                }
                self.tell(local, json!({"type":"unavailable"}));
                return;
            }
            // The terminal's file is the truth; phones read it again.
            live.allows_changes = held.allows_changes;
            live.notices = std::mem::take(&mut held.notices);
        }
        live.driver = Driver::Terminal(local);
        live.running = value["running"] == true;
        if let (Some(provider), Some(model)) = (value["provider"].as_str(), value["model"].as_str())
        {
            live.transcript.select_model(provider, model);
        }
        let id = live.id.clone();
        self.sessions.insert(id.clone(), live);
        self.reopen(&id);
        self.count_phones();
        self.sessions_changed();
    }

    fn terminal_left(&mut self, local: u64) {
        let Some(id) = self.held_by(local) else {
            return;
        };
        if let Some(live) = self.sessions.get_mut(&id) {
            live.settle();
            live.driver = Driver::None;
            live.used = Instant::now();
        }
        self.fail_requests(&id, "the process stopped before it answered");
        self.sessions_changed();
    }

    fn local_closed(&mut self, id: u64) {
        self.jobs.garden_closed(id, jobs::State::Interrupted);
        self.jobs.local_mac_closed(id, jobs::State::Interrupted);
        self.terminal_left(id);
        // Codex stopped waiting for this answer.
        for live in self.sessions.values_mut() {
            live.close_dialog(&json!({"hook":id}), "expired", "system");
        }
        self.locals.remove(&id);
        if self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.local == id)
        {
            self.end_pairing(false);
        }
    }

    // --- Pairing ---

    fn start_pairing(&mut self, local: u64, value: &Value) {
        if self.pairing.is_some() {
            self.tell(
                local,
                json!({"type":"failed","message":"pairing is already in progress"}),
            );
            return;
        }
        let account = self.account.clone();
        let known = self.host.clone();
        let label = value["label"].as_str().unwrap_or("Computer").to_owned();
        let tenant = value["tenant"].as_str().map(str::to_owned);
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            let ready = async {
                let tenant = match tenant.or_else(|| known.as_ref().map(|host| host.tenant.clone()))
                {
                    Some(tenant) => tenant,
                    None => account.tenant().await?,
                };
                let mut host = match known {
                    Some(host) if host.tenant == tenant => host,
                    Some(host) if !host.clients.is_empty() => {
                        return Err(Error::Config(
                            "this computer is paired in another tenant; remove its phones first"
                                .into(),
                        ));
                    }
                    _ => Host::new(label, tenant.clone())?,
                };
                let listed = account.hosts(&tenant).await?;
                if !listed.enabled {
                    return Err(Error::Config(
                        "remote is not enabled for this tenant yet".into(),
                    ));
                }
                let registered = host.id.as_ref().is_some_and(|id| {
                    listed
                        .hosts
                        .iter()
                        .any(|own| &own.id == id && own.public_key == host.public_key)
                });
                if !registered {
                    let own = account
                        .register(&tenant, &host.label, &host.public_key)
                        .await?;
                    host.id = Some(own.id);
                    host.clients.clear();
                }
                Ok(host)
            };
            let result = ready.await.map_err(|error: Error| error.to_string());
            let _ = inputs.send(Input::PairingReady(local, result));
        });
    }

    fn pairing_ready(&mut self, local: u64, result: std::result::Result<Host, String>) {
        let host = match result {
            Ok(host) if !host.id.as_deref().is_some_and(|id| valid_id("rh_", id)) => {
                self.tell(
                    local,
                    json!({"type":"failed","message":"unexpected answer from Tachyon"}),
                );
                return;
            }
            Ok(host) if self.locals.contains_key(&local) && self.pairing.is_none() => host,
            Ok(_) => return,
            Err(message) => {
                self.tell(local, json!({"type":"failed","message":message}));
                return;
            }
        };
        let Ok(secret) = here::random() else {
            self.tell(
                local,
                json!({"type":"failed","message":"could not create a code"}),
            );
            return;
        };
        let link = here::link(&host, &secret);
        let mut host = host;
        // It may have been changed since pairing began.
        if let Some(current) = self.host.take() {
            host.shared_with_bots = current.shared_with_bots;
            if current.id == host.id {
                host.clients = current.clients;
                host.refuses_this_computer = current.refuses_this_computer;
            }
        }
        self.host = Some(host);
        self.save();
        self.pairing = Some(Pairing {
            local,
            secret,
            since: Instant::now(),
            peer: None,
        });
        self.update_wanted();
        self.tell(local, json!({"type":"code","link":link}));
    }

    fn confirm(&mut self, local: u64, shown: Option<&str>, accept: bool) {
        let Some(pairing) = self
            .pairing
            .as_ref()
            .filter(|pairing| pairing.local == local)
        else {
            return;
        };
        let Some(peer) = pairing.peer else { return };
        let Some(Phone::Confirming {
            key, label, code, ..
        }) = self.phones.get(&peer)
        else {
            return;
        };
        // The answer is about the digits on the screen. Another phone may have
        // taken the place of the one that showed them.
        if accept && shown != Some(code) {
            return;
        }
        let (Some(host), true) = (&self.host, accept) else {
            self.end_pairing(false);
            return;
        };
        let (account, tenant) = (self.account.clone(), host.tenant.clone());
        let id = host.id.clone().unwrap_or_default();
        let (key, label, inputs) = (key.clone(), label.clone(), self.inputs.clone());
        tokio::spawn(async move {
            let result = register(&account, &tenant, &id, label, key, false).await;
            let _ = inputs.send(Input::Paired(local, peer, result));
        });
    }

    fn paired(
        &mut self,
        local: u64,
        peer: u32,
        result: std::result::Result<store::Client, String>,
    ) {
        let client = match result {
            Ok(client) => client,
            Err(message) => {
                self.tell(local, json!({"type":"failed","message":message}));
                self.end_pairing(false);
                return;
            }
        };
        let current = self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.peer == Some(peer));
        let label = client.label.clone();
        if let Some(host) = self.host.as_mut().filter(|_| current) {
            let key = client.public_key.clone();
            host.clients
                .retain(|held| held.public_key != client.public_key);
            host.clients.push(client);
            self.workspace.forget(&key);
            self.forget_phone(&key);
            self.bind_workspace();
            self.jobs.bind(self.host.as_ref());
            self.save();
            self.waits_for_terminals = Instant::now();
            self.end_pairing(true);
            self.tell(local, json!({"type":"paired","label":label}));
        } else {
            // The phone left while the owner confirmed. It can pair again.
            self.tell(
                local,
                json!({"type":"failed","message":"the phone disconnected"}),
            );
        }
    }

    /// The app on this computer showed that it runs as this user.
    fn admit_here(&mut self, peer: u32, key: String, label: String) {
        let Some(host) = &self.host else { return };
        let (account, tenant) = (self.account.clone(), host.tenant.clone());
        let id = host.id.clone().unwrap_or_default();
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            let result = register(&account, &tenant, &id, label, key, true).await;
            let _ = inputs.send(Input::PairedHere(peer, result));
        });
    }

    fn paired_here(&mut self, peer: u32, result: std::result::Result<store::Client, String>) {
        let waits = matches!(self.phones.get(&peer), Some(Phone::Confirming { .. }));
        let mut gone = Vec::new();
        let accepted = match (result, &mut self.host) {
            // The owner may have removed this app while the server was asked.
            (Ok(client), Some(host))
                if waits && host.id.is_some() && !host.refuses_this_computer =>
            {
                // One app per computer: whoever lost its key gets a new place.
                gone.extend(host.clients.iter().filter(|c| c.this_computer).cloned());
                host.clients
                    .retain(|held| !held.this_computer && held.public_key != client.public_key);
                let key = client.public_key.clone();
                let label = client.label.clone();
                host.clients.push(client);
                self.workspace.forget(&key);
                self.save();
                self.drop_unknown_phones();
                self.update_wanted();
                if let Some(pairing) = &self.pairing {
                    self.tell(pairing.local, json!({"type":"here","label":label}));
                }
                true
            }
            (Ok(client), _) => {
                gone.push(client);
                false
            }
            (Err(message), _) => {
                self.problem = Some(message);
                false
            }
        };
        self.answer_pairing(peer, accepted);
        // The server knows a key that came again by the same id.
        if let Some(host) = &self.host {
            gone.retain(|old| host.clients.iter().all(|held| held.id != old.id));
        }
        if let Some(host) = self.host.clone().filter(|_| !gone.is_empty()) {
            let account = self.account.clone();
            tokio::spawn(async move {
                let id = host.id.unwrap_or_default();
                for client in gone {
                    let _ = account.unpair(&host.tenant, &id, &client.id).await;
                }
            });
        }
    }

    fn end_pairing(&mut self, accepted: bool) {
        let Some(pairing) = self.pairing.take() else {
            return;
        };
        self.pairing_ended = Some(Instant::now());
        if let Some(peer) = pairing.peer {
            self.answer_pairing(peer, accepted);
        }
        // `sweep` disconnects, once the phone has had time to read the answer.
    }

    fn answer_pairing(&mut self, peer: u32, accepted: bool) {
        let label = self.host.as_ref().map(|host| host.label.clone());
        if let Some(Phone::Confirming { channel, .. }) = self.phones.get_mut(&peer) {
            let message = if accepted {
                json!({"type":"paired","label":label})
            } else {
                json!({"type":"refused"})
            };
            if let Ok(frames) = channel.seal(message.to_string().as_bytes()) {
                for frame in frames {
                    let _ = self.relay.send(Said::Frame { peer, frame });
                }
            }
        }
        self.phones.remove(&peer);
        // An accepted phone leaves by itself once it has read the answer.
        if !accepted {
            let _ = self.relay.send(Said::Drop { peer });
        }
    }

    // --- Phones ---

    fn relay_text(&mut self, value: &Value) {
        let peer = value["peer"]
            .as_u64()
            .and_then(|peer| u32::try_from(peer).ok());
        match (value["type"].as_str(), peer) {
            (Some("ready"), _) => {
                self.connected = true;
                self.problem = None;
            }
            (Some("asked"), _) => self.take_questions(),
            (Some("joined"), Some(peer)) => self.joined(peer, value),
            (Some("left"), Some(peer)) => {
                self.phones.remove(&peer);
                self.join_left(peer);
                if let Some(pairing) = self
                    .pairing
                    .as_mut()
                    .filter(|pairing| pairing.peer == Some(peer))
                {
                    pairing.peer = None;
                    let local = pairing.local;
                    self.tell(local, json!({"type":"left"}));
                }
                self.count_phones();
            }
            _ => {}
        }
    }

    fn joined(&mut self, peer: u32, value: &Value) {
        let Some(private) = self.host.as_ref().and_then(|host| host.private().ok()) else {
            return self.drop_phone(peer);
        };
        let handshake = match value["role"].as_str() {
            Some("pairing") => {
                let secret = match (&self.pairing, &self.here) {
                    (Some(pairing), _) if pairing.since.elapsed() < PAIRING_LIFETIME => {
                        Some(&pairing.secret)
                    }
                    (None, Some(offer))
                        if self.host.as_ref().is_some_and(|h| !h.refuses_this_computer) =>
                    {
                        Some(&offer.secret)
                    }
                    _ => None,
                };
                // Without a code, only a paired phone can let another one in.
                let paired = self.host.as_ref().is_some_and(|h| !h.clients.is_empty());
                if secret.is_none() && !paired {
                    return self.drop_phone(peer);
                }
                Handshake::pairing(&private, secret).map(|handshake| (handshake, None))
            }
            // The relay names the key; this Mac's own list admits it.
            Some("client") => {
                let known = value["key"].as_str().filter(|key| {
                    self.host
                        .as_ref()
                        .is_some_and(|host| host.client(key).is_some())
                });
                let Some((key, bytes)) =
                    known.and_then(|key| Some((key, crate::cipher::parse_key(key)?)))
                else {
                    return self.drop_phone(peer);
                };
                Handshake::paired(&private, &bytes)
                    .map(|handshake| (handshake, Some(key.to_owned())))
            }
            _ => return self.drop_phone(peer),
        };
        match handshake {
            Ok((handshake, key)) => {
                let shaking: Vec<(u32, Instant)> = self
                    .phones
                    .iter()
                    .filter_map(|(peer, phone)| match phone {
                        Phone::Shaking { since, .. } => Some((*peer, *since)),
                        _ => None,
                    })
                    .collect();
                if shaking.len() >= MOST_SHAKING
                    && let Some((oldest, _)) = shaking.iter().min_by_key(|(_, since)| *since)
                {
                    self.drop_phone(*oldest);
                }
                self.phones.insert(
                    peer,
                    Phone::Shaking {
                        handshake: Box::new(handshake),
                        key,
                        since: Instant::now(),
                    },
                );
            }
            Err(_) => self.drop_phone(peer),
        }
    }

    fn frame(&mut self, peer: u32, frame: &[u8]) {
        match self.phones.get_mut(&peer) {
            Some(Phone::Shaking { handshake, .. }) => {
                let Ok(step) = handshake.receive(frame) else {
                    return self.drop_phone(peer);
                };
                let finished = handshake.finished();
                if let Some(frame) = step.reply {
                    let _ = self.relay.send(Said::Frame { peer, frame });
                }
                if finished {
                    self.shaken(peer, &step.payload);
                }
            }
            Some(Phone::Ready { channel, key, .. }) => match channel.open(frame) {
                Ok(None) => {}
                Ok(Some(message)) => {
                    let key = key.clone();
                    match serde_json::from_slice::<Value>(&message) {
                        Ok(request)
                            if message.len() > 262_144
                                && request["method"]
                                    .as_str()
                                    .is_some_and(|m| m.starts_with("workspace.")) =>
                        {
                            self.drop_phone(peer)
                        }
                        Ok(request) => self.request(peer, &key, &request),
                        Err(_) => self.drop_phone(peer),
                    }
                }
                Err(_) => self.drop_phone(peer),
            },
            Some(Phone::Joining { channel, .. }) => match channel.open(frame) {
                Ok(None) => {}
                Ok(Some(message)) => self.ask_to_join(peer, &message),
                Err(_) => self.drop_phone(peer),
            },
            // Nothing to say before the owner agreed.
            Some(Phone::Confirming { .. }) => self.drop_phone(peer),
            None => {}
        }
    }

    fn shaken(&mut self, peer: u32, payload: &[u8]) {
        let Some(Phone::Shaking { handshake, key, .. }) = self.phones.remove(&peer) else {
            return;
        };
        let (code, phone_key) = (handshake.code(), handshake.phone_key());
        let (joins, hash) = (handshake.joins(), handshake.hash());
        let Ok(channel) = handshake.into_channel() else {
            return self.drop_phone(peer);
        };
        if let Some(key) = key {
            // One connection per phone: a new one takes over.
            let older: Vec<u32> = self
                .phones
                .iter()
                .filter(
                    |(_, phone)| matches!(phone, Phone::Ready { key: held, .. } if *held == key),
                )
                .map(|(peer, _)| *peer)
                .collect();
            for peer in older {
                self.drop_phone(peer);
            }
            self.phones.insert(
                peer,
                Phone::Ready {
                    channel,
                    key,
                    open: None,
                },
            );
            self.count_phones();
            return;
        }
        let said = serde_json::from_slice::<Value>(payload).unwrap_or_default();
        let label = said["label"]
            .as_str()
            .map(clean_label)
            .filter(|label| !label.is_empty());
        if joins {
            let committed = said["commit"].as_str().and_then(crate::cipher::parse_key);
            let (Some(key), Some(label), Some(committed), Ok(own)) =
                (phone_key, label, committed, here::random())
            else {
                return self.drop_phone(peer);
            };
            let join = Join::new(hash, committed, own);
            return self.begin_join(peer, channel, key, label, join);
        }
        if !said["proof"].is_null() {
            let admits = self
                .host
                .as_ref()
                .is_some_and(|host| !host.refuses_this_computer);
            let (Some(key), Some(label), true) = (phone_key, label, admits) else {
                return self.drop_phone(peer);
            };
            if !self.here.as_mut().is_some_and(|o| o.take(&said["proof"])) {
                return self.drop_phone(peer);
            }
            self.offer_here();
            self.phones.insert(
                peer,
                Phone::Confirming {
                    channel,
                    key: key.clone(),
                    label: label.clone(),
                    code,
                },
            );
            return self.admit_here(peer, key, label);
        }
        let (Some(pairing), Some(key), Some(label)) = (
            self.pairing
                .as_mut()
                .filter(|pairing| pairing.peer.is_none()),
            phone_key,
            label,
        ) else {
            return self.drop_phone(peer);
        };
        pairing.peer = Some(peer);
        let local = pairing.local;
        self.phones.insert(
            peer,
            Phone::Confirming {
                channel,
                key,
                label: label.clone(),
                code: code.clone(),
            },
        );
        self.tell(local, json!({"type":"confirm","label":label,"code":code}));
    }

    // --- Phones that join without a code ---

    /// Whether a phone may ask now. One at a time, so that the digits on the
    /// paired phone are those of the phone in the owner's hand.
    fn may_join(&self) -> bool {
        let recent = self
            .failed_joins
            .iter()
            .filter(|failed| failed.elapsed() < JOINS_PAUSE)
            .count();
        self.join.is_none()
            && recent < MOST_FAILED_JOINS
            && self.host.as_ref().is_some_and(|h| !h.clients.is_empty())
            && !self
                .phones
                .values()
                .any(|phone| matches!(phone, Phone::Joining { .. }))
    }

    fn begin_join(
        &mut self,
        peer: u32,
        mut channel: Channel,
        key: String,
        label: String,
        join: Join,
    ) {
        let free = self.may_join();
        let message = if free {
            json!({"type":"join","number":join.own()})
        } else {
            json!({"type":"refused","reason":"busy"})
        };
        let Ok(frames) = channel.seal(message.to_string().as_bytes()) else {
            return self.drop_phone(peer);
        };
        for frame in frames {
            let _ = self.relay.send(Said::Frame { peer, frame });
        }
        if !free {
            return self.drop_phone(peer);
        }
        self.phones.insert(
            peer,
            Phone::Joining {
                channel,
                key,
                label,
                join,
                since: Instant::now(),
            },
        );
    }

    /// The phone showed its number: both sides now know the digits.
    fn ask_to_join(&mut self, peer: u32, message: &[u8]) {
        let Some(Phone::Joining {
            channel,
            key,
            label,
            join,
            ..
        }) = self.phones.remove(&peer)
        else {
            return;
        };
        let code = serde_json::from_slice::<Value>(message)
            .ok()
            .and_then(|said| crate::cipher::parse_key(said["number"].as_str()?))
            .and_then(|number| join.code(&number));
        let Some(code) = code else {
            self.join_failed();
            return self.drop_phone(peer);
        };
        self.join = Some(JoinRequest {
            id: uuid::Uuid::new_v4().to_string(),
            peer,
            label: label.clone(),
            code: code.clone(),
            since: Instant::now(),
            allowed: None,
        });
        self.phones.insert(
            peer,
            Phone::Confirming {
                channel,
                key,
                label,
                code,
            },
        );
        self.tell_phones(&self.join_event());
    }

    fn join_event(&self) -> Value {
        let join = self
            .join
            .as_ref()
            .filter(|join| join.allowed.is_none())
            .map(|join| json!({"id":join.id,"label":join.label,"code":join.code}));
        json!({"event":{"type":"join","join":join}})
    }

    fn join_failed(&mut self) {
        self.failed_joins.push_back(Instant::now());
        while self.failed_joins.len() > MOST_FAILED_JOINS {
            self.failed_joins.pop_front();
        }
    }

    /// The request is over, whatever became of it.
    fn end_join(&mut self, accepted: bool) {
        let Some(join) = self.join.take() else { return };
        if accepted {
            self.failed_joins.clear();
        } else {
            self.join_failed();
        }
        self.answer_pairing(join.peer, accepted);
        self.tell_phones(&self.join_event());
    }

    /// The phone went away. If someone just let it in, `join_registered`
    /// answers them and gives its place back.
    fn join_left(&mut self, peer: u32) {
        if self
            .join
            .as_ref()
            .is_some_and(|join| join.peer == peer && join.allowed.is_none())
        {
            self.end_join(false);
        }
    }

    /// `None` when the answer follows once the server knows the phone.
    fn answer_join(&mut self, phone: &str, id: &Value, params: &Value) -> Option<Answer> {
        let over = || Some(Err(("not_found", "this request is over".into())));
        let Some(join) = self
            .join
            .as_mut()
            .filter(|join| join.allowed.is_none() && params["join"] == join.id.as_str())
        else {
            return over();
        };
        match params["decision"].as_str() {
            Some("deny") => {
                self.end_join(false);
                return Some(Ok(json!({})));
            }
            // As for approvals, the phone checked who holds it. And the yes is
            // about the digits that it showed.
            Some("allow") if params["verified"] == true && params["code"] == join.code.as_str() => {
            }
            _ => return Some(Err(("invalid", "unknown answer".into()))),
        }
        let peer = join.peer;
        let (Some(Phone::Confirming { key, label, .. }), Some(host)) =
            (self.phones.get(&peer), &self.host)
        else {
            return over();
        };
        join.allowed = Some((phone.to_owned(), id.clone()));
        let (account, tenant) = (self.account.clone(), host.tenant.clone());
        let host = host.id.clone().unwrap_or_default();
        let (key, label, inputs) = (key.clone(), label.clone(), self.inputs.clone());
        tokio::spawn(async move {
            let result = register(&account, &tenant, &host, label, key, false).await;
            let _ = inputs.send(Input::Joined(host, peer, result));
        });
        // The other phones need not ask any more.
        self.tell_phones(&self.join_event());
        None
    }

    fn join_registered(
        &mut self,
        host_id: &str,
        peer: u32,
        result: std::result::Result<store::Client, String>,
    ) {
        let Some((phone, id)) = self
            .join
            .as_ref()
            .filter(|join| join.peer == peer)
            .and_then(|join| join.allowed.clone())
        else {
            return;
        };
        let waits = matches!(self.phones.get(&peer), Some(Phone::Confirming { .. }));
        // The one who said yes may have been removed while the server was asked.
        let host = self.host.as_mut().filter(|host| {
            host.id.as_deref() == Some(host_id) && waits && host.client(&phone).is_some()
        });
        let (accepted, answer) = match (result, host) {
            (Ok(client), Some(host)) => {
                let key = client.public_key.clone();
                host.clients.retain(|held| held.public_key != key);
                host.clients.push(client);
                self.workspace.forget(&key);
                self.forget_phone(&key);
                self.save();
                self.update_wanted();
                (true, Ok(json!({})))
            }
            (Ok(client), None) => {
                // It has a place at the server that nobody here stands for.
                if let Some(host) = self.host.clone().filter(|host| {
                    host.id.as_deref() == Some(host_id)
                        && host.clients.iter().all(|held| held.id != client.id)
                }) {
                    let account = self.account.clone();
                    tokio::spawn(async move {
                        let id = host.id.unwrap_or_default();
                        let _ = account.unpair(&host.tenant, &id, &client.id).await;
                    });
                }
                let message = "the new phone disconnected".to_owned();
                (false, Err(("not_found", message)))
            }
            (Err(message), _) => (false, Err(("failed", message))),
        };
        self.end_join(accepted);
        self.answer(&phone, &id, answer);
    }

    fn send(&mut self, peer: u32, message: &Value) {
        let Some(Phone::Ready { channel, .. }) = self.phones.get_mut(&peer) else {
            return;
        };
        match channel.seal(message.to_string().as_bytes()) {
            Ok(frames) => {
                for frame in frames {
                    let _ = self.relay.send(Said::Frame { peer, frame });
                }
            }
            Err(_) => self.drop_phone(peer),
        }
    }

    fn peer_of(&self, key: &str) -> Option<u32> {
        self.phones
            .iter()
            .find(|(_, phone)| matches!(phone, Phone::Ready { key: held, .. } if held == key))
            .map(|(peer, _)| *peer)
    }

    fn reply(id: &Value, answer: Answer) -> Value {
        match answer {
            Ok(result) => json!({"id":id,"result":result}),
            Err((code, message)) => json!({"id":id,"error":{"code":code,"message":message}}),
        }
    }

    fn answer(&mut self, phone: &str, id: &Value, answer: Answer) {
        let reply = Self::reply(id, answer);
        if let Some(held) = id
            .as_str()
            .and_then(|id| self.replies.get_mut(phone)?.answers.get_mut(id))
            && held.is_none()
        {
            *held = Some(reply.clone());
        }
        // The phone may have reconnected since it asked.
        if let Some(peer) = self.peer_of(phone) {
            self.send(peer, &reply);
        }
    }

    fn request(&mut self, peer: u32, phone: &str, request: &Value) {
        let id = &request["id"];
        let Some(text) = id.as_str().filter(|id| !id.is_empty() && id.len() <= 64) else {
            return self.drop_phone(peer);
        };
        let method = request["method"].as_str().unwrap_or_default();
        let workspace = method.starts_with("workspace.");
        if workspace
            && (self.workspace_needs_inventory
                || !matches!(self.phones.get(&peer),Some(Phone::Ready{key,..}) if key==phone)
                || self
                    .host
                    .as_ref()
                    .and_then(|host| host.client(phone))
                    .is_none())
        {
            return self.drop_phone(peer);
        }
        if matches!(
            method,
            "session.create"
                | "workspace.start"
                | "workspace.cancel"
                | "session.createWithModel"
                | "session.prompt"
                | "session.promptWithModel"
                | "session.abort"
                | "session.model"
                | "session.mode"
                | "session.archive"
                | "session.delete"
                | "approval.answer"
                | "rules.remove"
                | "join.answer"
                | "folders.add"
                | "folders.browse"
        ) || (method == "session.app" && request["params"]["action"] == "call")
        {
            let replies = self.replies.entry(phone.to_owned()).or_default();
            if let Some(held) = replies.answers.get(text) {
                // Still running: its answer follows.
                if let Some(reply) = held.clone() {
                    self.send(peer, &reply);
                }
                return;
            }
            replies.answers.insert(text.to_owned(), None);
            replies.order.push_back(text.to_owned());
            if replies.order.len() > REMEMBERED
                && let Some(oldest) = replies.order.pop_front()
            {
                replies.answers.remove(&oldest);
            }
        }
        if workspace {
            let inputs = self.inputs.clone();
            let answer = if request.as_object().is_some_and(|fields| fields.len() == 3) {
                self.workspace.request(
                    phone,
                    id,
                    method,
                    &request["params"],
                    &mut self.jobs,
                    move |event| {
                        let _ = inputs.send(Input::Workspace(event));
                    },
                )
            } else {
                Some(Err(("invalid", "invalid workspace request".into())))
            };
            if let Some(answer) = answer {
                if matches!(method, "workspace.start" | "workspace.cancel") {
                    self.answer(phone, id, answer);
                } else {
                    // A read can reuse a request ID. Never cache the private response.
                    self.send(peer, &Self::reply(id, answer));
                }
            }
            return;
        }
        if let Some(answer) = self.perform(peer, phone, id, method, &request["params"]) {
            self.answer(phone, id, answer);
        }
    }

    /// `None` when the answer follows later.
    fn perform(
        &mut self,
        peer: u32,
        phone: &str,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Answer> {
        let session = params["session"].as_str().unwrap_or_default().to_owned();
        // The owner may have gone on at the computer while no phone watched.
        if matches!(
            method,
            "session.open"
                | "session.prompt"
                | "session.promptWithModel"
                | "session.model"
                | "models.list"
        ) {
            self.follow_agents(std::slice::from_ref(&session));
        }
        if matches!(
            method,
            "session.prompt"
                | "session.promptWithModel"
                | "session.abort"
                | "session.model"
                | "session.mode"
                | "session.app"
                | "models.list"
        ) && self.live(&session).is_ok_and(|live| live.bot.is_some())
        {
            return Some(Err((
                "invalid",
                "a Bot asked for this work; continue it through Tachyon Cloud".into(),
            )));
        }
        if matches!(method, "session.prompt" | "models.list") && self.must_wait(&session) {
            self.later.entry(session).or_default().push(Later {
                phone: phone.to_owned(),
                id: id.clone(),
                method: method.to_owned(),
                params: params.clone(),
            });
            return None;
        }
        match method {
            "hello" => {
                if params["protocol"] != 1 {
                    return Some(Err(("invalid", "update pi-rs or the app".into())));
                }
                let catalog = self.catalog.clone();
                let added = self.folders.list().to_vec();
                let label = self.host.as_ref().map(|host| host.label.clone());
                let instance = self.instance.clone();
                let garden = self.workspace.garden.clone();
                if self.join.is_some() {
                    self.send(peer, &self.join_event());
                }
                // The next sweep looks at the battery and tells it.
                (self.power, self.power_read) = (None, None);
                self.beside(phone, id, move || {
                    Ok(json!({
                        "protocol":1,"instance":instance,"label":label,"aiReview":true,
                        "version":env!("CARGO_PKG_VERSION"),
                        "folders":folder_entries(&added, &catalog),
                        "model_selection":true,"mode_selection":true,
                        "session_archive":true,"join":true,"allow_always":true,
                        "folder_add":true,"folder_browse":true,
                        "workspace_vm":garden.is_some_and(|garden|garden.available())
                    }))
                })
            }
            "sessions.list" => {
                let archived = params["archived"] == true;
                let list = self.list();
                self.beside(phone, id, move || {
                    Ok(json!({"sessions":list.sessions(archived)}))
                })
            }
            "session.open" => Some(self.open(peer, &session, params)),
            "session.close" => {
                if let Some(Phone::Ready { open, .. }) = self.phones.get_mut(&peer)
                    && open.as_ref().is_some_and(|open| open.session == session)
                {
                    *open = None;
                }
                Some(Ok(json!({})))
            }
            "session.create" => self.create(phone, id, params, None),
            "session.prompt" => {
                // Older phones send only the session and text. Preserve
                // their chosen plan across sign-out and worker restarts too.
                let saved = match self.live(&session) {
                    Ok(live) => live.transcript.model.as_ref(),
                    Err(error) => return Some(Err(error)),
                };
                if let Some((provider, model)) = saved
                    && (provider == models::CHATGPT || Agent::of(provider).is_some())
                {
                    let mut checked = params.clone();
                    checked["provider"] = json!(provider);
                    checked["id"] = json!(model);
                    return self.perform(peer, phone, id, "session.promptWithModel", &checked);
                }
                self.prompt(phone, id, &session, params, None)
            }
            "session.abort" => Some(self.abort(&session)),
            "models.list" => self.models(phone, id, &session),
            "folders.add" => Some(self.add_folder(params)),
            "folders.browse" => Some(self.browse_folder(params)),
            "models.forFolder" => {
                let folder = match self.known_folder(params) {
                    Ok(folder) => folder,
                    Err(error) => return Some(Err(error)),
                };
                self.folder_catalog(phone, id, folder, None, self.programs.clone());
                None
            }
            "session.model" | "session.createWithModel" | "session.promptWithModel" => {
                if params["provider"] != models::CHATGPT {
                    return self.choose(phone, id, method, params);
                }
                let later = Later {
                    phone: phone.to_owned(),
                    id: id.clone(),
                    method: method.to_owned(),
                    params: params.clone(),
                };
                let (inputs, pi, directory) =
                    (self.inputs.clone(), self.pi.clone(), self.directory.clone());
                tokio::spawn(async move {
                    let ready = models::signed_in(&pi, &directory).await;
                    let _ = inputs.send(Input::ChatGptChecked(later, pi, ready));
                });
                None
            }
            "session.mode" => Some(self.select_mode(&session, params)),
            "session.archive" | "session.delete" => {
                self.put_away(phone, id, method, &session, params)
            }
            "approval.answer" => Some(self.decide(phone, &session, params)),
            "rules.list" => Some(
                Rules::load(&self.directory)
                    .map(|rules| json!({"rules":rules.shown()}))
                    .map_err(|error| ("failed", error.to_string())),
            ),
            "rules.remove" => {
                let rule = params["rule"].as_str().unwrap_or_default();
                let removed = Rules::load(&self.directory)
                    .and_then(|mut rules| rules.remove(&self.directory, rule));
                Some(match removed {
                    Ok(true) => Ok(json!({})),
                    Ok(false) => Err(("not_found", "this rule was already removed".into())),
                    Err(error) => Err(("failed", error.to_string())),
                })
            }
            "join.answer" => self.answer_join(phone, id, params),
            "session.app" => {
                let (live, item) = match self.live(&session) {
                    Ok(live) => (live, params["item"].as_str().unwrap_or_default()),
                    Err(error) => return Some(Err(error)),
                };
                let Some(app) = live.transcript.app(item).cloned() else {
                    return Some(Err(("not_found", "this page is no longer kept".into())));
                };
                let Some(request) = mcp_app::request(&app, params) else {
                    return Some(Err(("invalid", "unknown action".into())));
                };
                let folder = live.folder.clone();
                let (inputs, pi) = (self.inputs.clone(), self.pi.clone());
                let (phone, id) = (phone.to_owned(), id.clone());
                tokio::spawn(async move {
                    let answer = mcp_app::answer(&pi, &folder, app, request)
                        .await
                        .map_err(|error| ("failed", error));
                    let _ = inputs.send(Input::Finished { phone, id, answer });
                });
                None
            }
            "session.diff" => {
                let folder = match self.live(&session) {
                    Ok(live) => live.folder.clone(),
                    Err(error) => return Some(Err(error)),
                };
                let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
                tokio::spawn(async move {
                    let answer = session::working_diff(folder)
                        .await
                        .map_err(|error| ("failed", error));
                    let _ = inputs.send(Input::Finished { phone, id, answer });
                });
                None
            }
            _ => Some(Err(("invalid", "unknown method".into()))),
        }
    }

    /// Read files without holding up other phones.
    fn beside(
        &self,
        phone: &str,
        id: &Value,
        work: impl FnOnce() -> Answer + Send + 'static,
    ) -> Option<Answer> {
        let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
        tokio::task::spawn_blocking(move || {
            let _ = inputs.send(Input::Finished {
                phone,
                id,
                answer: work(),
            });
        });
        None
    }

    /// The session, read from its file when nothing holds it yet.
    fn live(&mut self, id: &str) -> std::result::Result<&mut Live, (&'static str, String)> {
        let missing = || ("not_found", "this session no longer exists".to_owned());
        // Only a full ID that names a stored session: never a path or prefix.
        if uuid::Uuid::parse_str(id).is_err() {
            return Err(missing());
        }
        if !self.sessions.contains_key(id) {
            let catalog = self.catalog.clone();
            let live = tokio::task::block_in_place(|| {
                let path = path_of(&catalog, id).or_else(|| {
                    sessions(&catalog);
                    path_of(&catalog, id)
                })?;
                if let Some(agent) = catalog.roots.owner(&path) {
                    return Live::load_agent(agent, &path).ok();
                }
                let live = Live::load(&path).ok()?;
                Some(live.for_bot(Bot::of(&catalog.bots, &path)))
            })
            .filter(|live| live.id == id)
            .ok_or_else(missing)?;
            self.sessions.insert(id.to_owned(), live);
        }
        let live = self.sessions.get_mut(id).ok_or_else(missing)?;
        live.used = Instant::now();
        Ok(live)
    }

    fn open(&mut self, peer: u32, id: &str, params: &Value) -> Answer {
        let (epoch, after) = (params["epoch"].as_str(), params["after"].as_u64());
        let directory = self.directory.clone();
        let live = self.live(id)?;
        live.transcript.flush();
        let mode = live.gate(&directory).mode();
        let continued = epoch
            .zip(after)
            .and_then(|(epoch, after)| live.transcript.since(epoch, after));
        let reset = continued.is_none();
        let events: Vec<Value> = continued
            .unwrap_or_default()
            .into_iter()
            .map(|(_, event)| event)
            .collect();
        let answer = json!({
            "session":live.summary(),"epoch":live.transcript.epoch(),"seq":live.transcript.seq(),
            "reset":reset,"mode":mode.wire(),"aiReview":mode == Mode::Ai,
            "items":if reset { live.transcript.snapshot() } else { Vec::new() },
            "events":events,
            "approvals":live.asked.values().map(|asked| asked.shown.clone()).collect::<Vec<_>>(),
            "model":live.transcript.model.as_ref().map(|(provider, id)| json!({"provider":provider,"id":id}))
        });
        let seq = live.transcript.seq();
        if let Some(Phone::Ready { open, .. }) = self.phones.get_mut(&peer) {
            *open = Some(Open {
                session: id.to_owned(),
                seq,
            });
        }
        Ok(answer)
    }

    /// Send every phone the events of its open session it has not received.
    fn publish(&mut self) {
        let mut out = Vec::new();
        for (peer, phone) in &mut self.phones {
            let Phone::Ready {
                open: Some(open), ..
            } = phone
            else {
                continue;
            };
            let Some(live) = self.sessions.get(&open.session) else {
                continue;
            };
            let epoch = live.transcript.epoch();
            for (seq, event) in live.transcript.since(epoch, open.seq).unwrap_or_default() {
                out.push((
                    *peer,
                    json!({"event":event,"session":open.session,"epoch":epoch,"seq":seq}),
                ));
            }
            open.seq = live.transcript.seq();
        }
        for (peer, message) in out {
            self.send(peer, &message);
        }
        self.keep_awake();
    }

    /// The session was read again: its new epoch makes phones start over.
    fn reopen(&mut self, id: &str) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let before = live.transcript.seq();
        live.emit_state();
        for phone in self.phones.values_mut() {
            if let Phone::Ready {
                open: Some(open), ..
            } = phone
                && open.session == id
            {
                open.seq = before;
            }
        }
    }

    fn sessions_changed(&mut self) {
        self.tell_phones(&json!({"event":{"type":"sessions"}}));
    }

    fn tell_phones(&mut self, message: &Value) {
        let peers: Vec<u32> = self.phones.keys().copied().collect();
        for peer in peers {
            self.send(peer, message);
        }
    }

    fn look_at_power(&mut self) {
        let watched = self
            .phones
            .values()
            .any(|phone| matches!(phone, Phone::Ready { .. }));
        if !watched
            || self
                .power_read
                .is_some_and(|read| read.elapsed() < power::EVERY)
        {
            return;
        }
        self.power_read = Some(Instant::now());
        let inputs = self.inputs.clone();
        tokio::spawn(async move {
            let _ = inputs.send(Input::Power(power::read().await));
        });
    }

    fn power_is(&mut self, power: Value) {
        if self.power.as_ref() != Some(&power) {
            self.tell_phones(&json!({"event":{"type":"power","power":power}}));
            self.power = Some(power);
        }
    }

    // --- Acting on a session ---

    fn choose(&mut self, phone: &str, id: &Value, method: &str, params: &Value) -> Option<Answer> {
        let Some(choice) = Choice::read(params) else {
            return Some(Err(("invalid", "choose a model".into())));
        };
        if method == "session.createWithModel" {
            return self.create(phone, id, params, Some(choice));
        }
        let session = params["session"].as_str().unwrap_or_default();
        if self.must_wait(session) {
            self.later
                .entry(session.to_owned())
                .or_default()
                .push(Later {
                    phone: phone.to_owned(),
                    id: id.clone(),
                    method: method.to_owned(),
                    params: params.clone(),
                });
            return None;
        }
        if method == "session.promptWithModel" {
            let live = match self.live(session) {
                Ok(live) => live,
                Err(error) => return Some(Err(error)),
            };
            if !live
                .transcript
                .model
                .as_ref()
                .is_some_and(|(provider, model)| {
                    provider == &choice.provider && model == &choice.id
                })
            {
                return Some(Err((
                    "model_unavailable",
                    "the model changed on the computer".into(),
                )));
            }
            return self.prompt(phone, id, session, params, Some(choice));
        }
        self.select_model(phone, id, session, &choice)
    }

    fn known_folder(&self, params: &Value) -> std::result::Result<PathBuf, (&'static str, String)> {
        let folder = PathBuf::from(params["folder"].as_str().unwrap_or_default());
        let catalog = self.catalog.clone();
        let known = tokio::task::block_in_place(|| {
            sessions(&catalog)
                .iter()
                .any(|known| known.bot.is_none() && known.folder == folder)
        });
        let folder = if known {
            folder
        } else {
            match std::fs::canonicalize(&folder) {
                Ok(canonical) if self.folders.contains(&canonical) => canonical,
                _ => return Err(("not_found", "this folder is not available".into())),
            }
        };
        if !folder.is_dir() {
            return Err(("not_found", "this folder is not available".into()));
        }
        Ok(folder)
    }

    /// Lets a paired phone add a folder of this Mac as a place to start a session.
    fn add_folder(&mut self, params: &Value) -> Answer {
        let raw = params["folder"].as_str().unwrap_or_default();
        let path = PathBuf::from(raw);
        if raw.is_empty() || !path.is_absolute() {
            return Err(("invalid", "the folder must be an absolute path".into()));
        }
        let folder = std::fs::canonicalize(&path)
            .map_err(|_| ("not_found", "this folder is not available".into()))?;
        if !folder.is_dir() {
            return Err(("invalid", "this is not a folder".into()));
        }
        if folder.parent().is_none() {
            return Err(("invalid", "the root folder cannot be used".into()));
        }
        self.folders
            .add(&self.directory, &folder)
            .map_err(|error| ("failed", error.to_string()))?;
        let catalog = self.catalog.clone();
        Ok(json!({"folders": folder_entries(self.folders.list(), &catalog)}))
    }

    /// Lists the folders below one folder of this Mac, starting at the home folder.
    fn browse_folder(&self, params: &Value) -> Answer {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|home| std::fs::canonicalize(&home).unwrap_or(home));
        let raw = params["path"].as_str().unwrap_or_default();
        let path = if raw.is_empty() {
            home.clone()
                .ok_or_else(|| ("not_found", "no home folder".to_string()))?
        } else {
            let path = PathBuf::from(raw);
            if !path.is_absolute() {
                return Err(("invalid", "the folder must be an absolute path".into()));
            }
            path
        };
        let folder = std::fs::canonicalize(&path)
            .map_err(|_| ("not_found", "this folder is not available".into()))?;
        if !folder.is_dir() {
            return Err(("invalid", "this is not a folder".into()));
        }
        let mut entries: Vec<PathBuf> = std::fs::read_dir(&folder)
            .map_err(|_| ("not_found", "this folder is not available".into()))?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                if entry.file_name().to_string_lossy().starts_with('.') {
                    return None;
                }
                let path = entry.path();
                path.is_dir().then_some(path)
            })
            .collect();
        entries.sort_by_key(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().to_lowercase())
                .unwrap_or_default()
        });
        let truncated = entries.len() > 300;
        entries.truncate(300);
        let folders: Vec<Value> = entries
            .iter()
            .map(|path| {
                let mut row = json!({"path":path,"name":session::folder_name(path)});
                if repository::has_git(path) {
                    row["new_worktree"] = json!(true);
                }
                row
            })
            .collect();
        Ok(json!({
            "path":folder,
            "parent":folder.parent().map(Path::to_path_buf),
            "home":home,
            "folders":folders,
            "truncated":truncated
        }))
    }

    fn create(
        &mut self,
        phone: &str,
        id: &Value,
        params: &Value,
        model: Option<Choice>,
    ) -> Option<Answer> {
        let Some(text) = message_text(params) else {
            return Some(Err(("invalid", "write a message first".into())));
        };
        if names_a_command(text) {
            return Some(Err((
                "invalid",
                "commands that start with / run on the computer only".into(),
            )));
        }
        let mode = match params["mode"].as_str() {
            // Review is the default, so it needs no verification here.
            None if params["mode"].is_null() => None,
            Some("ai") => Some(Mode::Ai),
            Some("confirm") => Some(Mode::Confirm),
            Some("auto") if params["verified"] == true => Some(Mode::Auto),
            _ => return Some(Err(("invalid", "this mode cannot be chosen".into()))),
        };
        let Some(apart) = params["worktree"]
            .as_bool()
            .or(params["worktree"].is_null().then_some(false))
        else {
            return Some(Err(("invalid", "say whether to make a worktree".into())));
        };
        // Only folders this Mac already uses with pi-rs.
        let folder = match self.known_folder(params) {
            Ok(folder) => folder,
            Err(error) => return Some(Err(error)),
        };
        let first = FirstMessage {
            phone: phone.to_owned(),
            id: id.clone(),
            text: text.to_owned(),
            model,
            mode,
            worktree: None,
        };
        if apart {
            if !repository::has_git(&folder) {
                return Some(Err(("invalid", "this folder has no Git repository".into())));
            }
            let (inputs, params) = (self.inputs.clone(), params.clone());
            tokio::spawn(async move {
                let made = worktree::add(&folder).await;
                let _ = inputs.send(Input::Apart(Box::new((first, params, made))));
            });
            return None;
        }
        self.start(first, params, folder);
        None
    }

    /// The worktree is there, so the session can start in it.
    fn apart(
        &mut self,
        mut first: FirstMessage,
        params: &Value,
        made: std::result::Result<Worktree, String>,
    ) {
        let made = match made {
            Ok(made) => made,
            Err(reason) => {
                let reason = format!("no worktree was made: {reason}");
                return self.refuse(first, ("failed", reason));
            }
        };
        let folder = made.folder.clone();
        first.worktree = Some(made);
        // The phone may have been removed while it waited.
        let known = |host: &Host| host.client(&first.phone).is_some();
        if !self.host.as_ref().is_some_and(known) {
            return discard(first.worktree);
        }
        self.start(first, params, folder);
    }

    /// Tell the phone that its session did not start.
    fn refuse(&mut self, first: FirstMessage, error: (&'static str, String)) {
        discard(first.worktree);
        self.answer(&first.phone, &first.id, Err(error));
    }

    fn start(&mut self, first: FirstMessage, params: &Value, folder: PathBuf) {
        let agent = first
            .model
            .as_ref()
            .and_then(|model| Agent::of(&model.provider));
        if let Some(agent @ (Agent::Codex | Agent::Antigravity)) = agent {
            // It names the conversation itself, so that comes first.
            let program = match self.programs.path(agent) {
                Ok(program) => program.to_owned(),
                Err(error) => {
                    let error = error.to_string();
                    return self.refuse(first, ("failed", error));
                }
            };
            let (inputs, params) = (self.inputs.clone(), params.clone());
            let roots = self.catalog.roots.clone();
            tokio::spawn(async move {
                let model = first.model.as_ref();
                let begun = roots.begin(agent, &program, &folder, model).await;
                let _ = inputs.send(Input::Begun(Box::new((first, params, folder, begun))));
            });
            return;
        }
        let session = uuid::Uuid::new_v4().to_string();
        let start = Start::New(first.model.as_ref());
        let sender = match self.spawn(&session, &folder, start, agent) {
            Ok(sender) => sender,
            Err(error) => return self.refuse(first, ("failed", error.to_string())),
        };
        self.created(session, folder, params, sender, agent, first);
    }

    /// An agent told how it names the new conversation, or why it cannot start.
    fn begun(
        &mut self,
        first: FirstMessage,
        params: &Value,
        folder: PathBuf,
        begun: std::result::Result<agent::Begun, String>,
    ) {
        let known = |host: &Host| host.client(&first.phone).is_some();
        if !self.host.as_ref().is_some_and(known) {
            return discard(first.worktree);
        }
        match begun {
            Ok(begun) => {
                let (session, agent) = (begun.id().to_owned(), begun.agent());
                let sender = begun.drive(self.lines(&session));
                self.created(session, folder, params, sender, Some(agent), first);
            }
            Err(reason) => self.refuse(first, ("failed", reason)),
        }
    }

    fn created(
        &mut self,
        session: String,
        folder: PathBuf,
        params: &Value,
        sender: mpsc::UnboundedSender<Value>,
        agent: Option<Agent>,
        first: FirstMessage,
    ) {
        self.sessions.insert(
            session.clone(),
            Live {
                driver: Driver::Child(sender),
                review: review::Turn::first(params),
                prompted: Some(Instant::now()),
                notices: Notices::for_phone(),
                agent: agent.map(Stored::new),
                // Its child reports the real path before anything needs it.
                ..Live::new(session.clone(), PathBuf::new(), folder)
            },
        );
        if first.worktree.as_ref().is_some_and(|made| made.stale)
            && let Some(live) = self.sessions.get_mut(&session)
        {
            live.transcript.notice("info", STALE_WORKTREE);
        }
        self.ask_child(&session, None, json!({"type":"get_state"}));
        // The first message waits until the session's file is known to ask.
        self.starting.insert(session, first);
        self.sessions_changed();
    }

    /// Takes what a session's child says.
    fn lines(&self, id: &str) -> impl Fn(Option<Value>) + Send + Sync + 'static {
        let (inputs, session) = (self.inputs.clone(), id.to_owned());
        move |value| {
            let _ = inputs.send(Input::Child(session.clone(), value));
        }
    }

    fn spawn(
        &self,
        id: &str,
        folder: &Path,
        start: Start<'_>,
        agent: Option<Agent>,
    ) -> Result<mpsc::UnboundedSender<Value>> {
        let lines = self.lines(id);
        match agent {
            None => spawn(&self.pi, id, folder, start, lines),
            Some(agent) => {
                let roots = &self.catalog.roots;
                roots.spawn(agent, &self.programs, id, folder, start, lines)
            }
        }
    }

    /// Send a command to a session's child. The phone gets its answer.
    fn ask_child(&mut self, session: &str, phone: Option<(&str, &Value)>, mut command: Value) {
        let id = format!(
            "{}:{}",
            command["type"].as_str().unwrap_or_default(),
            uuid::Uuid::new_v4()
        );
        command["id"] = json!(id);
        if command["type"] == "prompt"
            && let Some(live) = self.sessions.get_mut(session)
            && matches!(live.driver, Driver::Child(_))
        {
            live.unanswered = Some(Instant::now());
        }
        if let Some((phone, request)) = phone {
            if command["type"] == "prompt"
                && self.sessions.get(session).is_some_and(|live| !live.running)
                && self
                    .host
                    .as_ref()
                    .and_then(|host| host.client(phone))
                    .is_some()
            {
                self.jobs.propose(session, &id);
            }
            self.asked.insert(
                id,
                Request {
                    session: session.to_owned(),
                    phone: phone.to_owned(),
                    id: request.clone(),
                    steer: None,
                    plan: (command["type"] == "get_available_models").then(|| self.plan_models()),
                },
            );
        }
        if let Some(Live {
            driver: Driver::Child(sender),
            ..
        }) = self.sessions.get(session)
        {
            let _ = sender.send(command);
        }
    }

    /// Whether a process may still hold this session, or a terminal that
    /// already has it open may not have said so yet.
    fn must_wait(&self, id: &str) -> bool {
        match self.sessions.get(id).map(|live| &live.driver) {
            Some(Driver::Closing) => true,
            Some(Driver::None) | None => self.waits_for_terminals.elapsed() < TERMINALS_ARRIVE,
            _ => false,
        }
    }

    fn resume_later(&mut self) {
        let ready: Vec<String> = self
            .later
            .keys()
            .filter(|session| !self.must_wait(session))
            .cloned()
            .collect();
        for session in ready {
            for later in self.later.remove(&session).unwrap_or_default() {
                let Later {
                    phone,
                    id,
                    method,
                    params,
                } = later;
                // The phone may have been removed while it waited.
                if self
                    .host
                    .as_ref()
                    .is_none_or(|host| host.client(&phone).is_none())
                {
                    continue;
                }
                let peer = self.peer_of(&phone).unwrap_or(0);
                if let Some(answer) = self.perform(peer, &phone, &id, &method, &params) {
                    self.answer(&phone, &id, answer);
                }
            }
        }
    }

    /// Archive a session, take it back, or delete it. Only the conversation is
    /// touched, never the folder it worked in.
    fn put_away(
        &mut self,
        phone: &str,
        id: &Value,
        method: &str,
        session: &str,
        params: &Value,
    ) -> Option<Answer> {
        let delete = method == "session.delete";
        let Some(archived) = params["archived"].as_bool().or(delete.then_some(true)) else {
            return Some(Err(("invalid", "say whether to archive it".into())));
        };
        let starting = self.starting.contains_key(session);
        let live = match self.live(session) {
            Ok(live) => live,
            Err(error) => return Some(Err(error)),
        };
        if delete && live.bot.is_some() {
            return Some(Err((
                "invalid",
                "the worker for Bots keeps this conversation; archive it instead".into(),
            )));
        }
        if archived {
            if starting || live.busy() || live.state() != "idle" {
                return Some(Err(("busy", "this session is still working".into())));
            }
            if delete && matches!(live.driver, Driver::Terminal(_)) {
                return Some(Err(("busy", "a terminal has this session open".into())));
            }
            // An idle child may still write the file while it ends.
            if matches!(live.driver, Driver::Child(_)) {
                live.driver = Driver::Closing;
            }
            if self.must_wait(session) {
                self.later
                    .entry(session.to_owned())
                    .or_default()
                    .push(Later {
                        phone: phone.to_owned(),
                        id: id.clone(),
                        method: method.to_owned(),
                        params: params.clone(),
                    });
                return None;
            }
        }
        let answer = if delete {
            self.delete(session)
        } else {
            self.archive(session, archived)
        };
        if answer.is_ok() {
            self.sessions_changed();
        }
        Some(answer)
    }

    fn archive(&mut self, session: &str, archived: bool) -> Answer {
        let updated = archived
            .then(|| self.live(session).map(|live| live.summary()))
            .transpose()?
            .and_then(|summary| summary["updated_at"].as_u64());
        let directory = &self.directory;
        store::Archive::load(directory)
            .and_then(|mut archive| archive.set(directory, session, updated))
            .map_err(|error| ("failed", error.to_string()))?;
        Ok(json!({}))
    }

    fn delete(&mut self, session: &str) -> Answer {
        let directory = self.directory.clone();
        let live = self.live(session)?;
        let path = live.path.clone();
        let gate = live.gate(&directory);
        let agent = live.agent.as_ref().map(Stored::agent);
        if let Some(agent) = agent
            && self.catalog.roots.open().has(agent, session)
        {
            return Err(("busy", agent.open().into()));
        }
        // pi-rs locks the file it works on, also in a terminal that does not
        // run this extension. Hold the lock until the file is gone.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| ("failed", error.to_string()))?;
        if file.try_lock().is_err() {
            return Err(("busy", "pi has this session open".into()));
        }
        let removed = match agent {
            None => std::fs::remove_file(&path),
            Some(Agent::Claude) => crate::claude::delete(&path),
            Some(Agent::Codex) => {
                // It keeps more than the file, so it removes all of that.
                drop(file);
                let program = self.programs.path(Agent::Codex);
                let program = program.map_err(|error| ("failed", error.to_string()))?;
                tokio::task::block_in_place(|| codex::delete(program, session))
            }
            Some(Agent::Antigravity) => {
                drop(file);
                let program = self.programs.path(Agent::Antigravity);
                let program = program.map_err(|error| ("failed", error.to_string()))?;
                let home = &self.catalog.roots.antigravity;
                tokio::task::block_in_place(|| home.delete(program, session))
            }
        };
        removed.map_err(|error| ("failed", error.to_string()))?;
        gate.forget();
        self.sessions.remove(session);
        // A leftover entry names nothing any more.
        let _ = self.archive(session, false);
        Ok(json!({}))
    }

    /// Make sure something can advance the session.
    fn driven(
        &mut self,
        id: &str,
        choice: Option<&Choice>,
    ) -> std::result::Result<(), (&'static str, String)> {
        let live = self.live(id)?;
        if !matches!(live.driver, Driver::None) {
            return Ok(());
        }
        let folder = live.folder.clone();
        let agent = live.agent.as_ref().map(Stored::agent);
        if !folder.is_dir() {
            return Err(("not_found", "the folder of this session is gone".into()));
        }
        if let Some(agent) = agent
            && self.catalog.roots.open().has(agent, id)
        {
            return Err(("failed", agent.open().into()));
        }
        let sender = self
            .spawn(id, &folder, Start::Resume(choice), agent)
            .map_err(|error| ("failed", error.to_string()))?;
        if let Some(live) = self.sessions.get_mut(id) {
            live.driver = Driver::Child(sender);
            live.elsewhere = false;
        }
        Ok(())
    }

    /// Codex can take a message for a conversation that it has open at the
    /// computer. `None` when this process advances the session itself.
    fn hand_over(
        &mut self,
        phone: &str,
        id: &Value,
        session: &str,
        text: &str,
    ) -> Option<Option<Answer>> {
        let live = self.sessions.get_mut(session)?;
        if live.agent.as_ref().map(Stored::agent) != Some(Agent::Codex)
            || !matches!(live.driver, Driver::None)
            || !self.catalog.roots.open().has(Agent::Codex, session)
        {
            return None;
        }
        if live.running {
            return Some(Some(Err((
                "busy",
                "コンピュータの Codex が作業中です。終わってから送ってください。".into(),
            ))));
        }
        let program = match self.programs.path(Agent::Codex) {
            Ok(program) => program.to_owned(),
            Err(error) => return Some(Some(Err(("failed", error.to_string())))),
        };
        let folder = live.folder.clone();
        let sent = codex::Handed::new(&live.path);
        live.sent = Some(sent.clone());
        let text = text.to_owned();
        let (inputs, session) = (self.inputs.clone(), session.to_owned());
        let (phone, id) = (phone.to_owned(), id.clone());
        tokio::spawn(async move {
            let result =
                codex::hand_over(&program, &folder, &session, &sent, &text, ACCEPTING).await;
            let _ = inputs.send(Input::HandedOver {
                session,
                phone,
                id,
                result,
            });
        });
        Some(None)
    }

    /// Claude Code takes no message of its owner from another program. So a
    /// phone that can follow goes on in a copy, and the conversation that is
    /// open at the computer stays as it is. `None` when nothing is in the way.
    fn fork(
        &mut self,
        phone: &str,
        id: &Value,
        session: &str,
        params: &Value,
        text: &str,
        choice: Option<&Choice>,
    ) -> Option<Option<Answer>> {
        let live = self.sessions.get(session)?;
        if params["fork"] != true
            || live.agent.as_ref().map(Stored::agent) != Some(Agent::Claude)
            || !matches!(live.driver, Driver::None)
            || !self.catalog.roots.open().has(Agent::Claude, session)
        {
            return None;
        }
        if crate::claude::in_turn(&self.catalog.roots.claude, session) {
            return Some(Some(Err((
                "busy",
                "コンピュータの Claude Code が作業中か、そこで返事を待っています。終わってから送ってください。".into(),
            ))));
        }
        let (folder, path) = (live.folder.clone(), live.path.clone());
        if !folder.is_dir() {
            return Some(Some(Err((
                "not_found",
                "the folder of this session is gone".into(),
            ))));
        }
        let mode = live.gate(&self.directory).mode();
        let loaded = tokio::task::block_in_place(|| Live::load_agent(Agent::Claude, &path));
        let mut transcript = match loaded {
            Ok(loaded) => loaded.transcript,
            Err(error) => return Some(Some(Err(("failed", error.to_string())))),
        };
        let name = live.summary()["title"]
            .as_str()
            .filter(|title| !title.is_empty())
            .map(|title| format!("{}{FORKED}", title.trim_end_matches(FORKED)));
        transcript.title.clone_from(&name);
        transcript.notice(
            "info",
            "元の会話はコンピュータの Claude Code で開いたままです。ここからは、写した会話で続けます。元の会話には反映されません。",
        );
        let copy = uuid::Uuid::new_v4().to_string();
        let start = Start::Fork(session, name.as_deref(), choice);
        let sender = match self.spawn(&copy, &folder, start, Some(Agent::Claude)) {
            Ok(sender) => sender,
            Err(error) => return Some(Some(Err(("failed", error.to_string())))),
        };
        let first = FirstMessage {
            phone: phone.to_owned(),
            id: id.clone(),
            text: text.to_owned(),
            model: choice.cloned(),
            mode: Some(mode),
            worktree: None,
        };
        self.created(
            copy.clone(),
            folder,
            params,
            sender,
            Some(Agent::Claude),
            first,
        );
        if let Some(live) = self.sessions.get_mut(&copy) {
            live.transcript = transcript;
        }
        Some(None)
    }

    fn handed_over(
        &mut self,
        session: &str,
        phone: &str,
        id: &Value,
        result: std::result::Result<(), String>,
    ) {
        let asks_here = codex_hook::installed(&self.catalog.roots.codex);
        if result.is_ok()
            && let Ok(live) = self.live(session)
        {
            live.handed = Some(Instant::now());
            live.used = Instant::now();
            live.notices.for_phone = true;
            if !std::mem::replace(&mut live.explained, true) {
                let questions = if asks_here {
                    "確認が必要なときは、ここに出ます。コンピュータの Codex で pi-remote のフックを信頼していないと、コンピュータの画面に出ます。"
                } else {
                    "確認が必要なときは、コンピュータの画面に出ます。ここで答えるには、コンピュータのターミナルで pi-remote codex-approvals on を実行してください。"
                };
                live.transcript.notice(
                    "info",
                    &format!(
                        "コンピュータで開いている Codex が受け取りました。モデルと許可は、そちらの設定で動きます。{questions}"
                    ),
                );
            }
        }
        let answer = result.map(|()| json!({}));
        self.answer(phone, id, answer.map_err(|reason| ("failed", reason)));
    }

    fn prompt(
        &mut self,
        phone: &str,
        id: &Value,
        session: &str,
        params: &Value,
        choice: Option<Choice>,
    ) -> Option<Answer> {
        let Some(text) = message_text(params) else {
            return Some(Err(("invalid", "write a message first".into())));
        };
        if names_a_command(text) {
            return Some(Err((
                "invalid",
                "commands that start with / run on the computer only".into(),
            )));
        }
        if self.starting.contains_key(session) {
            return Some(Err(("busy", "this session is still starting".into())));
        }
        if let Some(answer) = self.hand_over(phone, id, session, text) {
            return answer;
        }
        if let Some(answer) = self.fork(phone, id, session, params, text, choice.as_ref()) {
            return answer;
        }
        // A plain --resume can pick the first configured model even when
        // the file holds the last choice. Use only a checked selection.
        if let Err(error) = self.driven(session, choice.as_ref()) {
            return Some(Err(error));
        }
        let live = self.sessions.get_mut(session)?;
        // A resumed worker can have a different default than the saved
        // transcript. Check its actual provider before giving it the text.
        if matches!(live.driver, Driver::Child(_))
            && !live.running
            && let Some(model) = choice
        {
            live.notices.for_phone = true;
            live.review.receive(params, live.busy());
            live.prompted = Some(Instant::now());
            self.starting.insert(
                session.to_owned(),
                FirstMessage {
                    phone: phone.to_owned(),
                    id: id.clone(),
                    text: text.to_owned(),
                    model: Some(model),
                    mode: None,
                    worktree: None,
                },
            );
            self.ask_child(session, None, json!({"type":"get_state"}));
            return None;
        }
        let steer = matches!(live.driver, Driver::Terminal(_)).then_some(text);
        // Before pi-rs hears it: from now on, tools ask here if they should.
        if !live.path.as_os_str().is_empty()
            && let Err(error) = live.gate(&self.directory).phone_speaks(steer)
        {
            return Some(Err(("failed", error.to_string())));
        }
        live.review.receive(params, live.busy());
        live.prompted = Some(Instant::now());
        live.notices.for_phone = true;
        match live.driver {
            Driver::Terminal(local) => {
                self.ask_terminal(local, phone, id, json!({"type":"prompt","text":text}));
            }
            _ => {
                self.ask_child(
                    session,
                    Some((phone, id)),
                    json!({"type":"prompt","message":text,"streamingBehavior":"steer"}),
                );
            }
        }
        None
    }

    fn ask_terminal(&mut self, local: u64, phone: &str, id: &Value, mut command: Value) {
        let own = uuid::Uuid::new_v4().to_string();
        command["id"] = json!(own);
        let session = self.held_by(local).unwrap_or_default();
        if command["type"] == "prompt"
            && self
                .sessions
                .get(&session)
                .is_some_and(|live| !live.running)
            && self
                .host
                .as_ref()
                .and_then(|host| host.client(phone))
                .is_some()
        {
            self.jobs.propose(&session, &own);
        }
        self.asked.insert(
            own,
            Request {
                session,
                phone: phone.to_owned(),
                id: id.clone(),
                steer: command["text"].as_str().map(str::to_owned),
                plan: (command["type"] == "models").then(|| self.plan_models()),
            },
        );
        self.tell(local, command);
    }

    fn abort(&mut self, session: &str) -> Answer {
        let live = self.live(session)?;
        live.review = Default::default();
        // Whoever stops the work needs no notice of its end.
        live.notices.for_phone = false;
        match live.driver {
            Driver::Terminal(local) => self.tell(local, json!({"type":"abort"})),
            Driver::Child(_) => self.ask_child(session, None, json!({"type":"abort"})),
            Driver::None | Driver::Closing => {}
        }
        Ok(json!({}))
    }

    fn plan_models(&self) -> tokio::task::JoinHandle<Option<Value>> {
        let (pi, directory) = (self.pi.clone(), self.directory.clone());
        tokio::spawn(async move { models::chatgpt(&pi, &directory).await })
    }

    fn finish_models(
        &self,
        phone: String,
        id: Value,
        general: Option<Value>,
        plan: tokio::task::JoinHandle<Option<Value>>,
    ) {
        let inputs = self.inputs.clone();
        let (pi, directory) = (self.pi.clone(), self.directory.clone());
        tokio::spawn(async move {
            let current = general
                .as_ref()
                .and_then(|list| list["current"]["provider"].as_str().map(str::to_owned));
            let general = models::connected(&pi, &directory, general, current.as_deref()).await;
            let answer = Ok(models::combined(general, plan.await.ok().flatten()));
            let _ = inputs.send(Input::Finished { phone, id, answer });
        });
    }

    fn folder_catalog(
        &self,
        phone: &str,
        id: &Value,
        folder: PathBuf,
        current: Option<(String, String)>,
        programs: Programs,
    ) {
        let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
        let (pi, directory) = (self.pi.clone(), self.directory.clone());
        tokio::spawn(async move {
            let used = current.as_ref().map(|(provider, _)| provider.as_str());
            let general = async {
                let listed = models::for_folder(&pi, &folder).await;
                models::connected(&pi, &folder, listed, used).await
            };
            let (general, account, claude, codex, antigravity) = tokio::join!(
                general,
                models::chatgpt(&pi, &directory),
                programs.models(Agent::Claude, &directory),
                programs.models(Agent::Codex, &directory),
                programs.models(Agent::Antigravity, &directory)
            );
            let mut result = models::combined(general, account);
            if let Some(rows) = result["models"].as_array_mut() {
                let agents = [claude, codex, antigravity];
                rows.extend(agents.into_iter().flatten().flatten());
            }
            if let Some((provider, model)) = current {
                result["current"] = json!({"provider":provider,"id":model});
            }
            let _ = inputs.send(Input::Finished {
                phone,
                id,
                answer: Ok(result),
            });
        });
    }

    /// A conversation of another agent stays with its models.
    fn agent_catalog(&self, agent: Agent, phone: &str, id: &Value, current: Option<String>) {
        let (inputs, phone, id) = (self.inputs.clone(), phone.to_owned(), id.clone());
        let (programs, directory) = (self.programs.clone(), self.directory.clone());
        tokio::spawn(async move {
            let provider = agent.provider();
            let answer = match programs.models(agent, &directory).await {
                Some(mut rows) => {
                    // A conversation from the computer names its exact model.
                    if let Some(current) = &current
                        && !rows.iter().any(|row| row["id"] == current.as_str())
                    {
                        rows.push(json!({
                            "provider":provider,"id":current,"name":current
                        }));
                    }
                    Ok(json!({
                        "models":rows,"signed_in":null,
                        "current":current
                            .map(|model| json!({"provider":provider,"id":model}))
                    }))
                }
                None => Err(("failed", agent.login().into())),
            };
            let _ = inputs.send(Input::Finished { phone, id, answer });
        });
    }

    fn models(&mut self, phone: &str, id: &Value, session: &str) -> Option<Answer> {
        // Browsing must not restart a saved plan session on the default
        // provider. Even after logout the user can choose a different model.
        let live = match self.live(session) {
            Ok(live) => live,
            Err(error) => return Some(Err(error)),
        };
        if let Some(stored) = &live.agent {
            let agent = stored.agent();
            let current = live.transcript.model.clone().map(|(_, model)| model);
            self.agent_catalog(agent, phone, id, current);
            return None;
        }
        if matches!(live.driver, Driver::None)
            && live
                .transcript
                .model
                .as_ref()
                .is_some_and(|(p, _)| p == models::CHATGPT)
        {
            let folder = live.folder.clone();
            let current = live.transcript.model.clone();
            self.folder_catalog(phone, id, folder, current, Programs::default());
            return None;
        }
        if let Err(error) = self.driven(session, None) {
            return Some(Err(error));
        }
        match self.sessions.get(session)?.driver {
            Driver::Terminal(local) => {
                self.ask_terminal(local, phone, id, json!({"type":"models"}))
            }
            _ => self.ask_child(
                session,
                Some((phone, id)),
                json!({"type":"get_available_models"}),
            ),
        }
        None
    }

    fn select_model(
        &mut self,
        phone: &str,
        id: &Value,
        session: &str,
        choice: &Choice,
    ) -> Option<Answer> {
        let Choice {
            provider,
            id: model,
        } = choice;
        let live = match self.live(session) {
            Ok(live) => live,
            Err(error) => return Some(Err(error)),
        };
        if live.agent.as_ref().map(Stored::agent) != Agent::of(provider) {
            return Some(Err((
                "invalid",
                "start a new conversation to change between pi, Claude Code and Codex".into(),
            )));
        }
        if live.elsewhere && live.agent.as_ref().map(Stored::agent) == Some(Agent::Codex) {
            return Some(Err((
                "failed",
                "コンピュータの Codex で開いている間は、モデルもそちらで選んでください。".into(),
            )));
        }
        if live.agent.is_some() && matches!(live.driver, Driver::None) {
            // The next message starts the agent with it.
            live.transcript.select_model(provider, model);
            return Some(Ok(json!({})));
        }
        if let Err(error) = self.driven(session, (provider == models::CHATGPT).then_some(choice)) {
            return Some(Err(error));
        }
        let live = self.sessions.get(session)?;
        if live.busy() || !live.asked.is_empty() {
            return Some(Err(("busy", "wait until the current turn ends".into())));
        }
        match live.driver {
            Driver::Terminal(local) => self.ask_terminal(
                local,
                phone,
                id,
                json!({"type":"model","provider":provider,"model":model}),
            ),
            _ => self.ask_child(
                session,
                Some((phone, id)),
                json!({"type":"set_model","provider":provider,"modelId":model}),
            ),
        }
        None
    }

    /// Whether tools ask the phone from now on. A question that is already open
    /// still needs its answer.
    fn select_mode(&mut self, session: &str, params: &Value) -> Answer {
        let mode = match params["mode"].as_str() {
            Some("confirm") => Mode::Confirm,
            Some("ai") if params["verified"] == true => Mode::Ai,
            Some("auto") if params["verified"] == true => Mode::Auto,
            _ => return Err(("invalid", "this mode cannot be chosen".into())),
        };
        let directory = self.directory.clone();
        let live = self.live(session)?;
        if live.path.as_os_str().is_empty() {
            return Err(("busy", "this session is still starting".into()));
        }
        live.gate(&directory)
            .set_mode(mode)
            .map_err(|error| ("failed", error.to_string()))?;
        live.allows_changes = false;
        live.review.invalidate();
        live.transcript
            .emit(json!({"type":"mode","mode":mode.wire(),"aiReview":mode == Mode::Ai}));
        Ok(json!({}))
    }

    fn decide(&mut self, phone: &str, session: &str, params: &Value) -> Answer {
        let decision = match params["decision"].as_str() {
            Some("allow_once") => Decision::AllowOnce,
            Some("allow_session") => Decision::AllowSession,
            Some("allow_always") => Decision::AllowAlways,
            Some("deny") => Decision::Deny,
            _ => return Err(("invalid", "unknown decision".into())),
        };
        let registered = self
            .host
            .as_ref()
            .is_some_and(|host| host.client(phone).is_some());
        let approval = params["approval"].as_str().unwrap_or_default();
        let gone = || ("not_found", "this request was already answered".to_owned());
        let live = self.sessions.get_mut(session).ok_or_else(gone)?;
        let asked = live.asked.get(approval).ok_or_else(gone)?;
        let open = asked.since.elapsed() < approval::TIMEOUT;
        let confirms = live.gate(&self.directory).mode() == Mode::Confirm;
        let state = approval::Asked {
            registered,
            open,
            complete: asked.complete,
            file_change: asked.file_change && confirms,
            repeats: asked.repeats && confirms,
            lasts: asked.lasting.is_some(),
        };
        let allowed = approval::may_run(state, decision, params["verified"] == true);
        if !allowed && decision != Decision::Deny {
            return Err(if open {
                (
                    "invalid",
                    "this request cannot be allowed from the phone".into(),
                )
            } else {
                gone()
            });
        }
        // Kept before it runs: otherwise nothing is allowed.
        if decision == Decision::AllowAlways
            && let Some(command) = &asked.lasting
        {
            Rules::load(&self.directory)
                .and_then(|mut rules| rules.add(&self.directory, command))
                .map_err(|error| ("failed", error.to_string()))?;
        }
        let repeats = decision == Decision::AllowSession && state.repeats;
        if decision == Decision::AllowSession && state.file_change {
            live.allows_changes = true;
        }
        let word = if allowed { "allowed" } else { "denied" };
        if let Some(dialog) = live.close(approval, word, "phone") {
            self.answer_dialog(session, &dialog, allowed, repeats);
        }
        Ok(json!({}))
    }

    /// All tool questions from both terminal and child use this path.
    fn permission(&mut self, id: &str, dialog: &Value, message: &str) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let mode = live.gate(&self.directory).mode();
        // Read each time, so that a removed rule ends at once.
        let allowed = Command::of(&live.folder, message).is_some_and(|command| {
            Rules::load(&self.directory).is_ok_and(|rules| rules.cover(&command))
        });
        if allowed {
            return self.respond(id, dialog, true);
        }
        if mode != Mode::Ai {
            if let Some(allowed) = live.ask(dialog.clone(), message, mode == Mode::Confirm) {
                self.respond(id, dialog, allowed);
            }
            return;
        }
        let Ok(request) = serde_json::from_str::<Value>(message) else {
            return self.respond(id, dialog, false);
        };
        let scope = review::scope(&live.folder, &request);
        if scope == Scope::Eligible
            && let Some((token, intent)) = live.review.begin(dialog.clone(), message)
        {
            let sender = self.inputs.clone();
            let session = id.to_owned();
            tokio::spawn(async move {
                let tool = request["toolName"].as_str().unwrap_or_default();
                let verdict = crate::classifier::classify(&intent, tool, &request["args"]).await;
                let _ = sender.send(Input::Reviewed(session, token, verdict));
            });
            return;
        }
        self.apply_review(
            id,
            dialog,
            message,
            review::decide(scope, Verdict::Ask, false),
        );
    }

    fn reviewed(&mut self, id: &str, token: uuid::Uuid, verdict: Verdict) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let Some(check) = live.review.finish(token) else {
            return;
        };
        let current = check.current && live.gate(&self.directory).mode() == Mode::Ai;
        let scope = serde_json::from_str(&check.message).map_or(Scope::Blocked, |request| {
            review::scope(&live.folder, &request)
        });
        self.apply_review(
            id,
            &check.dialog,
            &check.message,
            review::decide(scope, verdict, current),
        );
    }

    fn apply_review(&mut self, id: &str, dialog: &Value, message: &str, verdict: Verdict) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        match verdict {
            Verdict::Allow => self.respond(id, dialog, true),
            Verdict::Deny => {
                live.transcript
                    .notice("error", "AI確認で操作を拒否しました。");
                self.respond(id, dialog, false);
            }
            Verdict::Ask => {
                if let Some(answer) = live.ask_once(dialog.clone(), message, true) {
                    self.respond(id, dialog, answer);
                }
            }
        }
    }

    /// Answer the worker's dialog. The worker accepts one answer per dialog.
    fn respond(&self, session: &str, dialog: &Value, allowed: bool) {
        self.answer_dialog(session, dialog, allowed, false);
    }

    fn answer_dialog(&self, session: &str, dialog: &Value, allowed: bool, repeats: bool) {
        if let Some(local) = dialog["hook"].as_u64() {
            return self.tell(local, json!({"type":"decided","allowed":allowed}));
        }
        match self.sessions.get(session).map(|live| &live.driver) {
            Some(Driver::Child(sender)) => {
                let _ = sender.send(json!({
                    "type":"extension_ui_response","id":dialog,"confirmed":allowed,"repeats":repeats
                }));
            }
            Some(Driver::Terminal(local)) => {
                self.tell(
                    *local,
                    json!({"type":"answer","dialog":dialog,"allowed":allowed}),
                );
            }
            _ => {}
        }
    }

    // --- What a session does ---

    fn child(&mut self, id: &str, value: Option<Value>) {
        let Some(value) = value else {
            if let Some(live) = self.sessions.get_mut(id) {
                if live.running {
                    live.transcript
                        .notice("error", "The process of this session stopped.");
                }
                live.settle();
                live.prompted = None;
                live.unanswered = None;
                if matches!(live.driver, Driver::Child(_) | Driver::Closing) {
                    live.driver = Driver::None;
                }
                if let Some(stored) = &mut live.agent {
                    if !live.path.is_file()
                        && let Some(path) = self.catalog.roots.locate(stored.agent(), id)
                    {
                        live.path = path;
                    }
                    // The phone already has what this process wrote.
                    let steps = tokio::task::block_in_place(|| stored.follow(&live.path));
                    for step in steps {
                        if let crate::claude::Step::Title(title) = step {
                            live.transcript.title = Some(title);
                        }
                    }
                }
            }
            self.fail_requests(id, "the process stopped before it answered");
            self.sessions_changed();
            self.resume_later();
            return;
        };
        if value["type"] == NEVER_STARTED {
            let reason = value["reason"].as_str().unwrap_or_default();
            self.fail_requests(id, &format!("it did not start: {reason}"));
        } else if value["type"] == "response" {
            self.child_answered(id, &value);
        } else {
            self.worker_event(id, &value);
        }
    }

    /// Whatever would have answered these is gone.
    fn fail_requests(&mut self, session: &str, reason: &str) {
        self.jobs.settle(session, jobs::State::Interrupted);
        let lost: Vec<Request> = self
            .asked
            .extract_if(|_, request| request.session == session)
            .map(|(_, request)| request)
            .collect();
        if let Some(first) = self.starting.remove(session) {
            self.refuse(first, ("failed", reason.to_owned()));
        }
        for request in lost {
            let answer = Err(("failed", reason.to_owned()));
            self.answer(&request.phone, &request.id, answer);
        }
    }

    fn child_answered(&mut self, session: &str, value: &Value) {
        let own = value["id"].as_str().unwrap_or_default();
        if own.starts_with("get_state:") {
            if let Some(live) = self.sessions.get_mut(session) {
                let Some(first) = self.starting.remove(session) else {
                    return;
                };
                if first.model.is_some()
                    && (value["success"] != true
                        || first.model != Choice::read(&value["data"]["model"]))
                {
                    live.prompted = None;
                    if !live.running {
                        live.driver = Driver::Closing;
                    }
                    return self.refuse(
                        first,
                        (
                            "model_unavailable",
                            "pi did not confirm the requested model".into(),
                        ),
                    );
                }
                // The phone started it. A terminal may open it later.
                let ready = match value["data"]["sessionFile"].as_str() {
                    Some(path) => {
                        live.path = path.into();
                        let gate = live.gate(&self.directory);
                        gate.phone_speaks(None)
                            .and_then(|()| match first.mode {
                                None => Ok(()),
                                Some(mode) => gate.set_mode(mode),
                            })
                            .map_err(|error| error.to_string())
                    }
                    None => Err("pi-rs did not start a session".into()),
                };
                let model = &value["data"]["model"];
                if let (Some(provider), Some(id)) =
                    (model["provider"].as_str(), model["id"].as_str())
                {
                    live.transcript.select_model(provider, id);
                }
                if ready.is_err() {
                    live.driver = Driver::Closing;
                }
                match ready {
                    Ok(()) => self.ask_child(
                        session,
                        Some((&first.phone, &first.id)),
                        json!({"type":"prompt","message":first.text}),
                    ),
                    Err(error) => self.refuse(first, ("failed", error)),
                }
            }
            return;
        }
        if self.asked.get(own).is_none_or(|r| r.session != session) {
            return;
        }
        let Some(Request {
            phone,
            id: request,
            plan,
            ..
        }) = self.asked.remove(own)
        else {
            return;
        };
        if own.starts_with("prompt:") {
            if let Some(live) = self.sessions.get_mut(session)
                && live.unanswered.take().is_some()
                && !live.running
            {
                // Its run is about to start.
                live.prompted = Some(Instant::now());
            }
            let accepted = value["success"] == true
                && self
                    .host
                    .as_ref()
                    .and_then(|host| host.client(&phone))
                    .is_some();
            self.jobs.acknowledge(session, own, accepted);
        }
        if let Some(plan) = plan {
            let current = self
                .sessions
                .get(session)
                .and_then(|live| live.transcript.model.clone());
            let general = (value["success"] == true && value["data"]["models"].is_array())
                .then(|| model_list(&value["data"], current));
            self.finish_models(phone, request, general, plan);
            return;
        }
        if value["success"] != true {
            if own.starts_with("prompt:")
                && let Some(live) = self.sessions.get_mut(session)
            {
                live.review.manual();
                live.prompted = None;
            }
            let message = value["error"]
                .as_str()
                .unwrap_or("pi-rs refused the request")
                .to_owned();
            self.answer(&phone, &request, Err(("failed", message)));
            return;
        }
        let answer = match own.split(':').next() {
            Some("prompt") => {
                let running = self.sessions.get(session).is_some_and(|live| live.running);
                json!({"session":session,"queued":running})
            }
            Some("set_model") => {
                if let Some(live) = self.sessions.get_mut(session)
                    && let (Some(provider), Some(id)) = (
                        value["data"]["provider"].as_str(),
                        value["data"]["id"].as_str(),
                    )
                {
                    live.transcript.select_model(provider, id);
                }
                json!({})
            }
            _ => json!({}),
        };
        self.answer(&phone, &request, Ok(answer));
    }

    /// Events of a terminal's worker and of a child differ only in how they
    /// name the start of a run and streamed text.
    fn worker_event(&mut self, id: &str, value: &Value) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        live.used = Instant::now();
        match value["type"].as_str() {
            Some("record") => {
                let Ok(mut record) =
                    serde_json::from_value::<pi_rs_core::Record>(value["record"].clone())
                else {
                    return;
                };
                if live.agent.is_some() {
                    record.id = live.transcript.next_record();
                }
                let title = live.transcript.title.clone();
                live.review.observe(&record.event);
                let applied = live.transcript.apply(&record);
                let renamed = title != live.transcript.title;
                if applied == Applied::Rebuild {
                    self.rebuild(id);
                }
                if renamed {
                    self.sessions_changed();
                }
            }
            Some("text_delta" | "text_item_delta") => {
                if let Some(text) = value["delta"].as_str() {
                    live.transcript.delta(text);
                }
            }
            Some("message_update") => {
                let update = &value["assistantMessageEvent"];
                if update["type"] == "text_delta"
                    && let Some(text) = update["delta"].as_str()
                {
                    live.transcript.delta(text);
                }
            }
            Some("agent_started" | "agent_start") => {
                live.prompted = None;
                live.unanswered = None;
                if !std::mem::replace(&mut live.running, true) {
                    live.emit_state();
                }
                self.sessions_changed();
            }
            Some("agent_settled") => {
                let state = if value["aborted"] == true {
                    jobs::State::Cancelled
                } else if value["success"] == false {
                    jobs::State::Failed
                } else {
                    jobs::State::Finished
                };
                self.jobs.settle(id, state);
                live.settle();
                self.sessions_changed();
            }
            Some("message_end" | "turn_end") => match value["message"]["stopReason"].as_str() {
                Some("error") => self.jobs.fault(id, jobs::State::Failed),
                Some("aborted") => self.jobs.fault(id, jobs::State::Cancelled),
                _ => {}
            },
            Some("error") => {
                self.jobs.fault(id, jobs::State::Failed);
                let text = value["message"]
                    .as_str()
                    .unwrap_or("The run failed.")
                    .to_owned();
                live.transcript.notice("error", &text);
            }
            Some("extension_ui_request")
                if value["method"] == "confirm"
                    && value["title"] == DIALOG_TITLE
                    && matches!(live.driver, Driver::Child(_)) =>
            {
                let message = value["message"].as_str().unwrap_or_default().to_owned();
                self.permission(id, &value["id"], &message);
            }
            // Only a question that a hook announced, not one that looks like it.
            Some("extension_ui_request") if matches!(live.driver, Driver::Terminal(_)) => {
                let known = value["title"]
                    .as_str()
                    .and_then(|title| self.announced.remove(title))
                    .filter(|(session, _)| session == id);
                if let Some((_, request)) = known {
                    self.permission(id, &value["id"], &request);
                }
            }
            Some("extension_ui_request") => {
                match value["method"].as_str() {
                    Some("notify") => {
                        let text = value["message"].as_str().unwrap_or_default().to_owned();
                        live.transcript.notice("info", &text);
                    }
                    // The phone has no counterpart for other dialogs.
                    Some("select" | "confirm" | "input" | "editor" | "custom") => {
                        if let Driver::Child(sender) = &live.driver {
                            let _ = sender.send(json!({
                                "type":"extension_ui_response","id":value["id"],"cancelled":true
                            }));
                        }
                    }
                    _ => {}
                }
            }
            Some("extension_ui_cancelled") => live.close_dialog(&value["id"], "expired", "system"),
            _ => {}
        }
    }

    fn rebuild(&mut self, id: &str) {
        let Some(live) = self.sessions.get_mut(id) else {
            return;
        };
        let path = live.path.clone();
        let agent = live.agent.as_ref().map(Stored::agent);
        let fresh = tokio::task::block_in_place(|| match agent {
            Some(agent) => Live::load_agent(agent, &path),
            None => Live::load(&path),
        });
        if let Ok(fresh) = fresh {
            live.transcript = fresh.transcript;
            live.agent = fresh.agent;
            self.reopen(id);
        }
    }

    // --- Notices ---

    /// What the phones have to be told now: a session, the notice and the
    /// phones to leave out.
    fn due_notices(&mut self) -> Vec<(String, Notice, Vec<String>)> {
        let Some(host) = &self.host else {
            return Vec::new();
        };
        let mut due = Vec::new();
        for (id, live) in &mut self.sessions {
            let phones: Vec<_> = host
                .clients
                .iter()
                .map(|client| notices::Phone {
                    id: client.id.clone(),
                    watching: self.phones.values().any(|phone| {
                        matches!(phone, Phone::Ready { key, open: Some(open), .. }
                            if *key == client.public_key && open.session == *id)
                    }),
                })
                .collect();
            let waits_since = live.asked.values().map(|asked| asked.since).min();
            if let Some((notice, except)) = live.notices.due(waits_since, live.running, &phones) {
                due.push((id.clone(), notice, except));
            }
        }
        due
    }

    fn notify(&mut self) {
        for (session, notice, except) in self.due_notices() {
            let Some(host) = self.host.clone() else {
                return;
            };
            let Some(id) = host.id else { return };
            let account = self.account.clone();
            tokio::spawn(async move {
                let reference = session_ref(&id, &session);
                // A notice is a convenience: the phone shows the same state
                // once it connects, so one more attempt is enough.
                for wait in [0, 5] {
                    tokio::time::sleep(Duration::from_secs(wait)).await;
                    let sent = account
                        .notify(
                            &host.tenant,
                            &id,
                            &host.public_key,
                            notice,
                            &reference,
                            &except,
                        )
                        .await;
                    if sent.is_ok() {
                        break;
                    }
                }
            });
        }
    }

    // --- Questions of the owner's Bots ---

    fn share_with_bots(&mut self, on: bool) -> Result<()> {
        let paired = |host: &&mut Host| !host.clients.is_empty() && host.id.is_some();
        let Some(host) = self.host.as_mut().filter(paired) else {
            return Err(Error::Config("no phone is paired".into()));
        };
        let before = host.shared_with_bots.take();
        host.shared_with_bots = host.id.clone().filter(|_| on);
        let saved = store::save(&self.directory, host);
        if saved.is_err() && on {
            host.shared_with_bots = before;
        }
        self.stop_answers_unless_shared();
        saved
    }

    /// What was not sent when sharing ended stays here.
    fn stop_answers_unless_shared(&mut self) {
        if !self.host.as_ref().is_some_and(Host::shares_with_bots) {
            self.answering.abort_all();
        }
    }

    /// The relay says only that there is a question. The server says which,
    /// to this registration alone.
    fn take_questions(&mut self) {
        if let Some(more) = &mut self.taking {
            *more = true;
            return;
        }
        let Some(host) = self.host.clone() else {
            return;
        };
        let Some(id) = host.id else { return };
        self.taking = Some(false);
        let (account, inputs) = (self.account.clone(), self.inputs.clone());
        tokio::spawn(async move {
            let asked = account
                .questions(&host.tenant, &id, &host.public_key)
                .await
                .unwrap_or_default();
            let _ = inputs.send(Input::Asked(asked));
        });
    }

    fn asked_by_bot(&mut self, questions: Vec<Question>) {
        if self.taking.take() == Some(true) {
            self.take_questions();
        }
        let Some(host) = self.host.clone() else {
            return;
        };
        let Some(id) = host.id.clone() else { return };
        for question in questions {
            // A question that is taken twice is answered once by the server.
            let list = host.shares_with_bots().then(|| self.list());
            let (account, host, id) = (self.account.clone(), host.clone(), id.clone());
            while self.answering.try_join_next().is_some() {}
            self.answering.spawn(async move {
                let Question { id: asked, session } = question;
                let read = tokio::task::spawn_blocking(move || answer_bot(list, session));
                let answer = read.await.unwrap_or_else(|_| questions::missing());
                // Nobody waits for an answer that comes late, so it is sent once.
                let _ = account
                    .answer_question(&host.tenant, &id, &host.public_key, &asked, &answer)
                    .await;
            });
        }
    }

    fn list(&self) -> List {
        List {
            directory: self.directory.clone(),
            catalog: self.catalog.clone(),
            live: self
                .sessions
                .iter()
                .map(|(id, live)| (id.clone(), live.summary()))
                .collect(),
        }
    }

    // --- Housekeeping ---

    fn sweep(&mut self) {
        self.workspace.expire();
        if self
            .pairing
            .as_ref()
            .is_some_and(|pairing| pairing.since.elapsed() > PAIRING_LIFETIME)
        {
            let local = self.pairing.as_ref().map(|pairing| pairing.local);
            self.end_pairing(false);
            if let Some(local) = local {
                self.tell(local, json!({"type":"failed","message":"the code expired"}));
            }
        }
        if self
            .pairing_ended
            .is_none_or(|ended| ended.elapsed() > Duration::from_secs(3))
        {
            self.update_wanted();
        }
        let stalled: Vec<u32> = self
            .phones
            .iter()
            .filter(|(_, phone)| {
                matches!(phone, Phone::Shaking { since, .. } | Phone::Joining { since, .. }
                    if since.elapsed() > SHAKING_LIFETIME)
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in stalled {
            self.drop_phone(peer);
        }
        if self
            .join
            .as_ref()
            .is_some_and(|join| join.allowed.is_none() && join.since.elapsed() > JOIN_LIFETIME)
        {
            self.end_join(false);
        }
        self.resume_later();
        let mut expired = Vec::new();
        for live in self.sessions.values_mut() {
            let old: Vec<String> = live
                .asked
                .iter()
                .filter(|(_, asked)| asked.since.elapsed() >= approval::TIMEOUT)
                .map(|(id, _)| id.clone())
                .collect();
            for id in old {
                if let Some(dialog) = live.close(&id, "expired", "system") {
                    expired.push((live.id.clone(), dialog));
                }
            }
        }
        for (session, dialog) in expired {
            if let Some(local) = dialog["hook"].as_u64() {
                // Codex asks at the computer then.
                self.tell(local, json!({"type":"pass"}));
                continue;
            }
            self.respond(&session, &dialog, false);
        }
        self.notify();
        let watched: Vec<String> = self
            .phones
            .values()
            .filter_map(|phone| match phone {
                Phone::Ready {
                    open: Some(open), ..
                } => Some(open.session.clone()),
                _ => None,
            })
            // Its phone wants to hear when the work is done.
            .chain(
                self.sessions
                    .values()
                    .filter(|live| live.handed.is_some())
                    .map(|live| live.id.clone()),
            )
            .collect();
        self.follow_bots(&watched);
        self.follow_agents(&watched);
        for live in self.sessions.values_mut() {
            if !live.busy()
                && matches!(live.driver, Driver::Child(_))
                && live.used.elapsed()
                    > if self.starting.contains_key(&live.id) {
                        STARTING_CHILD
                    } else {
                        IDLE_CHILD
                    }
            {
                live.driver = Driver::Closing;
            }
        }
        self.sessions.retain(|id, live| {
            !matches!(live.driver, Driver::None)
                || watched.contains(id)
                // The worker goes on writing what nobody follows here.
                || (live.bot.is_none() && live.used.elapsed() < UNUSED_SESSION)
        });
    }

    /// The worker for Bots tells nothing by itself: see what it wrote.
    fn follow_bots(&mut self, watched: &[String]) {
        if !self
            .phones
            .values()
            .any(|phone| matches!(phone, Phone::Ready { .. }))
        {
            return;
        }
        let root = self.catalog.bots.clone();
        // A new file has no message yet. Phones hear of it a second later.
        if std::mem::take(&mut self.bots.1) {
            self.sessions_changed();
        }
        let mut found: Vec<_> = bot::files(&root)
            .into_iter()
            .filter_map(|path| Some((path.clone(), Bot::of(&root, &path)?)))
            .collect();
        found.sort_by(|left, right| left.0.cmp(&right.0));
        if found != self.bots.0 {
            self.bots = (found, true);
        }
        for id in watched {
            let Some(live) = self.sessions.get_mut(id) else {
                continue;
            };
            if live.bot.is_none() || !matches!(live.driver, Driver::None) {
                continue;
            }
            let Some(bot) = Bot::of(&root, &live.path) else {
                continue;
            };
            let length = live.path.metadata().map_or(0, |found| found.len());
            let mut rebuild = false;
            if length != live.length
                && let Ok(session) =
                    tokio::task::block_in_place(|| pi_rs_core::Session::snapshot(&live.path))
            {
                live.length = length;
                for record in session.branch() {
                    rebuild |= live.transcript.apply(record) == Applied::Rebuild;
                }
            }
            if std::mem::replace(&mut live.running, bot.running) != bot.running {
                live.emit_state();
            }
            live.bot = Some(bot);
            if rebuild {
                self.rebuild(id);
            }
        }
    }

    /// Another agent at the computer tells nothing by itself: read what it added
    /// to the conversations that phones look at.
    fn follow_agents(&mut self, watched: &[String]) {
        let followed: Vec<&String> = watched
            .iter()
            .filter(|id| {
                self.sessions
                    .get(*id)
                    .is_some_and(|live| live.agent.is_some() && matches!(live.driver, Driver::None))
            })
            .collect();
        if followed.is_empty() {
            return;
        }
        let roots = self.catalog.roots.clone();
        let open = roots.open();
        let mut changed = false;
        for id in followed {
            let Some(live) = self.sessions.get_mut(id) else {
                continue;
            };
            let Some(stored) = &mut live.agent else {
                continue;
            };
            let agent = stored.agent();
            // Codex goes on in another file after the owner went back.
            if agent == Agent::Codex
                && let Some(path) = roots.locate(agent, id)
                && path != live.path
            {
                live.path = path;
                self.rebuild(id);
                continue;
            }
            let steps = tokio::task::block_in_place(|| stored.follow(&live.path));
            let busy = open.busy(agent, id, stored.working());
            let applied = live.transcript.add(steps);
            let running = busy == Some(true);
            let elsewhere = busy.is_some();
            changed |= std::mem::replace(&mut live.elsewhere, elsewhere) != elsewhere;
            if std::mem::replace(&mut live.running, running) != running {
                live.emit_state();
                changed = true;
            }
            // The file tells of the run a moment after the message was accepted.
            if !running
                && live
                    .handed
                    .is_some_and(|handed| handed.elapsed() > HANDED_RUN)
            {
                live.handed = None;
                live.notices.run_ended();
            }
            if applied == Applied::Rebuild {
                self.rebuild(id);
            }
        }
        if changed {
            self.sessions_changed();
        }
    }

    /// Keep the Mac from sleeping by itself while a phone's work runs.
    fn keep_awake(&mut self) {
        let phone = self
            .host
            .as_ref()
            .is_some_and(|host| !host.clients.is_empty());
        let busy = phone
            && (self.workspace.running()
                || self
                    .sessions
                    .values()
                    // The worker for Bots keeps the Mac awake itself.
                    .any(|live| live.running && live.bot.is_none()));
        if !busy {
            if let Some(mut child) = self.awake.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        } else if self.awake.is_none() && cfg!(target_os = "macos") {
            self.awake = std::process::Command::new("/usr/bin/caffeinate")
                .args(["-i", "-w", &std::process::id().to_string()])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .ok();
        }
    }
}

pub(crate) fn model_list(data: &Value, current: Option<(String, String)>) -> Value {
    let models: Vec<_> = data["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|model| {
            let id = model["id"].as_str()?;
            Some(json!({
                "provider":model["provider"].as_str()?,"id":id,
                "name":model["name"].as_str().unwrap_or(id)
            }))
        })
        .collect();
    json!({
        "models":models,
        "current":current.map(|(provider, id)| json!({"provider":provider,"id":id}))
    })
}

fn message_text(params: &Value) -> Option<&str> {
    params["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty() && text.len() <= TEXT_LIMIT)
}

/// An extension's command runs its own code, which no approval covers. Paths
/// and skills are ordinary messages.
fn names_a_command(text: &str) -> bool {
    text.trim_start().strip_prefix('/').is_some_and(|rest| {
        let word = rest.split(char::is_whitespace).next().unwrap_or_default();
        !word.is_empty() && !word.contains('/') && !word.starts_with("skill:")
    })
}

/// What Tachyon calls a Mac or a phone. It goes into the code and onto the
/// screen, so nothing else is accepted.
pub(crate) fn valid_id(prefix: &str, id: &str) -> bool {
    id.strip_prefix(prefix).is_some_and(|rest| {
        rest.len() == 26
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    })
}

/// Without a list the owner does not share the sessions of this computer.
fn answer_bot(list: Option<List>, session: Option<String>) -> Value {
    match (list, session) {
        (None, _) => questions::not_shared(),
        (Some(list), None) => questions::sessions(&list.sessions(false)),
        (Some(list), Some(id)) => list.told(&id).unwrap_or_else(questions::missing),
    }
}

/// The `pi` to run until a terminal names its own. A version manager can put
/// another `pi` first on the path, so prefer the one installed with this program.
pub(crate) fn beside(program: Option<&Path>) -> PathBuf {
    program
        .map(|program| program.with_file_name("pi"))
        .filter(|pi| pi.is_file())
        .unwrap_or_else(|| "pi".into())
}

/// A phone chooses its own name; it must not redraw the terminal that shows it.
pub(crate) fn clean_label(label: &str) -> String {
    label
        .chars()
        .filter(|character| !character.is_control() && !matches!(character, '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        .take(60)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Whether a phone started or continued this conversation of another agent.
fn started_here(remote: &Path, agent: Agent, id: &str) -> bool {
    Gate::new(remote, &remote.join(agent.directory()).join(id)).spoken()
}

fn path_of(catalog: &Catalog, id: &str) -> Option<PathBuf> {
    let catalog = catalog
        .read
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    catalog
        .iter()
        .filter_map(|(path, known)| Some((path, known.as_ref().filter(|known| known.id == id)?)))
        // The sandbox writes a Bot's file: it cannot stand in for another.
        .min_by_key(|(_, known)| known.bot.is_some())
        .map(|(path, _)| path.clone())
}

fn dated(path: PathBuf) -> Option<(SystemTime, PathBuf)> {
    Some((path.metadata().ok()?.modified().ok()?, path))
}

/// Stored sessions, newest first. A file is read again only when it changed.
/// The folders a phone can choose, with the ones the owner added first.
fn folder_entries(added: &[PathBuf], catalog: &Catalog) -> Vec<Value> {
    let mut folders: Vec<PathBuf> = Vec::new();
    let mut seen: Vec<PathBuf> = Vec::new();
    let key = |folder: &Path| std::fs::canonicalize(folder).unwrap_or_else(|_| folder.to_path_buf());
    for folder in added {
        if folder.is_dir() && !seen.contains(&key(folder)) {
            seen.push(key(folder));
            folders.push(folder.clone());
        }
    }
    for known in sessions(catalog) {
        // No session starts in the clone of a Bot's work.
        if known.bot.is_some() {
            continue;
        }
        if known.folder.is_dir() && !seen.contains(&key(&known.folder)) {
            seen.push(key(&known.folder));
            folders.push(known.folder);
        }
    }
    folders.truncate(30);
    folders
        .iter()
        .map(|folder| {
            let mut row = json!({"path":folder,"name":session::folder_name(folder)});
            if repository::has_git(folder) {
                row["new_worktree"] = json!(true);
            }
            row
        })
        .collect()
}

fn sessions(catalog: &Catalog) -> Vec<Known> {
    let root = store::agent_dir().join("sessions");
    let mut files: Vec<(SystemTime, PathBuf)> = std::fs::read_dir(&root)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .flat_map(|path| {
            if path.is_dir() {
                std::fs::read_dir(path)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|entry| entry.path())
                    .collect()
            } else {
                vec![path]
            }
        })
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
        })
        .chain(bot::files(&catalog.bots))
        .filter_map(dated)
        .collect();
    files.sort_by(|left, right| right.cmp(left));
    files.truncate(200);
    for agent in Agent::ALL {
        let mut others: Vec<_> = catalog
            .roots
            .files(agent)
            .into_iter()
            .filter_map(dated)
            .collect();
        others.sort_by(|left, right| right.cmp(left));
        others.truncate(200);
        files.extend(others);
    }
    files.sort_by(|left, right| right.cmp(left));
    let (bots, roots, remote) = (&catalog.bots, &catalog.roots, store::directory());
    let mut names = codex::names(&roots.codex);
    names.extend(roots.antigravity.names());
    let mut catalog = catalog
        .read
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    catalog.retain(|path, _| files.iter().any(|(_, file)| file == path));
    for (modified, path) in &files {
        let fresh = catalog
            .get(path)
            .and_then(Option::as_ref)
            .is_some_and(|known| known.modified == *modified);
        if !fresh {
            let known = if let Some(agent) = roots.owner(path) {
                let peek = match agent {
                    Agent::Claude => crate::claude::peek(path),
                    Agent::Codex => codex::peek(path),
                    Agent::Antigravity => roots.antigravity.peek(path),
                };
                peek.map(|peek: agent::Peek| Known {
                    modified: *modified,
                    // Work of other programs stays out of the list.
                    title: peek
                        .title
                        .filter(|_| !peek.automatic || started_here(&remote, agent, &peek.id)),
                    id: peek.id,
                    folder: peek.folder,
                    bot: None,
                    agent: Some(agent),
                    working: peek.working,
                })
            } else {
                Live::load(path)
                    .ok()
                    .map(|live| live.for_bot(Bot::of(bots, path)))
                    .map(|live| Known {
                        modified: *modified,
                        id: live.id,
                        title: live.transcript.title,
                        folder: live.folder,
                        bot: live.bot,
                        agent: None,
                        working: false,
                    })
            };
            catalog.insert(path.clone(), known);
        } else if let Some(Some(known)) = catalog.get_mut(path)
            && known.bot.is_some()
        {
            // A turn starts and ends without a change of the file.
            known.bot = Bot::of(bots, path);
        }
    }
    let known: Vec<Known> = files
        .iter()
        .filter_map(|(_, path)| catalog.get(path).cloned().flatten())
        .collect();
    let own: std::collections::HashSet<String> = known
        .iter()
        .filter(|known| known.bot.is_none())
        .map(|known| known.id.clone())
        .collect();
    let mut counts = HashMap::new();
    known
        .into_iter()
        .filter(|known| known.bot.is_none() || !own.contains(&known.id))
        // A session nobody wrote in is not worth showing.
        .filter(|known| known.title.is_some())
        .map(|mut known| {
            if matches!(known.agent, Some(Agent::Codex | Agent::Antigravity))
                && let Some(name) = names.get(&known.id)
            {
                known.title = Some(name.clone());
            }
            known
        })
        .filter(|known| {
            known.agent.is_none_or(|agent| {
                let count = counts.entry(agent.provider()).or_insert(0);
                *count += 1;
                *count <= MOST_OF_AGENT
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claude;
    use crate::transcript::Transcript;

    struct World {
        hub: Hub,
        said: mpsc::UnboundedReceiver<Said>,
        _inputs: mpsc::UnboundedReceiver<Input>,
        _wants: watch::Receiver<Option<Host>>,
        _directory: tempfile::TempDir,
    }

    struct TestPhone {
        keys: crate::cipher::Keypair,
        key: String,
    }

    fn phone() -> TestPhone {
        let keys = crate::cipher::generate().unwrap();
        let key = crate::cipher::hex(&keys.public);
        TestPhone { keys, key }
    }

    impl World {
        fn new(phones: &[&TestPhone]) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let mut host = Host::new("Mac".into(), "tn".into()).unwrap();
            host.id = Some("rh".into());
            host.clients = phones
                .iter()
                .enumerate()
                .map(|(index, phone)| store::Client {
                    id: format!("rhp_{index}"),
                    label: "iPhone".into(),
                    public_key: phone.key.clone(),
                    this_computer: false,
                })
                .collect();
            let (wanted, wants) = watch::channel(None);
            let (relay, said) = mpsc::unbounded_channel();
            let (inputs, received) = mpsc::unbounded_channel();
            let hub = Hub {
                workspace: Workspace::new(None, Some(&host)),
                workspace_needs_inventory: false,
                jobs: Jobs::load(&directory.path().join("remote"), Some(&host)),
                directory: directory.path().join("remote"),
                account: Account::new().unwrap(),
                folders: store::Folders::default(),
                host: Some(host),
                wanted,
                relay,
                inputs,
                locals: HashMap::new(),
                phones: HashMap::new(),
                replies: HashMap::new(),
                sessions: HashMap::new(),
                announced: HashMap::new(),
                pi: "pi".into(),
                programs: Programs::default(),
                starting: HashMap::new(),
                later: HashMap::new(),
                waits_for_terminals: Instant::now() - TERMINALS_ARRIVE,
                asked: HashMap::new(),
                pairing: None,
                pairing_ended: None,
                join: None,
                failed_joins: VecDeque::new(),
                here: Offer::new().ok(),
                catalog: Catalog {
                    bots: directory.path().join("bots"),
                    ..Catalog::default()
                },
                bots: Default::default(),
                instance: "i".into(),
                connected: true,
                problem: None,
                awake: None,
                power: None,
                power_read: None,
                taking: None,
                answering: Default::default(),
            };
            Self {
                hub,
                said,
                _inputs: received,
                _wants: wants,
                _directory: directory,
            }
        }

        fn join(&mut self, peer: u32, phone: &TestPhone) -> bool {
            self.hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"client","key":phone.key}));
            if !self.hub.phones.contains_key(&peer) {
                return false;
            }
            let mac = crate::cipher::parse_key(&self.hub.host.as_ref().unwrap().public_key);
            let mut state = crate::cipher::tests::phone(&phone.keys.private, mac.as_ref(), None);
            let mut buffer = vec![0; 1024];
            let length = state.write_message(&[], &mut buffer).unwrap();
            self.hub.frame(peer, &buffer[..length]);
            matches!(self.hub.phones.get(&peer), Some(Phone::Ready { .. }))
        }

        /// The next frame for one phone, unless it was dropped.
        fn frame_for(&mut self, wanted: u32) -> Option<Vec<u8>> {
            while let Ok(said) = self.said.try_recv() {
                if let Said::Frame { peer, frame } = said
                    && peer == wanted
                {
                    return Some(frame);
                }
            }
            None
        }

        /// A session that a terminal has open and that waits for permission.
        fn waiting_session(&mut self, tool: &str) -> (String, mpsc::UnboundedReceiver<Value>) {
            let (sender, terminal) = mpsc::unbounded_channel();
            self.hub.locals.insert(1, sender);
            let mut live = Live {
                elsewhere: false,
                handed: None,
                sent: None,
                explained: false,
                agent: None,
                id: "s".into(),
                path: "/s.jsonl".into(),
                folder: "/".into(),
                transcript: Transcript::new(),
                driver: Driver::Terminal(1),
                running: true,
                asked: indexmap::IndexMap::new(),
                allows_changes: false,
                review: Default::default(),
                used: Instant::now(),
                prompted: None,
                unanswered: None,
                notices: Notices::default(),
                bot: None,
                length: 0,
            };
            let request = json!({"toolName":tool,"args":{"command":"make"}}).to_string();
            assert_eq!(live.ask(json!("d"), &request, true), None);
            let approval = live.asked.keys().next().unwrap().clone();
            self.hub.sessions.insert("s".into(), live);
            (approval, terminal)
        }

        fn session_file(&self) -> PathBuf {
            let path = self._directory.path().join("session.jsonl");
            let mut session = pi_rs_core::Session::open(&path).unwrap();
            session
                .set_working_directory(self._directory.path())
                .unwrap();
            path
        }

        fn answers(&mut self, phone: &TestPhone, id: &str) -> Option<Value> {
            self.hub.replies[&phone.key].answers[id].clone()
        }

        fn child_session(&mut self) -> (String, mpsc::UnboundedReceiver<Value>) {
            let mut live = Live::load(&self.session_file()).unwrap();
            let id = uuid::Uuid::new_v4().to_string();
            live.id = id.clone();
            let (tx, rx) = mpsc::unbounded_channel();
            live.driver = Driver::Child(tx);
            live.transcript.select_model(models::CHATGPT, "same");
            self.hub.sessions.insert(id.clone(), live);
            (id, rx)
        }

        fn checked_prompt(&mut self, owner: &TestPhone, session: &str, ready: bool) {
            self.hub
                .replies
                .entry(owner.key.clone())
                .or_default()
                .answers
                .insert("r".into(), None);
            let later = Later {
                phone: owner.key.clone(),
                id: json!("r"),
                method: "session.promptWithModel".into(),
                params: json!({"provider": models::CHATGPT, "id":"same", "session":session,"text":"my text"}),
            };
            self.hub
                .handle(Input::ChatGptChecked(later, self.hub.pi.clone(), ready));
        }

        fn enable_jobs(&mut self) {
            store::prepare(&self.hub.directory).unwrap();
            self.hub.local(99, &json!({"type":"jobs","enabled":true}));
            assert_eq!(self.hub.jobs.status()["enabled"], true);
        }

        fn workspace_read(&mut self, phone: &TestPhone, method: &str, params: Value) -> Answer {
            self.hub
                .workspace
                .request(
                    &phone.key,
                    &json!("read"),
                    method,
                    &params,
                    &mut self.hub.jobs,
                    |_| {},
                )
                .unwrap()
        }

        async fn workspace_event(&mut self) {
            let event = tokio::time::timeout(Duration::from_secs(12), self._inputs.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(event, Input::Workspace(_)));
            self.hub.handle(event);
        }
    }

    #[tokio::test]
    async fn workspace_is_private_to_the_requesting_pairing_and_reuses_one_job_reference() {
        let (owner, other) = (phone(), phone());
        let mut world = World::new(&[&owner, &other]);
        assert!(world.join(1, &owner) && world.join(2, &other));
        world.enable_jobs();
        world.hub.workspace.garden = Some(workspace::Garden::fixture(
            world._directory.path(),
            r#"
import json,sys
query=json.load(sys.stdin)
if query=={"action":"models"}:
    print('{"signed_in":false,"models":[]}')
else:
    assert query=={"action":"run","mode":"edit","text":"private body","prompt":"private request","model":"plan-1"}
    print('{"answer":"private result","edited":"private revision"}')
"#,
        ));
        let start = json!({"id":"act","method":"workspace.start","params":{"verified":true,"mode":"edit","text":"private body","prompt":"private request","model":"plan-1"}});
        world.hub.request(1, &owner.key, &start);
        let receipt = world.answers(&owner, "act").unwrap();
        let run = receipt["result"]["run"].clone();
        assert_eq!(run.as_str().unwrap().len(), 32);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["job_ref"], run);
        assert_eq!(
            world.hub.jobs.status()["jobs"][0]["environment"],
            "workspace_vm"
        );
        world.hub.request(1, &owner.key, &start);
        assert_eq!(world.answers(&owner, "act").unwrap(), receipt);
        world.hub.request(2, &other.key, &start);
        assert_eq!(
            world.answers(&other, "act").unwrap()["error"]["code"],
            "busy"
        );
        let foreign_cancel =
            json!({"id":"cancel","method":"workspace.cancel","params":{"verified":true,"run":run}});
        world.hub.request(2, &other.key, &foreign_cancel);
        assert_eq!(
            world.answers(&other, "cancel").unwrap()["error"]["code"],
            "not_found"
        );
        assert_eq!(
            world
                .workspace_read(&other, "workspace.list", json!({}))
                .unwrap()["runs"],
            json!([])
        );
        assert_eq!(
            world
                .workspace_read(&other, "workspace.read", json!({"run":run}))
                .unwrap_err()
                .0,
            "not_found"
        );
        world.workspace_event().await;
        let row = world
            .workspace_read(&owner, "workspace.read", json!({"run":run}))
            .unwrap();
        assert_eq!(row["answer"], "private result");
        assert_eq!(row["edited"], "private revision");
        assert_eq!(row["state"], "finished");
        let summaries = world
            .workspace_read(&owner, "workspace.list", json!({}))
            .unwrap();
        assert_eq!(summaries["runs"][0].as_object().unwrap().len(), 5);
        assert!(!summaries.to_string().contains("private"));
        assert_eq!(world.hub.jobs.status()["jobs"].as_array().unwrap().len(), 1);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "finished");
        let stored = std::fs::read_to_string(world.hub.directory.join("coding-jobs.json")).unwrap();
        assert!(!stored.contains("private") && !stored.contains("plan-1"));
        // Reads with the act ID cannot replace the cached, content-free receipt.
        for (method, params) in [
            ("workspace.read", json!({"run":run})),
            ("workspace.list", json!({})),
            ("workspace.models", json!({})),
        ] {
            world.hub.request(
                1,
                &owner.key,
                &json!({"method":method,"id":"act","params":params}),
            );
            if method == "workspace.models" {
                world.workspace_event().await;
            }
            assert_eq!(world.answers(&owner, "act").unwrap(), receipt);
        }
        assert!(world.join(3, &owner));
        world.hub.request(3, &owner.key, &start);
        assert_eq!(world.answers(&owner, "act").unwrap(), receipt);
        assert!(!world.hub.workspace.busy());
        let pairing = world
            .hub
            .host
            .as_ref()
            .unwrap()
            .client(&owner.key)
            .unwrap()
            .clone();
        world.hub.listed(Some(vec![other.key.clone()]));
        assert!(!world.hub.replies.contains_key(&owner.key));
        assert!(world.hub.peer_of(&owner.key).is_none());
        world.hub.host.as_mut().unwrap().clients.push(pairing);
        world.hub.update_wanted();
        assert_eq!(
            world
                .workspace_read(&owner, "workspace.list", json!({}))
                .unwrap()["runs"],
            json!([])
        );
        assert_eq!(
            world
                .workspace_read(&owner, "workspace.read", json!({"run":run}))
                .unwrap_err()
                .0,
            "not_found"
        );
    }

    #[tokio::test]
    async fn workspace_cancel_and_re_registration_are_bound_to_the_original_turn() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        world.hub.workspace.garden = Some(workspace::Garden::fixture(
            world._directory.path(),
            "import sys\nsys.stdin.read()\nprint('{\"answer\":\"ok\"}')",
        ));
        let start = json!({"id":"first","method":"workspace.start","params":{"verified":true,"mode":"verify","text":"","prompt":""}});
        world.hub.request(1, &owner.key, &start);
        let reference = world.answers(&owner, "first").unwrap()["result"]["run"].clone();
        let cancel = json!({"id":"stop","method":"workspace.cancel","params":{"run":reference,"verified":true}});
        world.hub.request(1, &owner.key, &cancel);
        world.hub.request(1, &owner.key, &cancel);
        assert_eq!(world.answers(&owner, "stop").unwrap()["result"], json!({}));
        assert!(world.hub.workspace.busy());
        let mut retry = start.clone();
        retry["id"] = json!("retry");
        world.hub.request(1, &owner.key, &retry);
        assert_eq!(
            world.answers(&owner, "retry").unwrap()["error"]["code"],
            "busy"
        );
        world.workspace_event().await;
        let result = world
            .workspace_read(&owner, "workspace.read", json!({"run":reference}))
            .unwrap();
        assert_eq!(result["state"], "cancelled");
        assert!(result.get("answer").is_none());
        assert_eq!(world.hub.jobs.status()["enabled"], false);
        assert!(!world.hub.directory.join("coding-jobs.json").exists());
        retry["id"] = json!("another");
        world.hub.request(1, &owner.key, &retry);
        assert!(world.hub.workspace.running());
        world.hub.host.as_mut().unwrap().id = Some("replacement".into());
        world.hub.update_wanted();
        assert!(!world.hub.replies.contains_key(&owner.key));
        assert!(world.hub.workspace.busy());
        world.workspace_event().await;
        assert!(!world.hub.workspace.busy());
        assert_eq!(
            world
                .workspace_read(&owner, "workspace.list", json!({}))
                .unwrap()["runs"],
            json!([])
        );
    }

    #[tokio::test]
    async fn workspace_revocation_requires_the_current_upload_and_a_fresh_inventory() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        world.enable_jobs();
        world.hub.workspace.garden =
            Some(workspace::Garden::fixture(world._directory.path(), "pass"));
        world.hub.request(1,&owner.key,&json!({"id":"start","method":"workspace.start","params":{"verified":true,"mode":"verify","text":"","prompt":""}}));
        let upload = jobs::tests::upload(&mut world.hub.jobs);
        world.hub.handle(Input::JobsReported(
            uuid::Uuid::new_v4(),
            jobs::Delivery::Revoked,
        ));
        assert!(!world.hub.workspace_needs_inventory);
        assert!(world.hub.replies.contains_key(&owner.key));
        world
            .hub
            .handle(Input::JobsReported(upload, jobs::Delivery::Revoked));
        assert!(world.hub.workspace_needs_inventory);
        assert!(!world.hub.replies.contains_key(&owner.key));
        assert!(world.hub.peer_of(&owner.key).is_none());
        world.hub.update_wanted();
        assert!(
            world
                .workspace_read(&owner, "workspace.list", json!({}))
                .is_err()
        );
        world.workspace_event().await;
        assert!(!world.hub.workspace.busy());
        let current = jobs::Registration::paired(world.hub.host.as_ref());
        world
            .hub
            .handle(Input::Listed(None, Some(vec![owner.key.clone()])));
        assert!(world.hub.workspace_needs_inventory);
        world
            .hub
            .handle(Input::Listed(current, Some(vec![owner.key.clone()])));
        assert!(!world.hub.workspace_needs_inventory);
        assert_eq!(
            world
                .workspace_read(&owner, "workspace.list", json!({}))
                .unwrap()["runs"],
            json!([])
        );
    }

    #[test]
    fn workspace_requests_require_pairing_an_exact_schema_and_an_opt_in() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let start = json!({"id":"run","method":"workspace.start","params":{"verified":true,"mode":"verify","text":"","prompt":""}});
        world.hub.request(1, &owner.key, &start);
        assert!(!world.hub.replies.contains_key(&owner.key));
        assert!(world.join(1, &owner));
        world.hub.request(1, &owner.key, &start);
        assert_eq!(
            world.answers(&owner, "run").unwrap()["error"]["code"],
            "failed"
        );
        for (method, params) in [
            (
                "workspace.cancel",
                json!({"run":"a".repeat(32),"verified":false}),
            ),
            ("workspace.read", json!({"run":"a".repeat(32),"path":"/"})),
            ("workspace.list", json!({"tenant":"anything"})),
            ("workspace.models", json!({"provider":"other"})),
        ] {
            assert_eq!(
                world.workspace_read(&owner, method, params).unwrap_err().0,
                "invalid"
            );
        }
    }

    #[test]
    fn jobs_follow_accepted_phone_prompts_in_a_child_only() {
        for outcome in ["rejected", "finished", "cancelled", "failed", "interrupted"] {
            let owner = phone();
            let mut world = World::new(&[&owner]);
            world.enable_jobs();
            let (id, mut child) = world.child_session();
            world.checked_prompt(&owner, &id, true);
            let check = child.try_recv().unwrap();
            world.hub.child_answered(
                &id,
                &json!({"id":check["id"],"success":true,"data":{
                    "sessionFile":world.hub.sessions[&id].path,
                    "model":{"provider":models::CHATGPT,"id":"same"}
                }}),
            );
            let prompt = child.try_recv().unwrap();
            assert_eq!(prompt["type"], "prompt");
            assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
            let reply =
                json!({"type":"response","id":prompt["id"],"success":outcome != "rejected"});
            world.hub.child_answered("wrong session", &reply);
            assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
            world.hub.child(&id, Some(reply.clone()));
            world.hub.child(&id, Some(reply));
            if outcome == "rejected" {
                assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
                continue;
            }
            let first = world.hub.jobs.status()["jobs"][0].clone();
            assert_eq!(first["state"], "running");
            assert_eq!(first["environment"], "mac");
            world.hub.child(&id, Some(json!({"type":"agent_start"})));
            assert!(
                world
                    .hub
                    .prompt(
                        &owner.key,
                        &json!("steer"),
                        &id,
                        &json!({"text":"private steer"}),
                        None
                    )
                    .is_none()
            );
            let steer = child.try_recv().unwrap();
            world
                .hub
                .child_answered(&id, &json!({"id":steer["id"],"success":true}));
            if outcome == "failed" {
                world.hub.child(&id, Some(json!({"type":"message_end","message":{"stopReason":"error","content":"private details"}})));
            }
            if outcome == "interrupted" {
                world.hub.child(&id, None);
            } else {
                world.hub.child(
                    &id,
                    Some(json!({"type":"agent_settled","aborted":outcome == "cancelled"})),
                );
            }
            let jobs = world.hub.jobs.status()["jobs"].clone();
            assert_eq!(jobs.as_array().unwrap().len(), 1);
            assert_eq!(jobs[0]["state"], outcome);
            assert_eq!(jobs[0]["job_ref"], first["job_ref"]);
            let journal =
                std::fs::read_to_string(world.hub.directory.join("coding-jobs.json")).unwrap();
            for secret in [
                &id[..],
                "my text",
                "private",
                "session.jsonl",
                "same",
                models::CHATGPT,
                &owner.key,
            ] {
                assert!(!journal.contains(secret));
            }
        }
    }

    #[test]
    fn jobs_in_a_terminal_exclude_local_turns_rejections_and_steering() {
        for outcome in [
            "rejected",
            "steer",
            "finished",
            "failed",
            "cancelled",
            "interrupted",
        ] {
            let owner = phone();
            let mut world = World::new(&[&owner]);
            world.enable_jobs();
            let (id, _) = world.child_session();
            let (tx, mut terminal) = mpsc::unbounded_channel();
            world.hub.locals.insert(1, tx);
            world.hub.sessions.get_mut(&id).unwrap().driver = Driver::Terminal(1);
            let event = |value| json!({"type":"event","value":value});
            world.hub.local(1, &event(json!({"type":"agent_started"})));
            world
                .hub
                .local(1, &event(json!({"type":"agent_settled","success":true})));
            assert!(
                world
                    .hub
                    .prompt(
                        &owner.key,
                        &json!("r"),
                        &id,
                        &json!({"text":"my text"}),
                        None
                    )
                    .is_none()
            );
            let prompt = terminal.try_recv().unwrap();
            assert_eq!(prompt["type"], "prompt");
            let reply = if outcome == "rejected" {
                json!({"type":"reply","id":prompt["id"],"error":"private failure"})
            } else {
                json!({"type":"reply","id":prompt["id"],"result":{"queued":outcome=="steer"}})
            };
            world.hub.local(2, &reply);
            assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
            world.hub.local(1, &reply);
            if matches!(outcome, "rejected" | "steer") {
                assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
                continue;
            }
            assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "running");
            world.hub.local(1, &event(json!({"type":"agent_started"})));
            if outcome == "interrupted" {
                world.hub.local_closed(1);
            } else {
                world.hub.local(1, &event(json!({"type":"agent_settled","success":outcome=="finished","aborted":outcome=="cancelled"})));
            }
            assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], outcome);
            assert_eq!(world.hub.jobs.status()["jobs"].as_array().unwrap().len(), 1);
        }
    }

    #[test]
    fn a_local_mac_turn_needs_opt_in_and_its_own_socket() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let begin = json!({"type":"track_mac","tenant":"tn"});
        let finished = json!({"type":"finish_mac","state":"finished"});
        world.hub.local(1, &begin);
        assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
        world.enable_jobs();
        world
            .hub
            .local(2, &json!({"type":"track_mac","tenant":"other"}));
        assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
        world.hub.local(2, &begin);
        world
            .hub
            .local(2, &json!({"type":"track_vm","tenant":"tn"}));
        world.hub.local(2, &begin);
        world.hub.local(3, &finished);
        world
            .hub
            .local(2, &json!({"type":"finish_vm","state":"finished"}));
        let status = world.hub.jobs.status();
        assert_eq!(status["jobs"].as_array().unwrap().len(), 1);
        assert_eq!(status["jobs"][0]["state"], "running");
        assert_eq!(status["jobs"][0]["environment"], "mac");
        world.hub.local(2, &finished);
        world.hub.local_closed(2);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "finished");
        world.hub.local(3, &begin);
        world.hub.local_closed(3);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "interrupted");
    }

    #[test]
    fn jobs_from_garden_require_the_paired_tenant_and_the_original_socket() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let begin = json!({"type":"track_vm","tenant":"tn"});
        world.hub.local(2, &begin);
        assert_eq!(world.hub.jobs.status()["enabled"], false);
        world.enable_jobs();
        world
            .hub
            .local(2, &json!({"type":"track_vm","tenant":"other"}));
        assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
        world.hub.local(2, &begin);
        assert_eq!(
            world.hub.jobs.status()["jobs"][0]["environment"],
            "workspace_vm"
        );
        let end = json!({"type":"finish_vm","state":"finished"});
        world.hub.local(3, &end);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "running");
        world.hub.local(2, &end);
        world.hub.local_closed(2);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "finished");
        world.hub.local(4, &begin);
        world.hub.local_closed(4);
        assert_eq!(world.hub.jobs.status()["jobs"][0]["state"], "interrupted");
        world.hub.listed(None);
        assert_eq!(world.hub.jobs.status()["enabled"], false);
        assert_eq!(world.hub.jobs.status()["jobs"], json!([]));
    }

    #[test]
    fn a_model_is_confirmed_before_pi_receives_the_text() {
        for provider in [models::CHATGPT, "openai", "openai-codex", ""] {
            let owner = phone();
            let mut world = World::new(&[&owner]);
            let (id, mut child) = world.child_session();
            world.checked_prompt(&owner, &id, true);
            let first = child.try_recv().unwrap();
            assert_eq!(first["type"], "get_state");
            assert!(!first.to_string().contains("my text"));
            assert!(child.try_recv().is_err());
            let reply = json!({"id":first["id"],"success":true,"data":{
                "sessionFile":world.hub.sessions[&id].path,
                "model":{"provider":provider,"id":"same"}
            }});
            world.hub.child_answered(&id, &reply);
            if provider == models::CHATGPT {
                let actual = child.try_recv().unwrap();
                assert_eq!(actual["type"], "prompt");
                assert_eq!(actual["message"], "my text");
                world
                    .hub
                    .child_answered(&id, &json!({"id":actual["id"],"success":true}));
                assert_eq!(world.answers(&owner, "r").unwrap()["result"]["session"], id);
            } else {
                assert_eq!(
                    world.answers(&owner, "r").unwrap()["error"]["code"],
                    "model_unavailable"
                );
            }
            world.hub.child_answered(&id, &reply);
            assert!(child.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn a_page_reaches_its_own_server_and_calls_once() {
        use std::os::unix::fs::PermissionsExt;
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (id, _child) = world.child_session();
        let operation = uuid::Uuid::new_v4();
        let live = world.hub.sessions.get_mut(&id).unwrap();
        for event in [
            json!({"type":"assistant","content":"","usage":null,"invocations":[{
                "operation_id":operation,
                "call":{"id":"c","name":"mcp__stock__show","arguments":"{\"n\":1}"}}]}),
            json!({"type":"tool_finished","operation_id":operation,
                "outcome":mcp_app::tests::outcome()}),
        ] {
            let record = live.transcript.next_record();
            live.transcript.apply(
                &serde_json::from_value(json!({"version":1,"id":record,"event":event})).unwrap(),
            );
        }
        let pi = world._directory.path().join("pi");
        let calls = world._directory.path().join("calls");
        std::fs::write(
            &pi,
            format!(
                r#"#!/bin/sh
                echo "$PI_RS_MCP_APPS $3 $4 $5" >> '{0}'
                read -r request; echo "$request" >> '{0}'
                echo '{{"status":"page","html":"<p>"}}'
            "#,
                calls.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        world.hub.pi = pi;
        let item = format!("t-{operation}");
        let open = json!({"session":id,"item":item,"action":"open"});
        let asked = world
            .hub
            .perform(1, &owner.key, &json!("open"), "session.app", &open);
        assert!(asked.is_none());
        let page = loop {
            match world._inputs.recv().await.unwrap() {
                Input::Finished { answer, .. } => break answer.unwrap(),
                other => world.hub.handle(other),
            }
        };
        assert_eq!(page["arguments"], json!({"n":1}));
        assert_eq!(page["tool_result"]["content"][0]["text"], "3 left");
        let call = json!({"session":id,"item":item,"action":"call","tool_name":"order"});
        for _ in 0..2 {
            let answer = world
                .asks(&owner, "call", "session.app", call.clone())
                .await;
            assert_eq!(answer["result"]["status"], "page");
        }
        let calls = std::fs::read_to_string(calls).unwrap();
        let lines: Vec<_> = calls.lines().collect();
        assert_eq!(
            lines.len(),
            4,
            "a repeated call is answered, not run: {calls}"
        );
        assert_eq!(lines[0], "1 mcp app stock");
        assert!(lines[1].contains("ui://stock/view"), "{calls}");
        let other = json!({"session":id,"item":"t-other","action":"open"});
        let missing = world
            .hub
            .perform(1, &owner.key, &json!("other"), "session.app", &other);
        assert!(matches!(missing, Some(Err(("not_found", _)))));
    }

    #[tokio::test]
    async fn an_existing_phone_sees_the_same_plan_in_a_terminal_and_a_resumed_session() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture = models::PROBE_FIXTURE.lock().await;
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (id, mut child) = world.child_session();
        let request = json!({"method":"models.list","id":"read","params":{"session":id}});
        let pi = world._directory.path().join("pi");
        std::fs::create_dir_all(&world.hub.directory).unwrap();
        std::fs::write(&pi, r#"#!/bin/sh
            case "$*" in
                *"auth check --json")
                    echo '{"provider":"openai-chatgpt","status":"ready","authType":"oauth"}';;
                *"--mode rpc")
                    read -r request
                    echo '{"id":"catalog","type":"response","success":true,"data":{"models":[{"provider":"openai-chatgpt","id":"same","name":"Signed in","metadata":"extra"}]}}';;
                *) exit 1;;
            esac
        "#).unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        world.hub.pi = pi;
        let data = json!({
            "current":{"provider":models::CHATGPT,"id":"same"},
            "models":[{"provider":"openai","id":"same","name":"API","hint":"private"},
                      {"provider":models::CHATGPT,"id":"cached"}]
        });
        for terminal in [false, true] {
            if terminal {
                let (tx, mut rx) = mpsc::unbounded_channel();
                world.hub.sessions.get_mut(&id).unwrap().driver = Driver::Terminal(1);
                world.hub.locals.insert(1, tx);
                world.hub.request(1, &owner.key, &request);
                let ask = rx.try_recv().unwrap();
                assert_eq!(ask["type"], "models");
                world
                    .hub
                    .local(1, &json!({"type":"reply","id":ask["id"],"result":data}));
            } else {
                world.hub.request(1, &owner.key, &request);
                let ask = child.try_recv().unwrap();
                assert_eq!(ask["type"], "get_available_models");
                world
                    .hub
                    .child_answered(&id, &json!({"id":ask["id"],"success":true,"data":data}));
            }
            let reply = tokio::time::timeout(Duration::from_secs(10), world._inputs.recv())
                .await
                .unwrap()
                .unwrap();
            let Input::Finished {
                phone,
                id: request_id,
                answer,
            } = reply
            else {
                panic!("catalog reply")
            };
            assert_eq!(phone, owner.key);
            assert_eq!(request_id, "read");
            assert_eq!(
                answer.unwrap(),
                json!({
                    "current":data["current"],"signed_in":true,
                    "models":[{"provider":"openai","id":"same","name":"API"},
                              {"provider":models::CHATGPT,"id":"same","name":"Signed in"}]
                })
            );
        }
    }

    #[tokio::test]
    async fn browsing_a_dormant_plan_keeps_the_choice_for_the_resumed_worker() {
        use std::os::unix::fs::PermissionsExt;
        let _fixture = models::PROBE_FIXTURE.lock().await;
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (id, _) = world.child_session();
        world.hub.sessions.get_mut(&id).unwrap().driver = Driver::None;
        world.hub.waits_for_terminals = Instant::now() - TERMINALS_ARRIVE;
        let pi = world._directory.path().join("pi");
        std::fs::create_dir_all(&world.hub.directory).unwrap();
        std::fs::write(
            &pi,
            r#"#!/bin/sh
            case "$*" in
                *"auth check --json")
                    echo '{"provider":"openai-chatgpt","status":"not_ready"}'
                    exit 1;;
                *"--mode json --list-models")
                    echo '{"type":"model","provider":"openai","model":"other"}';;
                *"--resume="*)
                    read -r first
                    printf '%s\n' "$@" "$first" > first-request
                    echo '{}';;
                *) exit 1;;
            esac
        "#,
        )
        .unwrap();
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        world.hub.pi = pi;
        world.hub.request(
            1,
            &owner.key,
            &json!({"method":"models.list","id":"list","params":{"session":id}}),
        );
        let answer = tokio::time::timeout(Duration::from_secs(10), world._inputs.recv())
            .await
            .unwrap()
            .unwrap();
        let Input::Finished { answer, .. } = answer else {
            panic!("expected a listing, not a worker")
        };
        let catalog = answer.unwrap();
        assert_eq!(
            catalog["current"],
            json!({"provider":models::CHATGPT,"id":"same"})
        );
        assert_eq!(catalog["signed_in"], false);
        assert_eq!(catalog["models"][0]["provider"], "openai");
        assert!(matches!(world.hub.sessions[&id].driver, Driver::None));

        // After a successful login, even a worker that picks a different
        // default on resume must start pinned and receive no text yet.
        world.checked_prompt(&owner, &id, true);
        let _reply = tokio::time::timeout(Duration::from_secs(10), world._inputs.recv())
            .await
            .unwrap()
            .unwrap();
        let first = std::fs::read_to_string(world._directory.path().join("first-request")).unwrap();
        assert!(first.contains(&format!(
            "--resume={id}\n--provider=openai-chatgpt\n--model=same\n"
        )));
        assert!(first.contains("get_state"));
        assert!(!first.contains("my text"));
    }

    #[tokio::test]
    async fn an_old_phone_cannot_continue_a_plan_turn_after_logout() {
        let _fixture = models::PROBE_FIXTURE.lock().await;
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (id, mut child) = world.child_session();
        world.hub.pi = world._directory.path().join("missing-pi");
        let request =
            json!({"method":"session.prompt","id":"send","params":{"session":id,"text":"test"}});
        world.hub.request(1, &owner.key, &request);
        let checked = tokio::time::timeout(Duration::from_secs(5), world._inputs.recv())
            .await
            .unwrap()
            .unwrap();
        world.hub.handle(checked);
        assert_eq!(
            world.answers(&owner, "send").unwrap()["error"]["code"],
            "chatgpt_login"
        );
        assert!(child.try_recv().is_err());
    }

    #[test]
    fn signed_out_changed_and_unpaired_requests_do_not_reach_a_worker() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (id, mut child) = world.child_session();
        world.checked_prompt(&owner, &id, false);
        assert_eq!(
            world.answers(&owner, "r").unwrap()["error"]["code"],
            "chatgpt_login"
        );
        world
            .hub
            .sessions
            .get_mut(&id)
            .unwrap()
            .transcript
            .select_model("openai", "same");
        world.checked_prompt(&owner, &id, true);
        assert_eq!(
            world.answers(&owner, "r").unwrap()["error"]["code"],
            "model_unavailable"
        );
        world.hub.host.as_mut().unwrap().clients.clear();
        world.checked_prompt(&owner, &id, true);
        assert!(world.answers(&owner, "r").is_none());
        assert!(child.try_recv().is_err());
    }

    #[test]
    fn a_new_session_cannot_ignore_a_missing_or_invalid_choice() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let request = json!({"id":"c","method":"session.createWithModel","params":{"folder":"/","text":"test"}});
        world.hub.request(1, &owner.key, &request);
        assert_eq!(
            world.answers(&owner, "c").unwrap()["error"]["code"],
            "invalid"
        );
        assert!(world.hub.sessions.is_empty());
    }

    #[test]
    fn both_a_terminal_and_a_child_receive_the_full_identity() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (id, mut child) = world.child_session();
        let choice = Choice {
            provider: models::CHATGPT.into(),
            id: "same".into(),
        };
        assert!(
            world
                .hub
                .select_model(&owner.key, &json!("m"), &id, &choice)
                .is_none()
        );
        let first = child.try_recv().unwrap();
        assert_eq!(first["type"], "set_model");
        assert_eq!(first["provider"], models::CHATGPT);
        assert_eq!(first["modelId"], "same");
        let (sender, mut terminal) = mpsc::unbounded_channel();
        world.hub.locals.insert(1, sender);
        world.hub.sessions.get_mut(&id).unwrap().driver = Driver::Terminal(1);
        assert!(
            world
                .hub
                .select_model(&owner.key, &json!("n"), &id, &choice)
                .is_none()
        );
        let second = terminal.try_recv().unwrap();
        assert_eq!(second["type"], "model");
        assert_eq!(second["provider"], models::CHATGPT);
        assert_eq!(second["model"], "same");
        world.hub.sessions.get_mut(&id).unwrap().running = true;
        assert!(matches!(
            world
                .hub
                .select_model(&owner.key, &json!("b"), &id, &choice),
            Some(Err(("busy", _)))
        ));
        assert!(terminal.try_recv().is_err());
    }

    fn answer(id: &str, approval: &str, verified: bool) -> Value {
        json!({"id":id,"method":"approval.answer","params":{
            "session":"s","approval":approval,"decision":"allow_once","verified":verified
        }})
    }

    #[test]
    fn only_phones_on_this_macs_list_connect() {
        let (known, stranger) = (phone(), phone());
        let mut world = World::new(&[&known]);
        // Even when the server lets it through.
        assert!(!world.join(1, &stranger));
        assert!(matches!(world.said.try_recv(), Ok(Said::Drop { peer: 1 })));
        assert!(world.join(2, &known));
        // A relay that names another phone's key does not help either.
        let named = TestPhone {
            keys: stranger.keys,
            key: known.key,
        };
        world
            .hub
            .relay_text(&json!({"type":"joined","peer":3,"role":"client","key":named.key}));
        let mac = crate::cipher::parse_key(&world.hub.host.as_ref().unwrap().public_key);
        let mut state = crate::cipher::tests::phone(&named.keys.private, mac.as_ref(), None);
        let mut buffer = vec![0; 1024];
        let length = state.write_message(&[], &mut buffer).unwrap();
        world.hub.frame(3, &buffer[..length]);
        assert!(!world.hub.phones.contains_key(&3));
    }

    #[test]
    fn the_server_can_remove_phones_but_not_add_them() {
        let (kept, removed, added) = (phone(), phone(), phone());
        let mut world = World::new(&[&kept, &removed]);
        assert!(world.join(1, &kept) && world.join(2, &removed));
        world
            .hub
            .listed(Some(vec![kept.key.clone(), added.key.clone()]));
        assert_eq!(world.hub.phones.keys().copied().collect::<Vec<_>>(), [1]);
        assert!(!world.join(3, &added));
        assert!(!world.join(4, &removed));
        let saved = store::load(&world.hub.directory).unwrap().unwrap();
        assert_eq!(saved.clients.len(), 1);
        // The Mac itself was removed: nobody is left.
        world.hub.listed(None);
        assert!(world.hub.phones.is_empty() && !world.join(5, &kept));
    }

    #[test]
    fn a_repeated_answer_acts_once() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (approval, mut terminal) = world.waiting_session("bash");
        world
            .hub
            .request(1, &owner.key, &answer("a", &approval, false));
        assert_eq!(
            world.answers(&owner, "a").unwrap()["error"]["code"],
            "invalid"
        );
        assert!(terminal.try_recv().is_err());
        for _ in 0..3 {
            world
                .hub
                .request(1, &owner.key, &answer("b", &approval, true));
        }
        world
            .hub
            .request(1, &owner.key, &answer("c", &approval, true));
        assert!(world.answers(&owner, "b").unwrap()["result"].is_object());
        assert_eq!(
            world.answers(&owner, "c").unwrap()["error"]["code"],
            "not_found"
        );
        assert_eq!(
            terminal.try_recv().unwrap(),
            json!({"type":"answer","dialog":"d","allowed":true})
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn a_phone_that_shows_the_session_needs_no_notice() {
        let (one, two) = (phone(), phone());
        let mut world = World::new(&[&one, &two]);
        assert!(world.join(7, &one));
        let (approval, _terminal) = world.waiting_session("bash");
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.asked[&approval].since -= notices::PAUSE;
        let Some(Phone::Ready { open, .. }) = world.hub.phones.get_mut(&7) else {
            panic!("not connected")
        };
        *open = Some(Open {
            session: "s".into(),
            seq: 0,
        });
        let except = vec!["rhp_0".to_owned()];
        assert_eq!(
            world.hub.due_notices(),
            [("s".to_owned(), Notice::Waiting, except)]
        );
        // It leaves without an answer.
        world.hub.drop_phone(7);
        let except = vec!["rhp_1".to_owned()];
        assert_eq!(
            world.hub.due_notices(),
            [("s".to_owned(), Notice::Waiting, except)]
        );
        assert!(world.hub.due_notices().is_empty());
    }

    #[test]
    fn a_removed_phone_cannot_answer() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (approval, mut terminal) = world.waiting_session("bash");
        world.hub.host.as_mut().unwrap().clients.clear();
        world
            .hub
            .request(1, &owner.key, &answer("a", &approval, true));
        assert_eq!(
            world.answers(&owner, "a").unwrap()["error"]["code"],
            "invalid"
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn a_terminal_gets_a_session_that_a_child_only_kept() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let _ = world.waiting_session("bash");
        let path = world.session_file();
        let id = Live::load(&path).unwrap().id;
        let mut live = world.hub.sessions.remove("s").unwrap();
        let (child, mut commands) = mpsc::unbounded_channel();
        live.driver = Driver::Child(child);
        world.hub.sessions.insert(id.clone(), live);
        let (sender, mut other) = mpsc::unbounded_channel();
        world.hub.locals.insert(2, sender);
        let open = json!({"type":"open","path":path});
        world.hub.local(2, &open);
        assert_eq!(other.try_recv().unwrap()["type"], "unavailable");
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        world.hub.sessions.get_mut(&id).unwrap().settle();
        world.hub.local(2, &open);
        assert!(matches!(
            commands.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        world.hub.child(&id, None);
        world.hub.local(2, &open);
        assert!(matches!(
            world.hub.sessions[&id].driver,
            Driver::Terminal(2)
        ));
    }

    #[test]
    fn a_message_from_the_phone_makes_its_session_ask_first() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (_, mut terminal) = world.waiting_session("bash");
        let path = world.session_file();
        let id = uuid::Uuid::new_v4().to_string();
        let mut live = world.hub.sessions.remove("s").unwrap();
        (live.id, live.path) = (id.clone(), path.clone());
        world.hub.sessions.insert(id.clone(), live);
        let gate = Gate::new(&world.hub.directory, &path);
        let select = |request: &str, mode: &str, verified: bool| json!({"id":request,"method":"session.mode","params":{"session":id,"mode":mode,"verified":verified}});
        world
            .hub
            .request(1, &owner.key, &select("m1", "confirm", false));
        assert!(gate.confirms() && !gate.asks());
        // Leaving it takes the owner of the phone.
        world
            .hub
            .request(1, &owner.key, &select("m2", "auto", false));
        assert!(gate.confirms());
        world
            .hub
            .request(1, &owner.key, &select("m3", "auto", true));
        assert!(!gate.confirms());
        world
            .hub
            .request(1, &owner.key, &select("m4", "confirm", true));
        let prompt = |request: &str| json!({"id":request,"method":"session.prompt","params":{"session":id,"text":"hi"}});
        world.hub.request(1, &owner.key, &prompt("a"));
        assert_eq!(world.answers(&owner, "a"), None);
        let said = terminal.try_recv().unwrap();
        assert_eq!(said["type"], "prompt");
        assert!(gate.asks());
        // It may have joined the running turn until the terminal says no.
        gate.typed_locally(1).unwrap();
        assert!(gate.asks());
        world.hub.local(
            1,
            &json!({"type":"reply","id":said["id"],"result":{"queued":false}}),
        );
        gate.typed_locally(1).unwrap();
        assert!(!gate.asks());
        // What cannot be written down is not passed on.
        std::fs::remove_dir_all(world.hub.directory.join("asks")).unwrap();
        std::fs::write(world.hub.directory.join("asks"), "").unwrap();
        world.hub.request(1, &owner.key, &prompt("b"));
        assert_eq!(
            world.answers(&owner, "b").unwrap()["error"]["code"],
            "failed"
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn two_terminal_prompts_before_agent_start_cannot_delegate() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (_, mut terminal) = world.waiting_session("bash");
        let mut live = world.hub.sessions.remove("s").unwrap();
        live.settle();
        let id = uuid::Uuid::new_v4().to_string();
        live.id.clone_from(&id);
        live.path = world.session_file();
        world.hub.sessions.insert(id.clone(), live);
        for n in ["one", "two"] {
            world.hub.request(
                1,
                &owner.key,
                &json!({"id":n,"method":"session.prompt","params":{
                    "session":id,"text":n,"aiReview":true
                }}),
            );
            assert_eq!(terminal.try_recv().unwrap()["text"], n);
            let review = &mut world.hub.sessions.get_mut(&id).unwrap().review;
            assert_eq!(review.begin(json!(n), "cmd").is_some(), n == "one");
        }
    }

    #[test]
    fn review_is_armed_before_the_first_prompt_reaches_the_child() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let path = world.session_file();
        let mut live = Live::load(&path).unwrap();
        let id = live.id.clone();
        let (child, mut rx) = mpsc::unbounded_channel();
        live.driver = Driver::Child(child);
        live.path.clear();
        live.review = review::Turn::first(&json!({"text":"run cargo test","aiReview":true}));
        world.hub.sessions.insert(id.clone(), live);
        world.hub.starting.insert(
            id.clone(),
            FirstMessage {
                phone: owner.key.clone(),
                id: json!("start"),
                text: "run cargo test".into(),
                model: None,
                mode: None,
                worktree: None,
            },
        );
        world.hub.child_answered(
            &id,
            &json!({"id":"get_state:1","data":{"sessionFile":path}}),
        );
        let gate = Gate::new(&world.hub.directory, &path);
        assert_eq!(gate.mode(), Mode::Ai);
        assert!(gate.asks());
        assert_eq!(rx.try_recv().unwrap()["message"], "run cargo test");
        let live = world.hub.sessions.get_mut(&id).unwrap();
        let (token, intent) = live.review.begin(json!(1), "cmd").unwrap();
        assert_eq!(intent, "run cargo test");
        live.settle();
        assert!(live.review.finish(token).is_none());
    }

    #[test]
    fn a_new_session_has_the_chosen_mode_before_its_first_prompt() {
        for mode in [Mode::Ai, Mode::Auto, Mode::Confirm] {
            let owner = phone();
            let mut world = World::new(&[&owner]);
            let path = world.session_file();
            let mut live = Live::load(&path).unwrap();
            let id = live.id.clone();
            let (child, mut rx) = mpsc::unbounded_channel();
            live.driver = Driver::Child(child);
            live.path.clear();
            world.hub.sessions.insert(id.clone(), live);
            world.hub.starting.insert(
                id.clone(),
                FirstMessage {
                    phone: owner.key.clone(),
                    id: json!("start"),
                    text: "hi".into(),
                    model: None,
                    mode: Some(mode),
                    worktree: None,
                },
            );
            assert!(rx.try_recv().is_err());
            world.hub.child_answered(
                &id,
                &json!({"id":"get_state:1","data":{"sessionFile":path}}),
            );
            assert_eq!(rx.try_recv().unwrap()["message"], "hi");
            assert_eq!(Gate::new(&world.hub.directory, &path).mode(), mode);
        }
    }

    #[test]
    fn a_new_session_runs_unasked_only_for_a_verified_owner() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        for (id, method, mode, verified) in [
            ("a", "session.create", "auto", false),
            ("b", "session.create", "other", true),
            ("c", "session.createWithModel", "auto", false),
        ] {
            world.hub.request(
                1,
                &owner.key,
                &json!({"id":id,"method":method,"params":{
                    "folder":"/","text":"hi","aiReview":true,"mode":mode,"verified":verified,
                    "provider":"ollama","id":"alpha"
                }}),
            );
            let answer = world.answers(&owner, id).unwrap();
            assert_eq!(answer["error"]["message"], "this mode cannot be chosen");
        }
        assert!(world.hub.sessions.is_empty());
    }

    #[test]
    fn review_is_the_default_and_cannot_be_selected_without_verification() {
        let mut world = World::new(&[]);
        let path = world.session_file();
        let live = Live::load(&path).unwrap();
        let id = live.id.clone();
        world.hub.sessions.insert(id.clone(), live);
        let opened = world.hub.open(1, &id, &json!({})).unwrap();
        assert_eq!(opened["mode"], "confirm");
        assert_eq!(opened["aiReview"], true);
        world
            .hub
            .select_mode(&id, &json!({"mode":"confirm"}))
            .unwrap();
        assert!(world.hub.select_mode(&id, &json!({"mode":"ai"})).is_err());
        let gate = Gate::new(&world.hub.directory, &path);
        assert_eq!(gate.mode(), Mode::Confirm);
        world
            .hub
            .select_mode(&id, &json!({"mode":"ai","verified":true}))
            .unwrap();
        assert_eq!(gate.mode(), Mode::Ai);
        let events = world
            .hub
            .open(
                1,
                &id,
                &json!({"epoch":opened["epoch"],"after":opened["seq"]}),
            )
            .unwrap();
        assert_eq!(events["events"][0]["aiReview"], false);
        assert_eq!(
            events["events"][1],
            json!({"type":"mode","mode":"confirm","aiReview":true})
        );
    }

    #[test]
    fn review_rechecks_and_never_reuses_a_file_grant_or_a_stale_answer() {
        let mut world = World::new(&[]);
        let (_, mut terminal) = world.waiting_session("bash");
        let path = world.session_file();
        let id = uuid::Uuid::new_v4().to_string();
        let mut live = world.hub.sessions.remove("s").unwrap();
        live.settle();
        live.id.clone_from(&id);
        live.folder = world._directory.path().to_owned();
        live.path = path;
        live.allows_changes = true;
        live.review = review::Turn::first(&json!({"text":"Write new.md","aiReview":true}));
        let msg =
            json!({"toolName":"write","args":{"path":"new.md","content":"hello"}}).to_string();
        let begin = |live: &mut Live, n| live.review.begin(json!(n), &msg).unwrap().0;
        let approved = begin(&mut live, 1);
        let cancelled = begin(&mut live, 2);
        let moved = begin(&mut live, 3);
        let switched = begin(&mut live, 4);
        world.hub.sessions.insert(id.clone(), live);
        world.hub.reviewed(&id, approved, Verdict::Allow);
        assert_eq!(
            terminal.try_recv().unwrap(),
            json!({"type":"answer","dialog":1,"allowed":true})
        );
        world.hub.reviewed(&id, approved, Verdict::Allow);
        world
            .hub
            .worker_event(&id, &json!({"type":"extension_ui_cancelled","id":2}));
        world.hub.reviewed(&id, cancelled, Verdict::Allow);
        std::fs::write(world._directory.path().join("new.md"), "existing").unwrap();
        world.hub.reviewed(&id, moved, Verdict::Allow);
        world
            .hub
            .select_mode(&id, &json!({"mode":"auto","verified":true}))
            .unwrap();
        world.hub.reviewed(&id, switched, Verdict::Allow);
        let live = &world.hub.sessions[&id];
        assert_eq!(live.asked.len(), 2);
        assert!(
            live.asked
                .values()
                .all(|a| a.shown["can_allow_session"] == false)
        );
        assert!(terminal.try_recv().is_err());
    }

    #[test]
    fn child_review_denies_secrets_and_asks_for_manual_operations() {
        let mut world = World::new(&[]);
        let _ = world.waiting_session("bash");
        let (child, mut rx) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        let event = |n, cmd| {
            json!({"type":"extension_ui_request","method":"confirm","title":DIALOG_TITLE,
            "id":n,"message":json!({"toolName":"bash","args":{"command":cmd}}).to_string()})
        };
        world.hub.worker_event("s", &event(1, "cat ~/.ssh/id_rsa"));
        assert_eq!(rx.try_recv().unwrap()["confirmed"], false);
        world.hub.worker_event("s", &event(2, "git push"));
        world.hub.worker_event("s", &event(3, "cargo test"));
        assert_eq!(world.hub.sessions["s"].asked.len(), 2);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    #[ignore = "requires Apple Intelligence on this Mac"]
    async fn on_device_review_replies_to_the_original_child_dialog() {
        let mut world = World::new(&[]);
        let _ = world.waiting_session("bash");
        let (child, mut rx) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        live.review =
            review::Turn::first(&json!({"text":"cargo test を実行してください","aiReview":true}));
        let message = json!({"toolName":"bash","args":{"command":"cargo test"}}).to_string();
        world.hub.worker_event(
            "s",
            &json!({"type":"extension_ui_request","method":"confirm",
            "title":DIALOG_TITLE,"id":"local-check","message":message}),
        );
        let result = tokio::time::timeout(Duration::from_secs(15), world._inputs.recv())
            .await
            .unwrap()
            .unwrap();
        world.hub.handle(result);
        assert_eq!(
            rx.try_recv().unwrap(),
            json!({"type":"extension_ui_response","id":"local-check","confirmed":true})
        );
        assert!(world.hub.sessions["s"].asked.is_empty());
    }

    #[test]
    fn a_command_allowed_for_good_runs_unasked_until_the_rule_is_removed() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let _ = world.waiting_session("bash");
        let (child, mut rx) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        let gate = live.gate(&world.hub.directory);
        let mut asks = |world: &mut World, tool: &str, args: Value| {
            let message = json!({"toolName":tool,"args":args}).to_string();
            world.hub.worker_event(
                "s",
                &json!({"type":"extension_ui_request","method":"confirm",
                    "title":DIALOG_TITLE,"id":"d","message":message}),
            );
            let answer = rx.try_recv().ok().map(|answer| answer["confirmed"] == true);
            let live = world.hub.sessions.get_mut("s").unwrap();
            let asked = live.asked.values().next().map(|asked| asked.shown.clone());
            live.settle();
            (answer, asked)
        };
        let push = || json!({"command":"git push"});
        for mode in [Mode::Ai, Mode::Confirm] {
            gate.set_mode(mode).unwrap();
            let (answer, asked) = asks(&mut world, "bash", push());
            assert_eq!(answer, None);
            assert_eq!(asked.unwrap()["can_allow_always"], true);
        }
        let (_, asked) = asks(&mut world, "write", json!({"path":"a","content":"b"}));
        assert_eq!(asked.unwrap()["can_allow_always"], false);

        let decide = |world: &mut World, tool: &str, args: Value, verified: bool| {
            let message = json!({"toolName":tool,"args":args}).to_string();
            let live = world.hub.sessions.get_mut("s").unwrap();
            live.ask_once(json!("d"), &message, true);
            let approval = live.asked.keys().next().unwrap().clone();
            let answer = world.hub.decide(
                &owner.key,
                "s",
                &json!({"approval":approval,"decision":"allow_always","verified":verified}),
            );
            world.hub.sessions.get_mut("s").unwrap().settle();
            answer
        };
        let write = json!({"path":"a","content":"b"});
        assert!(decide(&mut world, "write", write, true).is_err());
        assert!(decide(&mut world, "bash", push(), false).is_err());
        assert!(
            Rules::load(&world.hub.directory)
                .unwrap()
                .shown()
                .is_empty()
        );
        assert!(decide(&mut world, "bash", push(), true).is_ok());
        // That answer went to the same worker.
        let _ = asks(&mut world, "bash", json!({"command":"git push --force"}));

        for mode in [Mode::Ai, Mode::Confirm] {
            gate.set_mode(mode).unwrap();
            assert_eq!(asks(&mut world, "bash", push()), (Some(true), None));
            let (answer, asked) = asks(&mut world, "bash", json!({"command":"git push --force"}));
            assert_eq!(answer, None);
            assert!(asked.is_some());
        }
        let rules = json!(Rules::load(&world.hub.directory).unwrap().shown());
        assert_eq!(rules[0]["command"], "git push");
        let remove = |world: &mut World, id: &str| {
            world.hub.request(
                1,
                &owner.key,
                &json!({"id":id,"method":"rules.remove","params":{"rule":rules[0]["id"]}}),
            );
            world.answers(&owner, id).unwrap()
        };
        assert_eq!(remove(&mut world, "1")["result"], json!({}));
        assert_eq!(remove(&mut world, "2")["error"]["code"], "not_found");
        assert!(asks(&mut world, "bash", push()).1.is_some());
    }

    #[test]
    fn terminal_input_invalidates_the_active_review_and_the_rest_of_the_turn() {
        for source in ["hook", "record"] {
            let mut world = World::new(&[]);
            let (_, mut terminal) = world.waiting_session("bash");
            let live = world.hub.sessions.get_mut("s").unwrap();
            live.settle();
            live.review = review::Turn::first(&json!({"text":"run tests","aiReview":true}));
            let message = json!({"toolName":"bash","args":{"command":"cargo test"}}).to_string();
            let user = |n: u64, text: &str| {
                json!({"type":"record","record":{
                    "version":1,"id":n,"parent":null,"event":{"type":"user","content":text}
                }})
            };
            world.hub.worker_event("s", &user(1, "run tests"));
            let token = world
                .hub
                .sessions
                .get_mut("s")
                .unwrap()
                .review
                .begin(json!("reviewing"), &message)
                .unwrap()
                .0;
            if source == "hook" {
                world
                    .hub
                    .local(2, &json!({"type":"steer","path":"/s.jsonl"}));
            } else {
                world.hub.worker_event("s", &user(2, "do not run tests"));
            }
            world.hub.reviewed("s", token, Verdict::Allow);
            assert!(terminal.try_recv().is_err(), "{source}");
            let live = world.hub.sessions.get_mut("s").unwrap();
            assert_eq!(live.asked.len(), 1);
            assert!(live.review.begin(json!("later"), &message).is_none());
        }
    }

    #[test]
    fn only_an_announced_question_reaches_the_phone() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let _ = world.waiting_session("bash");
        world.hub.sessions.get_mut("s").unwrap().settle();
        let (sender, mut hook) = mpsc::unbounded_channel();
        world.hub.locals.insert(2, sender);
        let dialog = |title: &str| {
            json!({"type":"event","value":{
                "type":"extension_ui_request","id":"q","method":"select","title":title,"options":["No","Yes"]
            }})
        };
        world.hub.local(1, &dialog("t"));
        assert!(world.hub.sessions["s"].asked.is_empty());
        let ask = json!({"type":"ask","path":"/s.jsonl","title":"t",
            "request":{"toolName":"bash","args":{"command":"make"}}});
        Gate::new(&world.hub.directory, Path::new("/s.jsonl"))
            .set_mode(Mode::Auto)
            .unwrap();
        world.hub.local(2, &ask);
        assert_eq!(hook.try_recv().unwrap()["allowed"], true);
        world.hub.local(1, &dialog("t"));
        assert!(world.hub.sessions["s"].asked.is_empty());
        Gate::new(&world.hub.directory, Path::new("/s.jsonl"))
            .set_mode(Mode::Confirm)
            .unwrap();
        world.hub.local(2, &ask);
        assert_eq!(hook.try_recv().unwrap()["allowed"], false);
        world.hub.local(1, &dialog("other"));
        assert!(world.hub.sessions["s"].asked.is_empty());
        world.hub.local(1, &dialog("t"));
        assert_eq!(world.hub.sessions["s"].asked.len(), 1);
    }

    #[tokio::test]
    async fn a_phone_hears_the_battery_when_it_changed() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let full = json!({"percent":100,"plugged":true});
        world.hub.power_is(full.clone());
        world.hub.power_is(full.clone());
        assert_eq!(world.hub.power, Some(full));
        world.hub.power_is(Value::Null);
        assert_eq!(world.hub.power, Some(Value::Null));
        world.hub.request(
            1,
            &owner.key,
            &json!({"id":"h","method":"hello","params":{"protocol":1}}),
        );
        assert!(world.hub.power.is_none(), "a new connection knows nothing");
    }

    #[test]
    fn a_message_that_was_just_sent_keeps_its_process() {
        let mut world = World::new(&[]);
        let _ = world.waiting_session("bash");
        let (child, _commands) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        live.used = Instant::now() - IDLE_CHILD * 2;
        live.prompted = Some(Instant::now());
        world.hub.sweep();
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Child(_)));
    }

    #[test]
    fn a_phone_reads_the_work_of_a_bot_and_changes_nothing() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let root = world.hub.catalog.bots.clone();
        let path = bot::tests::conversation(&root, "W1");
        let say = |text: &str| {
            let mut session = pi_rs_core::Session::open(&path).unwrap();
            session
                .append_user_with_images(text.into(), Vec::new(), None)
                .unwrap();
            session.session_id().to_string()
        };
        let id = say("Fix the login\nplease");
        assert!(world.join(1, &owner));

        bot::tests::start_turn(&root, "W1");
        let listed = |world: &World| {
            sessions(&world.hub.catalog)
                .into_iter()
                .find(|known| known.id == id)
                .unwrap()
        };
        let known = listed(&world);
        assert_eq!(known.title.as_deref(), Some("Fix the login"));
        assert!(known.bot.as_ref().unwrap().running);
        // Its clone is no place for a new session.
        let folder = json!({"folder":known.folder});
        assert!(world.hub.known_folder(&folder).is_err());

        let opened = world.hub.open(1, &id, &json!({})).unwrap();
        assert_eq!(opened["session"]["state"], "running");
        assert_eq!(opened["session"]["folder_name"], "app");
        assert_eq!(
            opened["session"]["bot"],
            json!({"job":"W1","pull_request":null})
        );
        assert_eq!(opened["items"].as_array().unwrap().len(), 1);

        for (method, more) in [
            ("session.prompt", json!({"text":"go on"})),
            (
                "session.promptWithModel",
                json!({"text":"go on","provider":models::CHATGPT,"id":"m"}),
            ),
            ("session.abort", json!({})),
            ("session.model", json!({"provider":"openai","id":"m"})),
            ("session.mode", json!({"mode":"auto","verified":true})),
            ("models.list", json!({})),
        ] {
            let mut params = more;
            params["session"] = json!(id);
            let request = json!({"id":method,"method":method,"params":params});
            assert!(
                matches!(
                    world
                        .hub
                        .perform(1, &owner.key, &json!("x"), method, &request["params"]),
                    Some(Err(("invalid", _)))
                ),
                "{method}"
            );
            assert!(matches!(world.hub.sessions[&id].driver, Driver::None));
        }

        // What the worker writes reaches the phone that looks.
        let before = world.hub.sessions[&id].transcript.seq();
        let epoch = world.hub.sessions[&id].transcript.epoch().to_owned();
        say("And the logout");
        bot::tests::end_turn(&root);
        world.hub.sweep();
        let live = &world.hub.sessions[&id];
        assert_eq!(live.state(), "idle");
        let sent = live.transcript.since(&epoch, before).unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].1["item"]["text"], "And the logout");
        assert_eq!(sent[1].1["state"], "idle");
        world.hub.sweep();
        assert_eq!(world.hub.sessions[&id].transcript.seq(), before + 2);
        assert!(!listed(&world).bot.unwrap().running);

        // Nobody looks: the file is read again next time.
        world.hub.phones.clear();
        world.hub.sweep();
        assert!(world.hub.sessions.is_empty());
    }

    #[test]
    fn phones_hear_when_the_work_of_a_bot_starts_and_ends() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let root = world.hub.catalog.bots.clone();
        let mut told = || {
            let before = world.said.len();
            world.hub.follow_bots(&[]);
            world.said.len() - before
        };
        assert_eq!(told(), 0);
        bot::tests::conversation(&root, "W1");
        bot::tests::start_turn(&root, "W1");
        assert_eq!((told(), told(), told()), (0, 1, 0));
        bot::tests::end_turn(&root);
        assert_eq!((told(), told(), told()), (0, 1, 0));
    }

    #[test]
    fn a_phone_name_cannot_control_the_terminal() {
        assert_eq!(clean_label("iPhone\u{1b}[2J\n\u{202e}x"), "iPhone[2Jx");
        assert_eq!(clean_label("\u{7}"), "");
        assert_eq!(clean_label(&"a".repeat(100)).len(), 60);
    }

    #[test]
    fn only_a_message_with_text_is_sent() {
        assert_eq!(message_text(&json!({"text":" a"})), Some(" a"));
        for params in [
            json!({}),
            json!({"text":" \n"}),
            json!({"text":"a".repeat(TEXT_LIMIT + 1)}),
        ] {
            assert_eq!(message_text(&params), None);
        }
    }

    #[test]
    fn a_child_that_ends_late_does_not_end_the_next_one() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let _ = world.waiting_session("bash");
        let (child, _commands) = mpsc::unbounded_channel();
        let live = world.hub.sessions.get_mut("s").unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        live.used = Instant::now() - IDLE_CHILD * 2;
        world.hub.sweep();
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Closing));
        let prompt =
            json!({"id":"p","method":"session.prompt","params":{"session":"s","text":"hi"}});
        world.hub.request(1, &owner.key, &prompt);
        // It waits for the old process instead of starting a second one.
        assert!(matches!(world.hub.sessions["s"].driver, Driver::Closing));
        assert_eq!(world.answers(&owner, "p"), None);
        assert_eq!(world.hub.later["s"].len(), 1);
        world.hub.child("s", None);
        assert!(world.hub.later.is_empty());
    }

    /// What the app on this computer does with its file. Returns what it was
    /// answered, if it got as far as its introduction.
    fn come_from_here(world: &mut World, peer: u32, file: &Value, app: &TestPhone) -> bool {
        use base64::Engine;
        let secret = file["link"].as_str().unwrap().split("secret=").nth(1);
        let secret: [u8; 32] = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(secret.unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        while world.said.try_recv().is_ok() {}
        world
            .hub
            .relay_text(&json!({"type":"joined","peer":peer,"role":"pairing"}));
        let mut state = crate::cipher::tests::phone(&app.keys.private, None, Some(&secret));
        let mut buffer = vec![0; 1024];
        let length = state.write_message(&[], &mut buffer).unwrap();
        world.hub.frame(peer, &buffer[..length]);
        let Ok(Said::Frame { frame, .. }) = world.said.try_recv() else {
            return false;
        };
        state.read_message(&frame, &mut vec![0; 1024]).unwrap();
        let said = json!({"label":"Mac","proof":file["proof"]}).to_string();
        let length = state.write_message(said.as_bytes(), &mut buffer).unwrap();
        world.hub.frame(peer, &buffer[..length]);
        matches!(world.hub.phones.get(&peer), Some(Phone::Confirming { .. }))
    }

    #[tokio::test]
    async fn the_app_on_this_computer_comes_in_with_its_file_once() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let path = here::file(&world.hub.directory);
        let read = || -> Value { serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap() };
        world.hub.update_wanted();
        let file = read();
        let client = |id: &str, key: &str| store::Client {
            id: id.into(),
            label: "Mac".into(),
            public_key: key.into(),
            this_computer: true,
        };

        // Without the proof, the same secret opens nothing.
        let app = phone();
        let without = json!({"link":file["link"],"proof":"no"});
        assert!(!come_from_here(&mut world, 1, &without, &app));
        assert!(come_from_here(&mut world, 2, &file, &app));
        world.hub.paired_here(2, Ok(client("rhp_a", &app.key)));
        assert!(world.join(3, &app) && world.join(4, &owner));

        // The file is used up, and the next one replaces only this app.
        assert!(!come_from_here(&mut world, 5, &file, &phone()));
        let again = phone();
        assert!(come_from_here(&mut world, 6, &read(), &again));
        world.hub.paired_here(6, Ok(client("rhp_b", &again.key)));
        assert!(!world.join(7, &app));
        assert!(world.join(8, &again) && world.join(9, &owner));

        // One that left before it was let in gets no place.
        let late = phone();
        assert!(come_from_here(&mut world, 10, &read(), &late));
        world.hub.relay_text(&json!({"type":"left","peer":10}));
        world.hub.paired_here(10, Ok(client("rhp_c", &late.key)));
        assert!(!world.join(11, &late) && world.join(12, &again));

        // While a code is shown, the app still needs no answer at the terminal.
        world.hub.pairing = Some(Pairing {
            local: 1,
            secret: [7; 32],
            since: Instant::now(),
            peer: None,
        });
        world.hub.update_wanted();
        assert!(come_from_here(&mut world, 13, &read(), &phone()));
        assert!(world.hub.pairing.as_ref().unwrap().peer.is_none());
        world.hub.end_pairing(false);
        world.hub.update_wanted();

        let (held, refused) = (read(), phone());
        assert!(come_from_here(&mut world, 14, &held, &refused));
        let held = read();
        world.hub.host.as_mut().unwrap().refuses_this_computer = true;
        world.hub.update_wanted();
        assert!(!path.exists());
        world.hub.paired_here(14, Ok(client("rhp_d", &refused.key)));
        assert!(!world.join(15, &refused));
        assert!(!come_from_here(&mut world, 16, &held, &phone()));
    }

    /// A phone without a code, up to where it has shown `number`. Returns the
    /// digits that it shows, if it was let as far.
    fn ask_without_code(
        world: &mut World,
        peer: u32,
        app: &TestPhone,
        number: [u8; 32],
    ) -> Option<(Channel, String)> {
        use crate::cipher::{hex, parse_key, tests};
        world
            .hub
            .relay_text(&json!({"type":"joined","peer":peer,"role":"pairing"}));
        let mut state = tests::phone(&app.keys.private, None, Some(&[0; 32]));
        let mut buffer = vec![0; 1024];
        let length = state.write_message(br#"{"join":1}"#, &mut buffer).unwrap();
        world.hub.frame(peer, &buffer[..length]);
        let reply = world.frame_for(peer)?;
        state.read_message(&reply, &mut vec![0; 1024]).unwrap();
        let said = json!({"label":"Pixel","commit":tests::commitment(&[9; 32])}).to_string();
        let length = state.write_message(said.as_bytes(), &mut buffer).unwrap();
        world.hub.frame(peer, &buffer[..length]);
        let hash = state.get_handshake_hash().to_vec();
        let mut channel = tests::channel(state);
        let said = channel.open(&world.frame_for(peer)?).unwrap().unwrap();
        let said: Value = serde_json::from_slice(&said).unwrap();
        let own = parse_key(said["number"].as_str()?).unwrap();
        for frame in channel
            .seal(json!({"number":hex(&number)}).to_string().as_bytes())
            .unwrap()
        {
            world.hub.frame(peer, &frame);
        }
        let committed = parse_key(&tests::commitment(&number)).unwrap();
        let code = Join::new(hash, committed, own).code(&number).unwrap();
        matches!(world.hub.phones.get(&peer), Some(Phone::Confirming { .. }))
            .then_some((channel, code))
    }

    fn says_yes(world: &World, code: &str) -> Value {
        let join = world.hub.join.as_ref().unwrap();
        json!({"join":join.id,"decision":"allow","code":code,"verified":true})
    }

    #[tokio::test]
    async fn a_paired_phone_lets_another_one_in_without_a_code() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let app = phone();
        let (mut channel, code) = ask_without_code(&mut world, 2, &app, [9; 32]).unwrap();
        let event = world.hub.join_event();
        assert_eq!(event["event"]["join"]["label"], "Pixel");
        assert_eq!(event["event"]["join"]["code"], code.as_str());

        // Not without who holds the phone, and not for other digits.
        let yes = says_yes(&world, &code);
        for (name, value) in [
            ("verified", json!(false)),
            ("code", json!("000000x")),
            ("join", json!("other")),
            ("decision", json!("maybe")),
        ] {
            let mut wrong = yes.clone();
            wrong[name] = value;
            let answer = world.hub.answer_join(&owner.key, &json!("w"), &wrong);
            assert!(matches!(answer, Some(Err(_))), "{name}");
        }
        assert!(world.hub.host.as_ref().unwrap().client(&app.key).is_none());

        let ask = json!({"id":"y","method":"join.answer","params":yes});
        world.hub.request(1, &owner.key, &ask);
        // Nobody else can answer it now.
        assert!(world.hub.join_event()["event"]["join"].is_null());
        while world.said.try_recv().is_ok() {}
        let client = store::Client {
            id: "rhp_new".into(),
            label: "Pixel".into(),
            public_key: app.key.clone(),
            this_computer: false,
        };
        world.hub.join_registered("rh", 2, Ok(client));
        let said = channel.open(&world.frame_for(2).unwrap()).unwrap().unwrap();
        let said: Value = serde_json::from_slice(&said).unwrap();
        assert_eq!(said, json!({"type":"paired","label":"Mac"}));
        assert_eq!(world.answers(&owner, "y").unwrap()["result"], json!({}));
        assert!(world.join(3, &app) && world.join(4, &owner));
    }

    #[tokio::test]
    async fn a_phone_that_nobody_lets_in_gets_no_place() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let client = |app: &TestPhone| store::Client {
            id: "rhp_new".into(),
            label: "Pixel".into(),
            public_key: app.key.clone(),
            this_computer: false,
        };
        // A number that it had not committed to.
        assert!(ask_without_code(&mut world, 2, &phone(), [8; 32]).is_none());
        assert!(world.hub.join.is_none());

        // One at a time.
        let app = phone();
        let (_, code) = ask_without_code(&mut world, 3, &app, [9; 32]).unwrap();
        assert!(ask_without_code(&mut world, 4, &phone(), [9; 32]).is_none());
        assert_eq!(world.hub.join.as_ref().unwrap().peer, 3);

        // It leaves while the server is asked.
        let yes = says_yes(&world, &code);
        assert!(
            world
                .hub
                .answer_join(&owner.key, &json!("y"), &yes)
                .is_none()
        );
        world.hub.relay_text(&json!({"type":"left","peer":3}));
        world.hub.join_registered("rh", 3, Ok(client(&app)));
        assert!(world.hub.join.is_none() && !world.join(5, &app));

        // The one who said yes was removed while the server is asked.
        let (_, code) = ask_without_code(&mut world, 6, &app, [9; 32]).unwrap();
        let yes = says_yes(&world, &code);
        world.hub.answer_join(&owner.key, &json!("y"), &yes);
        let held = std::mem::take(&mut world.hub.host.as_mut().unwrap().clients);
        world.hub.join_registered("rh", 6, Ok(client(&app)));
        assert!(!world.join(7, &app));
        world.hub.host.as_mut().unwrap().clients = held;

        // Nobody answers, then a no. That was the fifth in a row.
        ask_without_code(&mut world, 8, &app, [9; 32]).unwrap();
        world.hub.join.as_mut().unwrap().since = Instant::now() - JOIN_LIFETIME * 2;
        world.hub.sweep();
        assert!(world.hub.join.is_none());
        ask_without_code(&mut world, 9, &app, [9; 32]).unwrap();
        let no = json!({"join":world.hub.join.as_ref().unwrap().id,"decision":"deny"});
        let answer = world.hub.answer_join(&owner.key, &json!("n"), &no);
        assert!(matches!(answer, Some(Ok(_))));
        assert!(ask_without_code(&mut world, 10, &app, [9; 32]).is_none());
        for failed in &mut world.hub.failed_joins {
            *failed = Instant::now() - JOINS_PAUSE * 2;
        }
        assert!(ask_without_code(&mut world, 11, &app, [9; 32]).is_some());

        // Without the relay, the phone is gone and may ask anew.
        world.hub.handle(Input::RelayDown(None, None));
        assert!(world.hub.join.is_none());
        assert!(ask_without_code(&mut world, 12, &app, [9; 32]).is_some());

        // With no paired phone there is nobody to ask.
        let mut empty = World::new(&[]);
        assert!(ask_without_code(&mut empty, 1, &app, [9; 32]).is_none());
    }

    #[test]
    fn a_yes_is_about_the_digits_on_the_screen() {
        let mut world = World::new(&[]);
        let (sender, mut screen) = mpsc::unbounded_channel();
        world.hub.locals.insert(1, sender);
        let secret = [7; 32];
        world.hub.pairing = Some(Pairing {
            local: 1,
            secret,
            since: Instant::now(),
            peer: None,
        });
        let mut shake = |peer: u32| {
            world
                .hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"pairing"}));
            let phone = phone();
            let mut state = crate::cipher::tests::phone(&phone.keys.private, None, Some(&secret));
            let mut buffer = vec![0; 1024];
            let length = state.write_message(&[], &mut buffer).unwrap();
            world.hub.frame(peer, &buffer[..length]);
            let reply = loop {
                match world.said.try_recv().unwrap() {
                    Said::Frame { frame, .. } => break frame,
                    Said::Drop { .. } => {}
                }
            };
            state.read_message(&reply, &mut vec![0; 1024]).unwrap();
            let length = state
                .write_message(br#"{"label":"iPhone"}"#, &mut buffer)
                .unwrap();
            world.hub.frame(peer, &buffer[..length]);
            let shown = screen.try_recv().unwrap();
            assert_eq!(shown["type"], "confirm");
            world
                .hub
                .relay_text(&json!({"type":"left","peer":if peer == 1 { 1 } else { 99 }}));
            let _ = screen.try_recv();
            shown["code"].as_str().unwrap().to_owned()
        };
        let first = shake(1);
        let second = shake(2);
        assert_ne!(first, second);
        // No network task starts for a stale answer: it needs a runtime.
        world
            .hub
            .local(1, &json!({"type":"confirm","accept":true,"code":first}));
        world.hub.local(1, &json!({"type":"confirm","accept":true}));
        assert!(world.hub.pairing.is_some());
    }

    #[test]
    fn unfinished_connections_are_few_and_short() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        for peer in 1..=50 {
            world
                .hub
                .relay_text(&json!({"type":"joined","peer":peer,"role":"client","key":owner.key}));
        }
        assert_eq!(world.hub.phones.len(), MOST_SHAKING);
        for phone in world.hub.phones.values_mut() {
            if let Phone::Shaking { since, .. } = phone {
                *since = Instant::now() - SHAKING_LIFETIME * 2;
            }
        }
        world.hub.sweep();
        assert!(world.hub.phones.is_empty());
    }

    #[test]
    fn commands_and_foreign_ids_are_refused() {
        for text in ["/deploy", " /plan now", "/a"] {
            assert!(names_a_command(text), "{text}");
        }
        for text in ["/Users/me/a.rs is wrong", "/skill:review", "a /b", "/ x"] {
            assert!(!names_a_command(text), "{text}");
        }
        assert!(valid_id("rh_", &format!("rh_{}", "a1".repeat(13))));
        // As the server names a phone.
        assert!(valid_id("rhp_", "rhp_01mapprv0a7x1v2cm94f62nyaf"));
        for id in [
            "rh_x&key=1&secret=2",
            "rh_",
            "\u{1b}[2J",
            &format!("rh_{}", "A".repeat(26)),
        ] {
            assert!(!valid_id("rh_", id), "{id}");
        }
    }

    #[test]
    fn the_pi_beside_this_program_comes_first() {
        let folder = tempfile::tempdir().unwrap();
        let program = folder.path().join("pi-remote");
        assert_eq!(beside(Some(&program)), PathBuf::from("pi"));
        std::fs::write(folder.path().join("pi"), "").unwrap();
        assert_eq!(beside(Some(&program)), folder.path().join("pi"));
    }

    fn change(
        world: &mut World,
        phone: &TestPhone,
        request: &str,
        method: &str,
        mut params: Value,
        session: &str,
    ) -> Value {
        params["session"] = json!(session);
        world.hub.request(
            1,
            &phone.key,
            &json!({"id":request,"method":method,"params":params}),
        );
        world.answers(phone, request).unwrap_or_default()
    }

    /// A stored session that nothing has open.
    fn stored(world: &mut World) -> (String, PathBuf) {
        let path = world.session_file();
        let live = Live::load(&path).unwrap();
        let id = live.id.clone();
        world.hub.sessions.insert(id.clone(), live);
        (id, path)
    }

    #[test]
    fn an_archived_session_comes_back_by_hand_or_once_it_was_continued() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (id, path) = stored(&mut world);
        let held = |world: &World| {
            store::Archive::load(&world.hub.directory)
                .unwrap()
                .holds(&world.hub.sessions[&id].summary())
        };
        let archive = |world: &mut World, request: &str, archived: Value| {
            change(
                world,
                &owner,
                request,
                "session.archive",
                json!({"archived":archived}),
                &id,
            )
        };
        assert_eq!(
            archive(&mut world, "0", Value::Null)["error"]["code"],
            "invalid"
        );
        assert_eq!(archive(&mut world, "1", json!(true))["result"], json!({}));
        assert!(held(&world));
        assert!(path.exists());
        assert_eq!(archive(&mut world, "2", json!(false))["result"], json!({}));
        assert!(!held(&world));
        archive(&mut world, "3", json!(true));
        world.hub.sessions.get_mut(&id).unwrap().running = true;
        assert!(!held(&world));
        assert_eq!(
            archive(&mut world, "4", json!(true))["error"]["code"],
            "busy"
        );
        world.hub.sessions.get_mut(&id).unwrap().running = false;
        assert!(held(&world));
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(5))
            .unwrap();
        assert!(!held(&world));
    }

    #[test]
    fn deleting_removes_the_conversation_and_nothing_of_its_folder() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (id, path) = stored(&mut world);
        let work = path.with_file_name("main.rs");
        std::fs::write(&work, "fn main() {}").unwrap();
        let gate = Gate::new(&world.hub.directory, &path);
        gate.set_mode(Mode::Auto).unwrap();
        change(
            &mut world,
            &owner,
            "a",
            "session.archive",
            json!({"archived":true}),
            &id,
        );

        // A pi without this extension works on it.
        let other = pi_rs_core::Session::open_existing(&path).unwrap();
        let answer = change(&mut world, &owner, "1", "session.delete", json!({}), &id);
        assert_eq!(answer["error"]["code"], "busy");
        drop(other);
        world.hub.sessions.get_mut(&id).unwrap().driver = Driver::Terminal(1);
        let answer = change(&mut world, &owner, "2", "session.delete", json!({}), &id);
        assert_eq!(answer["error"]["code"], "busy");
        assert!(path.exists());

        world.hub.sessions.get_mut(&id).unwrap().driver = Driver::None;
        let answer = change(&mut world, &owner, "3", "session.delete", json!({}), &id);
        assert_eq!(answer["result"], json!({}));
        assert!(!path.exists());
        assert!(work.exists());
        assert!(!world.hub.sessions.contains_key(&id));
        assert_eq!(gate.mode(), Mode::Ai);
        let kept = std::fs::read_to_string(world.hub.directory.join("archive.json")).unwrap();
        assert_eq!(kept, "{}");
    }

    #[test]
    fn a_session_is_deleted_only_after_its_idle_child_ended() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (id, _child) = world.child_session();
        let path = world.hub.sessions[&id].path.clone();
        change(&mut world, &owner, "1", "session.delete", json!({}), &id);
        assert_eq!(world.answers(&owner, "1"), None);
        assert!(path.exists());
        world.hub.child(&id, None);
        assert_eq!(world.answers(&owner, "1").unwrap()["result"], json!({}));
        assert!(!path.exists());
    }

    #[test]
    fn the_work_of_a_bot_can_be_archived_but_not_deleted() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let (id, path) = stored(&mut world);
        world.hub.sessions.get_mut(&id).unwrap().bot = Some(Bot::default());
        let answer = change(&mut world, &owner, "1", "session.delete", json!({}), &id);
        assert_eq!(answer["error"]["code"], "invalid");
        assert!(path.exists());
        let answer = change(
            &mut world,
            &owner,
            "2",
            "session.archive",
            json!({"archived":true}),
            &id,
        );
        assert_eq!(answer["result"], json!({}));
    }

    impl World {
        /// Run until the condition holds, as `serve` would.
        async fn until(&mut self, what: &str, holds: impl Fn(&Hub) -> bool) {
            let end = Instant::now() + Duration::from_secs(90);
            while !holds(&self.hub) {
                assert!(Instant::now() < end, "{what}");
                if let Ok(Some(input)) =
                    tokio::time::timeout(Duration::from_millis(500), self._inputs.recv()).await
                {
                    self.hub.handle(input);
                } else {
                    self.hub.sweep();
                }
            }
        }

        async fn asks(
            &mut self,
            owner: &TestPhone,
            id: &str,
            method: &str,
            params: Value,
        ) -> Value {
            self.hub.request(
                1,
                &owner.key,
                &json!({"id":id,"method":method,"params":params}),
            );
            let key = owner.key.clone();
            self.until(method, |hub| {
                hub.replies[&key]
                    .answers
                    .get(id)
                    .is_some_and(Option::is_some)
            })
            .await;
            self.answers(owner, id).unwrap()
        }
    }

    /// Uses the owner's Claude plan for a few very short turns.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a signed-in Claude Code"]
    async fn real_claude_works_for_a_phone() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let folder = world._directory.path().canonicalize().unwrap().join("work");
        std::fs::create_dir(&folder).unwrap();
        world.hub.programs.claude = claude::program();
        world.hub.catalog.roots.claude = claude::root();
        // The phone only offers folders with a conversation.
        let id = uuid::Uuid::new_v4().to_string();
        let projects = claude::root()
            .join("projects")
            .join(format!("-pi-remote-test-{id}"));
        std::fs::create_dir_all(&projects).unwrap();
        let earlier = projects.join(format!("{id}.jsonl"));
        std::fs::write(
            &earlier,
            format!(
                "{}\n",
                json!({"type":"user","uuid":"a","parentUuid":null,"cwd":folder,
                    "entrypoint":"cli","message":{"role":"user","content":"Earlier"}})
            ),
        )
        .unwrap();
        let rows = claude::models(&claude::program().unwrap(), &folder)
            .await
            .unwrap();
        eprintln!("{rows:?}");
        assert!(rows.iter().any(|row| row["id"] == "haiku"));

        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({
                    "folder":folder,"provider":claude::PROVIDER,"id":"haiku","aiReview":true,
                    "mode":"confirm",
                    "text":"Use the Write tool to create a.txt with the text hello. Then say done."
                }),
            )
            .await;
        eprintln!("{answer}");
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        world
            .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
            .await;
        let asked = world.hub.sessions[&session].asked.values().next().unwrap();
        eprintln!("{}", asked.shown);
        assert!(asked.file_change && asked.shown["diff"].is_string());
        assert!(!folder.join("a.txt").exists());
        let approval = asked.shown["id"].clone();
        let answer = world
            .asks(
                &owner,
                "2",
                "approval.answer",
                json!({
                    "session":session,"approval":approval,"decision":"allow_once","verified":true
                }),
            )
            .await;
        assert!(answer["error"].is_null(), "{answer}");
        world
            .until("first turn", |hub| !hub.sessions[&session].busy())
            .await;
        assert!(folder.join("a.txt").exists());
        let live = world.hub.sessions.get_mut(&session).unwrap();
        live.transcript.flush();
        let shown = live.transcript.snapshot();
        eprintln!("{shown:#?}");

        // It ends by itself, and the next message continues the conversation.
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&session].driver, Driver::None)
            })
            .await;
        let path = world.hub.sessions[&session].path.clone();
        assert!(path.is_file());
        let kinds = |items: &[Value]| {
            items
                .iter()
                .map(|item| {
                    (
                        item["kind"].clone(),
                        item["text"].clone(),
                        item["title"].clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let stored = Live::load_agent(Agent::Claude, &path).unwrap();
        assert_eq!(kinds(&stored.transcript.snapshot()), kinds(&shown));
        world.hub.sessions.get_mut(&session).unwrap().used = Instant::now();
        world
            .asks(
                &owner,
                "3",
                "session.prompt",
                json!({
                    "session":session,"aiReview":true,
                    "text":"Which file did you create? Answer with its name only."
                }),
            )
            .await;
        world
            .until("second turn", |hub| !hub.sessions[&session].busy())
            .await;
        let live = world.hub.sessions.get_mut(&session).unwrap();
        live.transcript.flush();
        let last = live.transcript.snapshot().last().unwrap().clone();
        eprintln!("{last}");
        assert!(last["text"].as_str().unwrap().contains("a.txt"));

        // A long answer can be stopped.
        world
            .asks(&owner, "4", "session.prompt", json!({
                "session":session,"aiReview":true,"text":"Without any tool, write a story of 3000 words about a lighthouse."
            }))
            .await;
        world
            .until("text", |hub| hub.sessions[&session].transcript.has_unsent())
            .await;
        world
            .asks(&owner, "5", "session.abort", json!({"session":session}))
            .await;
        world
            .until("the stop", |hub| !hub.sessions[&session].busy())
            .await;
        let listed: Vec<_> = sessions(&world.hub.catalog)
            .into_iter()
            .filter(|known| known.folder == folder)
            .collect();
        eprintln!("listed: {}", listed.len());
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&session].driver, Driver::None)
            })
            .await;
        let answer = world
            .asks(&owner, "6", "session.delete", json!({"session":session}))
            .await;
        assert!(answer["error"].is_null(), "{answer}");
        assert!(!path.exists());
        std::fs::remove_file(earlier).unwrap();
        std::fs::remove_dir(projects).unwrap();
        // Claude Code may have made an empty one in there.
        let project = path.parent().unwrap();
        let _ = std::fs::remove_dir(project.join("memory"));
        let _ = std::fs::remove_dir(project);
    }

    /// A Claude Code that answers without a model: it asks before it writes.
    const FAKE_CLAUDE: &str = r#"#!/bin/sh
if [ "$1" = auth ]; then echo '{"loggedIn":true}'; exit; fi
echo "$*" >> "$(dirname "$0")/args"
while read -r line; do
  case "$line" in
    *'"initialize"'*)
      id=$(echo "$line" | sed 's/.*"request_id":"\([a-z]*\)".*/\1/')
      echo '{"type":"control_response","response":{"subtype":"success","request_id":"'$id'","response":{"models":[{"value":"opus","displayName":"Opus"}]}}}';;
    *'"type":"user"'*)
      echo '{"type":"system","subtype":"init"}'
      echo '{"type":"assistant","message":{"model":"m","content":[{"type":"tool_use","id":"t","name":"Write","input":{"file_path":"a.txt","content":"x"}}]}}'
      echo '{"type":"control_request","request_id":"w","request":{"subtype":"can_use_tool","tool_name":"Write","tool_use_id":"t","input":{"file_path":"a.txt","content":"x"}}}';;
    *'"allow"'*)
      echo '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t","content":"written"}]}}'
      echo '{"type":"assistant","message":{"model":"m","content":[{"type":"text","text":"Done"}]}}'
      echo '{"type":"result","is_error":false}';;
  esac
done
"#;

    /// A hub with that program and one stored conversation.
    fn with_claude(owner: &TestPhone) -> (World, PathBuf, String) {
        use std::os::unix::fs::PermissionsExt;
        let mut world = World::new(&[owner]);
        assert!(world.join(1, owner));
        let base = world._directory.path().canonicalize().unwrap();
        let program = base.join("claude");
        std::fs::write(&program, FAKE_CLAUDE).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (folder, config) = (base.join("work"), base.join("config"));
        std::fs::create_dir(&folder).unwrap();
        std::fs::create_dir_all(config.join("projects/p")).unwrap();
        std::fs::create_dir_all(config.join("sessions")).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        std::fs::write(
            config.join(format!("projects/p/{id}.jsonl")),
            format!(
                "{}\n{}\n",
                json!({"type":"user","uuid":"a","parentUuid":null,"cwd":folder,
                    "entrypoint":"cli","message":{"content":"Earlier"}}),
                json!({"type":"assistant","uuid":"b","parentUuid":"a","message":{
                    "model":"claude-x","content":[{"type":"text","text":"Yes"}]}})
            ),
        )
        .unwrap();
        world.hub.programs.claude = Some(program);
        world.hub.catalog.roots.claude = config;
        (world, folder, id)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_starts_claude_code_and_allows_what_it_does() {
        let owner = phone();
        let (mut world, folder, _) = with_claude(&owner);
        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({"folder":folder,"provider":claude::PROVIDER,"id":"opus",
                    "aiReview":true,"mode":"confirm","text":"Write it"}),
            )
            .await;
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        world
            .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
            .await;
        let live = &world.hub.sessions[&session];
        assert_eq!(live.summary()["agent"], claude::PROVIDER);
        let asked = live.asked.values().next().unwrap().shown.clone();
        assert!(asked["diff"].as_str().unwrap().contains("+x"));
        assert_eq!(asked["can_allow_session"], true);
        world
            .asks(
                &owner,
                "2",
                "approval.answer",
                json!({"session":session,"approval":asked["id"],
                    "decision":"allow_once","verified":true}),
            )
            .await;
        world
            .until("the end", |hub| !hub.sessions[&session].busy())
            .await;
        let items = world.hub.sessions[&session].transcript.snapshot();
        let kinds: Vec<_> = items.iter().map(|item| item["kind"].clone()).collect();
        assert_eq!(kinds, ["user", "tool", "assistant"]);
        assert_eq!(items[1]["status"], "done");
        let args = std::fs::read_to_string(world._directory.path().join("args")).unwrap();
        assert!(args.contains(&format!("--session-id={session}")) && args.contains("--model=opus"));
        assert!(args.contains("--permission-mode=default"));
        // Nobody answered the trust question for this folder.
        assert!(args.contains("--setting-sources=user"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_adds_a_folder_and_starts_a_session_there() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let folder = world._directory.path().canonicalize().unwrap().join("work");
        std::fs::create_dir(&folder).unwrap();
        // No conversation used it yet, so the Mac does not offer it.
        assert_eq!(
            world
                .hub
                .known_folder(&json!({"folder":folder}))
                .unwrap_err()
                .0,
            "not_found"
        );

        let listing = world
            .asks(
                &owner,
                "browse",
                "folders.browse",
                json!({"path": world._directory.path()}),
            )
            .await;
        assert_eq!(
            listing["result"]["path"],
            json!(world._directory.path().canonicalize().unwrap())
        );
        assert!(
            listing["result"]["folders"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["name"] == "work")
        );
        assert_eq!(listing["result"]["truncated"], false);
        let relative = world
            .asks(&owner, "rel", "folders.browse", json!({"path": "work"}))
            .await;
        assert_eq!(relative["error"]["code"], "invalid");

        let answer = world
            .asks(&owner, "add", "folders.add", json!({"folder":folder}))
            .await;
        assert_eq!(answer["result"]["folders"][0]["path"], json!(folder));
        assert!(world.hub.known_folder(&json!({"folder":folder})).is_ok());
        // The folder stays for the next process.
        let saved = store::Folders::load(&world.hub.directory).unwrap();
        assert!(saved.contains(&folder));

        let hello = json!({"id":"hello","method":"hello","params":{"protocol":1}});
        world.hub.request(1, &owner.key, &hello);
        let offered = loop {
            match world._inputs.recv().await.unwrap() {
                Input::Finished { id, answer, .. } if id == "hello" => {
                    break answer.unwrap();
                }
                other => world.hub.handle(other),
            }
        };
        assert_eq!(offered["folders"][0]["path"], json!(folder));
        assert_eq!(offered["folder_add"], true);
        assert_eq!(offered["folder_browse"], true);

        let root = world
            .asks(&owner, "root", "folders.add", json!({"folder":"/"}))
            .await;
        assert_eq!(root["error"]["code"], "invalid");
    }

    /// What `hello` says about a new worktree for the first folder.
    async fn offered(world: &mut World, owner: &TestPhone) -> Value {
        let hello = json!({"id":"hello","method":"hello","params":{"protocol":1}});
        world.hub.request(1, &owner.key, &hello);
        loop {
            let input = world._inputs.recv().await.unwrap();
            if let Input::Finished { id, answer, .. } = input
                && id == "hello"
            {
                return answer.unwrap()["folders"][0]["new_worktree"].clone();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_starts_a_session_in_a_new_worktree() {
        let owner = phone();
        let (mut world, folder, _) = with_claude(&owner);
        let create = |folder: &Path| {
            json!({"folder":folder,"provider":claude::PROVIDER,"id":"opus","worktree":true,
                "aiReview":true,"mode":"confirm","text":"Write it"})
        };
        let method = "session.createWithModel";
        assert!(offered(&mut world, &owner).await.is_null());
        let answer = world.asks(&owner, "1", method, create(&folder)).await;
        assert_eq!(
            answer["error"]["message"],
            "this folder has no Git repository"
        );

        let app = crate::worktree::tests::clone(folder.parent().unwrap());
        std::fs::remove_dir(&folder).unwrap();
        std::fs::rename(app, &folder).unwrap();
        let made =
            || std::fs::read_dir(folder.join(".claude/worktrees")).map_or(0, Iterator::count);
        assert_eq!(offered(&mut world, &owner).await, true);

        // One that could not start leaves nothing behind but the ignore file.
        let program = world.hub.programs.claude.clone().unwrap();
        let works = std::fs::read(&program).unwrap();
        std::fs::write(&program, "#!/bin/sh\necho 'No disk' >&2\n").unwrap();
        let answer = world.asks(&owner, "2", method, create(&folder)).await;
        assert!(
            answer["error"]["message"]
                .as_str()
                .unwrap()
                .contains("No disk")
        );
        world
            .until("the end of the worktree", |_| made() == 1)
            .await;

        std::fs::write(&program, works).unwrap();
        let answer = world.asks(&owner, "3", method, create(&folder)).await;
        let session = answer["result"]["session"].as_str().unwrap();
        let live = &world.hub.sessions[session];
        assert!(live.folder.starts_with(folder.join(".claude/worktrees")));
        assert_eq!(live.summary()["worktree"], true);
        let text = std::fs::read_to_string(live.folder.join("src/a.txt")).unwrap();
        assert_eq!(text, "new");
        assert_eq!(made(), 2);
    }

    /// Opening a long conversation on a busy computer can outlast every other
    /// wait. The message that it is opened for is not lost meanwhile.
    #[test]
    fn a_child_that_has_not_answered_yet_is_not_idle() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        let (child, mut heard) = mpsc::unbounded_channel();
        let _ = world.waiting_session("bash");
        let id = "s".to_owned();
        let live = world.hub.sessions.get_mut(&id).unwrap();
        live.settle();
        live.driver = Driver::Child(child);
        world.hub.ask_child(
            &id,
            Some((&owner.key, &json!("p"))),
            json!({"type":"prompt","message":"hi"}),
        );
        let long_ago = Instant::now() - IDLE_CHILD * 3;
        let live = world.hub.sessions.get_mut(&id).unwrap();
        (live.used, live.unanswered) = (long_ago, Some(long_ago));
        world.hub.sweep();
        assert!(matches!(world.hub.sessions[&id].driver, Driver::Child(_)));
        // Between the answer and the start of the run it is at work, too.
        let asked = heard.try_recv().unwrap();
        world.hub.child(
            &id,
            Some(json!({"type":"response","id":asked["id"],"success":true,"data":{}})),
        );
        assert!(world.hub.sessions[&id].busy());
        for kind in ["agent_start", "agent_settled"] {
            world.hub.child(&id, Some(json!({"type":kind})));
        }
        let live = world.hub.sessions.get_mut(&id).unwrap();
        assert!(!live.busy());
        live.used = long_ago;
        world.hub.sweep();
        assert!(matches!(world.hub.sessions[&id].driver, Driver::Closing));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_start_is_not_idle() {
        let owner = phone();
        let (mut world, folder, _) = with_claude(&owner);
        let program = world.hub.programs.claude.clone().unwrap();
        std::fs::write(&program, "#!/bin/sh\necho '{\"type\":\"note\"}'\nread -r line\necho 'No disk' >&2\nread -r line\n").unwrap();
        world.hub.request(1, &owner.key, &json!({"id":"1","method":"session.createWithModel",
            "params":{"folder":folder,"provider":claude::PROVIDER,"id":"opus","aiReview":true,"text":"Hi"}}));
        let id = world.hub.starting.keys().next().unwrap().clone();
        let live = world.hub.sessions.get_mut(&id).unwrap();
        live.prompted = None;
        live.used = Instant::now() - IDLE_CHILD * 3;
        world.hub.sweep();
        assert!(matches!(world.hub.sessions[&id].driver, Driver::Child(_)));
        world.hub.sessions.get_mut(&id).unwrap().used = Instant::now() - STARTING_CHILD * 2;
        world.until("the end", |hub| hub.starting.is_empty()).await;
        // What it printed before its first answer does not hide the reason.
        let answer = world.answers(&owner, "1").unwrap();
        assert_eq!(answer["error"]["message"], "it did not start: No disk");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_conversation_of_claude_code_continues_unless_the_computer_has_it() {
        let owner = phone();
        let (mut world, _, id) = with_claude(&owner);
        let known = sessions(&world.hub.catalog);
        let known = known.iter().find(|known| known.id == id).unwrap();
        assert!(known.agent == Some(Agent::Claude) && known.title.as_deref() == Some("Earlier"));
        let note = world.hub.catalog.roots.claude.join("sessions/1.json");
        std::fs::write(
            &note,
            json!({"pid":std::process::id(),"sessionId":id,"status":"idle"}).to_string(),
        )
        .unwrap();
        let prompt = json!({"session":id,"text":"More","aiReview":true});
        let refused = world
            .asks(&owner, "1", "session.prompt", prompt.clone())
            .await;
        assert_eq!(refused["error"]["message"], Agent::Claude.open());
        let refused = world
            .asks(&owner, "2", "session.delete", json!({"session":id}))
            .await;
        assert_eq!(refused["error"]["code"], "busy");
        // pi cannot take over what Claude Code said.
        let refused = world
            .asks(
                &owner,
                "3",
                "session.model",
                json!({"session":id,"provider":"openai","id":"x"}),
            )
            .await;
        assert_eq!(refused["error"]["code"], "invalid");
        // A phone that can follow goes on in a copy, once the turn is over.
        let mut follows = prompt.clone();
        follows["fork"] = json!(true);
        for status in ["busy", "waiting"] {
            let state = json!({"pid":std::process::id(),"sessionId":id,"status":status});
            std::fs::write(&note, state.to_string()).unwrap();
            let refused = world
                .asks(&owner, status, "session.prompt", follows.clone())
                .await;
            assert_eq!(refused["error"]["code"], "busy");
        }
        let state = json!({"pid":std::process::id(),"sessionId":id,"status":"idle"});
        std::fs::write(&note, state.to_string()).unwrap();
        let path = world.hub.sessions[&id].path.clone();
        let before = std::fs::read(&path).unwrap();
        let gate = world.hub.sessions[&id].gate(&world.hub.directory);
        gate.set_mode(Mode::Confirm).unwrap();
        let gone_on = world.asks(&owner, "fork", "session.prompt", follows).await;
        let copy = gone_on["result"]["session"].as_str().unwrap().to_owned();
        assert_ne!(copy, id, "{gone_on}");
        let live = &world.hub.sessions[&copy];
        assert_eq!(live.summary()["title"], "Earlier（続き）");
        assert!(live.gate(&world.hub.directory).mode() == Mode::Confirm);
        let shown = live.transcript.snapshot();
        let kinds: Vec<_> = shown.iter().map(|item| item["kind"].clone()).collect();
        assert_eq!(kinds[..3], ["user", "assistant", "notice"]);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(matches!(world.hub.sessions[&id].driver, Driver::None));
        let args = std::fs::read_to_string(world._directory.path().join("args")).unwrap();
        for part in [
            &format!("--resume={id} --fork-session --session-id={copy}"),
            "--name=Earlier（続き）",
            "--model=claude-x",
        ] {
            assert!(args.contains(part), "{args}");
        }

        std::fs::remove_file(note).unwrap();
        let taken = world.asks(&owner, "4", "session.prompt", prompt).await;
        assert!(taken["error"].is_null(), "{taken}");
        let args = std::fs::read_to_string(world._directory.path().join("args")).unwrap();
        assert!(args.contains(&format!("--resume={id}")) && args.contains("--model=claude-x"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_that_comes_back_sees_what_was_said_at_the_computer() {
        use std::io::Write;
        let owner = phone();
        let (mut world, _, id) = with_claude(&owner);
        world.hub.open(1, &id, &json!({})).unwrap();
        world.hub.request(
            1,
            &owner.key,
            &json!({"id":"c","method":"session.close","params":{"session":id}}),
        );
        let path = world.hub.sessions[&id].path.clone();
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        for line in [
            json!({"type":"user","uuid":"c","parentUuid":"b","message":{"content":"Next"}}),
            json!({"type":"assistant","uuid":"d","parentUuid":"c","message":{
                "id":"m9","model":"claude-y","content":[{"type":"text","text":"Yes"}]}}),
        ] {
            writeln!(file, "{line}").unwrap();
        }
        let prompt = json!({"session":id,"text":"More","aiReview":true});
        let taken = world.asks(&owner, "1", "session.prompt", prompt).await;
        assert!(taken["error"].is_null(), "{taken}");
        let args = std::fs::read_to_string(world._directory.path().join("args")).unwrap();
        assert!(args.contains("--model=claude-y"), "{args}");
        let items = world.hub.sessions[&id].transcript.snapshot();
        let said: Vec<_> = items
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect();
        assert!(
            said.windows(2).any(|pair| pair == ["Next", "Yes"]),
            "{said:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_sees_what_is_typed_into_claude_code_at_the_computer() {
        use std::io::Write;
        let owner = phone();
        let (mut world, _, id) = with_claude(&owner);
        world.hub.open(1, &id, &json!({})).unwrap();
        let path = world.hub.sessions[&id].path.clone();
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        writeln!(
            file,
            "{}",
            json!({"type":"user","uuid":"c","parentUuid":"b","message":{"content":"Next"}})
        )
        .unwrap();
        world.hub.sweep();
        let items = world.hub.sessions[&id].transcript.snapshot();
        assert_eq!(items.last().unwrap()["text"], "Next");
        assert_eq!(items.len(), 3);
    }

    /// Uses the owner's Codex plan for a few very short turns.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a signed-in Codex"]
    async fn real_codex_works_for_a_phone() {
        works_for_a_phone(Agent::Codex, "luna", "Use apply_patch to create").await;
    }

    /// Uses the owner's Antigravity plan for a few very short turns.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a signed-in Antigravity"]
    async fn real_antigravity_works_for_a_phone() {
        works_for_a_phone(Agent::Antigravity, "low", "Use write_file to create").await;
    }

    /// Everything that a phone does with an agent that names its conversations.
    /// `small` is part of the name of a model that is enough for it.
    async fn works_for_a_phone(agent: Agent, small: &str, create: &str) {
        /// Allow what it asks until the turn is over.
        async fn allow(
            world: &mut World,
            owner: &TestPhone,
            session: &str,
            id: &str,
        ) -> Vec<Value> {
            let mut allowed = Vec::new();
            loop {
                world
                    .until("a question or the end", |hub| {
                        let live = &hub.sessions[session];
                        !live.asked.is_empty() || !live.busy()
                    })
                    .await;
                let Some(asked) = world.hub.sessions[session].asked.values().next() else {
                    return allowed;
                };
                let shown = asked.shown.clone();
                eprintln!("{shown}");
                let answer = world
                    .asks(
                        owner,
                        &format!("{id}-{}", allowed.len()),
                        "approval.answer",
                        json!({"session":session,"approval":shown["id"],
                            "decision":"allow_once","verified":true}),
                    )
                    .await;
                assert!(answer["error"].is_null(), "{answer}");
                allowed.push(shown);
            }
        }

        let owner = phone();
        let mut world = World::new(&[&owner]);
        assert!(world.join(1, &owner));
        let base = world._directory.path().canonicalize().unwrap();
        let folder = base.join("work");
        std::fs::create_dir(&folder).unwrap();
        let programs = Programs::installed();
        world.hub.programs = programs.clone();
        world.hub.catalog.roots = agent::Roots::usual();
        world.hub.catalog.roots.antigravity.gate = base.join("gate");
        // The phone only offers folders with a conversation. This one is not
        // among the owner's.
        let projects = base.join("claude/projects/-work");
        std::fs::create_dir_all(&projects).unwrap();
        std::fs::write(
            projects.join(format!("{}.jsonl", uuid::Uuid::new_v4())),
            format!(
                "{}\n",
                json!({"type":"user","uuid":"a","parentUuid":null,"cwd":folder,
                    "entrypoint":"cli","message":{"role":"user","content":"Earlier"}})
            ),
        )
        .unwrap();
        world.hub.catalog.roots.claude = base.join("claude");
        let rows = programs.models(agent, &folder).await.unwrap();
        eprintln!("{rows:?}");
        let model = rows
            .iter()
            .find(|row| row["id"].as_str().unwrap().contains(small))
            .unwrap_or(&rows[0])["id"]
            .clone();

        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({
                    "folder":folder,"provider":agent.provider(),"id":model,"aiReview":true,
                    "mode":"confirm",
                    "text":format!("{create} a.txt with the text hello. Then say done.")
                }),
            )
            .await;
        eprintln!("{answer}");
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        world
            .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
            .await;
        assert!(!folder.join("a.txt").exists());
        // Another program would see that this conversation is in use.
        let roots = world.hub.catalog.roots.clone();
        assert!(roots.open().has(agent, &session));
        let allowed = allow(&mut world, &owner, &session, "a").await;
        assert!(allowed.iter().any(|shown| shown["diff"].is_string()));
        assert!(folder.join("a.txt").exists());

        // A small model may take the refusal of Codex's sandbox for an answer.
        let hint = match agent {
            Agent::Codex => ", and request approval, because the sandbox is read-only",
            _ => "",
        };
        world
            .asks(
                &owner,
                "2",
                "session.prompt",
                json!({"session":session,"aiReview":true,
                    "text":format!("Run this shell command{hint}: touch b.txt")}),
            )
            .await;
        assert!(!allow(&mut world, &owner, &session, "b").await.is_empty());
        assert!(folder.join("b.txt").exists());
        let live = world.hub.sessions.get_mut(&session).unwrap();
        live.transcript.flush();
        let shown = live.transcript.snapshot();
        eprintln!("{shown:#?}");

        // It ends by itself, and the next message continues the conversation.
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&session].driver, Driver::None)
            })
            .await;
        assert!(!roots.open().has(agent, &session));
        let path = world.hub.sessions[&session].path.clone();
        assert!(path.is_file());
        let kinds = |items: &[Value]| {
            items
                .iter()
                .map(|item| {
                    (
                        item["kind"].clone(),
                        item["title"].clone(),
                        item["text"].clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let stored = Live::load_agent(agent, &path).unwrap();
        assert_eq!(kinds(&stored.transcript.snapshot()), kinds(&shown));
        world.hub.sessions.get_mut(&session).unwrap().used = Instant::now();
        world
            .asks(
                &owner,
                "3",
                "session.prompt",
                json!({"session":session,"aiReview":true,
                    "text":"Which file did you create first? Answer with its name only."}),
            )
            .await;
        allow(&mut world, &owner, &session, "c").await;
        let live = world.hub.sessions.get_mut(&session).unwrap();
        live.transcript.flush();
        let last = live.transcript.snapshot().last().unwrap().clone();
        assert!(last["text"].as_str().unwrap().contains("a.txt"), "{last}");

        // A long answer can be stopped.
        world
            .asks(
                &owner,
                "4",
                "session.prompt",
                json!({"session":session,"aiReview":true,
                    "text":"Without any tool, write a story of 3000 words about a lighthouse."}),
            )
            .await;
        world
            .until("text", |hub| hub.sessions[&session].transcript.has_unsent())
            .await;
        world
            .asks(&owner, "5", "session.abort", json!({"session":session}))
            .await;
        world
            .until("the stop", |hub| !hub.sessions[&session].busy())
            .await;
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&session].driver, Driver::None)
            })
            .await;
        let answer = world
            .asks(&owner, "6", "session.delete", json!({"session":session}))
            .await;
        assert!(answer["error"].is_null(), "{answer}");
        assert!(world.hub.catalog.roots.locate(agent, &session).is_none());
    }

    /// An Antigravity that answers without a model: it runs one command.
    const FAKE_AGY: &str = r#"#!/bin/sh
here=$(dirname "$0")
echo "$*" >> "$here/agy-args"
case "$1" in
  conversations) rm "$here/agy-home/conversations/$4.db"; exit;;
  models) printf 'Fetching available models...\ngemini-x   Gemini X\n'; exit;;
esac
session=00000000-0000-4000-8000-000000000002
answer() { printf '%s\n' '{"jsonrpc":"2.0","id":'"$id"',"result":'"$1"'}'; }
update() { printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'$session'","update":'"$1"'}}'; }
call='"name":"run_command","args":{"CommandLine":"touch x","WaitMsBeforeAsync":500,"toolSummary":"T"}'
hook() { printf '%s\n' '{"hookEventName":"'$1'","toolCall":{"id":"c",'"$call"'}}' | "$(cat "$here/hook")" antigravity-hook; }
while read -r line; do
  printf '%s\n' "$line" >> "$here/agy-heard"
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9]*\),"method".*/\1/p')
  case "$line" in
    *'"method":"initialize"'*) answer '{"protocolVersion":1}';;
    *'"method":"session/new"'*) answer '{"sessionId":"'$session'","models":{"currentModelId":"gemini-x"}}';;
    *'"method":"session/resume"'*)
      session=$(printf '%s\n' "$line" | sed 's/.*"sessionId":"\([^"]*\)".*/\1/')
      answer '{"models":{"currentModelId":"gemini-x"}}';;
    *'"method":"session/prompt"'*)
      [ -e "$here/unguarded" ] || hook PreInvocation > /dev/null
      update '{"sessionUpdate":"tool_call","toolCallId":"c",'"$call"',"status":"in_progress"}'
      [ -e "$here/unguarded" ] && continue
      case "$(hook PreToolUse)" in
        *auto_approve*) touch x
          update '{"sessionUpdate":"tool_call_update","toolCallId":"c",'"$call"',"status":"completed","rawOutput":{"output":"Command exited with code 0.\n\nNo output from the command.","exit_code":0}}';;
        *) update '{"sessionUpdate":"tool_call_update","toolCallId":"c",'"$call"',"status":"failed","rawOutput":"denied"}';;
      esac
      update '{"sessionUpdate":"agent_message_chunk","messageId":"s","content":{"type":"text","text":"Done"}}'
      answer '{"stopReason":"end_turn"}';;
    *) [ -z "$id" ] || answer '{}';;
  esac
done
"#;

    /// A hub with that program and one stored conversation.
    fn with_agy(owner: &TestPhone) -> (World, PathBuf, String) {
        use std::os::unix::fs::PermissionsExt;
        let mut world = World::new(&[owner]);
        assert!(world.join(1, owner));
        let base = world._directory.path().canonicalize().unwrap();
        let program = base.join("agy");
        std::fs::write(&program, FAKE_AGY).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let own = crate::antigravity::own().unwrap();
        std::fs::write(base.join("hook"), own.to_str().unwrap()).unwrap();
        let folder = base.join("work");
        std::fs::create_dir(&folder).unwrap();
        let (home, id) = crate::antigravity::tests::stored(
            &base,
            &folder,
            &[
                json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT",
                "content":"<USER_REQUEST>\nEarlier\n</USER_REQUEST>"}),
            ],
        );
        std::fs::create_dir_all(&world.hub.directory).unwrap();
        world.hub.programs.antigravity = Some(program);
        world.hub.catalog.roots.antigravity = home;
        (world, folder, id)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_starts_antigravity_and_allows_what_it_does() {
        let owner = phone();
        let (mut world, folder, _) = with_agy(&owner);
        let create = json!({"folder":folder,"provider":"antigravity","id":"gemini-y",
            "aiReview":true,"mode":"confirm","text":"Do it"});
        let answer = world
            .asks(&owner, "1", "session.createWithModel", create)
            .await;
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        assert_eq!(session, "00000000-0000-4000-8000-000000000002");
        for (id, decision, status) in [("2", "allow_once", "done"), ("3", "deny", "denied")] {
            world
                .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
                .await;
            let asked = world.hub.sessions[&session].asked.values().next().unwrap();
            let asked = asked.shown.clone();
            assert_eq!(asked["title"], "touch x");
            assert_eq!(asked["can_allow_session"], false);
            assert_eq!(folder.join("x").exists(), id == "3");
            let params = json!({"session":session,"approval":asked["id"],
                "decision":decision,"verified":true});
            let answer = world.asks(&owner, id, "approval.answer", params).await;
            assert!(answer["error"].is_null(), "{answer}");
            world
                .until("the end", |hub| !hub.sessions[&session].busy())
                .await;
            let items = world.hub.sessions[&session].transcript.snapshot();
            let (_, turn) = items.split_at(items.len() - 3);
            let kinds: Vec<_> = turn.iter().map(|item| item["kind"].clone()).collect();
            assert_eq!(kinds, ["user", "tool", "assistant"]);
            assert_eq!(turn[1]["status"], status, "{turn:?}");
            if id == "2" {
                let more = json!({"session":session,"aiReview":true,"text":"Again"});
                world.asks(&owner, "m", "session.prompt", more).await;
            }
        }
        let live = &world.hub.sessions[&session];
        assert_eq!(live.summary()["agent"], "antigravity");
        let heard = std::fs::read_to_string(world._directory.path().join("agy-heard")).unwrap();
        let heard: Vec<Value> = heard
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let said = |method: &str| {
            let line = heard.iter().find(|line| line["method"] == method);
            line.unwrap()["params"].clone()
        };
        let gate = &world.hub.catalog.roots.antigravity.gate;
        assert_eq!(said("session/new")["additionalDirectories"], json!([gate]));
        assert!(gate.join(".agents/hooks.json").is_file());
        assert_eq!(said("session/set_mode")["modeId"], "default");
        assert_eq!(said("session/set_model")["modelId"], "gemini-y");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn antigravity_does_not_work_past_the_phone() {
        let owner = phone();
        let (mut world, folder, _) = with_agy(&owner);
        std::fs::write(world._directory.path().join("unguarded"), "").unwrap();
        let create = json!({"folder":folder,"provider":"antigravity","id":"gemini-x",
            "aiReview":true,"text":"Do it"});
        let answer = world
            .asks(&owner, "1", "session.createWithModel", create)
            .await;
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&session].driver, Driver::None)
            })
            .await;
        let items = world.hub.sessions[&session].transcript.snapshot();
        assert!(items.iter().any(|item| {
            item["text"]
                .as_str()
                .is_some_and(|text| text.contains("did not ask"))
        }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_conversation_of_antigravity_continues_and_is_deleted() {
        let owner = phone();
        let (mut world, _, id) = with_agy(&owner);
        let known = sessions(&world.hub.catalog);
        let known = known.iter().find(|known| known.id == id).unwrap();
        assert_eq!(known.agent, Some(Agent::Antigravity));
        assert_eq!(known.title.as_deref(), Some("Earlier"));
        let prompt = json!({"session":id,"text":"More","aiReview":true});
        let answer = world.asks(&owner, "1", "session.prompt", prompt).await;
        assert!(answer["error"].is_null(), "{answer}");
        world
            .until("approval", |hub| !hub.sessions[&id].asked.is_empty())
            .await;
        let asked = world.hub.sessions[&id].asked.values().next().unwrap();
        let params = json!({"session":id,"approval":asked.shown["id"],
            "decision":"deny","verified":true});
        world.asks(&owner, "2", "approval.answer", params).await;
        world
            .until("the end of the process", |hub| {
                matches!(hub.sessions[&id].driver, Driver::None)
            })
            .await;
        let answer = world
            .asks(&owner, "3", "session.delete", json!({"session":id}))
            .await;
        assert!(answer["error"].is_null(), "{answer}");
        assert!(
            !sessions(&world.hub.catalog)
                .iter()
                .any(|known| known.id == id)
        );
        let asked = std::fs::read_to_string(world._directory.path().join("agy-args")).unwrap();
        assert!(asked.contains(&format!("conversations clean --yes {id}")));
    }

    /// A Codex that answers without a model: it asks before it writes.
    const FAKE_CODEX: &str = r#"#!/bin/sh
here=$(dirname "$0")
echo "$*" >> "$here/codex-args"
if [ "$1" = delete ]; then rm "$here"/codex-home/sessions/*/*/*/*"$3"*; exit; fi
thread=00000000-0000-4000-8000-000000000001
answer() { printf '%s\n' '{"id":'"$id"',"result":'"$1"'}'; }
tell() { printf '%s\n' '{"method":"'"$1"'","params":{"threadId":"'$thread'",'"$2"'}}'; }
while read -r line; do
  printf '%s\n' "$line" >> "$here/codex-heard"
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9]*\),"method".*/\1/p')
  case "$line" in
    *'"method":"initialize"'*) answer '{}';;
    *'"method":"account/read"'*) answer '{"account":{"type":"chatgpt"},"requiresOpenaiAuth":true}';;
    *'"method":"model/list"'*) answer '{"data":[{"model":"gpt","displayName":"GPT"},{"model":"old","hidden":true}]}';;
    *'"method":"config/read"'*) answer '{"config":{"mcp_servers":{"mail":{}}}}';;
    *'"method":"thread/queue/add"'*)
      own=$(printf '%s\n' "$line" | sed 's/.*"clientUserMessageId":"\([^"]*\)".*/\1/')
      if [ -e "$here/takes" ] && [ ! -e "$here/removes" ]; then
        for file in "$here"/codex-home/sessions/*/*/*/*; do echo '{"payload":{"turn_id":"t1","item":{"client_id":"'$own'"}}}' >> "$file"; done
      fi
      answer '{"queuedSubmission":{"id":"q"}}';;
    *'"method":"thread/queue/list"'*)
      if [ -e "$here/takes" ]; then answer '{"data":[],"nextCursor":null}'; else answer '{"data":[{"id":"q"}],"nextCursor":null}'; fi;;
    *'"method":"thread/queue/delete"'*)
      if [ -e "$here/takes" ]; then answer '{"deleted":false}'; else answer '{"deleted":true}'; fi;;
    *'"method":"thread/'*)
      case "$line" in *'"threadId":"'*) thread=$(printf '%s\n' "$line" | sed 's/.*"threadId":"\([^"]*\)".*/\1/');; esac
      answer '{"thread":{"id":"'$thread'","path":"'"$here"'/codex-home/rollout"},"model":"gpt","approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":{"type":"'"$(cat "$here/sandbox" 2>/dev/null || echo readOnly)"'","networkAccess":false}}';;
    *'"method":"turn/start"'*)
      answer '{"turn":{"id":"t1"}}'
      if [ -e "$here/runs" ]; then
        echo '{"id":0,"method":"item/commandExecution/requestApproval","params":{"threadId":"'$thread'","itemId":"c","kind":"command","command":"make","cwd":"'"$PWD"'","reason":"May I build it?"}}'
        continue
      fi
      tell item/started '"item":{"type":"fileChange","id":"f","status":"inProgress","changes":[{"path":"'"$PWD"'/a.txt","kind":{"type":"add"},"diff":"x\n"}]}'
      echo '{"id":0,"method":"item/fileChange/requestApproval","params":{"threadId":"'$thread'","itemId":"f","grantRoot":null}}';;
    *'"decision":"acceptForSession"'*)
      tell turn/completed '"turn":{"id":"t1","status":"completed"}';;
    *'"decision":"accept"'*)
      tell item/completed '"item":{"type":"fileChange","id":"f","status":"completed","changes":[]}'
      tell item/completed '"item":{"type":"agentMessage","id":"m","text":"Done"}'
      tell turn/completed '"turn":{"id":"t1","status":"completed"}';;
  esac
done
"#;

    /// A hub with that program and one stored conversation.
    fn with_codex(owner: &TestPhone) -> (World, PathBuf, String) {
        use std::os::unix::fs::PermissionsExt;
        let mut world = World::new(&[owner]);
        assert!(world.join(1, owner));
        let base = world._directory.path().canonicalize().unwrap();
        let program = base.join("codex");
        std::fs::write(&program, FAKE_CODEX).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (folder, home) = (base.join("work"), base.join("codex-home"));
        std::fs::create_dir(&folder).unwrap();
        std::fs::create_dir_all(home.join("sessions/2027/01/02")).unwrap();
        std::fs::create_dir_all(home.join("thread-writer-locks")).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        std::fs::write(
            home.join(format!(
                "sessions/2027/01/02/rollout-2027-01-02T03-04-05-{id}.jsonl"
            )),
            format!(
                "{}\n{}\n{}\n",
                json!({"type":"session_meta","payload":{"id":id,"cwd":folder,"source":"cli"}}),
                json!({"type":"turn_context","payload":{"model":"gpt"}}),
                json!({"type":"event_msg","payload":{"type":"user_message","message":"Earlier"}})
            ),
        )
        .unwrap();
        std::fs::create_dir_all(&world.hub.directory).unwrap();
        world.hub.programs.codex = Some(program);
        world.hub.catalog.roots.codex = home;
        (world, folder, id)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bots_read_sessions_only_where_the_owner_shares_this_registration() {
        let owner = phone();
        let (mut world, folder, id) = with_codex(&owner);
        let ask = |hub: &Hub, session: Option<&str>| {
            let shares = hub.host.as_ref().is_some_and(Host::shares_with_bots);
            let list = shares.then(|| hub.list());
            answer_bot(list, session.map(str::to_owned))
        };
        let (sender, mut terminal) = mpsc::unbounded_channel();
        world.hub.locals.insert(9, sender);
        let mut say = |hub: &mut Hub, value: Value| {
            hub.local(9, &value);
            terminal.try_recv().unwrap()
        };
        assert_eq!(ask(&world.hub, None), json!({"status":"not_shared"}));
        let shown = say(&mut world.hub, json!({"type":"bots"}));
        assert_eq!(shown["enabled"], false);
        let shown = say(&mut world.hub, json!({"type":"bots","enabled":true}));
        assert_eq!(shown["enabled"], true);

        let listed = ask(&world.hub, None);
        let session = &listed["sessions"][0];
        assert_eq!(
            (&session["id"], &session["agent"], &session["folder"]),
            (&json!(id), &json!("codex"), &json!(folder))
        );
        let read = ask(&world.hub, Some(&id));
        assert_eq!(
            read["messages"],
            json!([{"from":"person","text":"Earlier"}])
        );
        // Reading opens nothing: no phone sees a change.
        assert!(world.hub.sessions.is_empty());
        for other in ["../auth", &uuid::Uuid::new_v4().to_string()] {
            assert_eq!(ask(&world.hub, Some(other)), json!({"status":"missing"}));
        }

        // The choice is kept, and belongs to this registration.
        let kept = store::load(&world.hub.directory).unwrap().unwrap();
        assert!(kept.shares_with_bots());
        world.hub.host.as_mut().unwrap().id = Some("other".into());
        assert_eq!(ask(&world.hub, None), json!({"status":"not_shared"}));
        world.hub.host = Some(kept);
        world.hub.answering.spawn(std::future::pending());
        say(&mut world.hub, json!({"type":"bots","enabled":true}));
        assert!(world.hub.answering.try_join_next().is_none());
        say(&mut world.hub, json!({"type":"bots","enabled":false}));
        let stopped = world.hub.answering.join_next().await.unwrap();
        assert!(stopped.unwrap_err().is_cancelled());
        assert_eq!(ask(&world.hub, Some(&id)), json!({"status":"not_shared"}));
        say(&mut world.hub, json!({"type":"bots","enabled":true}));
        world.hub.answering.spawn(std::future::pending());
        world.hub.listed(Some(Vec::new()));
        let stopped = world.hub.answering.join_next().await.unwrap();
        assert!(stopped.unwrap_err().is_cancelled());
        assert_eq!(ask(&world.hub, None), json!({"status":"not_shared"}));
        let refused = say(&mut world.hub, json!({"type":"bots","enabled":true}));
        assert_eq!(refused["type"], "unavailable");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn questions_told_of_meanwhile_are_taken_once_more() {
        let owner = phone();
        let mut world = World::new(&[&owner]);
        world.hub.taking = Some(false);
        world.hub.relay_text(&json!({"type":"asked"}));
        assert_eq!(world.hub.taking, Some(true));
        world.hub.handle(Input::Asked(Vec::new()));
        assert_eq!(world.hub.taking, Some(false));
        world.hub.handle(Input::Asked(Vec::new()));
        assert_eq!(world.hub.taking, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_starts_codex_and_allows_what_it_does() {
        let owner = phone();
        let (mut world, folder, _) = with_codex(&owner);
        world.hub.request(
            1,
            &owner.key,
            &json!({"id":"0","method":"models.forFolder","params":{"folder":folder}}),
        );
        let offered = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match world._inputs.recv().await.unwrap() {
                    Input::Finished { answer, .. } => return answer.unwrap(),
                    input => world.hub.handle(input),
                }
            }
        })
        .await
        .unwrap();
        let rows = offered["models"].as_array().unwrap();
        assert!(rows.contains(&json!({"provider":"codex","id":"gpt","name":"GPT"})));
        assert!(!rows.iter().any(|row| row["id"] == "old"));
        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({"folder":folder,"provider":codex::PROVIDER,"id":"gpt",
                    "aiReview":true,"mode":"confirm","text":"Write it"}),
            )
            .await;
        // Codex named it.
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        assert_eq!(session, "00000000-0000-4000-8000-000000000001");
        world
            .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
            .await;
        let live = &world.hub.sessions[&session];
        assert_eq!(live.summary()["agent"], codex::PROVIDER);
        let asked = live.asked.values().next().unwrap().shown.clone();
        assert!(asked["diff"].as_str().unwrap().contains("+x"));
        assert_eq!(asked["can_allow_session"], true);
        world
            .asks(
                &owner,
                "2",
                "approval.answer",
                json!({"session":session,"approval":asked["id"],
                    "decision":"allow_once","verified":true}),
            )
            .await;
        world
            .until("the end", |hub| !hub.sessions[&session].busy())
            .await;
        let items = world.hub.sessions[&session].transcript.snapshot();
        let kinds: Vec<_> = items.iter().map(|item| item["kind"].clone()).collect();
        assert_eq!(kinds, ["user", "tool", "assistant"]);
        assert_eq!(items[1]["status"], "done");
        let heard = std::fs::read_to_string(world._directory.path().join("codex-heard")).unwrap();
        let start = heard.lines().find(|line| line.contains("thread/start"));
        let start: Value = serde_json::from_str(start.unwrap()).unwrap();
        assert_eq!(start["params"]["sandbox"], "read-only");
        assert_eq!(start["params"]["approvalPolicy"], "on-request");
        assert_eq!(
            start["params"]["config"]["mcp_servers"]["mail"]["default_tools_approval_mode"],
            "prompt"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_allows_the_same_command_of_codex_for_the_session() {
        let owner = phone();
        let (mut world, folder, _) = with_codex(&owner);
        std::fs::write(world._directory.path().join("runs"), "").unwrap();
        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({"folder":folder,"provider":codex::PROVIDER,"id":"gpt",
                    "aiReview":true,"mode":"confirm","text":"Build it"}),
            )
            .await;
        let session = answer["result"]["session"].as_str().unwrap().to_owned();
        world
            .until("approval", |hub| !hub.sessions[&session].asked.is_empty())
            .await;
        let asked = world.hub.sessions[&session].asked[0].shown.clone();
        assert_eq!(asked["reason"], "May I build it?");
        assert_eq!(asked["can_allow_session"], true);
        world
            .asks(
                &owner,
                "2",
                "approval.answer",
                json!({"session":session,"approval":asked["id"],
                    "decision":"allow_session","verified":true}),
            )
            .await;
        world
            .until("the end", |hub| !hub.sessions[&session].busy())
            .await;
        // Changes to files are another question.
        assert!(!world.hub.sessions[&session].allows_changes);
        let heard = std::fs::read_to_string(world._directory.path().join("codex-heard")).unwrap();
        assert!(heard.contains(r#""decision":"acceptForSession""#));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn codex_does_not_work_where_the_phone_cannot_decide() {
        let owner = phone();
        let (mut world, folder, _) = with_codex(&owner);
        std::fs::write(world._directory.path().join("sandbox"), "workspaceWrite").unwrap();
        let answer = world
            .asks(
                &owner,
                "1",
                "session.createWithModel",
                json!({"folder":folder,"provider":codex::PROVIDER,"id":"gpt",
                    "aiReview":true,"text":"Write it"}),
            )
            .await;
        assert_eq!(answer["error"]["code"], "failed");
        assert!(world.hub.sessions.is_empty());
        let heard = std::fs::read_to_string(world._directory.path().join("codex-heard")).unwrap();
        assert!(!heard.contains("turn/start"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_the_codex_at_the_computer_accepts_runs_there() {
        let owner = phone();
        let (mut world, folder, id) = with_codex(&owner);
        let base = folder.parent().unwrap().to_owned();
        let lock = world.hub.catalog.roots.codex.clone();
        let lock = std::fs::File::create(lock.join(format!("thread-writer-locks/{id}.lock")));
        let lock = lock.unwrap();
        lock.lock().unwrap();
        let prompt = json!({"session":id,"text":"More","aiReview":true});
        // Nobody takes it, so it must not stay behind and run later.
        let refused = world
            .asks(&owner, "1", "session.prompt", prompt.clone())
            .await;
        assert_eq!(refused["error"]["code"], "failed", "{refused}");
        let heard = || std::fs::read_to_string(base.join("codex-heard")).unwrap();
        assert!(heard().contains("thread/queue/delete"));
        assert!(world.hub.sessions[&id].handed.is_none());

        std::fs::write(base.join("takes"), "").unwrap();
        for request in ["2", "3"] {
            let taken = world
                .asks(&owner, request, "session.prompt", prompt.clone())
                .await;
            assert!(taken["error"].is_null(), "{taken}");
        }
        assert!(!heard().contains("thread/resume") && !heard().contains("turn/start"));
        let live = world.hub.sessions.get_mut(&id).unwrap();
        assert!(matches!(live.driver, Driver::None) && live.notices.for_phone);
        let shown = live.transcript.snapshot();
        let told = shown.iter().filter(|item| item["kind"] == "notice");
        assert_eq!(told.count(), 1);
        // The phone hears of the end, also when it looks away.
        live.handed = Some(Instant::now() - HANDED_RUN * 2);
        world.hub.follow_agents(std::slice::from_ref(&id));
        let live = &world.hub.sessions[&id];
        assert!(live.handed.is_none() && !live.notices.for_phone);
        // Somebody removed it from the queue at the computer.
        std::fs::write(base.join("removes"), "").unwrap();
        let refused = world
            .asks(&owner, "6", "session.prompt", prompt.clone())
            .await;
        assert_eq!(refused["error"]["code"], "failed", "{refused}");

        let model = json!({"session":id,"provider":codex::PROVIDER,"id":"other"});
        let refused = world.asks(&owner, "4", "session.model", model).await;
        assert_eq!(refused["error"]["code"], "failed");
        // While it works, a message could wait for hours.
        let path = world.hub.sessions[&id].path.clone();
        let started = json!({"type":"event_msg","payload":{"type":"task_started","turn_id":"t"}});
        let mut stored = std::fs::read_to_string(&path).unwrap();
        stored.push_str(&format!("{started}\n"));
        std::fs::write(&path, stored).unwrap();
        let refused = world.asks(&owner, "5", "session.prompt", prompt).await;
        assert_eq!(refused["error"]["code"], "busy", "{refused}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_answers_what_the_codex_at_the_computer_asks() {
        let owner = phone();
        let (mut world, _, id) = with_codex(&owner);
        let path = world.hub.catalog.roots.locate(Agent::Codex, &id).unwrap();
        let stored = Live::load_agent(Agent::Codex, &path).unwrap();
        world.hub.sessions.insert(id.clone(), stored);
        let asked = json!({"type":"codex_ask","asked":{"session_id":id,"turn_id":"t1","tool_name":"Bash",
            "tool_input":{"command":"make","description":"May I?"}}});
        let ask = |hub: &mut Hub| {
            let (sender, mut hook) = mpsc::unbounded_channel();
            hub.locals.insert(7, sender);
            hub.local(7, &asked);
            let first = hook.try_recv().unwrap();
            (first["type"].as_str().unwrap().to_owned(), hook)
        };
        fn live<'a>(hub: &'a mut Hub, id: &str) -> &'a mut Live {
            hub.sessions.get_mut(id).unwrap()
        }
        // The person at the computer started this run.
        assert_eq!(ask(&mut world.hub).0, "pass");
        // A process of this hub asks by itself.
        let sent = codex::Handed::new(&path);
        live(&mut world.hub, &id).sent = Some(sent.clone());
        let run = |turn: &str| {
            use std::io::Write;
            let line = json!({"payload":{"turn_id":turn,"item":{"client_id":sent.id()}}});
            let mut file = std::fs::File::options().append(true).open(&path).unwrap();
            writeln!(file, "{line}").unwrap();
        };
        assert_eq!(ask(&mut world.hub).0, "pass");
        run("t1");
        let mut later = asked.clone();
        later["asked"]["turn_id"] = json!("t2");
        let (sender, mut hook) = mpsc::unbounded_channel();
        world.hub.locals.insert(8, sender);
        world.hub.local(8, &later);
        assert_eq!(hook.try_recv().unwrap()["type"], "pass");
        let (child, _commands) = mpsc::unbounded_channel();
        live(&mut world.hub, &id).driver = Driver::Child(child);
        assert_eq!(ask(&mut world.hub).0, "pass");
        live(&mut world.hub, &id).driver = Driver::None;

        // No mode of the phone allows it unasked. Codex may also give up.
        for mode in [Mode::Auto, Mode::Ai, Mode::Confirm] {
            let gate = world.hub.sessions[&id].gate(&world.hub.directory);
            gate.set_mode(mode).unwrap();
            assert_eq!(ask(&mut world.hub).0, "asking");
            let shown = live(&mut world.hub, &id).asked[0].shown.clone();
            assert_eq!(
                (
                    &shown["detail"],
                    &shown["reason"],
                    &shown["can_allow_session"]
                ),
                (&json!("make"), &json!("May I?"), &json!(false))
            );
            world.hub.local_closed(7);
            assert!(live(&mut world.hub, &id).asked.is_empty());
        }

        for (decision, allowed) in [("allow_once", true), ("deny", false)] {
            let (_, mut hook) = ask(&mut world.hub);
            let approval = live(&mut world.hub, &id).asked[0].shown["id"].clone();
            let answer = json!({"session":id,"approval":approval,
                "decision":decision,"verified":true});
            world
                .asks(&owner, decision, "approval.answer", answer)
                .await;
            assert_eq!(hook.try_recv().unwrap()["allowed"], allowed);
        }

        // Nobody answered on the phone, so Codex asks at the computer.
        let (_, mut hook) = ask(&mut world.hub);
        let Some(since) = Instant::now().checked_sub(approval::TIMEOUT) else {
            return;
        };
        live(&mut world.hub, &id).asked[0].since = since;
        world.hub.sweep();
        assert_eq!(hook.try_recv().unwrap(), json!({"type":"pass"}));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_conversation_of_codex_is_kept_while_the_computer_has_it() {
        let owner = phone();
        let (mut world, _, id) = with_codex(&owner);
        let home = world.hub.catalog.roots.codex.clone();
        std::fs::write(
            home.join("session_index.jsonl"),
            format!("{}\n", json!({"id":id,"thread_name":"Named"})),
        )
        .unwrap();
        let known = sessions(&world.hub.catalog);
        let known = known.iter().find(|known| known.id == id).unwrap();
        assert!(known.agent == Some(Agent::Codex) && known.title.as_deref() == Some("Named"));
        let lock = home.join(format!("thread-writer-locks/{id}.lock"));
        let lock = std::fs::File::create(lock).unwrap();
        lock.lock().unwrap();
        let refused = world
            .asks(&owner, "2", "session.delete", json!({"session":id}))
            .await;
        assert_eq!(refused["error"]["code"], "busy");
        let refused = world
            .asks(
                &owner,
                "3",
                "session.model",
                json!({"session":id,"provider":claude::PROVIDER,"id":"x"}),
            )
            .await;
        assert_eq!(refused["error"]["code"], "invalid");
        lock.unlock().unwrap();
        let path = world.hub.sessions[&id].path.clone();
        let deleted = world
            .asks(&owner, "4", "session.delete", json!({"session":id}))
            .await;
        assert!(deleted["error"].is_null(), "{deleted}");
        assert!(!path.exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_phone_continues_a_conversation_of_codex() {
        let owner = phone();
        let (mut world, _, id) = with_codex(&owner);
        let prompt = json!({"session":id,"text":"More","aiReview":true});
        let taken = world.asks(&owner, "1", "session.prompt", prompt).await;
        assert!(taken["error"].is_null(), "{taken}");
        let heard = std::fs::read_to_string(world._directory.path().join("codex-heard")).unwrap();
        let resumed = heard.lines().find(|line| line.contains("thread/resume"));
        let resumed: Value = serde_json::from_str(resumed.unwrap()).unwrap();
        assert_eq!(resumed["params"]["threadId"], id.as_str());
        assert_eq!(resumed["params"]["model"], "gpt");
    }
}
