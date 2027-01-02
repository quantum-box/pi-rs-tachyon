//! Optional, owner-scoped Coding Jobs receipts. The hub alone owns the journal.
//! Only Job crosses the API boundary. Sources and pending requests stay in memory.
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, SubsecRound, Utc};
use pi_rs_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    account::Account,
    store::{Client, Host},
};

const LIMIT: usize = 20;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Running,
    Finished,
    Failed,
    Cancelled,
    Interrupted,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Environment {
    Mac,
    WorkspaceVm,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    #[serde(with = "uuid::serde::simple")]
    job_ref: Uuid,
    environment: Environment,
    state: State,
    started_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl Job {
    fn new(environment: Environment) -> Self {
        let now = Utc::now().trunc_subsecs(3);
        Self {
            job_ref: Uuid::new_v4(),
            environment,
            state: State::Running,
            started_at: now,
            updated_at: now,
        }
    }

    fn finish(&mut self, state: State) {
        self.state = state;
        self.updated_at = Utc::now().trunc_subsecs(3).max(self.started_at);
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Registration {
    pub tenant: String,
    pub host_id: String,
    pub public_key: String,
    // 0.5.2 recorded the tenant, host ID and host key only.
    #[serde(default)]
    clients: Vec<String>,
}

impl Registration {
    pub fn paired(host: Option<&Host>) -> Option<Self> {
        let host = host.filter(|h| !h.clients.is_empty())?;
        Some(Self {
            tenant: host.tenant.clone(),
            host_id: host.id.clone()?,
            public_key: host.public_key.clone(),
            clients: Self::client_bindings(&host.clients),
        })
    }

    fn client_bindings(clients: &[Client]) -> Vec<String> {
        let mut bindings: Vec<_> = clients
            .iter()
            .map(|client| {
                let digest = Sha256::new()
                    .chain_update(&client.id)
                    .chain_update([0])
                    .chain_update(&client.public_key);
                format!("{:x}", digest.finalize())
            })
            .collect();
        bindings.sort_unstable();
        bindings
    }

    pub fn still_paired(&self, clients: &[Client]) -> bool {
        let current = Self::client_bindings(clients);
        !self.clients.is_empty() && self.clients.iter().all(|client| current.contains(client))
    }

    /// Pairing another phone keeps the registration. Losing one invalidates its queue.
    fn continues(&self, previous: &Self) -> bool {
        self.tenant == previous.tenant
            && self.host_id == previous.host_id
            && self.public_key == previous.public_key
            && previous
                .clients
                .iter()
                .all(|client| self.clients.contains(client))
    }

    pub fn payload(&self, jobs: &[Job]) -> Value {
        json!({"action":"report_jobs","host_id":self.host_id,"public_key":self.public_key,"jobs":jobs})
    }
}

#[derive(Eq, PartialEq)]
enum Source {
    Phone(String),
    LocalMac(u64),
    Garden(u64),
    Workspace(Uuid),
}

#[derive(Serialize, Deserialize)]
struct Entry {
    job: Job,
    pending: bool,
    #[serde(default)]
    local_only: bool,
    #[serde(default)]
    confirmed_on_platform: bool,
    #[serde(skip)]
    source: Option<Source>,
    #[serde(skip)]
    outcome: Option<State>,
}

impl Entry {
    fn running(source: Source) -> Self {
        let environment = match source {
            Source::Phone(_) | Source::LocalMac(_) => Environment::Mac,
            Source::Garden(_) | Source::Workspace(_) => Environment::WorkspaceVm,
        };
        let mut job = Job::new(environment);
        if let Source::Workspace(reference) = source {
            job.job_ref = reference;
        }
        Self {
            job,
            pending: true,
            local_only: false,
            confirmed_on_platform: false,
            source: Some(source),
            outcome: None,
        }
    }

    fn finish(&mut self, state: State) {
        let state = match (state, self.outcome) {
            (State::Finished, Some(outcome)) => outcome,
            _ => state,
        };
        self.job.finish(state);
        self.source = None;
        self.pending = !self.local_only;
        self.confirmed_on_platform = false;
    }
}

#[derive(Serialize, Deserialize)]
struct Journal {
    owner: Registration,
    recent: VecDeque<Entry>,
    #[serde(default)]
    pause: Option<Pause>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Pause {
    Legacy,
    Disabled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    Synced,
    Paused(Pause),
    Revoked,
    Retry,
}

struct Upload {
    id: Uuid,
    sent: Vec<Job>,
    platform: bool,
    task: tokio::task::JoinHandle<()>,
}

pub(crate) struct Jobs {
    file: PathBuf,
    owner: Option<Registration>,
    journal: Option<Journal>,
    // The worker can start or even settle while its acknowledgement is in flight.
    proposed: HashMap<String, (String, Entry)>,
    upload: Option<Upload>,
    retry: Option<(Instant, Duration)>,
}

impl Jobs {
    pub fn load(directory: &Path, host: Option<&Host>) -> Self {
        let file = directory.join("coding-jobs.json");
        let owner = Registration::paired(host);
        let mut journal = std::fs::read(&file)
            .ok()
            .and_then(|data| serde_json::from_slice::<Journal>(&data).ok());
        let mut recovered = false;
        if let Some(book) = &mut journal {
            match owner.as_ref() {
                Some(current) if current.continues(&book.owner) && book.recent.len() <= LIMIT => {
                    recovered = current != &book.owner;
                    book.owner = current.clone();
                }
                _ => {
                    journal = None;
                    recovered = true;
                }
            }
        }
        if let Some(book) = &mut journal {
            for entry in &mut book.recent {
                if book.pause == Some(Pause::Disabled) {
                    entry.local_only = true;
                    entry.pending = false;
                }
                if entry.job.state == State::Running {
                    entry.finish(State::Interrupted);
                    recovered = true;
                }
            }
        }
        let jobs = Self {
            file,
            owner,
            retry: journal.as_ref().map(|_| (Instant::now(), Duration::ZERO)),
            journal,
            proposed: HashMap::new(),
            upload: None,
        };
        if recovered {
            let _ = jobs.save();
        }
        jobs
    }

    pub fn bind(&mut self, host: Option<&Host>) {
        let owner = Registration::paired(host);
        if owner != self.owner {
            if let (Some(next), Some(book)) = (&owner, &mut self.journal)
                && next.continues(&book.owner)
            {
                book.owner = next.clone();
            } else {
                self.disable();
            }
            self.owner = owner;
            let _ = self.save();
        }
    }

    /// A stopped hub must not send its old queue when the user next opens pi.
    pub fn forget_offline(directory: &Path) -> Result<()> {
        let file = directory.join("coding-jobs.json");
        if !file.try_exists()? {
            return Ok(());
        }
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(directory.join("hub.lock"))?;
        lock.try_lock().map_err(|_| {
            Error::Config("the remote background process is starting, try again".into())
        })?;
        std::fs::remove_file(file)?;
        Ok(())
    }

    fn save(&self) -> Result<()> {
        let Some(book) = &self.journal else {
            return match std::fs::remove_file(&self.file) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
                _ => Ok(()),
            };
        };
        let directory = self.file.parent().expect("journal directory");
        let mut file = tempfile::Builder::new()
            .prefix(".jobs")
            .tempfile_in(directory)?;
        serde_json::to_writer(&mut file, book)?;
        file.as_file().sync_all()?;
        file.persist(&self.file)
            .map_err(|error| Error::Io(error.error))?;
        Ok(())
    }

    fn disable(&mut self) {
        if let Some(upload) = self.upload.take() {
            upload.task.abort();
        }
        self.proposed.clear();
        self.retry = None;
        self.journal = None;
    }

    pub fn configure(&mut self, enabled: bool) -> Result<()> {
        if enabled {
            let Some(owner) = self.owner.clone() else {
                return Err(Error::Config(
                    "pair a phone before enabling Coding Jobs".into(),
                ));
            };
            if self.journal.is_none() {
                self.journal = Some(Journal {
                    owner,
                    recent: VecDeque::new(),
                    pause: None,
                });
                // Check once on opt-in even before there are jobs to share.
                self.retry = Some((Instant::now(), Duration::ZERO));
            }
        } else {
            self.disable();
        }
        if let Err(error) = self.save() {
            self.disable();
            return Err(error);
        }
        Ok(())
    }

    pub fn status(&self) -> Value {
        let jobs: Vec<_> = self
            .journal
            .iter()
            .flat_map(|b| b.recent.iter().map(|e| &e.job))
            .collect();
        let pending = self
            .journal
            .as_ref()
            .map_or(0, |b| b.recent.iter().filter(|e| e.pending).count());
        let pause = self.journal.as_ref().and_then(|book| book.pause);
        json!({"type":"jobs", "enabled":self.journal.is_some(),"pause":pause,"jobs":jobs,"pending":pending})
    }

    /// The public platform has no route for another deployment's receipts.
    pub fn local_status(&self, platform: bool) -> Value {
        let mut status = self.status();
        if platform
            && self.retry.is_none()
            && let Some(book) = &self.journal
            && book.pause.is_none()
        {
            for (index, entry) in book.recent.iter().enumerate() {
                if entry.confirmed_on_platform && !entry.local_only && !entry.pending {
                    status["jobs"][index]["platform_tenant"] = json!(book.owner.tenant);
                }
            }
        }
        status
    }

    pub fn running(&self) -> bool {
        self.journal
            .as_ref()
            .is_some_and(|book| book.recent.iter().any(|entry| entry.source.is_some()))
    }

    fn active(&mut self, source: &Source) -> Option<&mut Entry> {
        self.journal
            .as_mut()?
            .recent
            .iter_mut()
            .find(|entry| entry.source.as_ref() == Some(source))
    }

    fn record(&mut self, entry: Entry) -> bool {
        let Some(book) = self.journal.as_mut() else {
            return false;
        };
        if book.pause == Some(Pause::Disabled) {
            return false;
        }
        if book.recent.len() >= LIMIT {
            let Some(index) = book.recent.iter().rposition(|e| e.source.is_none()) else {
                return false;
            };
            book.recent.remove(index);
        }
        book.recent.push_front(entry);
        let _ = self.save();
        true
    }

    /// A steer belongs to an existing turn. A rejected prompt never enters the journal.
    pub fn propose(&mut self, session: &str, request: &str) {
        let source = Source::Phone(session.into());
        if self
            .journal
            .as_ref()
            .is_some_and(|book| book.pause != Some(Pause::Disabled))
            && self.proposed.len() < LIMIT
            && self.active(&source).is_none()
        {
            self.proposed
                .entry(session.into())
                .or_insert_with(|| (request.into(), Entry::running(source)));
        }
    }

    pub fn acknowledge(&mut self, session: &str, request: &str, accepted: bool) {
        if self
            .proposed
            .get(session)
            .is_some_and(|(id, _)| id == request)
            && let Some((_, entry)) = self.proposed.remove(session)
            && accepted
        {
            self.record(entry);
        }
    }

    pub fn fault(&mut self, session: &str, outcome: State) {
        if let Some((_, entry)) = self.proposed.get_mut(session) {
            entry.outcome = Some(outcome);
        } else if let Some(entry) = self.active(&Source::Phone(session.into())) {
            entry.outcome = Some(outcome);
        }
    }

    pub fn settle(&mut self, session: &str, state: State) {
        if state == State::Interrupted {
            self.proposed.remove(session);
        } else if let Some((_, entry)) = self.proposed.get_mut(session) {
            entry.finish(state);
            return;
        }
        self.finish(&Source::Phone(session.into()), state);
    }

    pub fn garden(&mut self, local: u64, tenant: &str) -> bool {
        self.local_begin(local, tenant, Source::Garden(local))
    }

    pub fn local_mac(&mut self, local: u64, tenant: &str) -> bool {
        self.local_begin(local, tenant, Source::LocalMac(local))
    }

    fn local_begin(&mut self, local: u64, tenant: &str, source: Source) -> bool {
        self.journal
            .as_ref()
            .is_some_and(|b| b.owner.tenant == tenant)
            && self.active(&Source::Garden(local)).is_none()
            && self.active(&Source::LocalMac(local)).is_none()
            && self.record(Entry::running(source))
    }

    pub fn local_mac_closed(&mut self, local: u64, state: State) {
        self.finish(&Source::LocalMac(local), state);
    }

    pub fn garden_closed(&mut self, local: u64, state: State) {
        self.finish(&Source::Garden(local), state);
    }

    pub fn workspace_started(&mut self, run: Uuid) {
        self.record(Entry::running(Source::Workspace(run)));
    }

    pub fn workspace_ended(&mut self, run: Uuid, state: State) {
        self.finish(&Source::Workspace(run), state);
    }

    fn finish(&mut self, source: &Source, state: State) {
        if let Some(entry) = self.active(source) {
            entry.finish(state);
            let _ = self.save();
        }
    }

    fn due(&self, now: Instant) -> Option<(Registration, Vec<Job>)> {
        let book = self.journal.as_ref()?;
        if self.upload.is_some() || self.retry.is_some_and(|(until, _)| until > now) {
            return None;
        }
        let sent: Vec<_> = book
            .recent
            .iter()
            .filter(|e| e.pending && !e.local_only && book.pause != Some(Pause::Disabled))
            .map(|e| e.job.clone())
            .collect();
        if sent.is_empty() && self.retry.is_none() {
            return None;
        }
        Some((book.owner.clone(), sent))
    }

    pub fn flush(
        &mut self,
        account: &Account,
        complete: impl FnOnce(Uuid, Delivery) + Send + 'static,
    ) {
        let Some((owner, sent)) = self.due(Instant::now()) else {
            return;
        };
        let id = Uuid::new_v4();
        let platform = account.uses_default_api();
        let account = account.clone();
        let batch = sent.clone();
        let task = tokio::spawn(async move {
            complete(id, account.report_jobs(&owner, &batch).await);
        });
        self.upload = Some(Upload {
            id,
            sent,
            task,
            platform,
        });
    }

    fn defer(&mut self) {
        let paused = self
            .journal
            .as_ref()
            .is_some_and(|book| book.pause.is_some());
        let (min, max) = if paused { (60, 300) } else { (1, 120) };
        let secs = self
            .retry
            .map_or(0, |(_, old)| old.as_secs() * 2)
            .clamp(min, max);
        let delay = Duration::from_secs(secs);
        self.retry = Some((Instant::now() + delay, delay));
    }

    /// A missing field must never weaken a previously observed explicit denial.
    fn pause(&mut self, reason: Pause) {
        let Some(book) = &mut self.journal else {
            return;
        };
        if book.pause != Some(Pause::Disabled) && book.pause != Some(reason) {
            book.pause = Some(reason);
            if reason == Pause::Disabled {
                self.proposed.clear();
                for entry in &mut book.recent {
                    entry.pending = false;
                    entry.local_only = true;
                }
            }
            if self.save().is_err() {
                // Never leave a previously eligible queue for a later restart.
                self.disable();
                let _ = self.save();
                return;
            }
        }
        self.defer();
    }

    /// The relay performs its own inventory check on reconnect. An explicit
    /// denial there also invalidates an upload which is still in flight.
    pub fn denied(&mut self, owner: &Registration, reason: Delivery) {
        if self.owner.as_ref() != Some(owner) || self.journal.is_none() {
            return;
        }
        match reason {
            Delivery::Revoked => {
                self.disable();
                let _ = self.save();
            }
            Delivery::Paused(Pause::Disabled) => {
                if let Some(upload) = self.upload.take() {
                    upload.task.abort();
                }
                self.pause(Pause::Disabled);
            }
            _ => {}
        }
    }

    pub fn owns_upload(&self, id: Uuid) -> bool {
        self.upload.as_ref().is_some_and(|u| u.id == id)
    }

    pub fn delivered(&mut self, id: Uuid, outcome: Delivery) {
        if !self.owns_upload(id) {
            return;
        }
        let upload = self.upload.take().unwrap();
        match outcome {
            Delivery::Retry => self.defer(),
            Delivery::Paused(reason) => self.pause(reason),
            Delivery::Revoked => {
                // Never backfill history after an opt-out or registration change.
                self.disable();
                let _ = self.save();
            }
            Delivery::Synced => {
                self.retry = None;
                if let Some(book) = &mut self.journal {
                    let resuming = book.pause.take().is_some();
                    if upload.sent.is_empty() && !resuming {
                        return;
                    }
                    for entry in &mut book.recent {
                        // A turn can finish before its running receipt is acknowledged.
                        if upload.sent.contains(&entry.job) {
                            entry.pending = false;
                            entry.confirmed_on_platform = upload.platform;
                        }
                    }
                    let _ = self.save();
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::store::{self, Client};
    use std::os::unix::fs::PermissionsExt;

    fn fixture() -> (tempfile::TempDir, Host, Jobs) {
        let folder = tempfile::tempdir().unwrap();
        store::prepare(folder.path()).unwrap();
        let mut host = Host::new("private name".into(), "tenant".into()).unwrap();
        host.id = Some("registration".into());
        host.clients.push(Client {
            id: "phone".into(),
            label: "private label".into(),
            public_key: "paired".into(),
            this_computer: false,
        });
        let jobs = Jobs::load(folder.path(), Some(&host));
        (folder, host, jobs)
    }

    fn accepted(jobs: &mut Jobs) {
        jobs.propose("secret-session", "secret-request");
        jobs.acknowledge("secret-session", "secret-request", true);
    }

    #[test]
    fn opt_in_is_for_future_turns_and_cannot_survive_registration_changes() {
        let (folder, mut host, mut jobs) = fixture();
        accepted(&mut jobs);
        assert!(!jobs.garden(1, &host.tenant));
        assert!(!jobs.file.exists());
        jobs.configure(true).unwrap();
        assert_eq!(jobs.status()["jobs"], json!([]));
        jobs.propose("session", "r");
        jobs.configure(false).unwrap();
        jobs.configure(true).unwrap();
        jobs.acknowledge("session", "r", true);
        assert_eq!(jobs.status()["jobs"], json!([]));
        accepted(&mut jobs);
        host.tenant = "another".into();
        jobs.bind(Some(&host));
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        host.id = Some("new registration".into());
        let mut jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
        jobs.configure(true).unwrap();
        host.public_key = "replacement".into();
        jobs.bind(Some(&host));
        assert_eq!(jobs.status()["enabled"], false);
        jobs.bind(None);
        assert!(jobs.configure(true).is_err());
    }

    #[test]
    fn wire_and_journal_cannot_include_prompt_or_session_data() {
        let (_folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        let bytes = std::fs::read_to_string(&jobs.file).unwrap();
        for forbidden in ["secret", "private", "paired", "phone", "source", "request"] {
            assert!(!bytes.contains(forbidden));
        }
        assert_eq!(
            jobs.file.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        let book = jobs.journal.as_ref().unwrap();
        let job = &book.recent[0].job;
        let wire = book.owner.payload(std::slice::from_ref(job));
        let row = &wire["jobs"][0];
        assert_eq!(wire.as_object().unwrap().len(), 4);
        assert_eq!(wire["action"], "report_jobs");
        assert_eq!(wire["host_id"], "registration");
        assert_eq!(wire["public_key"], host.public_key);
        assert_eq!(row.as_object().unwrap().len(), 5);
        let reference = row["job_ref"].as_str().unwrap();
        assert_eq!(reference.len(), 32);
        assert!(
            reference
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(Uuid::parse_str(reference).unwrap().get_version_num(), 4);
        assert_eq!(row["state"], "running");
        assert_eq!(row["environment"], "mac");
        for key in ["started_at", "updated_at"] {
            assert!(DateTime::parse_from_rfc3339(row[key].as_str().unwrap()).is_ok());
        }
    }

    #[test]
    fn restart_does_not_leave_stale_running_jobs_and_offline_opt_out_erases_pending_updates() {
        let (folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        assert!(jobs.garden(4, &host.tenant));
        let before = jobs.status();
        let jobs = Jobs::load(folder.path(), Some(&host));
        assert!(!jobs.running());
        let after = jobs.status();
        assert_eq!(after["pending"], 2);
        for i in 0..2 {
            assert_eq!(after["jobs"][i]["state"], "interrupted");
            assert_eq!(after["jobs"][i]["job_ref"], before["jobs"][i]["job_ref"]);
        }
        Jobs::forget_offline(folder.path()).unwrap();
        let jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
    }

    #[test]
    fn receipts_are_bounded_and_preserve_active_jobs_even_when_newer_jobs_finish() {
        let (_folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        assert!(jobs.garden(1, &host.tenant));
        for _ in 0..LIMIT + 3 {
            accepted(&mut jobs);
            jobs.settle("secret-session", State::Finished);
        }
        let book = jobs.journal.as_ref().unwrap();
        let refs: std::collections::HashSet<_> =
            book.recent.iter().map(|e| e.job.job_ref).collect();
        assert_eq!(refs.len(), LIMIT);
        assert_eq!(book.recent.len(), LIMIT);
        assert_eq!(book.recent.back().unwrap().job.state, State::Running);
        jobs.garden_closed(1, State::Cancelled);
        assert!(!jobs.running());
    }

    #[test]
    fn an_early_settlement_is_kept_only_for_the_matching_accepted_request() {
        let (_folder, _, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        jobs.propose("a", "first");
        jobs.fault("a", State::Failed);
        jobs.settle("a", State::Finished);
        jobs.acknowledge("a", "another", true);
        assert_eq!(jobs.status()["jobs"], json!([]));
        jobs.acknowledge("a", "first", true);
        assert_eq!(jobs.status()["jobs"][0]["state"], "failed");
        jobs.propose("b", "second");
        jobs.settle("b", State::Finished);
        jobs.acknowledge("b", "second", false);
        assert_eq!(jobs.status()["jobs"].as_array().unwrap().len(), 1);
    }

    pub(crate) fn upload(jobs: &mut Jobs) -> Uuid {
        let id = Uuid::new_v4();
        let (_, sent) = jobs.due(Instant::now() + Duration::from_secs(301)).unwrap();
        jobs.upload = Some(Upload {
            id,
            sent,
            platform: true,
            task: tokio::spawn(async {}),
        });
        id
    }

    #[tokio::test]
    async fn links_require_a_confirmed_current_state_on_the_default_deployment() {
        let (_folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        let linked = |jobs: &Jobs, platform| {
            jobs.local_status(platform)["jobs"][0]["platform_tenant"].clone()
        };
        assert!(linked(&jobs, true).is_null());
        let first = upload(&mut jobs);
        jobs.delivered(first, Delivery::Synced);
        assert_eq!(linked(&jobs, true), host.tenant);
        assert!(linked(&jobs, false).is_null());
        jobs.settle("secret-session", State::Finished);
        assert!(linked(&jobs, true).is_null());
        let done = upload(&mut jobs);
        jobs.upload.as_mut().unwrap().platform = false;
        jobs.delivered(done, Delivery::Synced);
        assert!(linked(&jobs, true).is_null());
        accepted(&mut jobs);
        let second = upload(&mut jobs);
        jobs.delivered(second, Delivery::Synced);
        assert_eq!(linked(&jobs, true), host.tenant);
        jobs.pause(Pause::Disabled);
        assert!(linked(&jobs, true).is_null());
        let probe = upload(&mut jobs);
        jobs.delivered(probe, Delivery::Synced);
        assert!(linked(&jobs, true).is_null());
    }

    #[tokio::test]
    async fn legacy_nodes_preserve_opt_in_and_retry_the_same_reference_slowly() {
        let (folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        assert!(jobs.due(Instant::now()).unwrap().1.is_empty());
        accepted(&mut jobs);
        jobs.settle("secret-session", State::Finished);
        let original = jobs.status()["jobs"].clone();
        for delay in [60, 120, 240, 300, 300] {
            let attempt = upload(&mut jobs);
            assert_eq!(
                serde_json::to_value(&jobs.upload.as_ref().unwrap().sent).unwrap(),
                original
            );
            jobs.delivered(attempt, Delivery::Paused(Pause::Legacy));
            assert_eq!(jobs.status()["enabled"], true);
            assert_eq!(jobs.status()["pause"], "legacy");
            assert_eq!(jobs.status()["pending"], 1);
            assert!(jobs.due(Instant::now() + Duration::from_secs(55)).is_none());
            assert_eq!(jobs.retry.unwrap().1, Duration::from_secs(delay));
        }
        let mut jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["pause"], "legacy");
        assert_eq!(jobs.status()["jobs"], original);
        let uploaded = upload(&mut jobs);
        jobs.delivered(uploaded, Delivery::Synced);
        assert!(jobs.status()["pause"].is_null());
        assert_eq!(jobs.status()["pending"], 0);
        assert!(
            jobs.due(Instant::now() + Duration::from_secs(3600))
                .is_none()
        );
    }

    #[tokio::test]
    async fn explicit_denial_rechecks_without_history_and_never_backfills_a_late_completion() {
        let (_folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        jobs.settle("secret-session", State::Finished);
        let first = upload(&mut jobs);
        jobs.delivered(first, Delivery::Synced);
        assert!(jobs.garden(1, &host.tenant));
        jobs.propose("still-being-admitted", "r");
        let attempt = upload(&mut jobs);
        jobs.delivered(attempt, Delivery::Paused(Pause::Disabled));
        assert_eq!(jobs.status()["enabled"], true);
        assert_eq!(jobs.status()["pause"], "disabled");
        assert_eq!(jobs.status()["pending"], 0);
        assert!(!jobs.garden(2, &host.tenant));
        accepted(&mut jobs);
        assert_eq!(jobs.status()["jobs"].as_array().unwrap().len(), 2);
        assert!(jobs.due(Instant::now() + Duration::from_secs(55)).is_none());
        for result in [
            Delivery::Paused(Pause::Legacy),
            Delivery::Retry,
            Delivery::Synced,
        ] {
            assert_eq!(jobs.status()["pause"], "disabled");
            let probe = upload(&mut jobs);
            assert!(jobs.upload.as_ref().unwrap().sent.is_empty());
            jobs.delivered(probe, result);
        }
        assert!(jobs.status()["pause"].is_null());
        jobs.garden_closed(1, State::Finished);
        jobs.acknowledge("still-being-admitted", "r", true);
        assert_eq!(jobs.status()["pending"], 0);
        assert_eq!(jobs.status()["jobs"][0]["state"], "finished");
        assert!(jobs.due(Instant::now()).is_none());
        accepted(&mut jobs);
        let (_, sent) = jobs.due(Instant::now()).unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].state, State::Running);
        assert_eq!(sent[0].environment, Environment::Mac);
    }

    #[tokio::test]
    async fn a_reconnect_denial_invalidates_same_owner_uploads_and_survives_restart() {
        let (folder, host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        let active = upload(&mut jobs);
        let owner = jobs.owner.clone().unwrap();
        let mut wrong = owner.clone();
        wrong.tenant = "unrelated".into();
        jobs.denied(&wrong, Delivery::Revoked);
        assert_eq!(jobs.status()["pending"], 1);
        jobs.denied(&owner, Delivery::Paused(Pause::Disabled));
        jobs.delivered(active, Delivery::Synced);
        assert_eq!(jobs.status()["pause"], "disabled");
        let mut jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["jobs"][0]["state"], "interrupted");
        assert_eq!(jobs.status()["pending"], 0);
        let probe = upload(&mut jobs);
        assert!(jobs.upload.as_ref().unwrap().sent.is_empty());
        jobs.configure(false).unwrap();
        jobs.delivered(probe, Delivery::Synced);
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
        assert!(
            jobs.due(Instant::now() + Duration::from_secs(3600))
                .is_none()
        );
    }

    #[test]
    fn upgrade_from_052_binds_local_pairings_and_rejects_unpair_even_across_restarts() {
        let (folder, mut host, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        jobs.settle("secret-session", State::Finished);
        let mut old: Value = serde_json::from_slice(&std::fs::read(&jobs.file).unwrap()).unwrap();
        old["owner"].as_object_mut().unwrap().remove("clients");
        old.as_object_mut().unwrap().remove("pause");
        old["recent"][0]
            .as_object_mut()
            .unwrap()
            .remove("local_only");
        std::fs::write(&jobs.file, old.to_string()).unwrap();
        let mut jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["pending"], 1);
        host.clients.push(Client {
            id: "new".into(),
            label: "phone".into(),
            public_key: "new-key".into(),
            this_computer: false,
        });
        jobs.bind(Some(&host));
        assert_eq!(jobs.status()["pending"], 1);
        host.clients.remove(0);
        let jobs = Jobs::load(folder.path(), Some(&host));
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
    }

    #[tokio::test]
    async fn a_delayed_ack_cannot_clear_a_newer_state_or_a_new_registration() {
        let (_folder, _, mut jobs) = fixture();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        let running = upload(&mut jobs);
        jobs.settle("secret-session", State::Finished);
        jobs.delivered(running, Delivery::Synced);
        assert_eq!(jobs.status()["pending"], 1);
        let done = upload(&mut jobs);
        jobs.delivered(done, Delivery::Retry);
        assert_eq!(jobs.status()["pending"], 1);
        assert_eq!(jobs.retry.unwrap().1, Duration::from_secs(1));
        let done = upload(&mut jobs);
        jobs.delivered(done, Delivery::Synced);
        assert_eq!(jobs.status()["pending"], 0);
        assert!(jobs.retry.is_none());
        accepted(&mut jobs);
        let old = upload(&mut jobs);
        jobs.configure(false).unwrap();
        jobs.configure(true).unwrap();
        accepted(&mut jobs);
        jobs.delivered(old, Delivery::Revoked);
        assert_eq!(jobs.status()["pending"], 1);
        let current = upload(&mut jobs);
        jobs.delivered(current, Delivery::Revoked);
        assert_eq!(jobs.status()["enabled"], false);
        assert!(!jobs.file.exists());
    }
}
