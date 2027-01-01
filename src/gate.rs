//! A phone turn uses AI review unless the owner has chosen another policy.
//! Local turns stay independent of the phone's policy.
//!
//! One file per session, written before pi-rs hears what the phone said. It
//! goes away only when the person at the Mac starts a turn and nothing of the
//! phone can still be waiting to run: a failed run, a restarted worker or an
//! automatic continuation may pick up such input later. Unreadable means ask.
use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::path::{Path, PathBuf};

use pi_rs_core::{Event, Result, Session};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Default, Deserialize, Serialize)]
struct Spoken {
    /// Additions to a running turn that the journal has not shown yet.
    steers: Vec<Steer>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Steer {
    text: String,
    /// The journal's last record before it. Older records are other messages.
    after: Option<u64>,
    /// The worker that ran when a local turn first found it unrecorded. Once
    /// that worker is gone, an unrecorded message is lost and cannot run.
    worker: Option<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Mode {
    Confirm,
    Ai,
    Auto,
}

impl Mode {
    /// Legacy clients must never interpret review as unrestricted execution.
    pub fn wire(self) -> &'static str {
        if self == Self::Auto {
            "auto"
        } else {
            "confirm"
        }
    }
}

pub(crate) struct Gate {
    directory: PathBuf,
    file: PathBuf,
    /// Legacy empty files mean manual approval. Older hooks check existence only.
    confirm: PathBuf,
    session: PathBuf,
}

impl Gate {
    pub fn new(remote: &Path, session: &Path) -> Self {
        // Both sides must name one session alike, also through a link.
        let real = session.canonicalize().ok().or_else(|| {
            let folder = session.parent()?.canonicalize().ok()?;
            Some(folder.join(session.file_name()?))
        });
        let session = real.unwrap_or_else(|| session.into());
        let name: String = Sha256::digest(session.as_os_str().as_encoded_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let directory = remote.join("asks");
        Self {
            file: directory.join(format!("{name}.json")),
            confirm: directory.join(format!("{name}.confirm")),
            directory,
            session,
        }
    }

    pub fn asks(&self) -> bool {
        self.confirms() && self.spoken()
    }

    pub fn mode(&self) -> Mode {
        match std::fs::read(&self.confirm) {
            Ok(data) if data == b"auto" => Mode::Auto,
            Ok(data) if data == b"ai" => Mode::Ai,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Mode::Ai,
            _ => Mode::Confirm,
        }
    }

    pub fn confirms(&self) -> bool {
        self.mode() != Mode::Auto
    }

    /// Whether something the phone said may still run. It is kept in every
    /// mode, so a change to confirming covers what is already under way.
    pub fn spoken(&self) -> bool {
        !matches!(self.file.try_exists(), Ok(false))
    }

    pub fn set_mode(&self, mode: Mode) -> Result<()> {
        let _lock = self.lock()?;
        self.write_mode(mode)
    }

    /// The session is gone, and what was kept for it goes too.
    pub fn forget(&self) {
        let mut lock = OsString::from(self.file.as_os_str());
        lock.push(".lock");
        for file in [&self.file, &self.confirm, &PathBuf::from(lock)] {
            let _ = std::fs::remove_file(file);
        }
    }

    fn write_mode(&self, mode: Mode) -> Result<()> {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new_in(&self.directory)?;
        file.write_all(match mode {
            Mode::Confirm => b"",
            Mode::Ai => b"ai",
            Mode::Auto => b"auto",
        })?;
        file.as_file().sync_all()?;
        file.persist(&self.confirm).map_err(|error| error.error)?;
        Ok(())
    }

    fn lock(&self) -> Result<File> {
        crate::store::prepare(&self.directory)?;
        let mut path = OsString::from(self.file.as_os_str());
        path.push(".lock");
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        lock.lock()?;
        Ok(lock)
    }

    fn write(&self, spoken: &Spoken) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.directory)?;
        serde_json::to_writer(&mut file, spoken)?;
        file.as_file().sync_all()?;
        file.persist(&self.file).map_err(|error| error.error)?;
        Ok(())
    }

    fn read(&self) -> Result<Spoken> {
        Ok(serde_json::from_slice(&std::fs::read(&self.file)?)?)
    }

    /// The phone is about to say something here. `steer` may join a running
    /// turn, so it must show up in the journal before the session is clean.
    pub fn phone_speaks(&self, steer: Option<&str>) -> Result<()> {
        let _lock = self.lock()?;
        // Keep older terminal hooks asking the hub during a rolling upgrade.
        if !self.confirm.try_exists()? {
            self.write_mode(Mode::Ai)?;
        }
        let mut spoken = if self.spoken() {
            self.read()?
        } else {
            Spoken::default()
        };
        spoken.steers.extend(steer.map(|text| {
            Steer {
                text: text.into(),
                // Unknown matches nothing, so it keeps asking.
                after: Session::snapshot(&self.session)
                    .ok()
                    .and_then(|session| Some(session.records().last()?.id)),
                worker: None,
            }
        }));
        self.write(&spoken)
    }

    /// What was announced as a steer started its own turn, or was refused.
    pub fn not_a_steer(&self, text: &str) -> Result<()> {
        let _lock = self.lock()?;
        if self.spoken() {
            let mut spoken = self.read()?;
            if let Some(index) = spoken.steers.iter().rposition(|steer| steer.text == text) {
                spoken.steers.remove(index);
                self.write(&spoken)?;
            }
        }
        Ok(())
    }

    /// The person at the Mac starts a turn in this worker process.
    pub fn typed_locally(&self, worker: u32) -> Result<()> {
        if !self.spoken() {
            return Ok(());
        }
        let _lock = self.lock()?;
        let mut spoken = self.read()?;
        let session = Session::snapshot(&self.session)?;
        let mut seen = HashSet::new();
        spoken.steers.retain_mut(|steer| {
            let lost = steer.worker.is_some_and(|before| before != worker);
            steer.worker = Some(worker);
            !lost && !recorded(&session, steer, &mut seen)
        });
        if spoken.steers.is_empty() && !waiting(&session) {
            std::fs::remove_file(&self.file)?;
        } else {
            self.write(&spoken)?;
        }
        Ok(())
    }
}

/// Each record accounts for one message, also when two say the same.
fn recorded(session: &Session, steer: &Steer, seen: &mut HashSet<u64>) -> bool {
    let Some(after) = steer.after else {
        return false;
    };
    session
        .records()
        .iter()
        .filter(|record| record.id > after)
        .any(|record| {
            let text = match &record.event {
                Event::InputQueued { input } => &input.content,
                Event::InputQueuedWithImages { input } => &input.input.content,
                _ => return false,
            };
            *text == steer.text && seen.insert(record.id)
        })
}

fn waiting(session: &Session) -> bool {
    !session.queued_inputs().is_empty()
        || session.pending_extension_boundary_run().is_some()
        || session.pending_before_agent_start_run().is_some()
        || session.pending_custom_trigger().is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_rs_core::{InputKind, QueuedInput};

    struct World {
        root: tempfile::TempDir,
        session: Session,
    }

    impl World {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let mut session = Session::open(root.path().join("s.jsonl")).unwrap();
            session.set_name("test").unwrap();
            Self { root, session }
        }

        fn confirming() -> Self {
            let world = Self::new();
            world.gate().set_mode(Mode::Confirm).unwrap();
            world
        }

        fn gate(&self) -> Gate {
            Gate::new(
                &self.root.path().join("remote"),
                &self.root.path().join("s.jsonl"),
            )
        }

        /// Queue a steer as a worker's journal has it.
        fn queue(self, text: &str) -> tempfile::TempDir {
            let path = self.root.path().join("s.jsonl");
            let mut records = self.session.records().to_vec();
            drop(self.session);
            let input = QueuedInput {
                id: uuid::Uuid::new_v4(),
                kind: InputKind::Steer,
                content: text.into(),
            };
            let last = records.last().unwrap().clone();
            records.push(pi_rs_core::Record {
                id: last.id + 1,
                parent: Some(last.id),
                event: Event::InputQueued { input },
                ..last
            });
            let lines: String = records
                .iter()
                .map(|record| serde_json::to_string(record).unwrap() + "\n")
                .collect();
            std::fs::write(path, lines).unwrap();
            self.root
        }
    }

    #[test]
    fn a_session_the_phone_never_used_does_not_ask() {
        let world = World::new();
        assert!(!world.gate().asks());
        world.gate().typed_locally(1).unwrap();
        assert!(!world.gate().asks());
        // Looking leaves nothing behind.
        assert!(!world.root.path().join("remote").exists());
    }

    #[test]
    fn phone_turns_default_to_review_and_preserve_explicit_modes() {
        let world = World::new();
        let gate = world.gate();
        gate.phone_speaks(None).unwrap();
        assert!(gate.asks());
        assert_eq!(gate.mode(), Mode::Ai);
        assert!(gate.confirm.exists());
        std::fs::write(&gate.confirm, "bad mode").unwrap();
        assert_eq!(gate.mode(), Mode::Confirm);
        // What the phone already started is covered too.
        gate.set_mode(Mode::Confirm).unwrap();
        assert!(gate.asks());
        assert_eq!(gate.mode(), Mode::Confirm);
        gate.set_mode(Mode::Auto).unwrap();
        gate.phone_speaks(None).unwrap();
        assert_eq!(world.gate().mode(), Mode::Auto);
        assert!(!gate.asks());
    }

    #[test]
    fn a_turn_typed_on_the_mac_ends_it() {
        let world = World::confirming();
        world.gate().phone_speaks(None).unwrap();
        assert!(world.gate().asks());
        world.gate().typed_locally(1).unwrap();
        assert!(!world.gate().asks());
    }

    #[test]
    fn a_steer_keeps_asking_until_it_was_recorded_and_ran() {
        let world = World::confirming();
        let gate = world.gate();
        gate.phone_speaks(Some("x")).unwrap();
        gate.typed_locally(1).unwrap();
        assert!(gate.asks(), "not recorded");
        let _root = world.queue("x");
        gate.typed_locally(1).unwrap();
        assert!(gate.asks(), "recorded, but still queued");
        assert!(gate.read().unwrap().steers.is_empty());
    }

    #[test]
    fn an_older_message_with_the_same_words_does_not_count() {
        let world = World::confirming();
        let gate = world.gate();
        let _root = world.queue("continue");
        gate.phone_speaks(Some("continue")).unwrap();
        gate.typed_locally(1).unwrap();
        assert_eq!(gate.read().unwrap().steers.len(), 1);
    }

    #[test]
    fn a_message_that_was_lost_with_its_worker_stops_asking() {
        let world = World::confirming();
        let gate = world.gate();
        gate.phone_speaks(Some("/skill:x y")).unwrap();
        gate.typed_locally(1).unwrap();
        gate.typed_locally(1).unwrap();
        assert!(gate.asks(), "its worker may still queue it");
        gate.typed_locally(2).unwrap();
        assert!(!gate.asks());
    }

    #[test]
    fn a_message_that_started_its_own_turn_is_no_steer() {
        let world = World::confirming();
        world.gate().phone_speaks(Some("x")).unwrap();
        world.gate().phone_speaks(Some("x")).unwrap();
        world.gate().not_a_steer("x").unwrap();
        world.gate().typed_locally(1).unwrap();
        assert!(world.gate().asks(), "one of the two is still open");
        world.gate().not_a_steer("x").unwrap();
        assert!(world.gate().asks(), "only a local turn ends it");
        world.gate().typed_locally(1).unwrap();
        assert!(!world.gate().asks());
    }

    #[test]
    fn anything_unreadable_asks() {
        let world = World::confirming();
        let gate = world.gate();
        gate.phone_speaks(None).unwrap();
        std::fs::write(&gate.file, "{").unwrap();
        assert!(gate.typed_locally(1).is_err() && gate.asks());
        assert!(gate.phone_speaks(None).is_err() && gate.asks());
        drop(world.session);
        std::fs::write(&gate.file, r#"{"steers":[]}"#).unwrap();
        std::fs::write(world.root.path().join("s.jsonl"), "{").unwrap();
        assert!(gate.typed_locally(1).is_err() && gate.asks());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_names_the_same_session() {
        let world = World::confirming();
        let link = world.root.path().join("link");
        std::os::unix::fs::symlink(world.root.path(), &link).unwrap();
        let remote = world.root.path().join("remote");
        Gate::new(&remote, &link.join("s.jsonl"))
            .phone_speaks(None)
            .unwrap();
        assert!(world.gate().asks());
        let new = |folder: &Path| Gate::new(&remote, &folder.join("new.jsonl")).file;
        assert_eq!(new(&link), new(world.root.path()));
    }
}
