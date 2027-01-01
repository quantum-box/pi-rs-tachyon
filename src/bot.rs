//! What Tachyon Bots asked this Mac to do, for the phone to read.
//!
//! `tachyon worker own` (in tachyon-sdk) runs pi-rs for a Bot in a sandbox
//! without extensions, and keeps each conversation beside its own clone:
//!
//! ```text
//! <root>/<worker>/workspaces/<id>/session/session.jsonl   written by pi-rs
//! <root>/<worker>/workspaces/<id>/state.json              written by the worker
//! <root>/<worker>/jobs/<job>/workspace                    names <id> during a turn
//! ```
//!
//! Only the worker continues such a conversation. A turn started here would
//! run outside the sandbox, and its changes would miss the pull request.
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde::Deserialize;

/// A worker ends a turn after two hours. An older mark belongs to a worker
/// that was stopped and did not come back.
const LONGEST_TURN: Duration = Duration::from_secs(3 * 60 * 60);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Bot {
    /// The Coding Job that the conversation started with. Tachyon Cloud takes
    /// what the person adds under it.
    pub job: String,
    /// The clone that pi-rs works in.
    pub work: PathBuf,
    /// The repository's name without its owner.
    pub repository: Option<String>,
    /// The same with its owner.
    pub full_name: Option<String>,
    pub pull_request: Option<String>,
    pub running: bool,
}

#[derive(Default, Deserialize)]
struct State {
    repository: Option<String>,
    pr_url: Option<String>,
}

pub(crate) fn root() -> PathBuf {
    std::env::var_os("HOME")
        .map(|home| PathBuf::from(home).join(".tachyon").join("own-worker"))
        .unwrap_or_default()
}

fn entries(directory: &Path) -> impl Iterator<Item = PathBuf> + use<> {
    std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
}

/// The conversation files. The sandbox can write beside them, so a link in
/// their place is left out.
pub(crate) fn files(root: &Path) -> Vec<PathBuf> {
    if root.as_os_str().is_empty() {
        return Vec::new();
    }
    entries(root)
        .flat_map(|worker| entries(&worker.join("workspaces")))
        .map(|workspace| workspace.join("session").join("session.jsonl"))
        .filter(|path| {
            path.symlink_metadata().is_ok_and(|found| found.is_file())
                && path
                    .parent()
                    .and_then(|folder| folder.symlink_metadata().ok())
                    .is_some_and(|found| found.is_dir())
        })
        .collect()
}

impl Bot {
    /// What the worker recorded about the conversation in `path`.
    pub fn of(root: &Path, path: &Path) -> Option<Self> {
        if root.as_os_str().is_empty() {
            return None;
        }
        let parts: Vec<_> = path.strip_prefix(root).ok()?.iter().collect();
        let [worker, workspaces, id, session, file] = parts[..] else {
            return None;
        };
        if workspaces != "workspaces" || session != "session" || file != "session.jsonl" {
            return None;
        }
        let worker = root.join(worker);
        let workspace = worker.join("workspaces").join(id);
        let state: State = std::fs::read(workspace.join("state.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        let running = entries(&worker.join("jobs")).any(|job| {
            let mark = job.join("workspace");
            std::fs::read_to_string(&mark).is_ok_and(|named| id == named.trim())
                && mark
                    .metadata()
                    .and_then(|found| found.modified())
                    .is_ok_and(|since| {
                        SystemTime::now()
                            .duration_since(since)
                            .is_ok_and(|age| age < LONGEST_TURN)
                    })
        });
        Some(Self {
            job: id.to_string_lossy().into_owned(),
            work: workspace.join("work"),
            repository: state
                .repository
                .as_deref()
                .and_then(|name| name.rsplit('/').next())
                .filter(|name| !name.is_empty())
                .map(str::to_owned),
            full_name: state.repository.filter(|name| name.contains('/')),
            pull_request: state
                .pr_url
                .filter(|url| url.starts_with("https://github.com/")),
            running,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A conversation of a worker, as tachyon-sdk leaves it on the disk.
    pub(crate) fn conversation(root: &Path, id: &str) -> PathBuf {
        let workspace = root.join("mac").join("workspaces").join(id);
        std::fs::create_dir_all(workspace.join("session")).unwrap();
        std::fs::create_dir_all(workspace.join("work")).unwrap();
        std::fs::write(
            workspace.join("state.json"),
            r#"{"repository":"acme/app","base":"main","branch":null,"pr_url":null}"#,
        )
        .unwrap();
        let path = workspace.join("session").join("session.jsonl");
        let mut session = pi_rs_core::Session::open(&path).unwrap();
        session
            .set_working_directory(&workspace.join("work"))
            .unwrap();
        path
    }

    pub(crate) fn start_turn(root: &Path, id: &str) {
        let job = root.join("mac").join("jobs").join("job1");
        std::fs::create_dir_all(&job).unwrap();
        std::fs::write(job.join("workspace"), id).unwrap();
    }

    pub(crate) fn end_turn(root: &Path) {
        std::fs::remove_dir_all(root.join("mac").join("jobs")).unwrap();
    }

    #[test]
    fn a_workers_conversation_says_what_it_is_for() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let path = conversation(root, "W1");
        assert_eq!(files(root), vec![path.clone()]);
        let bot = Bot::of(root, &path).unwrap();
        assert_eq!(bot.repository.as_deref(), Some("app"));
        assert_eq!(bot.full_name.as_deref(), Some("acme/app"));
        assert_eq!(bot.job, "W1");
        assert!(bot.work.ends_with("W1/work"));
        assert!(!bot.running && bot.pull_request.is_none());

        start_turn(root, "W2");
        assert!(!Bot::of(root, &path).unwrap().running);
        start_turn(root, "W1");
        assert!(Bot::of(root, &path).unwrap().running);
        let mark = std::fs::File::options()
            .write(true)
            .open(root.join("mac/jobs/job1/workspace"))
            .unwrap();
        mark.set_modified(SystemTime::now() - 2 * LONGEST_TURN)
            .unwrap();
        assert!(!Bot::of(root, &path).unwrap().running);

        let state = root.join("mac/workspaces/W1/state.json");
        std::fs::write(
            &state,
            r#"{"repository":"acme/app","pr_url":"https://github.com/acme/app/pull/7"}"#,
        )
        .unwrap();
        let url = Bot::of(root, &path).unwrap().pull_request;
        assert_eq!(url.as_deref(), Some("https://github.com/acme/app/pull/7"));
        std::fs::write(&state, r#"{"pr_url":"javascript:alert(1)"}"#).unwrap();
        assert!(Bot::of(root, &path).unwrap().pull_request.is_none());
        assert!(Bot::of(root, &root.join("session.jsonl")).is_none());
        assert!(files(Path::new("")).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_in_the_place_of_a_conversation_is_left_out() {
        let root = tempfile::tempdir().unwrap();
        let path = conversation(root.path(), "W1");
        let elsewhere = root.path().join("elsewhere.jsonl");
        std::fs::rename(&path, &elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
        assert!(files(root.path()).is_empty());
    }
}
