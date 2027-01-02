//! This Mac's identity and the phones its owner paired with it.
//!
//! The list here decides who is admitted. The server can only shorten it.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use pi_rs_core::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Client {
    pub id: String,
    pub label: String,
    pub public_key: String,
    /// The app on this computer, which came in without a code.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub this_computer: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Host {
    /// Set once the server knows this Mac.
    pub id: Option<String>,
    pub label: String,
    pub tenant: String,
    private_key: String,
    pub public_key: String,
    pub clients: Vec<Client>,
    /// The registration whose owner lets their Bots read the sessions here.
    /// A new registration starts without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_with_bots: Option<String>,
    /// The owner removed the app on this computer. It needs a code again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refuses_this_computer: bool,
}

impl Host {
    pub fn new(label: String, tenant: String) -> Result<Self> {
        let pair = crate::cipher::generate()?;
        Ok(Self {
            id: None,
            label,
            tenant,
            private_key: crate::cipher::hex(&pair.private),
            public_key: crate::cipher::hex(&pair.public),
            clients: Vec::new(),
            shared_with_bots: None,
            refuses_this_computer: false,
        })
    }

    pub fn shares_with_bots(&self) -> bool {
        self.id.is_some() && self.id == self.shared_with_bots
    }

    /// Forget the other phones. Sharing ends with the last one: whoever pairs
    /// later decides again.
    pub fn keep_clients(&mut self, keep: impl FnMut(&Client) -> bool) {
        self.clients.retain(keep);
        if self.clients.is_empty() {
            self.shared_with_bots = None;
        }
    }

    pub fn private(&self) -> Result<[u8; 32]> {
        crate::cipher::parse_key(&self.private_key)
            .ok_or_else(|| Error::Config("the remote device key is damaged".into()))
    }

    pub fn client(&self, public_key: &str) -> Option<&Client> {
        self.clients
            .iter()
            .find(|client| client.public_key == public_key)
    }
}

/// Where pi-rs keeps its own files.
pub(crate) fn agent_dir() -> PathBuf {
    ["PI_RS_HOME", "PI_CODING_AGENT_DIR"]
        .into_iter()
        .find_map(std::env::var_os)
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".pi-rs")))
        .unwrap_or_else(|| std::env::temp_dir().join("pi-rs"))
}

pub(crate) fn directory() -> PathBuf {
    agent_dir().join("remote")
}

pub(crate) fn load(directory: &Path) -> Result<Option<Host>> {
    match std::fs::read(directory.join("host.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| Error::Config("the remote device file is damaged".into())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The key sits next to pi-rs's provider credentials with the same protection:
/// readable by its owner only. Keychain access would ask again after every
/// update of the unsigned executable, while nobody is at the Mac.
pub(crate) fn save(directory: &Path, host: &Host) -> Result<()> {
    prepare(directory)?;
    let mut file = tempfile::Builder::new()
        .prefix(".host")
        .tempfile_in(directory)?;
    serde_json::to_writer(&mut file, host)?;
    file.as_file().sync_all()?;
    file.persist(directory.join("host.json"))
        .map_err(|error| Error::Io(error.error))?;
    Ok(())
}

/// Conversations the owner put away, each with its last change at that time.
/// One that was continued since then is back in the list by itself.
#[derive(Clone, Default)]
pub(crate) struct Archive(BTreeMap<String, u64>);

impl Archive {
    pub fn load(directory: &Path) -> Result<Self> {
        match std::fs::read(directory.join("archive.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Self)
                .map_err(|_| Error::Config("the list of archived sessions is damaged".into())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    /// `summary` is what the phone is shown of a session.
    pub fn holds(&self, summary: &serde_json::Value) -> bool {
        summary["state"] == "idle"
            && summary["id"]
                .as_str()
                .and_then(|id| self.0.get(id))
                .is_some_and(|put_away| {
                    summary["updated_at"]
                        .as_u64()
                        .is_some_and(|updated| updated <= *put_away)
                })
    }

    /// Put a session away as it was at `updated`, or take it back.
    pub fn set(&mut self, directory: &Path, id: &str, updated: Option<u64>) -> Result<()> {
        let mut next = self.0.clone();
        match updated {
            Some(updated) => next.insert(id.to_owned(), updated),
            None => next.remove(id),
        };
        if next == self.0 {
            return Ok(());
        }
        prepare(directory)?;
        let mut file = tempfile::Builder::new()
            .prefix(".archive")
            .tempfile_in(directory)?;
        serde_json::to_writer(&mut file, &next)?;
        file.as_file().sync_all()?;
        file.persist(directory.join("archive.json"))
            .map_err(|error| Error::Io(error.error))?;
        self.0 = next;
        Ok(())
    }
}

/// Folders the owner added from the app. They can start a conversation even
/// before pi-rs has used them, and stay after a restart.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Folders(Vec<PathBuf>);

impl Folders {
    pub fn load(directory: &Path) -> Result<Self> {
        match std::fs::read(directory.join("folders.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Self)
                .map_err(|_| Error::Config("the list of folders is damaged".into())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    pub fn list(&self) -> &[PathBuf] {
        &self.0
    }

    pub fn contains(&self, folder: &Path) -> bool {
        self.0.iter().any(|known| known == folder)
    }

    /// Adds `folder` and keeps the list in `folders.json`. Returns whether it was new.
    pub fn add(&mut self, directory: &Path, folder: &Path) -> Result<bool> {
        if self.contains(folder) {
            return Ok(false);
        }
        let mut next = self.0.clone();
        next.push(folder.to_path_buf());
        prepare(directory)?;
        let mut file = tempfile::Builder::new()
            .prefix(".folders")
            .tempfile_in(directory)?;
        serde_json::to_writer(&mut file, &next)?;
        file.as_file().sync_all()?;
        file.persist(directory.join("folders.json"))
            .map_err(|error| Error::Io(error.error))?;
        self.0 = next;
        Ok(true)
    }
}

pub(crate) fn prepare(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removing_the_last_phone_ends_sharing_with_bots() {
        let mut host = Host::new("Mac".into(), "tn".into()).unwrap();
        host.id = Some("rh".into());
        host.shared_with_bots = host.id.clone();
        host.clients = ["a", "b"]
            .map(|id| Client {
                id: id.into(),
                label: "iPhone".into(),
                public_key: id.into(),
                this_computer: false,
            })
            .into();
        host.keep_clients(|client| client.id != "a");
        assert!(host.shares_with_bots());
        host.keep_clients(|client| client.id != "b");
        assert!(host.clients.is_empty() && !host.shares_with_bots());
    }

    #[test]
    fn the_key_file_is_private_and_round_trips() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("remote");
        assert!(load(&directory).unwrap().is_none());
        let mut host = Host::new("Mac".into(), "tn_1".into()).unwrap();
        host.clients.push(Client {
            id: "rhp_1".into(),
            label: "iPhone".into(),
            public_key: "a".repeat(64),
            this_computer: false,
        });
        save(&directory, &host).unwrap();
        let read = load(&directory).unwrap().unwrap();
        assert_eq!(read.private().unwrap(), host.private().unwrap());
        assert!(read.client(&"a".repeat(64)).is_some());
        assert!(read.client(&"b".repeat(64)).is_none());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |path: &Path| path.metadata().unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&directory), 0o700);
            assert_eq!(mode(&directory.join("host.json")), 0o600);
        }
        std::fs::write(directory.join("host.json"), "{").unwrap();
        assert!(load(&directory).is_err());
    }
}
