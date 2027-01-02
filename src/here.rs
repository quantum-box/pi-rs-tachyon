//! Lets the Tachyon AI app on this computer connect by itself.
//!
//! The app reads one file that only this computer's user can read. Whoever can
//! read it can also read the key of this computer beside it, so it opens
//! nothing new. What it holds works once, and only for the same account.
use std::path::{Path, PathBuf};

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};

use crate::store;

/// Apart from the other files: the sandboxed app may read this directory only.
pub(crate) fn file(directory: &Path) -> PathBuf {
    directory.join("app").join("link.json")
}

pub(crate) struct Offer {
    /// Opens the handshake while no code is shown.
    pub secret: [u8; 32],
    /// Said inside the handshake in place of the owner's answer.
    proof: [u8; 32],
    written: Option<Value>,
}

impl Offer {
    pub fn new() -> Result<Self> {
        Ok(Self {
            secret: random()?,
            proof: random()?,
            written: None,
        })
    }

    /// Whether `said` is the proof. It works once.
    pub fn take(&mut self, said: &Value) -> bool {
        let Some(said) = said.as_str().and_then(decode) else {
            return false;
        };
        let differs = said
            .iter()
            .zip(&self.proof)
            .fold(0, |differs, (a, b)| differs | (a ^ b));
        if differs != 0 {
            return false;
        }
        let Ok(next) = Self::new() else {
            return false;
        };
        self.secret = next.secret;
        self.proof = next.proof;
        true
    }

    /// Keep the file as it should be: with this link, or gone.
    pub fn show(&mut self, directory: &Path, link: Option<String>) -> Result<()> {
        let wanted = link.map(|link| json!({"v":1,"link":link,"proof":encode(&self.proof)}));
        if wanted == self.written {
            return Ok(());
        }
        let Some(value) = wanted else {
            hide(directory);
            self.written = None;
            return Ok(());
        };
        let path = file(directory);
        let parent = directory.join("app");
        store::prepare(&parent)?;
        // Readable by its owner only, and never half written.
        let mut temporary = tempfile::Builder::new()
            .prefix(".link")
            .tempfile_in(&parent)?;
        serde_json::to_writer(&mut temporary, &value)?;
        temporary
            .persist(path)
            .map_err(|error| Error::Io(error.error))?;
        self.written = Some(value);
        Ok(())
    }
}

pub(crate) fn hide(directory: &Path) {
    let _ = std::fs::remove_file(file(directory));
}

/// What the app reads from a code or from the file.
pub(crate) fn link(host: &store::Host, secret: &[u8; 32]) -> String {
    format!(
        "tachyon-ai://pi-remote?v=1&host={}&key={}&secret={}",
        host.id.as_deref().unwrap_or_default(),
        host.public_key,
        encode(secret)
    )
}

/// A fresh private key is 32 bytes from the system's generator.
pub(crate) fn random() -> Result<[u8; 32]> {
    <[u8; 32]>::try_from(crate::cipher::generate()?.private)
        .map_err(|_| Error::Config("could not create a secret".into()))
}

fn encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn decode(text: &str) -> Option<[u8; 32]> {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()?
        .try_into()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_proof_works_once_and_only_this_user_reads_it() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let mut offer = Offer::new().unwrap();
        offer.show(directory.path(), Some("a".into())).unwrap();
        let path = file(directory.path());
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().unwrap()), 0o700);
        let read = || -> Value { serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap() };
        let first = read()["proof"].clone();
        for wrong in [
            json!(null),
            json!(""),
            json!("AAAA"),
            json!(encode(&[0; 32])),
        ] {
            assert!(!offer.take(&wrong));
        }
        assert!(offer.take(&first));
        assert!(!offer.take(&first));
        offer.show(directory.path(), Some("a".into())).unwrap();
        assert_ne!(read()["proof"], first);
        offer.show(directory.path(), None).unwrap();
        assert!(!path.exists());
    }
}
