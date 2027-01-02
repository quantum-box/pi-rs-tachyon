//! Commands that the person allowed for good: the very same command, in the
//! very same folder, and nothing that resembles it.
use std::path::Path;

use pi_rs_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Enough to read through on a phone.
const MOST: usize = 200;

/// What a question is about, if it can be allowed for good.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Command {
    pub folder: String,
    pub command: String,
}

impl Command {
    /// `message` is the question of a tool in a session of `folder`. Whatever
    /// asks for more than a plain command is a question each time.
    pub fn of(folder: &Path, message: &str) -> Option<Self> {
        let request: Value = serde_json::from_str(message).ok()?;
        let args = &request["args"];
        if request["toolName"] != "bash"
            || !args
                .as_object()?
                .keys()
                .all(|key| matches!(key.as_str(), "command" | "cwd" | "timeout"))
            || crate::review::blocked(args)
        {
            return None;
        }
        let command = args["command"]
            .as_str()
            .filter(|text| !text.trim().is_empty())?;
        let folder = match &args["cwd"] {
            Value::Null => folder.to_owned(),
            Value::String(own) => folder.join(own),
            _ => return None,
        };
        // A link that points elsewhere later names another folder.
        Some(Self {
            folder: folder.canonicalize().ok()?.to_str()?.to_owned(),
            command: command.to_owned(),
        })
    }
}

#[derive(Clone, Deserialize, Serialize)]
struct Rule {
    id: String,
    folder: String,
    command: String,
    created_at: i64,
}

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Rules(Vec<Rule>);

impl Rules {
    pub fn load(directory: &Path) -> Result<Self> {
        match std::fs::read(directory.join("allowed.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|_| Error::Config("the list of allowed commands is damaged".into())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    pub fn cover(&self, asked: &Command) -> bool {
        self.0
            .iter()
            .any(|rule| rule.folder == asked.folder && rule.command == asked.command)
    }

    /// The newest first, for the phone.
    pub fn shown(&self) -> Vec<&impl Serialize> {
        self.0.iter().rev().collect()
    }

    pub fn add(&mut self, directory: &Path, asked: &Command) -> Result<()> {
        if self.cover(asked) {
            return Ok(());
        }
        if self.0.len() >= MOST {
            return Err(Error::Config(
                "too many commands are always allowed; remove some first".into(),
            ));
        }
        self.0.push(Rule {
            id: uuid::Uuid::new_v4().to_string(),
            folder: asked.folder.clone(),
            command: asked.command.clone(),
            created_at: chrono::Utc::now().timestamp_millis(),
        });
        self.save(directory)
    }

    /// Whether there was such a rule.
    pub fn remove(&mut self, directory: &Path, id: &str) -> Result<bool> {
        let before = self.0.len();
        self.0.retain(|rule| rule.id != id);
        if self.0.len() == before {
            return Ok(false);
        }
        self.save(directory).map(|()| true)
    }

    fn save(&self, directory: &Path) -> Result<()> {
        crate::store::prepare(directory)?;
        let mut file = tempfile::Builder::new()
            .prefix(".allowed")
            .tempfile_in(directory)?;
        serde_json::to_writer(&mut file, self)?;
        file.as_file().sync_all()?;
        file.persist(directory.join("allowed.json"))
            .map_err(|error| Error::Io(error.error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn asked(folder: &Path, tool: &str, args: Value) -> Option<Command> {
        Command::of(folder, &json!({"toolName":tool,"args":args}).to_string())
    }

    #[test]
    fn only_a_plain_command_can_be_allowed_for_good() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path();
        std::fs::create_dir(folder.join("in")).unwrap();
        let plain = asked(folder, "bash", json!({"command":"make"})).unwrap();
        for same in [
            json!({"command":"make","timeout":5}),
            json!({"command":"make","cwd":folder}),
            json!({"command":"make","cwd":"in/.."}),
        ] {
            assert_eq!(asked(folder, "bash", same), Some(plain.clone()));
        }
        for other in [
            json!({"command":"make "}),
            json!({"command":"make test"}),
            json!({"command":"make","cwd":"in"}),
        ] {
            assert_ne!(asked(folder, "bash", other).unwrap(), plain);
        }
        for never in [
            json!({"command":" "}),
            json!({"command":["make"]}),
            json!({"command":"make","cwd":7}),
            json!({"command":"make","cwd":"gone"}),
            json!({"command":"make","additionalPermissions":{}}),
            json!({"command":"make","run_in_background":true}),
            json!({"command":"cat ~/.ssh/id_rsa"}),
            json!({"truncated":"too large"}),
            json!("make"),
        ] {
            assert_eq!(asked(folder, "bash", never.clone()), None, "{never}");
        }
        for tool in ["edit", "network", "mcp__mail__send"] {
            assert_eq!(asked(folder, tool, json!({"command":"make"})), None);
        }
    }

    #[test]
    fn a_rule_lasts_until_it_is_removed() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("remote");
        let make = Command {
            folder: "/a".into(),
            command: "make".into(),
        };
        let mut rules = Rules::load(&directory).unwrap();
        rules.add(&directory, &make).unwrap();
        rules.add(&directory, &make).unwrap();
        let mut rules = Rules::load(&directory).unwrap();
        assert!(rules.cover(&make));
        for (folder, command) in [("/a/b", "make"), ("/a", "make x")] {
            assert!(!rules.cover(&Command {
                folder: folder.into(),
                command: command.into()
            }));
        }
        let shown = json!(rules.shown());
        assert_eq!(shown.as_array().unwrap().len(), 1);
        assert!(!rules.remove(&directory, "other").unwrap());
        let id = shown[0]["id"].as_str().unwrap();
        assert!(rules.remove(&directory, id).unwrap());
        assert!(!Rules::load(&directory).unwrap().cover(&make));
        std::fs::write(directory.join("allowed.json"), "{").unwrap();
        assert!(Rules::load(&directory).is_err());
    }
}
