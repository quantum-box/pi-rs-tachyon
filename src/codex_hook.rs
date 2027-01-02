//! Lets the phone answer a question of a Codex that is open at the computer.
//!
//! Codex runs a `PermissionRequest` hook before it asks. The hook passes the
//! question to the background process, which takes it only for a run that the
//! phone started. In every other case, and when anything fails, the hook says
//! nothing and Codex asks at the computer as usual.
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};

use crate::{approval, hub, service, store};

const EVENT: &str = "PermissionRequest";
const NAME: &str = "codex-hook";
/// The phone's time ends first, so that Codex can still ask at the computer.
const SECONDS: u64 = approval::TIMEOUT.as_secs() + 60;

/// What Codex runs. Codex reads silence as "no decision".
pub(crate) fn run() -> Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let Ok(asked) = serde_json::from_str::<Value>(&input) else {
        return Ok(());
    };
    let stream = UnixStream::connect(hub::socket(&store::directory()));
    if let Some(allowed) = stream.ok().and_then(|stream| ask(stream, &asked)) {
        println!("{}", decision(allowed));
        std::io::stdout().flush()?;
    }
    Ok(())
}

fn ask(mut stream: UnixStream, asked: &Value) -> Option<bool> {
    // An older background process does not answer at all.
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    service::say(&mut stream, &json!({"type":"codex_ask","asked":asked})).ok()?;
    let mut lines = BufReader::new(stream.try_clone().ok()?);
    let mut next = || {
        let mut line = String::new();
        lines.read_line(&mut line).ok()?;
        serde_json::from_str::<Value>(&line).ok()
    };
    if next()?["type"] != "asking" {
        return None;
    }
    stream
        .set_read_timeout(Some(Duration::from_secs(SECONDS)))
        .ok()?;
    next()?["allowed"].as_bool()
}

fn decision(allowed: bool) -> Value {
    let decision = if allowed {
        json!({"behavior":"allow"})
    } else {
        json!({"behavior":"deny","message":"The user did not allow this on the phone."})
    };
    json!({"hookSpecificOutput":{"hookEventName":EVENT,"decision":decision}})
}

/// The question for the phone, in the words of the other questions.
pub(crate) fn question(asked: &Value) -> Option<String> {
    let name = match asked["tool_name"].as_str()? {
        "Bash" => "bash",
        name => name,
    };
    let mut args = asked["tool_input"].clone();
    let reason = args
        .as_object_mut()
        .and_then(|args| args.shift_remove("description"));
    // This is what every question of Codex to leave its sandbox says.
    if args["sandbox_permissions"] == "require_escalated"
        && let Some(args) = args.as_object_mut()
    {
        args.shift_remove("sandbox_permissions");
    }
    let args = crate::agent::shown(args);
    Some(json!({"toolName":name,"args":args,"reason":reason}).to_string())
}

/// Whether Codex was told to run the hook. Its owner also has to trust it there.
pub(crate) fn installed(home: &Path) -> bool {
    std::fs::read_to_string(home.join("hooks.json"))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .is_some_and(|hooks| {
            groups(&hooks).iter().any(|group| {
                group["hooks"]
                    .as_array()
                    .is_some_and(|all| all.iter().any(ours))
            })
        })
}

fn groups(hooks: &Value) -> &[Value] {
    hooks["hooks"][EVENT].as_array().map_or(&[], Vec::as_slice)
}

fn ours(hook: &Value) -> bool {
    hook["command"]
        .as_str()
        .is_some_and(|command| command.ends_with(&format!("pi-remote' {NAME}")))
}

/// Add the hook to Codex's `hooks.json`, or take it out. The others stay as
/// they are and in their places, because Codex trusts them by both.
pub(crate) fn set(home: &Path, program: &Path, on: bool) -> Result<()> {
    let file = home.join("hooks.json");
    let broken = || Error::Config(format!("{} is not readable", file.display()));
    let mut hooks = match std::fs::read_to_string(&file) {
        Ok(text) => serde_json::from_str::<Value>(&text).map_err(|_| broken())?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => json!({}),
        Err(error) => return Err(error.into()),
    };
    if installed(home) == on {
        return Ok(());
    }
    let events = hooks
        .as_object_mut()
        .ok_or_else(broken)?
        .entry("hooks")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(broken)?;
    let groups = events
        .entry(EVENT)
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(broken)?;
    if on {
        let program = program
            .to_str()
            .ok_or_else(|| Error::Config("the path of pi-remote is not readable".into()))?
            .replace('\'', r"'\''");
        groups.push(json!({"hooks":[{
            "type":"command","command":format!("'{program}' {NAME}"),"timeout":SECONDS,
            "statusMessage":"スマホに確認を送っています"
        }]}));
    } else {
        for group in groups.iter_mut() {
            if let Some(all) = group["hooks"].as_array_mut() {
                all.retain(|hook| !ours(hook));
            }
        }
        groups.retain(|group| group["hooks"].as_array().is_none_or(|all| !all.is_empty()));
        if groups.is_empty() {
            events.shift_remove(EVENT);
        }
    }
    // Through a link, as some people keep their settings elsewhere.
    let file = file.canonicalize().unwrap_or(file);
    let fresh = file.with_extension("json.pi-remote");
    std::fs::write(
        &fresh,
        format!("{}\n", serde_json::to_string_pretty(&hooks)?),
    )?;
    if let Ok(kept) = file.metadata() {
        std::fs::set_permissions(&fresh, kept.permissions())?;
    }
    std::fs::rename(&fresh, &file)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hook_is_added_and_removed_beside_others() {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("hooks.json");
        let read =
            || serde_json::from_str::<Value>(&std::fs::read_to_string(&file).unwrap()).unwrap();
        let program = Path::new("/a b/pi-remote");
        set(home.path(), program, false).unwrap();
        assert!(!file.exists());
        let other = json!({"description":"mine","hooks":{"PreToolUse":[{"hooks":[
            {"type":"command","command":"x"}]}],"PermissionRequest":[{"hooks":[
            {"type":"command","command":"y"}]}]}});
        std::fs::write(&file, other.to_string()).unwrap();
        for _ in 0..2 {
            set(home.path(), program, true).unwrap();
            let now = read();
            assert!(installed(home.path()));
            assert_eq!(now["hooks"]["PreToolUse"], other["hooks"]["PreToolUse"]);
            let asks = now["hooks"][EVENT].as_array().unwrap();
            assert_eq!(asks.len(), 2);
            assert_eq!(asks[0], other["hooks"][EVENT][0]);
            assert_eq!(
                asks[1]["hooks"][0]["command"],
                "'/a b/pi-remote' codex-hook"
            );
        }
        set(home.path(), program, false).unwrap();
        assert_eq!(read(), other);
        std::fs::write(&file, "{").unwrap();
        assert!(set(home.path(), program, true).is_err());
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "{");
    }

    #[test]
    fn a_question_shows_all_that_would_run() {
        let asked = json!({"tool_name":"Bash","tool_input":{"command":"make",
            "description":"May I?","sandbox_permissions":"require_escalated"}});
        let shown: Value = serde_json::from_str(&question(&asked).unwrap()).unwrap();
        assert_eq!(
            shown,
            json!({"toolName":"bash","args":{"command":"make"},"reason":"May I?"})
        );
        let more = json!({"tool_name":"Bash","tool_input":{"command":"make","network":true}});
        let shown: Value = serde_json::from_str(&question(&more).unwrap()).unwrap();
        assert_eq!(shown["args"]["network"], true);
        assert!(question(&json!({})).is_none());
    }

    #[test]
    fn silence_leaves_the_question_to_the_computer() {
        for (answer, expected) in [
            ("", None),
            ("{\"type\":\"pass\"}\n", None),
            ("{\"type\":\"asking\"}\n", None),
            ("{\"type\":\"asking\"}\n{\"type\":\"pass\"}\n", None),
            ("{\"type\":\"asking\"}\n{\"allowed\":true}\n", Some(true)),
            ("{\"type\":\"asking\"}\n{\"allowed\":false}\n", Some(false)),
        ] {
            let (ours, mut theirs) = UnixStream::pair().unwrap();
            theirs.write_all(answer.as_bytes()).unwrap();
            theirs.shutdown(std::net::Shutdown::Write).unwrap();
            assert_eq!(ask(ours, &json!({})), expected, "{answer}");
        }
    }
}
