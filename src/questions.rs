//! What the owner's own Bot asks this computer about its sessions, while the
//! owner waits for the Bot's answer. Nothing leaves this computer unasked, and
//! nothing but the list or the one session that was asked for. Off until the
//! owner turns it on (`pi-remote bots on`).
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::transcript::cut;

/// What the server takes of one answer, with room for its frame.
const ANSWER_BYTES: usize = 64 * 1024;
const TRANSCRIPT_BYTES: usize = 24 * 1024;
const MESSAGE_BYTES: usize = 4 * 1024;
const TITLE_BYTES: usize = 200;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub(crate) struct Question {
    pub id: String,
    /// The session to read. Without one, the list is asked for.
    #[serde(default)]
    pub session: Option<String>,
}

pub(crate) fn not_shared() -> Value {
    json!({"status":"not_shared"})
}

pub(crate) fn missing() -> Value {
    json!({"status":"missing"})
}

/// A session as a Bot is told of it, from what a phone's list shows.
fn told(summary: &Value) -> Value {
    let text = |key: &str| summary[key].as_str().unwrap_or_default();
    let mut told = json!({
        "id":text("id"),"title":cut(text("title"), TITLE_BYTES),
        "folder":text("folder"),"state":text("state")
    });
    if let Some(agent) = summary["agent"].as_str() {
        told["agent"] = json!(agent);
    }
    if let Some(updated) = summary["updated_at"]
        .as_i64()
        .filter(|updated| *updated > 0)
        .and_then(DateTime::<Utc>::from_timestamp_millis)
    {
        told["updated_at"] = json!(updated);
    }
    told
}

/// The newest sessions that fit one answer.
pub(crate) fn sessions(listed: &[Value]) -> Value {
    let mut size = 0;
    let sessions: Vec<Value> = listed
        .iter()
        .map(told)
        .take_while(|session| {
            size += session.to_string().len() + 1;
            size <= ANSWER_BYTES
        })
        .collect();
    json!({"status":"sessions","sessions":sessions})
}

/// The last messages of a session. Commands, their output and diffs stay here.
pub(crate) fn transcript(summary: &Value, items: &[Value]) -> Value {
    let mut size = 0;
    let mut left_out = false;
    let mut messages = Vec::new();
    for item in items.iter().rev() {
        let from = match item["kind"].as_str() {
            Some("user") => "person",
            Some("assistant") => "agent",
            _ => continue,
        };
        let text = item["text"].as_str().unwrap_or_default().trim();
        if text.is_empty() {
            continue;
        }
        let kept = cut(text, MESSAGE_BYTES);
        size += kept.len();
        if size > TRANSCRIPT_BYTES {
            left_out = true;
            break;
        }
        left_out |= text.len() > MESSAGE_BYTES;
        messages.push(json!({"from":from,"text":kept}));
    }
    messages.reverse();
    json!({
        "status":"transcript","session":told(summary),
        "messages":messages,"cut":left_out
    })
}

/// Turn sharing off while no background process runs.
pub(crate) fn stop_offline(directory: &Path) -> pi_rs_core::Result<()> {
    let Some(mut host) = crate::store::load(directory)? else {
        return Ok(());
    };
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join("hub.lock"))?;
    lock.try_lock().map_err(|_| {
        pi_rs_core::Error::Config("the remote background process is starting, try again".into())
    })?;
    host.shared_with_bots = None;
    crate::store::save(directory, &host)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_carries_what_was_said_and_nothing_an_agent_ran() {
        let summary = json!({"id":"a","title":"T","folder":"/work","folder_name":"work",
            "updated_at":1_767_225_600_000_i64,"state":"idle","in_terminal":true,"agent":"codex"});
        let answer = transcript(
            &summary,
            &[
                json!({"kind":"user","text":"Fix it"}),
                json!({"kind":"tool","title":"cat .env","output":"SECRET"}),
                json!({"kind":"notice","text":"Model changed"}),
                json!({"kind":"assistant","text":" "}),
                json!({"kind":"assistant","text":"Done"}),
            ],
        );
        assert_eq!(
            answer,
            json!({"status":"transcript","cut":false,
                "session":{"id":"a","title":"T","folder":"/work","state":"idle",
                    "agent":"codex","updated_at":"2026-01-01T00:00:00Z"},
                "messages":[{"from":"person","text":"Fix it"},{"from":"agent","text":"Done"}]})
        );
    }

    #[test]
    fn the_newest_messages_are_kept_when_not_all_fit() {
        let items: Vec<Value> = (0..20)
            .map(|n| json!({"kind":"assistant","text":format!("{n} {}", "x".repeat(3000))}))
            .collect();
        let answer = transcript(&json!({}), &items);
        assert_eq!(answer["cut"], true);
        let messages = answer["messages"].as_array().unwrap();
        assert!(messages.len() > 5 && messages.len() < 9);
        assert!(
            messages.last().unwrap()["text"]
                .as_str()
                .unwrap()
                .starts_with("19 ")
        );
        let long = [json!({"kind":"user","text":"あ".repeat(5000)})];
        assert_eq!(transcript(&json!({}), &long)["cut"], true);
    }

    #[test]
    fn a_long_list_stays_within_what_the_server_takes() {
        let listed: Vec<Value> = (0..100)
            .map(|n| json!({"id":n.to_string(),"title":"あ".repeat(900),"folder":"/f".repeat(400)}))
            .collect();
        let answer = sessions(&listed);
        assert!(answer.to_string().len() < 66 * 1024);
        assert_eq!(answer["sessions"][0]["id"], "0");
    }
}
