//! JSON-RPC by lines with a program of the owner's that runs here.
use std::path::Path;

use pi_rs_core::Result;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::session::NEVER_STARTED;

/// A running program, before a conversation uses it.
pub(crate) struct Process {
    /// How the person knows it.
    name: &'static str,
    /// Whether its messages name the version of the protocol.
    versioned: bool,
    input: UnboundedSender<Value>,
    heard: UnboundedReceiver<Option<Value>>,
    pub requests: u64,
    /// Why it ended, when it never answered.
    reason: Option<String>,
}

impl Process {
    pub fn start(
        name: &'static str,
        versioned: bool,
        command: Command,
        folder: &Path,
    ) -> Result<Self> {
        let (sender, heard) = mpsc::unbounded_channel();
        let answers = |value: &Value| !value["result"].is_null();
        let input = crate::session::run(command, folder, answers, move |value| {
            let _ = sender.send(value);
        })?;
        Ok(Self {
            name,
            versioned,
            input,
            heard,
            requests: 0,
            reason: None,
        })
    }

    pub fn tell(&self, mut message: Value) {
        if self.versioned {
            message["jsonrpc"] = json!("2.0");
        }
        let _ = self.input.send(message);
    }

    /// The next line. `None` once it has ended.
    pub async fn hear(&mut self) -> Option<Value> {
        self.heard.recv().await.flatten()
    }

    /// Ask, and wait for the answer. Only before a conversation runs: what else
    /// it says meanwhile is of no interest.
    pub async fn call(
        &mut self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, String> {
        self.requests += 1;
        let id = self.requests;
        self.tell(json!({"id":id,"method":method,"params":params}));
        loop {
            match self.hear().await {
                None => {
                    let reason = self.reason.take().filter(|reason| !reason.is_empty());
                    return Err(reason.unwrap_or_else(|| format!("{} stopped", self.name)));
                }
                Some(value) if value["type"] == NEVER_STARTED => {
                    self.reason = value["reason"].as_str().map(str::to_owned);
                }
                Some(value) if value["method"].is_string() => {
                    if !value["id"].is_null() {
                        self.tell(refusal(&value["id"]));
                    }
                }
                Some(mut value) if value["id"] == id => {
                    return match value["error"]["message"].as_str() {
                        Some(error) => Err(error.to_owned()),
                        None => Ok(value["result"].take()),
                    };
                }
                Some(_) => {}
            }
        }
    }

    /// Nothing more to ask: let it finish, and wait until it has.
    pub async fn end(self) {
        let Self {
            input, mut heard, ..
        } = self;
        drop(input);
        while heard.recv().await.flatten().is_some() {}
    }
}

pub(crate) fn refusal(id: &Value) -> Value {
    json!({"id":id,"error":{"code":-32601,"message":"not supported"}})
}
