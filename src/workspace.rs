//! One VM at a time. A phone can inspect only the turns of its current pairing.
//! Nothing from this history is saved. Coding Jobs receives an opaque reference and state.
mod worker;

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{
    jobs::{Jobs, State},
    store::Host,
};
pub(crate) use worker::Garden;
use worker::{Failure, Outcome, Request};

const HISTORY: usize = 20;
const RETENTION: Duration = Duration::from_secs(30 * 60);
type Error = (&'static str, String);
type Reply = Result<Value, Error>;

#[derive(Clone, Copy, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Read,
    Edit,
    Verify,
}

#[derive(Serialize)]
struct Summary {
    #[serde(with = "uuid::serde::simple")]
    run: Uuid,
    mode: Mode,
    state: State,
    started_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

struct Content {
    answer: String,
    edited: Option<String>,
    finished: Instant,
    wall_time: SystemTime,
}

struct Run {
    summary: Summary,
    content: Option<Content>,
    failure: Option<Failure>,
}

impl Run {
    fn begin(run: Uuid, mode: Mode) -> Self {
        let now = Utc::now().trunc_subsecs(3);
        Self {
            summary: Summary {
                run,
                mode,
                state: State::Running,
                started_at: now,
                updated_at: now,
            },
            content: None,
            failure: None,
        }
    }

    fn finish(&mut self, outcome: Outcome) {
        self.summary.updated_at = Utc::now().trunc_subsecs(3).max(self.summary.started_at);
        self.summary.state = match outcome {
            Outcome::Completed { answer, edited } => {
                self.content = Some(Content {
                    answer,
                    edited,
                    finished: Instant::now(),
                    wall_time: SystemTime::now(),
                });
                State::Finished
            }
            Outcome::Cancelled => State::Cancelled,
            Outcome::Failed(failure) => {
                self.failure = Some(failure);
                State::Failed
            }
            Outcome::Models(_) => State::Failed,
        }
    }

    fn expire(&mut self) {
        if self.content.as_ref().is_some_and(|c| {
            c.finished.elapsed() >= RETENTION
                || !matches!(c.wall_time.elapsed(),Ok(age) if age<RETENTION)
        }) {
            self.content = None;
        }
    }

    fn read(&mut self) -> Value {
        self.expire();
        let mut row = json!(self.summary);
        if let Some(content) = &self.content {
            row["answer"] = json!(content.answer);
            if let Some(edited) = &content.edited {
                row["edited"] = json!(edited);
            }
        }
        if let Some(failure) = self.failure {
            row["failure"] = json!(failure);
        }
        row
    }
}

struct Phone {
    client_id: String,
    runs: VecDeque<Run>,
}

impl Phone {
    fn begin(&mut self, run: Uuid, mode: Mode) {
        self.runs.push_front(Run::begin(run, mode));
        self.runs.truncate(HISTORY);
    }
}

struct Active {
    operation: Uuid,
    phone: Option<String>,
    request_id: Value,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

pub(crate) struct Event {
    operation: Uuid,
    outcome: Outcome,
}

impl Active {
    fn launch(
        garden: Garden,
        phone: &str,
        id: &Value,
        request: Request,
        complete: impl FnOnce(Event) + Send + 'static,
    ) -> Self {
        let operation = Uuid::new_v4();
        let (stop, receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            let outcome = garden.execute(request, receiver).await;
            complete(Event { operation, outcome });
        });
        Self {
            operation,
            phone: Some(phone.to_owned()),
            request_id: id.clone(),
            stop: Some(stop),
            task,
        }
    }
    fn cancel(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

pub(crate) struct Workspace {
    pub garden: Option<Garden>,
    registration: Option<(String, String, String)>,
    phones: HashMap<String, Phone>,
    running: Option<Active>,
    models: Option<Active>,
}

impl Workspace {
    pub fn new(garden: Option<Garden>, host: Option<&Host>) -> Self {
        let mut workspace = Self {
            garden,
            registration: None,
            phones: HashMap::new(),
            running: None,
            models: None,
        };
        workspace.bind(host);
        workspace
    }

    pub fn bind(&mut self, host: Option<&Host>) -> Vec<String> {
        let registration = host.and_then(|host| {
            Some((
                host.tenant.clone(),
                host.id.clone()?,
                host.public_key.clone(),
            ))
        });
        let forgotten: Vec<_> = self
            .phones
            .iter()
            .filter(|(key, phone)| {
                self.registration != registration
                    || host
                        .and_then(|h| h.client(key))
                        .is_none_or(|client| client.id != phone.client_id)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in &forgotten {
            self.forget(key);
        }
        self.registration = registration;
        if let Some(host) = host.filter(|_| self.registration.is_some()) {
            for client in &host.clients {
                self.phones
                    .entry(client.public_key.clone())
                    .or_insert_with(|| Phone {
                        client_id: client.id.clone(),
                        runs: VecDeque::new(),
                    });
            }
        }
        forgotten
    }

    pub fn forget(&mut self, key: &str) {
        self.phones.remove(key);
        for active in [&mut self.running, &mut self.models].into_iter().flatten() {
            if active.phone.as_deref() == Some(key) {
                active.phone = None;
                active.cancel();
            }
        }
    }

    pub fn busy(&self) -> bool {
        self.running.is_some() || self.models.is_some()
    }

    pub fn running(&self) -> bool {
        self.running.is_some()
    }

    pub fn expire(&mut self) {
        for run in self.phones.values_mut().flat_map(|p| &mut p.runs) {
            run.expire();
        }
    }

    pub async fn shutdown(&mut self, jobs: &mut Jobs) {
        for active in [&mut self.running, &mut self.models].into_iter().flatten() {
            active.cancel();
        }
        if let Some(active) = self.running.take() {
            let _ = active.task.await;
            jobs.workspace_ended(active.operation, State::Interrupted);
        }
        if let Some(active) = self.models.take() {
            let _ = active.task.await;
        }
        self.phones.clear();
    }

    pub fn request(
        &mut self,
        phone: &str,
        id: &Value,
        method: &str,
        params: &Value,
        jobs: &mut Jobs,
        complete: impl FnOnce(Event) + Send + 'static,
    ) -> Option<Reply> {
        let Some(owner) = self.phones.get_mut(phone) else {
            return Some(Err(missing()));
        };
        let fields = params.as_object().map(|o| o.len());
        match method {
            "workspace.list" if fields == Some(0) => {
                let runs: Vec<_> = owner.runs.iter().map(|run| &run.summary).collect();
                Some(Ok(json!({"runs":runs})))
            }
            "workspace.read" if fields == Some(1) => {
                let Some(reference) = run_id(params) else {
                    return Some(Err(invalid()));
                };
                Some(
                    owner
                        .runs
                        .iter_mut()
                        .find(|run| run.summary.run == reference)
                        .map(Run::read)
                        .ok_or_else(missing),
                )
            }
            "workspace.cancel" if fields == Some(2) && params["verified"] == true => {
                let Some(reference) = run_id(params) else {
                    return Some(Err(invalid()));
                };
                let Some(active) = self.running.as_mut().filter(|active| {
                    active.phone.as_deref() == Some(phone) && active.operation == reference
                }) else {
                    return Some(Err(missing()));
                };
                active.cancel();
                Some(Ok(json!({})))
            }
            "workspace.models" if fields == Some(0) => {
                let Some(garden) = self.garden.clone() else {
                    return Some(Err(failed(Failure::Unavailable)));
                };
                if self.models.is_some() {
                    return Some(Err(failed(Failure::Busy)));
                }
                self.models = Some(Active::launch(garden, phone, id, Request::Models, complete));
                None
            }
            "workspace.start" => {
                let Some((mode, request)) = start_request(params) else {
                    return Some(Err(invalid()));
                };
                let Some(garden) = self.garden.clone() else {
                    return Some(Err(failed(Failure::Unavailable)));
                };
                if self.running.is_some() {
                    return Some(Err(failed(Failure::Busy)));
                }
                let active = Active::launch(garden, phone, id, request, complete);
                let run = active.operation;
                self.running = Some(active);
                owner.begin(run, mode);
                jobs.workspace_started(run);
                Some(Ok(json!({"run":run.simple().to_string()})))
            }
            _ => Some(Err(invalid())),
        }
    }

    pub fn complete(&mut self, event: Event, jobs: &mut Jobs) -> Option<(String, Value, Reply)> {
        if self
            .models
            .as_ref()
            .is_some_and(|active| active.operation == event.operation)
        {
            let active = self.models.take()?;
            let phone = active.phone?;
            let reply = match event.outcome {
                Outcome::Models(data) => Ok(data),
                Outcome::Failed(Failure::ChatgptLogin) => {
                    Ok(json!({"signed_in":false,"models":[]}))
                }
                Outcome::Failed(reason) => Err(failed(reason)),
                _ => Err(failed(Failure::Failed)),
            };
            return Some((phone, active.request_id, reply));
        }
        if self
            .running
            .as_ref()
            .is_none_or(|active| active.operation != event.operation)
        {
            return None;
        }
        let active = self.running.take()?;
        let run = active
            .phone
            .as_ref()
            .and_then(|key| self.phones.get_mut(key))
            .and_then(|phone| {
                phone
                    .runs
                    .iter_mut()
                    .find(|r| r.summary.run == event.operation)
            });
        if let Some(run) = run {
            run.finish(if active.stop.is_none() {
                Outcome::Cancelled
            } else {
                event.outcome
            });
            jobs.workspace_ended(event.operation, run.summary.state);
        } else {
            jobs.workspace_ended(event.operation, State::Interrupted);
        }
        None
    }
}

fn invalid() -> Error {
    ("invalid", "invalid workspace request".into())
}
fn missing() -> Error {
    ("not_found", "workspace run unavailable".into())
}
fn failed(reason: Failure) -> Error {
    match reason {
        Failure::ChatgptLogin => ("chatgpt_login", "sign in to Garden on the Mac".into()),
        Failure::ModelUnavailable => ("model_unavailable", "model unavailable".into()),
        Failure::Busy => ("busy", "a workspace operation is still running".into()),
        Failure::Unavailable | Failure::Failed => ("failed", "workspace unavailable".into()),
    }
}

fn run_id(params: &Value) -> Option<Uuid> {
    let raw = params["run"].as_str()?;
    (raw.len() == 32 && raw.bytes().all(|b| matches!(b,b'a'..=b'f'|b'0'..=b'9')))
        .then(|| Uuid::parse_str(raw).ok())
        .flatten()
}

pub(crate) fn model_id(id: &str) -> bool {
    id.len() <= 128
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn start_request(params: &Value) -> Option<(Mode, Request)> {
    let fields = params.as_object()?;
    let model = match fields.get("model") {
        Some(Value::String(model)) if model_id(model) => Some(model.clone()),
        Some(_) => return None,
        None => None,
    };
    if fields.len() != 4 + usize::from(model.is_some()) || params["verified"] != true {
        return None;
    }
    let mode = match params["mode"].as_str()? {
        "read" => Mode::Read,
        "edit" => Mode::Edit,
        "verify" => Mode::Verify,
        _ => return None,
    };
    let text = params["text"].as_str()?;
    let prompt = params["prompt"].as_str()?;
    if text.len() > 16_384 || prompt.len() > 16_000 || text.contains('\0') || prompt.contains('\0')
    {
        return None;
    }
    match mode {
        Mode::Verify if !text.is_empty() || !prompt.is_empty() => return None,
        Mode::Read | Mode::Edit if text.trim().is_empty() || prompt.trim().is_empty() => {
            return None;
        }
        _ => {}
    }
    Some((
        mode,
        Request::Run {
            mode,
            text: text.to_owned(),
            prompt: prompt.to_owned(),
            model,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_start_has_exact_fields_and_byte_limits() {
        let params = json!({"verified":true,"mode":"edit","text":"text","prompt":"prompt"});
        let (_, request) = start_request(&params).unwrap();
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"action":"run","mode":"edit","text":"text","prompt":"prompt"})
        );
        for (field, value) in [
            ("verified", json!(false)),
            ("verified", json!(1)),
            ("verified", json!(null)),
            ("model", json!(null)),
            ("model", json!("")),
            ("model", json!("-option")),
            ("model", json!("x".repeat(129))),
            ("model", json!("a/b")),
            ("model", json!("a\n")),
            ("folder", json!("/")),
            ("path", json!("file")),
            ("tenant", json!("other")),
            ("command", json!("ignored")),
            ("mode", json!("verify")),
            ("mode", json!("shell")),
            ("mode", json!({"read":null})),
            ("prompt", json!(" \n")),
            ("prompt", json!("a\0b")),
            ("prompt", json!("a".repeat(16_001))),
            ("text", json!("　")),
            ("text", json!("b\0")),
            ("text", json!("あ".repeat(5462))),
        ] {
            let mut invalid = params.clone();
            invalid[field] = value;
            assert!(start_request(&invalid).is_none(), "{field}");
        }
        for field in ["verified", "text", "mode", "prompt"] {
            let mut missing = params.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(start_request(&missing).is_none());
        }
        let max = json!({"verified":true,"mode":"read","text":"a".repeat(16_384),"prompt":"b".repeat(16_000),"model":"Z1-_.".to_owned()+&"a".repeat(123)});
        assert!(start_request(&max).is_some());
        let verify =
            json!({"verified":true,"mode":"verify","text":"","prompt":"","model":"plan-1"});
        let (_, request) = start_request(&verify).unwrap();
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"action":"run","mode":"verify","text":"","prompt":"","model":"plan-1"})
        );
        for invalid in [
            "a",
            "12345678-1234-1234-1234-123456789012",
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "gggggggggggggggggggggggggggggggg",
        ] {
            assert!(run_id(&json!({"run":invalid})).is_none());
        }
    }

    #[test]
    fn workspace_history_keeps_only_the_twenty_newest_runs() {
        let mut phone = Phone {
            client_id: "fixture".into(),
            runs: VecDeque::new(),
        };
        let ids: Vec<_> = (0..25).map(|_| Uuid::new_v4()).collect();
        for &run in &ids {
            phone.begin(run, Mode::Read);
            phone.runs[0].finish(Outcome::Failed(Failure::ModelUnavailable));
        }
        assert_eq!(phone.runs.len(), 20);
        for (run, expected) in phone.runs.iter_mut().zip(ids.iter().rev()) {
            assert_eq!(run.summary.run, *expected);
            let row = run.read();
            assert_eq!(row["state"], "failed");
            assert_eq!(row["failure"], "model_unavailable");
            assert!(row.get("answer").is_none());
        }
    }

    #[test]
    fn workspace_payload_expires_from_completion_even_when_the_mac_sleeps() {
        for slept in [false, true] {
            let mut run = Run::begin(Uuid::new_v4(), Mode::Edit);
            run.summary.started_at -= chrono::Duration::hours(1);
            run.finish(Outcome::Completed {
                answer: "private".into(),
                edited: Some(String::new()),
            });
            assert_eq!(run.read()["answer"], "private");
            assert_eq!(run.read()["edited"], "");
            let result = run.content.as_mut().unwrap();
            if slept {
                result.wall_time -= RETENTION;
            } else {
                result.finished -= RETENTION;
            }
            let summary = run.read();
            assert_eq!(summary["state"], "finished");
            assert_eq!(summary.as_object().unwrap().len(), 5);
            assert!(run.content.is_none());
        }
    }
}
