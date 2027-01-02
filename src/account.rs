//! Tachyon's list of this person's Macs. Sign-in stays with the Tachyon CLI.
use std::time::Duration;

use pi_rs_core::{Error, Result};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::jobs::{Delivery, Job, Pause, Registration};
use crate::questions::Question;

pub(crate) const DEFAULT_API: &str = "https://api.n1.tachy.one";

#[derive(Clone)]
pub(crate) struct Account {
    client: reqwest::Client,
    api: String,
    pub relay: String,
    cli: std::path::PathBuf,
}

#[derive(Deserialize)]
pub(crate) struct Hosts {
    pub enabled: bool,
    #[serde(default, deserialize_with = "jobs_capability")]
    jobs_enabled: Option<bool>,
    pub hosts: Vec<RegisteredHost>,
}

// Only omission identifies a legacy server. Null or malformed flags fail closed.
fn jobs_capability<'de, D: serde::Deserializer<'de>>(
    value: D,
) -> std::result::Result<Option<bool>, D::Error> {
    Ok(Some(Value::deserialize(value)? == true))
}

impl Hosts {
    pub fn check_jobs(&self, owner: &Registration) -> std::result::Result<(), Delivery> {
        if !self.enabled
            || !self.hosts.iter().any(|host| {
                host.id == owner.host_id
                    && host.public_key == owner.public_key
                    && owner.still_paired(&host.clients)
            })
        {
            return Err(Delivery::Revoked);
        }
        match self.jobs_enabled {
            None => Err(Delivery::Paused(Pause::Legacy)),
            Some(false) => Err(Delivery::Paused(Pause::Disabled)),
            Some(true) => Ok(()),
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct RegisteredHost {
    pub id: String,
    pub public_key: String,
    pub clients: Vec<crate::store::Client>,
}

#[derive(Deserialize)]
struct Receipt {
    host: Option<RegisteredHost>,
    ticket: Option<Ticket>,
    #[serde(default)]
    questions: Vec<Question>,
}

#[derive(Deserialize)]
struct Ticket {
    ticket: String,
}

/// Connection targets only; whether remote runs is a setting.
fn target(name: &str, default: &str) -> Result<String> {
    let Ok(value) = std::env::var(name) else {
        return Ok(default.into());
    };
    let url =
        reqwest::Url::parse(&value).map_err(|_| Error::Config(format!("{name} is not a URL")))?;
    let local = matches!(url.host_str(), Some("127.0.0.1" | "localhost"));
    // A bearer token and tickets travel here.
    if !matches!(url.scheme(), "https" | "wss") && !local {
        return Err(Error::Config(format!("{name} must use TLS")));
    }
    Ok(value.trim_end_matches('/').into())
}

impl Account {
    pub fn new() -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|error| Error::Config(error.to_string()))?,
            api: target("TACHYON_API_URL", DEFAULT_API)?,
            relay: target("TACHYON_REALTIME_URL", "wss://tachyon-realtime.txcloud.app")?,
            cli: cli(),
        })
    }

    pub fn uses_default_api(&self) -> bool {
        self.api == DEFAULT_API
    }

    async fn run(&self, arguments: &[&str]) -> Result<String> {
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&self.cli)
                .args(arguments)
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Error::Config("the Tachyon CLI did not answer".into()))?
        .map_err(|_| {
            Error::Config(
                "the Tachyon CLI is required; install `tachyon` and run `tachyon auth login`"
                    .into(),
            )
        })?;
        if !output.status.success() {
            return Err(Error::Config(
                "sign in with `tachyon auth login` to use remote".into(),
            ));
        }
        String::from_utf8(output.stdout)
            .map(|text| text.trim().to_owned())
            .map_err(|_| Error::Config("unexpected output of the Tachyon CLI".into()))
    }

    /// The tenant of the active profile, which `*` marks.
    pub async fn tenant(&self) -> Result<String> {
        active_tenant(&self.run(&["auth", "list"]).await?).ok_or_else(|| {
            Error::Config(
                "no active Tachyon profile; run `tachyon auth login` or pass --tenant".into(),
            )
        })
    }

    async fn request(
        &self,
        tenant: &str,
        token: &str,
        body: Option<Value>,
    ) -> Result<reqwest::Response> {
        let url = format!("{}/v1/ai/remote-hosts", self.api);
        let request = match body {
            Some(body) => self.client.post(url).json(&body),
            None => self.client.get(url),
        };
        request
            .bearer_auth(token)
            .header("x-operator-id", tenant)
            .send()
            .await
            // The error text can name the URL but never the token.
            .map_err(|error| {
                Error::Config(format!("Tachyon is unreachable: {}", error.without_url()))
            })
    }

    async fn send(&self, tenant: &str, body: Option<Value>) -> Result<reqwest::Response> {
        let token = self.run(&["auth", "token"]).await?;
        let response = self.request(tenant, &token, body).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let message = response
            .json::<Value>()
            .await
            .ok()
            .and_then(|body| {
                ["message", "error"]
                    .iter()
                    .find_map(|key| body[*key].as_str().map(str::to_owned))
            })
            .unwrap_or_default();
        Err(Error::Config(format!(
            "Tachyon refused ({status}): {message}"
        )))
    }

    pub async fn hosts(&self, tenant: &str) -> Result<Hosts> {
        read(self.send(tenant, None).await?).await
    }

    /// Recheck the owner, registration and capability with the same bearer as the upload.
    pub async fn report_jobs(&self, owner: &Registration, jobs: &[Job]) -> Delivery {
        let Ok(token) = self.run(&["auth", "token"]).await else {
            return Delivery::Retry;
        };
        let Ok(response) = self.request(&owner.tenant, &token, None).await else {
            return Delivery::Retry;
        };
        if !response.status().is_success() {
            return failure(response.status());
        }
        let Ok(list) = read::<Hosts>(response).await else {
            return Delivery::Retry;
        };
        if let Err(reason) = list.check_jobs(owner) {
            return reason;
        }
        if jobs.is_empty() {
            return Delivery::Synced;
        }
        match self
            .request(&owner.tenant, &token, Some(owner.payload(jobs)))
            .await
        {
            Ok(response) if response.status().is_success() => Delivery::Synced,
            Ok(response) => post_failure(response.status()),
            Err(_) => Delivery::Retry,
        }
    }

    async fn change(&self, tenant: &str, body: Value) -> Result<Receipt> {
        read(self.send(tenant, Some(body)).await?).await
    }

    pub async fn register(&self, tenant: &str, label: &str, key: &str) -> Result<RegisteredHost> {
        self.change(
            tenant,
            json!({"action":"register","label":label,"public_key":key}),
        )
        .await?
        .host
        .ok_or_else(unexpected)
    }

    pub async fn pair(
        &self,
        tenant: &str,
        host: &str,
        label: &str,
        key: &str,
    ) -> Result<RegisteredHost> {
        self.change(
            tenant,
            json!({"action":"pair","host_id":host,"label":label,"public_key":key}),
        )
        .await?
        .host
        .ok_or_else(unexpected)
    }

    pub async fn unpair(&self, tenant: &str, host: &str, client: &str) -> Result<()> {
        self.change(
            tenant,
            json!({"action":"unpair","host_id":host,"client_id":client}),
        )
        .await
        .map(|_| ())
    }

    /// Tell the phones except `except`. The server words the text.
    pub async fn notify(
        &self,
        tenant: &str,
        host: &str,
        key: &str,
        notice: crate::notices::Notice,
        session_ref: &str,
        except: &[String],
    ) -> Result<()> {
        self.change(
            tenant,
            json!({"action":"notify","host_id":host,"public_key":key,
                "notice":notice.name(),"session_ref":session_ref,"except":except}),
        )
        .await
        .map(|_| ())
    }

    /// What the owner's Bot wants to know now.
    pub async fn questions(&self, tenant: &str, host: &str, key: &str) -> Result<Vec<Question>> {
        Ok(self
            .change(
                tenant,
                json!({"action":"take_questions","host_id":host,"public_key":key}),
            )
            .await?
            .questions)
    }

    pub async fn answer_question(
        &self,
        tenant: &str,
        host: &str,
        key: &str,
        question: &str,
        answer: &Value,
    ) -> Result<()> {
        self.change(
            tenant,
            json!({"action":"answer_question","host_id":host,"public_key":key,
                "question_id":question,"answer":answer}),
        )
        .await
        .map(|_| ())
    }

    pub async fn ticket(&self, tenant: &str, host: &str, key: &str) -> Result<String> {
        self.change(
            tenant,
            json!({"action":"ticket","host_id":host,"role":"host","public_key":key}),
        )
        .await?
        .ticket
        .map(|ticket| ticket.ticket)
        .ok_or_else(unexpected)
    }
}

fn failure(status: reqwest::StatusCode) -> Delivery {
    if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
        Delivery::Retry
    } else {
        Delivery::Revoked
    }
}

fn post_failure(status: reqwest::StatusCode) -> Delivery {
    // A load balancer may route the write to an older node. Never retry the
    // POST directly. Every attempt starts with a new authenticated inventory.
    match status.as_u16() {
        400 | 422 => Delivery::Paused(Pause::Legacy),
        403 => Delivery::Paused(Pause::Disabled),
        _ => failure(status),
    }
}

async fn read<T: serde::de::DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    response.json().await.map_err(|_| unexpected())
}

fn unexpected() -> Error {
    Error::Config("unexpected answer from Tachyon".into())
}

/// A background process can start with a shorter PATH than the shell's.
fn cli() -> std::path::PathBuf {
    let home = std::env::var_os("HOME")
        .map(|home| std::path::PathBuf::from(home).join(".local/bin/tachyon"));
    let on_path = std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|directory| directory.join("tachyon").is_file())
    });
    match home {
        Some(path) if !on_path && path.is_file() => path,
        _ => "tachyon".into(),
    }
}

fn active_tenant(list: &str) -> Option<String> {
    list.lines()
        .find_map(|line| line.trim_start().strip_prefix("* "))?
        .split_whitespace()
        .find(|word| word.starts_with("tn_"))
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jobs_require_an_enabled_service_and_the_exact_paired_registration() {
        let mut host = crate::store::Host::new("Mac".into(), "tn".into()).unwrap();
        host.id = Some("mac".into());
        host.public_key = "key".into();
        host.clients = vec![crate::store::Client {
            id: "phone".into(),
            label: "device".into(),
            public_key: "phone-key".into(),
            this_computer: false,
        }];
        let owner = Registration::paired(Some(&host)).unwrap();
        let mut listing = json!({"enabled":true,"hosts":[{"id":"mac","public_key":"key",
            "clients":[{"id":"phone","label":"device","public_key":"phone-key"}],
            "recent_jobs":[{"state":"untrusted"}]}]});
        let allowed = |listing: &Value| {
            serde_json::from_value::<Hosts>(listing.clone())
                .unwrap()
                .check_jobs(&owner)
        };
        assert_eq!(allowed(&listing), Err(Delivery::Paused(Pause::Legacy)));
        for flag in [json!(false), json!(null), json!("true")] {
            listing["jobs_enabled"] = flag;
            assert_eq!(allowed(&listing), Err(Delivery::Paused(Pause::Disabled)));
        }
        listing["jobs_enabled"] = json!(true);
        assert_eq!(allowed(&listing), Ok(()));
        for change in [
            "enabled",
            "hosts/0/id",
            "hosts/0/public_key",
            "hosts/0/clients",
            "hosts/0/clients/0/id",
            "hosts/0/clients/0/public_key",
        ] {
            let mut changed = listing.clone();
            *changed.pointer_mut(&format!("/{change}")).unwrap() = match change {
                "enabled" => json!(false),
                "hosts/0/clients" => json!([]),
                _ => json!("other"),
            };
            assert_eq!(allowed(&changed), Err(Delivery::Revoked));
            changed.as_object_mut().unwrap().remove("jobs_enabled");
            assert_eq!(allowed(&changed), Err(Delivery::Revoked));
            changed["jobs_enabled"] = json!(false);
            assert_eq!(allowed(&changed), Err(Delivery::Revoked));
        }
    }

    #[test]
    fn jobs_retry_only_transient_statuses() {
        for status in [408, 429, 500, 503] {
            assert!(matches!(
                failure(reqwest::StatusCode::from_u16(status).unwrap()),
                Delivery::Retry
            ));
        }
        for status in [301, 307, 400, 401, 403, 404, 409, 422] {
            assert!(matches!(
                failure(reqwest::StatusCode::from_u16(status).unwrap()),
                Delivery::Revoked
            ));
        }
        for status in [400, 422] {
            assert_eq!(
                post_failure(reqwest::StatusCode::from_u16(status).unwrap()),
                Delivery::Paused(Pause::Legacy)
            );
        }
        assert_eq!(
            post_failure(reqwest::StatusCode::FORBIDDEN),
            Delivery::Paused(Pause::Disabled)
        );
        for status in [401, 404] {
            assert_eq!(
                post_failure(reqwest::StatusCode::from_u16(status).unwrap()),
                Delivery::Revoked
            );
        }
    }

    #[test]
    fn the_active_profile_names_the_tenant() {
        let list = "  PROFILE  TENANT\n  a        tn_01a\n* default  tn_01b\n";
        assert_eq!(super::active_tenant(list).as_deref(), Some("tn_01b"));
        assert_eq!(super::active_tenant("  a tn_01a\n"), None);
        assert_eq!(super::active_tenant("* a\n"), None);
    }
}
