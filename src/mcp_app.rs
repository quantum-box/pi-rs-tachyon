//! Pages that MCP servers offer for the results of their tools (MCP Apps).
//!
//! pi names the page of a result and reaches the server. The phone shows the
//! page apart from everything else, and asks the person before a call that may
//! change something. The phone names a tool result, never a server or a page.
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pi_rs_core::Outcome;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Tells pi that what it runs for shows pages.
pub(crate) const SHOWN_ENV: &str = "PI_RS_MCP_APPS";
const TIMEOUT: Duration = Duration::from_secs(60);
/// A result that is kept for its page, with the arguments of the call.
const KEPT_LIMIT: usize = 512 * 1024;
/// A page has up to 4 MiB. An answer fits into one sealed message.
const PAGE_LIMIT: usize = 7 * 1024 * 1024;
/// Answers to calls are held for a phone that connects again.
const ANSWER_LIMIT: usize = 512 * 1024;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct App {
    pub server: String,
    uri: String,
    arguments: Value,
    result: Value,
}

impl App {
    /// The page pi named in the details of a tool's outcome.
    pub fn of(outcome: &Outcome, arguments: &Value) -> Option<Self> {
        let Outcome::StructuredWithDetails { data, details, .. } = outcome else {
            return None;
        };
        let named = &details["piRsMcpApp"];
        let uri = named["resourceUri"].as_str()?;
        let server = named["server"].as_str()?;
        let mut result = data.clone();
        // pi's own note beside the server's result.
        let fields = result.as_object_mut()?;
        fields.shift_remove("piRsLinkSource");
        // What the server wrote for the page alone.
        if let Some(meta) = named.get("resultMeta") {
            fields.insert("_meta".to_owned(), meta.clone());
        }
        (uri.starts_with("ui://")
            && valid_server(server)
            && result.to_string().len() + arguments.to_string().len() <= KEPT_LIMIT)
            .then(|| Self {
                server: server.to_owned(),
                uri: uri.to_owned(),
                arguments: arguments.clone(),
                result,
            })
    }
}

/// It becomes an argument of a command, so it must not look like an option.
fn valid_server(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

/// What the phone asks, as pi takes it. Unknown actions are refused.
pub(crate) fn request(app: &App, params: &Value) -> Option<Value> {
    match params["action"].as_str()? {
        "open" => Some(json!({"action":"open","uri":app.uri})),
        "read" => Some(json!({"action":"read","uri":params["uri"].as_str()?})),
        "call" => {
            let arguments = &params["arguments"];
            (arguments.is_null() || arguments.is_object()).then_some(())?;
            Some(json!({
                "action":"call","tool_name":params["tool_name"].as_str()?,
                "arguments":arguments,"confirmed":params["confirmed"] == true
            }))
        }
        _ => None,
    }
}

pub(crate) async fn answer(
    pi: &Path,
    folder: &Path,
    app: App,
    request: Value,
) -> std::result::Result<Value, String> {
    let opens = request["action"] == "open";
    let limit = if opens { PAGE_LIMIT } else { ANSWER_LIMIT };
    let mut child = tokio::process::Command::new(pi)
        .current_dir(folder)
        .env(crate::hooks::CHILD_ENV, "1")
        .env(SHOWN_ENV, "1")
        .arg("--workspace")
        .arg(folder)
        .args(["mcp", "app", &app.server])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "pi did not start".to_owned())?;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let work = async {
        // A program that reads nothing still tells how it ended.
        let _ = stdin.write_all(request.to_string().as_bytes()).await;
        drop(stdin);
        let mut text = Vec::new();
        stdout
            .take(limit as u64 + 1)
            .read_to_end(&mut text)
            .await
            .ok()?;
        if text.len() > limit || !child.wait().await.ok()?.success() {
            return None;
        }
        serde_json::from_slice::<Value>(&text).ok()
    };
    let mut answer = tokio::time::timeout(TIMEOUT, work)
        .await
        .ok()
        .flatten()
        .filter(Value::is_object)
        .ok_or_else(|| "the MCP server could not answer".to_owned())?;
    if opens {
        answer["arguments"] = app.arguments;
        answer["tool_result"] = app.result;
    }
    Ok(answer)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn named(data: Value, details: Value) -> Outcome {
        Outcome::StructuredWithDetails {
            data,
            attachments: vec![],
            details,
        }
    }

    pub(crate) fn outcome() -> Outcome {
        named(
            json!({"content":[{"type":"text","text":"3 left"}],"piRsLinkSource":["stock","show"]}),
            json!({"piRsMcpApp":{"server":"stock","tool":"show","resourceUri":"ui://stock/view",
                "resultMeta":{"rows":[1]}}}),
        )
    }

    #[test]
    fn a_result_has_a_page_only_where_pi_named_one() {
        let app = App::of(&outcome(), &json!({"n":1})).unwrap();
        assert_eq!(app.server, "stock");
        assert_eq!(
            app.result,
            json!({"content":[{"type":"text","text":"3 left"}],"_meta":{"rows":[1]}})
        );
        let page = |server: &str, uri: &str, data: Value| {
            let details = json!({"piRsMcpApp":{"server":server,"resourceUri":uri}});
            App::of(&named(data, details), &Value::Null)
        };
        assert!(page("stock", "ui://stock/view", json!({})).is_some());
        assert_eq!(App::of(&named(json!({}), json!({})), &Value::Null), None);
        assert_eq!(page("--no-trust", "ui://stock/view", json!({})), None);
        assert_eq!(page("a b", "ui://stock/view", json!({})), None);
        assert_eq!(page("stock", "https://a.b", json!({})), None);
        let large = json!({"content":"a".repeat(KEPT_LIMIT)});
        assert_eq!(page("stock", "ui://stock/view", large), None);
    }

    #[test]
    fn a_phone_names_no_page_or_server() {
        let app = App::of(&outcome(), &Value::Null).unwrap();
        assert_eq!(
            request(
                &app,
                &json!({"action":"open","uri":"ui://other","server":"other"})
            ),
            Some(json!({"action":"open","uri":"ui://stock/view"}))
        );
        assert_eq!(
            request(
                &app,
                &json!({"action":"call","tool_name":"order","arguments":{"n":2}})
            ),
            Some(
                json!({"action":"call","tool_name":"order","arguments":{"n":2},"confirmed":false})
            )
        );
        for odd in [
            json!({"action":"login"}),
            json!({"action":"call"}),
            json!({"action":"call","tool_name":"order","arguments":"n"}),
            json!({"action":"read"}),
        ] {
            assert_eq!(request(&app, &odd), None, "{odd}");
        }
    }
}
