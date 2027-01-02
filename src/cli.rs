use std::io::{BufRead, BufReader, IsTerminal, Read, Write};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};

use crate::account::Account;
use crate::{hub, service, store};

#[derive(clap::Parser)]
#[command(
    name = "pi-remote",
    version,
    about = "Operate this computer's pi-rs sessions from your phone"
)]
struct Cli {
    #[command(subcommand)]
    command: RemoteCommand,
}

#[derive(clap::Subcommand)]
enum RemoteCommand {
    /// Show a code to pair a phone that has the Tachyon AI app.
    Pair {
        /// Tachyon tenant; the active profile's by default.
        #[arg(long)]
        tenant: Option<String>,
        /// Name shown on the phone; this computer's name by default.
        #[arg(long)]
        name: Option<String>,
    },
    /// Show the connection and the paired phones.
    Status,
    /// Start the paired computer's background process or upgrade it when idle.
    Start,
    /// Ask this computer's ChatGPT account once using text from stdin, without tools.
    Ask {
        /// Print models available to the signed-in ChatGPT plan and exit.
        #[arg(long, conflicts_with_all = ["model", "report_tenant"])]
        list_models: bool,
        /// Exact ChatGPT model ID from --list-models.
        #[arg(long, required_unless_present = "list_models")]
        model: Option<String>,
        /// Also share this run's status with Coding Jobs in the paired tenant.
        #[arg(long)]
        report_tenant: Option<String>,
    },
    /// Inspect this computer's recent Coding Jobs and control status sharing.
    Jobs {
        #[command(subcommand)]
        command: Option<JobsCommand>,
    },
    /// Let your own Tachyon Bots read this computer's sessions when you ask
    /// them: the list, and what was said in a session you ask about.
    Bots {
        /// Shows the setting when left out.
        #[arg(value_enum)]
        set: Option<Switch>,
    },
    /// Stop a phone from using this computer.
    Remove {
        /// Phone id from `pi-remote status`.
        phone: String,
    },
    #[command(hide = true)]
    Serve,
    /// What Antigravity runs before it uses a tool.
    #[command(hide = true)]
    AntigravityHook,
    /// Answer on the phone what Codex asks in a conversation that is open at
    /// this computer, while it works on a message of the phone.
    CodexApprovals {
        #[arg(value_enum)]
        set: Switch,
    },
    /// What Codex runs before it asks for an approval.
    #[command(hide = true)]
    CodexHook,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Switch {
    On,
    Off,
}

#[derive(clap::Subcommand)]
enum JobsCommand {
    /// Share future phone and Garden run timestamps and states with your Tachyon account.
    On,
    /// Stop sharing and forget this computer's local receipts and queued updates.
    Off,
    /// Track a Garden VM run. Garden writes a single final state through a pipe.
    TrackVm {
        #[arg(long)]
        tenant: String,
    },
}

pub(crate) fn run() -> Result<()> {
    use clap::Parser;
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
    };
    match Cli::parse().command {
        RemoteCommand::Serve => runtime()?.block_on(hub::serve(store::directory())),
        RemoteCommand::AntigravityHook => crate::antigravity::hook(),
        RemoteCommand::CodexHook => crate::codex_hook::run(),
        RemoteCommand::CodexApprovals { set } => codex_approvals(matches!(set, Switch::On)),
        RemoteCommand::Pair { tenant, name } => pair(tenant, name),
        RemoteCommand::Status => status(),
        RemoteCommand::Start => start(),
        RemoteCommand::Ask {
            model,
            report_tenant,
            ..
        } => runtime()?.block_on(crate::ask::run(model.as_deref(), report_tenant.as_deref())),
        RemoteCommand::Jobs { command } => jobs(command),
        RemoteCommand::Bots { set } => bots(set.map(|set| matches!(set, Switch::On))),
        RemoteCommand::Remove { phone } => runtime()?.block_on(remove(&phone)),
    }
}

fn jobs(command: Option<JobsCommand>) -> Result<()> {
    let question = match command {
        Some(JobsCommand::TrackVm { tenant }) => return track_vm(&tenant),
        Some(JobsCommand::On) => json!({"type":"jobs","enabled":true}),
        Some(JobsCommand::Off) => json!({"type":"jobs","enabled":false}),
        None => json!({"type":"jobs"}),
    };
    let answer = exchange(&question)?;
    if answer.is_none() && question["enabled"] == false {
        crate::jobs::Jobs::forget_offline(&store::directory())?;
        println!("Coding Jobs: off (0 pending)");
        return Ok(());
    }
    let Some(answer) = answer.filter(|r| r["type"] == "jobs") else {
        return Err(Error::Config(
            "start this version of pi-remote with a paired phone first".into(),
        ));
    };
    let toggle = match (answer["enabled"].as_bool(), answer["pause"].as_str()) {
        (Some(true), Some("legacy")) => "on, paused (waiting for a compatible server)",
        (Some(true), Some("disabled")) => "on, paused (disabled by server, no backfill)",
        (Some(true), _) => "on",
        _ => "off",
    };
    let pending = answer["pending"].as_u64().unwrap_or_default();
    println!("Coding Jobs: {toggle} ({pending} pending)");
    let platform = std::env::var_os("TACHYON_API_URL").is_none_or(|url| {
        url.to_str()
            .is_some_and(|s| s.trim_end_matches('/') == crate::account::DEFAULT_API)
    });
    for job in answer["jobs"].as_array().into_iter().flatten() {
        let field = |key: &str| plain(job[key].as_str().unwrap_or_default());
        let link = platform
            .then(|| job_link(job))
            .flatten()
            .map(|url| format!("  {url}"))
            .unwrap_or_default();
        println!(
            "  {}  {}  {}  {}{link}",
            field("started_at"),
            field("environment"),
            field("state"),
            field("job_ref")
        );
    }
    Ok(())
}

fn bots(set: Option<bool>) -> Result<()> {
    let mut question = json!({"type":"bots"});
    if let Some(on) = set {
        question["enabled"] = json!(on);
    }
    let answer = exchange(&question)?;
    if answer.is_none() && set == Some(false) {
        crate::questions::stop_offline(&store::directory())?;
        println!("Sessions shared with your Bots: off");
        return Ok(());
    }
    let Some(on) = answer
        .filter(|answer| answer["type"] == "bots")
        .and_then(|answer| answer["enabled"].as_bool())
    else {
        return Err(Error::Config(
            "start this version of pi-remote with a paired phone first".into(),
        ));
    };
    if on {
        println!(
            "Sessions shared with your Bots: on\n\
             When you ask a Bot of yours, the titles, folders and states of the sessions \
             here, and what was said in a session you ask about, go to Tachyon and to the \
             model of that Bot."
        );
    } else {
        println!("Sessions shared with your Bots: off");
    }
    Ok(())
}

fn job_link(job: &Value) -> Option<String> {
    let tenant = job["platform_tenant"].as_str()?;
    let reference = job["job_ref"].as_str()?;
    if !hub::valid_id("tn_", tenant)
        || reference.len() != 32
        || !reference
            .bytes()
            .all(|b| matches!(b, b'a'..=b'f' | b'0'..=b'9'))
    {
        return None;
    }
    Some(format!(
        "https://platform-ui.txcloud.app/coding-jobs/mac-{reference}?tenant={tenant}"
    ))
}

// This helper never starts a daemon, invokes authentication or accepts a command.
pub(crate) fn tracking(tenant: &str, kind: &str) -> Result<Option<UnixStream>> {
    if !hub::valid_id("tn_", tenant) {
        return Err(Error::Config("invalid tenant id".into()));
    }
    let Ok(mut stream) = UnixStream::connect(hub::socket(&store::directory())) else {
        return Ok(None);
    };
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    stream.set_write_timeout(Some(Duration::from_secs(1)))?;
    service::say(&mut stream, &json!({"type":kind,"tenant":tenant}))?;
    let mut line = String::new();
    BufReader::new((&stream).take(128)).read_line(&mut line)?;
    let Ok(reply) = serde_json::from_str::<Value>(&line) else {
        return Ok(None);
    };
    Ok((reply["type"] == "tracking" && reply["active"] == true).then_some(stream))
}

fn track_vm(tenant: &str) -> Result<()> {
    use std::os::unix::fs::FileTypeExt;
    let input = std::fs::File::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    if !input.metadata()?.file_type().is_fifo() {
        return Err(Error::Config("Garden must supply a status pipe".into()));
    }
    if let Some(mut stream) = tracking(tenant, "track_vm")?
        && let Some(state) = garden_result(input, &stream)?
    {
        service::say(&mut stream, &json!({"type":"finish_vm","state":state}))?;
    }
    Ok(())
}

// The socket lifetime is the receipt's identity. EOF, timeout or a malformed
// line closes it without a completion and the hub records an interruption.
fn garden_result(mut input: impl Read + AsRawFd, hub: &UnixStream) -> Result<Option<&'static str>> {
    let mut bytes = [0; 11];
    let mut used = 0;
    let deadline = Instant::now() + Duration::from_secs(24 * 60 * 60);
    let watch = |fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut fds = [watch(input.as_raw_fd()), watch(hub.as_raw_fd())];
    loop {
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .as_millis() as i32;
        // SAFETY: fds holds two live descriptors and poll writes only their revents.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, remaining) };
        if ready <= 0 || fds[1].revents != 0 {
            return Ok(None);
        }
        let count = input.read(&mut bytes[used..])?;
        if count == 0 && used == 0 {
            return Ok(None);
        }
        used += count;
        if count == 0 || used == bytes.len() || bytes[..used].contains(&b'\n') {
            return match &bytes[..used] {
                b"finished\n" => Ok(Some("finished")),
                b"failed\n" => Ok(Some("failed")),
                b"cancelled\n" => Ok(Some("cancelled")),
                _ => Err(Error::Config("invalid Garden job outcome".into())),
            };
        }
    }
}

async fn remove(phone: &str) -> Result<()> {
    let directory = store::directory();
    let Some(mut host) = store::load(&directory)? else {
        return Err(Error::Config("no phone is paired".into()));
    };
    if !host.clients.iter().any(|client| client.id == phone) {
        return Err(Error::Config(
            "no phone has this id; see `pi-remote status`".into(),
        ));
    }
    if host
        .clients
        .iter()
        .any(|client| client.id == phone && client.this_computer)
    {
        host.refuses_this_computer = true;
    }
    // This Mac's list decides, so removal works without the network.
    host.keep_clients(|client| client.id != phone);
    store::save(&directory, &host)?;
    let reloading = tokio::task::block_in_place(|| exchange(&json!({"type":"reload"})));
    println!("Removed. This phone can no longer use this computer.");
    if let Err(error) = reloading {
        eprintln!("Warning: restart pi to end an open connection: {error}");
    }
    let id = host.id.clone().unwrap_or_default();
    if let Err(error) = Account::new()?.unpair(&host.tenant, &id, phone).await {
        eprintln!("Warning: the phone still appears in Tachyon: {error}");
    }
    Ok(())
}

/// One question to a running background process; `None` when there is none.
pub(crate) fn exchange(question: &Value) -> Result<Option<Value>> {
    let Ok(mut stream) = std::os::unix::net::UnixStream::connect(hub::socket(&store::directory()))
    else {
        return Ok(None);
    };
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    service::say(&mut stream, question)?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    Ok(serde_json::from_str(&line).ok())
}

fn codex_approvals(on: bool) -> Result<()> {
    crate::codex_hook::set(&crate::codex::root(), &crate::antigravity::own()?, on)?;
    if on {
        println!(
            "Added a hook to Codex. Codex runs it only after you trust it: start `codex`, \
             enter /hooks, and trust the one of pi-remote."
        );
    } else {
        println!("Codex asks at this computer only.");
    }
    Ok(())
}

fn start() -> Result<()> {
    if !service::paired() {
        return Err(Error::Config("no phone is paired".into()));
    }
    let _hub = service::reach(&store::directory())?;
    let status = exchange(&json!({"type":"status"}))?
        .ok_or_else(|| Error::Config("the remote background process did not answer".into()))?;
    if status["version"] != env!("CARGO_PKG_VERSION") {
        return Err(Error::Config(
            "a different version is running; try again when the computer is idle".into(),
        ));
    }
    println!("pi-remote {} is running", env!("CARGO_PKG_VERSION"));
    Ok(())
}

fn status() -> Result<()> {
    let Some(host) = store::load(&store::directory())?.filter(|host| !host.clients.is_empty())
    else {
        println!("No phone is paired. Run `pi-remote pair`.");
        return Ok(());
    };
    let answer = exchange(&json!({"type":"status"}))?;
    match &answer {
        Some(answer) if answer["connected"] == true => println!("{}: connected", host.label),
        Some(answer) => println!(
            "{}: offline ({})",
            host.label,
            plain(answer["problem"].as_str().unwrap_or("connecting"))
        ),
        None => println!("{}: not running; it starts with `pi`", host.label),
    }
    let using = answer
        .map(|answer| answer["phones"].clone())
        .unwrap_or_default();
    for client in &host.clients {
        let here = using
            .as_array()
            .is_some_and(|keys| keys.iter().any(|key| key == client.public_key.as_str()));
        println!(
            "  {}  {}{}",
            plain(&client.id),
            plain(&client.label),
            match (client.this_computer, here) {
                (true, true) => "  (this computer, in use)",
                (true, false) => "  (this computer)",
                (false, true) => "  (in use)",
                (false, false) => "",
            }
        );
    }
    Ok(())
}

fn pair(tenant: Option<String>, name: Option<String>) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        // Someone must compare the digits and agree.
        return Err(Error::Config("pairing needs a terminal".into()));
    }
    let directory = store::directory();
    let mut stream = service::reach(&directory)?;
    let label = name.unwrap_or_else(computer_name);
    service::say(
        &mut stream,
        &json!({"type":"pair","tenant":tenant,"label":label}),
    )?;
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Err(Error::Config(
                "the remote background process stopped".into(),
            ));
        }
        let value: Value = serde_json::from_str(&line)?;
        match value["type"].as_str() {
            Some("code") => {
                let link = value["link"].as_str().unwrap_or_default();
                println!("{}", code(link)?);
                println!(
                    "1. Open Tachyon AI on your iPhone, signed in to the same account and tenant."
                );
                println!(
                    "2. Open Workspace, tap “コンピュータを追加” (“Mac を追加” in older apps), and scan this code."
                );
                println!("   Without a camera, paste this link there instead:\n\n{link}\n");
                println!("The code works once, for 5 minutes. Ctrl-C cancels.");
            }
            Some("confirm") => {
                println!(
                    "\n{} wants to use this computer. Its screen must show:\n\n    {}\n",
                    value["label"].as_str().unwrap_or("A phone"),
                    value["code"].as_str().unwrap_or_default()
                );
                print!(
                    "Same digits? This phone will read your sessions and can run commands you allow. [y/N] "
                );
                std::io::stdout().flush()?;
                // Keys pressed before the question are not an answer to it.
                // SAFETY: only discards unread input of an open descriptor.
                unsafe { libc::tcflush(libc::STDIN_FILENO, libc::TCIFLUSH) };
                let mut answer = String::new();
                std::io::stdin().read_line(&mut answer)?;
                let accept = matches!(answer.trim(), "y" | "Y" | "yes");
                service::say(
                    &mut stream,
                    &json!({"type":"confirm","accept":accept,"code":value["code"]}),
                )?;
                if !accept {
                    println!("Not paired.");
                    return Ok(());
                }
            }
            Some("here") => println!(
                "The Tachyon AI app on this computer is connected. The code still works for a phone."
            ),
            Some("left") => println!("The phone disconnected. Scan the code again."),
            Some("paired") => {
                println!(
                    "Paired with {}. Sessions you open with `pi` now appear on the phone.",
                    plain(value["label"].as_str().unwrap_or("the phone"))
                );
                return Ok(());
            }
            Some("failed") => {
                return Err(Error::Config(plain(
                    value["message"].as_str().unwrap_or("pairing failed"),
                )));
            }
            _ => {}
        }
    }
}

/// Text from a server or a phone must not control this terminal.
fn plain(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(300)
        .collect()
}

/// Dark modules on a light ground, whatever the terminal's colors are.
fn code(link: &str) -> Result<String> {
    let code = qrcode::QrCode::with_error_correction_level(link, qrcode::EcLevel::L)
        .map_err(|_| Error::Config("could not draw the code".into()))?;
    let width = code.width();
    let dark = |x: usize, y: usize| {
        (2..width + 2).contains(&x)
            && (2..width + 2).contains(&y)
            && code[(x - 2, y - 2)] == qrcode::Color::Dark
    };
    let mut text = String::new();
    for y in (0..width + 4).step_by(2) {
        text.push_str("\x1b[30;107m");
        for x in 0..width + 4 {
            text.push(match (dark(x, y), dark(x, y + 1)) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            });
        }
        text.push_str("\x1b[0m\n");
    }
    Ok(text)
}

fn computer_name() -> String {
    let (program, args): (_, &[&str]) = if cfg!(target_os = "macos") {
        ("scutil", &["--get", "ComputerName"])
    } else {
        ("uname", &["-n"])
    };
    std::process::Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().chars().take(60).collect::<String>())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "Computer".into())
}

#[cfg(test)]
mod garden_tests {
    use super::*;

    #[test]
    fn asking_requires_an_explicit_model_or_a_catalog_request() {
        use clap::Parser;
        for args in [
            &["ask", "--list-models"][..],
            &["ask", "--model", "example", "--report-tenant", "tn"],
        ] {
            assert!(Cli::try_parse_from(["pi-remote"].iter().chain(args)).is_ok());
        }
        for args in [
            &["ask"][..],
            &["ask", "--list-models", "--report-tenant", "tn"],
            &["ask", "--list-models", "--model", "example"],
            &["ask", "--model", "example", "secret"],
        ] {
            assert!(Cli::try_parse_from(["pi-remote"].iter().chain(args)).is_err());
        }
    }

    #[test]
    fn jobs_links_only_accept_the_exact_tenant_and_reference_grammar() {
        let tenant = format!("tn_{}", "a".repeat(26));
        let reference = "b".repeat(32);
        let row =
            json!({"job_ref":reference,"platform_tenant":tenant,"url":"https://untrusted.test/"});
        assert_eq!(
            job_link(&row).unwrap(),
            format!("https://platform-ui.txcloud.app/coding-jobs/mac-{reference}?tenant={tenant}")
        );
        for key in ["job_ref", "platform_tenant"] {
            for bad in [
                json!(null),
                json!(""),
                json!("../../../bad"),
                json!(format!("{tenant}&token=bad")),
            ] {
                let mut malformed = row.clone();
                malformed[key] = bad;
                assert!(job_link(&malformed).is_none());
            }
        }
    }

    #[test]
    fn jobs_accept_only_a_single_garden_result_or_eof() {
        for (message, expected) in [
            ("finished\n", Some("finished")),
            ("failed\n", Some("failed")),
            ("cancelled\n", Some("cancelled")),
            ("", None),
        ] {
            let (mut writer, reader) = UnixStream::pair().unwrap();
            let (hub, _peer) = UnixStream::pair().unwrap();
            writer.write_all(message.as_bytes()).unwrap();
            drop(writer);
            assert_eq!(garden_result(reader, &hub).unwrap(), expected);
        }
        for message in [
            "finished",
            "cancelled\r\n",
            "failed\nx",
            "running\n",
            "malformed input\n",
            "interrupted\n",
        ] {
            let (mut writer, reader) = UnixStream::pair().unwrap();
            let (hub, _peer) = UnixStream::pair().unwrap();
            writer.write_all(message.as_bytes()).unwrap();
            drop(writer);
            assert!(garden_result(reader, &hub).is_err());
        }
        let (_writer, reader) = UnixStream::pair().unwrap();
        let (hub, peer) = UnixStream::pair().unwrap();
        drop(peer);
        assert_eq!(garden_result(reader, &hub).unwrap(), None);
    }
}
