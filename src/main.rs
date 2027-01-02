//! Operate this Mac's pi-rs sessions from the owner's paired phone.
//!
//! One executable, three jobs: the commands of the person at the Mac, the
//! extension that pi-rs starts, and the background process that talks to the
//! phones. The protocol is in `PROTOCOL.md`. Upstream Pi has no counterpart.
#[cfg(unix)]
mod account;
#[cfg(unix)]
mod agent;
#[cfg(unix)]
mod antigravity;
#[cfg(unix)]
mod approval;
#[cfg(unix)]
mod ask;
#[cfg(unix)]
mod bot;
#[cfg(unix)]
mod cipher;
#[cfg(unix)]
mod classifier;
#[cfg(unix)]
mod claude;
#[cfg(unix)]
mod cli;
#[cfg(unix)]
mod codex;
#[cfg(unix)]
mod codex_hook;
#[cfg(unix)]
mod gate;
#[cfg(unix)]
mod here;
#[cfg(unix)]
mod hooks;
#[cfg(unix)]
mod hub;
#[cfg(unix)]
mod jobs;
#[cfg(unix)]
mod mcp_app;
#[cfg(unix)]
mod models;
mod notices;
#[cfg(unix)]
mod power;
#[cfg(unix)]
mod questions;
#[cfg(unix)]
mod relay;
#[cfg(unix)]
mod repository;
#[cfg(unix)]
mod review;
#[cfg(unix)]
mod rpc;
mod rules;
#[cfg(unix)]
mod service;
#[cfg(unix)]
mod session;
#[cfg(unix)]
mod store;
#[cfg(unix)]
mod transcript;
#[cfg(unix)]
mod workspace;
mod worktree;

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    let extension = std::env::args_os()
        .nth(1)
        .is_some_and(|argument| argument.to_string_lossy().starts_with("--pi-rs-extension-"));
    let result = if extension {
        pi_rs_extensions::serve_extension(std::sync::Arc::new(hooks::Remote))
    } else {
        cli::run()
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("pi-remote needs macOS or Linux.");
    std::process::ExitCode::FAILURE
}
