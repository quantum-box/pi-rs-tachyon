//! The command that Antigravity runs before it uses a tool.
#![cfg(unix)]
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::{Command, Output, Stdio};

fn hook(socket: Option<&std::path::Path>, input: &str) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pi-remote"));
    command
        .arg("antigravity-hook")
        .env_remove("PI_REMOTE_GATE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(socket) = socket {
        command.env("PI_REMOTE_GATE", socket);
    }
    let mut child = command.spawn().unwrap();
    let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
    child.wait_with_output().unwrap()
}

#[test]
fn it_passes_on_the_call_and_the_answer() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("s");
    let listener = UnixListener::bind(&socket).unwrap();
    let phone = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        (&stream).write_all(b"{\"decision\":\"deny\"}\n").unwrap();
        line
    });
    let output = hook(Some(&socket), "{\n  \"toolCall\": {}\n}");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"{\"decision\":\"deny\"}\n");
    assert_eq!(phone.join().unwrap(), "{\"toolCall\":{}}\n");
}

/// Then the command around it says no.
#[test]
fn it_fails_without_an_answer() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("s");
    let listener = UnixListener::bind(&socket).unwrap();
    let gone = std::thread::spawn(move || drop(listener.accept().unwrap()));
    for output in [
        hook(Some(&socket), "{}"),
        hook(Some(&directory.path().join("none")), "{}"),
        hook(Some(&socket), "no"),
        hook(None, "{}"),
    ] {
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
    }
    gone.join().unwrap();
}
