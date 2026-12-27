//! How much charge this Mac has left, for the phone that is looking at it.
use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;

pub(crate) const EVERY: Duration = Duration::from_secs(30);

/// Null on a Mac without a battery, or when it cannot be told.
pub(crate) async fn read() -> Value {
    if !cfg!(target_os = "macos") {
        return Value::Null;
    }
    let output = tokio::process::Command::new("/usr/bin/pmset")
        .args(["-g", "batt"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(Duration::from_secs(5), output).await {
        Ok(Ok(output)) => parse(&String::from_utf8_lossy(&output.stdout)),
        _ => Value::Null,
    }
}

fn parse(text: &str) -> Value {
    // A mouse or a UPS has a line of its own.
    let percent = text
        .lines()
        .find(|line| line.trim_start().starts_with("-InternalBattery"))
        .and_then(|line| line.split_once('%'))
        .and_then(|(before, _)| before.split_whitespace().next_back())
        .and_then(|digits| digits.parse::<u8>().ok())
        .filter(|percent| *percent <= 100);
    match percent {
        Some(percent) => json!({"percent":percent,"plugged":text.contains("'AC Power'")}),
        None => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_pmset_prints() {
        let on_battery = "Now drawing from 'Battery Power'\n -InternalBattery-0 (id=23199843)\t57%; discharging; 2:36 remaining present: true\n";
        assert_eq!(parse(on_battery), json!({"percent":57,"plugged":false}));
        let charged = "Now drawing from 'AC Power'\n -Magic Mouse (id=1)\t9%; discharging; present: true\n -InternalBattery-0 (id=2)\t100%; charged; 0:00 remaining present: true\n";
        assert_eq!(parse(charged), json!({"percent":100,"plugged":true}));
        for none in [
            "",
            "Now drawing from 'AC Power'\n",
            "Now drawing from 'AC Power'\n -InternalBattery-0 (id=2)\t(no estimate)\n",
            " -InternalBattery-0 (id=2)\t900%; charged\n",
        ] {
            assert_eq!(parse(none), Value::Null, "{none}");
        }
    }
}
