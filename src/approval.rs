//! What a phone may let pi-rs do.
//!
//! Pure decisions over every combination of their inputs. The hub evaluates
//! them in its single event loop, so an answer and its effect cannot race.

/// Tools whose whole effect is a file change that the phone can show.
const FILE_CHANGE_TOOLS: &[&str] = &["edit", "write"];

pub(crate) const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

pub(crate) fn changes_files(tool: &str) -> bool {
    FILE_CHANGE_TOOLS.contains(&tool)
}

/// Whether a tool that changes something may skip the question. It always may
/// unless the person chose to confirm. Then only file changes can be allowed for
/// a whole session: the next `bash` call is a different command. An agent that
/// remembers a command itself does not ask for the same one again.
pub(crate) fn runs_unasked(
    confirms: bool,
    file_change: bool,
    session_allows_changes: bool,
) -> bool {
    !confirms || (file_change && session_allows_changes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    AllowOnce,
    AllowSession,
    /// Also in later sessions.
    AllowAlways,
    Deny,
}

/// The state of a request when an answer arrives.
#[derive(Clone, Copy)]
pub(crate) struct Asked {
    /// The phone is on this Mac's own list.
    pub registered: bool,
    /// Not answered, cancelled or expired.
    pub open: bool,
    /// The phone received everything the tool will do.
    pub complete: bool,
    pub file_change: bool,
    /// The agent itself allows the very same command again, and no other.
    pub repeats: bool,
    /// A plain command, which can be allowed for good.
    pub lasts: bool,
}

/// Whether the answer may run the tool.
pub(crate) fn may_run(asked: Asked, decision: Decision, verified: bool) -> bool {
    let within_scope = match decision {
        Decision::AllowOnce => true,
        Decision::AllowSession => asked.file_change || asked.repeats,
        Decision::AllowAlways => asked.lasts,
        Decision::Deny => false,
    };
    asked.registered && asked.open && asked.complete && verified && within_scope
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_answer_matches_the_rule_table() {
        for bits in 0..128u8 {
            let bit = |n: u8| bits & (1 << n) != 0;
            let asked = Asked {
                registered: bit(0),
                open: bit(1),
                complete: bit(2),
                file_change: bit(3),
                repeats: bit(5),
                lasts: bit(6),
            };
            let verified = bit(4);
            for decision in [
                Decision::AllowOnce,
                Decision::AllowSession,
                Decision::AllowAlways,
                Decision::Deny,
            ] {
                // Any single stopping rule wins over an allowing one.
                let stopped = !asked.registered
                    || !asked.open
                    || !asked.complete
                    || !verified
                    || decision == Decision::Deny
                    || (decision == Decision::AllowAlways && !asked.lasts)
                    || (decision == Decision::AllowSession && !asked.file_change && !asked.repeats);
                assert_eq!(
                    may_run(asked, decision, verified),
                    !stopped,
                    "{bits:07b} {decision:?}"
                );
            }
        }
    }

    #[test]
    fn only_file_changes_are_allowed_for_a_session() {
        for tool in ["bash", "mcp__x__y", "write_todo", "powershell"] {
            assert!(!runs_unasked(true, changes_files(tool), true), "{tool}");
            assert!(runs_unasked(false, changes_files(tool), false), "{tool}");
        }
        for tool in ["edit", "write"] {
            assert!(runs_unasked(true, changes_files(tool), true));
            assert!(!runs_unasked(true, changes_files(tool), false));
            assert!(runs_unasked(false, changes_files(tool), false));
        }
    }
}
