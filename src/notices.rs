//! When the owner's phones are told that a session waits or is done.
use std::collections::HashSet;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// Someone at the Mac or on the phone may act within this time.
pub(crate) const PAUSE: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notice {
    Waiting,
    Finished,
}

impl Notice {
    pub fn name(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Finished => "finished",
        }
    }
}

/// A paired phone, and whether it shows the session right now.
pub(crate) struct Phone {
    pub id: String,
    pub watching: bool,
}

#[derive(Default)]
pub(crate) struct Notices {
    /// The phone asked for something since the last run ended.
    pub for_phone: bool,
    finished: Option<Instant>,
    /// Phones that know about the question that is open now.
    told: HashSet<String>,
}

impl Notices {
    /// Of a session that the phone starts.
    pub fn for_phone() -> Self {
        Self {
            for_phone: true,
            ..Self::default()
        }
    }

    /// A run ended. Work that only the Mac asked for concerns no phone.
    pub fn run_ended(&mut self) {
        if std::mem::take(&mut self.for_phone) {
            self.finished = Some(Instant::now());
        }
    }

    /// What to send now, and the phones to leave out. `waits_since` is the
    /// time of the oldest open question.
    pub fn due(
        &mut self,
        waits_since: Option<Instant>,
        running: bool,
        phones: &[Phone],
    ) -> Option<(Notice, Vec<String>)> {
        let notice = if let Some(since) = waits_since {
            if since.elapsed() < PAUSE {
                return None;
            }
            Notice::Waiting
        } else {
            self.told.clear();
            if self.finished?.elapsed() < PAUSE {
                return None;
            }
            self.finished = None;
            if running {
                return None;
            }
            Notice::Finished
        };
        let (to, except): (Vec<&Phone>, Vec<&Phone>) = phones
            .iter()
            .partition(|phone| !phone.watching && !self.told.contains(&phone.id));
        if to.is_empty() {
            return None;
        }
        if notice == Notice::Waiting {
            self.told.extend(to.iter().map(|phone| phone.id.clone()));
        }
        Some((
            notice,
            except.iter().map(|phone| phone.id.clone()).collect(),
        ))
    }
}

/// How the phone finds the session of a notice. The server cannot turn it
/// back into the ID, which a person may have chosen.
pub(crate) fn session_ref(host: &str, session: &str) -> String {
    let digest = Sha256::digest(format!("pi-remote-notice\n{host}\n{session}"));
    crate::cipher::hex(&digest[..16])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn phones(watching: [bool; 2]) -> Vec<Phone> {
        ["a", "b"]
            .into_iter()
            .zip(watching)
            .map(|(id, watching)| Phone {
                id: id.into(),
                watching,
            })
            .collect()
    }

    fn earlier() -> Option<Instant> {
        Instant::now().checked_sub(PAUSE)
    }

    #[test]
    fn each_phone_that_looks_away_hears_once_about_an_open_question() {
        let mut notices = Notices::default();
        let now = Some(Instant::now());
        assert_eq!(notices.due(now, true, &phones([false, false])), None);
        assert_eq!(
            notices.due(earlier(), true, &phones([false, true])),
            Some((Notice::Waiting, vec!["b".into()]))
        );
        assert_eq!(notices.due(earlier(), true, &phones([false, true])), None);
        // The other phone closes the session without an answer.
        assert_eq!(
            notices.due(earlier(), true, &phones([false, false])),
            Some((Notice::Waiting, vec!["a".into()]))
        );
        assert_eq!(notices.due(earlier(), true, &phones([false, false])), None);
        // Answered; the next question is a new one.
        assert_eq!(notices.due(None, true, &phones([false, false])), None);
        assert_eq!(
            notices.due(earlier(), true, &phones([false, false])),
            Some((Notice::Waiting, vec![]))
        );
    }

    #[test]
    fn only_work_for_the_phone_is_reported_as_done() {
        let mut notices = Notices::default();
        notices.run_ended();
        assert!(notices.finished.is_none());

        notices.for_phone = true;
        notices.run_ended();
        assert_eq!(notices.due(None, false, &phones([false, false])), None);
        notices.finished = earlier();
        assert_eq!(
            notices.due(None, false, &phones([true, false])),
            Some((Notice::Finished, vec!["a".into()]))
        );
        assert_eq!(notices.due(None, false, &phones([false, false])), None);

        // Another run started meanwhile, or every phone saw the end.
        for (running, watching) in [(true, [false; 2]), (false, [true; 2])] {
            notices.finished = earlier();
            assert_eq!(notices.due(None, running, &phones(watching)), None);
            assert!(notices.finished.is_none());
        }
    }

    #[test]
    fn a_reference_has_one_fixed_form() {
        // The app computes the same value; see PROTOCOL.md.
        let reference = session_ref("rh_01", "my session");
        assert_eq!(reference.len(), 32);
        assert_ne!(reference, session_ref("rh_02", "my session"));
        assert_eq!(reference, REFERENCE);
    }

    const REFERENCE: &str = "09e10a7cfac4c723c23783759aa55d11";
}
