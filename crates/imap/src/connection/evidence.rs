//! Per-response selection provenance, and the evidence a data session's
//! declined and unsolicited responses carry about the folder they belong to.
//!
//! A response the active command did not keep (a declined FETCH during a
//! SEARCH, a FETCH during NOOP, removals a failing MOVE surrendered) used to
//! reach only the typed event queue, which nothing reads on a pooled or
//! retained session. The driver now attributes each such response to the
//! selection it belongs to at the moment it is read (`Provenance`, computed by
//! `ProtocolState` in wire order, including the `[CLOSED]` boundary of a
//! SELECT that replaces an earlier one) and publishes it here as it is
//! processed, independent of the queue and of whoever holds the session. The
//! account installs the sink (`account/wakes.rs`), which turns it into a scope
//! wake and, where the UID is attributable, a pending Basic flag check.
//!
//! What is evidence: a FETCH row with a UID (a flag-check UID when it also
//! carries FLAGS), a sequence EXPUNGE, a live VANISHED. A FETCH row without a
//! UID is not evidence: it reads the same as a target's own answer with the
//! UID left out. `VANISHED (EARLIER)` is a historical report. EXISTS and
//! RECENT are judged by `ProtocolState`'s count guard, not here.

use std::sync::{Arc, OnceLock};

use crate::types::MailboxName;
use crate::types::response::UntaggedResponse;

use super::typed_event::TypedEvent;

/// Where a response is attributed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum Provenance {
    /// Not attributable to any selection: nothing is published.
    #[default]
    Unknown,
    /// The folder is known but its UIDs may not be taken at face value (the
    /// selection is still opening, its metadata was not validated, or its UIDs
    /// are not sticky): a wake only.
    Folder(MailboxName),
    /// A validated selection with a sticky UID space under `uidvalidity`.
    Selection {
        mailbox: MailboxName,
        uidvalidity: u32,
    },
}

impl Provenance {
    pub(crate) fn mailbox(&self) -> Option<&MailboxName> {
        match self {
            Self::Unknown => None,
            Self::Folder(mailbox) | Self::Selection { mailbox, .. } => Some(mailbox),
        }
    }
}

/// The account side of the evidence channel.
pub(crate) trait EvidenceSink: Send + Sync {
    /// Something changed in `folder` that this session did not cause (or did
    /// not keep as its own answer). `flag_check` names a UID under its
    /// UIDVALIDITY whose flags another client changed.
    fn observed(&self, folder: &MailboxName, flag_check: Option<(u32, u32)>);

    /// One change in `folder` carrying several flag checks under
    /// `uidvalidity`: every check is recorded before the one wake, so a pass
    /// the wake brings forward cannot take some and miss the rest.
    fn observed_all(&self, folder: &MailboxName, uidvalidity: Option<u32>, uids: &[u32]);
}

/// Shared between the driver's event sink and the connection handle, so the
/// pool can install the account's sink after the session is dialed. Before it
/// is installed the session is still in setup and has no selection.
#[derive(Default)]
pub(crate) struct EvidenceSlot(OnceLock<Arc<dyn EvidenceSink>>);

impl EvidenceSlot {
    pub(crate) fn install(&self, sink: Arc<dyn EvidenceSink>) {
        let _ = self.0.set(sink);
    }

    fn get(&self) -> Option<&Arc<dyn EvidenceSink>> {
        self.0.get()
    }

    /// Publish a folder-level change (the count guard's EXISTS/RECENT news).
    pub(crate) fn changed(&self, provenance: &Provenance) {
        if let (Some(sink), Some(mailbox)) = (self.get(), provenance.mailbox()) {
            sink.observed(mailbox, None);
        }
    }

    /// Publish the prior selection's evidence a `[CLOSED]` released
    /// (`ProtocolState`'s held evidence): one change, with a flag check for
    /// each UID when the provenance attributes UIDs.
    pub(crate) fn released(&self, provenance: &Provenance, flag_uids: &[u32]) {
        let (Some(sink), Some(mailbox)) = (self.get(), provenance.mailbox()) else {
            return;
        };
        match provenance {
            Provenance::Selection { uidvalidity, .. } => {
                sink.observed_all(mailbox, Some(*uidvalidity), flag_uids);
            }
            _ => sink.observed_all(mailbox, None, &[]),
        }
    }

    pub(crate) fn event(&self, event: &TypedEvent, provenance: &Provenance) {
        let evidence = match event {
            TypedEvent::FetchUpdate(row) => Kind::Fetch {
                uid: row.uid,
                flags: row.flags.is_some(),
            },
            TypedEvent::Expunge(_) | TypedEvent::Vanished { earlier: false, .. } => Kind::Removal,
            _ => return,
        };
        self.publish(evidence, provenance);
    }

    pub(crate) fn response(&self, response: &UntaggedResponse, provenance: &Provenance) {
        let evidence = match response {
            UntaggedResponse::Fetch(row) => Kind::Fetch {
                uid: row.uid,
                flags: row.flags.is_some(),
            },
            UntaggedResponse::Expunge(_) | UntaggedResponse::Vanished { earlier: false, .. } => {
                Kind::Removal
            }
            _ => return,
        };
        self.publish(evidence, provenance);
    }

    fn publish(&self, evidence: Kind, provenance: &Provenance) {
        let Some(sink) = self.get() else {
            return;
        };
        let Some(mailbox) = provenance.mailbox() else {
            return;
        };
        let flag_check = match (evidence, provenance) {
            (Kind::Fetch { uid: None, .. }, _) => return,
            (
                Kind::Fetch {
                    uid: Some(uid),
                    flags: true,
                },
                Provenance::Selection { uidvalidity, .. },
            ) => Some((*uidvalidity, uid)),
            _ => None,
        };
        sink.observed(mailbox, flag_check);
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Fetch { uid: Option<u32>, flags: bool },
    Removal,
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Mutex;

    use super::*;

    /// One publication: the folder, and the flag check if any.
    pub(crate) type Published = (String, Option<(u32, u32)>);

    /// Records every publication, for transcripts.
    #[derive(Default)]
    pub(crate) struct Recorder(pub(crate) Mutex<Vec<Published>>);

    impl EvidenceSink for Recorder {
        fn observed(&self, folder: &MailboxName, flag_check: Option<(u32, u32)>) {
            self.0
                .lock()
                .unwrap()
                .push((folder.as_str().to_owned(), flag_check));
        }

        fn observed_all(&self, folder: &MailboxName, uidvalidity: Option<u32>, uids: &[u32]) {
            let mut published = self.0.lock().unwrap();
            match uidvalidity {
                Some(uidvalidity) if !uids.is_empty() => published.extend(
                    uids.iter()
                        .map(|uid| (folder.as_str().to_owned(), Some((uidvalidity, *uid)))),
                ),
                _ => published.push((folder.as_str().to_owned(), None)),
            }
        }
    }
}
