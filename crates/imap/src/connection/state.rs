//! Protocol state with controlled mutators (RFC 3501 Section3, Section7.1).
//!
//! All fields are private to this module. State is mutated through four
//! entry points, each handling a distinct lifecycle phase:
//!
//! - [`ProtocolState::apply_greeting`]  -  greeting processing at connect time.
//! - [`ProtocolState::apply_infrastructure_failure`]  -  TLS/stream failures.
//! - [`ProtocolState::apply_capability_fetch`]  -  explicit CAPABILITY or
//!   post-upgrade re-fetch.
//! - [`ProtocolState::apply_side_effects`]  -  ongoing response processing
//!   (the primary mutator during the driver loop).
//!
//! Tag-keyed armed effects signal in-flight
//! command context so that `apply_side_effects` can interpret state
//! transitions correctly. They do not mutate session state or capabilities
//! directly.
//!
//! Direct field assignment from outside this module is a compile error (I2).

use tracing::warn;

use super::{NotifyFlags, SessionState};
use crate::error::Error;
use crate::types::Response;
use crate::types::response::{
    Capability, GreetingResponse, GreetingStatus, ResponseCode, TaggedResponse, UntaggedResponse,
    UntaggedStatus,
};
use crate::types::validated::MailboxName;

/// Centralized protocol state (RFC 3501 Section3, Section7.1).
///
/// Owns every piece of mutable protocol state. Fields are private to
/// this module  -  callers read through getters, and mutation is
/// restricted to four methods: [`apply_greeting`](Self::apply_greeting),
/// [`apply_infrastructure_failure`](Self::apply_infrastructure_failure),
/// [`apply_capability_fetch`](Self::apply_capability_fetch), and
/// [`apply_side_effects`](Self::apply_side_effects).
#[derive(Debug)]
pub(crate) struct ProtocolState {
    /// Current session state (RFC 3501 Section3).
    state: SessionState,
    tls_active: bool,
    /// Driver exchange evidence, independent of protocol error classification.
    /// Reset at request admission; sends leave it unfinished until ReadLoop
    /// observes the terminal completion. Logout remains an independent veto.
    pub(in crate::connection) framing: super::driver::read_loop::Framing,
    /// Cached server capabilities (RFC 3501 Section7.2.1).
    pub(crate) session: std::sync::Arc<crate::types::profile::SessionCapabilities>,
    pub(super) pinned_view: std::sync::Arc<std::sync::OnceLock<crate::types::profile::Utf8View>>,
    /// Per-type NOTIFY registration flags (RFC 5465 Section5.1-5.8).
    notify: NotifyFlags,
    /// Currently selected mailbox, if any (RFC 3501 Section3.3).
    selected: Option<MailboxName>,
    /// Whether any SELECT or EXAMINE has succeeded in this session, even
    /// if CLOSE or UNSELECT has since returned it to Authenticated. Session
    /// history, not session state: RFC 5161 Section 3.1 forbids ENABLE once
    /// a mailbox has been selected. Reset only by UNAUTHENTICATE, which
    /// starts a new session (RFC 8437 Section 2).
    mailbox_selected: bool,
    /// One effect per command tag, shared by regular and pipeline dispatch.
    pending: std::collections::HashMap<String, PendingEffect>,
    /// Set when a tagged OK completed a LOGIN / AUTHENTICATE or
    /// UNAUTHENTICATE transition; taken by the driver, which owes that
    /// transition its capability refresh before it answers.
    transition: Option<SessionTransition>,
    /// The current selection's identity and announced counts, for response
    /// provenance and the EXISTS/RECENT guard (`connection/evidence.rs`).
    selection: Option<Selection>,
    /// A SELECT or EXAMINE in flight, from arming to its tagged completion.
    opening: Option<Opening>,
    /// How the last untagged response read was attributed.
    frame: FrameAttribution,
    /// Set by the tagged completion of an opening; taken by the driver to
    /// attribute the events the SELECT consumer reclassifies at finalize.
    finished_opening: Option<FinishedOpening>,
    /// Held evidence a deselect probe's tagged NO proved the prior
    /// selection's; published by the read loop in the frame that read it.
    tagged_released: Option<Released>,
}

/// The selected mailbox as far as response attribution is concerned.
#[derive(Debug, Clone)]
struct Selection {
    mailbox: MailboxName,
    uidvalidity: Option<u32>,
    /// False when the selection reported UIDNOTSTICKY, or when its SELECT
    /// answer failed validation: the server selected the mailbox but its
    /// UIDs are not taken at face value.
    uids_attributable: bool,
    /// The message count as the server last announced it, adjusted in wire
    /// order for every EXPUNGE and live VANISHED. `None` when unknown.
    exists: Option<u32>,
    /// The last RECENT count reported. A removal says nothing about RECENT.
    recent: Option<u32>,
    /// Opened by EXAMINE: read-only by protocol, so CLOSE on it expunges
    /// nothing (RFC 3501 section 6.4.2).
    by_examine: bool,
}

impl Selection {
    fn provenance(&self) -> crate::connection::evidence::Provenance {
        use crate::connection::evidence::Provenance;
        match self.uidvalidity {
            Some(uidvalidity) if self.uids_attributable => Provenance::Selection {
                mailbox: self.mailbox.clone(),
                uidvalidity,
            },
            _ => Provenance::Folder(self.mailbox.clone()),
        }
    }

    /// Apply one untagged response to the counts; true when an EXISTS or
    /// RECENT differs from the count already known (the guard: a server that
    /// repeats the same EXISTS on every command never reads as news, and an
    /// unknown baseline is never news).
    fn count(&mut self, u: &UntaggedResponse) -> bool {
        match u {
            UntaggedResponse::Exists(n) => {
                let news = self.exists.is_some_and(|known| known != *n);
                self.exists = Some(*n);
                news
            }
            UntaggedResponse::Recent(n) => {
                let news = self.recent.is_some_and(|known| known != *n);
                self.recent = Some(*n);
                news
            }
            UntaggedResponse::Expunge(_) => {
                self.exists = self.exists.map(|n| n.saturating_sub(1));
                false
            }
            UntaggedResponse::Vanished {
                earlier: false,
                uids,
            } => {
                // A `*` bound names no countable set: the count is unknown
                // until the server announces it again.
                let removed = uids.iter().try_fold(0u32, |total, range| {
                    range.is_numeric().then(|| {
                        let span = range.end().unwrap_or(range.start()) - range.start() + 1;
                        total.saturating_add(span)
                    })
                });
                self.exists = match removed {
                    Some(removed) => self.exists.map(|n| n.saturating_sub(removed)),
                    None => None,
                };
                false
            }
            _ => false,
        }
    }
}

/// A SELECT or EXAMINE between arming and its tagged completion.
#[derive(Debug)]
struct Opening {
    tag: String,
    /// The selection being opened, built up in wire order.
    target: Selection,
    /// The selection in place when the command was armed.
    prior: Option<Selection>,
    /// `* OK [CLOSED]` was read: every later response is the target's.
    closed_seen: bool,
    /// The server must send `[CLOSED]` when it closes the prior selection
    /// (RFC 7162 Section 3.2.11 for CONDSTORE and QRESYNC servers, RFC 9051
    /// Section 7.1 for IMAP4rev2), so a response before it is the prior's.
    closed_guaranteed: bool,
    /// A response arrived that may belong to either mailbox.
    ambiguous: bool,
    /// Synchronizing literals in the command not yet granted a `+`. Until
    /// the last grant the server has not received the command, so whatever
    /// it sends is the prior selection's, certainly.
    grants_pending: usize,
    /// What the responses read in the ambiguous phase (before any `[CLOSED]`,
    /// with a prior selection, not published at ingress) would be as the
    /// prior selection's evidence, held until a `[CLOSED]` proves them its.
    held: HeldEvidence,
    /// An EXAMINE of a freshly random name sent only to leave the prior
    /// mailbox: its tagged NO proves nothing was opened, so the held
    /// evidence is the prior's and is released then.
    deselect_probe: bool,
}

/// Flag-check UIDs held per opening, matching the account's per-folder bound
/// on pending checks; past it the wake still goes out.
const HELD_FLAG_UIDS: usize = 4096;

/// Evidence of the prior selection, held through an opening's ambiguous
/// phase: only what the sink needs, never a copy of the responses.
#[derive(Debug, Default)]
struct HeldEvidence {
    /// A UID-bearing FETCH, a removal, or count news was read.
    changed: bool,
    /// UIDs whose FETCH carried FLAGS.
    flag_uids: Vec<u32>,
}

/// Evidence a `[CLOSED]` proved to be the prior selection's, published by
/// the read loop in the frame that read the delimiter.
#[derive(Debug, Clone)]
pub(in crate::connection) struct Released {
    pub(in crate::connection) provenance: crate::connection::evidence::Provenance,
    pub(in crate::connection) flag_uids: Vec<u32>,
}

/// How responses of an opening that the driver emits only after its tagged
/// completion are attributed (`ProtocolState::take_finished_opening`).
#[derive(Debug, Clone)]
pub(in crate::connection) struct FinishedOpening {
    /// For a validated selection result.
    pub(in crate::connection) validated: crate::connection::evidence::Provenance,
    /// For a refused SELECT, or one whose answer failed validation.
    pub(in crate::connection) unvalidated: crate::connection::evidence::Provenance,
    /// The opening's responses may be the previous selection's: there was
    /// one, no `[CLOSED]` was read, and it was another mailbox or the same
    /// mailbox under another (or an unknown) UIDVALIDITY.
    pub(in crate::connection) rows_ambiguous: bool,
}

/// Attribution of one untagged response, read by `ReadLoop`.
#[derive(Debug, Clone, Default)]
pub(in crate::connection) struct FrameAttribution {
    /// Stamp for the event emissions this response causes.
    pub(in crate::connection) stamp: crate::connection::evidence::Provenance,
    /// Publish this response as evidence now, under this provenance: a
    /// pre-`[CLOSED]` response of the prior selection, which the SELECT
    /// consumer always holds back until finalize.
    pub(in crate::connection) ingress: Option<crate::connection::evidence::Provenance>,
    /// The count guard found news: publish a folder change.
    pub(in crate::connection) count_news: Option<crate::connection::evidence::Provenance>,
    /// This response was a `[CLOSED]` that proved held evidence the prior
    /// selection's: publish it now, every flag check before the one wake.
    pub(in crate::connection) released: Option<Released>,
}

/// Foreign completions cannot consume these; every own completion consumes one.
#[derive(Debug)]
enum PendingEffect {
    Logout,
    Authenticate,
    Select(MailboxName),
    Close,
    Unauthenticate,
    Notify(NotifyFlags),
}

/// A session transition that a tagged OK just completed.
///
/// `capabilities_supplied` is `true` only when that same tagged OK carried a
/// `[CAPABILITY ...]` code (RFC 3501 Section 6.2.2). A capability list seen
/// earlier in the exchange does not count: an untagged CAPABILITY can arrive
/// before the credentials do, and describes the session before the
/// transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) struct SessionTransition {
    pub(in crate::connection) capabilities_supplied: bool,
}

impl std::ops::Deref for ProtocolState {
    type Target = crate::types::profile::SessionCapabilities;
    fn deref(&self) -> &Self::Target {
        &self.session
    }
}

impl ProtocolState {
    pub(crate) fn new() -> Self {
        Self {
            state: SessionState::NotAuthenticated,
            tls_active: false,
            framing: super::driver::read_loop::Framing::Untouched,
            session: Default::default(),
            pinned_view: Default::default(),
            notify: NotifyFlags::default(),
            selected: None,
            mailbox_selected: false,
            pending: std::collections::HashMap::new(),
            transition: None,
            selection: None,
            opening: None,
            frame: FrameAttribution::default(),
            finished_opening: None,
            tagged_released: None,
        }
    }

    /// Evidence the tagged response just read released to the previous
    /// selection (a deselect probe's NO).
    pub(in crate::connection) fn take_tagged_released(&mut self) -> Option<Released> {
        self.tagged_released.take()
    }

    /// How the last untagged response read was attributed.
    pub(in crate::connection) fn frame_attribution(&self) -> &FrameAttribution {
        &self.frame
    }

    /// Where a response read now, outside any opening, belongs.
    pub(in crate::connection) fn current_provenance(
        &self,
    ) -> crate::connection::evidence::Provenance {
        self.selection
            .as_ref()
            .map(Selection::provenance)
            .unwrap_or_default()
    }

    /// Taken by the driver after an opening's tagged completion.
    pub(in crate::connection) fn take_finished_opening(&mut self) -> Option<FinishedOpening> {
        self.finished_opening.take()
    }

    /// Whether the opening that just completed read responses that may be
    /// the previous selection's; false when no opening just completed.
    pub(in crate::connection) fn finished_opening_rows_ambiguous(&self) -> bool {
        self.finished_opening
            .as_ref()
            .is_some_and(|finished| finished.rows_ambiguous)
    }

    /// The opening armed under `tag` waits for `count` continuation grants
    /// before the server has the whole command (one per synchronizing
    /// literal). Set at the send boundary, which knows the wire framing.
    pub(in crate::connection) fn await_literal_grants(&mut self, tag: &str, count: usize) {
        if let Some(opening) = self.opening.as_mut().filter(|opening| opening.tag == tag) {
            opening.grants_pending = count;
        }
    }

    /// The server completed a SELECT whose answer the client rejected: the
    /// mailbox is selected, but nothing it reports is attributed by UID.
    pub(in crate::connection) fn withhold_selection_uids(&mut self) {
        if let Some(selection) = &mut self.selection {
            selection.uids_attributable = false;
        }
    }

    /// The selection's UIDVALIDITY when its UIDs are attributable.
    pub(in crate::connection) fn selection_uidvalidity(&self) -> Option<u32> {
        self.selection
            .as_ref()
            .filter(|selection| selection.uids_attributable)
            .and_then(|selection| selection.uidvalidity)
    }

    /// Attribute one untagged response and apply it to the counts. Runs for
    /// every untagged response, in wire order, before it is routed.
    fn attribute(&mut self, u: &UntaggedResponse) {
        use crate::connection::evidence::Provenance;
        let is_closed = matches!(
            u,
            UntaggedResponse::Status {
                status: UntaggedStatus::Ok,
                code: Some(ResponseCode::Closed),
                ..
            }
        );
        let Some(opening) = &mut self.opening else {
            let mut frame = FrameAttribution::default();
            if let Some(selection) = &mut self.selection {
                frame.stamp = selection.provenance();
                if selection.count(u) {
                    frame.count_news = Some(frame.stamp.clone());
                }
            }
            self.frame = frame;
            return;
        };
        if opening.grants_pending > 0 {
            // The server cannot have begun a command it has not received:
            // this is the prior selection's, exactly as outside any opening.
            // Its counts move on `opening.prior`, which a BAD restores.
            let mut frame = FrameAttribution::default();
            if let Some(prior) = &mut opening.prior {
                frame.stamp = prior.provenance();
                if prior.count(u) {
                    frame.count_news = Some(frame.stamp.clone());
                }
            }
            self.frame = frame;
            return;
        }
        if is_closed {
            // A `[CLOSED]` the server was not obliged to send (or one ending a
            // same-mailbox reopen) proves the held responses the prior
            // selection's: publish them now, not at the completion, which a
            // BYE or a read failure may never reach.
            let held = std::mem::take(&mut opening.held);
            let released = match &opening.prior {
                Some(prior) if !opening.closed_seen && held.changed => Some(Released {
                    provenance: prior.provenance(),
                    flag_uids: held.flag_uids,
                }),
                _ => None,
            };
            opening.closed_seen = true;
            // Whatever was read before it was the previous mailbox's, as the
            // SELECT result reads it: the target starts over.
            let target = &mut opening.target;
            target.uidvalidity = None;
            target.uids_attributable = true;
            target.exists = None;
            target.recent = None;
            self.frame = FrameAttribution {
                released,
                ..FrameAttribution::default()
            };
            return;
        }
        let prior_phase = !opening.closed_seen
            && opening
                .prior
                .as_ref()
                .is_some_and(|prior| prior.mailbox != opening.target.mailbox);
        if prior_phase && opening.closed_guaranteed {
            // The prior mailbox's data: the server has not closed it yet.
            let prior = opening.prior.as_mut().expect("prior phase has a prior");
            let provenance = prior.provenance();
            let news = prior.count(u);
            self.frame = FrameAttribution {
                stamp: Provenance::Unknown,
                ingress: Some(provenance.clone()),
                count_news: news.then_some(provenance),
                released: None,
            };
            return;
        }
        if prior_phase || (!opening.closed_seen && opening.prior.is_some()) {
            // Without a `[CLOSED]` delimiter a response may be either
            // mailbox's. The SELECT result still reads it as the target's, so
            // the counts follow it, but nothing is published from it unless
            // a `[CLOSED]` arrives: what it would be as the prior selection's
            // evidence (its count guard included) is held for that.
            opening.ambiguous = true;
            if let Some(prior) = &mut opening.prior {
                let held = &mut opening.held;
                held.changed |= prior.count(u);
                match u {
                    UntaggedResponse::Fetch(row) => {
                        if let Some(uid) = row.uid {
                            held.changed = true;
                            if row.flags.is_some() && held.flag_uids.len() < HELD_FLAG_UIDS {
                                held.flag_uids.push(uid);
                            }
                        }
                    }
                    UntaggedResponse::Expunge(_)
                    | UntaggedResponse::Vanished { earlier: false, .. } => held.changed = true,
                    _ => {}
                }
            }
        }
        let target = &mut opening.target;
        match u {
            UntaggedResponse::Status {
                code: Some(ResponseCode::UidValidity(value)),
                status: UntaggedStatus::Ok,
                ..
            } if *value != 0 => target.uidvalidity = Some(*value),
            UntaggedResponse::Status {
                code: Some(ResponseCode::UidNotSticky),
                ..
            } => target.uids_attributable = false,
            _ => {}
        }
        // An opening's counts are its baseline, never news.
        let _ = target.count(u);
        self.frame = FrameAttribution {
            stamp: if prior_phase {
                Provenance::Unknown
            } else {
                Provenance::Folder(target.mailbox.clone())
            },
            ingress: None,
            count_news: None,
            released: None,
        };
    }

    /// Take the transition the last tagged OK completed, if any.
    pub(in crate::connection) fn take_transition(&mut self) -> Option<SessionTransition> {
        self.transition.take()
    }

    // -- Read-only getters --

    pub(in crate::connection) fn tls_active(&self) -> bool {
        self.tls_active
    }

    pub(in crate::connection) fn set_tls_active(&mut self, active: bool) {
        self.tls_active = active;
    }

    /// Current session state (RFC 3501 Section3).
    pub(crate) fn session_state(&self) -> SessionState {
        self.state
    }

    /// Cached server capabilities (RFC 3501 Section7.2.1).
    pub(crate) fn capabilities(&self) -> &[Capability] {
        &self.capabilities
    }

    /// Current NOTIFY registration flags (RFC 5465 Section5.1-5.8).
    pub(crate) fn notify(&self) -> NotifyFlags {
        self.notify
    }

    /// Successfully `ENABLE`d extensions (RFC 5161 Section3.2).
    #[cfg(test)]
    pub(crate) fn enabled(&self) -> &[Capability] {
        self.enabled.as_slice()
    }

    #[cfg(test)]
    /// Whether any mailbox has been selected in this session (RFC 5161
    /// Section 3.1). See the field.
    pub(crate) fn mailbox_selected(&self) -> bool {
        self.mailbox_selected
    }

    /// Build a read-only snapshot for the `watch::Sender` channel.
    ///
    /// Called by the driver task after every command completes to publish
    /// the latest state to observers.
    pub(in crate::connection) fn snapshot(&self) -> super::driver::ConnectionStateSnapshot {
        super::driver::ConnectionStateSnapshot {
            session_state: self.state,
            session: std::sync::Arc::clone(&self.session),
            pinned_view: std::sync::Arc::clone(&self.pinned_view),
            mailbox_selected: self.mailbox_selected,
            selected: self.selected.clone(),
            selected_uidvalidity: self.selection_uidvalidity(),
            selected_by_examine: self
                .selection
                .as_ref()
                .filter(|selection| {
                    selection.by_examine && matches!(self.state, SessionState::Selected)
                })
                .map(|selection| selection.mailbox.clone()),
        }
    }

    // -- Lifecycle mutators --
    //
    // These handle greeting processing, infrastructure failures, and
    // explicit capability fetches. Together with `apply_side_effects`
    // they form the complete set of state mutators.

    /// Process the server greeting (RFC 3501 Section7.1).
    ///
    /// Sets the session state based on the greeting status:
    /// - `OK` -> `NotAuthenticated`
    /// - `PREAUTH` -> `Authenticated`
    /// - `BYE` -> `Logout` + returns `Err(Error::Bye { .. })`
    ///
    /// Extracts `[CAPABILITY]` from the response code if present.
    /// Returns `Ok(Some(text))` if the greeting carried an `[ALERT]`,
    /// `Ok(None)` otherwise.
    pub(in crate::connection) fn apply_greeting(
        &mut self,
        g: &GreetingResponse,
    ) -> Result<Option<String>, Error> {
        match g.status {
            GreetingStatus::Ok => {
                // RFC 3501 Section3.1: Not Authenticated state.
                self.state = SessionState::NotAuthenticated;
            }
            GreetingStatus::PreAuth => {
                // RFC 3501 Section3.2: PREAUTH -> Authenticated state.
                self.state = SessionState::Authenticated;
            }
            GreetingStatus::Bye => {
                // RFC 3501 Section3.4: BYE greeting  -  server refusing connection.
                // RFC 3501 Section7.1.5 + RFC 5530: preserve response code.
                self.state = SessionState::Logout;
                return Err(Error::bye_with_code(g.text.clone(), g.code.clone()));
            }
        }

        // RFC 3501 Section7.2.1: greeting may carry [CAPABILITY] in the
        // response code  -  cache it to avoid an extra round-trip.
        if let Some(ResponseCode::Capability(caps)) = &g.code {
            std::sync::Arc::make_mut(&mut self.session)
                .capabilities
                .clone_from(caps);
        }

        // RFC 3501 Section7.1: [ALERT] in the greeting must be presented
        // to the user.
        if g.code == Some(ResponseCode::Alert) {
            return Ok(Some(g.text.clone()));
        }

        Ok(None)
    }

    /// Transition to `Logout` after an infrastructure failure.
    ///
    /// Used for TLS handshake failures, poisoned streams, and buffer
    /// violations where the connection is irrecoverably dead.
    pub(in crate::connection) fn apply_infrastructure_failure(&mut self) {
        self.state = SessionState::Logout;
        self.pending.clear();
        self.opening = None;
    }

    /// Replace the cached capability set (RFC 3501 Section7.2.1).
    ///
    /// Used for explicit CAPABILITY command output and post-upgrade
    /// re-fetches (RFC 3501 Section6.2.1).
    pub(in crate::connection) fn apply_capability_fetch(&mut self, caps: Vec<Capability>) {
        std::sync::Arc::make_mut(&mut self.session).capabilities = caps;
    }

    /// Arm this command's effect after preparation and caller commitment.
    pub(crate) fn arm_effect(&mut self, command: &crate::types::Command, tag: &str) {
        use crate::types::Command;
        let effect = match command {
            Command::Logout => PendingEffect::Logout,
            Command::Login { .. } | Command::Authenticate { .. } => PendingEffect::Authenticate,
            Command::Select { mailbox, .. } | Command::Examine { mailbox, .. } => {
                self.opening = Some(Opening {
                    tag: tag.to_owned(),
                    target: Selection {
                        mailbox: mailbox.clone(),
                        uidvalidity: None,
                        uids_attributable: true,
                        exists: None,
                        recent: None,
                        by_examine: matches!(command, Command::Examine { .. }),
                    },
                    prior: self.selection.clone(),
                    closed_seen: false,
                    closed_guaranteed: self.session.promises_closed(),
                    ambiguous: false,
                    grants_pending: 0,
                    held: HeldEvidence::default(),
                    deselect_probe: matches!(
                        command,
                        Command::Examine {
                            deselect_probe: true,
                            ..
                        }
                    ),
                });
                PendingEffect::Select(mailbox.clone())
            }
            Command::Close | Command::Unselect => PendingEffect::Close,
            Command::Unauthenticate => PendingEffect::Unauthenticate,
            Command::NotifySet(params) => PendingEffect::Notify(NotifyFlags::from(params)),
            Command::NotifyNone => PendingEffect::Notify(NotifyFlags::default()),
            _ => return,
        };
        self.pending.insert(tag.to_owned(), effect);
    }

    /// Own OK before a required literal grant means this command never ran.
    /// Remove only its effect: earlier pipelined commands still owe completions.
    /// NO/BAD must retain SELECT's legitimate deselection behavior.
    pub(in crate::connection) fn disarm_effect(&mut self, tag: &str) {
        self.pending.remove(tag);
        if self.opening.as_ref().is_some_and(|o| o.tag == tag) {
            self.opening = None;
        }
    }

    /// Overflow cancels registrations, never unrelated session transitions.
    fn cancel_pending_notify(&mut self) {
        self.pending
            .retain(|_, effect| !matches!(effect, PendingEffect::Notify(_)));
    }

    /// The SINGLE mutator. Called exclusively from the wire-reading
    /// wrapper in `ImapConnection`. Every protocol state transition
    /// happens here.
    ///
    /// RFC 3501 Section7.1: response codes in both tagged and untagged
    /// responses carry side effects (ALERT, CAPABILITY,
    /// NOTIFICATIONOVERFLOW).
    pub(crate) fn apply_side_effects(&mut self, resp: &Response) -> SideEffectDigest {
        let mut digest = SideEffectDigest::default();
        match resp {
            Response::Untagged(u) => {
                self.apply_untagged(u, &mut digest);
            }
            Response::Tagged(t) => {
                self.apply_tagged(t);
            }
            Response::Continuation(_) => {
                // A SELECT is never pipelined, so a grant read while its
                // opening still awaits one is that command's.
                if let Some(opening) = &mut self.opening {
                    opening.grants_pending = opening.grants_pending.saturating_sub(1);
                }
            }
            Response::Greeting(_) => {}
        }
        digest
    }

    // -- All private helpers below. None are pub(crate). --

    /// Handle side effects from untagged responses.
    ///
    /// The BYE state transition (RFC 3501 Section7.1.5) is handled first and
    /// independently of the response code. Each arm of the code-dispatch
    /// match then handles one of:
    /// - CAPABILITY refresh (RFC 3501 Section7.2.1)
    /// - NOTIFICATIONOVERFLOW clear (RFC 5465 Section5.8)
    /// - ENABLED accumulation (RFC 5161 Section3.2)
    fn apply_untagged(&mut self, u: &UntaggedResponse, digest: &mut SideEffectDigest) {
        // RFC 3501 Section7.1.5: BYE is fatal regardless of which response
        // code it carries. Detect it from the status tag alone, before the
        // code-dispatch match below, so a code with its own arm (e.g.
        // `* BYE [CAPABILITY ...]`) cannot shadow the shutdown.
        if let UntaggedResponse::Status {
            status: UntaggedStatus::Bye,
            ..
        } = u
        {
            self.state = SessionState::Logout;
            digest.had_bye = true;
        }

        self.attribute(u);

        match u {
            // RFC 3501 Section7.2.1: server MAY send unsolicited
            // `* CAPABILITY ...` at any time  -  update cached set.
            // RFC 3501 Section7.1: the equivalent `* OK [CAPABILITY ...]`
            // form also updates capabilities. These are server advertisements,
            // adopted on arrival even if the enclosing command later fails.
            UntaggedResponse::Capability(caps)
            | UntaggedResponse::Status {
                code: Some(ResponseCode::Capability(caps)),
                ..
            } => {
                std::sync::Arc::make_mut(&mut self.session)
                    .capabilities
                    .clone_from(caps);
            }
            // RFC 5465 Section5.8: NOTIFICATIONOVERFLOW means the server
            // dropped the NOTIFY registration. Clear all per-type flags.
            UntaggedResponse::Status {
                code: Some(ResponseCode::NotificationOverflow(_)),
                ..
            } => {
                warn!(
                    "server sent NOTIFICATIONOVERFLOW  -  NOTIFY registration \
                     cleared (RFC 5465 Section5.8)"
                );
                self.notify = NotifyFlags::default();
                // Cancel any pending NOTIFY SET  -  overflow takes precedence
                // over the new registration (RFC 5465 Section5.8).
                self.cancel_pending_notify();
            }
            // RFC 5161 Section3.2: `* ENABLED <ext1> <ext2> ...` updates the
            // set of active extensions. Accumulates across multiple ENABLE
            // commands with case-insensitive dedup. Adoption is immediate even
            // if ENABLE later fails: the server has announced a wire-mode
            // change, and rolling it back could misdecode later responses.
            UntaggedResponse::Enabled(exts) => {
                for ext in exts {
                    std::sync::Arc::make_mut(&mut self.session)
                        .enabled
                        .insert(Capability::from_imap_str(ext));
                }
                // Note: ENABLED is orthogonal to capabilities. The enabled
                // set is published via ConnectionStateSnapshot automatically.
            }
            _ => {}
        }
    }

    /// Handle side effects from tagged response codes.
    ///
    /// RFC 3501 Section7.1: tagged OK/NO/BAD may carry response codes.
    /// Also consumes the pending effect belonging to this exact tag.
    fn apply_tagged(&mut self, t: &TaggedResponse) {
        match &t.code {
            // RFC 3501 Section7.1 / Section7.2.1: "[CAPABILITY ...]" updates the
            // cached capability set.
            Some(ResponseCode::Capability(caps)) => {
                std::sync::Arc::make_mut(&mut self.session)
                    .capabilities
                    .clone_from(caps);
            }
            // RFC 5465 Section5.8: "[NOTIFICATIONOVERFLOW]" means the server
            // dropped the NOTIFY registration. Clear all per-type flags.
            Some(ResponseCode::NotificationOverflow(_)) => {
                warn!(
                    "tagged NOTIFICATIONOVERFLOW  -  NOTIFY registration \
                     cleared (RFC 5465 Section5.8)"
                );
                self.notify = NotifyFlags::default();
                // Cancel any pending NOTIFY SET  -  overflow takes precedence
                // over the new registration (RFC 5465 Section5.8).
                self.cancel_pending_notify();
            }
            _ => {}
        }

        // Consume on OK, NO and BAD alike. Foreign tags change no command
        // effect, although their advertised response codes still apply.
        let Some(effect) = self.pending.remove(&t.tag) else {
            return;
        };
        let ok = t.status == crate::types::response::StatusKind::Ok;
        let capabilities_supplied = matches!(t.code, Some(ResponseCode::Capability(_)));
        match effect {
            PendingEffect::Logout if ok => self.state = SessionState::Logout,
            PendingEffect::Authenticate if ok => {
                self.state = SessionState::Authenticated;
                self.transition = Some(SessionTransition {
                    capabilities_supplied,
                });
            }
            PendingEffect::Select(mailbox) => {
                let mut opening = self.opening.take().filter(|opening| opening.tag == t.tag);
                let closed_seen = opening.as_ref().is_some_and(|o| o.closed_seen);
                // A deselect probe refused with NO opened nothing (its name
                // is fresh and random), so every response it read before the
                // NO was the prior mailbox's: release what was held, as a
                // `[CLOSED]` would have. One already released by a `[CLOSED]`
                // left nothing held.
                if t.status == crate::types::response::StatusKind::No
                    && let Some(opening) = opening.as_mut().filter(|o| o.deselect_probe)
                {
                    let held = std::mem::take(&mut opening.held);
                    if let Some(prior) = opening.prior.as_ref().filter(|_| held.changed) {
                        self.tagged_released = Some(Released {
                            provenance: prior.provenance(),
                            flag_uids: held.flag_uids,
                        });
                    }
                }
                if let Some(opening) = &opening {
                    self.finished_opening = Some(finish_opening(opening, t));
                }
                if ok {
                    self.state = SessionState::Selected;
                    self.selected = Some(mailbox);
                    self.mailbox_selected = true;
                    self.selection = opening.map(|opening| {
                        let mut target = opening.target;
                        apply_tagged_selection_code(&mut target, t);
                        target
                    });
                } else if t.status == crate::types::response::StatusKind::No || closed_seen {
                    // RFC 3501 Section 6.3.1: NO deselects, BAD does not -
                    // unless the server already announced `[CLOSED]`, after
                    // which the prior mailbox cannot still be selected.
                    self.state = SessionState::Authenticated;
                    self.selected = None;
                    self.selection = None;
                } else if let Some(opening) = opening {
                    // The prior selection survives a BAD, with the counts its
                    // own responses moved during the command; a response that
                    // may have been either mailbox's leaves them unknown.
                    self.selection = opening.prior.map(|mut prior| {
                        if opening.ambiguous {
                            prior.exists = None;
                            prior.recent = None;
                        }
                        prior
                    });
                }
            }
            PendingEffect::Close if ok => {
                self.state = SessionState::Authenticated;
                self.selected = None;
                self.selection = None;
            }
            PendingEffect::Unauthenticate if ok => {
                self.state = SessionState::NotAuthenticated;
                self.selected = None;
                self.selection = None;
                self.mailbox_selected = false;
                self.notify = NotifyFlags::default();
                std::sync::Arc::make_mut(&mut self.session).enabled.clear();
                self.pending.clear();
                self.transition = Some(SessionTransition {
                    capabilities_supplied,
                });
            }
            PendingEffect::Notify(flags) if ok => self.notify = flags,
            _ => {}
        }
    }
}

/// The tagged OK of a SELECT may carry its UIDVALIDITY or UIDNOTSTICKY.
fn apply_tagged_selection_code(target: &mut Selection, t: &TaggedResponse) {
    match &t.code {
        Some(ResponseCode::UidValidity(value)) if *value != 0 => {
            target.uidvalidity = Some(*value);
        }
        Some(ResponseCode::UidNotSticky) => target.uids_attributable = false,
        _ => {}
    }
}

/// How an opening's finalize-time events are attributed. Responses after
/// `[CLOSED]`, or with nothing selected before, are the target's; with a prior
/// selection and no delimiter they are the target's only when it is the same
/// mailbox, and then by folder alone.
fn finish_opening(opening: &Opening, t: &TaggedResponse) -> FinishedOpening {
    use crate::connection::evidence::Provenance;
    let mut target = opening.target.clone();
    apply_tagged_selection_code(&mut target, t);
    let folder = Provenance::Folder(target.mailbox.clone());
    let target_known = opening.closed_seen || opening.prior.is_none();
    let same_mailbox = opening
        .prior
        .as_ref()
        .is_some_and(|prior| prior.mailbox == target.mailbox);
    // A same-mailbox reopen under the same known epoch names the same
    // messages either side of the switch; anything else undelimited may not.
    let rows_ambiguous = !target_known
        && opening.prior.as_ref().is_some_and(|prior| {
            prior.mailbox != target.mailbox
                || prior.uidvalidity.is_none()
                || prior.uidvalidity != target.uidvalidity
        });
    if target_known {
        FinishedOpening {
            validated: target.provenance(),
            unvalidated: folder,
            rows_ambiguous,
        }
    } else if same_mailbox {
        FinishedOpening {
            validated: folder.clone(),
            unvalidated: folder,
            rows_ambiguous,
        }
    } else {
        FinishedOpening {
            validated: Provenance::Unknown,
            unvalidated: Provenance::Unknown,
            rows_ambiguous,
        }
    }
}

/// Summary of side effects applied during a single
/// [`ProtocolState::apply_side_effects`] call.
///
/// Returned to the driver so it can stop response processing on a fatal
/// server shutdown without re-inspecting protocol state.
#[must_use = "route the digest through the driver's BYE short-circuit"]
#[derive(Debug, Default)]
pub(crate) struct SideEffectDigest {
    /// A `* BYE` was received (RFC 3501 Section7.1.5).
    had_bye: bool,
}

impl SideEffectDigest {
    /// Whether the response was an untagged server shutdown.
    pub(super) const fn had_bye(&self) -> bool {
        self.had_bye
    }
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
