use bifrost_types::{
    AccountError, AccountOperation, Checkpoint, ObjectId, PageBoundary, Protocol, SyncEvent,
};

use super::error::raw_message_not_found;
use bytes::Bytes;

use crate::types::FetchAttr;

use super::{ImapAccount, batch, decode_object_id, guarded_receiver_stream, terminated_event};

pub(super) enum BlobError {
    Account(AccountError),
    Imap(crate::Error),
    ChannelDropped,
}

impl From<AccountError> for BlobError {
    fn from(value: AccountError) -> Self {
        Self::Account(value)
    }
}

impl From<crate::Error> for BlobError {
    fn from(value: crate::Error) -> Self {
        Self::Imap(value)
    }
}

/// Client-side ceiling on one raw-message read.
///
/// Every other body path carries a budget (hydration 256 MiB, draft fetch
/// 64 MiB) because the response size is the server's to choose: a corrupt
/// or adversarial peer can answer a single `BODY.PEEK[]` with an arbitrary
/// number of octets. The budget bounds delivered body octets in total and
/// declared literal octets before parsing. It is not a peak-memory bound:
/// one complete response (one range of a ranged read, or the whole body
/// from a server that ignores ranges) is buffered before delivery, and syntax, parsed
/// objects and retained backing capacity add overhead. Crossing the body
/// budget is `crate::error::ResultLimit::Fetch`.
const RAW_FETCH_BUDGET: usize = 256 * 1024 * 1024;

/// Batches the raw-read stream may queue ahead of its consumer.
const RAW_QUEUE: usize = 2;

/// Open a message's assembled RFC822 octets (`BODY.PEEK[]`).
///
/// Decodes an `ObjectId` (folder / uidvalidity / uid, no section) and reads
/// the whole message in `RAW_CHUNK` ranges, tagging transport errors
/// `OpenRawRfc822`. It shares no code with the `Account::open_blob` entry
/// point, which IMAP answers `Unsupported`.
///
/// Each range is one batch, emitted when its FETCH response is parsed, under
/// `RAW_FETCH_BUDGET` in total. A range is not emitted while its literal is
/// still arriving: framing and parsing finish before the response is
/// delivered, so the first byte waits for the first range, not the message.
pub(crate) fn open_raw_rfc822(
    account: ImapAccount,
    message: ObjectId,
) -> bifrost_types::AccountStream<SyncEvent<Bytes>> {
    // Each batch is up to one `RAW_CHUNK` range, so a deep queue would let a
    // slow consumer hold many ranges at once; two keeps the next range
    // in flight while the consumer works on the current one.
    let (tx, rx) = tokio::sync::mpsc::channel(RAW_QUEUE);
    let scope_id = message.0.clone();
    let task = super::spawn_classed(async move {
        match run_raw(account.clone(), message.clone(), &tx).await {
            Ok(()) => {
                let _ = tx.send(SyncEvent::Done(None::<Checkpoint>)).await;
            }
            Err(BlobError::ChannelDropped) => {}
            Err(BlobError::Account(err)) => {
                let _ = tx.send(terminated_event(err)).await;
            }
            Err(BlobError::Imap(err)) => {
                let error = super::account_error_with(
                    err,
                    super::error::ImapErrorContext::operation(AccountOperation::OpenRawRfc822)
                        .with_message_id(scope_id),
                );
                let _ = tx.send(terminated_event(error)).await;
            }
        }
    });
    guarded_receiver_stream(rx, task)
}

async fn run_raw(
    account: ImapAccount,
    message: ObjectId,
    tx: &tokio::sync::mpsc::Sender<SyncEvent<Bytes>>,
) -> Result<(), BlobError> {
    let decoded = decode_object_id(&message, AccountOperation::OpenRawRfc822)?;
    let outcome = run_fetch(
        &account,
        &decoded.folder.clone(),
        (decoded.held, decoded.view, decoded.uidvalidity),
        decoded.uid.get(),
        AccountOperation::OpenRawRfc822,
        RAW_FETCH_BUDGET,
        UidPersistence::Session,
        RawReadMode::Chunked { range: RAW_CHUNK },
        tx,
    )
    .await?;
    match outcome {
        RawFetchOutcome::Delivered => Ok(()),
        RawFetchOutcome::NotSticky => Err(BlobError::Imap(crate::Error::Provider(
            crate::error::ProviderFailure::Protocol(
                "raw read unexpectedly refused session-local UIDs".into(),
            ),
        ))),
        // The server completed the FETCH without answering for the UID: the
        // message was expunged after the caller learned its id. Completing
        // the stream with zero batches presented that as an empty message.
        RawFetchOutcome::Absent => Err(BlobError::Account(raw_message_not_found(&decoded.id))),
        // A handle of another view is as stale as one of another
        // UIDVALIDITY: the folder refreshes and the message is no longer
        // available under this id.
        RawFetchOutcome::GenerationChanged { .. } | RawFetchOutcome::ViewChanged => Err(
            BlobError::Account(super::error::raw_uidvalidity_changed(&decoded.folder)),
        ),
    }
}

/// What a completed raw read established about the requested message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RawFetchOutcome {
    /// The server answered for the UID with its whole body, which was
    /// forwarded (possibly zero octets).
    Delivered,
    /// The FETCH completed OK and no response named the UID.
    Absent,
    /// The selected folder's UIDVALIDITY is not the one the id was minted
    /// under; nothing was fetched.
    GenerationChanged { observed: crate::types::UidValidity },
    /// The id was minted in another message view than the account's, or in
    /// the unknown view of a historical spelling (`envelope::WireView`); it
    /// is refused before any selection, so there is no observed UIDVALIDITY.
    ViewChanged,
    /// The folder is `UIDNOTSTICKY` and the caller asked for that to be
    /// refused before the generation is judged; nothing was fetched.
    NotSticky,
}

/// How an ordinary UIDNOTSTICKY selection is reported. Both refuse it, since
/// the id was minted by an earlier selection (`admits_earlier_handle`):
/// polling asks for the dedicated `NotSticky` outcome before the generation is
/// judged, while a raw account read reports it as the stale generation it is.
/// A retained selection redeeming its own id is neither: it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(super) enum UidPersistence {
    Session,
    Sticky,
}

fn missing_body(uid: u32) -> crate::Error {
    crate::Error::Provider(crate::error::ProviderFailure::Protocol(format!(
        "FETCH answered for UID {uid} without its whole BODY[] section"
    )))
}

/// Shared selection / UIDVALIDITY recheck / streaming-FETCH core for the
/// raw-message reads (`open_raw_rfc822` and the polling surface's
/// `fetch_raw`). `op` tags the errors so the caller's operation is
/// preserved, and `budget` is the client-side ceiling on the octets one read
/// may stream before `crate::error::ResultLimit::Fetch`.
///
/// The outcome is judged over the whole command, not per response: a server
/// may answer the UID in several FETCH responses (an unsolicited FLAGS update
/// beside the body), and responses for other UIDs are ignored. The whole
/// body (`BODY[]`, no origin) is forwarded once; a repeat with identical
/// octets is tolerated, a conflicting repeat or a NIL body is a protocol
/// violation, and a UID answered without any body is too.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_fetch(
    account: &ImapAccount,
    folder: &crate::types::MailboxName,
    epoch: (
        Option<super::envelope::HeldGeneration>,
        Option<super::envelope::WireView>,
        crate::types::UidValidity,
    ),
    uid: u32,
    op: AccountOperation,
    budget: usize,
    persistence: UidPersistence,
    mode: RawReadMode,
    tx: &tokio::sync::mpsc::Sender<SyncEvent<Bytes>>,
) -> Result<RawFetchOutcome, BlobError> {
    let (handle_held, handle_view, uidvalidity) = epoch;
    // A wire handle of another view names a UID of a message set this
    // account's sessions may not see; no selection could admit it.
    if handle_held.is_none() && handle_view != Some(account.wire_view()) {
        return Ok(RawFetchOutcome::ViewChanged);
    }
    let epoch = (handle_held, uidvalidity);
    let walk = account.begin_walk(folder);
    let result = run_fetch_walk(
        account,
        &walk,
        epoch,
        uid,
        op,
        budget,
        (persistence, mode),
        tx,
    )
    .await;
    result.map_err(|error| match error {
        BlobError::Imap(error)
            if walk.owner().is_some()
                && super::error::permission_denied(
                    &error,
                    &super::error::ImapErrorContext::operation(op),
                ) =>
        {
            BlobError::Account(walk.error(
                error,
                super::error::ImapErrorContext::operation(op).with_folder_scope(folder),
            ))
        }
        other => other,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_fetch_walk(
    account: &ImapAccount,
    walk: &super::FolderWalk,
    (handle_held, expected_uidvalidity): (
        Option<super::envelope::HeldGeneration>,
        crate::types::UidValidity,
    ),
    uid: u32,
    op: AccountOperation,
    budget: usize,
    (persistence, mode): (UidPersistence, RawReadMode),
    tx: &tokio::sync::mpsc::Sender<SyncEvent<Bytes>>,
) -> Result<RawFetchOutcome, BlobError> {
    let folder = &walk.name;
    if account.shutdown.is_cancelled() {
        return Err(BlobError::Account(AccountError::account_closed(
            op,
            Protocol::Imap,
        )));
    }
    let shared_owner = walk.owner();
    let (conn, selected, held, mut previous_bytes_in) = match account
        .checkout_walk(walk, super::Intent::Redeem(handle_held))
        .await?
    {
        super::WalkCheckout::Held {
            conn,
            selected,
            generation,
        } => {
            let before = conn.connection().bytes_in();
            (conn, selected, Some(generation), before)
        }
        super::WalkCheckout::Selected { conn, selected } => {
            let before = conn.connection().bytes_in();
            (conn, selected, None, before)
        }
        super::WalkCheckout::Plain(mut conn) => {
            let before = conn.connection().bytes_in();
            match account
                .select_walk(&mut conn, walk, super::SelectPurpose::Read)
                .await
            {
                Ok(selected) => (conn, selected, None, before),
                // A permission denial on a shared folder quarantines just that
                // scope (`ScopeRevoked`) instead of escalating to account-level
                // terminal; a personal folder, or any non-permission failure,
                // flows through the normal mapping.
                Err(err) if shared_owner.is_some() => {
                    return Err(BlobError::Account(super::error::shared_folder_error(
                        err,
                        folder,
                        shared_owner.as_ref(),
                        super::error::ImapErrorContext::operation(op).with_folder_scope(folder),
                    )));
                }
                Err(err) => return Err(err.into()),
            }
        }
    };
    // A ref minted by a retained selection that has since expired is a
    // changed generation, not an unsupported folder: the caller learns its
    // ref is stale, as for any other renumbering.
    if held.is_none()
        && handle_held.is_none()
        && persistence == UidPersistence::Sticky
        && selected.mailbox.uid_not_sticky
    {
        return Ok(RawFetchOutcome::NotSticky);
    }
    let uidvalidity = super::selected_uidvalidity(&selected.mailbox)?;
    // The view was checked before the checkout (`run_fetch`); the handle is
    // judged in the account's own view here.
    let view = account.wire_view();
    if !super::admits_epoch(
        held,
        view,
        &selected.mailbox,
        uidvalidity,
        handle_held,
        handle_held.is_none().then_some(view),
        expected_uidvalidity,
    ) {
        return Ok(RawFetchOutcome::GenerationChanged {
            observed: uidvalidity,
        });
    }
    // Build the operand from the same source the batch lanes use. This lane
    // streams bytes and has no per-id outcome to report an exclusion in, so
    // a UID the operand cannot carry is refused: sending nothing and
    // completing the stream normally would present "no such body" as a
    // successful empty read of a message the server was never asked about.
    let operand = super::targets::UidOperand::build([uid]);
    let Some(uid_set) = operand.uid_set() else {
        return Err(BlobError::Account(
            super::error::excluded_from_operand_error(op, folder),
        ));
    };
    let mut read = CommandRead {
        connection: conn.connection(),
        uid_set: uid_set.as_sequence_set(),
        uid,
        budget,
        timeout: account.command_timeout(),
        previous_bytes_in: &mut previous_bytes_in,
        tx,
        walk,
        op,
        observer: account.observer(folder, conn.connection()),
    };
    match mode {
        RawReadMode::Whole => read.whole().await,
        RawReadMode::Chunked { range } => read.chunked(range.max(1)).await,
    }
}

/// How a raw read asks for the body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(super) enum RawReadMode {
    /// One `BODY.PEEK[]` command; the whole body is one batch. For callers
    /// that assemble the message anyway (the poller's `fetch_raw`).
    Whole,
    /// Consecutive `BODY.PEEK[]<offset.range>` commands, each range
    /// published as its own batch (`open_raw_rfc822`, with `RAW_CHUNK`).
    Chunked { range: usize },
}

/// Octets one ranged raw-read command asks for.
///
/// The IMAP reader frames and parses a whole response before delivering it,
/// so a single `BODY.PEEK[]` holds the entire message before the first byte
/// reaches the consumer. Asking for the body in ranges instead bounds what a
/// compliant server can make the reader buffer to one range, and lets a user
/// opening a large message see bytes after the first range rather than after
/// the last. Each range costs one round trip, which is the trade against a
/// larger range. RFC 3501 / RFC 9051 Section 6.4.5 partial fetch is base
/// protocol, so no capability gates it.
pub(super) const RAW_CHUNK: usize = 4 * 1024 * 1024;

/// One raw read's fixed inputs across its commands.
struct CommandRead<'a> {
    connection: &'a crate::ImapConnection,
    uid_set: &'a crate::types::SequenceSet,
    uid: u32,
    budget: usize,
    timeout: std::time::Duration,
    previous_bytes_in: &'a mut u64,
    tx: &'a tokio::sync::mpsc::Sender<SyncEvent<Bytes>>,
    walk: &'a super::FolderWalk,
    op: AccountOperation,
    /// The walk selected `walk.name` on `connection`, so a row naming
    /// another UID is that folder's out-of-operand evidence.
    observer: super::wakes::Observer<'a>,
}

/// What one FETCH command said about the requested UID's `BODY[]` section.
struct CommandBody {
    /// A response named the UID.
    matched: bool,
    /// The first body value for the UID, with the origin it was labelled with.
    body: Option<(Option<u64>, Bytes)>,
    /// Body octets the command delivered in total, repeats and other UIDs
    /// included: what it spent of the read's wire allowance.
    spent: usize,
    /// A response carried no UID, so it could have been this UID's answer
    /// with the mandatory UID left out.
    unattributed: bool,
}

impl CommandRead<'_> {
    /// The outcome of a command no response matched. Absent only when every
    /// response was attributable; beside a UID-less row a membership probe
    /// decides, and a live message there is a missing field, not gone.
    async fn unmatched(&self, observed: &CommandBody) -> Result<RawFetchOutcome, BlobError> {
        if !observed.unattributed {
            return Ok(RawFetchOutcome::Absent);
        }
        // A failed probe is classified against the folder, not the message:
        // under message scope a refusal such as `NO [NONEXISTENT]` would
        // read as the message gone, which the probe never established. The
        // walk's mapping keeps a shared folder's denial a revoked scope.
        let present = super::get::still_present(self.connection, &[self.uid], self.timeout)
            .await
            .map_err(|err| {
                BlobError::Account(
                    self.walk.error(
                        err,
                        super::error::ImapErrorContext::operation(self.op)
                            .with_folder_scope(&self.walk.name),
                    ),
                )
            })?;
        if present.contains(&self.uid) {
            Err(BlobError::Imap(super::get::unattributed_answer(self.uid)))
        } else {
            Ok(RawFetchOutcome::Absent)
        }
    }

    fn protocol(message: String) -> BlobError {
        BlobError::Imap(crate::Error::Provider(
            crate::error::ProviderFailure::Protocol(message),
        ))
    }

    fn over_budget(&self, estimated: usize, seq: u32) -> BlobError {
        BlobError::Imap(crate::Error::ResultLimit(
            crate::error::ResultLimit::Fetch {
                estimated,
                limit: self.budget,
                seq: crate::types::Seq::new(seq),
                uid: crate::types::Uid::new(self.uid),
            },
        ))
    }

    /// Publish one body value as its own batch through a slot reserved
    /// before its command was issued.
    fn publish(
        &mut self,
        permit: &mut Option<tokio::sync::mpsc::Permit<'_, SyncEvent<Bytes>>>,
        data: Bytes,
    ) {
        let permit = permit
            .take()
            .expect("one body value is published per command");
        permit.send(batch(
            vec![data],
            PageBoundary::Page,
            None::<Checkpoint>,
            super::measured_bytes_in(self.connection, self.previous_bytes_in),
        ));
    }

    /// The whole body in one command.
    async fn whole(&mut self) -> Result<RawFetchOutcome, BlobError> {
        let attr = FetchAttr::BodySection {
            peek: true,
            section: None,
            partial: None,
        };
        let tx = self.tx;
        let mut permit = Some(tx.reserve().await.map_err(|_| BlobError::ChannelDropped)?);
        let budget = self.budget;
        let observed = self
            .command(attr, budget, |read, seq, origin, data| {
                if origin.is_some() {
                    return Err(Self::protocol(format!(
                        "FETCH answered an unranged read of UID {} with an origin",
                        read.uid
                    )));
                }
                if data.len() > budget {
                    return Err(read.over_budget(data.len(), seq));
                }
                read.publish(&mut permit, data.clone());
                Ok(())
            })
            .await?;
        self.settle_whole(observed).await
    }

    async fn settle_whole(&self, observed: CommandBody) -> Result<RawFetchOutcome, BlobError> {
        match observed {
            CommandBody { matched: false, .. } => self.unmatched(&observed).await,
            CommandBody { body: Some(_), .. } => Ok(RawFetchOutcome::Delivered),
            CommandBody { body: None, .. } => Err(BlobError::Imap(missing_body(self.uid))),
        }
    }

    /// The body in consecutive ranges.
    ///
    /// A range is published as soon as its response is validated; the tagged
    /// completion is what advances the offset, and only a tagged OK on a
    /// short range ends the read with `Delivered`. A later failure still
    /// terminates the stream, so a published prefix never reads as a whole
    /// message. A UID that stops answering after a prefix is `Absent`, which
    /// the caller reports as the message having disappeared.
    async fn chunked(&mut self, range: usize) -> Result<RawFetchOutcome, BlobError> {
        let mut offset: u64 = 0;
        let mut accepted: usize = 0;
        // Body octets the read may still be sent across all its commands:
        // the budget is a ceiling on wire cost, not only on accepted octets,
        // so a peer repeating every range cannot double what one read costs.
        let mut wire_left: usize = self.budget;
        loop {
            let first = offset == 0;
            let remaining = self.budget - accepted;
            // At the ceiling, a one-octet probe tells an exact-size message
            // (empty answer) from one past the budget (one octet), without
            // reserving another range of framing allowance.
            let probe = remaining == 0;
            let count = if probe { 1 } else { remaining.min(range) };
            // The first command may meet a server that ignores the range
            // and answers the whole body, so it keeps the read's whole
            // allowance: against a hostile peer that is today's single-
            // literal bound. Later commands are bounded by their range plus
            // one identical repeat, and by what the read has left: a range
            // that no longer fits because earlier commands wasted octets is
            // the budget being crossed.
            let allowance = if first {
                self.budget.max(count)
            } else if probe {
                count
            } else {
                count.saturating_mul(2).min(wire_left)
            };
            // Reserve the output slot before issuing the command: a slow
            // consumer then delays the next request, not the drain of an
            // in-flight one under its command timeout.
            let tx = self.tx;
            let mut permit = Some(tx.reserve().await.map_err(|_| BlobError::ChannelDropped)?);
            let attr = FetchAttr::BodySection {
                peek: true,
                section: None,
                partial: Some((offset, count as u64)),
            };
            let observed = self
                .command(attr, allowance, |read, seq, origin, data| match origin {
                    // RFC 9051 Section 7.5.2 labels a ranged answer with
                    // its origin. A server that ignored the range on the
                    // first command answered the whole body; anything
                    // longer than the range cannot be a slice of it and is
                    // published as the message.
                    None if first && data.len() > count => {
                        if data.len() > read.budget {
                            return Err(read.over_budget(data.len(), seq));
                        }
                        read.publish(&mut permit, data.clone());
                        Ok(())
                    }
                    // A short originless answer is a complete small message
                    // or a prefix the server cut without saying so. It is
                    // held, never published, and settled below.
                    None if first => Ok(()),
                    None => Err(Self::protocol(format!(
                        "FETCH answered a ranged read of UID {} without its origin",
                        read.uid
                    ))),
                    Some(origin) if origin != offset => Err(Self::protocol(format!(
                        "FETCH answered UID {} at origin {origin}, requested {offset}",
                        read.uid
                    ))),
                    Some(_) if data.len() > count => Err(Self::protocol(format!(
                        "FETCH answered UID {} with {} octets for a range of {count}",
                        read.uid,
                        data.len()
                    ))),
                    Some(_) if probe => {
                        if data.is_empty() {
                            Ok(())
                        } else {
                            Err(read.over_budget(read.budget.saturating_add(data.len()), seq))
                        }
                    }
                    Some(_) => {
                        // An empty range past the first is the end of the
                        // body, not a batch. An empty first range is an
                        // empty message, which is delivered as one empty
                        // batch.
                        if first || !data.is_empty() {
                            read.publish(&mut permit, data.clone());
                        }
                        Ok(())
                    }
                })
                .await?;
            wire_left = wire_left.saturating_sub(observed.spent);
            let (origin, data) = match observed {
                CommandBody { matched: false, .. } => return self.unmatched(&observed).await,
                CommandBody { body: None, .. } => {
                    return Err(BlobError::Imap(missing_body(self.uid)));
                }
                CommandBody {
                    body: Some(body), ..
                } => body,
            };
            if origin.is_none() {
                if data.len() > count {
                    return Ok(RawFetchOutcome::Delivered);
                }
                // The held originless answer is dropped and the message
                // read whole, with nothing published yet: a silently
                // truncated download is worse than one buffered read.
                drop(permit);
                return self.whole().await;
            }
            if probe || data.len() < count {
                return Ok(RawFetchOutcome::Delivered);
            }
            accepted += data.len();
            offset += data.len() as u64;
        }
    }

    /// Issue one UID FETCH and read it through its tagged completion.
    ///
    /// `accept` sees the first `BODY[]` value for the UID; a repeat with the
    /// same origin and octets is dropped, and any other repeat is a protocol
    /// violation. A response for another UID is not read, only taken as
    /// evidence that wakes the folder. The command's tagged
    /// result is authoritative: the driver drops the streaming consumer
    /// before answering its oneshot, so the receiver closing says nothing
    /// about whether the FETCH succeeded. A local failure (limit crossed,
    /// rejected answer) still wins, since it describes this caller rather
    /// than the server.
    async fn command(
        &mut self,
        attr: FetchAttr,
        allowance: usize,
        mut accept: impl FnMut(&mut Self, u32, Option<u64>, &Bytes) -> Result<(), BlobError>,
    ) -> Result<CommandBody, BlobError> {
        let attrs = [attr];
        let connection = self.connection;
        let uid_set = self.uid_set;
        // Enforce the allowance while framing literal declarations, before
        // decoding allocates the body.
        let (mut rx, fetch_fut) = connection.uid_fetch_stream_budgeted(
            uid_set,
            &attrs,
            super::STREAM_CAPACITY,
            Some(allowance),
            self.timeout,
        )?;
        let requested_uid = self.uid;
        let observer = self.observer;
        // Each response is fully framed and parsed before it arrives here.
        // Dropping `rx` on the way out (every exit below) releases the
        // driver to read through the tagged completion instead of parking
        // on a permit that will never be taken.
        let drain = async {
            let mut observed = CommandBody {
                matched: false,
                body: None,
                spent: 0,
                unattributed: false,
            };
            let mut outcome: Result<(), BlobError> = Ok(());
            'responses: while let Some(item) = rx.recv().await {
                let fetch = match item {
                    Ok(fetch) => fetch,
                    Err(err) => {
                        outcome = Err(err.into());
                        break;
                    }
                };
                observed.spent = fetch
                    .body_sections
                    .iter()
                    .filter_map(|section| section.data.as_ref().map(Bytes::len))
                    .fold(observed.spent, usize::saturating_add);
                if fetch.uid != Some(requested_uid) {
                    // A UID-less row is ambiguous (it may be this UID's
                    // answer) and is never wake evidence; an explicit other
                    // UID is another client's change in this folder.
                    match fetch.uid {
                        None => observed.unattributed = true,
                        Some(_) => observer.row(&fetch),
                    }
                    continue;
                }
                observed.matched = true;
                let seq = fetch.seq;
                for section in fetch.body_sections {
                    if !section.section.is_empty() {
                        continue;
                    }
                    let Some(data) = section.data else {
                        outcome = Err(BlobError::Imap(missing_body(requested_uid)));
                        break 'responses;
                    };
                    if let Some((origin, first)) = &observed.body {
                        if *origin != section.origin || *first != data {
                            outcome = Err(Self::protocol(format!(
                                "FETCH answered UID {requested_uid} with two different bodies"
                            )));
                            break 'responses;
                        }
                        continue;
                    }
                    if let Err(err) = accept(self, seq, section.origin, &data) {
                        outcome = Err(err);
                        break 'responses;
                    }
                    observed.body = Some((section.origin, data));
                }
            }
            drop(rx);
            outcome.map(|()| observed)
        };
        let (fetch_result, drain_result) = tokio::join!(fetch_fut, drain);
        let observed = drain_result?;
        match fetch_result {
            Err(crate::Error::ResultLimit(crate::error::ResultLimit::FetchLiteral {
                estimated,
                limit,
            })) => {
                // The response was stopped at its literal marker, before
                // parsing could recover the server's sequence number or UID.
                // This lane requested exactly one UID, so retain that
                // identity while reporting the byte limit through the
                // established FetchLimit variant.
                return Err(BlobError::Imap(crate::Error::ResultLimit(
                    crate::error::ResultLimit::Fetch {
                        estimated,
                        limit,
                        seq: None,
                        uid: crate::types::Uid::new(requested_uid),
                    },
                )));
            }
            other => other?,
        }
        // Judged only after the tagged completion: bytes forwarded before a
        // failed command never make the read a success.
        Ok(observed)
    }
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use crate::account::test_support::scripted_account_parts;
    use crate::connection::test_support::{
        driver_pair, preauth_greeting, read_line, respond, tag_of,
    };

    /// Withhold the FETCH completion so a detached reader cannot finish by itself.
    #[tokio::test]
    async fn dropping_raw_stream_releases_account_during_fetch() {
        let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
        let account = ImapAccount::new(scripted_account_parts(conn, 1));
        let pool = std::sync::Arc::downgrade(&account.pool);
        let folder = crate::types::MailboxName::new("INBOX").unwrap();
        let stream = open_raw_rfc822(
            account,
            super::super::encode_object_id(
                &folder,
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(7).expect("valid protocol test value"),
            ),
        );
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Seen)\r\n* 1 EXISTS\r\n* 0 RECENT\r\n\
                 * OK [UIDVALIDITY 5] valid\r\n{} OK [READ-ONLY] selected\r\n",
                tag_of(&select),
            ),
        )
        .await;
        let fetch = read_line(&mut server).await;
        assert!(fetch.contains("UID FETCH"), "{fetch}");
        drop(stream);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while pool.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the stream must destroy its pending read task");
    }
}
