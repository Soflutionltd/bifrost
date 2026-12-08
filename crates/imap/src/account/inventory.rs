use bifrost_types::FlagSet;
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, AccountStream, ChangeCursor, Checkpoint,
    CursorEstablishment, CursorScope, DiagnosticText, Fingerprint, InventoryEntry, InventoryEvent,
    PageBoundary, RebaselineDomain, ServerVersion, SyncEvent, SyncStrategy, Warning, WarningKind,
};
use futures::StreamExt as _;

use crate::types::{FetchAttr, FetchResponse, MailboxName, UidSetExpr};

use super::envelope::encode_cursor_in;
use super::{
    BATCH_ITEMS, ImapAccount, ScopeHandler, UidSet, batch, folder_scope, membership_scope,
    route_scope, terminated_event,
};

pub(crate) fn establish_initial_cursor(
    account: ImapAccount,
    scope: CursorScope,
) -> AccountFuture<Result<CursorEstablishment, AccountError>> {
    Box::pin(async move {
        match route_scope(
            &account,
            &scope,
            bifrost_types::AccountOperation::EstablishCursor,
        )? {
            ScopeHandler::Folder(_) => Ok(CursorEstablishment::EstablishViaInventory),
            // A composed sub-account owns this typed scope: defer the
            // whole cursor-establishment decision to it.
            ScopeHandler::Delegate(sub) => sub.establish_initial_cursor(scope).await,
        }
    })
}

pub(crate) fn inventory_partitioning(
    account: &ImapAccount,
    scope: &CursorScope,
) -> bifrost_types::InventoryPartitioning {
    match route_scope(
        account,
        scope,
        bifrost_types::AccountOperation::SyncInventory,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => sub.inventory_partitioning(scope),
        Ok(ScopeHandler::Folder(folder)) => account
            .folders
            .get(&folder.into_mailbox())
            .map_or(bifrost_types::InventoryPartitioning::Full, |entry| {
                entry.inventory_partitioning(account.wire_view())
            }),
        Err(_) => bifrost_types::InventoryPartitioning::Full,
    }
}

pub(crate) fn inventory_partition_stream(
    account: ImapAccount,
    scope: CursorScope,
    partition: bifrost_types::InventoryPartition,
) -> AccountStream<bifrost_types::InventoryEvent> {
    inventory_walk(account, scope, partition)
}

pub(crate) fn inventory_stream(
    account: ImapAccount,
    scope: CursorScope,
) -> AccountStream<bifrost_types::InventoryEvent> {
    inventory_walk(account, scope, bifrost_types::InventoryPartition::Full)
}

pub(super) fn rebaseline_domain(
    account: &ImapAccount,
    cursor: &ChangeCursor,
) -> Result<RebaselineDomain, AccountError> {
    match route_scope(account, &cursor.scope, AccountOperation::SyncInventory)? {
        ScopeHandler::Delegate(sub) => sub.rebaseline_domain(cursor),
        ScopeHandler::Folder(folder) => {
            let uidvalidity = repair_epoch(account, cursor)?;
            Ok(RebaselineDomain::ImapFolder {
                folder: bifrost_types::FolderId(folder.account_id()),
                generation: super::envelope::selection_identity(
                    None,
                    Some(account.wire_view()),
                    uidvalidity,
                ),
            })
        }
    }
}

pub(super) fn rebaseline_stream(
    account: ImapAccount,
    cursor: &ChangeCursor,
) -> AccountStream<InventoryEvent> {
    let error = match route_scope(&account, &cursor.scope, AccountOperation::SyncInventory) {
        Ok(ScopeHandler::Delegate(sub)) => return sub.rebaseline_stream(cursor),
        Ok(ScopeHandler::Folder(_)) => match repair_epoch(&account, cursor) {
            Ok(uidvalidity) => {
                return inventory_walk_from(
                    account,
                    cursor.scope.clone(),
                    bifrost_types::InventoryPartition::Full,
                    None,
                    Some(uidvalidity),
                );
            }
            Err(error) => error,
        },
        Err(error) => error,
    };
    Box::pin(futures::stream::iter([InventoryEvent::Terminated(error)]))
}

/// The UIDVALIDITY a rebaseline repairs, in the account's own view. A cursor
/// of another view (or of the unknown view of one written before views were
/// recorded) is refused with the stale-generation restart: repairing it would
/// keep the other view's ids under a same-generation repair, where a fresh
/// walk announces the new view's generation and retires them
/// (`envelope::WireView`).
fn repair_epoch(
    account: &ImapAccount,
    change_cursor: &ChangeCursor,
) -> Result<crate::types::UidValidity, AccountError> {
    let (view, cursor) = super::envelope::decode_viewed_cursor(change_cursor)?;
    if cursor.held_generation().is_some() {
        return Err(super::error::unsupported(AccountOperation::SyncInventory));
    }
    if view != Some(account.wire_view()) {
        return Err(view_restart_error(&change_cursor.scope));
    }
    Ok(cursor.uidvalidity())
}

/// The scoped stale-generation failure (`CursorInvalid`, `RestartScope`) for
/// inventory state minted in another message view.
fn view_restart_error(scope: &CursorScope) -> AccountError {
    super::error::inventory_restart_error(
        AccountOperation::SyncInventory,
        scope,
        "an IMAP position of another message view; relist the folder",
    )
}

/// Resume a full inventory walk at its acknowledged band
/// (`envelope::InventoryProgress`). `None` when `cursor` holds no position
/// this account can resume; a delegated scope asks its sub-account.
///
/// Building the stream does no I/O and starts nothing: the engine builds one
/// only to classify a stored cursor and drops it unpolled, so the folder walk
/// and its task begin at the first poll.
pub(crate) fn resume_inventory_stream(
    account: ImapAccount,
    cursor: bifrost_types::ChangeCursor,
) -> Option<AccountStream<bifrost_types::InventoryEvent>> {
    match route_scope(
        &account,
        &cursor.scope,
        bifrost_types::AccountOperation::SyncInventory,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => sub.inventory_resume_stream(cursor),
        Ok(ScopeHandler::Folder(_)) => {
            let progress = super::envelope::decode_inventory_progress(&cursor)?;
            let scope = cursor.scope;
            // A position of another view stays recognised as a position (so
            // the engine keeps routing it as inventory), and its stream
            // restarts the folder before any page: resuming would certify a
            // prefix walked in a message set this session may not show.
            if progress.view != Some(account.wire_view()) {
                let error = view_restart_error(&scope);
                return Some(Box::pin(futures::stream::iter([
                    InventoryEvent::Terminated(error),
                ])));
            }
            Some(Box::pin(
                futures::stream::once(async move {
                    inventory_walk_from(
                        account,
                        scope,
                        bifrost_types::InventoryPartition::Full,
                        Some(progress),
                        None,
                    )
                })
                .flatten(),
            ))
        }
        Err(_) => None,
    }
}

fn inventory_walk(
    account: ImapAccount,
    scope: CursorScope,
    partition: bifrost_types::InventoryPartition,
) -> AccountStream<bifrost_types::InventoryEvent> {
    inventory_walk_from(account, scope, partition, None, None)
}

fn inventory_walk_from(
    account: ImapAccount,
    scope: CursorScope,
    partition: bifrost_types::InventoryPartition,
    resume: Option<super::envelope::InventoryProgress>,
    repair_epoch: Option<crate::types::UidValidity>,
) -> AccountStream<bifrost_types::InventoryEvent> {
    // Route first: a typed scope owned by a sub-account delegates the
    // whole inventory stream rather than checking out an IMAP folder.
    let folder = match route_scope(
        &account,
        &scope,
        bifrost_types::AccountOperation::SyncInventory,
    ) {
        // The sub-account already speaks the inventory envelope, so its stream
        // passes straight through. Converting here instead would relabel
        // whatever coverage the delegate reported as COMPLETE.
        Ok(ScopeHandler::Delegate(sub)) => {
            return match partition {
                bifrost_types::InventoryPartition::Full => sub.inventory_stream(scope),
                partition => sub.inventory_partition_stream(scope, partition),
            };
        }
        Ok(ScopeHandler::Folder(folder)) => folder,
        Err(error) => {
            return Box::pin(futures::stream::iter([
                bifrost_types::InventoryEvent::Terminated(error),
            ]));
        }
    };
    let window = match &partition {
        bifrost_types::InventoryPartition::Full => None,
        bifrost_types::InventoryPartition::Uid(window) => Some(*window),
        _ => {
            return bifrost_types::unsupported_inventory_stream(
                bifrost_types::AccountOperation::SyncInventory,
                bifrost_types::Protocol::Imap,
            );
        }
    };
    let domain = bifrost_types::CoverageDomain::for_partition(scope.clone(), &partition);
    let (tx, rx) = tokio::sync::mpsc::channel(super::STREAM_CAPACITY);
    let ticket = QresyncWarningTicket::new(account.clone(), tx.clone());
    let ledger = ObligationLedger::default();
    let task_ledger = ledger.clone();
    // The walk's one selection names the generation of everything it emits.
    // Set before the first event is sent, so the adapter below reads it for
    // every page and the completion (an empty walk included).
    let identity: std::sync::Arc<std::sync::OnceLock<bifrost_types::IdentityGeneration>> =
        std::sync::Arc::default();
    let task_identity = std::sync::Arc::clone(&identity);
    let folder = folder.into_mailbox();
    // Resolved once, before any command: the owner that classifies a
    // failure and the entry the walk's cache writes land on are the same
    // incarnation, whatever happens to the name meanwhile.
    let folder_walk = account.begin_walk(&folder);
    let owner = folder_walk.owner();
    let task = super::spawn_classed(async move {
        match run_inventory(
            account.clone(),
            scope.clone(),
            folder_walk,
            tx.clone(),
            &ticket,
            &task_ledger,
            &task_identity,
            window,
            resume,
            repair_epoch,
        )
        .await
        {
            Ok(()) | Err(InventoryError::ChannelDropped) => {}
            Err(InventoryError::Imap(err)) => {
                let error = super::error::folder_error(
                    err,
                    &folder,
                    owner.as_ref(),
                    super::error::ImapErrorContext::operation(
                        bifrost_types::AccountOperation::SyncInventory,
                    ),
                );
                let _ = tx.send(terminated_event(error)).await;
            }
            Err(InventoryError::Account(err)) => {
                let _ = tx
                    .send(super::terminated_event::<InventoryEntry, _>(err))
                    .await;
            }
        }
    });
    // The channel carries `SyncEvent<InventoryEntry>` internally; this walk
    // terminates wholesale on a wire failure, so coverage is COMPLETE except
    // for the per-object obligations `run_inventory` records in the ledger
    // (a FETCH response missing a data item the entry needs). A page carries
    // the obligations recorded since the previous page, and `Done` all of
    // them. The engine records a page's report as debt only, so a page need
    // name only its own debt (earlier debt rode earlier pages' claims, and
    // repeating it would grow every folded receipt quadratically), while
    // `Done` is the walk's proof and must be cumulative.
    // Abort-on-drop for the same reason as `changes_stream`: a dropped
    // stream must stop the work and release the pooled connection rather
    // than leave a second driver running against the same account.
    let mut lift = bifrost_types::lift_complete_walk(domain.clone());
    let mut walk: Vec<bifrost_types::InventoryObligation> = Vec::new();
    Box::pin(super::guarded_receiver_stream(rx, task).map(move |event| {
        let mut lifted = lift(event);
        // Object obligations are never barriers, so replacing the
        // coverage leaves the derived `PageCheckpoint` variant valid.
        match &mut lifted {
            bifrost_types::InventoryEvent::Batch(page) => {
                let fresh = ledger.for_page(matches!(
                    page.checkpoint,
                    bifrost_types::PageCheckpoint::Advance(_)
                ));
                walk.extend(fresh.iter().cloned());
                page.coverage = bifrost_types::InventoryCoverageReport::from_obligations(
                    domain.clone(),
                    &fresh,
                );
                page.identity = identity.get().cloned();
            }
            bifrost_types::InventoryEvent::Done(completion) => {
                walk.extend(ledger.drain());
                completion.coverage =
                    bifrost_types::InventoryCoverageReport::from_obligations(domain.clone(), &walk);
                if repair_epoch.is_some() && !completion.coverage.is_complete() {
                    completion.checkpoint =
                        bifrost_types::PageCheckpoint::new(None, &completion.coverage);
                }
                completion.identity = identity.get().cloned();
            }
            _ => {}
        }
        lifted
    }))
}

/// Per-object obligations a walk recorded, handed from the FETCH task to the
/// stream adapter that stamps page coverage.
///
/// A resumable walk (`InventoryProgress`) HOLDS its debt instead: a page
/// without a checkpoint carries none, and the walk CUTS the ledger right
/// before it sends a checkpointed page, so that page carries exactly the debt
/// of the prefix its position certifies. The engine records a durable debt
/// claim only for a checkpointed page; debt riding a checkpoint-free page
/// would be lost by a resume that skips the prefix holding it.
#[derive(Clone, Default)]
struct ObligationLedger(std::sync::Arc<std::sync::Mutex<LedgerState>>);

#[derive(Default)]
struct LedgerState {
    pending: Vec<bifrost_types::InventoryObligation>,
    /// Debt cut for checkpointed pages already sent, oldest first.
    cuts: std::collections::VecDeque<Vec<bifrost_types::InventoryObligation>>,
    held: bool,
}

impl ObligationLedger {
    fn state(&self) -> std::sync::MutexGuard<'_, LedgerState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record(&self, obligation: bifrost_types::InventoryObligation) {
        self.state().pending.push(obligation);
    }

    /// Hold debt for checkpointed pages from now on.
    fn hold(&self) {
        self.state().held = true;
    }

    /// Close the debt of the checkpointed page about to be sent.
    fn cut(&self) {
        let mut state = self.state();
        let cut = std::mem::take(&mut state.pending);
        state.cuts.push_back(cut);
    }

    /// The debt one page carries.
    fn for_page(&self, checkpointed: bool) -> Vec<bifrost_types::InventoryObligation> {
        let mut state = self.state();
        if checkpointed && let Some(cut) = state.cuts.pop_front() {
            return cut;
        }
        if state.held && !checkpointed {
            return Vec::new();
        }
        std::mem::take(&mut state.pending)
    }

    fn drain(&self) -> Vec<bifrost_types::InventoryObligation> {
        let mut state = self.state();
        let mut all: Vec<_> = state.cuts.drain(..).flatten().collect();
        all.append(&mut state.pending);
        all
    }
}

/// A FETCH response for a known UID that lacked a data item the entry needs
/// (FLAGS). The message exists, so it is neither emitted with invented state
/// nor silently dropped: an Object obligation tells the engine the walk did
/// not represent it, so its prior state is kept and repaired by id later.
fn unrepresented_object(
    folder: &MailboxName,
    held: Option<super::envelope::HeldGeneration>,
    view: super::envelope::WireView,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
    error: crate::Error,
) -> bifrost_types::InventoryObligation {
    let id = super::envelope::mint_object_id(
        folder,
        held,
        view,
        uidvalidity,
        crate::types::Uid::new(uid).expect("wire UID is nonzero"),
    );
    bifrost_types::InventoryObligation::Object {
        key: bifrost_types::ObligationKey(id.0.as_bytes().to_vec()),
        id,
        error: super::account_error_with(
            error,
            super::error::ImapErrorContext::operation(
                bifrost_types::AccountOperation::SyncInventory,
            )
            .with_folder_scope(folder),
        ),
        repair: Vec::new(),
    }
}

/// Ownership ticket for the account-level QRESYNC negotiation one-shot.
///
/// `run_inventory` is the only place that spends that one-shot for real,
/// and it does so inside a spawned task whose receiver the engine may drop
/// at any time. Taking it and then losing the stream would burn the
/// warning with nobody informed, and there is no second chance: the flag
/// is one-way. The ticket therefore un-spends the one-shot when the task
/// ends with its output channel already closed - the only case in which
/// the warning provably reached no one. If the receiver is still alive the
/// warning is either delivered or sitting buffered in the channel, where
/// it survives the sender being dropped, so nothing is restored and the
/// no-per-folder-spam property of the one-shot is preserved.
struct QresyncWarningTicket {
    account: ImapAccount,
    tx: tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    taken: std::sync::atomic::AtomicBool,
}

impl QresyncWarningTicket {
    fn new(account: ImapAccount, tx: tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>) -> Self {
        Self {
            account,
            tx,
            taken: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn take(&self) -> Option<String> {
        let reason = self.account.take_qresync_negotiation_warning()?;
        self.taken.store(true, std::sync::atomic::Ordering::Release);
        Some(reason)
    }
}

impl Drop for QresyncWarningTicket {
    fn drop(&mut self) {
        if self.taken.load(std::sync::atomic::Ordering::Acquire) && self.tx.is_closed() {
            self.account.restore_qresync_negotiation_warning();
        }
    }
}

/// Marker for an output-channel-dropped send failure. Per the IMAP plan,
/// a dropped consumer is not an error to escalate: the streaming task
/// just returns. We model it as a separate variant so the spawn handler
/// can distinguish "consumer left" (silent return) from "wire failed"
/// (`terminated_event`).
struct ChannelDropped;

enum InventoryError {
    Imap(crate::Error),
    /// A pre-classified `AccountError` (the shared-folder revocation path
    /// builds `ScopeRevoked` rather than letting the raw permission denial
    /// derive terminal `NoPermission`).
    Account(bifrost_types::AccountError),
    ChannelDropped,
}

fn unproven_repair(detail: &'static str) -> InventoryError {
    crate::Error::Provider(crate::error::ProviderFailure::Missing(detail.into())).into()
}

impl From<crate::Error> for InventoryError {
    fn from(value: crate::Error) -> Self {
        Self::Imap(value)
    }
}

impl From<ChannelDropped> for InventoryError {
    fn from(_: ChannelDropped) -> Self {
        Self::ChannelDropped
    }
}

/// Preserve SEARCH membership (used to distinguish missing FETCH rows from
/// expunges), while keeping each numeric ESEARCH expansion bounded. Outlook
/// users expect a large, sparse folder to remain walkable and pollable.
pub(super) async fn search_inventory_uids(
    conn: &crate::ImapConnection,
    timeout: std::time::Duration,
) -> Result<Vec<u32>, crate::Error> {
    use crate::error::ResultLimit::SearchTruncated;

    let mut bands = vec![(1, u32::MAX)];
    let mut uids = Vec::new();
    while let Some((lo, hi)) = bands.pop() {
        let criteria = if lo == 1 && hi == u32::MAX {
            "ALL".to_owned()
        } else {
            format!("UID {lo}:{hi}")
        };
        match conn.uid_search(criteria, timeout).await {
            Ok(result) => {
                let result = result.into_membership()?;
                if result.iter().any(|uid| !(lo..=hi).contains(uid)) {
                    return Err(crate::Error::Provider(
                        crate::error::ProviderFailure::Protocol(
                            "UID SEARCH returned a UID outside its requested inventory band".into(),
                        ),
                    ));
                }
                uids.extend(result);
            }
            Err(crate::Error::ResultLimit(SearchTruncated {
                returned: cap,
                omitted: Some(_),
            })) if u64::from(hi) - u64::from(lo) + 1 > cap as u64 => {
                let mid = lo.midpoint(hi);
                bands.push((mid + 1, hi));
                bands.push((lo, mid));
            }
            Err(error) => return Err(error),
        }
    }
    Ok(uids)
}

const INVENTORY_UID_BAND: u32 = 65_536;
/// How many UIDs of a band one FETCH asks for. A walk that yields its
/// session to a user's open does so between these commands, so this bounds
/// how much wire work an open can wait behind.
const INVENTORY_UIDS_PER_FETCH: u32 = 8_192;

/// The ordinary session an inventory walk runs on, which it hands over to a
/// user's open at a safe point and takes back for its next command.
///
/// An enterprise Outlook user who clicks a message during initial sync
/// expects it to open now, not after the folder's walk. The pool ranks a
/// returned session to a queued Interactive checkout (`pool.rs`
/// `acquire_member`), so releasing is enough to hand it over; the walk's own
/// re-checkout runs under the walk's class and queues behind the open.
///
/// Safe points: before each FETCH command (when an Interactive open is
/// queued), and whenever a page meets a full channel, for any reason (the
/// rows are in memory; a stalled consumer must not hold the session, see
/// `send`). The session is also dropped before terminal output. A walk
/// with no MODSEQ (Basic) yields only between bands: within a band the
/// fold merges unsolicited FLAGS updates for rows not yet emitted, which a
/// selection gap would lose with no MODSEQ to recover them.
///
/// Continuation: the walk keeps its original cursor, ceiling, known set and
/// obligations; a new selection only has to show the walk may go on: the
/// same UIDVALIDITY, still sticky and not retained, and, when the walk
/// started with a MODSEQ, a MODSEQ no lower than any selection this walk
/// saw. Otherwise a full walk ends asking for a relist and a window walk
/// fails before certifying.
struct WalkSession {
    conn: Option<super::PooledConn>,
    previous_bytes_in: u64,
    /// Bytes read by released sessions, not yet on a page.
    carried_bytes_in: u64,
    modseq_floor: Option<u64>,
    uidvalidity: crate::types::UidValidity,
    attrs: Vec<FetchAttr>,
    include_modseq: bool,
    repairing: bool,
}

impl WalkSession {
    /// The inbound bytes since the last page.
    fn bytes_in(&mut self) -> u64 {
        let measured = self.conn.as_ref().map_or(0, |conn| {
            super::measured_bytes_in(conn.connection(), &mut self.previous_bytes_in)
        });
        measured + std::mem::take(&mut self.carried_bytes_in)
    }

    fn release(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.carried_bytes_in +=
                super::measured_bytes_in(conn.connection(), &mut self.previous_bytes_in);
        }
    }

    /// Release the session if an open is queued for one.
    fn yield_if_demanded(&mut self, account: &ImapAccount) {
        if self.conn.is_some() && account.pool.interactive_waiting() {
            self.release();
        }
    }

    /// Hold a session again, reselecting, if it was released.
    async fn ensure(
        &mut self,
        account: &ImapAccount,
        walk: &super::FolderWalk,
        scope: &CursorScope,
        window: bool,
    ) -> Result<(), InventoryError> {
        if self.conn.is_none() {
            if self.repairing {
                return Err(unproven_repair(
                    "IMAP repair released its selection before enumeration finished",
                ));
            }
            let opened = account
                .open_walk(
                    walk,
                    super::SelectPurpose::Read,
                    super::Intent::Redeem(None),
                )
                .await
                .map_err(InventoryError::Imap)?;
            let mailbox = &opened.selected.mailbox;
            let modseq = mailbox.modseq().map(crate::types::ModSeq::get);
            let continues = opened.held.is_none()
                && !mailbox.uid_not_sticky
                && super::selected_uidvalidity(mailbox)? == self.uidvalidity
                && match (self.modseq_floor, modseq) {
                    (Some(floor), Some(current)) => current >= floor,
                    (Some(_), None) => false,
                    (None, _) => true,
                };
            if !continues {
                return Err(InventoryError::Account(if window {
                    super::error::uidvalidity_changed_error(
                        bifrost_types::AccountOperation::SyncInventory,
                        &walk.name,
                    )
                } else {
                    super::error::inventory_restart_error(
                        bifrost_types::AccountOperation::SyncInventory,
                        scope,
                        "the folder changed while its inventory gave way to an open; relist it",
                    )
                }));
            }
            if self.modseq_floor.is_some() {
                self.modseq_floor = modseq;
            }
            let mut attrs = inventory_attrs(self.include_modseq);
            super::hydration::push_native_thread_attrs(
                &mut attrs,
                &opened.conn.connection().server_profile(),
            );
            self.attrs = attrs;
            self.previous_bytes_in = opened.bytes_before;
            self.conn = Some(opened.conn);
        }
        Ok(())
    }

    /// The highest UID of a selection that reported no UIDNEXT (which RFC
    /// 3501 and 9051 require; only an old or broken server omits it). It
    /// bounds enumeration only: the cursor keeps the original selection's
    /// baseline, so a message appended after this answer is still the next
    /// changes pass's arrival.
    ///
    /// One `UID SEARCH RETURN (MAX) ALL` where ESEARCH is available, its
    /// answer accepted only when it is UID-addressed, carries no data that
    /// contradicts it, and skipped no result option (a MAX-less answer is
    /// then the empty folder RFC 4731 section 3.1 describes). Otherwise the
    /// band-splitting `UID SEARCH` series, each command preceded by the
    /// walk's safe point, so a queued open waits behind at most the one
    /// SEARCH already on the wire.
    async fn search_ceiling(
        &mut self,
        account: &ImapAccount,
        walk: &super::FolderWalk,
        scope: &CursorScope,
        window: bool,
    ) -> Result<u32, InventoryError> {
        use crate::error::ResultLimit::SearchTruncated;

        self.yield_if_demanded(account);
        self.ensure(account, walk, scope, window).await?;
        let conn = self.conn.as_ref().expect("session held").connection();
        if conn
            .server_profile()
            .supports(crate::types::Capability::Esearch)
        {
            match conn
                .uid_search_esearch("ALL", &["MAX"], account.command_timeout())
                .await
            {
                Ok(answer) => {
                    if let crate::types::response::EsearchNumbers::Uids(data) = &answer.numbers
                        && !answer.skipped_options
                        && data.min.is_none()
                        && data.all.is_empty()
                        && !matches!(
                            (data.max, answer.count),
                            (Some(_), Some(0)) | (None, Some(1..))
                        )
                    {
                        return Ok(data.max.map_or(0, crate::types::Uid::get));
                    }
                }
                Err(error) if !conn.is_reusable() => return Err(error.into()),
                Err(_) => {}
            }
        }
        let mut bands = vec![(1, u32::MAX)];
        let mut ceiling = 0;
        while let Some((lo, hi)) = bands.pop() {
            self.yield_if_demanded(account);
            self.ensure(account, walk, scope, window).await?;
            let conn = self.conn.as_ref().expect("session held").connection();
            let criteria = if lo == 1 && hi == u32::MAX {
                "ALL".to_owned()
            } else {
                format!("UID {lo}:{hi}")
            };
            match conn.uid_search(criteria, account.command_timeout()).await {
                Ok(result) => {
                    let result = result.into_membership()?;
                    if result.iter().any(|uid| !(lo..=hi).contains(uid)) {
                        return Err(InventoryError::Imap(crate::Error::Provider(
                            crate::error::ProviderFailure::Protocol(
                                "UID SEARCH returned a UID outside its requested inventory band"
                                    .into(),
                            ),
                        )));
                    }
                    ceiling = result.into_iter().fold(ceiling, u32::max);
                }
                Err(crate::Error::ResultLimit(SearchTruncated {
                    returned: cap,
                    omitted: Some(_),
                })) if u64::from(hi) - u64::from(lo) + 1 > cap as u64 => {
                    let mid = lo.midpoint(hi);
                    bands.push((lo, mid));
                    bands.push((mid + 1, hi));
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(ceiling)
    }

    /// Send `event`, giving the session back first whenever the channel is
    /// full: a walk never holds a session while it waits on its consumer.
    ///
    /// Releasing only for a queued Interactive open was not enough. A
    /// consumer may read a page and then await a hydration (a Backfill or
    /// Live checkout) before it polls the walk again; on a one-session
    /// account that checkout waits for the walk's session while the walk
    /// waits for the consumer. Releasing on any full channel also serves
    /// reclaimers that only take parked members (push, an overlapping
    /// account instance). It costs at most one reselection per band: every
    /// page is sent after the band's FETCH commands finished, and the
    /// session is taken back only before the next one.
    async fn send(
        &mut self,
        tx: &tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
        event: SyncEvent<InventoryEntry>,
    ) -> Result<(), InventoryError> {
        let permit = match tx.try_reserve() {
            Ok(permit) => permit,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(())) => {
                return Err(ChannelDropped.into());
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {
                self.release();
                tx.reserve().await.map_err(|_| ChannelDropped)?
            }
        };
        permit.send(event);
        Ok(())
    }
}
/// How many of a retained selection's UIDs one FETCH asks for. Each FETCH
/// completes before its pages are sent, so this bounds what is buffered.
pub(super) const HELD_UIDS_PER_FETCH: usize = 1_024;

#[allow(clippy::too_many_arguments)]
async fn run_inventory(
    account: ImapAccount,
    scope: CursorScope,
    walk: super::FolderWalk,
    tx: tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    qresync_warning: &QresyncWarningTicket,
    obligations: &ObligationLedger,
    identity: &std::sync::OnceLock<bifrost_types::IdentityGeneration>,
    window: Option<bifrost_types::UidWindow>,
    resume: Option<super::envelope::InventoryProgress>,
    repair_epoch: Option<crate::types::UidValidity>,
) -> Result<(), InventoryError> {
    // A UID window names UIDs in the view it was planned in. RFC 6855
    // Section 7 lets another view hide messages under the same UIDVALIDITY,
    // so a window of another view could complete here while omitting mail the
    // planning view showed, and its coverage would claim the range anyway.
    // Refused before any wire work, as the folder-scoped restart a
    // UIDVALIDITY change gets: the user sees the folder relisted once.
    if let Some(window) = window
        && window.view() != account.wire_view()
    {
        return Err(InventoryError::Account(
            super::error::inventory_restart_error(
                AccountOperation::SyncInventory,
                &scope,
                "the UID window was planned in another IMAP message view; relist the folder",
            ),
        ));
    }
    if repair_epoch.is_none()
        && let Some(reason) = qresync_warning.take()
    {
        tx.send(SyncEvent::Warning(
            Warning::support_only(WarningKind::StrategyDowngraded, reason)
                .with_strategy_downgrade(bifrost_types::StrategyDowngrade::QResyncToCondstore)
                .with_scope(bifrost_types::ErrorScope::Cursor(scope.clone()))
                .with_protocol_detail(DiagnosticText::support_only(format!(
                    "{:?}->{:?}",
                    SyncStrategy::QResync,
                    SyncStrategy::Condstore
                ))),
        ))
        .await
        .map_err(|_| ChannelDropped)?;
    }
    let folder = walk.name.clone();
    let shared_owner = walk.owner();
    let select_error = |err: crate::Error| match &shared_owner {
        // A permission denial on a shared folder quarantines just that
        // scope (`ScopeRevoked` -> `DisableScope`) instead of escalating
        // account-wide. A personal folder, or any non-permission failure,
        // flows through the normal mapping.
        Some(_) => InventoryError::Account(super::error::shared_folder_error(
            err,
            &folder,
            shared_owner.as_ref(),
            super::error::ImapErrorContext::operation(
                bifrost_types::AccountOperation::SyncInventory,
            )
            .with_folder_scope(&folder),
        )),
        None => InventoryError::Imap(err),
    };
    // A full walk mints the ids the consumer will hold, so a folder whose
    // UIDs are not sticky is walked inside its retained selection, and every
    // id, the cursor and the identity stamp name that selection's
    // generation: they stay redeemable for as long as it lives, across
    // polls. A partition walk redeems the plan's UID window, which no
    // retained selection can serve (planning is `Full` for such a folder),
    // so it keeps the ordinary selection and its refusal below.
    // The checkout's own failures (dialing, authenticating a fresh session)
    // are account-level, never the share's: only the SELECT gets the
    // shared-folder mapping.
    let repairing = repair_epoch.is_some();
    let mint_full = window.is_none() && !repairing;
    let intent = if mint_full {
        super::Intent::Mint
    } else {
        super::Intent::Redeem(None)
    };
    let checkout = account
        .checkout_walk(&walk, intent)
        .await
        .map_err(InventoryError::Imap)?;
    let opened = account
        .open_checkout(&walk, super::SelectPurpose::Read, checkout)
        .await
        .map_err(select_error)?;
    let opened = if mint_full {
        super::retain_discovered(&account, &walk, super::SelectPurpose::Read, opened)
            .await
            .map_err(select_error)?
    } else {
        opened
    };
    // UIDNOTSTICKY must keep exposing mail: enterprise users expect the
    // folder to remain visible. When no retained selection could be had (no
    // free slot), the walk still runs on its ordinary selection, minting
    // under a one-shot generation (`Opened::minting_generation`) that no
    // later selection redeems; the folder then re-walks each poll, as it did
    // before retention existed. A partition window keeps its wire epoch and
    // is refused below on such a selection.
    let minting = if mint_full {
        opened.minting_generation()
    } else {
        opened.held
    };
    let retained = opened.held;
    let super::Opened {
        conn,
        selected,
        bytes_before: mut previous_bytes_in,
        ..
    } = opened;
    let uidvalidity = super::selected_uidvalidity(&selected.mailbox)?;
    if let Some(expected) = repair_epoch {
        if expected != uidvalidity || selected.mailbox.uid_not_sticky || retained.is_some() {
            return Err(InventoryError::Account(
                super::error::uidvalidity_changed_error(AccountOperation::SyncInventory, &folder),
            ));
        }
        if selected.mailbox.exists != 0 && selected.mailbox.uid_next.is_none() {
            return Err(unproven_repair(
                "IMAP repair could not bound the selected UIDs without UIDNEXT",
            ));
        }
    }
    // A wire-epoch walk stamps the account's view into its generation, so a
    // folder walked in another view than its stored lineage begins a new
    // lineage and the engine retires every id of the old view.
    let view = account.wire_view();
    let _ = identity.set(super::envelope::selection_identity(
        minting,
        Some(view),
        uidvalidity,
    ));
    if let Some(window) = window
        && (window.uid_validity() != uidvalidity.get() || selected.mailbox.uid_not_sticky)
    {
        return Err(InventoryError::Account(
            super::error::uidvalidity_changed_error(
                bifrost_types::AccountOperation::SyncInventory,
                &folder,
            ),
        ));
    }
    if window.is_some_and(|window| window.from() == window.to() || window.to() <= 1) {
        // No more wire work: a full channel must not hold the session.
        drop(conn);
        tx.send(SyncEvent::Done(None))
            .await
            .map_err(|_| ChannelDropped)?;
        return Ok(());
    }
    // A resumed walk continues the selection its position was taken under:
    // the same UIDVALIDITY, still sticky, and a MODSEQ that has not gone
    // backwards (the first changes pass reads from the original one). Any
    // other answer relists this folder only.
    if let Some(progress) = &resume {
        let current = selected.mailbox.modseq().map(crate::types::ModSeq::get);
        let original = match &progress.base {
            super::FolderCursor::QResync { modseq, .. }
            | super::FolderCursor::Condstore { modseq, .. } => Some(modseq.get()),
            _ => None,
        };
        let continues = window.is_none()
            && minting.is_none()
            && !selected.mailbox.uid_not_sticky
            && progress.base.uidvalidity() == uidvalidity
            && matches!((original, current), (Some(original), Some(current)) if current >= original);
        if !continues {
            return Err(InventoryError::Account(
                super::error::inventory_restart_error(
                    bifrost_types::AccountOperation::SyncInventory,
                    &scope,
                    "the folder changed under a resumed inventory; relist it",
                ),
            ));
        }
    }
    let include_modseq = selected.mailbox.modseq().is_some();
    let mut attrs = inventory_attrs(include_modseq);
    super::hydration::push_native_thread_attrs(&mut attrs, &conn.connection().server_profile());
    if let Some(generation) = minting {
        let walked = walk_held(
            &account,
            &conn,
            &attrs,
            &folder,
            generation,
            uidvalidity,
            shared_owner.as_ref(),
            obligations,
            &tx,
            &mut previous_bytes_in,
            retained.is_none(),
        )
        .await?;
        let cursor = super::FolderCursor::Held {
            generation,
            uidvalidity,
            known_uids: UidSet::from_numbers(walked.known),
            flags: walked.flags,
            undelivered: UidSet::from_numbers(walked.undelivered),
        };
        let bytes_in = super::measured_bytes_in(conn.connection(), &mut previous_bytes_in);
        let Some(generation) = retained else {
            // The last wire command is done: a one-shot walk's ordinary
            // session goes back before anything waits on the consumer.
            drop(conn);
            for event in walked.spilled {
                tx.send(event).await.map_err(|_| ChannelDropped)?;
            }
            finish_inventory(&walk, view, cursor, walked.last_page, &tx, bytes_in).await?;
            return Ok(());
        };
        // A retained walk keeps its lease (and with it its minting pin)
        // through the terminal output: lease admission never waits on the
        // gate, so holding it cannot block another lane. The terminal events
        // are reserved first, then enqueued under the lock that withdraws
        // generations (`RetainedSelections::commit_walk`), so a generation
        // withdrawn while the walk waited on its consumer is never certified.
        let _lease = conn;
        let checkpoint = Some(Checkpoint::Change(encode_cursor_in(
            folder_scope(&walk.name),
            Some(view),
            &cursor,
        )));
        // Reserved together, so a channel with room for one never holds the
        // first slot while waiting for the second.
        let terminal = if walked.last_page.is_empty() { 1 } else { 2 };
        let mut permits = tx
            .reserve_many(terminal)
            .await
            .map_err(|_| ChannelDropped)?;
        let final_page = if terminal == 2 { permits.next() } else { None };
        let done = permits.next().expect("a reserved slot for Done");
        let committed = account.retained.commit_walk(&walk.name, generation, || {
            if let Some(permit) = final_page {
                permit.send(batch(
                    walked.last_page,
                    PageBoundary::Final,
                    checkpoint.clone(),
                    bytes_in,
                ));
            }
            done.send(SyncEvent::Done(checkpoint));
            walk.set_cursor(cursor);
            // The folder's readable turn starts once its baseline is out;
            // slot rotation counts its residency from here.
            if let Some(entry) = &walk.entry {
                entry.record_retained_walk();
            }
        });
        if !committed {
            // Unsent permits were released with the closure; the restart
            // error has room to reach the consumer.
            return Err(InventoryError::Imap(super::stale_selection(&walk)));
        }
        return Ok(());
    }
    // Freeze enumeration at this selection's ceiling. Enterprise users expect
    // later-assigned mail promptly, without publishing a partial folder cursor.
    // Only a sticky selection reaches here: a not-sticky one walked above.
    //
    // A full walk whose cursor carries a MODSEQ checkpoints at each band it
    // completes (`envelope::InventoryProgress`), so an interrupted walk
    // resumes below the last acknowledged band instead of relisting the
    // folder. The cursor is the original selection's throughout.
    let base = match resume.as_ref() {
        Some(progress) => Some(progress.base.clone()),
        None if window.is_none() => Some(account.cursor_from_select(&selected.mailbox, None)?),
        None => None,
    };
    let resumable = !repairing
        && base.as_ref().is_some_and(|base| {
            matches!(
                base,
                super::FolderCursor::QResync {
                    baseline: super::envelope::UidBaseline::Complete(_),
                    ..
                } | super::FolderCursor::Condstore { .. }
            )
        });
    if resumable {
        obligations.hold();
    }
    let known_ceiling = if let Some(progress) = &resume {
        Some(progress.next_ceiling)
    } else if let Some(window) = window {
        Some(u32::try_from(window.to() - 1).expect("UID window endpoint fits UID"))
    } else if repairing && selected.mailbox.exists == 0 {
        Some(0)
    } else {
        selected.mailbox.uid_next.map(|next| next.get() - 1)
    };
    let mut batch_items = Vec::with_capacity(BATCH_ITEMS);
    let mut known: Vec<u32> = resume
        .as_ref()
        .map_or_else(Vec::new, |progress| progress.base.known_uids().to_uids());
    let floor = window.map_or(1, |window| {
        u32::try_from(window.from().max(1)).expect("nonempty UID window starts within UID space")
    });
    let mut session = WalkSession {
        modseq_floor: selected.mailbox.modseq().map(crate::types::ModSeq::get),
        conn: Some(conn),
        previous_bytes_in,
        carried_bytes_in: 0,
        uidvalidity,
        attrs,
        include_modseq,
        repairing,
    };
    let mut ceiling = match known_ceiling {
        Some(ceiling) => ceiling,
        None => {
            session
                .search_ceiling(&account, &walk, &scope, window.is_some())
                .await?
        }
    };
    while ceiling >= floor {
        let lower = ceiling.saturating_sub(INVENTORY_UID_BAND - 1).max(floor);
        // A band boundary is a safe point for every walk.
        session.yield_if_demanded(&account);
        let mut positions = std::collections::HashMap::new();
        let mut observations: Vec<FetchResponse> = Vec::new();
        let mut answered = std::collections::HashSet::new();
        let mut observed_modseq: Option<u64> = None;
        let mut top = ceiling;
        loop {
            let bottom = top.saturating_sub(INVENTORY_UIDS_PER_FETCH - 1).max(lower);
            // Within a band only a walk with MODSEQ may give way (see
            // `WalkSession`).
            if top != ceiling && include_modseq {
                session.yield_if_demanded(&account);
            }
            session
                .ensure(&account, &walk, &scope, window.is_some())
                .await?;
            let conn = session.conn.as_ref().expect("session held");
            let uids = UidSetExpr::range(
                crate::types::Uid::new(bottom).expect("command starts above zero"),
                crate::types::Uid::new(top).expect("command ends above zero"),
            );
            let (mut fetch_rx, fetch_fut) = conn.connection().uid_fetch_stream(
                uids.as_sequence_set(),
                &session.attrs,
                account.command_timeout(),
            )?;
            tokio::pin!(fetch_fut);
            let mut fetch_result = None;
            loop {
                tokio::select! {
                    result = &mut fetch_fut, if fetch_result.is_none() => {
                        fetch_result = Some(result);
                    }
                    item = fetch_rx.recv() => {
                        let Some(item) = item else {
                            // The driver closes the stream before answering the command.
                            // Only tagged success can certify this band's observations.
                            match fetch_result.take() {
                                Some(result) => result?,
                                None => (&mut fetch_fut).await?,
                            }
                            break;
                        };
                        let fetch = item?;
                        // A user expects one complete row per requested message.
                        // Other bands' unsolicited updates cannot supply inventory rows.
                        let Some(uid) = fetch.uid.filter(|uid| (lower..=ceiling).contains(uid)) else {
                            continue;
                        };
                        if let Some(modseq) = fetch.mod_seq {
                            walk.record_modseq(uidvalidity, uid, modseq)?;
                            observed_modseq = observed_modseq.max(Some(modseq.get()));
                        }
                        // Only a row answering the command that asked for it
                        // proves the message exists: an unsolicited update
                        // for a UID of a later command may name one expunged
                        // before that command runs.
                        if (bottom..=top).contains(&uid) {
                            answered.insert(uid);
                        }
                        // Keep only the metadata used by inventory while the
                        // band is buffered. An unsolicited literal can otherwise
                        // keep an entire response backing alive per UID.
                        let fetch = FetchResponse {
                            uid: Some(uid),
                            flags: fetch.flags,
                            envelope: fetch.envelope,
                            rfc822_size: fetch.rfc822_size,
                            mod_seq: fetch.mod_seq,
                            thread_id: fetch.thread_id,
                            gmail_thread_id: fetch.gmail_thread_id,
                            ..FetchResponse::default()
                        };
                        match positions.entry(uid) {
                            std::collections::hash_map::Entry::Occupied(position) => {
                                super::get::merge_fetch_response(&mut observations[*position.get()], fetch);
                            }
                            std::collections::hash_map::Entry::Vacant(position) => {
                                position.insert(observations.len());
                                observations.push(fetch);
                            }
                        }
                    }
                }
            }
            // A reselection must not show a MODSEQ below what this walk has
            // already read, or a rolled-back row would be published.
            if session.modseq_floor.is_some() {
                session.modseq_floor = session.modseq_floor.max(observed_modseq);
            }
            if bottom == lower {
                break;
            }
            top = bottom - 1;
        }
        for fetch in observations {
            let uid = fetch.uid.expect("observations have a requested UID");
            if !answered.contains(&uid) {
                continue;
            }
            if window.is_none() {
                known.push(uid);
            }
            // An incomplete row owes a retry and leaves cached flags intact.
            match fetch_to_inventory_in(
                &folder,
                None,
                view,
                uidvalidity,
                fetch,
                shared_owner.as_ref(),
            ) {
                Ok(entry) => batch_items.push(entry),
                Err(error) => {
                    obligations.record(unrepresented_object(
                        &folder,
                        None,
                        view,
                        uidvalidity,
                        uid,
                        error,
                    ));
                }
            }
            if batch_items.len() >= BATCH_ITEMS {
                let out = std::mem::take(&mut batch_items);
                let bytes_in = session.bytes_in();
                session
                    .send(&tx, batch(out, PageBoundary::Page, None, bytes_in))
                    .await?;
            }
        }
        // Flush even a sparse band before requesting older UIDs. These pages
        // cannot certify the baseline; only finish_inventory can do that.
        if !batch_items.is_empty() && window.is_none() && lower > 1 {
            let out = std::mem::take(&mut batch_items);
            let bytes_in = session.bytes_in();
            // Every UID at or above `lower` has now been walked and its debt
            // recorded, so this page can certify the band as a resume point.
            // A band that leaves no trailing page certifies nothing; the next
            // checkpoint, or the terminal one, covers it.
            let checkpoint = base.as_ref().filter(|_| resumable).map(|base| {
                obligations.cut();
                Checkpoint::Change(super::envelope::encode_inventory_progress(
                    scope.clone(),
                    &super::envelope::InventoryProgress {
                        view: Some(view),
                        base: with_known(base, UidSet::from_numbers(known.iter().copied())),
                        next_ceiling: lower - 1,
                    },
                ))
            });
            session
                .send(&tx, batch(out, PageBoundary::Page, checkpoint, bytes_in))
                .await?;
        }
        ceiling = lower - 1;
    }
    // The last wire command is done: terminal output, which can wait on a
    // full channel, must not hold the session.
    session.release();

    if window.is_some() {
        // A partial baseline must never replace the folder change cursor.
        if !batch_items.is_empty() {
            let bytes_in = session.bytes_in();
            tx.send(batch(batch_items, PageBoundary::Final, None, bytes_in))
                .await
                .map_err(|_| ChannelDropped)?;
        }
        tx.send(SyncEvent::Done(None))
            .await
            .map_err(|_| ChannelDropped)?;
        return Ok(());
    }
    let known_uids = UidSet::from_numbers(known);
    // Sticky UIDs below SELECT's UIDNEXT can only disappear. Matching
    // EXISTS proves that every UID from the selection was represented by
    // the walk. Any expunge after its row remains in R for live replay.
    if repairing && usize::try_from(selected.mailbox.exists).ok() != Some(known_uids.uid_count()) {
        return Err(unproven_repair(
            "IMAP repair did not enumerate every UID present at selection",
        ));
    }
    let cursor = match &base {
        Some(base) => with_known(base, known_uids),
        None => account.cursor_from_select(&selected.mailbox, Some(known_uids))?,
    };
    let bytes_in = session.bytes_in();
    if repairing {
        let cursor = match cursor {
            // Basic has no durable flag history to replay changes made
            // during enumeration. The first live poll invalidates the flags
            // of every surviving sighting before advancing to a Basic cursor.
            super::FolderCursor::Basic {
                uidvalidity,
                known_uids,
                ..
            } => super::FolderCursor::BasicRebase {
                uidvalidity,
                known_uids,
            },
            cursor => cursor,
        };
        if !batch_items.is_empty() {
            tx.send(batch(batch_items, PageBoundary::Final, None, bytes_in))
                .await
                .map_err(|_| ChannelDropped)?;
        }
        let checkpoint = Some(Checkpoint::Change(encode_cursor_in(
            scope,
            Some(view),
            &cursor,
        )));
        tx.send(SyncEvent::Done(checkpoint))
            .await
            .map_err(|_| ChannelDropped)?;
    } else {
        finish_inventory(&walk, view, cursor, batch_items, &tx, bytes_in).await?;
    }
    Ok(())
}

/// `base`, the cursor a walk's selection gives, with the UIDs it walked.
fn with_known(base: &super::FolderCursor, known: UidSet) -> super::FolderCursor {
    match base {
        super::FolderCursor::QResync {
            uidvalidity,
            modseq,
            ..
        } => super::FolderCursor::QResync {
            uidvalidity: *uidvalidity,
            modseq: *modseq,
            baseline: super::envelope::UidBaseline::Complete(known),
        },
        super::FolderCursor::Condstore {
            uidvalidity,
            modseq,
            ..
        } => super::FolderCursor::Condstore {
            uidvalidity: *uidvalidity,
            modseq: *modseq,
            known_uids: known,
        },
        super::FolderCursor::Basic {
            uidvalidity,
            uidnext,
            ..
        } => super::FolderCursor::Basic {
            uidvalidity: *uidvalidity,
            uidnext: *uidnext,
            known_uids: known,
        },
        super::FolderCursor::BasicRebase { uidvalidity, .. } => super::FolderCursor::BasicRebase {
            uidvalidity: *uidvalidity,
            known_uids: known,
        },
        held @ super::FolderCursor::Held { .. } => held.clone(),
    }
}

/// What a retained walk enumerated: every UID it represented or owed, the
/// canonical flags it delivered, and the last page, which carries the
/// checkpoint.
struct HeldWalk {
    known: Vec<u32>,
    flags: std::collections::BTreeMap<u32, Vec<String>>,
    /// Known UIDs the walk could not represent (owed by obligation).
    undelivered: Vec<u32>,
    last_page: Vec<InventoryEntry>,
    /// Pages a one-shot walk could not hand over without waiting, in order,
    /// to be sent once its session is gone.
    spilled: std::collections::VecDeque<SyncEvent<InventoryEntry>>,
}

/// Walk a retained selection. Its UIDs are stable for as long as it lives,
/// so the walk enumerates them once (UID SEARCH ALL) and fetches them in
/// groups of `HELD_UIDS_PER_FETCH`, highest first: as many commands as the
/// folder has messages to fetch, however sparse its UID space. Each group's
/// FETCH completes before its pages go out, so the walk never holds a FETCH
/// open on the shared session while it waits on the consumer. Only rows for
/// the UIDs asked for are taken, merged per UID: the shared session also
/// carries unsolicited FETCH data (another lane's flag change, a FLAGS-only
/// update after the solicited row), which would otherwise publish a second,
/// metadata-free record of the same message. The canonical flag set of every
/// delivered entry is recorded for the Held cursor; a listed UID whose row
/// lacked FLAGS, or never came, gets the inventory obligation and is recorded
/// as undelivered, so the first poll that sees its FLAGS owes the consumer an
/// `Added` (and one that no longer lists it, a `Removed`). The MODSEQ
/// cache is never touched: it is keyed by a UIDVALIDITY such a folder can
/// repeat.
///
/// `spill` is set for the one-shot walk on an ordinary session (no retained
/// slot was free). That walk cannot give its session up mid-walk: its UIDs
/// are not preserved across selections, so it could not continue, and
/// ending it to relist after an open livelocks under a consumer that
/// hydrates before it drains (each relist meets the same queued checkout).
/// So it never waits on its consumer either: a page the channel cannot take
/// at once is kept in order, the walk keeps fetching at wire speed, and the
/// caller drops the session before sending what was kept. The buffer is
/// folder-sized at worst, like the UID list and flag baseline the walk
/// already holds; an open queued behind such a walk waits for its remaining
/// FETCH commands, never for the consumer. A retained walk sends as before:
/// it holds a long-lived lease, not a session ordinary work needs.
#[allow(clippy::too_many_arguments)]
async fn walk_held(
    account: &ImapAccount,
    conn: &super::PooledConn,
    attrs: &[FetchAttr],
    folder: &MailboxName,
    generation: super::envelope::HeldGeneration,
    uidvalidity: crate::types::UidValidity,
    shared_owner: Option<&bifrost_types::PrincipalId>,
    obligations: &ObligationLedger,
    tx: &tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    previous_bytes_in: &mut u64,
    spill: bool,
) -> Result<HeldWalk, InventoryError> {
    let held = Some(generation);
    let view = account.wire_view();
    let mut uids = search_inventory_uids(conn.connection(), account.command_timeout()).await?;
    uids.retain(|uid| *uid != 0);
    uids.sort_unstable_by(|a, b| b.cmp(a));
    uids.dedup();
    let mut walked = HeldWalk {
        known: Vec::with_capacity(uids.len()),
        flags: std::collections::BTreeMap::new(),
        undelivered: Vec::new(),
        last_page: Vec::new(),
        spilled: std::collections::VecDeque::new(),
    };
    let groups: Vec<&[u32]> = uids.chunks(HELD_UIDS_PER_FETCH).collect();
    for (index, group) in groups.iter().enumerate() {
        // A consumer that left ends the wire work here, and one that caught
        // up takes what was spilled before the next command.
        if spill {
            flush_spilled(tx, &mut walked.spilled)?;
        }
        let Some(operand) =
            UidSetExpr::from_uids(group.iter().filter_map(|uid| crate::types::Uid::new(*uid)))
        else {
            continue;
        };
        let fetches = conn
            .connection()
            .uid_fetch(operand.as_sequence_set(), attrs, account.command_timeout())
            .await?;
        // An out-of-request row never reaches this fold: the buffered FETCH
        // declines it when read and the driver publishes it as evidence, a
        // (rate-limited) wake of this folder. The walk does not observe it
        // itself: it is establishing the folder, and the changes pass that
        // follows from its cursor is the reader of that change.
        let mut rows =
            super::get::merge_requested_fetches(fetches, group, |_, _| Ok::<(), crate::Error>(()))
                .map_err(InventoryError::Imap)?
                .rows;
        let mut items = Vec::with_capacity(group.len());
        for uid in *group {
            walked.known.push(*uid);
            // The search listed it, so its absence from the FETCH proves
            // nothing gone (an unattributable row, or an expunge between the
            // two commands): it is owed, like a row without FLAGS, and a
            // later repair or poll settles which.
            let represented = match rows.remove(uid) {
                Some(fetch) => {
                    let delivered = fetch.flags.as_deref().map(super::envelope::canonical_flags);
                    fetch_to_inventory_in(folder, held, view, uidvalidity, fetch, shared_owner)
                        .map(|entry| (entry, delivered))
                }
                None => Err(crate::Error::Provider(
                    crate::error::ProviderFailure::Missing(format!(
                        "FETCH returned no row for UID {uid}"
                    )),
                )),
            };
            match represented {
                Ok((entry, delivered)) => {
                    items.push(entry);
                    if let Some(flags) = delivered {
                        walked.flags.insert(*uid, flags);
                    }
                }
                Err(error) => {
                    walked.undelivered.push(*uid);
                    obligations.record(unrepresented_object(
                        folder,
                        held,
                        view,
                        uidvalidity,
                        *uid,
                        error,
                    ));
                }
            }
        }
        // Every page but the walk's last goes out at once, sparse or not;
        // only the final page, with the checkpoint, can certify the baseline.
        if index + 1 == groups.len() {
            let tail = items.len().saturating_sub(1) / BATCH_ITEMS * BATCH_ITEMS;
            walked.last_page = items.split_off(tail);
        }
        for page in items.chunks(BATCH_ITEMS) {
            let bytes_in = super::measured_bytes_in(conn.connection(), previous_bytes_in);
            let event = batch(page.to_vec(), PageBoundary::Page, None, bytes_in);
            if spill {
                offer_or_spill(tx, &mut walked.spilled, event)?;
            } else {
                tx.send(event).await.map_err(|_| ChannelDropped)?;
            }
        }
    }
    Ok(walked)
}

/// Send what the channel takes now, oldest first, and keep the rest in
/// order: a one-shot walk never waits on its consumer while it holds its
/// ordinary session (see `walk_held`).
fn offer_or_spill(
    tx: &tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    spilled: &mut std::collections::VecDeque<SyncEvent<InventoryEntry>>,
    event: SyncEvent<InventoryEntry>,
) -> Result<(), ChannelDropped> {
    spilled.push_back(event);
    flush_spilled(tx, spilled)
}

fn flush_spilled(
    tx: &tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    spilled: &mut std::collections::VecDeque<SyncEvent<InventoryEntry>>,
) -> Result<(), ChannelDropped> {
    while let Some(event) = spilled.pop_front() {
        match tx.try_send(event) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(event)) => {
                spilled.push_front(event);
                return Ok(());
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Err(ChannelDropped),
        }
    }
    if tx.is_closed() {
        return Err(ChannelDropped);
    }
    Ok(())
}

async fn finish_inventory(
    walk: &super::FolderWalk,
    view: super::envelope::WireView,
    cursor: super::FolderCursor,
    batch_items: Vec<InventoryEntry>,
    tx: &tokio::sync::mpsc::Sender<SyncEvent<InventoryEntry>>,
    bytes_in: u64,
) -> Result<(), ChannelDropped> {
    let checkpoint = Some(Checkpoint::Change(encode_cursor_in(
        folder_scope(&walk.name),
        Some(view),
        &cursor,
    )));
    if batch_items.is_empty() {
        tx.send(SyncEvent::Done(checkpoint))
            .await
            .map_err(|_| ChannelDropped)?;
    } else {
        tx.send(batch(
            batch_items,
            PageBoundary::Final,
            checkpoint.clone(),
            bytes_in,
        ))
        .await
        .map_err(|_| ChannelDropped)?;
        tx.send(SyncEvent::Done(checkpoint))
            .await
            .map_err(|_| ChannelDropped)?;
    }
    // Commit only after the consumer channel accepted the checkpoint, and
    // only to the incarnation the walk enumerated: a folder recreated
    // mid-walk must not inherit a baseline it never had.
    walk.set_cursor(cursor);
    Ok(())
}

pub(crate) fn inventory_attrs(include_modseq: bool) -> Vec<FetchAttr> {
    let mut attrs = vec![
        FetchAttr::Uid,
        FetchAttr::Flags,
        FetchAttr::Envelope,
        FetchAttr::Rfc822Size,
    ];
    if include_modseq {
        attrs.push(FetchAttr::ModSeq);
    }
    attrs
}

/// `fetch_to_inventory_in` for a wire-epoch selection in the Legacy view
/// scripted tests negotiate.
#[cfg(test)]
pub(crate) fn fetch_to_inventory(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    fetch: FetchResponse,
    shared_owner: Option<&bifrost_types::PrincipalId>,
) -> Result<InventoryEntry, crate::Error> {
    fetch_to_inventory_in(
        folder,
        None,
        super::envelope::WireView::Legacy,
        uidvalidity,
        fetch,
        shared_owner,
    )
}

/// The inventory entry of one FETCH row: its id names `held` when the
/// selection is retained, else the wire epoch in `view`.
pub(crate) fn fetch_to_inventory_in(
    folder: &MailboxName,
    held: Option<super::envelope::HeldGeneration>,
    view: super::envelope::WireView,
    uidvalidity: crate::types::UidValidity,
    fetch: FetchResponse,
    shared_owner: Option<&bifrost_types::PrincipalId>,
) -> Result<InventoryEntry, crate::Error> {
    // Missing observation is not an empty flag set: inventing it can make
    // an enterprise client's cached read/flagged state silently regress.
    let uid = fetch.uid.filter(|uid| *uid != 0).ok_or_else(|| {
        crate::Error::Provider(crate::error::ProviderFailure::Missing(
            "FETCH response lacked a nonzero UID".into(),
        ))
    })?;
    let flags = fetch.flags.as_deref().ok_or_else(|| {
        crate::Error::Provider(crate::error::ProviderFailure::Missing(format!(
            "FETCH response lacked FLAGS for UID {uid}"
        )))
    })?;
    let flags_hash = flags_hash(flags);
    let envelope = fetch.envelope;
    // A shared/other-user folder's inventory item carries both its
    // `Folder` membership and its owning `Owner(owner)` membership so
    // the consumer can map the item to a shared mailbox identity (A5c).
    let mut memberships = vec![membership_scope(folder)];
    if let Some(owner) = shared_owner {
        memberships.push(bifrost_types::MembershipScope::Owner(owner.clone()));
    }
    Ok(InventoryEntry {
        id: super::envelope::mint_object_id(
            folder,
            held,
            view,
            uidvalidity,
            crate::types::Uid::new(uid).expect("wire UID is nonzero"),
        ),
        memberships,
        blob_id: None,
        fingerprint: Fingerprint {
            server_version: fetch
                .mod_seq
                .map(|value| ServerVersion::ModSeq(value.get()))
                .unwrap_or(ServerVersion::Unavailable),
            size: fetch.rfc822_size,
            flags_hash,
        },
        thread_id: super::envelope::encode_server_thread_id(
            fetch.thread_id.as_deref(),
            fetch.gmail_thread_id,
        ),
        message_id: envelope
            .as_ref()
            .and_then(|env| env.bare_message_id().map(str::to_owned)),
        references: Vec::new(),
        in_reply_to: envelope
            .as_ref()
            .and_then(|env| env.first_in_reply_to().map(str::to_owned)),
    })
}

pub(crate) fn flags_hash(flags: &[crate::types::Flag]) -> u64 {
    bifrost_types::canonical_flags_hash(flags.iter().map(crate::types::Flag::as_imap_str))
}

pub(crate) fn flags_set(flags: &[crate::types::Flag]) -> FlagSet {
    flags
        .iter()
        .map(|flag| flag.as_imap_str().to_ascii_lowercase())
        .collect()
}

/// The IMAP flag judge behind `ImapAccount::flag_target`. `\Recent` is
/// server-owned, and `\*` is only a permanent-keyword grant. Neither can be
/// requested by STORE, so naming either is undecidable. Set comparison removes
/// both from the observation.
/// Requests use the same neutral-keyword conversion as STORE, followed by
/// the generic case-insensitive judge. Observations retain wire identity.
pub(crate) fn imap_flag_target(
    observed: &FlagSet,
    op: &bifrost_types::FlagOp,
) -> bifrost_types::FlagTargetState {
    use bifrost_types::{FlagOp, FlagTargetState};
    let unwritable = |flags: &FlagSet| {
        flags
            .iter()
            .any(|f| !crate::types::Flag::from_neutral_keyword(f).is_writable())
    };
    let names_unwritable = match op {
        FlagOp::Add(s) | FlagOp::Remove(s) | FlagOp::Set(s) => unwritable(s),
        FlagOp::Patch { add, remove } => unwritable(add) || unwritable(remove),
        _ => return FlagTargetState::Indeterminate,
    };
    if names_unwritable {
        return FlagTargetState::Indeterminate;
    }
    // Translate only the request: a literal server keyword `$seen` is not
    // evidence that the system flag `\Seen` was stored.
    let normalize = |flags: &FlagSet| {
        flags
            .iter()
            .map(|flag| {
                crate::types::Flag::from_neutral_keyword(flag)
                    .as_imap_str()
                    .to_owned()
            })
            .collect()
    };
    let op = match op {
        FlagOp::Add(flags) => FlagOp::Add(normalize(flags)),
        FlagOp::Remove(flags) => FlagOp::Remove(normalize(flags)),
        FlagOp::Set(flags) => FlagOp::Set(normalize(flags)),
        FlagOp::Patch { add, remove } => FlagOp::Patch {
            add: normalize(add),
            remove: normalize(remove),
        },
        _ => return FlagTargetState::Indeterminate,
    };
    if matches!(op, FlagOp::Set(_)) {
        let flags = observed
            .iter()
            .filter(|f| crate::types::Flag::from_imap_str(f).is_writable())
            .cloned()
            .collect();
        bifrost_types::flag_target_state(&flags, &op)
    } else {
        bifrost_types::flag_target_state(observed, &op)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn imap_flag_target_uses_store_aliases_for_every_operation() {
        use bifrost_types::{FlagOp, FlagTargetState};
        for (neutral, wire) in [
            ("$SEEN", "\\Seen"),
            ("$answered", "\\Answered"),
            ("$flagged", "\\Flagged"),
        ] {
            let requested = FlagSet::from([neutral.to_owned()]);
            let observed = FlagSet::from([wire.to_owned()]);
            for op in [
                FlagOp::Add(requested.clone()),
                FlagOp::Set(requested.clone()),
            ] {
                assert_eq!(imap_flag_target(&observed, &op), FlagTargetState::Satisfied);
                assert_eq!(
                    imap_flag_target(&requested, &op),
                    FlagTargetState::Unsatisfied
                );
            }
            for op in [
                FlagOp::Remove(requested.clone()),
                FlagOp::Patch {
                    add: FlagSet::from(["custom".to_owned()]),
                    remove: requested,
                },
            ] {
                assert_eq!(
                    imap_flag_target(&observed, &op),
                    FlagTargetState::Unsatisfied
                );
                let cleared = FlagSet::from(["custom".to_owned()]);
                assert_eq!(imap_flag_target(&cleared, &op), FlagTargetState::Satisfied);
            }
        }
        let overlap = FlagOp::Patch {
            add: FlagSet::from(["$seen".to_owned()]),
            remove: FlagSet::from(["\\Seen".to_owned()]),
        };
        assert_eq!(
            imap_flag_target(&FlagSet::new(), &overlap),
            FlagTargetState::Indeterminate
        );
    }

    #[test]
    fn imap_flag_target_ignores_server_only_flags_for_set() {
        let observed = ["\\seen", "\\recent", "\\*"]
            .map(String::from)
            .into_iter()
            .collect();
        let op = bifrost_types::FlagOp::Set(["\\Seen"].map(String::from).into_iter().collect());
        assert_eq!(
            super::imap_flag_target(&observed, &op),
            bifrost_types::FlagTargetState::Satisfied
        );
    }

    #[test]
    fn imap_flag_target_refuses_ops_naming_recent() {
        use bifrost_types::{FlagOp, FlagTargetState};
        let recent = ["\\Recent"].map(String::from).into_iter().collect();
        for op in [
            FlagOp::Add(recent),
            FlagOp::Remove(["\\recent".to_owned()].into_iter().collect()),
            FlagOp::Set(["\\RECENT".to_owned()].into_iter().collect()),
            FlagOp::Patch {
                add: ["x".to_owned()].into_iter().collect(),
                remove: ["\\recent".to_owned()].into_iter().collect(),
            },
        ] {
            assert_eq!(
                super::imap_flag_target(&Default::default(), &op),
                FlagTargetState::Indeterminate
            );
        }
    }

    #[test]
    fn imap_flag_target_refuses_wildcard_requests() {
        use bifrost_types::{FlagOp, FlagTargetState};
        let flags = || ["\\*".to_owned()].into_iter().collect();
        for op in [
            FlagOp::Add(flags()),
            FlagOp::Remove(flags()),
            FlagOp::Set(flags()),
            FlagOp::Patch {
                add: flags(),
                remove: Default::default(),
            },
            FlagOp::Patch {
                add: Default::default(),
                remove: flags(),
            },
        ] {
            assert_eq!(
                imap_flag_target(&Default::default(), &op),
                FlagTargetState::Indeterminate
            );
        }
    }

    #[test]
    fn inventory_attrs_request_modseq_only_when_available() {
        assert!(
            inventory_attrs(true)
                .iter()
                .any(|attr| matches!(attr, FetchAttr::ModSeq))
        );
        assert!(
            inventory_attrs(false)
                .iter()
                .all(|attr| !matches!(attr, FetchAttr::ModSeq))
        );
    }

    fn folder() -> MailboxName {
        MailboxName::new("INBOX").expect("valid mailbox")
    }

    mod qresync_ticket {
        use super::super::super::test_support::scripted_account_parts;
        use super::super::super::{ImapAccount, ImapAccountParts};
        use super::super::QresyncWarningTicket;
        use crate::connection::test_support::{driver_pair, preauth_greeting};

        async fn account() -> (ImapAccount, tokio::io::DuplexStream) {
            let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
            let account = ImapAccount::new(ImapAccountParts {
                qresync: super::super::super::QresyncNegotiation::Refused(
                    super::super::super::QresyncRefusal::EnableNotConfirmed,
                ),
                ..scripted_account_parts(conn, 1)
            });
            (account, server)
        }

        /// A taker whose output channel is already gone un-spends the
        /// one-shot: the warning reached nobody, and the flag is one-way.
        #[tokio::test]
        async fn a_ticket_whose_receiver_is_gone_restores_the_one_shot() {
            let (account, _server) = account().await;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let ticket = QresyncWarningTicket::new(account.clone(), tx);

            assert!(ticket.take().is_some(), "the one-shot starts unspent");
            drop(rx);
            drop(ticket);

            assert!(
                account.take_qresync_negotiation_warning().is_some(),
                "a warning delivered to nobody must remain available",
            );
        }

        /// With the receiver still alive the warning is delivered, or
        /// buffered in a channel that outlives its sender, so the one-shot
        /// stays spent and no later folder re-reports it.
        #[tokio::test]
        async fn a_ticket_with_a_live_receiver_keeps_the_one_shot_spent() {
            let (account, _server) = account().await;
            let (tx, _rx) = tokio::sync::mpsc::channel(1);
            let ticket = QresyncWarningTicket::new(account.clone(), tx);

            assert!(ticket.take().is_some());
            drop(ticket);

            assert!(
                account.take_qresync_negotiation_warning().is_none(),
                "a delivered warning must not be re-reported per folder",
            );
        }
    }

    #[tokio::test]
    async fn inventory_cursor_waits_for_terminal_checkpoint_admission() {
        use super::super::folder_registry::FolderRegistry;
        for has_items in [false, true] {
            let folder = folder();
            let folders = FolderRegistry::from_list(vec![crate::types::MailboxInfo {
                name: folder.clone(),
                ..Default::default()
            }]);
            let cursor = super::super::FolderCursor::Basic {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                uidnext: crate::types::Uid::new(2),
                known_uids: UidSet::from_numbers([1]),
            };
            let items = if has_items {
                vec![
                    fetch_to_inventory(
                        &folder,
                        crate::types::UidValidity::new(7).expect("valid protocol test value"),
                        FetchResponse {
                            flags: Some(Vec::new()),
                            uid: Some(1),
                            ..Default::default()
                        },
                        None,
                    )
                    .unwrap(),
                ]
            } else {
                Vec::new()
            };
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            // Empty inventory blocks on Done; nonempty inventory admits the
            // final batch and then blocks on Done. Neither may commit yet.
            if !has_items {
                tx.send(SyncEvent::Done(None)).await.unwrap();
            }
            let walk = super::super::FolderWalk::begin(&folders, &folder);
            let legacy = crate::account::envelope::WireView::Legacy;
            let mut finish = Box::pin(super::finish_inventory(
                &walk, legacy, cursor, items, &tx, 0,
            ));
            assert!(futures::poll!(finish.as_mut()).is_pending());
            assert!(folders.get(&folder).unwrap().cursor().is_none());
            drop(rx);
            assert!(finish.await.is_err());
            assert!(folders.get(&folder).unwrap().cursor().is_none());
            let cursor = super::super::FolderCursor::Basic {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                uidnext: crate::types::Uid::new(2),
                known_uids: UidSet::from_numbers([1]),
            };
            let (tx, _rx) = tokio::sync::mpsc::channel(2);
            assert!(
                super::finish_inventory(&walk, legacy, cursor.clone(), Vec::new(), &tx, 0)
                    .await
                    .is_ok()
            );
            assert_eq!(folders.get(&folder).unwrap().cursor(), Some(cursor));
        }
    }

    fn keyword(name: &str) -> crate::types::Flag {
        crate::types::Flag::from_imap_str(name)
    }

    // The fingerprint's flags_hash is what the engine diffs to decide
    // "refetch or not", so it must be stable under wire-order and
    // wire-case differences that carry no semantic change, and it must
    // collapse a duplicated flag.
    #[test]
    fn flags_hash_ignores_order_case_and_duplicates() {
        use crate::types::Flag;
        let a = flags_hash(&[Flag::Seen, Flag::Flagged]);
        let b = flags_hash(&[Flag::Flagged, Flag::Seen]);
        assert_eq!(a, b, "flag order must not change the fingerprint");

        let canonical = flags_hash(&[keyword("$Important")]);
        let shouted = flags_hash(&[keyword("$IMPORTANT")]);
        assert_eq!(canonical, shouted, "IMAP flags are case-insensitive");

        let once = flags_hash(&[Flag::Seen]);
        let twice = flags_hash(&[Flag::Seen, Flag::Seen]);
        assert_eq!(once, twice, "a repeated flag must not change the hash");
    }

    #[test]
    fn flags_hash_separates_distinct_flag_sets() {
        use crate::types::Flag;
        assert_ne!(flags_hash(&[]), flags_hash(&[Flag::Seen]));
        assert_ne!(flags_hash(&[Flag::Seen]), flags_hash(&[Flag::Flagged]));
        assert_ne!(
            flags_hash(&[Flag::Seen]),
            flags_hash(&[Flag::Seen, Flag::Flagged])
        );
        // The canonical join uses `\n`, so two keywords must not collide
        // with the single keyword formed by concatenating them.
        assert_ne!(
            flags_hash(&[keyword("$a"), keyword("$b")]),
            flags_hash(&[keyword("$a$b")])
        );
    }

    #[test]
    fn flags_set_lowercases_the_wire_form() {
        use crate::types::Flag;
        let set = flags_set(&[Flag::Seen, keyword("$Important")]);
        assert!(set.contains("\\seen"));
        assert!(set.contains("$important"));
        // Membership is case-insensitive under `Flag` identity, so the
        // lowercased wire spelling is pinned through the retained spelling.
        let mut spellings: Vec<&str> = set.iter().map(bifrost_types::Flag::as_str).collect();
        spellings.sort_unstable();
        assert_eq!(spellings, ["$important", "\\seen"]);
    }

    /// A resumable walk's debt rides the checkpointed page whose position
    /// certifies it, never a checkpoint-free page the engine records no
    /// claim for, and never a later band's page.
    #[test]
    fn a_held_ledger_puts_each_bands_debt_on_its_checkpoint() {
        let owed = |uid| {
            unrepresented_object(
                &folder(),
                None,
                crate::account::envelope::WireView::Legacy,
                crate::types::UidValidity::new(5).unwrap(),
                uid,
                crate::Error::Provider(crate::error::ProviderFailure::Missing("FLAGS".into())),
            )
        };
        let ledger = ObligationLedger::default();
        ledger.hold();
        ledger.record(owed(70_000));
        assert!(
            ledger.for_page(false).is_empty(),
            "a plain page carries none"
        );
        ledger.cut();
        ledger.record(owed(9));
        let debt = |owed: Vec<bifrost_types::InventoryObligation>| format!("{owed:?}");
        assert_eq!(debt(ledger.for_page(true)), debt(vec![owed(70_000)]));
        assert_eq!(debt(ledger.drain()), debt(vec![owed(9)]));
    }

    #[test]
    fn inventory_requires_uid_and_flags_observations() {
        for uid in [None, Some(0), Some(1)] {
            for flags in [None, Some(Vec::new())] {
                let valid = uid == Some(1) && flags.is_some();
                let fetch = FetchResponse {
                    uid,
                    flags,
                    ..Default::default()
                };
                let result = fetch_to_inventory(
                    &folder(),
                    crate::types::UidValidity::new(9).expect("valid protocol test value"),
                    fetch,
                    None,
                );
                if valid {
                    assert!(result.is_ok());
                } else {
                    assert!(matches!(
                        result,
                        Err(crate::Error::Provider(
                            crate::error::ProviderFailure::Missing(_)
                        ))
                    ));
                }
            }
        }
    }

    #[test]
    fn inventory_entry_carries_owner_membership_only_for_a_shared_folder() {
        let fetch = FetchResponse {
            flags: Some(Vec::new()),
            uid: Some(42),
            mod_seq: Some(crate::types::ModSeqValzer::new(7).expect("valid protocol test value")),
            rfc822_size: Some(1024),
            ..Default::default()
        };
        let personal = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            fetch.clone(),
            None,
        )
        .unwrap();
        assert_eq!(
            personal.memberships,
            vec![bifrost_types::MembershipScope::Folder(
                bifrost_types::FolderId("INBOX".to_owned())
            )]
        );
        assert_eq!(
            personal.id,
            super::super::encode_object_id(
                &folder(),
                crate::types::UidValidity::new(9).expect("nonzero epoch"),
                crate::types::Uid::new(42).expect("valid protocol test value")
            )
        );
        assert_eq!(personal.fingerprint.size, Some(1024));
        assert_eq!(
            personal.fingerprint.server_version,
            ServerVersion::ModSeq(7)
        );

        let owner = bifrost_types::PrincipalId("alice".to_owned());
        let shared = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            fetch,
            Some(&owner),
        )
        .unwrap();
        assert!(
            shared
                .memberships
                .contains(&bifrost_types::MembershipScope::Owner(owner)),
            "a shared folder's item must also carry its owning mailbox",
        );
        assert_eq!(shared.memberships.len(), 2);
    }

    // Without CONDSTORE there is no per-message version stamp, so the
    // fingerprint has to fall back to `Unavailable` and let the
    // size + flags_hash pair carry the diff.
    #[test]
    fn inventory_entry_without_modseq_reports_an_unavailable_server_version() {
        let fetch = FetchResponse {
            flags: Some(Vec::new()),
            uid: Some(1),
            ..Default::default()
        };
        let entry = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            fetch,
            None,
        )
        .unwrap();
        assert_eq!(entry.fingerprint.server_version, ServerVersion::Unavailable);
        assert_eq!(entry.fingerprint.size, None);
    }

    #[test]
    fn inventory_entry_prefers_objectid_threadid_over_the_gmail_one() {
        let both = FetchResponse {
            flags: Some(Vec::new()),
            uid: Some(1),
            thread_id: Some(
                crate::types::validated::ObjectId::new("T-objectid".to_owned())
                    .expect("valid objectid"),
            ),
            gmail_thread_id: Some(crate::types::GmailThreadId::new(1234)),
            ..Default::default()
        };
        let entry = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            both,
            None,
        )
        .unwrap();
        assert_eq!(
            entry.thread_id,
            crate::account::envelope::encode_server_thread_id(Some("T-objectid"), None)
        );

        let gmail_only = FetchResponse {
            flags: Some(Vec::new()),
            uid: Some(1),
            gmail_thread_id: Some(crate::types::GmailThreadId::new(1234)),
            ..Default::default()
        };
        let entry = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            gmail_only,
            None,
        )
        .unwrap();
        assert_eq!(
            entry.thread_id,
            crate::account::envelope::encode_server_thread_id(
                None,
                Some(crate::types::GmailThreadId::new(1234))
            )
        );
    }

    #[test]
    fn inventory_entry_strips_angle_brackets_from_the_threading_headers() {
        let envelope = crate::types::Envelope {
            message_id: Some("<abc@example.test>".to_owned()),
            in_reply_to: Some("<parent@example.test>".to_owned()),
            ..Default::default()
        };
        let fetch = FetchResponse {
            flags: Some(Vec::new()),
            uid: Some(1),
            envelope: Some(envelope),
            ..Default::default()
        };
        let entry = fetch_to_inventory(
            &folder(),
            crate::types::UidValidity::new(9).expect("valid protocol test value"),
            fetch,
            None,
        )
        .unwrap();
        assert_eq!(entry.message_id.as_deref(), Some("abc@example.test"));
        assert_eq!(entry.in_reply_to.as_deref(), Some("parent@example.test"));
        // IMAP ENVELOPE has no References field, so the list stays empty.
        assert!(entry.references.is_empty());
    }
}
