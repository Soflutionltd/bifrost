use std::collections::BTreeSet;

use bifrost_types::{
    AccountError, Change, ChangeCursor, Checkpoint, CostClass, CursorDescriptor, CursorScope,
    ObjectChange, ObjectChangeKind, PageBoundary, ScopeChange, ScopeChangeKind, SyncEvent,
    SyncStrategy, Warning, WarningKind,
};

use tokio::time::Instant;

use crate::types::{FetchAttr, MailboxName, SelectedMailbox, UidSetExpr};

use super::envelope::UidBaseline;

use super::envelope::{WireView, decode_viewed_cursor, encode_cursor_in, wire_object_id};
use super::{
    BATCH_ITEMS, FolderCursor, ImapAccount, ScopeHandler, UidSet, batch, decode_cursor,
    folder_scope, membership_scope, route_scope, terminated_event,
};

// Admission and advertised cost must agree before any connection is acquired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChangePlan {
    RefuseIncomplete,
    QResync,
    Condstore,
    Basic,
    /// A retained selection's baseline: redeemed inside that selection only.
    Held,
}

impl ChangePlan {
    fn for_cursor(cursor: &FolderCursor, qresync_enabled: bool) -> Self {
        match cursor {
            FolderCursor::QResync {
                baseline: UidBaseline::Legacy(_),
                ..
            } => Self::RefuseIncomplete,
            FolderCursor::QResync { .. } if qresync_enabled => Self::QResync,
            FolderCursor::QResync { .. } | FolderCursor::Condstore { .. } => Self::Condstore,
            FolderCursor::Basic { .. } | FolderCursor::BasicRebase { .. } => Self::Basic,
            FolderCursor::Held { .. } => Self::Held,
        }
    }
}

pub(crate) fn describe_cursor(account: &ImapAccount, cursor: &ChangeCursor) -> CursorDescriptor {
    // A typed scope owned by a sub-account is described by that
    // sub-account; only IMAP folder cursors fall through to the
    // strategy/cost classification below.
    let folder = match route_scope(
        account,
        &cursor.scope,
        bifrost_types::AccountOperation::SyncChanges,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => return sub.describe_cursor(cursor),
        Ok(ScopeHandler::Folder(folder)) => Some(folder),
        Err(_) => None,
    };
    let decoded = decode_cursor(cursor);
    let freshness = folder
        .as_ref()
        .and_then(|folder| account.folders.get(folder))
        .and_then(|entry| entry.last_seen());

    let plan = decoded
        .as_ref()
        .ok()
        .map(|cursor| ChangePlan::for_cursor(cursor, account.qresync_enabled()));
    let (cost_class, strategy) = match plan {
        Some(ChangePlan::QResync) => (CostClass::Cheap, SyncStrategy::QResync),
        Some(ChangePlan::Condstore) => (CostClass::Medium, SyncStrategy::Condstore),
        // A retained selection's poll fetches every UID's flags: no MODSEQ.
        Some(ChangePlan::Basic | ChangePlan::Held) => (CostClass::Expensive, SyncStrategy::Basic),
        Some(ChangePlan::RefuseIncomplete) | None => {
            return CursorDescriptor {
                cost_class: CostClass::Expensive,
                strategy: SyncStrategy::None,
                freshness: None,
            };
        }
    };
    CursorDescriptor {
        cost_class,
        strategy,
        freshness,
    }
}

pub(super) fn defer_changes(account: &ImapAccount, cursor: &ChangeCursor) -> bool {
    if account.shutdown.is_cancelled() {
        return false;
    }
    match route_scope(
        account,
        &cursor.scope,
        bifrost_types::AccountOperation::SyncChanges,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => sub.defer_changes(cursor),
        Ok(ScopeHandler::Folder(folder)) => account.folders.get(&folder).is_some_and(|entry| {
            account.retained.current(&folder, Some(&entry)).is_none()
                // A cursor of another view restarts at once rather than
                // waiting behind retained capacity it will never use.
                && decode_viewed_cursor(cursor)
                    .is_ok_and(|(view, decoded)| in_account_view(account, view, &decoded))
                && account.retained.defer_capacity(&entry)
        }),
        Err(_) => false,
    }
}

/// Whether a decoded cursor may be advanced by this account: a Held cursor is
/// judged by its selection generation later; a wire-epoch cursor only in the
/// view it was minted in (`envelope::WireView`). A historical cursor of
/// unknown view never is.
pub(super) fn in_account_view(
    account: &ImapAccount,
    view: Option<super::envelope::WireView>,
    cursor: &FolderCursor,
) -> bool {
    cursor.held_generation().is_some() || view == Some(account.wire_view())
}

pub(super) fn defer_establishment(account: &ImapAccount, scope: &CursorScope) -> bool {
    if account.shutdown.is_cancelled() {
        return false;
    }
    match route_scope(
        account,
        scope,
        bifrost_types::AccountOperation::EstablishCursor,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => sub.defer_establishment(scope),
        Ok(ScopeHandler::Folder(folder)) => account
            .folders
            .get(&folder)
            .is_some_and(|entry| account.retained.defer_capacity(&entry)),
        Err(_) => false,
    }
}

/// Record the folders the user is viewing, each bound to its registry
/// incarnation now, for retained-slot grant order. Folders the registry
/// does not know and scopes owned by a sub-account are ignored: only the
/// retained-selection owner rations anything by scope.
pub(super) fn set_viewed_scopes(account: &ImapAccount, scopes: &[CursorScope]) {
    let viewed = scopes
        .iter()
        .filter_map(|scope| {
            match route_scope(
                account,
                scope,
                bifrost_types::AccountOperation::EstablishCursor,
            ) {
                Ok(ScopeHandler::Folder(folder)) => account.folders.get(&folder),
                _ => None,
            }
        })
        .collect();
    account.retained.set_viewed(viewed);
}

pub(crate) fn changes_stream(
    account: ImapAccount,
    cursor: ChangeCursor,
) -> bifrost_types::AccountStream<SyncEvent<Change>> {
    // Route first: a typed scope owned by a sub-account delegates the
    // whole changes stream.
    let folder = match route_scope(
        &account,
        &cursor.scope,
        bifrost_types::AccountOperation::SyncChanges,
    ) {
        Ok(ScopeHandler::Delegate(sub)) => return sub.changes_stream(cursor),
        Ok(ScopeHandler::Folder(folder)) => folder,
        Err(error) => {
            return Box::pin(futures::stream::iter([SyncEvent::Terminated(error)]));
        }
    };
    let (tx, rx) = tokio::sync::mpsc::channel(super::STREAM_CAPACITY);
    let task = super::spawn_classed(async move {
        match run_changes(account.clone(), cursor, folder.clone(), tx.clone()).await {
            Ok(()) | Err(ChangeError::ChannelDropped) => {}
            Err(ChangeError::Account(err)) => {
                let _ = tx.send(terminated_event(err)).await;
            }
            Err(ChangeError::Imap(err)) => {
                let error = super::account_error_with(
                    err,
                    super::error::ImapErrorContext::operation(
                        bifrost_types::AccountOperation::SyncChanges,
                    )
                    .with_folder_scope(&folder),
                );
                let _ = tx.send(terminated_event(error)).await;
            }
            Err(ChangeError::UidValidityChanged {
                folder,
                expected,
                actual,
            }) => {
                let _ = tx
                    .send(terminated_event(super::error::uidvalidity_changed(
                        &folder, expected, actual,
                    )))
                    .await;
            }
            Err(ChangeError::ModSeqReset {
                folder,
                previous,
                current,
            }) => {
                let _ = tx
                    .send(terminated_event(super::error::modseq_reset(
                        &folder, previous, current,
                    )))
                    .await;
            }
        }
    });
    // Abort-on-drop, not fire-and-forget: the engine cuts a pending
    // changes poll on every PAUSE and then calls back in on the same
    // account, so a task that outlived its receiver would keep issuing
    // IMAP commands beside its successor while sitting on a pool checkout
    // it only releases at its next failed send. See
    // `guarded_receiver_stream` for why aborting mid-command is safe.
    super::guarded_receiver_stream(rx, task)
}

#[derive(Debug)]
enum ChangeError {
    Account(AccountError),
    Imap(crate::Error),
    UidValidityChanged {
        folder: MailboxName,
        expected: crate::types::UidValidity,
        actual: crate::types::UidValidity,
    },
    ModSeqReset {
        folder: MailboxName,
        previous: crate::types::ModSeq,
        current: Option<crate::types::ModSeq>,
    },
    /// The consumer dropped the output receiver. This is not an error
    /// to escalate: per IMAP plan, dropped output channels stop the
    /// streaming task silently and return without emitting a fatal.
    ChannelDropped,
}

impl From<crate::Error> for ChangeError {
    fn from(value: crate::Error) -> Self {
        Self::Imap(value)
    }
}

impl From<AccountError> for ChangeError {
    fn from(value: AccountError) -> Self {
        Self::Account(value)
    }
}

/// Map a SELECT error for a shared/other-user folder to a scoped
/// `ScopeRevoked` (quarantine just this folder) when it is a permission
/// denial; otherwise return the raw error for the normal mapping. A
/// personal folder (`shared_owner == None`) always returns the raw error.
///
/// The owner is captured before the SELECT is issued, never looked up after
/// it fails: a concurrent mailbox event can remove or replace the entry while
/// the command is in flight, and a lookup afterwards would then lose the
/// shared identity and escalate a withdrawn share account-wide.
fn select_error(
    folder: &MailboxName,
    shared_owner: Option<&bifrost_types::PrincipalId>,
    err: crate::Error,
) -> ChangeError {
    if shared_owner.is_some() {
        return ChangeError::Account(super::error::shared_folder_error(
            err,
            folder,
            shared_owner,
            super::error::ImapErrorContext::operation(bifrost_types::AccountOperation::SyncChanges)
                .with_folder_scope(folder),
        ));
    }
    ChangeError::Imap(err)
}

async fn run_changes(
    account: ImapAccount,
    change_cursor: ChangeCursor,
    folder: super::ImapFolder,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let folder = folder.into_mailbox();
    let (view, cursor) = decode_viewed_cursor(&change_cursor)?;
    // A wire-epoch cursor of another message view (or of the unknown view of
    // a cursor written before views were recorded) holds a baseline of a
    // message set this session may not show: diffing against it would read
    // the other view's messages as removed, or keep a surrogate the RFC 6855
    // Section 7 cache discard owes the user. The folder restarts before any
    // command, and its fresh walk announces the new view's generation, which
    // retires every id of the old one.
    if !in_account_view(&account, view, &cursor) {
        return Err(not_sticky_restart(&folder));
    }
    let plan = ChangePlan::for_cursor(&cursor, account.qresync_enabled());
    // A wire-epoch cursor on a folder that is now retained was minted by an
    // ordinary selection the retained one has replaced: advancing it there
    // would mint ids no selection redeems. The folder re-establishes in its
    // retained selection instead.
    if plan != ChangePlan::Held && plan != ChangePlan::RefuseIncomplete {
        let entry = account.folders.get(&folder);
        if account.retained.current(&folder, entry.as_ref()).is_some() {
            return Err(not_sticky_restart(&folder));
        }
    }
    match plan {
        ChangePlan::Held => match cursor {
            FolderCursor::Held {
                generation,
                uidvalidity,
                known_uids,
                flags,
                undelivered,
            } => {
                let walk = account.begin_walk(&folder);
                let owner = walk.owner();
                run_held(
                    account,
                    walk,
                    HeldBaseline {
                        generation,
                        uidvalidity,
                        known_uids,
                        flags,
                        undelivered,
                    },
                    tx,
                )
                .await
                .map_err(|err| walk_error(&folder, owner.as_ref(), err))
            }
            _ => unreachable!("the Held plan requires a Held cursor"),
        },
        ChangePlan::RefuseIncomplete => Err(super::error::incomplete_uid_baseline(&folder).into()),
        ChangePlan::QResync => match cursor {
            FolderCursor::QResync {
                uidvalidity,
                modseq,
                baseline: UidBaseline::Complete(known_uids),
            } => run_qresync(account, folder, uidvalidity, modseq, known_uids, tx).await,
            _ => Err(super::error::incomplete_uid_baseline(&folder).into()),
        },
        ChangePlan::Condstore => match cursor {
            FolderCursor::QResync {
                uidvalidity,
                modseq,
                baseline: UidBaseline::Complete(known_uids),
            } => {
                // The NON-consuming read, deliberately. This used to take the
                // account-level one-shot first and fall back to this, which could
                // not change a single byte of what this arm emits - both return the
                // same `Option<String>` - while spending the one-shot so
                // `run_inventory`, the only place it does real work, found it
                // already gone. Since the stream is channel-backed by a spawned
                // task that outlives a dropped receiver, and the engine now drops a
                // pending changes stream on every PAUSE rather than only at
                // teardown, that take could burn the account-level warning without
                // anyone ever receiving it.
                let reason = account.qresync_negotiation_reason().unwrap_or_else(|| {
                    super::QresyncRefusal::SessionDowngraded.reason().to_owned()
                });
                send_strategy_downgrade(
                    &tx,
                    SyncStrategy::QResync,
                    SyncStrategy::Condstore,
                    &reason,
                )
                .await?;
                run_condstore_with_baseline(
                    account,
                    folder,
                    FolderCursor::Condstore {
                        uidvalidity,
                        modseq,
                        known_uids,
                    },
                    tx,
                )
                .await
            }
            FolderCursor::Condstore { .. } => run_condstore(account, folder, cursor, tx).await,
            _ => unreachable!("CONDSTORE plan requires a modseq cursor"),
        },
        ChangePlan::Basic => run_basic(account, folder, cursor, tx).await,
    }
}

/// Classify a walk's raw IMAP failure with the owner captured when the walk
/// began. Looking the owner up again at the stream boundary would lose a
/// share deleted mid-walk and escalate its permission denial account-wide.
/// Already-classified errors pass through untouched, so a retry that began
/// its own walk keeps its own owner.
fn walk_error(
    folder: &MailboxName,
    owner: Option<&bifrost_types::PrincipalId>,
    err: ChangeError,
) -> ChangeError {
    match err {
        ChangeError::Imap(err) => ChangeError::Account(super::error::folder_error(
            err,
            folder,
            owner,
            super::error::ImapErrorContext::operation(bifrost_types::AccountOperation::SyncChanges),
        )),
        other => other,
    }
}

async fn run_qresync(
    account: ImapAccount,
    folder: MailboxName,
    expected_uidvalidity: crate::types::UidValidity,
    modseq: crate::types::ModSeq,
    known_uids: UidSet,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let walk = account.begin_walk(&folder);
    let owner = walk.owner();
    run_qresync_walk(account, walk, expected_uidvalidity, modseq, known_uids, tx)
        .await
        .map_err(|err| walk_error(&folder, owner.as_ref(), err))
}

async fn run_qresync_walk(
    account: ImapAccount,
    walk: super::FolderWalk,
    expected_uidvalidity: crate::types::UidValidity,
    modseq: crate::types::ModSeq,
    known_uids: UidSet,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let folder = walk.name.clone();
    let view = account.wire_view();
    // The caller must extract Complete before dispatch; legacy baselines never
    // reach this path. Enterprise users need re-inventory, not missed removals.
    let cursor = FolderCursor::QResync {
        uidvalidity: expected_uidvalidity,
        modseq,
        baseline: UidBaseline::Complete(known_uids.clone()),
    };
    let shared_owner = walk.owner();
    let mut conn = account.checkout_for_folder(&folder).await?;
    let mut previous_bytes_in = conn.connection().bytes_in();
    let flag_checks = account
        .wakes
        .take_flag_checks(&folder, expected_uidvalidity.get());
    let before_select = Instant::now();
    let selected = match account
        .select_walk(&mut conn, &walk, super::SelectPurpose::Sync(&cursor))
        .await
    {
        Ok(selected) => selected,
        Err(err) if should_disable_qresync(&err) => {
            // The retry takes its own checks before its own SELECT.
            drop(flag_checks);
            if should_discard_conn_after_qresync_error(&err) {
                conn.discard();
            }
            // A parse failure keeps its precise diagnostic; a missing
            // QRESYNC / ENABLE capability is the generic session downgrade.
            let refusal = if matches!(
                err,
                crate::Error::Provider(crate::error::ProviderFailure::Parse(_))
            ) {
                super::QresyncRefusal::SelectParseFailed
            } else {
                super::QresyncRefusal::SessionDowngraded
            };
            account.disable_qresync_for_session(refusal);
            send_strategy_downgrade(
                &tx,
                SyncStrategy::QResync,
                SyncStrategy::Condstore,
                refusal.reason(),
            )
            .await?;
            // Release the checkout before the retry:
            // run_condstore_with_baseline re-enters checkout_for_folder, and
            // holding this member across that call deadlocks once no other
            // session is free (always at pool_cap == 1) and needlessly dials
            // a second connection otherwise.
            drop(conn);
            return run_condstore_with_baseline(
                account,
                folder,
                FolderCursor::Condstore {
                    uidvalidity: expected_uidvalidity,
                    modseq,
                    known_uids,
                },
                tx,
            )
            .await;
        }
        Err(err) => return Err(select_error(&folder, shared_owner.as_ref(), err)),
    };
    let uidvalidity = selected_uidvalidity(&selected.mailbox)?;
    validate_uidvalidity(&folder, expected_uidvalidity, uidvalidity)?;
    refuse_not_sticky(&folder, &selected.mailbox)?;
    if selected.mailbox.modseq().is_none() {
        send_strategy_downgrade(
            &tx,
            SyncStrategy::QResync,
            SyncStrategy::Basic,
            "selected mailbox has no persistent mod-sequences",
        )
        .await?;
        return run_basic_from_selected(
            account,
            walk,
            BasicBaseline {
                known_uids,
                flag_checks,
            },
            SelectedMailboxObservation {
                mailbox: selected.mailbox,
                before_select,
            },
            conn,
            tx,
            &mut previous_bytes_in,
        )
        .await;
    }
    validate_modseq_not_reset(&folder, modseq, selected.mailbox.modseq())?;
    // The replay's rows may be a previous selection's when no `[CLOSED]`
    // delimited them (a server breaking RFC 7162 Section 3.2.11's promise):
    // consuming them could add a foreign UID to the live set. The validated
    // selection still answers CHANGEDSINCE from the incoming cursor, so the
    // pass continues as CONDSTORE on it, which reads every change above
    // that cursor and its membership from SEARCH.
    // The SELECT did not use QRESYNC: the account policy was withdrawn
    // between the gate above and building the SELECT, or this member does
    // not have QRESYNC enabled (its dial-time ENABLE was refused or not
    // confirmed). The checkout is validated and selected either way, so the
    // run continues as CONDSTORE on it. The policy is NOT withdrawn for a
    // member's shortfall: the server can do QRESYNC on other members.
    let reason = match selected.qresync {
        crate::types::QresyncOutcome::Used if selected.mailbox.changes_ambiguous => {
            Some("QRESYNC replay was not delimited from the previous selection")
        }
        crate::types::QresyncOutcome::Used => None,
        crate::types::QresyncOutcome::NotRequested => {
            Some(super::QresyncRefusal::SessionDowngraded.reason())
        }
        _ => Some(super::QresyncRefusal::EnableNotConfirmed.reason()),
    };
    if let Some(reason) = reason {
        send_strategy_downgrade(&tx, SyncStrategy::QResync, SyncStrategy::Condstore, reason)
            .await?;
        return run_condstore_from_selected(
            account,
            walk,
            SelectedBaseline {
                uidvalidity,
                modseq,
                known_uids,
                selected: SelectedMailboxObservation {
                    mailbox: selected.mailbox,
                    before_select,
                },
            },
            conn,
            tx,
            &mut previous_bytes_in,
            flag_checks,
        )
        .await;
    }
    let mut live_uids = known_uids.clone();
    let mut fetch_change_seen = BTreeSet::new();
    let mut removed_seen = BTreeSet::new();
    let mut changes = Vec::with_capacity(BATCH_ITEMS);
    for range in selected.mailbox.vanished.clone() {
        walk.clear_modseq_ranges(uidvalidity, &[range]);
        let removed = live_uids.remove_range(range);
        for uid in removed.iter() {
            if removed_seen.insert(uid) {
                changes.push(removed_change(&folder, view, uidvalidity, uid));
            }
            if changes.len() >= BATCH_ITEMS {
                flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
            }
        }
    }
    for fetch in selected.mailbox.changed_messages.clone() {
        if let (Some(uid), Some(modseq)) = (fetch.uid, fetch.mod_seq) {
            walk.record_modseq(uidvalidity, uid, modseq)?;
        }
        record_fetch_change(
            &folder,
            view,
            uidvalidity,
            fetch.uid,
            &mut live_uids,
            &mut fetch_change_seen,
            &mut removed_seen,
            &mut changes,
        );
        if changes.len() >= BATCH_ITEMS {
            flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
        }
    }
    // With known UIDs supplied, SELECT need only report changes to that
    // set (RFC 7162 Section 3.2.5.1). Arrivals can appear only in EXISTS.
    // Reconcile membership when SELECT has not accounted for that count;
    // do not repeat the all-UID CHANGEDSINCE/VANISHED flags fetch.
    let live_set = if usize::try_from(selected.mailbox.exists).ok() != Some(live_uids.uid_count()) {
        let current = UidSet::from_numbers(search_all(&account, conn.connection()).await?);
        let diff = live_uids.diff(&current);
        for uid in diff.added {
            changes.push(added_change(&folder, view, uidvalidity, uid));
            flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
        }
        for uid in diff.removed {
            walk.clear_modseqs(uidvalidity, &[uid]);
            changes.push(removed_change(&folder, view, uidvalidity, uid));
            flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
        }
        current
    } else {
        live_uids
    };
    // Keep SELECT's MODSEQ: changes concurrent with SEARCH must still be
    // eligible for the next poll. A failed SEARCH never advances the cursor.
    let complete =
        warn_if_uid_count_mismatch(&tx, &folder, selected.mailbox.exists, live_set.uid_count())
            .await?;
    let covered = covered_checks(&flag_checks, &fetch_change_seen, &live_set);
    let complete = complete && covered.len() == flag_checks.uids().len();
    let next = account.cursor_from_select(&selected.mailbox, Some(live_set))?;
    let bytes_in = super::measured_bytes_in(conn.connection(), &mut previous_bytes_in);
    finish_changes(
        walk,
        view,
        next,
        changes,
        tx,
        bytes_in,
        complete.then_some(before_select),
    )
    .await?;
    flag_checks.spend_covered(|uid| covered.contains(&uid));
    Ok(())
}

async fn run_condstore(
    account: ImapAccount,
    folder: MailboxName,
    cursor: FolderCursor,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    run_condstore_with_baseline(account, folder, cursor, tx).await
}

async fn run_condstore_with_baseline(
    account: ImapAccount,
    folder: MailboxName,
    cursor: FolderCursor,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    // A fresh walk: the QRESYNC fallback released its checkout and issues a
    // new SELECT, so its effects belong to whatever incarnation that SELECT
    // begins on.
    let walk = account.begin_walk(&folder);
    let owner = walk.owner();
    run_condstore_walk(account, walk, cursor, tx)
        .await
        .map_err(|err| walk_error(&folder, owner.as_ref(), err))
}

async fn run_condstore_walk(
    account: ImapAccount,
    walk: super::FolderWalk,
    cursor: FolderCursor,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let folder = walk.name.clone();
    let FolderCursor::Condstore {
        modseq, known_uids, ..
    } = cursor.clone()
    else {
        return Ok(());
    };
    let shared_owner = walk.owner();
    let mut conn = account.checkout_for_folder(&folder).await?;
    let mut previous_bytes_in = conn.connection().bytes_in();
    let flag_checks = account
        .wakes
        .take_flag_checks(&folder, cursor.uidvalidity().get());
    let before_select = Instant::now();
    let selected = account
        .select_walk(&mut conn, &walk, super::SelectPurpose::Sync(&cursor))
        .await
        .map_err(|err| select_error(&folder, shared_owner.as_ref(), err))?;
    let uidvalidity = selected_uidvalidity(&selected.mailbox)?;
    validate_uidvalidity(&folder, cursor.uidvalidity(), uidvalidity)?;
    refuse_not_sticky(&folder, &selected.mailbox)?;
    if selected.mailbox.modseq().is_none() {
        send_strategy_downgrade(
            &tx,
            SyncStrategy::Condstore,
            SyncStrategy::Basic,
            "selected mailbox has no persistent mod-sequences",
        )
        .await?;
        return run_basic_from_selected(
            account,
            walk,
            BasicBaseline {
                known_uids,
                flag_checks,
            },
            SelectedMailboxObservation {
                mailbox: selected.mailbox,
                before_select,
            },
            conn,
            tx,
            &mut previous_bytes_in,
        )
        .await;
    }
    validate_modseq_not_reset(&folder, modseq, selected.mailbox.modseq())?;
    run_condstore_from_selected(
        account,
        walk,
        SelectedBaseline {
            uidvalidity,
            modseq,
            known_uids,
            selected: SelectedMailboxObservation {
                mailbox: selected.mailbox,
                before_select,
            },
        },
        conn,
        tx,
        &mut previous_bytes_in,
        flag_checks,
    )
    .await
}

/// The taken flag checks a MODSEQ pass covered: a UID it reported as
/// `Updated`, or one its final live set no longer holds (removed, so the
/// check names nothing).
fn covered_checks(
    checks: &super::wakes::FlagChecks,
    reported: &BTreeSet<u32>,
    live: &UidSet,
) -> BTreeSet<u32> {
    checks
        .uids()
        .iter()
        .copied()
        .filter(|uid| reported.contains(uid) || !live.contains(*uid))
        .collect()
}

/// A SELECT already made and validated for an incremental run: UIDVALIDITY
/// matched the cursor, the mailbox has persistent mod-sequences, and its
/// HIGHESTMODSEQ did not go backwards.
struct SelectedMailboxObservation {
    mailbox: SelectedMailbox,
    before_select: Instant,
}

struct SelectedBaseline {
    uidvalidity: crate::types::UidValidity,
    modseq: crate::types::ModSeq,
    known_uids: UidSet,
    selected: SelectedMailboxObservation,
}

/// The CONDSTORE diff on a checkout that has already selected and validated
/// the folder: `CHANGEDSINCE` for updates, a UID SEARCH ALL snapshot diffed
/// against the complete baseline for arrivals and expunges.
///
/// Takes the checkout instead of acquiring one, so a QRESYNC run whose own
/// SELECT could not use QRESYNC continues on the member it already holds
/// rather than re-entering the pool (which deadlocks at `data_cap == 1` and
/// may land on a different member).
///
/// The next cursor is minted by `cursor_from_select`, the same policy-based
/// rule inventory uses: QResync while the account's policy allows it, else
/// Condstore. A CONDSTORE run therefore never demotes a folder for good; a
/// member that could not do QRESYNC this time does not decide the strategy of
/// the next run. The MODSEQ is the SELECT's HIGHESTMODSEQ, never a later
/// value, so no flag change is skipped.
async fn run_condstore_from_selected(
    account: ImapAccount,
    walk: super::FolderWalk,
    baseline: SelectedBaseline,
    conn: super::PooledConn,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
    previous_bytes_in: &mut u64,
    flag_checks: super::wakes::FlagChecks,
) -> Result<(), ChangeError> {
    let folder = walk.name.clone();
    let view = account.wire_view();
    let SelectedBaseline {
        uidvalidity,
        modseq,
        known_uids,
        selected:
            SelectedMailboxObservation {
                mailbox: selected,
                before_select,
            },
    } = baseline;
    let all_uids = UidSetExpr::all();
    let (mut fetch_rx, fetch_fut) = conn.connection().uid_fetch_changed_since_stream(
        all_uids.as_sequence_set(),
        &[FetchAttr::Uid, FetchAttr::Flags, FetchAttr::ModSeq],
        modseq,
        account.command_timeout(),
    )?;
    tokio::pin!(fetch_fut);
    let mut changes = Vec::with_capacity(BATCH_ITEMS);
    let mut updated = BTreeSet::new();
    let mut fetch_result = None;
    loop {
        tokio::select! {
            result = &mut fetch_fut, if fetch_result.is_none() => {
                fetch_result = Some(result);
            }
            item = fetch_rx.recv() => {
                let Some(item) = item else {
                    match fetch_result.take() {
                        Some(result) => result?,
                        None => (&mut fetch_fut).await?,
                    }
                    break;
                };
                let fetch = item?;
                if let Some(uid) = fetch.uid {
                    if let Some(modseq) = fetch.mod_seq {
                        walk.record_modseq(uidvalidity, uid, modseq)?;
                    }
                    // CHANGEDSINCE also returns arrivals. Only a UID in the
                    // complete prior baseline is an update; the live snapshot
                    // diff below owns additions. A UID is announced once per
                    // pass, across flushed pages: an unsolicited FETCH for a
                    // UID the CHANGEDSINCE answer also names is a second row,
                    // and `Updated` carries no data a second copy could add.
                    // Every row still records its MODSEQ above.
                    if known_uids.contains(uid) && updated.insert(uid) {
                        changes.push(updated_change(&folder, view, uidvalidity, uid));
                        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
                    }
                }
            }
        }
    }
    let live_set = UidSet::from_numbers(search_all(&account, conn.connection()).await?);
    let complete =
        warn_if_uid_count_mismatch(&tx, &folder, selected.exists, live_set.uid_count()).await?;
    let diff = known_uids.diff(&live_set);
    for uid in diff.added {
        changes.push(added_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    for uid in diff.removed {
        walk.clear_modseqs(uidvalidity, &[uid]);
        changes.push(removed_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    let covered = covered_checks(&flag_checks, &updated, &live_set);
    // A taken flag check that was neither replayed nor removed still owes
    // an observation, so this pass can advance without certifying catch-up.
    let complete = complete && covered.len() == flag_checks.uids().len();
    let next = account.cursor_from_select(&selected, Some(live_set))?;
    let bytes_in = super::measured_bytes_in(conn.connection(), previous_bytes_in);
    finish_changes(
        walk,
        view,
        next,
        changes,
        tx,
        bytes_in,
        complete.then_some(before_select),
    )
    .await?;
    flag_checks.spend_covered(|uid| covered.contains(&uid));
    Ok(())
}

async fn run_basic(
    account: ImapAccount,
    folder: MailboxName,
    cursor: FolderCursor,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let walk = account.begin_walk(&folder);
    let owner = walk.owner();
    run_basic_walk(account, walk, cursor, tx)
        .await
        .map_err(|err| walk_error(&folder, owner.as_ref(), err))
}

async fn run_basic_walk(
    account: ImapAccount,
    walk: super::FolderWalk,
    cursor: FolderCursor,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let folder = walk.name.clone();
    let view = account.wire_view();
    let known_uids = cursor.known_uids().clone();
    let cursor_uidnext = match cursor {
        FolderCursor::Basic { uidnext, .. } => uidnext,
        _ => None,
    };
    let shared_owner = walk.owner();
    let mut conn = account.checkout_for_folder(&folder).await?;
    let mut previous_bytes_in = conn.connection().bytes_in();
    let flag_checks = account
        .wakes
        .take_flag_checks(&folder, cursor.uidvalidity().get());
    let before_select = Instant::now();
    let selected = account
        .select_walk(&mut conn, &walk, super::SelectPurpose::Sync(&cursor))
        .await
        .map_err(|err| select_error(&folder, shared_owner.as_ref(), err))?;
    let uidvalidity = selected_uidvalidity(&selected.mailbox)?;
    validate_uidvalidity(&folder, cursor.uidvalidity(), uidvalidity)?;
    refuse_not_sticky(&folder, &selected.mailbox)?;
    // The shortcut infers the live set from unchanged counts. A row the
    // selection provably reported for a UID outside the baseline disproves
    // that inference (the baseline is not the mailbox), so SEARCH decides.
    let uidnext_unchanged = cursor_uidnext.is_some()
        && selected.mailbox.uid_next == cursor_uidnext
        && usize::try_from(selected.mailbox.exists).ok() == Some(known_uids.uid_count())
        && (selected.mailbox.changes_ambiguous
            || selected
                .mailbox
                .changed_messages
                .iter()
                .filter_map(|fetch| fetch.uid)
                .all(|uid| known_uids.contains(uid)));
    let live_set = if uidnext_unchanged {
        known_uids.clone()
    } else {
        UidSet::from_numbers(search_all(&account, conn.connection()).await?)
    };
    let complete =
        warn_if_uid_count_mismatch(&tx, &folder, selected.mailbox.exists, live_set.uid_count())
            .await?;
    let diff = known_uids.diff(&live_set);
    let mut changes = Vec::with_capacity(BATCH_ITEMS);
    let mut announced = BTreeSet::new();
    for change in basic_select_row_changes(
        &walk,
        view,
        uidvalidity,
        &selected.mailbox,
        &known_uids,
        &live_set,
        &mut announced,
    )? {
        changes.push(change);
        flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
    }
    for change in flag_check_changes(
        &folder,
        view,
        uidvalidity,
        &flag_checks,
        &known_uids,
        &live_set,
        &mut announced,
    ) {
        changes.push(change);
        flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
    }
    if matches!(cursor, FolderCursor::BasicRebase { .. }) {
        for uid in known_uids.iter() {
            if live_set.contains(uid) && announced.insert(uid) {
                changes.push(updated_change(&folder, view, uidvalidity, uid));
                flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
            }
        }
    }
    for uid in diff.added {
        changes.push(added_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
    }
    for uid in diff.removed {
        walk.clear_modseqs(uidvalidity, &[uid]);
        changes.push(removed_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), &mut previous_bytes_in).await?;
    }
    let next = FolderCursor::Basic {
        uidvalidity,
        uidnext: selected.mailbox.uid_next,
        known_uids: live_set,
    };
    let bytes_in = super::measured_bytes_in(conn.connection(), &mut previous_bytes_in);
    finish_changes(
        walk,
        view,
        next,
        changes,
        tx,
        bytes_in,
        complete.then_some(before_select),
    )
    .await?;
    flag_checks.spend();
    Ok(())
}

/// `Updated` for the pending flag checks of a Basic pass (`wakes.rs`): another
/// client changed these UIDs' flags, which a pass without CONDSTORE cannot see
/// otherwise. Only a UID in both the baseline and the live set is reported; any
/// other is dropped silently. Unlike a SELECT row, a check is a hint recorded
/// earlier, so a UID it no longer finds (expunged since, or new and reported
/// `Added` by the diff) is no contradiction and never invalidates the cursor.
fn flag_check_changes(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    checks: &super::wakes::FlagChecks,
    known_uids: &UidSet,
    live_uids: &UidSet,
    announced: &mut BTreeSet<u32>,
) -> Vec<Change> {
    checks
        .uids()
        .iter()
        .copied()
        .filter(|uid| known_uids.contains(*uid) && live_uids.contains(*uid))
        .filter(|uid| announced.insert(*uid))
        .map(|uid| updated_change(folder, view, uidvalidity, uid))
        .collect()
}

/// What a downgraded pass carries into its Basic diff: the cursor's complete
/// baseline and the flag checks it took before its SELECT.
struct BasicBaseline {
    known_uids: UidSet,
    flag_checks: super::wakes::FlagChecks,
}

async fn run_basic_from_selected(
    account: ImapAccount,
    walk: super::FolderWalk,
    baseline: BasicBaseline,
    selection: SelectedMailboxObservation,
    conn: super::PooledConn,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
    previous_bytes_in: &mut u64,
) -> Result<(), ChangeError> {
    let BasicBaseline {
        known_uids,
        flag_checks,
    } = baseline;
    let SelectedMailboxObservation {
        mailbox: selected,
        before_select,
    } = selection;
    let folder = walk.name.clone();
    let view = account.wire_view();
    let uidvalidity = selected_uidvalidity(&selected)?;
    let live = search_all(&account, conn.connection()).await?;
    let live_set = UidSet::from_numbers(live);
    let complete =
        warn_if_uid_count_mismatch(&tx, &folder, selected.exists, live_set.uid_count()).await?;
    let diff = known_uids.diff(&live_set);
    let mut changes = Vec::with_capacity(BATCH_ITEMS);
    let mut announced = BTreeSet::new();
    for change in basic_select_row_changes(
        &walk,
        view,
        uidvalidity,
        &selected,
        &known_uids,
        &live_set,
        &mut announced,
    )? {
        changes.push(change);
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    for change in flag_check_changes(
        &folder,
        view,
        uidvalidity,
        &flag_checks,
        &known_uids,
        &live_set,
        &mut announced,
    ) {
        changes.push(change);
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    for uid in diff.added {
        changes.push(added_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    for uid in diff.removed {
        walk.clear_modseqs(uidvalidity, &[uid]);
        changes.push(removed_change(&folder, view, uidvalidity, uid));
        flush_page(&tx, &mut changes, conn.connection(), previous_bytes_in).await?;
    }
    let next = FolderCursor::Basic {
        uidvalidity,
        uidnext: selected.uid_next,
        known_uids: live_set,
    };
    let bytes_in = super::measured_bytes_in(conn.connection(), previous_bytes_in);
    finish_changes(
        walk,
        view,
        next,
        changes,
        tx,
        bytes_in,
        complete.then_some(before_select),
    )
    .await?;
    flag_checks.spend();
    Ok(())
}

async fn search_all(
    account: &ImapAccount,
    conn: &crate::ImapConnection,
) -> Result<Vec<u32>, crate::Error> {
    conn.uid_search("ALL", account.command_timeout())
        .await?
        .into_membership()
}

/// A run whose residual is empty ends on `[Page, Page]` with no `Final` batch
/// at all - the `changes.is_empty()` guard below skips it. That is accepted,
/// the terminal checkpoint is enough. The conservative frontier is sampled
/// before EXAMINE, whose epoch and membership the completed pass validates.
/// MODSEQ strategies also replay through the selection watermark. The retained
/// selection path has no sticky UIDVALIDITY baseline to certify.
async fn finish_changes(
    walk: super::FolderWalk,
    view: WireView,
    cursor: FolderCursor,
    changes: Vec<Change>,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
    bytes_in: u64,
    covered_through: Option<Instant>,
) -> Result<(), ChangeError> {
    let checkpoint = Some(Checkpoint::Change(encode_cursor_in(
        folder_scope(&walk.name),
        Some(view),
        &cursor,
    )));
    if !changes.is_empty() {
        tx.send(batch(
            changes,
            PageBoundary::Final,
            checkpoint.clone(),
            bytes_in,
        ))
        .await
        .map_err(|_| ChangeError::ChannelDropped)?;
    }
    let terminal = match covered_through {
        Some(instant) => SyncEvent::CaughtUp {
            checkpoint,
            frontier: bifrost_types::LiveFrontier::new(instant),
        },
        None => SyncEvent::Done(checkpoint),
    };
    tx.send(terminal)
        .await
        .map_err(|_| ChangeError::ChannelDropped)?;
    // The in-memory cursor is a hint for inventory partition planning (SELECT
    // builds its QRESYNC parameters from the consumer's cursor, not this
    // one). Do not advance it if this changes stream could not enqueue its
    // terminal checkpoint; the engine's durable cursor still belongs to the
    // consumer. It lands on the walk's own entry, never a fresh lookup.
    walk.set_cursor(cursor);
    Ok(())
}

/// The at-most-`BATCH_ITEMS`-per-page guarantee holds by convention, not by
/// construction. QRESYNC, CONDSTORE, and both Basic paths call this helper
/// after adding changes; a new emission loop must keep doing so because the
/// event types do not enforce a page-size limit.
///
/// Consolidating the three behind a `Strategy` trait was proposed and rejected:
/// QRESYNC handles its SELECT-parse downgrade and discards the suspect
/// connection, CONDSTORE has a fallible bounded FETCH stream but no VANISHED
/// lane, and Basic has no change-source stream at all. A shared runner would
/// end up owning strategy-specific wire policy. The consolidation was taken
/// at this narrower seam instead, which is the part that is genuinely common.
async fn flush_page(
    tx: &tokio::sync::mpsc::Sender<SyncEvent<Change>>,
    changes: &mut Vec<Change>,
    connection: &crate::ImapConnection,
    previous_bytes_in: &mut u64,
) -> Result<(), ChangeError> {
    if changes.len() < BATCH_ITEMS {
        return Ok(());
    }
    let bytes_in = super::measured_bytes_in(connection, previous_bytes_in);
    tx.send(batch(
        std::mem::take(changes),
        PageBoundary::Page,
        None,
        bytes_in,
    ))
    .await
    .map_err(|_| ChangeError::ChannelDropped)
}

/// A non-conformant server may name the same UID in both VANISHED and FETCH.
/// While both are still buffered this retracts the removal into a single
/// update, but once the `Removed` has ESCAPED in a flushed page it cannot be
/// retracted, and the UID re-`Add`s instead.
///
/// That remove-then-re-add pair is deliberate and is not suppressed. It is a
/// coherent sequence for the consumer - the object left and came back - and the
/// alternative would be rewriting history a page after it was published, which
/// the stream has no mechanism for and no right to do. Accepted, not open.
#[allow(clippy::too_many_arguments)]
fn record_fetch_change(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: Option<u32>,
    live_uids: &mut UidSet,
    fetch_change_seen: &mut BTreeSet<u32>,
    removed_seen: &mut BTreeSet<u32>,
    changes: &mut Vec<Change>,
) {
    let Some(uid) = uid else {
        return;
    };
    if !fetch_change_seen.insert(uid) {
        return;
    }
    if removed_seen.remove(&uid) {
        let removed_was_buffered =
            remove_buffered_removed_change(folder, view, uidvalidity, uid, changes);
        live_uids.insert(uid);
        if removed_was_buffered {
            changes.push(updated_change(folder, view, uidvalidity, uid));
        } else {
            changes.push(added_change(folder, view, uidvalidity, uid));
        }
        return;
    }
    if live_uids.insert(uid) {
        changes.push(added_change(folder, view, uidvalidity, uid));
    } else {
        changes.push(updated_change(folder, view, uidvalidity, uid));
    }
}

fn remove_buffered_removed_change(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
    changes: &mut Vec<Change>,
) -> bool {
    let id = wire_object_id(
        folder,
        view,
        uidvalidity,
        crate::types::Uid::new(uid).expect("wire UID is nonzero"),
    );
    let Some(index) = changes.iter().rposition(|change| {
        matches!(
            change,
            Change::ScopeChange(ScopeChange {
                id: change_id,
                kind: ScopeChangeKind::Removed,
                ..
            }) if change_id == &id
        )
    }) else {
        return false;
    };
    changes.remove(index);
    true
}

fn added_change(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
) -> Change {
    Change::ScopeChange(ScopeChange {
        id: wire_object_id(
            folder,
            view,
            uidvalidity,
            crate::types::Uid::new(uid).expect("wire UID is nonzero"),
        ),
        membership: membership_scope(folder),
        kind: ScopeChangeKind::Added,
    })
}

fn removed_change(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
) -> Change {
    Change::ScopeChange(ScopeChange {
        id: wire_object_id(
            folder,
            view,
            uidvalidity,
            crate::types::Uid::new(uid).expect("wire UID is nonzero"),
        ),
        membership: membership_scope(folder),
        kind: ScopeChangeKind::Removed,
    })
}

fn updated_change(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
) -> Change {
    Change::ObjectChange(ObjectChange {
        id: wire_object_id(
            folder,
            view,
            uidvalidity,
            crate::types::Uid::new(uid).expect("wire UID is nonzero"),
        ),
        kind: ObjectChangeKind::Updated,
    })
}

/// `Updated` for a Basic run's SELECT FETCH rows, with membership decided by
/// the live set (SEARCH's answer, or the baseline when the shortcut held and
/// no provable row disproved it).
///
/// A UID in both the baseline and the live set is a genuine `Updated`. Any
/// other UID gets nothing here: a live UID outside the baseline is an arrival
/// the diff reports `Added` (RFC 7162 Section 3.2.5 replays new messages too,
/// the common case just after a downgrade out of QRESYNC/CONDSTORE), and
/// announcing `Updated` for an object the consumer has no membership record
/// of is the hazard the CONDSTORE path guards; a baseline UID gone from the
/// live set is the diff's `Removed`, which an `Updated` beside it would only
/// contradict; and a UID in neither set arrived and was expunged before the
/// SEARCH (or the baseline missed a message that is gone), which needs no
/// change. None of these invalidates the cursor any more: two valid
/// observations at different moments are not a contradiction.
///
/// A MODSEQ is recorded only for a live UID of a row the selection provably
/// reported. Rows the selection could not delimit from a previous mailbox
/// (`SelectedMailbox::changes_ambiguous`) are hints like a pending flag
/// check: they count only when they carry FLAGS, and record nothing.
///
/// On Basic servers, SELECT's changed-message FETCH responses are only
/// opportunistic hints. Without CONDSTORE there is no reliable way to detect
/// flag changes for every existing UID without fetching the full mailbox.
///
/// `announced` holds the UIDs this pass already reported `Updated`: SELECT
/// may carry two FETCH rows for one message, and like the CONDSTORE lane a
/// pass announces each UID once.
fn basic_select_row_changes(
    walk: &super::FolderWalk,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    selected: &SelectedMailbox,
    known_uids: &UidSet,
    live_uids: &UidSet,
    announced: &mut BTreeSet<u32>,
) -> Result<Vec<Change>, ChangeError> {
    let (updated, modseqs) = classify_basic_select_rows(selected, known_uids, live_uids, announced);
    for (uid, modseq) in modseqs {
        walk.record_modseq(uidvalidity, uid, modseq)?;
    }
    Ok(updated
        .into_iter()
        .map(|uid| updated_change(&walk.name, view, uidvalidity, uid))
        .collect())
}

/// The UIDs a Basic run's SELECT rows announce `Updated`, and the MODSEQs it
/// may record, per [`basic_select_row_changes`].
fn classify_basic_select_rows(
    selected: &SelectedMailbox,
    known_uids: &UidSet,
    live_uids: &UidSet,
    announced: &mut BTreeSet<u32>,
) -> (Vec<u32>, Vec<(u32, crate::types::ModSeqValzer)>) {
    let mut updated = Vec::new();
    let mut modseqs = Vec::new();
    for fetch in &selected.changed_messages {
        let Some(uid) = fetch.uid else {
            continue;
        };
        if selected.changes_ambiguous {
            if fetch.flags.is_none() {
                continue;
            }
        } else if let Some(modseq) = fetch.mod_seq
            && live_uids.contains(uid)
        {
            modseqs.push((uid, modseq));
        }
        if known_uids.contains(uid) && live_uids.contains(uid) && announced.insert(uid) {
            updated.push(uid);
        }
    }
    (updated, modseqs)
}

fn validate_uidvalidity(
    folder: &MailboxName,
    expected: crate::types::UidValidity,
    actual: crate::types::UidValidity,
) -> Result<(), ChangeError> {
    if expected == actual {
        return Ok(());
    }
    Err(ChangeError::UidValidityChanged {
        folder: folder.clone(),
        expected,
        actual,
    })
}

/// A wire-epoch cursor continues only on a selection whose UIDs are sticky.
/// A selection reporting UIDNOTSTICKY may have renumbered the mailbox even
/// under an equal UIDVALIDITY (a timestamp-epoch store reselected within one
/// clock second), so a delta computed against the cursor's UIDs could name
/// the wrong messages. The folder restarts instead, which retains it when a
/// slot is free.
fn refuse_not_sticky(folder: &MailboxName, selected: &SelectedMailbox) -> Result<(), ChangeError> {
    if selected.uid_not_sticky {
        return Err(not_sticky_restart(folder));
    }
    Ok(())
}

/// The stale-generation failure (`CursorInvalid`, `RestartScope`) a changes
/// poll reports when its cursor's selection is gone or cannot be trusted.
fn not_sticky_restart(folder: &MailboxName) -> ChangeError {
    ChangeError::Account(super::error::uidvalidity_changed_error(
        bifrost_types::AccountOperation::SyncChanges,
        folder,
    ))
}

/// A retained selection's baseline, decoded from a Held cursor.
struct HeldBaseline {
    generation: super::envelope::HeldGeneration,
    uidvalidity: crate::types::UidValidity,
    known_uids: UidSet,
    flags: std::collections::BTreeMap<u32, Vec<String>>,
    undelivered: UidSet,
}

/// Poll a folder inside the retained selection that minted its cursor.
///
/// No SELECT is sent: the selection is the one the cursor's ids belong to,
/// and only it can redeem them. A cursor whose selection has expired (or
/// a selection that has since reported another UIDVALIDITY) fails with the
/// stale-generation error, and the folder re-establishes in a new one.
///
/// The delta is one reconciliation scan: UID SEARCH ALL for membership, then
/// one UID FETCH of FLAGS for every live UID, compared with the canonical
/// flag set the cursor last delivered. A UID gone from the search is
/// `Removed`; a new UID, or an undelivered one (the walk could not represent
/// it) whose FLAGS now arrive, is `Added`, once; a UID whose flags differ
/// from the last observed, or are observed for the first time, is `Updated`. A live UID the FETCH answers without FLAGS, or does
/// not answer at all, keeps its last delivered state; one expunged between
/// the two commands is removed by the next poll. A failed command emits
/// nothing and installs nothing.
async fn run_held(
    account: ImapAccount,
    walk: super::FolderWalk,
    baseline: HeldBaseline,
    tx: tokio::sync::mpsc::Sender<SyncEvent<Change>>,
) -> Result<(), ChangeError> {
    let folder = walk.name.clone();
    let HeldBaseline {
        generation,
        uidvalidity,
        known_uids,
        flags,
        undelivered,
    } = baseline;
    let Some(lease) = account
        .retained
        .lease(&folder, walk.entry.as_ref(), Some(generation))
        .await
    else {
        return Err(not_sticky_restart(&folder));
    };
    if lease.uidvalidity() != uidvalidity {
        return Err(not_sticky_restart(&folder));
    }
    let conn = super::PooledConn::leased(&account.pool, lease);
    let connection = conn.connection();
    let mut previous_bytes_in = connection.bytes_in();
    let held = generation;
    let live = UidSet::from_numbers(
        super::inventory::search_inventory_uids(connection, account.command_timeout()).await?,
    );
    // The search is the membership authority; the FETCH only supplies flags.
    // A live UID the FETCH does not attribute (no row, or a row without a
    // UID) keeps its last delivered state rather than reading as a removal.
    let mut observed: std::collections::BTreeMap<u32, Option<Vec<String>>> =
        live.iter().map(|uid| (uid, None)).collect();
    // In groups, as the walk fetches them: one operand for a sparse folder's
    // every live UID could outgrow what a server accepts on one line.
    let live_uids: Vec<u32> = live.iter().collect();
    for group in live_uids.chunks(super::inventory::HELD_UIDS_PER_FETCH) {
        let Some(operand) =
            UidSetExpr::from_uids(group.iter().filter_map(|uid| crate::types::Uid::new(*uid)))
        else {
            continue;
        };
        let fetches = connection
            .uid_fetch(
                operand.as_sequence_set(),
                &[FetchAttr::Uid, FetchAttr::Flags],
                account.command_timeout(),
            )
            .await?;
        for fetch in fetches {
            let Some(uid) = fetch.uid.filter(|uid| live.contains(*uid)) else {
                continue;
            };
            let slot = observed.entry(uid).or_insert(None);
            if let Some(flags) = fetch.flags.as_deref() {
                *slot = Some(super::envelope::canonical_flags(flags));
            }
        }
    }
    let mut changes = Vec::with_capacity(BATCH_ITEMS);
    let mut next_flags = std::collections::BTreeMap::new();
    for uid in known_uids.iter() {
        if !observed.contains_key(&uid) {
            changes.push(held_change(
                &folder,
                held,
                uidvalidity,
                uid,
                HeldDelta::Removed,
            ));
            flush_page(&tx, &mut changes, connection, &mut previous_bytes_in).await?;
        }
    }
    let mut next_undelivered = Vec::new();
    for (uid, seen) in &observed {
        let uid = *uid;
        let delivered = flags.get(&uid);
        // Membership is delivered once: a new UID now, a UID the walk could
        // not represent when its FLAGS first arrive. After that only flag
        // changes are news, including the first FLAGS of a UID announced
        // without them.
        let delta = if !known_uids.contains(uid) {
            Some(HeldDelta::Added)
        } else if undelivered.contains(uid) {
            if seen.is_some() {
                Some(HeldDelta::Added)
            } else {
                next_undelivered.push(uid);
                None
            }
        } else {
            match (delivered, seen) {
                (Some(old), Some(new)) if old != new => Some(HeldDelta::Updated),
                (None, Some(_)) => Some(HeldDelta::Updated),
                _ => None,
            }
        };
        match (seen, delivered) {
            (Some(new), _) => {
                next_flags.insert(uid, new.clone());
            }
            (None, Some(old)) => {
                next_flags.insert(uid, old.clone());
            }
            (None, None) => {}
        }
        if let Some(delta) = delta {
            changes.push(held_change(&folder, held, uidvalidity, uid, delta));
            flush_page(&tx, &mut changes, connection, &mut previous_bytes_in).await?;
        }
    }
    let next = FolderCursor::Held {
        generation,
        uidvalidity,
        known_uids: UidSet::from_numbers(observed.keys().copied()),
        flags: next_flags,
        undelivered: UidSet::from_numbers(next_undelivered),
    };
    let bytes_in = super::measured_bytes_in(connection, &mut previous_bytes_in);
    // A Held cursor is written without a view; the account's is passed only
    // because the encoder takes one.
    finish_changes(walk, account.wire_view(), next, changes, tx, bytes_in, None).await
}

#[derive(Clone, Copy)]
enum HeldDelta {
    Added,
    Removed,
    Updated,
}

fn held_change(
    folder: &MailboxName,
    held: super::envelope::HeldGeneration,
    uidvalidity: crate::types::UidValidity,
    uid: u32,
    delta: HeldDelta,
) -> Change {
    let id = super::envelope::held_object_id(
        folder,
        held,
        uidvalidity,
        crate::types::Uid::new(uid).expect("wire UID is nonzero"),
    );
    match delta {
        HeldDelta::Added => Change::ScopeChange(ScopeChange {
            id,
            membership: membership_scope(folder),
            kind: ScopeChangeKind::Added,
        }),
        HeldDelta::Removed => Change::ScopeChange(ScopeChange {
            id,
            membership: membership_scope(folder),
            kind: ScopeChangeKind::Removed,
        }),
        HeldDelta::Updated => Change::ObjectChange(ObjectChange {
            id,
            kind: ObjectChangeKind::Updated,
        }),
    }
}

fn selected_uidvalidity(
    selected: &SelectedMailbox,
) -> Result<crate::types::UidValidity, ChangeError> {
    Ok(super::selected_uidvalidity(selected)?)
}

fn validate_modseq_not_reset(
    folder: &MailboxName,
    previous: crate::types::ModSeq,
    current: Option<crate::types::ModSeq>,
) -> Result<(), ChangeError> {
    if current.is_some_and(|current| current >= previous) {
        return Ok(());
    }
    Err(ChangeError::ModSeqReset {
        folder: folder.clone(),
        previous,
        current,
    })
}

async fn warn_if_uid_count_mismatch<T>(
    tx: &tokio::sync::mpsc::Sender<SyncEvent<T>>,
    folder: &MailboxName,
    expected: u32,
    actual: usize,
) -> Result<bool, ChangeError> {
    if usize::try_from(expected).ok() == Some(actual) {
        return Ok(true);
    }
    tx.send(SyncEvent::Warning(
        Warning::support_only(
            WarningKind::UidCountMismatch { expected, actual },
            format!(
                "IMAP UID count differs from SELECT EXISTS for {}: SELECT EXISTS {}, UID set {}",
                folder.as_str(),
                expected,
                actual,
            ),
        )
        .with_scope(bifrost_types::ErrorScope::Cursor(folder_scope(folder))),
    ))
    .await
    .map_err(|_| ChangeError::ChannelDropped)?;
    Ok(false)
}

async fn send_strategy_downgrade<T>(
    tx: &tokio::sync::mpsc::Sender<SyncEvent<T>>,
    from: SyncStrategy,
    to: SyncStrategy,
    reason: &str,
) -> Result<(), ChangeError> {
    tx.send(SyncEvent::Warning(
        Warning::support_only(WarningKind::StrategyDowngraded, reason)
            .with_strategy_downgrade(match (from, to) {
                (SyncStrategy::QResync, SyncStrategy::Condstore) => {
                    bifrost_types::StrategyDowngrade::QResyncToCondstore
                }
                (SyncStrategy::Condstore, SyncStrategy::Basic) => {
                    bifrost_types::StrategyDowngrade::CondstoreToBasic
                }
                (SyncStrategy::QResync, SyncStrategy::Basic) => {
                    bifrost_types::StrategyDowngrade::QResyncToBasic
                }
                _ => unreachable!("strategy downgrade must name an adjacent fallback"),
            })
            .with_protocol_detail(bifrost_types::DiagnosticText::support_only(format!(
                "{from:?}->{to:?}"
            ))),
    ))
    .await
    .map_err(|_| ChangeError::ChannelDropped)?;
    Ok(())
}

fn should_disable_qresync(err: &crate::Error) -> bool {
    match err {
        crate::Error::Provider(crate::error::ProviderFailure::Parse(_)) => true,
        // "ENABLE" covers select_for_sync's enable() leg on a server that
        // advertises QRESYNC without ENABLE (possible pre-rev2): in this
        // QRESYNC-only context a missing ENABLE means QRESYNC cannot be
        // negotiated, which is a downgrade, not a terminal error.
        // The typed capability decides, never the diagnostic prose: QRESYNC
        // not advertised or not ENABLEd, or an alternatives gate that QRESYNC
        // would have satisfied.
        crate::Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(failure)) => {
            use crate::error::CapabilityFailureReason;
            use crate::types::Capability;
            match (&failure.capability, &failure.reason) {
                (Capability::QResync, _) => true,
                (Capability::Enable, CapabilityFailureReason::NotAdvertised) => true,
                (_, CapabilityFailureReason::Alternatives(alts)) => {
                    alts.contains(&Capability::QResync)
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn should_discard_conn_after_qresync_error(err: &crate::Error) -> bool {
    matches!(
        err,
        crate::Error::Provider(crate::error::ProviderFailure::Parse(_))
    )
}

#[cfg(test)]
mod tests {
    use bifrost_types::{CursorScope, RecoveryClass};

    use super::*;

    #[tokio::test]
    async fn a_failed_done_send_does_not_advance_the_cached_cursor() {
        use bifrost_types::Account;

        let (conn, server) = crate::connection::test_support::driver_pair(
            &crate::connection::test_support::preauth_greeting("IMAP4rev1"),
        )
        .await;
        drop(server);
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let registry = super::super::folder_registry::FolderRegistry::from_list(vec![
            crate::types::MailboxInfo {
                name: folder.clone(),
                ..Default::default()
            },
        ]);
        let mut parts = super::super::test_support::scripted_account_parts(conn, 1);
        parts.folders = std::sync::Arc::new(registry);
        let account = super::super::ImapAccount::new(parts);
        let cursor = FolderCursor::Basic {
            uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
            uidnext: crate::types::Uid::new(2),
            known_uids: UidSet::from_numbers([1]),
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(finish_changes(
            account.begin_walk(&folder),
            WireView::Legacy,
            cursor,
            vec![added_change(
                &folder,
                WireView::Legacy,
                crate::types::UidValidity::new(7).expect("valid protocol test value"),
                1,
            )],
            tx,
            0,
            Some(Instant::now()),
        ));

        let final_page = rx.recv().await.expect("final page queued");
        assert!(matches!(
            final_page,
            SyncEvent::Batch(ref batch) if batch.page_boundary == PageBoundary::Final
        ));
        rx.close();
        assert!(matches!(
            task.await.expect("finish task"),
            Err(ChangeError::ChannelDropped)
        ));
        assert!(
            account
                .folders
                .get(&folder)
                .expect("registered folder")
                .cursor()
                .is_none(),
            "a failed terminal checkpoint send must leave the cached cursor unchanged"
        );
        account.close().await.expect("account cleanup");
    }

    // Construct removal state for the FETCH ordering tests through the same
    // range subtraction used by the stream.
    fn record_removed_change(
        folder: &MailboxName,
        uidvalidity: crate::types::UidValidity,
        uid: u32,
        live_uids: &mut UidSet,
        removed_seen: &mut BTreeSet<u32>,
        changes: &mut Vec<Change>,
    ) {
        let removed = live_uids.remove_range(crate::types::UidRange::single(uid));
        if !removed.is_empty() && removed_seen.insert(uid) {
            changes.push(removed_change(folder, WireView::Legacy, uidvalidity, uid));
        }
    }

    #[test]
    fn uidvalidity_mismatch_requests_scope_restart() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let err = validate_uidvalidity(
            &folder,
            crate::types::UidValidity::new(7).unwrap(),
            crate::types::UidValidity::new(8).unwrap(),
        )
        .expect_err("mismatch should fail");
        let ChangeError::UidValidityChanged {
            folder,
            expected,
            actual,
        } = err
        else {
            panic!("expected uidvalidity change");
        };
        let account_err = crate::account::error::uidvalidity_changed(&folder, expected, actual);
        assert!(matches!(
            account_err.recovery(),
            RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
                CursorScope::Folder(_)
            ))
        ));
    }

    #[test]
    fn modseq_reset_requests_scope_restart() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let err = validate_modseq_not_reset(
            &folder,
            crate::types::ModSeq::new(10).expect("valid protocol test value"),
            Some(crate::types::ModSeq::new(9).expect("valid protocol test value")),
        )
        .expect_err("reset should fail");
        let ChangeError::ModSeqReset {
            folder,
            previous,
            current,
        } = err
        else {
            panic!("expected modseq reset");
        };
        let account_err = crate::account::error::modseq_reset(&folder, previous, current);
        assert!(matches!(
            account_err.recovery(),
            RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
                CursorScope::Folder(_)
            ))
        ));
    }

    #[tokio::test]
    async fn uid_count_mismatch_emits_warning() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<SyncEvent<Change>>(1);

        warn_if_uid_count_mismatch(&tx, &folder, 2, 1)
            .await
            .expect("warning should send");
        let event = rx.recv().await.expect("warning event");
        assert!(matches!(
            event,
            SyncEvent::Warning(Warning {
                kind: WarningKind::UidCountMismatch {
                    expected: 2,
                    actual: 1
                },
                ..
            })
        ));
    }

    #[test]
    fn qresync_record_helpers_deduplicate_select_and_fetch_data() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let mut live_uids = UidSet::from_numbers([1, 2]);
        let mut fetch_seen = BTreeSet::new();
        let mut removed_seen = BTreeSet::new();
        let mut changes = Vec::new();

        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            Some(3),
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );
        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            Some(3),
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );
        record_removed_change(
            &folder,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            2,
            &mut live_uids,
            &mut removed_seen,
            &mut changes,
        );
        record_removed_change(
            &folder,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            2,
            &mut live_uids,
            &mut removed_seen,
            &mut changes,
        );
        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            Some(2),
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );

        assert_eq!(changes.len(), 2);
        assert!(matches!(
            changes[0],
            Change::ScopeChange(ScopeChange {
                kind: ScopeChangeKind::Added,
                ..
            })
        ));
        assert!(matches!(
            changes[1],
            Change::ObjectChange(ObjectChange {
                kind: ObjectChangeKind::Updated,
                ..
            })
        ));
        assert_eq!(live_uids, UidSet::from_numbers([1, 2, 3]));
    }

    // A HIGHESTMODSEQ that merely stayed put is not a reset; only a
    // backwards move (or a mailbox that reports none at all after we had
    // one) invalidates the cursor.
    #[test]
    fn modseq_reset_detection_accepts_equal_and_rejects_absent() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        assert!(
            validate_modseq_not_reset(
                &folder,
                crate::types::ModSeq::new(10).expect("valid protocol test value"),
                Some(crate::types::ModSeq::new(10).expect("valid protocol test value"))
            )
            .is_ok()
        );
        assert!(
            validate_modseq_not_reset(
                &folder,
                crate::types::ModSeq::new(10).expect("valid protocol test value"),
                Some(crate::types::ModSeq::new(11).expect("valid protocol test value"))
            )
            .is_ok()
        );
        assert!(crate::types::ModSeq::new(0).is_none());
        assert!(
            validate_modseq_not_reset(
                &folder,
                crate::types::ModSeq::new(10).expect("valid protocol test value"),
                None
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn uid_count_match_emits_no_warning() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<SyncEvent<Change>>(1);
        warn_if_uid_count_mismatch(&tx, &folder, 3, 3)
            .await
            .expect("agreement is not a failure");
        drop(tx);
        assert!(
            rx.recv().await.is_none(),
            "EXISTS agreeing with the UID set must stay silent"
        );
    }

    #[tokio::test]
    async fn strategy_downgrade_warning_names_both_strategies() {
        for (from, to, downgrade) in [
            (
                SyncStrategy::QResync,
                SyncStrategy::Condstore,
                bifrost_types::StrategyDowngrade::QResyncToCondstore,
            ),
            (
                SyncStrategy::QResync,
                SyncStrategy::Basic,
                bifrost_types::StrategyDowngrade::QResyncToBasic,
            ),
            (
                SyncStrategy::Condstore,
                SyncStrategy::Basic,
                bifrost_types::StrategyDowngrade::CondstoreToBasic,
            ),
        ] {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<SyncEvent<Change>>(1);
            send_strategy_downgrade(&tx, from, to, "server said no")
                .await
                .expect("warning sends");
            let SyncEvent::Warning(warning) = rx.recv().await.expect("warning event") else {
                panic!("expected a downgrade warning");
            };
            assert_eq!(warning.kind, WarningKind::StrategyDowngraded);
            assert_eq!(warning.strategy_downgrade, Some(downgrade));
        }
    }

    // The dedup only rewrites a Removed that is still buffered in THIS
    // batch. Once the Removed has been flushed to the consumer, a later
    // FETCH for the same UID is a genuine re-add, not an update.
    #[test]
    fn a_fetch_after_an_already_flushed_removal_reports_added() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let mut live_uids = UidSet::from_numbers([1, 2]);
        let mut fetch_seen = BTreeSet::new();
        let mut removed_seen = BTreeSet::new();
        let mut changes = Vec::new();

        record_removed_change(
            &folder,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            2,
            &mut live_uids,
            &mut removed_seen,
            &mut changes,
        );
        // Simulate the batch flush: the Removed already left the process.
        changes.clear();

        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            Some(2),
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );

        assert_eq!(changes.len(), 1);
        assert!(
            matches!(
                changes[0],
                Change::ScopeChange(ScopeChange {
                    kind: ScopeChangeKind::Added,
                    ..
                })
            ),
            "a flushed removal cannot be retracted, so the UID re-Adds",
        );
        assert!(live_uids.contains(2), "the UID is live again");
    }

    // VANISHED and FETCH may name the same UID on a non-conformant
    // server. When both are still buffered, the message must surface
    // exactly once, as an update, never as both expunge and update.
    #[test]
    fn a_buffered_removal_is_retracted_into_an_update() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let mut live_uids = UidSet::from_numbers([1, 2]);
        let mut fetch_seen = BTreeSet::new();
        let mut removed_seen = BTreeSet::new();
        let mut changes = Vec::new();

        record_removed_change(
            &folder,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            2,
            &mut live_uids,
            &mut removed_seen,
            &mut changes,
        );
        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            Some(2),
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );

        assert_eq!(changes.len(), 1, "exactly one change for the UID");
        assert!(matches!(
            changes[0],
            Change::ObjectChange(ObjectChange {
                kind: ObjectChangeKind::Updated,
                ..
            })
        ));
    }

    #[test]
    fn a_fetch_without_a_uid_is_ignored() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let mut live_uids = UidSet::default();
        let mut fetch_seen = BTreeSet::new();
        let mut removed_seen = BTreeSet::new();
        let mut changes = Vec::new();
        record_fetch_change(
            &folder,
            WireView::Legacy,
            crate::types::UidValidity::new(99).expect("valid protocol test value"),
            None,
            &mut live_uids,
            &mut fetch_seen,
            &mut removed_seen,
            &mut changes,
        );
        assert!(changes.is_empty());
        assert!(live_uids.is_empty());
    }

    #[test]
    fn basic_server_update_is_classified_against_baseline_and_live_set() {
        let modseq = |v| crate::types::ModSeqValzer::new(v).expect("valid protocol test value");
        let row = |uid, flags: bool| crate::types::FetchResponse {
            uid: Some(uid),
            flags: flags.then(Vec::new),
            mod_seq: Some(modseq(u64::from(uid) + 100)),
            ..Default::default()
        };
        // Baseline {1, 2, 4}; SEARCH found {1, 2, 3}: 3 arrived, 4 was removed,
        // 9 arrived and was expunged before the SEARCH.
        let known = UidSet::from_numbers([1, 2, 4]);
        let live = UidSet::from_numbers([1, 2, 3]);
        let mut selected = SelectedMailbox {
            changed_messages: Vec::new(),
            ..SelectedMailbox::default()
        };
        selected.changed_messages = vec![
            row(2, true),
            row(2, true),
            row(3, true),
            row(4, true),
            row(9, true),
        ];
        let mut announced = BTreeSet::new();
        let (updated, modseqs) =
            classify_basic_select_rows(&selected, &known, &live, &mut announced);
        // Only a UID in both sets is an update, once; the removal and the
        // arrival belong to the diff; the vanished arrival is no contradiction.
        assert_eq!(updated, vec![2]);
        assert_eq!(
            modseqs.iter().map(|(uid, _)| *uid).collect::<Vec<_>>(),
            vec![2, 2, 3],
            "MODSEQ only for live UIDs"
        );

        // Rows not delimited from a previous selection are hints: FLAGS
        // required, no MODSEQ recorded.
        selected.changes_ambiguous = true;
        selected.changed_messages = vec![row(1, false), row(2, true), row(9, true)];
        let mut announced = BTreeSet::new();
        let (updated, modseqs) =
            classify_basic_select_rows(&selected, &known, &live, &mut announced);
        assert_eq!(updated, vec![2]);
        assert!(modseqs.is_empty());
    }

    #[test]
    fn qresync_disable_fallback_uses_parse_errors_and_enable_misses() {
        assert!(should_disable_qresync(&crate::Error::Provider(
            crate::error::ProviderFailure::Parse("malformed FETCH".to_string(),)
        )));
        use crate::error::{CapabilityFailure, CapabilityFailureReason};
        use crate::types::Capability;
        assert!(should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability(CapabilityFailure::new(
                Capability::QResync,
                CapabilityFailureReason::NotEnabled,
                "QRESYNC (not ENABLEd)",
            ),)
        )));
        // The dispatch gate on a server that does not advertise QRESYNC.
        assert!(should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability(CapabilityFailure::new(
                Capability::QResync,
                CapabilityFailureReason::NotAdvertised,
                "SELECT (QRESYNC) requires QRESYNC",
            ),)
        )));
        // The enable() leg on a server advertising QRESYNC without ENABLE.
        assert!(should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability("ENABLE".into(),)
        )));
        assert!(!should_disable_qresync(&crate::Error::Provider(
            crate::error::ProviderFailure::Protocol("missing FLAGS".to_string(),)
        )));
        assert!(!should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability("CONDSTORE".into(),)
        )));
        assert!(!should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability("QRESYNC_V2".into(),)
        )));
        // Prose naming QRESYNC on another capability's failure does not count.
        assert!(!should_disable_qresync(&crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability(CapabilityFailure::new(
                Capability::Condstore,
                CapabilityFailureReason::NotAdvertised,
                "QRESYNC session needs CONDSTORE",
            ),)
        )));
    }
}
