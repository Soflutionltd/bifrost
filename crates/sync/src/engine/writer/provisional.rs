//! Writer operations: provisional.

use super::*;

/// Rows written only for a replacement that has not committed yet. An abort
/// deletes exactly these rows, never a checkpoint the consumer acknowledged.
/// Attempt ownership also fences a dropped attempt's delayed abort from a
/// newer replacement that inserted or adopted the same scope.
#[derive(Default)]
pub(super) struct ProvisionalRows {
    pub(super) rows: ProvisionalMap,
}

pub(super) type ProvisionalMap = HashMap<CursorScope, ProvisionalRow>;

/// One abort-owned row: the attempt that owns it and the cursor the writer
/// wrote for it. The writer is the scope's only writer, so `cursor` is exactly
/// what the store holds while the entry exists - which is what lets an
/// acknowledgement that wrote nothing prove it names this row (see
/// `ProvisionalRow::holds`).
pub(super) struct ProvisionalRow {
    pub(super) attempt: crate::engine::ReattachAttempt,
    pub(super) cursor: ChangeCursor,
    /// The scope's lifecycle epoch the row was established under. A claiming
    /// read made under another epoch never adopts the row (`ReattachClaim`).
    pub(super) epoch: crate::cursor::LifecycleEpoch,
    /// The attempt's commit did not admit this scope (its cutover refused or
    /// never staged it) and the commit's delete has not removed the row yet.
    /// Such a row is never promoted and never handed to a read, claiming one
    /// included, kept only until a delete succeeds - a later attempt's
    /// abort-owned overwrite and its settlement, or the purge a retirement
    /// owes.
    pub(super) refused: bool,
}

impl ProvisionalRow {
    /// Whether the row in place IS `checkpoint`'s change cursor. An
    /// acknowledgement answered `AlreadyPersisted` wrote nothing now; its
    /// earlier write may since have been overwritten by a reattach's
    /// replacement, and promoting that replacement on the replay's word
    /// would shield an unacknowledged position from the abort that exists
    /// to delete it. Byte equality is the evidence: an equal row is the
    /// acknowledged position, whoever wrote it.
    /// A refused row holds nothing: a replay that wrote nothing must not
    /// promote a retired scope's cursor on byte equality.
    pub(super) fn holds(&self, checkpoint: &Checkpoint) -> bool {
        !self.refused && matches!(checkpoint, Checkpoint::Change(cursor) if *cursor == self.cursor)
    }
}

impl Writer {
    pub(super) async fn reattach_insert(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        epoch: crate::cursor::LifecycleEpoch,
        cursor: ChangeCursor,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;

        let scope = cursor.scope.clone();
        // An owed change-lane purge first: the ledger written below carries
        // the mark, and a later settle would delete this cursor.
        if let Err(error) = super::reset::settle_purge(
            &account_id,
            &store,
            ledger,
            &mut self.completed_backfills,
            provisional,
            &scope,
            PurgeLane::Change,
        )
        .await
        {
            let _ = done.send(Err(error));
            return;
        }
        // The reattach chose this scope because it had no stored cursor when
        // it began, but its own replacement inventory broadcasts
        // checkpoint-bearing batches before this insert, and the live
        // incarnation can persist an establishment for the scope meanwhile.
        // A row in place that no attempt owns was written by one of those -
        // an acknowledgement or a live establishment - and is the consumer's
        // durable position. Overwriting it and marking the replacement
        // abort-owned would let an abort delete it, so the existing row is
        // kept, left outside this attempt's ownership, and the insert answers
        // `Ok`: the staged cursor still cuts over in memory, and a restart
        // resumes from the kept row. An enterprise user keeps the position
        // they acknowledged instead of paying a re-inventory for a benign
        // race. A row an unsettled earlier attempt still owns is overwritten
        // and taken over, as before. The writer is the scope's only writer,
        // so nothing moves the row between this read and the write below.
        match store.get_change_cursor(&account_id, &scope).await {
            Ok(Some(_)) if !provisional.contains_key(&scope) => {
                let _ = done.send(Ok(()));
                return;
            }
            Ok(_) => {}
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        }
        // Carries NO coverage report, which means "leave the ledger
        // unchanged" - emphatically not "coverage is complete". A
        // reattach writes a cursor it obtained from establishment; it
        // proves nothing about what any enumeration covered, and
        // manufacturing a completeness claim here would discharge debt
        // that nothing re-read.
        let result = store
            .apply_transition(
                &account_id,
                CheckpointTransition {
                    checkpoint: Checkpoint::Change(cursor.clone()),
                    ledger: ledger.clone(),
                },
            )
            .await;
        if result.is_ok() {
            provisional.insert(
                scope,
                ProvisionalRow {
                    attempt,
                    cursor,
                    epoch,
                    refused: false,
                },
            );
        }
        let _ = done.send(result);
    }
    pub(super) async fn reattach_abort(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        done: oneshot::Sender<()>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let provisional = &mut self.provisional.rows;

        let owned: Vec<CursorScope> = provisional
            .iter()
            .filter(|(_, row)| row.attempt == attempt)
            .map(|(scope, _)| scope.clone())
            .collect();
        for scope in owned {
            if let Err(error) = store.delete_change_cursor(&account_id, &scope).await {
                tracing::error!(
                    target: "bifrost.sync.reopen",
                    account = ?account_id,
                    scope = ?scope,
                    error = %error,
                    "failed to roll back replacement cursor after aborted reattach"
                );
            } else {
                // A failed delete leaves the row abort-owned for a retry.
                // Later queued claims, commits and durable acks may still
                // transfer or promote it before that retry arrives.
                provisional.remove(&scope);
            }
        }
        let _ = done.send(());
    }
    pub(super) async fn reattach_commit(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        admitted: &HashSet<CursorScope>,
    ) {
        let mut rejected = Vec::new();
        self.provisional.rows.retain(|scope, row| {
            if row.attempt != attempt || row.refused {
                return true;
            }
            if admitted.contains(scope) {
                return false;
            }
            // Marked before the delete, so a failed delete still leaves the
            // row outside every promotion and every read.
            row.refused = true;
            rejected.push(scope.clone());
            true
        });
        for scope in rejected {
            match self
                .store
                .delete_change_cursor(&self.account_id, &scope)
                .await
            {
                Ok(()) => {
                    self.provisional.rows.remove(&scope);
                }
                // Left provisional and refused: nothing promotes it, no read
                // is handed it, and a later attempt's insert or a
                // retirement's purge replaces or deletes it.
                Err(error) => tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?self.account_id,
                    scope = ?scope,
                    error = %error,
                    "failed to delete a reattach cursor its cutover did not install"
                ),
            }
        }
    }
    pub(super) async fn get_change_cursor(
        &mut self,
        scope: CursorScope,
        claim_for: Option<super::ReattachClaim>,
    ) -> Result<Option<ChangeCursor>, super::ChangeRead> {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;

        // A provider-deleted folder's cursor is never handed out: a folder
        // recreated under the same id would resume from it and skip the
        // baseline its consumer never received. The change lane's purge is
        // settled first (that lane only: a refused backfill delete must not
        // make this read, and with it attach, fail), and
        // a failure fails the read, as a store error, never as a verdict
        // about the row. It is answered as `PurgeBlocked`: the ledger loaded
        // and the refusal concerns this scope's rows, so attach can leave the
        // folder to a parked retry instead of failing every other folder.
        if let Err(error) = super::reset::settle_purge(
            &account_id,
            &store,
            ledger,
            &mut self.completed_backfills,
            provisional,
            &scope,
            PurgeLane::Change,
        )
        .await
        {
            return Err(super::ChangeRead::PurgeBlocked(purge_read_error(error)));
        }
        let mut result = store.get_change_cursor(&account_id, &scope).await;
        // A reattach's own resume read (`claim_for`) takes over a row an
        // earlier attempt inserted and has not settled, so that
        // attempt's delayed abort cannot delete a row the resuming
        // topology depends on.
        //
        // An ordinary read comes only from the LIVE incarnation's scoped
        // recovery. It must not see, and must not adopt, a row that is
        // still provisional. Drop can defer an abort send past the
        // reopen lock, so this read can land between an aborted
        // reattach's insert and its rollback. That row was minted by a
        // replacement that never became live, and no acknowledgement
        // ever confirmed it: any acknowledged change checkpoint would
        // already have promoted it out of `provisional`. Resuming from
        // it would skip an inventory baseline the consumer never
        // durably received, and a replacement opened against different
        // credentials could even hand the live handle another mailbox's
        // state. So the live scope sees the row as absent and
        // establishes fresh. Its `PersistEstablished` then releases the
        // mark, so the late abort cannot delete the live row. An
        // enterprise user pays one re-inventory in this window rather
        // than silently missing mail.
        if matches!(&result, Ok(Some(_)))
            && let Some(row) = provisional.get_mut(&scope)
        {
            match claim_for {
                // A refused row is one no installed topology stands behind:
                // never resumed.
                _ if row.refused => result = Ok(None),
                // A row of a lifecycle retired since it was written: seen as
                // absent and left with its owner, whose settlement (or the
                // retirement's purge, or this attempt's own insert) removes it.
                Some(claim) if claim.epoch != row.epoch => result = Ok(None),
                // The row is unchanged; only its owner moves.
                Some(claim) => row.attempt = claim.attempt,
                None => result = Ok(None),
            }
        }
        result.map_err(super::ChangeRead::Failed)
    }
    pub(super) async fn persist_established(
        &mut self,
        cursor: ChangeCursor,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;

        // Only the live incarnation persists through this request
        // (a reattach writes through `ReattachInsert`). A successful
        // write replaces any provisional row the live read was shown
        // as absent, so the row now belongs to the live scope and an
        // aborting attempt must not delete it.
        let scope = cursor.scope.clone();
        // As for `ReattachInsert`: the mark the written ledger carries would
        // otherwise outlive this fresh cursor and delete it at its settle.
        if let Err(error) = super::reset::settle_purge(
            &account_id,
            &store,
            ledger,
            &mut self.completed_backfills,
            provisional,
            &scope,
            PurgeLane::Change,
        )
        .await
        {
            let _ = done.send(Err(error));
            return;
        }
        let result = store
            .apply_transition(
                &account_id,
                CheckpointTransition {
                    checkpoint: Checkpoint::Change(cursor),
                    ledger: ledger.clone(),
                },
            )
            .await;
        if result.is_ok() {
            provisional.remove(&scope);
        }
        let _ = done.send(result);
    }
}
