//! Writer operations: provisional.

use super::*;

/// Rows written only for a replacement that has not committed yet. An abort
/// deletes exactly these rows, never a checkpoint the consumer acknowledged.
/// Attempt ownership also fences a dropped attempt's delayed abort from a
/// newer replacement that inserted or adopted the same scope.
///
/// Every such row is born condemned: `ReattachInsert` writes it together with
/// the scope's change-lane purge mark, in one atomic transition, and only a
/// commit whose cutover installed the scope, in the lifecycle the row was
/// established under, pardons it. Anything else - an abort, a commit that did
/// not admit the scope, a retirement, or a verdict that never reaches this
/// writer because detach stopped it first - leaves the durable mark, and the
/// next read of the lane (in this attachment or the next) purges the row
/// instead of resuming it. A verdict the writer never receives therefore needs
/// no in-memory record to survive: the store already says the row is
/// unconfirmed. The cost: a successful cutover whose commit is lost to a
/// detach leaves a mark the next attachment honours, and pays a fresh
/// establishment for a row nothing acknowledged. Its durable state is
/// indistinguishable from a refused cutover's, and an enterprise user is
/// better served re-establishing than resuming a cursor no verdict confirmed.
///
/// While the row is still provisional and not refused, the mark is the row's
/// own ("born-only"), and the purge it asks for is deferred to the verdict:
/// `settle_purge` leaves it alone, so an ordinary read still sees the row as
/// absent and a same-lifecycle claim can still adopt it, and every writer of
/// the change row (an acknowledgement, `PersistEstablished`, a lineage begin
/// that deletes the row) releases the mark inside its own atomic write rather
/// than deleting first. A reset that owes its own change-lane mark (restart,
/// deletion) flags the row refused, so no commit can pardon that mark.
///
/// Staged rebaseline demands carry their own durable undo records. The
/// replacement cutover confirms them in its ledger write, or a resumable
/// change-row write confirms the scope with evidence from that cutover.
/// The next writer unwinds any records left without a durable verdict.
#[derive(Default)]
pub(super) struct ProvisionalRows {
    pub(super) rows: ProvisionalMap,
    pending_insert: Option<(CursorScope, ProvisionalRow)>,
    /// Aborts received while a preceding write could not be reconciled.
    pub(super) pending_aborts: HashSet<crate::engine::ReattachAttempt>,
    /// Cutovers whose demand undo records still need a durable confirmation.
    pub(super) pending_cutovers: HashSet<crate::engine::ReattachAttempt>,
    /// An abort's demand rollback is applied to the live ledger but its
    /// write was refused: the drain's flush writes the ledger even with no
    /// purge owed, so a clean detach still makes it durable.
    pub(super) rollback_unflushed: bool,
}

pub(super) type ProvisionalMap = HashMap<CursorScope, ProvisionalRow>;

/// The stamp still names the scope's current walk and lifecycle. The epoch is
/// read after the fence: a retirement writes them in the other order, so a
/// retirement this check misses has not begun (see `EstablishedStamp`).
fn stamp_current(
    coverage: &PendingCoverage,
    registry: Option<&crate::cursor::CursorRegistry>,
    scope: &CursorScope,
    stamp: Option<super::EstablishedStamp>,
) -> bool {
    stamp.is_none_or(|stamp| {
        coverage.scope_fence(scope) == stamp.fence
            && registry.map_or_else(crate::cursor::LifecycleEpoch::initial, |registry| {
                registry.lifecycle_epoch(scope)
            }) == stamp.epoch
    })
}

/// The scope's change-lane mark, if owed, is only its provisional row's birth
/// mark (see `ProvisionalRows`): the row is still provisional and nothing
/// refused it.
pub(super) fn born_only(provisional: &ProvisionalMap, scope: &CursorScope) -> bool {
    provisional.get(scope).is_some_and(|row| !row.refused)
}

/// One abort-owned row: the attempt that owns it. Only a write promotes it
/// out of abort ownership (an acknowledgement's committed change write, a live
/// establishment, a delete); an acknowledgement answered `AlreadyPersisted`
/// wrote nothing and promotes nothing (see `Writer::ack`).
pub(super) struct ProvisionalRow {
    pub(super) attempt: crate::engine::ReattachAttempt,
    pub(super) birth_tag: crate::RowTag,
    pub(super) generation: crate::LaneGeneration,
    /// The scope's lifecycle epoch the row was established under. A claiming
    /// read made under another epoch never adopts the row (`ReattachClaim`).
    pub(super) epoch: crate::cursor::LifecycleEpoch,
    /// A reattach verdict condemned this row (an abort, or a commit that did
    /// not admit the scope) and its delete has not removed it yet. Such a row
    /// is never promoted and never handed to a read, claiming one included.
    /// The verdict also owed the scope's change-lane purge mark, so the next
    /// read or write of the lane, in this attachment or a later one, settles
    /// the purge before anything else touches the row.
    pub(super) refused: bool,
    /// A reset owes its own purge even if the provisional birth row is gone.
    pub(super) reset_condemned: bool,
    /// The owning attempt's cutover would install this very row, so a commit
    /// admitting the scope may pardon it. Set by `ReattachInsert` (the insert
    /// writes the cursor the cutover stages) and by `ReattachConfirm`; every
    /// claiming read clears it. A claimed row is only an INPUT to the
    /// claimant's establishment: classified `Ready`, it is installed as read
    /// and the establishment confirms it; resumed through an inventory
    /// fusion, the fusion installs a different terminal cursor, and an
    /// admission of the scope says nothing about the claimed row. Positive
    /// confirmation rather than a veto from the resume branch, so a future
    /// branch that substitutes the cursor earns no pardon by default. Not
    /// `refused`: an unconfirmed row keeps its birth mark, stays claimable by
    /// a retry, and a commit condemns it like a row the cutover refused.
    pub(super) pardonable: bool,
}

impl Writer {
    /// Resolve a terminal reply before dispatch can use a cached mark.
    /// Check row ownership separately because replacing a provisional row can
    /// commit without changing the ledger's purge bits.
    pub(super) async fn reconcile_checkpoint_write(&mut self) -> Result<(), Error> {
        if !self.store.ledger_uncertain() {
            return Ok(());
        }
        let mut metadata = HashMap::new();
        let provisional = &mut self.provisional;
        for scope in provisional
            .rows
            .keys()
            .chain(provisional.pending_insert.iter().map(|(scope, _)| scope))
        {
            if self.store.change_row_uncertain(scope) && !metadata.contains_key(scope) {
                metadata.insert(
                    scope.clone(),
                    self.store
                        .read_change_metadata(&self.account_id, scope)
                        .await?,
                );
            }
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before a write");
        self.store
            .reconcile_ledger(&self.account_id, ledger)
            .await?;
        provisional.rows.retain(|scope, row| {
            let owns_row = metadata.get(scope).is_none_or(|current| {
                row.generation = current.generation;
                current.tag == Some(row.birth_tag)
            });
            owns_row && ledger.purge_owed(scope, PurgeLane::Change)
        });
        if let Some((scope, mut row)) = provisional.pending_insert.take()
            && let Some(current) = metadata.get(&scope)
            && current.tag == Some(row.birth_tag)
            && ledger.purge_owed(&scope, PurgeLane::Change)
        {
            row.generation = current.generation;
            provisional.rows.insert(scope, row);
        }
        Ok(())
    }

    pub(super) async fn reattach_insert(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        epoch: crate::cursor::LifecycleEpoch,
        cursor: ChangeCursor,
        generation: crate::LaneGeneration,
        requested_tag: Option<crate::RowTag>,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;

        let scope = cursor.scope.clone();
        let retirements = self.control.lane_retirements();
        let admission = match retirements.admit(&scope, &[PurgeLane::Change]) {
            Ok(admission) => admission,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        // An owed change-lane purge first: the ledger written below carries
        // the mark, and a later settle would delete this cursor. An earlier
        // attempt's unrefused row keeps its birth mark here (`born_only`): the
        // insert below takes the row over and writes the same mark.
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
        let metadata = match store.read_change_metadata(&account_id, &scope).await {
            Ok(metadata) => metadata,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        let admitted = match retirements.validate(&scope, &admission) {
            Ok(admitted) => admitted,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        // A newer generation cannot validate the staged cursor, even if it
        // already has a durable row. Let the transition refuse stale authority
        // atomically with the position and birth mark.
        if metadata.generation == generation
            && metadata.present
            && !provisional
                .get(&scope)
                .is_some_and(|row| Some(row.birth_tag) == metadata.tag)
        {
            let _ = done.send(Ok(()));
            return;
        }
        drop(admitted);
        // Carries NO coverage report, which means "leave the ledger
        // unchanged" - emphatically not "coverage is complete". A
        // reattach writes a cursor it obtained from establishment; it
        // proves nothing about what any enumeration covered, and
        // manufacturing a completeness claim here would discharge debt
        // that nothing re-read.
        //
        // The row is born condemned: its change-lane purge mark rides the
        // same atomic write, so no schedule leaves the row durable without
        // it, and only a commit's pardon releases it (see
        // `ProvisionalRows`). Staged, so a refused write publishes no mark
        // for a row it never wrote.
        let mut written = ledger.stage();
        written.owe_purge(&scope, PurgeLane::Change);
        let birth_tag = requested_tag.unwrap_or_else(|| store.mint_row_tag());
        let result = store
            .apply_transition(
                &account_id,
                CheckpointTransition {
                    row_tag: Some(birth_tag),
                    expected_generation: Some(generation),
                    checkpoint: Checkpoint::Change(cursor),
                    ledger: (*written).clone(),
                },
            )
            .await;
        let row = ProvisionalRow {
            attempt,
            birth_tag,
            generation,
            epoch,
            refused: false,
            reset_condemned: false,
            pardonable: true,
        };
        if result.is_ok() {
            written.commit(ledger);
            provisional.insert(scope.clone(), row);
        } else if store.ledger_uncertain() {
            self.provisional.pending_insert = Some((scope.clone(), row));
        }
        let _ = done.send(result.and_then(|()| {
            let _admitted = retirements.validate(&scope, &admission)?;
            Ok(())
        }));
    }
    pub(super) async fn reattach_abort(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
    ) -> Result<(), Error> {
        // Every row the attempt still owns, a refused one included: a repeated
        // abort retries what an earlier delete could not remove.
        let mut owned = Vec::new();
        for (scope, row) in &mut self.provisional.rows {
            if row.attempt == attempt {
                row.refused = true;
                owned.push(scope.clone());
            }
        }
        self.unwind_staged_demands(Some(attempt.durable_id())).await;
        self.reconcile_checkpoint_write().await?;
        self.condemn_rows(
            owned,
            "failed to roll back replacement cursor after aborted reattach",
        )
        .await;
        Ok(())
    }

    pub(super) async fn reconcile_reattach_aborts(&mut self) -> Result<(), Error> {
        while let Some(attempt) = self.provisional.pending_aborts.iter().next().copied() {
            self.reattach_abort(attempt).await?;
            self.provisional.pending_aborts.remove(&attempt);
            self.reconcile_checkpoint_write().await?;
        }
        Ok(())
    }

    /// Reapply the verdict to the reconciled ledger. A user who completed a
    /// reconnect expects the new view's repairs to survive a transient store
    /// failure, even if they detach before another change row is written.
    pub(super) async fn retry_cutover_confirmations(&mut self) -> Result<(), Error> {
        if self.provisional.pending_cutovers.is_empty() {
            return Ok(());
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut confirmed = ledger.stage();
        let mut changed = false;
        for attempt in &self.provisional.pending_cutovers {
            changed |= confirmed.confirm_staged_rebaselines(attempt.durable_id());
        }
        if changed {
            match persist_ledger_only(&self.account_id, &self.store, &confirmed).await {
                Ok(()) => confirmed.commit(ledger),
                Err(error) => {
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?self.account_id,
                        error = %error,
                        "could not retry durable confirmation of installed reattach demands"
                    );
                    return self.reconcile_checkpoint_write().await;
                }
            }
        }
        self.provisional.pending_cutovers.clear();
        Ok(())
    }

    /// Apply undo as sticky intent. A refused write is retried by a later
    /// ledger write or the final drain. On the first load all owners are
    /// orphans, since every attempt using this writer started after that load.
    pub(super) async fn unwind_staged_demands(&mut self, attempt: Option<uuid::Uuid>) {
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        if !ledger.rollback_staged_rebaselines(attempt) {
            return;
        }
        match persist_ledger_only(&self.account_id, &self.store, ledger).await {
            Ok(()) => self.provisional.rollback_unflushed = false,
            Err(error) => {
                self.provisional.rollback_unflushed = true;
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?self.account_id,
                    error = %error,
                    "could not durably roll back staged rebaseline demands"
                );
                return;
            }
        }
        // A live delivery gap held behind a staged demand can be recorded
        // now that the staged id is gone; in the same turn, so an abort
        // served by the final drain does not let the writer exit with it.
        if let Err(error) = self.record_delivery_gaps().await {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?self.account_id,
                error = %error,
                "could not record the rebaseline owed for lost live data after a \
                 replacement was rolled back"
            );
        }
    }

    /// Delete rows a reattach verdict condemned (an abort's, or the rows a
    /// commit's cutover did not install), making the condemnation durable
    /// first.
    ///
    /// Every condemned row owes a change-lane purge mark, written in one
    /// ledger write BEFORE the first delete, then released per row once its
    /// delete is confirmed. Recording the refusal only in the provisional map
    /// let a detach hand the next attachment the row to resume - a cursor no
    /// installed topology stood behind and no acknowledgement confirmed - both
    /// when the store refused the delete and when detach aborted the writer
    /// with the delete still pending, which never answers `Err` at all. A
    /// durable mark makes the next attachment's first read of the lane purge
    /// the row (or park the folder while the store keeps refusing), and the
    /// drain's flush is one more chance for a mark the first write could not
    /// land. The cost is that a persistently refused delete parks the scope
    /// rather than letting a later insert or establishment overwrite the row,
    /// as a restart's mark does: an enterprise user waits for that folder
    /// rather than silently missing mail the resumed cursor would skip.
    ///
    /// The deletes are attempted even when the mark write is refused, as a
    /// provider deletion's are: a row actually gone is the surest thing that
    /// survives a detach. The release write runs whatever the deletes
    /// answered, so it is also the second attempt at the marks.
    async fn condemn_rows(&mut self, condemned: Vec<CursorScope>, failure: &'static str) {
        if condemned.is_empty() {
            return;
        }
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        // Provisional rows exist only once the ledger loaded (an insert needs
        // it) and the writer never unloads it.
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        for scope in &condemned {
            store.accrue(ledger).owe_purge(scope, PurgeLane::Change);
        }
        if let Err(error) = persist_ledger_only(&account_id, &store, ledger).await {
            tracing::warn!(
                target: "bifrost.sync.reopen",
                account = ?account_id,
                error = %error,
                "could not make the purge marks of condemned reattach cursors durable"
            );
        }
        let mut deleted = Vec::new();
        for scope in condemned {
            let tag = self.provisional.rows[&scope].birth_tag;
            match store
                .retire_lane(
                    &account_id,
                    &scope,
                    PurgeLane::Change,
                    crate::RetireExpect::Row(tag),
                )
                .await
            {
                Ok(_) => {
                    let row = self
                        .provisional
                        .rows
                        .remove(&scope)
                        .expect("condemned provisional row");
                    if !row.reset_condemned {
                        deleted.push(scope);
                    }
                }
                // Left provisional and refused, its mark owed: nothing
                // promotes it, no read is handed it, and the next read or
                // write of the lane settles the purge first.
                Err(error) => tracing::error!(
                    target: "bifrost.sync.reopen",
                    account = ?account_id,
                    scope = ?scope,
                    error = %error,
                    "{}",
                    failure
                ),
            }
        }
        if let Err(error) = store.reconcile_ledger(&account_id, ledger).await {
            tracing::warn!(
                target: "bifrost.sync.reopen",
                account = ?account_id,
                error = %error,
                "could not reconcile the purge marks of condemned reattach cursors"
            );
            return;
        }
        let mut settled = ledger.stage();
        for scope in &deleted {
            settled.settle_deleted_row(scope, PurgeLane::Change);
        }
        match persist_ledger_only(&account_id, &store, &settled).await {
            Ok(()) => settled.commit(ledger),
            Err(error) => tracing::warn!(
                target: "bifrost.sync.reopen",
                account = ?account_id,
                error = %error,
                "could not record the purge state of condemned reattach cursors"
            ),
        }
    }
    pub(super) async fn reattach_commit(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        admitted: &HashSet<CursorScope>,
    ) {
        let owned: Vec<_> = self
            .provisional
            .rows
            .iter()
            .filter(|(_, row)| row.attempt == attempt && !row.refused)
            .map(|(scope, row)| (scope.clone(), row.epoch, row.pardonable))
            .collect();
        let mut pardoned = Vec::new();
        let mut rejected = Vec::new();
        for (scope, epoch, pardonable) in owned {
            // The cutover admitted the scope, but a provider deletion or
            // quarantine can retire it between that admission and this
            // dispatch (its purge reaches the writer behind this verdict).
            // Pardoning then would clear the mark of a retired folder's row,
            // and a process exit before the purge would hand the next
            // attachment its cursor. Judged against the live epoch at
            // dispatch; such a row is condemned like one the cutover refused.
            // And only a row the cutover installed as written: a claimed row
            // its establishment resumed through a fusion was never confirmed
            // (`ProvisionalRow::pardonable`).
            if pardonable && admitted.contains(&scope) && epoch == self.lifecycle_epoch(&scope) {
                pardoned.push(scope);
            } else {
                rejected.push(scope);
            }
        }
        for scope in &rejected {
            // Marked before the delete, so a failed delete still leaves the
            // row outside every promotion and every read.
            if let Some(row) = self.provisional.rows.get_mut(scope) {
                row.refused = true;
            }
        }
        // The pardon first: the rejected rows' deletes await the store, and a
        // retirement landing meanwhile would otherwise be pardoned past the
        // epoch check above. The rejected rows' birth marks protect them
        // while they wait.
        self.pardon_rows(attempt, pardoned).await;
        if self.reconcile_checkpoint_write().await.is_err() {
            return;
        }
        self.condemn_rows(
            rejected,
            "failed to delete a reattach cursor its cutover did not install",
        )
        .await;
    }

    /// `attempt`'s establishment installs its claimed row of `scope` as read
    /// (see `ProvisionalRow::pardonable`). Nothing to do for a row it no
    /// longer owns (a write promoted it, a later attempt claimed it) or one a
    /// verdict refused.
    pub(super) fn reattach_confirm(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        scope: &CursorScope,
    ) {
        if let Some(row) = self.provisional.rows.get_mut(scope)
            && row.attempt == attempt
            && !row.refused
        {
            row.pardonable = true;
        }
    }

    /// Release the birth marks of rows a commit's cutover installed, in one
    /// ledger write, and promote the rows out of provisional ownership once it
    /// lands.
    ///
    /// A refused write leaves each row provisional, owned by the committed
    /// attempt and still marked: an ordinary read sees it as absent, the
    /// scope's next acknowledgement or establishment replaces it and releases
    /// the mark atomically, and a detach first leaves the mark durable (the
    /// drain flushes it), so the next attachment re-establishes the scope. The
    /// cost of a store that refuses writes is a re-establishment, never a
    /// resumed cursor whose confirmation never became durable.
    ///
    /// Accepted limit: a quarantine (`DisableScope`) registers no change-lane
    /// retirement at ingress, so one landing while this write is inside the
    /// store does not fence it; a process exit before the quarantine's queued
    /// reset is durable leaves the pardoned row unmarked. That row is what a
    /// surviving quarantine row already is: rediscovery may re-enable the
    /// scope and resume it (`reference/sync/errors.md`, quarantine). Closing it would need
    /// retirement ordered durably against in-store writes, which the ingress
    /// has no point for (see `SyncControl::reserve_retirement`).
    async fn pardon_rows(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        pardoned: Vec<CursorScope>,
    ) {
        let retirements = self.control.lane_retirements();
        let pardoned: Vec<_> = pardoned
            .into_iter()
            .filter_map(|scope| {
                let admission = retirements.admit(&scope, &[PurgeLane::Change]).ok()?;
                Some((scope, admission))
            })
            .collect();
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut released = ledger.stage();
        let confirmed = released.confirm_staged_rebaselines(attempt.durable_id());
        if pardoned.is_empty() && !confirmed {
            return;
        }
        for (scope, _) in &pardoned {
            released.settle_purge(scope, PurgeLane::Change);
        }
        match persist_ledger_only(&account_id, &store, &released).await {
            Ok(()) => {
                released.commit(ledger);
                for (scope, admission) in &pardoned {
                    if let Ok(_admitted) = retirements.validate(scope, admission) {
                        self.provisional.rows.remove(scope);
                    }
                }
            }
            Err(error) => {
                if confirmed {
                    self.provisional.pending_cutovers.insert(attempt);
                }
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?account_id,
                    error = %error,
                    "could not durably confirm the installed reattach state"
                );
            }
        }
    }
    pub(super) async fn get_change_cursor(
        &mut self,
        scope: CursorScope,
        claim_for: Option<super::ReattachClaim>,
    ) -> Result<crate::ChangeLaneRead, super::ChangeRead> {
        let retirements = self.control.lane_retirements();
        // The change lane is admitted and settled before the backfill lane is
        // even looked at, so a refusal charged to the backfill lane
        // (`BackfillDeferred`) always means the change lane stood: a caller
        // may then treat the change row as uncondemned.
        let change_admission = retirements
            .admit(&scope, &[PurgeLane::Change])
            .map_err(super::ChangeRead::Pending)?;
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
        // about the row. The ledger loaded and the refusal concerns this
        // scope's rows, so attach can leave the folder to a parked retry
        // instead of failing every other folder. An owed retirement op is the
        // writer's to finish (`Pending`); only a bare mark's refused delete
        // needs the caller's restart (`PurgeBlocked`).
        let owed = ledger.owed_retirement(&scope, PurgeLane::Change);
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
            let error = purge_read_error(error);
            return Err(if owed.is_some() {
                super::ChangeRead::Pending(error)
            } else {
                super::ChangeRead::PurgeBlocked(error)
            });
        }
        // The classified read also hands out backfill generation authority.
        // Replay an op before exposing that generation, while preserving the
        // existing independent treatment of legacy bare backfill marks. A
        // refusal here is the backfill lane's, unless a change retirement
        // arrived meanwhile (checked first, so it keeps its own answer).
        let deferred = &|error: Error| match retirements.validate_by_lane(&scope, &change_admission)
        {
            Ok(_) => super::ChangeRead::BackfillDeferred(error),
            Err(_) => super::ChangeRead::Pending(Error::LaneRetirementPending),
        };
        let backfill_admission = retirements
            .admit(&scope, &[PurgeLane::Backfill])
            .map_err(deferred)?;
        if ledger
            .owed_retirement(&scope, PurgeLane::Backfill)
            .is_some()
        {
            super::reset::settle_purge(
                &account_id,
                &store,
                ledger,
                &mut self.completed_backfills,
                provisional,
                &scope,
                PurgeLane::Backfill,
            )
            .await
            .map_err(|error| deferred(purge_read_error(error)))?;
        }
        let admission = change_admission.join(backfill_admission);
        let result = store.read_change_lane(&account_id, &scope).await;
        let _admitted =
            retirements
                .validate_by_lane(&scope, &admission)
                .map_err(|lane| match lane {
                    PurgeLane::Change => super::ChangeRead::Pending(Error::LaneRetirementPending),
                    _ => super::ChangeRead::BackfillDeferred(Error::LaneRetirementPending),
                })?;
        let mut lane = result.map_err(super::ChangeRead::Failed)?;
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
        if lane.checkpoint.is_some()
            && let Some(row) = provisional.get_mut(&scope)
        {
            match claim_for {
                // A refused row is one no installed topology stands behind:
                // never resumed.
                _ if row.refused => lane.checkpoint = None,
                // A row of a lifecycle retired since it was written: seen as
                // absent and left with its owner, whose settlement (or the
                // retirement's purge, or this attempt's own insert) removes it.
                Some(claim) if claim.epoch != row.epoch => lane.checkpoint = None,
                // The row is unchanged; only its owner moves, and the new
                // owner has yet to show its cutover installs it as read.
                Some(claim) => {
                    row.attempt = claim.attempt;
                    row.pardonable = false;
                }
                None => lane.checkpoint = None,
            }
        }
        if lane.checkpoint.is_none() {
            lane.row_tag = None;
        }
        Ok(lane)
    }
    pub(super) async fn persist_established(
        &mut self,
        cursor: ChangeCursor,
        stamp: Option<super::EstablishedStamp>,
        generation: crate::LaneGeneration,
        row_tag: Option<crate::RowTag>,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let scope = cursor.scope.clone();
        let retirements = self.control.lane_retirements();
        let admission = match retirements.admit(&scope, &[PurgeLane::Change]) {
            Ok(admission) => admission,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        // Before the settle below too: a stale persist must not delete a row
        // and then answer `Superseded`.
        if !stamp_current(&self.coverage, self.registry.as_deref(), &scope, stamp) {
            let _ = done.send(Err(Error::Superseded));
            return;
        }
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;

        // Only the live incarnation persists through this request
        // (a reattach writes through `ReattachInsert`). A successful
        // write replaces any provisional row the live read was shown
        // as absent, so the row now belongs to the live scope and an
        // aborting attempt must not delete it.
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
        // Again at the write boundary, after the settle's awaits; nothing
        // awaits between this check and the write.
        if !stamp_current(&self.coverage, self.registry.as_deref(), &scope, stamp) {
            let _ = done.send(Err(Error::Superseded));
            return;
        }
        if let Err(error) = retirements.validate(&scope, &admission) {
            let _ = done.send(Err(error));
            return;
        }
        // A mark still owed after the settle is a provisional row's birth mark
        // (`born_only`); this write replaces that row, so it releases the mark
        // in the same atomic transition.
        let mut written = ledger.stage();
        written.settle_purge(&scope, PurgeLane::Change);
        if let Some(stamp) = stamp {
            self.coverage.confirm_rebaseline_row(
                &mut written,
                &scope,
                crate::cursor::coverage::RebaselineRowEvidence::Establishment(stamp.fence),
            );
        }
        let result = store
            .apply_transition(
                &account_id,
                CheckpointTransition {
                    row_tag: Some(row_tag.unwrap_or_else(|| store.mint_row_tag())),
                    expected_generation: Some(generation),
                    checkpoint: Checkpoint::Change(cursor),
                    ledger: (*written).clone(),
                },
            )
            .await;
        if result.is_ok() {
            written.commit(ledger);
        }
        let _ = done.send(result.and_then(|()| {
            let _admitted = retirements.validate(&scope, &admission)?;
            provisional.remove(&scope);
            Ok(())
        }));
    }
}
