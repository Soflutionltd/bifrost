use super::acknowledge::persist_ack_request;
use super::*;
use crate::cursor::CheckpointStore;

struct FlakyLedgerStore {
    inner: crate::cursor::InMemoryCheckpointStore,
    fail_reads: std::sync::atomic::AtomicBool,
    fail_transitions: std::sync::atomic::AtomicBool,
    fail_writes: std::sync::atomic::AtomicBool,
    stall_transition_reply: std::sync::atomic::AtomicBool,
    transition_committed: tokio::sync::Notify,
    release_transition_reply: tokio::sync::Notify,
    lose_transition_reply: std::sync::atomic::AtomicBool,
    lose_ledger_reply: std::sync::atomic::AtomicBool,
    wrong_backfill_selection: std::sync::atomic::AtomicBool,
    fail_backfill_deletes: std::sync::atomic::AtomicBool,
    fail_clears: std::sync::atomic::AtomicBool,
    fail_invalidations: std::sync::atomic::AtomicBool,
    /// An invalidation never answers.
    stall_invalidations: std::sync::atomic::AtomicBool,
    /// The next invalidation panics inside its future, once.
    panic_next_invalidation: std::sync::atomic::AtomicBool,
    /// The next invalidation commits and then never answers, once.
    lose_next_invalidation_reply: std::sync::atomic::AtomicBool,
    invalidation_calls: std::sync::atomic::AtomicUsize,
    held_retirement: Option<HeldRetirement>,
    fail_cursor_deletes: std::sync::atomic::AtomicBool,
    fail_lineage_reads: std::sync::atomic::AtomicBool,
    ledger_incompatible: std::sync::atomic::AtomicBool,
    /// A cursor delete that lands turns on `fail_writes`.
    refuse_writes_after_cursor_delete: std::sync::atomic::AtomicBool,
    /// A cursor delete never answers, as one a detach aborts mid-flight;
    /// `cursor_delete_entered` is notified when one starts.
    stall_cursor_deletes: std::sync::atomic::AtomicBool,
    cursor_delete_entered: tokio::sync::Notify,
    change_reads: std::sync::atomic::AtomicUsize,
    stall_change_read: std::sync::atomic::AtomicBool,
    change_read_entered: tokio::sync::Notify,
    release_change_read: tokio::sync::Notify,
    /// The next attachment claim waits for `release_claim` before reaching
    /// the store; `claim_entered` is notified when it starts.
    stall_claim: std::sync::atomic::AtomicBool,
    claim_entered: tokio::sync::Notify,
    release_claim: tokio::sync::Notify,
    /// A stalled claim whose caller dropped it before it answered; a remote
    /// store would still land it, which the test then does by hand.
    claim_dropped: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct HeldRetirement {
    calls: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    exited: tokio::sync::Notify,
}

impl CheckpointStore for FlakyLedgerStore {
    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::ChangeRowMetadata, Error>> + Send + 'a>,
    > {
        self.inner.read_change_metadata(account, scope)
    }

    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::AttachmentFence,
        op: crate::RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self
            .fail_invalidations
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { Err(Error::CheckpointStore("invalidation refused".into())) });
        }
        if self
            .stall_invalidations
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(std::future::pending());
        }
        if self
            .panic_next_invalidation
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { panic!("invalidation panicked") });
        }
        self.invalidation_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self
            .lose_next_invalidation_reply
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async move {
                self.inner
                    .invalidate_scope(account, fence, op, scopes, lanes)
                    .await
                    .unwrap();
                std::future::pending().await
            });
        }
        if let Some(held) = &self.held_retirement
            && scopes.contains(&email_scope())
        {
            return Box::pin(async move {
                struct OnExit<'a>(&'a tokio::sync::Notify);
                impl Drop for OnExit<'_> {
                    fn drop(&mut self) {
                        self.0.notify_one();
                    }
                }

                let _exit = OnExit(&held.exited);
                if held.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    held.entered.notify_one();
                    held.release.notified().await;
                } else {
                    // Every submission of this footprint stalls. A duplicate
                    // cannot accidentally make its op appear settled.
                    std::future::pending::<()>().await;
                }
                self.inner
                    .invalidate_scope(account, fence, op, scopes, lanes)
                    .await
            });
        }
        self.inner
            .invalidate_scope(account, fence, op, scopes, lanes)
    }

    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::ChangeLaneRead, Error>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.change_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self
                .stall_change_read
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.change_read_entered.notify_one();
                self.release_change_read.notified().await;
            }
            self.inner.read_change_lane(account, scope).await
        })
    }

    fn claim_attachment<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<crate::cursor::AttachmentFence, Error>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if self
                .stall_claim
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                struct Armed<'a>(&'a std::sync::atomic::AtomicBool, bool);
                impl Drop for Armed<'_> {
                    fn drop(&mut self) {
                        if self.1 {
                            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                }
                let mut armed = Armed(&self.claim_dropped, true);
                self.claim_entered.notify_one();
                self.release_claim.notified().await;
                armed.1 = false;
            }
            self.inner.claim_attachment(account).await
        })
    }

    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<crate::cursor::ScopeLineage>, Error>>
                + Send
                + 'a,
        >,
    > {
        if self
            .fail_lineage_reads
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { Err(Error::CheckpointStore("lineage read failed".into())) });
        }
        self.inner.get_scope_lineage(account, scope)
    }

    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        begin: crate::cursor::LineageBegin,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::ScopeGenerations, Error>> + Send + 'a>,
    > {
        self.inner
            .begin_scope_lineage(account, fence, begin, ledger)
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self.fail_clears.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("clear failed".into())) });
        }
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self
            .fail_transitions
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { Err(Error::CheckpointStore("transition failed".into())) });
        }
        Box::pin(async move {
            self.inner
                .apply_transition(account, fence, transition)
                .await?;
            if self
                .stall_transition_reply
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.transition_committed.notify_one();
                self.release_transition_reply.notified().await;
            }
            if self
                .lose_transition_reply
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::CheckpointStore("transition reply lost".into()));
            }
            Ok(())
        })
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>,
    > {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let mut selected = self.inner.read_backfill_lane(account, scope).await?;
            if self
                .wrong_backfill_selection
                .load(std::sync::atomic::Ordering::SeqCst)
                && let Some(checkpoint) = &mut selected.checkpoint
            {
                checkpoint.partition = bifrost_types::Partition(b"page:0:500".to_vec());
                checkpoint.progress.items_done = 500;
            }
            Ok(selected)
        })
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self.fail_writes.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("ledger write failed".into())) });
        }
        Box::pin(async move {
            self.inner.put_ledger(account, fence, ledger).await?;
            if self
                .lose_ledger_reply
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::CheckpointStore("ledger reply lost".into()));
            }
            Ok(())
        })
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::cursor::DebtLedger, Error>> + Send + 'a>,
    > {
        if self.fail_reads.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("ledger read failed".into())) });
        }
        if self
            .ledger_incompatible
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async {
                Err(Error::LedgerUnreadable(crate::error::LedgerFault::TooNew {
                    found: u32::MAX,
                }))
            });
        }
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        match lane {
            crate::PurgeLane::Change => {
                if self
                    .stall_cursor_deletes
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    self.cursor_delete_entered.notify_one();
                    return Box::pin(std::future::pending());
                }
                if self
                    .fail_cursor_deletes
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Box::pin(async {
                        Err(Error::CheckpointStore("cursor delete failed".into()))
                    });
                }
                if self
                    .refuse_writes_after_cursor_delete
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    self.fail_writes
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
            crate::PurgeLane::Backfill => {
                if self
                    .fail_backfill_deletes
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Box::pin(async { Err(Error::CheckpointStore("delete failed".into())) });
                }
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
        }
    }
}

fn email_scope() -> CursorScope {
    CursorScope::Type(bifrost_types::ObjectType::Email)
}

fn change_cursor(bytes: &[u8]) -> ChangeCursor {
    ChangeCursor {
        scope: email_scope(),
        server_state: bifrost_types::OpaqueChangeState {
            protocol: bifrost_types::ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(crate::cursor::ENGINE_VERSION),
            bytes: bytes.to_vec(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

fn unrepresentable(key: &str) -> bifrost_types::InventoryObligation {
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        bifrost_types::RequestCause::Malformed {
            detail: bifrost_types::DiagnosticText::support_only("unrepresentable"),
        },
    ))
    .try_build()
    .expect("valid account error classification");
    bifrost_types::InventoryObligation::Object {
        key: bifrost_types::ObligationKey(key.as_bytes().to_vec()),
        id: bifrost_types::ObjectId(key.into()),
        error,
        repair: Vec::new(),
    }
}

// These writer protocol tests deliberately retain the raw endpoint to submit
// requests and inspect persistence failures independently of WriterHandle.
fn start_flaky_writer(
    store: Arc<FlakyLedgerStore>,
) -> (mpsc::Sender<WriterRequest>, tokio::task::JoinHandle<()>) {
    start_flaky_writer_on(store, Arc::new(PendingCoverage::new()))
}

fn start_flaky_writer_on(
    store: Arc<FlakyLedgerStore>,
    coverage: Arc<PendingCoverage>,
) -> (mpsc::Sender<WriterRequest>, tokio::task::JoinHandle<()>) {
    let account = AccountId("acct".into());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = mpsc::channel(16);
    let task = tokio::spawn(ack_writer(
        account,
        store as Arc<DynCheckpointStore>,
        control,
        coverage,
        rx,
    ));
    (tx, task)
}

async fn refused_debt_failure_case(fail_load: bool) {
    let store = seeded_store().await;
    store
        .fail_reads
        .store(fail_load, std::sync::atomic::Ordering::SeqCst);
    store
        .fail_writes
        .store(!fail_load, std::sync::atomic::Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let claim = crate::cursor::CoverageClaim::new(
        bifrost_types::InventoryCoverageReport::degraded(
            bifrost_types::CoverageDomain::full(email_scope()),
            vec![unrepresentable("refused")],
        ),
        crate::cursor::WalkGeneration::for_test(7),
    );
    crate::inventory_walk::record_refused_debt(Some(&WriterHandle::new(tx.clone())), claim)
        .await
        .expect("writer retains failed debt");
    store
        .fail_reads
        .store(false, std::sync::atomic::Ordering::SeqCst);
    store
        .fail_writes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    persist_test_cursor(&tx).await.expect("flush ledger");
    let ledger = store
        .inner
        .get_ledger(&AccountId("acct".into()))
        .await
        .expect("ledger");
    assert_eq!(ledger.open_debt().count(), 2);
    drop(tx);
    task.await.expect("writer");
}
#[tokio::test]
async fn barrier_query_preserves_ledger_read_failure() {
    let store = seeded_store().await;
    store
        .fail_reads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(store);
    let (done, recv) = oneshot::channel();
    tx.send(WriterRequest::ScopeBarrierBlocked {
        scope: email_scope(),
        done,
    })
    .await
    .expect("writer alive");
    assert!(matches!(
        recv.await.expect("writer answered"),
        Err(Error::CheckpointStore(_))
    ));
    drop(tx);
    task.await.expect("writer stopped");
}

#[tokio::test]
async fn debt_offered_before_the_ledger_loads_is_kept() {
    refused_debt_failure_case(true).await;
}
#[tokio::test]
async fn refused_debt_survives_a_failed_ledger_write() {
    refused_debt_failure_case(false).await;
}

async fn persist_test_cursor(tx: &mpsc::Sender<WriterRequest>) -> Result<(), Error> {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::PersistEstablished {
        cursor: change_cursor(b"next"),
        stamp: None,
        generation: crate::LaneGeneration::default(),
        row_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("writer answered")
}

async fn seeded_store() -> Arc<FlakyLedgerStore> {
    let store = Arc::new(FlakyLedgerStore {
        inner: crate::cursor::InMemoryCheckpointStore::new(),
        fail_reads: std::sync::atomic::AtomicBool::new(false),
        fail_transitions: std::sync::atomic::AtomicBool::new(false),
        fail_writes: std::sync::atomic::AtomicBool::new(false),
        stall_transition_reply: std::sync::atomic::AtomicBool::new(false),
        transition_committed: tokio::sync::Notify::new(),
        release_transition_reply: tokio::sync::Notify::new(),
        lose_transition_reply: std::sync::atomic::AtomicBool::new(false),
        lose_ledger_reply: std::sync::atomic::AtomicBool::new(false),
        wrong_backfill_selection: std::sync::atomic::AtomicBool::new(false),
        fail_backfill_deletes: std::sync::atomic::AtomicBool::new(false),
        fail_clears: std::sync::atomic::AtomicBool::new(false),
        fail_invalidations: std::sync::atomic::AtomicBool::new(false),
        stall_invalidations: std::sync::atomic::AtomicBool::new(false),
        panic_next_invalidation: std::sync::atomic::AtomicBool::new(false),
        lose_next_invalidation_reply: std::sync::atomic::AtomicBool::new(false),
        invalidation_calls: std::sync::atomic::AtomicUsize::new(0),
        held_retirement: None,
        fail_cursor_deletes: std::sync::atomic::AtomicBool::new(false),
        fail_lineage_reads: std::sync::atomic::AtomicBool::new(false),
        ledger_incompatible: std::sync::atomic::AtomicBool::new(false),
        refuse_writes_after_cursor_delete: std::sync::atomic::AtomicBool::new(false),
        stall_cursor_deletes: std::sync::atomic::AtomicBool::new(false),
        cursor_delete_entered: tokio::sync::Notify::new(),
        change_reads: std::sync::atomic::AtomicUsize::new(0),
        stall_change_read: std::sync::atomic::AtomicBool::new(false),
        change_read_entered: tokio::sync::Notify::new(),
        release_change_read: tokio::sync::Notify::new(),
        stall_claim: std::sync::atomic::AtomicBool::new(false),
        claim_entered: tokio::sync::Notify::new(),
        release_claim: tokio::sync::Notify::new(),
        claim_dropped: std::sync::atomic::AtomicBool::new(false),
    });
    let report = bifrost_types::InventoryCoverageReport::degraded(
        bifrost_types::CoverageDomain::full(email_scope()),
        vec![unrepresentable("owed")],
    );
    let mut ledger = crate::cursor::DebtLedger::default();
    ledger.ingest_debt_only(&report, crate::cursor::WalkGeneration::for_test(1), 1);
    let fence = store
        .inner
        .claim_attachment(&AccountId("acct".into()))
        .await
        .expect("claim seed ownership");
    store
        .inner
        .put_ledger(&AccountId("acct".into()), fence, ledger)
        .await
        .expect("seed debt");
    store
}

#[tokio::test]
async fn a_standalone_writer_aborted_mid_claim_cannot_fence_its_successor() {
    use std::sync::atomic::Ordering;

    let account = AccountId("acct".into());
    let store = seeded_store().await;
    store.stall_claim.store(true, Ordering::SeqCst);
    let control = || {
        let (boundary, _view) = crate::cancel::Boundary::new();
        let (priority, _priority_view) =
            tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
        SyncControl::new(account.clone(), boundary, priority, bandwidth)
    };
    let entered = store.claim_entered.notified();
    let dyn_store = || -> Arc<crate::cursor::DynCheckpointStore> { Arc::clone(&store) as _ };
    let (first, first_task) = WriterHandle::spawn(account.clone(), dyn_store(), control(), 1);
    entered.await;
    first_task.abort();
    let _ = first_task.await;
    drop(first);
    let (second, second_task) = WriterHandle::spawn(account.clone(), dyn_store(), control(), 1);
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    // The aborted writer's claim answers now. Had its caller dropped it, a
    // remote store would still land it, after the successor's.
    store.release_claim.notify_one();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    if store.claim_dropped.load(Ordering::SeqCst) {
        store
            .inner
            .claim_attachment(&account)
            .await
            .expect("the late claim lands");
    }
    second
        .persist_established(change_cursor(b"next"))
        .await
        .expect("the successor still owns the account");
    drop(second);
    second_task.await.expect("writer drained");
}

#[tokio::test]
async fn standalone_writer_seeds_generation_on_ledger_load() {
    let account = AccountId("acct".into());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = control.publication_ledger();
    let (writer, task) = WriterHandle::spawn(account, seeded_store().await, control, 1);

    let ledger = writer.get_ledger().await.expect("load the durable ledger");
    assert!(
        coverage.next_generation() > ledger.latest_generation(),
        "the next walk must be able to discharge restored debt"
    );
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn a_refused_barrier_write_leaves_no_incident_in_the_writer() {
    use std::sync::atomic::Ordering;

    let store = seeded_store().await;
    let scope = email_scope();
    let coverage = Arc::new(PendingCoverage::new());
    let stamp = crate::cursor::coverage::WalkStamp {
        scope: scope.clone(),
        fence: coverage.scope_fence(&scope),
        backfill_floor: None,
        lane_generation: None,
    };
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), coverage);
    let writer = WriterHandle::new(tx);
    let bifrost_types::InventoryObligation::Object { error, .. } = unrepresentable("blocked")
    else {
        unreachable!();
    };
    let incident = crate::cursor::BarrierIncident {
        key: bifrost_types::ObligationKey(b"blocked".to_vec()),
        domain: bifrost_types::CoverageDomain::full(scope.clone()),
        generation: crate::cursor::WalkGeneration::for_test(2),
        failure_label: "blocked-region".into(),
        evidence: error.into(),
        policy: crate::cursor::BarrierPolicy::Undecided,
        resume_from: None,
    };

    store.fail_writes.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.record_barrier(incident.clone(), stamp.clone()).await,
        Ok(Err(Error::CheckpointStore(_)))
    ));
    assert_eq!(writer.get_ledger().await.unwrap().barriers().count(), 0);

    store.fail_writes.store(false, Ordering::SeqCst);
    let debt = bifrost_types::InventoryCoverageReport::degraded(
        bifrost_types::CoverageDomain::full(scope),
        vec![unrepresentable("another")],
    );
    writer
        .record_debt(debt, crate::cursor::WalkGeneration::for_test(2))
        .await
        .unwrap()
        .unwrap();
    let durable = store.get_ledger(&AccountId("acct".into())).await.unwrap();
    assert_eq!(durable.barriers().count(), 0);

    writer
        .record_barrier(incident, stamp)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(writer.get_ledger().await.unwrap().barriers().count(), 1);
    drop(writer);
    task.await.unwrap();
}

async fn provisional_ack_abort_case(case: &str) {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(71),
        cursor: change_cursor(b"provisional"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");

    let mut cursor = change_cursor(b"acked");
    if case == "rejected" {
        cursor.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    }
    store
        .fail_transitions
        .store(case == "failed", std::sync::atomic::Ordering::SeqCst);
    let checkpoint = if case == "backfill" || case == "withheld" {
        Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: email_scope(),
            partition: if case == "withheld" {
                crate::backfill::partitioner::completion_partition()
            } else {
                bifrost_types::Partition(b"page".to_vec())
            },
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                crate::cursor::ENGINE_VERSION,
            ),
        })
    } else {
        Checkpoint::Change(cursor)
    };
    let generation = match &checkpoint {
        Checkpoint::Backfill(_) => {
            store
                .inner
                .read_backfill_lane(&account, &email_scope())
                .await
                .expect("read authority")
                .generation
        }
        _ => {
            store
                .inner
                .read_change_lane(&account, &email_scope())
                .await
                .expect("read authority")
                .generation
        }
    };
    let empty_claim = || crate::cursor::CoverageClaim {
        lane_generation: Some(generation),
        reports: Default::default(),
        generation: crate::cursor::WalkGeneration::for_test(0),
    };
    // "publication": a repair-lane token from another ledger, rejected.
    // "withheld": this marker's own publication minted by a prior attachment,
    // withheld `Unvouchable`. Every other case acknowledges a publication this
    // writer's ledger minted for exactly this checkpoint.
    let publication = match case {
        "publication" => PendingCoverage::new().publish(empty_claim()),
        "withheld" => PendingCoverage::new().register(checkpoint.clone(), empty_claim()),
        _ => coverage.register(checkpoint.clone(), empty_claim()),
    };
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(AckRequest {
        scope: email_scope(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer alive");
    let result = wait.await.expect("ack answered");
    assert_eq!(
        result.is_err(),
        matches!(case, "rejected" | "failed" | "publication")
    );
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(71),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort answered");
    let saved = store
        .inner
        .get_change_cursor(&account, &email_scope())
        .await
        .expect("read cursor");
    if case == "durable" {
        assert_eq!(
            saved.expect("committed cursor").server_state.bytes,
            b"acked"
        );
    } else {
        assert!(saved.is_none(), "{case} ack must preserve abort ownership");
    }
    drop(tx);
    task.await.expect("writer finished");
}

/// A reattach's own replacement inventory can be acknowledged before the
/// reattach inserts the scope's staged cursor. The acknowledged row wins: the
/// insert keeps it out of the attempt's ownership, so an abort leaves the
/// consumer's position in place instead of deleting it.
#[tokio::test]
async fn a_reattach_insert_keeps_a_row_acknowledged_during_its_setup() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));

    let checkpoint = Checkpoint::Change(change_cursor(b"acked"));
    let generation = store
        .inner
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let publication = coverage.register(
        checkpoint.clone(),
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(AckRequest {
        scope: email_scope(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer alive");
    assert_eq!(
        wait.await.expect("ack answered").expect("ack durable"),
        crate::AckOutcome::Durable
    );

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(72),
        cursor: change_cursor(b"replacement"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await
        .expect("insert answered")
        .expect("insert answered ok");

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(72),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort answered");

    let saved = store
        .inner
        .get_change_cursor(&account, &email_scope())
        .await
        .expect("read cursor")
        .expect("the acknowledged row survives the abort");
    assert_eq!(saved.server_state.bytes, b"acked");
    drop(tx);
    task.await.expect("writer finished");
}

/// A commit promotes only the rows its attempt owns in `admitted` and deletes
/// the rest it owns; another attempt's commit touches neither.
#[tokio::test]
async fn a_reattach_commit_deletes_only_its_own_unadmitted_rows() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(81),
        cursor: change_cursor(b"unadmitted"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
    let commit = |attempt, admitted: HashSet<CursorScope>| {
        let tx = tx.clone();
        async move {
            tx.send(WriterRequest::ReattachCommit {
                attempt: crate::engine::ReattachAttempt::for_test(attempt),
                admitted,
            })
            .await
            .expect("writer alive");
            // A commit has no reply: a read behind it is the barrier.
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::GetLedger { done })
                .await
                .expect("writer alive");
            wait.await.expect("ledger answered").expect("ledger");
        }
    };
    let row = || async {
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("durable read")
    };
    commit(82, HashSet::new()).await;
    assert!(
        row().await.is_some(),
        "another attempt's row is not touched"
    );
    commit(81, HashSet::new()).await;
    assert!(
        row().await.is_none(),
        "the owning attempt's unadmitted row is deleted"
    );

    // An admitted row is promoted: a later abort of its attempt spares it.
    let generation = store
        .inner
        .read_change_metadata(&account, &email_scope())
        .await
        .unwrap()
        .generation;
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation,
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(83),
        cursor: change_cursor(b"admitted"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
    commit(83, HashSet::from([email_scope()])).await;
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(83),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort answered");
    assert!(row().await.is_some(), "an admitted row is promoted");
    drop(tx);
    task.await.expect("writer finished");
}

/// A claiming read made under another lifecycle epoch than the row's is shown
/// the row as absent and leaves it with its owner, whose abort still deletes
/// it; one made under the row's own epoch takes it over, as intended.
#[tokio::test]
async fn a_claim_across_a_retirement_does_not_adopt_an_aborting_row() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let epoch = crate::cursor::LifecycleEpoch::for_test(0);
    let insert = |attempt| {
        let tx = tx.clone();
        let store = Arc::clone(&store);
        let account = account.clone();
        async move {
            let generation = store
                .inner
                .read_change_metadata(&account, &email_scope())
                .await
                .unwrap()
                .generation;
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::ReattachInsert {
                generation,
                epoch,
                attempt: crate::engine::ReattachAttempt::for_test(attempt),
                cursor: change_cursor(b"aborting"),
                lineage: None,
                birth_tag: None,
                done,
            })
            .await
            .expect("writer alive");
            wait.await.expect("insert answered").expect("insert landed");
        }
    };
    let claim = |attempt, epoch| {
        let tx = tx.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::GetChangeCursor {
                scope: email_scope(),
                claim_for: Some(ReattachClaim {
                    attempt: crate::engine::ReattachAttempt::for_test(attempt),
                    epoch,
                }),
                done,
            })
            .await
            .expect("writer alive");
            wait.await.expect("read answered").expect("read landed")
        }
    };
    let abort = |attempt| {
        let tx = tx.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::ReattachAbort {
                attempt: crate::engine::ReattachAttempt::for_test(attempt),
                done,
            })
            .await
            .expect("writer alive");
            wait.await.expect("abort answered");
        }
    };
    let row = || async {
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("durable read")
    };

    insert(101).await;
    assert!(claim(102, epoch.after_deletion()).await.is_none());
    abort(101).await;
    assert!(row().await.is_none(), "the owner's abort still deletes it");

    insert(103).await;
    assert!(claim(104, epoch).await.is_some());
    abort(103).await;
    assert!(
        row().await.is_some(),
        "a same-lifecycle claim takes the row over"
    );
    drop(tx);
    task.await.expect("writer finished");
}

/// A dropped reattach's settlement that did not fit the writer queue - a
/// commit past the cutover, or an abort - still reaches the writer ahead of
/// the next attempt's claiming read, so the claim cannot adopt a row the
/// cutover did not install or the abort was about to delete. Bites: a spawned
/// send in place of the posted verdict lets the claim overtake it and take the
/// row over.
#[tokio::test]
async fn a_posted_drop_verdict_is_applied_before_the_next_claim() {
    posted_drop_verdict_case(false).await;
    posted_drop_verdict_case(true).await;
}

async fn posted_drop_verdict_case(abort: bool) {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, rx) = mpsc::channel(1);
    let writer = WriterHandle::new(tx);
    let task = spawn_flaky_writer_task(Arc::clone(&store), writer.inbox(rx));
    writer
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(111),
            change_cursor(b"skipped"),
            None,
        )
        .await
        .expect("insert landed");
    // Fill the queue while the writer task is not polled (current-thread
    // runtime, no yield), so the drop's commit does not fit.
    let (done, _ignored) = oneshot::channel();
    writer
        .tx
        .try_send(WriterRequest::GetLedger { done })
        .expect("room for one");
    let attempt = crate::engine::ReattachAttempt::for_test(111);
    let runtime = tokio::runtime::Handle::current();
    if abort {
        writer.abort_reattach_on_drop(attempt, &runtime);
    } else {
        writer.commit_reattach_on_drop(attempt, HashSet::new(), &runtime);
    }
    assert!(
        writer
            .get_change_cursor(email_scope(), Some(ReattachClaim::for_test(112)))
            .await
            .expect("read")
            .is_none(),
        "the claim must not adopt the uninstalled row (abort: {abort})"
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("durable read")
            .is_none(),
        "the verdict deleted the row"
    );
    drop(writer);
    task.await.expect("writer finished");
}

/// A posted verdict whose flusher never runs is still applied by the writer
/// before it exits.
#[tokio::test]
async fn a_posted_drop_verdict_is_applied_at_writer_exit() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, rx) = mpsc::channel(1);
    let writer = WriterHandle::new(tx);
    let task = spawn_flaky_writer_task(Arc::clone(&store), writer.inbox(rx));
    writer
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(121),
            change_cursor(b"skipped"),
            None,
        )
        .await
        .expect("insert landed");
    let (done, _ignored) = oneshot::channel();
    writer
        .tx
        .try_send(WriterRequest::GetLedger { done })
        .expect("room for one");
    // A runtime that never runs the spawned flush: it is dropped unrun.
    let dead = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    writer.commit_reattach_on_drop(
        crate::engine::ReattachAttempt::for_test(121),
        HashSet::new(),
        dead.handle(),
    );
    dead.shutdown_background();
    drop(writer);
    task.await.expect("writer finished");
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("durable read")
            .is_none(),
        "the writer applied the posted verdict before exiting"
    );
}

/// A refused row whose delete failed is not promoted by a later commit, and no
/// read - a live one or a later reattach's claim - is handed it: the commit
/// owed the lane's purge mark, so while the store keeps refusing the delete
/// every read of the lane fails on the purge rather than answering the row.
#[tokio::test]
async fn a_refused_row_survives_its_commit_unpromoted_and_unread() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(91),
        cursor: change_cursor(b"refused"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
    store
        .fail_cursor_deletes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for admitted in [HashSet::new(), HashSet::from([email_scope()])] {
        tx.send(WriterRequest::ReattachCommit {
            attempt: crate::engine::ReattachAttempt::for_test(91),
            admitted,
        })
        .await
        .expect("writer alive");
    }
    for claim_for in [None, Some(ReattachClaim::for_test(92))] {
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::GetChangeCursor {
            scope: email_scope(),
            claim_for,
            done,
        })
        .await
        .expect("writer alive");
        assert!(
            wait.await.expect("read answered").is_err(),
            "a refused row is handed to no read ({claim_for:?})"
        );
    }
    drop(tx);
    task.await.expect("writer finished");
}

async fn insert_reattach_row(tx: &mpsc::Sender<WriterRequest>, attempt: u64) {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(attempt),
        cursor: change_cursor(b"condemned"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
}

async fn change_mark_durable(store: &FlakyLedgerStore) -> bool {
    store
        .inner
        .get_ledger(&AccountId("acct".into()))
        .await
        .expect("ledger")
        .purge_owed(&email_scope(), crate::cursor::PurgeLane::Change)
}

/// The next attachment, with a store that deletes again: neither a live read
/// nor a reattach's claim resumes the condemned row, and the purge releases
/// the mark.
async fn next_attachment_purges_the_condemned_row(store: &Arc<FlakyLedgerStore>) {
    use std::sync::atomic::Ordering;
    store.fail_cursor_deletes.store(false, Ordering::SeqCst);
    store.stall_cursor_deletes.store(false, Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(store));
    let writer = WriterHandle::new(tx);
    assert!(
        writer
            .get_change_cursor(email_scope(), Some(ReattachClaim::for_test(93)))
            .await
            .expect("the purge lands")
            .is_none(),
        "the next attachment never resumes the condemned row"
    );
    assert!(
        store
            .inner
            .get_change_cursor(&AccountId("acct".into()), &email_scope())
            .await
            .expect("row read")
            .is_none(),
        "the purge deleted the row"
    );
    assert!(!change_mark_durable(store).await, "the mark is released");
    drop(writer);
    task.await.expect("writer drained");
}

/// A reattach verdict's refused delete is recorded durably, not only in the
/// writer's memory: an abort's rollback and a commit's delete of a row its
/// cutover did not install both owe the change-lane purge mark, so a detach
/// does not hand the next attachment the row to resume.
#[tokio::test]
async fn a_refused_reattach_delete_keeps_the_row_unresumable_across_a_detach() {
    use std::sync::atomic::Ordering;
    for commit in [false, true] {
        let store = seeded_store().await;
        let (tx, task) = start_flaky_writer(Arc::clone(&store));
        insert_reattach_row(&tx, 91).await;
        store.fail_cursor_deletes.store(true, Ordering::SeqCst);
        if commit {
            tx.send(WriterRequest::ReattachCommit {
                attempt: crate::engine::ReattachAttempt::for_test(91),
                admitted: HashSet::new(),
            })
            .await
            .expect("writer alive");
        } else {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::ReattachAbort {
                attempt: crate::engine::ReattachAttempt::for_test(91),
                done,
            })
            .await
            .expect("writer alive");
            wait.await.expect("abort answered");
        }
        drop(tx);
        task.await.expect("writer drained");
        assert!(
            store
                .inner
                .get_change_cursor(&AccountId("acct".into()), &email_scope())
                .await
                .expect("row read")
                .is_some(),
            "the refused delete left the row (commit: {commit})"
        );
        assert!(
            change_mark_durable(&store).await,
            "the condemnation is durable (commit: {commit})"
        );
        next_attachment_purges_the_condemned_row(&store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn control_boundary_reports_a_stalled_store_call_and_writer_exit() {
    use crate::Control;
    use bifrost_types::RecoveryClass;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary.clone(), priority, bandwidth);
    let budget = Duration::from_secs(7);
    control.set_writer_step_budget(budget);
    let activity = control.begin_activity().expect("running activity");
    let (tx, rx) = mpsc::channel(16);
    let task = tokio::spawn(ack_writer(
        account,
        Arc::clone(&store) as Arc<DynCheckpointStore>,
        control.clone(),
        Arc::new(PendingCoverage::new()),
        rx,
    ));

    insert_reattach_row(&tx, 91).await;
    store.stall_cursor_deletes.store(true, Ordering::SeqCst);
    let (done, _wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(91),
        done,
    })
    .await
    .expect("writer alive");
    store.cursor_delete_entered.notified().await;
    let started = tokio::time::Instant::now();
    let error = tokio::time::timeout(budget * 2, control.checkpoint_now())
        .await
        .expect("the checkpoint wait answers on a stalled store call")
        .expect_err("activity is still outstanding");
    assert!(matches!(error.recovery(), RecoveryClass::Retry(_)));
    assert_eq!(started.elapsed(), budget);
    assert_eq!(boundary.snapshot(), crate::cancel::BoundaryRequest::Run);

    let mut pause = control.pause();
    assert!(matches!(
        futures::poll!(&mut pause),
        std::task::Poll::Ready(Err(_))
    ));
    assert_eq!(boundary.snapshot(), crate::cancel::BoundaryRequest::Pause);

    task.abort();
    let _ = task.await;
    assert!(matches!(
        futures::poll!(control.checkpoint_now()),
        std::task::Poll::Ready(Err(error)) if matches!(error.recovery(), RecoveryClass::Retry(_))
    ));
    drop(activity);
    assert!(control.checkpoint_now().await.is_ok());
}

/// A verdict whose delete is still pending when detach aborts the writer
/// never answers `Err`, so the mark must be durable before the delete starts.
#[tokio::test]
async fn a_reattach_delete_aborted_mid_flight_keeps_the_row_unresumable() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    store.stall_cursor_deletes.store(true, Ordering::SeqCst);
    let entered = store.cursor_delete_entered.notified();
    let (done, _wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(91),
        done,
    })
    .await
    .expect("writer alive");
    entered.await;
    task.abort();
    let _ = task.await;
    assert!(
        change_mark_durable(&store).await,
        "the mark was written before the delete began"
    );
    next_attachment_purges_the_condemned_row(&store).await;
}

fn spawn_flaky_writer_task(
    store: Arc<FlakyLedgerStore>,
    inbox: WriterInbox,
) -> tokio::task::JoinHandle<()> {
    let account = AccountId("acct".into());
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    tokio::spawn(ack_writer(
        account,
        store as Arc<DynCheckpointStore>,
        control,
        coverage,
        inbox,
    ))
}

#[tokio::test]
async fn a_live_read_neither_sees_nor_adopts_an_unsettled_reattach_row() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(71),
        cursor: change_cursor(b"never-live"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
    // The live scope's ordinary read is shown the provisional row as absent.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::GetChangeCursor {
        scope: email_scope(),
        claim_for: None,
        done,
    })
    .await
    .expect("writer alive");
    assert!(
        wait.await
            .expect("read answered")
            .expect("read landed")
            .is_none()
    );
    // It establishes fresh and persists its own row, which takes the row
    // over from the aborting attempt.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::PersistEstablished {
        cursor: change_cursor(b"live"),
        stamp: None,
        generation: crate::LaneGeneration::default(),
        row_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await
        .expect("persist answered")
        .expect("persist landed");
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(71),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort answered");
    let saved = store
        .inner
        .get_change_cursor(&account, &email_scope())
        .await
        .expect("durable read")
        .expect("live row survives the abort");
    assert_eq!(saved.server_state.bytes, b"live");
    drop(tx);
    task.await.expect("writer finished");
}

#[tokio::test]
async fn a_live_read_alone_leaves_an_aborted_reattach_row_to_its_rollback() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachInsert {
        generation: crate::LaneGeneration::default(),
        epoch: crate::cursor::LifecycleEpoch::for_test(0),
        attempt: crate::engine::ReattachAttempt::for_test(71),
        cursor: change_cursor(b"never-live"),
        lineage: None,
        birth_tag: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("insert answered").expect("insert landed");
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::GetChangeCursor {
        scope: email_scope(),
        claim_for: None,
        done,
    })
    .await
    .expect("writer alive");
    assert!(
        wait.await
            .expect("read answered")
            .expect("read landed")
            .is_none()
    );
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(71),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort answered");
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("durable read")
            .is_none()
    );
    drop(tx);
    task.await.expect("writer finished");
}

#[tokio::test]
async fn a_rejected_ack_preserves_provisional_abort_ownership() {
    provisional_ack_abort_case("rejected").await;
}

#[tokio::test]
async fn an_invalid_publication_ack_preserves_provisional_abort_ownership() {
    provisional_ack_abort_case("publication").await;
}

#[tokio::test]
async fn a_failed_ack_preserves_provisional_abort_ownership() {
    provisional_ack_abort_case("failed").await;
}

#[tokio::test]
async fn a_durable_change_ack_survives_provisional_abort() {
    provisional_ack_abort_case("durable").await;
}

#[tokio::test]
async fn a_backfill_ack_does_not_promote_a_provisional_change_cursor() {
    provisional_ack_abort_case("backfill").await;
}

#[tokio::test]
async fn a_withheld_ack_preserves_provisional_abort_ownership() {
    provisional_ack_abort_case("withheld").await;
}

#[tokio::test]
async fn unread_ledger_refuses_writes_then_recovers_without_erasing_debt() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    store
        .fail_reads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    assert!(persist_test_cursor(&tx).await.is_err());
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(AckRequest {
        scope: email_scope(),
        checkpoint: Checkpoint::Change(change_cursor(b"acked")),
        // Refused before any lookup: the ledger is unread.
        publication: crate::cursor::PendingCoverage::new()
            .publish_without_report(crate::cursor::WalkGeneration::for_test(0)),
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer alive");
    assert!(wait.await.expect("ack answered").is_err());
    assert!(persist_test_cursor(&tx).await.is_err());
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none()
    );
    let key = bifrost_types::ObligationKey(b"owed".to_vec());
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .entry(&key)
            .is_some()
    );
    store
        .fail_reads
        .store(false, std::sync::atomic::Ordering::SeqCst);
    persist_test_cursor(&tx).await.expect("recovered read");
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_some()
    );
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .entry(&key)
            .expect("debt retained")
            .is_open()
    );
    drop(tx);
    task.await.expect("writer exits");
}

/// Release lifts only a barrier block: a blocked debt entry (whose block may be
/// the automatic one an exhausted lineage budget set) and a waived barrier
/// (the terminal, audited policy) both answer `false` and stay as they were.
#[tokio::test]
async fn release_touches_neither_entry_blocks_nor_waivers() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let entry_key = bifrost_types::ObligationKey(b"owed".to_vec());
    let wall = bifrost_types::ObligationKey(b"wall".to_vec());
    let bifrost_types::InventoryObligation::Object { error, .. } = unrepresentable("wall") else {
        unreachable!();
    };
    let mut ledger = store.inner.get_ledger(&account).await.expect("ledger");
    ledger.record_barrier(crate::cursor::BarrierIncident {
        key: wall.clone(),
        domain: bifrost_types::CoverageDomain::full(email_scope()),
        generation: crate::cursor::WalkGeneration::for_test(2),
        failure_label: "wall".into(),
        evidence: error.into(),
        policy: crate::cursor::BarrierPolicy::Undecided,
        resume_from: None,
    });
    assert!(ledger.waive(&wall, "operator".into(), 2));
    assert!(ledger.block(&entry_key));
    let fence = store
        .inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .inner
        .put_ledger(&account, fence, ledger)
        .await
        .expect("seed");
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    for key in [&entry_key, &wall] {
        assert!(
            !writer
                .operator_decision(key.clone(), OperatorDecision::Release)
                .await
                .expect("answered")
        );
    }
    let ledger = store.inner.get_ledger(&account).await.expect("durable");
    assert_eq!(
        ledger.entry(&entry_key).expect("seeded").policy,
        crate::cursor::EntryPolicy::OperatorBlocked
    );
    assert!(
        ledger
            .barriers()
            .next()
            .expect("incident")
            .policy
            .is_waived()
    );
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn failed_operator_decisions_do_not_leak_into_later_writes() {
    for decision in [
        OperatorDecision::Waive {
            by: "operator".into(),
            at_unix_seconds: 2,
        },
        OperatorDecision::Block,
    ] {
        let store = seeded_store().await;
        let account = AccountId("acct".into());
        let key = bifrost_types::ObligationKey(b"owed".to_vec());
        let original = store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .entry(&key)
            .expect("seeded")
            .policy
            .clone();
        let (tx, task) = start_flaky_writer(Arc::clone(&store));
        store
            .fail_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::OperatorDecision {
            key: key.clone(),
            decision: decision.clone(),
            done,
        })
        .await
        .expect("writer alive");
        assert!(wait.await.expect("answered").is_err());
        store
            .fail_writes
            .store(false, std::sync::atomic::Ordering::SeqCst);
        persist_test_cursor(&tx).await.expect("unrelated write");
        assert_eq!(
            store
                .inner
                .get_ledger(&account)
                .await
                .expect("read")
                .entry(&key)
                .expect("retained")
                .policy,
            original
        );
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::OperatorDecision {
            key: key.clone(),
            decision,
            done,
        })
        .await
        .expect("writer alive");
        assert!(wait.await.expect("answered").expect("retry persisted"));
        assert_ne!(
            store
                .inner
                .get_ledger(&account)
                .await
                .expect("read")
                .entry(&key)
                .expect("retained")
                .policy,
            original
        );
        drop(tx);
        task.await.expect("writer exits");
    }
}

#[tokio::test]
async fn failed_ack_proof_does_not_leak_into_an_unrelated_write() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let mut ledger = store.inner.get_ledger(&account).await.expect("seeded");
    let coverage = PendingCoverage::new();
    let checkpoint = Checkpoint::Change(change_cursor(b"proof"));
    let generation = store
        .inner
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let publication = coverage.register(
        checkpoint.clone(),
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
                email_scope(),
            )),
            crate::cursor::WalkGeneration::for_test(2),
        )
        .with_test_generation(generation),
    );
    let request = AckRequest {
        scope: email_scope(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: None,
    };
    let shared = Arc::clone(&store);
    let erased = Arc::new(FencedStore::claim(shared, &account).await.expect("claim"));
    store
        .fail_transitions
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        persist_ack_request(
            &account,
            &erased,
            &coverage,
            &mut ledger,
            &request,
            &mut HashMap::new(),
            &mut super::BackfillPermits::default(),
            &mut HashMap::new(),
        )
        .await
        .is_err()
    );
    assert_eq!(ledger.open_debt().count(), 1);
    erased
        .reconcile_ledger(&account, &mut ledger)
        .await
        .expect("reconcile the refused acknowledgement");
    super::persist_ledger_only(&account, &erased, &ledger)
        .await
        .expect("unrelated ledger write");
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .open_debt()
            .count(),
        1
    );
    store
        .fail_transitions
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        persist_ack_request(
            &account,
            &erased,
            &coverage,
            &mut ledger,
            &request,
            &mut HashMap::new(),
            &mut super::BackfillPermits::default(),
            &mut HashMap::new(),
        )
        .await
        .is_ok()
    );
    assert_eq!(ledger.open_debt().count(), 0);
}

/// A transition that commits coverage proof and then loses its reply: the
/// writer adopts the committed ledger at reconciliation, so its next ledger
/// write cannot put back the debt the proof discharged, and a sticky mark
/// accrued while the reply was unresolved survives the adoption. Bites:
/// reconciling marks only leaves the debt in the writer's copy, and the
/// unrelated write restores it durably.
#[tokio::test]
async fn lost_reply_reconciliation_keeps_committed_coverage_proof() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let shared = Arc::clone(&store);
    let erased = Arc::new(FencedStore::claim(shared, &account).await.expect("claim"));
    let mut ledger = erased.get_ledger(&account).await.expect("seeded");
    let coverage = PendingCoverage::new();
    let checkpoint = Checkpoint::Change(change_cursor(b"proof"));
    let generation = store
        .inner
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let publication = coverage.register(
        checkpoint.clone(),
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
                email_scope(),
            )),
            crate::cursor::WalkGeneration::for_test(2),
        )
        .with_test_generation(generation),
    );
    let request = AckRequest {
        scope: email_scope(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: None,
    };
    store
        .lose_transition_reply
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        persist_ack_request(
            &account,
            &erased,
            &coverage,
            &mut ledger,
            &request,
            &mut HashMap::new(),
            &mut super::BackfillPermits::default(),
            &mut HashMap::new(),
        )
        .await
        .is_err()
    );
    assert_eq!(ledger.open_debt().count(), 1, "the reply was lost");
    let other = CursorScope::Folder(bifrost_types::FolderId("other".into()));
    erased
        .accrue(&mut ledger)
        .owe_purge(&other, PurgeLane::Backfill);
    erased
        .reconcile_ledger(&account, &mut ledger)
        .await
        .expect("reconcile the lost reply");
    assert_eq!(ledger.open_debt().count(), 0, "committed proof adopted");
    assert!(
        ledger.purge_owed(&other, PurgeLane::Backfill),
        "mark accrued meanwhile kept"
    );
    super::persist_ledger_only(&account, &erased, &ledger)
        .await
        .expect("unrelated ledger write");
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .open_debt()
            .count(),
        0
    );
}

/// The ingress attempt of a lane retirement runs detached: a store that never
/// answers it cannot hold the caller (the lifecycle reader), whose deletion
/// marks and later events wait on it. Bites: awaiting the ingress
/// invalidation inline never returns.
#[tokio::test(start_paused = true)]
async fn a_stalled_ingress_invalidation_does_not_hold_its_caller() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    store
        .stall_invalidations
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let backend: Arc<DynCheckpointStore> = Arc::clone(&store) as _;
    let fenced = Arc::new(FencedStore::claim(backend, &account).await.expect("claim"));
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    control.bind_retirement_store(&fenced);
    let op = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        control.retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change]),
    )
    .await
    .expect("the caller is not held by the stalled store");
    assert!(op.is_some());
    assert!(matches!(
        control
            .lane_retirements()
            .admit(&scope, &[PurgeLane::Change]),
        Err(Error::LaneRetirementPending)
    ));
}

/// A control bound to an attachment's store and served by its writer, for
/// the value form of `record_checkpoint`.
async fn value_record_writer(
    store: &Arc<FlakyLedgerStore>,
    account: &AccountId,
) -> (
    Arc<FencedStore>,
    SyncControl,
    WriterHandle,
    tokio::task::JoinHandle<()>,
) {
    let backend: Arc<DynCheckpointStore> = Arc::clone(store) as _;
    let fenced = Arc::new(FencedStore::claim(backend, account).await.expect("claim"));
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    control.bind_retirement_store(&fenced);
    let (tx, rx) = mpsc::channel(4);
    let writer = WriterHandle::new(tx);
    let task = tokio::spawn(ack_writer(
        account.clone(),
        WriterStore::Claimed(Arc::clone(&fenced)),
        control.clone(),
        control.publication_ledger(),
        writer.inbox(rx),
    ));
    (fenced, control, writer, task)
}

/// On a control bound to an attachment's store, the value-only
/// `record_checkpoint` announces only with the lane authority the writer
/// needs: a lane generation the store still holds, the exact row the store
/// holds, and no retirement pending. Bites: the ungated form announces every
/// one of these.
#[tokio::test]
async fn a_bound_record_checkpoint_announces_only_with_lane_authority() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fenced, control, _writer, _task) = value_record_writer(&store, &account).await;
    let checkpoint = Checkpoint::Change(change_cursor(b"recorded"));
    fenced
        .apply_transition(
            &account,
            crate::cursor::store::CheckpointTransition {
                row_tag: None,
                expected_generation: None,
                checkpoint: checkpoint.clone(),
                ledger: store.inner.get_ledger(&account).await.unwrap(),
            },
        )
        .await
        .expect("seed the row");
    let current = fenced
        .read_change_metadata(&account, &scope)
        .await
        .expect("read the lane")
        .generation;
    let announced = || control.durable_snapshot();
    let retired = crate::LaneGeneration {
        lane: current.lane + 1,
        ..current
    };

    assert!(!control.record_checkpoint(checkpoint.clone(), None).await);
    assert!(
        !control
            .record_checkpoint(checkpoint.clone(), Some(retired))
            .await
    );
    assert_eq!(announced(), crate::DurableCheckpointSet::default());

    assert!(
        control
            .record_checkpoint(checkpoint.clone(), Some(current))
            .await
    );
    assert_eq!(
        announced(),
        crate::DurableCheckpointSet::new(vec![checkpoint.clone()])
    );

    // The retirement stays pending, so the exact row is still stored at its
    // generation: only the registry's admission can refuse it.
    store
        .stall_invalidations
        .store(true, std::sync::atomic::Ordering::SeqCst);
    control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .expect("retirement registered");
    assert!(
        !tokio::time::timeout(
            std::time::Duration::from_secs(5),
            control.record_checkpoint(checkpoint.clone(), Some(current)),
        )
        .await
        .expect("the writer serves the request")
    );
    // Registering the retirement forgot the lane's announced checkpoint, and
    // the gated record announced nothing in its place.
    assert_eq!(announced(), crate::DurableCheckpointSet::default());
}

/// A quarantine's cut condemns the scope's change row though the disable
/// owes it no purge mark: from the cut, with the writer's reset still queued
/// or its delete failed (here: never sent, so the exact row is still stored
/// at its generation), no door announces the row, and the cut withdraws one
/// announced before it. Only an establishment installing the scope again
/// makes it reportable. Bites: without the embargo the value form announces
/// the condemned row, and the token door's shared admission does too.
#[tokio::test]
async fn a_quarantined_scope_withholds_its_change_row_until_reestablished() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fenced, control, _writer, _task) = value_record_writer(&store, &account).await;
    let cursor = change_cursor(b"recorded");
    let checkpoint = Checkpoint::Change(cursor.clone());
    fenced
        .apply_transition(
            &account,
            crate::cursor::store::CheckpointTransition {
                row_tag: None,
                expected_generation: None,
                checkpoint: checkpoint.clone(),
                ledger: store.inner.get_ledger(&account).await.unwrap(),
            },
        )
        .await
        .expect("seed the row");
    let current = fenced
        .read_change_metadata(&account, &scope)
        .await
        .expect("read the lane")
        .generation;
    let registry = crate::cursor::CursorRegistry::new();
    let registered = || crate::cursor::RegisteredCursor {
        cursor: cursor.clone(),
        lane_generation: Some(current),
        chain: None,
        continuity_lost: false,
    };
    assert!(registry.put_if(registered(), || true));
    assert!(
        control
            .record_checkpoint(checkpoint.clone(), Some(current))
            .await
    );
    let announced = || control.durable_snapshot();
    assert_eq!(
        announced(),
        crate::DurableCheckpointSet::new(vec![checkpoint.clone()])
    );

    registry.retire_out_of_service(&scope, &control);
    assert_eq!(
        announced(),
        crate::DurableCheckpointSet::default(),
        "the cut withdraws the row announced before it"
    );
    assert!(
        !control
            .record_checkpoint(checkpoint.clone(), Some(current))
            .await,
        "the value form must not announce a condemned row"
    );
    assert!(
        !control.announce_durable(checkpoint.clone()),
        "nor may a committed acknowledgement"
    );
    assert_eq!(announced(), crate::DurableCheckpointSet::default());

    // Re-establishment resumes the surviving row: reportable again.
    assert!(registry.put_if(registered(), || true));
    assert!(
        control
            .record_checkpoint(checkpoint.clone(), Some(current))
            .await
    );
    assert_eq!(
        announced(),
        crate::DurableCheckpointSet::new(vec![checkpoint])
    );
}

/// The value form announces only the row the store holds now. A writer
/// replacement that keeps the lane generation (a same-lane overwrite) leaves
/// the old value's generation current, and the old generation-only gate put
/// the replaced row back into the pause snapshot after the writer's store
/// door had forgotten it. Bites: comparing the generation alone announces
/// the replaced row.
#[tokio::test]
async fn a_bound_record_checkpoint_refuses_a_row_replaced_under_its_generation() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fenced, control, _writer, _task) = value_record_writer(&store, &account).await;
    let replaced = Checkpoint::Change(change_cursor(b"replaced"));
    let replacement = Checkpoint::Change(change_cursor(b"replacement"));
    for checkpoint in [&replaced, &replacement] {
        fenced
            .apply_transition(
                &account,
                crate::cursor::store::CheckpointTransition {
                    row_tag: None,
                    expected_generation: None,
                    checkpoint: checkpoint.clone(),
                    ledger: store.inner.get_ledger(&account).await.unwrap(),
                },
            )
            .await
            .expect("write the row");
    }
    let current = fenced
        .read_change_metadata(&account, &scope)
        .await
        .expect("read the lane")
        .generation;

    assert!(!control.record_checkpoint(replaced, Some(current)).await);
    assert_eq!(
        control.durable_snapshot(),
        crate::DurableCheckpointSet::default()
    );
}

/// Two acknowledgements of one chain both commit with lost replies, and the
/// consumer retries the older: the stored deeper row covers it, so the retry
/// is answered durable and writes nothing, and a retry of the newer one is
/// settled as the row it already is. Bites: without the stored-row check the
/// older retry writes its position back over the newer row.
#[tokio::test]
async fn a_retried_older_acknowledgement_does_not_rewind_its_chain() {
    use std::sync::atomic::Ordering;

    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let writer = WriterHandle::new(tx);
    // The writer's ledger load binds the coverage ledger to the account.
    writer.get_ledger().await.expect("ledger loads");
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let generation = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap()
        .generation;
    let first = crate::cursor::ChainPosition::start(None).next();
    let publish = |bytes: &[u8], chain| {
        control
            .publish_live_checkpoint(
                Checkpoint::Change(change_cursor(bytes)),
                coverage.scope_fence(&scope),
                &crate::cursor::coverage::LineageClaim::Announcing(None),
                Some(generation),
                Some(chain),
            )
            .expect("live publication")
    };
    let older = publish(b"older", first);
    let newer = publish(b"newer", first.next());
    for token in [&older, &newer] {
        store.lose_transition_reply.store(true, Ordering::SeqCst);
        assert!(matches!(
            writer.ack(token.clone()).await,
            Err(Error::AckStore(_))
        ));
    }
    let stored = || async {
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .unwrap()
    };
    assert_eq!(stored().await, Some(change_cursor(b"newer")));

    assert!(matches!(
        writer.ack(older).await,
        Ok(crate::AckOutcome::Durable)
    ));
    assert_eq!(
        stored().await,
        Some(change_cursor(b"newer")),
        "the retried older acknowledgement rewound the row"
    );
    assert!(matches!(
        writer.ack(newer).await,
        Ok(crate::AckOutcome::Durable)
    ));
    assert_eq!(stored().await, Some(change_cursor(b"newer")));
    drop(writer);
    task.await.unwrap();
}

/// The drive restarts a rootless chain past a page no receiver took, and a
/// row of the new chain commits; a lost-reply retry of an old-chain position
/// is then covered by the recorded restart and writes nothing. A chain the
/// drive never restarted onto still orders nothing. Bites: without the
/// recorded successor the retry writes its older position over the newer row.
#[tokio::test]
async fn a_retried_acknowledgement_from_before_a_rootless_restart_does_not_rewind() {
    use std::sync::atomic::Ordering;

    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let writer = WriterHandle::new(tx);
    writer.get_ledger().await.expect("ledger loads");
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let generation = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap()
        .generation;
    let publish = |bytes: &[u8], chain| {
        control
            .publish_live_checkpoint(
                Checkpoint::Change(change_cursor(bytes)),
                coverage.scope_fence(&scope),
                &crate::cursor::coverage::LineageClaim::Announcing(None),
                Some(generation),
                Some(chain),
            )
            .expect("live publication")
    };
    let old_chain = crate::cursor::ChainPosition::start(None).next();
    let older = publish(b"older", old_chain);
    let restarted = crate::cursor::ChainPosition::start(None);
    coverage.record_chain_successor(&scope, generation, old_chain.tag.epoch, restarted.tag.epoch);
    let newer = publish(b"newer", restarted.next());
    for token in [&older, &newer] {
        store.lose_transition_reply.store(true, Ordering::SeqCst);
        assert!(matches!(
            writer.ack(token.clone()).await,
            Err(Error::AckStore(_))
        ));
    }
    let stored = || async {
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .unwrap()
    };
    assert_eq!(stored().await, Some(change_cursor(b"newer")));
    assert!(matches!(
        writer.ack(older).await,
        Ok(crate::AckOutcome::Durable)
    ));
    assert_eq!(
        stored().await,
        Some(change_cursor(b"newer")),
        "the retried pre-restart acknowledgement rewound the row"
    );

    // A sibling chain with no recorded restart edge is not ordered.
    let unrelated = publish(
        b"unrelated",
        crate::cursor::ChainPosition::start(None).next(),
    );
    assert!(matches!(
        writer.ack(unrelated).await,
        Ok(crate::AckOutcome::Durable)
    ));
    assert_eq!(stored().await, Some(change_cursor(b"unrelated")));
    drop(writer);
    task.await.unwrap();
}

/// A retirement the store refused stays gated only until the store recovers:
/// the writer retries it on a timer, without a new post, request or close.
/// Bites: with only the posted wake and the close drain, the lane stays gated
/// for the life of the writer.
#[tokio::test(start_paused = true)]
async fn a_refused_retirement_is_retried_after_the_store_recovers() {
    use std::sync::atomic::Ordering;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    let op = crate::RetirementOp::new(fence, 1);
    store.fail_invalidations.store(true, Ordering::SeqCst);
    store.fail_writes.store(true, Ordering::SeqCst);
    control
        .lane_retirements()
        .post(&control, op, vec![scope.clone()], vec![PurgeLane::Change]);
    assert!(matches!(
        writer.read_change_lane(scope.clone()).await,
        Err(Error::LaneRetirementPending)
    ));
    store.fail_invalidations.store(false, Ordering::SeqCst);
    store.fail_writes.store(false, Ordering::SeqCst);
    tokio::time::sleep(std::time::Duration::from_secs(120)).await;
    assert!(
        control
            .lane_retirements()
            .admit(&scope, &[PurgeLane::Change])
            .is_ok(),
        "the timed retry resolved the retirement"
    );
    let durable = store.inner.get_ledger(&account).await.expect("read ledger");
    let [demand] = durable.rebaseline_demands() else {
        panic!("expected the restart demand before the lane reopened");
    };
    assert_eq!(demand.target, crate::RebaselineTarget::Scope(scope));
    assert_eq!(demand.reason, crate::RebaselineReason::RestartScope);
    drop(writer);
    task.await.unwrap();
}

/// The binding a repair planned now against `key` carries, read from the
/// writer's own ledger.
async fn binding_of(
    tx: &mpsc::Sender<WriterRequest>,
    key: &bifrost_types::ObligationKey,
) -> crate::cursor::RepairBinding {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::GetLedger { done })
        .await
        .expect("writer alive");
    wait.await
        .expect("writer answered")
        .expect("ledger read")
        .entry(key)
        .expect("entry")
        .observations()[0]
        .repair_binding()
}

#[tokio::test]
async fn failed_repair_resolutions_do_not_leak_into_later_writes() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let key = bifrost_types::ObligationKey(b"owed".to_vec());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let binding = binding_of(&tx, &key).await;
    let resolution = || crate::repair::RepairResolution::Irrelevant {
        key: key.clone(),
        detail: "the object is no longer owed".into(),
        binding,
    };

    store
        .fail_writes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ApplyRepair {
        resolutions: vec![resolution()],
        publication: None,
        done,
    })
    .await
    .expect("writer alive");
    assert!(wait.await.expect("repair answered").is_err());

    store
        .fail_writes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    persist_test_cursor(&tx)
        .await
        .expect("unrelated write after failed repair");
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read ledger")
            .entry(&key)
            .expect("debt retained")
            .is_open()
    );

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ApplyRepair {
        resolutions: vec![resolution()],
        publication: None,
        done,
    })
    .await
    .expect("writer alive");
    wait.await
        .expect("repair answered")
        .expect("repair retry persisted");
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("read ledger")
            .entry(&key)
            .expect("resolved debt retained for audit")
            .is_open()
    );

    drop(tx);
    task.await.expect("writer exits");
}

/// A writer turn answers how many sightings it closed, from its own verdicts:
/// a split the ledger refuses and a result whose binding went stale count
/// nothing, though the account answered both.
#[tokio::test]
async fn an_apply_turn_counts_only_what_the_ledger_closed() {
    let store = seeded_store().await;
    let key = bifrost_types::ObligationKey(b"owed".to_vec());
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let binding = binding_of(&tx, &key).await;
    let apply = |resolution: crate::repair::RepairResolution| {
        let tx = tx.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::ApplyRepair {
                resolutions: vec![resolution],
                publication: None,
                done,
            })
            .await
            .expect("writer alive");
            wait.await
                .expect("repair answered")
                .expect("repair persisted")
        }
    };

    // An empty residual with no proof accounts for nothing: refused.
    let refused = apply(crate::repair::RepairResolution::Replaced {
        key: key.clone(),
        proof: Box::new(bifrost_types::RegionRepairProof::Partitioned {
            proved: Vec::new(),
            residual: Vec::new(),
            authority: "test".into(),
        }),
        binding,
        needs_delivery: false,
    })
    .await;
    assert_eq!(refused, 0, "a refused split closed nothing");

    // A covering proof that does not cover the bound sighting closes nothing,
    // and is charged as the refused split was: uncharged, an account answering
    // every pass with it would keep the sighting planned for ever.
    let attempts = || {
        let tx = tx.clone();
        let key = key.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::GetLedger { done })
                .await
                .expect("writer alive");
            wait.await
                .expect("writer answered")
                .expect("ledger read")
                .lineage_budget(&key)
                .expect("lineage row")
                .attempts
        }
    };
    let before = attempts().await;
    let not_covering = apply(crate::repair::RepairResolution::Replaced {
        key: key.clone(),
        proof: Box::new(bifrost_types::RegionRepairProof::CoveredBy {
            domain: bifrost_types::CoverageDomain::full(CursorScope::Folder(
                bifrost_types::FolderId("elsewhere".into()),
            )),
        }),
        binding,
        needs_delivery: false,
    })
    .await;
    assert_eq!(not_covering, 0, "a non-covering proof closed nothing");
    assert_eq!(
        attempts().await,
        before + 1,
        "and its lineage was charged for it"
    );

    let irrelevant = || crate::repair::RepairResolution::Irrelevant {
        key: key.clone(),
        detail: "the object is no longer owed".into(),
        binding,
    };
    assert_eq!(apply(irrelevant()).await, 1);
    assert_eq!(
        apply(irrelevant()).await,
        0,
        "the binding is stale once its sighting closed"
    );

    drop(tx);
    task.await.expect("writer exits");
}

/// A repair acknowledgement whose ledger write fails keeps its parked
/// resolutions, so retrying the same acknowledgement applies them - even after
/// another repair pass has settled and raised the shared repair watermark over
/// this token.
#[tokio::test]
async fn a_failed_repair_acknowledgement_reapplies_on_retry() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let key = bifrost_types::ObligationKey(b"owed".to_vec());
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let acknowledge = |publication: crate::cursor::AckToken| {
        let tx = tx.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::AcknowledgePublication { publication, done })
                .await
                .expect("writer alive");
            wait.await.expect("acknowledgement answered")
        }
    };

    let (delivery, mut consumer) = repair_delivery(&coverage);
    let first = stage_repair(
        &tx,
        &delivery,
        &mut consumer,
        vec![crate::repair::RepairResolution::Irrelevant {
            key: key.clone(),
            detail: "the object is no longer owed".into(),
            binding: binding_of(&tx, &key).await,
        }],
    )
    .await;

    store
        .fail_writes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        acknowledge(first.clone()).await,
        Err(Error::AckStore(_))
    ));
    store
        .fail_writes
        .store(false, std::sync::atomic::Ordering::SeqCst);

    // A later pass settles and raises the repair watermark over `first`.
    let later = stage_repair(&tx, &delivery, &mut consumer, Vec::new()).await;
    acknowledge(later).await.expect("later pass acknowledged");

    acknowledge(first).await.expect("retry applied");
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("read ledger")
            .entry(&key)
            .expect("resolved debt retained for audit")
            .is_open(),
        "the retried acknowledgement must apply the parked resolutions"
    );

    drop(tx);
    task.await.expect("writer exits");
}

/// A delivery gate bound to `coverage`, with one numbered receiver.
fn repair_delivery(
    coverage: &Arc<PendingCoverage>,
) -> (
    Arc<crate::delivery::ChangeDelivery>,
    crate::delivery::ChangesReceiver,
) {
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(64));
    // No boundary waiter here, so a control over the writer's ledger is all
    // the subscription needs.
    let consumer = delivery.subscribe(crate::delivery::tests::lag_test_control_over(Arc::clone(
        coverage,
    )));
    (delivery, consumer)
}

/// Run one repair pass's writer turn and return the token its batch carried.
async fn stage_repair(
    tx: &mpsc::Sender<WriterRequest>,
    delivery: &Arc<crate::delivery::ChangeDelivery>,
    consumer: &mut crate::delivery::ChangesReceiver,
    resolutions: Vec<crate::repair::RepairResolution>,
) -> crate::cursor::AckToken {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ApplyRepair {
        resolutions,
        publication: Some(crate::repair::RepairPublication {
            reservation: delivery.try_reserve().unwrap(),
            fence: None,
            boundary: None,
            scope: email_scope(),
            ids: vec![bifrost_types::ObjectId("recovered".into())],
        }),
        done,
    })
    .await
    .expect("writer alive");
    assert_eq!(
        wait.await.expect("repair answered").expect("parked"),
        0,
        "a parked turn closes nothing until the acknowledgement"
    );
    consumer
        .try_recv()
        .expect("the batch reached the numbered receiver")
        .ack_token()
        .expect("an acknowledgeable batch")
        .clone()
}

/// A consumer that reads repair batches and never acknowledges them: the
/// parked passes stay capped, and an evicted pass's coverage claim leaves with
/// it, so the ledger's outstanding claims are capped too.
#[tokio::test]
async fn an_evicted_repair_pass_retires_its_claim() {
    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let (delivery, mut consumer) = repair_delivery(&coverage);

    for _ in 0..=super::repair::PARKED_REPAIR_CAP {
        let _token = stage_repair(&tx, &delivery, &mut consumer, Vec::new()).await;
    }
    assert_eq!(
        coverage.outstanding(),
        super::repair::PARKED_REPAIR_CAP,
        "an evicted pass left its claim outstanding"
    );

    drop(tx);
    task.await.expect("writer exits");
}

#[test]
fn resume_selection_must_not_hide_a_known_completion() {
    let scope = email_scope();
    let mut row = bifrost_types::BackfillCheckpoint {
        scope: scope.clone(),
        partition: bifrost_types::Partition(b"old partial".to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 100,
            ..Default::default()
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    };
    assert!(validate_backfill_selection(&scope, true, Some(&row)).is_err());
    assert!(validate_backfill_selection(&scope, true, None).is_err());
    assert!(validate_backfill_selection(&scope, false, Some(&row)).is_ok());
    row.partition = crate::backfill::partitioner::completion_partition();
    row.progress.items_done = 0;
    assert!(validate_backfill_selection(&scope, true, Some(&row)).is_ok());
}

#[tokio::test]
async fn writer_refuses_a_partial_resume_after_completion_and_forgets_it_on_reset() {
    let store = seeded_store().await;
    let scope = email_scope();
    seed_completion(&store, completion_row(&scope)).await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .get_backfill(scope.clone())
        .await
        .expect("observe the completion");
    store
        .wrong_backfill_selection
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        writer.get_backfill(scope.clone()).await,
        Err(Error::CheckpointStore(_))
    ));
    writer
        .reset_account_for_schema_recovery()
        .await
        .expect("reset");
    assert!(
        writer
            .get_backfill(scope)
            .await
            .expect("read after reset")
            .is_none()
    );
    drop(writer);
    task.await.expect("writer drained");
}
#[tokio::test]
async fn refused_marker_ack_preserves_completion_selection_guard() {
    for rejected in [false, true] {
        let store = seeded_store().await;
        let scope = email_scope();
        let checkpoint = completion_row(&scope);
        seed_completion(&store, checkpoint.clone()).await;
        let (tx, task) = start_flaky_writer(Arc::clone(&store));
        let writer = WriterHandle::new(tx.clone());
        writer
            .get_backfill(scope.clone())
            .await
            .expect("observe the completion");
        // Either a token from another lane (rejected), or this marker's own
        // publication minted by a prior attachment (withheld `Unvouchable`).
        let claim = crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
                scope.clone(),
            )),
            crate::cursor::WalkGeneration::for_test(2),
        );
        let publication = if rejected {
            PendingCoverage::new()
                .register(Checkpoint::Change(change_cursor(b"different lane")), claim)
        } else {
            PendingCoverage::new().register(Checkpoint::Backfill(checkpoint.clone()), claim)
        };
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::Ack(AckRequest {
            scope: scope.clone(),
            checkpoint: Checkpoint::Backfill(checkpoint),
            publication,
            admitted_whole: false,
            complete: Some(done),
        }))
        .await
        .expect("writer alive");
        let outcome = wait.await.expect("ack answered");
        if rejected {
            assert!(outcome.is_err(), "mismatched receipt must be rejected");
        } else {
            assert!(matches!(
                outcome,
                Ok(AckOutcome::Withheld(CompletionRefusal::Unvouchable))
            ));
        }
        store
            .wrong_backfill_selection
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Both refusals leave the durable completion untouched. Forgetting its
        // evidence would silently accept this partial row in the old order.
        assert!(matches!(
            writer.get_backfill(scope).await,
            Err(Error::CheckpointStore(_))
        ));
        drop(writer);
        drop(tx);
        task.await.expect("writer drained");
    }
}

fn backfill_row(scope: &CursorScope, partition: &[u8], items: u64) -> BackfillCheckpoint {
    BackfillCheckpoint {
        scope: scope.clone(),
        partition: bifrost_types::Partition(partition.to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: items,
            ..Default::default()
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

fn completion_row(scope: &CursorScope) -> BackfillCheckpoint {
    BackfillCheckpoint {
        partition: crate::backfill::partitioner::completion_partition(),
        ..backfill_row(scope, b"", 0)
    }
}

/// A durable completion the writer has observed, written straight to the store:
/// the seeded ledger owes debt on this scope, so no writer path would land it.
async fn seed_completion(store: &FlakyLedgerStore, row: BackfillCheckpoint) {
    let account = AccountId("acct".into());
    let ledger = store.inner.get_ledger(&account).await.expect("ledger");
    let fence = store
        .inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .inner
        .apply_transition(
            &account,
            fence,
            CheckpointTransition {
                row_tag: None,
                expected_generation: None,
                checkpoint: Checkpoint::Backfill(row),
                ledger,
            },
        )
        .await
        .expect("seed completion");
}

/// A consumer backfill attempt must not write into the state a reset left.
///
/// Each destructive operation is checked against a permit issued BEFORE it:
/// a change-cursor restart deletes no backfill rows and revokes nothing, while
/// an account reset, a provider-deletion reset and a deleting lost-page discard
/// each revoke it. A permit issued afterwards is fresh work and lands.
#[tokio::test]
async fn a_backfill_permit_is_revoked_by_every_row_deletion_and_only_by_one() {
    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let account = AccountId("acct".into());
    let page = |n: u64| backfill_row(&scope, format!("page:0:{n}").as_bytes(), n);

    let (permit, resume) = writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit");
    assert!(resume.is_none());
    writer
        .reset_scope_for_restart(scope.clone())
        .await
        .expect("restart");
    assert_eq!(
        writer
            .persist_backfill(permit.clone(), page(10))
            .await
            .expect("a restart keeps backfill rows, so the attempt stays current"),
        AckOutcome::Durable,
    );

    for name in ["account reset", "provider deletion", "lost-page discard"] {
        let (permit, _) = writer
            .issue_backfill_permit(scope.clone())
            .await
            .expect("permit");
        assert_eq!(
            writer
                .persist_backfill(permit.clone(), page(20))
                .await
                .expect("fresh permit lands"),
            AckOutcome::Durable,
        );
        match name {
            "account reset" => writer
                .reset_account_for_schema_recovery()
                .await
                .expect("account reset"),
            "provider deletion" => writer
                .reset_scope_for_deletion(scope.clone())
                .await
                .expect("deletion reset"),
            _ => {
                let request =
                    coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope));
                writer
                    .discard_backfill_progress(request)
                    .await
                    .expect("writer alive")
                    .expect("discard");
            }
        }
        assert!(
            matches!(
                writer.persist_backfill(permit, page(30)).await,
                Err(Error::Superseded)
            ),
            "{name} must revoke an attempt that read the rows it deleted"
        );
        assert!(
            store
                .inner
                .get_backfill(&account, &scope)
                .await
                .expect("read")
                .is_none(),
            "{name}: the refused write must not recreate the deleted position"
        );
    }

    drop(writer);
    task.await.expect("writer drained");
}

/// Revocation is recorded when a deleting reset is ADMITTED. A deletion reset
/// whose ledger writes fail still answers an error, and the attempt issued
/// before it is revoked whatever the store did: it must not write a position
/// over the rows the deletion was removing.
#[tokio::test]
async fn a_deletion_reset_that_fails_before_deleting_still_revokes_the_permit() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let (permit, _) = writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit");
    store
        .fail_writes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    store
        .fail_writes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        writer
            .persist_backfill(permit, backfill_row(&scope, b"page:0:10", 10))
            .await,
        Err(Error::Superseded)
    ));
    drop(writer);
    task.await.expect("writer drained");
}

/// A provider deletion whose backfill delete the store refuses leaves the
/// purge owed, durably: neither this writer nor the next attachment's hands
/// out the deleted folder's completion marker, which would make a folder
/// recreated under the same id skip its cold-start walk. The first read after
/// the store recovers completes the purge and answers "nothing stored".
#[tokio::test]
async fn a_refused_deletion_purge_keeps_the_old_rows_unreadable_until_it_lands() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    seed_completion(&store, completion_row(&scope)).await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .get_backfill(scope.clone())
        .await
        .expect("observe the completion");
    writer
        .persist_established(change_cursor(b"deleted-folder"))
        .await
        .expect("seed the folder's change cursor");

    store.fail_backfill_deletes.store(true, Ordering::SeqCst);
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_none(),
        "a refused backfill delete must not also keep the change cursor"
    );
    assert!(
        store
            .inner
            .get_backfill(&account, &scope)
            .await
            .expect("read")
            .is_some(),
        "the refused delete left the rows in place"
    );
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Backfill),
        "the owed backfill purge is durable"
    );
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change),
        "the change lane's delete landed, and its release is durable"
    );
    assert!(matches!(
        writer.get_backfill(scope.clone()).await,
        Err(Error::CheckpointStore(_))
    ));
    drop(writer);
    task.await.expect("writer drained");

    // The next attachment inherits the debt of the purge, not its rows.
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(matches!(
        writer.issue_backfill_permit(scope.clone()).await,
        Err(Error::CheckpointStore(_))
    ));
    // The refused backfill lane does not hold the change lane hostage: the
    // change read gates attach, and the recreated folder establishes.
    assert!(
        writer
            .get_change_cursor(scope.clone(), None)
            .await
            .expect("the change lane is clean")
            .is_none()
    );
    writer
        .persist_established(change_cursor(b"recreated"))
        .await
        .expect("the recreated folder persists its cursor under a backfill mark");
    store.fail_backfill_deletes.store(false, Ordering::SeqCst);
    assert!(
        writer
            .get_backfill(scope.clone())
            .await
            .expect("the purge lands")
            .is_none()
    );
    let ledger = store.inner.get_ledger(&account).await.expect("ledger");
    assert!(
        ledger
            .purges_owed(crate::cursor::PurgeLane::Backfill)
            .is_empty()
    );
    assert!(
        ledger
            .purges_owed(crate::cursor::PurgeLane::Change)
            .is_empty()
    );
    assert_eq!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .expect("the backfill settle leaves the recreated cursor")
            .server_state
            .bytes,
        b"recreated".to_vec()
    );
    drop(writer);
    task.await.expect("writer drained");
}

/// The change-lane half of the same guarantee. A provider deletion whose
/// change-cursor delete the store refuses leaves the purge owed, durably, and
/// neither this writer nor the next attachment's hands out the deleted
/// folder's cursor, which would let a folder recreated under the same id
/// resume past a baseline its consumer never received. A fresh cursor cannot
/// be persisted under the mark either, since a later settle would delete it.
#[tokio::test]
async fn a_refused_cursor_delete_keeps_the_deleted_folders_cursor_unreadable_until_it_lands() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"deleted-folder"))
        .await
        .expect("seed the folder's change cursor");

    store.fail_cursor_deletes.store(true, Ordering::SeqCst);
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_some(),
        "the refused delete left the cursor in place"
    );
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change),
        "the owed change purge is durable"
    );
    assert!(matches!(
        writer.get_change_cursor(scope.clone(), None).await,
        Err(Error::CheckpointStore(_))
    ));
    drop(writer);
    task.await.expect("writer drained");

    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(matches!(
        writer.get_change_cursor(scope.clone(), None).await,
        Err(Error::CheckpointStore(_))
    ));
    assert!(
        writer
            .persist_established(change_cursor(b"recreated"))
            .await
            .is_err(),
        "a cursor written under the mark would be deleted by its settle"
    );
    store.fail_cursor_deletes.store(false, Ordering::SeqCst);
    assert!(
        writer
            .get_change_cursor(scope.clone(), None)
            .await
            .expect("the purge lands")
            .is_none()
    );
    writer
        .persist_established(change_cursor(b"recreated"))
        .await
        .expect("the recreated folder persists its own cursor");
    let ledger = store.inner.get_ledger(&account).await.expect("ledger");
    assert!(!ledger.purge_owed(&scope, crate::cursor::PurgeLane::Change));
    let stored = store
        .inner
        .get_change_cursor(&account, &scope)
        .await
        .expect("read")
        .expect("the recreated folder's cursor");
    assert_eq!(stored.server_state.bytes, b"recreated".to_vec());
    drop(writer);
    task.await.expect("writer drained");
}

/// A restart condemns its change row durably. Its refused delete leaves a
/// change-lane purge mark in the stored ledger, so the next attachment's first
/// read purges the row instead of resuming the position the restart existed to
/// discard - the slot's in-memory record of the failure died with the detach.
/// A disable of the same row owes nothing: a vanished scope's surviving row is
/// valid to resume.
#[tokio::test]
async fn a_refused_restart_delete_keeps_the_condemned_cursor_unresumable_across_a_detach() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"condemned"))
        .await
        .expect("seed the scope's change cursor");

    store.fail_cursor_deletes.store(true, Ordering::SeqCst);
    assert!(writer.reset_scope_for_disable(scope.clone()).await.is_err());
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change),
        "a disable condemns nothing"
    );
    assert!(writer.reset_scope_for_restart(scope.clone()).await.is_err());
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change),
        "the restart's condemnation is durable"
    );
    drop(writer);
    task.await.expect("writer drained");

    store.fail_cursor_deletes.store(false, Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(
        writer
            .get_change_cursor(scope.clone(), None)
            .await
            .expect("the purge lands")
            .is_none(),
        "the next attachment never resumes the condemned position"
    );
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change)
    );
    drop(writer);
    task.await.expect("writer drained");
}

/// A restart refused because the ledger cannot be loaded still condemns its
/// row: the latch carries the change-lane mark into the first loaded ledger,
/// so the next read purges the row rather than resuming it.
#[tokio::test]
async fn a_restart_refused_by_an_unloaded_ledger_latches_its_condemnation() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let fence = store
        .inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .inner
        .put_change_cursor(&account, fence, change_cursor(b"condemned"))
        .await
        .expect("seed row");
    store.fail_reads.store(true, Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(writer.reset_scope_for_restart(scope.clone()).await.is_err());
    store.fail_reads.store(false, Ordering::SeqCst);
    assert!(
        writer
            .get_change_cursor(scope.clone(), None)
            .await
            .expect("the latched purge lands")
            .is_none(),
        "the condemned row is purged, not resumed"
    );
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn a_restart_refused_by_an_unloaded_ledger_fences_its_walk() {
    use std::sync::atomic::Ordering;

    let store = seeded_store().await;
    let scope = email_scope();
    let coverage = Arc::new(PendingCoverage::new());
    let old_fence = coverage.scope_fence(&scope);
    store.fail_reads.store(true, Ordering::SeqCst);
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let writer = WriterHandle::new(tx);
    assert!(writer.reset_scope_for_restart(scope.clone()).await.is_err());
    assert_ne!(
        coverage.scope_fence(&scope),
        old_fence,
        "the condemned walk loses publication authority even while the ledger is unavailable"
    );
    drop(writer);
    task.await.expect("writer drained");
}

/// A restart whose delete lands but whose release write is refused answers
/// `Err`: the row is gone, but the lane is not usable until the mark is
/// released, and the restart's retry owner must stay armed until it is.
#[tokio::test]
async fn a_restart_whose_mark_release_is_refused_reports_failure() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"condemned"))
        .await
        .expect("seed the scope's change cursor");

    // The mark's ledger write lands, the delete lands, the release is refused.
    store
        .refuse_writes_after_cursor_delete
        .store(true, Ordering::SeqCst);
    assert!(writer.reset_scope_for_restart(scope.clone()).await.is_err());
    store
        .refuse_writes_after_cursor_delete
        .store(false, Ordering::SeqCst);
    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_none(),
        "the row itself is gone"
    );
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Change),
        "the unreleased mark is still owed"
    );
    store.fail_writes.store(false, Ordering::SeqCst);
    assert!(
        writer
            .get_change_cursor(scope.clone(), None)
            .await
            .expect("the lingering mark settles as a no-op")
            .is_none()
    );
    assert!(
        writer.reset_scope_for_restart(scope.clone()).await.is_ok(),
        "with the store healthy the retried restart completes"
    );
    drop(writer);
    task.await.expect("writer drained");
}

/// A deletion whose ledger write fails still deletes the rows. The mark is
/// then held only in writer memory and dies with the attachment, so the rows
/// actually being gone is the only thing that survives a detach.
#[tokio::test]
async fn a_deletion_whose_ledger_write_fails_still_deletes_both_rows() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    seed_completion(&store, completion_row(&scope)).await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .get_backfill(scope.clone())
        .await
        .expect("observe the completion");
    writer
        .persist_established(change_cursor(b"deleted-folder"))
        .await
        .expect("seed the folder's change cursor");

    store.fail_writes.store(true, Ordering::SeqCst);
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    drop(writer);
    task.await.expect("writer drained");
    store.fail_writes.store(false, Ordering::SeqCst);

    assert!(
        store
            .inner
            .get_backfill(&account, &scope)
            .await
            .expect("read")
            .is_none(),
        "the completion marker must not reach the next attachment"
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_none(),
        "the cursor must not reach the next attachment"
    );
}

/// A deletion whose ledger writes and change-cursor delete were all refused
/// still reaches the next attachment marked when the store accepts writes
/// again before the writer drains: the drain makes one last attempt at the
/// owed marks. Bites: without that final write the durable ledger owes
/// nothing and the surviving row would be resumed.
#[tokio::test]
async fn a_writer_drain_makes_a_refused_deletion_mark_durable() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"deleted-folder"))
        .await
        .expect("seed the folder's change cursor");

    store.fail_writes.store(true, Ordering::SeqCst);
    store.fail_cursor_deletes.store(true, Ordering::SeqCst);
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    store.fail_writes.store(false, Ordering::SeqCst);
    assert!(
        !store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, PurgeLane::Change),
        "precondition: no ledger write of the reset landed"
    );
    drop(writer);
    task.await.expect("writer drained");

    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_some(),
        "precondition: the refused delete left the row"
    );
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, PurgeLane::Change),
        "the next attachment must purge the surviving row before reading it"
    );
}

/// A deletion dequeued while the ledger cannot be loaded deletes the rows it
/// can: the latch that owes the purge is memory only. And while the ledger is
/// unreadable the change-cursor read fails closed, as the backfill read does,
/// never as `SchemaIncompatible`, which callers take as a verdict on the row.
#[tokio::test]
async fn an_unloaded_writer_refuses_the_cursor_read_and_still_deletes_a_deleted_folders_rows() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    seed_completion(&store, completion_row(&scope)).await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer
        .get_backfill(scope.clone())
        .await
        .expect("observe the completion");
    writer
        .persist_established(change_cursor(b"deleted-folder"))
        .await
        .expect("seed the folder's change cursor");
    drop(writer);
    task.await.expect("writer drained");

    store.fail_reads.store(true, Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(matches!(
        writer.get_change_cursor(scope.clone(), None).await,
        Err(Error::CheckpointStore(_))
    ));
    assert!(
        writer
            .reset_scope_for_deletion(scope.clone())
            .await
            .is_err()
    );
    drop(writer);
    task.await.expect("writer drained");
    store.fail_reads.store(false, Ordering::SeqCst);

    assert!(
        store
            .inner
            .get_backfill(&account, &scope)
            .await
            .expect("read")
            .is_none()
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_none()
    );
}

/// An undecodable ledger is not an undecodable cursor row. Attach and scoped
/// recovery clear the whole account on `SchemaIncompatible` from the change
/// read, so the refused read must not answer in that shape.
#[tokio::test]
async fn an_undecodable_ledger_fails_the_cursor_read_as_a_store_error() {
    let store = seeded_store().await;
    store
        .ledger_incompatible
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    assert!(matches!(
        writer.get_change_cursor(email_scope(), None).await,
        Err(Error::CheckpointStore(_))
    ));
    drop(writer);
    task.await.expect("writer drained");
}

/// A lineage read the store fails is a store failure and retires the
/// publication acknowledged - but only once the receipt has been bound to the
/// checkpoint. A receipt of one lane presented with another lane's checkpoint
/// names a live sibling, and must free none of its capacity.
#[tokio::test]
async fn a_mismatched_receipt_retires_nothing_when_the_lineage_read_fails() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = mpsc::channel(16);
    let task = tokio::spawn(ack_writer(
        account,
        Arc::clone(&store) as Arc<DynCheckpointStore>,
        control.clone(),
        Arc::clone(&coverage),
        rx,
    ));
    let folder = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    let sibling = CursorScope::Folder(bifrost_types::FolderId("archive".into()));
    let x = Checkpoint::Backfill(backfill_row(&folder, b"page:0:10", 10));
    let y = Checkpoint::Backfill(backfill_row(&sibling, b"page:0:10", 10));
    let x_id = control.publish_checkpoint_without_report(x.clone());
    coverage.mark_delivered(&x_id, crate::delivery::ReceiverSequence::for_test(1));
    let y_id = control.publish_checkpoint_without_report(y.clone());
    coverage.mark_delivered(&y_id, crate::delivery::ReceiverSequence::for_test(1));
    let in_flight = coverage.backfill_in_flight();

    store.fail_lineage_reads.store(true, Ordering::SeqCst);
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(AckRequest {
        scope: folder,
        checkpoint: x,
        publication: y_id,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    let answer = wait.await.expect("writer answers");
    assert_eq!(
        coverage.backfill_in_flight(),
        in_flight,
        "a receipt naming a sibling must not retire it"
    );
    assert!(matches!(
        answer,
        Err(Error::AckRejected(AckRejection::UnknownPublication))
    ));
    drop(tx);
    task.await.expect("writer drained");
}

/// A valid acknowledgement dequeued while the ledger cannot be loaded retires
/// its publication, as a store failure after a loaded ledger does, so it stops
/// holding backfill capacity and boundary waiters; one whose receipt names a
/// sibling is refused first and retires nothing.
#[tokio::test]
async fn an_ack_refused_by_an_unloaded_ledger_retires_only_its_own_publication() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = mpsc::channel(16);
    let task = tokio::spawn(ack_writer(
        account,
        Arc::clone(&store) as Arc<DynCheckpointStore>,
        control.clone(),
        Arc::clone(&coverage),
        rx,
    ));
    let folder = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    let sibling = CursorScope::Folder(bifrost_types::FolderId("archive".into()));
    let x = Checkpoint::Backfill(backfill_row(&folder, b"page:0:10", 10));
    let y = Checkpoint::Backfill(backfill_row(&sibling, b"page:0:10", 10));
    let x_id = control.publish_checkpoint_without_report(x.clone());
    coverage.mark_delivered(&x_id, crate::delivery::ReceiverSequence::for_test(1));
    let y_id = control.publish_checkpoint_without_report(y.clone());
    coverage.mark_delivered(&y_id, crate::delivery::ReceiverSequence::for_test(1));
    let in_flight = coverage.backfill_in_flight();

    store.fail_reads.store(true, Ordering::SeqCst);
    for (publication, expect_retired) in [(y_id, false), (x_id, true)] {
        let before = coverage.backfill_in_flight();
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::Ack(AckRequest {
            scope: folder.clone(),
            checkpoint: x.clone(),
            publication,
            admitted_whole: false,
            complete: Some(done),
        }))
        .await
        .expect("writer accepts the request");
        let answer = wait.await.expect("writer answers");
        if expect_retired {
            assert!(matches!(answer, Err(Error::AckStore(_))));
            assert!(
                coverage.backfill_in_flight() < before,
                "the ack's own publication retires"
            );
        } else {
            assert!(matches!(
                answer,
                Err(Error::AckRejected(AckRejection::UnknownPublication))
            ));
            assert_eq!(
                coverage.backfill_in_flight(),
                in_flight,
                "a sibling must not retire"
            );
        }
    }
    drop(tx);
    task.await.expect("writer drained");
}

/// An account schema clear keeps a barrier incident and the operator's
/// decision on it, but not its resume position, which names a row the clear
/// deleted. A clear that failed deleted nothing and keeps the position.
#[tokio::test]
async fn an_account_clear_drops_barrier_resume_positions_and_keeps_the_block() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let key = bifrost_types::ObligationKey(b"wall".to_vec());
    let bifrost_types::InventoryObligation::Object { error, .. } = unrepresentable("wall") else {
        unreachable!();
    };
    let mut ledger = store.inner.get_ledger(&account).await.expect("ledger");
    ledger.record_barrier(crate::cursor::BarrierIncident {
        key: key.clone(),
        domain: bifrost_types::CoverageDomain::full(scope.clone()),
        generation: crate::cursor::WalkGeneration::for_test(2),
        failure_label: "wall".into(),
        evidence: error.into(),
        policy: crate::cursor::BarrierPolicy::Undecided,
        resume_from: Some(Checkpoint::Backfill(backfill_row(&scope, b"page:0:10", 10))),
    });
    assert!(ledger.block(&key));
    let fence = store
        .inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .inner
        .put_ledger(&account, fence, ledger)
        .await
        .expect("seed");
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);

    store.fail_clears.store(true, Ordering::SeqCst);
    assert!(writer.reset_account_for_schema_recovery().await.is_err());
    let kept = writer.get_ledger().await.expect("ledger");
    assert!(
        kept.barriers()
            .next()
            .expect("incident")
            .resume_from
            .is_some(),
        "a failed clear deleted nothing"
    );

    store.fail_clears.store(false, Ordering::SeqCst);
    writer
        .reset_account_for_schema_recovery()
        .await
        .expect("clear");
    for ledger in [
        writer.get_ledger().await.expect("ledger"),
        store.inner.get_ledger(&account).await.expect("durable"),
    ] {
        let barrier = ledger.barriers().next().expect("the incident survives");
        assert!(barrier.resume_from.is_none());
        assert_eq!(
            barrier.policy,
            crate::cursor::BarrierPolicy::OperatorBlocked
        );
        assert!(ledger.scope_has_blocked_barrier(&scope));
    }

    // The block survived the reset, so the operator needs a way to let the
    // walk look again without declaring loss. A release whose write fails
    // must leave the block in force, in memory as well as durably.
    store.fail_writes.store(true, Ordering::SeqCst);
    assert!(
        writer
            .operator_decision(key.clone(), OperatorDecision::Release)
            .await
            .is_err()
    );
    store.fail_writes.store(false, Ordering::SeqCst);
    for ledger in [
        writer.get_ledger().await.expect("ledger"),
        store.inner.get_ledger(&account).await.expect("durable"),
    ] {
        assert!(ledger.scope_has_blocked_barrier(&scope));
    }

    assert!(
        writer
            .operator_decision(key.clone(), OperatorDecision::Release)
            .await
            .expect("release persisted")
    );
    for ledger in [
        writer.get_ledger().await.expect("ledger"),
        store.inner.get_ledger(&account).await.expect("durable"),
    ] {
        let barrier = ledger.barriers().next().expect("the incident stays");
        assert_eq!(barrier.policy, crate::cursor::BarrierPolicy::Undecided);
        assert!(!ledger.scope_has_blocked_barrier(&scope));
        assert!(
            !ledger.completion_permitted(&scope),
            "released is not waived: completion stays withheld"
        );
    }
    assert!(
        !writer
            .operator_decision(key.clone(), OperatorDecision::Release)
            .await
            .expect("answered"),
        "an undecided incident has nothing to release"
    );
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn account_clear_keeps_each_invalidated_reports_generation() {
    use crate::cursor::{CoverageClaim, WalkGeneration};
    use bifrost_types::{CoverageDomain, InventoryCoverageReport, ObligationKey};

    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    for (key, generation) in [("older", 2), ("newer", 3)] {
        coverage.register(
            Checkpoint::Change(change_cursor(key.as_bytes())),
            CoverageClaim::new(
                InventoryCoverageReport::degraded(
                    CoverageDomain::full(email_scope()),
                    vec![unrepresentable(key)],
                ),
                WalkGeneration::for_test(generation),
            ),
        );
    }
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), coverage);
    let writer = WriterHandle::new(tx);
    writer
        .reset_account_for_schema_recovery()
        .await
        .expect("clear");
    let ledger = store
        .inner
        .get_ledger(&AccountId("acct".into()))
        .await
        .expect("read durable ledger");
    for (key, generation) in [("older", 2), ("newer", 3)] {
        let entry = ledger
            .entry(&ObligationKey(key.as_bytes().to_vec()))
            .expect("invalidated debt survives the clear");
        assert!(entry.is_open());
        assert_eq!(entry.generation, WalkGeneration::for_test(generation));
    }
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn live_exposure_arms_once_and_clean_close_keeps_only_unresolved_scopes() {
    use std::sync::atomic::Ordering::SeqCst;

    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let (writer, task) =
        WriterHandle::spawn(account.clone(), Arc::clone(&store) as _, control.clone(), 4);
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(4));
    let coverage = control.publication_ledger();
    let _reader = delivery.subscribe(control.clone());
    let clean = CursorScope::Account;
    let dirty = email_scope();

    store.fail_writes.store(true, SeqCst);
    assert!(control.arm_live_exposure(&clean).await.is_err());
    assert!(!coverage.live_exposure_armed(&clean));
    store.fail_writes.store(false, SeqCst);
    control
        .arm_live_exposure(&clean)
        .await
        .expect("arm clean scope");
    control
        .arm_live_exposure(&dirty)
        .await
        .expect("arm dirty scope");
    coverage.record_live_send(
        &dirty,
        crate::delivery::ReceiverSequence::for_test(1),
        None,
        true,
        true,
    );
    store.fail_writes.store(true, SeqCst);
    control
        .arm_live_exposure(&dirty)
        .await
        .expect("reuse epoch without writing");
    assert!(
        control
            .arm_live_exposure(&CursorScope::Folder(bifrost_types::FolderId(
                "untouched".into()
            )))
            .await
            .is_err()
    );
    store.fail_writes.store(false, SeqCst);

    delivery.begin_teardown(&coverage);
    delivery.close();
    drop(writer);
    task.await.expect("writer drained");
    let ledger = store.get_ledger(&account).await.expect("read closed epoch");
    assert_eq!(ledger.live_exposure, [dirty]);
}

/// A change row past a live delivery gap carries the gap's repair demand in
/// the same store operation; while a staged replacement owns the scope's
/// demand, the row is withheld instead.
#[tokio::test]
async fn a_row_past_a_delivery_gap_writes_its_demand_with_it() {
    use super::rebaseline::GapStage;
    use crate::cursor::{CoverageClaim, DebtLedger, WalkGeneration};
    use bifrost_types::{CoverageDomain, InventoryCoverageReport};

    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let scope = email_scope();
    let generation = store
        .read_change_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let coverage = PendingCoverage::new();
    let ack = |bytes: &[u8]| {
        let checkpoint = Checkpoint::Change(change_cursor(bytes));
        let publication = coverage.register(
            checkpoint.clone(),
            CoverageClaim::new(
                InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
                WalkGeneration::for_test(1),
            )
            .with_test_generation(generation),
        );
        AckRequest {
            scope: scope.clone(),
            checkpoint,
            publication,
            admitted_whole: false,
            complete: None,
        }
    };
    let mut ledger = DebtLedger::default();

    let held = super::acknowledge::persist_ack_with_gap(
        &account,
        &store,
        &coverage,
        &mut ledger,
        &ack(b"held"),
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
        &GapStage::Hold,
        false,
    )
    .await
    .expect("withheld");
    assert_eq!(
        held,
        super::acknowledge::AckPersistOutcome::Withheld(CompletionRefusal::DeliveryGapPending)
    );
    assert!(
        store
            .read_change_lane(&account, &scope)
            .await
            .expect("read")
            .checkpoint
            .is_none(),
        "no row past the gap"
    );

    let demand = crate::RebaselineDemand::new(
        crate::RebaselineTarget::Scope(scope.clone()),
        crate::RebaselineReason::DeliveryGap,
    );
    let outcome = super::acknowledge::persist_ack_with_gap(
        &account,
        &store,
        &coverage,
        &mut ledger,
        &ack(b"past"),
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
        &GapStage::Put(demand.clone(), 1),
        false,
    )
    .await
    .expect("acknowledge");
    assert_eq!(
        outcome,
        super::acknowledge::AckPersistOutcome::Committed {
            completion: None,
            restart_guard: false
        }
    );
    let durable = store.get_ledger(&account).await.expect("durable ledger");
    assert_eq!(durable.rebaseline_demands(), &[demand]);
}

#[tokio::test]
async fn acknowledging_a_survivor_keeps_debt_newer_than_its_folded_proof() {
    use crate::cursor::{CoverageClaim, DebtLedger, WalkGeneration};
    use bifrost_types::{CoverageDomain, InventoryCoverageReport, ObligationKey};

    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let scope = email_scope();
    let domain = CoverageDomain::full(scope.clone());
    let mut ledger = DebtLedger::default();
    ledger.ingest_debt_only(
        &InventoryCoverageReport::degraded(domain.clone(), vec![unrepresentable("owed")]),
        WalkGeneration::for_test(2),
        1,
    );

    let generation = store
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let coverage = PendingCoverage::new();
    coverage.register(
        Checkpoint::Change(change_cursor(b"older-proof")),
        CoverageClaim::new(
            InventoryCoverageReport::complete(domain.clone()),
            WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    let checkpoint = Checkpoint::Change(change_cursor(b"survivor"));
    let publication = coverage.register(
        checkpoint.clone(),
        CoverageClaim::new(
            InventoryCoverageReport::degraded(domain, vec![unrepresentable("survivor-gap")]),
            WalkGeneration::for_test(3),
        )
        .with_test_generation(generation),
    );

    let outcome = persist_ack_request(
        &account,
        &store,
        &coverage,
        &mut ledger,
        &AckRequest {
            scope,
            checkpoint,
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("acknowledge survivor");
    assert_eq!(
        outcome,
        super::acknowledge::AckPersistOutcome::Committed {
            completion: None,
            restart_guard: false
        }
    );

    let durable = store
        .get_ledger(&account)
        .await
        .expect("read durable ledger");
    let owed = ObligationKey(b"owed".to_vec());
    assert!(
        durable
            .entry(&owed)
            .is_some_and(crate::cursor::LedgerEntry::is_open),
        "the folded proof predates the debt"
    );
}

/// A consumer-asserted completion marker over open debt would make the next
/// attach skip a scope that still owes objects; it is withheld, nothing written.
#[tokio::test]
async fn a_consumer_completion_over_open_debt_is_withheld() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let (permit, _) = writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit");
    assert_eq!(
        writer
            .persist_backfill(permit, completion_row(&scope))
            .await
            .expect("answered"),
        AckOutcome::Withheld(CompletionRefusal::OpenDebt),
    );
    assert!(
        store
            .inner
            .get_backfill(&AccountId("acct".into()), &scope)
            .await
            .expect("read")
            .is_none()
    );
    drop(writer);
    task.await.expect("writer drained");
}

/// A repair result answers only the evidence it was planned against. New
/// evidence for the key that lands while the pass is out - here carrying the
/// SAME walk generation, as a prior attachment's receipt or an already issued
/// walk can under an inflated stamp - leaves the generation unchanged, so only
/// the entry revision can tell the result is stale. Applied anyway, it would
/// close an obligation the repair never looked at.
#[tokio::test]
async fn a_repair_result_never_closes_evidence_it_was_not_planned_against() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let key = bifrost_types::ObligationKey(b"owed".to_vec());
    let erased = Arc::new(
        FencedStore::claim(Arc::clone(&store) as Arc<DynCheckpointStore>, &account)
            .await
            .expect("claim"),
    );
    let mut ledger = store.inner.get_ledger(&account).await.expect("seeded");
    let planned = ledger.entry(&key).expect("owed").observations()[0].repair_binding();
    let generation = ledger.entry(&key).expect("owed").generation;

    let report = bifrost_types::InventoryCoverageReport::degraded(
        bifrost_types::CoverageDomain::full(email_scope()),
        vec![unrepresentable("owed")],
    );
    ledger.ingest_debt_only(&report, crate::cursor::WalkGeneration::for_test(1), 2);
    assert_eq!(
        ledger.entry(&key).expect("owed").generation,
        generation,
        "the generation cannot show the evidence moved"
    );

    let irrelevant = |binding| crate::repair::RepairResolution::Irrelevant {
        key: key.clone(),
        detail: "absent".into(),
        binding,
    };
    super::repair::apply_repair_resolutions(
        &account,
        &erased,
        &PendingCoverage::from_durable_ledger(&ledger),
        &mut ledger,
        vec![
            irrelevant(planned),
            crate::repair::RepairResolution::Deferred {
                key: key.clone(),
                binding: planned,
            },
        ],
        false,
    )
    .await
    .expect("applied");
    assert!(
        ledger.entry(&key).expect("owed").is_open(),
        "a stale result must not close the re-raised obligation"
    );
    assert_eq!(
        ledger.lineage_budget(&key).map(|budget| budget.attempts),
        Some(0),
        "nor charge it"
    );

    let current = ledger.entry(&key).expect("owed").observations()[0].repair_binding();
    super::repair::apply_repair_resolutions(
        &account,
        &erased,
        &PendingCoverage::from_durable_ledger(&ledger),
        &mut ledger,
        vec![irrelevant(current)],
        false,
    )
    .await
    .expect("applied");
    assert!(
        !ledger.entry(&key).expect("owed").is_open(),
        "a result planned against the current evidence still applies"
    );
}

/// An operator's decision on one lineage member does not spend the budget of
/// a sibling still being retried. Child `a` is waived and `b` blocked while
/// their repairs are in flight, automatic sibling `c` sits one attempt from
/// the cap, and every result that closes nothing - a deferral, an undelivered
/// recovery, an undelivered region proof, a refusal - answers for the
/// taken-over children. None of them may exhaust the lineage and block `c`;
/// the same deferral for `c` itself still does.
#[tokio::test]
async fn a_failed_result_for_a_taken_over_member_spares_its_automatic_siblings() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let erased = Arc::new(
        FencedStore::claim(Arc::clone(&store) as Arc<DynCheckpointStore>, &account)
            .await
            .expect("claim"),
    );
    let replayable = |key: &str| bifrost_types::InventoryObligation::Region {
        key: bifrost_types::ObligationKey(key.as_bytes().to_vec()),
        failure_label: "truncated".into(),
        error: match unrepresentable(key) {
            bifrost_types::InventoryObligation::Object { error, .. } => error,
            _ => unreachable!("an object obligation"),
        },
        recovery: bifrost_types::RegionRecovery::DurableReplay {
            token: b"tok".to_vec(),
        },
    };
    let key = |name: &str| bifrost_types::ObligationKey(name.as_bytes().to_vec());
    let mut ledger = crate::cursor::DebtLedger::new();
    ledger.ingest(
        &bifrost_types::InventoryCoverageReport::degraded(
            bifrost_types::CoverageDomain::full(email_scope()),
            vec![replayable("parent")],
        ),
        crate::cursor::WalkGeneration::for_test(1),
        100,
    );
    let parent = key("parent");
    ledger
        .replace_obligation(
            &parent,
            &[],
            &[replayable("a"), replayable("b"), replayable("c")],
            ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
            crate::cursor::WalkGeneration::for_test(2),
            200,
        )
        .expect("replacement accepted");
    let binding = |ledger: &crate::cursor::DebtLedger, name: &str| {
        ledger.binding_at(&key(name), crate::cursor::WalkGeneration::for_test(2))
    };
    let (a, b) = (binding(&ledger, "a"), binding(&ledger, "b"));
    let c = binding(&ledger, "c");
    for _ in 1..crate::repair::DEFAULT_REPAIR_BUDGET {
        ledger.record_attempt(&key("c"), crate::repair::DEFAULT_REPAIR_BUDGET);
    }
    let spent = |ledger: &crate::cursor::DebtLedger| {
        ledger.lineage_budget(&key("c")).expect("row").attempts
    };
    let before = spent(&ledger);
    assert!(ledger.waive(&key("a"), "operator".into(), 0));
    assert!(ledger.block(&key("b")));

    let mut failed = Vec::new();
    for (name, binding) in [("a", a), ("b", b)] {
        failed.extend([
            crate::repair::RepairResolution::Deferred {
                key: key(name),
                binding,
            },
            crate::repair::RepairResolution::Recovered {
                key: key(name),
                attempt: bifrost_types::RepairAttemptId(1),
                binding,
            },
            crate::repair::RepairResolution::Replaced {
                key: key(name),
                proof: Box::new(bifrost_types::RegionRepairProof::ExactReplay),
                binding,
                needs_delivery: true,
            },
            crate::repair::RepairResolution::Refused {
                key: key(name),
                binding,
            },
        ]);
    }
    super::repair::apply_repair_resolutions(
        &account,
        &erased,
        &PendingCoverage::from_durable_ledger(&ledger),
        &mut ledger,
        failed,
        false,
    )
    .await
    .expect("applied");
    assert_eq!(
        spent(&ledger),
        before,
        "a taken-over member charges nothing"
    );
    assert_eq!(
        ledger.entry(&key("c")).expect("c").policy,
        crate::cursor::EntryPolicy::Automatic,
        "the automatic sibling keeps retrying"
    );

    super::repair::apply_repair_resolutions(
        &account,
        &erased,
        &PendingCoverage::from_durable_ledger(&ledger),
        &mut ledger,
        vec![crate::repair::RepairResolution::Deferred {
            key: key("c"),
            binding: c,
        }],
        false,
    )
    .await
    .expect("applied");
    assert_eq!(
        ledger.entry(&key("c")).expect("c").policy,
        crate::cursor::EntryPolicy::OperatorBlocked,
        "an automatic member's own deferral still spends the lineage"
    );
}

/// A prior attachment's change receipt behind a scope reset's fence still
/// hands over its debt. The fence refuses the POSITION; the reset carried only
/// this attachment's claims, so an obligation recorded only in the departed
/// attachment's receipt would otherwise be lost.
#[tokio::test]
async fn a_fenced_prior_attachment_receipt_still_imports_its_debt() {
    use crate::cursor::LedgerEntry;
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let erased = Arc::new(
        FencedStore::claim(Arc::clone(&store) as Arc<DynCheckpointStore>, &account)
            .await
            .expect("claim"),
    );
    let mut ledger = store.inner.get_ledger(&account).await.expect("seeded");

    let prior = PendingCoverage::new();
    let checkpoint = Checkpoint::Change(change_cursor(b"before-reset"));
    let publication = prior.register(
        checkpoint.clone(),
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("lost")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        ),
    );
    let current = PendingCoverage::new();
    let _ = current.invalidate_scope(&email_scope());
    assert!(matches!(
        current.claim_checkpoint(publication.clone(), &checkpoint),
        ClaimLookup::Unknown
    ));

    let outcome = persist_ack_request(
        &account,
        &erased,
        &current,
        &mut ledger,
        &AckRequest {
            scope: email_scope(),
            checkpoint,
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut super::BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("answered");
    assert_eq!(
        outcome,
        super::acknowledge::AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable)
    );
    let lost = bifrost_types::ObligationKey(b"lost".to_vec());
    assert!(ledger.entry(&lost).is_some_and(LedgerEntry::is_open));
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .entry(&lost)
            .is_some_and(LedgerEntry::is_open),
        "and it is persisted, not only held in writer memory"
    );
    assert!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none(),
        "the position stays withheld"
    );
}

/// A prior attachment's change receipt acknowledged while its change lane
/// awaits a retirement imports its debt and is answered `Withheld`, not
/// refused as a store failure: the gate fences positions, and this receipt
/// writes none. Refused, a saved token handed to attach failed the whole
/// attach. Bites: without the foreign-receipt path the ack answers
/// `AckStore(LaneRetirementPending)` and the debt never lands.
#[tokio::test(start_paused = true)]
async fn a_foreign_change_receipt_keeps_its_debt_under_a_pending_retirement() {
    use crate::cursor::LedgerEntry;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    store
        .stall_invalidations
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (_fence, control, writer, task) = retirement_writer(&store, &account).await;
    control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .expect("registered");

    let prior = PendingCoverage::new();
    let receipt = prior.register(
        Checkpoint::Change(change_cursor(b"before-retirement")),
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(scope.clone()),
                vec![unrepresentable("lost")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        ),
    );
    assert_eq!(
        writer.ack(receipt).await.expect("answered, not refused"),
        AckOutcome::Withheld(CompletionRefusal::Unvouchable)
    );
    let lost = bifrost_types::ObligationKey(b"lost".to_vec());
    assert!(
        store
            .inner
            .get_ledger(&account)
            .await
            .expect("read")
            .entry(&lost)
            .is_some_and(LedgerEntry::is_open),
        "the receipt's debt is persisted"
    );
    // The lane was gated throughout: its stalled invalidation never confirms.
    assert!(matches!(
        writer.read_change_lane(scope).await,
        Err(Error::LaneRetirementPending)
    ));
    drop(writer);
    task.abort();
}

async fn commit_reattach(tx: &mpsc::Sender<WriterRequest>, attempt: u64, admit: bool) {
    let admitted = if admit {
        HashSet::from([email_scope()])
    } else {
        HashSet::new()
    };
    tx.send(WriterRequest::ReattachCommit {
        attempt: crate::engine::ReattachAttempt::for_test(attempt),
        admitted,
    })
    .await
    .expect("writer alive");
}

#[tokio::test]
async fn staged_rebaseline_abort_after_a_lost_staging_reply_owns_the_landed_demand() {
    use std::sync::atomic::Ordering::SeqCst;

    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    let account = AccountId("acct".into());
    let scope = email_scope();
    let attempt = crate::engine::ReattachAttempt::for_test(91);
    store.lose_ledger_reply.store(true, SeqCst);
    assert!(
        writer
            .prepare_selection_resets(attempt, vec![(scope, PendingCoverage::initial_fence())],)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .unwrap()
            .rebaseline_demands()
            .len(),
        1
    );

    store.fail_reads.store(true, SeqCst);
    assert!(
        !writer.reattach_abort(attempt).await,
        "failed reconciliation is not an undo"
    );
    store.fail_reads.store(false, SeqCst);
    assert!(writer.reattach_abort(attempt).await);
    let ledger = store.inner.get_ledger(&account).await.unwrap();
    assert!(
        ledger.rebaseline_demands().is_empty(),
        "the served abort owns the landed demand"
    );
    assert!(ledger.staged_rebaselines.is_empty());
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn syncdrain_cutover_confirmation_retries_during_dispatch() {
    assert_cutover_confirmation_retries(false).await;
}

#[tokio::test]
async fn syncdrain_cutover_confirmation_retries_during_detach() {
    assert_cutover_confirmation_retries(true).await;
}

async fn assert_cutover_confirmation_retries(drain: bool) {
    use std::sync::atomic::Ordering::SeqCst;

    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx.clone());
    let account = AccountId("acct".into());
    let attempt = crate::engine::ReattachAttempt::for_test(91);
    writer
        .prepare_selection_resets(
            attempt,
            vec![(email_scope(), PendingCoverage::initial_fence())],
        )
        .await
        .unwrap();
    store.fail_writes.store(true, SeqCst);
    commit_reattach(&tx, 91, true).await;
    let ledger = writer.get_ledger().await.unwrap();
    assert_eq!(ledger.staged_rebaselines.len(), 1);
    let installed = ledger.rebaseline_demands()[0].id;

    store.fail_writes.store(false, SeqCst);
    if !drain {
        let ledger = writer.get_ledger().await.unwrap();
        assert!(ledger.staged_rebaselines.is_empty());
    }
    drop(writer);
    drop(tx);
    task.await.unwrap();

    let ledger = store.inner.get_ledger(&account).await.unwrap();
    assert!(ledger.staged_rebaselines.is_empty(), "drain = {drain}");
    assert_eq!(ledger.rebaseline_demands()[0].id, installed);
}

/// A reattach row is born condemned: the insert's own transition carries the
/// change-lane purge mark. A verdict that never reaches the writer (detach
/// stopped it before the abort or the commit was sent) therefore leaves the
/// mark durable, and the next attachment purges the row instead of resuming
/// it.
#[tokio::test]
async fn a_reattach_row_whose_verdict_never_arrives_is_not_resumed() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    assert!(
        change_mark_durable(&store).await,
        "the insert wrote its row and its mark together"
    );
    // Detach: the writer stops with no verdict sent.
    drop(tx);
    task.await.expect("writer drained");
    next_attachment_purges_the_condemned_row(&store).await;
}

/// Only a commit whose cutover installed the scope pardons the row: the mark
/// is released durably, so the next attachment resumes the installed cursor.
#[tokio::test]
async fn a_committed_reattach_row_is_pardoned_and_resumable() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    commit_reattach(&tx, 91, true).await;
    drop(tx);
    task.await.expect("writer drained");
    assert!(!change_mark_durable(&store).await, "the pardon is durable");
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let saved = WriterHandle::new(tx)
        .get_change_cursor(email_scope(), None)
        .await
        .expect("read")
        .expect("the installed row is resumed");
    assert_eq!(saved.server_state.bytes, b"condemned");
    task.await.expect("writer drained");
}

/// A cutover can admit a scope that a provider deletion or quarantine retires
/// before the commit reaches the writer (its purge is queued behind the
/// verdict). The commit must not pardon that row: it is condemned like one the
/// cutover refused, so a process exit before the purge cannot hand the next
/// attachment a retired folder's cursor.
#[tokio::test]
async fn a_commit_does_not_pardon_a_row_retired_after_its_cutover() {
    let store = seeded_store().await;
    let registry = Arc::new(crate::cursor::CursorRegistry::new());
    let (tx, rx) = mpsc::channel(16);
    let handle = WriterHandle::new(tx.clone()).with_registry(Arc::clone(&registry));
    let task = spawn_flaky_writer_task(Arc::clone(&store), handle.inbox(rx));
    insert_reattach_row(&tx, 91).await;
    registry.bump_lifecycle_epoch(&email_scope());
    commit_reattach(&tx, 91, true).await;
    drop(handle);
    drop(tx);
    task.await.expect("writer drained");
    assert!(
        store
            .inner
            .get_change_cursor(&AccountId("acct".into()), &email_scope())
            .await
            .expect("read")
            .is_none(),
        "the retired scope's row is deleted, not promoted"
    );
    assert!(
        !change_mark_durable(&store).await,
        "its confirmed delete released the mark"
    );
}

/// The pardon is one ledger write. Refused, the row stays condemned: its mark
/// is still owed and the drain makes it durable, so the next attachment
/// re-establishes rather than resuming a row whose confirmation never landed.
#[tokio::test]
async fn a_refused_pardon_leaves_the_row_condemned() {
    use std::sync::atomic::Ordering;
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    store.fail_writes.store(true, Ordering::SeqCst);
    commit_reattach(&tx, 91, true).await;
    // Served after the commit, so the refused pardon has run.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::GetLedger { done })
        .await
        .expect("writer alive");
    assert!(
        wait.await
            .expect("answered")
            .expect("ledger")
            .purge_owed(&email_scope(), crate::cursor::PurgeLane::Change),
        "the refused pardon released nothing"
    );
    store.fail_writes.store(false, Ordering::SeqCst);
    drop(tx);
    task.await.expect("writer drained");
    assert!(change_mark_durable(&store).await);
    next_attachment_purges_the_condemned_row(&store).await;
}

/// A live establishment's write replaces a provisional row and releases its
/// birth mark in the same transition, so the live row is never purged later.
#[tokio::test]
async fn a_live_establishment_releases_a_replaced_rows_birth_mark() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"live"))
        .await
        .expect("persist landed");
    drop(writer);
    task.await.expect("writer drained");
    assert!(!change_mark_durable(&store).await, "the mark was released");
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let saved = WriterHandle::new(tx)
        .get_change_cursor(email_scope(), None)
        .await
        .expect("read")
        .expect("the live row is resumed");
    assert_eq!(saved.server_state.bytes, b"live");
    task.await.expect("writer drained");
}

/// A `PersistEstablished` queued behind a scope retirement (fence raised, or
/// lifecycle epoch moved) is refused at the writer and writes nothing.
#[tokio::test]
async fn a_persist_queued_behind_a_retirement_is_refused() {
    for moved_epoch in [false, true] {
        let store = seeded_store().await;
        let registry = Arc::new(crate::cursor::CursorRegistry::new());
        let coverage = Arc::new(PendingCoverage::new());
        let stamp = super::EstablishedStamp {
            fence: coverage.scope_fence(&email_scope()),
            epoch: registry.lifecycle_epoch(&email_scope()),
        };
        let (tx, rx) = mpsc::channel(16);
        let handle = WriterHandle::new(tx).with_registry(Arc::clone(&registry));
        let account = AccountId("acct".into());
        let (boundary, _view) = crate::cancel::Boundary::new();
        let (priority, _priority_view) =
            tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
        let control = SyncControl::new_with_publications(
            account.clone(),
            boundary,
            priority,
            bandwidth,
            Arc::clone(&coverage),
        );
        let task = tokio::spawn(ack_writer(
            account.clone(),
            Arc::clone(&store) as Arc<DynCheckpointStore>,
            control,
            Arc::clone(&coverage),
            handle.inbox(rx),
        ));
        if moved_epoch {
            registry.bump_lifecycle_epoch(&email_scope());
        } else {
            coverage.raise_scope_fence(&email_scope());
        }
        let answer = handle
            .persist_established_at(
                change_cursor(b"retired"),
                Some(stamp),
                crate::LaneGeneration::default(),
            )
            .await;
        assert!(
            matches!(answer, Err(Error::Superseded)),
            "refused (epoch moved: {moved_epoch}): {answer:?}"
        );
        drop(handle);
        task.await.expect("writer drained");
        assert!(
            store
                .inner
                .get_change_cursor(&account, &email_scope())
                .await
                .expect("read")
                .is_none(),
            "nothing written (epoch moved: {moved_epoch})"
        );
    }
}

/// A claimed row is only its claimant's INPUT: a commit admitting the scope
/// pardons it only when the claimant's establishment confirmed it installs
/// the row as read (a `Ready` resume). A row resumed through a fusion, which
/// installs a different terminal cursor, is condemned by that commit instead
/// of becoming a resumable row no verdict stood behind.
#[tokio::test]
async fn a_commit_pardons_a_claimed_row_only_once_confirmed() {
    for confirmed in [false, true] {
        let store = seeded_store().await;
        let (tx, task) = start_flaky_writer(Arc::clone(&store));
        insert_reattach_row(&tx, 91).await;
        let writer = WriterHandle::new(tx.clone());
        let claimed = writer
            .get_change_cursor(email_scope(), Some(super::ReattachClaim::for_test(92)))
            .await
            .expect("read");
        assert!(claimed.is_some(), "the claim adopts the row");
        if confirmed {
            writer
                .reattach_confirm(crate::engine::ReattachAttempt::for_test(92), email_scope())
                .await
                .expect("applied");
        }
        commit_reattach(&tx, 92, true).await;
        drop(writer);
        drop(tx);
        task.await.expect("writer drained");
        let row = store
            .inner
            .get_change_cursor(&AccountId("acct".into()), &email_scope())
            .await
            .expect("read");
        assert!(
            !change_mark_durable(&store).await,
            "(confirmed: {confirmed})"
        );
        assert_eq!(
            row.is_some(),
            confirmed,
            "pardoned only when confirmed, else deleted (confirmed: {confirmed})"
        );
    }
}

/// A confirmation names its attempt: one sent by the earlier owner after a
/// later attempt claimed the row makes nothing pardonable.
#[tokio::test]
async fn a_stale_owners_confirmation_does_not_arm_a_claimed_row() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    let writer = WriterHandle::new(tx.clone());
    writer
        .get_change_cursor(email_scope(), Some(super::ReattachClaim::for_test(92)))
        .await
        .expect("read")
        .expect("claimed");
    writer
        .reattach_confirm(crate::engine::ReattachAttempt::for_test(91), email_scope())
        .await
        .expect("applied");
    commit_reattach(&tx, 92, true).await;
    drop(writer);
    drop(tx);
    task.await.expect("writer drained");
    assert!(
        store
            .inner
            .get_change_cursor(&AccountId("acct".into()), &email_scope())
            .await
            .expect("read")
            .is_none(),
        "the unconfirmed claimed row is condemned"
    );
}

#[tokio::test]
async fn an_establishment_cannot_write_under_a_replacement_lane_generation() {
    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let staged = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .expect("read establishment authority");
    writer
        .reset_scope_for_restart(scope.clone())
        .await
        .expect("retire change lane");
    let replacement = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .expect("read replacement authority");
    assert_ne!(staged.generation, replacement.generation);

    let result = writer
        .persist_established_at(change_cursor(b"stale"), None, staged.generation)
        .await;
    assert!(matches!(result, Err(Error::Superseded)), "{result:?}");
    writer
        .persist_established_at(change_cursor(b"fresh"), None, replacement.generation)
        .await
        .expect("current authority writes");
    let saved = writer
        .get_change_cursor(scope, None)
        .await
        .expect("read")
        .expect("current row");
    assert_eq!(saved.server_state.bytes, b"fresh");
    drop(writer);
    task.await.expect("writer drained");
}

#[tokio::test]
async fn a_staged_reattach_insert_cannot_adopt_the_replacement_lane_generation() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    let staged = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .unwrap();
    writer.reset_scope_for_restart(scope.clone()).await.unwrap();

    let attempt = crate::engine::ReattachAttempt::for_test(91);
    let epoch = crate::cursor::LifecycleEpoch::for_test(0);
    let result = writer
        .reattach_insert_at(
            attempt,
            epoch,
            change_cursor(b"stale"),
            None,
            staged.generation,
            None,
        )
        .await;
    assert!(matches!(result, Err(Error::Superseded)), "{result:?}");
    assert!(!change_mark_durable(&store).await);
    let replacement = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    assert!(!replacement.present);
    assert_ne!(replacement.generation, staged.generation);

    writer
        .reattach_insert_at(
            attempt,
            epoch,
            change_cursor(b"fresh"),
            None,
            replacement.generation,
            None,
        )
        .await
        .expect("current authority inserts");
    assert!(change_mark_durable(&store).await);
    drop(writer);
    task.await.unwrap();
}

/// A reattach insert writes its row under the tag it is handed (the depth-0
/// position of the staged chain), so the live chain descends from the row the
/// commit promotes; the saved receipts of a newly discovered collection's
/// first batches then recover after a crash.
#[tokio::test]
async fn a_reattach_insert_is_born_under_the_tag_it_is_handed() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer.reset_scope_for_restart(scope.clone()).await.unwrap();
    let lane = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    let chain = crate::cursor::ChainPosition::start(None);
    writer
        .reattach_insert_at(
            crate::engine::ReattachAttempt::for_test(92),
            crate::cursor::LifecycleEpoch::for_test(0),
            change_cursor(b"staged"),
            None,
            lane.generation,
            Some(chain.tag),
        )
        .await
        .expect("insert");
    let written = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    assert_eq!(written.tag, Some(chain.tag));
    assert!(chain.next().descends_from(chain.tag));
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn ckpt_l2b_old_abort_spares_an_equal_bytes_establishment_with_lost_reply() {
    use std::sync::atomic::Ordering;

    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    let writer = WriterHandle::new(tx);
    let birth = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap()
        .tag;

    store.lose_transition_reply.store(true, Ordering::SeqCst);
    let cursor = change_cursor(b"condemned");
    assert!(matches!(
        writer.persist_established(cursor.clone()).await,
        Err(Error::CheckpointStore(_))
    ));

    writer
        .reattach_abort(crate::engine::ReattachAttempt::for_test(91))
        .await;
    let replacement = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    assert_ne!(birth, replacement.tag);
    assert_eq!(
        store
            .inner
            .get_change_cursor(&account, &scope)
            .await
            .unwrap(),
        Some(cursor)
    );
    assert!(!change_mark_durable(&store).await);
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn ckpt_l2b_abort_retires_a_provisional_row_carried_by_keep_begin() {
    let store = seeded_store().await;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    insert_reattach_row(&tx, 91).await;
    let writer = WriterHandle::new(tx);
    let birth = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    let selected = store
        .inner
        .read_change_lane(&account, &scope)
        .await
        .unwrap();
    writer
        .begin_lineage(
            scope.clone(),
            bifrost_types::IdentityGeneration(vec![1]),
            false,
            coverage.scope_fence(&scope),
            Some(crate::engine::writer::LineageAuthority {
                generations: selected.generations(),
                change_row: Some(selected.row_identity()),
            }),
        )
        .await
        .unwrap();
    let carried = store
        .inner
        .read_change_metadata(&account, &scope)
        .await
        .unwrap();
    assert_ne!(birth.generation, carried.generation);
    assert!(carried.present);

    writer
        .reattach_abort(crate::engine::ReattachAttempt::for_test(91))
        .await;
    assert!(
        !store
            .inner
            .read_change_metadata(&account, &scope)
            .await
            .unwrap()
            .present
    );
    assert!(!change_mark_durable(&store).await);
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn ckpt_l2b_insert_with_lost_reply_keeps_its_mark_through_the_next_write() {
    use std::sync::atomic::Ordering;

    let store = seeded_store().await;
    let scope = email_scope();
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    store.lose_transition_reply.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer
            .reattach_insert(
                crate::engine::ReattachAttempt::for_test(91),
                change_cursor(b"condemned"),
                None,
            )
            .await,
        Err(Error::CheckpointStore(_))
    ));
    assert!(change_mark_durable(&store).await);
    let report = bifrost_types::InventoryCoverageReport::degraded(
        bifrost_types::CoverageDomain::full(scope),
        vec![unrepresentable("next-write")],
    );
    let generation = crate::cursor::WalkGeneration::for_test(2);
    store.fail_reads.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer
            .record_debt(report.clone(), generation)
            .await
            .unwrap(),
        Err(Error::CheckpointStore(_))
    ));
    assert!(change_mark_durable(&store).await);
    store.fail_reads.store(false, Ordering::SeqCst);
    writer
        .record_debt(report, generation)
        .await
        .unwrap()
        .unwrap();
    assert!(change_mark_durable(&store).await);

    // The next ambiguous insert leaves the purge bit unchanged. The birth
    // tag alone tells us which attempt owns the row.
    let replacement = change_cursor(b"replacement");
    let old = crate::engine::ReattachAttempt::for_test(91);
    let current = crate::engine::ReattachAttempt::for_test(92);
    store.lose_transition_reply.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer
            .reattach_insert(current, replacement.clone(), None)
            .await,
        Err(Error::CheckpointStore(_))
    ));
    writer.reattach_abort(old).await;
    let account = AccountId("acct".into());
    assert_eq!(
        store
            .inner
            .get_change_cursor(&account, &email_scope())
            .await
            .unwrap(),
        Some(replacement)
    );
    assert!(change_mark_durable(&store).await);
    writer.reattach_abort(current).await;
    assert!(
        !store
            .inner
            .read_change_metadata(&account, &email_scope())
            .await
            .unwrap()
            .present
    );
    assert!(!change_mark_durable(&store).await);
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn ckpt_l2b_detach_does_not_restore_a_released_mark_after_a_lost_reply() {
    use std::sync::atomic::Ordering;

    let store = seeded_store().await;
    let (tx, task) = start_flaky_writer(Arc::clone(&store));
    insert_reattach_row(&tx, 91).await;
    store.lose_ledger_reply.store(true, Ordering::SeqCst);
    commit_reattach(&tx, 91, true).await;
    drop(tx);
    task.await.unwrap();
    assert!(!change_mark_durable(&store).await);
    assert_eq!(
        store
            .inner
            .get_change_cursor(&AccountId("acct".into()), &email_scope())
            .await
            .unwrap(),
        Some(change_cursor(b"condemned"))
    );
}

#[tokio::test]
async fn a_classified_read_cannot_adopt_a_new_generation_after_retirement() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let fence = store.claim_attachment(&account).await.unwrap();
    let original = store.read_change_lane(&account, &scope).await.unwrap();
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = control.publication_ledger();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let writer = WriterHandle::new(tx);
    let backend: Arc<crate::cursor::DynCheckpointStore> = Arc::clone(&store) as _;
    let task = tokio::spawn(ack_writer(
        account.clone(),
        FencedStore::new(backend, fence),
        control.clone(),
        coverage,
        rx,
    ));

    store
        .stall_change_read
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let attempt = tokio::spawn({
        let writer = writer.clone();
        let scope = scope.clone();
        async move { writer.get_change_cursor_classified(scope, None).await }
    });
    store.change_read_entered.notified().await;
    let scopes = std::slice::from_ref(&scope);
    let lanes = [PurgeLane::Change];
    let op = crate::RetirementOp::new(fence, 1);
    let retirements = control.lane_retirements();
    retirements.register(&control, op, scopes, &lanes);
    store
        .invalidate_scope(&account, fence, op, scopes, &lanes)
        .await
        .unwrap();
    // Model resolution before the read returns to isolate the revision check
    // from the pending gate.
    retirements.resolve(op);
    store.release_change_read.notify_one();

    assert!(matches!(
        attempt.await.unwrap(),
        Err(ChangeRead::Pending(Error::LaneRetirementPending))
    ));
    let blocked = crate::RetirementOp::new(fence, 2);
    retirements.register(&control, blocked, scopes, &lanes);
    assert!(matches!(
        writer
            .get_change_cursor_classified(scope.clone(), None)
            .await,
        Err(ChangeRead::Pending(Error::LaneRetirementPending))
    ));
    assert_eq!(
        store
            .change_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        2,
        "a pending retirement must refuse admission before reading the store"
    );
    assert!(writer.read_backfill_lane(scope.clone()).await.is_ok());
    retirements.resolve(blocked);
    let fresh = writer
        .get_change_cursor_classified(scope, None)
        .await
        .unwrap();
    assert_ne!(fresh.generations().change, original.generations().change);
    drop(writer);
    task.await.unwrap();
}

/// A backfill-only retirement refuses the classified read as a deferral, not
/// as a purge block: its consumers would condemn the intact change row and
/// park a restart that retires it. A change retirement keeps its own answer.
#[tokio::test]
async fn a_backfill_only_retirement_defers_the_classified_read_without_condemning() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let fence = store.claim_attachment(&account).await.unwrap();
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = control.publication_ledger();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let writer = WriterHandle::new(tx);
    let backend: Arc<crate::cursor::DynCheckpointStore> = Arc::clone(&store) as _;
    let task = tokio::spawn(ack_writer(
        account.clone(),
        FencedStore::new(backend, fence),
        control.clone(),
        coverage,
        rx,
    ));
    let scopes = std::slice::from_ref(&scope);
    let retirements = control.lane_retirements();

    let before = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .unwrap();
    let backfill = crate::RetirementOp::new(fence, 1);
    retirements.register(&control, backfill, scopes, &[PurgeLane::Backfill]);
    assert!(matches!(
        writer
            .get_change_cursor_classified(scope.clone(), None)
            .await,
        Err(ChangeRead::BackfillDeferred(Error::LaneRetirementPending))
    ));
    retirements.resolve(backfill);
    let after = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .unwrap();
    assert_eq!(
        after.checkpoint, before.checkpoint,
        "the change row was never condemned"
    );

    let change = crate::RetirementOp::new(fence, 2);
    retirements.register(&control, change, scopes, &[PurgeLane::Change]);
    retirements.register(
        &control,
        crate::RetirementOp::new(fence, 3),
        scopes,
        &[PurgeLane::Backfill],
    );
    assert!(matches!(
        writer.get_change_cursor_classified(scope, None).await,
        Err(ChangeRead::Pending(Error::LaneRetirementPending))
    ));
    drop(writer);
    task.await.unwrap();
}

/// A retirement registered after the classified read refuses the lineage
/// begin as a stale read (`reread`), not as a plain error the establishment
/// would fail on, and opens nothing: the fence stays the owner's.
#[tokio::test]
async fn a_retirement_after_the_classified_read_refuses_the_begin_as_stale() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let fence = store.claim_attachment(&account).await.unwrap();
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = control.publication_ledger();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let writer = WriterHandle::new(tx);
    let backend: Arc<crate::cursor::DynCheckpointStore> = Arc::clone(&store) as _;
    let task = tokio::spawn(ack_writer(
        account.clone(),
        FencedStore::new(backend, fence),
        control.clone(),
        Arc::clone(&coverage),
        rx,
    ));
    let lane = writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
        .unwrap();
    let owner_fence = coverage.scope_fence(&scope);
    control.lane_retirements().register(
        &control,
        crate::RetirementOp::new(fence, 1),
        std::slice::from_ref(&scope),
        &[PurgeLane::Backfill],
    );
    let begun = writer
        .begin_lineage(
            scope.clone(),
            bifrost_types::IdentityGeneration(vec![b'G']),
            false,
            owner_fence,
            Some(LineageAuthority {
                generations: lane.generations(),
                change_row: Some(lane.row_identity()),
            }),
        )
        .await;
    let Err(failure) = begun else {
        panic!("a pending retirement must refuse the begin");
    };
    assert!(failure.reread, "a stale read, not a lost scope");
    assert!(failure.minted.is_none());
    assert_eq!(coverage.scope_fence(&scope), owner_fence);
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn a_committed_ack_cannot_publish_a_retired_lane_to_the_snapshot() {
    use crate::Control;

    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let fence = store.claim_attachment(&account).await.unwrap();
    let original = store.read_change_lane(&account, &scope).await.unwrap();
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = control.publication_ledger();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let writer = WriterHandle::new(tx);
    let backend: Arc<crate::cursor::DynCheckpointStore> = Arc::clone(&store) as _;
    let task = tokio::spawn(ack_writer(
        account.clone(),
        FencedStore::new(backend, fence),
        control.clone(),
        coverage,
        rx,
    ));

    let checkpoint = Checkpoint::Change(change_cursor(b"retired-commit"));
    let publication = control.publication_ledger().register(
        checkpoint,
        crate::cursor::CoverageClaim {
            lane_generation: Some(original.generations().change),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    store
        .stall_transition_reply
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let ack = tokio::spawn({
        let writer = writer.clone();
        async move { writer.ack(publication).await }
    });
    store.transition_committed.notified().await;
    let op = crate::RetirementOp::new(fence, 1);
    let scopes = std::slice::from_ref(&scope);
    let lanes = [PurgeLane::Change];
    let retirements = control.lane_retirements();
    retirements.register(&control, op, scopes, &lanes);
    store
        .invalidate_scope(&account, fence, op, scopes, &lanes)
        .await
        .unwrap();
    store.release_transition_reply.notify_one();

    assert_eq!(ack.await.unwrap().unwrap(), AckOutcome::Durable);
    assert!(control.pause().await.unwrap().checkpoints().is_empty());
    drop(writer);
    task.await.unwrap();
}

/// Stop the writer after the row commits but before it can observe the
/// departure or process recovery. Attach must retire the provider-valid row
/// and request a rebaseline from durable state alone.
#[tokio::test]
async fn a_local_restart_survives_a_crash_behind_an_in_store_ack() {
    use std::sync::atomic::Ordering;

    for crash in [false, true] {
        let account = AccountId("acct".into());
        let scope = email_scope();
        let backend = seeded_store().await;
        let (_, control, writer, task) = retirement_writer(&backend, &account).await;
        let coverage = control.publication_ledger();
        let receiver = crate::delivery::ReceiverSequence::for_test(0);
        coverage.receiver_joined(receiver);
        coverage.open_establishment(&scope);
        coverage.arm_establishment_terminal(&scope);
        let generation = backend
            .read_change_lane(&account, &scope)
            .await
            .unwrap()
            .generation;
        let cursor = crate::test_common::cursor_for(&scope, b"valid-fusion-terminal");
        let publication = coverage.register(
            Checkpoint::Change(cursor.clone()),
            crate::cursor::CoverageClaim {
                lane_generation: Some(generation),
                reports: Default::default(),
                generation: crate::cursor::WalkGeneration::for_test(2),
            },
        );
        backend.stall_transition_reply.store(true, Ordering::SeqCst);
        let writer = writer.with_coverage(Arc::clone(&coverage));
        let ack = tokio::spawn(async move { writer.ack(publication).await });
        backend.transition_committed.notified().await;

        if !crash {
            backend.release_transition_reply.notify_one();
            assert_eq!(ack.await.unwrap().unwrap(), AckOutcome::Durable);
            task.await.unwrap();
            assert!(
                backend
                    .get_ledger(&account)
                    .await
                    .unwrap()
                    .restart_intents
                    .is_empty()
            );
            continue;
        }

        coverage.receiver_departed(receiver);
        assert!(coverage.establishment_disturbed(&scope));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(ack.await.unwrap().is_err());
        assert_eq!(
            backend.get_change_cursor(&account, &scope).await.unwrap(),
            Some(cursor)
        );

        let engine = crate::SyncEngine::builder(Arc::clone(&backend) as _)
            .build()
            .unwrap();
        let provider = Arc::new(crate::test_common::StubAccount::new(vec![scope.clone()]));
        engine
            .attach(
                account.clone(),
                Arc::new(crate::test_common::StubFactory::queue(vec![provider])),
            )
            .await
            .unwrap();
        engine.detach(&account).await.unwrap();
        assert!(
            backend
                .get_ledger(&account)
                .await
                .unwrap()
                .rebaseline_demands()
                .iter()
                .any(|demand| {
                    demand.target == crate::RebaselineTarget::Scope(scope.clone())
                        && demand.reason == crate::RebaselineReason::RestartScope
                }),
            "attach must rebaseline the voided establishment even though its cursor is provider-valid"
        );
    }
}

async fn retirement_writer(
    store: &Arc<FlakyLedgerStore>,
    account: &AccountId,
) -> (
    crate::AttachmentFence,
    SyncControl,
    WriterHandle,
    tokio::task::JoinHandle<()>,
) {
    let fence = store.claim_attachment(account).await.unwrap();
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let (tx, rx) = mpsc::channel(4);
    let backend: Arc<DynCheckpointStore> = Arc::clone(store) as _;
    let fenced = Arc::new(FencedStore::new(backend, fence));
    control.bind_retirement_store(&fenced);
    let task = tokio::spawn(ack_writer(
        account.clone(),
        WriterStore::Claimed(fenced),
        control.clone(),
        control.publication_ledger(),
        rx,
    ));
    (fence, control, WriterHandle::new(tx), task)
}

async fn wait_for_retirement(writer: &WriterHandle, scope: &CursorScope) -> crate::ChangeLaneRead {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match writer.read_change_lane(scope.clone()).await {
                Ok(lane) => return lane,
                Err(Error::LaneRetirementPending) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Err(error) => panic!("unexpected read error: {error}"),
            }
        }
    })
    .await
    .expect("retirement settled")
}

#[tokio::test(start_paused = true)]
async fn retirement_drain_serves_other_lanes_while_one_attempt_stalls() {
    let account = AccountId("acct".into());
    let mut store = seeded_store().await;
    Arc::get_mut(&mut store).unwrap().held_retirement = Some(HeldRetirement::default());
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    let blocked = email_scope();
    let sibling = CursorScope::Folder(bifrost_types::FolderId("sibling".into()));
    let mut cursor = change_cursor(b"sibling");
    cursor.scope = sibling.clone();
    store
        .inner
        .put_change_cursor(&account, fence, cursor)
        .await
        .unwrap();

    let lanes = &[PurgeLane::Change];
    let op = control
        .retire_at_ingress(std::slice::from_ref(&blocked), lanes)
        .await
        .unwrap();
    control
        .retire_at_ingress(std::slice::from_ref(&sibling), lanes)
        .await
        .unwrap();
    assert!(
        wait_for_retirement(&writer, &sibling)
            .await
            .checkpoint
            .is_none()
    );

    assert_eq!(
        writer
            .get_ledger()
            .await
            .unwrap()
            .owed_retirement(&blocked, PurgeLane::Change),
        Some(op)
    );
    assert!(matches!(
        writer.read_change_lane(blocked).await,
        Err(Error::LaneRetirementPending)
    ));
    drop(writer);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn retirement_drain_settles_late_success_without_resubmission() {
    use std::sync::atomic::Ordering;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let mut store = seeded_store().await;
    Arc::get_mut(&mut store).unwrap().held_retirement = Some(HeldRetirement::default());
    let held = store.held_retirement.as_ref().unwrap();
    let (_, control, writer, task) = retirement_writer(&store, &account).await;
    let op = control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .unwrap();
    assert_eq!(
        writer
            .get_ledger()
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        Some(op)
    );
    held.entered.notified().await;
    // Advance past the timer while the read joins the same outstanding op.
    assert!(matches!(
        writer.read_change_lane(scope.clone()).await,
        Err(Error::LaneRetirementPending)
    ));
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    held.release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if store
                .inner
                .get_ledger(&account)
                .await
                .unwrap()
                .owed_retirement(&scope, PurgeLane::Change)
                .is_none()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("confirmation wakes the writer without an authority read");
    assert_eq!(held.calls.load(Ordering::SeqCst), 1);
    drop(writer);
    task.await.unwrap();
}

/// A store future that panics must not leave its attempt registered: the
/// retry owner would read the dead task as live and never resubmit.
#[tokio::test(start_paused = true)]
async fn retirement_retries_after_an_invalidation_task_panics() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    store
        .panic_next_invalidation
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, control, writer, task) = retirement_writer(&store, &account).await;
    let op = control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            if store
                .inner
                .get_ledger(&account)
                .await
                .unwrap()
                .owed_retirement(&scope, PurgeLane::Change)
                .is_none()
                && writer
                    .get_ledger()
                    .await
                    .unwrap()
                    .owed_retirement(&scope, PurgeLane::Change)
                    != Some(op)
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the retry resubmits after the panicked attempt");
    drop(writer);
    task.await.unwrap();
}

/// A store that commits an invalidation and never answers must not leave
/// the lane blocked until detach: the attempt is abandoned at its deadline,
/// the same op is replayed, and the replay retires nothing a second time.
#[tokio::test(start_paused = true)]
async fn retirement_replays_an_invalidation_whose_reply_was_lost() {
    use std::sync::atomic::Ordering;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    store
        .lose_next_invalidation_reply
        .store(true, Ordering::SeqCst);
    let (_, control, writer, task) = retirement_writer(&store, &account).await;
    let op = control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(store.invalidation_calls.load(Ordering::SeqCst), 1);
    let committed = store
        .inner
        .read_change_lane(&account, &scope)
        .await
        .unwrap()
        .generations();
    assert!(matches!(
        writer.read_change_lane(scope.clone()).await,
        Err(Error::LaneRetirementPending)
    ));
    let lane = tokio::time::timeout(
        std::time::Duration::from_secs(600),
        wait_for_retirement_unbounded(&writer, &scope),
    )
    .await
    .expect("the lost reply is replayed and the lane reopens");
    assert!(lane.checkpoint.is_none());
    assert!(store.invalidation_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        lane.generations(),
        committed,
        "the replay of the same op must not retire the lane again"
    );
    assert_ne!(
        store
            .inner
            .get_ledger(&account)
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        Some(op)
    );
    drop(writer);
    task.await.unwrap();
}

async fn wait_for_retirement_unbounded(
    writer: &WriterHandle,
    scope: &CursorScope,
) -> crate::ChangeLaneRead {
    loop {
        match writer.read_change_lane(scope.clone()).await {
            Ok(lane) => return lane,
            Err(Error::LaneRetirementPending) => {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            Err(error) => panic!("unexpected read error: {error}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn retirement_drain_aborts_a_held_attempt_on_writer_cancellation() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let mut store = seeded_store().await;
    Arc::get_mut(&mut store).unwrap().held_retirement = Some(HeldRetirement::default());
    let held = store.held_retirement.as_ref().unwrap();
    let (_, control, writer, task) = retirement_writer(&store, &account).await;
    writer.get_ledger().await.unwrap();
    control
        .retire_at_ingress(std::slice::from_ref(&scope), &[PurgeLane::Change])
        .await
        .unwrap();
    held.entered.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(std::time::Duration::from_secs(5), held.exited.notified())
        .await
        .expect("writer exit aborts the ingress attempt");
}

#[tokio::test(start_paused = true)]
async fn ckpt_resolution_spares_replacement_when_ingress_arrives_late() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    writer
        .persist_established(change_cursor(b"deleted"))
        .await
        .unwrap();
    let op = crate::RetirementOp::new(fence, 1);
    let lanes = vec![PurgeLane::Change];
    let scopes = vec![scope.clone()];
    control
        .lane_retirements()
        .post(&control, op, scopes.clone(), lanes.clone());

    // The writer wake runs without a supervisor request. The queued read
    // resumes only after the writer drains that posted retirement.
    let replacement = wait_for_retirement(&writer, &scope).await;
    assert!(
        replacement.checkpoint.is_none(),
        "writer did not apply the retirement"
    );
    let cursor = change_cursor(b"replacement");
    writer
        .persist_established_at(cursor.clone(), None, replacement.generation)
        .await
        .unwrap();

    store
        .invalidate_scope(&account, fence, op, &scopes, &lanes)
        .await
        .unwrap();
    assert_eq!(
        store.get_change_cursor(&account, &scope).await.unwrap(),
        Some(cursor),
        "delayed ingress retired the replacement",
    );
    drop(writer);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn ckpt_resolution_holds_gate_until_fallback_mark_is_durable() {
    use std::sync::atomic::Ordering;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    let op = crate::RetirementOp::new(fence, 1);
    store.fail_invalidations.store(true, Ordering::SeqCst);
    store.fail_writes.store(true, Ordering::SeqCst);
    control
        .lane_retirements()
        .post(&control, op, vec![scope.clone()], vec![PurgeLane::Change]);
    assert!(matches!(
        writer.read_change_lane(scope.clone()).await,
        Err(Error::LaneRetirementPending)
    ));
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        None
    );

    store.fail_writes.store(false, Ordering::SeqCst);
    drop(writer);
    task.await.unwrap();
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        Some(op)
    );

    let (_, _, writer, task) = retirement_writer(&store, &account).await;
    assert!(writer.read_change_lane(scope.clone()).await.is_err());
    store.fail_invalidations.store(false, Ordering::SeqCst);
    assert!(
        wait_for_retirement(&writer, &scope)
            .await
            .checkpoint
            .is_none()
    );
    assert_eq!(
        store
            .inner
            .get_ledger(&account)
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        None
    );
    drop(writer);
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn ckpt_resolution_reconciles_a_fallback_mark_with_a_lost_reply() {
    use std::sync::atomic::Ordering;
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    writer
        .persist_established(change_cursor(b"deleted"))
        .await
        .unwrap();
    let op = crate::RetirementOp::new(fence, 1);
    store.fail_invalidations.store(true, Ordering::SeqCst);
    store.lose_ledger_reply.store(true, Ordering::SeqCst);
    control
        .lane_retirements()
        .post(&control, op, vec![scope.clone()], vec![PurgeLane::Change]);

    assert_eq!(
        writer
            .get_ledger()
            .await
            .unwrap()
            .owed_retirement(&scope, PurgeLane::Change),
        Some(op)
    );
    assert!(
        control
            .lane_retirements()
            .admit(&scope, &[PurgeLane::Change])
            .is_ok()
    );
    store.fail_invalidations.store(false, Ordering::SeqCst);
    assert!(
        wait_for_retirement(&writer, &scope)
            .await
            .checkpoint
            .is_none()
    );
    let durable = store.inner.get_ledger(&account).await.expect("read ledger");
    assert!(durable.rebaseline_demands().iter().any(|demand| {
        demand.target == crate::RebaselineTarget::Scope(scope.clone())
            && demand.reason == crate::RebaselineReason::RestartScope
    }));

    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn ckpt_resolution_refuses_a_watermarked_replay_after_store_retirement() {
    let account = AccountId("acct".into());
    let scope = email_scope();
    let store = seeded_store().await;
    let (fence, control, writer, task) = retirement_writer(&store, &account).await;
    let lane = writer.read_change_lane(scope.clone()).await.unwrap();
    let coverage = control.publication_ledger();
    let publication = coverage.register(
        Checkpoint::Change(change_cursor(b"before-retirement")),
        crate::cursor::CoverageClaim {
            lane_generation: Some(lane.generation),
            reports: Default::default(),
            generation: coverage.next_generation(),
        },
    );
    assert_eq!(
        writer.ack(publication.clone()).await.unwrap(),
        AckOutcome::Durable
    );
    assert_eq!(
        writer.ack(publication.clone()).await.unwrap(),
        AckOutcome::Durable
    );
    store
        .invalidate_scope(
            &account,
            fence,
            crate::RetirementOp::new(fence, 1),
            std::slice::from_ref(&scope),
            &[PurgeLane::Change],
        )
        .await
        .unwrap();
    assert_eq!(
        writer.ack(publication).await.unwrap(),
        AckOutcome::Withheld(CompletionRefusal::Unvouchable),
    );
    drop(writer);
    task.await.unwrap();
}

/// The acknowledged-pages counter follows the writer's rank frontier: a fresh
/// commit of rank `n` adds the ranks above the frontier, a late older receipt
/// adds nothing, and a write the store refuses counts nothing and leaves the
/// frontier where it was, so the next commit still adds the whole gap.
///
/// Bites: counting from the receipt's rank alone (no frontier) makes the late
/// older receipt add its rank; counting before the store write makes the
/// refused write add its rank and the later commit come up short.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn backfill_pages_acknowledged_follows_the_frontier_and_the_commit() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use std::sync::atomic::Ordering;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    // Each snapshot reports only what was recorded since the last one, so the
    // running total is kept here.
    let total = std::cell::Cell::new(0_u64);
    let acknowledged = || -> u64 {
        let recent: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == "bifrost_sync_backfill_pages_acknowledged_total"
            })
            .map(|(_, _, _, value)| match value {
                DebugValue::Counter(count) => count,
                other => panic!("unexpected metric value {other:?}"),
            })
            .sum();
        total.set(total.get() + recent);
        total.get()
    };

    let scope = email_scope();
    let store = seeded_store().await;
    let coverage = Arc::new(PendingCoverage::new());
    let (tx, task) = start_flaky_writer_on(Arc::clone(&store), Arc::clone(&coverage));
    let writer = WriterHandle::new(tx);
    let lane = writer
        .read_backfill_lane(scope.clone())
        .await
        .expect("lane read");
    let mint = |partition: &[u8]| {
        let mut token = coverage.register(
            Checkpoint::Backfill(backfill_row(&scope, partition, 1)),
            crate::cursor::CoverageClaim {
                lane_generation: Some(lane.generation),
                reports: Default::default(),
                generation: coverage.next_generation(),
            },
        );
        coverage.rank_numbered_send(&mut token);
        coverage.numbered_send_reached(&token);
        token
    };
    let first = mint(b"p1");
    let second = mint(b"p2");
    let third = mint(b"p3");
    let fourth = mint(b"p4");
    let fifth = mint(b"p5");

    // Rank 3 commits first and vouches for the whole prefix.
    assert!(writer.ack(third).await.is_ok());
    assert_eq!(acknowledged(), 3);
    // A late older receipt commits its row and adds nothing.
    assert!(writer.ack(first).await.is_ok());
    assert_eq!(acknowledged(), 3, "a late older receipt must add nothing");
    assert!(writer.ack(second).await.is_ok());
    assert_eq!(acknowledged(), 3);

    // A refused store write counts nothing and leaves the frontier alone.
    store.fail_transitions.store(true, Ordering::SeqCst);
    assert!(matches!(writer.ack(fourth).await, Err(Error::AckStore(_))));
    store.fail_transitions.store(false, Ordering::SeqCst);
    assert_eq!(acknowledged(), 3, "an uncommitted write must count nothing");
    // The next commit adds the whole gap above the unmoved frontier.
    assert!(writer.ack(fifth).await.is_ok());
    assert_eq!(acknowledged(), 5);
    drop(writer);
    task.await.unwrap();
}
