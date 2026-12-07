//! `run_establish`'s own gates, driven through an attached engine's writer.
use super::{PurgeEvidence, run_establish};
use crate::Error;
use crate::engine::recovery::pacing::RepairPacing;
use crate::engine::{AccountSlot, ReattachAttempt, SyncEngine};
use crate::test_common as common;
use bifrost_types::{AccountId, CursorScope, ObjectType};
use std::collections::HashSet;
use std::sync::Arc;

const SCOPE: CursorScope = CursorScope::Type(ObjectType::Email);

async fn attach(account: common::StubAccount) -> (SyncEngine, Arc<AccountSlot>, AccountId) {
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("establish".into());
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    (engine, slot, id)
}

/// A deletion mark can reach establishment before the retirement moves the
/// epoch or fence.
#[tokio::test(start_paused = true)]
async fn a_live_establishment_of_a_scope_whose_deletion_is_pending_writes_nothing() {
    assert_retired_establishment_writes_nothing(true).await;
}

/// A consumer-built reopen sender can bump the epoch without setting a
/// pending mark. Park the retirement before it raises the fence.
#[tokio::test(start_paused = true)]
async fn an_unmarked_retirement_invalidates_the_establishments_baseline_epoch() {
    assert_retired_establishment_writes_nothing(false).await;
}

async fn assert_retired_establishment_writes_nothing(mark_pending: bool) {
    let (engine, slot, id) = attach(common::StubAccount::new(vec![])).await;
    let account = common::StubAccount::new(vec![]);
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);
    let epoch = ctx.cursors.lifecycle_epoch(&SCOPE);
    let mut fence = ctx.coverage.scope_fence(&SCOPE);
    let mark = mark_pending.then(|| slot.pending_deletions.mark(SCOPE));
    if !mark_pending {
        ctx.cursors.bump_lifecycle_epoch(&SCOPE);
    }
    let result = run_establish(
        &id,
        &account,
        SCOPE,
        Arc::clone(&ctx.cursors),
        &writer,
        Arc::clone(&ctx.delivery),
        &ctx.control,
        Arc::clone(&ctx.coverage),
        true,
        &ctx.shutdown,
        None,
        &ctx,
        &mut RepairPacing::default(),
        &mut fence,
        epoch,
        &mut PurgeEvidence::None,
        super::WalkPolicy::Walk,
        None,
    )
    .await;
    assert!(
        matches!(result, Err(Error::Superseded)),
        "{:?}",
        result.err()
    );
    assert!(ctx.cursors.snapshot(&SCOPE).is_none(), "nothing installed");
    assert!(
        engine
            .checkpoints
            .get_change_cursor(&id, &SCOPE)
            .await
            .expect("read")
            .is_none(),
        "nothing persisted"
    );
    drop(mark);
    drop(ctx);
    drop(writer);
    engine.detach(&id).await.expect("detach");
}

/// A reattach that claims an earlier attempt's provisional row confirms it
/// only when it installs the row as read (a `Ready` stored cursor). Resumed
/// through an inventory fusion, the row stays unconfirmed, and a commit that
/// admits the scope condemns it instead of pardoning a cursor the cutover
/// never installed.
#[tokio::test(start_paused = true)]
async fn a_reattach_confirms_a_claimed_row_only_when_it_installs_it_as_read() {
    for resumed_through_fusion in [false, true] {
        let (engine, slot, id) = attach(common::StubAccount::new(vec![])).await;
        let mut account = common::StubAccount::new(vec![]);
        account.resume_inventory = resumed_through_fusion;
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let epoch = ctx.cursors.lifecycle_epoch(&SCOPE);
        writer
            .reattach_insert_at(
                ReattachAttempt::for_test(91),
                epoch,
                common::cursor_for(&SCOPE, b"provisional"),
                None,
                crate::LaneGeneration::default(),
                None,
            )
            .await
            .expect("insert");
        let claim = crate::engine::writer::ReattachClaim {
            attempt: ReattachAttempt::for_test(92),
            epoch,
        };
        let mut fence = ctx.coverage.scope_fence(&SCOPE);
        let staged = Arc::new(crate::cursor::CursorRegistry::new());
        // The fusion arm's own outcome is not under test: a stub with no
        // inventory may end it either way. What matters is what it left the
        // claimed row.
        let _ = run_establish(
            &id,
            &account,
            SCOPE,
            staged,
            &writer,
            Arc::clone(&ctx.delivery),
            &ctx.control,
            Arc::clone(&ctx.coverage),
            false,
            &ctx.shutdown,
            Some(claim),
            &ctx,
            &mut RepairPacing::default(),
            &mut fence,
            epoch,
            &mut PurgeEvidence::None,
            // The deferred walk leaves the claimed row unconfirmed too; the
            // fusion arm pins the same outcome on the walking path.
            super::WalkPolicy::Walk,
            None,
        )
        .await;
        writer
            .reattach_commit(ReattachAttempt::for_test(92), HashSet::from([SCOPE]))
            .await
            .expect("commit sent");
        // Served after the commit: an ordinary read sees only a promoted row.
        let row = writer.get_change_cursor(SCOPE, None).await.expect("read");
        assert_eq!(
            row.is_some(),
            !resumed_through_fusion,
            "pardoned only when installed as read (fusion: {resumed_through_fusion})"
        );
        drop(ctx);
        drop(writer);
        engine.detach(&id).await.expect("detach");
    }
}
