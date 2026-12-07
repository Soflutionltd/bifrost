//! An external consumer must still be able to OBTAIN and use the published
//! backfill checkpoint helper without an attached engine.
//!
//! A published type nobody outside the crate can build is removed in substance
//! even though its name survives. The bare-store `direct` target was removed by
//! owner ruling (2026-12-06) as a door that bypassed the writer's lineage
//! bookkeeping; the engine-less route that stays is a standalone writer
//! (`WriterHandle::spawn`) issuing the helper. Its fields stay public, so the
//! helper can still be taken apart and rebuilt by struct literal.
//!
//! This file lives outside the crate on purpose - it compiles against exactly
//! the surface a downstream consumer sees.

use std::sync::Arc;

use bifrost_sync::backfill::BackfillCheckpointWriter;
use bifrost_sync::cursor::InMemoryCheckpointStore;
use bifrost_sync::cursor::store::DynCheckpointStore;
use bifrost_sync::engine::writer::WriterHandle;
use bifrost_types::{AccountId, BackfillCheckpoint, BackfillProgress, CursorScope, Partition};

fn page(scope: &CursorScope, range: &[u8], done: u64) -> BackfillCheckpoint {
    BackfillCheckpoint {
        scope: scope.clone(),
        partition: Partition(range.to_vec()),
        progress_marker: None,
        progress: BackfillProgress {
            items_done: done,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    }
}

#[tokio::test]
async fn an_external_consumer_can_still_build_and_use_the_writer() {
    let store: Arc<DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let account = AccountId("external".into());
    let (boundary, _view) = bifrost_sync::cancel::Boundary::new();
    let (priority, _priority_rx) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_rx) = tokio::sync::watch::channel(None);
    let control =
        bifrost_sync::control::SyncControl::new(account.clone(), boundary, priority, bandwidth);
    // The handle stays alive for every assertion: the helper holds the writer
    // weakly, so dropping it would answer `ShuttingDown`.
    let (handle, _task) = WriterHandle::spawn(account.clone(), Arc::clone(&store), control, 4);

    let scope = CursorScope::Account;
    let (issued, resume) = handle
        .backfill_checkpoint_writer(scope.clone())
        .await
        .expect("the standalone writer issues a helper");
    assert!(resume.is_none(), "a fresh store holds no resume row");

    // Struct-literal route: the fields are public, so the helper can be taken
    // apart and rebuilt, and the rebuilt one still writes.
    let BackfillCheckpointWriter {
        account_id,
        store: target,
    } = issued;
    assert_eq!(account_id, account);
    let literal = BackfillCheckpointWriter {
        account_id,
        store: target,
    };

    let outcome = literal
        .persist(page(&scope, b"page:0:50", 50))
        .await
        .expect("the rebuilt helper writes");
    assert_eq!(outcome, bifrost_sync::AckOutcome::Durable);
    let persisted = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read")
        .expect("a checkpoint was written");
    assert_eq!(persisted.progress.items_done, 50);

    // Constructor route, over a fresh helper's target.
    let (fresh, resume) = handle
        .backfill_checkpoint_writer(scope.clone())
        .await
        .expect("a second helper");
    assert_eq!(resume.map(|row| row.progress.items_done), Some(50));
    let rebuilt = BackfillCheckpointWriter::new(fresh.account_id, fresh.store);

    // A later claim (an engine attaching) ends the standalone writer's
    // authority: the write is refused, not landed.
    store.claim_attachment(&account).await.expect("claim");
    assert!(
        rebuilt
            .persist(page(&scope, b"page:50:100", 100))
            .await
            .is_err()
    );
    let unchanged = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read")
        .expect("the earlier row survives");
    assert_eq!(unchanged.progress.items_done, 50);
}
