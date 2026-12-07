//! A snapshot-diff provider must not leave a ghost behind a crash between the
//! consumer's commit and the engine's acknowledgement.
//!
//! On a snapshot-diff provider (CardDAV, CalDAV without a sync token, the IMAP
//! known-UID diff) the change cursor IS the snapshot, and a deletion is
//! reported only for an object the previous snapshot holds. A consumer that
//! commits a batch and its ack token in one transaction, then dies before the
//! engine's acknowledgement lands, comes back to a durable cursor older than
//! what it holds. An object it committed from the lost position and the server
//! deleted meanwhile is in neither snapshot, so unless the consumer's saved
//! token makes the lost position durable at the next attach, the deletion is
//! never reported: an enterprise user sees a contact that was deleted on the
//! server and never goes away.
//!
//! Current-thread runtime with `start_paused`; every sleep is virtual.

mod common;

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bifrost_sync::cursor::AttachmentFence;
use bifrost_sync::{
    AckKey, AckKeyring, AckToken, CheckpointStore, CheckpointTransition, DebtLedger, EngineConfig,
    Error, InMemoryCheckpointStore, LaneRead, MultiplexerConfig, MultiplexerEvent, PurgeLane,
    RetireExpect, SyncEngine, decode_ack_token, encode_ack_token,
};
use bifrost_types::{
    AccountFactory, AccountId, BackfillCheckpoint, Batch, Change, ChangeCursor, Checkpoint,
    CursorEstablishment, CursorScope, ObjectChange, ObjectChangeKind, ObjectId, PageBoundary,
    SyncEvent,
};

type Server = Arc<Mutex<BTreeSet<String>>>;

fn snapshot_bytes(set: &BTreeSet<String>) -> Vec<u8> {
    set.iter()
        .cloned()
        .collect::<Vec<_>>()
        .join(",")
        .into_bytes()
}

fn snapshot_of(cursor: &ChangeCursor) -> BTreeSet<String> {
    std::str::from_utf8(&cursor.server_state.bytes)
        .expect("utf8 snapshot")
        .split(',')
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .collect()
}

/// A snapshot-diff provider: the cursor is the set of ids the server held,
/// every poll diffs it against the server's current set and answers the new
/// set as the next cursor, the way the DAV collection kernel does.
///
/// Polls answer nothing until `ready`: the attach may poll before the consumer
/// can subscribe, and a batch no numbered receiver can take is a separate
/// door this test does not exercise.
fn snapshot_stub(
    scope: &CursorScope,
    server: Server,
    ready: Arc<AtomicBool>,
) -> common::StubAccount {
    let mut stub = common::StubAccount::new(vec![scope.clone()]);
    stub.establishment = |scope| CursorEstablishment::Ready(common::cursor_for(scope, b""));
    stub.changes_hook = Some(Arc::new(move |cursor: &ChangeCursor| {
        if !ready.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let previous = snapshot_of(cursor);
        let current = server.lock().expect("server").clone();
        let mut items = Vec::new();
        for id in current.difference(&previous) {
            items.push(Change::ObjectChange(ObjectChange {
                id: ObjectId(id.clone()),
                kind: ObjectChangeKind::Created,
            }));
        }
        for id in previous.difference(&current) {
            items.push(Change::ObjectChange(ObjectChange {
                id: ObjectId(id.clone()),
                kind: ObjectChangeKind::Destroyed,
            }));
        }
        if items.is_empty() {
            return Vec::new();
        }
        vec![SyncEvent::Batch(Batch {
            items,
            page_boundary: PageBoundary::Final,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(common::cursor_for(
                &cursor.scope,
                &snapshot_bytes(&current),
            ))),
        })]
    }));
    stub
}

fn config() -> EngineConfig {
    let poll = Duration::from_millis(50);
    EngineConfig {
        multiplexer: MultiplexerConfig {
            poll_initial: poll,
            poll_min: poll,
            poll_max: poll,
            ..MultiplexerConfig::default()
        },
        ..EngineConfig::default()
    }
}

/// The engine's store, able to refuse the write that adopts a saved position
/// (the only change write under a chain tag with no live acknowledgement in
/// these tests' handoff processes).
struct EngineStore {
    inner: Arc<InMemoryCheckpointStore>,
    refuse_change_writes: AtomicBool,
}

impl CheckpointStore for EngineStore {
    bifrost_sync::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        if matches!(transition.checkpoint, Checkpoint::Change(_))
            && self.refuse_change_writes.load(Ordering::SeqCst)
        {
            return Box::pin(async {
                Err(Error::CheckpointStore("refused change write".to_owned()))
            });
        }
        self.inner.apply_transition(account, fence, transition)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<DebtLedger, Error>> + Send + 'a>> {
        self.inner.get_ledger(account)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>> {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<LaneRead<BackfillCheckpoint>, Error>> + Send + 'a>>
    {
        self.inner.read_backfill_lane(account, scope)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>> {
        self.inner.retire_lane(account, fence, scope, lane, expect)
    }
}

/// The consumer's own store: the objects it holds, and the ack tokens it
/// committed beside them, encoded as a consumer persists them, and as the
/// values it was handed (for a consumer that restarts the engine without
/// restarting itself).
#[derive(Default)]
struct Consumer {
    objects: BTreeSet<String>,
    saved_tokens: Vec<Vec<u8>>,
    in_memory: Vec<AckToken>,
}

impl Consumer {
    /// Apply one event and commit its token with it, in one transaction.
    fn commit(&mut self, event: &MultiplexerEvent, keys: &AckKeyring) {
        if let SyncEvent::Batch(batch) = event.event.as_ref() {
            for change in &batch.items {
                if let Change::Inventory(entry) = change {
                    self.objects.insert(entry.id.0.clone());
                }
                if let Change::ObjectChange(object) = change {
                    match object.kind {
                        ObjectChangeKind::Destroyed => {
                            self.objects.remove(&object.id.0);
                        }
                        _ => {
                            self.objects.insert(object.id.0.clone());
                        }
                    }
                }
            }
        }
        if let Some(token) = event.ack_token() {
            self.saved_tokens.push(encode_ack_token(token, keys));
            self.in_memory.push(token.clone());
        }
    }
}

/// Which saved tokens the restarted consumer hands to the attach.
#[derive(Clone, Copy)]
enum Handoff {
    /// Every token it committed.
    All,
    /// Only the newest one.
    Latest,
    /// None: the plain attach door.
    Nothing,
    /// Every token, as the values it was handed, never encoded.
    InMemory,
}

/// One account over one store, across process lifetimes.
struct World {
    account_id: AccountId,
    scope: CursorScope,
    store: Arc<EngineStore>,
    server: Server,
    keys: AckKeyring,
    consumer: Consumer,
}

impl World {
    fn new() -> Self {
        Self {
            account_id: AccountId("snapshot-ghost".to_owned()),
            scope: CursorScope::Account,
            store: Arc::new(EngineStore {
                inner: Arc::new(InMemoryCheckpointStore::default()),
                refuse_change_writes: AtomicBool::new(false),
            }),
            server: Arc::default(),
            keys: AckKeyring::single(AckKey::new(0, [3; 32])),
            consumer: Consumer::default(),
        }
    }

    fn engine(&self) -> SyncEngine {
        SyncEngine::builder(Arc::clone(&self.store) as Arc<dyn CheckpointStore>)
            .config(config())
            .build()
            .expect("engine config is valid")
    }

    fn saved(&self, handoff: Handoff) -> Vec<AckToken> {
        let restore = |bytes: &Vec<u8>| decode_ack_token(bytes, &self.keys).expect("restore");
        match handoff {
            Handoff::All => self.consumer.saved_tokens.iter().map(restore).collect(),
            Handoff::Latest => self
                .consumer
                .saved_tokens
                .last()
                .map(restore)
                .into_iter()
                .collect(),
            Handoff::Nothing => Vec::new(),
            Handoff::InMemory => self.consumer.in_memory.clone(),
        }
    }

    fn factory(&self, ready: &Arc<AtomicBool>) -> Arc<dyn AccountFactory> {
        Arc::new(common::StubFactory::queue(vec![Arc::new(snapshot_stub(
            &self.scope,
            Arc::clone(&self.server),
            Arc::clone(ready),
        ))]))
    }

    /// One process: attach handing back `handoff` of the consumer's saved
    /// tokens, then create each id of `created` on the server (each its own
    /// batch) and let the consumer commit it with its token, acknowledging
    /// the batches of the first `acknowledged` ids. With `settle` the
    /// consumer then keeps reading and acknowledging for a while; without it
    /// the process dies with the rest unacknowledged.
    async fn process(
        &mut self,
        handoff: Handoff,
        created: &[&str],
        acknowledged: usize,
        settle: bool,
    ) {
        let engine = self.engine();
        let ready = Arc::new(AtomicBool::new(false));
        let factory = self.factory(&ready);
        let saved = self.saved(handoff);
        engine
            .attach_resuming(self.account_id.clone(), factory, saved)
            .await
            .expect("attach succeeds");
        let mut events = engine
            .account_changes_stream(&self.account_id)
            .expect("attached account has a change stream");
        ready.store(true, Ordering::SeqCst);
        let consumer = &mut self.consumer;
        let keys = &self.keys;
        let account_id = &self.account_id;
        let server = &self.server;
        let mut read = async |until: Option<&str>, acknowledge: bool| loop {
            let event = events.recv().await.expect("stream open");
            consumer.commit(&event, keys);
            if acknowledge && let Some(token) = event.ack_token().cloned() {
                let _ = engine.ack(account_id, token).await.expect("ack");
            }
            if until.is_some_and(|id| consumer.objects.contains(id)) {
                return;
            }
        };
        for (index, id) in created.iter().enumerate() {
            server.lock().expect("server").insert((*id).to_owned());
            tokio::time::timeout(
                Duration::from_secs(30),
                read(Some(id), index < acknowledged),
            )
            .await
            .expect("the creation is delivered");
        }
        if settle {
            let _ = tokio::time::timeout(Duration::from_secs(10), read(None, true)).await;
        }
        drop(events);
        engine
            .detach(&self.account_id)
            .await
            .expect("detach succeeds");
    }

    fn delete(&self, ids: &[&str]) {
        for id in ids {
            self.server.lock().expect("server").remove(*id);
        }
    }

    async fn stored_snapshot(&self) -> BTreeSet<String> {
        snapshot_of(
            &self
                .store
                .inner
                .get_change_cursor(&self.account_id, &self.scope)
                .await
                .expect("store read")
                .expect("a durable cursor"),
        )
    }
}

/// One process delivers a creation per id in `created`, the consumer commits
/// each with its token, and the process dies with nothing acknowledged. The
/// server then deletes every one of them; a second process attaches over the
/// same store, the consumer hands back its tokens as `handoff` says, then
/// reads and acknowledges. Answers what the consumer holds at the end.
async fn crash_then_delete(created: &[&str], handoff: Handoff) -> BTreeSet<String> {
    let mut world = World::new();
    world.process(Handoff::Nothing, created, 0, false).await;
    world.delete(created);
    world.process(handoff, &[], 0, true).await;
    world.consumer.objects
}

#[tokio::test(start_paused = true)]
async fn a_deletion_after_a_crash_between_commit_and_ack_is_still_reported() {
    let held = crash_then_delete(&["x"], Handoff::All).await;
    assert!(
        held.is_empty(),
        "deleted on the server but still held by the consumer: {held:?}"
    );
}

/// With no delivery gap and no branch, the newest token alone recovers every
/// position before it: it descends from the stored row through all of them.
#[tokio::test(start_paused = true)]
async fn the_newest_saved_token_alone_recovers_every_batch_before_it() {
    let held = crash_then_delete(&["x", "y", "z"], Handoff::Latest).await;
    assert!(
        held.is_empty(),
        "deleted on the server but still held by the consumer: {held:?}"
    );
}

/// A consumer that restarts the engine without restarting itself hands back
/// the token values it was given, never encoded; they recover the same way.
#[tokio::test(start_paused = true)]
async fn tokens_handed_back_in_memory_recover_the_lost_position() {
    let held = crash_then_delete(&["x"], Handoff::InMemory).await;
    assert!(
        held.is_empty(),
        "deleted on the server but still held by the consumer: {held:?}"
    );
}

/// An adoption the store refuses fails the attach rather than resuming from
/// the older row: a resumed scope's first acknowledgement would make the
/// token ineligible for good. The retried attach recovers.
#[tokio::test(start_paused = true)]
async fn a_refused_adoption_fails_the_attach_and_a_retry_recovers() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &["x"], 0, false).await;
    world.delete(&["x"]);
    world
        .store
        .refuse_change_writes
        .store(true, Ordering::SeqCst);
    let engine = world.engine();
    let ready = Arc::new(AtomicBool::new(false));
    let attached = engine
        .attach_resuming(
            world.account_id.clone(),
            world.factory(&ready),
            world.saved(Handoff::All),
        )
        .await;
    assert!(attached.is_err(), "a refused adoption fails the attach");
    drop(engine);
    world
        .store
        .refuse_change_writes
        .store(false, Ordering::SeqCst);
    world.process(Handoff::All, &[], 0, true).await;
    assert!(
        world.consumer.objects.is_empty(),
        "deleted on the server but still held by the consumer: {:?}",
        world.consumer.objects
    );
}

/// A batch of changes that reached no numbered receiver ends the chain: a
/// later saved token is not adopted past changes no consumer committed, which
/// resuming from the older row offers again.
#[tokio::test(start_paused = true)]
async fn a_saved_token_past_a_batch_nobody_received_is_not_adopted() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &[], 0, false).await;
    let engine = world.engine();
    let ready = Arc::new(AtomicBool::new(true));
    engine
        .attach_resuming(world.account_id.clone(), world.factory(&ready), Vec::new())
        .await
        .expect("attach succeeds");
    // Created while nobody is subscribed: the batch reaches no reader.
    world.server.lock().expect("server").insert("x".to_owned());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut events = engine
        .account_changes_stream(&world.account_id)
        .expect("attached account has a change stream");
    world.server.lock().expect("server").insert("y".to_owned());
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = events.recv().await.expect("stream open");
            world.consumer.commit(&event, &world.keys);
            if world.consumer.objects.contains("y") {
                return;
            }
        }
    })
    .await
    .expect("the creation of y is delivered");
    assert!(
        !world.consumer.objects.contains("x"),
        "x went out before anyone subscribed"
    );
    drop(events);
    engine
        .detach(&world.account_id)
        .await
        .expect("detach succeeds");
    drop(engine);

    world.process(Handoff::All, &[], 0, false).await;
    assert_eq!(
        world.stored_snapshot().await,
        BTreeSet::new(),
        "the position past the unseen batch is not adopted"
    );
}

/// A token of a scope the attach did not establish (not discovered this time)
/// is handed back unsettled, and a later attach that discovers the scope again
/// still recovers with it.
#[tokio::test(start_paused = true)]
async fn a_token_of_an_undiscovered_scope_is_handed_back_unsettled() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &["x"], 0, false).await;
    world.delete(&["x"]);
    let engine = world.engine();
    let ready = Arc::new(AtomicBool::new(false));
    let elsewhere = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let factory: Arc<dyn AccountFactory> = Arc::new(common::StubFactory::queue(vec![Arc::new(
        snapshot_stub(&elsewhere, Arc::clone(&world.server), Arc::clone(&ready)),
    )]));
    let saved = world.saved(Handoff::All);
    let (_, unsettled) = engine
        .attach_resuming(world.account_id.clone(), factory, saved.clone())
        .await
        .expect("attach succeeds");
    assert_eq!(unsettled, saved, "the scope was not established");
    engine
        .detach(&world.account_id)
        .await
        .expect("detach succeeds");
    drop(engine);
    world.process(Handoff::All, &[], 0, true).await;
    assert!(
        world.consumer.objects.is_empty(),
        "deleted on the server but still held by the consumer: {:?}",
        world.consumer.objects
    );
}

/// A token of an undiscovered scope whose row a reset has since cleared can
/// never be adopted, so it is not handed back: it would otherwise come back at
/// every attach while the scope stays absent, its debt replayed each time.
/// Bites: handed back whenever it carries a chain position, it is.
#[tokio::test(start_paused = true)]
async fn a_token_of_a_cleared_row_is_not_handed_back() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &["x"], 0, false).await;
    let fence = world
        .store
        .inner
        .claim_attachment(&world.account_id)
        .await
        .expect("claim");
    let ledger = world
        .store
        .inner
        .get_ledger(&world.account_id)
        .await
        .expect("ledger");
    world
        .store
        .inner
        .clear_account_checkpoints(&world.account_id, fence, ledger)
        .await
        .expect("account-wide clear");
    let engine = world.engine();
    let ready = Arc::new(AtomicBool::new(false));
    let elsewhere = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let factory: Arc<dyn AccountFactory> = Arc::new(common::StubFactory::queue(vec![Arc::new(
        snapshot_stub(&elsewhere, Arc::clone(&world.server), Arc::clone(&ready)),
    )]));
    let saved = world.saved(Handoff::All);
    assert!(!saved.is_empty());
    let (_, unsettled) = engine
        .attach_resuming(world.account_id.clone(), factory, saved)
        .await
        .expect("attach succeeds");
    assert!(
        unsettled.is_empty(),
        "a token of a cleared row was handed back"
    );
    engine
        .detach(&world.account_id)
        .await
        .expect("detach succeeds");
}

/// The plain attach door keeps today's answer: with no token handed back the
/// engine has nothing to order the lost position by, and the ghost stays.
/// Pinned so a change that starts adopting positions from somewhere else is
/// noticed.
#[tokio::test(start_paused = true)]
async fn without_the_saved_tokens_the_lost_position_stays_lost() {
    let held = crash_then_delete(&["x"], Handoff::Nothing).await;
    assert_eq!(held, BTreeSet::from(["x".to_owned()]));
}

/// Two processes that both died unacknowledged, each from the same stored
/// row, leave two branches nothing orders: adopting either could step over
/// the other's committed creations. Neither is adopted.
#[tokio::test(start_paused = true)]
async fn saved_tokens_on_two_branches_from_one_row_adopt_nothing() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &["x"], 0, false).await;
    world.process(Handoff::Nothing, &["y"], 0, false).await;
    assert_eq!(world.consumer.saved_tokens.len(), 2);
    world.process(Handoff::All, &[], 0, false).await;
    assert_eq!(
        world.stored_snapshot().await,
        BTreeSet::new(),
        "neither branch's position becomes durable"
    );
}

/// The live acknowledgement writes its row under the chain position, so a
/// later token of the same process descends from that row: a crash after
/// some batches were acknowledged still recovers the ones that were not.
#[tokio::test(start_paused = true)]
async fn a_token_saved_after_a_live_acknowledgement_descends_from_its_row() {
    let mut world = World::new();
    world.process(Handoff::Nothing, &["x", "y"], 1, false).await;
    assert_eq!(
        world.stored_snapshot().await,
        BTreeSet::from(["x".to_owned()]),
        "the first batch was acknowledged live"
    );
    world.delete(&["x", "y"]);
    world.process(Handoff::Latest, &[], 0, true).await;
    assert!(
        world.consumer.objects.is_empty(),
        "deleted on the server but still held by the consumer: {:?}",
        world.consumer.objects
    );
}
