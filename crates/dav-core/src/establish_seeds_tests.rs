use std::sync::{Arc, Mutex};
use std::time::Duration;

use bifrost_types::AccountOperation;
use tokio::sync::Semaphore;

use super::{EstablishmentSeeds, SEED_LOOKAHEAD, SnapshotFetch};
use crate::DavProtocol;
use crate::collection_account::CollectionSnapshot;

/// A scripted establishment fetch: records every request, answers each with
/// a token naming the collection and its request number, and holds the
/// collections in `held` until the gate is opened.
#[derive(Clone)]
struct Wire {
    calls: Arc<Mutex<Vec<String>>>,
    held: Arc<Mutex<Vec<String>>>,
    failing: Arc<Mutex<Vec<String>>>,
    gate: Arc<Semaphore>,
}

impl Wire {
    fn new() -> Self {
        Self {
            calls: Arc::default(),
            held: Arc::default(),
            failing: Arc::default(),
            gate: Arc::new(Semaphore::new(0)),
        }
    }

    fn fetch(&self) -> SnapshotFetch {
        let wire = self.clone();
        Arc::new(move |collection: String| {
            let wire = wire.clone();
            Box::pin(async move {
                let number = {
                    let mut calls = wire.calls.lock().unwrap();
                    calls.push(collection.clone());
                    calls.iter().filter(|call| **call == collection).count()
                };
                if wire.held.lock().unwrap().contains(&collection) {
                    let _permit = wire.gate.acquire().await.unwrap();
                }
                if wire.failing.lock().unwrap().contains(&collection) {
                    return Err(crate::local_error(
                        AccountOperation::EstablishCursor,
                        "scripted failure",
                        DavProtocol::CalDav,
                    ));
                }
                Ok(CollectionSnapshot {
                    collection_url: collection.clone(),
                    token: Some(format!("{collection}#{number}")),
                    ..CollectionSnapshot::default()
                })
            })
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn count(&self, collection: &str) -> usize {
        self.calls()
            .iter()
            .filter(|call| *call == collection)
            .count()
    }
}

fn collections(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("c{index}")).collect()
}

fn seeds(count: usize) -> EstablishmentSeeds {
    EstablishmentSeeds::new(DavProtocol::CalDav, collections(count))
}

async fn token(seeds: &EstablishmentSeeds, wire: &Wire, collection: &str) -> String {
    seeds
        .snapshot(collection.to_owned(), wire.fetch())
        .await
        .expect("snapshot")
        .token
        .expect("token")
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

/// One scope's establishment, and a repeat of the same collection (a restart
/// or a retry), never list the rest of the account.
#[tokio::test(start_paused = true)]
async fn one_collection_establishing_repeatedly_speculates_nothing() {
    let seeds = seeds(6);
    let wire = Wire::new();
    token(&seeds, &wire, "c0").await;
    token(&seeds, &wire, "c0").await;
    settle().await;
    assert_eq!(wire.calls(), ["c0", "c0"]);
}

/// The second distinct collection starts a lookahead bounded by
/// `SEED_LOOKAHEAD`, in discovery order; a claimed seed is served without
/// its own request and replaced by the next collection, and no collection
/// is ever requested twice.
#[tokio::test(start_paused = true)]
async fn a_second_collection_starts_a_bounded_lookahead_that_claims_replenish() {
    let seeds = seeds(8);
    let wire = Wire::new();
    token(&seeds, &wire, "c0").await;
    token(&seeds, &wire, "c1").await;
    settle().await;
    let mut started = wire.calls();
    started.sort();
    assert_eq!(started, ["c0", "c1", "c2", "c3", "c4", "c5"]);
    assert_eq!(SEED_LOOKAHEAD, 4);
    assert_eq!(
        token(&seeds, &wire, "c2").await,
        "c2#1",
        "served by the seed"
    );
    settle().await;
    assert_eq!(wire.count("c2"), 1);
    assert_eq!(wire.count("c6"), 1, "the claim started one replacement");
    assert_eq!(
        wire.count("c7"),
        0,
        "never more than the lookahead unclaimed"
    );
    for collection in ["c3", "c4", "c5", "c6", "c7"] {
        token(&seeds, &wire, collection).await;
    }
    settle().await;
    for collection in collections(8) {
        assert_eq!(wire.count(&collection), 1, "{collection} requested once");
    }
}

/// A failed first attempt is not a burst: its retry speculates nothing.
#[tokio::test(start_paused = true)]
async fn a_retry_of_a_failed_first_establishment_does_not_trigger() {
    let seeds = seeds(6);
    let wire = Wire::new();
    wire.failing.lock().unwrap().push("c0".into());
    assert!(seeds.snapshot("c0".into(), wire.fetch()).await.is_err());
    wire.failing.lock().unwrap().clear();
    token(&seeds, &wire, "c0").await;
    settle().await;
    assert_eq!(wire.calls(), ["c0", "c0"]);
}

/// A collection whose live poll has started is never served a seed, also
/// when the poll lands while the claim is waiting on it.
#[tokio::test(start_paused = true)]
async fn a_live_poll_wins_over_its_seed() {
    let seeds = Arc::new(seeds(6));
    let wire = Wire::new();
    wire.held.lock().unwrap().push("c3".into());
    token(&seeds, &wire, "c0").await;
    token(&seeds, &wire, "c1").await;
    settle().await;
    seeds.invalidate("c2");
    assert_eq!(token(&seeds, &wire, "c2").await, "c2#2", "fetched fresh");

    let claim = tokio::spawn({
        let seeds = Arc::clone(&seeds);
        let wire = wire.clone();
        async move { token(&seeds, &wire, "c3").await }
    });
    settle().await;
    seeds.invalidate("c3");
    wire.held.lock().unwrap().clear();
    assert_eq!(
        claim.await.unwrap(),
        "c3#2",
        "the in-flight seed was refused"
    );
}

/// Close during a claim stops the seed and sends no fallback request.
#[tokio::test(start_paused = true)]
async fn close_during_a_claim_sends_no_fallback() {
    let seeds = Arc::new(seeds(6));
    let wire = Wire::new();
    wire.held.lock().unwrap().push("c2".into());
    token(&seeds, &wire, "c0").await;
    token(&seeds, &wire, "c1").await;
    settle().await;
    let claim = tokio::spawn({
        let seeds = Arc::clone(&seeds);
        let fetch = wire.fetch();
        async move { seeds.snapshot("c2".into(), fetch).await }
    });
    settle().await;
    seeds.close();
    assert!(claim.await.unwrap().is_err());
    assert_eq!(wire.count("c2"), 1);
    // Closed: nothing is sent any more, seeded or direct.
    wire.held.lock().unwrap().clear();
    let before = wire.calls().len();
    assert!(seeds.snapshot("c3".into(), wire.fetch()).await.is_err());
    settle().await;
    assert_eq!(wire.calls().len(), before);
}

/// Only distinct successful fresh establishments trigger: a failed second
/// fetch, or the restart of a collection already polled live, does not.
#[tokio::test(start_paused = true)]
async fn failed_or_live_establishments_do_not_trigger() {
    let seeds = seeds(6);
    let wire = Wire::new();
    token(&seeds, &wire, "c0").await;
    wire.failing.lock().unwrap().push("c1".into());
    assert!(seeds.snapshot("c1".into(), wire.fetch()).await.is_err());
    seeds.invalidate("c2");
    token(&seeds, &wire, "c2").await;
    settle().await;
    assert_eq!(wire.calls(), ["c0", "c1", "c2"]);
}

/// A live poll naming its collection in another spelling of the same URL
/// still retires the discovered collection's seed.
#[tokio::test(start_paused = true)]
async fn invalidation_matches_equivalent_collection_urls() {
    let url = |name: &str| format!("https://dav.example.test/{name}/");
    let seeds = EstablishmentSeeds::new(
        DavProtocol::CalDav,
        ["a", "b", "c"].into_iter().map(url).collect(),
    );
    let wire = Wire::new();
    token(&seeds, &wire, &url("a")).await;
    token(&seeds, &wire, &url("b")).await;
    settle().await;
    assert_eq!(wire.count(&url("c")), 1, "seeded");
    seeds.invalidate("https://DAV.example.test:443/c/");
    token(&seeds, &wire, &url("c")).await;
    assert_eq!(wire.count(&url("c")), 2, "fetched fresh");
}

/// A seed older than the window, or one that failed, falls back to a direct
/// fetch; past the window nothing new is speculated.
#[tokio::test(start_paused = true)]
async fn an_expired_or_failed_seed_falls_back_to_a_direct_fetch() {
    let seeds = seeds(8);
    let wire = Wire::new();
    wire.failing.lock().unwrap().push("c2".into());
    token(&seeds, &wire, "c0").await;
    token(&seeds, &wire, "c1").await;
    settle().await;
    wire.failing.lock().unwrap().clear();
    assert_eq!(
        token(&seeds, &wire, "c2").await,
        "c2#2",
        "failed seed refetched"
    );
    settle().await;
    tokio::time::advance(super::SEED_WINDOW + Duration::from_secs(1)).await;
    assert_eq!(
        token(&seeds, &wire, "c3").await,
        "c3#2",
        "expired seed refetched"
    );
    settle().await;
    assert_eq!(wire.count("c7"), 0, "no speculation after the window");
}
