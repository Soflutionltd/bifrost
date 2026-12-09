use std::{
    fmt::{self, Debug},
    ops::{Deref, DerefMut},
    sync::{
        Arc, Condvar, Mutex, OnceLock, TryLockError,
        atomic::{AtomicU32, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use super::{
    super::{Error, SmtpConnection},
    PoolConfig, idle_connection_expired, pool_worker_interval,
};
use crate::transport::smtp::{error, transport::SmtpClient};

pub(crate) struct Pool {
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    config: PoolConfig,
    // Checkout rejects poison. Cleanup recovers ownership to release resources,
    // including during unwinding, without a second panic.
    connections: Mutex<Option<Vec<ParkedConnection>>>,
    available: Condvar,
    live: AtomicU32,
    thread_terminator: Option<mpsc::SyncSender<()>>,
    client: SmtpClient,
    worker_error: OnceLock<std::io::Error>,
}

struct ParkedConnection {
    conn: SmtpConnection,
    since: Instant,
}

pub(crate) struct PooledConnection {
    conn: Option<SmtpConnection>,
    pool: Arc<Pool>,
}

// Own admission until a connection takes over its eventual release. Declare
// this before the idle-set lock so unwinding drops the lock before notifying.
struct LiveReservation<'a> {
    pool: &'a Pool,
    transferred: bool,
}

impl LiveReservation<'_> {
    fn transfer(mut self) {
        self.transferred = true;
    }
}

impl Drop for LiveReservation<'_> {
    fn drop(&mut self) {
        if !self.transferred {
            self.pool.release_live();
        }
    }
}

impl Pool {
    pub(crate) fn new(config: PoolConfig, client: SmtpClient) -> Arc<Self> {
        Self::with_worker(config, client, |worker| {
            thread::Builder::new()
                .name("bifrost-smtp-connection-pool".into())
                .spawn(worker)
                .map(|_| ())
        })
    }

    fn with_worker(
        config: PoolConfig,
        client: SmtpClient,
        spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<()>,
    ) -> Arc<Self> {
        let (thread_terminator, thread_rx) = if config.min_idle > 0 {
            let (thread_tx, thread_rx) = mpsc::sync_channel(1);
            (Some(thread_tx), Some(thread_rx))
        } else {
            (None, None)
        };

        let pool = Arc::new(Self {
            #[cfg(feature = "tracing")]
            span: tracing::debug_span!(parent: None, "bifrost.smtp.pool"),
            config,
            connections: Mutex::new(Some(Vec::new())),
            available: Condvar::new(),
            live: AtomicU32::new(0),
            thread_terminator,
            client,
            worker_error: OnceLock::new(),
        });

        if let Some(thread_rx) = thread_rx {
            let pool_ = Arc::clone(&pool);

            let min_idle = pool_.config.min_idle;
            let idle_timeout = pool_.config.idle_timeout;
            let pool = Arc::downgrade(&pool_);

            let spawned = spawn(Box::new(move || {
                while let Some(pool) = pool.upgrade() {
                    #[cfg(feature = "tracing")]
                    tracing::trace!("running cleanup tasks");

                    #[allow(clippy::needless_collect)]
                    let (count, dropped) = {
                        let mut connections = pool
                            .connections
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        let Some(connections) = connections.as_mut() else {
                            // The transport was shut down
                            return;
                        };

                        let to_drop = connections
                            .iter()
                            .enumerate()
                            .rev()
                            .filter(|(_, conn)| {
                                idle_connection_expired(conn.idle_duration(), idle_timeout)
                            })
                            .map(|(i, _)| i)
                            .collect::<Vec<_>>();
                        let dropped = to_drop
                            .into_iter()
                            .map(|i| connections.remove(i))
                            .collect::<Vec<_>>();

                        (connections.len(), dropped)
                    };

                    #[cfg(feature = "tracing")]
                    let mut created = 0;
                    for _ in count..(min_idle as usize) {
                        match pool.replenish(|| {
                            pool.client.connection(
                                #[cfg(feature = "tracing")]
                                &pool.span,
                            )
                        }) {
                            Ok(true) => {}
                            Ok(false) => break,
                            Err(_) => {
                                #[cfg(feature = "tracing")]
                                tracing::warn!("could not establish idle SMTP connection");

                                break;
                            }
                        }

                        #[cfg(feature = "tracing")]
                        {
                            created += 1;
                        }
                    }

                    #[cfg(feature = "tracing")]
                    if created > 0 {
                        tracing::debug!("created {} idle connections", created);
                    }

                    if !dropped.is_empty() {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("dropped {} idle connections", dropped.len());

                        for conn in dropped {
                            let mut conn = conn.unpark();
                            conn.abort();
                            pool.release_live();
                        }
                    }

                    drop(pool);

                    match thread_rx.recv_timeout(pool_worker_interval(idle_timeout)) {
                        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                            // The transport was shut down
                            return;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
            }));
            if let Err(error) = spawned {
                // Keep construction infallible, but never dial after worker
                // startup failed. A send queue needs a retryable typed error.
                let _ = pool_.worker_error.set(error);
            }
        }

        pool
    }

    fn replenish(
        &self,
        connect: impl FnOnce() -> Result<SmtpConnection, Error>,
    ) -> Result<bool, Error> {
        if !self.try_reserve() {
            return Ok(false);
        }
        let reservation = LiveReservation {
            pool: self,
            transferred: false,
        };
        let conn = connect()?;
        let mut connections = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(connections) = connections.as_mut() else {
            // Shutdown won the race with setup. Drop the connection and return
            // admission so a stopped transport retains no phantom live slot.
            return Ok(false);
        };
        connections.push(ParkedConnection::park(conn));
        reservation.transfer();
        self.available.notify_one();
        Ok(true)
    }

    /// Park an already-established connection so a test can exercise checkout
    /// and recycle without dialing anything.
    #[cfg(test)]
    #[cfg_attr(not(feature = "account-error"), allow(dead_code))]
    pub(crate) fn park_for_test(&self, conn: SmtpConnection) {
        assert!(self.try_reserve(), "test connection fits pool bound");
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_mut()
            .expect("pool is not shut down")
            .push(ParkedConnection::park(conn));
    }

    /// Number of connections currently parked as idle.
    #[cfg(test)]
    #[cfg_attr(not(feature = "account-error"), allow(dead_code))]
    pub(crate) fn idle_count_for_test(&self) -> usize {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(0, Vec::len)
    }

    pub(crate) fn shutdown(&self) {
        let connections = {
            self.connections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        };
        if let Some(connections) = connections {
            for conn in connections {
                conn.unpark().abort();
                self.release_live();
            }
        }
        // A waiter parked on `available` is only reachable through this
        // notify. `recycle` also notifies, so a checked-out connection that is
        // eventually returned would wake one - but a connection that is NEVER
        // returned would leave the waiter parked forever without this.
        self.available.notify_all();

        if let Some(thread_terminator) = &self.thread_terminator {
            _ = thread_terminator.try_send(());
        }
    }

    pub(crate) fn connection(self: &Arc<Self>) -> Result<PooledConnection, Error> {
        if let Some(error) = self.worker_error.get() {
            // Not `connection_io`: thread creation reports EAGAIN as
            // `WouldBlock`, which that helper would misclassify as a timeout.
            return Err(error::connection(format!(
                "could not start connection pool worker: {error}"
            )));
        }
        if self.config.max_size == 0 {
            return Err(error::invalid_input(
                "pool max_size must be greater than zero",
            ));
        }
        loop {
            let (conn, reserved) = {
                let mut connections = self
                    .connections
                    .lock()
                    .map_err(|_| error::internal("connection pool lock poisoned"))?;
                if connections.is_none() {
                    // The transport was shut down
                    return Err(error::transport_shutdown());
                }
                // The None case returned above while this same mutex guard
                // stayed held; shutdown cannot change it between the checks.
                if let Some(conn) = connections.as_mut().expect("pool is open").pop() {
                    (Some(conn), false)
                } else if self.try_reserve() {
                    (None, true)
                } else {
                    // Waiting for a slot is untimed by the pool's own rules,
                    // but never outlives a caller's send ceiling. Nothing has
                    // been submitted, so expiry is a plain pre-submission
                    // timeout; the loop re-reads the ceiling after every wake.
                    const MESSAGE: &str = "SMTP pool admission timed out";
                    match crate::transport::smtp::client::ceiling::time_left(MESSAGE)? {
                        None => drop(
                            self.available
                                .wait(connections)
                                .map_err(|_| error::internal("connection pool lock poisoned"))?,
                        ),
                        Some(left) => drop(
                            self.available
                                .wait_timeout(connections, left)
                                .map_err(|_| error::internal("connection pool lock poisoned"))?,
                        ),
                    }
                    continue;
                }
            };

            match conn {
                Some(conn) => {
                    if idle_connection_expired(conn.idle_duration(), self.config.idle_timeout) {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("dropping an expired connection");

                        conn.unpark().abort();
                        self.release_live();
                        continue;
                    }
                    let mut conn = conn.unpark();

                    if conn.has_broken() {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("dropping a broken connection");

                        conn.abort();
                        self.release_live();
                        continue;
                    }

                    if self.config.test_on_checkout && !conn.test_connected() {
                        #[cfg(feature = "tracing")]
                        tracing::debug!("dropping a broken connection");

                        conn.abort();
                        self.release_live();
                        continue;
                    }

                    #[cfg(feature = "tracing")]
                    if let Some(telemetry) = &conn.telemetry {
                        telemetry.reused();
                    }

                    return Ok(PooledConnection::wrap(conn, Arc::clone(self)));
                }
                None => {
                    debug_assert!(reserved);
                    #[cfg(feature = "tracing")]
                    tracing::debug!("creating a new connection");

                    let reservation = LiveReservation {
                        pool: self,
                        transferred: false,
                    };
                    let conn = self.client.connection(
                        #[cfg(feature = "tracing")]
                        &self.span,
                    )?;
                    let conn = PooledConnection::wrap(conn, Arc::clone(self));
                    reservation.transfer();
                    return Ok(conn);
                }
            }
        }
    }

    fn recycle(&self, mut conn: SmtpConnection) {
        // A connection that has served an LMTP final-status drain is retired
        // rather than recycled: a surplus final status below the read buffer
        // cannot be detected without a read that would block on a well-behaved
        // peer, so reuse could silently consume it as the next reply.
        if conn.has_broken() || conn.should_retire() {
            #[cfg(feature = "tracing")]
            tracing::debug!("dropping a broken or retired connection instead of recycling it");

            conn.abort();
            drop(conn);
            self.release_live();
        } else {
            #[cfg(feature = "tracing")]
            tracing::debug!("recycling connection");

            let mut connections_guard = self
                .connections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            if let Some(connections) = connections_guard.as_mut() {
                if connections.len() >= self.config.max_size as usize {
                    drop(connections_guard);
                    conn.abort();
                    self.release_live();
                } else {
                    let conn = ParkedConnection::park(conn);
                    connections.push(conn);
                    self.available.notify_one();
                }
            } else {
                // The pool has already been shut down
                drop(connections_guard);
                conn.abort();
                self.release_live();
            }
        }
    }

    fn try_reserve(&self) -> bool {
        self.live
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                (live < self.config.max_size).then_some(live + 1)
            })
            .is_ok()
    }

    fn release_live(&self) {
        let previous = self.live.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0);
        // The notify must happen under the connections lock. A checkout's
        // failed `try_reserve` and its `wait` are atomic only against
        // notifiers holding the same mutex: notifying lock-free here could
        // fire in the window between the two, and a Condvar notification is
        // not sticky, so the waiter would park with nobody left to wake it.
        // Every caller has already dropped the lock (recycle and shutdown
        // drop their guards before releasing), so acquiring it here cannot
        // deadlock. A poisoned lock still holds the mutex, which is all the
        // notify ordering needs.
        let _guard = self.connections.lock();
        self.available.notify_one();
    }
}

impl Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("config", &self.config)
            .field(
                "connections",
                &match self.connections.try_lock() {
                    Ok(connections) => {
                        if let Some(connections) = connections.as_ref() {
                            format!("{} connections", connections.len())
                        } else {
                            "SHUT DOWN".to_owned()
                        }
                    }

                    Err(TryLockError::WouldBlock) => "LOCKED".to_owned(),
                    Err(TryLockError::Poisoned(_)) => "POISONED".to_owned(),
                },
            )
            .field("client", &self.client)
            .finish()
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        #[cfg(feature = "tracing")]
        tracing::debug!("dropping Pool");

        if let Some(connections) = self
            .connections
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            for conn in connections {
                drop(conn);
            }
        }
    }
}

impl ParkedConnection {
    fn park(conn: SmtpConnection) -> Self {
        Self {
            conn,
            since: Instant::now(),
        }
    }

    fn idle_duration(&self) -> Duration {
        self.since.elapsed()
    }

    fn unpark(self) -> SmtpConnection {
        self.conn
    }
}

impl PooledConnection {
    // wrap installs the owned connection; only Drop takes it. Safe callers
    // cannot dereference during or after Drop, so the lifecycle expects below
    // cannot be broken by server input or cancellation.
    fn wrap(conn: SmtpConnection, pool: Arc<Pool>) -> Self {
        Self {
            conn: Some(conn),
            pool,
        }
    }
}

impl Deref for PooledConnection {
    type Target = SmtpConnection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("conn hasn't been dropped yet")
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn.as_mut().expect("conn hasn't been dropped yet")
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        let conn = self
            .conn
            .take()
            .expect("SmtpConnection hasn't been taken yet");
        self.pool.recycle(conn);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client() -> SmtpClient {
        SmtpClient {
            info: Default::default(),
        }
    }

    fn scripted_connection() -> SmtpConnection {
        use crate::transport::smtp::{Dialect, extension::ClientId, test_support::Transcript};

        SmtpConnection::from_transcript(
            Transcript::new("220 peer\r\n").expect("EHLO localhost\r\n", "250 peer\r\n"),
            &ClientId::Domain("localhost".into()),
            Dialect::Smtp,
        )
        .unwrap()
    }

    #[test]
    fn replenishment_releases_admission_when_shutdown_wins_setup() {
        let pool = Pool::new(PoolConfig::new().max_size(1), client());
        assert!(
            !pool
                .replenish(|| {
                    assert_eq!(pool.live.load(Ordering::Acquire), 1);
                    pool.shutdown();
                    Ok(scripted_connection())
                })
                .unwrap()
        );
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
        pool.shutdown();
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
    }

    #[test]
    fn replenishment_transfers_admission_until_the_connection_is_released() {
        let pool = Pool::new(
            PoolConfig::new().max_size(1).test_on_checkout(false),
            client(),
        );
        assert!(pool.replenish(|| Ok(scripted_connection())).unwrap());
        assert_eq!(pool.live.load(Ordering::Acquire), 1);
        assert!(!pool.replenish(|| panic!("pool is full")).unwrap());
        let conn = pool.connection().unwrap();
        pool.shutdown();
        assert_eq!(pool.live.load(Ordering::Acquire), 1);
        drop(conn);
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
        pool.shutdown();
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
    }

    #[test]
    fn replenishment_releases_admission_on_setup_error_or_unwind() {
        let pool = Pool::new(PoolConfig::new().max_size(1), client());
        assert!(
            pool.replenish(|| Err(error::connection("setup failed")))
                .is_err()
        );
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.replenish(|| panic!("setup panicked"));
        }));
        assert!(result.is_err());
        assert_eq!(pool.live.load(Ordering::Acquire), 0);
    }

    #[test]
    fn refused_worker_is_a_checkout_error_without_dialing() {
        let pool = Pool::with_worker(PoolConfig::new().min_idle(1), client(), |_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "thread quota",
            ))
        });
        for _ in 0..2 {
            let error = pool.connection().err().expect("checkout must fail");
            assert!(error.is_connection());
            assert!(error.to_string().contains("thread quota"));
        }
        pool.shutdown();
    }

    #[test]
    fn poisoned_pool_rejects_checkout_but_can_shutdown_and_drop() {
        let pool = Pool::new(PoolConfig::new(), client());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = pool.connections.lock().unwrap();
            panic!("poison the idle set");
        }));
        assert!(
            pool.connection()
                .err()
                .expect("checkout must fail")
                .is_internal()
        );
        pool.shutdown();
        drop(pool);
    }
}
