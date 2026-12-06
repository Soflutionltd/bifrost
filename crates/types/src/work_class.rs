//! What kind of work a provider call serves, and the priority it runs at.
//!
//! Account priority alone cannot keep a backfill from starving the message a
//! user just opened: both are requests on the same account. Every request
//! therefore runs under a [`WorkClass`] as well, and its admission priority is
//! the class applied to the account's priority ([`WorkClass::priority`]). The
//! sync engine's scheduler lanes and `bifrost-net`'s HTTP admission both read
//! that one rule.
//!
//! The class is ambient: it is installed for the duration of each poll by
//! [`WorkClass::scope`] / [`WorkClass::scope_stream`] (and for a synchronous
//! call by [`WorkClass::enter`]), so it reaches every request a provider makes
//! inline in the future or stream it returned, across awaits and thread
//! migration, without the provider threading it through. It does NOT cross a
//! `tokio::spawn`: work a provider spawns runs unclassified unless the spawn
//! site scopes it. Code that runs under no class at all is
//! [`WorkClass::Interactive`]: a direct call from the consumer is what a user is
//! waiting for.
//!
//! The engine runs its own calls through [`ClassedAccount`], which captures
//! the class current when an operation is constructed (the engine's own
//! [`WorkClass::Live`] by default) and installs it on every later poll, so the
//! operation keeps its class whichever task drives it.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::Stream;

use crate::Priority;
use crate::account::{AccountFuture, AccountStream};

/// The kind of work a provider call serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WorkClass {
    /// Something a user is waiting for: opening a message, sending, a search.
    /// Always [`Priority::Foreground`], whatever the account's priority, and
    /// the only class that may use the capacity `bifrost-net` reserves.
    Interactive,
    /// Keeping the account current: live change polling, push reconciliation,
    /// queued mutations. Runs at the account's priority.
    Live,
    /// Historical partitions and cold-start inventory. Runs below the
    /// account's live work.
    Backfill,
}

thread_local! {
    static CURRENT: Cell<Option<WorkClass>> = const { Cell::new(None) };
}

impl WorkClass {
    /// The admission priority of work of this class on an account whose
    /// engine-controlled priority is `account`.
    #[must_use]
    pub fn priority(self, account: Priority) -> Priority {
        match self {
            Self::Interactive => Priority::Foreground,
            Self::Live => account,
            Self::Backfill => match account {
                Priority::Background | Priority::Bulk => Priority::Bulk,
                _ => Priority::Background,
            },
        }
    }

    /// The class installed on this thread right now, `None` outside any
    /// scope.
    #[must_use]
    pub fn installed() -> Option<Self> {
        CURRENT.with(Cell::get)
    }

    /// The class the current code runs as: the installed class, or
    /// [`WorkClass::Interactive`] when none is.
    #[must_use]
    pub fn current() -> Self {
        Self::installed().unwrap_or(Self::Interactive)
    }

    /// Install this class until the guard drops, restoring the previous one.
    /// For a synchronous call only: never hold the guard across an await.
    #[must_use = "the class is uninstalled when the guard drops"]
    pub fn enter(self) -> ClassGuard {
        ClassGuard {
            previous: CURRENT.with(|current| current.replace(Some(self))),
        }
    }

    /// Run `future` as this class: every poll of it installs the class.
    pub fn scope<F: Future>(self, future: F) -> Scoped<F> {
        Scoped {
            class: self,
            inner: Box::pin(future),
        }
    }

    /// Run `stream` as this class: every poll of it installs the class.
    pub fn scope_stream<S: Stream>(self, stream: S) -> Scoped<S> {
        Scoped {
            class: self,
            inner: Box::pin(stream),
        }
    }
}

/// Restores the previously installed class on drop, unwinding included.
#[derive(Debug)]
pub struct ClassGuard {
    previous: Option<WorkClass>,
}

impl Drop for ClassGuard {
    fn drop(&mut self) {
        CURRENT.with(|current| current.set(self.previous));
    }
}

/// A future or stream that installs its class for every poll.
#[derive(Debug)]
pub struct Scoped<T: ?Sized> {
    class: WorkClass,
    inner: Pin<Box<T>>,
}

impl<F: Future + ?Sized> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = self.class.enter();
        self.inner.as_mut().poll(cx)
    }
}

impl<S: Stream + ?Sized> Stream for Scoped<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _guard = self.class.enter();
        self.inner.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// An account whose operations each keep the class current when they were
/// constructed, defaulting to [`WorkClass::Live`]. The sync engine runs every
/// call through one, so engine work is never mistaken for a user's, while an
/// engine door that serves a user (a passthrough) constructs its operation
/// under [`WorkClass::Interactive`] and keeps it.
///
/// Its `Account` impl is generated from the trait declaration alongside the
/// closed-account gate's, so it forwards every method, provider overrides of
/// default bodies included; synchronous methods are forwarded unchanged.
pub struct ClassedAccount<A: ?Sized> {
    pub(crate) inner: Arc<A>,
}

impl<A: ?Sized> ClassedAccount<A> {
    /// Classify `inner`'s operations.
    pub fn new(inner: Arc<A>) -> Self {
        Self { inner }
    }

    /// The class an operation constructed now runs as.
    pub(crate) fn class() -> WorkClass {
        WorkClass::installed().unwrap_or(WorkClass::Live)
    }
}

impl ClassedAccount<dyn crate::Account> {
    /// Wrap an erased account, returning the erased wrapper.
    pub fn wrap(inner: Arc<dyn crate::Account>) -> Arc<dyn crate::Account> {
        Arc::new(Self::new(inner))
    }
}

impl<A: ?Sized> std::fmt::Debug for ClassedAccount<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClassedAccount").finish_non_exhaustive()
    }
}

/// Return shapes whose later polls carry the construction-time class.
pub(crate) trait Classed {
    fn classed(self, class: WorkClass) -> Self;
}

impl<T: Send + 'static> Classed for AccountFuture<T> {
    fn classed(self, class: WorkClass) -> Self {
        Box::pin(class.scope(self))
    }
}

impl<T: Send + 'static> Classed for AccountStream<T> {
    fn classed(self, class: WorkClass) -> Self {
        Box::pin(class.scope_stream(self))
    }
}

impl<T: Send + 'static> Classed for Option<AccountStream<T>> {
    fn classed(self, class: WorkClass) -> Self {
        self.map(|stream| stream.classed(class))
    }
}

/// Call `call` with the class installed, so work a provider starts
/// synchronously is classified too, and classify what it returns.
pub(crate) fn classed<R: Classed>(class: WorkClass, call: impl FnOnce() -> R) -> R {
    let result = {
        let _guard = class.enter();
        call()
    };
    result.classed(class)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[test]
    fn unscoped_code_is_interactive_and_guards_nest() {
        assert_eq!(WorkClass::installed(), None);
        assert_eq!(WorkClass::current(), WorkClass::Interactive);
        {
            let _outer = WorkClass::Backfill.enter();
            {
                let _inner = WorkClass::Live.enter();
                assert_eq!(WorkClass::current(), WorkClass::Live);
            }
            assert_eq!(WorkClass::current(), WorkClass::Backfill);
        }
        assert_eq!(WorkClass::installed(), None);
    }

    #[test]
    fn class_priority_is_the_one_lane_rule() {
        for (account, backfill) in [
            (Priority::Foreground, Priority::Background),
            (Priority::Normal, Priority::Background),
            (Priority::Background, Priority::Bulk),
            (Priority::Bulk, Priority::Bulk),
        ] {
            assert_eq!(
                WorkClass::Interactive.priority(account),
                Priority::Foreground
            );
            assert_eq!(WorkClass::Live.priority(account), account);
            assert_eq!(WorkClass::Backfill.priority(account), backfill);
        }
    }

    fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(std::task::Waker::noop()))
    }

    /// The class is visible inside every poll, across a suspension, and not
    /// between polls.
    #[test]
    fn a_scoped_future_sees_its_class_on_every_poll() {
        let mut polls = Vec::new();
        let mut future = WorkClass::Backfill.scope(futures::future::poll_fn(|_| {
            polls.push(WorkClass::current());
            if polls.len() < 2 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }));
        assert!(poll_once(Pin::new(&mut future)).is_pending());
        assert_eq!(WorkClass::installed(), None, "uninstalled between polls");
        assert!(poll_once(Pin::new(&mut future)).is_ready());
        drop(future);
        assert_eq!(polls, [WorkClass::Backfill, WorkClass::Backfill]);
    }

    #[test]
    fn a_classed_stream_keeps_its_construction_class_under_another_scope() {
        let stream: AccountStream<WorkClass> = Box::pin(futures::stream::poll_fn(|_| {
            Poll::Ready(Some(WorkClass::current()))
        }));
        let mut classed = classed(WorkClass::Backfill, || stream);
        let _polled_by = WorkClass::Interactive.enter();
        let Poll::Ready(item) = poll_once(Pin::new(&mut classed.next())) else {
            panic!("ready");
        };
        assert_eq!(item, Some(WorkClass::Backfill));
    }
}
