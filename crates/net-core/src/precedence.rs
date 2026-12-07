//! Queue order shared by every admission point that ranks work by class:
//! `bifrost-net`'s `ConcurrencyLimit` and its rate governor's per-bucket
//! queue, and `bifrost-imap`'s session pool, whose returned sessions go to
//! the best-ranked waiter.
//!
//! - An Interactive waiter (a request a user is waiting for, see
//!   `bifrost_types::WorkClass`) queues behind earlier Interactive waiters and
//!   ahead of every non-Interactive one. It never waits behind backfill or live
//!   work that has not yet been admitted.
//! - A non-Interactive waiter queues by rank (its class applied to the
//!   account priority), FIFO within a rank. A later arrival of strictly better
//!   rank passes it, but each waiter can be passed by non-Interactive arrivals
//!   at most [`MAX_OVERTAKES`] times; after that it is a barrier, and later
//!   non-Interactive arrivals queue behind it. That bounds how long sustained
//!   live traffic can hold backfill out of a shared bucket, which the sync
//!   engine's scheduler floor cannot do once its permit is granted, and lets
//!   a weighted head keep the front long enough to accumulate its cost.
//!
//! An overtake is charged when the newcomer is inserted and stays charged if
//! the newcomer is later cancelled. Interactive arrivals charge nothing: they
//! are user-paced and cannot starve anyone indefinitely.

use std::collections::VecDeque;

use bifrost_types::{Priority, WorkClass};

/// How many times a queued non-Interactive waiter may be passed by later
/// non-Interactive arrivals.
pub const MAX_OVERTAKES: u8 = 8;

/// A waiter's standing in an admission queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Precedence {
    interactive: bool,
    /// Lower is better: `Priority`'s discriminant.
    rank: u8,
}

impl Precedence {
    /// The standing of work of `class` on an account at priority `account`.
    #[must_use]
    pub fn new(class: WorkClass, account: Priority) -> Self {
        Self {
            interactive: class == WorkClass::Interactive,
            rank: class.priority(account) as u8,
        }
    }

    /// Whether this waiter may use capacity reserved for interactive work.
    #[must_use]
    pub fn interactive(self) -> bool {
        self.interactive
    }
}

/// Insert `entry` into `queue` by the rules above, charging an overtake to
/// every waiter it passes. `standing` reads an entry's precedence and its
/// overtake count.
pub fn insert<T>(
    queue: &mut VecDeque<T>,
    entry: T,
    precedence: Precedence,
    mut standing: impl FnMut(&mut T) -> (Precedence, &mut u8),
) {
    let mut index = queue.len();
    while index > 0 {
        let (ahead, overtaken) = standing(&mut queue[index - 1]);
        let passes = if precedence.interactive {
            !ahead.interactive
        } else {
            !ahead.interactive && precedence.rank < ahead.rank && *overtaken < MAX_OVERTAKES
        };
        if !passes {
            break;
        }
        index -= 1;
    }
    if !precedence.interactive {
        for passed in queue.range_mut(index..) {
            let (_, overtaken) = standing(passed);
            *overtaken = overtaken.saturating_add(1);
        }
    }
    queue.insert(index, entry);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(arrivals: &[Precedence]) -> Vec<usize> {
        let mut queue = VecDeque::new();
        for (index, precedence) in arrivals.iter().enumerate() {
            insert(
                &mut queue,
                (index, *precedence, 0_u8),
                *precedence,
                |entry| (entry.1, &mut entry.2),
            );
        }
        queue.into_iter().map(|entry| entry.0).collect()
    }

    const INTERACTIVE: Precedence = Precedence {
        interactive: true,
        rank: 0,
    };
    const LIVE: Precedence = Precedence {
        interactive: false,
        rank: Priority::Normal as u8,
    };
    const FOREGROUND_LIVE: Precedence = Precedence {
        interactive: false,
        rank: Priority::Foreground as u8,
    };
    const BACKFILL: Precedence = Precedence {
        interactive: false,
        rank: Priority::Background as u8,
    };

    #[test]
    fn interactive_passes_all_queued_work_and_stays_fifo_among_itself() {
        assert_eq!(
            order(&[BACKFILL, FOREGROUND_LIVE, INTERACTIVE, LIVE, INTERACTIVE]),
            [2, 4, 1, 3, 0]
        );
    }

    #[test]
    fn precedence_resolves_class_against_account_priority() {
        assert_eq!(
            Precedence::new(WorkClass::Interactive, Priority::Bulk),
            INTERACTIVE
        );
        assert_eq!(Precedence::new(WorkClass::Live, Priority::Normal), LIVE);
        assert_eq!(
            Precedence::new(WorkClass::Backfill, Priority::Foreground),
            BACKFILL
        );
    }

    /// A backfill waiter is passed by at most `MAX_OVERTAKES` later live
    /// arrivals; the rest queue behind it, but an Interactive arrival still
    /// goes first.
    #[test]
    fn a_waiter_passed_too_often_becomes_a_barrier_to_non_interactive_work() {
        let mut arrivals = vec![BACKFILL];
        arrivals.extend(std::iter::repeat_n(LIVE, usize::from(MAX_OVERTAKES) + 2));
        arrivals.push(INTERACTIVE);
        let order = order(&arrivals);
        let interactive = arrivals.len() - 1;
        let backfill_at = order.iter().position(|index| *index == 0).expect("queued");
        assert_eq!(order[0], interactive);
        assert_eq!(backfill_at, usize::from(MAX_OVERTAKES) + 1);
        assert_eq!(
            order.len() - backfill_at - 1,
            2,
            "two live arrivals wait behind it"
        );
    }
}
