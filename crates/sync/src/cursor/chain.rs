//! Change-row ancestry: what lets a consumer's saved acknowledgement become
//! durable after the process that minted it died.
//!
//! On a snapshot-diff provider (CardDAV, CalDAV without a sync token, the IMAP
//! known-UID diff) the change cursor IS the snapshot, and a deletion is
//! reported only for an object the previous snapshot holds. A consumer that
//! commits a batch with its ack token and dies before the acknowledgement
//! lands comes back to a durable row older than what it holds, and an object
//! it committed from the lost position that the server deleted meanwhile is in
//! neither snapshot: its deletion is never reported, and an enterprise user
//! keeps a deleted contact for good. The consumer's store holds exactly the
//! evidence the engine lacks (the token it committed), but a prior
//! attachment's receipt carries no order against the stored row, and cursor
//! bytes cannot supply one (a snapshot cursor can return to earlier bytes).
//!
//! A chain supplies the order. Every engine install of a live change cursor
//! that does not come from a drive publish (attach seeding a stored row, a
//! fresh establishment, a reattach insert, a fusion terminal) starts a new
//! chain at depth 0, naming as its `root` the durable row tag it was installed
//! from when there is one. Each publication of a lease-holding live drive
//! extends the chain of the entry it started from by one, and its receipt
//! carries that position. A live acknowledgement writes its row under the
//! position's tag. So a receipt descends from the stored row when the stored
//! tag is its root, or sits shallower on its own chain - and then writing its
//! position is a forward move whose every earlier publication the consumer
//! committed, by the shared-prefix contract a saved token asserts.
//!
//! Chain ids are random and carry no order: nothing orders two branches that
//! start from one row, so an adoption that finds candidates on more than one
//! chain adopts nothing.

use super::store::RowTag;

/// A fresh minted row tag's epoch is an attachment epoch, which never reaches
/// this bit; a chain position's tag always carries it, so the two kinds of
/// tag can never be equal.
const CHAIN_BIT: u64 = 1 << 63;

/// Where one live position sits: its chain and depth (encoded as the row tag
/// an acknowledgement writes it under) and the durable row the chain starts
/// from, if the install that started it had one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChainPosition {
    /// `epoch` is the chain id, `sequence` the depth.
    pub(crate) tag: RowTag,
    /// The durable row the chain's depth 0 was installed from.
    pub(crate) root: Option<RowTag>,
}

impl ChainPosition {
    /// Start a new chain at depth 0 under a random id.
    #[must_use]
    pub(crate) fn start(root: Option<RowTag>) -> Self {
        let id = u64::from_le_bytes(
            uuid::Uuid::new_v4().as_bytes()[..8]
                .try_into()
                .expect("eight bytes"),
        );
        Self {
            tag: RowTag {
                epoch: id | CHAIN_BIT,
                sequence: 0,
            },
            root,
        }
    }

    /// The next position on the same chain.
    #[must_use]
    pub(crate) fn next(self) -> Self {
        Self {
            tag: RowTag {
                epoch: self.tag.epoch,
                sequence: self
                    .tag
                    .sequence
                    .checked_add(1)
                    .expect("chain depth exhausted"),
            },
            root: self.root,
        }
    }

    #[must_use]
    pub(crate) const fn depth(self) -> u64 {
        self.tag.sequence
    }

    /// Whether writing this position over the row tagged `stored` is a
    /// forward move along its own ancestry: `stored` is the chain's root, or
    /// a shallower position of the same chain.
    #[must_use]
    pub(crate) fn descends_from(self, stored: RowTag) -> bool {
        self.root == Some(stored)
            || (stored.epoch == self.tag.epoch && stored.sequence < self.tag.sequence)
    }

    /// Whether `tag` names a chain position rather than a minted row tag.
    #[must_use]
    pub(crate) const fn is_chain_tag(tag: RowTag) -> bool {
        tag.epoch & CHAIN_BIT != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chain_descends_from_its_root_and_its_shallower_positions_only() {
        let root = RowTag {
            epoch: 4,
            sequence: 9,
        };
        let first = ChainPosition::start(Some(root)).next();
        let second = first.next();
        assert!(first.descends_from(root));
        assert!(second.descends_from(root));
        assert!(second.descends_from(first.tag));
        assert!(!first.descends_from(second.tag));
        assert!(
            !first.descends_from(first.tag),
            "equal is not a forward move"
        );
        let sibling = ChainPosition::start(Some(root)).next().next();
        assert!(!second.descends_from(sibling.tag));
        assert!(!ChainPosition::start(None).next().descends_from(root));
        assert!(ChainPosition::is_chain_tag(second.tag));
        assert!(!ChainPosition::is_chain_tag(root));
    }
}
