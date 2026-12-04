//! What a backfill partition's completion may prove, judged against the
//! partition the walk requested.
//!
//! The runner publishes a partition's last data page with the completion's
//! report as the walk's proof. The report names its own domain, and
//! `InventoryCompletion::validate` checks only that its checkpoint and coverage
//! agree, so a provider answering a page or UID window with a `Complete` report
//! over the whole scope would discharge debt outside the window it enumerated.

use bifrost_types::{CoverageCoordinate, CoverageDomain};

/// How a completion's domain relates to the requested partition's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminalExtent {
    /// Within the request: the report proves.
    Proves,
    /// Same scope, wider than the request (typically `Full` for a windowed
    /// partition). The provider still declared the requested window
    /// enumerated, so the window closes, but its report proves nothing:
    /// beyond the request it is not evidence, and narrowing it would rebind
    /// its debt to a smaller domain. Debt-only costs a re-walk, never a loss.
    OverWide,
    /// Another scope, another UIDVALIDITY epoch, or an unrelated coordinate
    /// kind: the completion may describe a different enumeration, so neither
    /// its proof nor its `end` can stand for the window. A contract violation.
    Unrelated,
}

/// Judge `reported` (a completion's domain) against `requested`
/// (`CoverageDomain::for_partition` of the walked partition).
///
/// Positional page bounds are compared without the snapshot rule
/// `CoverageDomain::covers` applies: that rule is for comparing observations
/// made at different times, and here a report is compared with its own request,
/// which names no snapshot at all.
pub(crate) fn terminal_extent(
    requested: &CoverageDomain,
    reported: &CoverageDomain,
) -> TerminalExtent {
    if requested.scope != reported.scope {
        return TerminalExtent::Unrelated;
    }
    if let (CoverageCoordinate::PageRange(request), CoverageCoordinate::PageRange(report)) =
        (&requested.coordinate, &reported.coordinate)
    {
        return if request.from() <= report.from() && report.to() <= request.to() {
            TerminalExtent::Proves
        } else if report.from() <= request.from() && request.to() <= report.to() {
            TerminalExtent::OverWide
        } else {
            TerminalExtent::Unrelated
        };
    }
    if requested.covers(reported) {
        TerminalExtent::Proves
    } else if reported.covers(requested) {
        TerminalExtent::OverWide
    } else {
        TerminalExtent::Unrelated
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{CursorScope, InventoryPartition, PageWindow, SnapshotIdentity};

    fn page(from: u32, to: u32) -> CoverageDomain {
        CoverageDomain::for_partition(
            CursorScope::Account,
            &InventoryPartition::Page(PageWindow::new(from, to).unwrap()),
        )
    }

    #[test]
    fn a_report_within_its_request_proves_whatever_its_snapshot() {
        let requested = page(0, 10);
        assert_eq!(
            terminal_extent(&requested, &page(0, 10)),
            TerminalExtent::Proves
        );
        assert_eq!(
            terminal_extent(
                &requested,
                &page(2, 8).with_snapshot(SnapshotIdentity::unstable())
            ),
            TerminalExtent::Proves
        );
        let full = CoverageDomain::full(CursorScope::Account);
        assert_eq!(terminal_extent(&full, &page(0, 10)), TerminalExtent::Proves);
        assert_eq!(terminal_extent(&full, &full), TerminalExtent::Proves);
    }

    #[test]
    fn a_whole_scope_report_over_a_window_is_over_wide() {
        let full = CoverageDomain::full(CursorScope::Account);
        assert_eq!(
            terminal_extent(&page(0, 10), &full),
            TerminalExtent::OverWide
        );
        assert_eq!(
            terminal_extent(&page(5, 10), &page(0, 20)),
            TerminalExtent::OverWide
        );
    }

    #[test]
    fn another_scope_or_a_disjoint_window_is_unrelated() {
        let other = CoverageDomain::full(CursorScope::Type(bifrost_types::ObjectType::Email));
        assert_eq!(
            terminal_extent(&page(0, 10), &other),
            TerminalExtent::Unrelated
        );
        assert_eq!(
            terminal_extent(&page(0, 10), &page(10, 20)),
            TerminalExtent::Unrelated
        );
    }
}
