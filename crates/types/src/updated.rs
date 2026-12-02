//! The success of an update the server stored.

use crate::Warning;

/// What `filter_update` returns.
///
/// Holding an `Updated` means the server stored the edit. Warnings say what
/// did not go to plan after that, in the order it happened: a server's
/// advisory about the stored script, or an activation change that was
/// refused or could not be confirmed. An Outlook user who edited a rule
/// expects "saved" plus a visible note, never a failure that invites making
/// the same edit again. Warnings are advisory, never an instruction to retry
/// the update.
///
/// Other update doors return nothing yet; one adopts this type once it has
/// an advisory to carry.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct Updated {
    warnings: Vec<Warning>,
}

impl Updated {
    /// A stored update with nothing to report.
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach an advisory warning.
    pub fn with_warning(mut self, warning: Warning) -> Self {
        self.warnings.push(warning);
        self
    }

    /// Advisory warnings, in the order they were attached.
    #[must_use]
    pub fn warnings(&self) -> &[Warning] {
        &self.warnings
    }

    /// The warnings, consuming the outcome.
    #[must_use]
    pub fn into_warnings(self) -> Vec<Warning> {
        self.warnings
    }
}
