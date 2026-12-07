//! The success of an update the server stored.

use crate::{AccountError, ContactId, DiagnosticText, EventId, Warning, WarningKind};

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
/// `contact_update` returns [`ContactUpdated`], which also carries the
/// contact's identity after the update. [`EventUpdated`] does the same for
/// `event_update`. Update doors that return nothing
/// adopt this type once they have an advisory to carry.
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

/// What `contact_update` returns: the update was stored, and the contact's
/// id after it.
///
/// A provider can change a contact's id while updating it: a Graph move
/// between contact folders, a CardDAV move to another address book (the id
/// is the resource URL), a Google People edit that links the contact to a
/// profile. An enterprise Outlook user who moves or edits a contact expects
/// to keep working with it, so the call reports the id the contact has now
/// and the consumer adopts it before addressing the contact again, rather
/// than waiting for sync to surface a destroy plus a create. Where nothing
/// could change the id, the id is the one the caller passed.
///
/// The id addresses the contact through this account. It is not promised to
/// be byte-identical to the key a later sync emits for it: a DAV server may
/// spell the href it lists differently from the URL that was written, the
/// same property `contact_create`'s [`crate::Created`] has.
///
/// A server can store the update without naming the contact afterwards (a
/// Graph move answer with no usable id, a People answer with no usable
/// resource name). That is still a success: the edit landed, and repeating
/// it is wrong. Without an id the caller cannot address the contact from
/// this answer; sync settles where it went. An unidentified `ContactUpdated`
/// always carries at least one [`WarningKind::UpdatedWithoutIdentity`]
/// warning saying why.
#[derive(Debug, Clone)]
#[non_exhaustive]
#[must_use]
pub struct ContactUpdated {
    id: Option<ContactId>,
    warnings: Vec<Warning>,
}

impl ContactUpdated {
    /// A stored update whose contact is known by `id` afterwards.
    pub fn identified(id: ContactId) -> Self {
        Self {
            id: Some(id),
            warnings: Vec::new(),
        }
    }

    /// A stored update after which the contact's id is unknown, explained by
    /// a [`WarningKind::UpdatedWithoutIdentity`] warning carrying `message`,
    /// and `evidence` (the provider's contract-violation leaf) when the
    /// answer broke the provider's contract.
    pub fn unidentified_because(message: DiagnosticText, evidence: Option<AccountError>) -> Self {
        let mut warning = Warning::new(WarningKind::UpdatedWithoutIdentity, message);
        warning.error = evidence;
        Self {
            id: None,
            warnings: vec![warning],
        }
    }

    /// Attach an advisory warning.
    pub fn with_warning(mut self, warning: Warning) -> Self {
        self.warnings.push(warning);
        self
    }

    /// The contact's id after the update, when it is known.
    #[must_use]
    pub fn id(&self) -> Option<&ContactId> {
        self.id.as_ref()
    }

    /// Advisory warnings, in the order they were attached.
    #[must_use]
    pub fn warnings(&self) -> &[Warning] {
        &self.warnings
    }

    /// The id and the warnings.
    #[must_use]
    pub fn into_parts(self) -> (Option<ContactId>, Vec<Warning>) {
        (self.id, self.warnings)
    }
}

/// What `event_update` returns: a successful update and the event's id afterwards.
///
/// An enterprise Outlook user expects to keep working with a moved event
/// immediately. A CalDAV relocation can change the resource URL and a Google
/// Calendar move changes the calendar portion of the id. Callers adopt the
/// returned id before addressing the event again. That id works through this
/// account, though a later sync may spell it differently (for example, a DAV
/// listing can spell the resource href differently).
///
/// If the server acknowledges the update without supplying an identity that
/// the provider needs to address the event, the update still succeeded. Sync
/// settles the identity. The outcome always carries a
/// [`WarningKind::UpdatedWithoutIdentity`] warning when the id is unknown.
#[derive(Debug, Clone)]
#[non_exhaustive]
#[must_use]
pub struct EventUpdated {
    id: Option<EventId>,
    warnings: Vec<Warning>,
}

impl EventUpdated {
    /// A stored update whose event is known by `id` afterwards.
    pub fn identified(id: EventId) -> Self {
        Self {
            id: Some(id),
            warnings: Vec::new(),
        }
    }

    /// A stored update after which the event's id is unknown, explained by
    /// a [`WarningKind::UpdatedWithoutIdentity`] warning carrying `message`,
    /// and `evidence` (the provider's contract-violation leaf) when the
    /// answer broke the provider's contract.
    pub fn unidentified_because(message: DiagnosticText, evidence: Option<AccountError>) -> Self {
        let mut warning = Warning::new(WarningKind::UpdatedWithoutIdentity, message);
        warning.error = evidence;
        Self {
            id: None,
            warnings: vec![warning],
        }
    }

    /// Attach an advisory warning.
    pub fn with_warning(mut self, warning: Warning) -> Self {
        self.warnings.push(warning);
        self
    }

    /// The event's id after the update, when it is known.
    #[must_use]
    pub fn id(&self) -> Option<&EventId> {
        self.id.as_ref()
    }

    /// Advisory warnings, in the order they were attached.
    #[must_use]
    pub fn warnings(&self) -> &[Warning] {
        &self.warnings
    }

    /// The id and the warnings.
    #[must_use]
    pub fn into_parts(self) -> (Option<EventId>, Vec<Warning>) {
        (self.id, self.warnings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unidentified_contact_update_always_explains_itself() {
        let updated =
            ContactUpdated::unidentified_because(DiagnosticText::support_only("no id"), None);
        assert!(updated.id().is_none());
        assert_eq!(updated.warnings().len(), 1);
        assert_eq!(
            updated.warnings()[0].kind,
            WarningKind::UpdatedWithoutIdentity
        );
    }

    #[test]
    fn an_identified_contact_update_carries_its_id_and_no_warning() {
        let updated = ContactUpdated::identified(ContactId("c2".into()));
        assert_eq!(updated.id(), Some(&ContactId("c2".into())));
        assert!(updated.warnings().is_empty());
    }
}
