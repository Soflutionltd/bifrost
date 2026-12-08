//! The contact and calendar doors of a build without the `contacts` or
//! `calendars` feature.
//!
//! `sync` does not enable either feature, so a mail-only consumer gets an
//! `Account` whose PIM doors refuse with `Unsupported(CapabilityUnavailable)`
//! rather than a crate that does not compile. The factory resolves no route
//! for a disabled family, so `PimFamily` already refuses every door before it
//! gets here; these bodies stand in for the operations the account layer
//! names and answer the same refusal should one ever be reached.

use bifrost_types::{AccountError, AccountFuture, AccountOperation};

fn disabled<T: Send + 'static>(
    operation: AccountOperation,
    reason: &'static str,
) -> AccountFuture<Result<T, AccountError>> {
    let error = super::error::unsupported_error(
        operation,
        None,
        bifrost_types::UnsupportedReason::CapabilityUnavailable,
        reason,
    );
    Box::pin(async move { Err(error) })
}

#[cfg(not(feature = "contacts"))]
pub(super) mod contacts {
    use bifrost_types::{
        AccountError, AccountFuture, AccountOperation, AddressBook, AddressBookId, ContactCard,
        ContactCreate, ContactId, ContactPatch, ContactSearchRequest, Page, PageCursor,
        ServerVersion,
    };

    pub(crate) type ContactRoute =
        super::super::pim_route::PimRoute<crate::core::capability::Contacts>;

    const OFF: &str = "bifrost-jmap was built without the contacts feature";

    fn off<T: Send + 'static>(
        operation: AccountOperation,
    ) -> AccountFuture<Result<T, AccountError>> {
        super::disabled(operation, OFF)
    }

    pub(crate) fn address_books_list(
        _primary: Option<ContactRoute>,
        _shares: Vec<ContactRoute>,
    ) -> AccountFuture<Result<Vec<AddressBook>, AccountError>> {
        off(AccountOperation::AddressBooksList)
    }

    pub(crate) fn list(
        _contacts: ContactRoute,
        _address_book: Option<AddressBookId>,
        _page_cursor: Option<PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        off(AccountOperation::ContactsList)
    }

    pub(crate) fn get(
        _contacts: ContactRoute,
        _contact: ContactId,
    ) -> AccountFuture<Result<ContactCard, AccountError>> {
        off(AccountOperation::ContactGet)
    }

    pub(crate) fn create(
        _contacts: ContactRoute,
        _contact: ContactCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ContactId>, AccountError>> {
        off(AccountOperation::ContactCreate)
    }

    pub(crate) fn create_preflight(_contact: &ContactCreate) -> Result<(), AccountError> {
        Err(super::super::error::unsupported_error(
            AccountOperation::ContactCreate,
            None,
            bifrost_types::UnsupportedReason::CapabilityUnavailable,
            OFF,
        ))
    }

    pub(crate) fn update(
        _contacts: ContactRoute,
        _contact: ContactId,
        _patch: ContactPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::ContactUpdate)
    }

    pub(crate) fn delete(
        _contacts: ContactRoute,
        _contact: ContactId,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::ContactDelete)
    }

    pub(crate) fn delete_if_version(
        _contacts: ContactRoute,
        _contact: ContactId,
        _expected_version: Option<ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::ContactDelete)
    }

    pub(crate) fn search(
        _contacts: ContactRoute,
        _request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        off(AccountOperation::ContactSearch)
    }
}

#[cfg(not(feature = "calendars"))]
pub(super) mod calendar_ops {
    use bifrost_types::{
        AccountError, AccountFuture, AccountOperation, Calendar, CalendarEvent, EventCreate,
        EventId, EventPatch, EventRange, EventSearchRequest, Page, RsvpStatus, ServerVersion,
    };

    pub(crate) type CalendarRoute =
        super::super::pim_route::PimRoute<crate::core::capability::Calendars>;

    const OFF: &str = "bifrost-jmap was built without the calendars feature";

    fn off<T: Send + 'static>(
        operation: AccountOperation,
    ) -> AccountFuture<Result<T, AccountError>> {
        super::disabled(operation, OFF)
    }

    pub(crate) fn calendars_list(
        _primary: Option<CalendarRoute>,
        _shares: Vec<CalendarRoute>,
    ) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
        off(AccountOperation::CalendarsList)
    }

    pub(crate) fn events_in_range(
        _calendars: CalendarRoute,
        _range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        off(AccountOperation::EventsInRange)
    }

    pub(crate) fn get(
        _calendars: CalendarRoute,
        _event: EventId,
    ) -> AccountFuture<Result<CalendarEvent, AccountError>> {
        off(AccountOperation::EventGet)
    }

    pub(crate) fn create(
        _calendars: CalendarRoute,
        _event: EventCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
        off(AccountOperation::EventCreate)
    }

    pub(crate) fn update(
        _calendars: CalendarRoute,
        _event: EventId,
        _patch: EventPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::EventUpdate)
    }

    pub(crate) fn delete(
        _calendars: CalendarRoute,
        _event: EventId,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::EventDelete)
    }

    pub(crate) fn delete_if_version(
        _calendars: CalendarRoute,
        _event: EventId,
        _expected_version: Option<ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::EventDelete)
    }

    pub(crate) fn rsvp(
        _calendars: CalendarRoute,
        _event: EventId,
        _status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::EventRsvp)
    }

    pub(crate) fn rsvp_if_version(
        _calendars: CalendarRoute,
        _event: EventId,
        _status: RsvpStatus,
        _expected_version: Option<ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        off(AccountOperation::EventRsvp)
    }

    pub(crate) fn search(
        _calendars: CalendarRoute,
        _request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        off(AccountOperation::EventSearch)
    }
}
