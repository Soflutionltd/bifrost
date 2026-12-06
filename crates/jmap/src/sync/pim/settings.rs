//! Identity, vacation and quota settings.

use super::body::{address_from_jmap, address_to_jmap};
use super::checked_timestamp;
use super::unix_to_system_time;
use super::{MailAccount, QuotaAccount, SubmissionAccount, VacationAccount, to_acct_err};
use crate::identity::{IdentityGet, IdentityId as JmapIdentityId, IdentitySet};
use crate::quota::{Property as QuotaProperty, QuotaGet};
use crate::sync::error::answer_error;
use crate::vacation_response::{VacationResponseGet, VacationResponseId, VacationResponseSet};
use bifrost_types::{AccountError, AccountFuture, AccountOperation, QuotaInfo, VacationConfig};

pub(crate) fn identities_list(
    submission: Option<SubmissionAccount>,
) -> AccountFuture<Result<Vec<bifrost_types::Identity>, AccountError>> {
    Box::pin(async move {
        let Some(account) = submission else {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::IdentitiesList,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            ));
        };
        let response = account
            .call(IdentityGet::new().properties([
                crate::identity::Property::Id,
                crate::identity::Property::Name,
                crate::identity::Property::Email,
                crate::identity::Property::ReplyTo,
                crate::identity::Property::TextSignature,
                crate::identity::Property::HtmlSignature,
            ]))
            .await
            .map_err(|error| {
                if listing_over_limit(&error) {
                    listing_too_large(AccountOperation::IdentitiesList, error)
                } else {
                    to_acct_err(AccountOperation::IdentitiesList)(error)
                }
            })?;
        let mut identities = Vec::new();
        for mut identity in response.into_list() {
            let id = identity.take_id().into_string();
            let reply_to = identity
                .reply_to()
                .and_then(|values| values.first())
                .map(address_from_jmap);
            identities.push(bifrost_types::Identity {
                // Qualified like every JMAP id: an identity id is only unique
                // in its account, and the Submission primary can change
                // between opens.
                id: bifrost_types::IdentityId(account.public_id(&id)),
                name: identity.name().unwrap_or("").to_string(),
                address: identity.email().unwrap_or("").to_string(),
                signature_text: identity.text_signature().map(str::to_string),
                signature_html: identity.html_signature().map(str::to_string),
                reply_to,
                // JMAP has no default-identity concept (identity_update
                // refuses is_default for the same reason) and Identity/get
                // order is server-arbitrary, so no row is reported default.
                is_default: false,
            });
        }
        Ok(identities)
    })
}

/// Whether an `ids: null` `Identity/get` failed because the account holds
/// more identities than the server answers in one read: it refuses such a
/// read with `requestTooLarge` (RFC 8620 section 5.1). Only the full listing
/// is judged this way; a by-id read over the limit is the caller asking for
/// too much and stays `PayloadTooLarge`.
fn listing_over_limit(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::Method(error)
            if matches!(error.error_type(), crate::core::error::MethodErrorType::RequestTooLarge)
    )
}

/// The refusal for a full identity listing over the server's object limit.
/// No other door can enumerate an account's identities (RFC 8621 defines
/// no `Identity/query`, and `Identity/changes` cannot bootstrap from
/// nothing), so the account is unlistable, which is neither the caller sending too
/// much (an Outlook user would read `PayloadTooLarge` as "message too big")
/// nor an ambiguous choice (`IdentitySelection`, whose remedy of naming an
/// identity a UI would offer from this very listing). Its own reason lets a
/// UI say the account has too many identities to list. The server's refusal
/// stays on as evidence (its cause chain, carrying the wire
/// `requestTooLarge`); only the classification is ours. The response gives
/// no identity count, so the message claims none.
fn listing_too_large(op: AccountOperation, error: crate::Error) -> AccountError {
    let server = to_acct_err(op)(error);
    let mut builder = crate::sync::error::unsupported_error(
        op,
        None,
        bifrost_types::UnsupportedReason::IdentityListingTooLarge,
        "the server's object limit prevented listing this account's identities",
    )
    .into_builder();
    for cause in server.chain().iter() {
        builder = builder.push_cause(cause.clone());
    }
    builder.try_build().expect("valid identity listing refusal")
}

/// A submittable identity row: a non-empty id and an email that is one bare
/// addr-spec. Only [`SendingIdentity::from_row`] and tests build one, so
/// every row a resolver ranks has a parseable address.
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(super) struct SendingIdentity {
    pub(super) id: String,
    pub(super) name: Option<String>,
    pub(super) email: String,
}

/// An `Identity/get` answer reconciled for sending: the usable rows, and
/// whether the account holds an identity this read could not use (no id, or
/// an email that is not one addr-spec, such as `garbled` or `user@`). Such a
/// row could be the user's own identity, so a listing holding one proves no
/// default; for a by-id read it means the selected identity exists but has
/// no usable address.
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(super) struct IdentityListing {
    pub(super) rows: Vec<SendingIdentity>,
    pub(super) unreadable: bool,
}

impl SendingIdentity {
    /// The one conversion from a server row: `None` when the row has no id
    /// or its email is not a single addr-spec.
    pub(super) fn from_row(identity: &crate::identity::Identity) -> Option<Self> {
        let id = identity.id()?.as_str().to_string();
        let email = identity.email()?.to_string();
        (!id.is_empty() && bifrost_mime::parse_addr_spec(&email).is_some()).then(|| Self {
            id,
            name: identity.name().map(str::to_string),
            email,
        })
    }

    fn spec(&self) -> Option<bifrost_mime::AddrSpec<'_>> {
        bifrost_mime::parse_addr_spec(&self.email)
    }

    /// A wildcard identity (RFC 8621 section 6) has the bare local part `*`;
    /// an asterisk elsewhere, or a quoted `"*"`, is an ordinary mailbox. An
    /// address that does not parse is no wildcard (and no row at all).
    fn is_wildcard(&self) -> bool {
        self.spec()
            .is_some_and(|spec| !spec.quoted && spec.local == "*")
    }

    /// The identity's own address as an RFC 5322 author, or `None` for a
    /// wildcard (`*@domain`) identity, which names no mailbox of its own.
    pub(super) fn concrete_address(&self) -> Option<bifrost_types::Address> {
        (!self.is_wildcard()).then(|| bifrost_types::Address {
            name: self.name.clone(),
            address: self.email.clone(),
        })
    }
}

/// The sending identities of the submission account in one `Identity/get`:
/// only the `selected` row when the caller named one (a listing could exceed
/// `maxObjectsInGet` on an account with many identities), else every row.
/// A listing the server refuses as over that limit cannot be paged (JMAP
/// has no `Identity/query`) and refuses
/// `Unsupported(IdentityListingTooLarge)`.
/// Rows without an id or an addr-spec email cannot be submitted with and
/// mark the listing unreadable; an id the server answered twice, or listed
/// and declared notFound, fails the read: contradictory rows are no evidence
/// of who the sender is, and taking the first would let response order pick
/// the persona.
pub(super) async fn sending_identities<C: crate::core::capability::Capability>(
    mail: &crate::sync::registry::Slot<C>,
    op: AccountOperation,
    selected: Option<&str>,
) -> Result<IdentityListing, AccountError> {
    let submission = mail
        .view::<crate::core::capability::Submission>()
        .map_err(to_acct_err(op))?;
    let get = IdentityGet::new().properties([
        crate::identity::Property::Id,
        crate::identity::Property::Name,
        crate::identity::Property::Email,
    ]);
    let get = match selected {
        Some(selected) => get.ids([JmapIdentityId::new(selected)]),
        None => get,
    };
    // This read precedes every write of the send, so a transient failure is
    // safe to retry even though the send itself is not: it must not ask the
    // caller to reconcile a submission that was never attempted.
    let preflight = |error: AccountError| {
        error
            .into_builder()
            .idempotency_override(true)
            .try_build()
            .expect("valid send preflight error")
    };
    let response = match submission.call(get).await {
        Ok(response) => response,
        Err(error) if selected.is_none() && listing_over_limit(&error) => {
            return Err(listing_too_large(op, error));
        }
        Err(error) => return Err(preflight(to_acct_err(op)(error))),
    };
    if let Some(selected) = selected {
        // A declared miss is an identity not on this account, which the
        // resolver refuses by name; silence, a duplicate, or a row also
        // listed in notFound is no evidence and fails the read. A correlated
        // row without a usable address is reported as such, not as absent.
        let id = JmapIdentityId::new(selected);
        let row = match response.answer(&id, |row| row.id() == Some(&id)) {
            crate::core::answer::IdAnswer::NotFound(_) => {
                return Ok(IdentityListing {
                    rows: Vec::new(),
                    unreadable: false,
                });
            }
            answer => answer
                .into_result(id.as_str(), response.answer_context)
                .map_err(answer_error(op))
                .map_err(preflight)?,
        };
        let row = SendingIdentity::from_row(row);
        return Ok(IdentityListing {
            unreadable: row.is_none(),
            rows: row.into_iter().collect(),
        });
    }
    // Correlate every listed id before any row is judged usable: a repeated
    // id, or one also declared notFound, makes the listing no evidence of
    // which identities exist, and trimming it could promote an alias to the
    // sole candidate. Such a read fails rather than choosing a persona.
    let mut listing = IdentityListing {
        rows: Vec::new(),
        unreadable: false,
    };
    for listed in response.list() {
        let row = match listed.id() {
            Some(id) => SendingIdentity::from_row(
                response
                    .answer(id, |row| row.id() == Some(id))
                    .into_result(id.as_str(), response.answer_context)
                    .map_err(answer_error(op))
                    .map_err(preflight)?,
            ),
            None => None,
        };
        match row {
            Some(row) => listing.rows.push(row),
            None => listing.unreadable = true,
        }
    }
    Ok(listing)
}

/// Whether an identity's email covers an author address (RFC 8621 section
/// 6: the identity's own address, or any mailbox of the domain for a
/// `*@domain` identity). `Some(true)` is a wildcard cover, `Some(false)` an
/// exact one. Both sides must be one addr-spec. The domain compares
/// case-insensitively; the local part keeps its case but compares unquoted,
/// so an identity `alias@x` covers a raw From `"alias"@x` (RFC 5322 section
/// 3.4.1 makes them one local part). A bare `*` identity is a wildcard even
/// for an author whose local part is a literal `*`; a quoted `"*"` identity
/// is that literal mailbox.
pub(super) fn identity_covers(identity_email: &str, author: &str) -> Option<bool> {
    let author = bifrost_mime::parse_addr_spec(author)?;
    let identity = bifrost_mime::parse_addr_spec(identity_email)?;
    if !identity.domain.eq_ignore_ascii_case(author.domain) {
        return None;
    }
    if !identity.quoted && identity.local == "*" {
        Some(true)
    } else if identity.local == author.local {
        Some(false)
    } else {
        None
    }
}

/// The identity that covers EVERY author of an already-fixed author list,
/// ranked exact over wildcard, then by id. The ranking is order independent:
/// Identity/get order is server-defined and never selects. An empty author
/// list covers nothing.
pub(super) fn covering_identity<'a>(
    rows: impl IntoIterator<Item = &'a SendingIdentity>,
    authors: &[&str],
) -> Option<&'a SendingIdentity> {
    if authors.is_empty() {
        return None;
    }
    rows.into_iter()
        .filter_map(|row| {
            let mut wildcard = false;
            for author in authors {
                wildcard |= identity_covers(&row.email, author)?;
            }
            Some((wildcard, row))
        })
        .min_by(|(a, a_row), (b, b_row)| a.cmp(b).then_with(|| a_row.id.cmp(&b_row.id)))
        .map(|(_, row)| row)
}

/// The account's default sending identity when the request fixes neither an
/// identity nor a usable author. JMAP has no default-identity concept, so
/// this never guesses by order: walking the `hints` in order (the
/// authenticated user's own addresses as discovered, login address first),
/// the first one that is the address of exactly one concrete identity;
/// else the unique concrete identity of a completely readable account.
/// Anything else is ambiguous and refused, since an Outlook user must not
/// see a message go out under a persona they did not pick.
pub(super) fn default_identity<'a>(
    listing: &'a IdentityListing,
    hints: &[&str],
) -> Result<&'a SendingIdentity, &'static str> {
    const AMBIGUOUS: &str = "no single sending identity can be chosen for this account; name an identity or a From address";
    // An unreadable row could be the user's own identity, so a listing
    // holding one proves no default, a hinted one included: the hint could
    // name that unreadable row as well as the readable one.
    if listing.unreadable {
        return Err(AMBIGUOUS);
    }
    let concrete = || listing.rows.iter().filter(|row| !row.is_wildcard());
    let hints = hints
        .iter()
        .filter_map(|hint| bifrost_mime::parse_addr_spec(hint))
        .collect::<Vec<_>>();
    // Every hint is tried for an identity that is exactly its mailbox
    // (discovery keeps the spelling it found) before any is tried
    // case-insensitively: local-part case can tell mailboxes apart, so a
    // folded match on the login address must not beat an exact one on a
    // later address. The folded pass exists because a configured login
    // address is often typed in another case than the identity; it still
    // needs a unique row, so where `Sales@` and `sales@` are both identities
    // a hint `SALES@` proves neither, and the next hint is tried.
    for hint in &hints {
        if let Some(row) =
            unique(concrete().filter(|row| row.spec().is_some_and(|spec| spec.same_mailbox(hint))))
        {
            return Ok(row);
        }
    }
    for hint in &hints {
        if let Some(row) = unique(concrete().filter(|row| {
            row.spec().is_some_and(|spec| {
                spec.local.eq_ignore_ascii_case(&hint.local)
                    && spec.domain.eq_ignore_ascii_case(hint.domain)
            })
        })) {
            return Ok(row);
        }
    }
    unique(concrete()).ok_or(AMBIGUOUS)
}

fn unique<T>(mut items: impl Iterator<Item = T>) -> Option<T> {
    let first = items.next()?;
    items.next().is_none().then_some(first)
}

/// The single mailbox a completely readable listing's concrete identities
/// name, with the display name when every row for it agrees. Several
/// identity ids for one mailbox (differing signatures, say) still name one
/// mailbox; two mailboxes, a wildcard-only account or an unreadable row name
/// none. This picks an address, not an identity id: the `OnBehalfOf`
/// delegate Sender when discovery found no own address.
pub(super) fn sole_concrete_mailbox(listing: &IdentityListing) -> Option<bifrost_types::Address> {
    if listing.unreadable {
        return None;
    }
    let mut concrete = listing.rows.iter().filter(|row| !row.is_wildcard());
    let first = concrete.next()?;
    let first_spec = first.spec()?;
    let mut name = first.name.clone();
    for row in concrete {
        if !row
            .spec()
            .is_some_and(|spec| spec.same_mailbox(&first_spec))
        {
            return None;
        }
        if row.name != name {
            name = None;
        }
    }
    Some(bifrost_types::Address {
        name,
        address: first.email.clone(),
    })
}

/// How a structured send's author relates to its identity.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AuthorRule {
    /// Personal send and `SendAs::OnBehalfOf`: an explicit From is the
    /// caller's author and stays on the wire. The identity is the
    /// association; when no identity covers that From, the default identity
    /// is associated and the server judges the author (it may permit an
    /// alias it does not list as an identity; a refusal arrives as
    /// `forbiddenFrom` / `forbiddenMailFrom`).
    Keep,
    /// `SendAs::As`: the author is a concrete shared mailbox identity,
    /// overriding the caller's From as the `SendAs` contract promises. An
    /// explicit From equal to one of the mailbox's identities selects it;
    /// any other (typically the user's personal address) is overridden by
    /// the mailbox default. A wildcard identity never supplies the author.
    Force,
}

/// Resolve the identity a structured send submits with and the From it
/// carries. An explicitly selected identity always wins the association.
pub(super) fn resolve_compose_identity(
    listing: &IdentityListing,
    selected: Option<&str>,
    from: Option<bifrost_types::Address>,
    rule: AuthorRule,
    hints: &[&str],
) -> Result<(JmapIdentityId, bifrost_types::Address), &'static str> {
    let row = if let Some(selected) = selected {
        selected_identity(listing, selected)?
    } else if let Some(from) = from.as_ref() {
        // Under `Force` only an exact identity selects, so the wildcard
        // rows are set aside before ranking: a wildcard would let the
        // caller's own address (often in the mailbox's domain) ride through
        // as the author the contract says the mailbox overrides.
        let candidates = listing
            .rows
            .iter()
            .filter(|row| rule == AuthorRule::Keep || !row.is_wildcard());
        match covering_identity(candidates, &[from.address.as_str()]) {
            Some(row) => row,
            None => default_identity(listing, hints)?,
        }
    } else {
        default_identity(listing, hints)?
    };
    let author = match (rule, row.concrete_address(), from) {
        (AuthorRule::Force, Some(own), _) => own,
        (AuthorRule::Keep, _, Some(from)) => from,
        (_, Some(own), None) => own,
        _ => return Err("a wildcard sending identity cannot supply the From address"),
    };
    Ok((JmapIdentityId::new(row.id.clone()), author))
}

/// Resolve the identity for a message whose author headers are already
/// fixed and are never rewritten (the raw-MIME lane). `authors` is `None`
/// when the From field is absent or did not parse completely: a partial
/// list is not evidence of coverage. Falls back to the default association
/// and leaves the server to judge the unchanged bytes.
pub(super) fn resolve_fixed_author_identity(
    listing: &IdentityListing,
    authors: Option<&[String]>,
    sender: Option<&str>,
    hints: &[&str],
) -> Result<JmapIdentityId, &'static str> {
    let authors = authors
        .unwrap_or_default()
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    // A message whose authors no single identity covers (several authors,
    // or one sending through a delegate) names its transmitting mailbox in
    // Sender, which is also what the server derives MAIL FROM from first.
    let row = match covering_identity(&listing.rows, &authors)
        .or_else(|| covering_identity(&listing.rows, sender.as_slice()))
    {
        Some(row) => row,
        None => default_identity(listing, hints)?,
    };
    Ok(JmapIdentityId::new(row.id.clone()))
}

/// The row a caller named by id, telling an identity that is not on the
/// account from one that is but has no usable address.
fn selected_identity<'a>(
    listing: &'a IdentityListing,
    selected: &str,
) -> Result<&'a SendingIdentity, &'static str> {
    match listing.rows.iter().find(|row| row.id == selected) {
        Some(row) => Ok(row),
        None if listing.unreadable => {
            Err("the selected sending identity has no usable email address")
        }
        None => Err("the selected sending identity is not on this account"),
    }
}

/// The native id of a caller-selected identity, on the account it is used
/// with. Identity ids name the account that listed them; one naming another
/// account (or none, minted before ids were qualified) is refused before
/// any lookup, because a same-id identity of this account would be another
/// persona, not the one the user picked.
pub(super) fn selected_identity_native<'a, C: crate::core::capability::Capability>(
    mail: &crate::sync::registry::Slot<C>,
    requested: &'a bifrost_types::IdentityId,
    operation: AccountOperation,
) -> Result<&'a str, AccountError> {
    crate::sync::foreign::JmapRef::parse(&requested.0)
        .native_in(mail.id_str())
        .ok_or_else(|| {
            crate::sync::error::unsupported_error(
                operation,
                None,
                bifrost_types::UnsupportedReason::IdentitySelection,
                "the selected sending identity is not on this account",
            )
        })
}

/// Resolve a caller-selected primary identity by id, for a draft patch
/// that names an identity but no From. Reads through the same reconciled
/// `Identity/get` a send does; the row must name a mailbox of its own, so a
/// wildcard identity is refused here (it has no From to store). The row's
/// id is native to `mail`.
pub(super) async fn primary_sending_identity(
    mail: &MailAccount,
    requested: &bifrost_types::IdentityId,
) -> Result<SendingIdentity, AccountError> {
    let refuse = |detail: &str| {
        crate::sync::error::unsupported_error(
            AccountOperation::Send,
            None,
            bifrost_types::UnsupportedReason::IdentitySelection,
            detail,
        )
    };
    let native = selected_identity_native(mail, requested, AccountOperation::Send)?;
    let mut listing = sending_identities(mail, AccountOperation::Send, Some(native)).await?;
    selected_identity(&listing, native).map_err(refuse)?;
    let row = listing.rows.remove(0);
    if row.is_wildcard() {
        return Err(refuse(
            "the requested sending identity is a wildcard and names no From address",
        ));
    }
    Ok(row)
}

pub(crate) fn identity_update(
    submission: Option<SubmissionAccount>,
    identity: bifrost_types::IdentityId,
    patch: bifrost_types::IdentityPatch,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let Some(account) = submission else {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::IdentityUpdate,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            ));
        };
        if patch.is_default.is_some() {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::IdentityUpdate,
                None,
                bifrost_types::UnsupportedReason::RequestShape,
                "JMAP does not support setting default identity",
            ));
        }
        // Only an identity this Submission account listed is edited here:
        // a same-id identity of another account is somebody else's
        // signature.
        let Some(native) = crate::sync::foreign::JmapRef::parse(&identity.0)
            .native_in(account.id_str())
            .map(str::to_owned)
        else {
            return Err(crate::sync::error::no_route_unscoped(
                AccountOperation::IdentityUpdate,
                bifrost_types::ResourceKind::Identity,
                &identity.0,
            ));
        };
        let mut set = IdentitySet::new();
        let identity = JmapIdentityId::new(native);
        let item = set.update(identity.clone());
        if let Some(name) = patch.name {
            item.name(name);
        }
        if let Some(signature) = patch.signature_text {
            if let Some(value) = signature {
                item.text_signature(value);
            } else {
                item.text_signature("");
            }
        }
        if let Some(signature) = patch.signature_html {
            if let Some(value) = signature {
                item.html_signature(value);
            } else {
                item.html_signature("");
            }
        }
        if let Some(reply_to) = patch.reply_to {
            let values = reply_to.into_iter().map(address_to_jmap);
            item.reply_to(Some(values));
        }
        let mut response = account
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::IdentityUpdate))?;
        // An Outlook user must not see settings saved without confirmation
        // for the requested id; silence is an unanswered write.
        response
            .updated(&identity)
            .map(drop)
            .map_err(answer_error(AccountOperation::IdentityUpdate))
    })
}

pub(crate) fn vacation_get(
    vacation: Option<VacationAccount>,
) -> AccountFuture<Result<Option<VacationConfig>, AccountError>> {
    Box::pin(async move {
        let Some(account) = vacation else {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::VacationGet,
                None,
                bifrost_types::UnsupportedReason::CapabilityUnavailable,
                "JMAP vacation capability not available",
            ));
        };
        let singleton = VacationResponseId::new("singleton");
        let response = account
            .call(VacationResponseGet::new().ids([singleton.clone()]))
            .await
            .map_err(to_acct_err(AccountOperation::VacationGet))?;
        // A declared miss reads as "no autoreply configured". Silence, an
        // unrelated row or a contradictory answer is no evidence either way
        // and fails the read (retryable) instead of showing nothing or
        // someone else's settings.
        let vacation = match response.answer(&singleton, |row| row.id() == Some(&singleton)) {
            crate::core::answer::IdAnswer::NotFound(_) => return Ok(None),
            answer => answer
                .into_result(singleton.as_str(), response.answer_context)
                .map_err(crate::sync::error::answer_error(
                    AccountOperation::VacationGet,
                ))?,
        };
        Ok(Some(VacationConfig {
            is_enabled: vacation.is_enabled(),
            subject: vacation.subject().map(str::to_string),
            body_text: vacation.text_body().map(str::to_string),
            body_html: vacation.html_body().map(str::to_string),
            starts_at: vacation.from_date().and_then(unix_to_system_time),
            ends_at: vacation.to_date().and_then(unix_to_system_time),
        }))
    })
}

pub(crate) fn vacation_set(
    vacation: Option<VacationAccount>,
    config: VacationConfig,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let Some(account) = vacation else {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::VacationSet,
                None,
                bifrost_types::UnsupportedReason::CapabilityUnavailable,
                "JMAP vacation capability not available",
            ));
        };
        let mut set = VacationResponseSet::new();
        let patch = set.update(VacationResponseId::new("singleton"));
        patch.is_enabled(config.is_enabled);
        patch.subject(config.subject);
        patch.text_body(config.body_text);
        patch.html_body(config.body_html);
        patch.from_date(
            config
                .starts_at
                .map(|time| checked_timestamp(time, AccountOperation::VacationSet))
                .transpose()?,
        );
        patch.to_date(
            config
                .ends_at
                .map(|time| checked_timestamp(time, AccountOperation::VacationSet))
                .transpose()?,
        );
        let mut response = account
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::VacationSet))?;
        // An Outlook user must not see settings saved without confirmation
        // for the requested id; silence is an unanswered write.
        response
            .updated(&VacationResponseId::new("singleton"))
            .map(drop)
            .map_err(answer_error(AccountOperation::VacationSet))
    })
}

pub(crate) fn quota_get(
    quota: Option<QuotaAccount>,
) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> {
    Box::pin(async move {
        let Some(account) = quota else {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::QuotaGet,
                None,
                bifrost_types::UnsupportedReason::CapabilityUnavailable,
                "JMAP quota capability not available",
            ));
        };
        let response = account
            .call(QuotaGet::new().properties([
                QuotaProperty::ResourceType,
                QuotaProperty::Used,
                QuotaProperty::HardLimit,
            ]))
            .await
            .map_err(to_acct_err(AccountOperation::QuotaGet))?;
        let mut fallback = None;
        for quota in response.into_list() {
            let info = QuotaInfo {
                used_bytes: quota.used().unwrap_or(0),
                total_bytes: quota.hard_limit(),
            };
            if matches!(quota.resource_type(), Some("octets" | "storage")) {
                return Ok(Some(info));
            }
            fallback.get_or_insert(info);
        }
        Ok(fallback)
    })
}
