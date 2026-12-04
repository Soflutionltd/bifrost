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
            .map_err(to_acct_err(AccountOperation::IdentitiesList))?;
        let mut identities = Vec::new();
        for mut identity in response.into_list() {
            let id = identity.take_id().into_string();
            let reply_to = identity
                .reply_to()
                .and_then(|values| values.first())
                .map(address_from_jmap);
            identities.push(bifrost_types::Identity {
                id: bifrost_types::IdentityId(id),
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

#[cfg_attr(test, derive(Debug, PartialEq))]
pub(super) struct SendingIdentity {
    pub(super) id: String,
    pub(super) name: Option<String>,
    pub(super) email: String,
}

impl SendingIdentity {
    /// A wildcard identity (RFC 8621 section 6) has the local part `*`
    /// exactly; an asterisk elsewhere is an ordinary address character.
    fn is_wildcard(&self) -> bool {
        self.email
            .rsplit_once('@')
            .is_none_or(|(local, _)| local == "*")
    }

    /// The identity's own address as an RFC 5322 author, or `None` for a
    /// wildcard (`*@domain`) identity, which names no mailbox of its own.
    fn concrete_address(&self) -> Option<bifrost_types::Address> {
        (!self.is_wildcard()).then(|| bifrost_types::Address {
            name: self.name.clone(),
            address: self.email.clone(),
        })
    }
}

/// The sending identities of the submission account in one `Identity/get`:
/// only the `selected` row when the caller named one (a listing could exceed
/// `maxObjectsInGet` on an account with many identities), else every row.
/// Rows without an id or an email cannot be submitted with and are dropped,
/// and so is every row of an id the server answered twice: contradictory
/// rows are no evidence of who the sender is, and taking the first would
/// let response order pick the persona.
pub(super) async fn sending_identities(
    mail: &MailAccount,
    op: AccountOperation,
    selected: Option<&str>,
) -> Result<Vec<SendingIdentity>, AccountError> {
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
    let response = submission
        .call(get)
        .await
        .map_err(to_acct_err(op))
        .map_err(preflight)?;
    let usable = |identity: &crate::identity::Identity| {
        let id = identity.id()?.as_str().to_string();
        let email = identity.email()?.to_string();
        // An address without both a local part and a domain names no
        // mailbox; it is as unreadable as a missing one.
        let addressable = email
            .rsplit_once('@')
            .is_some_and(|(local, domain)| !local.is_empty() && !domain.is_empty());
        (!id.is_empty() && addressable).then(|| SendingIdentity {
            id,
            name: identity.name().map(str::to_string),
            email,
        })
    };
    if let Some(selected) = selected {
        // A declared miss is an identity not on this account, which the
        // resolver refuses by name; silence, a duplicate, or a row also
        // listed in notFound is no evidence and fails the read.
        let id = JmapIdentityId::new(selected);
        let row = match response.answer(&id, |row| row.id() == Some(&id)) {
            crate::core::answer::IdAnswer::NotFound(_) => return Ok(Vec::new()),
            answer => answer
                .into_result(id.as_str(), response.answer_context)
                .map_err(answer_error(op))
                .map_err(preflight)?,
        };
        return Ok(usable(row).into_iter().collect());
    }
    // Correlate every listed id before any row is judged usable: a repeated
    // id, or one also declared notFound, makes the listing no evidence of
    // which identities exist, and trimming it could promote an alias to the
    // sole candidate. Such a read fails rather than choosing a persona.
    // A row without an id or an address cannot be submitted with, but it is
    // still an identity the account holds: it stays as an empty placeholder
    // so `default_identity` knows the listing cannot prove an alias is the
    // account's only identity.
    let mut rows = Vec::new();
    for listed in response.list() {
        let row = match listed.id() {
            Some(id) => usable(
                response
                    .answer(id, |row| row.id() == Some(id))
                    .into_result(id.as_str(), response.answer_context)
                    .map_err(answer_error(op))
                    .map_err(preflight)?,
            ),
            None => None,
        };
        rows.push(row.unwrap_or(SendingIdentity {
            id: String::new(),
            name: None,
            email: String::new(),
        }));
    }
    Ok(rows)
}

/// Whether an identity's email covers an author address (RFC 8621 section
/// 6: the identity's own address, or any mailbox of the domain for a
/// `*@domain` identity). `Some(true)` is a wildcard cover, `Some(false)` an
/// exact one. The domain compares case-insensitively, the local part as
/// written.
pub(super) fn identity_covers(identity_email: &str, author: &str) -> Option<bool> {
    let (author_local, author_domain) = author.rsplit_once('@')?;
    let (local, domain) = identity_email.rsplit_once('@')?;
    if !domain.eq_ignore_ascii_case(author_domain) {
        return None;
    }
    // A literal `*` local part is a valid mailbox, matched exactly by the
    // identical identity address.
    if local == author_local {
        Some(false)
    } else if local == "*" && author_local != "*" {
        Some(true)
    } else {
        None
    }
}

/// The identity that covers EVERY author of an already-fixed author list,
/// ranked exact over wildcard, then by id. The ranking is order independent:
/// Identity/get order is server-defined and never selects. An empty author
/// list covers nothing.
pub(super) fn covering_identity<'a>(
    rows: &'a [SendingIdentity],
    authors: &[&str],
) -> Option<&'a SendingIdentity> {
    if authors.is_empty() {
        return None;
    }
    rows.iter()
        .filter(|row| !row.id.is_empty())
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
    rows: &'a [SendingIdentity],
    hints: &[&str],
) -> Result<&'a SendingIdentity, &'static str> {
    fn unique<T>(mut items: impl Iterator<Item = T>) -> Option<T> {
        let first = items.next()?;
        items.next().is_none().then_some(first)
    }
    const AMBIGUOUS: &str = "no single sending identity can be chosen for this account; name an identity or a From address";
    let concrete = || {
        rows.iter()
            .filter(|row| !row.id.is_empty() && !row.is_wildcard())
    };
    for hint in hints {
        // Case-insensitive, because discovery lowercases the addresses it
        // finds, yet still unique: where `Sales@` and `sales@` are both
        // identities the hint proves neither, and the next hint is tried.
        if let Some(row) = unique(concrete().filter(|row| row.email.eq_ignore_ascii_case(hint))) {
            return Ok(row);
        }
    }
    // An unreadable row could be the user's own identity, so a listing
    // holding one cannot show that the remaining concrete row is the only.
    if rows
        .iter()
        .any(|row| row.id.is_empty() || row.email.is_empty())
    {
        return Err(AMBIGUOUS);
    }
    unique(concrete()).ok_or(AMBIGUOUS)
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
    rows: &[SendingIdentity],
    selected: Option<&str>,
    from: Option<bifrost_types::Address>,
    rule: AuthorRule,
    hints: &[&str],
) -> Result<(JmapIdentityId, bifrost_types::Address), &'static str> {
    let row = if let Some(selected) = selected {
        rows.iter()
            .find(|row| row.id == selected)
            .ok_or("the selected sending identity is not on this account")?
    } else if let Some(from) = from.as_ref() {
        // Under `Force` only an exact identity selects: a wildcard would
        // let the caller's own address (often in the mailbox's domain) ride
        // through as the author the contract says the mailbox overrides.
        match covering_identity(rows, &[from.address.as_str()])
            .filter(|row| rule == AuthorRule::Keep || !row.is_wildcard())
        {
            Some(row) => row,
            None => default_identity(rows, hints)?,
        }
    } else {
        default_identity(rows, hints)?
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
    rows: &[SendingIdentity],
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
    let row = match covering_identity(rows, &authors)
        .or_else(|| covering_identity(rows, sender.as_slice()))
    {
        Some(row) => row,
        None => default_identity(rows, hints)?,
    };
    Ok(JmapIdentityId::new(row.id.clone()))
}

/// Resolve a caller-selected primary identity by id, for a draft patch
/// that names an identity but no From.
pub(super) async fn primary_sending_identity(
    mail: &MailAccount,
    requested: &bifrost_types::IdentityId,
) -> Result<SendingIdentity, AccountError> {
    let submission = mail
        .view::<crate::core::capability::Submission>()
        .map_err(to_acct_err(AccountOperation::Send))?;
    let response = submission
        .call(
            IdentityGet::new()
                .ids([JmapIdentityId::new(requested.0.clone())])
                .properties([
                    crate::identity::Property::Id,
                    crate::identity::Property::Name,
                    crate::identity::Property::Email,
                ]),
        )
        .await
        .map_err(to_acct_err(AccountOperation::Send))?;
    select_concrete_identity(
        response.into_list(),
        "requested sending identity is absent or has no concrete email",
    )
}

/// Pure identity selection: first row with a concrete (non-empty,
/// non-wildcard) email. Callers provide the detail for an empty or
/// wildcard-only result, since a by-id read and a foreign account listing
/// describe different failures.
pub(super) fn select_concrete_identity(
    rows: Vec<crate::identity::Identity>,
    missing_detail: &str,
) -> Result<SendingIdentity, AccountError> {
    let mut concrete = rows.into_iter().filter_map(|mut identity| {
        let id = identity.take_id().into_string();
        let email = identity.email()?.to_string();
        (!id.is_empty() && !email.is_empty() && !email.contains('*')).then(|| SendingIdentity {
            id,
            name: identity.name().map(str::to_string),
            email,
        })
    });
    if let Some(identity) = concrete.next() {
        return Ok(identity);
    }
    Err(crate::sync::error::unsupported_error(
        AccountOperation::Send,
        None,
        bifrost_types::UnsupportedReason::IdentitySelection,
        missing_detail,
    ))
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
        let mut set = IdentitySet::new();
        let identity = JmapIdentityId::new(identity.0);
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
