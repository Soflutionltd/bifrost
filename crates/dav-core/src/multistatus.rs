//! The one WebDAV 207 Multi-Status state machine.
//!
//! CalDAV and CardDAV parse the same document. `<response>` carries an
//! `<href>`, an optional response-level `<status>`, and zero or more
//! `<propstat>` blocks each pairing a `<prop>` bag with its own `<status>`.
//! Only the property NAMES and the entry types the caller builds differ, and
//! for a long time each crate hand-mirrored the whole machine. Eight defects
//! were recorded in those mirrored lines - every one of them a fix that landed
//! in one crate and not its twin - so the machine lives here once and each
//! crate supplies only a [`PropSet`] naming which properties it stages plus the
//! constructors that turn a finished response into its own entry type.
//!
//! Three rules are load-bearing and are enforced here rather than restated by
//! each caller:
//!
//! - **Stage under the status.** A property is read into the STAGED set while
//!   its `<propstat>` is open and promoted to the committed set only when that
//!   propstat's own status was 2xx. A server echoing the requested prop
//!   skeleton back inside a 404 - which real servers do - must not poison the
//!   committed etag, the `resourcetype`, or the privilege markers.
//! - **An absent status is success.** RFC 4918 s14.22 requires a status, but
//!   servers omit it and the properties beside it are genuinely there. A status
//!   that is PRESENT and unparseable is a failure, because it is not evidence
//!   that the property was returned.
//! - **Entry versus failed href.** A response whose ONLY propstat failed is not
//!   an entry; it is a transiently-failed resource whose href the caller
//!   preserves. A response carrying NO propstat at all is still a member the
//!   server named, and commits as an entry with whatever it supplied - dropping
//!   it out of both lanes makes the snapshot diff destroy a resource that
//!   exists.

use bifrost_net::status_line_code;
use quick_xml::events::{BytesRef, Event};
use quick_xml::reader::NsReader;

use crate::xml::{
    DAV_NAMESPACE, XmlName, property_namespace, push_text, resolved_xml_name, trimmed,
};

// quick-xml emits references independently of text and CDATA. Decode each
// reference once and fail on unknown entities instead of corrupting a value.
fn push_reference(text: &mut String, reference: &BytesRef<'_>) -> Result<(), MultistatusError> {
    if let Some(character) = reference
        .resolve_char_ref()
        .map_err(MultistatusError::Xml)?
    {
        text.push(character);
    } else {
        let name = reference.as_ref();
        let value = quick_xml::escape::resolve_predefined_entity(name)
            .ok_or_else(|| MultistatusError::Text(format!("unknown XML entity: {name}")))?;
        text.push_str(value);
    }
    Ok(())
}

/// XML syntax and escaped-text failures remain distinguishable until mapping
/// into the account error contract at the protocol boundary.
#[derive(Debug)]
#[non_exhaustive]
pub enum MultistatusError {
    Xml(quick_xml::Error),
    Text(String),
    Document(&'static str),
}

impl std::fmt::Display for MultistatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Xml(error) => write!(f, "XML parse error: {error}"),
            Self::Text(error) => f.write_str(error),
            Self::Document(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for MultistatusError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Xml(error) => Some(error),
            Self::Text(_) | Self::Document(_) => None,
        }
    }
}

impl From<MultistatusError> for String {
    fn from(error: MultistatusError) -> Self {
        error.to_string()
    }
}

/// The staged property bag one crate reads out of a `<prop>`.
///
/// Implementors hold only the properties that crate asked the server for; the
/// response-level plumbing (href, statuses, which propstats succeeded) belongs
/// to [`ResponseParts`] and is not repeated here.
pub trait PropSet: Default {
    /// Promote a SUCCESSFUL propstat's staged properties onto the committed
    /// set. Boolean markers are OR-ed; a property the propstat did not carry
    /// must leave the committed value alone (see [`commit_if_present`]).
    fn commit_from(&mut self, staged: Self);

    /// True when the committed `resourcetype` said this response describes a
    /// collection rather than a member resource. Collections are excluded from
    /// every member lane: some servers echo the collection itself alongside the
    /// resources a multiget asked for.
    fn is_collection(&self) -> bool {
        false
    }

    /// The committed body property (`calendar-data` / `address-data`), when the
    /// crate stages one at all.
    fn resource_data(&self) -> Option<&str> {
        None
    }
}

/// One resource a 207 named but did not answer usably for, with the status the
/// server gave it (when it gave a parseable one).
///
/// Both member lanes produce these: the multiget lanes from
/// [`ResponseParts::failed_resource`], the listing lanes from
/// [`ResponseParts::failed_href`] paired with
/// [`ResponseParts::member_status_code`]. Carrying the status is what makes
/// [`classify_207`] reachable from a listing, which is the whole reason the
/// failure lane is not a bare `Vec<String>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedResource {
    pub href: String,
    pub status: Option<u16>,
}

/// Whether a DAV status says the target no longer exists.
#[must_use]
pub(crate) fn is_missing_status(status: u16) -> bool {
    matches!(status, 404 | 410)
}

impl FailedResource {
    /// True when the status means "this particular resource is not there" - the
    /// benign, genuinely per-resource case that `Page::failed_ids` exists to
    /// carry. Anything else (auth, permission, server error, or no status at
    /// all) can just as easily be a condition affecting the whole request.
    #[must_use]
    pub fn is_missing_resource(&self) -> bool {
        self.status.is_some_and(is_missing_status)
    }
}

/// What a parsed 207 body actually represents, per RFC 4918 s13.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultiStatusOutcome {
    /// Nothing failed, or enough succeeded that the failures are per-resource
    /// news the caller should report but not fail on.
    Usable,
    /// Every resource in the body failed and at least one of them failed for a
    /// reason that is not "this resource is missing". Reporting this as an empty
    /// success lets a consumer record the collection as fully walked and drop
    /// the resources permanently.
    CompleteFailure { status: reqwest::StatusCode },
}

/// The one RFC 4918 s13 status ladder, applied to any 207 that has a usable
/// lane and a failed lane.
///
/// `any_usable` is whatever the caller's success lane produced - hydrated
/// bodies for a multiget, committed entries for a listing. An empty body is
/// `Usable`: a query that matched nothing is a legitimate empty result. A body
/// where EVERY resource failed is benign only if every failure was a missing
/// resource (404/410), which is what happens when hrefs are deleted between the
/// listing and the fetch; anything else is a condition on the request and must
/// reach the consumer with its recovery class rather than as an empty page.
#[must_use]
pub fn classify_207(any_usable: bool, failed: &[FailedResource]) -> MultiStatusOutcome {
    if any_usable || failed.is_empty() {
        return MultiStatusOutcome::Usable;
    }
    // A refusal whose status line was unreadable (`status: None`) is reported
    // per resource but never fails the page. One garbage line from a proxy
    // must not turn an enterprise user's whole folder into an error; the
    // failed lane still preserves that resource's local copy and holds the
    // collection token, so nothing is lost by staying Usable.
    match failed.iter().find_map(|failure| {
        if failure.is_missing_resource() {
            return None;
        }
        failure
            .status
            .and_then(|code| reqwest::StatusCode::from_u16(code).ok())
    }) {
        Some(status) => MultiStatusOutcome::CompleteFailure { status },
        None => MultiStatusOutcome::Usable,
    }
}

/// Commit a staged property over its committed slot, leaving the committed
/// value alone when this propstat did not carry the property.
pub fn commit_if_present<T>(committed: &mut Option<T>, staged: Option<T>) {
    if staged.is_some() {
        *committed = staged;
    }
}

/// A present member status is either readable HTTP or an unreadable refusal.
/// Absence remains `None`: deployed servers omit propstat status on success.
#[derive(Debug, Clone, Copy)]
enum MemberStatus {
    Http(reqwest::StatusCode),
    Unreadable,
}

impl MemberStatus {
    fn parse_text(text: &str, has_child: bool) -> Self {
        // A child resets the buffer. A trailing status line cannot confirm
        // the resource outcome or authorize properties for sync.
        if has_child {
            return Self::Unreadable;
        }
        status_line_code(text)
            .and_then(|code| reqwest::StatusCode::from_u16(code).ok())
            .map_or(Self::Unreadable, Self::Http)
    }

    fn code(self) -> Option<u16> {
        match self {
            Self::Http(code) => Some(code.as_u16()),
            Self::Unreadable => None,
        }
    }

    fn is_success(self) -> bool {
        matches!(self, Self::Http(code) if code.is_success())
    }
}

/// One `<response>` being read, with its staged and committed property sets.
#[derive(Debug, Default, Clone)]
pub struct ResponseParts<P> {
    in_response: bool,
    in_propstat: bool,
    has_success_propstat: bool,
    saw_failed_propstat: bool,
    href: Option<String>,
    response_status: Option<MemberStatus>,
    /// How many response-level `<status>` elements this response carried,
    /// empty ones included. More than one makes `response_status` the last
    /// of several, which a reader that needs one verdict must not trust.
    response_status_count: usize,
    response_status_has_child: bool,
    /// Status codes of every non-2xx propstat in this response, in document
    /// order. Drives failure classification.
    failed_statuses: Vec<u16>,
    staged_status: Option<MemberStatus>,
    committed: P,
    staged: P,
}

impl<P: PropSet> ResponseParts<P> {
    /// True between `<response>` and `</response>`.
    pub fn in_response(&self) -> bool {
        self.in_response
    }

    /// Start a fresh `<response>`, discarding anything left from the last one.
    pub fn begin_response(&mut self) {
        *self = Self {
            in_response: true,
            ..Self::default()
        };
    }

    fn end_response(&mut self) {
        self.in_response = false;
    }

    /// Start a `<propstat>`; its properties are staged until its status is
    /// known.
    pub fn begin_propstat(&mut self) {
        self.in_propstat = true;
        self.staged = P::default();
        self.staged_status = None;
    }

    /// Close a `<propstat>`, promoting its staged properties only on 2xx.
    pub fn commit_propstat(&mut self) {
        let staged = std::mem::take(&mut self.staged);
        let status = self.staged_status.take();
        let success = status.map(MemberStatus::is_success);
        self.in_propstat = false;

        if success == Some(false) {
            self.saw_failed_propstat = true;
            if let Some(code) = status.and_then(MemberStatus::code) {
                self.failed_statuses.push(code);
            }
        }
        // An absent status is success (RFC 4918 s14.22 requires one, but
        // servers omit it and the properties are still there).
        if success.unwrap_or(true) {
            self.has_success_propstat = true;
            self.committed.commit_from(staged);
        }
    }

    /// The property bag of the propstat currently open. Property VALUES are
    /// always staged: a `<prop>` outside a propstat commits nothing.
    pub fn staged_mut(&mut self) -> &mut P {
        &mut self.staged
    }

    /// The bag a bare MARKER element should be written to: the staged set
    /// inside a propstat, the committed set outside one. A `resourcetype` or
    /// `privilege` the server refused says nothing about the resource, so it is
    /// staged; the same element outside any propstat has no status to be gated
    /// on and commits directly.
    pub fn marker_mut(&mut self) -> &mut P {
        if self.in_propstat {
            &mut self.staged
        } else {
            &mut self.committed
        }
    }

    /// The committed properties of this response.
    pub fn props(&self) -> &P {
        &self.committed
    }

    /// The response's own `<href>`, as written by the server.
    pub fn href(&self) -> Option<&str> {
        self.href.as_deref()
    }

    /// A refusal at the response level applies even when a propstat looks
    /// successful. An unreadable status is still a refusal.
    pub fn response_refused(&self) -> bool {
        self.response_status
            .is_some_and(|status| !status.is_success())
    }

    /// A collection whose type could not be observed may be a sync scope.
    pub fn discovery_failure(&self, observed_type: bool) -> Option<FailedResource> {
        if observed_type && self.href.is_some() && !self.response_refused() {
            return None;
        }
        Some(FailedResource {
            href: self.href.clone().unwrap_or_default(),
            status: self
                .response_status
                .and_then(MemberStatus::code)
                .filter(|code| !(200..300).contains(code))
                .or_else(|| self.worst_failed_status()),
        })
    }

    pub fn member_refused(&self) -> bool {
        self.response_refused() || (self.saw_failed_propstat && !self.has_success_propstat)
    }

    /// The readable response-level status code, when the server sent one.
    pub fn response_status(&self) -> Option<u16> {
        self.response_status.and_then(MemberStatus::code)
    }

    /// How many response-level `<status>` elements the response carried.
    pub fn response_status_count(&self) -> usize {
        self.response_status_count
    }

    pub(crate) fn response_status_has_child(&self) -> bool {
        self.response_status_has_child
    }

    /// The status a `sync-collection` member should report.
    ///
    /// A response-level code wins: RFC 6578 s3.3 reports a removed member as
    /// a response carrying its own `404`/`410` and no propstat. Below that, a
    /// propstat status describes ONE property lookup, not the resource - a
    /// server answers `404 Not Found` for any requested property it lacks,
    /// beside a `200` propstat that carries the etag. So any successful
    /// propstat makes the member successful (`None`), and only a response
    /// whose every propstat failed reports a failed code; reading the
    /// first propstat's code regardless turned a per-property miss into a
    /// `Destroyed` for a resource that exists.
    ///
    /// Which failed code is [`worst_failed_status`](Self::worst_failed_status):
    /// document order alone let a `<propstat 404: getcontenttype>` written
    /// ahead of a `<propstat 403: getetag>` report the member as a benign
    /// missing resource, and an all-refused 207 then classified `Usable` with
    /// no entries - an empty snapshot for a collection the server refused,
    /// whose diff destroys every resource in it.
    pub fn member_status_code(&self) -> Option<u16> {
        if let Some(code) = self.response_status.and_then(MemberStatus::code) {
            return Some(code);
        }
        if self.has_success_propstat {
            return None;
        }
        self.worst_failed_status()
    }

    /// The failed propstat code that describes the RESOURCE rather than one
    /// property lookup: the first refusal that is not a 404/410, falling back
    /// to document order when every refusal was a missing-property answer.
    ///
    /// Not a numeric maximum. `404`/`410` are the only codes
    /// [`FailedResource::is_missing_resource`] reads as benign, and among real
    /// refusals a larger number is not a worse one - ranking `507` over `401`
    /// would bury a reauthorization signal under a storage complaint. So the
    /// ladder has exactly two rungs, and inside the upper rung the server's own
    /// order stands.
    fn worst_failed_status(&self) -> Option<u16> {
        self.failed_statuses
            .iter()
            .find(|code| !is_missing_status(**code))
            .or_else(|| self.failed_statuses.first())
            .copied()
    }

    /// The href of a response that commits as a member entry.
    ///
    /// A response whose ONLY propstat failed is withheld - it belongs in
    /// [`failed_href`](Self::failed_href). A response with no propstat at all
    /// commits: the server named the resource, and dropping it out of both
    /// lanes makes the snapshot diff destroy a resource that exists.
    pub fn entry_href(&self) -> Option<&str> {
        if self.committed.is_collection() {
            return None;
        }
        if self.failed_href().is_some() {
            return None;
        }
        self.href.as_deref()
    }

    /// The href of a resource the server reported *failed* within the 207 (a
    /// non-2xx propstat and no successful one). A transiently-failed resource
    /// is not an absent one, so the caller preserves the local copy rather than
    /// emitting a `Destroyed`.
    pub fn failed_href(&self) -> Option<&str> {
        if !self.committed.is_collection() && self.member_refused() {
            self.href.as_deref()
        } else {
            None
        }
    }

    /// The failed member of a LISTING lane, carrying the status the server gave
    /// it so [`classify_207`] can read the lane.
    ///
    /// The status is [`member_status_code`](Self::member_status_code), which is
    /// exactly the rule the sync lane already applies: a response-level code
    /// wins, and below it only a response whose every propstat failed reports
    /// a failed code. Without the status the listing lanes could report
    /// WHICH resources a 207 refused but never WHY, so an all-refused 207 came
    /// back as an empty page carrying a list of hrefs instead of a classified
    /// error, and a consumer recorded a completed walk over a collection it had
    /// been refused.
    pub fn failed_member(&self) -> Option<FailedResource> {
        Some(FailedResource {
            href: self.failed_href()?.to_string(),
            status: self.member_status_code(),
        })
    }

    /// A refused collection self-response or a member without an href makes
    /// a snapshot listing unsuitable as a live frontier.
    pub fn listing_failure(&self) -> Option<FailedResource> {
        if self.href.is_none() || self.member_refused() {
            return Some(FailedResource {
                href: self.href.clone().unwrap_or_default(),
                status: self
                    .member_status_code()
                    .filter(|status| !(200..300).contains(status)),
            });
        }
        None
    }

    /// The href and body of a multiget response that yielded usable data.
    pub fn fetched(&self) -> Option<(&str, &str)> {
        Some((self.entry_href()?, self.committed.resource_data()?))
    }

    /// A refused multiget response, with the refusal code when one could be
    /// read. `None` means the refusal's status line was unreadable.
    // An unreadable refusal is still a refusal: an enterprise user expects the
    // item reported as not fetched, never shown as a successful empty result.
    // No code is invented for it - a fabricated 500 would be indistinguishable
    // from a real one - and [`classify_207`] keeps it per-resource news.
    pub fn failed_resource(&self) -> Option<(&str, Option<u16>)> {
        if let Some(href) = self.failed_href() {
            return Some((href, self.member_status_code()));
        }
        // A refused body property beside a successful sibling propstat (a 403
        // on `calendar-data` next to a 200 `getetag`) still means the item was
        // not fetched: an enterprise user expects it reported as failed, never
        // silently dropped as "no data". Only when no body arrived, so an
        // optional-property miss beside real data stays a success.
        if self.refused_without_data() {
            return Some((self.href.as_deref()?, self.worst_failed_status()));
        }
        None
    }

    /// A response with a refused propstat that carried a readable code and
    /// delivered no resource body.
    fn refused_without_data(&self) -> bool {
        !self.committed.is_collection()
            && self.saw_failed_propstat
            && self.committed.resource_data().is_none()
            && self.worst_failed_status().is_some()
    }

    /// A multiget response that succeeded but omitted the body property. That
    /// is a per-resource absence, not a DAV failure.
    pub fn missing_data_href(&self) -> Option<&str> {
        if self.committed.is_collection()
            || self.failed_href().is_some()
            || self.refused_without_data()
            || self.committed.resource_data().is_some()
        {
            return None;
        }
        self.href.as_deref()
    }
}

/// What a crate does with the elements the shared machine does not own.
///
/// The driver reads the document, keeps the element stack, accumulates text
/// (including CDATA), and owns `<response>`, `<propstat>`, `<href>` and both
/// `<status>` positions. Everything else is handed to the sink.
pub trait MultiStatusSink {
    /// The staged property bag this crate reads.
    type Props: PropSet;

    /// A start or empty element inside a `<response>`. Names include their
    /// resolved namespace, and `stack` holds the ancestors of `name`.
    fn element(
        &mut self,
        name: &XmlName,
        stack: &[XmlName],
        parts: &mut ResponseParts<Self::Props>,
    ) {
        let _ = (name, stack, parts);
    }

    /// A closing element inside a `<response>` with its accumulated text.
    /// `parent` is the enclosing element's resolved name.
    fn property(
        &mut self,
        parent: Option<&XmlName>,
        name: &XmlName,
        text: &str,
        parts: &mut ResponseParts<Self::Props>,
    ) {
        let _ = (parent, name, text, parts);
    }

    /// A closing element OUTSIDE any `<response>` - the document-level
    /// `<sync-token>`, for instance.
    fn document_property(&mut self, parent: Option<&XmlName>, name: &XmlName, text: &str) {
        let _ = (parent, name, text);
    }

    /// A `<response>` just closed. This is where the crate picks its lane.
    fn finish_response(&mut self, parts: &ResponseParts<Self::Props>);
}

/// Keep markup inside DAV scalar elements out of the surrounding state
/// machine. Decode character events as usual so invalid references still fail.
#[derive(Default)]
struct ScalarElement {
    depth: Option<usize>,
}

impl ScalarElement {
    fn skip_markup(
        &mut self,
        event: &Event<'_>,
        name: Option<&XmlName>,
        stack: &mut Vec<XmlName>,
        text_depth: &mut usize,
        text: &mut String,
    ) -> bool {
        let depth = stack.len();
        if self.depth.is_some() {
            match event {
                Event::Start(_) => {
                    stack.push(name.expect("start event has a resolved name").clone());
                    *text_depth = depth + 1;
                }
                Event::Empty(_) => *text_depth = depth + 1,
                Event::End(_) if self.depth == Some(depth) => {
                    self.depth = None;
                    return false;
                }
                Event::End(_) => {
                    stack.pop();
                    *text_depth = depth;
                }
                _ => return false,
            }
            text.clear();
            return true;
        }
        if matches!(event, Event::Start(_))
            && name.is_some_and(|name| {
                name.is(DAV_NAMESPACE, "href") || name.is(DAV_NAMESPACE, "status")
            })
        {
            self.depth = Some(depth + 1);
        }
        false
    }
}

/// Drive a 207 Multi-Status document through `sink`.
///
/// `Err` is reserved for a malformed document. A well-formed body whose
/// individual responses failed is NOT an error: those are per-resource
/// outcomes, and RFC 4918 s13 makes them the whole point of a 207.
pub fn parse_multistatus<S: MultiStatusSink>(
    xml: &str,
    sink: &mut S,
) -> Result<(), MultistatusError> {
    let mut reader = NsReader::from_str(xml);
    let mut parts: ResponseParts<S::Props> = ResponseParts::default();
    let mut stack: Vec<XmlName> = Vec::new();
    let mut text = String::new();
    let mut text_depth = 0;
    let mut scalar = ScalarElement::default();
    let mut saw_root = false;

    loop {
        let (resolved, event) = reader
            .read_resolved_event()
            .map_err(MultistatusError::Xml)?;
        if stack.is_empty() {
            // Only XML whitespace can occur as character data outside the
            // root. A malformed listing cannot establish a sync frontier.
            let outside_text = match &event {
                Event::Text(value) => !value
                    .as_ref()
                    .chars()
                    .all(|ch| matches!(ch, ' ' | '\t' | '\r' | '\n')),
                Event::CData(_) | Event::GeneralRef(_) => true,
                _ => false,
            };
            if outside_text {
                return Err(MultistatusError::Document(
                    "character data outside the DAV multistatus root",
                ));
            }
        }
        let name = match &event {
            Event::Start(element) | Event::Empty(element) => {
                Some(resolved_xml_name(resolved, element.name().as_ref()))
            }
            Event::End(element) => Some(resolved_xml_name(resolved, element.name().as_ref())),
            _ => None,
        };
        if stack.is_empty() && matches!(event, Event::Start(_) | Event::Empty(_)) {
            if saw_root
                || !name
                    .as_ref()
                    .is_some_and(|name| name.is(DAV_NAMESPACE, "multistatus"))
            {
                return Err(MultistatusError::Document(
                    "expected a DAV multistatus document",
                ));
            }
            saw_root = true;
        }
        if scalar.skip_markup(
            &event,
            name.as_ref(),
            &mut stack,
            &mut text_depth,
            &mut text,
        ) {
            continue;
        }
        match event {
            Event::Start(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "response") {
                    parts.begin_response();
                }
                if parts.in_response() {
                    if name.is(DAV_NAMESPACE, "propstat") {
                        parts.begin_propstat();
                    }
                    sink.element(name, &stack, &mut parts);
                }
                stack.push(name.clone());
                text_depth = stack.len();
                text.clear();
            }
            Event::Empty(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "response") && !parts.in_response() {
                    parts.begin_response();
                    parts.end_response();
                    sink.finish_response(&parts);
                }
                if parts.in_response() {
                    // `<status/>` is the driver's element in either position,
                    // and an empty one never reaches the `End` arm that reads
                    // it. Left to the sink it set nothing, so `commit_propstat`
                    // saw an ABSENT status and committed the propstat as a
                    // success - the exact inverse of the rule: a status that is
                    // present and unparseable is a refusal, because it is not
                    // evidence that the property was returned.
                    if name.is(DAV_NAMESPACE, "status")
                        && stack
                            .last()
                            .is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                    {
                        parts.staged_status = Some(MemberStatus::Unreadable);
                    } else if name.is(DAV_NAMESPACE, "status")
                        && stack
                            .last()
                            .is_some_and(|parent| parent.is(DAV_NAMESPACE, "response"))
                    {
                        // An empty status is present, not the absent-success
                        // extension used by servers that omit status entirely.
                        parts.response_status = Some(MemberStatus::Unreadable);
                        parts.response_status_count += 1;
                    } else {
                        sink.element(name, &stack, &mut parts);
                    }
                }
                // Then the same text reset `Start` and `End` do, unconditionally
                // and after the status branch above, which reads no text. An
                // empty child is a child: `<getetag>abc<foo/>def</getetag>` must
                // yield the same `def` a non-empty `<foo></foo>` yields, or the
                // accumulated value depends on whether the server chose the
                // self-closing spelling. Safe for every property read through
                // this driver - all of them are PCDATA-only by their schema
                // (etag, ctag, sync-token, displayname, colour, content type,
                // calendar-data, address-data); the structured ones
                // (`resourcetype`, `privilege`, home sets) are read through
                // `element` and hrefs, never through accumulated text.
                text_depth = stack.len() + 1;
                text.clear();
            }
            Event::Text(value) => {
                push_text(&mut text, value.as_ref()).map_err(MultistatusError::Text)?;
            }
            Event::CData(value) => text.push_str(&value),
            Event::GeneralRef(reference) => push_reference(&mut text, &reference)?,
            Event::End(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                let parent = stack.iter().rev().nth(1);
                let has_child = text_depth != stack.len();
                if parts.in_response() {
                    if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "response"))
                        && name.is(DAV_NAMESPACE, "href")
                    {
                        parts.href = href_text(&text, has_child);
                    } else if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "response"))
                        && name.is(DAV_NAMESPACE, "status")
                    {
                        parts.response_status_has_child |= has_child;
                        parts.response_status = Some(MemberStatus::parse_text(&text, has_child));
                        parts.response_status_count += 1;
                    } else if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                        && name.is(DAV_NAMESPACE, "status")
                    {
                        parts.staged_status = Some(MemberStatus::parse_text(&text, has_child));
                    } else {
                        sink.property(parent, name, &text, &mut parts);
                    }
                } else {
                    sink.document_property(parent, name, &text);
                }
                if name.is(DAV_NAMESPACE, "propstat") {
                    parts.commit_propstat();
                }
                if name.is(DAV_NAMESPACE, "response") {
                    parts.end_response();
                    sink.finish_response(&parts);
                }
                text_depth = stack.len();
                stack.pop();
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }

    if !saw_root || !stack.is_empty() {
        return Err(MultistatusError::Document(
            "incomplete DAV multistatus document",
        ));
    }
    Ok(())
}

fn href_text(text: &str, has_child: bool) -> Option<String> {
    // A text suffix is not the resource URL the server named.
    if has_child {
        return None;
    }
    trimmed(text)
}

/// Extract every `<href>` nested inside `property_name`, honouring propstat
/// status: hrefs found inside a REFUSED propstat are discarded.
///
/// This source-compatible helper infers namespaces for the standard properties
/// known to the DAV clients. Use [`extract_href_properties_in_namespace`] for
/// an extension property or any name outside that set.
///
/// Nested `<status>` elements belonging to some other property inside the same
/// prop bag are ignored - only a `<status>` whose PARENT is the propstat says
/// anything about it.
pub fn extract_href_properties(
    xml: &str,
    property_name: &str,
) -> Result<Vec<String>, MultistatusError> {
    extract_href_properties_in_namespace(xml, property_namespace(property_name), property_name)
}

/// Namespace-explicit form of [`extract_href_properties`]. Use this for a
/// property outside the standard name table, including vendor extensions.
pub fn extract_href_properties_in_namespace(
    xml: &str,
    property_namespace: &str,
    property_name: &str,
) -> Result<Vec<String>, MultistatusError> {
    let mut reader = NsReader::from_str(xml);
    let mut stack: Vec<XmlName> = Vec::new();
    let mut text = String::new();
    let mut text_depth = 0;
    let mut scalar = ScalarElement::default();
    let mut hrefs = Vec::new();
    let mut propstat_hrefs = Vec::new();
    let mut propstat_success = None;
    let target_namespace = property_namespace;
    loop {
        let (resolved, event) = reader
            .read_resolved_event()
            .map_err(MultistatusError::Xml)?;
        let name = match &event {
            Event::Start(element) | Event::Empty(element) => {
                Some(resolved_xml_name(resolved, element.name().as_ref()))
            }
            Event::End(element) => Some(resolved_xml_name(resolved, element.name().as_ref())),
            _ => None,
        };
        if scalar.skip_markup(
            &event,
            name.as_ref(),
            &mut stack,
            &mut text_depth,
            &mut text,
        ) {
            continue;
        }
        match event {
            Event::Start(_) => {
                stack.push(name.expect("element event has a resolved name"));
                text_depth = stack.len();
                text.clear();
            }
            // An empty `<status/>` is present and unparseable, so it refuses
            // the propstat. It never reaches the `End` arm below, and without
            // this the propstat committed under the absent-status-is-success
            // rule and published hrefs the server had refused.
            Event::Empty(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "status")
                    && stack
                        .last()
                        .is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                {
                    propstat_success = Some(false);
                }
                text_depth = stack.len() + 1;
                text.clear();
            }
            Event::Text(value) => {
                push_text(&mut text, value.as_ref()).map_err(MultistatusError::Text)?;
            }
            Event::CData(value) => text.push_str(&value),
            Event::GeneralRef(reference) => push_reference(&mut text, &reference)?,
            Event::End(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "href")
                    && stack
                        .iter()
                        .any(|tag| tag.is(target_namespace, property_name))
                    && let Some(href) = href_text(&text, text_depth != stack.len())
                {
                    if stack.iter().any(|tag| tag.is(DAV_NAMESPACE, "propstat")) {
                        propstat_hrefs.push(href);
                    } else {
                        hrefs.push(href);
                    }
                }
                let parent = stack.iter().rev().nth(1);
                if name.is(DAV_NAMESPACE, "status")
                    && parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                {
                    propstat_success = Some(
                        MemberStatus::parse_text(&text, text_depth != stack.len()).is_success(),
                    );
                }
                if name.is(DAV_NAMESPACE, "propstat") {
                    if propstat_success.unwrap_or(true) {
                        hrefs.append(&mut propstat_hrefs);
                    } else {
                        propstat_hrefs.clear();
                    }
                    propstat_success = None;
                }
                text_depth = stack.len();
                stack.pop();
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }

    Ok(hrefs)
}

/// The first `<href>` inside `property_name`, under the same propstat rule as
/// [`extract_href_properties`]. Use [`extract_href_property_in_namespace`]
/// when the property is outside the standard name table.
pub fn extract_href_property(
    xml: &str,
    property_name: &str,
) -> Result<Option<String>, MultistatusError> {
    extract_href_property_in_namespace(xml, property_namespace(property_name), property_name)
}

/// Namespace-explicit form of [`extract_href_property`].
pub fn extract_href_property_in_namespace(
    xml: &str,
    property_namespace: &str,
    property_name: &str,
) -> Result<Option<String>, MultistatusError> {
    Ok(
        extract_href_properties_in_namespace(xml, property_namespace, property_name)?
            .into_iter()
            .next(),
    )
}

/// Read one text property out of a depth-0 PROPFIND, committing it only from a
/// successful propstat.
///
/// A stale value returned inside a refused propstat must not feed a cursor or a
/// change short-circuit: CalDAV reads `sync-token` this way and CardDAV reads
/// `getctag`, and a stale token committed from a 403 block suppresses a real
/// change.
///
/// This source-compatible helper infers namespaces for the standard properties
/// known to the DAV clients. Use [`parse_collection_property_in_namespace`]
/// for an extension property or any name outside that set.
pub fn parse_collection_property(
    xml: &str,
    property_name: &str,
) -> Result<Option<String>, MultistatusError> {
    parse_collection_property_in_namespace(xml, property_namespace(property_name), property_name)
}

/// Namespace-explicit form of [`parse_collection_property`].
pub fn parse_collection_property_in_namespace(
    xml: &str,
    property_namespace: &str,
    property_name: &str,
) -> Result<Option<String>, MultistatusError> {
    let mut reader = NsReader::from_str(xml);
    let mut stack: Vec<XmlName> = Vec::new();
    let mut text = String::new();
    let mut text_depth = 0;
    let mut scalar = ScalarElement::default();
    let mut staged = None;
    let mut staged_success = None;
    let mut committed = None;
    let target_namespace = property_namespace;

    loop {
        let (resolved, event) = reader
            .read_resolved_event()
            .map_err(MultistatusError::Xml)?;
        let name = match &event {
            Event::Start(element) | Event::Empty(element) => {
                Some(resolved_xml_name(resolved, element.name().as_ref()))
            }
            Event::End(element) => Some(resolved_xml_name(resolved, element.name().as_ref())),
            _ => None,
        };
        if scalar.skip_markup(
            &event,
            name.as_ref(),
            &mut stack,
            &mut text_depth,
            &mut text,
        ) {
            continue;
        }
        match event {
            Event::Start(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "propstat") {
                    staged = None;
                    staged_success = None;
                }
                stack.push(name.clone());
                text_depth = stack.len();
                text.clear();
            }
            // Same rule as the driver: an empty `<status/>` is a present,
            // unparseable status, so the propstat is refused rather than
            // committing a stale token under the absent-status allowance.
            Event::Empty(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                if name.is(DAV_NAMESPACE, "status")
                    && stack
                        .last()
                        .is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                {
                    staged_success = Some(false);
                }
                text_depth = stack.len() + 1;
                text.clear();
            }
            Event::Text(value) => {
                push_text(&mut text, value.as_ref()).map_err(MultistatusError::Text)?;
            }
            Event::CData(value) => text.push_str(&value),
            Event::GeneralRef(reference) => push_reference(&mut text, &reference)?,
            Event::End(_) => {
                let name = name.as_ref().expect("element event has a resolved name");
                let parent = stack.iter().rev().nth(1);
                if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "prop"))
                    && name.is(target_namespace, property_name)
                {
                    staged = trimmed(&text);
                } else if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "propstat"))
                    && name.is(DAV_NAMESPACE, "status")
                {
                    staged_success = Some(
                        MemberStatus::parse_text(&text, text_depth != stack.len()).is_success(),
                    );
                }
                if name.is(DAV_NAMESPACE, "propstat") {
                    if staged_success.unwrap_or(true)
                        && let Some(value) = staged.take()
                    {
                        committed = Some(value);
                    }
                    staged = None;
                    staged_success = None;
                }
                text_depth = stack.len();
                stack.pop();
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }

    Ok(committed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::xml::normalize_etag;

    /// A minimal member-listing prop set: the shape both crates' depth-1
    /// listings have, with nothing protocol-specific in it.
    #[derive(Default)]
    struct MemberProps {
        is_collection: bool,
        etag: Option<String>,
        data: Option<String>,
        truncation_marker: bool,
    }

    impl PropSet for MemberProps {
        fn commit_from(&mut self, staged: Self) {
            self.is_collection |= staged.is_collection;
            self.truncation_marker |= staged.truncation_marker;
            commit_if_present(&mut self.etag, staged.etag);
            commit_if_present(&mut self.data, staged.data);
        }

        fn is_collection(&self) -> bool {
            self.is_collection
        }

        fn resource_data(&self) -> Option<&str> {
            self.data.as_deref()
        }
    }

    #[test]
    fn xml_readers_preserve_entity_references_in_values() {
        let document = |reference: &str| {
            format!(
                r#"<D:multistatus xmlns:D="DAV:"><D:response>
                    <D:href>/item?a=1{reference}b=2</D:href>
                    <D:propstat><D:prop>
                        <D:owner><D:href>/owner?a=1{reference}b=2</D:href></D:owner>
                        <D:data>one{reference}two&#33;&#x21;<![CDATA[&amp;]]></D:data>
                    </D:prop></D:propstat>
                </D:response></D:multistatus>"#
            )
        };
        let xml = document("&amp;");
        let sink = run(&xml);
        assert_eq!(
            sink.fetched,
            [("/item?a=1&b=2".into(), "one&two!!&amp;".into())]
        );
        assert_eq!(
            extract_href_properties(&xml, "owner").unwrap(),
            ["/owner?a=1&b=2"]
        );
        assert_eq!(
            parse_collection_property(&xml, "data").unwrap().as_deref(),
            Some("one&two!!&amp;")
        );
        for reference in ["&unknown;", "&#x110000;"] {
            let xml = document(reference);
            assert!(parse_multistatus(&xml, &mut MemberSink::default()).is_err());
            assert!(extract_href_properties(&xml, "owner").is_err());
            assert!(parse_collection_property(&xml, "data").is_err());
        }
    }

    #[test]
    fn multistatus_rejects_character_data_outside_the_root() {
        let root = r#"<D:multistatus xmlns:D="DAV:"></D:multistatus>"#;
        for tail in ["garbage", "garbage>", "<![CDATA[ ]]>", "&#32;", "\u{a0}"] {
            let xml = format!("{root}{tail}");
            assert!(
                matches!(
                    parse_multistatus(&xml, &mut MemberSink::default()),
                    Err(MultistatusError::Document(_))
                ),
                "{xml}"
            );
        }
        let xml = format!(" \t{root}\r\n<!-- comment --><?trail ok?>");
        parse_multistatus(&xml, &mut MemberSink::default()).expect("valid XML epilog");
    }

    #[test]
    fn present_empty_response_status_is_an_unreadable_member_refusal() {
        for status in [
            "<D:status/>",
            "<D:status></D:status>",
            "<D:status> </D:status>",
        ] {
            let xml = format!(
                "<D:multistatus xmlns:D=\"DAV:\"><D:response>\
                 <D:href>/c/a</D:href>{status}</D:response></D:multistatus>"
            );
            let mut sink = MemberSink::default();
            parse_multistatus(&xml, &mut sink).expect("well-formed XML");
            assert!(sink.entries.is_empty());
            assert_eq!(
                sink.failed_members,
                vec![FailedResource {
                    href: "/c/a".into(),
                    status: None,
                }]
            );
            assert_eq!(
                classify_207(false, &sink.failed_members),
                MultiStatusOutcome::Usable
            );
        }
    }

    #[test]
    fn unreadable_refusal_is_failed_in_both_member_lanes() {
        let mut parts = ResponseParts::<MemberProps> {
            href: Some("/c/a".into()),
            ..Default::default()
        };
        parts.begin_propstat();
        parts.staged_status = Some(MemberStatus::Unreadable);
        parts.commit_propstat();
        assert_eq!(parts.failed_member().unwrap().status, None);
        assert_eq!(parts.failed_resource(), Some(("/c/a", None)));
        assert_eq!(
            classify_207(false, &[parts.failed_member().unwrap()]),
            MultiStatusOutcome::Usable
        );
        assert_eq!(parts.entry_href(), None);
        assert_eq!(parts.fetched(), None);
        assert_eq!(parts.missing_data_href(), None);
    }

    #[test]
    fn refused_optional_property_does_not_fail_successful_multiget() {
        let mut parts = ResponseParts::<MemberProps> {
            href: Some("/c/a".into()),
            ..Default::default()
        };
        parts.has_success_propstat = true;
        parts.saw_failed_propstat = true;
        parts.failed_statuses.push(404);
        parts.committed.data = Some("body".into());
        assert_eq!(parts.fetched(), Some(("/c/a", "body")));
        assert_eq!(parts.failed_resource(), None);
    }

    #[derive(Default)]
    struct MemberSink {
        entries: Vec<(String, Option<String>)>,
        failed_hrefs: Vec<String>,
        failed_members: Vec<FailedResource>,
        collections: Vec<(String, Option<u16>)>,
        member_statuses: Vec<(String, Option<u16>)>,
        fetched: Vec<(String, String)>,
        missing_data: Vec<String>,
        failed_resources: Vec<(String, Option<u16>)>,
    }

    impl MultiStatusSink for MemberSink {
        type Props = MemberProps;

        fn element(
            &mut self,
            name: &XmlName,
            stack: &[XmlName],
            parts: &mut ResponseParts<Self::Props>,
        ) {
            if name.is(DAV_NAMESPACE, "collection")
                && stack
                    .iter()
                    .any(|item| item.is(DAV_NAMESPACE, "resourcetype"))
            {
                parts.marker_mut().is_collection = true;
            }
        }

        fn property(
            &mut self,
            parent: Option<&XmlName>,
            name: &XmlName,
            text: &str,
            parts: &mut ResponseParts<Self::Props>,
        ) {
            if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "prop"))
                && name.is(DAV_NAMESPACE, "getetag")
            {
                parts.staged_mut().etag = normalize_etag(text);
            } else if parent.is_some_and(|parent| parent.is(DAV_NAMESPACE, "prop"))
                && name.is(DAV_NAMESPACE, "data")
            {
                parts.staged_mut().data = trimmed(text);
            }
        }

        // Deliberately consults every lane rather than short-circuiting on the
        // collection: the lane helpers themselves must exclude the
        // collection's own response, and a sink that returned early here would
        // hide it if they stopped.
        fn finish_response(&mut self, parts: &ResponseParts<Self::Props>) {
            if parts.props().is_collection() {
                self.collections.push((
                    parts.href().unwrap_or_default().to_string(),
                    parts.member_status_code(),
                ));
            } else {
                self.member_statuses.push((
                    parts.href().unwrap_or_default().to_string(),
                    parts.member_status_code(),
                ));
            }
            if let Some((href, data)) = parts.fetched() {
                self.fetched.push((href.to_string(), data.to_string()));
            }
            if let Some(href) = parts.entry_href() {
                self.entries
                    .push((href.to_string(), parts.props().etag.clone()));
            } else if let Some(href) = parts.failed_href() {
                self.failed_hrefs.push(href.to_string());
            }
            if let Some(failure) = parts.failed_member() {
                self.failed_members.push(failure);
            }
            if let Some((href, status)) = parts.failed_resource() {
                self.failed_resources.push((href.to_string(), status));
            }
            if let Some(href) = parts.missing_data_href() {
                self.missing_data.push(href.to_string());
            }
        }
    }

    fn run(xml: &str) -> MemberSink {
        let mut sink = MemberSink::default();
        parse_multistatus(xml, &mut sink).expect("valid multistatus");
        sink
    }

    /// Rule one: a property echoed back inside a REFUSED propstat is not
    /// evidence about the resource, so it never reaches the committed set.
    #[test]
    fn a_staged_property_under_a_failed_propstat_is_discarded() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/one</D:href>
          <D:propstat><D:prop><D:data>body</D:data></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          <D:propstat><D:prop><D:getetag>"stale"</D:getetag></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(sink.entries, vec![("/c/one".to_string(), None)]);
        assert!(sink.failed_hrefs.is_empty());
    }

    /// Rule three, first half: a response with NO propstat at all is still a
    /// member the server named. Withholding it drops the resource out of both
    /// lanes and the snapshot diff then destroys a resource that exists.
    #[test]
    fn a_propstat_less_response_commits_as_an_entry() {
        let sink = run(
            r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/c/bare</D:href></D:response></D:multistatus>"#,
        );

        assert_eq!(sink.entries, vec![("/c/bare".to_string(), None)]);
        assert!(sink.failed_hrefs.is_empty());
    }

    /// Rule three, second half: a response whose ONLY propstat failed lands in
    /// the failed lane, not the entry lane.
    #[test]
    fn a_failed_only_response_lands_in_the_failed_href_lane() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/gone</D:href>
          <D:propstat><D:prop><D:getetag>"x"</D:getetag></D:prop>
          <D:status>HTTP/1.1 503 Unavailable</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert!(sink.entries.is_empty());
        assert_eq!(sink.failed_hrefs, vec!["/c/gone".to_string()]);
    }

    /// The collection's own response is not a member, and its RFC 6578 s3.6
    /// `507` is a statement about the REPORT rather than about any resource.
    /// Left in the member lanes it becomes a phantom entry whose truncation
    /// marker is never read.
    #[test]
    fn the_collection_self_response_carries_the_truncation_marker() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/</D:href>
          <D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          <D:status>HTTP/1.1 507 Insufficient Storage</D:status>
          </D:response></D:multistatus>"#);

        assert!(sink.entries.is_empty());
        assert!(sink.failed_hrefs.is_empty());
        assert_eq!(sink.collections, vec![("/c/".to_string(), Some(507))]);
    }

    /// A propstat `404` is a per-PROPERTY miss, not a removed member. A server
    /// answers it for any requested property it lacks, beside the `200`
    /// propstat carrying the etag; reading the first propstat's code as the
    /// member status turned that into a `Destroyed` for a live resource.
    /// Existence is decided by a response-level status; below that, any
    /// successful propstat makes the member successful, and only an
    /// all-failed response reports its first failed code.
    #[test]
    fn a_failed_property_propstat_beside_a_successful_one_is_not_a_member_failure() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/live</D:href>
          <D:propstat><D:prop><D:displayname/></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          <D:propstat><D:prop><D:getetag>"e1"</D:getetag></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response><D:response>
          <D:href>/c/removed</D:href>
          <D:status>HTTP/1.1 404 Not Found</D:status>
          </D:response><D:response>
          <D:href>/c/refused</D:href>
          <D:propstat><D:prop><D:getetag/></D:prop>
          <D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat>
          <D:propstat><D:prop><D:displayname/></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.member_statuses,
            vec![
                ("/c/live".to_string(), None),
                ("/c/removed".to_string(), Some(404)),
                ("/c/refused".to_string(), Some(403)),
            ]
        );
        // A response-level refusal (the removed member's own 404) is withheld
        // from the entry lane and reported in the failed lane with its code,
        // so it can never be upserted as a live resource; the member status
        // above carries the same code for the sync caller.
        assert_eq!(
            sink.entries,
            vec![("/c/live".to_string(), Some("e1".to_string()))]
        );
        assert_eq!(
            sink.failed_hrefs,
            vec!["/c/removed".to_string(), "/c/refused".to_string()]
        );
    }

    /// A `<collection/>` inside a REFUSED propstat is a prop skeleton echo,
    /// not a resourcetype: the resource stays a member.
    #[test]
    fn a_collection_marker_under_a_failed_propstat_is_not_authoritative() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/real</D:href>
          <D:propstat><D:prop><D:getetag>"live"</D:getetag></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          <D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.entries,
            vec![("/c/real".to_string(), Some("live".to_string()))]
        );
    }

    /// A present-but-unparseable status is a refusal: it is not evidence that
    /// the property beside it was returned.
    #[test]
    fn a_present_but_unparseable_status_does_not_commit() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/one</D:href>
          <D:propstat><D:prop><D:data>body</D:data></D:prop>
          <D:status>HTTP/1.1 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert!(sink.fetched.is_empty());
        assert_eq!(sink.failed_hrefs, vec!["/c/one".to_string()]);
    }

    /// A 2xx response that simply omitted the body property is a per-resource
    /// absence, not a DAV failure.
    #[test]
    fn a_successful_response_without_data_is_a_missing_data_href() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/empty</D:href>
          <D:propstat><D:prop><D:getetag>"e"</D:getetag></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert!(sink.fetched.is_empty());
        assert_eq!(sink.missing_data, vec!["/c/empty".to_string()]);
    }

    /// The listing failure lane carries the member STATUS, not just the href,
    /// which is what makes an all-refused 207 classifiable from a lane that
    /// hydrates nothing. Without it the candidate lane of a filtered query
    /// could report WHICH resources a server refused but never WHY, so an
    /// all-refused query read as an empty page.
    #[test]
    fn a_failed_member_carries_the_status_that_classifies_it() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/refused</D:href>
          <D:propstat><D:prop><D:getetag/></D:prop>
          <D:status>HTTP/1.1 507 Insufficient Storage</D:status></D:propstat>
          </D:response><D:response>
          <D:href>/c/gone</D:href>
          <D:propstat><D:prop><D:getetag/></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.failed_members,
            vec![
                FailedResource {
                    href: "/c/refused".to_string(),
                    status: Some(507),
                },
                FailedResource {
                    href: "/c/gone".to_string(),
                    status: Some(404),
                },
            ]
        );
    }

    /// The one RFC 4918 s13 ladder, which both member lanes now read. The
    /// mixed case is the one that must not over-reach: a refusal beside a
    /// success stays per-resource news.
    #[test]
    fn an_all_failed_207_classifies_where_a_mixed_one_stays_usable() {
        let refused = FailedResource {
            href: "/c/refused".to_string(),
            status: Some(403),
        };
        let gone = FailedResource {
            href: "/c/gone".to_string(),
            status: Some(410),
        };

        assert_eq!(
            classify_207(false, std::slice::from_ref(&refused)),
            MultiStatusOutcome::CompleteFailure {
                status: reqwest::StatusCode::FORBIDDEN
            }
        );
        // A resource deleted between the listing and the fetch is the benign
        // per-resource case, however many of them there are.
        assert_eq!(
            classify_207(false, std::slice::from_ref(&gone)),
            MultiStatusOutcome::Usable
        );
        // Anything usable in the body makes the failures per-resource news.
        assert_eq!(
            classify_207(true, &[refused, gone]),
            MultiStatusOutcome::Usable
        );
        // An empty body is a legitimate empty result, not a failure.
        assert_eq!(classify_207(false, &[]), MultiStatusOutcome::Usable);
    }

    /// Document order must not decide the member status. A server that writes
    /// its per-property `404` propstat ahead of the `403` that describes the
    /// resource made the member read as a benign missing resource, so an
    /// all-refused 207 classified `Usable` with no entries - an empty snapshot
    /// whose diff destroys every resource in the collection.
    #[test]
    fn a_missing_property_propstat_does_not_mask_the_refusal_beside_it() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/refused</D:href>
          <D:propstat><D:prop><D:getcontenttype/></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          <D:propstat><D:prop><D:getetag/></D:prop>
          <D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.member_statuses,
            vec![("/c/refused".to_string(), Some(403))]
        );
        assert_eq!(
            sink.failed_members,
            vec![FailedResource {
                href: "/c/refused".to_string(),
                status: Some(403),
            }]
        );
        // The consequence the ordering bug produced: read as 404 this lane
        // classified Usable and the caller minted an empty snapshot.
        assert_eq!(
            classify_207(false, &sink.failed_members),
            MultiStatusOutcome::CompleteFailure {
                status: reqwest::StatusCode::FORBIDDEN
            }
        );
        // The multiget lane reads the same ladder from the same codes.
        assert_eq!(
            sink.failed_resources,
            vec![("/c/refused".to_string(), Some(403))]
        );
    }

    /// An all-404 response has no refusal to prefer, so document order stands
    /// and the benign missing-resource reading survives.
    #[test]
    fn an_all_missing_response_still_reports_its_missing_status() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/gone</D:href>
          <D:propstat><D:prop><D:getcontenttype/></D:prop>
          <D:status>HTTP/1.1 410 Gone</D:status></D:propstat>
          <D:propstat><D:prop><D:getetag/></D:prop>
          <D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.member_statuses,
            vec![("/c/gone".to_string(), Some(410))]
        );
        assert_eq!(
            classify_207(false, &sink.failed_members),
            MultiStatusOutcome::Usable
        );
    }

    /// An empty-element `<status/>` is PRESENT and unparseable, so it refuses
    /// its propstat. Routed to the sink as a bare element it set nothing, and
    /// `commit_propstat` then committed the block under the
    /// absent-status-is-success allowance.
    #[test]
    fn an_empty_status_element_refuses_its_propstat() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/one</D:href>
          <D:propstat><D:prop><D:data>body</D:data></D:prop>
          <D:status/></D:propstat>
          </D:response></D:multistatus>"#);

        assert!(sink.entries.is_empty());
        assert!(sink.fetched.is_empty());
        assert_eq!(sink.failed_hrefs, vec!["/c/one".to_string()]);
    }

    #[test]
    fn a_foreign_status_does_not_override_the_missing_dav_status_rule() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:" xmlns:X="urn:vendor">
          <D:response><D:href>/c/one</D:href>
          <D:propstat><D:prop><D:getetag>"live"</D:getetag></D:prop>
          <X:status>HTTP/1.1 403 Forbidden</X:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.entries,
            vec![("/c/one".to_string(), Some("live".to_string()))]
        );
        assert!(sink.failed_hrefs.is_empty());
    }

    #[test]
    fn default_namespace_less_dav_elements_are_accepted() {
        let sink = run(r#"<multistatus><response><href>/c/one</href>
          <propstat><prop><getetag>live</getetag></prop>
          <status>HTTP/1.1 200 OK</status></propstat>
          </response></multistatus>"#);

        assert_eq!(
            sink.entries,
            vec![("/c/one".to_string(), Some("live".to_string()))]
        );
    }

    #[test]
    fn undeclared_dav_prefix_is_tolerated_without_claiming_other_prefixes() {
        let sink = run(r#"<D:multistatus><D:response><D:href>/c/one</D:href>
          <D:propstat><D:prop><D:getetag>live</D:getetag></D:prop>
          <X:status>HTTP/1.1 403 Forbidden</X:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.entries,
            vec![("/c/one".to_string(), Some("live".to_string()))],
            "the conventional undeclared D prefix resolves as DAV, while an unknown X prefix does not"
        );
        assert!(sink.failed_hrefs.is_empty());
    }

    /// The same hole in the href extractor: hrefs inside a propstat whose
    /// status is an empty element were published as though the block had
    /// succeeded, which is how a refused home-set or address-set reads as a
    /// discovered one.
    #[test]
    fn an_empty_status_element_discards_the_propstat_hrefs() {
        let xml = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/p/</D:href>
          <D:propstat><D:prop><D:calendar-home-set><D:href>/home/</D:href></D:calendar-home-set></D:prop>
          <D:status/></D:propstat>
          </D:response></D:multistatus>"#;

        assert!(
            extract_href_properties_in_namespace(
                xml,
                "urn:ietf:params:xml:ns:caldav",
                "calendar-home-set",
            )
            .expect("valid XML")
            .is_empty()
        );
    }

    #[test]
    fn href_extraction_requires_the_property_and_href_namespaces() {
        let xml = r#"<D:multistatus xmlns:D="DAV:"
            xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:vendor">
          <D:response><D:propstat><D:prop>
            <X:calendar-home-set><D:href>/wrong-property</D:href></X:calendar-home-set>
            <C:calendar-home-set><X:href>/wrong-href</X:href><D:href>/right</D:href></C:calendar-home-set>
          </D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
        </D:multistatus>"#;

        assert_eq!(
            extract_href_properties_in_namespace(
                xml,
                "urn:ietf:params:xml:ns:caldav",
                "calendar-home-set",
            )
            .expect("valid XML"),
            vec!["/right".to_string()]
        );
    }

    #[test]
    fn href_extraction_accepts_a_caller_supplied_extension_namespace() {
        let xml = r#"<D:multistatus xmlns:D="DAV:" xmlns:V="urn:vendor:future">
          <D:response><D:propstat><D:prop>
            <D:future-home><D:href>/wrong</D:href></D:future-home>
            <V:future-home><D:href>/right</D:href></V:future-home>
          </D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
        </D:multistatus>"#;

        assert_eq!(
            extract_href_properties_in_namespace(xml, "urn:vendor:future", "future-home")
                .expect("valid XML"),
            vec!["/right".to_string()]
        );
    }

    #[test]
    fn collection_property_accepts_a_caller_supplied_extension_namespace() {
        let xml = r#"<D:multistatus xmlns:D="DAV:" xmlns:V="urn:vendor:future">
          <D:response><D:propstat><D:prop>
            <D:future-token>wrong</D:future-token>
            <V:future-token>right</V:future-token>
          </D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
        </D:multistatus>"#;

        assert_eq!(
            parse_collection_property_in_namespace(xml, "urn:vendor:future", "future-token")
                .expect("valid XML")
                .as_deref(),
            Some("right")
        );
    }

    /// And in the depth-0 token read, where committing under a refused
    /// propstat is a stale `sync-token` / `getctag` that suppresses a real
    /// change.
    #[test]
    fn an_empty_status_element_discards_the_collection_property() {
        let xml = r#"<D:multistatus xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/">
          <D:response><D:href>/c/</D:href>
          <D:propstat><D:prop><CS:getctag>stale</CS:getctag></D:prop>
          <D:status/></D:propstat>
          </D:response></D:multistatus>"#;

        assert_eq!(
            parse_collection_property_in_namespace(xml, "http://calendarserver.org/ns/", "getctag")
                .expect("valid XML"),
            None
        );
    }

    /// An empty child element resets the text accumulator exactly as a
    /// `Start` does. Without it the spelling of a child decides the value:
    /// `<data>abc<x/>def</data>` accumulated `abcdef` while the identical
    /// `<data>abc<x></x>def</data>` yielded `def`.
    ///
    /// Ablation: drop the `text.clear()` from the `Empty` arm and the first
    /// assertion reads `abcdef`.
    #[test]
    fn an_empty_child_element_resets_the_text_accumulator() {
        let sink = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/one</D:href>
          <D:propstat><D:prop><D:data>abc<D:x/>def</D:data></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.fetched,
            vec![("/c/one".to_string(), "def".to_string())],
            "the empty child resets the accumulator, as a non-empty one does"
        );

        let paired = run(r#"<D:multistatus xmlns:D="DAV:"><D:response>
          <D:href>/c/one</D:href>
          <D:propstat><D:prop><D:data>abc<D:x></D:x>def</D:data></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#);

        assert_eq!(
            sink.fetched, paired.fetched,
            "the self-closing spelling of a child cannot change the value"
        );
    }

    #[test]
    fn propstat_status_with_child_markup_refuses_properties() {
        for child in [
            "<D:x/>",
            "<D:x></D:x>",
            "<D:propstat><D:status>200 OK</D:status></D:propstat>",
        ] {
            let xml = format!(
                r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/item</D:href>
                <D:propstat><D:prop><D:data>body</D:data><D:sync-token>stale</D:sync-token>
                <D:owner><D:href>/owner</D:href></D:owner></D:prop>
                <D:status>bad{child}HTTP/1.1 200 OK</D:status></D:propstat>
                </D:response></D:multistatus>"#
            );
            let sink = run(&xml);
            assert!(sink.fetched.is_empty());
            assert_eq!(sink.failed_hrefs, ["/item"]);
            assert!(
                extract_href_properties(&xml, "owner")
                    .expect("valid XML")
                    .is_empty()
            );
            assert_eq!(
                parse_collection_property(&xml, "sync-token").expect("valid XML"),
                None
            );
        }
    }

    #[test]
    fn href_with_child_markup_cannot_name_a_resource() {
        for child in [
            "<D:x/>",
            "<D:x></D:x>",
            "<D:href>/nested</D:href>",
            "<D:response><D:href>/nested</D:href></D:response>",
        ] {
            let xml = format!(
                r#"<D:multistatus xmlns:D="DAV:"><D:response>
                <D:href>/intended{child}/other</D:href>
                <D:propstat><D:prop><D:owner><D:href>/intended{child}/other</D:href>
                <D:href>/valid</D:href></D:owner></D:prop></D:propstat>
                </D:response></D:multistatus>"#
            );
            let sink = run(&xml);
            assert!(sink.entries.is_empty());
            assert_eq!(
                extract_href_properties(&xml, "owner").expect("valid XML"),
                ["/valid"]
            );
        }
    }

    #[test]
    fn an_empty_child_element_resets_collection_property_text() {
        let ctag = r#"<D:multistatus xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/">
          <D:response><D:href>/c/</D:href>
          <D:propstat><D:prop><CS:getctag>stale<D:x/>fresh</CS:getctag></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#;

        assert_eq!(
            parse_collection_property_in_namespace(
                ctag,
                "http://calendarserver.org/ns/",
                "getctag"
            )
            .expect("valid XML"),
            Some("fresh".to_string())
        );
    }

    #[test]
    fn collection_property_commits_only_from_a_successful_propstat() {
        let xml = r#"<D:multistatus xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/">
          <D:response><D:href>/c/</D:href>
          <D:propstat><D:prop><CS:getctag>stale</CS:getctag></D:prop>
          <D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat>
          <D:propstat><D:prop><CS:getctag>live</CS:getctag></D:prop>
          <D:status>HTTP/1.1 200 OK</D:status></D:propstat>
          </D:response></D:multistatus>"#;

        assert_eq!(
            parse_collection_property_in_namespace(xml, "http://calendarserver.org/ns/", "getctag")
                .expect("valid XML"),
            Some("live".to_string())
        );
    }
}
