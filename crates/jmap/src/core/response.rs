use crate::core::id::SessionState as SessionStateToken;
use std::collections::HashMap;

use serde::Deserialize;

use super::error::MethodError;
use super::method::JmapMethod;
use super::request::CallHandle;

/// A parsed JMAP response with typed method result extraction.
#[derive(Debug)]
pub(crate) struct Response {
    /// Answers not yet correlated, in the order the server sent them.
    raw: Vec<(String, RawCallResult, String)>,
    /// Answers already correlated, by call id. The first read of a call id
    /// moves every answer under it here at once and judges the group.
    groups: HashMap<String, CallGroup>,
    session_state: SessionStateToken,
    created_ids: Option<CreatedIds>,
}

/// The response's RFC 8620 s3.4 `createdIds`, kept as the raw JSON the
/// server sent. A request that asks for the map (a send, to recover an Email
/// id its create answer left unnamed) must not have a malformed map fail the
/// whole envelope: the batch may carry an acknowledged submission, and a
/// decode failure would turn a message that went out into an uncertain send.
/// The one entry a caller consumes is judged on its own
/// ([`CreatedIds::entry`]).
#[derive(Debug)]
pub(crate) struct CreatedIds(Box<serde_json::value::RawValue>);

/// What `createdIds` says about one creation id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CreatedId {
    /// Not named, or the map was not sent.
    Absent,
    /// Named once (or repeated with the same value) as a valid native id.
    Named(String),
    /// The entry is not a string, is empty or not a valid native id, or is
    /// repeated with different values. JSON parsers collapse a repeated key
    /// last-wins; for a fallback identity source that would turn
    /// contradictory evidence into a concrete target.
    Malformed,
    /// The map is not an object, so it says nothing attributable to this
    /// creation id. An identity reader treats it as contradictory evidence
    /// like `Malformed`; a reader asking whether the server CLAIMED this
    /// create (a refusal beside a `createdIds` entry) does not, since no
    /// entry made the claim.
    Unattributable,
}

impl CreatedId {
    /// Whether the map makes a claim under this creation id: a usable or a
    /// malformed entry. Either says the server recorded a create there.
    pub(crate) fn claims_created(&self) -> bool {
        matches!(self, Self::Named(_) | Self::Malformed)
    }
}

impl CreatedIds {
    pub(crate) fn new(raw: Box<serde_json::value::RawValue>) -> Self {
        Self(raw)
    }

    /// The entry for `creation_id`.
    pub(crate) fn entry(&self, creation_id: &str) -> CreatedId {
        struct Seek<'a>(&'a str);
        impl<'de> serde::de::DeserializeSeed<'de> for Seek<'_> {
            type Value = CreatedId;
            fn deserialize<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<CreatedId, D::Error> {
                deserializer.deserialize_any(self)
            }
        }
        impl<'de> serde::de::Visitor<'de> for Seek<'_> {
            type Value = CreatedId;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a createdIds object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<CreatedId, A::Error> {
                let mut found = CreatedId::Absent;
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value::<serde_json::Value>()?;
                    if key != self.0 {
                        continue;
                    }
                    let entry = match value {
                        serde_json::Value::String(id)
                            if !id.is_empty() && super::id::validate_native(&id).is_ok() =>
                        {
                            CreatedId::Named(id)
                        }
                        _ => CreatedId::Malformed,
                    };
                    found = match (found, entry) {
                        (CreatedId::Absent, entry) => entry,
                        (CreatedId::Named(seen), CreatedId::Named(id)) if seen == id => {
                            CreatedId::Named(seen)
                        }
                        _ => CreatedId::Malformed,
                    };
                }
                Ok(found)
            }
        }
        let mut deserializer = serde_json::Deserializer::from_str(self.0.get());
        serde::de::DeserializeSeed::deserialize(Seek(creation_id), &mut deserializer)
            .unwrap_or(CreatedId::Unattributable)
    }
}

type Answer = (String, RawCallResult);

/// Every answer one call id received, attributed to the call's slots.
#[derive(Debug)]
struct CallGroup {
    explicit: Option<Answer>,
    implicit: Option<Answer>,
    verdict: Verdict,
}

/// Whether a call id's answers can be attributed to its slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Clean,
    /// The explicit answer stands; the implicit slot was answered more than
    /// once. A send whose submission succeeded keeps that proof while the
    /// Sent-copy filing is uncertain.
    ImplicitContradicted,
    /// The call itself was answered more than once, or an answer cannot be
    /// told apart from a second answer to it. Neither slot is readable.
    Contradicted,
}

/// A single method call result - either success data or a method error.
#[derive(Debug)]
enum RawCallResult {
    /// Raw JSON bytes - deserialized lazily in Response::get().
    Success(Box<serde_json::value::RawValue>),
    Error(MethodError),
    /// An `error` answer whose body has no readable `type`. The call was
    /// answered, but what the server said cannot be read, so the read of
    /// this one slot fails as `ResultDecode` (a write's application is
    /// uncertain) while every other call in the batch stays readable: a
    /// send whose submission was created keeps that proof.
    MalformedError(serde_json::Error),
}

impl Response {
    /// Extract a typed response by its call handle.
    ///
    /// Compile-time safe: the handle's type parameter ensures the response
    /// is deserialized into the correct type.
    ///
    /// RFC 8620 s3.2 lets ONE method call produce SEVERAL responses under
    /// the same call id, but only the implicit ones its own arguments ask
    /// for ([`super::request::ImplicitSlot`]). The first read of a call id
    /// correlates every answer under it against the call's slots
    /// ([`judge`]); a group that answers the call itself more than once is
    /// `CallContradicted` for every read of it, sticky, so whichever answer
    /// the server happened to send first never decides the outcome. An
    /// Outlook user whose guarded write the server both refused and
    /// accepted expects it to reconcile, not a false "refused" that invites
    /// a duplicating retry, nor a false "saved".
    ///
    /// Each slot is read once; a consumed slot reads as `CallNotFound`.
    pub(crate) fn get<M: JmapMethod>(
        &mut self,
        handle: &CallHandle<M>,
    ) -> crate::Result<M::Response> {
        let context = handle.answer_context;
        let group = self.group(handle)?;
        if group.verdict == Verdict::Contradicted {
            return Err(crate::Error::CallContradicted {
                call_id: handle.call_id.clone(),
                context,
            });
        }
        let answer = group
            .explicit
            .take()
            .ok_or_else(|| crate::Error::CallNotFound(handle.call_id.clone()))?;
        extract::<M>(
            answer,
            &handle.call_id,
            context,
            handle.wire_account.as_deref(),
            &handle.account_id,
            &handle.method_refusals,
        )
    }

    /// Extract the implicit response the call's arguments asked for (RFC
    /// 8621's `Email/set` after an `EmailSubmission/set` with an
    /// `onSuccess*` action). It is held to the implicit call's own account
    /// and refusal history, and classified under the implicit method's own
    /// name. A handle that requested no implicit `M` has none to read.
    pub(crate) fn get_method<M: JmapMethod>(
        &mut self,
        handle: &CallHandle<impl JmapMethod>,
    ) -> crate::Result<M::Response> {
        let Some(slot) = handle
            .implicit
            .as_ref()
            .filter(|slot| slot.method == M::NAME)
        else {
            return Err(crate::Error::CallNotFound(handle.call_id.clone()));
        };
        let context = super::answer::AnswerContext {
            method: M::NAME,
            guarded: slot.guarded,
            write: !M::REPLAY_SAFE,
        };
        let group = self.group(handle)?;
        if group.verdict != Verdict::Clean {
            return Err(crate::Error::CallContradicted {
                call_id: handle.call_id.clone(),
                context,
            });
        }
        let answer = group
            .implicit
            .take()
            .ok_or_else(|| crate::Error::CallNotFound(handle.call_id.clone()))?;
        extract::<M>(
            answer,
            &handle.call_id,
            context,
            slot.wire_account.as_deref(),
            &slot.account_id,
            &handle.method_refusals,
        )
    }

    /// The correlated group for a handle's call id, built on first read.
    fn group(&mut self, handle: &CallHandle<impl JmapMethod>) -> crate::Result<&mut CallGroup> {
        let call_id = &handle.call_id;
        if !self.groups.contains_key(call_id) {
            let mut answers = Vec::new();
            let mut index = 0;
            while index < self.raw.len() {
                if &self.raw[index].2 == call_id {
                    let (name, result, _) = self.raw.remove(index);
                    answers.push((name, result));
                } else {
                    index += 1;
                }
            }
            if answers.is_empty() {
                return Err(crate::Error::CallNotFound(call_id.clone()));
            }
            let verdict = judge(
                &answers,
                handle.answer_context.method,
                handle.implicit.as_ref(),
            );
            let mut answers = answers.into_iter();
            let explicit = answers.next();
            let implicit = answers.next();
            self.groups.insert(
                call_id.clone(),
                CallGroup {
                    explicit,
                    implicit,
                    verdict,
                },
            );
        }
        Ok(self.groups.get_mut(call_id).expect("group inserted above"))
    }
}

/// Attribute every answer under one call id to the call's slots.
///
/// The first answer is the call's own; a lone wrong-named one stays readable
/// so extraction reports `UnexpectedMethodResponse`. A trailing answer is
/// judged by whether it could be a second answer to the call itself:
///
/// - Nothing is attributed after a refusal or a wrong-named first answer (a
///   refused call runs no implicit call, and a wrong name proves no explicit
///   success), so any trailing answer contradicts the call.
/// - A trailing success under the explicit name is a second answer.
/// - An anonymous `error` cannot name its slot. It is the implicit call's
///   only where it is the sole trailing answer of a declared slot and an
///   error that call can raise; otherwise it may be the explicit call's.
///   An unguarded implicit call cannot fail a state check, and an implicit
///   `/set` takes no `fromAccountId`, so those errors belong to the
///   explicit call. An `error` whose type cannot be read is never
///   plausible for the implicit slot: it may be any of those.
/// - A trailing success under any other name cannot be a second answer to
///   the explicit call, so it never spoils the explicit result: a send whose
///   submission succeeded keeps that proof. Under a declared slot, anything
///   but exactly one plausible answer leaves the implicit slot contradicted;
///   with no slot such an answer belongs to nothing and is not read.
fn judge(
    answers: &[Answer],
    explicit: &str,
    slot: Option<&super::request::ImplicitSlot>,
) -> Verdict {
    use super::error::MethodErrorType;
    let Some(((first_name, first), rest)) = answers.split_first() else {
        return Verdict::Clean;
    };
    if rest.is_empty() {
        return Verdict::Clean;
    }
    if !matches!(first, RawCallResult::Success(_)) || first_name != explicit {
        return Verdict::Contradicted;
    }
    let plausible_implicit_error = |error: &MethodError, slot: &super::request::ImplicitSlot| {
        !matches!(
            error.error_type(),
            MethodErrorType::FromAccountNotFound | MethodErrorType::FromAccountNotSupportedByMethod
        ) && (slot.guarded || !matches!(error.error_type(), MethodErrorType::StateMismatch))
    };
    let errors = rest
        .iter()
        .filter(|(_, result)| !matches!(result, RawCallResult::Success(_)))
        .count();
    if rest
        .iter()
        .any(|(name, result)| matches!(result, RawCallResult::Success(_)) && name == explicit)
    {
        return Verdict::Contradicted;
    }
    let Some(slot) = slot else {
        return if errors == 0 {
            Verdict::Clean
        } else {
            Verdict::Contradicted
        };
    };
    match rest {
        [(_, RawCallResult::Error(error))] if plausible_implicit_error(error, slot) => {
            Verdict::Clean
        }
        [(name, RawCallResult::Success(_))] if *name == slot.method => Verdict::Clean,
        _ if errors == 0 => Verdict::ImplicitContradicted,
        _ => Verdict::Contradicted,
    }
}

/// Read one attributed answer: method name, account echo, decode, and the
/// refusal history keyed by the answering call's own account.
fn extract<M: JmapMethod>(
    (method_name, result): Answer,
    call_id: &str,
    context: super::answer::AnswerContext,
    wire_account: Option<&str>,
    history_account: &str,
    refusals: &crate::client::MethodRefusals,
) -> crate::Result<M::Response> {
    let expected_method = context.method;
    let call_id = call_id.to_owned();
    match result {
        RawCallResult::Success(raw) => {
            if method_name != expected_method {
                return Err(crate::Error::UnexpectedMethodResponse {
                    call_id,
                    expected: expected_method,
                    actual: method_name,
                    write: context.write,
                });
            }
            check_account_echo::<M>(wire_account, &raw, &call_id, context)?;
            let mut response = serde_json::from_str(raw.get())
                .map_err(|source| crate::Error::ResultDecode { call_id, source })?;
            M::stamp_response(&mut response, context);
            refusals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&(history_account.to_owned(), expected_method));
            Ok(response)
        }
        RawCallResult::Error(mut error) => {
            if matches!(
                error.error_type(),
                super::error::MethodErrorType::UnknownMethod
            ) {
                // Outlook users expect one reconnect, then a clear refusal,
                // even when discovery keeps advertising the broken door.
                // Explicit and implicit responses share this one history.
                error.repeated_unknown_method = !refusals
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert((history_account.to_owned(), expected_method));
            }
            Err(error.into())
        }
        RawCallResult::MalformedError(source) => {
            Err(crate::Error::ResultDecode { call_id, source })
        }
    }
}

impl Response {
    pub(crate) fn session_state(&self) -> &SessionStateToken {
        &self.session_state
    }

    /// What `createdIds` says about `creation_id`.
    pub(crate) fn created_id(&self, creation_id: &str) -> CreatedId {
        self.created_ids
            .as_ref()
            .map_or(CreatedId::Absent, |ids| ids.entry(creation_id))
    }

    /// Build a `Response` from the already-split parts of an RFC 8887
    /// WebSocket `Response` frame.
    ///
    /// The WebSocket frame is not an HTTP response body: it carries the
    /// envelope fields alongside `@type` and `requestId`, so it cannot be
    /// deserialized straight into `Response`, and the frame's
    /// `sessionState` must be readable even when the method responses do
    /// not decode. An undecodable `error` body is not such a failure: it
    /// stays with its own call id, as on the HTTP door. This entry point takes `methodResponses` as the raw
    /// JSON slice the frame parse already captured and runs the SAME
    /// per-call split the envelope deserializer runs, so a response frame
    /// costs one pass over the array instead of a `serde_json::Value`
    /// rebuild followed by a second deserialization of it.
    pub(crate) fn from_frame_parts(
        method_responses: &serde_json::value::RawValue,
        created_ids: Option<CreatedIds>,
        session_state: SessionStateToken,
    ) -> Result<Self, serde_json::Error> {
        let calls: Vec<(String, Box<serde_json::value::RawValue>, String)> =
            serde_json::from_str(method_responses.get())?;

        Ok(Response {
            raw: split_call_results(calls),
            groups: HashMap::new(),
            session_state,
            created_ids,
        })
    }
}

/// Refuse a success answer that names a different account than the call put
/// on the wire.
///
/// Correlation by call id and method name cannot tell two accounts apart: a
/// server that answers a `ContactCard/get` sent to a colleague's account with
/// the user's own same-id card would otherwise have it qualified as the
/// colleague's and stamped with the colleague's version. Routing to several
/// accounts (shared mail, address books, calendars) makes that a live hazard,
/// so the echo is the evidence: a different or empty echo is always refused,
/// and an absent one is refused wherever the method's RFC requires it
/// ([`JmapMethod::ECHO_REQUIRED`]). The implicit response read through
/// [`Response::get_method`] is held to the explicit call's account; the one
/// in-crate implicit response (`Email/set` after `EmailSubmission/set`) runs
/// in that same account. A cross-account implicit answer (`/copy` with
/// `onSuccessDestroyOriginal` destroys in `fromAccountId`) would need its
/// own expectation; no caller reads one.
///
/// This protects what the crate hands back. The server has already executed
/// the batch, including any calls referencing this result.
fn check_account_echo<M: JmapMethod>(
    expected: Option<&str>,
    raw: &serde_json::value::RawValue,
    call_id: &str,
    context: super::answer::AnswerContext,
) -> crate::Result<()> {
    /// `Some` for any supplied value, `null` included, so an explicit null
    /// is a non-string echo rather than an omitted one.
    fn supplied<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<serde_json::Value>, D::Error> {
        serde_json::Value::deserialize(deserializer).map(Some)
    }
    #[derive(Deserialize)]
    struct Echo {
        #[serde(rename = "accountId", default, deserialize_with = "supplied")]
        account: Option<serde_json::Value>,
    }
    let Some(expected) = expected else {
        return Ok(());
    };
    let echo = serde_json::from_str::<Echo>(raw.get())
        .ok()
        .and_then(|echo| echo.account);
    let actual = match echo {
        Some(serde_json::Value::String(actual)) if actual == expected => return Ok(()),
        None if !M::ECHO_REQUIRED => return Ok(()),
        Some(serde_json::Value::String(actual)) => Some(actual),
        Some(other) => Some(other.to_string()),
        None => None,
    };
    Err(crate::Error::ResponseAccountMismatch {
        call_id: call_id.to_owned(),
        expected: expected.to_owned(),
        actual,
        write: context.write,
    })
}

/// Split raw `methodResponses` entries into success payloads and decoded
/// `MethodError`s. Shared by the HTTP envelope deserializer and the
/// WebSocket frame path so the two doors cannot drift. An undecodable error
/// body stays with its own call id ([`RawCallResult::MalformedError`]); it
/// never fails the envelope.
fn split_call_results(
    calls: Vec<(String, Box<serde_json::value::RawValue>, String)>,
) -> Vec<(String, RawCallResult, String)> {
    calls
        .into_iter()
        .map(|(method_name, data, call_id)| {
            let result = if method_name == "error" {
                serde_json::from_str::<MethodError>(data.get())
                    .map_or_else(RawCallResult::MalformedError, RawCallResult::Error)
            } else {
                RawCallResult::Success(data)
            };
            (method_name, result, call_id)
        })
        .collect()
}

impl<'de> Deserialize<'de> for Response {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawEnvelope {
            #[serde(rename = "methodResponses")]
            method_responses: Vec<(String, Box<serde_json::value::RawValue>, String)>,
            #[serde(rename = "createdIds")]
            created_ids: Option<Box<serde_json::value::RawValue>>,
            #[serde(rename = "sessionState")]
            session_state: SessionStateToken,
        }

        let envelope = RawEnvelope::deserialize(deserializer)?;
        let raw = split_call_results(envelope.method_responses);

        Ok(Response {
            raw,
            groups: HashMap::new(),
            session_state: envelope.session_state,
            created_ids: envelope.created_ids.map(CreatedIds::new),
        })
    }
}

#[cfg(test)]
mod wire_tests;
