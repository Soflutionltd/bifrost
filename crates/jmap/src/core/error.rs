use std::fmt::Display;

use serde::Deserialize;

// types: protocol-specific RFC 7807 body kept so JMAP error mapping can inspect type and limit.
#[derive(Deserialize)]
#[non_exhaustive]
pub(crate) struct ProblemDetails {
    #[serde(rename = "type")]
    #[serde(default = "default_problem_type")]
    p_type: ProblemType,
    status: Option<u32>,
    title: Option<String>,
    detail: Option<String>,
    limit: Option<String>,
    // HTTP-side RFC 7807 bodies never populate this (snake_case with no
    // rename, and JMAP problem bodies do not carry it anyway); only the
    // WebSocket RequestError constructor fills it in.
    request_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub(crate) enum JMAPError {
    #[serde(rename = "urn:ietf:params:jmap:error:unknownCapability")]
    UnknownCapability,
    #[serde(rename = "urn:ietf:params:jmap:error:notJSON")]
    NotJSON,
    #[serde(rename = "urn:ietf:params:jmap:error:notRequest")]
    NotRequest,
    #[serde(rename = "urn:ietf:params:jmap:error:limit")]
    Limit,
}

#[derive(Deserialize)]
#[serde(untagged)]
#[non_exhaustive]
pub(crate) enum ProblemType {
    JMAP(JMAPError),
    Other(String),
}

fn default_problem_type() -> ProblemType {
    // RFC 7807 §3.1 assigns `about:blank` when the member is absent.
    ProblemType::Other("about:blank".to_string())
}

#[derive(PartialEq, Eq)]
#[non_exhaustive]
pub(crate) struct MethodError {
    pub(crate) repeated_unknown_method: bool,
    p_type: MethodErrorType,
    /// RFC 8620 s3.6.2: the server's own explanation of the failure.
    /// Retained for protocol interpretation, never diagnostic export.
    description: Option<String>,
    /// The per-error `limit` name some errors carry (`requestTooLarge`,
    /// `tooManyChanges` name the limit that was hit).
    limit: Option<String>,
}

/// The `type` is the evidence: it decides which slot an anonymous error
/// answers and whether a refused write may have landed (`serverPartialFail`
/// may have). So it must come from exactly one string member of a JSON
/// object. A positional array, a missing or non-string `type`, or a repeated
/// `type` key (where key order would pick the classification) does not
/// decode. `description` and `limit` are ancillary: a wrong-typed value
/// reads as absent rather than costing the readable type.
impl<'de> Deserialize<'de> for MethodError {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// Captured raw, so a value the decoder could not materialize (a
        /// number out of `f64` range, say) is skipped like any other
        /// non-string rather than failing the readable type beside it.
        fn ancillary<'de, A: serde::de::MapAccess<'de>>(
            map: &mut A,
        ) -> Result<Option<String>, A::Error> {
            let raw = map.next_value::<Box<serde_json::value::RawValue>>()?;
            Ok(serde_json::from_str::<String>(raw.get()).ok())
        }
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = MethodError;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JMAP method error object")
            }
            fn visit_map<A>(self, mut map: A) -> Result<MethodError, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                use serde::de::Error as _;
                let mut p_type = None;
                let mut description = None;
                let mut limit = None;
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "type" => {
                            if p_type.is_some() {
                                return Err(A::Error::duplicate_field("type"));
                            }
                            p_type = Some(map.next_value::<MethodErrorType>()?);
                        }
                        "description" => description = ancillary(&mut map)?,
                        "limit" => limit = ancillary(&mut map)?,
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(MethodError {
                    repeated_unknown_method: false,
                    p_type: p_type.ok_or_else(|| A::Error::missing_field("type"))?,
                    description,
                    limit,
                })
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

#[derive(PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum MethodErrorType {
    ServerUnavailable,
    ServerFail,
    ServerPartialFail,
    UnknownMethod,
    InvalidArguments,
    InvalidResultReference,
    Forbidden,
    AccountNotFound,
    AccountNotSupportedByMethod,
    AccountReadOnly,
    RequestTooLarge,
    CannotCalculateChanges,
    StateMismatch,
    AlreadyExists,
    FromAccountNotFound,
    FromAccountNotSupportedByMethod,
    AnchorNotFound,
    UnsupportedSort,
    UnsupportedFilter,
    TooManyChanges,
    /// Catch-all for unrecognized method-error type strings. Carries
    /// the wire-supplied identifier so the JMAP conversion can map it
    /// to `WireCause::Jmap(JmapMethod::Unknown { code })` without
    /// inventing placeholder values. Serde's `#[serde(other)]` would
    /// discard the string, so this variant uses a hand-rolled
    /// `Deserialize` impl.
    Other(String),
}

impl<'de> serde::Deserialize<'de> for MethodErrorType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Ok(match value.as_str() {
            "serverUnavailable" => Self::ServerUnavailable,
            "serverFail" => Self::ServerFail,
            "serverPartialFail" => Self::ServerPartialFail,
            "unknownMethod" => Self::UnknownMethod,
            "invalidArguments" => Self::InvalidArguments,
            "invalidResultReference" => Self::InvalidResultReference,
            "forbidden" => Self::Forbidden,
            "accountNotFound" => Self::AccountNotFound,
            "accountNotSupportedByMethod" => Self::AccountNotSupportedByMethod,
            "accountReadOnly" => Self::AccountReadOnly,
            "requestTooLarge" => Self::RequestTooLarge,
            "cannotCalculateChanges" => Self::CannotCalculateChanges,
            "stateMismatch" => Self::StateMismatch,
            "alreadyExists" => Self::AlreadyExists,
            "fromAccountNotFound" => Self::FromAccountNotFound,
            "fromAccountNotSupportedByMethod" => Self::FromAccountNotSupportedByMethod,
            "anchorNotFound" => Self::AnchorNotFound,
            "unsupportedSort" => Self::UnsupportedSort,
            "unsupportedFilter" => Self::UnsupportedFilter,
            "tooManyChanges" => Self::TooManyChanges,
            _ => Self::Other(value),
        })
    }
}

impl ProblemDetails {
    /// Whether this document is an RFC 8620 s3.6.1 request-level refusal
    /// answering an HTTP `wire_status`: a recognized JMAP type (a `limit`
    /// naming its limit), a 4xx on the wire, and no body `status` that
    /// disagrees with it. Such a refusal means the server rejected the whole
    /// request before processing any method. A generic or `about:blank`
    /// document, or one contradicting its own response, proves nothing.
    pub(crate) fn is_request_refusal(&self, wire_status: u16) -> bool {
        let recognized = match &self.p_type {
            ProblemType::JMAP(JMAPError::Limit) => self.limit.is_some(),
            ProblemType::JMAP(_) => true,
            ProblemType::Other(_) => false,
        };
        recognized
            && (400..500).contains(&wire_status)
            && self
                .status
                .is_none_or(|status| status == u32::from(wire_status))
    }

    pub(crate) fn new(
        p_type: ProblemType,
        status: Option<u32>,
        title: Option<String>,
        detail: Option<String>,
        limit: Option<String>,
        request_id: Option<String>,
    ) -> Self {
        ProblemDetails {
            p_type,
            status,
            title,
            detail,
            limit,
            request_id,
        }
    }

    pub(crate) fn error(&self) -> &ProblemType {
        &self.p_type
    }

    pub(crate) fn status(&self) -> Option<u32> {
        self.status
    }

    pub(crate) fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    pub(crate) fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }

    pub(crate) fn limit(&self) -> Option<&str> {
        self.limit.as_deref()
    }

    pub(crate) fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }
}

impl MethodError {
    pub(crate) fn error_type(&self) -> &MethodErrorType {
        &self.p_type
    }

    pub(crate) fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    pub(crate) fn limit(&self) -> Option<&str> {
        self.limit.as_deref()
    }
}

impl Display for MethodError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.p_type {
            MethodErrorType::ServerUnavailable => write!(f, "Server unavailable"),
            MethodErrorType::ServerFail => write!(f, "Server fail"),
            MethodErrorType::ServerPartialFail => write!(f, "Server partial fail"),
            MethodErrorType::UnknownMethod => write!(f, "Unknown method"),
            MethodErrorType::InvalidArguments => write!(f, "Invalid arguments"),
            MethodErrorType::InvalidResultReference => write!(f, "Invalid result reference"),
            MethodErrorType::Forbidden => write!(f, "Forbidden"),
            MethodErrorType::AccountNotFound => write!(f, "Account not found"),
            MethodErrorType::AccountNotSupportedByMethod => {
                write!(f, "Account not supported by method")
            }
            MethodErrorType::AccountReadOnly => write!(f, "Account read only"),
            MethodErrorType::RequestTooLarge => write!(f, "Request too large"),
            MethodErrorType::CannotCalculateChanges => write!(f, "Cannot calculate changes"),
            MethodErrorType::StateMismatch => write!(f, "State mismatch"),
            MethodErrorType::AlreadyExists => write!(f, "Already exists"),
            MethodErrorType::FromAccountNotFound => write!(f, "From account not found"),
            MethodErrorType::FromAccountNotSupportedByMethod => {
                write!(f, "From account not supported by method")
            }
            MethodErrorType::AnchorNotFound => write!(f, "Anchor not found"),
            MethodErrorType::UnsupportedSort => write!(f, "Unsupported sort"),
            MethodErrorType::UnsupportedFilter => write!(f, "Unsupported filter"),
            MethodErrorType::TooManyChanges => write!(f, "Too many changes"),
            MethodErrorType::Other(_) => write!(f, "Other"),
        }
    }
}

impl Display for ProblemDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.p_type {
            ProblemType::JMAP(err) => match err {
                JMAPError::UnknownCapability => write!(f, "Unknown capability")?,
                JMAPError::NotJSON => write!(f, "Not JSON")?,
                JMAPError::NotRequest => write!(f, "Not request")?,
                JMAPError::Limit => write!(f, "Limit")?,
            },
            ProblemType::Other(_) => f.write_str("Other problem")?,
        }

        if let Some(status) = self.status {
            write!(f, " (status {status})")?;
        }

        Ok(())
    }
}

// Wire descriptions and unknown identifiers can echo credentials. Keep raw
// accessors for classification while formatting only structural evidence.
impl std::fmt::Debug for ProblemDetails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProblemDetails")
            .field("type", &self.p_type)
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for ProblemType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::JMAP(kind) => std::fmt::Debug::fmt(kind, f),
            Self::Other(_) => f.write_str("Other"),
        }
    }
}
impl std::fmt::Debug for MethodError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Debug for MethodErrorType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Unknown wire identifiers remain private.
        f.write_str(match self {
            Self::ServerUnavailable => "ServerUnavailable",
            Self::ServerFail => "ServerFail",
            Self::ServerPartialFail => "ServerPartialFail",
            Self::UnknownMethod => "UnknownMethod",
            Self::InvalidArguments => "InvalidArguments",
            Self::InvalidResultReference => "InvalidResultReference",
            Self::Forbidden => "Forbidden",
            Self::AccountNotFound => "AccountNotFound",
            Self::AccountNotSupportedByMethod => "AccountNotSupportedByMethod",
            Self::AccountReadOnly => "AccountReadOnly",
            Self::RequestTooLarge => "RequestTooLarge",
            Self::CannotCalculateChanges => "CannotCalculateChanges",
            Self::StateMismatch => "StateMismatch",
            Self::AlreadyExists => "AlreadyExists",
            Self::FromAccountNotFound => "FromAccountNotFound",
            Self::FromAccountNotSupportedByMethod => "FromAccountNotSupportedByMethod",
            Self::AnchorNotFound => "AnchorNotFound",
            Self::UnsupportedSort => "UnsupportedSort",
            Self::UnsupportedFilter => "UnsupportedFilter",
            Self::TooManyChanges => "TooManyChanges",
            Self::Other(_) => "Other",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{ProblemDetails, ProblemType};

    #[test]
    fn a_problem_without_type_defaults_to_about_blank_and_keeps_its_text() {
        let problem: ProblemDetails = serde_json::from_value(serde_json::json!({
            "status": 429,
            "title": "Slow down",
            "detail": "The account is over its request limit"
        }))
        .expect("RFC 7807 permits an omitted type");

        assert!(matches!(
            problem.error(),
            ProblemType::Other(value) if value == "about:blank"
        ));
        assert_eq!(problem.status(), Some(429));
        assert_eq!(problem.title(), Some("Slow down"));
        assert_eq!(
            problem.detail(),
            Some("The account is over its request limit")
        );
    }
}

#[cfg(test)]
mod safe_format_tests {
    use super::*;

    #[test]
    fn problem_and_method_formatting_withhold_raw_fields() {
        let marker = "password=echoed-credential";
        let problem = ProblemDetails::new(
            ProblemType::Other(marker.into()),
            Some(400),
            Some(marker.into()),
            Some(marker.into()),
            Some(marker.into()),
            Some(marker.into()),
        );
        assert!(!format!("{problem:?} {problem}").contains(marker));
        let method = MethodError {
            repeated_unknown_method: false,
            p_type: MethodErrorType::Other(marker.into()),
            description: Some(marker.into()),
            limit: Some(marker.into()),
        };
        assert!(!format!("{method:?} {method} {:?}", method.error_type()).contains(marker));
    }
}
