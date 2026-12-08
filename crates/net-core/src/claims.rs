//! Claims-challenge parsing for Bearer `WWW-Authenticate` refusals.
//!
//! A resource that wants a token with more claims (Microsoft Conditional
//! Access authentication-context step-up, Continuous Access Evaluation)
//! answers with a Bearer challenge whose `error` is `insufficient_claims` and
//! whose `claims` parameter is the base64 of the claims request the sign-in
//! must make. The value is decoded here so every account crate hands the
//! consumer the same text.

use base64::Engine as _;
use bifrost_types::{ClaimsChallenge, ClaimsDefect};
use http::HeaderMap;
use http::header::WWW_AUTHENTICATE;

/// Largest encoded `claims` value decoded. Real challenges are a few hundred
/// bytes; the bound stops a hostile header from sizing an allocation.
pub const MAX_ENCODED_CLAIMS: usize = 8 * 1024;

/// The claims challenge the response's `WWW-Authenticate` fields carry, or
/// `None` when no Bearer challenge has `error="insufficient_claims"`.
///
/// Every field and every Bearer challenge in it is read, and `error` and
/// `claims` count only within the same challenge. Challenges that agree on
/// one decoded value yield it; challenges that disagree yield
/// [`ClaimsDefect::Conflicting`], since nothing says which applies.
#[must_use]
pub fn claims_challenge(headers: &HeaderMap) -> Option<ClaimsChallenge> {
    let mut found: Option<Result<String, ClaimsDefect>> = None;
    for field in headers
        .get_all(WWW_AUTHENTICATE)
        .iter()
        .filter_map(|value| value.to_str().ok())
    {
        for challenge in bearer_challenges(field) {
            if !challenge.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("error")
                    && value.eq_ignore_ascii_case("insufficient_claims")
            }) {
                continue;
            }
            let mut values = challenge
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("claims"))
                .map(|(_, value)| value);
            let this = match (values.next(), values.next()) {
                (None, _) => Err(ClaimsDefect::Missing),
                (Some(_), Some(_)) => Err(ClaimsDefect::Conflicting),
                (Some(value), None) => decode(value),
            };
            found = Some(match found {
                None => this,
                Some(previous) if previous == this => previous,
                Some(_) => Err(ClaimsDefect::Conflicting),
            });
        }
    }
    found.map(|claims| match claims {
        Ok(claims) => ClaimsChallenge::new(claims),
        Err(defect) => ClaimsChallenge::defective(defect),
    })
}

fn decode(value: &str) -> Result<String, ClaimsDefect> {
    let value = value.trim();
    if value.is_empty() {
        return Err(ClaimsDefect::Missing);
    }
    if value.len() > MAX_ENCODED_CLAIMS {
        return Err(ClaimsDefect::TooLarge);
    }
    // Microsoft sends standard base64; the URL-safe alphabet and missing
    // padding are tolerated so a proxy re-encoding cannot strand the user.
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(value)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(value))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(value))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(value))
        .map_err(|_| ClaimsDefect::Undecodable)?;
    String::from_utf8(bytes).map_err(|_| ClaimsDefect::Undecodable)
}

/// The parameters of each Bearer challenge in one header field, in order.
fn bearer_challenges(field: &str) -> Vec<Vec<(String, String)>> {
    let mut challenges = Vec::new();
    let mut current: Option<Vec<(String, String)>> = None;
    for item in split_challenge_items(field) {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        // An item opens a new challenge when its first word is not itself
        // `name=`: `Bearer realm="x"` or a bare `Basic`.
        let param = match item.split_once([' ', '\t']) {
            // `name = value` (whitespace is allowed around `=`) is a param.
            Some((head, rest)) if !head.contains('=') && !rest.trim_start().starts_with('=') => {
                challenges.extend(current.take());
                current = head.eq_ignore_ascii_case("bearer").then(Vec::new);
                rest.trim_start()
            }
            None if !item.contains('=') => {
                challenges.extend(current.take());
                current = item.eq_ignore_ascii_case("bearer").then(Vec::new);
                continue;
            }
            _ => item,
        };
        if let Some(params) = current.as_mut()
            && let Some((name, value)) = param.split_once('=')
        {
            params.push((name.trim().to_owned(), unquote(value.trim())));
        }
    }
    challenges.extend(current);
    challenges
}

/// Split a header field on the commas that are not inside a quoted string.
fn split_challenge_items(field: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (i, c) in field.char_indices() {
        if escaped {
            escaped = false;
        } else if quoted && c == '\\' {
            escaped = true;
        } else if c == '"' {
            quoted = !quoted;
        } else if c == ',' && !quoted {
            items.push(&field[start..i]);
            start = i + 1;
        }
    }
    items.push(&field[start..]);
    items
}

fn unquote(value: &str) -> String {
    let Some(inner) = value
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    else {
        return value.to_string();
    };
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;

    // {"access_token":{"acrs":{"essential":true,"value":"c1"}}}
    const ACRS: &str =
        "eyJhY2Nlc3NfdG9rZW4iOnsiYWNycyI6eyJlc3NlbnRpYWwiOnRydWUsInZhbHVlIjoiYzEifX19";
    const ACRS_JSON: &str = r#"{"access_token":{"acrs":{"essential":true,"value":"c1"}}}"#;

    fn headers(fields: &[&str]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for field in fields {
            map.append(WWW_AUTHENTICATE, HeaderValue::from_str(field).unwrap());
        }
        map
    }

    fn parse(fields: &[&str]) -> Option<Result<String, ClaimsDefect>> {
        claims_challenge(&headers(fields)).map(|c| c.claims().map(str::to_owned))
    }

    #[test]
    fn decodes_the_claims_of_an_insufficient_claims_bearer_challenge() {
        let field = format!(
            r#"Bearer realm="", authorization_uri="https://login.microsoftonline.com/common/oauth2/authorize", error="insufficient_claims", claims="{ACRS}""#
        );
        assert_eq!(parse(&[&field]), Some(Ok(ACRS_JSON.to_owned())));
    }

    #[test]
    fn no_challenge_without_insufficient_claims() {
        assert_eq!(parse(&[r#"Bearer error="invalid_token""#]), None);
        assert_eq!(parse(&[]), None);
    }

    #[test]
    fn error_and_claims_must_share_one_bearer_challenge() {
        // The error belongs to another scheme.
        let field = format!(r#"Basic error="insufficient_claims", Bearer claims="{ACRS}""#);
        assert_eq!(parse(&[&field]), None);
        // The claims belong to another challenge than the error.
        let field = format!(r#"Bearer error="insufficient_claims", Basic claims="{ACRS}""#);
        assert_eq!(parse(&[&field]), Some(Err(ClaimsDefect::Missing)));
    }

    #[test]
    fn defects_are_named() {
        assert_eq!(
            parse(&[r#"Bearer error="insufficient_claims", claims="%%%""#]),
            Some(Err(ClaimsDefect::Undecodable))
        );
        let huge = format!(
            r#"Bearer error="insufficient_claims", claims="{}""#,
            "A".repeat(MAX_ENCODED_CLAIMS + 4)
        );
        assert_eq!(parse(&[&huge]), Some(Err(ClaimsDefect::TooLarge)));
    }

    #[test]
    fn agreeing_challenges_yield_the_value_and_disagreeing_ones_conflict() {
        let one = format!(r#"Bearer error="insufficient_claims", claims="{ACRS}""#);
        assert_eq!(parse(&[&one, &one]), Some(Ok(ACRS_JSON.to_owned())));
        let other = r#"Bearer error="insufficient_claims", claims="e30=""#;
        assert_eq!(parse(&[&one, other]), Some(Err(ClaimsDefect::Conflicting)));
    }
}
