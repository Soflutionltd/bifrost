//! RFC 8984 scalar values. Constructors validate before request assembly.

use serde::{Deserialize, Serialize};
use std::str::FromStr;

macro_rules! scalar {
    ($name:ident, $validate:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub(crate) struct $name(String);
        impl $name {
            pub(crate) fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl FromStr for $name {
            type Err = &'static str;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                $validate(value)
                    .then(|| Self(value.into()))
                    .ok_or(concat!("invalid ", stringify!($name)))
            }
        }
        impl TryFrom<String> for $name {
            type Error = &'static str;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                value.parse()
            }
        }
        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.0 == *other
            }
        }
    };
}

fn valid_local(value: &str) -> bool {
    let Some(base) = value.get(..19) else {
        return false;
    };
    let bytes = base.as_bytes();
    if ![(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')]
        .into_iter()
        .all(|(at, expected)| bytes[at] == expected)
        || bytes
            .iter()
            .enumerate()
            .any(|(at, b)| ![4, 7, 10, 13, 16].contains(&at) && !b.is_ascii_digit())
        || jiff::civil::DateTime::strptime("%Y-%m-%dT%H:%M:%S", base).is_err()
    {
        return false;
    }
    let fraction = &value[19..];
    fraction.is_empty()
        || fraction.strip_prefix('.').is_some_and(|digits| {
            !digits.is_empty() && digits.len() <= 9 && digits.bytes().all(|b| b.is_ascii_digit())
        })
}
fn valid_utc(value: &str) -> bool {
    value.strip_suffix('Z').is_some_and(valid_local)
}

scalar!(LocalDateTime, valid_local);
scalar!(UtcDateTime, valid_utc);
scalar!(Duration, valid_duration);

impl LocalDateTime {
    pub(crate) fn from_civil(value: jiff::civil::DateTime) -> Result<Self, &'static str> {
        value.to_string().parse()
    }
    pub(crate) fn civil(&self) -> jiff::civil::DateTime {
        self.0.parse().expect("validated LocalDateTime")
    }
}

/// Unsigned duration with ordered weeks, days and time units.
/// Seconds can carry up to nine fractional decimal places.
fn duration_nanos(days: u128, time: u128) -> Option<u128> {
    days.checked_mul(86_400_000_000_000)?.checked_add(time)
}

/// The two halves RFC 8984 section 1.4.6 keeps apart: whole nominal days
/// (weeks count seven) and the exact time part in nanoseconds.
fn duration_parts(value: &str, canonical: bool) -> Option<(u128, u128)> {
    let mut rest = value.strip_prefix('P')?;
    let mut days = 0_u128;
    let mut total = 0_u128;
    let mut in_time = false;
    let mut rank = 0;
    let mut fields = 0;
    let mut time_fields = 0;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('T') {
            if in_time {
                return None;
            }
            in_time = true;
            rest = after;
            if rest.is_empty() {
                return None;
            }
            continue;
        }
        let end = rest
            .bytes()
            .position(|byte| !byte.is_ascii_digit() && byte != b'.')?;
        if end == 0 {
            return None;
        }
        let number = &rest[..end];
        let unit = *rest.as_bytes().get(end)?;
        // Reject a non-ASCII unit before slicing past it.
        rest = rest.get(end + 1..)?;
        let (next, multiplier) = match (unit, in_time) {
            (b'W', false) | (b'D', false) => {
                if number.contains('.') {
                    return None;
                }
                let next = if unit == b'W' { 1 } else { 2 };
                if next <= rank {
                    return None;
                }
                rank = next;
                let count = number.parse::<u128>().ok()?;
                // RFC 8984 permits weeks followed by days and/or time.
                // Keep the calendar units together for zoned event ends.
                let nominal_days = count.checked_mul(if unit == b'W' { 7 } else { 1 })?;
                days = days.checked_add(nominal_days)?;
                fields += 1;
                continue;
            }
            (b'H', true) => (3, 3_600),
            (b'M', true) => (4, 60),
            (b'S', true) => (5, 1),
            _ => return None,
        };
        if next <= rank || (canonical && rank == 3 && unit == b'S') {
            return None;
        }
        rank = next;
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty()
            || (!fraction.is_empty() && unit != b'S')
            || (number.contains('.') && (fraction.is_empty() || fraction.len() > 9))
            || (canonical && fraction.ends_with('0'))
        {
            return None;
        }
        let mut nanos = whole
            .parse::<u128>()
            .ok()?
            .checked_mul(multiplier)?
            .checked_mul(1_000_000_000)?;
        if !fraction.is_empty() {
            nanos = nanos.checked_add(
                fraction
                    .parse::<u128>()
                    .ok()?
                    .checked_mul(10_u128.pow(9 - u32::try_from(fraction.len()).ok()?))?,
            )?;
        }
        total = total.checked_add(nanos)?;
        fields += 1;
        if in_time {
            time_fields += 1;
        }
    }
    (fields > 0 && (!in_time || time_fields > 0)).then_some((days, total))
}
fn valid_duration(value: &str) -> bool {
    duration_parts(value, true).is_some_and(|(days, time)| duration_nanos(days, time).is_some())
}

/// Calendar reads accept unambiguous legacy hour/second combinations and
/// trailing fractional zeros so an Outlook user can still see those events.
pub(crate) struct InboundDuration {
    days: u128,
    time: u128,
}

impl FromStr for InboundDuration {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (days, time) = duration_parts(value, false).ok_or("invalid Duration")?;
        duration_nanos(days, time).ok_or("invalid Duration")?;
        Ok(Self { days, time })
    }
}

impl InboundDuration {
    pub(crate) fn signed(&self) -> Option<jiff::SignedDuration> {
        signed_nanos(duration_nanos(self.days, self.time)?)
    }

    /// Nominal days (weeks as seven) and exact elapsed time, in application order.
    pub(crate) fn nominal_days_and_exact(&self) -> Option<(i64, jiff::SignedDuration)> {
        Some((i64::try_from(self.days).ok()?, signed_nanos(self.time)?))
    }

    #[cfg(test)]
    pub(crate) fn whole_seconds(&self) -> Option<u64> {
        u64::try_from(duration_nanos(self.days, self.time)? / 1_000_000_000).ok()
    }
}

fn signed_nanos(nanos: u128) -> Option<jiff::SignedDuration> {
    let seconds = i64::try_from(nanos / 1_000_000_000).ok()?;
    let fraction = i32::try_from(nanos % 1_000_000_000).ok()?;
    Some(jiff::SignedDuration::new(seconds, fraction))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn calendar_wire_duration_writes_require_canonical_time_fields() {
        for (legacy, canonical) in [
            ("PT1H1S", "PT1H0M1S"),
            ("P1DT1H1.10S", "P1DT1H0M1.1S"),
            ("PT1.0S", "PT1S"),
        ] {
            assert!(legacy.parse::<Duration>().is_err(), "{legacy}");
            assert!(canonical.parse::<Duration>().is_ok(), "{canonical}");
            let read = |value: &str| {
                value
                    .parse::<InboundDuration>()
                    .unwrap()
                    .nominal_days_and_exact()
            };
            assert_eq!(read(legacy), read(canonical));
        }
    }

    #[test]
    fn scalar_grammars_are_distinct() {
        assert!("2026-06-02T12:00:00.123".parse::<LocalDateTime>().is_ok());
        assert!("2026-06-02T12:00:00Z".parse::<LocalDateTime>().is_err());
        assert!("2026-06-02T12:00:00Z".parse::<UtcDateTime>().is_ok());
        assert!("2026-06-02T12:00:00".parse::<UtcDateTime>().is_err());
        for value in [
            "P", "PT", "PT1H2H", "PT1M1H", "P1W2W", "P1D1W", "P1W1D2D", "P1.5W", "PT1D", "P1DT",
            "PT.5S", "PT1.S",
        ] {
            assert!(value.parse::<Duration>().is_err(), "{value}");
        }
        for value in ["PT0S", "P1D", "P2W", "P1W1D", "P1WT1H", "P1W1DT2H3M4.123S"] {
            assert!(value.parse::<Duration>().is_ok(), "{value}");
        }
    }
}
