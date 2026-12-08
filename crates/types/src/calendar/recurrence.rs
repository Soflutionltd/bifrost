//! Protocol-neutral RFC 5545 recurrence syntax. Provider projections own
//! expressibility and DTSTART-dependent checks, never the grammar.

use std::str::FromStr;

/// A weekday and optional ordinal in a BYDAY list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecurrenceDay {
    pub ordinal: Option<i8>,
    pub weekday: jiff::civil::Weekday,
}

/// UNTIL preserves DATE, floating DATE-TIME and UTC DATE-TIME distinctly.
/// Seconds may be 60: RFC 5545 permits a leap second even though provider
/// date-time libraries may not be able to express it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecurrenceUntil {
    Date(jiff::civil::Date),
    DateTime {
        date: jiff::civil::Date,
        hour: u8,
        minute: u8,
        second: u8,
        utc: bool,
    },
}

/// A syntactically valid rule, retaining part order and spelling for lossless
/// storage. Extension parts remain opaque; a provider must explicitly support
/// them before writing. Event-time-dependent validity belongs with DTSTART.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurrenceRule {
    text: String,
    parts: Vec<(String, String)>,
    until: Option<RecurrenceUntil>,
    days: Vec<RecurrenceDay>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid recurrence rule: {0}")]
pub struct RecurrenceRuleError(pub String);

fn invalid(message: impl Into<String>) -> RecurrenceRuleError {
    RecurrenceRuleError(message.into())
}

impl RecurrenceRule {
    pub fn as_str(&self) -> &str {
        &self.text
    }
    pub fn value(&self, name: &str) -> Option<&str> {
        self.parts
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
    pub fn parts(&self) -> impl Iterator<Item = (&str, &str)> {
        self.parts
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }
    pub fn until(&self) -> Option<RecurrenceUntil> {
        self.until
    }
    pub fn by_day(&self) -> &[RecurrenceDay] {
        &self.days
    }
    pub fn count(&self) -> Option<u32> {
        self.value("COUNT").and_then(|v| v.parse().ok())
    }
    pub fn interval(&self) -> u32 {
        self.value("INTERVAL")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1)
    }

    /// Whether this rule, anchored at `written` instead of `spelled`, is
    /// PROVEN to generate the same instants, where the two are one start's
    /// wall clocks on two fixed-offset clocks (so every occurrence moves by
    /// the same amount). `false` means unproven, not proven different.
    ///
    /// This is the check a writer runs before putting a zoneless offset start
    /// on the wire in UTC with the rule text unchanged. A rule expands on its
    /// start's wall clock, so `BYDAY=MO` from Monday `00:30+01:00`, written
    /// beside Sunday `23:30Z`, generates Mondays at `23:30Z`.
    ///
    /// The proof: with no part beyond `FREQ`, `INTERVAL`, `COUNT`, a UTC
    /// `UNTIL` and `WKST`, a sub-daily, daily or weekly rule advances in fixed
    /// units on either clock, and a monthly or yearly one keeps its day
    /// displacement only when both dates are in one month on days every month
    /// has (the 1st moved to the 31st of the month before, or Feb 29 to Feb
    /// 28, is not a constant shift). With other parts, a daily-or-longer rule
    /// whose start keeps its date keeps every candidate's date too (they all
    /// share the start's time of day), so date-level parts select the same
    /// days; time-level parts, `BYSETPOS`, `RSCALE`, `SKIP` and extensions are
    /// left unproven. A floating or DATE `UNTIL` names a different bound on
    /// each clock, so it is unproven.
    #[must_use]
    pub fn expands_alike_after_shift(
        &self,
        spelled: jiff::civil::DateTime,
        written: jiff::civil::DateTime,
    ) -> bool {
        if spelled == written {
            return true;
        }
        if !matches!(
            self.until,
            None | Some(RecurrenceUntil::DateTime { utc: true, .. })
        ) {
            return false;
        }
        let frequency = self.value("FREQ").unwrap_or_default().to_ascii_uppercase();
        let sub_daily = matches!(frequency.as_str(), "SECONDLY" | "MINUTELY" | "HOURLY");
        let same_date = spelled.date() == written.date();
        let selectors = self
            .parts
            .iter()
            .map(|(key, _)| key.as_str())
            .filter(|key| !matches!(*key, "FREQ" | "INTERVAL" | "COUNT" | "UNTIL" | "WKST"))
            .collect::<Vec<_>>();
        if !selectors.is_empty() {
            return !sub_daily
                && same_date
                && selectors.iter().all(|key| {
                    matches!(
                        *key,
                        "BYDAY" | "BYMONTHDAY" | "BYMONTH" | "BYYEARDAY" | "BYWEEKNO"
                    )
                });
        }
        if same_date || !matches!(frequency.as_str(), "MONTHLY" | "YEARLY") {
            return true;
        }
        spelled.month() == written.month() && spelled.day() <= 28 && written.day() <= 28
    }

    /// Whether a series starting at `start` (its wall clock on the series
    /// clock; `date_only` for an all-day start) is an occurrence of this
    /// rule's pattern: `Some(true)` synchronized, `Some(false)` proven not,
    /// `None` when this predicate cannot judge.
    ///
    /// RFC 5545 section 3.8.5.3 leaves the set of an RRULE whose DTSTART it
    /// does not generate undefined; RFC 8984 adds the start as an extra
    /// occurrence, Graph keeps only the pattern. Writers refuse a proven
    /// mismatch (see `reference/types/calendar.md`, "Recurrence syntax
    /// and observations").
    ///
    /// The start is period zero of its own rule, so `INTERVAL`, `COUNT` and
    /// `UNTIL` do not bear on it, and every remaining part is a constraint
    /// the start must meet on its own: `BYMONTH`, `BYMONTHDAY` (negative
    /// from the month end), `BYYEARDAY`, `BYDAY` (an ordinal counts within
    /// the month for `MONTHLY` or a `YEARLY` rule with `BYMONTH`, within the
    /// year otherwise) and the time parts. Unjudged: `BYSETPOS` (the period's
    /// candidates inherit DTSTART fields and zone resolution this civil
    /// predicate does not model), `BYWEEKNO`, `RSCALE`, `SKIP`, extensions, a
    /// time part beside a date-only start and a `BYSECOND` naming 60.
    #[must_use]
    pub fn admits_start(&self, start: jiff::civil::DateTime, date_only: bool) -> Option<bool> {
        fn listed(value: &str, matches: impl Fn(i32) -> bool) -> Option<bool> {
            let mut any = false;
            for item in value.split(',') {
                any |= matches(item.parse::<i32>().ok()?);
            }
            Some(any)
        }
        let frequency = self.value("FREQ")?.to_ascii_uppercase();
        let date = start.date();
        let month_scoped = frequency == "MONTHLY" || self.value("BYMONTH").is_some();
        let mut fits = true;
        for (key, value) in &self.parts {
            fits &= match key.as_str() {
                "FREQ" | "INTERVAL" | "COUNT" | "UNTIL" | "WKST" => true,
                "BYMONTH" => listed(value, |month| month == i32::from(date.month()))?,
                "BYMONTHDAY" => {
                    let day = i32::from(date.day());
                    let last = i32::from(date.days_in_month());
                    listed(value, |n| n == day || n == day - last - 1)?
                }
                "BYYEARDAY" => {
                    let day = i32::from(date.day_of_year());
                    let last = i32::from(date.days_in_year());
                    listed(value, |n| n == day || n == day - last - 1)?
                }
                "BYDAY" => {
                    let (index, length) = if month_scoped {
                        (i32::from(date.day()), i32::from(date.days_in_month()))
                    } else {
                        (
                            i32::from(date.day_of_year()),
                            i32::from(date.days_in_year()),
                        )
                    };
                    let forward = (index - 1) / 7 + 1;
                    let backward = -((length - index) / 7 + 1);
                    self.days.iter().any(|day| {
                        day.weekday == date.weekday()
                            && day.ordinal.is_none_or(|nth| {
                                let nth = i32::from(nth);
                                nth == forward || nth == backward
                            })
                    })
                }
                "BYHOUR" | "BYMINUTE" | "BYSECOND" if date_only => return None,
                "BYHOUR" => listed(value, |hour| hour == i32::from(start.hour()))?,
                "BYMINUTE" => listed(value, |minute| minute == i32::from(start.minute()))?,
                "BYSECOND" => {
                    if value.split(',').any(|second| second == "60") {
                        return None;
                    }
                    listed(value, |second| second == i32::from(start.second()))?
                }
                _ => return None,
            };
        }
        Some(fits)
    }
}

/// The RFC 5545 spelling of an `UNTIL` value (`20260520`,
/// `20260520T090000`, `20260520T080000Z`).
impl std::fmt::Display for RecurrenceUntil {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let date = |f: &mut std::fmt::Formatter<'_>, date: &jiff::civil::Date| {
            write!(f, "{:04}{:02}{:02}", date.year(), date.month(), date.day())
        };
        match self {
            Self::Date(value) => date(f, value),
            Self::DateTime {
                date: value,
                hour,
                minute,
                second,
                utc,
            } => {
                date(f, value)?;
                write!(f, "T{hour:02}{minute:02}{second:02}")?;
                if *utc {
                    f.write_str("Z")?;
                }
                Ok(())
            }
        }
    }
}

/// How a series' rule terminates: the operand of
/// [`RecurrenceEdit::End`](crate::RecurrenceEdit::End).
///
/// Opaque so that only a termination the shared RRULE grammar accepts can
/// exist: each constructor round-trips its value through the
/// [`RecurrenceRule`] parser, so a `COUNT` past `i32::MAX` or an `UNTIL` hour
/// of 99 cannot be built. Clock-dependent validity (a DATE cutoff on a timed
/// series, a floating cutoff beside a zoned start) is the provider's to judge
/// against the stored series.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecurrenceEnd(RecurrenceEndKind);

/// The termination a [`RecurrenceEnd`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecurrenceEndKind {
    /// No end: neither `COUNT` nor `UNTIL`.
    Never,
    /// `COUNT`: this many occurrences generated by the rule, counted from the
    /// series start.
    Count(u32),
    /// `UNTIL`: an inclusive cutoff.
    Until(RecurrenceUntil),
}

impl RecurrenceEnd {
    /// A rule with no end.
    #[must_use]
    pub fn never() -> Self {
        Self(RecurrenceEndKind::Never)
    }

    /// A rule ending after `count` occurrences; `1..=i32::MAX`, as RFC 5545's
    /// grammar and every provider here can carry.
    pub fn count(count: u32) -> Result<Self, RecurrenceRuleError> {
        Self::checked(RecurrenceEndKind::Count(count))
    }

    /// A rule ending at the inclusive cutoff `until`.
    pub fn until(until: RecurrenceUntil) -> Result<Self, RecurrenceRuleError> {
        Self::checked(RecurrenceEndKind::Until(until))
    }

    fn checked(kind: RecurrenceEndKind) -> Result<Self, RecurrenceRuleError> {
        let end = Self(kind);
        let rule: RecurrenceRule = match end.rule_part() {
            Some(part) => format!("FREQ=DAILY;{part}").parse()?,
            None => return Ok(end),
        };
        let parsed = match kind {
            RecurrenceEndKind::Count(count) => rule.count() == Some(count),
            RecurrenceEndKind::Until(until) => rule.until() == Some(until),
            RecurrenceEndKind::Never => true,
        };
        if !parsed {
            return Err(invalid("recurrence end does not survive the RRULE grammar"));
        }
        Ok(end)
    }

    /// What the end is.
    #[must_use]
    pub fn kind(&self) -> RecurrenceEndKind {
        self.0
    }

    /// The RRULE part spelling this end (`COUNT=4`, `UNTIL=20260520`), `None`
    /// for no end.
    #[must_use]
    pub fn rule_part(&self) -> Option<String> {
        match self.0 {
            RecurrenceEndKind::Never => None,
            RecurrenceEndKind::Count(count) => Some(format!("COUNT={count}")),
            RecurrenceEndKind::Until(until) => Some(format!("UNTIL={until}")),
        }
    }

    /// `rule` with its `COUNT` and `UNTIL` parts replaced by this end, every
    /// other part kept as spelled and in order, the result re-validated. The
    /// one text-level termination edit every provider with RRULE text shares.
    pub fn applied_to(&self, rule: &str) -> Result<RecurrenceRule, RecurrenceRuleError> {
        let mut parts = rule
            .split(';')
            .filter(|part| {
                part.split_once('=').is_none_or(|(key, _)| {
                    let key = key.trim();
                    !key.eq_ignore_ascii_case("COUNT") && !key.eq_ignore_ascii_case("UNTIL")
                })
            })
            .map(str::to_owned)
            .collect::<Vec<_>>();
        parts.extend(self.rule_part());
        parts.join(";").parse()
    }
}

impl std::fmt::Display for RecurrenceRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

fn weekday(value: &str) -> Option<jiff::civil::Weekday> {
    use jiff::civil::Weekday::*;
    Some(match value {
        "MO" => Monday,
        "TU" => Tuesday,
        "WE" => Wednesday,
        "TH" => Thursday,
        "FR" => Friday,
        "SA" => Saturday,
        "SU" => Sunday,
        _ => return None,
    })
}

fn integers(value: &str, min: i32, max: i32, nonzero: bool) -> bool {
    value.split(',').all(|v| {
        let digits = v.strip_prefix(['+', '-']).unwrap_or(v);
        let width = if max <= 99 {
            2
        } else if max <= 366 {
            3
        } else {
            usize::MAX
        };
        !digits.is_empty()
            && digits.len() <= width
            && (min < 0 || digits.len() == v.len())
            && digits.bytes().all(|b| b.is_ascii_digit())
            && v.parse::<i32>()
                .ok()
                .is_some_and(|n| (min..=max).contains(&n) && (!nonzero || n != 0))
    })
}

impl FromStr for RecurrenceUntil {
    type Err = RecurrenceRuleError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.to_ascii_uppercase();
        let bad = || invalid("UNTIL is not a DATE or DATE-TIME");
        let number = |start, end| {
            value
                .get(start..end)
                .filter(|v| v.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|v| v.parse::<i16>().ok())
        };
        let date = jiff::civil::Date::new(
            number(0, 4).ok_or_else(bad)?,
            i8::try_from(number(4, 6).ok_or_else(bad)?).map_err(|_| bad())?,
            i8::try_from(number(6, 8).ok_or_else(bad)?).map_err(|_| bad())?,
        )
        .map_err(|_| bad())?;
        if value.len() == 8 {
            return Ok(Self::Date(date));
        }
        if !matches!(value.len(), 15 | 16)
            || value.as_bytes().get(8) != Some(&b'T')
            || (value.len() == 16 && !value.ends_with('Z'))
        {
            return Err(bad());
        }
        let hour = number(9, 11)
            .filter(|n| (0..=23).contains(n))
            .ok_or_else(bad)?;
        let hour = u8::try_from(hour).map_err(|_| bad())?;
        let minute = number(11, 13)
            .filter(|n| (0..=59).contains(n))
            .ok_or_else(bad)?;
        let minute = u8::try_from(minute).map_err(|_| bad())?;
        let second = number(13, 15)
            .filter(|n| (0..=60).contains(n))
            .ok_or_else(bad)?;
        let second = u8::try_from(second).map_err(|_| bad())?;
        Ok(Self::DateTime {
            date,
            hour,
            minute,
            second,
            utc: value.len() == 16,
        })
    }
}

impl FromStr for RecurrenceRule {
    type Err = RecurrenceRuleError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut rule = Self {
            text: text.into(),
            parts: Vec::new(),
            until: None,
            days: Vec::new(),
        };
        let non_gregorian = text
            .split(';')
            .filter_map(|part| part.split_once('='))
            .any(|(key, _)| key.eq_ignore_ascii_case("RSCALE"));
        for part in text.split(';') {
            let (key, value) = part
                .split_once('=')
                .ok_or_else(|| invalid("part is not NAME=VALUE"))?;
            let key = key.to_ascii_uppercase();
            let upper = value.to_ascii_uppercase();
            if value.is_empty()
                || !value.is_ascii()
                || value
                    .bytes()
                    .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
            {
                return Err(invalid(format!("{key} has an invalid value")));
            }
            if rule.value(&key).is_some() {
                return Err(invalid(format!("repeated {key}")));
            }
            let valid = match key.as_str() {
                "FREQ" => [
                    "SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY",
                ]
                .contains(&upper.as_str()),
                "COUNT" | "INTERVAL" => {
                    integers(value, 1, i32::MAX, true)
                        && !value.contains(',')
                        && !value.starts_with(['+', '-'])
                }
                "UNTIL" => {
                    rule.until = Some(upper.parse()?);
                    true
                }
                "WKST" => weekday(&upper).is_some(),
                "BYSECOND" => integers(value, 0, 60, false),
                "BYMINUTE" => integers(value, 0, 59, false),
                "BYHOUR" => integers(value, 0, 23, false),
                "BYMONTHDAY" => integers(value, -31, 31, true),
                "BYYEARDAY" | "BYSETPOS" => integers(value, -366, 366, true),
                "BYWEEKNO" => integers(value, -53, 53, true),
                "BYMONTH" if non_gregorian => upper.split(',').all(|month| {
                    let month = month.strip_suffix('L').unwrap_or(month);
                    !month.starts_with(['+', '-']) && integers(month, 1, 99, true)
                }),
                "BYMONTH" => integers(value, 1, 12, true),
                "BYDAY" => {
                    for item in upper.split(',') {
                        let at = item
                            .len()
                            .checked_sub(2)
                            .ok_or_else(|| invalid("invalid BYDAY"))?;
                        let (ordinal, day) = item.split_at(at);
                        let day = weekday(day).ok_or_else(|| invalid("invalid BYDAY weekday"))?;
                        let ordinal = if ordinal.is_empty() {
                            None
                        } else {
                            if !integers(ordinal, -53, 53, true) {
                                return Err(invalid("invalid BYDAY ordinal"));
                            }
                            Some(
                                ordinal
                                    .parse::<i8>()
                                    .map_err(|_| invalid("invalid BYDAY ordinal"))?,
                            )
                        };
                        rule.days.push(RecurrenceDay {
                            ordinal,
                            weekday: day,
                        });
                    }
                    true
                }
                // RFC 7529 scale names are registry tokens. Whether a scale
                // exists and can be expanded is a provider expressibility check.
                "RSCALE" => upper
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                "SKIP" => ["OMIT", "BACKWARD", "FORWARD"].contains(&upper.as_str()),
                _ if key.starts_with("X-") => {
                    key.len() > 2 && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                }
                _ => false,
            };
            if !valid {
                return Err(invalid(format!("invalid {key}")));
            }
            rule.parts.push((key, value.into()));
        }
        let frequency = rule
            .value("FREQ")
            .ok_or_else(|| invalid("missing FREQ"))?
            .to_ascii_uppercase();
        if rule.count().is_some() && rule.until.is_some() {
            return Err(invalid("COUNT and UNTIL are mutually exclusive"));
        }
        if rule.days.iter().any(|d| d.ordinal.is_some())
            && (!matches!(frequency.as_str(), "MONTHLY" | "YEARLY")
                || (frequency == "YEARLY" && rule.value("BYWEEKNO").is_some()))
        {
            return Err(invalid(
                "ordinal BYDAY requires MONTHLY or YEARLY without BYWEEKNO",
            ));
        }
        for (part, invalid_frequency) in [
            ("BYWEEKNO", frequency != "YEARLY"),
            ("BYMONTHDAY", frequency == "WEEKLY"),
            (
                "BYYEARDAY",
                matches!(frequency.as_str(), "DAILY" | "WEEKLY" | "MONTHLY"),
            ),
        ] {
            if invalid_frequency && rule.value(part).is_some() {
                return Err(invalid(format!("{part} is invalid with FREQ={frequency}")));
            }
        }
        if rule.value("BYSETPOS").is_some()
            && !rule
                .parts
                .iter()
                .any(|(k, _)| k.starts_with("BY") && k != "BYSETPOS")
        {
            return Err(invalid("BYSETPOS requires another BY part"));
        }
        if rule.value("SKIP").is_some() && rule.value("RSCALE").is_none() {
            return Err(invalid("SKIP requires RSCALE"));
        }
        Ok(rule)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_fits_a_rule_only_when_its_pattern_generates_it() {
        let fit = |rule: &str, start: &str, date_only| {
            rule.parse::<RecurrenceRule>()
                .unwrap()
                .admits_start(start.parse().unwrap(), date_only)
        };
        // 2026-06-01 is a Monday, the first of its month, day 152.
        let monday = "2026-06-01T09:00:00";
        for (rule, expected) in [
            ("FREQ=WEEKLY", Some(true)),
            ("FREQ=WEEKLY;INTERVAL=2;COUNT=3;BYDAY=MO,WE", Some(true)),
            ("FREQ=WEEKLY;BYDAY=TU", Some(false)),
            ("FREQ=MONTHLY;BYDAY=1MO", Some(true)),
            ("FREQ=MONTHLY;BYDAY=-5MO", Some(true)),
            ("FREQ=MONTHLY;BYDAY=2MO", Some(false)),
            ("FREQ=MONTHLY;BYMONTHDAY=1", Some(true)),
            ("FREQ=MONTHLY;BYMONTHDAY=-30", Some(true)),
            ("FREQ=MONTHLY;BYMONTHDAY=-1", Some(false)),
            ("FREQ=YEARLY;BYMONTH=6;BYDAY=1MO", Some(true)),
            ("FREQ=YEARLY;BYDAY=22MO", Some(true)),
            ("FREQ=YEARLY;BYDAY=1MO", Some(false)),
            ("FREQ=YEARLY;BYMONTH=7", Some(false)),
            ("FREQ=YEARLY;BYYEARDAY=152", Some(true)),
            ("FREQ=DAILY;BYHOUR=9;BYMINUTE=0", Some(true)),
            ("FREQ=DAILY;BYHOUR=10", Some(false)),
            ("FREQ=MONTHLY;BYDAY=MO,TU;BYSETPOS=1", None),
            ("FREQ=YEARLY;BYWEEKNO=23", None),
            ("FREQ=DAILY;BYSECOND=0,60", None),
            ("FREQ=DAILY;X-NAME=1", None),
        ] {
            assert_eq!(fit(rule, monday, false), expected, "{rule}");
        }
        assert_eq!(
            fit("FREQ=DAILY;BYHOUR=0", "2026-06-01T00:00:00", true),
            None
        );
        assert_eq!(
            fit("FREQ=WEEKLY;BYDAY=MO", "2026-06-01T00:00:00", true),
            Some(true)
        );
    }

    #[test]
    fn a_recurrence_end_exists_only_where_the_grammar_holds_it() {
        assert_eq!(
            RecurrenceEnd::count(4).map(|end| end.rule_part()),
            Ok(Some("COUNT=4".into()))
        );
        assert!(RecurrenceEnd::count(0).is_err());
        assert!(RecurrenceEnd::count(2_147_483_648).is_err());
        assert!(RecurrenceEnd::count(2_147_483_647).is_ok());
        let date = jiff::civil::date(2026, 5, 20);
        let timed = |hour, utc| RecurrenceUntil::DateTime {
            date,
            hour,
            minute: 0,
            second: 0,
            utc,
        };
        assert_eq!(
            RecurrenceEnd::until(timed(8, true)).map(|end| end.rule_part()),
            Ok(Some("UNTIL=20260520T080000Z".into()))
        );
        assert_eq!(
            RecurrenceEnd::until(timed(8, false)).map(|end| end.rule_part()),
            Ok(Some("UNTIL=20260520T080000".into()))
        );
        assert!(RecurrenceEnd::until(timed(99, true)).is_err());
        assert_eq!(
            RecurrenceEnd::until(RecurrenceUntil::Date(date)).map(|end| end.rule_part()),
            Ok(Some("UNTIL=20260520".into()))
        );
        assert_eq!(RecurrenceEnd::never().rule_part(), None);
    }

    #[test]
    fn an_end_replaces_only_the_termination_of_a_rule() {
        let until = RecurrenceEnd::until(RecurrenceUntil::Date(jiff::civil::date(2026, 6, 30)))
            .expect("valid");
        let applied = until
            .applied_to("FREQ=WEEKLY;COUNT=10;BYDAY=MO,WE;X-NAME=keep")
            .expect("valid");
        assert_eq!(
            applied.as_str(),
            "FREQ=WEEKLY;BYDAY=MO,WE;X-NAME=keep;UNTIL=20260630"
        );
        let applied = RecurrenceEnd::never()
            .applied_to("FREQ=DAILY;UNTIL=20260101")
            .expect("valid");
        assert_eq!(applied.as_str(), "FREQ=DAILY");
        // A broken remaining pattern is not laundered by the end edit.
        assert!(until.applied_to("FREQ=FORTNIGHTLY;COUNT=2").is_err());
    }

    #[test]
    fn grammar_is_independent_of_provider_expressibility() {
        for value in [
            "FREQ=DAILY",
            "freq=weekly;byday=mo,we",
            "FREQ=DAILY;BYHOUR=9",
            "FREQ=MONTHLY;BYDAY=-1FR",
            "FREQ=YEARLY;BYWEEKNO=2;BYDAY=MO",
            "FREQ=YEARLY;RSCALE=HEBREW;BYMONTH=5L;SKIP=OMIT",
            "FREQ=DAILY;X-NAME=1",
        ] {
            assert!(value.parse::<RecurrenceRule>().is_ok(), "{value}");
        }
        for value in [
            "",
            "FREQ=DAILY;",
            "FREQ=DAILY;FREQ=WEEKLY",
            "FREQ=DAILY;COUNT=0",
            "FREQ=DAILY;INTERVAL=0",
            "FREQ=DAILY;COUNT=2;UNTIL=20260602",
            "FREQ=DAILY;BYDAY=1MO",
            "FREQ=WEEKLY;BYMONTHDAY=1",
            "FREQ=MONTHLY;BYYEARDAY=1",
            "FREQ=DAILY;BYWEEKNO=1",
            "FREQ=YEARLY;BYWEEKNO=1;BYDAY=1MO",
            "FREQ=MONTHLY;BYDAY=0MO",
            "FREQ=MONTHLY;BYDAY=54MO",
            "FREQ=DAILY;BYHOUR=24",
            "FREQ=DAILY;BYHOUR=+1",
            "FREQ=DAILY;BYMINUTE=60",
            "FREQ=DAILY;BYSECOND=61",
            "FREQ=DAILY;BYSETPOS=1",
            "FREQ=YEARLY;BYMONTH=13",
            "FREQ=DAILY;UNTIL=20260230",
            "FREQ=DAILY;WKST=XX",
            "FREQ=DAILY;UNKNOWN=1",
            "FREQ=DAILY;SKIP=OMIT",
        ] {
            assert!(value.parse::<RecurrenceRule>().is_err(), "{value}");
        }
    }

    #[test]
    fn typed_parts_preserve_the_original_rule() {
        let text = "FREQ=MONTHLY;BYDAY=-1FR;COUNT=3";
        let rule: RecurrenceRule = text.parse().unwrap();
        assert_eq!(rule.as_str(), text);
        assert_eq!(rule.count(), Some(3));
        assert_eq!(rule.interval(), 1);
        assert_eq!(
            rule.by_day(),
            &[RecurrenceDay {
                ordinal: Some(-1),
                weekday: jiff::civil::Weekday::Friday
            }]
        );
        assert!(matches!(
            "20260602".parse::<RecurrenceUntil>(),
            Ok(RecurrenceUntil::Date(_))
        ));
        assert!(matches!(
            "20260602T235960Z".parse::<RecurrenceUntil>(),
            Ok(RecurrenceUntil::DateTime {
                second: 60,
                utc: true,
                ..
            })
        ));
    }

    #[test]
    fn a_shifted_anchor_is_proven_alike_only_where_every_occurrence_moves_together() {
        let at = |text: &str| text.parse::<jiff::civil::DateTime>().unwrap();
        let alike = |rule: &str, spelled: &str, written: &str| {
            rule.parse::<RecurrenceRule>()
                .unwrap()
                .expands_alike_after_shift(at(spelled), at(written))
        };
        // Monday 00:30+01:00 written as Sunday 23:30Z.
        let (monday, sunday) = ("2026-06-01T00:30", "2026-05-31T23:30");
        assert!(!alike("FREQ=WEEKLY;BYDAY=MO", monday, sunday));
        assert!(alike("FREQ=WEEKLY;BYDAY=MO", monday, monday));
        assert!(alike(
            "FREQ=WEEKLY;INTERVAL=2;WKST=SU;COUNT=4",
            monday,
            sunday
        ));
        assert!(alike("FREQ=DAILY;UNTIL=20260701T000000Z", monday, sunday));
        assert!(!alike("FREQ=DAILY;UNTIL=20260701T000000", monday, sunday));
        assert!(!alike("FREQ=DAILY;UNTIL=20260701", monday, sunday));
        // 09:00+01:00 as 08:00Z keeps its date: date parts select the same
        // days, time parts do not.
        let (nine, eight) = ("2026-06-01T09:00", "2026-06-01T08:00");
        assert!(alike("FREQ=MONTHLY;BYDAY=1MO", nine, eight));
        assert!(alike("FREQ=YEARLY;BYMONTH=6;BYMONTHDAY=1", nine, eight));
        assert!(!alike("FREQ=DAILY;BYHOUR=9", nine, eight));
        assert!(!alike("FREQ=MONTHLY;BYDAY=MO;BYSETPOS=1", nine, eight));
        assert!(!alike("FREQ=HOURLY;BYDAY=MO", nine, eight));
        assert!(!alike("FREQ=DAILY;X-NAME=1", nine, eight));
        // Monthly and yearly without parts: only a shift inside one month on
        // days every month has.
        assert!(alike(
            "FREQ=MONTHLY",
            "2026-06-15T00:30",
            "2026-06-14T23:30"
        ));
        assert!(!alike(
            "FREQ=MONTHLY;COUNT=2",
            "2026-03-01T00:30",
            "2026-02-28T23:30"
        ));
        assert!(!alike(
            "FREQ=MONTHLY",
            "2026-05-31T00:30",
            "2026-05-30T23:30"
        ));
        assert!(!alike(
            "FREQ=YEARLY",
            "2028-02-29T00:30",
            "2028-02-28T23:30"
        ));
        assert!(alike("FREQ=HOURLY", monday, sunday));
    }

    #[test]
    fn raw_observations_survive_a_failed_parse() {
        let recurrence = crate::EventRecurrence {
            rrule: Some("FREQ=UNKNOWN".into()),
            ..Default::default()
        };
        assert!(recurrence.parsed_rule().is_err());
        assert_eq!(recurrence.rrule.as_deref(), Some("FREQ=UNKNOWN"));
    }
}
