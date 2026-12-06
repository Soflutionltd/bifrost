use super::*;
use crate::EventId;
use crate::calendar::{
    CalendarId, CalendarProvenance, EventAvailability, EventRange, EventRecurrence, EventStatus,
    EventVisibility, RsvpStatus,
};
use crate::cursor::ProtocolKind;

fn time(value: &str) -> EventTime {
    EventTime::from_observed(value, None)
}

fn zone(name: &str) -> ViewerZone {
    ViewerZone::new(name).unwrap()
}

fn window(start: &str, end: &str, viewer: &str) -> RangeWindow {
    EventRange::new(
        CalendarId("cal".into()),
        time(start),
        time(end),
        zone(viewer),
    )
    .window()
    .unwrap()
}

fn at(value: &str) -> Timestamp {
    value.parse().unwrap()
}

fn wall(value: &str) -> DateTime {
    value.parse().unwrap()
}

fn event(start: &str, end: &str) -> CalendarEvent {
    CalendarEvent {
        id: EventId("one".into()),
        calendar_id: CalendarId("cal".into()),
        native_id: "one".into(),
        uid: None,
        version: None,
        provenance: CalendarProvenance {
            provider: ProtocolKind::CalDav,
            native: "one".into(),
            calendar_native: None,
        },
        title: None,
        description: None,
        location: None,
        start: time(start),
        end: Some(time(end)),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        self_response: RsvpStatus::Unknown,
        organizer: None,
        attendees: Vec::new(),
        reminders: Vec::new(),
        recurrence: EventRecurrence::default(),
        html_link: None,
        raw_ical: None,
    }
}

#[test]
fn floating_and_date_bounds_are_read_on_the_viewers_clock() {
    let oslo = window("2026-06-02T00:00:00", "2026-06-02T23:30:00", "Europe/Oslo");
    assert_eq!(oslo.start(), at("2026-06-01T22:00:00Z"));
    assert_eq!(oslo.end(), at("2026-06-02T21:30:00Z"));
    let days = window("2026-06-02", "2026-06-03", "Europe/Oslo");
    assert_eq!(days.start(), at("2026-06-01T22:00:00Z"));
    assert_eq!(days.end(), at("2026-06-02T22:00:00Z"));
    // A meeting at 00:30 Oslo is on the Oslo viewer's June 2, though UTC
    // still reads June 1.
    assert!(days.admits(&event("2026-06-01T22:30:00Z", "2026-06-01T23:00:00Z")));
    assert!(!days.admits(&event("2026-06-02T22:30:00Z", "2026-06-02T23:00:00Z")));
}

#[test]
fn all_day_rows_match_the_viewers_dates_by_label() {
    let days = window("2026-06-02", "2026-06-03", "Pacific/Kiritimati");
    assert_eq!(
        days.dates(),
        ("2026-06-02".parse().unwrap(), "2026-06-03".parse().unwrap())
    );
    assert!(days.admits(&event("2026-06-02", "2026-06-03")));
    assert!(days.admits(&event("2026-05-30", "2026-06-05")));
    assert!(!days.admits(&event("2026-06-01", "2026-06-02")));
    assert!(!days.admits(&event("2026-06-03", "2026-06-04")));
    // An instant window ending at midnight does not reach the next date.
    let afternoon = window("2026-06-02T12:00:00Z", "2026-06-03T00:00:00Z", "Etc/UTC");
    assert_eq!(
        afternoon.dates(),
        ("2026-06-02".parse().unwrap(), "2026-06-03".parse().unwrap())
    );
    assert!(!afternoon.admits(&event("2026-06-03", "2026-06-04")));
}

#[test]
fn bounds_nobody_can_place_are_refused() {
    let unresolved = EventRange::new(
        CalendarId("cal".into()),
        EventTime::from_observed("2026-06-02T00:00:00", Some("Not/AZone".into())),
        time("2026-06-03T00:00:00Z"),
        ViewerZone::utc(),
    );
    assert_eq!(
        unresolved.window(),
        Err(RangeWindowError::Unresolved { field: "start" })
    );
    let inverted = EventRange::new(
        CalendarId("cal".into()),
        time("2026-06-03T00:00:00Z"),
        time("2026-06-02T00:00:00Z"),
        ViewerZone::utc(),
    );
    assert_eq!(inverted.window(), Err(RangeWindowError::Inverted));
    let empty = EventRange::new(
        CalendarId("cal".into()),
        time("2026-06-02T00:00:00Z"),
        time("2026-06-02T00:00:00Z"),
        ViewerZone::utc(),
    );
    assert_eq!(empty.window(), Err(RangeWindowError::Inverted));
    assert!(ViewerZone::new("Not/AZone").is_err());
}

#[test]
fn a_skipped_date_is_a_day_request_with_no_timed_instant() {
    // Samoa crossed the date line at the end of 2011-12-29.
    let skipped = window("2011-12-30", "2011-12-31", "Pacific/Apia");
    assert_eq!(skipped.start(), skipped.end());
    assert!(skipped.admits(&event("2011-12-30", "2011-12-31")));
    assert!(!skipped.admits(&event("2011-12-31", "2012-01-01")));
    assert!(!skipped.admits(&event("2011-12-30T10:00:00Z", "2011-12-30T11:00:00Z")));
    let (lower, upper) = skipped.label_cover();
    assert!(lower < upper);
}

#[test]
fn the_label_cover_reaches_rows_across_a_fall_back_hour() {
    let new_york = zone("America/New_York");
    let range = |start: &str, end: &str| {
        EventRange::new(
            CalendarId("cal".into()),
            time(start),
            time(end),
            new_york.clone(),
        )
        .window()
        .unwrap()
    };
    // 01:45 to 01:50 EDT; a meeting from 01:40 EDT to 01:10 EST spans it,
    // and its end label 01:10 reads below the window's start label.
    let (lower, _) = range("2026-11-01T05:45:00Z", "2026-11-01T05:50:00Z").label_cover();
    assert!(lower < wall("2026-11-01T01:10:00"), "{lower}");
    // A window ending exactly at the transition (06:00Z, 01:00 EST) still
    // holds 01:40 EDT, which reads above 01:00.
    let (_, upper) = range("2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z").label_cover();
    assert!(upper > wall("2026-11-01T01:40:00"), "{upper}");
}

#[test]
fn the_label_cover_reaches_floating_labels_in_a_spring_forward_gap() {
    // 03:20 EDT; a floating end written 02:40 names 03:40 EDT.
    let window = EventRange::new(
        CalendarId("cal".into()),
        time("2026-03-08T07:20:00Z"),
        time("2026-03-08T07:50:00Z"),
        zone("America/New_York"),
    )
    .window()
    .unwrap();
    let (lower, _) = window.label_cover();
    assert!(lower < wall("2026-03-08T02:40:00"), "{lower}");
}

#[test]
fn the_label_cover_is_strict_at_the_start_and_covers_requested_dates() {
    let (lower, upper) =
        window("2026-06-02T09:00:00Z", "2026-06-02T10:00:00Z", "Etc/UTC").label_cover();
    assert_eq!(lower, wall("2026-06-02T08:59:59"));
    assert_eq!(upper, wall("2026-06-02T10:00:00"));
    let (lower, upper) = window("2026-06-02", "2026-06-03", "Europe/Oslo").label_cover();
    assert_eq!(lower, wall("2026-06-01T23:59:59"));
    assert_eq!(upper, wall("2026-06-03T00:00:00"));
}
