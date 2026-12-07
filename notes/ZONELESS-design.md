# ZONELESS design: a fixed-offset zone instead of the UTC refusal

Chain design for the todo item "A zoneless offset start's rule is refused
wherever UTC changes its meaning". Settled in spar session
01a25114-4d9f-7ac0-ab71-188177e605e3 (codex, profile review).

## Rulings

- A zoneless explicit-offset start (`00:30+01:00`, no zone) with a rule is a
  well-defined schedule on that fixed-offset clock (`SeriesClock::of_start`).
  It is not missing information. A real source: a copied legacy CalDAV
  `DTSTART:20260601T003000+0100` series, refused today on create.
- Keep the existing UTC encoding wherever it succeeds today
  (`rule_survives_rekey` proves the rule alike). Those writes stay
  byte-identical, so no existing read-back changes.
- Only a start the operation genuinely writes, whose rule fails the UTC proof,
  takes the fallback: the start goes on a fixed-offset zone. Start, recurrence
  keys, `UNTIL` and end all consume that one decision.
- An echo keeps the stored basis. Deciding the clock from the current rule on
  every patch is wrong: an echo of a stored Sunday-`Z` start beside
  `BYDAY=SU` must not flip to a fixed zone, and an echo of a stored fixed-zone
  start spelled as its offset must not flip to UTC when the rule is cleared or
  replaced. CalDAV `start_is_echo` now treats a stored start under a zone of
  one constant offset as echoed by the same wall clock and instant on that
  same offset (link 1, landed).
- Names: `Etc/GMT-N` (sign inverted; offsets -12:00 to +14:00, whole hours),
  verified to resolve to the constant offset. CalDAV also emits the single
  STANDARD definition (TZOFFSETFROM = TZOFFSETTO) and checks the resource for
  a conflicting definition of that name before reusing it; a fractional or
  colliding offset gets a resource-local name allocated against both existing
  definitions and TZID references. JMAP fractional offsets keep the refusal.
- The read-back then carries a named zone the caller did not send. Accepted:
  the alternative was no event. Record it in reference/types.md, caldav.md
  and jmap.md.
- End: CalDAV keeps an explicit `DTEND` on its own clock (UTC or its TZID),
  preserving its instant. JMAP resolves the end on its own stated clock, then
  encodes the duration from the start; a generated start zone never becomes
  the interpretation of a previously unanchored end.
- `UNTIL`: CalDAV needs UTC beside a TZID start, so a local `UNTIL` that failed
  the proof is converted or refused; JMAP renders a supplied UTC cutoff in the
  selected zone.
- Out of scope: general BY-part rewriting across midnight; broader zone support.

## Link plan

Rule for every link: the first link that writes the new representation must
also handle an ordinary save of that representation.

1. Done (this commit): CalDAV fixed-zone echo in `start_is_echo`, test
   `a_fixed_zone_start_is_echoed_by_its_offset_spelling`. Independently
   useful for existing resources on fixed zones. Small.
2. CalDAV fallback on create and patch together (`wire_clock`,
   `push_recurrence_on`, `push_vtimezones`, the kept-rule guard in
   `patch_to_ical`). Install the generated definition before `master_unmoved`
   and `check_written_bounds` evaluate the result (today `define_written_zones`
   runs last and would see unresolved -> resolved as a move). Lifecycle test:
   create, read-back, offset echo, recurrence clear, plus a fractional offset
   with a resource-local name. Shared helper in bifrost-types: fixed offset to
   a verified `Etc/GMT-N` name. Medium-large.
3. JMAP fallback on create and update together (`wire_time_zone`,
   `rule_on_written_clock`). Split `stored_rule_off_clock`'s UTC-equivalence
   decision from its retained-data guard (kept `until`, undecodable rule).
   Keep real-move guards; test offset echo, clear, and a genuine move with a
   retained exclusion or cutoff. Update `RULE_OFF_CLOCK` texts. Medium-large.
4. Green agent: reference docs (types.md "Recurrence date keys", caldav.md,
   jmap.md), cold review, full `brokkr check` loop, delete this document,
   close the todo entry, commit.
