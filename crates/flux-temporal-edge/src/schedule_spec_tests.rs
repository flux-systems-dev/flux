//! Cases taken from Temporal's own `calendar_test.go` and `spec_test.go`, so the port is held
//! to the behaviour of the code it was ported from.

#![allow(deprecated)] // `exclude_calendar` is deprecated in the API and still accepted.

use super::*;

fn utc(y: i16, mo: i8, d: i8, h: i8, mi: i8, s: i8) -> i64 {
    TimeZone::UTC
        .to_timestamp(jiff::civil::date(y, mo, d).at(h, mi, s, 0))
        .unwrap()
        .as_second()
}

/// A wall-clock time that exists exactly once in `tz`.
fn at(tz: &TimeZone, y: i16, mo: i8, d: i8, h: i8, mi: i8, s: i8) -> i64 {
    tz.to_ambiguous_timestamp(jiff::civil::date(y, mo, d).at(h, mi, s, 0))
        .unambiguous()
        .unwrap()
        .as_second()
}

fn calendar(cal: CalendarSpec, tz: TimeZone) -> CompiledCalendar {
    let structured = parse_calendar_to_structured(&cal).unwrap();
    validate_structured_calendar(&structured).unwrap();
    CompiledCalendar::new(&structured, tz)
}

fn range(start: i32, end: i32, step: i32) -> Range {
    Range { start, end, step }
}

fn seconds(s: i64) -> PbDuration {
    PbDuration {
        seconds: s,
        nanos: 0,
    }
}

fn interval(every_s: i64, phase_s: i64) -> IntervalSpec {
    IntervalSpec {
        interval: Some(seconds(every_s)),
        phase: (phase_s != 0).then(|| seconds(phase_s)),
    }
}

fn stamp(unix: i64) -> PbTimestamp {
    PbTimestamp {
        seconds: unix,
        nanos: 0,
    }
}

/// Follows `get_next_time` from `start`, feeding each result back in, as the scheduler does.
fn nominal_sequence(spec: &ScheduleSpec, start_ms: i64, count: usize) -> Vec<i64> {
    let compiled = CompiledSpec::new(spec).unwrap();
    let mut out = Vec::new();
    let mut after = start_ms;
    while out.len() < count {
        let Some(next) = compiled.get_next_time("", after).unwrap() else {
            break;
        };
        out.push(next.nominal_ms / 1_000);
        after = next.next_ms;
    }
    out
}

#[test]
fn calendar_matches_only_when_every_field_matches() {
    let pacific = lookup_iana_timezone("US/Pacific").unwrap();

    // The default calendar is midnight, once a day.
    let cc = calendar(CalendarSpec::default(), TimeZone::UTC);
    assert!(cc.matches(utc(2022, 3, 17, 0, 0, 0)));
    assert!(!cc.matches(utc(2022, 3, 18, 5, 15, 0)));
    assert!(!cc.matches(at(&pacific, 2022, 3, 17, 0, 0, 0)));
    assert!(cc.matches(at(&pacific, 2022, 3, 17, 17, 0, 0)));

    let cc = calendar(
        CalendarSpec {
            second: "55".into(),
            minute: "55".into(),
            hour: "5".into(),
            day_of_week: "wed-thurs".into(),
            day_of_month: "2/2".into(),
            ..Default::default()
        },
        pacific.clone(),
    );
    assert!(!cc.matches(at(&pacific, 2022, 3, 9, 5, 55, 55)));
    assert!(cc.matches(at(&pacific, 2022, 3, 10, 5, 55, 55)));
    assert!(!cc.matches(at(&pacific, 2022, 3, 14, 5, 55, 55)));
    assert!(cc.matches(at(&pacific, 2022, 3, 16, 5, 55, 55)));
    // The offset changes between 10 and 16 March.
    assert!(cc.matches(utc(2022, 3, 10, 13, 55, 55)));
    assert!(!cc.matches(utc(2022, 3, 16, 13, 55, 55)));
    assert!(cc.matches(utc(2022, 3, 16, 12, 55, 55)));
}

#[test]
fn sunday_may_be_written_as_zero_or_seven() {
    let sunday = utc(2022, 3, 6, 0, 0, 0);
    let saturday = utc(2022, 3, 5, 0, 0, 0);
    let monday = utc(2022, 3, 7, 0, 0, 0);
    let dow = |text: &str| {
        calendar(
            CalendarSpec {
                day_of_week: text.into(),
                ..Default::default()
            },
            TimeZone::UTC,
        )
    };
    for text in [
        "0", "7", "sun", "*", "0-3", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7",
    ] {
        assert!(dow(text).matches(sunday), "{text}");
    }
    for text in ["*", "5-7", "6-7", "2/4", "2-7/4"] {
        assert!(dow(text).matches(saturday), "{text}");
    }
    for text in [
        "0", "7", "sun", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7",
    ] {
        assert!(!dow(text).matches(monday), "{text}");
    }
}

#[test]
fn cron_strings_compile_to_temporals_structured_calendars() {
    let parsed = parse_cron_string("5,9 */2 * * *").unwrap();
    assert_eq!(
        parsed.calendar.unwrap(),
        StructuredCalendarSpec {
            second: vec![range(0, 0, 0)],
            minute: vec![range(5, 0, 0), range(9, 0, 0)],
            hour: vec![range(0, 23, 2)],
            day_of_month: vec![range(1, 31, 0)],
            month: vec![range(1, 12, 0)],
            day_of_week: vec![range(0, 6, 0)],
            ..Default::default()
        }
    );
    assert!(parsed.interval.is_none());
    assert_eq!(parsed.tz_name, "");

    let err = parse_cron_string("0 1 2 3 4 1999").err().unwrap();
    assert!(err.contains("Year is not in range"), "{err}");

    let parsed =
        parse_cron_string("CRON_TZ=US/Pacific 55 55,57 5 2/2 * wed-thurs *  # explanation")
            .unwrap();
    assert_eq!(
        parsed.calendar.unwrap(),
        StructuredCalendarSpec {
            second: vec![range(55, 0, 0)],
            minute: vec![range(55, 0, 0), range(57, 0, 0)],
            hour: vec![range(5, 0, 0)],
            day_of_month: vec![range(2, 31, 2)],
            month: vec![range(1, 12, 0)],
            day_of_week: vec![range(3, 4, 0)],
            comment: "explanation".into(),
            ..Default::default()
        }
    );
    assert_eq!(parsed.tz_name, "US/Pacific");

    let parsed = parse_cron_string("@monthly").unwrap();
    assert_eq!(parsed.calendar.unwrap().day_of_month, vec![range(1, 0, 0)]);

    let parsed = parse_cron_string("@every 5d").unwrap();
    assert!(parsed.calendar.is_none());
    assert_eq!(parsed.interval.unwrap(), interval(5 * 86_400, 0));

    let parsed = parse_cron_string("@every 5h/45m").unwrap();
    assert_eq!(parsed.interval.unwrap(), interval(5 * 3_600, 45 * 60));
}

#[test]
fn range_parsing_follows_temporals_rules_and_messages() {
    let ok = |text: &str, min: i64, max: i64, mode: ParseMode| {
        make_range(text, "Test", "", min, max, mode).unwrap()
    };
    let err = |text: &str, min: i64, max: i64, mode: ParseMode| {
        make_range(text, "Test", "", min, max, mode).err().unwrap()
    };
    assert_eq!(ok("13", 0, 59, ParseMode::Int), vec![range(13, 0, 0)]);
    assert_eq!(
        err("133", 0, 59, ParseMode::Int),
        "Test is not in range [0-59]"
    );
    assert_eq!(ok("Sept", 1, 12, ParseMode::Month), vec![range(9, 0, 0)]);
    assert!(err("13,18,44,", 0, 59, ParseMode::Int).contains("Test is not in range"));
    assert_eq!(ok("13-18", 0, 59, ParseMode::Int), vec![range(13, 18, 0)]);
    assert!(err("18-13", 0, 59, ParseMode::Int).contains("End is before Start"));
    assert_eq!(ok("*", 5, 9, ParseMode::Int), vec![range(5, 9, 0)]);
    assert_eq!(ok("*/3", 5, 9, ParseMode::Int), vec![range(5, 9, 3)]);
    assert_eq!(ok("2/3", 0, 10, ParseMode::Int), vec![range(2, 10, 3)]);
    assert!(err("2/3/5", 0, 10, ParseMode::Int).contains("too many slashes"));
    assert_eq!(
        ok("2-6/4,7-8", 0, 10, ParseMode::Int),
        vec![range(2, 6, 4), range(7, 8, 0)]
    );
    assert_eq!(ok("mon-Friday", 0, 7, ParseMode::Dow), vec![range(1, 5, 0)]);
    assert!(err("Fri-Tues", 0, 7, ParseMode::Dow).contains("End is before Start"));
    assert!(err("1-5-7", 0, 7, ParseMode::Dow).contains("too many dashes"));
    assert!(err("monday-", 0, 7, ParseMode::Dow).contains("End is before Start"));
    assert_eq!(err("5/", 0, 59, ParseMode::Int), "Test missing step value");
    assert_eq!(err("5/0", 0, 59, ParseMode::Int), "Test has invalid Step");
    assert_eq!(
        err("5/x", 0, 59, ParseMode::Int),
        "strconv.Atoi: parsing \"x\": invalid syntax"
    );
    // 3-7 needs a range of its own for Sunday; 1-7 does not.
    assert_eq!(
        ok("3-7", 0, 7, ParseMode::Dow),
        vec![range(0, 0, 0), range(3, 6, 0)]
    );
    assert_eq!(ok("1-7", 0, 7, ParseMode::Dow), vec![range(1, 6, 0)]);
    assert!(ok("*", 2000, 2100, ParseMode::Year).is_empty());
}

#[test]
fn durations_parse_as_in_go_with_a_day_unit() {
    const SECOND: i64 = 1_000_000_000;
    assert_eq!(parse_duration_with_days("90m").unwrap(), 5_400 * SECOND);
    assert_eq!(parse_duration_with_days("1h30m").unwrap(), 5_400 * SECOND);
    assert_eq!(parse_duration_with_days("1.5h").unwrap(), 5_400 * SECOND);
    assert_eq!(parse_duration_with_days("5d").unwrap(), 5 * 86_400 * SECOND);
    assert_eq!(
        parse_duration_with_days("1d12h").unwrap(),
        36 * 3_600 * SECOND
    );
    assert_eq!(parse_duration_with_days("250ms").unwrap(), SECOND / 4);
    assert_eq!(
        parse_duration_with_days("tuesday").err().unwrap(),
        "time: invalid duration \"tuesday\""
    );
    assert_eq!(
        parse_duration_with_days("10").err().unwrap(),
        "time: missing unit in duration \"10\""
    );
    assert_eq!(
        parse_duration_with_days("10x").err().unwrap(),
        "time: unknown unit \"x\" in duration \"10x\""
    );
}

#[test]
fn next_walks_seconds_minutes_hours_and_days() {
    let pacific = lookup_iana_timezone("US/Pacific").unwrap();
    let cc = calendar(
        CalendarSpec {
            second: "55".into(),
            minute: "55".into(),
            hour: "5".into(),
            day_of_week: "wed-thurs".into(),
            day_of_month: "2/2".into(),
            ..Default::default()
        },
        pacific.clone(),
    );
    let first = at(&pacific, 2022, 3, 2, 5, 55, 55);
    assert_eq!(cc.next(at(&pacific, 2022, 3, 2, 5, 55, 33)), Some(first));
    assert_eq!(cc.next(at(&pacific, 2022, 3, 2, 5, 33, 33)), Some(first));
    assert_eq!(cc.next(at(&pacific, 2022, 3, 2, 3, 33, 33)), Some(first));
    assert_eq!(cc.next(at(&pacific, 2022, 3, 1, 1, 11, 11)), Some(first));
    // From an exact match the result is the following one.
    let second = at(&pacific, 2022, 3, 10, 5, 55, 55);
    assert_eq!(cc.next(first), Some(second));
    assert_eq!(cc.next(second), Some(at(&pacific, 2022, 3, 16, 5, 55, 55)));
}

#[test]
fn a_skipped_wall_clock_time_resolves_one_hour_earlier_as_in_go() {
    let pacific = lookup_iana_timezone("US/Pacific").unwrap();
    assert_eq!(
        go_date(&pacific, 2022, 3, 13, 2, 33, 33),
        go_date(&pacific, 2022, 3, 13, 1, 33, 33)
    );
    assert_eq!(
        go_date(&pacific, 2022, 3, 13, 1, 33, 33),
        at(&pacific, 2022, 3, 13, 1, 33, 33)
    );
}

/// Every second between one expected time and the next must lead to the next.
fn check_cron_sequence(cron: &str, start: i64, expected: &[i64]) {
    let parsed = parse_cron_string(cron).unwrap();
    let tz = load_timezone(&parsed.tz_name).unwrap();
    let cc = CompiledCalendar::new(&parsed.calendar.unwrap(), tz);
    let mut from = start;
    for &want in expected {
        assert_eq!(cc.next(from), Some(want), "from {from}");
        for ts in from..want {
            assert_eq!(cc.next(ts), Some(want), "failed on {ts}");
        }
        from = want;
    }
}

#[test]
fn daylight_saving_skips_a_missing_time_and_repeats_a_doubled_one() {
    let pacific = lookup_iana_timezone("US/Pacific").unwrap();

    // Spring forward: 13 March 2022 has no 02:33:33.
    check_cron_sequence(
        "CRON_TZ=US/Pacific 33 33 2 * * * *",
        at(&pacific, 2022, 3, 11, 20, 0, 0),
        &[
            at(&pacific, 2022, 3, 12, 2, 33, 33),
            at(&pacific, 2022, 3, 14, 2, 33, 33),
        ],
    );

    // Fall back: 7 November 2021 has 01:33:33 and 01:44:33 twice.
    let first_133 = pacific
        .to_ambiguous_timestamp(jiff::civil::date(2021, 11, 7).at(1, 33, 33, 0))
        .earlier()
        .unwrap()
        .as_second();
    let first_144 = pacific
        .to_ambiguous_timestamp(jiff::civil::date(2021, 11, 7).at(1, 44, 33, 0))
        .earlier()
        .unwrap()
        .as_second();
    check_cron_sequence(
        "CRON_TZ=US/Pacific 33 33,44 1 * * * *",
        at(&pacific, 2021, 11, 7, 0, 15, 15),
        &[
            first_133,
            first_144,
            first_133 + 3_600,
            first_144 + 3_600,
            at(&pacific, 2021, 11, 8, 1, 33, 33),
        ],
    );
}

#[test]
fn starting_in_a_repeated_hour_does_not_leak_into_the_result() {
    let london = lookup_iana_timezone("Europe/London").unwrap();
    let cc = calendar(
        CalendarSpec {
            second: "0".into(),
            minute: "1".into(),
            hour: "0".into(),
            day_of_month: "2".into(),
            month: "Jan".into(),
            day_of_week: "Sun".into(),
            ..Default::default()
        },
        london.clone(),
    );
    let want = Some(at(&london, 2005, 1, 2, 0, 1, 0));
    assert_eq!(cc.next(at(&london, 2004, 1, 1, 0, 0, 5)), want);
    let in_repeated_hour = london
        .to_ambiguous_timestamp(jiff::civil::date(2004, 10, 31).at(1, 7, 3, 0))
        .earlier()
        .unwrap()
        .as_second();
    assert_eq!(cc.next(in_repeated_hour), want);
}

#[test]
fn intervals_are_aligned_to_the_epoch_plus_phase() {
    let spec = ScheduleSpec {
        interval: vec![interval(90 * 60, 5 * 60 + 44)],
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&spec, utc(2022, 3, 23, 12, 53, 2) * 1_000 + 9, 3),
        vec![
            utc(2022, 3, 23, 13, 35, 44),
            utc(2022, 3, 23, 15, 5, 44),
            utc(2022, 3, 23, 16, 35, 44),
        ]
    );
}

#[test]
fn calendars_cron_strings_and_intervals_are_a_union() {
    let spec = ScheduleSpec {
        calendar: vec![CalendarSpec {
            hour: "5,7".into(),
            minute: "23".into(),
            ..Default::default()
        }],
        cron_string: vec!["55 11,13 * * *".into()],
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&spec, utc(2022, 3, 23, 3, 0, 0) * 1_000, 5),
        vec![
            utc(2022, 3, 23, 5, 23, 0),
            utc(2022, 3, 23, 7, 23, 0),
            utc(2022, 3, 23, 11, 55, 0),
            utc(2022, 3, 23, 13, 55, 0),
            utc(2022, 3, 24, 5, 23, 0),
        ]
    );

    let mixed = ScheduleSpec {
        calendar: vec![CalendarSpec {
            hour: "11,13".into(),
            minute: "55".into(),
            ..Default::default()
        }],
        interval: vec![interval(90 * 60, 7 * 60)],
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&mixed, utc(2022, 3, 23, 10, 0, 0) * 1_000, 4),
        vec![
            utc(2022, 3, 23, 10, 37, 0),
            utc(2022, 3, 23, 11, 55, 0),
            utc(2022, 3, 23, 12, 7, 0),
            utc(2022, 3, 23, 13, 37, 0),
        ]
    );
}

#[test]
fn excluded_times_are_skipped() {
    let spec = ScheduleSpec {
        interval: vec![interval(90 * 60, 0)],
        exclude_calendar: vec![CalendarSpec {
            hour: "12-14".into(),
            minute: "*".into(),
            second: "*".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&spec, utc(2022, 3, 23, 8, 0, 0) * 1_000, 4),
        vec![
            utc(2022, 3, 23, 9, 0, 0),
            utc(2022, 3, 23, 10, 30, 0),
            utc(2022, 3, 23, 15, 0, 0),
            utc(2022, 3, 23, 16, 30, 0),
        ]
    );
}

#[test]
fn a_spec_that_excludes_everything_ends_or_hits_the_compute_limit() {
    let weekly = CompiledSpec::new(&ScheduleSpec {
        interval: vec![interval(7 * 86_400, 0)],
        exclude_calendar: vec![CalendarSpec {
            second: "*".into(),
            minute: "*".into(),
            hour: "*".into(),
            ..Default::default()
        }],
        ..Default::default()
    })
    .unwrap();
    // About 4,000 weeks to the last calendar year: the search runs out of time, not budget.
    assert_eq!(
        weekly.get_next_time("", utc(2022, 3, 23, 12, 53, 2) * 1_000),
        Ok(None)
    );

    let every_second = CompiledSpec::new(&ScheduleSpec {
        calendar: vec![CalendarSpec {
            second: "*".into(),
            minute: "*".into(),
            hour: "*".into(),
            ..Default::default()
        }],
        exclude_calendar: vec![CalendarSpec {
            second: "*".into(),
            minute: "*".into(),
            hour: "*".into(),
            ..Default::default()
        }],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        every_second.get_next_time("", utc(2022, 3, 23, 12, 0, 0) * 1_000),
        Err(ComputeLimitExceeded)
    );
}

#[test]
fn start_time_and_end_time_bound_the_sequence() {
    let started = ScheduleSpec {
        interval: vec![interval(90 * 60, 0)],
        start_time: Some(stamp(utc(2022, 3, 23, 12, 0, 0))),
        ..Default::default()
    };
    // The first second of the range may itself match.
    assert_eq!(
        nominal_sequence(&started, utc(2022, 3, 23, 8, 0, 0) * 1_000, 3),
        vec![
            utc(2022, 3, 23, 12, 0, 0),
            utc(2022, 3, 23, 13, 30, 0),
            utc(2022, 3, 23, 15, 0, 0),
        ]
    );

    let ended = ScheduleSpec {
        interval: vec![interval(90 * 60, 0)],
        end_time: Some(stamp(utc(2022, 3, 23, 14, 0, 0))),
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&ended, utc(2022, 3, 23, 11, 0, 0) * 1_000, 10),
        vec![utc(2022, 3, 23, 12, 0, 0), utc(2022, 3, 23, 13, 30, 0)]
    );

    // An end time that is itself a match is included.
    let ended_on_a_match = ScheduleSpec {
        interval: vec![interval(3_600, 0)],
        end_time: Some(stamp(utc(2022, 3, 23, 13, 0, 0))),
        ..Default::default()
    };
    assert_eq!(
        nominal_sequence(&ended_on_a_match, utc(2022, 3, 23, 11, 0, 0) * 1_000, 10),
        vec![utc(2022, 3, 23, 12, 0, 0), utc(2022, 3, 23, 13, 0, 0)]
    );
}

#[test]
fn jitter_is_deterministic_bounded_and_seeded() {
    let spec = ScheduleSpec {
        interval: vec![interval(90 * 60, 0)],
        jitter: Some(seconds(86_400)),
        ..Default::default()
    };
    let compiled = CompiledSpec::new(&spec).unwrap();
    let mut after = utc(2022, 3, 23, 11, 0, 0) * 1_000;
    let mut offsets = Vec::new();
    for _ in 0..50 {
        let next = compiled.get_next_time("seed", after).unwrap().unwrap();
        let offset = next.next_ms - next.nominal_ms;
        // A day of jitter is capped at the distance to the following nominal time.
        assert!((0..90 * 60 * 1_000).contains(&offset), "{offset}");
        assert_eq!(compiled.get_next_time("seed", after).unwrap(), Some(next));
        offsets.push(offset);
        after = next.next_ms;
    }
    assert!(offsets.iter().any(|o| *o != offsets[0]));

    let at_noon = utc(2022, 3, 23, 11, 0, 0) * 1_000;
    let one = compiled.get_next_time("seed-1", at_noon).unwrap().unwrap();
    let two = compiled.get_next_time("seed-2", at_noon).unwrap().unwrap();
    assert_eq!(one.nominal_ms, two.nominal_ms);
    assert_ne!(one.next_ms, two.next_ms);

    let negative = CompiledSpec::new(&ScheduleSpec {
        interval: vec![interval(60, 0)],
        jitter: Some(seconds(-1)),
        ..Default::default()
    })
    .unwrap();
    let next = negative.get_next_time("seed", at_noon).unwrap().unwrap();
    assert_eq!(next.next_ms, next.nominal_ms);
}

#[test]
fn the_canonical_form_drops_strings_and_is_its_own_canonical_form() {
    let spec = ScheduleSpec {
        cron_string: vec![
            "CRON_TZ=Europe/Berlin 0 12 * * *".into(),
            "@every 90m".into(),
        ],
        calendar: vec![CalendarSpec {
            hour: "8-18/2".into(),
            ..Default::default()
        }],
        exclude_calendar: vec![CalendarSpec {
            day_of_month: "5".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let err = canonicalize_spec(&spec).err().unwrap();
    // `@every` carries no time zone, so it disagrees with a string that names one.
    assert_eq!(err, "conflicting timezone names");

    let spec = ScheduleSpec {
        cron_string: vec!["CRON_TZ=Europe/Berlin 0 12 * * *".into()],
        ..spec
    };
    let canonical = canonicalize_spec(&spec).unwrap();
    assert!(canonical.cron_string.is_empty());
    assert!(canonical.calendar.is_empty());
    assert!(canonical.exclude_calendar.is_empty());
    assert_eq!(canonical.structured_calendar.len(), 2);
    assert_eq!(canonical.exclude_structured_calendar.len(), 1);
    assert_eq!(canonical.timezone_name, "Europe/Berlin");
    assert_eq!(canonicalize_spec(&canonical).unwrap(), canonical);

    let mut described = canonical.clone();
    clean_spec(&mut described);
    assert_eq!(described.structured_calendar[0].hour, vec![range(8, 18, 2)]);
    assert_eq!(
        described.structured_calendar[0].second,
        vec![range(0, 0, 1)]
    );
    assert_eq!(
        described.structured_calendar[1].hour,
        vec![range(12, 12, 1)]
    );
}

#[test]
fn invalid_specs_are_refused_with_temporals_messages() {
    let message = |spec: ScheduleSpec| compile_request_spec(&spec).err().unwrap();
    let cron = |text: &str| ScheduleSpec {
        cron_string: vec![text.into()],
        ..Default::default()
    };
    assert_eq!(
        message(cron("0 0 ? * *")),
        "Invalid schedule spec: DayOfMonth is not in range [1-31]"
    );
    assert_eq!(
        message(cron("0 12 * *")),
        "Invalid schedule spec: CronString does not have 5-7 fields"
    );
    assert_eq!(
        message(cron("CRON_TZ=Mars/Olympus_Mons 0 12 * * *")),
        "Invalid schedule spec: unknown time zone Mars/Olympus_Mons"
    );
    assert_eq!(
        message(cron("TZ=UTC")),
        "Invalid schedule spec: CronString has time zone but missing fields"
    );
    assert_eq!(
        message(cron("@every")),
        "Invalid schedule spec: CronString does not have interval after @every"
    );
    assert_eq!(
        message(ScheduleSpec {
            interval: vec![interval(0, 0)],
            ..Default::default()
        }),
        "Invalid schedule spec: interval is too small"
    );
    assert_eq!(
        message(ScheduleSpec {
            interval: vec![interval(60, 60)],
            ..Default::default()
        }),
        "Invalid schedule spec: phase cannot be greater than Interval"
    );
    assert_eq!(
        message(ScheduleSpec {
            structured_calendar: vec![StructuredCalendarSpec {
                hour: vec![range(25, 0, 0)],
                minute: vec![range(0, 0, -1)],
                ..Default::default()
            }],
            ..Default::default()
        }),
        "Invalid schedule spec: invalid calendar spec: Minute has invalid Step, \
         Hour Start is not in range [0-23]"
    );
    assert_eq!(
        message(ScheduleSpec {
            cron_string: vec!["0 12 * * *".into(), "TZ=Europe/Berlin 0 13 * * *".into()],
            ..Default::default()
        }),
        "Invalid schedule spec: conflicting timezone names"
    );
}

#[test]
fn a_calendar_field_with_no_values_never_matches_and_returns_at_once() {
    let spec = ScheduleSpec {
        structured_calendar: vec![StructuredCalendarSpec {
            minute: vec![range(0, 0, 0)],
            hour: vec![range(0, 0, 0)],
            day_of_month: vec![range(1, 31, 0)],
            month: vec![range(1, 12, 0)],
            day_of_week: vec![range(0, 6, 0)],
            ..Default::default()
        }],
        ..Default::default()
    };
    let compiled = CompiledSpec::new(&spec).unwrap();
    let started = std::time::Instant::now();
    assert_eq!(compiled.get_next_time("", 0), Ok(None));
    assert!(started.elapsed() < std::time::Duration::from_millis(50));
}

#[test]
fn sub_second_intervals_from_the_http_api_keep_millisecond_resolution() {
    let compiled = CompiledSpec::from_millis_interval(250, 0, "UTC");
    let next = compiled.get_next_time("", 10_100).unwrap().unwrap();
    assert_eq!(next.nominal_ms, 10_250);
    let next = compiled.get_next_time("", 10_250).unwrap().unwrap();
    assert_eq!(next.nominal_ms, 10_500);
}
