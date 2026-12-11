//! Temporal's schedule-spec model: every cron string, calendar and interval is compiled into
//! `StructuredCalendarSpec` ranges and `IntervalSpec`s, and a time matches a calendar only when
//! all of its fields match.
//!
//! This is a port of `service/worker/scheduler/spec.go` and `calendar.go` from the Temporal
//! server. The parsing rules, the canonical form, the error texts and the next-time search are
//! kept identical on purpose: `DescribeSchedule` returns the canonical form to SDKs, and the
//! times a schedule fires at must be the ones Temporal would compute for the same spec.

use jiff::tz::TimeZone;
use jiff::Timestamp;
use flux_proto::temporal::api::schedule::v1::{
    CalendarSpec, IntervalSpec, Range, ScheduleSpec, StructuredCalendarSpec,
};
use prost_types::{Duration as PbDuration, Timestamp as PbTimestamp};

pub const MIN_CALENDAR_YEAR: i32 = 2000;
pub const MAX_CALENDAR_YEAR: i32 = 2100;
const MAX_COMMENT_LEN: usize = 200;

/// Temporal's default for `scheduler.specMaxIterations`: how many excluded candidate times one
/// next-time search may evaluate before it gives up.
pub const DEFAULT_MAX_ITERATIONS: u32 = 2 * 7 * 24 * 60 * 60;

pub const ERR_SPEC_LIMIT_HIT: &str =
    "the schedule calendar specification has too many exclusions. Please modify the specification.";

const MONTH_NAMES: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];

const DOW_NAMES: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum ParseMode {
    Int,
    /// Like `Int`, but `*` is the empty range list.
    Year,
    /// Also accepts month-name prefixes of three letters or more.
    Month,
    /// Also accepts day-of-week prefixes of two letters or more; 7 is Sunday.
    Dow,
}

/// The search for the next time evaluated `DEFAULT_MAX_ITERATIONS` excluded candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComputeLimitExceeded;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextTime {
    /// The time that matches the spec, before jitter.
    pub nominal_ms: i64,
    /// The nominal time with jitter applied: when the action is due.
    pub next_ms: i64,
}

fn go_quote(s: &str) -> String {
    format!("{s:?}")
}

/// `strconv.Atoi`: an optional sign and decimal digits. The error text is Go's, because
/// Temporal returns it to the caller unchanged for a malformed step.
fn go_atoi(s: &str) -> Result<i64, String> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "strconv.Atoi: parsing {}: invalid syntax",
            go_quote(s)
        ));
    }
    s.parse::<i64>()
        .map_err(|_| format!("strconv.Atoi: parsing {}: value out of range", go_quote(s)))
}

fn parse_value(s: &str, min: i64, max: i64, mode: ParseMode) -> Result<i64, ()> {
    let named = match mode {
        ParseMode::Month if s.len() >= 3 => {
            let lower = s.to_lowercase();
            MONTH_NAMES
                .iter()
                .position(|name| name.starts_with(&lower))
                .map(|i| i as i64 + 1)
        }
        ParseMode::Dow if s.len() >= 2 => {
            let lower = s.to_lowercase();
            DOW_NAMES
                .iter()
                .position(|name| name.starts_with(&lower))
                .map(|i| i as i64)
        }
        _ => None,
    };
    let value = match named {
        Some(v) => v,
        None => go_atoi(s).map_err(|_| ())?,
    };
    if value < min || value > max {
        return Err(());
    }
    Ok(value)
}

/// Parses one calendar field (`*`, `x`, `x-z`, `x-z/y`, `x/y`, and comma-separated lists of
/// those) into ranges. A value equal to the field default is stored as zero, as Temporal does,
/// so the canonical form is byte-identical.
fn make_range(
    raw: &str,
    field: &str,
    default: &str,
    min_val: i64,
    max_val: i64,
    mode: ParseMode,
) -> Result<Vec<Range>, String> {
    let mut s = raw.trim();
    if s.is_empty() {
        s = default;
    }
    if s == "*" && mode == ParseMode::Year {
        return Ok(Vec::new());
    }
    let mut ranges = Vec::new();
    for raw_part in s.split(',') {
        let mut part = raw_part;
        let mut step = 1i64;
        let mut has_step = false;
        let slashes = part.matches('/').count();
        if slashes > 1 {
            return Err(format!("{field} has too many slashes"));
        }
        if let Some((value_part, step_part)) = part.split_once('/') {
            if step_part.is_empty() {
                return Err(format!("{field} missing step value"));
            }
            part = value_part;
            step = go_atoi(step_part)?;
            if step < 1 {
                return Err(format!("{field} has invalid Step"));
            }
            has_step = true;
        }

        let (mut start, mut end) = (min_val, max_val);
        if part != "*" {
            if part.contains('-') {
                if part.matches('-').count() > 1 {
                    return Err(format!("{field} has too many dashes"));
                }
                let (lo, hi) = part.split_once('-').unwrap_or((part, ""));
                start = parse_value(lo, min_val, max_val, mode)
                    .map_err(|()| format!("{field} Start is not in range [{min_val}-{max_val}]"))?;
                end = parse_value(hi, start, max_val, mode).map_err(|()| {
                    format!("{field} End is before Start or not in range [{min_val}-{max_val}]")
                })?;
            } else {
                start = parse_value(part, min_val, max_val, mode)
                    .map_err(|()| format!("{field} is not in range [{min_val}-{max_val}]"))?;
                if !has_step {
                    end = start;
                }
            }
        }
        // Sunday may be written 7. It becomes 0, which can need a range of its own: 3-7 is
        // 0,3-6 while 0-7 and 1-7 are simply 0-6.
        if mode == ParseMode::Dow && end == 7 {
            if (7 - start) % step == 0 && (step > 1 || start > 1) {
                ranges.push(Range::default());
                if start == 7 {
                    continue;
                }
            }
            end = 6;
        }
        if start == end {
            end = 0;
        }
        if step == 1 {
            step = 0;
        }
        ranges.push(Range {
            start: start as i32,
            end: end as i32,
            step: step as i32,
        });
    }
    Ok(ranges)
}

pub fn parse_calendar_to_structured(cal: &CalendarSpec) -> Result<StructuredCalendarSpec, String> {
    let mut errs: Vec<String> = Vec::new();
    let mut field = |raw: &str, name: &str, default: &str, min: i64, max: i64, mode: ParseMode| {
        make_range(raw, name, default, min, max, mode).unwrap_or_else(|e| {
            errs.push(e);
            Vec::new()
        })
    };
    let second = field(&cal.second, "Second", "0", 0, 59, ParseMode::Int);
    let minute = field(&cal.minute, "Minute", "0", 0, 59, ParseMode::Int);
    let hour = field(&cal.hour, "Hour", "0", 0, 23, ParseMode::Int);
    let day_of_week = field(&cal.day_of_week, "DayOfWeek", "*", 0, 7, ParseMode::Dow);
    let day_of_month = field(&cal.day_of_month, "DayOfMonth", "*", 1, 31, ParseMode::Int);
    let month = field(&cal.month, "Month", "*", 1, 12, ParseMode::Month);
    let year = field(
        &cal.year,
        "Year",
        "*",
        MIN_CALENDAR_YEAR as i64,
        MAX_CALENDAR_YEAR as i64,
        ParseMode::Year,
    );
    if !errs.is_empty() {
        return Err(errs.join(", "));
    }
    Ok(StructuredCalendarSpec {
        second,
        minute,
        hour,
        day_of_month,
        month,
        year,
        day_of_week,
        comment: cal.comment.clone(),
    })
}

fn predefined_cron_string(c: &str) -> &str {
    match c {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        other => other,
    }
}

/// What one cron string compiles to: a calendar, or an interval for `@every`, and the time
/// zone named by a `CRON_TZ=` / `TZ=` prefix (empty when there is none).
pub struct ParsedCron {
    pub calendar: Option<StructuredCalendarSpec>,
    pub interval: Option<IntervalSpec>,
    pub tz_name: String,
}

pub fn parse_cron_string(raw: &str) -> Result<ParsedCron, String> {
    let mut c = raw.trim();
    let mut tz_name = "";
    if c.starts_with("TZ=") || c.starts_with("CRON_TZ=") {
        let Some((tz, rest)) = c.split_once(' ') else {
            return Err("CronString has time zone but missing fields".into());
        };
        c = rest;
        tz_name = tz.split_once('=').map_or("", |(_, name)| name);
    }
    let (expr, comment) = c.split_once('#').unwrap_or((c, ""));
    let c = expr.trim();
    let comment = comment.trim();

    if c.starts_with("@every") {
        // Temporal drops the time zone here: an interval has none.
        return Ok(ParsedCron {
            calendar: None,
            interval: Some(parse_cron_interval(c)?),
            tz_name: String::new(),
        });
    }

    let fields: Vec<&str> = predefined_cron_string(c).split_whitespace().collect();
    let mut cal = CalendarSpec {
        comment: comment.to_string(),
        ..Default::default()
    };
    let set = |target: &mut String, value: &str| *target = value.to_string();
    match fields.as_slice() {
        [minute, hour, dom, month, dow] => {
            set(&mut cal.minute, minute);
            set(&mut cal.hour, hour);
            set(&mut cal.day_of_month, dom);
            set(&mut cal.month, month);
            set(&mut cal.day_of_week, dow);
        }
        [minute, hour, dom, month, dow, year] => {
            set(&mut cal.minute, minute);
            set(&mut cal.hour, hour);
            set(&mut cal.day_of_month, dom);
            set(&mut cal.month, month);
            set(&mut cal.day_of_week, dow);
            set(&mut cal.year, year);
        }
        [second, minute, hour, dom, month, dow, year] => {
            set(&mut cal.second, second);
            set(&mut cal.minute, minute);
            set(&mut cal.hour, hour);
            set(&mut cal.day_of_month, dom);
            set(&mut cal.month, month);
            set(&mut cal.day_of_week, dow);
            set(&mut cal.year, year);
        }
        _ => return Err("CronString does not have 5-7 fields".into()),
    }
    Ok(ParsedCron {
        calendar: Some(parse_calendar_to_structured(&cal)?),
        interval: None,
        tz_name: tz_name.to_string(),
    })
}

fn parse_cron_interval(c: &str) -> Result<IntervalSpec, String> {
    let Some((_, rest)) = c.split_once(' ') else {
        return Err("CronString does not have interval after @every".into());
    };
    // `@every 14h/3h`: interval and phase.
    let (interval, phase) = rest.split_once('/').unwrap_or((rest, ""));
    let interval_ns = parse_duration_with_days(interval)?;
    let phase = if phase.is_empty() {
        None
    } else {
        Some(duration_from_nanos(parse_duration_with_days(phase)?))
    };
    Ok(IntervalSpec {
        interval: Some(duration_from_nanos(interval_ns)),
        phase,
    })
}

fn duration_from_nanos(ns: i64) -> PbDuration {
    PbDuration {
        seconds: ns / 1_000_000_000,
        nanos: (ns % 1_000_000_000) as i32,
    }
}

fn duration_nanos(d: Option<&PbDuration>) -> i128 {
    d.map_or(0, |d| {
        i128::from(d.seconds) * 1_000_000_000 + i128::from(d.nanos)
    })
}

/// Rewrites every `<number>d` as hours, as Temporal's `timestamp.ParseDuration` does before
/// handing the string to Go's parser. A day is always 24 hours.
fn expand_day_units(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    let mut copied = 0;
    while i < bytes.len() {
        let Some(end) = match_day_number(bytes, i) else {
            i += 1;
            continue;
        };
        let Ok(value) = s[i..end].parse::<f64>() else {
            i += 1;
            continue;
        };
        out.push_str(&s[copied..i]);
        out.push_str(&format!("{:.6}h", 24.0 * value));
        i = end + 1;
        copied = i;
    }
    out.push_str(&s[copied..]);
    out
}

/// If a number followed by `d` starts at `i`, returns the index of that `d`.
fn match_day_number(bytes: &[u8], i: usize) -> Option<usize> {
    let digits_end = |from: usize| {
        let mut j = from;
        while j < bytes.len() && bytes[j].is_ascii_digit() {
            j += 1;
        }
        j
    };
    let is_d = |j: usize| bytes.get(j) == Some(&b'd');
    if bytes[i].is_ascii_digit() {
        let int_end = digits_end(i);
        if bytes.get(int_end) == Some(&b'.') {
            let frac_end = digits_end(int_end + 1);
            return is_d(frac_end).then_some(frac_end);
        }
        return is_d(int_end).then_some(int_end);
    }
    if bytes[i] == b'.' {
        let frac_end = digits_end(i + 1);
        return (frac_end > i + 1 && is_d(frac_end)).then_some(frac_end);
    }
    None
}

fn parse_duration_with_days(s: &str) -> Result<i64, String> {
    go_parse_duration(&expand_day_units(s))
}

/// Go's `time.ParseDuration`, in nanoseconds, with Go's error texts.
fn go_parse_duration(orig: &str) -> Result<i64, String> {
    const LIMIT: u64 = 1 << 63;
    let invalid = || format!("time: invalid duration {}", go_quote(orig));
    let mut s = orig;
    let mut negative = false;
    if let Some(rest) = s.strip_prefix('-') {
        negative = true;
        s = rest;
    } else if let Some(rest) = s.strip_prefix('+') {
        s = rest;
    }
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(invalid());
    }
    let mut total: u64 = 0;
    while !s.is_empty() {
        let first = s.as_bytes()[0];
        if first != b'.' && !first.is_ascii_digit() {
            return Err(invalid());
        }
        let int_len = s.bytes().take_while(u8::is_ascii_digit).count();
        let mut value: u64 = if int_len == 0 {
            0
        } else {
            s[..int_len]
                .parse::<u64>()
                .ok()
                .filter(|v| *v <= LIMIT)
                .ok_or_else(invalid)?
        };
        s = &s[int_len..];
        let mut frac: u64 = 0;
        let mut scale: f64 = 1.0;
        let mut frac_len = 0;
        if let Some(rest) = s.strip_prefix('.') {
            frac_len = rest.bytes().take_while(u8::is_ascii_digit).count();
            let mut overflowed = false;
            for digit in rest[..frac_len].bytes() {
                if overflowed {
                    continue;
                }
                let Some(next) = frac
                    .checked_mul(10)
                    .and_then(|f| f.checked_add(u64::from(digit - b'0')))
                    .filter(|f| *f <= LIMIT)
                else {
                    overflowed = true;
                    continue;
                };
                frac = next;
                scale *= 10.0;
            }
            s = &rest[frac_len..];
        }
        if int_len == 0 && frac_len == 0 {
            return Err(invalid());
        }
        let unit_len = s
            .bytes()
            .take_while(|b| *b != b'.' && !b.is_ascii_digit())
            .count();
        if unit_len == 0 {
            return Err(format!("time: missing unit in duration {}", go_quote(orig)));
        }
        let unit_name = &s[..unit_len];
        s = &s[unit_len..];
        let unit: u64 = match unit_name {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            other => {
                return Err(format!(
                    "time: unknown unit {} in duration {}",
                    go_quote(other),
                    go_quote(orig)
                ))
            }
        };
        if value > LIMIT / unit {
            return Err(invalid());
        }
        value *= unit;
        if frac > 0 {
            value = value.saturating_add((frac as f64 * (unit as f64 / scale)) as u64);
            if value > LIMIT {
                return Err(invalid());
            }
        }
        total = total.saturating_add(value);
        if total > LIMIT {
            return Err(invalid());
        }
    }
    if negative {
        return Ok((total as i128).wrapping_neg() as i64);
    }
    i64::try_from(total).map_err(|_| invalid())
}

fn validate_structured_calendar(cal: &StructuredCalendarSpec) -> Result<(), String> {
    let mut errs: Vec<String> = Vec::new();
    let mut check = |ranges: &[Range], field: &str, min: i32, max: i32| {
        for r in ranges {
            if r.start < min || r.start > max {
                errs.push(format!("{field} Start is not in range [{min}-{max}]"));
            }
            if r.end != 0 && (r.end < r.start || r.end > max) {
                errs.push(format!(
                    "{field} End is before Start or not in range [{min}-{max}]"
                ));
            }
            if r.step < 0 {
                errs.push(format!("{field} has invalid Step"));
            }
        }
    };
    check(&cal.second, "Second", 0, 59);
    check(&cal.minute, "Minute", 0, 59);
    check(&cal.hour, "Hour", 0, 23);
    check(&cal.day_of_month, "DayOfMonth", 1, 31);
    check(&cal.month, "Month", 1, 12);
    check(&cal.year, "Year", MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR);
    check(&cal.day_of_week, "DayOfWeek", 0, 6);
    if cal.comment.len() > MAX_COMMENT_LEN {
        errs.push("comment is too long".into());
    }
    if errs.is_empty() {
        return Ok(());
    }
    Err(format!("invalid calendar spec: {}", errs.join(", ")))
}

fn validate_interval(iv: &IntervalSpec) -> Result<(), String> {
    let interval = duration_nanos(iv.interval.as_ref());
    let phase = duration_nanos(iv.phase.as_ref());
    if interval < 1_000_000_000 {
        return Err("interval is too small".into());
    }
    if phase < 0 {
        return Err("phase is negative".into());
    }
    if phase >= interval {
        return Err("phase cannot be greater than Interval".into());
    }
    Ok(())
}

/// Compiles calendars and cron strings into structured calendars and intervals, and validates
/// the result. Idempotent: the output is its own canonical form.
#[allow(deprecated)] // `exclude_calendar` is deprecated in the API and still accepted.
pub fn canonicalize_spec(input: &ScheduleSpec) -> Result<ScheduleSpec, String> {
    const CONFLICT: &str = "conflicting timezone names";
    let mut spec = input.clone();

    for cal in std::mem::take(&mut spec.calendar) {
        spec.structured_calendar
            .push(parse_calendar_to_structured(&cal)?);
    }
    for cal in std::mem::take(&mut spec.exclude_calendar) {
        spec.exclude_structured_calendar
            .push(parse_calendar_to_structured(&cal)?);
    }

    // All cron strings must agree on their time zone, including on having none.
    let mut cron_tz: Option<String> = None;
    for cron in std::mem::take(&mut spec.cron_string) {
        let parsed = parse_cron_string(&cron)?;
        if cron_tz.as_ref().is_some_and(|tz| *tz != parsed.tz_name) {
            return Err(CONFLICT.into());
        }
        cron_tz = Some(parsed.tz_name);
        spec.structured_calendar.extend(parsed.calendar);
        spec.interval.extend(parsed.interval);
    }
    if let Some(tz) = cron_tz.filter(|tz| !tz.is_empty()) {
        let differs = !spec.timezone_name.is_empty() && spec.timezone_name != tz;
        if differs || !spec.timezone_data.is_empty() {
            return Err(CONFLICT.into());
        }
        spec.timezone_name = tz;
    }

    for cal in &spec.structured_calendar {
        validate_structured_calendar(cal)?;
    }
    for iv in &spec.interval {
        validate_interval(iv)?;
    }
    Ok(spec)
}

/// Fills in the defaults that the canonical form leaves as zero, for `DescribeSchedule`.
pub fn clean_spec(spec: &mut ScheduleSpec) {
    let clean_ranges = |ranges: &mut Vec<Range>| {
        for r in ranges {
            if r.end < r.start {
                r.end = r.start;
            }
            if r.step == 0 {
                r.step = 1;
            }
        }
    };
    let clean_calendar = |cal: &mut StructuredCalendarSpec| {
        clean_ranges(&mut cal.second);
        clean_ranges(&mut cal.minute);
        clean_ranges(&mut cal.hour);
        clean_ranges(&mut cal.day_of_month);
        clean_ranges(&mut cal.month);
        clean_ranges(&mut cal.year);
        clean_ranges(&mut cal.day_of_week);
    };
    spec.structured_calendar.iter_mut().for_each(clean_calendar);
    spec.exclude_structured_calendar
        .iter_mut()
        .for_each(clean_calendar);
}

fn proto_text(seconds: i64, nanos: i32) -> String {
    let mut parts = Vec::new();
    if seconds != 0 {
        parts.push(format!("seconds:{seconds}"));
    }
    if nanos != 0 {
        parts.push(format!("nanos:{nanos}"));
    }
    parts.join(" ")
}

/// `durationpb.Duration.CheckValid`.
pub fn check_valid_duration(d: &PbDuration) -> Result<(), String> {
    const MAX_SECONDS: i64 = 315_576_000_000;
    let text = proto_text(d.seconds, d.nanos);
    if d.seconds < -MAX_SECONDS {
        return Err(format!("duration ({text}) exceeds -10000 years"));
    }
    if d.seconds > MAX_SECONDS {
        return Err(format!("duration ({text}) exceeds +10000 years"));
    }
    if d.nanos <= -1_000_000_000 || d.nanos >= 1_000_000_000 {
        return Err(format!("duration ({text}) has out-of-range nanos"));
    }
    if (d.seconds > 0 && d.nanos < 0) || (d.seconds < 0 && d.nanos > 0) {
        return Err(format!(
            "duration ({text}) has seconds and nanos with different signs"
        ));
    }
    Ok(())
}

/// `timestamppb.Timestamp.CheckValid`.
pub fn check_valid_timestamp(t: &PbTimestamp) -> Result<(), String> {
    let text = proto_text(t.seconds, t.nanos);
    if t.seconds < -62_135_596_800 {
        return Err(format!("timestamp ({text}) before 0001-01-01"));
    }
    if t.seconds > 253_402_300_799 {
        return Err(format!("timestamp ({text}) after 9999-12-31"));
    }
    if t.nanos < 0 || t.nanos >= 1_000_000_000 {
        return Err(format!("timestamp ({text}) has out-of-range nanos"));
    }
    Ok(())
}

/// The frontend's checks on a spec that arrives in a request, in Temporal's order and with
/// its messages, ending in the compiled spec.
pub fn compile_request_spec(spec: &ScheduleSpec) -> Result<CompiledSpec, String> {
    for iv in &spec.interval {
        if let Some(d) = iv.interval.as_ref() {
            check_valid_duration(d).map_err(|e| {
                format!("Invalid schedule spec: interval is not a valid duration: {e}")
            })?;
        }
        if let Some(d) = iv.phase.as_ref() {
            check_valid_duration(d).map_err(|e| {
                format!("Invalid schedule spec: phase is not a valid duration: {e}")
            })?;
        }
    }
    for (value, field) in [
        (&spec.start_time, "start time"),
        (&spec.end_time, "end time"),
    ] {
        if let Some(t) = value.as_ref() {
            check_valid_timestamp(t)
                .map_err(|e| format!("Invalid schedule: {field} is not a valid timestamp: {e}"))?;
        }
    }
    CompiledSpec::new(spec).map_err(|e| format!("Invalid schedule spec: {e}"))
}

/// Resolve an IANA timezone name, falling back to `jiff`'s bundled tzdb so legacy
/// aliases like `US/Pacific` work even on Ubuntu/Debian hosts without `tzdata-legacy`.
pub(crate) fn lookup_iana_timezone(name: &str) -> Result<TimeZone, jiff::Error> {
    static BUNDLED_TZDB: std::sync::OnceLock<jiff::tz::TimeZoneDatabase> =
        std::sync::OnceLock::new();
    TimeZone::get(name)
        .or_else(|_| BUNDLED_TZDB.get_or_init(jiff::tz::TimeZoneDatabase::bundled).get(name))
}

/// `time.LoadLocation`, for the names a schedule may carry.
fn load_timezone(name: &str) -> Result<TimeZone, String> {
    // "Local" is the server's zone in Go; a Flux node runs in UTC.
    if name.is_empty() || name == "UTC" || name == "Local" {
        return Ok(TimeZone::UTC);
    }
    if name.contains("..") || name.starts_with('/') || name.contains('\\') {
        return Err("time: invalid location name".into());
    }
    lookup_iana_timezone(name).map_err(|_| format!("unknown time zone {name}"))
}

/// Calls `f` for every value of `ranges` that lies in `lo..=hi`. The ranges of an exclude
/// calendar are not validated, so the walk is bounded by the field's domain, not by the range.
fn for_each_value(ranges: &[Range], lo: i64, hi: i64, mut f: impl FnMut(i64)) {
    for r in ranges {
        let start = i64::from(r.start);
        let step = if r.step == 0 { 1 } else { i64::from(r.step) };
        let end = i64::from(r.end).max(start).min(hi);
        if step < 0 {
            if (lo..=hi).contains(&start) {
                f(start);
            }
            continue;
        }
        let mut value = if start >= lo {
            start
        } else {
            start + (lo - start).div_euclid(step) * step
        };
        if value < lo {
            value += step;
        }
        while value <= end {
            f(value);
            value += step;
        }
    }
}

fn bit_matcher(ranges: &[Range]) -> u64 {
    let mut bits = 0u64;
    for_each_value(ranges, 0, 63, |v| bits |= 1 << v);
    bits
}

fn days_in_month(month: i64, year: i64) -> i64 {
    if month == 2 {
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        return if leap { 29 } else { 28 };
    }
    const LONG_MONTHS: u32 = 0b1_0101_1010_1010;
    30 + i64::from((LONG_MONTHS >> month) & 1)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn utc_offset_at(tz: &TimeZone, unix: i64) -> i64 {
    let Ok(ts) = Timestamp::from_second(unix) else {
        return 0;
    };
    i64::from(tz.to_offset(ts).seconds())
}

/// Go's `time.Date(y, mo, d, h, m, s, 0, tz).Unix()`. For a wall-clock time that a
/// daylight-saving change skips or repeats, Go resolves it in a specific way (a skipped time
/// lands an hour earlier on the clock, a repeated time is its first occurrence), and the
/// next-time search below depends on exactly that.
fn go_date(tz: &TimeZone, y: i64, mo: i64, d: i64, h: i64, m: i64, s: i64) -> i64 {
    let wall = days_from_civil(y, mo, d) * 86_400 + h * 3_600 + m * 60 + s;
    if tz == &TimeZone::UTC {
        return wall;
    }
    let guess = utc_offset_at(tz, wall);
    if guess == 0 {
        return wall;
    }
    wall - utc_offset_at(tz, wall - guess)
}

struct LocalTime {
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    weekday: i64,
}

fn local_time(tz: &TimeZone, unix: i64) -> Option<LocalTime> {
    let local = tz.to_datetime(Timestamp::from_second(unix).ok()?);
    Some(LocalTime {
        year: i64::from(local.year()),
        month: i64::from(local.month()),
        day: i64::from(local.day()),
        hour: i64::from(local.hour()),
        minute: i64::from(local.minute()),
        second: i64::from(local.second()),
        weekday: i64::from(local.weekday().to_sunday_zero_offset()),
    })
}

#[derive(Clone, Debug)]
struct CompiledCalendar {
    tz: TimeZone,
    /// `None` matches every year: `*` is the empty range list.
    years: Option<Vec<i64>>,
    month: u64,
    day_of_month: u64,
    day_of_week: u64,
    hour: u64,
    minute: u64,
    second: u64,
}

fn bit(bits: u64, value: i64) -> bool {
    (0..64).contains(&value) && bits & (1 << value) != 0
}

impl CompiledCalendar {
    fn new(cal: &StructuredCalendarSpec, tz: TimeZone) -> Self {
        let years = (!cal.year.is_empty()).then(|| {
            let mut values = Vec::new();
            for_each_value(
                &cal.year,
                i64::from(MIN_CALENDAR_YEAR),
                i64::from(MAX_CALENDAR_YEAR),
                |v| values.push(v),
            );
            values
        });
        Self {
            tz,
            years,
            month: bit_matcher(&cal.month),
            day_of_month: bit_matcher(&cal.day_of_month),
            day_of_week: bit_matcher(&cal.day_of_week),
            hour: bit_matcher(&cal.hour),
            minute: bit_matcher(&cal.minute),
            second: bit_matcher(&cal.second),
        }
    }

    fn year_matches(&self, year: i64) -> bool {
        self.years.as_ref().is_none_or(|ys| ys.contains(&year))
    }

    /// A field with no value at all can never match. Temporal finds that out by walking every
    /// second up to 2100; the answer is the same without the walk.
    fn can_never_match(&self) -> bool {
        self.month == 0
            || self.day_of_month == 0
            || self.day_of_week == 0
            || self.hour == 0
            || self.minute == 0
            || self.second == 0
            || self.years.as_ref().is_some_and(Vec::is_empty)
    }

    fn matches(&self, unix: i64) -> bool {
        let Some(t) = local_time(&self.tz, unix) else {
            return false;
        };
        self.year_matches(t.year)
            && bit(self.month, t.month)
            && bit(self.day_of_month, t.day)
            && bit(self.day_of_week, t.weekday)
            && bit(self.hour, t.hour)
            && bit(self.minute, t.minute)
            && bit(self.second, t.second)
    }

    fn weekday_of(&self, y: i64, mo: i64, d: i64, h: i64, m: i64, s: i64) -> i64 {
        local_time(&self.tz, go_date(&self.tz, y, mo, d, h, m, s)).map_or(-1, |t| t.weekday)
    }

    fn local_hour(&self, unix: i64) -> i64 {
        local_time(&self.tz, unix).map_or(-1, |t| t.hour)
    }

    /// The earliest matching time strictly after `unix`, at one-second resolution.
    fn next(&self, unix: i64) -> Option<i64> {
        if self.can_never_match() {
            return None;
        }
        let tz = &self.tz;
        let start = local_time(tz, unix)?;
        let (mut y, mut mo, mut d) = (start.year, start.month, start.day);
        let (mut h, mut m, mut s) = (start.hour, start.minute, start.second);
        // In the second copy of an hour that daylight saving repeats, the wall clock alone
        // does not say which copy: carry the hour as an offset.
        let mut dst_offset = if self.local_hour(unix - 3_600) == h {
            3_600
        } else {
            0
        };
        s += 1;

        // The loop structure mirrors Temporal's statement for statement. In particular a field
        // is only re-tested by its own inner loop, which matters on days where midnight does
        // not exist in the zone.
        'outer: loop {
            if s >= 60 {
                m += 1;
                s = 0;
            }
            if m >= 60 {
                let prev = go_date(tz, y, mo, d, h, 0, 0);
                h += 1;
                m = 0;
                let next = go_date(tz, y, mo, d, h, 0, 0);
                // Two hours later on the clock after one step: a repeated hour was skipped
                // over. Go through it again as its second copy.
                if dst_offset == 0 && next - prev > 3_600 {
                    h -= 1;
                    dst_offset = 3_600;
                } else {
                    dst_offset = 0;
                }
            }
            if h >= 24 {
                d += 1;
                h = 0;
            }
            if d > days_in_month(mo, y) {
                mo += 1;
                d = 1;
            }
            if mo > 12 {
                y += 1;
                mo = 1;
            }
            if y > i64::from(MAX_CALENDAR_YEAR) {
                return None;
            }
            if !self.year_matches(y) {
                (y, mo, d, h, m, s) = (y + 1, 1, 1, 0, 0, 0);
                dst_offset = 0;
                continue 'outer;
            }
            while !bit(self.month, mo) {
                (mo, d, h, m, s) = (mo + 1, 1, 0, 0, 0);
                dst_offset = 0;
                if mo > 12 {
                    continue 'outer;
                }
            }
            while !bit(self.day_of_month, d)
                || !bit(self.day_of_week, self.weekday_of(y, mo, d, h, m, s))
            {
                (d, h, m, s) = (d + 1, 0, 0, 0);
                dst_offset = 0;
                if d > days_in_month(mo, y) {
                    continue 'outer;
                }
            }
            while !bit(self.hour, h) {
                (h, m, s) = (h + 1, 0, 0);
                dst_offset = 0;
                if h >= 24 {
                    continue 'outer;
                }
            }
            while !bit(self.minute, m) {
                (m, s) = (m + 1, 0);
                if m >= 60 {
                    continue 'outer;
                }
            }
            while !bit(self.second, s) {
                s += 1;
                if s >= 60 {
                    continue 'outer;
                }
            }
            let found = go_date(tz, y, mo, d, h, m, s);
            // A wall-clock time that a daylight-saving change skips does not exist: Go hands
            // back a different hour for it.
            if self.local_hour(found) != h {
                (h, m, s) = (h + 1, 0, 0);
                continue 'outer;
            }
            return Some(found + dst_offset);
        }
    }
}

/// A spec ready to answer "what is the next time after t".
#[derive(Clone, Debug)]
pub struct CompiledSpec {
    spec: ScheduleSpec,
    calendars: Vec<CompiledCalendar>,
    excludes: Vec<CompiledCalendar>,
    /// `(interval, phase)` in milliseconds.
    intervals: Vec<(i64, i64)>,
    /// `spec.start_time - 1s` in milliseconds, or the same for the epoch when unset.
    earliest_after_ms: i64,
    end_seconds: Option<i64>,
    jitter_ms: i64,
}

fn timestamp_millis(t: &PbTimestamp) -> i64 {
    t.seconds
        .saturating_mul(1_000)
        .saturating_add(i64::from(t.nanos).div_euclid(1_000_000))
}

impl CompiledSpec {
    pub fn new(spec: &ScheduleSpec) -> Result<Self, String> {
        let spec = canonicalize_spec(spec)?;
        if !spec.timezone_data.is_empty() {
            return Err("timezone_data is not supported, use timezone_name".into());
        }
        let tz = load_timezone(&spec.timezone_name)?;
        let calendars = spec
            .structured_calendar
            .iter()
            .map(|cal| CompiledCalendar::new(cal, tz.clone()))
            .collect();
        let excludes = spec
            .exclude_structured_calendar
            .iter()
            .map(|cal| CompiledCalendar::new(cal, tz.clone()))
            .collect();
        // Temporal schedules have one-second resolution: an interval is truncated to whole
        // seconds, with a floor of one.
        let intervals = spec
            .interval
            .iter()
            .map(|iv| {
                let seconds = |d: Option<&PbDuration>| (duration_nanos(d) / 1_000_000_000) as i64;
                (
                    seconds(iv.interval.as_ref()).max(1).saturating_mul(1_000),
                    seconds(iv.phase.as_ref()).max(0).saturating_mul(1_000),
                )
            })
            .collect();
        let earliest_after_ms = spec.start_time.as_ref().map_or(0, timestamp_millis) - 1_000;
        // A matching time is a whole second, so it is after `end_time` exactly when its
        // second is greater.
        let end_seconds = spec.end_time.as_ref().map(|t| t.seconds);
        let jitter_ms = (duration_nanos(spec.jitter.as_ref()) / 1_000_000)
            .clamp(0, i128::from(u32::MAX)) as i64;
        Ok(Self {
            spec,
            calendars,
            excludes,
            intervals,
            earliest_after_ms,
            end_seconds,
            jitter_ms,
        })
    }

    /// One interval at millisecond resolution, for schedules made through Flux's own HTTP API,
    /// which allows sub-second intervals. Temporal's API cannot express these.
    pub fn from_millis_interval(interval_ms: u64, phase_ms: u64, timezone_name: &str) -> Self {
        let interval_ms = interval_ms.max(1);
        let phase_ms = phase_ms % interval_ms;
        let to_duration = |ms: u64| PbDuration {
            seconds: (ms / 1_000) as i64,
            nanos: ((ms % 1_000) * 1_000_000) as i32,
        };
        let spec = ScheduleSpec {
            interval: vec![IntervalSpec {
                interval: Some(to_duration(interval_ms)),
                phase: (phase_ms > 0).then(|| to_duration(phase_ms)),
            }],
            timezone_name: timezone_name.to_string(),
            ..Default::default()
        };
        Self {
            spec,
            calendars: Vec::new(),
            excludes: Vec::new(),
            intervals: vec![(interval_ms as i64, phase_ms as i64)],
            earliest_after_ms: -1_000,
            end_seconds: None,
            jitter_ms: 0,
        }
    }

    pub fn canonical_form(&self) -> &ScheduleSpec {
        &self.spec
    }

    /// True when the spec has nothing that could ever produce a time.
    pub fn is_empty(&self) -> bool {
        self.calendars.is_empty() && self.intervals.is_empty()
    }

    fn next_interval_ms(interval_ms: i64, phase_ms: i64, after_ms: i64) -> i64 {
        let whole_seconds = interval_ms % 1_000 == 0 && phase_ms % 1_000 == 0;
        let ts = if whole_seconds {
            after_ms.div_euclid(1_000) * 1_000
        } else {
            after_ms
        };
        // Truncating division, as in Go: this is Temporal's formula verbatim.
        ((ts - phase_ms) / interval_ms + 1)
            .saturating_mul(interval_ms)
            .saturating_add(phase_ms)
    }

    /// The next matching time after `after_ms`, ignoring excludes, bounds and jitter.
    fn raw_next_ms(&self, after_ms: i64) -> Option<i64> {
        let after_seconds = after_ms.div_euclid(1_000);
        let calendar_times = self
            .calendars
            .iter()
            .filter_map(|cal| cal.next(after_seconds))
            .map(|seconds| seconds.saturating_mul(1_000));
        let interval_times = self
            .intervals
            .iter()
            .map(|&(interval, phase)| Self::next_interval_ms(interval, phase, after_ms));
        calendar_times.chain(interval_times).min()
    }

    fn excluded(&self, nominal_ms: i64) -> bool {
        let seconds = nominal_ms.div_euclid(1_000);
        self.excludes.iter().any(|cal| cal.matches(seconds))
    }

    fn past_end(&self, nominal_ms: i64) -> bool {
        let seconds = nominal_ms.div_euclid(1_000);
        if self.end_seconds.is_some_and(|end| seconds > end) {
            return true;
        }
        Timestamp::from_second(seconds)
            .ok()
            .is_none_or(|ts| i32::from(TimeZone::UTC.to_datetime(ts).year()) > MAX_CALENDAR_YEAR)
    }

    /// Deterministic jitter in `0..max_jitter_ms`, from the nominal time and a seed that is
    /// stable for the schedule, so every node and every query computes the same instant.
    fn jitter_for(seed: &str, nominal_ms: i64, max_jitter_ms: i64) -> i64 {
        if max_jitter_ms <= 0 {
            return 0;
        }
        let mut input = Vec::with_capacity(8 + seed.len());
        input.extend_from_slice(&nominal_ms.to_le_bytes());
        input.extend_from_slice(seed.as_bytes());
        let fingerprint = xxhash_rust::xxh3::xxh3_64(&input) >> 32;
        let range = (max_jitter_ms as u64).min(u64::from(u32::MAX));
        ((fingerprint * range) >> 32) as i64
    }

    /// The earliest time after `after_ms` that matches the spec, is not excluded and lies
    /// inside `start_time..=end_time`. `Ok(None)` when there is no such time.
    pub fn get_next_time(
        &self,
        jitter_seed: &str,
        after_ms: i64,
    ) -> Result<Option<NextTime>, ComputeLimitExceeded> {
        // Starting before the allowed range jumps to just before it, so the first second of
        // the range can still match.
        let mut after = after_ms.max(self.earliest_after_ms);
        let mut iterations = 0u32;
        let nominal = loop {
            if iterations >= DEFAULT_MAX_ITERATIONS {
                return Err(ComputeLimitExceeded);
            }
            iterations += 1;
            let Some(candidate) = self.raw_next_ms(after) else {
                return Ok(None);
            };
            if self.past_end(candidate) {
                return Ok(None);
            }
            if !self.excluded(candidate) {
                break candidate;
            }
            after = candidate;
        };

        // Jitter never pushes a time past the next nominal time.
        let max_jitter = match self.raw_next_ms(nominal) {
            Some(following) => self.jitter_ms.min(following - nominal),
            None => self.jitter_ms,
        };
        Ok(Some(NextTime {
            nominal_ms: nominal,
            next_ms: nominal + Self::jitter_for(jitter_seed, nominal, max_jitter),
        }))
    }
}

#[cfg(test)]
#[path = "schedule_spec_tests.rs"]
mod tests;
