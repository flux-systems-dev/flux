//! Durable Recurring Schedule Engine (`ScheduleEngine`).
//!
//! - Action times come from Temporal's schedule-spec model (`schedule_spec.rs`): every cron
//!   string, calendar and interval is compiled into structured calendars and intervals, and all
//!   of a spec's entries are a union, minus its excludes, inside `start_time..=end_time`.
//! - `CronSpec` (`schedule_spec` + `jiff`) evaluates workflow-level `cron_schedule` strings, and
//!   the few stored schedule strings using Quartz `L`/`W`/`#` extensions.
//! - Generates collision-free 128-bit random hex `schedule_id`s via `getrandom`.
//! - Enforces tenant auth/quota/payload limits on every scheduled run (`created_by_tenant`).
//! - Never wipes `flux.schedules.json` on read/parse error (quarantines corrupt file & latches error).
//! - Persists single-row atomic transactions to SQLite WAL (`flux.schedules.db`) *before* mutating
//!   in-memory O(1)/O(log N) indexes, with seamless one-time migration from `flux.schedules.json`.
//! - Uses deterministic `{prefix}-{scheduled_ms}` workflow IDs & request IDs, zero-drift interval
//!   advancement, exponential retry backoff on transient errors, and Shard-0 leader replication.

use crate::grpc_server::{FluxTemporalClient, ShardEdgeHandle};
use crate::schedule_spec::{clean_spec, CompiledSpec, ComputeLimitExceeded, NextTime};
use crate::temporal_proto::{
    DescribeWorkflowExecutionRequest, Payload, Payloads, PayloadsExt,
    RequestCancelWorkflowExecutionRequest, SearchAttributes, StartWorkflowExecutionRequest,
    TaskQueue, TerminateWorkflowExecutionRequest, WorkflowExecution,
    WorkflowExecutionAlreadyStartedFailure, WorkflowType, TASK_QUEUE_KIND_NORMAL,
    TYPE_URL_WORKFLOW_EXECUTION_ALREADY_STARTED_FAILURE,
};
use crate::single_node_auth::{AuthScope, BillableActionGuard, SingleNodeAuth};
use crate::visibility::{vis_now_ms, VisibilityEngine};
use base64::Engine as _;
use jiff::fmt::temporal::DateTimePrinter;
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::Timestamp;
use flux_proto::temporal::api::schedule::v1 as sched_v1;
use prost::Message;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

pub const SCHEDULES_FILENAME: &str = "flux.schedules.json";
pub const SCHEDULES_DB_FILENAME: &str = "flux.schedules.db";
pub const DEFAULT_MAX_SCHEDULES_PER_NAMESPACE: usize = 100_000;
const MAX_TICK_DISPATCH_BATCH: usize = 256;
const SCHEDULE_TICK_INTERVAL: Duration = Duration::from_millis(100);
/// Schedule starts kept in flight at once. Enough to fill a shard's commit batch several
/// times a tick, few enough that a burst of schedules cannot crowd out client requests.
const SCHEDULE_DISPATCH_CONCURRENCY: usize = 32;
const MAX_RECENT_RUNS: usize = 15;
const MAX_RETRY_BACKOFF_MS: u64 = 60_000;
/// Temporal's defaults for `SchedulePolicies.catchup_window`.
pub(crate) const DEFAULT_CATCHUP_WINDOW_MS: u64 = 365 * 24 * 3_600 * 1_000;
pub(crate) const MIN_CATCHUP_WINDOW_MS: u64 = 10_000;
const COMPUTE_LIMIT_MESSAGE: &str =
    "schedule spec next-time search exceeded the compute iteration limit";

/// Configurable per-namespace schedule limit (`FLUX_MAX_SCHEDULES_PER_NAMESPACE`).
/// Defaults to `100_000`; `0` means unlimited (`usize::MAX`).
pub fn max_schedules_per_namespace() -> usize {
    match std::env::var("FLUX_MAX_SCHEDULES_PER_NAMESPACE") {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                DEFAULT_MAX_SCHEDULES_PER_NAMESPACE
            } else if let Ok(v) = trimmed.parse::<usize>() {
                if v == 0 {
                    usize::MAX
                } else {
                    v
                }
            } else {
                DEFAULT_MAX_SCHEDULES_PER_NAMESPACE
            }
        }
        Err(_) => DEFAULT_MAX_SCHEDULES_PER_NAMESPACE,
    }
}

/// Incremental single-schedule replication frame for Raft `MetaJournal` delta replication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScheduleDelta {
    Upsert {
        version: u64,
        item_json: Vec<u8>,
    },
    Delete {
        version: u64,
        namespace: String,
        schedule_id: String,
    },
}

impl ScheduleDelta {
    #[inline]
    pub fn version(&self) -> u64 {
        match self {
            Self::Upsert { version, .. } | Self::Delete { version, .. } => *version,
        }
    }
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn default_timezone() -> String {
    "UTC".to_string()
}

fn default_namespace() -> String {
    "default".to_string()
}

fn default_task_queue() -> String {
    "default".to_string()
}

fn default_spec_kind() -> String {
    "interval".to_string()
}

fn default_overlap_policy() -> i32 {
    1 // SCHEDULE_OVERLAP_POLICY_SKIP
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct BackfillSpec {
    pub start_ms: u64,
    pub end_ms: u64,
    pub overlap_policy: i32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ScheduleRunRecord {
    pub workflow_id: String,
    pub run_id: String,
    pub triggered_at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ScheduleItem {
    pub schedule_id: String,
    pub namespace: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub spec_kind: String, // "interval" | "cron"
    pub spec_expr: String,
    pub timezone: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_ms: Option<u64>,
    pub input_json: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub input_payloads_b64: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub start_wf_proto_b64: String,
    pub workflow_id_prefix: String,
    pub paused: bool,
    pub notes: String,
    pub created_at_ms: u64,
    pub next_run_at_ms: Option<u64>,
    pub last_run_at_ms: Option<u64>,
    pub total_runs: u64,
    pub recent_runs: Vec<ScheduleRunRecord>,
    #[serde(default)]
    pub created_by_tenant: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tenant_plan: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_max_actions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_not_before_ms: Option<u64>,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub limited_actions: bool,
    #[serde(default)]
    pub remaining_actions: i64,
    #[serde(default = "default_overlap_policy")]
    pub overlap_policy: i32,
    #[serde(default)]
    pub overlap_skipped: u64,
    #[serde(default)]
    pub interval_phase_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buffered_starts: Vec<u64>,
    /// The canonical `ScheduleSpec` (base64 protobuf). When present it alone decides the
    /// action times; `spec_kind`, `spec_expr`, `interval_ms` and `timezone` then hold the
    /// closest single-entry approximation, which is all that a build without this field reads.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub spec_proto_b64: String,
    /// The nominal time of `next_run_at_ms` when jitter moved the two apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_nominal_at_ms: Option<u64>,
    /// The entries of `buffered_starts` that came from a trigger or a backfill. They run
    /// while the schedule is paused and do not count against `remaining_actions`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buffered_manual: Vec<u64>,
    /// The schedule was created without an action: it has times and starts nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_action: bool,
    /// `SchedulePolicies.catchup_window` as given, already raised to Temporal's minimum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_window_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pause_on_failure: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_original_workflow_id: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub missed_catchup_window: u64,
    /// The search for a next time gave up on this spec: it excludes too much. As in Temporal,
    /// nothing more is computed or started until the spec is changed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compute_limit_hit: bool,
    /// The schedule's own memo and search attributes (base64 protobuf), not the action's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub memo_proto_b64: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub search_attributes_proto_b64: String,
}

impl Default for ScheduleItem {
    fn default() -> Self {
        Self {
            schedule_id: String::new(),
            namespace: default_namespace(),
            workflow_type: String::new(),
            task_queue: default_task_queue(),
            spec_kind: default_spec_kind(),
            spec_expr: String::new(),
            timezone: default_timezone(),
            interval_ms: None,
            input_json: String::new(),
            input_payloads_b64: String::new(),
            start_wf_proto_b64: String::new(),
            workflow_id_prefix: String::new(),
            paused: false,
            notes: String::new(),
            created_at_ms: 0,
            next_run_at_ms: None,
            last_run_at_ms: None,
            total_runs: 0,
            recent_runs: Vec::new(),
            created_by_tenant: false,
            tenant_id: String::new(),
            tenant_plan: String::new(),
            tenant_max_actions: None,
            retry_not_before_ms: None,
            consecutive_failures: 0,
            last_error: None,
            limited_actions: false,
            remaining_actions: 0,
            overlap_policy: default_overlap_policy(),
            overlap_skipped: 0,
            interval_phase_ms: 0,
            buffered_starts: Vec::new(),
            spec_proto_b64: String::new(),
            next_nominal_at_ms: None,
            buffered_manual: Vec::new(),
            no_action: false,
            catchup_window_ms: None,
            pause_on_failure: false,
            keep_original_workflow_id: false,
            missed_catchup_window: 0,
            compute_limit_hit: false,
            memo_proto_b64: String::new(),
            search_attributes_proto_b64: String::new(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CreateScheduleInput {
    pub schedule_id: String,
    pub namespace: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub spec_kind: String,
    pub spec_expr: String,
    pub timezone: String,
    pub interval_ms: Option<u64>,
    #[serde(default)]
    pub interval_phase_ms: u64,
    pub input_json: String,
    #[serde(default)]
    pub input_payloads_b64: String,
    #[serde(default)]
    pub start_wf_proto_b64: String,
    pub workflow_id_prefix: String,
    pub paused: bool,
    pub notes: String,
    #[serde(default)]
    pub limited_actions: bool,
    #[serde(default)]
    pub remaining_actions: i64,
    #[serde(default)]
    pub overlap_policy: i32,
    /// See `ScheduleItem::spec_proto_b64`. Empty for the single-entry form of the HTTP API.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub spec_proto_b64: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_action: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_window_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pause_on_failure: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_original_workflow_id: bool,
    /// `None` on an update keeps what the schedule has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo_proto_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_attributes_proto_b64: Option<String>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum ClusterScheduleMutation {
    Create {
        input: CreateScheduleInput,
        created_by_tenant: bool,
        tenant_namespace: Option<String>,
        tenant_id: String,
        tenant_plan: String,
        tenant_max_actions: Option<u64>,
    },
    Update {
        input: CreateScheduleInput,
        created_by_tenant: bool,
        tenant_namespace: Option<String>,
        tenant_id: String,
        tenant_plan: String,
        tenant_max_actions: Option<u64>,
    },
    SetPaused {
        namespace: String,
        schedule_id: String,
        paused: bool,
        #[serde(default)]
        note: Option<String>,
    },
    Delete {
        namespace: String,
        schedule_id: String,
    },
    TriggerNow {
        namespace: String,
        schedule_id: String,
        #[serde(default)]
        overlap_policy: i32,
        #[serde(default)]
        scheduled_time_ms: Option<u64>,
    },
    Backfill {
        namespace: String,
        schedule_id: String,
        requests: Vec<BackfillSpec>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum ClusterScheduleMutationReply {
    Item(ScheduleItem),
    Triggered(ScheduleItem, Option<ScheduleRunRecord>),
    Deleted(bool),
}

fn generate_random_schedule_id() -> String {
    let mut bytes = [0u8; 16];
    if getrandom::getrandom(&mut bytes).is_err() {
        let fallback = vis_now_ms() as u128;
        bytes = fallback.to_le_bytes();
    }
    let mut out = String::with_capacity(6 + 32);
    out.push_str("sched-");
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Parse interval expressions like `"every 5s"`, `"every 500ms"`, `"every 5m"`, `"every 1h"`,
/// `"10s"`, `"2m"`, `"3600000"`, or explicit `interval_ms`.
pub fn parse_interval_spec(
    raw_expr: &str,
    explicit_ms: Option<u64>,
) -> Result<(u64, String), String> {
    if let Some(ms) = explicit_ms.filter(|&m| m > 0) {
        let clamped = ms.max(200);
        let label = if raw_expr.trim().is_empty() {
            format_interval_label(clamped)
        } else {
            raw_expr.trim().to_string()
        };
        return Ok((clamped, label));
    }
    let mut s = raw_expr.trim().to_ascii_lowercase();
    if let Some(rest) = s.strip_prefix("every ") {
        s = rest.trim().to_string();
    } else if let Some(rest) = s.strip_prefix("@every ") {
        s = rest.trim().to_string();
    }
    if s.is_empty() {
        return Err("empty interval expression (expected e.g. 'every 5s' or 'every 5m')".into());
    }
    let mut rem = s.as_str();
    let mut total_ms_f64 = 0.0_f64;
    while !rem.is_empty() {
        rem = rem.trim_start();
        if rem.is_empty() {
            break;
        }
        let num_end = rem
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rem.len());
        if num_end == 0 {
            return Err(format!("invalid interval number in '{raw_expr}'"));
        }
        let num_str = &rem[..num_end];
        let val: f64 = num_str
            .parse()
            .map_err(|_| format!("invalid interval number '{num_str}' in '{raw_expr}'"))?;
        if !val.is_finite() || val < 0.0 {
            return Err("interval component must be >= 0".into());
        }
        rem = rem[num_end..].trim_start();
        let unit_end = rem
            .find(|c: char| c.is_ascii_digit() || c.is_ascii_whitespace())
            .unwrap_or(rem.len());
        let unit_str = &rem[..unit_end];
        rem = &rem[unit_end..];
        let mult_ms = match unit_str {
            "" | "ms" | "millisecond" | "milliseconds" => 1.0,
            "s" | "sec" | "secs" | "second" | "seconds" => 1_000.0,
            "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000.0,
            "d" | "day" | "days" => 86_400_000.0,
            other => {
                return Err(format!(
                    "unsupported interval unit '{other}' (use ms, s, m, h, or d)"
                ))
            }
        };
        total_ms_f64 += val * mult_ms;
    }
    if !total_ms_f64.is_finite() || total_ms_f64 <= 0.0 {
        return Err("interval must be > 0".into());
    }
    let ms = (total_ms_f64.round() as u64).max(200);
    let label = if raw_expr.trim().is_empty() {
        format_interval_label(ms)
    } else {
        raw_expr.trim().to_string()
    };
    Ok((ms, label))
}

fn format_interval_label(ms: u64) -> String {
    if ms.is_multiple_of(3_600_000) {
        format!("every {}h", ms / 3_600_000)
    } else if ms.is_multiple_of(60_000) {
        format!("every {}m", ms / 60_000)
    } else if ms.is_multiple_of(1_000) {
        format!("every {}s", ms / 1_000)
    } else {
        format!("every {ms}ms")
    }
}

fn split_inline_tz_prefix(raw: &str) -> (Option<&str>, &str) {
    let trimmed = raw.trim();
    for prefix in &["CRON_TZ=", "TZ="] {
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            if let Some((tz_part, expr_part)) = rest.split_once(char::is_whitespace) {
                let tz_clean = tz_part.trim();
                let expr_clean = expr_part.trim();
                if !tz_clean.is_empty() && !expr_clean.is_empty() {
                    return (Some(tz_clean), expr_clean);
                }
            }
        }
    }
    (None, trimmed)
}

fn days_in_calendar_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if is_leap { 29 } else { 28 }
        }
        _ => 31,
    }
}

#[derive(Clone, Debug)]
struct YearFilter {
    ranges: Vec<(i32, i32, i32)>,
    max_yr: i32,
}

impl YearFilter {
    fn parse_token(tok: &str) -> Option<Self> {
        let t = tok.trim();
        if t.is_empty() || t == "*" {
            return None;
        }
        let mut ranges = Vec::new();
        let mut max_yr = 0i32;
        for part in t.split(',') {
            if part.is_empty() {
                return None;
            }
            let (range_part, step) = if let Some((r, s)) = part.split_once('/') {
                let st: i32 = s.parse().ok()?;
                if st <= 0 {
                    return None;
                }
                (r, st)
            } else {
                (part, 1)
            };
            let (y1, y2) = if let Some((a, b)) = range_part.split_once('-') {
                if a.len() != 4 || b.len() != 4 {
                    return None;
                }
                let start: i32 = a.parse().ok()?;
                let end: i32 = b.parse().ok()?;
                if !(1970..=2999).contains(&start) || !(1970..=2999).contains(&end) || end < start {
                    return None;
                }
                (start, end)
            } else {
                if range_part.len() != 4 {
                    return None;
                }
                let yr: i32 = range_part.parse().ok()?;
                if !(1970..=2999).contains(&yr) {
                    return None;
                }
                (yr, yr)
            };
            max_yr = max_yr.max(y2);
            ranges.push((y1, y2, step));
        }
        if ranges.is_empty() {
            None
        } else {
            Some(Self { ranges, max_yr })
        }
    }

    #[inline]
    fn matches(&self, yr: i32) -> bool {
        self.ranges
            .iter()
            .any(|&(s, e, st)| yr >= s && yr <= e && (yr - s) % st == 0)
    }

    fn next_matching_year_from(&self, min_yr: i32) -> Option<i32> {
        if min_yr > self.max_yr {
            return None;
        }
        (min_yr.max(1970)..=self.max_yr).find(|&y| self.matches(y))
    }
}

fn expand_cron_nickname(expr: &str) -> Option<&'static str> {
    match expr.to_ascii_lowercase().as_str() {
        "@yearly" | "@annually" => Some("0 0 1 1 *"),
        "@monthly" => Some("0 0 1 * *"),
        "@weekly" => Some("0 0 * * 0"),
        "@daily" | "@midnight" => Some("0 0 * * *"),
        "@hourly" => Some("0 * * * *"),
        _ => None,
    }
}

fn parse_named_month(tok: &str) -> Option<u8> {
    match tok.to_ascii_uppercase().as_str() {
        "JAN" => Some(1),
        "FEB" => Some(2),
        "MAR" => Some(3),
        "APR" => Some(4),
        "MAY" => Some(5),
        "JUN" => Some(6),
        "JUL" => Some(7),
        "AUG" => Some(8),
        "SEP" => Some(9),
        "OCT" => Some(10),
        "NOV" => Some(11),
        "DEC" => Some(12),
        _ => None,
    }
}

fn parse_named_weekday(tok: &str) -> Option<u8> {
    match tok.to_ascii_uppercase().as_str() {
        "SUN" => Some(0),
        "MON" => Some(1),
        "TUE" => Some(2),
        "WED" => Some(3),
        "THU" => Some(4),
        "FRI" => Some(5),
        "SAT" => Some(6),
        _ => None,
    }
}

fn parse_cron_atom(tok: &str, min: u8, max: u8, names: Option<fn(&str) -> Option<u8>>) -> Result<u8, String> {
    let v = if let Some(lookup) = names {
        lookup(tok).or_else(|| tok.parse::<u8>().ok())
    } else {
        tok.parse::<u8>().ok()
    }
    .ok_or_else(|| format!("invalid cron value '{tok}'"))?;
    if v < min || v > max {
        return Err(format!("cron value '{tok}' out of range {min}..={max}"));
    }
    Ok(v)
}

fn parse_cron_bits(
    field: &str,
    min: u8,
    max: u8,
    names: Option<fn(&str) -> Option<u8>>,
) -> Result<u64, String> {
    let mut bits = 0u64;
    for part in field.split(',') {
        let (base, step) = if let Some((b, s)) = part.split_once('/') {
            let st: u8 = s
                .parse()
                .map_err(|_| format!("invalid cron step '{s}' in '{field}'"))?;
            if st == 0 {
                return Err(format!("cron step must be > 0 in '{field}'"));
            }
            (b, st)
        } else {
            (part, 1)
        };
        let (start, end) = if base == "*" || base == "?" {
            (min, max)
        } else if let Some((a, b)) = base.split_once('-') {
            let s = parse_cron_atom(a, min, max, names)?;
            let e = parse_cron_atom(b, min, max, names)?;
            if e < s {
                return Err(format!("invalid cron range '{base}'"));
            }
            (s, e)
        } else {
            let v = parse_cron_atom(base, min, max, names)?;
            if part.contains('/') {
                (v, max)
            } else {
                (v, v)
            }
        };
        let mut cur = start;
        while cur <= end {
            bits |= 1u64 << cur;
            match cur.checked_add(step) {
                Some(next) => cur = next,
                None => break,
            }
        }
    }
    if bits == 0 {
        return Err(format!("empty cron field '{field}'"));
    }
    Ok(bits)
}

#[derive(Clone, Debug)]
enum QuartzDom {
    Any,
    Bits(u64),
    LastDay { offset: u8 },
    LastWeekday,
    NearestWeekday(u8),
}

#[derive(Clone, Debug)]
enum QuartzDow {
    Any,
    Bits(u64),
    LastOfMonth(u8),
    NthOfMonth { weekday: u8, nth: u8 },
}

/// Pure-`jiff` evaluator for Quartz cron extensions (`L`, `LW`, `L-n`, `nW`, `dL`, `d#n`, `d#L`).
#[derive(Clone, Debug)]
struct QuartzCron {
    second: u64,
    minute: u64,
    hour: u64,
    month: u64,
    dom: QuartzDom,
    dow: QuartzDow,
    year_filter: Option<YearFilter>,
    tz: TimeZone,
}

impl QuartzCron {
    #[allow(clippy::too_many_arguments)]
    fn parse(
        sec: &str,
        min: &str,
        hr: &str,
        dom: &str,
        mon: &str,
        dow: &str,
        year_filter: Option<YearFilter>,
        tz: TimeZone,
    ) -> Result<Self, String> {
        let second = parse_cron_bits(sec, 0, 59, None)?;
        let minute = parse_cron_bits(min, 0, 59, None)?;
        let hour = parse_cron_bits(hr, 0, 23, None)?;
        let month = parse_cron_bits(mon, 1, 12, Some(parse_named_month))?;

        let dom_up = dom.to_ascii_uppercase();
        let dom_matcher = if dom_up == "*" || dom_up == "?" {
            QuartzDom::Any
        } else if dom_up == "L" {
            QuartzDom::LastDay { offset: 0 }
        } else if dom_up == "LW" {
            QuartzDom::LastWeekday
        } else if let Some(off) = dom_up.strip_prefix("L-") {
            let n: u8 = off
                .parse()
                .map_err(|_| format!("invalid day-of-month offset '{dom}'"))?;
            if n == 0 || n > 30 {
                return Err(format!("day-of-month offset out of range '{dom}'"));
            }
            QuartzDom::LastDay { offset: n }
        } else if let Some(num) = dom_up.strip_suffix('W') {
            let n: u8 = num
                .parse()
                .map_err(|_| format!("invalid nearest-weekday '{dom}'"))?;
            if n == 0 || n > 31 {
                return Err(format!("nearest-weekday out of range '{dom}'"));
            }
            QuartzDom::NearestWeekday(n)
        } else {
            QuartzDom::Bits(parse_cron_bits(dom, 1, 31, None)?)
        };

        let dow_up = dow.to_ascii_uppercase();
        let dow_matcher = if dow_up == "*" || dow_up == "?" {
            QuartzDow::Any
        } else if let Some((day_tok, nth_tok)) = dow_up.split_once('#') {
            let mut wd = parse_cron_atom(day_tok, 0, 7, Some(parse_named_weekday))?;
            if wd == 7 {
                wd = 0;
            }
            if nth_tok == "L" {
                QuartzDow::LastOfMonth(wd)
            } else {
                let nth: u8 = nth_tok
                    .parse()
                    .map_err(|_| format!("invalid nth weekday '{dow}'"))?;
                if !(1..=5).contains(&nth) {
                    return Err(format!("nth weekday out of range '{dow}'"));
                }
                QuartzDow::NthOfMonth { weekday: wd, nth }
            }
        } else if let Some(day_tok) = dow_up.strip_suffix('L') {
            let mut wd = parse_cron_atom(day_tok, 0, 7, Some(parse_named_weekday))?;
            if wd == 7 {
                wd = 0;
            }
            QuartzDow::LastOfMonth(wd)
        } else {
            let mut bits = parse_cron_bits(dow, 0, 7, Some(parse_named_weekday))?;
            if bits & (1u64 << 7) != 0 {
                bits = (bits & !(1u64 << 7)) | 1u64;
            }
            QuartzDow::Bits(bits)
        };

        Ok(Self {
            second,
            minute,
            hour,
            month,
            dom: dom_matcher,
            dow: dow_matcher,
            year_filter,
            tz,
        })
    }

    fn day_matches(&self, year: i32, month: u8, day: u8, dim: u8) -> bool {
        let Ok(date) = jiff::civil::Date::new(year as i16, month as i8, day as i8) else {
            return false;
        };
        let wd = date.weekday().to_sunday_zero_offset() as u8;

        let dom_ok = match self.dom {
            QuartzDom::Any => true,
            QuartzDom::Bits(b) => b & (1u64 << day) != 0,
            QuartzDom::LastDay { offset } => dim > offset && day == dim - offset,
            QuartzDom::LastWeekday => {
                let Ok(last_date) = jiff::civil::Date::new(year as i16, month as i8, dim as i8)
                else {
                    return false;
                };
                let target = match last_date.weekday().to_sunday_zero_offset() {
                    6 => dim.saturating_sub(1), // Saturday -> Friday
                    0 => dim.saturating_sub(2), // Sunday -> Friday
                    _ => dim,
                };
                day == target
            }
            QuartzDom::NearestWeekday(n) => {
                let clamped = n.min(dim);
                let Ok(ref_date) = jiff::civil::Date::new(year as i16, month as i8, clamped as i8)
                else {
                    return false;
                };
                let target = match ref_date.weekday().to_sunday_zero_offset() {
                    6 => {
                        if clamped > 1 {
                            clamped - 1
                        } else {
                            clamped + 2
                        }
                    }
                    0 => {
                        if clamped < dim {
                            clamped + 1
                        } else {
                            clamped - 2
                        }
                    }
                    _ => clamped,
                };
                day == target
            }
        };

        let dow_ok = match self.dow {
            QuartzDow::Any => true,
            QuartzDow::Bits(b) => b & (1u64 << wd) != 0,
            QuartzDow::LastOfMonth(target_wd) => wd == target_wd && day + 7 > dim,
            QuartzDow::NthOfMonth { weekday, nth } => wd == weekday && (day - 1) / 7 + 1 == nth,
        };

        dom_ok && dow_ok
    }

    #[inline]
    fn next_bit(bits: u64, from: u8, limit: u8) -> Option<u8> {
        if from > limit {
            return None;
        }
        let masked = bits >> from;
        if masked == 0 {
            return None;
        }
        let next = from + masked.trailing_zeros() as u8;
        (next <= limit).then_some(next)
    }

    fn next_after_ms(&self, after_ms: u64) -> Option<u64> {
        let start_sec = (after_ms / 1_000) as i64 + 1;
        let start_dt = self.tz.to_datetime(Timestamp::from_second(start_sec).ok()?);
        let max_yr = self
            .year_filter
            .as_ref()
            .map_or(2100, |yf| yf.max_yr.min(2999));

        let mut y = i32::from(start_dt.year());
        let mut mo = start_dt.month() as u8;
        let mut d = start_dt.day() as u8;
        let mut h = start_dt.hour() as u8;
        let mut m = start_dt.minute() as u8;
        let mut s = start_dt.second() as u8;

        while y <= max_yr {
            if let Some(ref yf) = self.year_filter {
                if !yf.matches(y) {
                    y = yf.next_matching_year_from(y.saturating_add(1))?;
                    (mo, d, h, m, s) = (1, 1, 0, 0, 0);
                    continue;
                }
            }
            let Some(next_mo) = Self::next_bit(self.month, mo, 12) else {
                y += 1;
                (mo, d, h, m, s) = (1, 1, 0, 0, 0);
                continue;
            };
            if next_mo != mo {
                (mo, d, h, m, s) = (next_mo, 1, 0, 0, 0);
            }

            let dim = days_in_calendar_month(y, mo);
            let mut found_day = None;
            for cand_d in d..=dim {
                if self.day_matches(y, mo, cand_d, dim) {
                    found_day = Some(cand_d);
                    break;
                }
            }
            let Some(next_d) = found_day else {
                mo += 1;
                if mo > 12 {
                    y += 1;
                    mo = 1;
                }
                (d, h, m, s) = (1, 0, 0, 0);
                continue;
            };
            if next_d != d {
                (d, h, m, s) = (next_d, 0, 0, 0);
            }

            let Some(next_h) = Self::next_bit(self.hour, h, 23) else {
                d += 1;
                if d > dim {
                    mo += 1;
                    if mo > 12 {
                        y += 1;
                        mo = 1;
                    }
                    d = 1;
                }
                (h, m, s) = (0, 0, 0);
                continue;
            };
            if next_h != h {
                (h, m, s) = (next_h, 0, 0);
            }

            let Some(next_m) = Self::next_bit(self.minute, m, 59) else {
                h += 1;
                if h >= 24 {
                    d += 1;
                    if d > dim {
                        mo += 1;
                        if mo > 12 {
                            y += 1;
                            mo = 1;
                        }
                        d = 1;
                    }
                    h = 0;
                }
                (m, s) = (0, 0);
                continue;
            };
            if next_m != m {
                (m, s) = (next_m, 0);
            }

            let Some(next_s) = Self::next_bit(self.second, s, 59) else {
                m += 1;
                if m >= 60 {
                    h += 1;
                    m = 0;
                    if h >= 24 {
                        d += 1;
                        h = 0;
                        if d > dim {
                            mo += 1;
                            d = 1;
                            if mo > 12 {
                                y += 1;
                                mo = 1;
                            }
                        }
                    }
                }
                s = 0;
                continue;
            };
            s = next_s;

            let civil = jiff::civil::date(y as i16, mo as i8, d as i8).at(
                h as i8,
                m as i8,
                s as i8,
                0,
            );
            let amb = self.tz.to_ambiguous_zoned_datetime(civil);
            if matches!(amb.offset(), AmbiguousOffset::Gap { .. }) {
                h += 1;
                if h >= 24 {
                    d += 1;
                    h = 0;
                    if d > dim {
                        mo += 1;
                        d = 1;
                        if mo > 12 {
                            y += 1;
                            mo = 1;
                        }
                    }
                }
                (m, s) = (0, 0);
                continue;
            }
            let cand_zdt = amb.clone().earlier().ok()?;
            let mut cand_ms = cand_zdt.timestamp().as_millisecond();
            if cand_ms <= after_ms as i64 {
                if let Ok(later_zdt) = amb.later() {
                    let later_ms = later_zdt.timestamp().as_millisecond();
                    if later_ms > after_ms as i64 {
                        cand_ms = later_ms;
                    }
                }
            }
            if cand_ms > after_ms as i64 && cand_ms > 0 {
                return Some(cand_ms as u64);
            }
            s += 1;
            if s >= 60 {
                m += 1;
                s = 0;
            }
        }
        None
    }
}

#[derive(Clone, Debug)]
enum CronInner {
    Compiled(Box<CompiledSpec>),
    Quartz(Box<QuartzCron>),
    IntervalMs(u64),
}

/// Timezone-aware Cron wrapper backed by `schedule_spec::CompiledSpec` + `jiff::tz::TimeZone`
/// (plus Temporal `@every <dur>`, 6/7-field Temporal year constraints such as `"30 9 * * * 2030"`,
/// and Quartz `L`/`W`/`#` extensions).
#[derive(Clone, Debug)]
pub struct CronSpec {
    inner: CronInner,
    tz: TimeZone,
}

impl CronSpec {
    pub fn parse(raw: &str) -> Result<Self, String> {
        Self::parse_with_timezone(raw, None)
    }

    pub fn parse_with_timezone(raw: &str, explicit_tz: Option<&str>) -> Result<Self, String> {
        let (inline_tz, expr) = split_inline_tz_prefix(raw);
        if expr.is_empty() {
            return Err("empty cron expression".into());
        }
        let tz_name = explicit_tz
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(inline_tz)
            .unwrap_or("UTC");
        let tz = crate::schedule_spec::lookup_iana_timezone(tz_name)
            .map_err(|_| format!("invalid IANA timezone '{tz_name}'"))?;

        if expr.to_ascii_lowercase().starts_with("@every ") {
            let (ms, _) = parse_interval_spec(expr, None)?;
            return Ok(Self {
                inner: CronInner::IntervalMs(ms.max(1_000)),
                tz,
            });
        }

        let expanded = if expr.starts_with('@') {
            expand_cron_nickname(expr)
                .ok_or_else(|| format!("invalid cron expression '{raw}': unknown alias '{expr}'"))?
        } else {
            expr
        };

        // Strict lexical validation (`V3-C1`): reject empty comma list items or malformed tokens.
        let raw_fields: Vec<&str> = expanded.split_whitespace().collect();
        if raw_fields.len() < 5 || raw_fields.len() > 7 {
            return Err(format!(
                "invalid cron expression '{raw}': expected 5, 6, or 7 fields, got {}",
                raw_fields.len()
            ));
        }
        for f in &raw_fields {
            if f.is_empty()
                || f.starts_with(',')
                || f.ends_with(',')
                || f.contains(",,")
                || f.starts_with('/')
                || f.ends_with('/')
                || f.starts_with('-')
                || f.ends_with('-')
            {
                return Err(format!(
                    "invalid cron expression '{raw}': malformed field '{f}'"
                ));
            }
            for item in f.split(',') {
                if item.is_empty()
                    || item.starts_with('/')
                    || item.ends_with('/')
                    || item.starts_with('-')
                    || item.ends_with('-')
                {
                    return Err(format!(
                        "invalid cron expression '{raw}': malformed list item '{item}' in '{f}'"
                    ));
                }
            }
        }

        let (sec, min, hr, dom, mon, dow, year_str, year_filter) = match raw_fields.len() {
            5 => (
                "0",
                raw_fields[0],
                raw_fields[1],
                raw_fields[2],
                raw_fields[3],
                raw_fields[4],
                None,
                None,
            ),
            6 => {
                if let Some(yf) = YearFilter::parse_token(raw_fields[5]) {
                    // Temporal 6-field cron with trailing 4-digit year: `min hr dom mon dow year` (`sec = 0`).
                    (
                        "0",
                        raw_fields[0],
                        raw_fields[1],
                        raw_fields[2],
                        raw_fields[3],
                        raw_fields[4],
                        Some(raw_fields[5]),
                        Some(yf),
                    )
                } else {
                    // Legacy 6-field cron with leading seconds: `sec min hr dom mon dow`.
                    (
                        raw_fields[0],
                        raw_fields[1],
                        raw_fields[2],
                        raw_fields[3],
                        raw_fields[4],
                        raw_fields[5],
                        None,
                        None,
                    )
                }
            }
            7 => {
                let Some(yf) = YearFilter::parse_token(raw_fields[6]) else {
                    return Err(format!(
                        "invalid 7-field cron expression '{raw}': invalid year field '{}'",
                        raw_fields[6]
                    ));
                };
                (
                    raw_fields[0],
                    raw_fields[1],
                    raw_fields[2],
                    raw_fields[3],
                    raw_fields[4],
                    raw_fields[5],
                    Some(raw_fields[6]),
                    Some(yf),
                )
            }
            _ => unreachable!(),
        };

        let dom_has_quartz = dom
            .bytes()
            .any(|b| matches!(b.to_ascii_uppercase(), b'L' | b'W'));
        let dow_has_quartz = dow.contains('#')
            || dow
                .bytes()
                .last()
                .is_some_and(|b| b.eq_ignore_ascii_case(&b'L'));
        let year_outside_temporal = year_filter.as_ref().is_some_and(|yf| {
            yf.ranges.iter().any(|&(s, e, _)| {
                s < crate::schedule_spec::MIN_CALENDAR_YEAR
                    || e > crate::schedule_spec::MAX_CALENDAR_YEAR
            })
        });

        let inner = if dom_has_quartz || dow_has_quartz || year_outside_temporal {
            let qc = QuartzCron::parse(sec, min, hr, dom, mon, dow, year_filter, tz.clone())
                .map_err(|e| format!("invalid cron expression '{raw}': {e}"))?;
            CronInner::Quartz(Box::new(qc))
        } else {
            let norm_q = |s: &str| {
                if s == "?" {
                    "*".to_string()
                } else {
                    s.to_string()
                }
            };
            let cal = sched_v1::CalendarSpec {
                second: sec.to_string(),
                minute: min.to_string(),
                hour: hr.to_string(),
                day_of_month: norm_q(dom),
                month: mon.to_string(),
                year: year_str.unwrap_or_default().to_string(),
                day_of_week: norm_q(dow),
                comment: String::new(),
            };
            let sched_spec = sched_v1::ScheduleSpec {
                calendar: vec![cal],
                timezone_name: if tz_name == "UTC" {
                    String::new()
                } else {
                    tz_name.to_string()
                },
                ..Default::default()
            };
            let compiled = CompiledSpec::new(&sched_spec)
                .map_err(|e| format!("invalid cron expression '{raw}': {e}"))?;
            CronInner::Compiled(Box::new(compiled))
        };

        let spec = Self { inner, tz };
        if spec.next_after_ms(0).is_none() {
            return Err(format!(
                "impossible calendar date in cron expression '{raw}' (never fires within valid calendar bounds)"
            ));
        }
        Ok(spec)
    }

    #[inline]
    pub fn timezone(&self) -> &TimeZone {
        &self.tz
    }

    /// Compute the next occurrence strictly after `after_ms` in the configured IANA timezone.
    pub fn next_after_ms(&self, after_ms: u64) -> Option<u64> {
        match &self.inner {
            CronInner::IntervalMs(iv) => Some(after_ms.saturating_add(*iv)),
            CronInner::Compiled(spec) => {
                let after_i64 = i64::try_from(after_ms).ok()?;
                let next = spec.get_next_time("", after_i64).ok()??;
                (next.nominal_ms > 0).then_some(next.nominal_ms as u64)
            }
            CronInner::Quartz(qc) => qc.next_after_ms(after_ms),
        }
    }
}

pub(crate) fn encode_b64_proto<M: Message>(msg: &M) -> String {
    base64::engine::general_purpose::STANDARD.encode(msg.encode_to_vec())
}

pub(crate) fn decode_b64_proto<M: Message + Default>(raw: &str, what: &str) -> Result<M, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(raw.trim().as_bytes())
        .map_err(|e| format!("invalid base64 {what}: {e}"))?;
    M::decode(bytes.as_slice()).map_err(|e| format!("invalid protobuf {what}: {e}"))
}

/// The single-entry form always names a time zone, and "UTC" there is the default rather
/// than a choice, so it is not reported back as one.
fn simple_timezone_name(timezone: &str) -> &str {
    let tz = timezone.trim();
    if tz == "UTC" {
        ""
    } else {
        tz
    }
}

/// A cron string of the single-entry form, rewritten in Temporal's field layout. That form
/// reads six fields seconds-first unless the last one is a year, and takes `?` for `*`.
fn simple_cron_in_temporal_layout(expr: &str) -> String {
    let trimmed = expr.trim();
    if trimmed.starts_with('@') {
        return trimmed.to_string();
    }
    let mut fields: Vec<String> = trimmed
        .split_whitespace()
        .map(|f| f.replace('?', "*"))
        .collect();
    if fields.len() == 6 && YearFilter::parse_token(&fields[5]).is_none() {
        fields.push("*".to_string());
    }
    fields.join(" ")
}

fn simple_interval_ms(item: &ScheduleItem) -> u64 {
    item.interval_ms
        .or_else(|| parse_interval_spec(&item.spec_expr, None).ok().map(|x| x.0))
        .unwrap_or(60_000)
        .max(200)
}

/// How the action times of one stored schedule are computed.
pub(crate) enum ItemTimes {
    Spec(Box<CompiledSpec>),
    /// A stored cron string in syntax that only the cron library has (`L`, `W`, `#`).
    /// Temporal's model cannot express it, so it keeps the evaluator it was created with.
    LibraryCron {
        cron: Box<CronSpec>,
        expr: String,
        timezone: String,
    },
}

impl ItemTimes {
    pub(crate) fn for_item(item: &ScheduleItem) -> Result<Self, String> {
        if !item.spec_proto_b64.trim().is_empty() {
            let spec: sched_v1::ScheduleSpec =
                decode_b64_proto(&item.spec_proto_b64, "schedule spec")?;
            return CompiledSpec::new(&spec).map(|c| Self::Spec(Box::new(c)));
        }
        let timezone = simple_timezone_name(&item.timezone);
        match item.spec_kind.as_str() {
            "manual" => CompiledSpec::new(&sched_v1::ScheduleSpec {
                timezone_name: timezone.to_string(),
                ..Default::default()
            })
            .map(|c| Self::Spec(Box::new(c))),
            "cron" => Self::for_simple_cron(&item.spec_expr, &item.timezone),
            _ => Ok(Self::Spec(Box::new(CompiledSpec::from_millis_interval(
                simple_interval_ms(item),
                item.interval_phase_ms,
                timezone,
            )))),
        }
    }

    fn for_simple_cron(expr: &str, timezone: &str) -> Result<Self, String> {
        let spec = sched_v1::ScheduleSpec {
            cron_string: vec![simple_cron_in_temporal_layout(expr)],
            timezone_name: simple_timezone_name(timezone).to_string(),
            ..Default::default()
        };
        let spec_err = match CompiledSpec::new(&spec) {
            Ok(compiled) => return Ok(Self::Spec(Box::new(compiled))),
            Err(e) => e,
        };
        // The single-entry form takes `@every` below Temporal's one-second floor.
        if expr.trim().to_ascii_lowercase().starts_with("@every ") {
            let (interval_ms, _) = parse_interval_spec(expr, None)?;
            return Ok(Self::Spec(Box::new(CompiledSpec::from_millis_interval(
                interval_ms.max(1_000),
                0,
                simple_timezone_name(timezone),
            ))));
        }
        // Not expressible as a structured calendar: the string stays with the cron library
        // if that is where it came from, and otherwise the model's error is the answer.
        let Ok(cron) = CronSpec::parse_with_timezone(expr, Some(timezone)) else {
            return Err(spec_err);
        };
        Ok(Self::LibraryCron {
            cron: Box::new(cron),
            expr: expr.trim().to_string(),
            timezone: timezone.to_string(),
        })
    }

    /// The first action time strictly after `after_ms`.
    pub(crate) fn next_after(
        &self,
        jitter_seed: &str,
        after_ms: u64,
    ) -> Result<Option<NextTime>, ComputeLimitExceeded> {
        match self {
            Self::Spec(spec) => {
                spec.get_next_time(jitter_seed, i64::try_from(after_ms).unwrap_or(i64::MAX))
            }
            Self::LibraryCron { cron, .. } => Ok(cron.next_after_ms(after_ms).map(|ms| NextTime {
                nominal_ms: ms as i64,
                next_ms: ms as i64,
            })),
        }
    }

    /// The spec as `DescribeSchedule` reports it: the canonical form with defaults filled in.
    pub(crate) fn described_spec(&self) -> sched_v1::ScheduleSpec {
        match self {
            Self::Spec(spec) => {
                let mut described = spec.canonical_form().clone();
                clean_spec(&mut described);
                described
            }
            Self::LibraryCron { expr, timezone, .. } => sched_v1::ScheduleSpec {
                cron_string: vec![expr.clone()],
                timezone_name: simple_timezone_name(timezone).to_string(),
                ..Default::default()
            },
        }
    }
}

/// What a build that predates `spec_proto_b64` should run for a spec: its first interval, or
/// else its first calendar as a seconds-first cron string. Nothing when there is no action.
pub(crate) struct SimpleSpecFields {
    pub spec_kind: String,
    pub spec_expr: String,
    pub timezone: String,
    pub interval_ms: Option<u64>,
    pub interval_phase_ms: u64,
}

fn format_calendar_ranges(ranges: &[sched_v1::Range], wildcard: &str) -> String {
    if ranges.is_empty() {
        return wildcard.to_string();
    }
    let parts: Vec<String> = ranges
        .iter()
        .map(|r| {
            let end = r.end.max(r.start);
            let step = r.step.max(1);
            match (r.start == end, step == 1) {
                (true, true) => format!("{}", r.start),
                (false, true) => format!("{}-{end}", r.start),
                _ => format!("{}-{end}/{step}", r.start),
            }
        })
        .collect();
    parts.join(",")
}

pub(crate) fn simple_fields_for_spec(
    canonical: &sched_v1::ScheduleSpec,
    has_action: bool,
) -> SimpleSpecFields {
    // "Local" is Go's name for the server's zone, which the previous build cannot parse.
    let timezone = match canonical.timezone_name.trim() {
        "" | "Local" => default_timezone(),
        name => name.to_string(),
    };
    let manual = |timezone: String| SimpleSpecFields {
        spec_kind: "manual".to_string(),
        spec_expr: String::new(),
        timezone,
        interval_ms: None,
        interval_phase_ms: 0,
    };
    if !has_action {
        return manual(timezone);
    }
    let millis = |d: Option<&prost_types::Duration>| {
        d.map_or(0, |d| {
            (d.seconds.max(0) as u64)
                .saturating_mul(1_000)
                .saturating_add((d.nanos.max(0) as u64) / 1_000_000)
        })
    };
    if let Some(iv) = canonical.interval.first() {
        let interval_ms = millis(iv.interval.as_ref()).max(1_000);
        return SimpleSpecFields {
            spec_kind: "interval".to_string(),
            spec_expr: format!("every {interval_ms}ms"),
            timezone,
            interval_ms: Some(interval_ms),
            interval_phase_ms: millis(iv.phase.as_ref()),
        };
    }
    let Some(cal) = canonical.structured_calendar.first() else {
        return manual(timezone);
    };
    let mut expr = format!(
        "{} {} {} {} {} {}",
        format_calendar_ranges(&cal.second, "0"),
        format_calendar_ranges(&cal.minute, "0"),
        format_calendar_ranges(&cal.hour, "0"),
        format_calendar_ranges(&cal.day_of_month, "*"),
        format_calendar_ranges(&cal.month, "*"),
        format_calendar_ranges(&cal.day_of_week, "*"),
    );
    if !cal.year.is_empty() {
        expr.push(' ');
        expr.push_str(&format_calendar_ranges(&cal.year, "*"));
    }
    SimpleSpecFields {
        spec_kind: "cron".to_string(),
        spec_expr: expr,
        timezone,
        interval_ms: None,
        interval_phase_ms: 0,
    }
}

/// Jitter is derived from this, so it has to be the same on every node and for every query.
fn jitter_seed(item: &ScheduleItem) -> String {
    format!("{}-{}", item.namespace, item.schedule_id)
}

pub(crate) fn catchup_window_ms(item: &ScheduleItem) -> u64 {
    item.catchup_window_ms
        .map_or(DEFAULT_CATCHUP_WINDOW_MS, |ms| ms.max(MIN_CATCHUP_WINDOW_MS))
}

/// Why the action times of a schedule could not be computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ActionTimesError {
    /// The stored spec cannot be read or compiled.
    InvalidSpec(String),
    /// The search evaluated Temporal's maximum number of excluded candidates.
    ComputeLimit,
}

impl ActionTimesError {
    pub(crate) fn message(&self) -> String {
        match self {
            Self::InvalidSpec(e) => e.clone(),
            Self::ComputeLimit => crate::schedule_spec::ERR_SPEC_LIMIT_HIT.to_string(),
        }
    }
}

/// The action times of `item` strictly after `after_ms` and up to `end_ms` inclusive, at most
/// `max_count` of them. Pausing does not change them.
pub(crate) fn action_times_for_item(
    item: &ScheduleItem,
    after_ms: u64,
    end_ms: u64,
    max_count: usize,
) -> Result<Vec<NextTime>, ActionTimesError> {
    let times = ItemTimes::for_item(item).map_err(ActionTimesError::InvalidSpec)?;
    let seed = jitter_seed(item);
    let end = i64::try_from(end_ms).unwrap_or(i64::MAX);
    let mut out = Vec::new();
    let mut after = after_ms;
    while out.len() < max_count {
        let next = times
            .next_after(&seed, after)
            .map_err(|ComputeLimitExceeded| ActionTimesError::ComputeLimit)?;
        let Some(next) = next.filter(|n| n.next_ms <= end) else {
            break;
        };
        out.push(next);
        after = next.next_ms.max(0) as u64;
    }
    Ok(out)
}

/// Sets when the schedule is next due: its first action time after `after_ms`, or never while
/// it is paused, has no action or has used up its actions. A spec that cannot be evaluated
/// stops the schedule and says why in `last_error`.
fn set_next_run(item: &mut ScheduleItem, after_ms: u64) {
    item.next_run_at_ms = None;
    item.next_nominal_at_ms = None;
    if item.paused || item.no_action || (item.limited_actions && item.remaining_actions <= 0) {
        return;
    }
    if item.compute_limit_hit {
        return;
    }
    let times = match ItemTimes::for_item(item) {
        Ok(times) => times,
        Err(e) => {
            item.last_error = Some(e);
            return;
        }
    };
    let next = match times.next_after(&jitter_seed(item), after_ms) {
        Ok(Some(next)) => next,
        Ok(None) => return,
        Err(ComputeLimitExceeded) => {
            item.compute_limit_hit = true;
            item.last_error = Some(COMPUTE_LIMIT_MESSAGE.to_string());
            return;
        }
    };
    item.next_run_at_ms = u64::try_from(next.next_ms).ok();
    item.next_nominal_at_ms = (next.nominal_ms != next.next_ms)
        .then(|| u64::try_from(next.nominal_ms).ok())
        .flatten();
}

/// Whether the spec produces `nominal_ms`. A stored due time can be stale: a build with other
/// cron semantics may have computed it, and the schedule must not act on a time its spec
/// does not have.
fn produces_time(item: &ScheduleItem, nominal_ms: u64) -> bool {
    let Ok(times) = ItemTimes::for_item(item) else {
        return false;
    };
    let wanted = i64::try_from(nominal_ms).unwrap_or(i64::MAX);
    matches!(
        times.next_after(&jitter_seed(item), nominal_ms.saturating_sub(1)),
        Ok(Some(next)) if next.nominal_ms == wanted
    )
}

fn is_due(item: &ScheduleItem, now_ms: u64) -> bool {
    !item.paused
        && !(item.limited_actions && item.remaining_actions <= 0)
        && item.next_run_at_ms.is_some_and(|due| now_ms >= due)
}

fn push_buffered_start(item: &mut ScheduleItem, nominal_ms: u64, manual: bool, cap: usize) {
    if item.buffered_starts.len() >= cap {
        item.overlap_skipped = item.overlap_skipped.saturating_add(1);
        return;
    }
    item.buffered_starts.push(nominal_ms);
    if manual && !item.buffered_manual.contains(&nominal_ms) {
        item.buffered_manual.push(nominal_ms);
    }
}

fn pop_buffered_start(item: &mut ScheduleItem, nominal_ms: u64) {
    if item.buffered_starts.first() == Some(&nominal_ms) {
        item.buffered_starts.remove(0);
    }
    if !item.buffered_starts.contains(&nominal_ms) {
        item.buffered_manual.retain(|t| *t != nominal_ms);
    }
}

/// The search attributes Temporal adds to every workflow a schedule starts.
fn scheduled_search_attributes(
    action_attributes: Option<SearchAttributes>,
    schedule_id: &str,
    nominal_ms: u64,
) -> SearchAttributes {
    let json_payload = |kind: &str, json: String| Payload {
        metadata: [
            ("encoding".to_string(), b"json/plain".to_vec()),
            ("type".to_string(), kind.as_bytes().to_vec()),
        ]
        .into_iter()
        .collect(),
        data: json.into_bytes(),
        ..Default::default()
    };
    let nominal_second = DateTimePrinter::new()
        .precision(Some(0))
        .timestamp_to_string(
            &Timestamp::from_second((nominal_ms / 1_000) as i64)
                .unwrap_or(Timestamp::UNIX_EPOCH),
        );
    let mut attributes = action_attributes.unwrap_or_default();
    attributes.indexed_fields.insert(
        "TemporalScheduledStartTime".to_string(),
        json_payload("Datetime", format!("\"{nominal_second}\"")),
    );
    attributes.indexed_fields.insert(
        "TemporalScheduledById".to_string(),
        json_payload(
            "Keyword",
            serde_json::Value::String(schedule_id.to_string()).to_string(),
        ),
    );
    attributes
}

#[inline]
fn due_index_key(item: &ScheduleItem) -> Option<(u64, String, String)> {
    if item.paused || (item.limited_actions && item.remaining_actions <= 0) {
        return None;
    }
    let next_ms = item.next_run_at_ms?;
    let eff_ms = next_ms.max(item.retry_not_before_ms.unwrap_or(0));
    Some((eff_ms, item.namespace.clone(), item.schedule_id.clone()))
}

#[inline]
fn buffered_index_key(item: &ScheduleItem) -> Option<(u64, String, String)> {
    if item.buffered_starts.is_empty() {
        return None;
    }
    Some((
        item.retry_not_before_ms.unwrap_or(0),
        item.namespace.clone(),
        item.schedule_id.clone(),
    ))
}

#[derive(Default)]
struct ScheduleState {
    by_key: HashMap<(String, String), ScheduleItem>,
    ns_counts: HashMap<String, usize>,
    due_index: BTreeSet<(u64, String, String)>,
    buffered_index: BTreeSet<(u64, String, String)>,
}

impl ScheduleState {
    fn upsert(&mut self, item: ScheduleItem) {
        let key = (item.namespace.clone(), item.schedule_id.clone());
        if let Some(old) = self.by_key.remove(&key) {
            if let Some(dk) = due_index_key(&old) {
                self.due_index.remove(&dk);
            }
            if let Some(bk) = buffered_index_key(&old) {
                self.buffered_index.remove(&bk);
            }
        } else {
            *self.ns_counts.entry(item.namespace.clone()).or_insert(0) += 1;
        }
        if let Some(dk) = due_index_key(&item) {
            self.due_index.insert(dk);
        }
        if let Some(bk) = buffered_index_key(&item) {
            self.buffered_index.insert(bk);
        }
        self.by_key.insert(key, item);
    }

    fn remove(&mut self, namespace: &str, schedule_id: &str) -> Option<ScheduleItem> {
        let key = (namespace.to_string(), schedule_id.to_string());
        let old = self.by_key.remove(&key)?;
        if let Some(dk) = due_index_key(&old) {
            self.due_index.remove(&dk);
        }
        if let Some(bk) = buffered_index_key(&old) {
            self.buffered_index.remove(&bk);
        }
        if let Some(cnt) = self.ns_counts.get_mut(&old.namespace) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.ns_counts.remove(&old.namespace);
            }
        }
        Some(old)
    }

    fn replace_all(&mut self, items: Vec<ScheduleItem>) {
        self.by_key.clear();
        self.ns_counts.clear();
        self.due_index.clear();
        self.buffered_index.clear();
        for item in items {
            self.upsert(item);
        }
    }

    fn get_exact(&self, namespace: &str, schedule_id: &str) -> Option<&ScheduleItem> {
        self.by_key
            .get(&(namespace.to_string(), schedule_id.to_string()))
    }

    fn resolve_key(&self, namespace: &str, schedule_id: &str) -> Option<(String, String)> {
        if namespace == "*" {
            self.by_key
                .keys()
                .find(|(_, sid)| sid == schedule_id)
                .cloned()
        } else {
            let k = (namespace.to_string(), schedule_id.to_string());
            self.by_key.contains_key(&k).then_some(k)
        }
    }

    fn count_namespace(&self, ns: &str) -> usize {
        let trimmed = ns.trim();
        if trimmed.is_empty() || trimmed == "*" {
            self.by_key.len()
        } else {
            self.ns_counts.get(trimmed).copied().unwrap_or(0)
        }
    }
}

fn open_schedule_db_writer(path: &Path) -> Result<Connection, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create schedule db dir '{}': {e}", parent.display()))?;
    }
    let conn = Connection::open(path)
        .map_err(|e| format!("failed to open schedule sqlite '{}': {e}", path.display()))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA journal_size_limit = 33554432;
         PRAGMA wal_autocheckpoint = 1000;
         PRAGMA busy_timeout = 5000;",
    )
    .map_err(|e| format!("failed to configure schedule sqlite '{}': {e}", path.display()))?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schedules (
             namespace TEXT NOT NULL,
             schedule_id TEXT NOT NULL,
             created_at_ms INTEGER NOT NULL,
             next_run_at_ms INTEGER,
             paused INTEGER NOT NULL DEFAULT 0,
             item_json TEXT NOT NULL,
             PRIMARY KEY (namespace, schedule_id)
         ) WITHOUT ROWID;
         CREATE INDEX IF NOT EXISTS idx_schedules_ns_created
             ON schedules (namespace, created_at_ms DESC, schedule_id ASC);
         CREATE TABLE IF NOT EXISTS schedule_meta (
             k TEXT PRIMARY KEY,
             v INTEGER NOT NULL
         ) WITHOUT ROWID;",
    )
    .map_err(|e| format!("failed to initialize schedule sqlite schema '{}': {e}", path.display()))?;
    Ok(conn)
}

fn open_schedule_db_reader(path: &Path) -> Result<Connection, String> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)
        .map_err(|e| format!("failed to open schedule sqlite reader '{}': {e}", path.display()))?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| format!("failed to configure schedule sqlite reader '{}': {e}", path.display()))?;
    Ok(conn)
}

fn sqlite_row_count(conn: &Connection) -> Result<i64, String> {
    conn.query_row("SELECT COUNT(*) FROM schedules", [], |r| r.get(0))
        .map_err(|e| format!("failed to count schedules table: {e}"))
}

fn sqlite_upsert_item(
    conn: &mut Connection,
    item: &ScheduleItem,
    item_json: &str,
    version: u64,
) -> Result<(), String> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| format!("failed to begin schedule upsert tx: {e}"))?;
    tx.execute(
        "INSERT OR REPLACE INTO schedules
             (namespace, schedule_id, created_at_ms, next_run_at_ms, paused, item_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            item.namespace,
            item.schedule_id,
            item.created_at_ms as i64,
            item.next_run_at_ms.map(|v| v as i64),
            if item.paused { 1i64 } else { 0i64 },
            item_json,
        ],
    )
    .map_err(|e| format!("failed to upsert schedule row: {e}"))?;
    tx.execute(
        "INSERT OR REPLACE INTO schedule_meta (k, v) VALUES ('version', ?1)",
        params![version as i64],
    )
    .map_err(|e| format!("failed to update schedule_meta version: {e}"))?;
    tx.commit()
        .map_err(|e| format!("failed to commit schedule upsert tx: {e}"))
}

fn sqlite_delete_item(
    conn: &mut Connection,
    namespace: &str,
    schedule_id: &str,
    version: u64,
) -> Result<(), String> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| format!("failed to begin schedule delete tx: {e}"))?;
    tx.execute(
        "DELETE FROM schedules WHERE namespace = ?1 AND schedule_id = ?2",
        params![namespace, schedule_id],
    )
    .map_err(|e| format!("failed to delete schedule row: {e}"))?;
    tx.execute(
        "INSERT OR REPLACE INTO schedule_meta (k, v) VALUES ('version', ?1)",
        params![version as i64],
    )
    .map_err(|e| format!("failed to update schedule_meta version: {e}"))?;
    tx.commit()
        .map_err(|e| format!("failed to commit schedule delete tx: {e}"))
}

fn sqlite_replace_all(
    conn: &mut Connection,
    items: &[ScheduleItem],
    version: u64,
) -> Result<(), String> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| format!("failed to begin schedule bulk replace tx: {e}"))?;
    tx.execute("DELETE FROM schedules", [])
        .map_err(|e| format!("failed to clear schedules table: {e}"))?;
    {
        let mut stmt = tx
            .prepare(
                "INSERT OR REPLACE INTO schedules
                     (namespace, schedule_id, created_at_ms, next_run_at_ms, paused, item_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .map_err(|e| format!("failed to prepare schedule bulk insert: {e}"))?;
        for item in items {
            let item_json = serde_json::to_string(item)
                .map_err(|e| format!("failed to serialize schedule '{}': {e}", item.schedule_id))?;
            stmt.execute(params![
                item.namespace,
                item.schedule_id,
                item.created_at_ms as i64,
                item.next_run_at_ms.map(|v| v as i64),
                if item.paused { 1i64 } else { 0i64 },
                item_json,
            ])
            .map_err(|e| format!("failed to bulk-insert schedule '{}': {e}", item.schedule_id))?;
        }
    }
    tx.execute(
        "INSERT OR REPLACE INTO schedule_meta (k, v) VALUES ('version', ?1)",
        params![version as i64],
    )
    .map_err(|e| format!("failed to update schedule_meta version: {e}"))?;
    tx.commit()
        .map_err(|e| format!("failed to commit schedule bulk replace tx: {e}"))
}

fn sqlite_load_all(conn: &Connection) -> Result<(Vec<ScheduleItem>, u64), String> {
    let mut stmt = conn
        .prepare("SELECT item_json FROM schedules")
        .map_err(|e| format!("failed to prepare schedule load query: {e}"))?;
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| format!("failed to query schedules table: {e}"))?;
    let mut items = Vec::new();
    for row in rows {
        let raw = row.map_err(|e| format!("failed to read schedule row: {e}"))?;
        let item: ScheduleItem = serde_json::from_str(&raw)
            .map_err(|e| format!("corrupt schedule row JSON in sqlite: {e}"))?;
        items.push(item);
    }
    let ver_opt: Option<i64> = conn
        .query_row(
            "SELECT v FROM schedule_meta WHERE k = 'version'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("failed to read schedule_meta version: {e}"))?;
    let version = ver_opt.map(|v| v.max(0) as u64).unwrap_or(0);
    Ok((items, version))
}

enum DispatchOutcome {
    Started(ScheduleRunRecord),
    SkippedOverlap,
    BufferedOverlap,
    PermanentReject(String),
    TransientError(String),
}

struct ScheduleInner {
    state: RwLock<ScheduleState>,
    writer_db: std::sync::Mutex<Option<Connection>>,
    reader_db: Option<std::sync::Mutex<Connection>>,
    db_path: Option<PathBuf>,
    load_error: RwLock<Option<String>>,
    sched_version: AtomicU64,
    shards: Vec<ShardEdgeHandle>,
    local_grpc_url: String,
    internal_auth_key: Option<String>,
    visibility: VisibilityEngine,
    tenant_auth: RwLock<Option<SingleNodeAuth>>,
    client_cache: tokio::sync::Mutex<Option<FluxTemporalClient>>,
    known_closed_runs: RwLock<HashSet<(String, String, String)>>,
    last_buffered_check_ms: RwLock<HashMap<(String, String), u64>>,
}

impl ScheduleInner {
    fn check_healthy_store(&self) -> Result<(), String> {
        if let Some(ref err) = *self.load_error.read().unwrap_or_else(|e| e.into_inner()) {
            return Err(err.clone());
        }
        Ok(())
    }

    /// Atomically persists a single newly created schedule row to SQLite WAL *before* mutating
    /// in-memory `ScheduleState`. Enforces both duplicate-ID and configurable per-namespace cap.
    fn commit_insert(&self, item: ScheduleItem) -> Result<(ScheduleItem, ScheduleDelta), String> {
        self.check_healthy_store()?;
        let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
        {
            let state = self.state.read().unwrap_or_else(|e| e.into_inner());
            if state
                .get_exact(&item.namespace, &item.schedule_id)
                .is_some()
            {
                return Err(format!(
                    "schedule '{}' already exists in namespace '{}'",
                    item.schedule_id, item.namespace
                ));
            }
            let limit = max_schedules_per_namespace();
            let ns_count = state.ns_counts.get(&item.namespace).copied().unwrap_or(0);
            if ns_count >= limit {
                return Err(format!(
                    "maximum schedules per namespace ({limit}) exceeded for '{}'",
                    item.namespace
                ));
            }
        }
        let item_json = serde_json::to_string(&item).map_err(|e| e.to_string())?;
        let next_ver = self.sched_version.load(Ordering::Acquire).saturating_add(1);
        if let Some(ref mut conn) = *db_guard {
            sqlite_upsert_item(conn, &item, &item_json, next_ver)?;
        }
        self.sched_version.store(next_ver, Ordering::Release);
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .upsert(item.clone());
        let delta = ScheduleDelta::Upsert {
            version: next_ver,
            item_json: item_json.into_bytes(),
        };
        Ok((item, delta))
    }

    /// Atomically mutates and persists a single existing schedule row to SQLite WAL *before*
    /// updating in-memory `ScheduleState`. If `mutate` returns `(out, false)`, no write occurs.
    fn commit_update_one<F, R>(
        &self,
        namespace: &str,
        schedule_id: &str,
        mutate: F,
    ) -> Result<(R, Option<ScheduleDelta>), String>
    where
        F: FnOnce(Option<&mut ScheduleItem>) -> Result<(R, bool), String>,
    {
        self.check_healthy_store()?;
        let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
        let mut candidate: Option<ScheduleItem> = {
            let state = self.state.read().unwrap_or_else(|e| e.into_inner());
            state
                .resolve_key(namespace, schedule_id)
                .and_then(|k| state.by_key.get(&k).cloned())
        };
        let (out, changed) = mutate(candidate.as_mut())?;
        if !changed {
            return Ok((out, None));
        }
        let Some(updated) = candidate else {
            return Ok((out, None));
        };
        let item_json = serde_json::to_string(&updated).map_err(|e| e.to_string())?;
        let next_ver = self.sched_version.load(Ordering::Acquire).saturating_add(1);
        if let Some(ref mut conn) = *db_guard {
            sqlite_upsert_item(conn, &updated, &item_json, next_ver)?;
        }
        self.sched_version.store(next_ver, Ordering::Release);
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .upsert(updated);
        let delta = ScheduleDelta::Upsert {
            version: next_ver,
            item_json: item_json.into_bytes(),
        };
        Ok((out, Some(delta)))
    }

    /// Atomically deletes a single schedule row from SQLite WAL *before* removing it from
    /// in-memory `ScheduleState`.
    fn commit_delete_one(
        &self,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<(Option<String>, Option<ScheduleDelta>), String> {
        self.check_healthy_store()?;
        let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
        let resolved = {
            let state = self.state.read().unwrap_or_else(|e| e.into_inner());
            state.resolve_key(namespace, schedule_id)
        };
        let Some((found_ns, found_id)) = resolved else {
            return Ok((None, None));
        };
        let next_ver = self.sched_version.load(Ordering::Acquire).saturating_add(1);
        if let Some(ref mut conn) = *db_guard {
            sqlite_delete_item(conn, &found_ns, &found_id, next_ver)?;
        }
        self.sched_version.store(next_ver, Ordering::Release);
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&found_ns, &found_id);
        let delta = ScheduleDelta::Delete {
            version: next_ver,
            namespace: found_ns.clone(),
            schedule_id: found_id,
        };
        Ok((Some(found_ns), Some(delta)))
    }

    fn apply_follower_delta(&self, delta: &ScheduleDelta) -> Result<(), String> {
        let version = delta.version();
        if version <= self.sched_version.load(Ordering::Acquire) {
            return Ok(());
        }
        match delta {
            ScheduleDelta::Upsert { item_json, .. } => {
                let item: ScheduleItem = serde_json::from_slice(item_json)
                    .map_err(|e| format!("invalid replicated schedule delta item: {e}"))?;
                let json_str = std::str::from_utf8(item_json)
                    .map_err(|e| format!("invalid utf8 in replicated schedule delta: {e}"))?;
                let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
                if version <= self.sched_version.load(Ordering::Acquire) {
                    return Ok(());
                }
                if self
                    .load_error
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_none()
                {
                    if let Some(ref mut conn) = *db_guard {
                        sqlite_upsert_item(conn, &item, json_str, version)?;
                    }
                }
                self.state
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .upsert(item);
                self.sched_version.store(version, Ordering::Release);
                Ok(())
            }
            ScheduleDelta::Delete {
                namespace,
                schedule_id,
                ..
            } => {
                let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
                if version <= self.sched_version.load(Ordering::Acquire) {
                    return Ok(());
                }
                if self
                    .load_error
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_none()
                {
                    if let Some(ref mut conn) = *db_guard {
                        sqlite_delete_item(conn, namespace, schedule_id, version)?;
                    }
                }
                self.state
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(namespace, schedule_id);
                self.sched_version.store(version, Ordering::Release);
                Ok(())
            }
        }
    }

    fn apply_follower_snapshot(&self, version: u64, json_bytes: &[u8]) -> Result<(), String> {
        let cur = self.sched_version.load(Ordering::Acquire);
        if version <= cur {
            return Ok(());
        }
        let parsed: Vec<ScheduleItem> = serde_json::from_slice(json_bytes)
            .map_err(|e| format!("invalid replicated schedule snapshot: {e}"))?;
        let mut db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
        if version <= self.sched_version.load(Ordering::Acquire) {
            return Ok(());
        }
        if self
            .load_error
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
        {
            if let Some(ref mut conn) = *db_guard {
                sqlite_replace_all(conn, &parsed, version)?;
            }
        }
        self.state
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .replace_all(parsed);
        self.sched_version.store(version, Ordering::Release);
        Ok(())
    }

    fn snapshot_all_json(&self) -> Result<(u64, Vec<u8>), String> {
        let ver = self.sched_version.load(Ordering::Acquire);
        let items: Vec<ScheduleItem> = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            guard.by_key.values().cloned().collect()
        };
        let bytes = serde_json::to_vec(&items).map_err(|e| e.to_string())?;
        Ok((ver, bytes))
    }

    async fn replicate_delta_if_leader(&self, delta: ScheduleDelta) {
        if let Some(s0) = self.shards.first() {
            if s0.is_clustered() && s0.is_leader() {
                let _ = s0.replicate_schedule_delta(delta).await;
            }
        }
    }

    fn checkpoint_or_backup_db(&self, dest_path: &Path) -> Result<bool, String> {
        self.check_healthy_store()?;
        let db_guard = self.writer_db.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref conn) = *db_guard else {
            return Ok(false);
        };
        if let Some(parent) = dest_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "failed to create schedule backup dir '{}': {e}",
                    parent.display()
                )
            })?;
        }
        static BACKUP_TMP_SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = BACKUP_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(
            "{}.backup.tmp.{seq}",
            dest_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or(SCHEDULES_DB_FILENAME)
        );
        let tmp_path = dest_path.with_file_name(tmp_name);
        let _ = std::fs::remove_file(&tmp_path);

        if let Err(vac_err) = conn.execute(
            "VACUUM INTO ?1",
            params![tmp_path.to_string_lossy().as_ref()],
        ) {
            let _ = std::fs::remove_file(&tmp_path);
            // Fallback: checkpoint WAL and copy main DB file atomically.
            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            let Some(ref src_path) = self.db_path else {
                return Err(format!("schedule sqlite backup failed: {vac_err}"));
            };
            std::fs::copy(src_path, &tmp_path).map_err(|copy_err| {
                format!("schedule sqlite VACUUM INTO failed ({vac_err}) and copy fallback failed: {copy_err}")
            })?;
        }

        if let Ok(f) = File::open(&tmp_path) {
            let _ = f.sync_all();
        }
        if let Err(e) = std::fs::rename(&tmp_path, dest_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(format!(
                "failed to rename schedule backup '{}' -> '{}': {e}",
                tmp_path.display(),
                dest_path.display()
            ));
        }
        #[cfg(unix)]
        if let Some(parent) = dest_path.parent() {
            if let Ok(dir_file) = File::open(parent) {
                let _ = dir_file.sync_all();
            }
        }
        Ok(true)
    }

    async fn get_or_connect_client(&self) -> Result<FluxTemporalClient, String> {
        {
            let guard = self.client_cache.lock().await;
            if let Some(ref c) = *guard {
                return Ok(c.clone());
            }
        }
        let endpoint = if self.local_grpc_url.starts_with("http://")
            || self.local_grpc_url.starts_with("https://")
        {
            self.local_grpc_url.replace("0.0.0.0", "127.0.0.1")
        } else {
            format!(
                "http://{}",
                self.local_grpc_url.replace("0.0.0.0", "127.0.0.1")
            )
        };
        let cli = FluxTemporalClient::connect(endpoint)
            .await
            .map_err(|e| format!("schedule gRPC connect failed: {e}"))?
            .with_api_key(self.internal_auth_key.clone());
        let mut guard = self.client_cache.lock().await;
        *guard = Some(cli.clone());
        Ok(cli)
    }

    fn mark_run_known_closed(&self, namespace: &str, workflow_id: &str, run_id: &str) {
        let mut guard = self
            .known_closed_runs
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if guard.len() >= 8192 {
            guard.clear();
        }
        guard.insert((
            namespace.to_string(),
            workflow_id.to_string(),
            run_id.to_string(),
        ));
    }

    async fn find_running_runs(&self, sched: &ScheduleItem) -> Vec<ScheduleRunRecord> {
        self.find_running_runs_inner(sched, false).await
    }

    async fn has_any_running_run(&self, sched: &ScheduleItem) -> bool {
        !self.find_running_runs_inner(sched, true).await.is_empty()
    }

    async fn find_running_runs_inner(
        &self,
        sched: &ScheduleItem,
        stop_at_first: bool,
    ) -> Vec<ScheduleRunRecord> {
        if sched.recent_runs.is_empty() {
            return Vec::new();
        }
        let mut cli_opt: Option<FluxTemporalClient> = None;
        let mut running = Vec::new();
        let now_ms = vis_now_ms();
        for r in &sched.recent_runs {
            if running
                .iter()
                .any(|x: &ScheduleRunRecord| x.workflow_id == r.workflow_id && x.run_id == r.run_id)
            {
                continue;
            }
            {
                let closed_guard = self
                    .known_closed_runs
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                if closed_guard.contains(&(
                    sched.namespace.clone(),
                    r.workflow_id.clone(),
                    r.run_id.clone(),
                )) {
                    continue;
                }
            }
            let cli = match cli_opt.as_mut() {
                Some(c) => c,
                None => {
                    let Ok(connected) = self.get_or_connect_client().await else {
                        return Vec::new();
                    };
                    cli_opt = Some(connected);
                    cli_opt.as_mut().unwrap()
                }
            };
            let req = DescribeWorkflowExecutionRequest {
                namespace: sched.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: r.workflow_id.clone(),
                    run_id: if r.run_id == "already-started" {
                        String::new()
                    } else {
                        r.run_id.clone()
                    },
                }),
            };
            let mut desc_opt = None;
            let mut saw_not_found = false;
            for attempt in 0..2 {
                match tokio::time::timeout(
                    Duration::from_secs(2),
                    cli.describe_workflow_execution(req.clone()),
                )
                .await
                {
                    Ok(Ok(desc)) => {
                        desc_opt = Some(desc);
                        break;
                    }
                    Ok(Err(st)) if st.code() == tonic::Code::NotFound => {
                        saw_not_found = true;
                        break;
                    }
                    Ok(Err(st))
                        if attempt == 0
                            && matches!(
                                st.code(),
                                tonic::Code::Unavailable | tonic::Code::Unknown
                            ) =>
                    {
                        *self.client_cache.lock().await = None;
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        let Ok(reconnected) = self.get_or_connect_client().await else {
                            break;
                        };
                        *cli = reconnected;
                    }
                    _ => break,
                }
            }
            if let Some(desc) = desc_opt {
                if let Some(info) = desc
                    .workflow_execution_info
                    .as_ref()
                    .filter(|i| matches!(i.status, 1 | 8))
                {
                    let mut resolved = r.clone();
                    if let Some(ref ex) = info.execution {
                        if !ex.run_id.is_empty() {
                            resolved.run_id = ex.run_id.clone();
                        }
                    }
                    running.push(resolved);
                    if stop_at_first {
                        return running;
                    }
                } else {
                    self.mark_run_known_closed(&sched.namespace, &r.workflow_id, &r.run_id);
                }
            } else if saw_not_found && now_ms > r.triggered_at_ms.saturating_add(5_000) {
                self.mark_run_known_closed(&sched.namespace, &r.workflow_id, &r.run_id);
            }
        }
        running
    }

    /// `scheduled_ms` is the nominal time of the action: it names the workflow, so that a
    /// second attempt at the same action after a leader change finds the first.
    async fn dispatch_schedule_start_with_overlap(
        &self,
        sched: &ScheduleItem,
        scheduled_ms: u64,
        overlap_override: i32,
    ) -> DispatchOutcome {
        let eff_overlap = if overlap_override > 0 {
            overlap_override
        } else if sched.overlap_policy > 0 {
            sched.overlap_policy
        } else {
            1 // SCHEDULE_OVERLAP_POLICY_SKIP
        };

        // `6` == `SCHEDULE_OVERLAP_POLICY_ALLOW_ALL`
        if eff_overlap != 6 {
            let running = self.find_running_runs(sched).await;
            if !running.is_empty() {
                match eff_overlap {
                    2 | 3 => {
                        return DispatchOutcome::BufferedOverlap;
                    }
                    4 => {
                        if let Ok(mut cli) = self.get_or_connect_client().await {
                            for r in &running {
                                let _ = cli
                                    .request_cancel_workflow_execution(
                                        RequestCancelWorkflowExecutionRequest {
                                            namespace: sched.namespace.clone(),
                                            workflow_execution: Some(WorkflowExecution {
                                                workflow_id: r.workflow_id.clone(),
                                                run_id: r.run_id.clone(),
                                            }),
                                            identity: format!(
                                                "flux-scheduler:{}",
                                                sched.schedule_id
                                            ),
                                            reason: "ScheduleOverlapPolicy::CANCEL_OTHER"
                                                .to_string(),
                                            ..Default::default()
                                        },
                                    )
                                    .await;
                            }
                        }
                        return DispatchOutcome::BufferedOverlap;
                    }
                    5 => {
                        if let Ok(mut cli) = self.get_or_connect_client().await {
                            for r in &running {
                                let _ = cli
                                    .terminate_workflow_execution(
                                        TerminateWorkflowExecutionRequest {
                                            namespace: sched.namespace.clone(),
                                            workflow_execution: Some(WorkflowExecution {
                                                workflow_id: r.workflow_id.clone(),
                                                run_id: r.run_id.clone(),
                                            }),
                                            identity: format!(
                                                "flux-scheduler:{}",
                                                sched.schedule_id
                                            ),
                                            reason: "ScheduleOverlapPolicy::TERMINATE_OTHER"
                                                .to_string(),
                                            ..Default::default()
                                        },
                                    )
                                    .await;
                            }
                        }
                    }
                    _ => {
                        return DispatchOutcome::SkippedOverlap;
                    }
                }
            }
        }
        self.dispatch_schedule_start(sched, scheduled_ms).await
    }

    async fn dispatch_schedule_start(
        &self,
        sched: &ScheduleItem,
        scheduled_ms: u64,
    ) -> DispatchOutcome {
        let input_opt = match resolve_schedule_payloads(&sched.input_payloads_b64, &sched.input_json) {
            Ok(v) => v,
            Err(e) => return DispatchOutcome::PermanentReject(e),
        };
        let payload_bytes = input_opt.as_ref().map_or(0, |p| p.encoded_len());

        let scope = AuthScope::Admin { bearer_token: None };
        if let Err(st) = scope.check_payload_size(payload_bytes) {
            return DispatchOutcome::PermanentReject(st.message().to_string());
        }
        let mut bill_guard = BillableActionGuard::noop();

        let wf_id = format!("{}-{scheduled_ms}", sched.workflow_id_prefix);
        let req_id = format!("sched-{}-{scheduled_ms}", sched.schedule_id);
        let proto_tmpl = (!sched.start_wf_proto_b64.trim().is_empty())
            .then(|| {
                base64::engine::general_purpose::STANDARD
                    .decode(sched.start_wf_proto_b64.trim().as_bytes())
                    .ok()
                    .and_then(|b| {
                        flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo::decode(
                            b.as_slice(),
                        )
                        .ok()
                    })
            })
            .flatten();
        let req = StartWorkflowExecutionRequest {
            namespace: sched.namespace.clone(),
            workflow_id: wf_id.clone(),
            workflow_type: Some(WorkflowType {
                name: sched.workflow_type.clone(),
            }),
            task_queue: Some(TaskQueue {
                name: sched.task_queue.clone(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            input: input_opt,
            workflow_execution_timeout: proto_tmpl
                .as_ref()
                .and_then(|t| t.workflow_execution_timeout),
            workflow_run_timeout: proto_tmpl.as_ref().and_then(|t| t.workflow_run_timeout),
            workflow_task_timeout: proto_tmpl.as_ref().and_then(|t| t.workflow_task_timeout),
            identity: format!("flux-scheduler:{}", sched.schedule_id),
            request_id: req_id,
            retry_policy: proto_tmpl.as_ref().and_then(|t| t.retry_policy.clone()),
            cron_schedule: String::new(),
            memo: proto_tmpl.as_ref().and_then(|t| t.memo.clone()),
            search_attributes: Some(scheduled_search_attributes(
                proto_tmpl.as_ref().and_then(|t| t.search_attributes.clone()),
                &sched.schedule_id,
                scheduled_ms,
            )),
            header: proto_tmpl.as_ref().and_then(|t| t.header.clone()),
            user_metadata: proto_tmpl.as_ref().and_then(|t| t.user_metadata.clone()),
            priority: proto_tmpl.as_ref().and_then(|t| t.priority.clone()),
            ..Default::default()
        };

        const RETRY_DELAYS_MS: &[u64] = &[25, 50, 100, 200, 350, 500];
        let mut last_transient_err = String::new();
        for attempt in 0..=RETRY_DELAYS_MS.len() {
            let mut cli = match self.get_or_connect_client().await {
                Ok(c) => c,
                Err(e) => {
                    last_transient_err = e;
                    if let Some(&delay_ms) = RETRY_DELAYS_MS.get(attempt) {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        continue;
                    }
                    return DispatchOutcome::TransientError(last_transient_err);
                }
            };

            match tokio::time::timeout(Duration::from_secs(5), cli.start_workflow(req.clone())).await
            {
                Err(_) => {
                    *self.client_cache.lock().await = None;
                    last_transient_err = "schedule start_workflow RPC timed out after 5s".to_string();
                }
                Ok(Ok(resp)) => {
                    bill_guard.commit();
                    return DispatchOutcome::Started(ScheduleRunRecord {
                        workflow_id: wf_id,
                        run_id: resp.run_id,
                        triggered_at_ms: scheduled_ms,
                    });
                }
                Ok(Err(e)) => {
                    if e.code() == tonic::Code::AlreadyExists {
                        // Deterministic `{prefix}-{scheduled_ms}` already started (e.g., before leader failover).
                        // Extract `run_id` from typed `WorkflowExecutionAlreadyStartedFailure` detail if present!
                        let existing_run_id = extract_already_started_run_id(&e)
                            .unwrap_or_else(|| "already-started".to_string());
                        drop(bill_guard); // Refund tentative charge so failover replay never double-bills!
                        return DispatchOutcome::Started(ScheduleRunRecord {
                            workflow_id: wf_id,
                            run_id: existing_run_id,
                            triggered_at_ms: scheduled_ms,
                        });
                    }
                    if matches!(
                        e.code(),
                        tonic::Code::InvalidArgument | tonic::Code::PermissionDenied
                    ) {
                        return DispatchOutcome::PermanentReject(format!(
                            "StartWorkflow rejected ({:?}): {}",
                            e.code(),
                            e.message()
                        ));
                    }
                    if matches!(
                        e.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Internal
                            | tonic::Code::Unknown
                    ) {
                        *self.client_cache.lock().await = None;
                    }
                    let formatted = format!(
                        "StartWorkflow transient error ({:?}): {}",
                        e.code(),
                        e.message()
                    );
                    if !matches!(
                        e.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Unknown
                    ) {
                        return DispatchOutcome::TransientError(formatted);
                    }
                    last_transient_err = formatted;
                }
            }

            if let Some(&delay_ms) = RETRY_DELAYS_MS.get(attempt) {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }
        DispatchOutcome::TransientError(last_transient_err)
    }
}

fn extract_already_started_run_id(status: &tonic::Status) -> Option<String> {
    let details = status.details();
    if details.is_empty() {
        return None;
    }
    let rpc_status = tonic_types::Status::decode(details).ok()?;
    for any in rpc_status.details {
        if any.type_url == TYPE_URL_WORKFLOW_EXECUTION_ALREADY_STARTED_FAILURE {
            if let Ok(info) = WorkflowExecutionAlreadyStartedFailure::decode(any.value.as_slice()) {
                if !info.run_id.is_empty() {
                    return Some(info.run_id);
                }
            }
        }
    }
    None
}

fn resolve_schedule_payloads(raw_b64: &str, raw_json: &str) -> Result<Option<Payloads>, String> {
    if !raw_b64.trim().is_empty() {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(raw_b64.trim())
            .map_err(|e| format!("invalid base64 schedule payloads: {e}"))?;
        if bytes.is_empty() {
            return Ok(None);
        }
        let p = Payloads::decode(bytes.as_slice())
            .map_err(|e| format!("invalid protobuf schedule Payloads: {e}"))?;
        return Ok((!p.payloads.is_empty()).then_some(p));
    }
    encode_schedule_input_json(raw_json)
}

fn encode_schedule_input_json(raw: &str) -> Result<Option<Payloads>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let val: serde_json::Value = serde_json::from_str(trimmed)
        .map_err(|e| format!("invalid schedule input_json: {e}"))?;
    let bytes = serde_json::to_vec(&val).map_err(|e| e.to_string())?;
    Ok(Some(Payloads::from_single_bytes(bytes)))
}

/// Runs `work` for every item with at most `limit` of them in flight, and returns when all
/// have finished. A panic in one is raised here, as it would be had the work run inline.
async fn run_bounded<T, F, Fut>(items: Vec<T>, limit: usize, mut work: F)
where
    F: FnMut(T) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let mut in_flight = tokio::task::JoinSet::new();
    for item in items {
        if in_flight.len() >= limit.max(1) {
            resume_panic(in_flight.join_next().await);
        }
        in_flight.spawn(work(item));
    }
    while let Some(joined) = in_flight.join_next().await {
        resume_panic(Some(joined));
    }
}

fn resume_panic(joined: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(e)) = joined {
        if e.is_panic() {
            std::panic::resume_unwind(e.into_panic());
        }
    }
}

#[derive(Clone)]
pub struct ScheduleEngine {
    inner: Arc<ScheduleInner>,
}

impl ScheduleEngine {
    pub fn open(
        data_dir: Option<PathBuf>,
        shards: Vec<ShardEdgeHandle>,
        local_grpc_url: String,
        internal_auth_key: Option<String>,
        visibility: VisibilityEngine,
    ) -> Self {
        let mut init_state = ScheduleState::default();
        let mut init_load_error: Option<String> = None;
        let mut init_version: u64 = 0;
        let mut writer_conn: Option<Connection> = None;
        let mut reader_conn: Option<Connection> = None;
        let mut db_path_opt: Option<PathBuf> = None;

        if let Some(dir) = data_dir {
            let db_path = dir.join(SCHEDULES_DB_FILENAME);
            let legacy_json_path = dir.join(SCHEDULES_FILENAME);
            db_path_opt = Some(db_path.clone());

            match open_schedule_db_writer(&db_path) {
                Ok(mut conn) => {
                    let existing_rows = match sqlite_row_count(&conn) {
                        Ok(n) => n,
                        Err(e) => {
                            let msg = format!(
                                "failed to inspect schedule db '{}' ({e}) — refusing to overwrite",
                                db_path.display()
                            );
                            eprintln!("WARN [flux-schedules]: {msg}");
                            init_load_error = Some(msg);
                            -1
                        }
                    };

                    // One-time seamless migration from legacy `flux.schedules.json` when SQLite DB is empty.
                    if init_load_error.is_none() && existing_rows == 0 && legacy_json_path.exists()
                    {
                        match std::fs::read(&legacy_json_path) {
                            Ok(raw_bytes) => {
                                match serde_json::from_slice::<Vec<ScheduleItem>>(&raw_bytes) {
                                    Ok(items) => {
                                        if let Err(e) = sqlite_replace_all(&mut conn, &items, 1) {
                                            let msg = format!(
                                                "failed migrating '{}' into '{}' ({e}) — refusing to overwrite",
                                                legacy_json_path.display(),
                                                db_path.display()
                                            );
                                            eprintln!("WARN [flux-schedules]: {msg}");
                                            init_load_error = Some(msg);
                                        } else {
                                            let migrated_path = dir.join(format!(
                                                "{SCHEDULES_FILENAME}.migrated.{}",
                                                vis_now_ms()
                                            ));
                                            if let Err(ren_err) =
                                                std::fs::rename(&legacy_json_path, &migrated_path)
                                            {
                                                eprintln!(
                                                    "WARN [flux-schedules]: migrated {} schedules to '{}' but failed renaming '{}' -> '{}': {ren_err}",
                                                    items.len(),
                                                    db_path.display(),
                                                    legacy_json_path.display(),
                                                    migrated_path.display()
                                                );
                                            }
                                        }
                                    }
                                    Err(parse_err) => {
                                        let corrupt_backup = dir.join(format!(
                                            "{SCHEDULES_FILENAME}.corrupt.{}",
                                            vis_now_ms()
                                        ));
                                        let _ = std::fs::copy(&legacy_json_path, &corrupt_backup);
                                        let msg = format!(
                                            "corrupt schedule store '{}' ({parse_err}); quarantined copy at '{}' — refusing to overwrite",
                                            legacy_json_path.display(),
                                            corrupt_backup.display()
                                        );
                                        eprintln!("WARN [flux-schedules]: {msg}");
                                        init_load_error = Some(msg);
                                    }
                                }
                            }
                            Err(io_err) => {
                                let msg = format!(
                                    "failed to read schedule store '{}' ({io_err}) — refusing to overwrite",
                                    legacy_json_path.display()
                                );
                                eprintln!("WARN [flux-schedules]: {msg}");
                                init_load_error = Some(msg);
                            }
                        }
                    }

                    if init_load_error.is_none() {
                        match sqlite_load_all(&conn) {
                            Ok((items, ver)) => {
                                init_state.replace_all(items);
                                init_version = ver;
                            }
                            Err(load_err) => {
                                let msg = format!(
                                    "failed to load schedules from '{}' ({load_err}) — refusing to overwrite",
                                    db_path.display()
                                );
                                eprintln!("WARN [flux-schedules]: {msg}");
                                init_load_error = Some(msg);
                            }
                        }
                    }

                    if init_load_error.is_none() {
                        reader_conn = open_schedule_db_reader(&db_path).ok();
                    }
                    writer_conn = Some(conn);
                }
                Err(open_err) => {
                    let msg = format!(
                        "failed to open schedule store '{}' ({open_err}) — refusing to overwrite",
                        db_path.display()
                    );
                    eprintln!("WARN [flux-schedules]: {msg}");
                    init_load_error = Some(msg);
                }
            }
        }

        let inner = Arc::new(ScheduleInner {
            state: RwLock::new(init_state),
            writer_db: std::sync::Mutex::new(writer_conn),
            reader_db: reader_conn.map(std::sync::Mutex::new),
            db_path: db_path_opt,
            load_error: RwLock::new(init_load_error),
            sched_version: AtomicU64::new(init_version),
            shards: shards.clone(),
            local_grpc_url,
            internal_auth_key,
            visibility,
            tenant_auth: RwLock::new(None),
            client_cache: tokio::sync::Mutex::new(None),
            known_closed_runs: RwLock::new(HashSet::new()),
            last_buffered_check_ms: RwLock::new(HashMap::new()),
        });

        let eng = Self {
            inner: Arc::clone(&inner),
        };
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let bg_eng = eng.clone();
            rt.spawn(async move {
                // Register ourselves with Shard 0 so `MutateClusterSchedule` forwarded RPCs can invoke us!
                if let Some(s0) = shards.first() {
                    s0.attach_schedule_engine(bg_eng.clone());
                    // Seed from Shard 0's replicated MetaJournal snapshot if newer than local disk.
                    if let Some((ver, snap)) = s0.get_replicated_schedules_snapshot().await {
                        let _ = bg_eng.inner.apply_follower_snapshot(ver, &snap);
                    }
                }
                let mut ticker = tokio::time::interval(SCHEDULE_TICK_INTERVAL);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    if let Some(s0) = shards.first() {
                        if s0.is_clustered() && !s0.is_leader() {
                            if let Some((ver, snap)) = s0.get_replicated_schedules_snapshot().await
                            {
                                let _ = bg_eng.inner.apply_follower_snapshot(ver, &snap);
                            }
                            continue;
                        }
                        if s0.is_clustered() && !s0.has_quorum_ready() {
                            continue;
                        }
                    }
                    bg_eng.tick_due_schedules().await;
                }
            });
        }
        eng
    }

    pub fn attach_tenant_auth(&self, registry: SingleNodeAuth) {
        *self
            .inner
            .tenant_auth
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(registry);
    }

    pub fn load_error(&self) -> Option<String> {
        self.inner
            .load_error
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn current_version(&self) -> u64 {
        self.inner.sched_version.load(Ordering::Acquire)
    }

    pub fn export_snapshot_json(&self) -> Result<(u64, Vec<u8>), String> {
        self.inner.check_healthy_store()?;
        self.inner.snapshot_all_json()
    }

    pub fn apply_replicated_delta(&self, delta: &ScheduleDelta) -> Result<(), String> {
        self.inner.apply_follower_delta(delta)
    }

    pub fn apply_replicated_snapshot_json(&self, version: u64, raw: &[u8]) -> Result<(), String> {
        self.inner.apply_follower_snapshot(version, raw)
    }

    /// Creates a consistent, self-contained SQLite backup of `flux.schedules.db` at `dest_path`.
    /// Returns `Ok(true)` if backed up, or `Ok(false)` for in-memory-only engines.
    pub fn checkpoint_or_backup_db(&self, dest_path: &Path) -> Result<bool, String> {
        self.inner.checkpoint_or_backup_db(dest_path)
    }

    /// O(1) schedule count for a namespace (or total across all namespaces if `""` or `"*"`).
    pub fn count_namespace(&self, ns: &str) -> usize {
        self.inner
            .state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .count_namespace(ns)
    }

    /// Alias for `count_namespace` for O(1) namespace schedule count lookups.
    pub fn count_by_namespace(&self, ns: &str) -> usize {
        self.count_namespace(ns)
    }

    /// Indexed O(page_size) paginated listing ordered by `(created_at_ms DESC, schedule_id ASC)`.
    /// Returns `(page_items, total_matching_in_namespace)`.
    pub fn list_page(
        &self,
        ns: &str,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<ScheduleItem>, usize), String> {
        self.inner.check_healthy_store()?;
        let total = self.count_namespace(ns);
        if limit == 0 || offset >= total {
            return Ok((Vec::new(), total));
        }
        let trimmed = ns.trim();
        let all_ns = trimmed.is_empty() || trimmed == "*";

        if let Some(ref reader_mutex) = self.inner.reader_db {
            let conn = reader_mutex.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::with_capacity(limit.min(total.saturating_sub(offset)));
            if all_ns {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT item_json FROM schedules
                         ORDER BY created_at_ms DESC, schedule_id ASC
                         LIMIT ?1 OFFSET ?2",
                    )
                    .map_err(|e| format!("failed to prepare schedule list_page query: {e}"))?;
                let rows = stmt
                    .query_map(params![limit as i64, offset as i64], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(|e| format!("failed to query schedule list_page: {e}"))?;
                for row in rows {
                    let raw = row.map_err(|e| format!("failed reading schedule row: {e}"))?;
                    let item: ScheduleItem = serde_json::from_str(&raw)
                        .map_err(|e| format!("corrupt schedule json in sqlite: {e}"))?;
                    out.push(item);
                }
            } else {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT item_json FROM schedules
                         WHERE namespace = ?1
                         ORDER BY created_at_ms DESC, schedule_id ASC
                         LIMIT ?2 OFFSET ?3",
                    )
                    .map_err(|e| format!("failed to prepare schedule list_page query: {e}"))?;
                let rows = stmt
                    .query_map(params![trimmed, limit as i64, offset as i64], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(|e| format!("failed to query schedule list_page: {e}"))?;
                for row in rows {
                    let raw = row.map_err(|e| format!("failed reading schedule row: {e}"))?;
                    let item: ScheduleItem = serde_json::from_str(&raw)
                        .map_err(|e| format!("corrupt schedule json in sqlite: {e}"))?;
                    out.push(item);
                }
            }
            return Ok((out, total));
        }

        // Fallback for memory-only test instances (no on-disk SQLite).
        let guard = self.inner.state.read().unwrap_or_else(|e| e.into_inner());
        let mut items: Vec<ScheduleItem> = guard
            .by_key
            .values()
            .filter(|s| all_ns || s.namespace == trimmed)
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            b.created_at_ms
                .cmp(&a.created_at_ms)
                .then_with(|| a.schedule_id.cmp(&b.schedule_id))
        });
        let page = items.into_iter().skip(offset).take(limit).collect();
        Ok((page, total))
    }

    /// Starts what is due. A burst of schedules due at the same instant is worked off within
    /// the tick it falls in, one batch after another, rather than one batch per tick; the tick
    /// interval bounds this so that the caller's leadership check is never more than a tick old.
    async fn tick_due_schedules(&self) {
        let tick_started = tokio::time::Instant::now();
        loop {
            if self.inner.check_healthy_store().is_err() {
                return;
            }
            let now = vis_now_ms();
            let due_list = self.collect_due_batch(now);
            let batch_was_full = due_list.len() >= MAX_TICK_DISPATCH_BATCH;
            self.dispatch_due_batch(due_list, now).await;
            if !batch_was_full || tick_started.elapsed() >= SCHEDULE_TICK_INTERVAL {
                return;
            }
        }
    }

    fn collect_due_batch(&self, now: u64) -> Vec<ScheduleItem> {
        let guard = self.inner.state.read().unwrap_or_else(|e| e.into_inner());
        let upper = match now.checked_add(1) {
            Some(next) => Bound::Excluded((next, String::new(), String::new())),
            None => Bound::Unbounded,
        };
        let mut seen: HashSet<(String, String)> = HashSet::new();
        let mut out: Vec<ScheduleItem> = Vec::new();

        // 1. O(K log N) range scan over `due_index` (zero work when idle!).
        for (_, ns, sid) in guard.due_index.range((Bound::Unbounded, upper.clone())) {
            if out.len() >= MAX_TICK_DISPATCH_BATCH {
                break;
            }
            let key = (ns.clone(), sid.clone());
            if let Some(item) = guard.by_key.get(&key) {
                if seen.insert(key) {
                    out.push(item.clone());
                }
            }
        }

        // 2. O(K log N) range scan over `buffered_index` for pending buffered starts.
        if out.len() < MAX_TICK_DISPATCH_BATCH && !guard.buffered_index.is_empty() {
            let chk = self
                .inner
                .last_buffered_check_ms
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for (_, ns, sid) in guard.buffered_index.range((Bound::Unbounded, upper)) {
                if out.len() >= MAX_TICK_DISPATCH_BATCH {
                    break;
                }
                let key = (ns.clone(), sid.clone());
                if seen.contains(&key) {
                    continue;
                }
                if let Some(item) = guard.by_key.get(&key) {
                    // Skip throttled buffered-only items so they don't consume batch slots.
                    let throttled = !is_due(item, now)
                        && chk
                            .get(&key)
                            .is_some_and(|&prev| now.saturating_sub(prev) < 250);
                    if throttled {
                        continue;
                    }
                    if seen.insert(key) {
                        out.push(item.clone());
                    }
                }
            }
        }

        out
    }

    /// Schedules share no state with each other, and each start waits for its own commit. In
    /// flight together they share the shard's log flushes; one after another, a few thousand
    /// schedules due at once took longer to start than their own interval.
    async fn dispatch_due_batch(&self, due_list: Vec<ScheduleItem>, now: u64) {
        run_bounded(due_list, SCHEDULE_DISPATCH_CONCURRENCY, |sched| {
            let engine = self.clone();
            async move { engine.dispatch_due_schedule(sched, now).await }
        })
        .await;
    }

    /// Brings one due schedule up to date: starts what it owes, or records why it did not.
    async fn dispatch_due_schedule(&self, sched: ScheduleItem, now: u64) {
        if let Some(&buf_ts) = sched.buffered_starts.first() {
            let manual = sched.buffered_manual.contains(&buf_ts);
            let out_of_actions = sched.limited_actions && sched.remaining_actions <= 0;
            if !manual && (sched.paused || out_of_actions) {
                // A scheduled start whose turn comes while the schedule is paused or out
                // of actions is dropped. Triggers and backfills are not held back.
                let commit_res =
                    self.inner
                        .commit_update_one(&sched.namespace, &sched.schedule_id, |target_opt| {
                            if let Some(target) = target_opt {
                                pop_buffered_start(target, buf_ts);
                                return Ok(((), true));
                            }
                            Ok(((), false))
                        });
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
            } else {
                let sched_key = (sched.namespace.clone(), sched.schedule_id.clone());
                let should_probe = is_due(&sched, now) || {
                    let chk = self
                        .inner
                        .last_buffered_check_ms
                        .read()
                        .unwrap_or_else(|e| e.into_inner());
                    chk.get(&sched_key)
                        .is_none_or(|&prev| now.saturating_sub(prev) >= 250)
                };
                if should_probe {
                    if self.inner.has_any_running_run(&sched).await {
                        let mut chk = self
                            .inner
                            .last_buffered_check_ms
                            .write()
                            .unwrap_or_else(|e| e.into_inner());
                        if chk.len() >= 4096 {
                            chk.clear();
                        }
                        chk.insert(sched_key, now);
                    } else if let DispatchOutcome::Started(rec) =
                        self.inner.dispatch_schedule_start(&sched, buf_ts).await
                    {
                        self.inner
                            .last_buffered_check_ms
                            .write()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&sched_key);
                        let commit_res = self.inner.commit_update_one(
                            &sched.namespace,
                            &sched.schedule_id,
                            |target_opt| {
                                if let Some(target) = target_opt {
                                    pop_buffered_start(target, buf_ts);
                                    target.last_run_at_ms = Some(buf_ts);
                                    target.total_runs = target.total_runs.saturating_add(1);
                                    if target.limited_actions && !manual {
                                        target.remaining_actions =
                                            (target.remaining_actions - 1).max(0);
                                        if target.remaining_actions <= 0 {
                                            target.next_run_at_ms = None;
                                            target.next_nominal_at_ms = None;
                                        }
                                    }
                                    target.recent_runs.insert(0, rec.clone());
                                    target.recent_runs.truncate(MAX_RECENT_RUNS);
                                    return Ok(((), true));
                                }
                                Ok(((), false))
                            },
                        );
                        if let Ok(((), Some(delta))) = commit_res {
                            self.inner.replicate_delta_if_leader(delta).await;
                        }
                    }
                }
            }
        }
        if !is_due(&sched, now) {
            return;
        }
        let Some(scheduled_ms) = sched.next_run_at_ms else {
            return;
        };
        let nominal_ms = sched.next_nominal_at_ms.unwrap_or(scheduled_ms);
        let wall_now = vis_now_ms();
        if !produces_time(&sched, nominal_ms) {
            let commit_res =
                self.inner
                    .commit_update_one(&sched.namespace, &sched.schedule_id, |target_opt| {
                        if let Some(target) = target_opt {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                set_next_run(target, wall_now);
                                return Ok(((), true));
                            }
                        }
                        Ok(((), false))
                    });
            if let Ok(((), Some(delta))) = commit_res {
                self.inner.replicate_delta_if_leader(delta).await;
            }
            return;
        }
        if wall_now.saturating_sub(scheduled_ms) > catchup_window_ms(&sched) {
            // Too late to be worth starting: count it and move on to the next time.
            let commit_res =
                self.inner
                    .commit_update_one(&sched.namespace, &sched.schedule_id, |target_opt| {
                        if let Some(target) = target_opt {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                target.missed_catchup_window =
                                    target.missed_catchup_window.saturating_add(1);
                                target.retry_not_before_ms = None;
                                set_next_run(target, scheduled_ms.max(wall_now));
                                return Ok(((), true));
                            }
                        }
                        Ok(((), false))
                    });
            if let Ok(((), Some(delta))) = commit_res {
                self.inner.replicate_delta_if_leader(delta).await;
            }
            return;
        }
        match self
            .inner
            .dispatch_schedule_start_with_overlap(&sched, nominal_ms, 0)
            .await
        {
            DispatchOutcome::Started(mut rec) => {
                rec.triggered_at_ms = scheduled_ms;
                let commit_res = self.inner.commit_update_one(
                    &sched.namespace,
                    &sched.schedule_id,
                    |target_opt| {
                        if let Some(target) = target_opt {
                            // Guard against duplicate advancement if mutated concurrently.
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                target.last_run_at_ms = Some(scheduled_ms);
                                target.total_runs = target.total_runs.saturating_add(1);
                                if target.limited_actions {
                                    target.remaining_actions =
                                        (target.remaining_actions - 1).max(0);
                                }
                                target.recent_runs.insert(0, rec.clone());
                                target.recent_runs.truncate(MAX_RECENT_RUNS);
                                target.consecutive_failures = 0;
                                target.retry_not_before_ms = None;
                                target.last_error = None;
                                set_next_run(target, scheduled_ms.max(wall_now));
                                return Ok(((), true));
                            }
                        }
                        Ok(((), false))
                    },
                );
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                    self.inner.visibility.broadcast_raw_sse(
                        serde_json::json!({
                            "kind": "schedule_triggered",
                            "schedule_id": sched.schedule_id,
                            "namespace": sched.namespace,
                            "workflow_id": rec.workflow_id,
                            "run_id": rec.run_id,
                            "timestamp_ms": scheduled_ms,
                            "ts_ms": wall_now,
                        })
                        .to_string(),
                    );
                }
            }
            DispatchOutcome::SkippedOverlap => {
                let commit_res = self.inner.commit_update_one(
                    &sched.namespace,
                    &sched.schedule_id,
                    |target_opt| {
                        if let Some(target) = target_opt {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                target.overlap_skipped =
                                    target.overlap_skipped.saturating_add(1);
                                set_next_run(target, scheduled_ms.max(wall_now));
                                return Ok(((), true));
                            }
                        }
                        Ok(((), false))
                    },
                );
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
            }
            DispatchOutcome::BufferedOverlap => {
                let commit_res = self.inner.commit_update_one(
                    &sched.namespace,
                    &sched.schedule_id,
                    |target_opt| {
                        if let Some(target) = target_opt {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                let cap = if target.overlap_policy == 3 { 100 } else { 1 };
                                push_buffered_start(target, nominal_ms, false, cap);
                                set_next_run(target, scheduled_ms.max(wall_now));
                                return Ok(((), true));
                            }
                        }
                        Ok(((), false))
                    },
                );
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
            }
            DispatchOutcome::TransientError(err_msg) => {
                // Keep `next_run_at_ms = Some(scheduled_ms)` so daily/cron runs are NEVER skipped (`codex 16`)!
                let commit_res = self.inner.commit_update_one(
                    &sched.namespace,
                    &sched.schedule_id,
                    |target_opt| {
                        if let Some(target) = target_opt {
                            let next_fail = target.consecutive_failures.saturating_add(1);
                            let shift = (next_fail.saturating_sub(1)).min(6);
                            let backoff_ms = (200u64 << shift).min(MAX_RETRY_BACKOFF_MS);
                            target.consecutive_failures = next_fail;
                            target.retry_not_before_ms =
                                Some(wall_now.saturating_add(backoff_ms));
                            target.last_error = Some(err_msg);
                            return Ok(((), true));
                        }
                        Ok(((), false))
                    },
                );
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
            }
            DispatchOutcome::PermanentReject(err_msg) => {
                // Permanent validation/permission error (e.g. payload cap shrunk): pause schedule & surface error.
                let commit_res = self.inner.commit_update_one(
                    &sched.namespace,
                    &sched.schedule_id,
                    |target_opt| {
                        if let Some(target) = target_opt {
                            target.paused = true;
                            target.next_run_at_ms = None;
                            target.next_nominal_at_ms = None;
                            target.retry_not_before_ms = None;
                            target.last_error = Some(err_msg);
                            return Ok(((), true));
                        }
                        Ok(((), false))
                    },
                );
                if let Ok(((), Some(delta))) = commit_res {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
            }
        }
    }

    pub fn list(&self, namespace_filter: Option<&str>) -> Vec<ScheduleItem> {
        let guard = self.inner.state.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<ScheduleItem> = guard
            .by_key
            .values()
            .filter(|s| match namespace_filter {
                None | Some("*") | Some("") => true,
                Some(ns) => s.namespace == ns,
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            b.created_at_ms
                .cmp(&a.created_at_ms)
                .then_with(|| a.schedule_id.cmp(&b.schedule_id))
        });
        out
    }

    pub fn get(&self, namespace: &str, schedule_id: &str) -> Option<ScheduleItem> {
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let guard = self.inner.state.read().unwrap_or_else(|e| e.into_inner());
        if ns == "*" {
            guard
                .by_key
                .values()
                .find(|s| s.schedule_id == schedule_id)
                .cloned()
        } else {
            guard.get_exact(ns, schedule_id).cloned()
        }
    }

    pub async fn running_workflow_executions(&self, item: &ScheduleItem) -> Vec<WorkflowExecution> {
        let mut active = self.inner.find_running_runs(item).await;
        active.reverse();
        active
            .into_iter()
            .map(|r| WorkflowExecution {
                workflow_id: r.workflow_id,
                run_id: if r.run_id == "already-started" {
                    String::new()
                } else {
                    r.run_id
                },
            })
            .collect()
    }

    /// The times `item` acts at, strictly after `after_ms` and up to `end_ms` inclusive.
    /// Empty when the stored spec cannot be evaluated; `action_times_for_item` says why.
    pub fn matching_times_for_item(
        item: &ScheduleItem,
        after_ms: u64,
        end_ms: u64,
        max_count: usize,
    ) -> Vec<u64> {
        action_times_for_item(item, after_ms, end_ms, max_count)
            .unwrap_or_default()
            .into_iter()
            .map(|t| t.next_ms.max(0) as u64)
            .collect()
    }

    fn build_validated_item(
        input: CreateScheduleInput,
        created_by_tenant: bool,
        tenant_namespace: Option<&str>,
        tenant_id: String,
        tenant_plan: String,
        tenant_max_actions: Option<u64>,
        scope_for_size_check: Option<&AuthScope>,
    ) -> Result<ScheduleItem, String> {
        let ns = if let Some(tns) = tenant_namespace {
            tns.to_string()
        } else if input.namespace.trim().is_empty() {
            "default".to_string()
        } else {
            input.namespace.trim().to_string()
        };
        let wf_type = input.workflow_type.trim().to_string();
        if wf_type.is_empty() && !input.no_action {
            return Err("workflow_type is required".into());
        }
        let tq = if input.task_queue.trim().is_empty() {
            "default".to_string()
        } else {
            input.task_queue.trim().to_string()
        };
        let encoded_payloads =
            resolve_schedule_payloads(&input.input_payloads_b64, &input.input_json)?;
        if let Some(sc) = scope_for_size_check {
            let plen = encoded_payloads.as_ref().map_or(0, |p| p.encoded_len());
            sc.check_payload_size(plen)
                .map_err(|e| e.message().to_string())?;
        }

        let now = vis_now_ms();
        let sched_id = if input.schedule_id.trim().is_empty() {
            generate_random_schedule_id()
        } else {
            input.schedule_id.trim().to_string()
        };
        let prefix = if input.workflow_id_prefix.trim().is_empty() {
            sched_id.clone()
        } else {
            input.workflow_id_prefix.trim().to_string()
        };

        let simple = if input.spec_proto_b64.trim().is_empty() {
            Self::validated_simple_spec(&input)?
        } else {
            let spec: sched_v1::ScheduleSpec =
                decode_b64_proto(&input.spec_proto_b64, "schedule spec")?;
            let compiled = CompiledSpec::new(&spec)?;
            simple_fields_for_spec(compiled.canonical_form(), !input.no_action)
        };

        let mut item = ScheduleItem {
            schedule_id: sched_id,
            namespace: ns,
            workflow_type: wf_type,
            task_queue: tq,
            spec_kind: simple.spec_kind,
            spec_expr: simple.spec_expr,
            timezone: simple.timezone,
            interval_ms: simple.interval_ms,
            input_json: input.input_json.trim().to_string(),
            input_payloads_b64: input.input_payloads_b64.trim().to_string(),
            start_wf_proto_b64: input.start_wf_proto_b64.trim().to_string(),
            workflow_id_prefix: prefix,
            paused: input.paused,
            notes: input.notes.trim().to_string(),
            created_at_ms: now,
            next_run_at_ms: None,
            last_run_at_ms: None,
            total_runs: 0,
            recent_runs: Vec::new(),
            created_by_tenant,
            tenant_id,
            tenant_plan,
            tenant_max_actions,
            retry_not_before_ms: None,
            consecutive_failures: 0,
            last_error: None,
            limited_actions: input.limited_actions,
            remaining_actions: input.remaining_actions.max(0),
            overlap_policy: if input.overlap_policy > 0 {
                input.overlap_policy
            } else {
                default_overlap_policy()
            },
            overlap_skipped: 0,
            interval_phase_ms: simple.interval_phase_ms,
            buffered_starts: Vec::new(),
            spec_proto_b64: input.spec_proto_b64.trim().to_string(),
            next_nominal_at_ms: None,
            buffered_manual: Vec::new(),
            no_action: input.no_action,
            catchup_window_ms: input.catchup_window_ms,
            pause_on_failure: input.pause_on_failure,
            keep_original_workflow_id: input.keep_original_workflow_id,
            missed_catchup_window: 0,
            compute_limit_hit: false,
            memo_proto_b64: input.memo_proto_b64.unwrap_or_default(),
            search_attributes_proto_b64: input.search_attributes_proto_b64.unwrap_or_default(),
        };
        set_next_run(&mut item, now);
        Ok(item)
    }

    /// The single-entry form of the HTTP API: one interval or one cron string.
    fn validated_simple_spec(input: &CreateScheduleInput) -> Result<SimpleSpecFields, String> {
        let spec_kind = if input.spec_kind.trim().eq_ignore_ascii_case("cron") {
            "cron"
        } else if input.spec_kind.trim().eq_ignore_ascii_case("manual") {
            "manual"
        } else {
            "interval"
        };
        let (inline_tz, clean_cron_expr) = split_inline_tz_prefix(&input.spec_expr);
        let timezone = if !input.timezone.trim().is_empty() {
            input.timezone.trim().to_string()
        } else if let Some(itz) = inline_tz {
            itz.to_string()
        } else {
            default_timezone()
        };
        // Always validate IANA timezone even on interval schedules if provided.
        let _ = crate::schedule_spec::lookup_iana_timezone(&timezone)
            .map_err(|_| format!("invalid IANA timezone '{timezone}'"))?;

        let (spec_expr, interval_ms) = match spec_kind {
            "cron" => {
                let expr = clean_cron_expr.to_string();
                let _ = CronSpec::parse_with_timezone(&expr, Some(&timezone))?;
                (expr, None)
            }
            "manual" => (String::new(), None),
            _ => {
                let (ms, label) = parse_interval_spec(&input.spec_expr, input.interval_ms)?;
                (label, Some(ms))
            }
        };
        Ok(SimpleSpecFields {
            spec_kind: spec_kind.to_string(),
            spec_expr,
            timezone,
            interval_ms,
            interval_phase_ms: input.interval_phase_ms,
        })
    }

    /// Replaces what `UpdateSchedule` replaces: spec, action, policies and state. Run history
    /// and counters stay.
    fn apply_update(
        existing: &mut ScheduleItem,
        replacement: &ScheduleItem,
        input: &CreateScheduleInput,
    ) {
        existing.workflow_type = replacement.workflow_type.clone();
        existing.task_queue = replacement.task_queue.clone();
        existing.spec_kind = replacement.spec_kind.clone();
        existing.spec_expr = replacement.spec_expr.clone();
        existing.timezone = replacement.timezone.clone();
        existing.interval_ms = replacement.interval_ms;
        existing.interval_phase_ms = replacement.interval_phase_ms;
        existing.spec_proto_b64 = replacement.spec_proto_b64.clone();
        existing.input_json = replacement.input_json.clone();
        existing.input_payloads_b64 = replacement.input_payloads_b64.clone();
        existing.start_wf_proto_b64 = replacement.start_wf_proto_b64.clone();
        existing.workflow_id_prefix = replacement.workflow_id_prefix.clone();
        existing.no_action = replacement.no_action;
        existing.paused = replacement.paused;
        existing.notes = replacement.notes.clone();
        existing.limited_actions = replacement.limited_actions;
        existing.remaining_actions = replacement.remaining_actions;
        existing.overlap_policy = replacement.overlap_policy;
        existing.catchup_window_ms = replacement.catchup_window_ms;
        existing.pause_on_failure = replacement.pause_on_failure;
        existing.keep_original_workflow_id = replacement.keep_original_workflow_id;
        if input.memo_proto_b64.is_some() {
            existing.memo_proto_b64 = replacement.memo_proto_b64.clone();
        }
        if input.search_attributes_proto_b64.is_some() {
            existing.search_attributes_proto_b64 = replacement.search_attributes_proto_b64.clone();
        }
        existing.retry_not_before_ms = None;
        existing.last_error = None;
        existing.compute_limit_hit = false;
        set_next_run(existing, vis_now_ms());
    }

    /// Remembers that the next-time search gave up on this schedule's spec, so that reads do
    /// not repeat the search. Changing the spec clears it.
    pub(crate) fn record_compute_limit_hit(
        &self,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<(), String> {
        let ((), delta_opt) = self
            .inner
            .commit_update_one(namespace, schedule_id, |item_opt| {
                let Some(item) = item_opt else {
                    return Ok(((), false));
                };
                item.compute_limit_hit = true;
                item.next_run_at_ms = None;
                item.next_nominal_at_ms = None;
                item.last_error = Some(COMPUTE_LIMIT_MESSAGE.to_string());
                Ok(((), true))
            })?;
        if let Some(delta) = delta_opt {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let inner = Arc::clone(&self.inner);
                rt.spawn(async move {
                    inner.replicate_delta_if_leader(delta).await;
                });
            }
        }
        Ok(())
    }

    pub fn create(&self, input: CreateScheduleInput) -> Result<ScheduleItem, String> {
        let admin_scope = AuthScope::Admin { bearer_token: None };
        let item = Self::build_validated_item(
            input,
            false,
            None,
            String::new(),
            String::new(),
            None,
            Some(&admin_scope),
        )?;
        let now = item.created_at_ms;
        let (created, delta) = self.inner.commit_insert(item)?;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let inner = Arc::clone(&self.inner);
            rt.spawn(async move {
                inner.replicate_delta_if_leader(delta).await;
            });
        }
        self.inner.visibility.broadcast_raw_sse(
            serde_json::json!({
                "kind": "schedule_updated",
                "schedule_id": created.schedule_id,
                "namespace": created.namespace,
                "paused": created.paused,
                "ts_ms": now,
            })
            .to_string(),
        );
        Ok(created)
    }

    pub async fn create_with_scope(
        &self,
        input: CreateScheduleInput,
        scope: &AuthScope,
    ) -> Result<ScheduleItem, String> {
        let (created_by_tenant, tenant_ns, tenant_id, tenant_plan, tenant_max_actions) =
            match scope {
                AuthScope::Admin { .. } => (false, None, String::new(), String::new(), None),
            };

        let item = Self::build_validated_item(
            input.clone(),
            created_by_tenant,
            tenant_ns.as_deref(),
            tenant_id.clone(),
            tenant_plan.clone(),
            tenant_max_actions,
            Some(scope),
        )?;

        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::Create {
                    input,
                    created_by_tenant,
                    tenant_namespace: tenant_ns,
                    tenant_id,
                    tenant_plan,
                    tenant_max_actions,
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Item(it) => Ok(it),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }

        let now = item.created_at_ms;
        let (created, delta) = self.inner.commit_insert(item)?;
        self.inner.replicate_delta_if_leader(delta).await;
        self.inner.visibility.broadcast_raw_sse(
            serde_json::json!({
                "kind": "schedule_updated",
                "schedule_id": created.schedule_id,
                "namespace": created.namespace,
                "paused": created.paused,
                "ts_ms": now,
            })
            .to_string(),
        );
        Ok(created)
    }

    pub fn set_paused(
        &self,
        namespace: &str,
        schedule_id: &str,
        paused: bool,
    ) -> Result<ScheduleItem, String> {
        self.set_paused_with_note(namespace, schedule_id, paused, None)
    }

    pub fn set_paused_with_note(
        &self,
        namespace: &str,
        schedule_id: &str,
        paused: bool,
        note: Option<&str>,
    ) -> Result<ScheduleItem, String> {
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let now = vis_now_ms();
        let (updated, delta_opt) = self.inner.commit_update_one(ns, schedule_id, |item_opt| {
            let item = item_opt.ok_or_else(|| format!("schedule '{}' not found", schedule_id))?;
            item.paused = paused;
            if let Some(n) = note {
                if !n.is_empty() {
                    item.notes = n.to_string();
                }
            }
            item.retry_not_before_ms = None;
            set_next_run(item, now);
            Ok((item.clone(), true))
        })?;
        if let Some(delta) = delta_opt {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let inner = Arc::clone(&self.inner);
                rt.spawn(async move {
                    inner.replicate_delta_if_leader(delta).await;
                });
            }
        }
        self.inner.visibility.broadcast_raw_sse(
            serde_json::json!({
                "kind": "schedule_updated",
                "schedule_id": updated.schedule_id,
                "namespace": updated.namespace,
                "paused": updated.paused,
                "ts_ms": now,
            })
            .to_string(),
        );
        Ok(updated)
    }

    pub async fn set_paused_clustered(
        &self,
        namespace: &str,
        schedule_id: &str,
        paused: bool,
    ) -> Result<ScheduleItem, String> {
        self.set_paused_with_note_clustered(namespace, schedule_id, paused, None)
            .await
    }

    pub async fn set_paused_with_note_clustered(
        &self,
        namespace: &str,
        schedule_id: &str,
        paused: bool,
        note: Option<String>,
    ) -> Result<ScheduleItem, String> {
        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::SetPaused {
                    namespace: namespace.to_string(),
                    schedule_id: schedule_id.to_string(),
                    paused,
                    note,
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Item(it) => Ok(it),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }
        self.set_paused_with_note(namespace, schedule_id, paused, note.as_deref())
    }

    pub async fn update_with_scope(
        &self,
        input: CreateScheduleInput,
        scope: &AuthScope,
    ) -> Result<ScheduleItem, String> {
        let (created_by_tenant, tenant_ns, tenant_id, tenant_plan, tenant_max_actions) =
            match scope {
                AuthScope::Admin { .. } => (false, None, String::new(), String::new(), None),
            };

        let replacement = Self::build_validated_item(
            input.clone(),
            created_by_tenant,
            tenant_ns.as_deref(),
            tenant_id.clone(),
            tenant_plan.clone(),
            tenant_max_actions,
            Some(scope),
        )?;

        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::Update {
                    input,
                    created_by_tenant,
                    tenant_namespace: tenant_ns,
                    tenant_id,
                    tenant_plan,
                    tenant_max_actions,
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Item(it) => Ok(it),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }

        let (updated, delta_opt) = self.inner.commit_update_one(
            &replacement.namespace,
            &replacement.schedule_id,
            |existing_opt| {
                let existing = existing_opt
                    .ok_or_else(|| format!("schedule '{}' not found", replacement.schedule_id))?;
                Self::apply_update(existing, &replacement, &input);
                Ok((existing.clone(), true))
            },
        )?;
        if let Some(delta) = delta_opt {
            self.inner.replicate_delta_if_leader(delta).await;
        }
        Ok(updated)
    }

    pub async fn trigger_now(
        &self,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<(ScheduleItem, ScheduleRunRecord), String> {
        let (it, rec_opt) = self.trigger_now_with_overlap(namespace, schedule_id, 6).await?;
        let rec = rec_opt.unwrap_or_default();
        Ok((it, rec))
    }

    pub async fn trigger_now_with_overlap(
        &self,
        namespace: &str,
        schedule_id: &str,
        overlap_policy: i32,
    ) -> Result<(ScheduleItem, Option<ScheduleRunRecord>), String> {
        self.trigger_now_at(namespace, schedule_id, overlap_policy, None)
            .await
    }

    pub async fn trigger_now_at(
        &self,
        namespace: &str,
        schedule_id: &str,
        overlap_policy: i32,
        scheduled_time_ms: Option<u64>,
    ) -> Result<(ScheduleItem, Option<ScheduleRunRecord>), String> {
        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::TriggerNow {
                    namespace: namespace.to_string(),
                    schedule_id: schedule_id.to_string(),
                    overlap_policy,
                    scheduled_time_ms,
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Triggered(it, rec) => Ok((it, rec)),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }
        self.inner.check_healthy_store()?;
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let snapshot = self
            .get(ns, schedule_id)
            .ok_or_else(|| format!("schedule '{}' not found", schedule_id))?;
        if snapshot.no_action {
            // Nothing to start: Temporal accepts the trigger and drops it.
            return Ok((snapshot, None));
        }
        let fire_ms = match scheduled_time_ms {
            Some(ts_ms) => ts_ms,
            None => vis_now_ms().max(snapshot.last_run_at_ms.map_or(0, |t| t.saturating_add(1))),
        };
        match self
            .inner
            .dispatch_schedule_start_with_overlap(&snapshot, fire_ms, overlap_policy)
            .await
        {
            DispatchOutcome::Started(rec) => {
                let (updated, delta_opt) = self.inner.commit_update_one(
                    &snapshot.namespace,
                    &snapshot.schedule_id,
                    |item_opt| {
                        let item = item_opt.ok_or_else(|| {
                            format!("schedule '{}' was deleted concurrently", schedule_id)
                        })?;
                        item.last_run_at_ms = Some(fire_ms);
                        item.total_runs = item.total_runs.saturating_add(1);
                        item.recent_runs.insert(0, rec.clone());
                        item.recent_runs.truncate(MAX_RECENT_RUNS);
                        item.consecutive_failures = 0;
                        item.retry_not_before_ms = None;
                        item.last_error = None;
                        if item.next_run_at_ms.is_none() {
                            set_next_run(item, fire_ms);
                        }
                        Ok((item.clone(), true))
                    },
                )?;
                if let Some(delta) = delta_opt {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
                self.inner.visibility.broadcast_raw_sse(
                    serde_json::json!({
                        "kind": "schedule_triggered",
                        "schedule_id": updated.schedule_id,
                        "namespace": updated.namespace,
                        "workflow_id": rec.workflow_id,
                        "run_id": rec.run_id,
                        "timestamp_ms": fire_ms,
                        "ts_ms": fire_ms,
                    })
                    .to_string(),
                );
                Ok((updated, Some(rec)))
            }
            DispatchOutcome::SkippedOverlap => {
                let (updated, delta_opt) = self.inner.commit_update_one(
                    &snapshot.namespace,
                    &snapshot.schedule_id,
                    |item_opt| {
                        let item = item_opt.ok_or_else(|| {
                            format!("schedule '{}' was deleted concurrently", schedule_id)
                        })?;
                        item.overlap_skipped = item.overlap_skipped.saturating_add(1);
                        Ok((item.clone(), true))
                    },
                )?;
                if let Some(delta) = delta_opt {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
                Ok((updated, None))
            }
            DispatchOutcome::BufferedOverlap => {
                let eff = if overlap_policy > 0 {
                    overlap_policy
                } else {
                    snapshot.overlap_policy
                };
                let (updated, delta_opt) = self.inner.commit_update_one(
                    &snapshot.namespace,
                    &snapshot.schedule_id,
                    |item_opt| {
                        let item = item_opt.ok_or_else(|| {
                            format!("schedule '{}' was deleted concurrently", schedule_id)
                        })?;
                        let cap = if eff == 3 { 100 } else { 1 };
                        push_buffered_start(item, fire_ms, true, cap);
                        Ok((item.clone(), true))
                    },
                )?;
                if let Some(delta) = delta_opt {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
                Ok((updated, None))
            }
            DispatchOutcome::PermanentReject(e) | DispatchOutcome::TransientError(e) => Err(e),
        }
    }

    pub async fn backfill_schedule(
        &self,
        namespace: &str,
        schedule_id: &str,
        requests: Vec<BackfillSpec>,
    ) -> Result<ScheduleItem, String> {
        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::Backfill {
                    namespace: namespace.to_string(),
                    schedule_id: schedule_id.to_string(),
                    requests,
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Item(it) => Ok(it),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }
        self.inner.check_healthy_store()?;
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let mut cur_snapshot = self
            .get(ns, schedule_id)
            .ok_or_else(|| format!("schedule '{}' not found", schedule_id))?;
        if cur_snapshot.no_action {
            return Ok(cur_snapshot);
        }
        let mut started_recs: Vec<ScheduleRunRecord> = Vec::new();
        let mut skipped_cnt = 0u64;
        let mut buffered_ts: Vec<u64> = Vec::new();

        for bf in requests {
            if bf.end_ms < bf.start_ms {
                continue;
            }
            // A backfill includes its start instant, unlike a listing of matching times.
            let times = action_times_for_item(
                &cur_snapshot,
                bf.start_ms.saturating_sub(1),
                bf.end_ms,
                500,
            )
            .map_err(|e| e.message())?;
            for ts in times.into_iter().map(|t| t.nominal_ms.max(0) as u64) {
                match self
                    .inner
                    .dispatch_schedule_start_with_overlap(&cur_snapshot, ts, bf.overlap_policy)
                    .await
                {
                    DispatchOutcome::Started(rec) => {
                        cur_snapshot.recent_runs.insert(0, rec.clone());
                        cur_snapshot.recent_runs.truncate(MAX_RECENT_RUNS);
                        started_recs.push(rec);
                    }
                    DispatchOutcome::SkippedOverlap => {
                        skipped_cnt = skipped_cnt.saturating_add(1);
                    }
                    DispatchOutcome::BufferedOverlap => {
                        buffered_ts.push(ts);
                    }
                    DispatchOutcome::PermanentReject(e) | DispatchOutcome::TransientError(e) => {
                        return Err(e);
                    }
                }
            }
        }

        let (updated, delta_opt) = self.inner.commit_update_one(
            &cur_snapshot.namespace,
            &cur_snapshot.schedule_id,
            |item_opt| {
                let item = item_opt
                    .ok_or_else(|| format!("schedule '{}' was deleted concurrently", schedule_id))?;
                if let Some(last) = started_recs.last() {
                    item.last_run_at_ms = Some(last.triggered_at_ms);
                }
                item.total_runs = item.total_runs.saturating_add(started_recs.len() as u64);
                item.overlap_skipped = item.overlap_skipped.saturating_add(skipped_cnt);
                for r in started_recs {
                    item.recent_runs.insert(0, r);
                }
                item.recent_runs.truncate(MAX_RECENT_RUNS);
                for ts in buffered_ts {
                    push_buffered_start(item, ts, true, 100);
                }
                Ok((item.clone(), true))
            },
        )?;
        if let Some(delta) = delta_opt {
            self.inner.replicate_delta_if_leader(delta).await;
        }
        Ok(updated)
    }

    pub fn delete(&self, namespace: &str, schedule_id: &str) -> Result<bool, String> {
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let (found_ns, delta_opt) = self.inner.commit_delete_one(ns, schedule_id)?;
        let deleted = found_ns.is_some();
        if deleted {
            if let Some(delta) = delta_opt {
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    let inner = Arc::clone(&self.inner);
                    rt.spawn(async move {
                        inner.replicate_delta_if_leader(delta).await;
                    });
                }
            }
            if let Some(rns) = found_ns {
                self.inner.visibility.broadcast_raw_sse(
                    serde_json::json!({
                        "kind": "schedule_deleted",
                        "schedule_id": schedule_id,
                        "namespace": rns,
                        "ts_ms": vis_now_ms(),
                    })
                    .to_string(),
                );
            }
        }
        Ok(deleted)
    }

    pub async fn delete_clustered(
        &self,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<bool, String> {
        if let Some(s0) = self.inner.shards.first() {
            if s0.is_clustered() && !s0.is_leader() {
                let op = ClusterScheduleMutation::Delete {
                    namespace: namespace.to_string(),
                    schedule_id: schedule_id.to_string(),
                };
                let bytes = serde_json::to_vec(&op).map_err(|e| e.to_string())?;
                let resp_bytes = s0.forward_schedule_mutation(bytes).await?;
                return match serde_json::from_slice::<ClusterScheduleMutationReply>(&resp_bytes)
                    .map_err(|e| e.to_string())?
                {
                    ClusterScheduleMutationReply::Deleted(b) => Ok(b),
                    _ => Err("unexpected schedule mutation response".into()),
                };
            }
        }
        self.delete(namespace, schedule_id)
    }

    /// Invoked on Shard 0's active leader when a follower forwards `MutateClusterSchedule`.
    pub(crate) async fn apply_forwarded_mutation(
        &self,
        raw_op: &[u8],
    ) -> Result<Vec<u8>, String> {
        let op: ClusterScheduleMutation =
            serde_json::from_slice(raw_op).map_err(|e| format!("invalid schedule op: {e}"))?;
        let reply = match op {
            ClusterScheduleMutation::Create {
                input,
                created_by_tenant,
                tenant_namespace,
                tenant_id,
                tenant_plan,
                tenant_max_actions,
            } => {
                let item = Self::build_validated_item(
                    input,
                    created_by_tenant,
                    tenant_namespace.as_deref(),
                    tenant_id,
                    tenant_plan,
                    tenant_max_actions,
                    None,
                )?;
                let now = item.created_at_ms;
                let (created, delta) = self.inner.commit_insert(item)?;
                self.inner.replicate_delta_if_leader(delta).await;
                self.inner.visibility.broadcast_raw_sse(
                    serde_json::json!({
                        "kind": "schedule_updated",
                        "schedule_id": created.schedule_id,
                        "namespace": created.namespace,
                        "paused": created.paused,
                        "ts_ms": now,
                    })
                    .to_string(),
                );
                ClusterScheduleMutationReply::Item(created)
            }
            ClusterScheduleMutation::Update {
                input,
                created_by_tenant,
                tenant_namespace,
                tenant_id,
                tenant_plan,
                tenant_max_actions,
            } => {
                let replacement = Self::build_validated_item(
                    input.clone(),
                    created_by_tenant,
                    tenant_namespace.as_deref(),
                    tenant_id,
                    tenant_plan,
                    tenant_max_actions,
                    None,
                )?;
                let (updated, delta_opt) = self.inner.commit_update_one(
                    &replacement.namespace,
                    &replacement.schedule_id,
                    |existing_opt| {
                        let existing = existing_opt.ok_or_else(|| {
                            format!("schedule '{}' not found", replacement.schedule_id)
                        })?;
                        Self::apply_update(existing, &replacement, &input);
                        Ok((existing.clone(), true))
                    },
                )?;
                if let Some(delta) = delta_opt {
                    self.inner.replicate_delta_if_leader(delta).await;
                }
                ClusterScheduleMutationReply::Item(updated)
            }
            ClusterScheduleMutation::SetPaused {
                namespace,
                schedule_id,
                paused,
                note,
            } => {
                let it =
                    self.set_paused_with_note(&namespace, &schedule_id, paused, note.as_deref())?;
                ClusterScheduleMutationReply::Item(it)
            }
            ClusterScheduleMutation::Delete {
                namespace,
                schedule_id,
            } => {
                let b = self.delete(&namespace, &schedule_id)?;
                ClusterScheduleMutationReply::Deleted(b)
            }
            ClusterScheduleMutation::TriggerNow {
                namespace,
                schedule_id,
                overlap_policy,
                scheduled_time_ms,
            } => {
                let (it, rec) = self
                    .trigger_now_at(&namespace, &schedule_id, overlap_policy, scheduled_time_ms)
                    .await?;
                ClusterScheduleMutationReply::Triggered(it, rec)
            }
            ClusterScheduleMutation::Backfill {
                namespace,
                schedule_id,
                requests,
            } => {
                let it = self
                    .backfill_schedule(&namespace, &schedule_id, requests)
                    .await?;
                ClusterScheduleMutationReply::Item(it)
            }
        };
        serde_json::to_vec(&reply).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Dispatching a tick's schedules one after another made each wait for the commit of the
    /// one before it. The dispatcher must keep several in flight, and never more than its limit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bounded_dispatch_runs_work_concurrently_up_to_its_limit() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        const LIMIT: usize = 8;
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        // Every item waits here until `LIMIT` of them are in flight at once, so the test
        // passes only if the dispatcher really does overlap them.
        let all_in = Arc::new(tokio::sync::Barrier::new(LIMIT));

        let items: Vec<usize> = (0..LIMIT * 5).collect();
        tokio::time::timeout(
            Duration::from_secs(20),
            run_bounded(items, LIMIT, |_| {
                let (in_flight, peak, finished, all_in) =
                    (in_flight.clone(), peak.clone(), finished.clone(), all_in.clone());
                async move {
                    let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    all_in.wait().await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    finished.fetch_add(1, Ordering::SeqCst);
                }
            }),
        )
        .await
        .expect("work that needs company to finish was run one item at a time");

        assert_eq!(finished.load(Ordering::SeqCst), LIMIT * 5);
        assert_eq!(peak.load(Ordering::SeqCst), LIMIT);
    }

    #[tokio::test]
    #[should_panic(expected = "dispatch failed")]
    async fn bounded_dispatch_raises_a_panic_from_its_work() {
        run_bounded(vec![1, 2, 3], 2, |n| async move {
            if n == 2 {
                panic!("dispatch failed");
            }
        })
        .await;
    }

    #[test]
    fn interval_and_cron_spec_parsing_timezones_and_impossible_dates() {
        assert_eq!(parse_interval_spec("every 5s", None).unwrap().0, 5_000);
        assert_eq!(parse_interval_spec("every 30s", None).unwrap().0, 30_000);
        assert_eq!(parse_interval_spec("every 5m", None).unwrap().0, 300_000);
        assert_eq!(parse_interval_spec("every 1h", None).unwrap().0, 3_600_000);
        assert_eq!(parse_interval_spec("10s", None).unwrap().0, 10_000);
        assert_eq!(parse_interval_spec("", Some(2_500)).unwrap().0, 2_500);

        // `2026-12-02T03:10:35Z` -> next `*/15 * * * *` must be `2026-12-02T03:15:00Z`!
        let base_ms = crate::visibility::parse_rfc3339_to_ms("2026-12-02T03:10:35Z").unwrap();
        let expected_15 = crate::visibility::parse_rfc3339_to_ms("2026-12-02T03:15:00Z").unwrap();
        let c1 = CronSpec::parse("*/15 * * * *").unwrap();
        assert_eq!(c1.next_after_ms(base_ms), Some(expected_15));

        // Exact daily `30 9 * * 1-5` from Saturday `2026-12-05T12:00:00Z` -> Monday `2026-12-07T09:30:00Z`!
        let sat_ms = crate::visibility::parse_rfc3339_to_ms("2026-12-05T12:00:00Z").unwrap();
        let mon_ms = crate::visibility::parse_rfc3339_to_ms("2026-12-07T09:30:00Z").unwrap();
        let c2 = CronSpec::parse("30 9 * * 1-5").unwrap();
        assert_eq!(c2.next_after_ms(sat_ms), Some(mon_ms));

        // Leap day `0 0 29 2 *` from `2026-01-01T00:00:00Z` -> `2028-02-29T00:00:00Z`!
        let y2026_ms = crate::visibility::parse_rfc3339_to_ms("2026-01-01T00:00:00Z").unwrap();
        let leap_ms = crate::visibility::parse_rfc3339_to_ms("2028-02-29T00:00:00Z").unwrap();
        let c_leap = CronSpec::parse("0 0 29 2 *").unwrap();
        assert_eq!(c_leap.next_after_ms(y2026_ms), Some(leap_ms));

        // Impossible calendar dates MUST be rejected at parse/creation time (`claude 4.9`, `codex 19`)!
        assert!(CronSpec::parse("0 0 31 4 *").is_err());
        assert!(CronSpec::parse("0 0 31 2 *").is_err());
        assert!(CronSpec::parse("0 0 30 2 *").is_err());
        assert!(CronSpec::parse("0 0 31 6,9,11 *").is_err());

        // IANA timezone `America/New_York` (EST = UTC-5 in December): `0 9 * * *` -> `14:00:00Z`!
        let ny_cron = CronSpec::parse_with_timezone("0 9 * * *", Some("America/New_York")).unwrap();
        let dec_start = crate::visibility::parse_rfc3339_to_ms("2026-12-02T00:00:00Z").unwrap();
        let expected_ny = crate::visibility::parse_rfc3339_to_ms("2026-12-02T14:00:00Z").unwrap();
        assert_eq!(ny_cron.next_after_ms(dec_start), Some(expected_ny));

        // Inline `CRON_TZ=America/New_York 0 9 * * *` also works!
        let inline_ny = CronSpec::parse("CRON_TZ=America/New_York 0 9 * * *").unwrap();
        assert_eq!(inline_ny.next_after_ms(dec_start), Some(expected_ny));

        // Invalid timezone rejected cleanly!
        assert!(CronSpec::parse_with_timezone("0 9 * * *", Some("Mars/Olympus_Mons")).is_err());

        // Random schedule IDs are collision-free 128-bit hex (`codex 20`)!
        let id1 = generate_random_schedule_id();
        let id2 = generate_random_schedule_id();
        assert_eq!(id1.len(), 38);
        assert_ne!(id1, id2);

        // `V3-C1` regression: leading/trailing/empty comma tokens must reject in < 5ms instead of hanging 214s!
        let t0 = std::time::Instant::now();
        for bad in [
            ", * * * * *",
            "* , * * *",
            "0, * * * *",
            ",0 * * * *",
            "0,,5 * * * *",
            "- * * * *",
            "*/0 * * * *",
            ", * * * * * *",
        ] {
            assert!(CronSpec::parse(bad).is_err(), "expected Err for {bad:?}");
        }
        assert!(
            t0.elapsed().as_millis() < 20,
            "malformed cron rejection took too long: {:?}",
            t0.elapsed()
        );

        // `V3-L3` regression: `@every <dur>` descriptors must parse and advance cleanly!
        let ev = CronSpec::parse("@every 4s").unwrap();
        assert_eq!(ev.next_after_ms(10_000), Some(14_000));
        let ev_comp = CronSpec::parse("@every 1m30s").unwrap();
        assert_eq!(ev_comp.next_after_ms(10_000), Some(100_000));

        // 6-field Temporal year cron (`30 9 * * * 2030`) in `America/New_York`:
        let ny_2030 =
            CronSpec::parse_with_timezone("30 9 * * * 2030", Some("America/New_York")).unwrap();
        let expected_2030 =
            crate::visibility::parse_rfc3339_to_ms("2030-01-01T14:30:00Z").unwrap();
        assert_eq!(ny_2030.next_after_ms(dec_start), Some(expected_2030));
        // Impossible Feb 29 in non-leap year 2030 must still reject!
        assert!(CronSpec::parse("0 9 29 2 * 2030").is_err());

        // Bundled `jiff-tzdb` resolves IANA zones even without system `/usr/share/zoneinfo`:
        let bundled_db = jiff::tz::TimeZoneDatabase::bundled();
        for zone in ["UTC", "America/New_York", "Europe/London", "US/Pacific"] {
            assert!(
                bundled_db.get(zone).is_ok(),
                "bundled jiff-tzdb must resolve {zone}"
            );
        }

        // Quartz `L`, `W`, and `#` extensions evaluate cleanly via `jiff`:
        let last_day = CronSpec::parse("0 0 L * *").unwrap();
        let jan1_2031 = crate::visibility::parse_rfc3339_to_ms("2031-01-01T00:00:00Z").unwrap();
        let jan31_2031 = crate::visibility::parse_rfc3339_to_ms("2031-01-31T00:00:00Z").unwrap();
        let feb28_2031 = crate::visibility::parse_rfc3339_to_ms("2031-02-28T00:00:00Z").unwrap();
        assert_eq!(last_day.next_after_ms(jan1_2031), Some(jan31_2031));
        assert_eq!(last_day.next_after_ms(jan31_2031), Some(feb28_2031));

        // 2031-03-15 is a Saturday -> nearest weekday `15W` is Friday 2031-03-14.
        let nearest_wd = CronSpec::parse("0 0 15W 3 *").unwrap();
        let mar14_2031 = crate::visibility::parse_rfc3339_to_ms("2031-03-14T00:00:00Z").unwrap();
        assert_eq!(nearest_wd.next_after_ms(jan1_2031), Some(mar14_2031));

        // Last Friday of January 2031 is 2031-01-31.
        let last_fri = CronSpec::parse("0 12 * * FRI#L").unwrap();
        let jan31_noon = crate::visibility::parse_rfc3339_to_ms("2031-01-31T12:00:00Z").unwrap();
        assert_eq!(last_fri.next_after_ms(jan1_2031), Some(jan31_noon));
    }

    #[test]
    fn corrupt_schedules_file_is_quarantined_never_wiped() {
        let dir = std::env::temp_dir().join(format!("flux_sched_corrupt_{}", vis_now_ms()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sched_file = dir.join(SCHEDULES_FILENAME);
        std::fs::write(&sched_file, b"{corrupt json!!!").unwrap();

        let vis = VisibilityEngine::open(None);
        let eng = ScheduleEngine::open(
            Some(dir.clone()),
            Vec::new(),
            "127.0.0.1:7233".to_string(),
            None,
            vis,
        );
        assert!(eng.load_error().is_some());
        // Attempting to create a schedule must fail rather than overwriting the original file!
        let res = eng.create(CreateScheduleInput {
            workflow_type: "MyWf".to_string(),
            spec_kind: "interval".to_string(),
            spec_expr: "every 5s".to_string(),
            ..Default::default()
        });
        assert!(res.is_err());
        assert_eq!(std::fs::read(&sched_file).unwrap(), b"{corrupt json!!!");
        let _ = std::fs::remove_dir_all(&dir);
    }

    static SCHED_ENV_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn sqlite_2000_schedules_fast_persist_reopen_count_list_page_and_due_index() {
        let _env_guard = SCHED_ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!(
            "flux_sched_sqlite_2k_{}_{}",
            std::process::id(),
            vis_now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let total_n = 2_050usize;
        let t0 = std::time::Instant::now();
        {
            let eng = ScheduleEngine::open(
                Some(dir.clone()),
                Vec::new(),
                "127.0.0.1:7233".to_string(),
                None,
                VisibilityEngine::open(None),
            );
            assert_eq!(eng.load_error(), None);
            for i in 0..total_n {
                let paused = i % 5 == 0; // 410 paused, 1640 active in due_index
                eng.create(CreateScheduleInput {
                    schedule_id: format!("sched-{i:05}"),
                    namespace: "scale-ns".to_string(),
                    workflow_type: "ScaleWf".to_string(),
                    spec_kind: "interval".to_string(),
                    spec_expr: "every 1h".to_string(),
                    paused,
                    ..Default::default()
                })
                .unwrap();
            }
            let elapsed = t0.elapsed();
            let max_allowed = if cfg!(debug_assertions) {
                Duration::from_secs(5)
            } else {
                Duration::from_secs(1)
            };
            assert!(
                elapsed < max_allowed,
                "creating {total_n} schedules took {:?} (expected < {:?})",
                elapsed,
                max_allowed
            );

            assert_eq!(eng.count_namespace("scale-ns"), total_n);
            assert_eq!(eng.count_namespace("other-ns"), 0);
            assert_eq!(eng.count_namespace("*"), total_n);

            // Verify due_index tracks exact active non-paused count.
            {
                let guard = eng.inner.state.read().unwrap();
                assert_eq!(guard.due_index.len(), total_n - (total_n / 5));
            }

            // Verify SQLite backup helper produces a self-contained readable DB.
            let backup_path = dir.join("backup_copy.db");
            assert!(eng.checkpoint_or_backup_db(&backup_path).unwrap());
            assert!(backup_path.exists());
            let bconn = Connection::open(&backup_path).unwrap();
            assert_eq!(sqlite_row_count(&bconn).unwrap(), total_n as i64);
        }

        // Reopen from `flux.schedules.db` and verify exact persistence, pagination & indexes.
        assert!(dir.join(SCHEDULES_DB_FILENAME).exists());
        let reopened = ScheduleEngine::open(
            Some(dir.clone()),
            Vec::new(),
            "127.0.0.1:7233".to_string(),
            None,
            VisibilityEngine::open(None),
        );
        assert_eq!(reopened.load_error(), None);
        assert_eq!(reopened.count_namespace("scale-ns"), total_n);
        assert_eq!(
            reopened.inner.state.read().unwrap().due_index.len(),
            total_n - (total_n / 5)
        );
        assert!(reopened.get("scale-ns", "sched-00000").unwrap().paused);
        assert!(!reopened.get("scale-ns", "sched-00001").unwrap().paused);

        // Verify SQLite-indexed `list_page` covers all items without duplicates or gaps.
        let mut seen_ids = HashSet::new();
        let page_size = 200usize;
        let mut offset = 0usize;
        loop {
            let (page, total) = reopened.list_page("scale-ns", offset, page_size).unwrap();
            assert_eq!(total, total_n);
            if page.is_empty() {
                break;
            }
            for item in &page {
                assert!(seen_ids.insert(item.schedule_id.clone()));
            }
            offset += page.len();
        }
        assert_eq!(seen_ids.len(), total_n);

        // Verify delta replication (Upsert + Delete + idempotent replay).
        let follower_dir = dir.join("follower");
        let follower = ScheduleEngine::open(
            Some(follower_dir),
            Vec::new(),
            "127.0.0.1:7233".to_string(),
            None,
            VisibilityEngine::open(None),
        );
        let sample = reopened.get("scale-ns", "sched-00001").unwrap();
        let upsert_delta = ScheduleDelta::Upsert {
            version: 1,
            item_json: serde_json::to_vec(&sample).unwrap(),
        };
        follower.apply_replicated_delta(&upsert_delta).unwrap();
        assert_eq!(follower.count_namespace("scale-ns"), 1);
        assert_eq!(follower.inner.state.read().unwrap().due_index.len(), 1);
        // Replay older/same version must be a no-op.
        follower.apply_replicated_delta(&upsert_delta).unwrap();
        assert_eq!(follower.count_namespace("scale-ns"), 1);

        let del_delta = ScheduleDelta::Delete {
            version: 2,
            namespace: "scale-ns".to_string(),
            schedule_id: "sched-00001".to_string(),
        };
        follower.apply_replicated_delta(&del_delta).unwrap();
        assert_eq!(follower.count_namespace("scale-ns"), 0);
        assert_eq!(follower.inner.state.read().unwrap().due_index.len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_json_migrates_to_sqlite_and_renames_source_file() {
        let _env_guard = SCHED_ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!(
            "flux_sched_migrate_{}_{}",
            std::process::id(),
            vis_now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let legacy_path = dir.join(SCHEDULES_FILENAME);
        let legacy_json = serde_json::json!([
            {
                "schedule_id": "legacy-1",
                "namespace": "mig-ns",
                "workflow_type": "LegacyWf",
                "task_queue": "tq",
                "spec_kind": "interval",
                "spec_expr": "every 1m",
                "timezone": "UTC",
                "interval_ms": 60000,
                "workflow_id_prefix": "legacy-1",
                "paused": false,
                "created_at_ms": 1000,
                "next_run_at_ms": 9999999999999u64
            },
            {
                "schedule_id": "legacy-2",
                "namespace": "mig-ns",
                "workflow_type": "LegacyWf",
                "task_queue": "tq",
                "spec_kind": "interval",
                "spec_expr": "every 5m",
                "timezone": "UTC",
                "interval_ms": 300000,
                "workflow_id_prefix": "legacy-2",
                "paused": true,
                "created_at_ms": 2000
            }
        ]);
        std::fs::write(&legacy_path, serde_json::to_vec_pretty(&legacy_json).unwrap()).unwrap();

        {
            let eng = ScheduleEngine::open(
                Some(dir.clone()),
                Vec::new(),
                "127.0.0.1:7233".to_string(),
                None,
                VisibilityEngine::open(None),
            );
            assert_eq!(eng.load_error(), None);
            assert_eq!(eng.count_namespace("mig-ns"), 2);
            assert!(eng.get("mig-ns", "legacy-1").is_some());
            assert!(eng.get("mig-ns", "legacy-2").is_some());

            // Original `flux.schedules.json` must be renamed to `flux.schedules.json.migrated.<ts>`.
            assert!(!legacy_path.exists());
            let migrated_exists = std::fs::read_dir(&dir)
                .unwrap()
                .filter_map(Result::ok)
                .any(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{SCHEDULES_FILENAME}.migrated."))
                });
            assert!(migrated_exists, "expected migrated legacy file in {dir:?}");

            // Delete both migrated schedules.
            assert!(eng.delete("mig-ns", "legacy-1").unwrap());
            assert!(eng.delete("mig-ns", "legacy-2").unwrap());
            assert_eq!(eng.count_namespace("mig-ns"), 0);
        }

        // Reopen: deleted schedules must NOT be re-imported!
        let reopened = ScheduleEngine::open(
            Some(dir.clone()),
            Vec::new(),
            "127.0.0.1:7233".to_string(),
            None,
            VisibilityEngine::open(None),
        );
        assert_eq!(reopened.load_error(), None);
        assert_eq!(reopened.count_namespace("mig-ns"), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn env_cap_override_enforces_exact_limit_with_exceeded_wording() {
        let _env_guard = SCHED_ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = std::env::var_os("FLUX_MAX_SCHEDULES_PER_NAMESPACE");
        std::env::set_var("FLUX_MAX_SCHEDULES_PER_NAMESPACE", "3");
        assert_eq!(max_schedules_per_namespace(), 3);

        let eng = ScheduleEngine::open(
            None,
            Vec::new(),
            "127.0.0.1:7233".to_string(),
            None,
            VisibilityEngine::open(None),
        );
        for i in 0..3 {
            eng.create(CreateScheduleInput {
                schedule_id: format!("cap-{i}"),
                namespace: "cap-ns".to_string(),
                workflow_type: "CapWf".to_string(),
                spec_kind: "interval".to_string(),
                spec_expr: "every 1m".to_string(),
                paused: true,
                ..Default::default()
            })
            .unwrap();
        }
        let err = eng
            .create(CreateScheduleInput {
                schedule_id: "cap-3".to_string(),
                namespace: "cap-ns".to_string(),
                workflow_type: "CapWf".to_string(),
                spec_kind: "interval".to_string(),
                spec_expr: "every 1m".to_string(),
                paused: true,
                ..Default::default()
            })
            .unwrap_err();
        assert_eq!(err, "maximum schedules per namespace (3) exceeded for 'cap-ns'");
        assert!(err.contains("exceeded"));

        // Another namespace still has its own independent cap of 3.
        eng.create(CreateScheduleInput {
            schedule_id: "other-0".to_string(),
            namespace: "other-cap-ns".to_string(),
            workflow_type: "CapWf".to_string(),
            spec_kind: "interval".to_string(),
            spec_expr: "every 1m".to_string(),
            paused: true,
            ..Default::default()
        })
        .unwrap();

        // `0` means unlimited (`usize::MAX`).
        std::env::set_var("FLUX_MAX_SCHEDULES_PER_NAMESPACE", "0");
        assert_eq!(max_schedules_per_namespace(), usize::MAX);
        eng.create(CreateScheduleInput {
            schedule_id: "cap-3".to_string(),
            namespace: "cap-ns".to_string(),
            workflow_type: "CapWf".to_string(),
            spec_kind: "interval".to_string(),
            spec_expr: "every 1m".to_string(),
            paused: true,
            ..Default::default()
        })
        .unwrap();

        match prev {
            Some(v) => std::env::set_var("FLUX_MAX_SCHEDULES_PER_NAMESPACE", v),
            None => std::env::remove_var("FLUX_MAX_SCHEDULES_PER_NAMESPACE"),
        }
        assert_eq!(
            max_schedules_per_namespace(),
            DEFAULT_MAX_SCHEDULES_PER_NAMESPACE
        );
    }
}
