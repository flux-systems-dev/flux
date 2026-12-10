//! Durable Recurring Schedule Engine (`ScheduleEngine`).
//!
//! - Action times come from Temporal's schedule-spec model (`schedule_spec.rs`): every cron
//!   string, calendar and interval is compiled into structured calendars and intervals, and all
//!   of a spec's entries are a union, minus its excludes, inside `start_time..=end_time`.
//! - `CronSpec` (`croner` + `chrono_tz`) evaluates workflow-level `cron_schedule` strings, and
//!   the few stored schedule strings that only the cron library can express.
//! - Generates collision-free 128-bit random hex `schedule_id`s via `getrandom`.
//! - Enforces tenant auth/quota/payload limits on every scheduled run (`created_by_tenant`).
//! - Never wipes `flux.schedules.json` on read/parse error (quarantines corrupt file & latches error).
//! - Persists to temp file + `fsync` + atomic `rename` *before* mutating in-memory state.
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
use chrono::{DateTime, Datelike, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use flux_proto::temporal::api::schedule::v1 as sched_v1;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

pub const SCHEDULES_FILENAME: &str = "flux.schedules.json";
const MAX_RECENT_RUNS: usize = 15;
const MAX_RETRY_BACKOFF_MS: u64 = 60_000;
/// Temporal's defaults for `SchedulePolicies.catchup_window`.
pub(crate) const DEFAULT_CATCHUP_WINDOW_MS: u64 = 365 * 24 * 3_600 * 1_000;
pub(crate) const MIN_CATCHUP_WINDOW_MS: u64 = 10_000;
const COMPUTE_LIMIT_MESSAGE: &str =
    "schedule spec next-time search exceeded the compute iteration limit";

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

fn max_days_in_month(month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 29,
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

    fn matching_years(&self) -> Vec<i32> {
        (1970..=self.max_yr).filter(|&y| self.matches(y)).collect()
    }
}

#[derive(Clone, Debug)]
enum CronInner {
    Pattern {
        cron: Box<Cron>,
        year_filter: Option<YearFilter>,
    },
    IntervalMs(u64),
}

/// Timezone-aware Cron wrapper backed by `croner::Cron` + `chrono_tz::Tz` (plus Temporal `@every <dur>`
/// and 6/7-field Temporal year constraints such as `"30 9 * * * 2030"`).
#[derive(Clone, Debug)]
pub struct CronSpec {
    inner: CronInner,
    tz: Tz,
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
        let tz: Tz = tz_name
            .parse()
            .map_err(|_| format!("invalid IANA timezone '{tz_name}'"))?;

        if expr.to_ascii_lowercase().starts_with("@every ") {
            let (ms, _) = parse_interval_spec(expr, None)?;
            return Ok(Self {
                inner: CronInner::IntervalMs(ms.max(1_000)),
                tz,
            });
        }

        // Strict lexical validation (`V3-C1`): reject empty comma list items or malformed tokens
        // before `croner` can construct an all-zero bitset that scans 3,000 years second-by-second.
        let raw_fields: Vec<&str> = expr.split_whitespace().collect();
        let mut year_filter: Option<YearFilter> = None;
        let mut croner_expr = expr.to_string();
        if !expr.starts_with('@') {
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
            if raw_fields.len() == 6 {
                if let Some(yf) = YearFilter::parse_token(raw_fields[5]) {
                    // Temporal 6-field cron with trailing 4-digit year: `min hr dom mon dow year` (`sec = 0`).
                    croner_expr = raw_fields[..5].join(" ");
                    year_filter = Some(yf);
                }
            } else if raw_fields.len() == 7 {
                let Some(yf) = YearFilter::parse_token(raw_fields[6]) else {
                    return Err(format!(
                        "invalid 7-field cron expression '{raw}': invalid year field '{}'",
                        raw_fields[6]
                    ));
                };
                croner_expr = raw_fields[..6].join(" ");
                year_filter = Some(yf);
            }
        }

        let mut builder = Cron::new(&croner_expr);
        builder.pattern.with_seconds_optional = true;
        let cron = builder
            .parse()
            .map_err(|e| format!("invalid cron expression '{raw}': {e}"))?;

        // O(1) bitset non-emptiness check across every time unit (`V3-C1`):
        // Guarantees `find_next_occurrence` can NEVER walk across empty second/minute/hour/month/day sets!
        if !(0..60).any(|s| cron.pattern.second_match(s).unwrap_or(false)) {
            return Err(format!("invalid cron expression '{raw}': no matching second"));
        }
        if !(0..60).any(|m| cron.pattern.minute_match(m).unwrap_or(false)) {
            return Err(format!("invalid cron expression '{raw}': no matching minute"));
        }
        if !(0..24).any(|h| cron.pattern.hour_match(h).unwrap_or(false)) {
            return Err(format!("invalid cron expression '{raw}': no matching hour"));
        }
        if !(1..=12).any(|mo| cron.pattern.month_match(mo).unwrap_or(false)) {
            return Err(format!("invalid cron expression '{raw}': no matching month"));
        }

        let years_to_check: Vec<i32> = if let Some(ref yf) = year_filter {
            yf.matching_years()
        } else {
            (2025i32..=2032i32).collect()
        };
        let mut any_valid_date = false;
        'yr: for yr in years_to_check {
            let is_leap = (yr % 4 == 0 && yr % 100 != 0) || (yr % 400 == 0);
            for m in 1u8..=12u8 {
                if !cron.pattern.month_match(m as u32).unwrap_or(false) {
                    continue;
                }
                let max_d = if m == 2 && !is_leap {
                    28
                } else {
                    max_days_in_month(m)
                };
                for d in 1u8..=max_d {
                    if cron.pattern.day_match(yr, m as u32, d as u32).unwrap_or(false) {
                        any_valid_date = true;
                        break 'yr;
                    }
                }
            }
        }
        if !any_valid_date {
            return Err(format!(
                "impossible calendar date in cron expression '{raw}' (never fires within valid calendar bounds)"
            ));
        }

        let spec = Self {
            inner: CronInner::Pattern {
                cron: Box::new(cron),
                year_filter,
            },
            tz,
        };
        if spec.next_after_ms(0).is_none() {
            return Err(format!(
                "cron expression '{raw}' never fires within valid calendar bounds"
            ));
        }
        Ok(spec)
    }

    #[inline]
    pub fn timezone(&self) -> Tz {
        self.tz
    }

    /// Compute the next occurrence strictly after `after_ms` in the configured IANA timezone.
    pub fn next_after_ms(&self, after_ms: u64) -> Option<u64> {
        match &self.inner {
            CronInner::IntervalMs(iv) => Some(after_ms.saturating_add(*iv)),
            CronInner::Pattern { cron, year_filter } => {
                let secs = (after_ms / 1000) as i64;
                let nsecs = ((after_ms % 1000) * 1_000_000) as u32;
                let utc_dt: DateTime<Utc> = DateTime::from_timestamp(secs, nsecs)?;
                let mut cursor_dt: DateTime<Tz> = utc_dt.with_timezone(&self.tz);
                if let Some(yf) = year_filter {
                    loop {
                        let cand = cron.find_next_occurrence(&cursor_dt, false).ok()?;
                        let yr = cand.year();
                        if yr > yf.max_yr || yr >= 4999 {
                            return None;
                        }
                        if yf.matches(yr) {
                            let next_ms = cand.timestamp_millis();
                            return (next_ms >= 0).then_some(next_ms as u64);
                        }
                        let next_yr = yf.next_matching_year_from(yr.saturating_add(1))?;
                        let start_of_next_yr = self
                            .tz
                            .with_ymd_and_hms(next_yr, 1, 1, 0, 0, 0)
                            .earliest()
                            .or_else(|| {
                                self.tz
                                    .with_ymd_and_hms(next_yr, 1, 1, 1, 0, 0)
                                    .earliest()
                            })?;
                        cursor_dt = start_of_next_yr - chrono::Duration::seconds(1);
                    }
                } else {
                    let next_dt = cron.find_next_occurrence(&cursor_dt, false).ok()?;
                    if next_dt.year() >= 4999 {
                        return None;
                    }
                    let next_ms = next_dt.timestamp_millis();
                    (next_ms > 0).then_some(next_ms as u64)
                }
            }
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
    let nominal_second = DateTime::<Utc>::from_timestamp((nominal_ms / 1_000) as i64, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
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

fn write_snapshot_atomic(path: &Path, snapshot: &[ScheduleItem]) -> std::io::Result<Vec<u8>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json_bytes = serde_json::to_vec_pretty(snapshot).map_err(std::io::Error::other)?;
    static SCHED_TMP_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = SCHED_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_extension(format!("schedules.json.tmp.{seq}"));
    {
        let mut f = File::create(&tmp_path)?;
        f.write_all(&json_bytes)?;
        f.sync_all()?;
    }
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(dir_file) = File::open(parent) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(json_bytes)
}

enum DispatchOutcome {
    Started(ScheduleRunRecord),
    SkippedOverlap,
    BufferedOverlap,
    PermanentReject(String),
    TransientError(String),
}

struct ScheduleInner {
    items: RwLock<Vec<ScheduleItem>>,
    persist_lock: std::sync::Mutex<()>,
    persist_path: Option<PathBuf>,
    load_error: RwLock<Option<String>>,
    sched_version: AtomicU64,
    shards: Vec<ShardEdgeHandle>,
    local_grpc_url: String,
    internal_auth_key: Option<String>,
    visibility: VisibilityEngine,
    tenant_auth: RwLock<Option<SingleNodeAuth>>,
    client_cache: tokio::sync::Mutex<Option<FluxTemporalClient>>,
    known_closed_runs: RwLock<std::collections::HashSet<(String, String, String)>>,
    last_buffered_check_ms: RwLock<std::collections::HashMap<(String, String), u64>>,
}

impl ScheduleInner {
    fn check_healthy_store(&self) -> Result<(), String> {
        if let Some(ref err) = *self.load_error.read().unwrap_or_else(|e| e.into_inner()) {
            return Err(err.clone());
        }
        Ok(())
    }

    /// Atomically persists `candidate` to `<data_dir>/flux.schedules.json` (temp + fsync + rename)
    /// **before** mutating `self.items` in memory (`codex 17`). Returns `(version, json_bytes)`.
    fn commit_mutation<F, R>(&self, mutate: F) -> Result<(R, u64, Vec<u8>), String>
    where
        F: FnOnce(&mut Vec<ScheduleItem>) -> Result<R, String>,
    {
        self.check_healthy_store()?;
        let _guard = self
            .persist_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut candidate: Vec<ScheduleItem> = self
            .items
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let out = mutate(&mut candidate)?;
        let json_bytes = if let Some(ref path) = self.persist_path {
            write_snapshot_atomic(path, &candidate)
                .map_err(|e| format!("failed to persist schedule store '{}': {e}", path.display()))?
        } else {
            serde_json::to_vec(&candidate).map_err(|e| e.to_string())?
        };
        let next_ver = self.sched_version.fetch_add(1, Ordering::AcqRel) + 1;
        *self.items.write().unwrap_or_else(|e| e.into_inner()) = candidate;
        Ok((out, next_ver, json_bytes))
    }

    fn apply_follower_snapshot(&self, version: u64, json_bytes: &[u8]) -> Result<(), String> {
        let cur = self.sched_version.load(Ordering::Acquire);
        if version <= cur {
            return Ok(());
        }
        let parsed: Vec<ScheduleItem> = serde_json::from_slice(json_bytes)
            .map_err(|e| format!("invalid replicated schedule snapshot: {e}"))?;
        let _guard = self
            .persist_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if version <= self.sched_version.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(ref path) = self.persist_path {
            if self
                .load_error
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_none()
            {
                write_snapshot_atomic(path, &parsed).map_err(|e| {
                    format!(
                        "failed to persist replicated schedule snapshot '{}': {e}",
                        path.display()
                    )
                })?;
            }
        }
        *self.items.write().unwrap_or_else(|e| e.into_inner()) = parsed;
        self.sched_version.store(version, Ordering::Release);
        Ok(())
    }

    async fn replicate_if_leader(&self, version: u64, json_bytes: Vec<u8>) {
        if let Some(s0) = self.shards.first() {
            if s0.is_clustered() && s0.is_leader() {
                let _ = s0.replicate_schedules_snapshot(version, json_bytes).await;
            }
        }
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
        let persist_path = data_dir.map(|d| d.join(SCHEDULES_FILENAME));
        let mut loaded_items = Vec::new();
        let mut init_load_error: Option<String> = None;

        if let Some(ref p) = persist_path {
            if p.exists() {
                match std::fs::read(p) {
                    Ok(raw_bytes) => match serde_json::from_slice::<Vec<ScheduleItem>>(&raw_bytes) {
                        Ok(items) => {
                            loaded_items = items;
                        }
                        Err(parse_err) => {
                            let corrupt_backup = p.with_extension(format!(
                                "schedules.json.corrupt.{}",
                                vis_now_ms()
                            ));
                            let _ = std::fs::copy(p, &corrupt_backup);
                            let msg = format!(
                                "corrupt schedule store '{}' ({parse_err}); quarantined copy at '{}' — refusing to overwrite",
                                p.display(),
                                corrupt_backup.display()
                            );
                            eprintln!("WARN [flux-schedules]: {msg}");
                            init_load_error = Some(msg);
                        }
                    },
                    Err(io_err) => {
                        let msg = format!(
                            "failed to read schedule store '{}' ({io_err}) — refusing to overwrite",
                            p.display()
                        );
                        eprintln!("WARN [flux-schedules]: {msg}");
                        init_load_error = Some(msg);
                    }
                }
            }
        }

        let inner = Arc::new(ScheduleInner {
            items: RwLock::new(loaded_items),
            persist_lock: std::sync::Mutex::new(()),
            persist_path,
            load_error: RwLock::new(init_load_error),
            sched_version: AtomicU64::new(1),
            shards: shards.clone(),
            local_grpc_url,
            internal_auth_key,
            visibility,
            tenant_auth: RwLock::new(None),
            client_cache: tokio::sync::Mutex::new(None),
            known_closed_runs: RwLock::new(std::collections::HashSet::new()),
            last_buffered_check_ms: RwLock::new(std::collections::HashMap::new()),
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
                let mut ticker = tokio::time::interval(Duration::from_millis(100));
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

    pub fn apply_replicated_snapshot_json(&self, version: u64, raw: &[u8]) -> Result<(), String> {
        self.inner.apply_follower_snapshot(version, raw)
    }

    async fn tick_due_schedules(&self) {
        if self.inner.check_healthy_store().is_err() {
            return;
        }
        let now = vis_now_ms();
        let due_list: Vec<ScheduleItem> = {
            let guard = self.inner.items.read().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .filter(|s| {
                    (is_due(s, now) || !s.buffered_starts.is_empty())
                        && s.retry_not_before_ms.is_none_or(|nb| now >= nb)
                })
                .cloned()
                .collect()
        };
        if due_list.is_empty() {
            return;
        }
        for sched in due_list {
            if let Some(&buf_ts) = sched.buffered_starts.first() {
                let manual = sched.buffered_manual.contains(&buf_ts);
                let out_of_actions = sched.limited_actions && sched.remaining_actions <= 0;
                if !manual && (sched.paused || out_of_actions) {
                    // A scheduled start whose turn comes while the schedule is paused or out
                    // of actions is dropped. Triggers and backfills are not held back.
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
                            pop_buffered_start(target, buf_ts);
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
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
                            let commit_res = self.inner.commit_mutation(|items| {
                                if let Some(target) = items.iter_mut().find(|s| {
                                    s.schedule_id == sched.schedule_id
                                        && s.namespace == sched.namespace
                                }) {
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
                                }
                                Ok(())
                            });
                            if let Ok(((), ver, snap)) = commit_res {
                                self.inner.replicate_if_leader(ver, snap).await;
                            }
                        }
                    }
                }
            }
            if !is_due(&sched, now) {
                continue;
            }
            let Some(scheduled_ms) = sched.next_run_at_ms else {
                continue;
            };
            let nominal_ms = sched.next_nominal_at_ms.unwrap_or(scheduled_ms);
            let wall_now = vis_now_ms();
            if !produces_time(&sched, nominal_ms) {
                let commit_res = self.inner.commit_mutation(|items| {
                    if let Some(target) = items.iter_mut().find(|s| {
                        s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                    }) {
                        if target.next_run_at_ms == Some(scheduled_ms) {
                            set_next_run(target, wall_now);
                        }
                    }
                    Ok(())
                });
                if let Ok(((), ver, snap)) = commit_res {
                    self.inner.replicate_if_leader(ver, snap).await;
                }
                continue;
            }
            if wall_now.saturating_sub(scheduled_ms) > catchup_window_ms(&sched) {
                // Too late to be worth starting: count it and move on to the next time.
                let commit_res = self.inner.commit_mutation(|items| {
                    if let Some(target) = items.iter_mut().find(|s| {
                        s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                    }) {
                        if target.next_run_at_ms == Some(scheduled_ms) {
                            target.missed_catchup_window =
                                target.missed_catchup_window.saturating_add(1);
                            target.retry_not_before_ms = None;
                            set_next_run(target, scheduled_ms.max(wall_now));
                        }
                    }
                    Ok(())
                });
                if let Ok(((), ver, snap)) = commit_res {
                    self.inner.replicate_if_leader(ver, snap).await;
                }
                continue;
            }
            match self
                .inner
                .dispatch_schedule_start_with_overlap(&sched, nominal_ms, 0)
                .await
            {
                DispatchOutcome::Started(mut rec) => {
                    rec.triggered_at_ms = scheduled_ms;
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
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
                            }
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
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
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                target.overlap_skipped = target.overlap_skipped.saturating_add(1);
                                set_next_run(target, scheduled_ms.max(wall_now));
                            }
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
                    }
                }
                DispatchOutcome::BufferedOverlap => {
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
                            if target.next_run_at_ms == Some(scheduled_ms) {
                                let cap = if target.overlap_policy == 3 { 100 } else { 1 };
                                push_buffered_start(target, nominal_ms, false, cap);
                                set_next_run(target, scheduled_ms.max(wall_now));
                            }
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
                    }
                }
                DispatchOutcome::TransientError(err_msg) => {
                    // Keep `next_run_at_ms = Some(scheduled_ms)` so daily/cron runs are NEVER skipped (`codex 16`)!
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
                            let next_fail = target.consecutive_failures.saturating_add(1);
                            let shift = (next_fail.saturating_sub(1)).min(6);
                            let backoff_ms = (200u64 << shift).min(MAX_RETRY_BACKOFF_MS);
                            target.consecutive_failures = next_fail;
                            target.retry_not_before_ms = Some(wall_now.saturating_add(backoff_ms));
                            target.last_error = Some(err_msg);
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
                    }
                }
                DispatchOutcome::PermanentReject(err_msg) => {
                    // Permanent validation/permission error (e.g. payload cap shrunk): pause schedule & surface error.
                    let commit_res = self.inner.commit_mutation(|items| {
                        if let Some(target) = items.iter_mut().find(|s| {
                            s.schedule_id == sched.schedule_id && s.namespace == sched.namespace
                        }) {
                            target.paused = true;
                            target.next_run_at_ms = None;
                            target.next_nominal_at_ms = None;
                            target.retry_not_before_ms = None;
                            target.last_error = Some(err_msg);
                        }
                        Ok(())
                    });
                    if let Ok(((), ver, snap)) = commit_res {
                        self.inner.replicate_if_leader(ver, snap).await;
                    }
                }
            }
        }
    }

    pub fn list(&self, namespace_filter: Option<&str>) -> Vec<ScheduleItem> {
        let guard = self.inner.items.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<ScheduleItem> = guard
            .iter()
            .filter(|s| match namespace_filter {
                None | Some("*") | Some("") => true,
                Some(ns) => s.namespace == ns,
            })
            .cloned()
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.created_at_ms));
        out
    }

    pub fn get(&self, namespace: &str, schedule_id: &str) -> Option<ScheduleItem> {
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let guard = self.inner.items.read().unwrap_or_else(|e| e.into_inner());
        guard
            .iter()
            .find(|s| s.schedule_id == schedule_id && (ns == "*" || s.namespace == ns))
            .cloned()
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
        let _: Tz = timezone
            .parse()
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
        let ((), ver, snap) = self.inner.commit_mutation(|items| {
            let Some(item) = items
                .iter_mut()
                .find(|s| s.schedule_id == schedule_id && s.namespace == namespace)
            else {
                return Ok(());
            };
            item.compute_limit_hit = true;
            item.next_run_at_ms = None;
            item.next_nominal_at_ms = None;
            item.last_error = Some(COMPUTE_LIMIT_MESSAGE.to_string());
            Ok(())
        })?;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let inner = Arc::clone(&self.inner);
            rt.spawn(async move {
                inner.replicate_if_leader(ver, snap).await;
            });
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
        let (created, ver, snap) = self.inner.commit_mutation(|items| {
            if items
                .iter()
                .any(|s| s.namespace == item.namespace && s.schedule_id == item.schedule_id)
            {
                return Err(format!(
                    "schedule '{}' already exists in namespace '{}'",
                    item.schedule_id, item.namespace
                ));
            }
            items.push(item.clone());
            Ok(item)
        })?;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let inner = Arc::clone(&self.inner);
            rt.spawn(async move {
                inner.replicate_if_leader(ver, snap).await;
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
        let (created, ver, snap) = self.inner.commit_mutation(|items| {
            let ns_count = items.iter().filter(|s| s.namespace == item.namespace).count();
            if ns_count >= 256 {
                return Err(format!(
                    "maximum schedules per namespace (256) exceeded for '{}'",
                    item.namespace
                ));
            }
            if items
                .iter()
                .any(|s| s.namespace == item.namespace && s.schedule_id == item.schedule_id)
            {
                return Err(format!(
                    "schedule '{}' already exists in namespace '{}'",
                    item.schedule_id, item.namespace
                ));
            }
            items.push(item.clone());
            Ok(item)
        })?;
        self.inner.replicate_if_leader(ver, snap).await;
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
        let (updated, ver, snap) = self.inner.commit_mutation(|items| {
            let item = items
                .iter_mut()
                .find(|s| s.schedule_id == schedule_id && (ns == "*" || s.namespace == ns))
                .ok_or_else(|| format!("schedule '{}' not found", schedule_id))?;
            item.paused = paused;
            if let Some(n) = note {
                if !n.is_empty() {
                    item.notes = n.to_string();
                }
            }
            item.retry_not_before_ms = None;
            set_next_run(item, now);
            Ok(item.clone())
        })?;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let inner = Arc::clone(&self.inner);
            rt.spawn(async move {
                inner.replicate_if_leader(ver, snap).await;
            });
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

        let (updated, ver, snap) = self.inner.commit_mutation(|items| {
            let existing = items
                .iter_mut()
                .find(|s| {
                    s.namespace == replacement.namespace && s.schedule_id == replacement.schedule_id
                })
                .ok_or_else(|| format!("schedule '{}' not found", replacement.schedule_id))?;
            Self::apply_update(existing, &replacement, &input);
            Ok(existing.clone())
        })?;
        self.inner.replicate_if_leader(ver, snap).await;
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
        let snapshot = {
            let guard = self.inner.items.read().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .find(|s| s.schedule_id == schedule_id && (ns == "*" || s.namespace == ns))
                .cloned()
                .ok_or_else(|| format!("schedule '{}' not found", schedule_id))?
        };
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
                let (updated, ver, snap) = self.inner.commit_mutation(|items| {
                    let item = items
                        .iter_mut()
                        .find(|s| {
                            s.schedule_id == snapshot.schedule_id
                                && s.namespace == snapshot.namespace
                        })
                        .ok_or_else(|| {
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
                    Ok(item.clone())
                })?;
                self.inner.replicate_if_leader(ver, snap).await;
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
                let (updated, ver, snap) = self.inner.commit_mutation(|items| {
                    let item = items
                        .iter_mut()
                        .find(|s| {
                            s.schedule_id == snapshot.schedule_id
                                && s.namespace == snapshot.namespace
                        })
                        .ok_or_else(|| {
                            format!("schedule '{}' was deleted concurrently", schedule_id)
                        })?;
                    item.overlap_skipped = item.overlap_skipped.saturating_add(1);
                    Ok(item.clone())
                })?;
                self.inner.replicate_if_leader(ver, snap).await;
                Ok((updated, None))
            }
            DispatchOutcome::BufferedOverlap => {
                let eff = if overlap_policy > 0 {
                    overlap_policy
                } else {
                    snapshot.overlap_policy
                };
                let (updated, ver, snap) = self.inner.commit_mutation(|items| {
                    let item = items
                        .iter_mut()
                        .find(|s| {
                            s.schedule_id == snapshot.schedule_id
                                && s.namespace == snapshot.namespace
                        })
                        .ok_or_else(|| {
                            format!("schedule '{}' was deleted concurrently", schedule_id)
                        })?;
                    let cap = if eff == 3 { 100 } else { 1 };
                    push_buffered_start(item, fire_ms, true, cap);
                    Ok(item.clone())
                })?;
                self.inner.replicate_if_leader(ver, snap).await;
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
        let mut cur_snapshot = {
            let guard = self.inner.items.read().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .find(|s| s.schedule_id == schedule_id && (ns == "*" || s.namespace == ns))
                .cloned()
                .ok_or_else(|| format!("schedule '{}' not found", schedule_id))?
        };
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

        let (updated, ver, snap) = self.inner.commit_mutation(|items| {
            let item = items
                .iter_mut()
                .find(|s| {
                    s.schedule_id == cur_snapshot.schedule_id
                        && s.namespace == cur_snapshot.namespace
                })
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
            Ok(item.clone())
        })?;
        self.inner.replicate_if_leader(ver, snap).await;
        Ok(updated)
    }

    pub fn delete(&self, namespace: &str, schedule_id: &str) -> Result<bool, String> {
        let ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let mut found_ns: Option<String> = None;
        let (deleted, ver, snap) = self.inner.commit_mutation(|items| {
            if let Some(pos) = items
                .iter()
                .position(|s| s.schedule_id == schedule_id && (ns == "*" || s.namespace == ns))
            {
                let rem = items.remove(pos);
                found_ns = Some(rem.namespace);
                Ok(true)
            } else {
                Ok(false)
            }
        })?;
        if deleted {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let inner = Arc::clone(&self.inner);
                rt.spawn(async move {
                    inner.replicate_if_leader(ver, snap).await;
                });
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
                let (created, ver, snap) = self.inner.commit_mutation(|items| {
                    if items
                        .iter()
                        .any(|s| s.namespace == item.namespace && s.schedule_id == item.schedule_id)
                    {
                        return Err(format!(
                            "schedule '{}' already exists in namespace '{}'",
                            item.schedule_id, item.namespace
                        ));
                    }
                    let ns_count = items.iter().filter(|s| s.namespace == item.namespace).count();
                    if ns_count >= 256 {
                        return Err(format!(
                            "namespace '{}' reached maximum schedule limit (256)",
                            item.namespace
                        ));
                    }
                    items.push(item.clone());
                    Ok(item)
                })?;
                self.inner.replicate_if_leader(ver, snap).await;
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
                let (updated, ver, snap) = self.inner.commit_mutation(|items| {
                    let existing = items
                        .iter_mut()
                        .find(|s| {
                            s.namespace == replacement.namespace
                                && s.schedule_id == replacement.schedule_id
                        })
                        .ok_or_else(|| format!("schedule '{}' not found", replacement.schedule_id))?;
                    Self::apply_update(existing, &replacement, &input);
                    Ok(existing.clone())
                })?;
                self.inner.replicate_if_leader(ver, snap).await;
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
}
