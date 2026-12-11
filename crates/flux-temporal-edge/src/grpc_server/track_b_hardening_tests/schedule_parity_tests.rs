//! Schedules held to what Temporal answered in the differential run of 4 December 2026.
//!
//! `testdata/schedule_parity_temporal.json` is the Temporal side of every
//! `workflow.create_schedule/` probe of that run: the status code and message of
//! `CreateSchedule`, the spec `DescribeSchedule` returned and the times
//! `ListScheduleMatchingTimes` returned for two windows in 2031. The first test sends the
//! same requests through the in-process gRPC edge and compares all of it.

#![allow(deprecated)] // `exclude_calendar` is deprecated in the API and still accepted.

use super::*;
use crate::schedules::{CreateScheduleInput, ScheduleEngine, ScheduleItem, SCHEDULES_FILENAME};
use crate::visibility::VisibilityEngine;
use flux_proto::temporal::api::schedule::v1 as sched_v1;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;
use serde_json::{json, Value};

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/testdata/schedule_parity_temporal.json"
));
const NS: &str = "default";
/// Temporal's text here comes from loading its internal scheduler workflow, not from a rule
/// about schedules. The status code is compared; the wording is not copied.
const MESSAGE_NOT_COMPARED: &[&str] = &["no schedule id"];

fn seconds(s: i64) -> ProtoDuration {
    ProtoDuration {
        seconds: s,
        nanos: 0,
    }
}

fn rfc3339(text: &str) -> ProtoTimestamp {
    let t: jiff::Timestamp = text.parse().unwrap();
    ProtoTimestamp {
        seconds: t.as_second(),
        nanos: 0,
    }
}

fn utc_text(t: &ProtoTimestamp) -> String {
    let ts = jiff::Timestamp::new(t.seconds, t.nanos).unwrap();
    let precision = if t.nanos == 0 {
        0
    } else if t.nanos % 1_000_000 == 0 {
        3
    } else if t.nanos % 1_000 == 0 {
        6
    } else {
        9
    };
    jiff::fmt::temporal::DateTimePrinter::new()
        .precision(Some(precision))
        .timestamp_to_string(&ts)
}

/// The probe's valid request: a paused schedule with an action and no times.
fn valid_request(schedule_id: &str) -> ws_v1::CreateScheduleRequest {
    ws_v1::CreateScheduleRequest {
        namespace: NS.to_string(),
        schedule_id: schedule_id.to_string(),
        request_id: format!("req-{schedule_id}"),
        schedule: Some(sched_v1::Schedule {
            state: Some(sched_v1::ScheduleState {
                paused: true,
                ..Default::default()
            }),
            action: Some(start_workflow_action(
                schedule_id,
                "fluxbench-parity-no-worker",
            )),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn start_workflow_action(schedule_id: &str, task_queue: &str) -> sched_v1::ScheduleAction {
    sched_v1::ScheduleAction {
        action: Some(sched_v1::schedule_action::Action::StartWorkflow(
            flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo {
                workflow_id: format!("{schedule_id}-run"),
                workflow_type: Some(WorkflowType {
                    name: "FluxbenchParityNoWorker".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: task_queue.to_string(),
                    ..Default::default()
                }),
                workflow_run_timeout: Some(seconds(5)),
                ..Default::default()
            },
        )),
    }
}

fn text(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").to_string()
}

fn calendar_from_json(v: &Value) -> sched_v1::CalendarSpec {
    sched_v1::CalendarSpec {
        second: text(v, "second"),
        minute: text(v, "minute"),
        hour: text(v, "hour"),
        day_of_month: text(v, "day_of_month"),
        month: text(v, "month"),
        year: text(v, "year"),
        day_of_week: text(v, "day_of_week"),
        comment: text(v, "comment"),
    }
}

fn spec_from_json(v: &Value) -> sched_v1::ScheduleSpec {
    let list = |key: &str| {
        v.get(key)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    sched_v1::ScheduleSpec {
        cron_string: list("cron_string")
            .iter()
            .map(|c| c.as_str().unwrap().to_string())
            .collect(),
        calendar: list("calendar").iter().map(calendar_from_json).collect(),
        exclude_calendar: list("exclude_calendar")
            .iter()
            .map(calendar_from_json)
            .collect(),
        interval: list("interval")
            .iter()
            .map(|iv| sched_v1::IntervalSpec {
                interval: iv["interval_seconds"].as_i64().map(seconds),
                phase: iv.get("phase_seconds").and_then(Value::as_i64).map(seconds),
            })
            .collect(),
        start_time: v.get("start_time").and_then(Value::as_str).map(rfc3339),
        end_time: v.get("end_time").and_then(Value::as_str).map(rfc3339),
        jitter: v.get("jitter_seconds").and_then(Value::as_i64).map(seconds),
        timezone_name: text(v, "timezone_name"),
        ..Default::default()
    }
}

/// Applies what the probe's mutation did to the valid request.
fn apply_mutation(req: &mut ws_v1::CreateScheduleRequest, mutation: &Value) {
    let start_workflow = |req: &mut ws_v1::CreateScheduleRequest,
                          f: &dyn Fn(
        &mut flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo,
    )| {
        let action = req.schedule.as_mut().unwrap().action.as_mut().unwrap();
        let Some(sched_v1::schedule_action::Action::StartWorkflow(start)) = action.action.as_mut()
        else {
            panic!("the valid request has a start-workflow action");
        };
        f(start);
    };
    match mutation.get("clear").and_then(Value::as_str) {
        Some("schedule_id") => req.schedule_id.clear(),
        Some("schedule") => req.schedule = None,
        Some("action") => req.schedule.as_mut().unwrap().action = None,
        Some("workflow_type") => start_workflow(req, &|s| s.workflow_type = None),
        Some("task_queue") => start_workflow(req, &|s| s.task_queue = None),
        Some(other) => panic!("unknown field to clear: {other}"),
        None => {}
    }
    if let Some(spec) = mutation.get("spec") {
        req.schedule.as_mut().unwrap().spec = Some(spec_from_json(spec));
    }
    if let Some(window) = mutation
        .get("catchup_window_seconds")
        .and_then(Value::as_i64)
    {
        req.schedule.as_mut().unwrap().policies = Some(sched_v1::SchedulePolicies {
            catchup_window: Some(seconds(window)),
            ..Default::default()
        });
    }
}

fn ranges_json(ranges: &[sched_v1::Range]) -> Value {
    let one = |r: &sched_v1::Range| {
        let mut out = serde_json::Map::new();
        for (key, value) in [("start", r.start), ("end", r.end), ("step", r.step)] {
            if value != 0 {
                out.insert(key.to_string(), json!(value));
            }
        }
        Value::Object(out)
    };
    Value::Array(ranges.iter().map(one).collect())
}

fn calendar_json(cal: &sched_v1::StructuredCalendarSpec) -> Value {
    let mut out = serde_json::Map::new();
    for (key, ranges) in [
        ("second", &cal.second),
        ("minute", &cal.minute),
        ("hour", &cal.hour),
        ("day_of_month", &cal.day_of_month),
        ("month", &cal.month),
        ("year", &cal.year),
        ("day_of_week", &cal.day_of_week),
    ] {
        if !ranges.is_empty() {
            out.insert(key.to_string(), ranges_json(ranges));
        }
    }
    if !cal.comment.is_empty() {
        out.insert("comment".to_string(), json!(cal.comment));
    }
    Value::Object(out)
}

/// A spec in the shape the run recorded it: proto field names, unset fields left out,
/// durations as `"<n>s"` and timestamps replaced by a placeholder.
fn spec_json(spec: &sched_v1::ScheduleSpec) -> Value {
    let duration = |d: &ProtoDuration| {
        assert_eq!(d.nanos, 0, "the probes use whole seconds");
        json!(format!("{}s", d.seconds))
    };
    let mut out = serde_json::Map::new();
    if !spec.cron_string.is_empty() {
        out.insert("cron_string".to_string(), json!(spec.cron_string));
    }
    assert!(spec.calendar.is_empty() && spec.exclude_calendar.is_empty());
    if !spec.structured_calendar.is_empty() {
        let cals: Vec<Value> = spec.structured_calendar.iter().map(calendar_json).collect();
        out.insert("structured_calendar".to_string(), Value::Array(cals));
    }
    if !spec.exclude_structured_calendar.is_empty() {
        let cals: Vec<Value> = spec
            .exclude_structured_calendar
            .iter()
            .map(calendar_json)
            .collect();
        out.insert(
            "exclude_structured_calendar".to_string(),
            Value::Array(cals),
        );
    }
    if !spec.interval.is_empty() {
        let intervals: Vec<Value> = spec
            .interval
            .iter()
            .map(|iv| {
                let mut one = serde_json::Map::new();
                if let Some(d) = iv.interval.as_ref() {
                    one.insert("interval".to_string(), duration(d));
                }
                if let Some(d) = iv.phase.as_ref() {
                    one.insert("phase".to_string(), duration(d));
                }
                Value::Object(one)
            })
            .collect();
        out.insert("interval".to_string(), Value::Array(intervals));
    }
    if spec.start_time.is_some() {
        out.insert("start_time".to_string(), json!("<time>"));
    }
    if spec.end_time.is_some() {
        out.insert("end_time".to_string(), json!("<time>"));
    }
    if let Some(d) = spec.jitter.as_ref() {
        out.insert("jitter".to_string(), duration(d));
    }
    if !spec.timezone_name.is_empty() {
        out.insert("timezone_name".to_string(), json!(spec.timezone_name));
    }
    Value::Object(out)
}

fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        _ => "OTHER",
    }
}

async fn create_schedule(
    client: &mut FluxTemporalClient,
    req: ws_v1::CreateScheduleRequest,
) -> Result<ws_v1::CreateScheduleResponse, Status> {
    client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule",
            req,
        )
        .await
}

async fn describe_schedule(
    client: &mut FluxTemporalClient,
    schedule_id: &str,
) -> ws_v1::DescribeScheduleResponse {
    client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeSchedule",
            ws_v1::DescribeScheduleRequest {
                namespace: NS.to_string(),
                schedule_id: schedule_id.to_string(),
            },
        )
        .await
        .unwrap()
}

async fn described_spec(
    client: &mut FluxTemporalClient,
    schedule_id: &str,
) -> sched_v1::ScheduleSpec {
    describe_schedule(client, schedule_id)
        .await
        .schedule
        .unwrap()
        .spec
        .unwrap()
}

async fn matching_times(
    client: &mut FluxTemporalClient,
    schedule_id: &str,
    start: &str,
    end: &str,
) -> Vec<String> {
    let resp: ws_v1::ListScheduleMatchingTimesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListScheduleMatchingTimes",
            ws_v1::ListScheduleMatchingTimesRequest {
                namespace: NS.to_string(),
                schedule_id: schedule_id.to_string(),
                start_time: Some(rfc3339(start)),
                end_time: Some(rfc3339(end)),
            },
        )
        .await
        .unwrap();
    resp.start_time.iter().map(utc_text).collect()
}

async fn patch_schedule(
    client: &mut FluxTemporalClient,
    schedule_id: &str,
    patch: sched_v1::SchedulePatch,
) -> Result<ws_v1::PatchScheduleResponse, Status> {
    client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/PatchSchedule",
            ws_v1::PatchScheduleRequest {
                namespace: NS.to_string(),
                schedule_id: schedule_id.to_string(),
                patch: Some(patch),
                ..Default::default()
            },
        )
        .await
}

/// A schedule that is not paused, for `spec`, starting workflows on `task_queue`.
fn running_request(
    schedule_id: &str,
    task_queue: &str,
    spec: sched_v1::ScheduleSpec,
) -> ws_v1::CreateScheduleRequest {
    let mut req = valid_request(schedule_id);
    let schedule = req.schedule.as_mut().unwrap();
    schedule.state = None;
    schedule.spec = Some(spec);
    schedule.action = Some(start_workflow_action(schedule_id, task_queue));
    req
}

async fn wait_for<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if check().await {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_schedule_probe_answers_as_temporal_did() {
    let tdir = ScopedTestDir::new("sched_parity_probes");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9401, tdir.0.clone(), ShardConfig::default()).await;
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let windows = fixture["windows"].as_array().unwrap();
    let probes = fixture["probes"].as_array().unwrap();
    assert_eq!(probes.len(), 56);

    let mut differences: Vec<String> = Vec::new();
    for (index, probe) in probes.iter().enumerate() {
        let variant = probe["variant"].as_str().unwrap();
        let schedule_id = format!("parity-schedule-{index}");
        let mut req = valid_request(&schedule_id);
        apply_mutation(&mut req, &probe["request"]);

        let answer = create_schedule(&mut client, req).await;
        let (code, message) = match &answer {
            Ok(_) => ("OK", String::new()),
            Err(status) => (code_name(status.code()), status.message().to_string()),
        };
        let want_code = probe["code"].as_str().unwrap();
        if code != want_code {
            differences.push(format!(
                "{variant}: code {code} ({message}), Temporal {want_code}"
            ));
            continue;
        }
        let want_message = probe["message"].as_str().unwrap();
        if message != want_message && !MESSAGE_NOT_COMPARED.contains(&variant) {
            differences.push(format!(
                "{variant}: message {message:?}, Temporal {want_message:?}"
            ));
        }
        if answer.is_err() {
            continue;
        }

        let spec = spec_json(&described_spec(&mut client, &schedule_id).await);
        if spec != probe["spec"] {
            differences.push(format!(
                "{variant}: spec {spec}, Temporal {}",
                probe["spec"]
            ));
        }
        for (window, want) in windows.iter().zip(probe["windows"].as_array().unwrap()) {
            let start = window["start"].as_str().unwrap();
            let times = matching_times(
                &mut client,
                &schedule_id,
                start,
                window["end"].as_str().unwrap(),
            )
            .await;
            let want_first: Vec<String> = want["first"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t.as_str().unwrap().to_string())
                .collect();
            let first: Vec<String> = times
                .iter()
                .take(want_first.len().max(40))
                .cloned()
                .collect();
            if times.len() as u64 != want["count"].as_u64().unwrap() || first != want_first {
                differences.push(format!(
                    "{variant}: window from {start}: {} times starting {:?}, Temporal {} starting {:?}",
                    times.len(),
                    first.iter().take(3).collect::<Vec<_>>(),
                    want["count"],
                    want_first.iter().take(3).collect::<Vec<_>>(),
                ));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} of 56 probes differ from Temporal:\n{}",
        differences.len(),
        differences.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_returns_the_schedules_memo_search_attributes_and_policies() {
    let tdir = ScopedTestDir::new("sched_parity_describe");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9402, tdir.0.clone(), ShardConfig::default()).await;
    let payload = |json: &str| Payload {
        metadata: [("encoding".to_string(), b"json/plain".to_vec())]
            .into_iter()
            .collect(),
        data: json.as_bytes().to_vec(),
        ..Default::default()
    };
    let memo = Memo {
        fields: [
            ("key_1".to_string(), payload("\"new_value_1\"")),
            ("key_2".to_string(), payload("123")),
        ]
        .into_iter()
        .collect(),
    };
    let attributes = SearchAttributes {
        indexed_fields: [("CustomKeywordField".to_string(), payload("\"blue\""))]
            .into_iter()
            .collect(),
    };

    let mut req = valid_request("described");
    req.memo = Some(memo.clone());
    req.search_attributes = Some(attributes.clone());
    let schedule = req.schedule.as_mut().unwrap();
    schedule.policies = Some(sched_v1::SchedulePolicies {
        overlap_policy: 1,
        catchup_window: Some(seconds(60)),
        pause_on_failure: true,
        keep_original_workflow_id: false,
    });
    schedule.state = Some(sched_v1::ScheduleState {
        notes: "test note".to_string(),
        paused: true,
        limited_actions: true,
        remaining_actions: 10,
    });
    create_schedule(&mut client, req).await.unwrap();

    let described = describe_schedule(&mut client, "described").await;
    assert_eq!(described.memo, Some(memo));
    assert_eq!(described.search_attributes, Some(attributes));
    let schedule = described.schedule.unwrap();
    let policies = schedule.policies.unwrap();
    assert_eq!(policies.catchup_window, Some(seconds(60)));
    assert!(policies.pause_on_failure);
    assert_eq!(policies.overlap_policy, 1);
    let state = schedule.state.unwrap();
    assert_eq!(state.notes, "test note");
    assert!(state.limited_actions);
    assert_eq!(state.remaining_actions, 10);

    // Without a memo or a catch-up window: none, and Temporal's default of 365 days. A window
    // below Temporal's minimum reads back as the minimum.
    create_schedule(&mut client, valid_request("plain"))
        .await
        .unwrap();
    let plain = describe_schedule(&mut client, "plain").await;
    assert_eq!(plain.memo, None);
    assert_eq!(plain.search_attributes, None);
    let window = plain.schedule.unwrap().policies.unwrap().catchup_window;
    assert_eq!(window, Some(seconds(365 * 24 * 3_600)));

    let mut short = valid_request("short-window");
    short.schedule.as_mut().unwrap().policies = Some(sched_v1::SchedulePolicies {
        catchup_window: Some(seconds(-1)),
        ..Default::default()
    });
    create_schedule(&mut client, short).await.unwrap();
    let window = describe_schedule(&mut client, "short-window")
        .await
        .schedule
        .unwrap()
        .policies
        .unwrap()
        .catchup_window;
    assert_eq!(window, Some(seconds(10)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_replaces_the_spec_and_keeps_the_memo_unless_one_is_sent() {
    let tdir = ScopedTestDir::new("sched_parity_update");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9403, tdir.0.clone(), ShardConfig::default()).await;
    let memo = Memo {
        fields: [(
            "k".to_string(),
            Payload {
                data: b"\"v\"".to_vec(),
                ..Default::default()
            },
        )]
        .into_iter()
        .collect(),
    };
    let mut req = valid_request("updated");
    req.memo = Some(memo.clone());
    req.schedule.as_mut().unwrap().spec = Some(sched_v1::ScheduleSpec {
        cron_string: vec!["0 12 * * *".to_string()],
        ..Default::default()
    });
    let mut schedule = req.schedule.clone().unwrap();
    create_schedule(&mut client, req).await.unwrap();

    schedule.spec = Some(sched_v1::ScheduleSpec {
        cron_string: vec!["0 6 * * *".to_string(), "@every 36h".to_string()],
        ..Default::default()
    });
    let update = |schedule: sched_v1::Schedule| ws_v1::UpdateScheduleRequest {
        namespace: NS.to_string(),
        schedule_id: "updated".to_string(),
        schedule: Some(schedule),
        ..Default::default()
    };
    let _: ws_v1::UpdateScheduleResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
            update(schedule.clone()),
        )
        .await
        .unwrap();

    let described = describe_schedule(&mut client, "updated").await;
    assert_eq!(described.memo, Some(memo));
    let spec = described.schedule.unwrap().spec.unwrap();
    assert!(spec.cron_string.is_empty());
    assert_eq!(spec.structured_calendar.len(), 1);
    assert_eq!(spec.interval.len(), 1);
    assert_eq!(
        matching_times(
            &mut client,
            "updated",
            "2031-01-01T00:00:00Z",
            "2031-01-02T06:00:00Z"
        )
        .await,
        vec![
            "2031-01-01T06:00:00Z",
            "2031-01-02T00:00:00Z",
            "2031-01-02T06:00:00Z"
        ]
    );

    // Temporal accepts a schedule without an action on create and refuses one on update.
    schedule.action = None;
    let refused: Result<ws_v1::UpdateScheduleResponse, Status> = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
            update(schedule),
        )
        .await;
    let status = refused.err().unwrap();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "Only StartWorkflow action is supported for schedules"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_action_is_validated_as_temporal_validates_it() {
    let tdir = ScopedTestDir::new("sched_parity_action");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9404, tdir.0.clone(), ShardConfig::default()).await;
    type Start = flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo;
    let cases: Vec<(&str, Box<dyn Fn(&mut Start)>, &str)> = vec![
        (
            "empty-queue-name",
            Box::new(|s| s.task_queue.as_mut().unwrap().name.clear()),
            "missing task queue name",
        ),
        (
            "reserved-queue",
            Box::new(|s| s.task_queue.as_mut().unwrap().name = "/_sys/x".to_string()),
            "task queue name cannot start with reserved prefix /_sys/",
        ),
        (
            "with-cron",
            Box::new(|s| s.cron_schedule = "* * * * *".to_string()),
            "Scheduled workflow must not contain CronSchedule",
        ),
        (
            "reject-duplicate",
            Box::new(|s| s.workflow_id_reuse_policy = 3),
            "Scheduled workflow must not contain WorkflowIDReusePolicy",
        ),
        (
            "long-workflow-id",
            Box::new(|s| s.workflow_id = "w".repeat(990)),
            // 990 plus the 21-character timestamp the scheduler appends to each run's id.
            "WorkflowId exceeds maximum allowed length (1011/1000)",
        ),
    ];
    for (schedule_id, mutate, want) in cases {
        let mut req = valid_request(schedule_id);
        let action = req.schedule.as_mut().unwrap().action.as_mut().unwrap();
        let Some(sched_v1::schedule_action::Action::StartWorkflow(start)) = action.action.as_mut()
        else {
            unreachable!();
        };
        mutate(start);
        let status = create_schedule(&mut client, req).await.err().unwrap();
        assert_eq!(status.code(), Code::InvalidArgument, "{schedule_id}");
        assert_eq!(status.message(), want, "{schedule_id}");
    }

    let mut bad_policy = valid_request("bad-policy");
    bad_policy.schedule.as_mut().unwrap().policies = Some(sched_v1::SchedulePolicies {
        overlap_policy: 99,
        ..Default::default()
    });
    let status = create_schedule(&mut client, bad_policy)
        .await
        .err()
        .unwrap();
    assert_eq!(
        status.message(),
        "Invalid schedule: schedule policies has unsupported overlap policy 99"
    );

    // A schedule without an action is accepted, has no workflow to start, and a trigger on
    // it is accepted and does nothing.
    let mut no_action = valid_request("no-action");
    let schedule = no_action.schedule.as_mut().unwrap();
    schedule.action = None;
    schedule.state = None;
    schedule.spec = Some(sched_v1::ScheduleSpec {
        cron_string: vec!["* * * * * * *".to_string()],
        ..Default::default()
    });
    create_schedule(&mut client, no_action).await.unwrap();
    patch_schedule(
        &mut client,
        "no-action",
        sched_v1::SchedulePatch {
            trigger_immediately: Some(sched_v1::TriggerImmediatelyRequest::default()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let described = describe_schedule(&mut client, "no-action").await;
    assert_eq!(described.schedule.unwrap().action.unwrap().action, None);
    let info = described.info.unwrap();
    assert_eq!(info.action_count, 0);
    assert!(info.recent_actions.is_empty());
    assert_eq!(info.future_action_times.len(), 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_started_workflow_carries_the_schedule_search_attributes() {
    let tdir = ScopedTestDir::new("sched_parity_started");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9405, tdir.0.clone(), ShardConfig::default()).await;

    // Every second, once: what sdk-go's TestScheduleTypedSearchAttributes creates. Seven
    // fields with `*` for the year was refused before.
    let mut req = running_request(
        "typed-attributes",
        "sched-parity-started",
        sched_v1::ScheduleSpec {
            cron_string: vec!["* * * * * * *".to_string()],
            ..Default::default()
        },
    );
    req.schedule.as_mut().unwrap().state = Some(sched_v1::ScheduleState {
        limited_actions: true,
        remaining_actions: 1,
        ..Default::default()
    });
    create_schedule(&mut client, req).await.unwrap();

    wait_for("the schedule's one action", || {
        let mut probe = client.clone();
        async move {
            let info = describe_schedule(&mut probe, "typed-attributes")
                .await
                .info
                .unwrap();
            !info.recent_actions.is_empty()
        }
    })
    .await;
    let described = describe_schedule(&mut client, "typed-attributes").await;
    let info = described.info.unwrap();
    assert_eq!(info.action_count, 1);
    assert_eq!(
        described.schedule.unwrap().state.unwrap().remaining_actions,
        0
    );
    assert!(info.future_action_times.is_empty());
    let action = &info.recent_actions[0];
    let started = action.start_workflow_result.clone().unwrap();
    let nominal = action.schedule_time.unwrap();

    let history = client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(started),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap();
    let attributes = history.events[0]
        .workflow_execution_started_attrs()
        .unwrap()
        .search_attributes
        .clone()
        .unwrap()
        .indexed_fields;
    let by_id = &attributes["TemporalScheduledById"];
    assert_eq!(by_id.data, b"\"typed-attributes\"");
    assert_eq!(by_id.metadata["type"], b"Keyword");
    let start_time = &attributes["TemporalScheduledStartTime"];
    assert_eq!(
        String::from_utf8(start_time.data.clone()).unwrap(),
        format!("\"{}\"", utc_text(&nominal))
    );
    assert_eq!(start_time.metadata["type"], b"Datetime");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backfill_on_a_paused_schedule_runs_every_buffered_start() {
    let tdir = ScopedTestDir::new("sched_parity_backfill");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9406, tdir.0.clone(), ShardConfig::default()).await;

    // sdk-java's ScheduleTest.backfillSchedules: paused, every second, BUFFER_ALL, and a
    // backfill whose starts must run one after the other although the schedule is paused.
    let mut req = valid_request("backfilled");
    let schedule = req.schedule.as_mut().unwrap();
    schedule.spec = Some(sched_v1::ScheduleSpec {
        interval: vec![sched_v1::IntervalSpec {
            interval: Some(seconds(1)),
            phase: None,
        }],
        ..Default::default()
    });
    schedule.policies = Some(sched_v1::SchedulePolicies {
        overlap_policy: 3,
        ..Default::default()
    });
    schedule.action = Some(start_workflow_action("backfilled", "sched-parity-backfill"));
    create_schedule(&mut client, req).await.unwrap();

    // 99,997.5 s to 100,000 s holds the instants 99,998, 99,999 and 100,000: the end of a
    // backfill is included, and so is its start when it is itself a match.
    let backfill = |start_ms: i64, end_ms: i64| sched_v1::BackfillRequest {
        start_time: Some(ProtoTimestamp {
            seconds: start_ms.div_euclid(1_000),
            nanos: (start_ms.rem_euclid(1_000) * 1_000_000) as i32,
        }),
        end_time: Some(ProtoTimestamp {
            seconds: end_ms.div_euclid(1_000),
            nanos: (end_ms.rem_euclid(1_000) * 1_000_000) as i32,
        }),
        overlap_policy: 0,
    };
    patch_schedule(
        &mut client,
        "backfilled",
        sched_v1::SchedulePatch {
            backfill_request: vec![backfill(99_997_500, 100_000_000)],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let info = describe_schedule(&mut client, "backfilled")
        .await
        .info
        .unwrap();
    assert_eq!(info.action_count, 1);
    assert_eq!(info.buffer_size, 2);

    // Each buffered start waits for the run before it to close.
    for expected in 2..=3 {
        let info = describe_schedule(&mut client, "backfilled")
            .await
            .info
            .unwrap();
        let running = info
            .recent_actions
            .last()
            .unwrap()
            .start_workflow_result
            .clone();
        client
            .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: running,
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for("the next buffered start", || {
            let mut probe = client.clone();
            async move {
                let info = describe_schedule(&mut probe, "backfilled")
                    .await
                    .info
                    .unwrap();
                info.action_count >= expected
            }
        })
        .await;
    }
    let described = describe_schedule(&mut client, "backfilled").await;
    assert!(described.schedule.unwrap().state.unwrap().paused);
    let info = described.info.unwrap();
    assert_eq!(info.action_count, 3);
    assert_eq!(info.buffer_size, 0);
    let scheduled: Vec<i64> = info
        .recent_actions
        .iter()
        .map(|a| a.schedule_time.as_ref().unwrap().seconds)
        .collect();
    assert_eq!(scheduled, vec![99_998, 99_999, 100_000]);
}

fn open_engine_with_store(tag: &str, store_json: &str) -> (ScopedTestDir, ScheduleEngine) {
    let tdir = ScopedTestDir::new(tag);
    std::fs::write(tdir.0.join(SCHEDULES_FILENAME), store_json).unwrap();
    let engine = ScheduleEngine::open(
        Some(tdir.0.clone()),
        Vec::new(),
        "127.0.0.1:1".to_string(),
        None,
        VisibilityEngine::open(None),
    );
    assert_eq!(engine.load_error(), None);
    (tdir, engine)
}

fn times_between(item: &ScheduleItem, start: &str, end: &str) -> Vec<String> {
    let ms = |text: &str| rfc3339(text).seconds as u64 * 1_000;
    ScheduleEngine::matching_times_for_item(item, ms(start), ms(end), 1_000)
        .into_iter()
        .map(|t| utc_text(&ProtoTimestamp::from_epoch_millis(t)))
        .collect()
}

/// A store exactly as the build before this change wrote it: one cron string or interval
/// per schedule, no compiled spec.
const STORE_OF_THE_PREVIOUS_BUILD: &str = r#"[
  {"schedule_id": "friday-13", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "cron", "spec_expr": "0 0 13 * FRI", "timezone": "UTC",
   "workflow_id_prefix": "friday-13", "paused": true, "created_at_ms": 1},
  {"schedule_id": "seconds-first", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "cron", "spec_expr": "30 0 12 * * *",
   "timezone": "Europe/Berlin", "workflow_id_prefix": "seconds-first", "paused": true,
   "created_at_ms": 2},
  {"schedule_id": "with-year", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "cron", "spec_expr": "0 12 * * * 2031", "timezone": "UTC",
   "workflow_id_prefix": "with-year", "paused": true, "created_at_ms": 3},
  {"schedule_id": "last-day", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "cron", "spec_expr": "0 0 L * *", "timezone": "UTC",
   "workflow_id_prefix": "last-day", "paused": true, "created_at_ms": 4},
  {"schedule_id": "half-second", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "interval", "spec_expr": "every 500ms",
   "timezone": "UTC", "interval_ms": 500, "workflow_id_prefix": "half-second",
   "paused": true, "created_at_ms": 5},
  {"schedule_id": "hourly", "namespace": "default", "workflow_type": "Wf",
   "task_queue": "tq", "spec_kind": "interval", "spec_expr": "every 3600000ms",
   "timezone": "UTC", "interval_ms": 3600000, "interval_phase_ms": 1200000,
   "workflow_id_prefix": "hourly", "paused": true, "created_at_ms": 6}
]"#;

#[test]
fn a_store_of_the_previous_build_computes_the_times_temporal_would() {
    let (_tdir, engine) =
        open_engine_with_store("sched_parity_old_store", STORE_OF_THE_PREVIOUS_BUILD);
    let item = |id: &str| engine.get("default", id).unwrap();

    // The behaviour change of this upgrade: day-of-month and day-of-week must both match.
    // The previous build fired this on every Friday and on every 13th.
    assert_eq!(
        times_between(
            &item("friday-13"),
            "2031-01-01T00:00:00Z",
            "2031-07-01T00:00:00Z"
        ),
        vec!["2031-06-13T00:00:00Z"]
    );

    // Six fields in a stored string are seconds first, as the previous build read them,
    // unless the last one is a year.
    assert_eq!(
        times_between(
            &item("seconds-first"),
            "2031-03-29T00:00:00Z",
            "2031-03-31T00:00:00Z"
        ),
        vec!["2031-03-29T11:00:30Z", "2031-03-30T10:00:30Z"]
    );
    assert_eq!(
        times_between(
            &item("with-year"),
            "2030-12-30T00:00:00Z",
            "2031-01-02T12:00:00Z"
        ),
        vec!["2031-01-01T12:00:00Z", "2031-01-02T12:00:00Z"]
    );

    // `L` has no structured-calendar form: such a string keeps the evaluator it had.
    assert_eq!(
        times_between(
            &item("last-day"),
            "2031-01-01T00:00:00Z",
            "2031-03-15T00:00:00Z"
        ),
        vec!["2031-01-31T00:00:00Z", "2031-02-28T00:00:00Z"]
    );

    // Intervals keep their millisecond length and their phase.
    assert_eq!(
        times_between(
            &item("half-second"),
            "2031-01-01T00:00:00Z",
            "2031-01-01T00:00:01Z"
        ),
        vec!["2031-01-01T00:00:00.500Z", "2031-01-01T00:00:01Z"]
    );
    assert_eq!(
        times_between(
            &item("hourly"),
            "2031-01-01T00:00:00Z",
            "2031-01-01T02:00:00Z"
        ),
        vec!["2031-01-01T00:20:00Z", "2031-01-01T01:20:00Z"]
    );
}

#[test]
fn a_new_schedule_stays_readable_by_the_previous_build() {
    let tdir = ScopedTestDir::new("sched_parity_new_store");
    let engine = ScheduleEngine::open(
        Some(tdir.0.clone()),
        Vec::new(),
        "127.0.0.1:1".to_string(),
        None,
        VisibilityEngine::open(None),
    );
    let spec = sched_v1::ScheduleSpec {
        cron_string: vec!["0 6 * * *".to_string(), "30 18 * * 5".to_string()],
        timezone_name: "Europe/Berlin".to_string(),
        ..Default::default()
    };
    let canonical = crate::schedule_spec::CompiledSpec::new(&spec).unwrap();
    engine
        .create(CreateScheduleInput {
            schedule_id: "two-crons".to_string(),
            workflow_type: "Wf".to_string(),
            paused: true,
            spec_proto_b64: crate::schedules::encode_b64_proto(canonical.canonical_form()),
            ..Default::default()
        })
        .unwrap();

    // The fields the previous build reads describe the first entry of the spec, in the cron
    // layout that build parses: it keeps firing something sensible during a rolling upgrade.
    assert!(tdir.0.join(crate::schedules::SCHEDULES_DB_FILENAME).exists());
    let (_, snap_bytes) = engine.export_snapshot_json().unwrap();
    let stored: Value = serde_json::from_slice(&snap_bytes).unwrap();
    assert_eq!(stored[0]["spec_kind"], "cron");
    assert_eq!(stored[0]["spec_expr"], "0 0 6 1-31 1-12 0-6");
    assert_eq!(stored[0]["timezone"], "Europe/Berlin");
    assert!(crate::schedules::CronSpec::parse_with_timezone(
        stored[0]["spec_expr"].as_str().unwrap(),
        Some("Europe/Berlin")
    )
    .is_ok());

    // This build reads the whole spec back.
    let reopened = ScheduleEngine::open(
        Some(tdir.0.clone()),
        Vec::new(),
        "127.0.0.1:1".to_string(),
        None,
        VisibilityEngine::open(None),
    );
    let item = reopened.get("default", "two-crons").unwrap();
    assert_eq!(
        times_between(&item, "2031-01-03T00:00:00Z", "2031-01-04T00:00:00Z"),
        vec!["2031-01-03T05:00:00Z", "2031-01-03T17:30:00Z"]
    );

    // If a node of the previous build rewrites the store it drops the field it does not
    // know. What is left still loads and runs the first entry.
    let mut rewritten = stored.clone();
    rewritten[0]
        .as_object_mut()
        .unwrap()
        .remove("spec_proto_b64");
    let (_tdir2, downgraded) =
        open_engine_with_store("sched_parity_rewritten", &rewritten.to_string());
    let item = downgraded.get("default", "two-crons").unwrap();
    assert_eq!(
        times_between(&item, "2031-01-03T00:00:00Z", "2031-01-04T00:00:00Z"),
        vec!["2031-01-03T05:00:00Z"]
    );
}

#[test]
fn the_http_api_keeps_its_single_entry_form() {
    let engine = ScheduleEngine::open(
        None,
        Vec::new(),
        "127.0.0.1:1".to_string(),
        None,
        VisibilityEngine::open(None),
    );
    let created = engine
        .create(CreateScheduleInput {
            schedule_id: "http-cron".to_string(),
            workflow_type: "Wf".to_string(),
            spec_kind: "cron".to_string(),
            spec_expr: "CRON_TZ=America/New_York 30 2 * * *".to_string(),
            paused: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(created.spec_expr, "30 2 * * *");
    assert_eq!(created.timezone, "America/New_York");
    assert_eq!(
        times_between(&created, "2031-03-28T00:00:00Z", "2031-03-29T12:00:00Z"),
        vec!["2031-03-28T06:30:00Z", "2031-03-29T06:30:00Z"]
    );

    let interval = engine
        .create(CreateScheduleInput {
            schedule_id: "http-interval".to_string(),
            workflow_type: "Wf".to_string(),
            spec_kind: "interval".to_string(),
            spec_expr: "every 250ms".to_string(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(interval.interval_ms, Some(250));
    let due = interval.next_run_at_ms.unwrap();
    assert_eq!(due % 250, 0);
    assert!(due > interval.created_at_ms && due <= interval.created_at_ms + 250);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_time_the_spec_does_not_produce_is_not_acted_on() {
    let tdir = ScopedTestDir::new("sched_parity_stale_due");
    let (_handle, addr, _client) =
        spawn_test_edge(9407, tdir.0.clone(), ShardConfig::default()).await;

    // The previous build read this string as "every Friday and every 13th" and stored the
    // next such day as the due time. Say that moment has just passed.
    let stale_due = now_epoch_ms() - 1_000;
    let store = json!([{
        "schedule_id": "friday-13", "namespace": NS, "workflow_type": "Wf", "task_queue": "tq",
        "spec_kind": "cron", "spec_expr": "0 0 13 * FRI", "timezone": "UTC",
        "workflow_id_prefix": "friday-13", "paused": false, "created_at_ms": 1,
        "next_run_at_ms": stale_due,
    }]);
    let store_dir = tdir.0.join("schedule_store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join(SCHEDULES_FILENAME), store.to_string()).unwrap();
    let engine = ScheduleEngine::open(
        Some(store_dir),
        Vec::new(),
        addr.to_string(),
        None,
        VisibilityEngine::open(None),
    );

    wait_for("the stale due time to be replaced", || {
        let engine = engine.clone();
        async move { engine.get(NS, "friday-13").unwrap().next_run_at_ms != Some(stale_due) }
    })
    .await;
    let item = engine.get(NS, "friday-13").unwrap();
    assert_eq!(item.total_runs, 0);
    assert!(item.recent_runs.is_empty());
    let due = jiff::tz::TimeZone::UTC.to_datetime(
        jiff::Timestamp::from_millisecond(item.next_run_at_ms.unwrap() as i64).unwrap(),
    );
    assert_eq!(due.day(), 13);
    assert_eq!(due.weekday(), jiff::civil::Weekday::Friday);
    assert_eq!((due.hour(), due.minute(), due.second()), (0, 0, 0));
}

#[test]
fn jitter_delays_the_due_time_and_keeps_the_nominal_time() {
    const HOUR_MS: u64 = 3_600_000;
    let engine = ScheduleEngine::open(
        None,
        Vec::new(),
        "127.0.0.1:1".to_string(),
        None,
        VisibilityEngine::open(None),
    );
    let spec = sched_v1::ScheduleSpec {
        interval: vec![sched_v1::IntervalSpec {
            interval: Some(seconds(3_600)),
            phase: None,
        }],
        jitter: Some(seconds(1_800)),
        ..Default::default()
    };
    let item = engine
        .create(CreateScheduleInput {
            schedule_id: "jittered".to_string(),
            workflow_type: "Wf".to_string(),
            spec_proto_b64: crate::schedules::encode_b64_proto(&spec),
            ..Default::default()
        })
        .unwrap();

    // The workflow is named after the nominal time, so it has to survive next to the due time.
    let due = item.next_run_at_ms.unwrap();
    let nominal = item.next_nominal_at_ms.unwrap_or(due);
    assert_eq!(nominal % HOUR_MS, 0);
    assert!(nominal > item.created_at_ms && nominal <= item.created_at_ms + HOUR_MS);
    assert!(due >= nominal && due - nominal < HOUR_MS / 2);

    // Every query and every node derives the same instant.
    let listed = ScheduleEngine::matching_times_for_item(
        &item,
        item.created_at_ms,
        item.created_at_ms + 2 * HOUR_MS,
        1,
    );
    assert_eq!(listed, vec![due]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_action_older_than_the_catchup_window_is_counted_and_not_started() {
    const MINUTE_MS: u64 = 60_000;
    let tdir = ScopedTestDir::new("sched_parity_catchup");
    let (_handle, addr, _client) =
        spawn_test_edge(9408, tdir.0.clone(), ShardConfig::default()).await;

    // A due time of the spec, between one and two minutes old, with a ten-second window:
    // what a leader finds after being away.
    let missed = (now_epoch_ms() / MINUTE_MS - 1) * MINUTE_MS;
    let store = json!([{
        "schedule_id": "late", "namespace": NS, "workflow_type": "Wf", "task_queue": "tq",
        "spec_kind": "interval", "spec_expr": "every 60000ms", "interval_ms": MINUTE_MS,
        "timezone": "UTC", "workflow_id_prefix": "late", "paused": false, "created_at_ms": 1,
        "next_run_at_ms": missed, "catchup_window_ms": 10_000,
    }]);
    let store_dir = tdir.0.join("schedule_store");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join(SCHEDULES_FILENAME), store.to_string()).unwrap();
    let engine = ScheduleEngine::open(
        Some(store_dir),
        Vec::new(),
        addr.to_string(),
        None,
        VisibilityEngine::open(None),
    );

    wait_for("the missed action to be counted", || {
        let engine = engine.clone();
        async move { engine.get(NS, "late").unwrap().missed_catchup_window == 1 }
    })
    .await;
    let item = engine.get(NS, "late").unwrap();
    assert_eq!(item.total_runs, 0);
    assert!(item.recent_runs.is_empty());
    let next = item.next_run_at_ms.unwrap();
    assert_eq!(next % MINUTE_MS, 0);
    assert!(next > missed + MINUTE_MS);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spec_that_excludes_all_its_times_is_reported_and_does_not_hang() {
    let tdir = ScopedTestDir::new("sched_parity_overexcluded");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9409, tdir.0.clone(), ShardConfig::default()).await;
    let every_second = || sched_v1::CalendarSpec {
        second: "*".to_string(),
        minute: "*".to_string(),
        hour: "*".to_string(),
        ..Default::default()
    };
    let mut req = valid_request("over-excluded");
    req.schedule.as_mut().unwrap().spec = Some(sched_v1::ScheduleSpec {
        calendar: vec![every_second()],
        exclude_calendar: vec![every_second()],
        ..Default::default()
    });
    create_schedule(&mut client, req).await.unwrap();

    // Temporal gives up after two weeks' worth of excluded seconds and says so.
    let listing: Result<ws_v1::ListScheduleMatchingTimesResponse, Status> = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListScheduleMatchingTimes",
            ws_v1::ListScheduleMatchingTimesRequest {
                namespace: NS.to_string(),
                schedule_id: "over-excluded".to_string(),
                start_time: Some(rfc3339("2031-01-01T00:00:00Z")),
                end_time: Some(rfc3339("2031-01-10T00:00:00Z")),
            },
        )
        .await;
    let status = listing.err().unwrap();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), crate::schedule_spec::ERR_SPEC_LIMIT_HIT);

    let described = describe_schedule(&mut client, "over-excluded").await;
    let spec = described.schedule.unwrap().spec.unwrap();
    assert_eq!(spec.structured_calendar.len(), 1);
    assert_eq!(spec.exclude_structured_calendar.len(), 1);
    let info = described.info.unwrap();
    assert!(info.future_action_times.is_empty());
    assert_eq!(
        info.invalid_schedule_error,
        crate::schedule_spec::ERR_SPEC_LIMIT_HIT
    );

    // The outcome is stored with the schedule: reading it again does not search again, and
    // listing a namespace full of such schedules costs one search at most.
    for index in 0..40 {
        let mut req = valid_request(&format!("over-excluded-{index}"));
        req.schedule.as_mut().unwrap().spec = Some(sched_v1::ScheduleSpec {
            calendar: vec![every_second()],
            exclude_calendar: vec![every_second()],
            ..Default::default()
        });
        create_schedule(&mut client, req).await.unwrap();
    }
    let one_search = std::time::Instant::now();
    let again = describe_schedule(&mut client, "over-excluded-0").await;
    let one_search = one_search.elapsed();
    assert_eq!(
        again.info.unwrap().invalid_schedule_error,
        crate::schedule_spec::ERR_SPEC_LIMIT_HIT
    );
    let started = std::time::Instant::now();
    let listed: ws_v1::ListSchedulesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
            ws_v1::ListSchedulesRequest {
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.schedules.len(), 41);
    assert!(
        started.elapsed() < one_search * 4,
        "listing took {:?}, one search takes {one_search:?}",
        started.elapsed()
    );
    let reread = std::time::Instant::now();
    describe_schedule(&mut client, "over-excluded-0").await;
    assert!(reread.elapsed() < one_search / 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_search_attributes_round_trip_update_filter_paginate_and_run_within_two_seconds() {
    let tdir = ScopedTestDir::new("sched_typed_sa_parity");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9410, tdir.0.clone(), ShardConfig::default()).await;

    let typed_payload = |ty: &str, json_val: &str| Payload {
        metadata: [
            ("encoding".to_string(), b"json/plain".to_vec()),
            ("type".to_string(), ty.as_bytes().to_vec()),
        ]
        .into_iter()
        .collect(),
        data: json_val.as_bytes().to_vec(),
        ..Default::default()
    };

    // 1. 1-second cron ("* * * * * * *") with RemainingActions=1 must fire well within 2s
    // (sdk-go TestScheduleTypedSearchAttributes budget) and preserve action + schedule typed SAs.
    let mut req = running_request(
        "typed-sa-fast",
        "sched-typed-sa-tq",
        sched_v1::ScheduleSpec {
            cron_string: vec!["* * * * * * *".to_string()],
            ..Default::default()
        },
    );
    req.search_attributes = Some(SearchAttributes {
        indexed_fields: [
            (
                "CustomKeywordField".to_string(),
                typed_payload("Keyword", "\"env-alpha\""),
            ),
            ("CustomIntField".to_string(), typed_payload("Int", "42")),
            // System schedule search attributes must be stripped by cleanScheduleSearchAttributes.
            (
                "TemporalSchedulePaused".to_string(),
                typed_payload("Bool", "true"),
            ),
        ]
        .into_iter()
        .collect(),
    });
    {
        let sched = req.schedule.as_mut().unwrap();
        sched.state = Some(sched_v1::ScheduleState {
            limited_actions: true,
            remaining_actions: 1,
            ..Default::default()
        });
        if let Some(sched_v1::schedule_action::Action::StartWorkflow(ref mut sw)) =
            sched.action.as_mut().unwrap().action
        {
            sw.search_attributes = Some(SearchAttributes {
                indexed_fields: [(
                    "CustomKeywordField".to_string(),
                    typed_payload("Keyword", "\"wf-action-tag\""),
                )]
                .into_iter()
                .collect(),
            });
        }
    }

    let created_at = std::time::Instant::now();
    create_schedule(&mut client, req).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_millis(1_900);
    loop {
        let info = describe_schedule(&mut client, "typed-sa-fast")
            .await
            .info
            .unwrap();
        if !info.recent_actions.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "1s cron schedule did not fire within 1.9s (elapsed {:?})",
            created_at.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let desc = describe_schedule(&mut client, "typed-sa-fast").await;
    let desc_sa = desc.search_attributes.clone().unwrap().indexed_fields;
    assert_eq!(desc_sa.len(), 2);
    assert_eq!(desc_sa["CustomKeywordField"].data, b"\"env-alpha\"");
    assert_eq!(desc_sa["CustomKeywordField"].metadata["type"], b"Keyword");
    assert_eq!(desc_sa["CustomIntField"].data, b"42");
    assert_eq!(desc_sa["CustomIntField"].metadata["type"], b"Int");
    assert!(!desc_sa.contains_key("TemporalSchedulePaused"));

    let action_wf = match desc.schedule.as_ref().unwrap().action.as_ref().unwrap().action {
        Some(sched_v1::schedule_action::Action::StartWorkflow(ref sw)) => sw,
        None => panic!("expected StartWorkflow action"),
    };
    let action_sa = &action_wf.search_attributes.as_ref().unwrap().indexed_fields;
    assert_eq!(action_sa["CustomKeywordField"].data, b"\"wf-action-tag\"");
    assert_eq!(action_sa["CustomKeywordField"].metadata["type"], b"Keyword");

    let started_exec = desc.info.unwrap().recent_actions[0]
        .start_workflow_result
        .clone()
        .unwrap();
    let hist = client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(started_exec),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap();
    let wf_sa = &hist.events[0]
        .workflow_execution_started_attrs()
        .unwrap()
        .search_attributes
        .as_ref()
        .unwrap()
        .indexed_fields;
    assert_eq!(wf_sa["TemporalScheduledById"].data, b"\"typed-sa-fast\"");
    assert_eq!(wf_sa["TemporalScheduledById"].metadata["type"], b"Keyword");
    assert_eq!(wf_sa["TemporalScheduledStartTime"].metadata["type"], b"Datetime");
    assert_eq!(wf_sa["CustomKeywordField"].data, b"\"wf-action-tag\"");
    assert_eq!(wf_sa["CustomKeywordField"].metadata["type"], b"Keyword");

    // 2. UpdateSchedule with search_attributes=None keeps existing SAs; remaining_actions is preserved even when limited_actions=false.
    let mut updated_sched = desc.schedule.unwrap();
    updated_sched.state = Some(sched_v1::ScheduleState {
        paused: true,
        notes: "paused-for-update".to_string(),
        limited_actions: false,
        remaining_actions: 30,
    });
    let _: ws_v1::UpdateScheduleResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
            ws_v1::UpdateScheduleRequest {
                namespace: NS.to_string(),
                schedule_id: "typed-sa-fast".to_string(),
                schedule: Some(updated_sched.clone()),
                search_attributes: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after_keep = describe_schedule(&mut client, "typed-sa-fast").await;
    assert_eq!(
        after_keep.search_attributes.as_ref().unwrap().indexed_fields.len(),
        2
    );
    assert_eq!(
        after_keep
            .schedule
            .as_ref()
            .unwrap()
            .state
            .as_ref()
            .unwrap()
            .remaining_actions,
        30
    );

    // 3. UpdateSchedule unsetting CustomIntField via binary/null and updating CustomKeywordField.
    let null_payload = Payload {
        metadata: [("encoding".to_string(), b"binary/null".to_vec())]
            .into_iter()
            .collect(),
        data: Vec::new(),
        ..Default::default()
    };
    let _: ws_v1::UpdateScheduleResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
            ws_v1::UpdateScheduleRequest {
                namespace: NS.to_string(),
                schedule_id: "typed-sa-fast".to_string(),
                schedule: Some(updated_sched.clone()),
                search_attributes: Some(SearchAttributes {
                    indexed_fields: [
                        (
                            "CustomKeywordField".to_string(),
                            typed_payload("Keyword", "\"env-beta\""),
                        ),
                        ("CustomIntField".to_string(), null_payload),
                    ]
                    .into_iter()
                    .collect(),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after_partial = describe_schedule(&mut client, "typed-sa-fast").await;
    let partial_fields = &after_partial.search_attributes.as_ref().unwrap().indexed_fields;
    assert_eq!(partial_fields.len(), 1);
    assert_eq!(partial_fields["CustomKeywordField"].data, b"\"env-beta\"");

    // Create two more schedules to exercise ListSchedules / CountSchedules query filtering & pagination.
    for (sid, kw, paused) in [
        ("typed-sa-extra-1", "\"env-beta\"", false),
        ("typed-sa-extra-2", "\"env-gamma\"", true),
    ] {
        let mut r = valid_request(sid);
        r.schedule.as_mut().unwrap().state = Some(sched_v1::ScheduleState {
            paused,
            ..Default::default()
        });
        r.search_attributes = Some(SearchAttributes {
            indexed_fields: [(
                "CustomKeywordField".to_string(),
                typed_payload("Keyword", kw),
            )]
            .into_iter()
            .collect(),
        });
        create_schedule(&mut client, r).await.unwrap();
    }

    let beta_list: ws_v1::ListSchedulesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
            ws_v1::ListSchedulesRequest {
                namespace: NS.to_string(),
                query: "CustomKeywordField = 'env-beta' ORDER BY ScheduleId".to_string(),
                maximum_page_size: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(beta_list.schedules.len(), 1);
    assert_eq!(beta_list.schedules[0].schedule_id, "typed-sa-extra-1");
    assert_eq!(
        beta_list.schedules[0]
            .search_attributes
            .as_ref()
            .unwrap()
            .indexed_fields["CustomKeywordField"]
            .metadata["type"],
        b"Keyword"
    );
    assert!(!beta_list.next_page_token.is_empty());

    let beta_page2: ws_v1::ListSchedulesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
            ws_v1::ListSchedulesRequest {
                namespace: NS.to_string(),
                query: "CustomKeywordField = 'env-beta' ORDER BY ScheduleId".to_string(),
                maximum_page_size: 1,
                next_page_token: beta_list.next_page_token,
            },
        )
        .await
        .unwrap();
    assert_eq!(beta_page2.schedules.len(), 1);
    assert_eq!(beta_page2.schedules[0].schedule_id, "typed-sa-fast");
    assert!(beta_page2.next_page_token.is_empty());

    let unpaused_cnt: ws_v1::CountSchedulesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CountSchedules",
            ws_v1::CountSchedulesRequest {
                namespace: NS.to_string(),
                query: "TemporalSchedulePaused = false".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(unpaused_cnt.count, 1);

    let by_sched_id: ws_v1::ListSchedulesResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
            ws_v1::ListSchedulesRequest {
                namespace: NS.to_string(),
                query: "ScheduleId = 'typed-sa-extra-2'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(by_sched_id.schedules.len(), 1);
    assert_eq!(by_sched_id.schedules[0].schedule_id, "typed-sa-extra-2");

    // 4. UpdateSchedule with Some(empty SearchAttributes) clears all custom search attributes.
    let _: ws_v1::UpdateScheduleResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
            ws_v1::UpdateScheduleRequest {
                namespace: NS.to_string(),
                schedule_id: "typed-sa-fast".to_string(),
                schedule: Some(updated_sched),
                search_attributes: Some(SearchAttributes::default()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after_clear = describe_schedule(&mut client, "typed-sa-fast").await;
    assert_eq!(after_clear.search_attributes, None);
}

