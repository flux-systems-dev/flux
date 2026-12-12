//! Request validation, status codes and messages, checked against what a Temporal dev server
//! (1.32.2) answered to the same requests on 4 December 2026 (`oracle/results/rpc-parity.json`).

use super::*;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

const WF: &str = "/temporal.api.workflowservice.v1.WorkflowService/";

/// The status a request is refused with. Panics if the server accepts it.
async fn refusal<Req>(client: &mut FluxTemporalClient, method: &'static str, req: Req) -> Status
where
    Req: prost::Message + Clone + 'static,
{
    let path: &'static str = Box::leak(format!("{WF}{method}").into_boxed_str());
    match client.call_unary::<Req, Payload>(path, req).await {
        Ok(_) => panic!("{method} was accepted"),
        Err(st) => st,
    }
}

fn assert_invalid(st: &Status, message: &str, what: &str) {
    assert_eq!(st.code(), Code::InvalidArgument, "{what}: {st:?}");
    assert_eq!(st.message(), message, "{what}");
}

fn tq(name: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    }
}

fn valid_start(workflow_id: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_id: workflow_id.to_string(),
        workflow_type: Some(WorkflowType {
            name: "ParityWf".to_string(),
        }),
        task_queue: Some(tq("parity-tq")),
        request_id: format!("req-{workflow_id}"),
        ..Default::default()
    }
}

fn seconds(seconds: i64) -> ProtoDuration {
    ProtoDuration { seconds, nanos: 0 }
}

fn execution(workflow_id: &str, run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: workflow_id.to_string(),
        run_id: run_id.to_string(),
    })
}

fn retry(initial: i64, backoff: f64, maximum: i64, attempts: i32) -> Option<RetryPolicy> {
    Some(RetryPolicy {
        initial_interval: Some(seconds(initial)),
        backoff_coefficient: backoff,
        maximum_interval: (maximum != 0).then(|| seconds(maximum)),
        maximum_attempts: attempts,
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_workflow_is_validated_like_temporal() {
    let tdir = ScopedTestDir::new("parity_start_validation");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9601, tdir.0.clone(), ShardConfig::default()).await;
    let long = "x".repeat(1001);
    type Mutation = Box<dyn Fn(&mut StartWorkflowExecutionRequest)>;
    let cases: Vec<(&str, Mutation, &str)> = vec![
        (
            "no namespace",
            Box::new(|r| r.namespace.clear()),
            "Namespace is empty.",
        ),
        (
            "no workflow id",
            Box::new(|r| r.workflow_id.clear()),
            "WorkflowId is not set on request.",
        ),
        (
            "no workflow type",
            Box::new(|r| r.workflow_type = None),
            "WorkflowType is not set on request.",
        ),
        (
            "no task queue",
            Box::new(|r| r.task_queue = None),
            "taskQueue is not set",
        ),
        (
            "workflow id of 1001 characters",
            Box::new({
                let long = long.clone();
                move |r| r.workflow_id = long.clone()
            }),
            "WorkflowId exceeds maximum allowed length (1001/1000)",
        ),
        (
            "workflow type of 1001 characters",
            Box::new({
                let long = long.clone();
                move |r| r.workflow_type = Some(WorkflowType { name: long.clone() })
            }),
            "WorkflowType length exceeds limit.",
        ),
        (
            "task queue of 1001 characters",
            Box::new({
                let long = long.clone();
                move |r| r.task_queue = Some(tq(&long))
            }),
            "taskQueue length exceeds limit",
        ),
        (
            "request id of 1001 characters",
            Box::new({
                let long = long.clone();
                move |r| r.request_id = long.clone()
            }),
            "RequestId length exceeds limit.",
        ),
        (
            "task queue with reserved prefix",
            Box::new(|r| r.task_queue = Some(tq("/_sys/x"))),
            "task queue name cannot start with reserved prefix /_sys/",
        ),
        (
            "cron that does not parse",
            Box::new(|r| r.cron_schedule = "every tuesday".to_string()),
            "invalid CronSchedule.",
        ),
        (
            "cron with a start delay",
            Box::new(|r| {
                r.cron_schedule = "0 12 * * *".to_string();
                r.workflow_start_delay = Some(seconds(30));
            }),
            "CronSchedule and WorkflowStartDelay may not be used together.",
        ),
        (
            "retry backoff below one",
            Box::new(|r| r.retry_policy = retry(1, 0.5, 0, 0)),
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            "retry initial interval negative",
            Box::new(|r| r.retry_policy = retry(-1, 2.0, 0, 0)),
            "invalid InitialInterval set on retry policy: negative duration",
        ),
        (
            "retry maximum attempts negative",
            Box::new(|r| r.retry_policy = retry(1, 2.0, 0, -1)),
            "MaximumAttempts cannot be negative on retry policy.",
        ),
        (
            "retry maximum interval below initial",
            Box::new(|r| r.retry_policy = retry(10, 2.0, 1, 0)),
            "MaximumInterval cannot be less than InitialInterval on retry policy.",
        ),
        (
            "run timeout negative",
            Box::new(|r| r.workflow_run_timeout = Some(seconds(-1))),
            "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            "execution timeout negative",
            Box::new(|r| r.workflow_execution_timeout = Some(seconds(-1))),
            "An invalid WorkflowExecutionTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            "task timeout negative",
            Box::new(|r| r.workflow_task_timeout = Some(seconds(-1))),
            "An invalid WorkflowTaskTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            "terminate-if-running with a conflict policy",
            Box::new(|r| {
                r.workflow_id_reuse_policy = WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING;
                r.workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING;
            }),
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
        ),
    ];
    for (index, (what, mutate, message)) in cases.iter().enumerate() {
        let workflow_id = format!("parity-start-{index}");
        let mut req = valid_start(&workflow_id);
        mutate(&mut req);
        let st = refusal(&mut client, "StartWorkflowExecution", req).await;
        assert_invalid(&st, message, what);
        // A refused start must not have created anything.
        let described = client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: execution(&workflow_id, ""),
            })
            .await
            .unwrap_err();
        assert_eq!(described.code(), Code::NotFound, "{what}");
    }

    // The limit is 1,000, inclusive, and a lone TERMINATE_IF_RUNNING is still a valid request.
    let mut at_limit = valid_start(&"y".repeat(1000));
    at_limit.request_id = "z".repeat(1000);
    at_limit.workflow_id_reuse_policy = WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING;
    at_limit.retry_policy = retry(10, 2.0, 10, 3);
    client.start_workflow(at_limit).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signal_with_start_is_validated_like_temporal() {
    let tdir = ScopedTestDir::new("parity_sws_validation");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9602, tdir.0.clone(), ShardConfig::default()).await;
    let valid = |workflow_id: &str| SignalWithStartWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_id: workflow_id.to_string(),
        workflow_type: Some(WorkflowType {
            name: "ParityWf".to_string(),
        }),
        task_queue: Some(tq("parity-tq")),
        request_id: format!("req-{workflow_id}"),
        signal_name: "poke".to_string(),
        ..Default::default()
    };

    let mut no_signal = valid("parity-sws-no-signal");
    no_signal.signal_name.clear();
    let st = refusal(&mut client, "SignalWithStartWorkflowExecution", no_signal).await;
    assert_invalid(&st, "signal not set", "no signal name");

    let mut no_type = valid("parity-sws-no-type");
    no_type.workflow_type = None;
    let st = refusal(&mut client, "SignalWithStartWorkflowExecution", no_type).await;
    assert_invalid(&st, "workflow type not set", "no workflow type");

    let mut no_queue = valid("parity-sws-no-queue");
    no_queue.task_queue = None;
    let st = refusal(&mut client, "SignalWithStartWorkflowExecution", no_queue).await;
    assert_invalid(&st, "taskQueue is not set", "no task queue");

    // sdk-go TestSignalWithStartIdConflictPolicy: a running workflow, then the FAIL policy.
    let first: SignalWithStartWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution",
            valid("parity-sws"),
        )
        .await
        .unwrap();
    assert!(first.started);
    let mut fail_policy = valid("parity-sws");
    fail_policy.request_id = "req-other".to_string();
    fail_policy.workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_FAIL;
    let st = refusal(&mut client, "SignalWithStartWorkflowExecution", fail_policy).await;
    assert_invalid(
        &st,
        "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
        "conflict policy FAIL",
    );
    let mut use_existing = valid("parity-sws");
    use_existing.request_id = "req-third".to_string();
    use_existing.workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING;
    let again: SignalWithStartWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution",
            use_existing,
        )
        .await
        .unwrap();
    assert_eq!(again.run_id, first.run_id);
    assert!(!again.started);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_identifiers_and_bad_run_ids_are_invalid_arguments() {
    let tdir = ScopedTestDir::new("parity_missing_ids");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9603, tdir.0.clone(), ShardConfig::default()).await;
    let ns = || "default".to_string();
    const NO_EXECUTION: &str = "Execution is not set on request.";

    let st = refusal(
        &mut client,
        "DescribeWorkflowExecution",
        DescribeWorkflowExecutionRequest {
            namespace: ns(),
            execution: None,
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "describe");
    // The request temporalio/features sends to learn that a namespace is ready.
    let st = refusal(
        &mut client,
        "DescribeWorkflowExecution",
        DescribeWorkflowExecutionRequest {
            namespace: ns(),
            execution: execution("!sonotreal", "superneverexistwf!"),
        },
    )
    .await;
    assert_invalid(&st, "Invalid RunId.", "describe with a run id that is not a UUID");
    let st = refusal(
        &mut client,
        "DescribeWorkflowExecution",
        DescribeWorkflowExecutionRequest {
            namespace: ns(),
            execution: execution("", ""),
        },
    )
    .await;
    assert_invalid(&st, "WorkflowId is not set on request.", "describe, empty id");

    let st = refusal(
        &mut client,
        "GetWorkflowExecutionHistory",
        GetWorkflowExecutionHistoryRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "history");
    let st = refusal(
        &mut client,
        "GetWorkflowExecutionHistoryReverse",
        ws_v1::GetWorkflowExecutionHistoryReverseRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "reverse history");
    let st = refusal(
        &mut client,
        "TerminateWorkflowExecution",
        TerminateWorkflowExecutionRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "terminate");
    let st = refusal(
        &mut client,
        "TerminateWorkflowExecution",
        TerminateWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution("wf", "not-a-run-id"),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Invalid RunId.", "terminate with a bad run id");
    let st = refusal(
        &mut client,
        "RequestCancelWorkflowExecution",
        RequestCancelWorkflowExecutionRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "cancel");
    let st = refusal(
        &mut client,
        "DeleteWorkflowExecution",
        DeleteWorkflowExecutionRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "delete");
    let st = refusal(
        &mut client,
        "ResetStickyTaskQueue",
        ResetStickyTaskQueueRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "reset sticky");
    let st = refusal(
        &mut client,
        "QueryWorkflow",
        QueryWorkflowRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "query");

    let st = refusal(
        &mut client,
        "SignalWorkflowExecution",
        SignalWorkflowExecutionRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "signal");
    let st = refusal(
        &mut client,
        "SignalWorkflowExecution",
        SignalWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution("parity-missing", ""),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "SignalName is not set on request.", "signal with no name");

    let st = refusal(
        &mut client,
        "ResetWorkflowExecution",
        ws_v1::ResetWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution("parity-missing", ""),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "RequestId is not set on request.", "reset with no request id");

    let st = refusal(
        &mut client,
        "UpdateWorkflowExecution",
        UpdateWorkflowExecutionRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NO_EXECUTION, "update");
    let st = refusal(
        &mut client,
        "UpdateWorkflowExecution",
        UpdateWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution("parity-missing", ""),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Update meta is not set on request.", "update with no meta");
    let st = refusal(
        &mut client,
        "PollWorkflowExecutionUpdate",
        PollWorkflowExecutionUpdateRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "UpdateRef is not set on request.", "poll update");

    let st = refusal(
        &mut client,
        "UpdateWorkflowExecutionOptions",
        ws_v1::UpdateWorkflowExecutionOptionsRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "WorkflowId is not set on request.", "update options");
    let st = refusal(
        &mut client,
        "UpdateWorkflowExecutionOptions",
        ws_v1::UpdateWorkflowExecutionOptionsRequest {
            namespace: ns(),
            workflow_execution: execution("parity-missing", ""),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "UpdateMask is required", "update options with no mask");

    for method in [
        "RespondActivityTaskCompletedById",
        "RespondActivityTaskFailedById",
        "RespondActivityTaskCanceledById",
        "RecordActivityTaskHeartbeatById",
    ] {
        // The four requests share their leading fields; one shape reaches all of them.
        let st = refusal(
            &mut client,
            method,
            RespondActivityTaskCompletedByIdRequest {
                namespace: ns(),
                ..Default::default()
            },
        )
        .await;
        assert_invalid(&st, "ActivityId is not set on request.", method);
    }

    for method in ["PauseActivity", "UnpauseActivity", "ResetActivity", "UpdateActivityOptions"] {
        let st = refusal(
            &mut client,
            method,
            ws_v1::PauseActivityRequest {
                namespace: ns(),
                ..Default::default()
            },
        )
        .await;
        assert_invalid(&st, "WorkflowId is not set on request.", method);
        let st = refusal(
            &mut client,
            method,
            ws_v1::PauseActivityRequest {
                namespace: ns(),
                execution: execution("parity-missing", ""),
                ..Default::default()
            },
        )
        .await;
        assert_invalid(
            &st,
            "Either Activity.Id or Activity.Type should be set on request.",
            method,
        );
    }

    let st = refusal(
        &mut client,
        "DescribeBatchOperation",
        ws_v1::DescribeBatchOperationRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "JobId is not set on request.", "describe batch");
    let st = refusal(
        &mut client,
        "StopBatchOperation",
        ws_v1::StopBatchOperationRequest {
            namespace: ns(),
            job_id: "parity-missing".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Reason is not set on request.", "stop batch with no reason");

    let st = refusal(
        &mut client,
        "PatchSchedule",
        ws_v1::PatchScheduleRequest {
            namespace: ns(),
            schedule_id: "parity-missing".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Patch is not set on request.", "patch schedule");
    for method in ["DescribeSchedule", "DeleteSchedule", "ListScheduleMatchingTimes"] {
        let st = refusal(
            &mut client,
            method,
            ws_v1::DescribeScheduleRequest {
                namespace: ns(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(st.code(), Code::InvalidArgument, "{method}: {st:?}");
    }

    let st = refusal(
        &mut client,
        "DescribeTaskQueue",
        DescribeTaskQueueRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "taskQueue is not set", "describe task queue");
    let st = refusal(
        &mut client,
        "DescribeNamespace",
        DescribeNamespaceRequest::default(),
    )
    .await;
    assert_invalid(&st, "Namespace not set on request.", "describe namespace");
    for method in ["RespondWorkflowTaskCompleted", "RespondActivityTaskCompleted"] {
        let st = refusal(
            &mut client,
            method,
            RespondWorkflowTaskCompletedRequest::default(),
        )
        .await;
        assert_invalid(&st, "Task token not set on request.", method);
    }

    // Flux names the runs of a forked workflow `trunk-0` and `branch-<n>`; those stay valid.
    let st = refusal(
        &mut client,
        "DescribeWorkflowExecution",
        DescribeWorkflowExecutionRequest {
            namespace: ns(),
            execution: execution("parity-missing", "trunk-0"),
        },
    )
    .await;
    assert_eq!(st.code(), Code::NotFound, "{st:?}");
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_visibility_queries_are_refused() {
    let tdir = ScopedTestDir::new("parity_visibility");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9605, tdir.0.clone(), ShardConfig::default()).await;
    let mut started = valid_start("parity-vis-1");
    started.search_attributes = Some(SearchAttributes {
        indexed_fields: HashMap::from([(
            "Tier".to_string(),
            Payload {
                metadata: HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
                data: b"\"gold\"".to_vec(),
                ..Default::default()
            },
        )]),
    });
    client.start_workflow(started).await.unwrap();

    // Each clause follows a filter that matches nothing, as in the sweep: an evaluator that
    // stops at the first false operand never looks at the clause.
    let scope = "WorkflowId = 'parity-vis-none'";
    let refused = [
        (
            "ExecutionStatus = 'Bogus'",
            "invalid query: invalid expression: invalid ExecutionStatus value 'Bogus'",
        ),
        (
            "StartTime > 'yesterday'",
            "invalid query: invalid expression: unable to parse datetime 'yesterday'",
        ),
        (
            "HistoryLength > 'five'",
            "invalid query: invalid expression: invalid value type for search attribute HistoryLength of type Int: \"five\" (type: string)",
        ),
        (
            "WorkflowType = x",
            "invalid query: operation is not supported: column name on the right side of comparison expression (did you forget to quote \"x\"?)",
        ),
        (
            "WorkflowType LIKE 'x%'",
            "invalid query: operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'WorkflowType'",
        ),
        (
            "WorkflowType = 'x' LIMIT 1",
            "invalid query: operation is not supported: 'LIMIT' clause",
        ),
        (
            "WorkflowType = 'x' ORDER BY ExecutionDuration",
            "invalid query: operation is not supported: 'ORDER BY' clause on search attribute ExecutionDuration",
        ),
    ];
    for (clause, message) in refused {
        let st = refusal(
            &mut client,
            "ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: format!("{scope} AND {clause}"),
                page_size: 10,
                ..Default::default()
            },
        )
        .await;
        assert_invalid(&st, message, clause);
        let st = refusal(
            &mut client,
            "CountWorkflowExecutions",
            CountWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: format!("{scope} AND {clause}"),
            },
        )
        .await;
        assert_invalid(&st, message, clause);
    }
    for clause in ["(WorkflowType = 'x'", "WorkflowType ="] {
        let st = refusal(
            &mut client,
            "ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: format!("{scope} AND {clause}"),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(st.code(), Code::InvalidArgument, "{clause}");
        assert!(
            st.message().starts_with("invalid query: malformed SQL query: "),
            "{clause}: {}",
            st.message()
        );
    }

    let count_refused = [
        (
            " GROUP BY WorkflowType",
            "invalid query: operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowType",
        ),
        (
            " GROUP BY ExecutionStatus, WorkflowType",
            "invalid query: operation is not supported: 'GROUP BY' clause supports only a single field",
        ),
    ];
    for (suffix, message) in count_refused {
        let st = refusal(
            &mut client,
            "CountWorkflowExecutions",
            CountWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: format!("{scope}{suffix}"),
            },
        )
        .await;
        assert_invalid(&st, message, suffix);
    }

    // What both servers accept keeps working, and so does what only Flux accepts.
    let accepted = [
        "ExecutionStatus = 'Running'",
        "ExecutionStatus = Running",
        "ExecutionStatus IN ('Running', 'Completed')",
        "WorkflowType = 'ParityWf' OR WorkflowType = 'y'",
        "WorkflowType STARTS_WITH 'Parity'",
        "CloseTime IS NULL",
        "StartTime > '2020-01-01T00:00:00Z'",
        "StartTime BETWEEN '2020-01-01T00:00:00Z' AND '2999-01-02T00:00:00Z'",
        "HistoryLength >= 0",
        "TaskQueue = 'parity-tq'",
        "NOT WorkflowType = 'x'",
        "Tier = 'gold'",
        "WorkflowType = 'ParityWf' ORDER BY StartTime DESC",
    ];
    for query in accepted {
        let listed: ListWorkflowExecutionsResponse = client
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
                ListWorkflowExecutionsRequest {
                    namespace: "default".to_string(),
                    query: query.to_string(),
                    page_size: 10,
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|st| panic!("{query}: {st:?}"));
        assert_eq!(listed.executions.len(), 1, "{query}");
    }
    for query in ["ExecutionDuration > '1s'", "BuildIds = 'x'", "TemporalScheduledById = 'x'"] {
        let listed: ListWorkflowExecutionsResponse = client
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
                ListWorkflowExecutionsRequest {
                    namespace: "default".to_string(),
                    query: query.to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|st| panic!("{query}: {st:?}"));
        assert!(listed.executions.is_empty(), "{query}");
    }

    // Schedules are not workflows: a workflow attribute cannot filter them.
    const NOT_A_SCHEDULE_FILTER: &str =
        "invalid query filter for schedules: cannot filter on \"WorkflowId\"";
    let st = refusal(
        &mut client,
        "ListSchedules",
        ws_v1::ListSchedulesRequest {
            namespace: "default".to_string(),
            query: "WorkflowId = 'parity-vis-none'".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, NOT_A_SCHEDULE_FILTER, "list schedules");
    let st = refusal(
        &mut client,
        "CountSchedules",
        ws_v1::CountSchedulesRequest {
            namespace: "default".to_string(),
            query: "WorkflowId = 'parity-vis-none'".to_string(),
        },
    )
    .await;
    assert_invalid(&st, NOT_A_SCHEDULE_FILTER, "count schedules");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_update_with_start_is_refused_per_operation() {
    use ws_v1::execute_multi_operation_request::{operation::Operation, Operation as Op};
    let tdir = ScopedTestDir::new("parity_multi_op");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9606, tdir.0.clone(), ShardConfig::default()).await;
    let update = |workflow_id: &str| UpdateWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: execution(workflow_id, ""),
        request: Some(UpdateRequest {
            meta: Some(UpdateMeta {
                update_id: "u1".to_string(),
                ..Default::default()
            }),
            input: Some(UpdateInput {
                name: "poke".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let multi = |start: StartWorkflowExecutionRequest, upd: UpdateWorkflowExecutionRequest| {
        ws_v1::ExecuteMultiOperationRequest {
            namespace: "default".to_string(),
            operations: vec![
                Op {
                    operation: Some(Operation::StartWorkflow(start)),
                },
                Op {
                    operation: Some(Operation::UpdateWorkflow(upd)),
                },
            ],
            ..Default::default()
        }
    };

    let st = refusal(
        &mut client,
        "ExecuteMultiOperation",
        ws_v1::ExecuteMultiOperationRequest {
            namespace: "default".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Operations have to be exactly [Start, Update].", "no operations");

    let mut no_type = valid_start("parity-multi");
    no_type.workflow_type = None;
    let st = refusal(
        &mut client,
        "ExecuteMultiOperation",
        multi(no_type, update("parity-multi")),
    )
    .await;
    assert_invalid(&st, "Update-with-Start could not be executed.", "start without a type");
    // SDKs read the refusal of each operation from the status details, not from the text.
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    let failure = MultiOperationExecutionFailure::decode(rpc_status.details[0].value.as_slice())
        .unwrap();
    assert_eq!(failure.statuses.len(), 2);
    assert_eq!(failure.statuses[0].code, Code::InvalidArgument as i32);
    assert_eq!(failure.statuses[0].message, "WorkflowType is not set on request.");
    assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
    assert_eq!(failure.statuses[1].message, "Operation was aborted.");

    // sdk-java UpdateWithStartTest.failServerSideWhenStartIsInvalid and ...WhenUpdateIsInvalid.
    let mut bad_policies = valid_start("parity-multi");
    bad_policies.workflow_id_reuse_policy = WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING;
    bad_policies.workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING;
    let st = refusal(
        &mut client,
        "ExecuteMultiOperation",
        multi(bad_policies, update("parity-multi")),
    )
    .await;
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    let failure = MultiOperationExecutionFailure::decode(rpc_status.details[0].value.as_slice())
        .unwrap();
    assert!(failure.statuses[0]
        .message
        .contains("WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING"));
    let mut names_a_chain = update("parity-multi");
    names_a_chain.first_execution_run_id = "11111111-2222-4333-8444-555555555555".to_string();
    let st = refusal(
        &mut client,
        "ExecuteMultiOperation",
        multi(valid_start("parity-multi"), names_a_chain),
    )
    .await;
    assert_eq!(st.code(), Code::InvalidArgument);
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    let failure = MultiOperationExecutionFailure::decode(rpc_status.details[0].value.as_slice())
        .unwrap();
    assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
    assert_eq!(failure.statuses[1].message, "FirstExecutionRunId is not allowed.");
    let st = describe(&mut client, "parity-multi", "").await.unwrap_err();
    assert_eq!(st.code(), Code::NotFound, "a refused update-with-start starts nothing");

    let st = refusal(
        &mut client,
        "ExecuteMultiOperation",
        multi(valid_start("parity-multi"), update("another-workflow")),
    )
    .await;
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    let failure = MultiOperationExecutionFailure::decode(rpc_status.details[0].value.as_slice())
        .unwrap();
    assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
    assert_eq!(
        failure.statuses[1].message,
        "WorkflowId is not consistent with previous operation(s)."
    );
}

async fn poll_wft(client: &mut FluxTemporalClient, queue: &str) -> PollWorkflowTaskQueueResponse {
    client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tq(queue)),
            identity: "parity-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn answer_wft(client: &mut FluxTemporalClient, task_token: Vec<u8>, command: Command) {
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token,
            commands: vec![command],
            identity: "parity-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
}

fn complete_command() -> Command {
    Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        ),
        ..Default::default()
    }
}

fn continue_as_new_command(queue: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                ContinueAsNewWorkflowExecutionCommandAttributes {
                    workflow_type: Some(WorkflowType {
                        name: "ParityWf".to_string(),
                    }),
                    task_queue: Some(tq(queue)),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

async fn describe(
    client: &mut FluxTemporalClient,
    workflow_id: &str,
    run_id: &str,
) -> Result<DescribeWorkflowExecutionResponse, Status> {
    client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: "default".to_string(),
            execution: execution(workflow_id, run_id),
        })
        .await
}

fn status_of(described: &DescribeWorkflowExecutionResponse) -> i32 {
    described.workflow_execution_info.as_ref().unwrap().status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_carry_temporals_text_and_typed_details() {
    let tdir = ScopedTestDir::new("parity_messages");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9607, tdir.0.clone(), ShardConfig::default()).await;
    let missing = "parity-missing";
    let ns = || "default".to_string();
    const NOT_FOUND: &str = "workflow not found for ID: parity-missing";

    let st = describe(&mut client, missing, "").await.unwrap_err();
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    // SDKs classify the error by its typed detail.
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    assert_eq!(
        rpc_status.details[0].type_url,
        "type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure"
    );
    let st = refusal(
        &mut client,
        "GetWorkflowExecutionHistory",
        GetWorkflowExecutionHistoryRequest {
            namespace: ns(),
            execution: execution(missing, ""),
            ..Default::default()
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "TerminateWorkflowExecution",
        TerminateWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution(missing, ""),
            ..Default::default()
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "RequestCancelWorkflowExecution",
        RequestCancelWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution(missing, ""),
            ..Default::default()
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "SignalWorkflowExecution",
        SignalWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution(missing, ""),
            signal_name: "poke".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "QueryWorkflow",
        QueryWorkflowRequest {
            namespace: ns(),
            execution: execution(missing, ""),
            query: Some(WorkflowQuery {
                query_type: "state".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "DeleteWorkflowExecution",
        DeleteWorkflowExecutionRequest {
            namespace: ns(),
            workflow_execution: execution(missing, ""),
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));
    let st = refusal(
        &mut client,
        "ResetStickyTaskQueue",
        ResetStickyTaskQueueRequest {
            namespace: ns(),
            execution: execution(missing, ""),
        },
    )
    .await;
    assert_eq!((st.code(), st.message()), (Code::NotFound, NOT_FOUND));

    // A start that collides with a running workflow names the workflow and its run, in the
    // text and in the detail the SDK builds its error from.
    let mut first = valid_start("parity-dup");
    first.workflow_id_conflict_policy = WORKFLOW_ID_CONFLICT_POLICY_FAIL;
    let started = client.start_workflow(first.clone()).await.unwrap();
    let mut second = first.clone();
    second.request_id = "req-parity-dup-2".to_string();
    let st = refusal(&mut client, "StartWorkflowExecution", second.clone()).await;
    assert_eq!(st.code(), Code::AlreadyExists);
    assert_eq!(
        st.message(),
        format!(
            "Workflow execution is already running. WorkflowId: parity-dup, RunId: {}.",
            started.run_id
        )
    );
    let rpc_status = tonic_types::Status::decode(st.details()).unwrap();
    let detail =
        WorkflowExecutionAlreadyStartedFailure::decode(rpc_status.details[0].value.as_slice())
            .unwrap();
    assert_eq!(detail.run_id, started.run_id);
    assert_eq!(detail.start_request_id, "req-parity-dup");

    // sdk-go TestWorkflowIDReuseRejectDuplicateNoChildWorkflow: the run has finished.
    let wft = poll_wft(&mut client, "parity-tq").await;
    answer_wft(&mut client, wft.task_token, complete_command()).await;
    second.workflow_id_reuse_policy = WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE;
    let st = refusal(&mut client, "StartWorkflowExecution", second).await;
    assert_eq!(st.code(), Code::AlreadyExists);
    assert_eq!(
        st.message(),
        format!(
            "Workflow execution already finished. WorkflowId: parity-dup, RunId: {}. Workflow Id reuse policy: reject duplicate workflow Id.",
            started.run_id
        )
    );

    // A closed workflow is "already completed", as on Temporal.
    for method in ["TerminateWorkflowExecution", "SignalWorkflowExecution"] {
        let st = match method {
            "TerminateWorkflowExecution" => {
                refusal(
                    &mut client,
                    method,
                    TerminateWorkflowExecutionRequest {
                        namespace: ns(),
                        workflow_execution: execution("parity-dup", ""),
                        ..Default::default()
                    },
                )
                .await
            }
            _ => {
                refusal(
                    &mut client,
                    method,
                    SignalWorkflowExecutionRequest {
                        namespace: ns(),
                        workflow_execution: execution("parity-dup", ""),
                        signal_name: "poke".to_string(),
                        ..Default::default()
                    },
                )
                .await
            }
        };
        assert_eq!(
            (st.code(), st.message()),
            (Code::NotFound, "workflow execution already completed"),
            "{method}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_of_a_finished_workflow_succeeds_and_records_nothing() {
    // sdk-java CancelTest.secondCancellationAfterWorkflowIsCancelled and sdk-python
    // test_interceptor both cancel a workflow that has already closed.
    let tdir = ScopedTestDir::new("parity_cancel_closed");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9608, tdir.0.clone(), ShardConfig::default()).await;
    let started = client.start_workflow(valid_start("parity-cancel")).await.unwrap();
    let wft = poll_wft(&mut client, "parity-tq").await;
    answer_wft(&mut client, wft.task_token, complete_command()).await;
    let before = describe(&mut client, "parity-cancel", "").await.unwrap();
    assert_eq!(status_of(&before), WORKFLOW_EXECUTION_STATUS_COMPLETED);

    for run_id in ["", started.run_id.as_str()] {
        client
            .request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_execution: execution("parity-cancel", run_id),
                request_id: format!("cancel-{run_id}"),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let after = describe(&mut client, "parity-cancel", "").await.unwrap();
    assert_eq!(status_of(&after), WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert_eq!(
        after.workflow_execution_info.as_ref().unwrap().history_length,
        before.workflow_execution_info.as_ref().unwrap().history_length
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_execution_run_id_addresses_the_current_run_of_the_chain() {
    // sdk-java WorkflowStubRespectRunIdTest: the stub names the first run, which has continued
    // as new, both as the run id and as first_execution_run_id.
    let tdir = ScopedTestDir::new("parity_chain");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9609, tdir.0.clone(), ShardConfig::default()).await;
    let other_chain = "11111111-2222-4333-8444-555555555555".to_string();

    for (workflow_id, cancel) in [("parity-chain-terminate", false), ("parity-chain-cancel", true)] {
        let mut start = valid_start(workflow_id);
        start.task_queue = Some(tq(workflow_id));
        let first = client.start_workflow(start).await.unwrap();
        let wft = poll_wft(&mut client, workflow_id).await;
        answer_wft(&mut client, wft.task_token, continue_as_new_command(workflow_id)).await;
        let current = describe(&mut client, workflow_id, "").await.unwrap();
        let current_run = current
            .workflow_execution_info
            .as_ref()
            .unwrap()
            .execution
            .as_ref()
            .unwrap()
            .run_id
            .clone();
        assert_ne!(current_run, first.run_id);
        assert_eq!(status_of(&current), WORKFLOW_EXECUTION_STATUS_RUNNING);

        let terminate = |run_id: &str, first_run: &str| TerminateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(workflow_id, run_id),
            first_execution_run_id: first_run.to_string(),
            ..Default::default()
        };
        let request_cancel = |run_id: &str, first_run: &str| RequestCancelWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(workflow_id, run_id),
            first_execution_run_id: first_run.to_string(),
            ..Default::default()
        };

        // Another chain's first run id does not reach this workflow.
        let st = if cancel {
            refusal(
                &mut client,
                "RequestCancelWorkflowExecution",
                request_cancel("", &other_chain),
            )
            .await
        } else {
            refusal(&mut client, "TerminateWorkflowExecution", terminate("", &other_chain)).await
        };
        assert_eq!(
            (st.code(), st.message()),
            (Code::NotFound, "workflow execution not found"),
            "{workflow_id}"
        );
        // Without first_execution_run_id the closed first run is the target: terminate fails.
        if !cancel {
            let st = refusal(
                &mut client,
                "TerminateWorkflowExecution",
                terminate(&first.run_id, ""),
            )
            .await;
            assert_eq!(
                (st.code(), st.message()),
                (Code::NotFound, "workflow execution already completed")
            );
        }
        let still = describe(&mut client, workflow_id, "").await.unwrap();
        assert_eq!(status_of(&still), WORKFLOW_EXECUTION_STATUS_RUNNING);

        // With it, the request applies to the chain's current run.
        if cancel {
            client
                .request_cancel_workflow_execution(request_cancel(&first.run_id, &first.run_id))
                .await
                .unwrap();
            let history = client
                .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                    namespace: "default".to_string(),
                    execution: execution(workflow_id, &current_run),
                    ..Default::default()
                })
                .await
                .unwrap();
            let cancel_requested = history.history.unwrap().events.iter().any(|e| {
                e.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED
            });
            assert!(cancel_requested, "the current run must record the cancel request");
        } else {
            client
                .terminate_workflow_execution(terminate(&first.run_id, &first.run_id))
                .await
                .unwrap();
            let ended = describe(&mut client, workflow_id, &current_run).await.unwrap();
            assert_eq!(status_of(&ended), WORKFLOW_EXECUTION_STATUS_TERMINATED);
        }
    }
}

/// An edge that serves `OperatorService` next to `WorkflowService`, as `fluxd` mounts them.
async fn spawn_edge_with_operator_service(seed: u64, tag: &str) -> (ScopedTestDir, std::net::SocketAddr) {
    let tdir = ScopedTestDir::new(tag);
    let handle =
        ShardEdgeHandle::spawn_pinned_shard(0, SimDriver::new(seed), tdir.0.clone(), ShardConfig::default())
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = TemporalWorkflowServiceServer::from_shards_with_addr(vec![handle], addr.to_string());
    let operator = svc.operator_service();
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .add_service(operator)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (tdir, addr)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpcs_answered_from_existing_state() {
    use flux_proto::temporal::api::operatorservice::v1 as op_v1;
    const OP: &str = "/temporal.api.operatorservice.v1.OperatorService/";
    let (_tdir, addr) = spawn_edge_with_operator_service(9610, "parity_new_rpcs").await;
    let mut client = FluxTemporalClient::connect(format!("http://{addr}")).await.unwrap();
    let ns = || "default".to_string();
    client.start_workflow(valid_start("parity-scan")).await.unwrap();

    // Scan is List.
    let scanned: ws_v1::ScanWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ScanWorkflowExecutions",
            ws_v1::ScanWorkflowExecutionsRequest {
                namespace: ns(),
                query: "WorkflowId = 'parity-scan'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scanned.executions.len(), 1);
    let st = refusal(
        &mut client,
        "ScanWorkflowExecutions",
        ws_v1::ScanWorkflowExecutionsRequest::default(),
    )
    .await;
    assert_invalid(&st, "Namespace is empty.", "scan");

    // No visibility archive: Temporal's answer when archival is off.
    let st = refusal(
        &mut client,
        "ListArchivedWorkflowExecutions",
        ws_v1::ListArchivedWorkflowExecutionsRequest {
            namespace: ns(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(&st, "Cluster is not configured for visibility archival.", "archived");

    // Workers are the pollers seen recently; one poll makes one worker.
    let count = |client: &mut FluxTemporalClient| {
        let mut client = client.clone();
        async move {
            client
                .call_unary::<_, ws_v1::CountWorkersResponse>(
                    "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers",
                    ws_v1::CountWorkersRequest {
                        namespace: "default".to_string(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .count
        }
    };
    assert_eq!(count(&mut client).await, 0);
    let wft = poll_wft(&mut client, "parity-tq").await;
    assert!(!wft.task_token.is_empty());
    assert_eq!(count(&mut client).await, 1);
    let listed: ws_v1::ListWorkersResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
            ws_v1::ListWorkersRequest {
                namespace: ns(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let described: ws_v1::DescribeWorkerResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
            ws_v1::DescribeWorkerRequest {
                namespace: ns(),
                worker_instance_key: listed.workers[0].worker_instance_key.clone(),
            },
        )
        .await
        .unwrap();
    let heartbeat = described.worker_info.unwrap().worker_heartbeat.unwrap();
    assert_eq!(heartbeat.worker_identity, "parity-worker");
    assert_eq!(heartbeat.task_queue, "parity-tq");
    let st = refusal(
        &mut client,
        "DescribeWorker",
        ws_v1::DescribeWorkerRequest {
            namespace: ns(),
            worker_instance_key: "no-such-worker".to_string(),
        },
    )
    .await;
    assert_eq!(st.code(), Code::NotFound);

    let partitions: ws_v1::ListTaskQueuePartitionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListTaskQueuePartitions",
            ws_v1::ListTaskQueuePartitionsRequest {
                namespace: ns(),
                task_queue: Some(tq("parity-tq")),
            },
        )
        .await
        .unwrap();
    assert_eq!(partitions.workflow_task_queue_partitions.len(), 1);
    assert_eq!(partitions.workflow_task_queue_partitions[0].key, "parity-tq");
    assert_eq!(partitions.activity_task_queue_partitions.len(), 1);
    let st = refusal(
        &mut client,
        "ListTaskQueuePartitions",
        ws_v1::ListTaskQueuePartitionsRequest {
            namespace: ns(),
            task_queue: None,
        },
    )
    .await;
    assert_invalid(&st, "taskQueue is not set", "partitions");

    // OperatorService: the two read-only RPCs, and nothing else.
    let attributes: op_v1::ListSearchAttributesResponse = client
        .call_unary(
            "/temporal.api.operatorservice.v1.OperatorService/ListSearchAttributes",
            op_v1::ListSearchAttributesRequest { namespace: ns() },
        )
        .await
        .unwrap();
    assert_eq!(attributes.system_attributes.get("WorkflowId"), Some(&2));
    assert_eq!(attributes.system_attributes.get("StartTime"), Some(&6));
    assert_eq!(attributes.system_attributes.get("HistoryLength"), Some(&3));
    assert!(attributes.custom_attributes.is_empty());
    let st = client
        .call_unary::<_, op_v1::ListSearchAttributesResponse>(
            "/temporal.api.operatorservice.v1.OperatorService/ListSearchAttributes",
            op_v1::ListSearchAttributesRequest::default(),
        )
        .await
        .unwrap_err();
    assert_invalid(&st, "Namespace is not set on request.", "operator list search attributes");
    let clusters: op_v1::ListClustersResponse = client
        .call_unary(
            "/temporal.api.operatorservice.v1.OperatorService/ListClusters",
            op_v1::ListClustersRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(clusters.clusters.len(), 1);
    assert_eq!(clusters.clusters[0].history_shard_count, 1);
    let path: &'static str = Box::leak(format!("{OP}DeleteNamespace").into_boxed_str());
    let st = client
        .call_unary::<_, Payload>(
            path,
            op_v1::DeleteNamespaceRequest {
                namespace: ns(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(st.code(), Code::Unimplemented);
    assert_eq!(
        st.message(),
        "unknown method DeleteNamespace for service temporal.api.operatorservice.v1.OperatorService"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn responses_are_gzip_compressed_only_for_clients_that_ask() {
    // sdk-rust client_tests::grpc_compression reads `grpc-encoding` from the response.
    use tonic::codec::CompressionEncoding;
    let tdir = ScopedTestDir::new("parity_gzip");
    let (_handle, addr, mut plain) =
        spawn_test_edge(9611, tdir.0.clone(), ShardConfig::default()).await;
    plain.start_workflow(valid_start("parity-gzip")).await.unwrap();
    let list = || ListWorkflowExecutionsRequest {
        namespace: "default".to_string(),
        page_size: 1,
        ..Default::default()
    };
    let path = || {
        tonic::codegen::http::uri::PathAndQuery::from_static(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
        )
    };
    let codec =
        || ProstWireCodec::<ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse>::default();
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    let mut gzip = Grpc::new(channel.clone())
        .send_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Gzip);
    gzip.ready().await.unwrap();
    let resp = gzip.unary(Request::new(list()), path(), codec()).await.unwrap();
    assert_eq!(
        resp.metadata().get("grpc-encoding").map(|v| v.to_str().unwrap()),
        Some("gzip")
    );
    assert_eq!(resp.get_ref().executions.len(), 1);

    // A client that accepts gzip but sends plain still gets a compressed answer.
    let mut accept_only = Grpc::new(channel.clone()).accept_compressed(CompressionEncoding::Gzip);
    accept_only.ready().await.unwrap();
    let resp = accept_only.unary(Request::new(list()), path(), codec()).await.unwrap();
    assert_eq!(
        resp.metadata().get("grpc-encoding").map(|v| v.to_str().unwrap()),
        Some("gzip")
    );

    let mut uncompressed = Grpc::new(channel);
    uncompressed.ready().await.unwrap();
    let resp = uncompressed.unary(Request::new(list()), path(), codec()).await.unwrap();
    assert!(resp.metadata().get("grpc-encoding").is_none());
    assert_eq!(resp.get_ref().executions.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_actions_follow_the_start_rules() {
    use flux_proto::temporal::api::schedule::v1 as sched;
    let tdir = ScopedTestDir::new("parity_schedule_action");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9612, tdir.0.clone(), ShardConfig::default()).await;
    let create = |mutate: &dyn Fn(&mut flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo)| {
        let mut start = flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo {
            workflow_id: "parity-sched-run".to_string(),
            workflow_type: Some(WorkflowType {
                name: "ParityWf".to_string(),
            }),
            task_queue: Some(tq("parity-tq")),
            ..Default::default()
        };
        mutate(&mut start);
        ws_v1::CreateScheduleRequest {
            namespace: "default".to_string(),
            schedule_id: "parity-sched".to_string(),
            request_id: "req-parity-sched".to_string(),
            schedule: Some(sched::Schedule {
                action: Some(sched::ScheduleAction {
                    action: Some(sched::schedule_action::Action::StartWorkflow(start)),
                }),
                state: Some(sched::ScheduleState {
                    paused: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    };
    let st = refusal(&mut client, "CreateSchedule", create(&|s| s.task_queue = None)).await;
    assert_invalid(&st, "taskQueue is not set", "action without task queue");
    let st = refusal(&mut client, "CreateSchedule", create(&|s| s.workflow_type = None)).await;
    assert_invalid(&st, "WorkflowType is not set on request.", "action without workflow type");
    let st = refusal(
        &mut client,
        "CreateSchedule",
        create(&|s| s.task_queue = Some(tq("/_sys/x"))),
    )
    .await;
    assert_invalid(
        &st,
        "task queue name cannot start with reserved prefix /_sys/",
        "action on a reserved queue",
    );
    let _: ws_v1::CreateScheduleResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule",
            create(&|_| {}),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_is_applied_not_ignored() {
    // This Temporal build refuses ORDER BY; Flux accepts it, so it has to mean something.
    let tdir = ScopedTestDir::new("parity_order_by");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9613, tdir.0.clone(), ShardConfig::default()).await;
    for workflow_id in ["order-b", "order-c", "order-a"] {
        client.start_workflow(valid_start(workflow_id)).await.unwrap();
        // Start times have millisecond resolution; keep the three apart.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let ids = |listed: ListWorkflowExecutionsResponse| -> Vec<String> {
        listed
            .executions
            .into_iter()
            .map(|e| e.execution.unwrap().workflow_id)
            .collect()
    };
    let cases = [
        ("WorkflowType = 'ParityWf'", ["order-a", "order-c", "order-b"]),
        ("WorkflowType = 'ParityWf' ORDER BY StartTime DESC", ["order-a", "order-c", "order-b"]),
        ("WorkflowType = 'ParityWf' ORDER BY StartTime ASC", ["order-b", "order-c", "order-a"]),
        ("WorkflowType = 'ParityWf' ORDER BY WorkflowId", ["order-a", "order-b", "order-c"]),
        ("WorkflowType = 'ParityWf' ORDER BY WorkflowId DESC", ["order-c", "order-b", "order-a"]),
        ("ORDER BY WorkflowType, WorkflowId DESC", ["order-c", "order-b", "order-a"]),
    ];
    for (query, expected) in cases {
        let listed: ListWorkflowExecutionsResponse = client
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
                ListWorkflowExecutionsRequest {
                    namespace: "default".to_string(),
                    query: query.to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|st| panic!("{query}: {st:?}"));
        assert_eq!(ids(listed), expected, "{query}");
    }
    // Pages follow the requested order too.
    let first_page: ListWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: "ORDER BY WorkflowId".to_string(),
                page_size: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let token = first_page.next_page_token.clone();
    assert_eq!(ids(first_page), ["order-a", "order-b"]);
    let second_page: ListWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: "default".to_string(),
                query: "ORDER BY WorkflowId".to_string(),
                page_size: 2,
                next_page_token: token,
            },
        )
        .await
        .unwrap();
    assert_eq!(ids(second_page), ["order-c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_namespace_rejects_both_name_and_id_and_resolves_by_id() {
    let tdir = ScopedTestDir::new("parity_describe_ns_id");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9614, tdir.0.clone(), ShardConfig::default()).await;

    // 1. Both Namespace and Id set -> INVALID_ARGUMENT (sdk-go TestRequestFailureMetric).
    let both_err = refusal(
        &mut client,
        "DescribeNamespace",
        DescribeNamespaceRequest {
            namespace: "default".to_string(),
            id: "00000000-0000-0000-0000-000000000001".to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_invalid(
        &both_err,
        "GetNamespace operation failed. Both ID and Name specified in request.",
        "DescribeNamespace with both name and id",
    );

    // 2. Lookup by Id alone resolves registered namespaces accurately and rejects unknown Ids.
    let def_desc: DescribeNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: "default".to_string(),
                id: String::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let def_id = def_desc.namespace_info.unwrap().id;
    assert!(!def_id.is_empty());

    let by_def_id: DescribeNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: String::new(),
                id: def_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(by_def_id.namespace_info.unwrap().name, "default");

    let _: RegisterNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RegisterNamespace",
            RegisterNamespaceRequest {
                namespace: "ns-lookup-by-id".to_string(),
                workflow_execution_retention_period: Some(ProtoDuration {
                    seconds: 86_400,
                    nanos: 0,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let custom_desc: DescribeNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: "ns-lookup-by-id".to_string(),
                id: String::new(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let custom_id = custom_desc.namespace_info.unwrap().id;
    assert_ne!(custom_id, def_id);

    let by_custom_id: DescribeNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: String::new(),
                id: custom_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(by_custom_id.namespace_info.unwrap().name, "ns-lookup-by-id");

    let missing_id = "deadbeef-0000-0000-0000-000000000000";
    let not_found = refusal(
        &mut client,
        "DescribeNamespace",
        DescribeNamespaceRequest {
            namespace: String::new(),
            id: missing_id.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(not_found.code(), Code::NotFound);
    let rpc_st = tonic_types::Status::decode(not_found.details()).unwrap();
    assert_eq!(
        rpc_st.details[0].type_url,
        "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unexpected_query_type_failure_attaches_query_failed_detail_direct_and_forwarded() {
    init_cluster_crypto_secrets(b"track-b-shared-test-cluster-secret");
    let tdir = ScopedTestDir::new("parity_query_failed_detail");
    let (leader_handle, leader_addr, mut leader_client) =
        spawn_test_edge(9615, tdir.0.clone(), ShardConfig::default()).await;

    // Spawn a cluster Follower edge forwarding to Leader (mirrors 3-node cluster follower routing).
    let (dummy_tx, _dummy_rx) = create_priority_shard_channel();
    let follower_handle = ShardEdgeHandle {
        tx: dummy_tx,
        workflow_ready_notify: Arc::new(Notify::new()),
        activity_ready_notify: Arc::new(Notify::new()),
        workflow_completed_notify: Arc::new(Notify::new()),
        cluster_wf_notify: Arc::new(RwLock::new(None)),
        cluster_act_notify: Arc::new(RwLock::new(None)),
        cluster_size: 3,
        role_flag: Arc::new(AtomicU8::new(role_to_u8(ReplicaRole::Follower))),
        leader_quorum_ok: Arc::new(AtomicBool::new(false)),
        leader_addr: Arc::new(RwLock::new(Some(format!("http://{leader_addr}")))),
        schedule_engine_slot: Arc::new(RwLock::new(None)),
        visibility_index: Arc::new(RwLock::new(
            crate::shard_visibility::ShardVisibilityIndex::new(),
        )),
    };
    let follower_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let follower_addr = follower_listener.local_addr().unwrap();
    let follower_svc = TemporalWorkflowServiceServer::from_shards_with_addr(
        vec![follower_handle],
        follower_addr.to_string(),
    );
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(follower_svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                follower_listener,
            ))
            .await;
    });
    let _ = leader_handle;
    let mut follower_client = FluxTemporalClient::connect(format!("http://{follower_addr}"))
        .await
        .unwrap();

    let started = follower_client
        .start_workflow(valid_start("wf-unexpected-query"))
        .await
        .unwrap();

    // Drain initial workflow task and hold the execution open with a timer.
    let wft = leader_client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tq("parity-tq")),
            identity: "worker-q".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    leader_client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            namespace: "default".to_string(),
            identity: "worker-q".to_string(),
            commands: vec![Command {
                command_type: COMMAND_TYPE_START_TIMER,
                attributes: Some(command::Attributes::StartTimerCommandAttributes(
                    StartTimerCommandAttributes {
                        timer_id: "hold-open".to_string(),
                        start_to_fire_timeout: Some(ProtoDuration::from_millis(60_000)),
                    },
                )),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();

    // Case 1: Worker rejects unknown query type via RespondQueryTaskCompleted (through Follower -> Leader).
    let unknown_msg =
        "unknown queryType nonexistent. KnownQueryTypes=[__stack_trace __open_sessions]";
    let mut q_caller = follower_client.clone();
    let run_id = started.run_id.clone();
    let q_handle = tokio::spawn(async move {
        q_caller
            .query_workflow(QueryWorkflowRequest {
                namespace: "default".to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "wf-unexpected-query".to_string(),
                    run_id,
                }),
                query: Some(WorkflowQuery {
                    query_type: "nonexistent".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
    });

    tokio::time::sleep(Duration::from_millis(25)).await;
    let q_poll = leader_client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tq("parity-tq")),
            identity: "worker-q".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(q_poll.query.as_ref().unwrap().query_type, "nonexistent");

    let _: RespondQueryTaskCompletedResponse = follower_client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondQueryTaskCompleted",
            RespondQueryTaskCompletedRequest {
                task_token: q_poll.task_token,
                completed_type: QUERY_RESULT_TYPE_FAILED,
                query_result: None,
                error_message: unknown_msg.to_string(),
                namespace: "default".to_string(),
                failure: Some(Failure {
                    message: unknown_msg.to_string(),
                    failure_info: Some(
                        flux_proto::temporal::api::failure::v1::failure::FailureInfo::ApplicationFailureInfo(
                            ApplicationFailureInfo {
                                r#type: String::new(),
                                non_retryable: false,
                                ..Default::default()
                            },
                        ),
                    ),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let q_err = q_handle.await.unwrap().unwrap_err();
    assert_eq!(q_err.code(), Code::InvalidArgument);
    assert_eq!(q_err.message(), unknown_msg);
    let rpc_st = tonic_types::Status::decode(q_err.details()).unwrap();
    assert_eq!(rpc_st.code, Code::InvalidArgument as i32);
    assert_eq!(
        rpc_st.details[0].type_url,
        "type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure"
    );
    let decoded_qf = QueryFailedFailure::decode(rpc_st.details[0].value.as_slice()).unwrap();
    assert_eq!(decoded_qf.failure.unwrap().message, unknown_msg);

    // Case 2: RespondWorkflowTaskCompleted carrying a query task token with empty error_message falls back to failure.message.
    let mut q_caller2 = leader_client.clone();
    let run_id2 = started.run_id.clone();
    let q_handle2 = tokio::spawn(async move {
        q_caller2
            .query_workflow(QueryWorkflowRequest {
                namespace: "default".to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "wf-unexpected-query".to_string(),
                    run_id: run_id2,
                }),
                query: Some(WorkflowQuery {
                    query_type: "legacy_unregistered".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    let q_poll2 = leader_client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tq("parity-tq")),
            identity: "worker-q".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    leader_client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: q_poll2.task_token,
            namespace: "default".to_string(),
            identity: "worker-q".to_string(),
            query_results: HashMap::from([(
                "q1".to_string(),
                WorkflowQueryResult {
                    result_type: QUERY_RESULT_TYPE_FAILED,
                    error_message: String::new(),
                    failure: Some(Failure {
                        message: "fallback failure message".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        })
        .await
        .unwrap();
    let q_err2 = q_handle2.await.unwrap().unwrap_err();
    assert_eq!(q_err2.code(), Code::InvalidArgument);
    assert_eq!(q_err2.message(), "fallback failure message");
    let rpc_st2 = tonic_types::Status::decode(q_err2.details()).unwrap();
    assert_eq!(
        rpc_st2.details[0].type_url,
        "type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure"
    );
}
