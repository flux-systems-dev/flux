//! Regression tests for Temporal SDK Update, Run-Following, and Closed-Query parity:
//! 1. Atomic `ExecuteMultiOperation` (`UpdateWithStart`) admission + `REJECT_DUPLICATE` on closed
//!    workflows with non-completed updates (`sdk-python` `test_update_with_start`).
//! 2. `UpdateWorkflowExecution` `first_execution_run_id` mismatch error wording (`sdk-python`
//!    `test_workflow_update_respects_first_execution_run_id`).
//! 3. Same-batch `ProtocolMessage` + `ScheduleActivityTask` + `RequestCancelActivityTask` event-ID
//!    accounting and turn history resolution (`sdk-go` `TestMultipleUpdateOrderingCancel`), plus
//!    unsent admitted updates blocking terminal close (`sdk-python` `test_async_loop_ordering`).
//! 4. `GetWorkflowExecutionHistory` with `HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT` preserving
//!    `WorkflowExecutionContinuedAsNewEventAttributes.input` (`sdk-go` `TestClientGetNotFollowingRuns`).
//! 5. `ContinueAsNewMinBackoff` (1s minimum interval) keeping the continued run's first WFT from
//!    racing ahead of a `QueryWorkflow` on the closed `ContinuedAsNew` run (`sdk-rust`
//!    `query_of_closed_workflow_doesnt_tick_terminal_metric::completion_3_ContinueAsNewWorkflowExecution`).

use super::*;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

const NS: &str = "default";
const PROMPT: Duration = Duration::from_secs(3);

fn queue(name: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    }
}

async fn edge(tag: &str, seed: u64) -> (ScopedTestDir, ShardEdgeHandle, FluxTemporalClient) {
    let dir = ScopedTestDir::new(tag);
    let (handle, _addr, client) = spawn_test_edge(seed, dir.0.clone(), ShardConfig::default()).await;
    (dir, handle, client)
}

fn payload_bytes(data: &[u8]) -> Payloads {
    Payloads {
        payloads: vec![Payload {
            metadata: HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
            data: data.to_vec(),
            ..Default::default()
        }],
    }
}

fn acceptance_msg_and_cmd(req_msg: &ProtocolMessage, update_id: &str) -> (ProtocolMessage, Command) {
    let msg_id = format!("{update_id}/accept");
    let seq_id = match req_msg.sequencing_id {
        Some(ProtocolSequencingId::EventId(eid)) => eid,
        _ => 0,
    };
    let acc = UpdateAcceptance {
        accepted_request_message_id: req_msg.id.clone(),
        accepted_request_sequencing_event_id: seq_id,
        accepted_request: req_msg
            .body
            .as_ref()
            .and_then(|b| UpdateRequest::decode(b.value.as_slice()).ok()),
    };
    let pm = ProtocolMessage {
        id: msg_id.clone(),
        protocol_instance_id: update_id.to_string(),
        sequencing_id: None,
        body: Some(ProtoAny {
            type_url: TYPE_URL_UPDATE_ACCEPTANCE.to_string(),
            value: acc.encode_to_vec(),
        }),
    };
    let cmd = Command {
        command_type: COMMAND_TYPE_PROTOCOL_MESSAGE,
        attributes: Some(command::Attributes::ProtocolMessageCommandAttributes(
            ProtocolMessageCommandAttributes { message_id: msg_id },
        )),
        ..Default::default()
    };
    (pm, cmd)
}

fn completion_msg_and_cmd(update_id: &str, out_bytes: &[u8]) -> (ProtocolMessage, Command) {
    let msg_id = format!("{update_id}/complete");
    let resp = UpdateResponse {
        meta: Some(UpdateMeta {
            update_id: update_id.to_string(),
            identity: "worker".to_string(),
        }),
        outcome: Some(UpdateOutcome {
            value: Some(outcome::Value::Success(payload_bytes(out_bytes))),
        }),
    };
    let pm = ProtocolMessage {
        id: msg_id.clone(),
        protocol_instance_id: update_id.to_string(),
        sequencing_id: None,
        body: Some(ProtoAny {
            type_url: TYPE_URL_UPDATE_RESPONSE.to_string(),
            value: resp.encode_to_vec(),
        }),
    };
    let cmd = Command {
        command_type: COMMAND_TYPE_PROTOCOL_MESSAGE,
        attributes: Some(command::Attributes::ProtocolMessageCommandAttributes(
            ProtocolMessageCommandAttributes { message_id: msg_id },
        )),
        ..Default::default()
    };
    (pm, cmd)
}

#[tokio::test]
async fn update_with_start_atomic_admission_and_reject_duplicate_on_non_completed_closed_update() {
    use ws_v1::execute_multi_operation_request::{operation::Operation as ReqOp, Operation as ReqItem};
    use ws_v1::execute_multi_operation_response::response::Response as RespVariant;

    let (_dir, _handle, mut cli) = edge("uws_reject_dup_closed", 0x9901).await;

    for (idx, conflict_policy) in [
        WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
        WORKFLOW_ID_CONFLICT_POLICY_FAIL,
    ]
    .into_iter()
    .enumerate()
    {
        let wf_id = format!("uws-wf-{idx}");
        let tq = format!("uws-tq-{idx}");
        let upd_id = format!("uws-upd-{idx}");

        // Start a worker poller BEFORE ExecuteMultiOperation arrives so any non-atomic gap
        // between StartWorkflow and UpdateWorkflow would let the worker lease WFT 1 without
        // the update request message.
        let mut worker_cli = cli.clone();
        let tq_for_poll = tq.clone();
        let poller = tokio::spawn(async move {
            worker_cli
                .poll_workflow_task(PollWorkflowTaskQueueRequest {
                    namespace: NS.to_string(),
                    task_queue: Some(queue(&tq_for_poll)),
                    identity: "pre-polling-worker".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(25)).await;

        let build_multi = |req_id: &str, reuse_policy: i32, wait_stage: i32| {
            let start = StartWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_id: wf_id.clone(),
                workflow_type: Some(WorkflowType {
                    name: "WorkflowWithUpdate".to_string(),
                }),
                task_queue: Some(queue(&tq)),
                request_id: req_id.to_string(),
                workflow_id_reuse_policy: reuse_policy,
                workflow_id_conflict_policy: conflict_policy,
                identity: "client".to_string(),
                ..Default::default()
            };
            let upd = UpdateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: wf_id.clone(),
                    run_id: String::new(),
                }),
                wait_policy: Some(UpdateWaitPolicy {
                    lifecycle_stage: wait_stage,
                }),
                request: Some(UpdateRequest {
                    meta: Some(UpdateMeta {
                        update_id: upd_id.clone(),
                        identity: "client".to_string(),
                    }),
                    input: Some(UpdateInput {
                        name: "update".to_string(),
                        args: Some(payload_bytes(b"\"blocks\"")),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            ws_v1::ExecuteMultiOperationRequest {
                namespace: NS.to_string(),
                operations: vec![
                    ReqItem {
                        operation: Some(ReqOp::StartWorkflow(start)),
                    },
                    ReqItem {
                        operation: Some(ReqOp::UpdateWorkflow(upd)),
                    },
                ],
                ..Default::default()
            }
        };

        let mut caller1 = cli.clone();
        let req1 = build_multi(
            &format!("req1-{idx}"),
            WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
            UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
        );
        let op1_fut = tokio::spawn(async move {
            caller1
                .call_unary::<_, ws_v1::ExecuteMultiOperationResponse>(
                    "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
                    req1,
                )
                .await
        });

        let wft1 = tokio::time::timeout(PROMPT, poller)
            .await
            .expect("poller must receive WFT 1")
            .unwrap();
        assert_eq!(
            wft1.messages.len(),
            1,
            "WFT 1 must atomically carry the UpdateWithStart ProtocolMessage"
        );
        assert_eq!(wft1.messages[0].protocol_instance_id, upd_id);

        // Worker accepts the blocking update and completes the workflow in WFT 1.
        let (acc_pm, acc_cmd) = acceptance_msg_and_cmd(&wft1.messages[0], &upd_id);
        let complete_wf_cmd = Command {
            command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
            attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes {
                    result: Some(payload_bytes(b"\"done\"")),
                },
            )),
            ..Default::default()
        };
        cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            commands: vec![acc_cmd, complete_wf_cmd],
            messages: vec![acc_pm],
            identity: "pre-polling-worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

        let op1_resp = tokio::time::timeout(PROMPT, op1_fut)
            .await
            .unwrap()
            .unwrap()
            .expect("start_op_1 must succeed with stage=ACCEPTED");
        let run_id_1 = match op1_resp.responses[0].response.as_ref().unwrap() {
            RespVariant::StartWorkflow(sr) => {
                assert!(sr.started);
                sr.run_id.clone()
            }
            other => panic!("unexpected op0 response: {other:?}"),
        };
        match op1_resp.responses[1].response.as_ref().unwrap() {
            RespVariant::UpdateWorkflow(ur) => {
                assert_eq!(ur.stage, UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED);
            }
            other => panic!("unexpected op1 response: {other:?}"),
        }

        // Second UpdateWithStart with REJECT_DUPLICATE must NOT attach to the accepted-but-uncompleted
        // update in the closed workflow; it must fail with AlreadyExists + MultiOperationExecutionFailure.
        let op2_err = cli
            .call_unary::<_, ws_v1::ExecuteMultiOperationResponse>(
                "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
                build_multi(
                    &format!("req2-{idx}"),
                    WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
                    UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
                ),
            )
            .await
            .unwrap_err();
        assert_eq!(op2_err.code(), Code::AlreadyExists);
        let rpc_st = tonic_types::Status::decode(op2_err.details()).unwrap();
        let multi_fail = rpc_st
            .details
            .iter()
            .find(|a| a.type_url.ends_with("MultiOperationExecutionFailure"))
            .map(|a| MultiOperationExecutionFailure::decode(a.value.as_slice()).unwrap())
            .expect("must carry MultiOperationExecutionFailure detail");
        assert_eq!(multi_fail.statuses.len(), 2);
        assert_eq!(multi_fail.statuses[0].code, Code::AlreadyExists as i32);
        assert!(
            multi_fail.statuses[0]
                .details
                .iter()
                .any(|d| d.type_url.ends_with("WorkflowExecutionAlreadyStartedFailure")),
            "op0 must carry WorkflowExecutionAlreadyStartedFailure"
        );
        assert_eq!(multi_fail.statuses[1].code, Code::Aborted as i32);

        // With ALLOW_DUPLICATE, a new run is started with a distinct first_execution_run_id.
        let mut caller3 = cli.clone();
        let req3 = build_multi(
            &format!("req3-{idx}"),
            WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
            UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
        );
        let op3_fut = tokio::spawn(async move {
            caller3
                .call_unary::<_, ws_v1::ExecuteMultiOperationResponse>(
                    "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
                    req3,
                )
                .await
        });
        let wft_new = tokio::time::timeout(
            PROMPT,
            cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: NS.to_string(),
                task_queue: Some(queue(&tq)),
                identity: "worker".to_string(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let (acc_pm2, acc_cmd2) = acceptance_msg_and_cmd(&wft_new.messages[0], &upd_id);
        let (comp_pm2, comp_cmd2) = completion_msg_and_cmd(&upd_id, b"\"ok\"");
        cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft_new.task_token,
            commands: vec![acc_cmd2, comp_cmd2],
            messages: vec![acc_pm2, comp_pm2],
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
        let op3_resp = tokio::time::timeout(PROMPT, op3_fut)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match op3_resp.responses[0].response.as_ref().unwrap() {
            RespVariant::StartWorkflow(sr) => {
                assert_ne!(sr.first_execution_run_id, run_id_1);
            }
            other => panic!("unexpected op0 response: {other:?}"),
        }
    }
}

#[tokio::test]
async fn update_workflow_execution_first_execution_run_id_mismatch_matches_temporal_wording() {
    let (_dir, _handle, mut cli) = edge("upd_first_run_mismatch", 0x9902).await;
    let bogus_run = "6ba7b810-9dad-11d1-80b4-00c04fd430c8";

    let make_upd = |wf_id: &str, run_id: &str, first_run_id: &str| UpdateWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: wf_id.to_string(),
            run_id: run_id.to_string(),
        }),
        first_execution_run_id: first_run_id.to_string(),
        wait_policy: Some(UpdateWaitPolicy {
            lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
        }),
        request: Some(UpdateRequest {
            meta: Some(UpdateMeta {
                update_id: "u-check".to_string(),
                identity: "client".to_string(),
            }),
            input: Some(UpdateInput {
                name: "my_update".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    // 1. Missing workflow ID keeps "workflow not found for ID: ..." (both with and without first_execution_run_id).
    for first_rid in ["", bogus_run] {
        let missing_err = cli
            .update_workflow_execution(make_upd("does-not-exist", "", first_rid))
            .await
            .unwrap_err();
        assert_eq!(missing_err.code(), Code::NotFound);
        assert_eq!(
            missing_err.message(),
            "workflow not found for ID: does-not-exist"
        );
    }

    // 2. Start chain 1, close it, then start chain 2 on the same workflow_id.
    let wf_id = "wf-first-run-chain";
    let tq = "wf-first-run-tq";
    let start1 = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "ChainWf".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-chain-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft1.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
            attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes::default(),
            )),
            ..Default::default()
        }],
        identity: "worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let start2 = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "ChainWf".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-chain-2".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(start1.run_id, start2.run_id);

    // Updating with chain 1's first_execution_run_id must fail with "workflow execution not found".
    let mismatch_err = cli
        .update_workflow_execution(make_upd(wf_id, "", &start1.run_id))
        .await
        .unwrap_err();
    assert_eq!(mismatch_err.code(), Code::NotFound);
    assert_eq!(mismatch_err.message(), "workflow execution not found");

    // Updating with chain 2's first_execution_run_id succeeds.
    let ok_resp = cli
        .update_workflow_execution(make_upd(wf_id, "", &start2.run_id))
        .await
        .unwrap();
    assert_eq!(
        ok_resp.stage,
        UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
    );
}

#[tokio::test]
async fn multiple_updates_with_workflow_cancel_and_same_batch_activity_cancel_succeeds() {
    let (_dir, _handle, mut cli) = edge("multi_upd_act_cancel", 0x9903).await;
    let wf_id = "multi-upd-cancel-wf";
    let tq = "multi-upd-cancel-tq";

    let start_resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "MultiUpdCancel".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-multi-upd".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let exec = WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: start_resp.run_id.clone(),
    };

    // Queue workflow cancellation + 2 updates before WFT 1 is polled (matching Go SDK TestMultipleUpdateOrderingCancel).
    cli.call_unary::<_, RequestCancelWorkflowExecutionResponse>(
        "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelWorkflowExecution",
        RequestCancelWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(exec.clone()),
            identity: "canceler".to_string(),
            request_id: "cancel-req-1".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let mut upd_handles = Vec::new();
    for i in 0..2 {
        let mut u_cli = cli.clone();
        let ex = exec.clone();
        let uid = format!("upd-{i}");
        upd_handles.push(tokio::spawn(async move {
            u_cli
                .update_workflow_execution(UpdateWorkflowExecutionRequest {
                    namespace: NS.to_string(),
                    workflow_execution: Some(ex),
                    wait_policy: Some(UpdateWaitPolicy {
                        lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
                    }),
                    request: Some(UpdateRequest {
                        meta: Some(UpdateMeta {
                            update_id: uid,
                            identity: "client".to_string(),
                        }),
                        input: Some(UpdateInput {
                            name: "echo".to_string(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
        }));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let wft1 = tokio::time::timeout(
        PROMPT,
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "go-worker".to_string(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(wft1.messages.len(), 2);
    // History in WFT 1: 1=WorkflowExecutionStarted, 2=WorkflowExecutionCancelRequested,
    // 3=WorkflowTaskScheduled, 4=WorkflowTaskStarted => WFTCompleted=5.
    assert_eq!(wft1.started_event_id, 4);

    // Emit in ONE batch:
    //   Event 6: WorkflowExecutionUpdateAccepted (upd-0)
    //   Event 7: ActivityTaskScheduled (activity_id = "7")
    //   Event 8: ActivityTaskCancelRequested (scheduled_event_id = 7)
    //   Event 9: WorkflowExecutionUpdateCompleted (upd-0)
    //   Event 10: WorkflowExecutionUpdateAccepted (upd-1)
    //   Event 11: ActivityTaskScheduled (activity_id = "11")
    //   Event 12: ActivityTaskCancelRequested (scheduled_event_id = 11)
    //   Event 13: WorkflowExecutionUpdateCompleted (upd-1)
    let (acc0_pm, acc0_cmd) = acceptance_msg_and_cmd(&wft1.messages[0], "upd-0");
    let (comp0_pm, comp0_cmd) = completion_msg_and_cmd("upd-0", b"\"echo-0\"");
    let (acc1_pm, acc1_cmd) = acceptance_msg_and_cmd(&wft1.messages[1], "upd-1");
    let (comp1_pm, comp1_cmd) = completion_msg_and_cmd("upd-1", b"\"echo-1\"");

    let sched_act = |aid: &str| Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: aid.to_string(),
                activity_type: Some(ActivityType {
                    name: "EchoAct".to_string(),
                }),
                task_queue: Some(queue(tq)),
                start_to_close_timeout: Some(ProtoDuration::from_millis(5_000)),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let cancel_act = |sched_eid: i64| Command {
        command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
        attributes: Some(
            command::Attributes::RequestCancelActivityTaskCommandAttributes(
                RequestCancelActivityTaskCommandAttributes {
                    scheduled_event_id: sched_eid,
                },
            ),
        ),
        ..Default::default()
    };

    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft1.task_token,
        commands: vec![
            acc0_cmd,
            sched_act("7"),
            cancel_act(7),
            comp0_cmd,
            acc1_cmd,
            sched_act("11"),
            cancel_act(11),
            comp1_cmd,
        ],
        messages: vec![acc0_pm, comp0_pm, acc1_pm, comp1_pm],
        identity: "go-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .expect("same-batch ScheduleActivityTask + RequestCancelActivityTask after ProtocolMessage must succeed");

    for h in upd_handles {
        let ur = tokio::time::timeout(PROMPT, h).await.unwrap().unwrap().unwrap();
        assert_eq!(ur.stage, UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED);
    }

    let hist = cli
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(exec),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap();
    let canceled_count = hist
        .events
        .iter()
        .filter(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_CANCELED)
        .count();
    assert_eq!(
        canceled_count, 2,
        "both unstarted activities canceled in the batch must emit ActivityTaskCanceled"
    );
}

#[tokio::test]
async fn async_loop_ordering_unsent_admitted_update_blocks_close_with_unhandled_command() {
    let (_dir, _handle, mut cli) = edge("async_loop_unsent_upd", 0x9904).await;
    let wf_id = "async-loop-wf";
    let tq = "async-loop-tq";

    let start_resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "AsyncLoopWf".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-async-loop".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let exec = WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: start_resp.run_id,
    };

    // Worker leases WFT 1 before the update arrives.
    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "py-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(wft1.messages.is_empty());

    // While WFT 1 is leased, client sends UpdateWorkflowExecution.
    let mut u_cli = cli.clone();
    let ex_for_upd = exec.clone();
    let upd_fut = tokio::spawn(async move {
        u_cli
            .update_workflow_execution(UpdateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: Some(ex_for_upd),
                wait_policy: Some(UpdateWaitPolicy {
                    lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
                }),
                request: Some(UpdateRequest {
                    meta: Some(UpdateMeta {
                        update_id: "late-upd".to_string(),
                        identity: "client".to_string(),
                    }),
                    input: Some(UpdateInput {
                        name: "finish_item".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Worker tries to close the workflow on WFT 1 without having seen `late-upd`:
    // server must refuse with UnhandledCommand and schedule WFT 2 carrying `late-upd`.
    let bounce_err = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                    CompleteWorkflowExecutionCommandAttributes::default(),
                )),
                ..Default::default()
            }],
            identity: "py-worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bounce_err.code(), Code::InvalidArgument);
    assert!(
        bounce_err.message().contains("UnhandledCommand"),
        "expected UnhandledCommand, got: {}",
        bounce_err.message()
    );

    let wft2 = tokio::time::timeout(
        PROMPT,
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "py-worker".to_string(),
            ..Default::default()
        }),
    )
    .await
    .expect("WFT 2 must be dispatched immediately after UnhandledCommand")
    .unwrap();
    assert_eq!(wft2.messages.len(), 1);
    assert_eq!(wft2.messages[0].protocol_instance_id, "late-upd");

    let (acc_pm, acc_cmd) = acceptance_msg_and_cmd(&wft2.messages[0], "late-upd");
    let (comp_pm, comp_cmd) = completion_msg_and_cmd("late-upd", b"\"handled\"");
    let close_cmd = Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes {
                result: Some(payload_bytes(b"\"all-done\"")),
            },
        )),
        ..Default::default()
    };
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft2.task_token,
        commands: vec![acc_cmd, comp_cmd, close_cmd],
        messages: vec![acc_pm, comp_pm],
        identity: "py-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let upd_resp = tokio::time::timeout(PROMPT, upd_fut)
        .await
        .unwrap()
        .unwrap()
        .expect("late update must complete instead of aborting on workflow close");
    assert_eq!(
        upd_resp.stage,
        UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
    );
}

#[tokio::test]
async fn close_event_history_filter_preserves_continue_as_new_input() {
    let (_dir, _handle, mut cli) = edge("can_close_event_input", 0x9905).await;
    let wf_id = "can-not-following-wf";
    let tq = "can-not-following-tq";

    let start_resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "LoopWf".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-can-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let run1 = WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: start_resp.run_id.clone(),
    };

    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "go-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft1.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
            attributes: Some(
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    ContinueAsNewWorkflowExecutionCommandAttributes {
                        workflow_type: Some(WorkflowType {
                            name: "LoopWf".to_string(),
                        }),
                        task_queue: Some(queue(tq)),
                        input: Some(payload_bytes(b"0")),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
        identity: "go-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Go SDK GetWithOptions(DisableFollowingRuns: true) fetches HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT.
    let close_hist = cli
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(run1),
            history_event_filter_type: HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
            wait_new_event: true,
            skip_archival: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap();
    assert_eq!(close_hist.events.len(), 1);
    let can_attrs = match close_hist.events[0].attributes.as_ref().unwrap() {
        history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a) => a,
        other => panic!("expected ContinuedAsNew close event, got {other:?}"),
    };
    assert!(!can_attrs.new_execution_run_id.is_empty());
    assert_ne!(can_attrs.new_execution_run_id, start_resp.run_id);
    let can_input = can_attrs
        .input
        .as_ref()
        .expect("CLOSE_EVENT ContinuedAsNew must preserve input payloads");
    assert_eq!(can_input.payloads.len(), 1);
    assert_eq!(can_input.payloads[0].data, b"0");
}

#[tokio::test]
async fn continue_as_new_enforces_min_backoff_so_query_of_closed_can_run_dispatches_query_only() {
    let (_dir, _handle, mut cli) = edge("can_min_backoff_query", 0x9906).await;
    let wf_id = "can-closed-query-wf";
    let tq = "can-closed-query-tq";

    let start_resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "CanMetricsWf".to_string(),
            }),
            task_queue: Some(queue(tq)),
            request_id: "start-can-metrics".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let run1 = WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: start_resp.run_id.clone(),
    };

    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "rust-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft1.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
            attributes: Some(
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    ContinueAsNewWorkflowExecutionCommandAttributes {
                        workflow_type: Some(WorkflowType {
                            name: "CanMetricsWf".to_string(),
                        }),
                        task_queue: Some(queue(tq)),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
        identity: "rust-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Inspect run2's Started event: ContinueAsNewMinBackoff must enforce ~1s first_workflow_task_backoff.
    let run2_hist = cli
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: wf_id.to_string(),
                run_id: String::new(),
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap();
    let started_backoff_ms = match run2_hist.events[0].attributes.as_ref().unwrap() {
        history_event::Attributes::WorkflowExecutionStartedEventAttributes(a) => a
            .first_workflow_task_backoff
            .map(|d| d.to_millis())
            .unwrap_or(0),
        other => panic!("expected Started event, got {other:?}"),
    };
    assert!(
        started_backoff_ms > 0 && started_backoff_ms <= 1_000,
        "ContinueAsNewMinBackoff must set positive <=1s backoff on rapid CAN, got {started_backoff_ms}ms"
    );

    // Issue QueryWorkflow targeting the closed ContinuedAsNew run_id_1 while run_id_2 is in its 1s backoff.
    let mut q_cli = cli.clone();
    let run1_for_q = run1.clone();
    let query_fut = tokio::spawn(async move {
        q_cli
            .call_unary::<_, QueryWorkflowResponse>(
                "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow",
                QueryWorkflowRequest {
                    namespace: NS.to_string(),
                    execution: Some(run1_for_q),
                    query: Some(WorkflowQuery {
                        query_type: "some_query".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Polling the task queue must serve the read-only query task for run_id_1 (NOT run_id_2's live WFT!).
    let polled = tokio::time::timeout(
        PROMPT,
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(tq)),
            identity: "rust-worker".to_string(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        polled.workflow_execution.as_ref().unwrap().run_id,
        run1.run_id,
        "poller must receive query replay task for closed ContinuedAsNew run1, not run2's delayed WFT"
    );
    assert!(polled.query.is_some(), "polled task must be a legacy query replay task");
    assert_eq!(
        polled.history.as_ref().unwrap().events.last().unwrap().event_type,
        EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
    );

    let mut query_results = HashMap::new();
    query_results.insert(
        "q0".to_string(),
        WorkflowQueryResult {
            result_type: QUERY_RESULT_TYPE_ANSWERED,
            answer: Some(payload_bytes(b"\"hi\"")),
            ..Default::default()
        },
    );
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: polled.task_token,
        query_results,
        identity: "rust-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let q_resp = tokio::time::timeout(PROMPT, query_fut)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        q_resp.query_result.unwrap().payloads[0].data,
        b"\"hi\""
    );
}
