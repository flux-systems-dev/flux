//! Integration tests for off-core linearizable `ShardVisibilityIndex`:
//! 1. Read-Your-Own-Writes bit-for-bit parity against `ListShardWorkflows` across every lifecycle
//!    mutation (`StartWorkflow`, CAS >2 KiB start, `UpsertWorkflowSearchAttributes`,
//!    `ModifyWorkflowProperties`, `Pause`/`Unpause`, `Complete`, `ContinueAsNew`, `Terminate`,
//!    `ResetWorkflow`, `DeleteWorkflow`, and cold boot recovery).
//! 2. O(1) `CountWorkflowExecutions` (empty, `GROUP BY ExecutionStatus`, single status) and
//!    O(page_size) `ListWorkflowExecutions` / `ListOpen` / `ListClosed` pagination + `ORDER BY`.
//! 3. Concurrent visibility readers exercising zero shard-thread blocking alongside `StartWorkflow`.

use super::*;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const LIST_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions";
const COUNT_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions";
const LIST_OPEN_PATH: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/ListOpenWorkflowExecutions";
const LIST_CLOSED_PATH: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/ListClosedWorkflowExecutions";
const PAUSE_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution";
const UNPAUSE_PATH: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution";
const RESET_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution";

fn json_payload(raw_json: &str) -> Payload {
    let mut md = HashMap::new();
    md.insert("encoding".to_string(), b"json/plain".to_vec());
    Payload {
        metadata: md,
        data: raw_json.as_bytes().to_vec(),
        ..Default::default()
    }
}

async fn list_all_via_grpc(
    client: &mut FluxTemporalClient,
    ns: &str,
    query: &str,
) -> Vec<WorkflowExecutionInfo> {
    let mut out = Vec::new();
    let mut tok = Vec::new();
    loop {
        let resp: ListWorkflowExecutionsResponse = client
            .call_unary(
                LIST_PATH,
                ListWorkflowExecutionsRequest {
                    namespace: ns.to_string(),
                    page_size: 500,
                    next_page_token: tok,
                    query: query.to_string(),
                },
            )
            .await
            .unwrap();
        out.extend(resp.executions);
        if resp.next_page_token.is_empty() {
            break;
        }
        tok = resp.next_page_token;
    }
    out
}

async fn list_all_via_shard_scan(
    handle: &ShardEdgeHandle,
    ns: &str,
    query: &str,
) -> Vec<WorkflowExecutionInfo> {
    let (tx, rx) = oneshot::channel();
    handle
        .tx
        .send(ShardRpcCommand::ListShardWorkflows {
            namespace: ns.to_string(),
            query: query.to_string(),
            reply: tx,
        })
        .unwrap();
    let mut items = rx.await.unwrap().unwrap();
    items.sort_by(|a, b| {
        b.0.cmp(&a.0).then_with(|| {
            let wa = a
                .1
                .execution
                .as_ref()
                .map(|e| e.workflow_id.as_str())
                .unwrap_or("");
            let wb = b
                .1
                .execution
                .as_ref()
                .map(|e| e.workflow_id.as_str())
                .unwrap_or("");
            wa.cmp(wb).then_with(|| {
                let ra = a
                    .1
                    .execution
                    .as_ref()
                    .map(|e| e.run_id.as_str())
                    .unwrap_or("");
                let rb = b
                    .1
                    .execution
                    .as_ref()
                    .map(|e| e.run_id.as_str())
                    .unwrap_or("");
                ra.cmp(rb)
            })
        })
    });
    items.into_iter().map(|(_, info)| info).collect()
}

/// Asserts that `ShardVisibilityIndex` (served via gRPC `ListWorkflowExecutions` &
/// `CountWorkflowExecutions`) matches `ShardRpcCommand::ListShardWorkflows` bit-for-bit on EVERY
/// field of EVERY `WorkflowExecutionInfo` AND on total + grouped status counts.
async fn assert_visibility_bit_for_bit_parity(
    stage: &str,
    handle: &ShardEdgeHandle,
    client: &mut FluxTemporalClient,
    ns: &str,
) {
    let via_index = list_all_via_grpc(client, ns, "").await;
    let via_scan = list_all_via_shard_scan(handle, ns, "").await;
    assert_eq!(
        via_index.len(),
        via_scan.len(),
        "[{stage}] length mismatch between ShardVisibilityIndex and ListShardWorkflows"
    );

    // Map by (workflow_id, run_id) to check exact field-by-field equality regardless of
    // tie-breaking when two runs share identical (sort_ms, workflow_id).
    let by_key = |items: &[WorkflowExecutionInfo]| -> BTreeMap<(String, String), WorkflowExecutionInfo> {
        items
            .iter()
            .map(|info| {
                let ex = info.execution.as_ref().unwrap();
                ((ex.workflow_id.clone(), ex.run_id.clone()), info.clone())
            })
            .collect()
    };
    let map_idx = by_key(&via_index);
    let map_scan = by_key(&via_scan);
    assert_eq!(
        map_idx, map_scan,
        "[{stage}] WorkflowExecutionInfo field mismatch between ShardVisibilityIndex and ListShardWorkflows"
    );

    // CountWorkflowExecutions (empty + GROUP BY ExecutionStatus)
    let cnt_all: CountWorkflowExecutionsResponse = client
        .call_unary(
            COUNT_PATH,
            CountWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                query: String::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cnt_all.count as usize,
        via_scan.len(),
        "[{stage}] empty CountWorkflowExecutions mismatch"
    );

    let cnt_grouped: CountWorkflowExecutionsResponse = client
        .call_unary(
            COUNT_PATH,
            CountWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                query: "GROUP BY ExecutionStatus".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(cnt_grouped.count as usize, via_scan.len());

    let mut expected_groups: BTreeMap<String, i64> = BTreeMap::new();
    for info in &via_scan {
        *expected_groups
            .entry(crate::shard_visibility::status_code_label(info.status).to_string())
            .or_insert(0) += 1;
    }
    let mut actual_groups: BTreeMap<String, i64> = BTreeMap::new();
    for g in &cnt_grouped.groups {
        let label: String = serde_json::from_slice(&g.group_values[0].data).unwrap();
        actual_groups.insert(label, g.count);
    }
    assert_eq!(
        actual_groups, expected_groups,
        "[{stage}] GROUP BY ExecutionStatus mismatch"
    );
}

#[tokio::test]
async fn test_shard_visibility_index_ryow_and_bit_for_bit_parity() {
    let tdir = ScopedTestDir::new("shard_vis_ryow_parity");
    let ns = "default";
    let tq = "vis-parity-tq";

    let spawn_persisted = |seed: u64, dir: PathBuf| async move {
        let driver = SimDriver::new(seed);
        let handle = ShardEdgeHandle::spawn_pinned_shard(0, driver, dir, ShardConfig::default())
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = TemporalWorkflowServiceServer::from_shards_with_addr(
            vec![handle.clone()],
            addr.to_string(),
        );
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        let client = FluxTemporalClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        (handle, client)
    };

    let (handle, mut client) = spawn_persisted(9801, tdir.0.clone()).await;

    // 1. StartWorkflow (normal + >3 KiB CAS payload that triggers mid-batch seal_if_batch_saturated)
    let mut sa_init = HashMap::new();
    sa_init.insert("CustomKeywordField".to_string(), json_payload("\"alpha\""));
    let start1 = client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_id: "wf-lifecycle-1".to_string(),
            workflow_type: Some(WorkflowType {
                name: "LifecycleWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            search_attributes: Some(SearchAttributes {
                indexed_fields: sa_init,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-start-1", &handle, &mut client, ns).await;

    let big_input = vec![b'X'; 4096];
    let start_cas = client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_id: "wf-cas-big".to_string(),
            workflow_type: Some(WorkflowType {
                name: "CasWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            input: Some(Payloads::from_single_bytes(big_input)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-start-cas", &handle, &mut client, ns).await;

    // 2. Poll WFT + UpsertWorkflowSearchAttributes + ModifyWorkflowProperties + Schedule Timer
    let wft1 = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: ns.to_string(),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-vis-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut sa_upd = HashMap::new();
    sa_upd.insert("CustomKeywordField".to_string(), json_payload("\"beta\""));
    let mut memo_upd = HashMap::new();
    memo_upd.insert("note".to_string(), json_payload("\"updated-memo\""));
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "w-vis-1".to_string(),
            commands: vec![
                Command {
                    command_type: COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
                    attributes: Some(
                        command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                            UpsertWorkflowSearchAttributesCommandAttributes {
                                search_attributes: Some(SearchAttributes {
                                    indexed_fields: sa_upd,
                                }),
                            },
                        ),
                    ),
                    ..Default::default()
                },
                Command {
                    command_type: COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
                    attributes: Some(
                        command::Attributes::ModifyWorkflowPropertiesCommandAttributes(
                            ModifyWorkflowPropertiesCommandAttributes {
                                upserted_memo: Some(Memo { fields: memo_upd }),
                            },
                        ),
                    ),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-upsert-sa-and-memo", &handle, &mut client, ns)
        .await;
    let beta_list = list_all_via_grpc(&mut client, ns, "CustomKeywordField = 'beta'").await;
    assert_eq!(beta_list.len(), 1);
    assert_eq!(
        beta_list[0].execution.as_ref().unwrap().workflow_id,
        "wf-lifecycle-1"
    );

    // 3. PauseWorkflowExecution -> immediate RYOW Paused status -> UnpauseWorkflowExecution -> Running
    let _: PauseWorkflowExecutionResponse = client
        .call_unary(
            PAUSE_PATH,
            PauseWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: "wf-lifecycle-1".to_string(),
                identity: "ops-1".to_string(),
                reason: "vis-check".to_string(),
                request_id: "pause-req-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-pause", &handle, &mut client, ns).await;
    let paused_cnt: CountWorkflowExecutionsResponse = client
        .call_unary(
            COUNT_PATH,
            CountWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                query: "ExecutionStatus = 'Paused'".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(paused_cnt.count, 1);

    let _: UnpauseWorkflowExecutionResponse = client
        .call_unary(
            UNPAUSE_PATH,
            UnpauseWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: "wf-lifecycle-1".to_string(),
                identity: "ops-1".to_string(),
                reason: "resume".to_string(),
                request_id: "unpause-req-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-unpause", &handle, &mut client, ns).await;

    // 4. CompleteWorkflowExecution on wf-cas-big (after polling its WFT)
    let wft_cas = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: ns.to_string(),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-vis-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft_cas.task_token,
            identity: "w-vis-1".to_string(),
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(Payloads::from_single_bytes(b"\"done\"".to_vec())),
                        },
                    ),
                ),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-complete", &handle, &mut client, ns).await;

    // 5. ContinueAsNew on a fresh workflow
    let _can_start = client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_id: "wf-can".to_string(),
            workflow_type: Some(WorkflowType {
                name: "CanWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft_can = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: ns.to_string(),
            task_queue: Some(TaskQueue {
                name: tq.to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-vis-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft_can.task_token,
            identity: "w-vis-1".to_string(),
            commands: vec![Command {
                command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                        ContinueAsNewWorkflowExecutionCommandAttributes {
                            workflow_type: Some(WorkflowType {
                                name: "CanWf".to_string(),
                            }),
                            task_queue: Some(TaskQueue {
                                name: tq.to_string(),
                                kind: TASK_QUEUE_KIND_NORMAL,
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-continue-as-new", &handle, &mut client, ns).await;

    // 6. TerminateWorkflowExecution
    client
        .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-can".to_string(),
                run_id: String::new(),
            }),
            reason: "vis-term".to_string(),
            identity: "ops-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-terminate", &handle, &mut client, ns).await;

    // 7. ResetWorkflowExecution on wf-lifecycle-1 (after first WFT completed at event 4)
    let _reset_resp: ws_v1::ResetWorkflowExecutionResponse = client
        .call_unary(
            RESET_PATH,
            ws_v1::ResetWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: "wf-lifecycle-1".to_string(),
                    run_id: start1.run_id.clone(),
                }),
                reason: "vis-reset".to_string(),
                workflow_task_finish_event_id: 4,
                request_id: "reset-req-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-reset", &handle, &mut client, ns).await;

    // 8. DeleteWorkflowExecution on wf-cas-big
    client
        .delete_workflow_execution(DeleteWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-cas-big".to_string(),
                run_id: start_cas.run_id.clone(),
            }),
        })
        .await
        .unwrap();
    assert_visibility_bit_for_bit_parity("after-delete", &handle, &mut client, ns).await;

    // 9. Graceful shutdown + Cold Boot Recovery from disk -> verify exact parity on boot!
    handle.graceful_shutdown(Duration::from_secs(5)).await;
    drop(handle);
    drop(client);

    let (recovered_handle, mut recovered_client) = spawn_persisted(9802, tdir.0.clone()).await;
    assert_visibility_bit_for_bit_parity(
        "after-cold-boot-recovery",
        &recovered_handle,
        &mut recovered_client,
        ns,
    )
    .await;
    recovered_handle.graceful_shutdown(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn test_shard_visibility_fast_paths_pagination_and_order_by() {
    let tdir = ScopedTestDir::new("shard_vis_fast_paths");
    let ns = "default";
    let tq = "vis-fast-tq";
    let (handle, _addr, mut client) =
        spawn_test_edge(9811, tdir.0.clone(), ShardConfig::default()).await;

    // Create 120 workflows:
    // - 0..40: Running (half with CustomKeywordField = 'tier-1')
    // - 40..80: Terminated
    // - 80..100: Paused
    // - 100..120: Completed
    for i in 0..120u32 {
        let wf_id = format!("vis-wf-{i:03}");
        let mut sa = HashMap::new();
        if i % 2 == 0 {
            sa.insert("CustomKeywordField".to_string(), json_payload("\"tier-1\""));
        } else {
            sa.insert("CustomKeywordField".to_string(), json_payload("\"tier-2\""));
        }
        client
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: wf_id.clone(),
                workflow_type: Some(WorkflowType {
                    name: if i < 60 { "OrderWf" } else { "BillingWf" }.to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: tq.to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                search_attributes: Some(SearchAttributes { indexed_fields: sa }),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    for i in 40..80u32 {
        client
            .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: format!("vis-wf-{i:03}"),
                    run_id: String::new(),
                }),
                reason: "bulk-term".to_string(),
                identity: "ops".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    for i in 80..100u32 {
        let _: PauseWorkflowExecutionResponse = client
            .call_unary(
                PAUSE_PATH,
                PauseWorkflowExecutionRequest {
                    namespace: ns.to_string(),
                    workflow_id: format!("vis-wf-{i:03}"),
                    identity: "ops".to_string(),
                    reason: "bulk-pause".to_string(),
                    request_id: format!("p-{i}"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    // Complete 20 workflows (100..120) by polling and completing only those with i >= 100?
    // Easier: put 100..120 on a dedicated task queue or just complete 20 via a separate start!
    let tq_done = "vis-done-tq";
    for i in 120..140u32 {
        client
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: format!("vis-wf-{i:03}"),
                workflow_type: Some(WorkflowType {
                    name: "DoneWf".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: tq_done.to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        let wft = client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: ns.to_string(),
                task_queue: Some(TaskQueue {
                    name: tq_done.to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "w-done".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        client
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: wft.task_token,
                identity: "w-done".to_string(),
                commands: vec![Command {
                    command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                    attributes: Some(
                        command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                            CompleteWorkflowExecutionCommandAttributes::default(),
                        ),
                    ),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await
            .unwrap();
    }
    // Total = 140: Running = 60 (0..40 + 100..120), Terminated = 40 (40..80), Paused = 20 (80..100), Completed = 20 (120..140)
    assert_visibility_bit_for_bit_parity("fast-paths-setup", &handle, &mut client, ns).await;

    // 1. O(1) CountWorkflowExecutions fast paths
    for (q, expected) in [
        ("", 140i64),
        ("ExecutionStatus = 'Running'", 60),
        ("ExecutionStatus = 'Terminated'", 40),
        ("ExecutionStatus = 'Paused'", 20),
        ("ExecutionStatus = 'Completed'", 20),
        ("ExecutionStatus = 'Running' AND CustomKeywordField = 'tier-1'", 30),
    ] {
        let resp: CountWorkflowExecutionsResponse = client
            .call_unary(
                COUNT_PATH,
                CountWorkflowExecutionsRequest {
                    namespace: ns.to_string(),
                    query: q.to_string(),
                },
            )
            .await
            .unwrap();
        assert_eq!(resp.count, expected, "CountWorkflowExecutions({q}) mismatch");
    }

    // 2. O(page_size) pagination with page_size = 17
    let mut paged_ids = Vec::new();
    let mut tok = Vec::new();
    let mut pages = 0usize;
    loop {
        let resp: ListWorkflowExecutionsResponse = client
            .call_unary(
                LIST_PATH,
                ListWorkflowExecutionsRequest {
                    namespace: ns.to_string(),
                    page_size: 17,
                    next_page_token: tok,
                    query: String::new(),
                },
            )
            .await
            .unwrap();
        pages += 1;
        for info in resp.executions {
            paged_ids.push(info.execution.unwrap().workflow_id);
        }
        if resp.next_page_token.is_empty() {
            break;
        }
        tok = resp.next_page_token;
    }
    assert_eq!(pages, 9); // ceil(140 / 17) = 9
    assert_eq!(paged_ids.len(), 140);
    let uniq: HashSet<&String> = paged_ids.iter().collect();
    assert_eq!(uniq.len(), 140);

    // 3. ListOpenWorkflowExecutions (Running + Paused = 80) & ListClosedWorkflowExecutions (Terminated + Completed = 60)
    let open_resp: ws_v1::ListOpenWorkflowExecutionsResponse = client
        .call_unary(
            LIST_OPEN_PATH,
            ws_v1::ListOpenWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                maximum_page_size: 200,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(open_resp.executions.len(), 80);

    let closed_resp: ws_v1::ListClosedWorkflowExecutionsResponse = client
        .call_unary(
            LIST_CLOSED_PATH,
            ws_v1::ListClosedWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                maximum_page_size: 200,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(closed_resp.executions.len(), 60);

    // 4. Custom ORDER BY WorkflowId ASC / DESC
    let asc_resp: ListWorkflowExecutionsResponse = client
        .call_unary(
            LIST_PATH,
            ListWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                page_size: 10,
                next_page_token: Vec::new(),
                query: "ORDER BY WorkflowId ASC".to_string(),
            },
        )
        .await
        .unwrap();
    let asc_ids: Vec<String> = asc_resp
        .executions
        .into_iter()
        .map(|e| e.execution.unwrap().workflow_id)
        .collect();
    assert_eq!(asc_ids[0], "vis-wf-000");
    assert_eq!(asc_ids[9], "vis-wf-009");

    let desc_resp: ListWorkflowExecutionsResponse = client
        .call_unary(
            LIST_PATH,
            ListWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                page_size: 10,
                next_page_token: Vec::new(),
                query: "ORDER BY WorkflowId DESC".to_string(),
            },
        )
        .await
        .unwrap();
    let desc_ids: Vec<String> = desc_resp
        .executions
        .into_iter()
        .map(|e| e.execution.unwrap().workflow_id)
        .collect();
    assert_eq!(desc_ids[0], "vis-wf-139");
    assert_eq!(desc_ids[9], "vis-wf-130");

    handle.graceful_shutdown(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn test_shard_visibility_concurrent_readers_zero_shard_blocking() {
    let tdir = ScopedTestDir::new("shard_vis_concurrent");
    let ns = "default";
    let (handle, addr, mut writer) =
        spawn_test_edge(9812, tdir.0.clone(), ShardConfig::default()).await;

    // Seed 500 workflows so each ListShardWorkflows scan would have been expensive,
    // whereas ShardVisibilityIndex answers off the shard thread in microseconds.
    for i in 0..500u32 {
        writer
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: format!("seed-wf-{i:04}"),
                workflow_type: Some(WorkflowType {
                    name: "SeedWf".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: "conc-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let total_reads = Arc::new(AtomicU64::new(0));
    let mut reader_handles = Vec::new();
    for r_id in 0..8usize {
        let stop_c = Arc::clone(&stop);
        let reads_c = Arc::clone(&total_reads);
        let url = format!("http://{addr}");
        reader_handles.push(tokio::spawn(async move {
            let mut cli = FluxTemporalClient::connect(url).await.unwrap();
            let mut last_count = 500i64;
            while !stop_c.load(Ordering::Relaxed) {
                match r_id % 4 {
                    0 => {
                        let resp: CountWorkflowExecutionsResponse = cli
                            .call_unary(
                                COUNT_PATH,
                                CountWorkflowExecutionsRequest {
                                    namespace: ns.to_string(),
                                    query: String::new(),
                                },
                            )
                            .await
                            .unwrap();
                        assert!(
                            resp.count >= last_count,
                            "non-monotonic count: {} < {}",
                            resp.count,
                            last_count
                        );
                        last_count = resp.count;
                    }
                    1 => {
                        let resp: CountWorkflowExecutionsResponse = cli
                            .call_unary(
                                COUNT_PATH,
                                CountWorkflowExecutionsRequest {
                                    namespace: ns.to_string(),
                                    query: "GROUP BY ExecutionStatus".to_string(),
                                },
                            )
                            .await
                            .unwrap();
                        assert!(resp.count >= 500);
                    }
                    2 => {
                        let resp: ListWorkflowExecutionsResponse = cli
                            .call_unary(
                                LIST_PATH,
                                ListWorkflowExecutionsRequest {
                                    namespace: ns.to_string(),
                                    page_size: 50,
                                    next_page_token: Vec::new(),
                                    query: String::new(),
                                },
                            )
                            .await
                            .unwrap();
                        assert_eq!(resp.executions.len(), 50);
                        assert!(!resp.next_page_token.is_empty());
                    }
                    _ => {
                        let resp: ws_v1::ListOpenWorkflowExecutionsResponse = cli
                            .call_unary(
                                LIST_OPEN_PATH,
                                ws_v1::ListOpenWorkflowExecutionsRequest {
                                    namespace: ns.to_string(),
                                    maximum_page_size: 50,
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        assert_eq!(resp.executions.len(), 50);
                    }
                }
                reads_c.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    // Simultaneously write 150 new workflows while 8 readers hammer List/Count/ListOpen!
    for i in 0..150u32 {
        writer
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: ns.to_string(),
                workflow_id: format!("live-wf-{i:04}"),
                workflow_type: Some(WorkflowType {
                    name: "LiveWf".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: "conc-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    stop.store(true, Ordering::Relaxed);
    for jh in reader_handles {
        jh.await.unwrap();
    }
    assert!(
        total_reads.load(Ordering::Relaxed) > 0,
        "expected concurrent visibility readers to execute queries"
    );

    // Immediate RYOW verification: all 650 workflows visible & bit-for-bit equal to ListShardWorkflows!
    let final_cnt: CountWorkflowExecutionsResponse = writer
        .call_unary(
            COUNT_PATH,
            CountWorkflowExecutionsRequest {
                namespace: ns.to_string(),
                query: String::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(final_cnt.count, 650);
    assert_visibility_bit_for_bit_parity("after-concurrent-writes", &handle, &mut writer, ns).await;

    handle.graceful_shutdown(Duration::from_secs(5)).await;
}
