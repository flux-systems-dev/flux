//! Many schedules due at the same instant. Their starts are dispatched concurrently, so the
//! property that matters most is the one concurrency could break: every schedule starts its
//! workflow exactly once.

use super::*;
use crate::schedules::{CreateScheduleInput, ScheduleEngine};
use crate::visibility::VisibilityEngine;

const NS: &str = "default";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedules_due_together_each_start_exactly_once() {
    // More than two dispatch batches, so the burst is worked off across batches too.
    const SCHEDULES: usize = 600;
    let tdir = ScopedTestDir::new("sched_burst_exactly_once");
    let (handle, addr, mut client) =
        spawn_test_edge(9431, tdir.0.clone(), ShardConfig::default()).await;
    let store_dir = tdir.0.join("schedule_store");
    std::fs::create_dir_all(&store_dir).unwrap();
    let engine = ScheduleEngine::open(
        Some(store_dir),
        Vec::new(),
        addr.to_string(),
        None,
        VisibilityEngine::open(None),
    );

    // One action each: a schedule that started twice would show it, and none starts again
    // while the others are being checked.
    for i in 0..SCHEDULES {
        engine
            .create(CreateScheduleInput {
                schedule_id: format!("burst-{i}"),
                namespace: NS.to_string(),
                workflow_type: "Burst".to_string(),
                task_queue: "q-burst".to_string(),
                spec_kind: "interval".to_string(),
                spec_expr: "every 2s".to_string(),
                workflow_id_prefix: format!("burst-{i}"),
                limited_actions: true,
                remaining_actions: 1,
                ..Default::default()
            })
            .unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let started = engine
            .list(Some(NS))
            .iter()
            .filter(|s| s.total_runs >= 1)
            .count();
        if started == SCHEDULES {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "only {started} of {SCHEDULES} schedules had started their workflow"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for item in engine.list(Some(NS)) {
        assert_eq!(item.total_runs, 1, "{}", item.schedule_id);
        assert_eq!(item.remaining_actions, 0, "{}", item.schedule_id);
        assert_eq!(item.recent_runs.len(), 1, "{}", item.schedule_id);
        let run = &item.recent_runs[0];
        assert!(
            run.workflow_id.starts_with(&format!("{}-", item.schedule_id)),
            "{} started {}",
            item.schedule_id,
            run.workflow_id
        );
    }

    // Every recorded run is a real workflow, no two schedules share one, and the shard holds
    // no workflow beyond those: a second start of the same action would be an extra root.
    let mut workflow_ids = HashSet::new();
    for item in engine.list(Some(NS)) {
        let run = &item.recent_runs[0];
        assert!(workflow_ids.insert(run.workflow_id.clone()), "{} was recorded twice", run.workflow_id);
        client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: run.workflow_id.clone(),
                    run_id: run.run_id.clone(),
                }),
            })
            .await
            .unwrap();
    }
    assert_eq!(workflow_ids.len(), SCHEDULES);
    assert_eq!(handle.inspect_shard(false, 0).await.unwrap().meta_roots, SCHEDULES);
}
