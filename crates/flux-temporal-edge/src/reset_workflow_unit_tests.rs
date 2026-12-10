//! Unit tests for the parts of a reset that need no shard: choosing the reset point and the
//! journal encoding of the reset state.

use super::*;
use EventType as T;

fn history(types: &[EventType]) -> Vec<HistoryEvent> {
    types
        .iter()
        .enumerate()
        .map(|(idx, ty)| HistoryEvent {
            event_id: idx as i64 + 1,
            event_type: *ty as i32,
            ..Default::default()
        })
        .collect()
}

fn carried_ids(cut: &ResetCut) -> Vec<i64> {
    cut.carried_events.iter().map(|e| e.event_id).collect()
}

/// One activity, then complete: the history of the differential reset scenario, with the step
/// that produces each event as the synthesizer reports it.
fn two_task_history() -> (Vec<HistoryEvent>, Vec<u32>) {
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::ActivityTaskScheduled,
        T::ActivityTaskStarted,
        T::ActivityTaskCompleted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::WorkflowExecutionCompleted,
    ]);
    (events, vec![0, 1, 1, 1, 1, 2, 2, 3, 3, 3, 3])
}

#[test]
fn a_reset_lands_on_a_workflow_task_and_carries_its_events() {
    let (events, seqs) = two_task_history();
    // (finish event id, steps copied, carried event ids, task had started)
    let accepted: [(i64, u32, &[i64], bool); 4] = [
        (3, 1, &[2], false),
        (4, 1, &[2, 3], true),
        (9, 3, &[8], false),
        (10, 3, &[8, 9], true),
    ];
    for (finish_id, prefix_len, carried, task_started) in accepted {
        let cut = select_reset_cut(&events, &seqs, finish_id).unwrap();
        assert_eq!(cut.prefix_len, prefix_len, "finish id {finish_id}");
        assert_eq!(carried_ids(&cut), carried, "finish id {finish_id}");
        assert_eq!(cut.task_started, task_started, "finish id {finish_id}");
    }
}

#[test]
fn a_reset_is_refused_with_temporals_message_for_each_rule() {
    let (events, seqs) = two_task_history();
    let range = "Workflow task finish ID must be > 1 && <= workflow last event ID.".to_string();
    let boundary = |id: i64| {
        format!("StateRebuilder unable to Rebuild mutable state to event ID: {id}, version: 0, this event must be at the boundary")
    };
    let no_task = |id: i64| {
        format!("Can only reset workflow to event ID in range [WorkflowTaskScheduled +1, WorkflowTaskStarted + 1]: {id}")
    };
    let refused = [
        (i64::MIN, range.clone()),
        (0, range.clone()),
        (1, range.clone()),
        (2, boundary(1)),
        (5, boundary(4)),
        (6, no_task(6)),
        (7, boundary(6)),
        (8, boundary(7)),
        (11, boundary(10)),
        (12, range.clone()),
        (i64::MAX, range),
    ];
    for (finish_id, message) in refused {
        let err = select_reset_cut(&events, &seqs, finish_id).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "finish id {finish_id}");
        assert_eq!(err.message(), message, "finish id {finish_id}");
    }
}

#[test]
fn a_task_that_is_out_with_a_worker_can_be_reset() {
    // A running workflow whose first task a worker holds: the history ends with the started task.
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
    ]);
    let cut = select_reset_cut(&events, &[0, 1, 1], 3).unwrap();
    assert_eq!(cut.prefix_len, 1);
    assert_eq!(carried_ids(&cut), [2]);
    assert!(!cut.task_started);
    // The last event id is the upper bound, so the started task itself cannot be named.
    assert!(select_reset_cut(&events, &[0, 1, 1], 4).is_err());
}

#[test]
fn failed_attempts_before_the_reset_point_are_carried_with_it() {
    // A workflow task that failed once and then completed, all produced at one command step.
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskFailed,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::WorkflowExecutionCompleted,
    ]);
    let seqs = [0, 1, 1, 1, 1, 1, 1, 1];
    // Reset to the completed task keeps the failed attempt in front of it.
    let cut = select_reset_cut(&events, &seqs, 7).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (1, true));
    assert_eq!(carried_ids(&cut), [2, 3, 4, 5, 6]);
    // Reset to the failed task replaces its failure with the reset.
    let cut = select_reset_cut(&events, &seqs, 4).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (1, true));
    assert_eq!(carried_ids(&cut), [2, 3]);
}

#[test]
fn a_scheduled_event_written_before_the_next_step_is_carried_with_the_task() {
    // Temporal writes WorkflowTaskScheduled in the batch of the event that scheduled it, so the
    // synthesizer writes it before the step that follows that event (here the completion that
    // also starts the task): the timer step is copied and the task's events, its scheduled
    // event included, are carried.
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::TimerStarted,
        T::TimerFired,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::WorkflowExecutionCompleted,
    ]);
    let seqs = [0, 1, 1, 1, 1, 2, 3, 3, 3, 3];
    let cut = select_reset_cut(&events, &seqs, 8).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (3, false));
    assert_eq!(carried_ids(&cut), [7]);
    let cut = select_reset_cut(&events, &seqs, 9).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (3, true));
    assert_eq!(carried_ids(&cut), [7, 8]);
}

#[test]
fn a_signal_buffered_behind_the_task_is_left_out_of_the_copy() {
    // Signal s2 (step 3) arrived while the second task was started; history writes it after
    // that task's own events (steps 4). A reset to that task copies only steps 0-2, so s2 is
    // reapplied after the marker as on Temporal, where it was buffered.
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::TimerStarted,
        T::WorkflowExecutionSignaled,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::ActivityTaskScheduled,
        T::WorkflowExecutionSignaled,
        T::WorkflowTaskScheduled,
    ]);
    let seqs = [0, 1, 1, 1, 1, 2, 4, 4, 4, 4, 3, 5];
    let cut = select_reset_cut(&events, &seqs, 8).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (3, false));
    assert_eq!(carried_ids(&cut), [7]);
    let cut = select_reset_cut(&events, &seqs, 9).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (3, true));
    assert_eq!(carried_ids(&cut), [7, 8]);
}

#[test]
fn a_signal_written_after_the_scheduled_task_is_copied_ahead_of_the_marker() {
    // Signal s2 (step 3) arrived after the task was scheduled and before it started, so it
    // follows WorkflowTaskScheduled, which the copied step 3 writes again. Resetting to the
    // task's start carries only WorkflowTaskStarted; resetting to the scheduled event leaves
    // s2 out and carries the scheduled event.
    let events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::TimerStarted,
        T::WorkflowExecutionSignaled,
        T::WorkflowTaskScheduled,
        T::WorkflowExecutionSignaled,
        T::WorkflowTaskStarted,
        T::WorkflowTaskCompleted,
        T::WorkflowExecutionCompleted,
    ]);
    let seqs = [0, 1, 1, 1, 1, 2, 3, 3, 4, 4, 4];
    let cut = select_reset_cut(&events, &seqs, 8).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (3, false));
    assert_eq!(carried_ids(&cut), [7]);
    let cut = select_reset_cut(&events, &seqs, 9).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (4, false));
    assert!(carried_ids(&cut).is_empty());
    let cut = select_reset_cut(&events, &seqs, 10).unwrap();
    assert_eq!((cut.prefix_len, cut.task_started), (4, true));
    assert_eq!(carried_ids(&cut), [9]);
}

#[test]
fn the_reset_marker_fails_the_carried_task_and_starts_it_if_no_worker_had() {
    let (events, seqs) = two_task_history();
    let cut = select_reset_cut(&events, &seqs, 9).unwrap();
    let point = build_reset_point(cut, "base-run", "new-run", "bad deploy", 1_700_000_000_000);
    assert_eq!(point.at_step_seq, 3);
    let types: Vec<EventType> = point.events.iter().map(event_type_of).collect();
    assert_eq!(
        types,
        [T::WorkflowTaskScheduled, T::WorkflowTaskStarted, T::WorkflowTaskFailed]
    );
    assert_eq!(
        point.events.iter().map(|e| e.event_id).collect::<Vec<_>>(),
        [8, 9, 10]
    );
    let Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(started)) =
        point.events[1].attributes.as_ref()
    else {
        panic!("second event must be WorkflowTaskStarted");
    };
    assert_eq!(started.scheduled_event_id, 8);
    assert_eq!(started.identity, "history-service");
    let Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(failed)) =
        point.events[2].attributes.as_ref()
    else {
        panic!("third event must be WorkflowTaskFailed");
    };
    assert_eq!(failed.cause, WorkflowTaskFailedCause::ResetWorkflow as i32);
    assert_eq!((failed.scheduled_event_id, failed.started_event_id), (8, 9));
    assert_eq!(failed.base_run_id, "base-run");
    assert_eq!(failed.new_run_id, "new-run");
    assert_eq!(failed.identity, "history-service");
    assert_eq!(failed.failure.as_ref().unwrap().message, "bad deploy");
}

#[test]
fn reapply_exclusions_follow_both_request_fields() {
    let request = |reapply: ResetReapplyType, exclude: &[ResetReapplyExcludeType]| {
        ws_v1::ResetWorkflowExecutionRequest {
            reset_reapply_type: reapply as i32,
            reset_reapply_exclude_types: exclude.iter().map(|e| *e as i32).collect(),
            ..Default::default()
        }
    };
    use ResetReapplyExcludeType as X;
    use ResetReapplyType as R;
    // (reapply type, exclude types, signals excluded, updates excluded)
    let cases: [(R, &[X], bool, bool); 8] = [
        (R::Unspecified, &[], false, false),
        (R::AllEligible, &[], false, false),
        (R::Signal, &[], false, true),
        (R::None, &[], true, true),
        (R::AllEligible, &[X::Signal], true, false),
        (R::AllEligible, &[X::Update], false, true),
        (R::Signal, &[X::Signal], true, true),
        (R::Unspecified, &[X::Nexus, X::CancelRequest], false, false),
    ];
    for (reapply, exclude, signals, updates) in cases {
        let out = ReapplyExclusions::from_request(&request(reapply, exclude));
        assert_eq!(
            (out.signals, out.updates),
            (signals, updates),
            "{reapply:?} with {exclude:?}"
        );
    }
}

#[test]
fn reset_state_survives_a_journal_round_trip() {
    let root_id = 0x1234_5678_9abc_def0_u128;
    let (events, seqs) = two_task_history();
    let cut = select_reset_cut(&events, &seqs, 4).unwrap();
    let parent = ExecutionKey {
        namespace_id: 7,
        root_exec_id: 99,
        branch_id: 2,
    };
    let mut point = build_reset_point(cut, "base", "new", "why", 42);
    point.resume_seq = 3;
    let state = ResetState {
        original_execution_run_id: "original-run".to_string(),
        points: vec![point],
        successor_root: Some(77),
        reapplied_updates: vec![UpdateRequest {
            meta: Some(UpdateMeta {
                update_id: "upd-1".to_string(),
                identity: "client".to_string(),
            }),
            ..Default::default()
        }],
        inherited_child_parents: HashMap::from([(3, parent)]),
        branch_lineages: HashMap::from([(
            2,
            BranchLineage {
                original_execution_run_id: "trunk-run".to_string(),
                points: vec![
                    build_fork_point(5, 6, "trunk-run", "branch-1", "tq", 10_000, 50),
                    build_fork_point(9, 9, "branch-1", "branch-2", "tq", 10_000, 60),
                ],
            },
        )]),
    };

    let mut meta = WorkflowMeta::new_base(
        "default".to_string(),
        "wf".to_string(),
        "Type".to_string(),
        "tq".to_string(),
        String::new(),
        "first-run-of-the-chain".to_string(),
        String::new(),
        None,
        1,
        0,
    );
    meta.reset = state.clone();

    let mut journal = MetaJournal::empty();
    journal.append_workflow_meta(root_id, "default", "wf", "Type", "tq");
    journal.append_reset_state(root_id, &meta);
    journal.append_reapplied_update_done(root_id, "upd-1");

    let mut meta_map = HashMap::new();
    let applied = MetaJournal::apply_frames_slice(
        &journal.pending_repl_bytes,
        &mut meta_map,
        &mut HashMap::new(),
        &mut HashMap::new(),
        &mut HashMap::new(),
        &mut None,
        &mut false,
    );
    assert_eq!(applied, journal.pending_repl_bytes.len());
    let restored = &meta_map[&root_id].reset;
    assert_eq!(restored.original_execution_run_id, "original-run");
    assert_eq!(
        meta_map[&root_id].first_execution_run_id,
        "first-run-of-the-chain",
        "a reset run keeps its chain's first run id across a restart"
    );
    assert_eq!(restored.successor_root, Some(77));
    assert_eq!(restored.inherited_child_parents[&3], parent);
    assert_eq!(restored.points.len(), 1);
    assert_eq!(restored.points[0].at_step_seq, 1);
    assert_eq!(restored.points[0].resume_seq, 3);
    assert_eq!(restored.points[0].events, state.points[0].events);
    let lineage = &restored.branch_lineages[&2];
    assert_eq!(lineage.original_execution_run_id, "trunk-run");
    assert_eq!(
        lineage
            .points
            .iter()
            .map(|p| (p.at_step_seq, p.resume_seq))
            .collect::<Vec<_>>(),
        [(5, 6), (9, 9)]
    );
    assert_eq!(lineage.points[1].events, state.branch_lineages[&2].points[1].events);
    assert!(
        restored.reapplied_updates.is_empty(),
        "an answered update must not be admitted again after a restart"
    );
}

#[test]
fn batch_targets_resolve_as_temporals_batch_worker_resolves_them() {
    let (events, _) = two_task_history();
    assert_eq!(BatchResetTarget::FirstWorkflowTask.finish_event_id(&events).unwrap(), 4);
    assert_eq!(BatchResetTarget::LastWorkflowTask.finish_event_id(&events).unwrap(), 10);
    assert_eq!(BatchResetTarget::EventId(7).finish_event_id(&events).unwrap(), 7);
    // No workflow task has completed: the event after the first WorkflowTaskScheduled.
    let pending = history(&[T::WorkflowExecutionStarted, T::WorkflowTaskScheduled]);
    assert_eq!(BatchResetTarget::FirstWorkflowTask.finish_event_id(&pending).unwrap(), 3);
    assert_eq!(BatchResetTarget::LastWorkflowTask.finish_event_id(&pending).unwrap(), 3);
    // No workflow task at all.
    let never_scheduled = history(&[T::WorkflowExecutionStarted]);
    let err = BatchResetTarget::LastWorkflowTask
        .finish_event_id(&never_scheduled)
        .unwrap_err();
    assert_eq!(err.message(), "unable to find any scheduled or completed task");
    // An operation that names no target is refused.
    let unnamed = flux_proto::temporal::api::batch::v1::BatchOperationReset::default();
    let err = BatchResetTarget::from_operation(&unnamed).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn a_reapplied_update_is_admitted_once_until_a_worker_answers_it() {
    let key = ExecutionKey {
        namespace_id: 1,
        root_exec_id: 42,
        branch_id: 0,
    };
    let request = UpdateRequest {
        meta: Some(UpdateMeta {
            update_id: "upd-1".to_string(),
            identity: "client".to_string(),
        }),
        ..Default::default()
    };
    let mut meta = WorkflowMeta::new_base(
        "default".to_string(),
        "wf".to_string(),
        "Type".to_string(),
        "tq".to_string(),
        String::new(),
        String::new(),
        String::new(),
        None,
        1,
        0,
    );
    meta.reset.reapplied_updates.push(request);
    let mut meta_map = HashMap::from([(key.root_exec_id, meta)]);
    let mut updates = ShardUpdateState::default();

    // Admitted after a restart, and only once however often the slot is rehydrated.
    readmit_reapplied_updates(&mut updates, &meta_map[&key.root_exec_id], key);
    readmit_reapplied_updates(&mut updates, &meta_map[&key.root_exec_id], key);
    assert_eq!(updates.order_by_exec[&(42, 0)], ["upd-1"]);
    let entry = &updates.entries[&(42, 0, "upd-1".to_string())];
    assert_eq!(entry.stage, UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED);
    assert!(updates.has_admitted_updates(key));

    // Once a worker has answered it, it is no longer pending, in memory or in the journal.
    let mut journal = MetaJournal::empty();
    forget_reapplied_update(&mut meta_map, &mut journal, key, "upd-1");
    assert!(meta_map[&key.root_exec_id].reset.reapplied_updates.is_empty());
    assert!(!journal.pending_repl_bytes.is_empty());
    let journaled = journal.pending_repl_bytes.len();
    forget_reapplied_update(&mut meta_map, &mut journal, key, "upd-1");
    assert_eq!(journal.pending_repl_bytes.len(), journaled, "nothing left to forget");
}

#[test]
fn a_delayed_first_task_is_its_own_batch() {
    // With a start delay the first WorkflowTaskScheduled is written on its own, so the started
    // event ends a batch: the reset is then refused for having no task pending, not for the
    // boundary.
    let mut events = history(&[
        T::WorkflowExecutionStarted,
        T::WorkflowTaskScheduled,
        T::WorkflowTaskStarted,
    ]);
    events[0].attributes = Some(
        history_event::Attributes::WorkflowExecutionStartedEventAttributes(
            WorkflowExecutionStartedEventAttributes {
                first_workflow_task_backoff: Some(ProtoDuration::from_millis(5_000)),
                ..Default::default()
            },
        ),
    );
    let err = select_reset_cut(&events, &[0, 1, 1], 2).unwrap_err();
    assert_eq!(
        err.message(),
        "Can only reset workflow to event ID in range [WorkflowTaskScheduled +1, WorkflowTaskStarted + 1]: 2"
    );
    assert!(select_reset_cut(&events, &[0, 1, 1], 3).is_ok());
}
