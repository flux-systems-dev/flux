//! `ResetWorkflowExecution`.
//!
//! A reset creates a new run of the workflow id whose history is the base run's history up to a
//! workflow task, followed by `WorkflowTaskFailed` with cause `RESET_WORKFLOW`, the signals and
//! updates the base run received after that point, and a new workflow task. The worker replays the
//! copied history and continues from there, so work that finished before the reset point is not
//! done again. The run that was current is terminated if it is still open.
//!
//! The new run is a new root execution (the next run of the workflow id, as a continue-as-new
//! successor is), not a fork branch. A branch can only be cut at the tip of a run that is open and
//! idle, and it shares its root's identity; a reset has to cut at an earlier workflow task, usually
//! of a closed run, and has to become the current run. The copy is written with the WAL records a
//! segment rollover uses for the same steps, so no persisted record kind is added for it.

use super::*;
use crate::history_synth::{BranchLineage, ResetPoint};
use flux_proto::temporal::api::enums::v1::{
    EventType, ResetReapplyExcludeType, ResetReapplyType, WorkflowTaskFailedCause,
};
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;
use std::cell::RefCell;

/// Journal record kind for [`ResetState`]. Builds that do not know it skip the frame.
pub(super) const META_REC_RESET_STATE: u8 = 60;

const SUB_LINEAGE: u8 = 1;
const SUB_POINT: u8 = 2;
const SUB_SUCCESSOR: u8 = 3;
const SUB_REAPPLIED_UPDATE: u8 = 4;
const SUB_REAPPLIED_UPDATE_DONE: u8 = 5;
const SUB_INHERITED_CHILD: u8 = 6;
const SUB_BRANCH_LINEAGE: u8 = 7;

/// Identity Temporal records on the events a reset writes into the new run.
const IDENTITY_HISTORY_SERVICE: &str = "history-service";
/// Identity Temporal records on the termination of the run a reset replaces.
const IDENTITY_RESETTER: &str = "history-resetter";

/// Continue-as-new successors of the base run whose signals and updates are reapplied.
const MAX_REAPPLY_CHAIN_HOPS: usize = 64;

/// What a root execution knows about resets: the ones in its own history and the one made from it.
#[derive(Clone, Default)]
pub(super) struct ResetState {
    /// Run id the SDK seeds workflow randomness from, when it is not this run's own.
    pub(super) original_execution_run_id: String,
    /// Reset markers in this run's history, ascending by step sequence.
    pub(super) points: Vec<ResetPoint>,
    /// The run a reset created from this one. A child that reports to this run after it was
    /// reset is forwarded there.
    pub(super) successor_root: Option<u128>,
    /// Updates carried over from the base run that the worker has not answered yet.
    pub(super) reapplied_updates: Vec<UpdateRequest>,
    /// For each child workflow inherited from the base run, the run that started it. The child
    /// knows only that run as its parent.
    pub(super) inherited_child_parents: HashMap<u32, ExecutionKey>,
    /// For each fork branch created since fork points are recorded: the run id its shared
    /// history was executed under and the markers on the way to it. A branch without an entry
    /// was forked by an older build and keeps the history that build gave it.
    pub(super) branch_lineages: HashMap<u32, BranchLineage>,
}

impl ResetState {
    /// The run id the history of `key` is seeded with and the markers in it: the branch's own
    /// lineage if it has one, otherwise the root's.
    fn lineage_of(&self, key: ExecutionKey) -> (String, &[ResetPoint]) {
        if let Some(lineage) = self.branch_lineages.get(&key.branch_id) {
            return (
                lineage.original_execution_run_id.clone(),
                lineage.points.as_slice(),
            );
        }
        let original = if self.original_execution_run_id.is_empty() {
            format_run_id_for_root(key.root_exec_id, key.branch_id)
        } else {
            self.original_execution_run_id.clone()
        };
        (original, &self.points)
    }

    /// The key a child of this run knows as its parent: `own_key` unless the child was inherited.
    pub(super) fn parent_key_known_to_child(
        &self,
        child_seq: u32,
        own_key: ExecutionKey,
    ) -> ExecutionKey {
        self.inherited_child_parents
            .get(&child_seq)
            .copied()
            .unwrap_or(own_key)
    }
}

// ============================================================================
// Journal
// ============================================================================

impl MetaJournal {
    fn append_reset_frame(&mut self, root_id: u128, sub: u8, payload: &[u8]) {
        let mut body = Vec::with_capacity(18 + payload.len());
        body.push(META_REC_RESET_STATE);
        body.extend_from_slice(&root_id.to_le_bytes());
        body.push(sub);
        body.extend_from_slice(payload);
        self.write_frame(&body);
    }

    /// Append every frame needed to rebuild the reset state of `root_id`.
    ///
    /// A run created by a reset also records here the first run of its chain: the ordinary
    /// frames carry that only for a continue-as-new successor.
    pub(super) fn append_reset_state(&mut self, root_id: u128, meta: &WorkflowMeta) {
        let state = &meta.reset;
        if !state.original_execution_run_id.is_empty() {
            let original = state.original_execution_run_id.as_bytes();
            let first = meta.first_execution_run_id.as_bytes();
            let mut payload = Vec::with_capacity(2 + original.len() + first.len());
            payload.extend_from_slice(&(original.len() as u16).to_le_bytes());
            payload.extend_from_slice(original);
            payload.extend_from_slice(first);
            self.append_reset_frame(root_id, SUB_LINEAGE, &payload);
        }
        for point in &state.points {
            self.append_reset_point(root_id, point);
        }
        if let Some(successor) = state.successor_root {
            self.append_reset_successor(root_id, successor);
        }
        for update in &state.reapplied_updates {
            self.append_reset_frame(root_id, SUB_REAPPLIED_UPDATE, &update.encode_to_vec());
        }
        for (&child_seq, parent) in &state.inherited_child_parents {
            let mut payload = [0u8; 28];
            payload[0..4].copy_from_slice(&child_seq.to_le_bytes());
            payload[4..8].copy_from_slice(&parent.namespace_id.to_le_bytes());
            payload[8..24].copy_from_slice(&parent.root_exec_id.to_le_bytes());
            payload[24..28].copy_from_slice(&parent.branch_id.to_le_bytes());
            self.append_reset_frame(root_id, SUB_INHERITED_CHILD, &payload);
        }
        for (&branch_id, lineage) in &state.branch_lineages {
            self.append_branch_lineage(root_id, branch_id, lineage);
        }
    }

    fn append_branch_lineage(&mut self, root_id: u128, branch_id: u32, lineage: &BranchLineage) {
        let original = lineage.original_execution_run_id.as_bytes();
        let mut payload = Vec::with_capacity(6 + original.len());
        payload.extend_from_slice(&branch_id.to_le_bytes());
        payload.extend_from_slice(&(original.len() as u16).to_le_bytes());
        payload.extend_from_slice(original);
        for point in &lineage.points {
            let events = History {
                events: point.events.clone(),
            }
            .encode_to_vec();
            payload.extend_from_slice(&point.at_step_seq.to_le_bytes());
            payload.extend_from_slice(&point.resume_seq.to_le_bytes());
            payload.extend_from_slice(&(events.len() as u32).to_le_bytes());
            payload.extend_from_slice(&events);
        }
        self.append_reset_frame(root_id, SUB_BRANCH_LINEAGE, &payload);
    }

    fn append_reset_point(&mut self, root_id: u128, point: &ResetPoint) {
        let events = History {
            events: point.events.clone(),
        }
        .encode_to_vec();
        let mut payload = Vec::with_capacity(8 + events.len());
        payload.extend_from_slice(&point.at_step_seq.to_le_bytes());
        payload.extend_from_slice(&point.resume_seq.to_le_bytes());
        payload.extend_from_slice(&events);
        self.append_reset_frame(root_id, SUB_POINT, &payload);
    }

    fn append_reset_successor(&mut self, root_id: u128, successor_root: u128) {
        self.append_reset_frame(root_id, SUB_SUCCESSOR, &successor_root.to_le_bytes());
    }

    fn append_reapplied_update_done(&mut self, root_id: u128, update_id: &str) {
        self.append_reset_frame(root_id, SUB_REAPPLIED_UPDATE_DONE, update_id.as_bytes());
    }
}

/// Apply one [`META_REC_RESET_STATE`] frame body. A frame for a root that is not known, or one
/// that does not decode, changes nothing: the journal is replayed in order and the root's own
/// frame always comes first.
pub(super) fn apply_reset_frame(body: &[u8], meta_map: &mut HashMap<u128, WorkflowMeta>) {
    if body.len() < 18 {
        return;
    }
    let root_id = u128::from_le_bytes(body[1..17].try_into().unwrap());
    let payload = &body[18..];
    let Some(m) = meta_map.get_mut(&root_id) else {
        return;
    };
    match body[17] {
        SUB_LINEAGE if payload.len() >= 2 => {
            let original_len = u16::from_le_bytes(payload[0..2].try_into().unwrap()) as usize;
            let Some((original, first)) = payload[2..].split_at_checked(original_len) else {
                return;
            };
            m.reset.original_execution_run_id = String::from_utf8_lossy(original).into_owned();
            m.first_execution_run_id = String::from_utf8_lossy(first).into_owned();
        }
        SUB_POINT if payload.len() >= 8 => {
            let at_step_seq = u32::from_le_bytes(payload[0..4].try_into().unwrap());
            let resume_seq = u32::from_le_bytes(payload[4..8].try_into().unwrap());
            let Ok(history) = History::decode(&payload[8..]) else {
                return;
            };
            m.reset.points.retain(|p| p.at_step_seq != at_step_seq);
            m.reset.points.push(ResetPoint {
                at_step_seq,
                resume_seq,
                events: history.events,
            });
            m.reset.points.sort_by_key(|p| p.at_step_seq);
        }
        SUB_SUCCESSOR if payload.len() >= 16 => {
            m.reset.successor_root =
                Some(u128::from_le_bytes(payload[0..16].try_into().unwrap()));
        }
        SUB_REAPPLIED_UPDATE => {
            let Ok(update) = UpdateRequest::decode(payload) else {
                return;
            };
            let id = update_id_of(&update).to_string();
            m.reset.reapplied_updates.retain(|u| update_id_of(u) != id);
            m.reset.reapplied_updates.push(update);
        }
        SUB_REAPPLIED_UPDATE_DONE => {
            let id = String::from_utf8_lossy(payload);
            m.reset.reapplied_updates.retain(|u| update_id_of(u) != id);
        }
        SUB_BRANCH_LINEAGE if payload.len() >= 6 => {
            let branch_id = u32::from_le_bytes(payload[0..4].try_into().unwrap());
            if let Some(lineage) = decode_branch_lineage(&payload[4..]) {
                m.reset.branch_lineages.insert(branch_id, lineage);
            }
        }
        SUB_INHERITED_CHILD if payload.len() >= 28 => {
            let child_seq = u32::from_le_bytes(payload[0..4].try_into().unwrap());
            m.reset.inherited_child_parents.insert(
                child_seq,
                ExecutionKey {
                    namespace_id: u32::from_le_bytes(payload[4..8].try_into().unwrap()),
                    root_exec_id: u128::from_le_bytes(payload[8..24].try_into().unwrap()),
                    branch_id: u32::from_le_bytes(payload[24..28].try_into().unwrap()),
                },
            );
        }
        _ => {}
    }
}

fn decode_branch_lineage(mut raw: &[u8]) -> Option<BranchLineage> {
    let original_len = u16::from_le_bytes(raw.get(0..2)?.try_into().ok()?) as usize;
    let original = raw.get(2..2 + original_len)?;
    let mut lineage = BranchLineage {
        original_execution_run_id: String::from_utf8_lossy(original).into_owned(),
        points: Vec::new(),
    };
    raw = &raw[2 + original_len..];
    while !raw.is_empty() {
        let at_step_seq = u32::from_le_bytes(raw.get(0..4)?.try_into().ok()?);
        let resume_seq = u32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
        let events_len = u32::from_le_bytes(raw.get(8..12)?.try_into().ok()?) as usize;
        let events = History::decode(raw.get(12..12 + events_len)?).ok()?.events;
        lineage.points.push(ResetPoint {
            at_step_seq,
            resume_seq,
            events,
        });
        raw = &raw[12 + events_len..];
    }
    Some(lineage)
}

fn update_id_of(update: &UpdateRequest) -> &str {
    update.meta.as_ref().map_or("", |m| m.update_id.as_str())
}

// ============================================================================
// Hooks called from the shard loop outside a reset
// ============================================================================

/// Record, for each branch a fork just created, what its history adds to the parent's.
///
/// A branch shares the parent's history up to the fork, so its start event must name the run id
/// that history was executed under or a worker replays it with another random seed. From the
/// fork on the branch is its own run: a `WorkflowTaskFailed` with cause `RESET_WORKFLOW` at the
/// fork point carries the branch's run id, which is what makes an SDK reseed there, exactly as
/// it does at a reset.
pub(super) fn record_fork_points(
    meta: &mut WorkflowMeta,
    meta_journal: &mut MetaJournal,
    parent_key: ExecutionKey,
    new_branch_ids: &[u32],
    fork_at_step_seq: u32,
    resume_seq: u32,
    now_ms: u64,
) {
    let parent_run_id = format_run_id_for_root(parent_key.root_exec_id, parent_key.branch_id);
    let (original_execution_run_id, parent_points) = meta.reset.lineage_of(parent_key);
    let parent_points = parent_points.to_vec();
    let workflow_task_timeout_ms = meta.workflow_task_timeout_ms.unwrap_or(DEFAULT_WFT_LEASE_MS);
    for &branch_id in new_branch_ids {
        let branch_run_id = format_run_id_for_root(parent_key.root_exec_id, branch_id);
        let mut points = parent_points.clone();
        points.push(build_fork_point(
            fork_at_step_seq,
            resume_seq,
            &parent_run_id,
            &branch_run_id,
            &meta.task_queue_name,
            workflow_task_timeout_ms,
            now_ms,
        ));
        let lineage = BranchLineage {
            original_execution_run_id: original_execution_run_id.clone(),
            points,
        };
        meta_journal.append_branch_lineage(parent_key.root_exec_id, branch_id, &lineage);
        meta.reset.branch_lineages.insert(branch_id, lineage);
    }
}

/// The marker at a fork point: a workflow task the server schedules, starts and fails at once.
/// `resume_seq` is the branch's first step after the timer firings the fork itself wrote.
fn build_fork_point(
    at_step_seq: u32,
    resume_seq: u32,
    parent_run_id: &str,
    branch_run_id: &str,
    task_queue: &str,
    workflow_task_timeout_ms: u64,
    now_ms: u64,
) -> ResetPoint {
    let fork_ts = ProtoTimestamp::from_epoch_millis(now_ms);
    let scheduled = make_history_event(
        1,
        Some(fork_ts),
        EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        history_event::Attributes::WorkflowTaskScheduledEventAttributes(
            WorkflowTaskScheduledEventAttributes {
                task_queue: Some(TaskQueue {
                    name: task_queue.to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                start_to_close_timeout: Some(ProtoDuration::from_millis(workflow_task_timeout_ms)),
                attempt: 1,
            },
        ),
    );
    let mut point = build_reset_point(
        ResetCut {
            prefix_len: at_step_seq,
            carried_events: vec![scheduled],
            task_started: false,
        },
        parent_run_id,
        branch_run_id,
        "fork",
        now_ms,
    );
    point.resume_seq = resume_seq;
    point
}

/// The run that should record an event a child workflow sent to `parent_key`.
///
/// A child knows the run that started it. If that run was reset while the child was open, the
/// child now belongs to the run the reset created, so the event goes there.
pub(super) fn parent_after_resets(
    core: &ShardCore,
    meta_map: &HashMap<u128, WorkflowMeta>,
    parent_key: ExecutionKey,
    child_seq: u32,
) -> ExecutionKey {
    let mut key = parent_key;
    for _ in 0..MAX_REAPPLY_CHAIN_HOPS {
        let is_open = core
            .get_execution(&key)
            .is_some_and(|s| !s.status.is_terminal() && s.status != ExecutionStatus::Pruned)
            || core.is_cold_sleeping(&key);
        if is_open {
            return key;
        }
        let successor = meta_map
            .get(&key.root_exec_id)
            .and_then(|m| m.reset.successor_root)
            .filter(|root| {
                meta_map
                    .get(root)
                    .is_some_and(|m| m.active_children.contains_key(&child_seq))
            });
        let Some(root_exec_id) = successor else {
            return key;
        };
        key = ExecutionKey {
            namespace_id: key.namespace_id,
            root_exec_id,
            branch_id: 0,
        };
    }
    key
}

/// Put back, as admitted, the reapplied updates of `key` that its history does not show accepted.
/// They are held in memory until a worker answers them, so they are admitted again after a
/// restart or a change of leader.
pub(super) fn readmit_reapplied_updates(
    updates: &mut ShardUpdateState,
    meta: &WorkflowMeta,
    key: ExecutionKey,
) {
    if key.branch_id != 0 {
        return;
    }
    let run_id = format_run_id_for_root(key.root_exec_id, 0);
    for request in &meta.reset.reapplied_updates {
        admit_reapplied_update(updates, key, &meta.workflow_id, &run_id, request.clone());
    }
}

/// A worker answered the reapplied update `update_id` of `key`, so it is no longer pending.
pub(super) fn forget_reapplied_update(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    update_id: &str,
) {
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    let before = m.reset.reapplied_updates.len();
    m.reset
        .reapplied_updates
        .retain(|u| update_id_of(u) != update_id);
    if m.reset.reapplied_updates.len() != before {
        meta_journal.append_reapplied_update_done(key.root_exec_id, update_id);
    }
}

fn admit_reapplied_update(
    updates: &mut ShardUpdateState,
    key: ExecutionKey,
    workflow_id: &str,
    run_id: &str,
    request: UpdateRequest,
) {
    let update_id = update_id_of(&request).to_string();
    let map_key = (key.root_exec_id, key.branch_id, update_id.clone());
    if update_id.is_empty() || updates.entries.contains_key(&map_key) {
        return;
    }
    let upd_seq = updates.alloc_seq(key.root_exec_id, key.branch_id);
    updates
        .order_by_exec
        .entry((key.root_exec_id, key.branch_id))
        .or_default()
        .push(update_id.clone());
    updates.entries.insert(
        map_key,
        UpdateTrackerEntry {
            upd_seq,
            workflow_id: workflow_id.to_string(),
            run_id: run_id.to_string(),
            request_msg_id: format!("{update_id}/request"),
            update_id,
            request,
            sequencing_event_id: 0,
            stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
            closed_without_completing: false,
            aborted_reason: None,
            outcome: None,
            accepted_waiters: Vec::new(),
            completed_waiters: Vec::new(),
            poll_accepted_waiters: Vec::new(),
            poll_completed_waiters: Vec::new(),
        },
    );
}

// ============================================================================
// Choosing the reset point
// ============================================================================

/// Where a reset to a given event cuts the base history.
#[derive(Debug)]
pub(super) struct ResetCut {
    /// Number of leading steps of the base run the new run copies.
    pub(super) prefix_len: u32,
    /// Events of the base run after the last copied step and before the reset: the workflow
    /// task the reset lands on (and any failed attempts recorded with it).
    pub(super) carried_events: Vec<HistoryEvent>,
    /// Whether the workflow task the reset lands on had started in the base run.
    pub(super) task_started: bool,
}

fn event_type_of(ev: &HistoryEvent) -> EventType {
    EventType::try_from(ev.event_type).unwrap_or(EventType::Unspecified)
}

fn is_workflow_task_event(ty: EventType) -> bool {
    matches!(
        ty,
        EventType::WorkflowTaskScheduled
            | EventType::WorkflowTaskStarted
            | EventType::WorkflowTaskCompleted
            | EventType::WorkflowTaskFailed
            | EventType::WorkflowTaskTimedOut
    )
}

/// Whether `ev` is written by the workflow task completion that carried its command, in the
/// same history batch as `WorkflowTaskCompleted`.
fn is_command_event(ty: EventType) -> bool {
    matches!(
        ty,
        EventType::ActivityTaskScheduled
            | EventType::ActivityTaskCancelRequested
            | EventType::TimerStarted
            | EventType::TimerCanceled
            | EventType::MarkerRecorded
            | EventType::UpsertWorkflowSearchAttributes
            | EventType::WorkflowPropertiesModified
            | EventType::StartChildWorkflowExecutionInitiated
            | EventType::SignalExternalWorkflowExecutionInitiated
            | EventType::RequestCancelExternalWorkflowExecutionInitiated
            | EventType::WorkflowExecutionUpdateAccepted
            | EventType::WorkflowExecutionUpdateCompleted
            | EventType::WorkflowExecutionUpdateRejected
            | EventType::NexusOperationScheduled
            | EventType::NexusOperationCancelRequested
            | EventType::WorkflowExecutionCompleted
            | EventType::WorkflowExecutionFailed
            | EventType::WorkflowExecutionCanceled
            | EventType::WorkflowExecutionContinuedAsNew
    )
}

/// Whether Temporal would have written `next` in a new history batch after `prev`. Temporal
/// rebuilds state for a reset batch by batch, so a reset can only land on the end of one.
fn starts_new_batch(prev: &HistoryEvent, next: &HistoryEvent) -> bool {
    let next_ty = event_type_of(next);
    if is_command_event(next_ty) {
        return false;
    }
    if next_ty == EventType::WorkflowTaskScheduled {
        // A workflow task is scheduled in the batch of the event that caused it, except the
        // first task of a run that starts after a delay: that one is scheduled on its own.
        return matches!(
            prev.attributes.as_ref(),
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a))
                if a.first_workflow_task_backoff.as_ref().is_some_and(|d| d.to_millis() > 0)
        );
    }
    let closes_started_activity = matches!(
        next_ty,
        EventType::ActivityTaskCompleted
            | EventType::ActivityTaskFailed
            | EventType::ActivityTaskTimedOut
            | EventType::ActivityTaskCanceled
    ) && event_type_of(prev) == EventType::ActivityTaskStarted;
    !closes_started_activity
}

/// Decide what a reset to `finish_event_id` copies, or refuse it as Temporal does.
///
/// `events` is the base run's history and `step_seqs[i]` the step sequence that produced
/// `events[i]` (the next step sequence for events after the last step). Temporal's rules, with
/// its messages: the id must be above 1 and no greater than the last event id; the event before
/// it must end a history batch; and a workflow task must be pending there, which makes the id
/// that of a `WorkflowTaskStarted`, `WorkflowTaskCompleted`, `WorkflowTaskFailed` or
/// `WorkflowTaskTimedOut` event.
pub(super) fn select_reset_cut(
    events: &[HistoryEvent],
    step_seqs: &[u32],
    finish_event_id: i64,
) -> Result<ResetCut, Status> {
    if finish_event_id <= 1 || finish_event_id > events.len() as i64 || step_seqs.len() != events.len() {
        return Err(Status::invalid_argument(
            "Workflow task finish ID must be > 1 && <= workflow last event ID.",
        ));
    }
    let last_idx = (finish_event_id - 2) as usize;
    let rebuild_to_id = finish_event_id - 1;
    if !starts_new_batch(&events[last_idx], &events[last_idx + 1]) {
        return Err(Status::invalid_argument(format!(
            "StateRebuilder unable to Rebuild mutable state to event ID: {rebuild_to_id}, version: 0, this event must be at the boundary"
        )));
    }
    let mut pending_scheduled_idx: Option<usize> = None;
    let mut task_started = false;
    for (idx, ev) in events[..=last_idx].iter().enumerate() {
        match event_type_of(ev) {
            EventType::WorkflowTaskScheduled => {
                pending_scheduled_idx = Some(idx);
                task_started = false;
            }
            EventType::WorkflowTaskStarted => task_started = true,
            EventType::WorkflowTaskCompleted
            | EventType::WorkflowTaskFailed
            | EventType::WorkflowTaskTimedOut => {
                pending_scheduled_idx = None;
                task_started = false;
            }
            _ => {}
        }
    }
    if pending_scheduled_idx.is_none() {
        return Err(Status::invalid_argument(format!(
            "Can only reset workflow to event ID in range [WorkflowTaskScheduled +1, WorkflowTaskStarted + 1]: {finish_event_id}"
        )));
    }

    // The new run copies a prefix of the base run's steps, and those render the events they
    // rendered in the base run. Every step with an event after the reset point is left out, so
    // the prefix ends at the first of them. History is not always in step order: events that
    // arrived while a task was started are written after the task's own, and a task's
    // `WorkflowTaskScheduled` is written before the step that follows the event that scheduled
    // it. The events before the reset point that steps outside the prefix rendered are the
    // workflow task the reset lands on; they are carried with the reset marker.
    let prefix_len = step_seqs[last_idx + 1..]
        .iter()
        .copied()
        .min()
        .unwrap_or(u32::MAX);
    if prefix_len == 0 {
        return Err(Status::internal(
            "reset point precedes the workflow execution started event",
        ));
    }
    let carried_from = step_seqs[..=last_idx]
        .iter()
        .rposition(|&s| s < prefix_len)
        .map_or(0, |i| i + 1);
    let carried = &events[carried_from..=last_idx];
    let out_of_order = step_seqs[..carried_from].iter().any(|&s| s >= prefix_len);
    if out_of_order || carried.iter().any(|ev| !is_workflow_task_event(event_type_of(ev))) {
        return Err(Status::internal(format!(
            "event {finish_event_id} does not split the workflow history at a step"
        )));
    }
    Ok(ResetCut {
        prefix_len,
        carried_events: carried.to_vec(),
        task_started,
    })
}

/// The marker a reset leaves in the new run: the carried workflow task, started by the server
/// if no worker had started it, and failed with cause `RESET_WORKFLOW`.
fn build_reset_point(
    cut: ResetCut,
    base_run_id: &str,
    new_run_id: &str,
    reason: &str,
    now_ms: u64,
) -> ResetPoint {
    let reset_ts = ProtoTimestamp::from_epoch_millis(now_ms);
    let mut events = cut.carried_events;
    let mut next_id = events.last().map_or(1, |e| e.event_id + 1);
    let scheduled_event_id = events
        .iter()
        .rev()
        .find(|e| event_type_of(e) == EventType::WorkflowTaskScheduled)
        .map_or(0, |e| e.event_id);
    if !cut.task_started {
        events.push(make_history_event(
            next_id,
            Some(reset_ts),
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            history_event::Attributes::WorkflowTaskStartedEventAttributes(
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id,
                    identity: IDENTITY_HISTORY_SERVICE.to_string(),
                    ..Default::default()
                },
            ),
        ));
        next_id += 1;
    }
    let started_event_id = next_id - 1;
    events.push(make_history_event(
        next_id,
        Some(reset_ts),
        EVENT_TYPE_WORKFLOW_TASK_FAILED,
        history_event::Attributes::WorkflowTaskFailedEventAttributes(
            WorkflowTaskFailedEventAttributes {
                scheduled_event_id,
                started_event_id,
                cause: WorkflowTaskFailedCause::ResetWorkflow as i32,
                failure: Some(Failure {
                    message: reason.to_string(),
                    failure_info: Some(failure::FailureInfo::ResetWorkflowFailureInfo(
                        ResetWorkflowFailureInfo::default(),
                    )),
                    ..Default::default()
                }),
                identity: IDENTITY_HISTORY_SERVICE.to_string(),
                base_run_id: base_run_id.to_string(),
                new_run_id: new_run_id.to_string(),
                ..Default::default()
            },
        ),
    ));
    ResetPoint {
        at_step_seq: cut.prefix_len,
        resume_seq: cut.prefix_len,
        events,
    }
}

/// The workflow task a batch reset operation asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BatchResetTarget {
    FirstWorkflowTask,
    LastWorkflowTask,
    EventId(i64),
}

impl BatchResetTarget {
    /// `options.target` if the operation has options, otherwise the deprecated `reset_type`.
    pub(super) fn from_operation(
        op: &flux_proto::temporal::api::batch::v1::BatchOperationReset,
    ) -> Result<Self, Status> {
        use flux_proto::temporal::api::common::v1::reset_options::Target;
        use flux_proto::temporal::api::enums::v1::ResetType;
        let Some(options) = op.options.as_ref() else {
            return match ResetType::try_from(op.reset_type) {
                Ok(ResetType::FirstWorkflowTask) => Ok(Self::FirstWorkflowTask),
                Ok(ResetType::LastWorkflowTask) => Ok(Self::LastWorkflowTask),
                _ => Err(Status::invalid_argument(
                    "provided reset type (Unspecified) is not supported.",
                )),
            };
        };
        match options.target.as_ref() {
            Some(Target::FirstWorkflowTask(_)) => Ok(Self::FirstWorkflowTask),
            Some(Target::LastWorkflowTask(_)) => Ok(Self::LastWorkflowTask),
            Some(Target::WorkflowTaskId(id)) => Ok(Self::EventId(*id)),
            Some(Target::BuildId(_)) => Err(Status::unimplemented(
                "reset to a build id is not supported",
            )),
            None => Err(Status::invalid_argument(
                "provided reset target (<nil>) is not supported.",
            )),
        }
    }

    /// The event id to reset `events` to: the first (or last) `WorkflowTaskCompleted`, or when no
    /// workflow task has completed, the event after the first `WorkflowTaskScheduled`.
    pub(super) fn finish_event_id(self, events: &[HistoryEvent]) -> Result<i64, Status> {
        let completed = |ev: &&HistoryEvent| event_type_of(ev) == EventType::WorkflowTaskCompleted;
        let found = match self {
            Self::EventId(id) => return Ok(id),
            Self::FirstWorkflowTask => events.iter().find(completed),
            Self::LastWorkflowTask => events.iter().rev().find(completed),
        };
        found
            .map(|ev| ev.event_id)
            .or_else(|| {
                events
                    .iter()
                    .find(|ev| event_type_of(ev) == EventType::WorkflowTaskScheduled)
                    .map(|ev| ev.event_id + 1)
            })
            .ok_or_else(|| {
                Status::failed_precondition("unable to find any scheduled or completed task")
            })
    }
}

// ============================================================================
// What is reapplied
// ============================================================================

/// Event kinds a reset request asked not to carry over to the new run.
#[derive(Clone, Copy, Default)]
struct ReapplyExclusions {
    signals: bool,
    updates: bool,
}

impl ReapplyExclusions {
    /// `reset_reapply_exclude_types` together with the deprecated `reset_reapply_type`, which
    /// says what to include.
    fn from_request(req: &ws_v1::ResetWorkflowExecutionRequest) -> Self {
        let mut out = match ResetReapplyType::try_from(req.reset_reapply_type) {
            Ok(ResetReapplyType::Signal) => Self {
                signals: false,
                updates: true,
            },
            Ok(ResetReapplyType::None) => Self {
                signals: true,
                updates: true,
            },
            _ => Self::default(),
        };
        for raw in &req.reset_reapply_exclude_types {
            match ResetReapplyExcludeType::try_from(*raw) {
                Ok(ResetReapplyExcludeType::Signal) => out.signals = true,
                Ok(ResetReapplyExcludeType::Update) => out.updates = true,
                _ => {}
            }
        }
        out
    }
}

struct ReappliedSignal {
    name: String,
    identity: String,
    header: Option<Header>,
    /// Temporal reapplies a signal with the request id it was delivered with.
    request_id: String,
    payload: Vec<u8>,
}

struct ReappliedChildEvent {
    child_seq: u32,
    step_kind: FusedStepKind,
    payload: Vec<u8>,
}

/// One thing a reset carries over to the new run. They are applied in the order the base run
/// recorded them.
enum Reapplied {
    Signal(ReappliedSignal),
    Update(UpdateRequest),
    ChildEvent(ReappliedChildEvent),
}

fn child_event_wal_kind(kind: FusedStepKind) -> Option<u16> {
    match kind {
        FusedStepKind::ChildWorkflowStarted => Some(WAL_REC_CHILD_WORKFLOW_STARTED),
        FusedStepKind::ChildWorkflowStartFailed => Some(WAL_REC_CHILD_WORKFLOW_START_FAILED),
        FusedStepKind::ChildWorkflowCompleted => Some(WAL_REC_CHILD_WORKFLOW_COMPLETED),
        FusedStepKind::ChildWorkflowFailed => Some(WAL_REC_CHILD_WORKFLOW_FAILED),
        FusedStepKind::ChildWorkflowCanceled => Some(WAL_REC_CHILD_WORKFLOW_CANCELED),
        FusedStepKind::ChildWorkflowTerminated => Some(WAL_REC_CHILD_WORKFLOW_TERMINATED),
        FusedStepKind::ChildWorkflowTimedOut => Some(WAL_REC_CHILD_WORKFLOW_TIMED_OUT),
        _ => None,
    }
}

fn closes_child(kind: FusedStepKind) -> bool {
    child_event_wal_kind(kind).is_some() && kind != FusedStepKind::ChildWorkflowStarted
}

fn step_payload<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    step: &HotStepEntry,
) -> Result<Vec<u8>, Status> {
    if !step.is_cas_ticket {
        return Ok(step.payload_slice().to_vec());
    }
    let ticket = CasTicket::from_bytes(step.payload_slice())
        .ok_or_else(|| Status::data_loss("history step holds an unreadable payload ticket"))?;
    core.read_cas_blob(driver, &ticket)
        .map_err(|e| Status::data_loss(format!("history payload could not be read: {e}")))
}

/// Child workflows the first `prefix_len` steps started and did not close, with whether each had
/// reported that it started.
fn open_children_at(steps: &[(u32, HotStepEntry)], prefix_len: u32) -> HashMap<u32, bool> {
    let mut open: HashMap<u32, bool> = HashMap::new();
    for (_, step) in steps.iter().filter(|(_, s)| s.step_seq < prefix_len) {
        let child_seq = step.activity_or_timer_id;
        match step.kind {
            FusedStepKind::ChildWorkflowInitiated => {
                open.insert(child_seq, false);
            }
            FusedStepKind::ChildWorkflowStarted => {
                if let Some(started) = open.get_mut(&child_seq) {
                    *started = true;
                }
            }
            kind if closes_child(kind) => {
                open.remove(&child_seq);
            }
            _ => {}
        }
    }
    open
}

/// Read from `steps` (those at or after `from_seq`) what a reset carries over to the new run.
#[allow(clippy::too_many_arguments)]
fn collect_reapplied<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    meta: Option<&WorkflowMeta>,
    steps: &[(u32, HotStepEntry)],
    from_seq: u32,
    exclude: ReapplyExclusions,
    open_children: Option<&HashMap<u32, bool>>,
    out: &mut Vec<Reapplied>,
) -> Result<(), Status> {
    for (_, step) in steps.iter().filter(|(_, s)| s.step_seq >= from_seq) {
        let seq_id = step.activity_or_timer_id;
        match step.kind {
            FusedStepKind::WorkflowSignaled if !exclude.signals => {
                out.push(Reapplied::Signal(ReappliedSignal {
                    name: meta
                        .and_then(|m| m.signal_names.get(&seq_id).cloned())
                        .unwrap_or_else(|| "signal".to_string()),
                    identity: meta
                        .and_then(|m| m.signal_identities.get(&seq_id).cloned())
                        .unwrap_or_default(),
                    header: meta.and_then(|m| m.signal_headers.get(&seq_id).cloned()),
                    request_id: meta
                        .and_then(|m| m.fidelity.signal_origins.get(&seq_id))
                        .map(|origin| origin.request_id.clone())
                        .unwrap_or_default(),
                    payload: step_payload(core, driver, step)?,
                }));
            }
            FusedStepKind::WorkflowUpdateAccepted if !exclude.updates => {
                let raw = step_payload(core, driver, step)?;
                let accepted = WorkflowExecutionUpdateAcceptedEventAttributes::decode(raw.as_slice())
                    .map_err(|e| {
                        Status::data_loss(format!("update accepted event does not decode: {e}"))
                    })?;
                if let Some(request) = accepted.accepted_request {
                    out.push(Reapplied::Update(request));
                }
            }
            kind if child_event_wal_kind(kind).is_some() => {
                let Some(started_before) = open_children.and_then(|oc| oc.get(&seq_id)) else {
                    continue;
                };
                if kind == FusedStepKind::ChildWorkflowStarted && *started_before {
                    continue;
                }
                out.push(Reapplied::ChildEvent(ReappliedChildEvent {
                    child_seq: seq_id,
                    step_kind: kind,
                    payload: step_payload(core, driver, step)?,
                }));
            }
            _ => {}
        }
    }
    Ok(())
}

// ============================================================================
// The base run
// ============================================================================

/// The base run as the reset reads it: its steps with the branch each was written on, its
/// history, and for each event the step that produced it.
struct BaseRun {
    steps: Vec<(u32, HotStepEntry)>,
    events: Vec<HistoryEvent>,
    event_step_seqs: Vec<u32>,
}

fn lineage_steps(core: &ShardCore, slot: &flux_core::ExecutionSlot) -> Vec<(u32, HotStepEntry)> {
    let mut steps = Vec::with_capacity(slot.next_step_seq as usize);
    core.dag
        .visit_lineage_steps(slot.dag_head_chunk_idx, |chunk, step| {
            steps.push((chunk.branch_id, *step));
        });
    steps
}

fn decode_archived_history_blob_for_reset<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    href: &ArchivedHistoryRef,
) -> Option<History> {
    match href {
        ArchivedHistoryRef::InlineCompressed {
            compressed_body, ..
        } => {
            let body = ArchivedHistoryRef::decompress_body(compressed_body);
            History::decode(body.as_slice()).ok()
        }
        ArchivedHistoryRef::Cas(ticket) => {
            if !core.cas.contains_ticket(ticket) {
                return None;
            }
            let mut buf = vec![0u8; ticket.byte_len as usize];
            core.cas
                .get_blob_into(driver, &mut core.pool, ticket, &mut buf)
                .ok()
                .and_then(|()| {
                    let (_, body) = unpack_archived_inline_tickets_and_body(&buf);
                    History::decode(body).ok()
                })
        }
    }
}

/// If `WorkflowMeta::strip_for_closed_branch()` cleared transient maps when a run closed,
/// rehydrate them from the run's archived `History` protobuf so `ResetWorkflowExecution`
/// on a closed run preserves activity names/IDs/timeouts/attempts, signal names/headers,
/// and WFT metadata without keeping those maps pinned in RAM for all closed workflows.
fn hydrate_stripped_meta_if_needed<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    base: &WorkflowMeta,
    branch_id: u32,
    steps: &[(u32, HotStepEntry)],
) -> WorkflowMeta {
    let mut m = base.clone();
    if !m.stripped_on_close {
        return m;
    }
    let Some(href) = m.archived_history_blobs.get(&branch_id).cloned() else {
        return m;
    };
    let Some(mut history) = decode_archived_history_blob_for_reset(core, driver, &href) else {
        return m;
    };
    let _ = resolve_archived_cas_refs_in_history(core, driver, &mut history, false, None);

    let act_sched_steps: Vec<(u32, u32)> = steps
        .iter()
        .filter(|(_, s)| s.kind == FusedStepKind::ActivityScheduled)
        .map(|&(cb, s)| (cb, s.activity_or_timer_id))
        .collect();
    let sig_steps: Vec<u32> = steps
        .iter()
        .filter(|(_, s)| s.kind == FusedStepKind::WorkflowSignaled)
        .map(|(_, s)| s.activity_or_timer_id)
        .collect();

    let mut act_idx = 0usize;
    let mut sig_idx = 0usize;
    let mut sched_eid_to_act: HashMap<i64, (u32, u32)> = HashMap::new();

    for ev in &history.events {
        match ev.attributes {
            Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(ref a)) => {
                if let Some(&(cb, id)) = act_sched_steps.get(act_idx) {
                    act_idx += 1;
                    sched_eid_to_act.insert(ev.event_id, (cb, id));
                    if let Some(ref at) = a.activity_type {
                        if !at.name.is_empty() {
                            m.activity_names.insert((cb, id), at.name.clone());
                        }
                    }
                    if let Some(ref tq) = a.task_queue {
                        if !tq.name.is_empty() {
                            m.activity_task_queues.insert((cb, id), tq.name.clone());
                        }
                    }
                    if !a.activity_id.is_empty() && a.activity_id != id.to_string() {
                        m.activity_custom_ids
                            .insert((cb, id), a.activity_id.clone());
                        m.activity_str_to_num
                            .insert((cb, a.activity_id.clone()), id);
                    }
                    if let Some(ref pol) = a.retry_policy {
                        m.activity_policies.insert((cb, id), pol.clone());
                    }
                    let dur_ms = |d: Option<&ProtoDuration>| -> Option<u64> {
                        d.map(|x| {
                            (x.seconds.max(0) as u64)
                                .saturating_mul(1000)
                                .saturating_add((x.nanos.max(0) as u64) / 1_000_000)
                        })
                        .filter(|&v| v > 0)
                    };
                    let to = ActivityTimeoutAttr {
                        schedule_to_close_ms: dur_ms(a.schedule_to_close_timeout.as_ref()),
                        schedule_to_start_ms: dur_ms(a.schedule_to_start_timeout.as_ref()),
                        start_to_close_ms: dur_ms(a.start_to_close_timeout.as_ref()),
                        heartbeat_ms: dur_ms(a.heartbeat_timeout.as_ref()),
                        scheduled_at_ms: ev
                            .event_time
                            .as_ref()
                            .map(|t| {
                                (t.seconds.max(0) as u64)
                                    .saturating_mul(1000)
                                    .saturating_add((t.nanos.max(0) as u64) / 1_000_000)
                            })
                            .unwrap_or(0),
                    };
                    if to.schedule_to_close_ms.is_some()
                        || to.schedule_to_start_ms.is_some()
                        || to.start_to_close_ms.is_some()
                        || to.heartbeat_ms.is_some()
                    {
                        m.activity_timeouts.insert((cb, id), to);
                    }
                    if let Some(ref hdr) = a.header {
                        if !hdr.fields.is_empty() {
                            m.activity_headers.insert((cb, id), hdr.clone());
                        }
                    }
                    if let Some(ref prio) = a.priority {
                        m.activity_priorities.insert((cb, id), prio.clone());
                    }
                }
            }
            Some(history_event::Attributes::ActivityTaskStartedEventAttributes(ref a)) => {
                if let Some(&(cb, id)) = sched_eid_to_act.get(&a.scheduled_event_id) {
                    let meta_att = m.activity_attempts.entry((cb, id)).or_default();
                    if !a.identity.is_empty() {
                        meta_att.started_identity = a.identity.clone();
                    }
                    if let Some(ref f) = a.last_failure {
                        meta_att.retry_last_failure = Some(f.clone());
                        m.activity_last_failures.insert((cb, id), f.clone());
                    }
                }
            }
            Some(history_event::Attributes::ActivityTaskCompletedEventAttributes(ref a)) => {
                if let Some(&(cb, id)) = sched_eid_to_act.get(&a.scheduled_event_id) {
                    if !a.identity.is_empty() {
                        m.activity_attempts
                            .entry((cb, id))
                            .or_default()
                            .closed_identity = Some(a.identity.clone());
                    }
                }
            }
            Some(history_event::Attributes::ActivityTaskFailedEventAttributes(ref a)) => {
                if let Some(&(cb, id)) = sched_eid_to_act.get(&a.scheduled_event_id) {
                    if !a.identity.is_empty() {
                        m.activity_attempts
                            .entry((cb, id))
                            .or_default()
                            .closed_identity = Some(a.identity.clone());
                    }
                }
            }
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref a)) => {
                if let Some(&seq_id) = sig_steps.get(sig_idx) {
                    sig_idx += 1;
                    if !a.signal_name.is_empty() {
                        m.signal_names.insert(seq_id, a.signal_name.clone());
                    }
                    if !a.identity.is_empty() {
                        m.signal_identities.insert(seq_id, a.identity.clone());
                    }
                    if let Some(ref hdr) = a.header {
                        if !hdr.fields.is_empty() {
                            m.signal_headers.insert(seq_id, hdr.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    m.stripped_on_close = false;
    m
}

fn load_base_run<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    meta_map: &HashMap<u128, WorkflowMeta>,
    key: ExecutionKey,
    now: u64,
) -> Result<BaseRun, Status> {
    ensure_hot_if_cold_checked(core, driver, key, now)?;
    let Some(slot) = core
        .get_execution(&key)
        .filter(|s| s.status != ExecutionStatus::Pruned)
        .cloned()
    else {
        if core.get_archived_terminal(&key).is_some() {
            return Err(Status::failed_precondition(
                "workflow history has been archived out of memory; a reset needs the run's full history and cannot start from an archived run",
            ));
        }
        return Err(Status::not_found("workflow execution not found"));
    };
    let steps = lineage_steps(core, &slot);
    let hydrated_meta_owned: Option<WorkflowMeta> = meta_map.get(&key.root_exec_id).map(|m| {
        if m.stripped_on_close {
            hydrate_stripped_meta_if_needed(core, driver, m, key.branch_id, &steps)
        } else {
            m.clone()
        }
    });
    let meta = hydrated_meta_owned.as_ref();
    let run_id = format_run_id_for_root(key.root_exec_id, key.branch_id);
    let empty_names = HashMap::new();
    let empty_custom_ids = HashMap::new();
    let empty_sigs = HashMap::new();
    let empty_policies = HashMap::new();
    let empty_timeouts = HashMap::new();
    let event_step_seqs = RefCell::new(Vec::new());
    let mut run_links = make_run_links(meta);
    run_links.event_step_seqs = Some(&event_step_seqs);
    if core.wal.local_durable_lsn().unwrap_or(0) < slot.pending_commit_lsn {
        let _ = core.drain_wal_in_flight(driver);
    }
    let mut cas_read_err: Option<String> = None;
    let (history, _, _) = synthesize_temporal_history_full(
        &core.dag,
        &slot,
        &run_id,
        run_links,
        meta.map_or("", |m| m.workflow_type_name.as_str()),
        meta.map_or("", |m| m.task_queue_name.as_str()),
        meta.map_or(&empty_names, |m| &m.activity_names),
        meta.map_or(&empty_custom_ids, |m| &m.activity_custom_ids),
        meta.map_or(&empty_sigs, |m| &m.signal_names),
        meta.map_or(&empty_policies, |m| &m.activity_policies),
        meta.map_or(&empty_timeouts, |m| &m.activity_timeouts),
        None,
        HistoryTailMode::ExternalRead,
        |ticket| {
            let mut blob = vec![0u8; ticket.byte_len as usize];
            match core.cas.get_blob_into(driver, &mut core.pool, ticket, &mut blob) {
                Ok(()) => Some(blob),
                Err(e) => {
                    cas_read_err.get_or_insert_with(|| e.to_string());
                    None
                }
            }
        },
    );
    if let Some(err) = cas_read_err {
        return Err(Status::data_loss(format!(
            "workflow history payload could not be read for reset: {err}"
        )));
    }
    Ok(BaseRun {
        steps,
        events: history.events,
        event_step_seqs: event_step_seqs.into_inner(),
    })
}

// ============================================================================
// Metadata of the new run
// ============================================================================

/// The value a step written on branch `chunk_branch` of a run on `run_branch` resolves for `id`,
/// in the order the history synthesizer looks it up.
fn lineage_value<V>(
    map: &HashMap<(u32, u32), V>,
    chunk_branch: u32,
    run_branch: u32,
    id: u32,
) -> Option<&V> {
    map.get(&(chunk_branch, id))
        .or_else(|| map.get(&(run_branch, id)))
        .or_else(|| map.get(&(0, id)))
}

fn copy_lineage_value<V: Clone>(
    from: &HashMap<(u32, u32), V>,
    to: &mut HashMap<(u32, u32), V>,
    chunk_branch: u32,
    run_branch: u32,
    id: u32,
) {
    if let Some(v) = lineage_value(from, chunk_branch, run_branch, id) {
        to.insert((0, id), v.clone());
    }
}

/// Metadata for the run a reset creates: the base run's, reduced to what its first `prefix_len`
/// steps refer to and moved onto a trunk.
#[allow(clippy::too_many_arguments)]
fn build_reset_meta<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    base: &WorkflowMeta,
    base_key: ExecutionKey,
    prefix: &[(u32, HotStepEntry)],
    run_seq: u32,
    start_request_id: String,
    now: u64,
) -> Result<WorkflowMeta, Status> {
    let run_branch = base_key.branch_id;
    let mut m = WorkflowMeta::new_base(
        base.namespace.clone(),
        base.workflow_id.clone(),
        base.workflow_type_name.clone(),
        base.task_queue_name.clone(),
        start_request_id,
        base.first_execution_run_id.clone(),
        base.continued_execution_run_id.clone(),
        base.parent_link.clone(),
        run_seq,
        now,
    );
    m.header = base.header.clone();
    m.last_completion_result = base.last_completion_result.clone();
    m.continued_failure = base.continued_failure.clone();
    m.priority = base.priority.clone();
    m.user_metadata = base.user_metadata.clone();
    m.workflow_execution_timeout_ms = base.workflow_execution_timeout_ms;
    m.workflow_run_timeout_ms = base.workflow_run_timeout_ms;
    m.workflow_task_timeout_ms = base.workflow_task_timeout_ms;
    m.start_attempt = base.start_attempt;
    m.start_identity = base.start_identity.clone();
    m.cron_schedule = base.cron_schedule.clone();
    m.workflow_retry_policy = base.workflow_retry_policy.clone();
    m.first_wft_backoff_ms = base.first_wft_backoff_ms;
    m.signal_req_ids = base.signal_req_ids.clone();
    m.cancel_req_ids = base.cancel_req_ids.clone();
    m.memo = base.memo.clone();
    m.search_attributes = base.search_attributes.clone();
    m.fidelity = base.fidelity.for_reset_prefix(prefix, run_branch);

    let mut memo_now = base.memo.clone();
    let mut search_attrs_now = base.search_attributes.clone();
    let mut memo_changed = false;
    let mut search_attrs_changed = false;
    for (chunk_branch, step) in prefix {
        let (cb, id, seq) = (*chunk_branch, step.activity_or_timer_id, step.step_seq);
        copy_lineage_value(&base.wft_started_overrides, &mut m.wft_started_overrides, cb, run_branch, seq);
        copy_lineage_value(&base.wft_sdk_metadata, &mut m.wft_sdk_metadata, cb, run_branch, seq);
        copy_lineage_value(&base.step_cmd_meta, &mut m.step_cmd_meta, cb, run_branch, seq);
        copy_lineage_value(&base.recorded_wft_failures, &mut m.recorded_wft_failures, cb, run_branch, seq);
        copy_lineage_value(&base.wft_turn_notes, &mut m.wft_turn_notes, cb, run_branch, seq);
        copy_lineage_value(&base.sticky_after_turn, &mut m.sticky_after_turn, cb, run_branch, seq);
        copy_lineage_value(&base.sticky_before_step, &mut m.sticky_before_step, cb, run_branch, seq);
        match step.kind {
            FusedStepKind::ActivityScheduled => {
                copy_lineage_value(&base.activity_names, &mut m.activity_names, cb, run_branch, id);
                copy_lineage_value(&base.activity_task_queues, &mut m.activity_task_queues, cb, run_branch, id);
                copy_lineage_value(&base.activity_policies, &mut m.activity_policies, cb, run_branch, id);
                copy_lineage_value(&base.activity_timeouts, &mut m.activity_timeouts, cb, run_branch, id);
                copy_lineage_value(&base.activity_headers, &mut m.activity_headers, cb, run_branch, id);
                copy_lineage_value(&base.activity_priorities, &mut m.activity_priorities, cb, run_branch, id);
                copy_lineage_value(&base.activity_orig_options, &mut m.activity_orig_options, cb, run_branch, id);
                copy_lineage_value(&base.activity_start_delays, &mut m.activity_start_delays, cb, run_branch, id);
                if let Some(custom) = lineage_value(&base.activity_custom_ids, cb, run_branch, id) {
                    m.activity_custom_ids.insert((0, id), custom.clone());
                    m.activity_str_to_num.insert((0, custom.clone()), id);
                    let next = m.next_custom_act_seq.entry(0).or_insert(1_000_001);
                    *next = (*next).max(id.saturating_add(1));
                }
            }
            FusedStepKind::TimerStarted => {
                if let Some(custom) = lineage_value(&base.timer_custom_ids, cb, run_branch, id) {
                    m.timer_custom_ids.insert((0, id), custom.clone());
                    m.timer_str_to_num.insert((0, custom.clone()), id);
                    let next = m.next_custom_timer_seq.entry(0).or_insert(1_000_001);
                    *next = (*next).max(id.saturating_add(1));
                }
            }
            // The copied close shows the workers of the activity's last attempt and the
            // failure it was retried after. An activity still open at the reset point starts
            // over from its first attempt with nothing recorded.
            FusedStepKind::ActivityCompleted
            | FusedStepKind::ActivityFailed
            | FusedStepKind::ActivityTimedOut
            | FusedStepKind::ActivityCanceled => {
                copy_lineage_value(&base.activity_attempts, &mut m.activity_attempts, cb, run_branch, id);
                if step.kind == FusedStepKind::ActivityTimedOut {
                    copy_lineage_value(
                        &base.activity_heartbeat_details,
                        &mut m.activity_heartbeat_details,
                        cb,
                        run_branch,
                        id,
                    );
                }
            }
            FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                if let Some(custom) = m.timer_custom_ids.get(&(0, id)).cloned() {
                    m.timer_str_to_num.remove(&(0, custom));
                }
            }
            FusedStepKind::WorkflowSignaled => {
                if let Some(name) = base.signal_names.get(&id) {
                    m.signal_names.insert(id, name.clone());
                }
                if let Some(identity) = base.signal_identities.get(&id) {
                    m.signal_identities.insert(id, identity.clone());
                }
                if let Some(header) = base.signal_headers.get(&id) {
                    m.signal_headers.insert(id, header.clone());
                }
                m.next_signal_seq = m.next_signal_seq.max(id.saturating_add(1));
            }
            FusedStepKind::ChildWorkflowInitiated => {
                m.next_child_seq = m.next_child_seq.max(id.saturating_add(1));
            }
            FusedStepKind::SignalExternalInitiated => {
                m.next_ext_sig_seq = m.next_ext_sig_seq.max(id.saturating_add(1));
            }
            FusedStepKind::CancelExternalInitiated => {
                m.next_ext_cancel_seq = m.next_ext_cancel_seq.max(id.saturating_add(1));
            }
            FusedStepKind::UpsertSearchAttributes => {
                let raw = step_payload(core, driver, step)?;
                if let Some(memo_bytes) = raw.strip_prefix(FLUX_MOD_PROPS_V1_PREFIX) {
                    if let Ok(upserted) = Memo::decode(memo_bytes) {
                        merge_upserted_memo(&mut memo_now, &upserted);
                        memo_changed = true;
                    }
                } else if let Ok(cmd) =
                    UpsertWorkflowSearchAttributesCommandAttributes::decode(raw.as_slice())
                {
                    if let Some(upserted) = cmd.search_attributes {
                        search_attrs_now
                            .get_or_insert_with(SearchAttributes::default)
                            .indexed_fields
                            .extend(upserted.indexed_fields);
                        search_attrs_changed = true;
                    }
                }
            }
            _ => {}
        }
    }
    if memo_changed {
        m.branch_memo.insert(0, memo_now);
    }
    if search_attrs_changed {
        m.branch_search_attributes.insert(0, search_attrs_now);
    }
    Ok(m)
}

/// The base run's record of child `child_seq`, or one rebuilt from the step that started it when
/// the base run has since seen the child close.
fn inherited_child_entry<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    base: &WorkflowMeta,
    prefix: &[(u32, HotStepEntry)],
    child_seq: u32,
) -> Result<ActiveChildEntry, Status> {
    if let Some(entry) = base.active_children.get(&child_seq) {
        return Ok(ActiveChildEntry {
            parent_branch_id: 0,
            ..entry.clone()
        });
    }
    let init_step = prefix
        .iter()
        .map(|(_, s)| s)
        .find(|s| {
            s.kind == FusedStepKind::ChildWorkflowInitiated && s.activity_or_timer_id == child_seq
        })
        .ok_or_else(|| Status::internal("child workflow has no initiated step in the prefix"))?;
    let raw = step_payload(core, driver, init_step)?;
    let attrs = StartChildWorkflowExecutionCommandAttributes::decode(raw.as_slice())
        .map_err(|e| Status::data_loss(format!("child initiated event does not decode: {e}")))?;
    Ok(ActiveChildEntry {
        child_seq,
        parent_branch_id: 0,
        namespace: if attrs.namespace.is_empty() {
            base.namespace.clone()
        } else {
            attrs.namespace
        },
        workflow_id: attrs.workflow_id,
        run_id: String::new(),
        workflow_type_name: attrs.workflow_type.map(|w| w.name).unwrap_or_default(),
        initiated_event_id: 1,
        parent_close_policy: attrs.parent_close_policy,
    })
}

/// Rebuild the update registry of the new run from the update events in its copied history.
fn restore_updates_from_prefix<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    updates: &mut ShardUpdateState,
    new_key: ExecutionKey,
    workflow_id: &str,
    new_run_id: &str,
    prefix: &[(u32, HotStepEntry)],
) -> Result<(), Status> {
    let exec = (new_key.root_exec_id, new_key.branch_id);
    let mut id_by_seq: HashMap<u32, String> = HashMap::new();
    for (_, step) in prefix {
        let upd_seq = step.activity_or_timer_id.max(1);
        match step.kind {
            FusedStepKind::WorkflowUpdateAccepted => {
                let raw = step_payload(core, driver, step)?;
                let Ok(accepted) =
                    WorkflowExecutionUpdateAcceptedEventAttributes::decode(raw.as_slice())
                else {
                    continue;
                };
                let update_id = accepted.protocol_instance_id.clone();
                id_by_seq.insert(upd_seq, update_id.clone());
                let next = updates.next_seq_by_exec.entry(exec).or_insert(1);
                *next = (*next).max(upd_seq + 1);
                updates.order_by_exec.entry(exec).or_default().push(update_id.clone());
                updates.entries.insert(
                    (exec.0, exec.1, update_id.clone()),
                    UpdateTrackerEntry {
                        upd_seq,
                        workflow_id: workflow_id.to_string(),
                        run_id: new_run_id.to_string(),
                        update_id,
                        request_msg_id: accepted.accepted_request_message_id,
                        request: accepted.accepted_request.unwrap_or_default(),
                        sequencing_event_id: accepted.accepted_request_sequencing_event_id,
                        stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
                        closed_without_completing: false,
                        aborted_reason: None,
                        outcome: None,
                        accepted_waiters: Vec::new(),
                        completed_waiters: Vec::new(),
                        poll_accepted_waiters: Vec::new(),
                        poll_completed_waiters: Vec::new(),
                    },
                );
            }
            FusedStepKind::WorkflowUpdateCompleted => {
                let raw = step_payload(core, driver, step)?;
                let Ok(completed) =
                    WorkflowExecutionUpdateCompletedEventAttributes::decode(raw.as_slice())
                else {
                    continue;
                };
                let update_id = completed
                    .meta
                    .as_ref()
                    .map(|meta| meta.update_id.clone())
                    .filter(|id| !id.is_empty())
                    .or_else(|| id_by_seq.get(&upd_seq).cloned());
                let Some(entry) =
                    update_id.and_then(|id| updates.entries.get_mut(&(exec.0, exec.1, id)))
                else {
                    continue;
                };
                entry.stage = UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
                entry.outcome = completed.outcome;
                entry.request = UpdateRequest::default();
            }
            _ => {}
        }
    }
    Ok(())
}

// ============================================================================
// The reset
// ============================================================================

/// The mutable shard state a reset works on.
pub(super) struct ResetCtx<'a, D: IoDriver> {
    pub(super) core: &'a mut ShardCore,
    pub(super) driver: &'a mut D,
    pub(super) meta_map: &'a mut HashMap<u128, WorkflowMeta>,
    pub(super) latest_root_by_wf: &'a mut HashMap<(String, String), (u128, u32)>,
    pub(super) run_id_to_root: &'a mut HashMap<String, (u128, u32)>,
    pub(super) query_state: &'a mut ShardQueryState,
    pub(super) meta_journal: &'a mut MetaJournal,
    pub(super) buffered_ops: &'a mut HashMap<ExecutionKey, VecDeque<BufferedExternalOp>>,
    pub(super) now: u64,
}

/// What the shard loop still has to do once a reset has been applied.
pub(super) struct ResetOutcome {
    pub(super) run_id: String,
    /// LSN whose quorum commit makes the reset durable.
    pub(super) commit_lsn: u64,
    /// Calls that were waiting on a run the reset closed and are to be processed again.
    pub(super) requeue: Vec<ShardRpcCommand>,
    pub(super) deferred: Vec<DeferredCrossShardOp>,
}

fn clone_error_to_status(e: std::io::Error) -> Status {
    match e.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData => {
            Status::failed_precondition(format!("workflow history cannot be reset: {e}"))
        }
        std::io::ErrorKind::WouldBlock => Status::unavailable(e.to_string()),
        _ => io_err_to_status(e),
    }
}

fn is_open(core: &ShardCore, key: &ExecutionKey) -> bool {
    core.get_execution(key)
        .is_some_and(|s| !s.status.is_terminal() && s.status != ExecutionStatus::Pruned)
        || core.is_cold_sleeping(key)
}

fn exists_in_core(core: &ShardCore, key: &ExecutionKey) -> bool {
    core.get_execution(key).is_some()
        || core.is_cold_sleeping(key)
        || core.get_archived_terminal(key).is_some()
}

/// The runs a reset request names: the base run, and the root that is current for its workflow id.
struct ResetTarget {
    ns_norm: String,
    workflow_id: String,
    base_key: ExecutionKey,
    current_root: u128,
    current_seq: u32,
}

fn locate_runs<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    req: &ws_v1::ResetWorkflowExecutionRequest,
) -> Result<ResetTarget, Status> {
    let exec = req.workflow_execution.clone().unwrap_or_default();
    let ns_norm = normalize_ns(&req.namespace);
    let base_key = resolve_exec_key_live(
        &req.namespace,
        &exec.workflow_id,
        &exec.run_id,
        cx.core,
        cx.meta_map,
        cx.latest_root_by_wf,
        cx.run_id_to_root,
    );
    if is_explicit_run_mismatch(
        &req.namespace,
        &exec.workflow_id,
        &exec.run_id,
        base_key,
        cx.meta_map,
    ) {
        return Err(Status::not_found("workflow execution run_id not found"));
    }
    let base_meta = cx
        .meta_map
        .get(&base_key.root_exec_id)
        .filter(|m| !m.workflow_id.starts_with(STANDALONE_ACT_WF_PREFIX))
        .ok_or_else(|| Status::not_found("workflow execution not found"))?;
    if !exists_in_core(cx.core, &base_key) {
        return Err(Status::not_found("workflow execution not found"));
    }
    let workflow_id = base_meta.workflow_id.clone();
    let (current_root, current_seq) = cx
        .latest_root_by_wf
        .get(&(ns_norm.clone(), workflow_id.clone()))
        .copied()
        .unwrap_or((base_key.root_exec_id, base_meta.run_seq));
    Ok(ResetTarget {
        ns_norm,
        workflow_id,
        base_key,
        current_root,
        current_seq,
    })
}

fn branch_keys_of_root(
    meta_map: &HashMap<u128, WorkflowMeta>,
    namespace_id: u32,
    root_exec_id: u128,
) -> impl Iterator<Item = ExecutionKey> {
    let branches = meta_map
        .get(&root_exec_id)
        .map_or(1, |m| m.next_branch_id.max(1));
    (0..branches).map(move |branch_id| ExecutionKey {
        namespace_id,
        root_exec_id,
        branch_id,
    })
}

/// The root id of the next run of the target's workflow id. An execution left under that id by a
/// reset that was interrupted before it registered the run is removed first.
fn allocate_new_root<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    target: &ResetTarget,
) -> Result<(u128, u32), Status> {
    let wf_key = (target.ns_norm.clone(), target.workflow_id.clone());
    let deleted_floor = cx.meta_journal.deleted_wf_seq.get(&wf_key).copied().unwrap_or(0);
    let run_seq = target.current_seq.max(deleted_floor).wrapping_add(1);
    let first_root = hash_ns_workflow_root(&target.ns_norm, &target.workflow_id);
    let new_root = first_root ^ ((run_seq as u128) << 64);
    if cx.meta_map.contains_key(&new_root) {
        return Err(Status::aborted(
            "the next run of this workflow id is already registered; retry",
        ));
    }
    let new_key = ExecutionKey {
        namespace_id: target.base_key.namespace_id,
        root_exec_id: new_root,
        branch_id: 0,
    };
    if exists_in_core(cx.core, &new_key) {
        cx.core
            .prune_branch(cx.driver, new_key)
            .map_err(io_err_to_status)?;
    }
    Ok((new_root, run_seq))
}

/// Signals and updates the continue-as-new successors of the base run received. Temporal reapplies
/// them along the chain up to the current run. A successor whose history is no longer in memory
/// ends the walk.
fn collect_reapplied_from_successors<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    target: &ResetTarget,
    exclude: ReapplyExclusions,
    out: &mut Vec<Reapplied>,
) -> Result<(), Status> {
    if target.base_key.branch_id != 0 {
        return Ok(());
    }
    let mut root = target.base_key.root_exec_id;
    for _ in 0..MAX_REAPPLY_CHAIN_HOPS {
        let Some(next_root) = cx
            .meta_map
            .get(&root)
            .and_then(|m| m.next_execution_run_id.as_ref())
            .and_then(|run_id| cx.run_id_to_root.get(run_id))
            .map(|&(next_root, _)| next_root)
        else {
            return Ok(());
        };
        let next_key = ExecutionKey {
            namespace_id: target.base_key.namespace_id,
            root_exec_id: next_root,
            branch_id: 0,
        };
        ensure_hot_if_cold_checked(cx.core, cx.driver, next_key, cx.now)?;
        let Some(slot) = cx.core.get_execution(&next_key).cloned() else {
            return Ok(());
        };
        let steps = lineage_steps(cx.core, &slot);
        let next_meta_owned = cx.meta_map.get(&next_root).map(|m| {
            if m.stripped_on_close {
                hydrate_stripped_meta_if_needed(cx.core, cx.driver, m, 0, &steps)
            } else {
                m.clone()
            }
        });
        collect_reapplied(
            cx.core,
            cx.driver,
            next_meta_owned.as_ref(),
            &steps,
            0,
            exclude,
            None,
            out,
        )?;
        root = next_root;
    }
    Ok(())
}

/// Record on the new run what the reset carries over, in the order the base run recorded it.
fn apply_reapplied<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    new_key: ExecutionKey,
    new_run_id: &str,
    new_meta: &mut WorkflowMeta,
    reapplied: Vec<Reapplied>,
    commit_lsn: &mut u64,
) -> Result<(), Status> {
    for item in reapplied {
        let lsn = match item {
            Reapplied::Signal(signal) => reapply_signal(cx, new_key, new_meta, signal)?,
            Reapplied::ChildEvent(ev) => reapply_child_event(cx, new_key, new_meta, ev)?,
            Reapplied::Update(request) => {
                reapply_update(cx, new_key, new_run_id, new_meta, request);
                continue;
            }
        };
        *commit_lsn = (*commit_lsn).max(lsn);
    }
    Ok(())
}

fn reapply_signal<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    new_key: ExecutionKey,
    new_meta: &mut WorkflowMeta,
    signal: ReappliedSignal,
) -> Result<u64, Status> {
    let sig_seq = new_meta.next_signal_seq;
    let lsn = cx
        .core
        .signal_workflow(cx.driver, new_key, sig_seq, &signal.payload, cx.now)
        .map_err(io_err_to_status)?;
    new_meta.signal_names.insert(sig_seq, signal.name);
    if !signal.identity.is_empty() {
        new_meta.signal_identities.insert(sig_seq, signal.identity);
    }
    if let Some(header) = signal.header.filter(|h| !h.fields.is_empty()) {
        new_meta.signal_headers.insert(sig_seq, header);
    }
    if !signal.request_id.is_empty() {
        new_meta.fidelity.signal_origins.insert(
            sig_seq,
            crate::history_synth::SignalOrigin {
                request_id: signal.request_id,
                external_workflow_execution: None,
            },
        );
    }
    new_meta.next_signal_seq = sig_seq + 1;
    Ok(lsn)
}

fn reapply_child_event<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    new_key: ExecutionKey,
    new_meta: &mut WorkflowMeta,
    ev: ReappliedChildEvent,
) -> Result<u64, Status> {
    let wal_kind = child_event_wal_kind(ev.step_kind)
        .ok_or_else(|| Status::internal("reapplied step is not a child workflow event"))?;
    let lsn = cx
        .core
        .record_external_seq_event(
            cx.driver,
            new_key,
            ev.child_seq,
            &ev.payload,
            wal_kind,
            ev.step_kind,
            cx.now,
        )
        .map_err(io_err_to_status)?;
    if closes_child(ev.step_kind) {
        new_meta.active_children.remove(&ev.child_seq);
        new_meta.reset.inherited_child_parents.remove(&ev.child_seq);
        return Ok(lsn);
    }
    let started_run_id = ChildWorkflowExecutionStartedEventAttributes::decode(ev.payload.as_slice())
        .ok()
        .and_then(|a| a.workflow_execution)
        .map(|e| e.run_id);
    if let (Some(run_id), Some(entry)) =
        (started_run_id, new_meta.active_children.get_mut(&ev.child_seq))
    {
        entry.run_id = run_id;
    }
    Ok(lsn)
}

/// Admit an update the base run accepted after the reset point, for the next workflow task of the
/// new run to deliver again.
fn reapply_update<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    new_key: ExecutionKey,
    new_run_id: &str,
    new_meta: &mut WorkflowMeta,
    request: UpdateRequest,
) {
    let update_id = update_id_of(&request).to_string();
    let already_known = cx.query_state.updates.entries.contains_key(&(
        new_key.root_exec_id,
        new_key.branch_id,
        update_id.clone(),
    ));
    if update_id.is_empty() || already_known {
        return;
    }
    admit_reapplied_update(
        &mut cx.query_state.updates,
        new_key,
        &new_meta.workflow_id,
        new_run_id,
        request.clone(),
    );
    new_meta.reset.reapplied_updates.push(request);
}

/// Queue again, with a fresh schedule time, every activity the copied history left open.
fn requeue_open_activities<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    new_key: ExecutionKey,
    new_meta: &mut WorkflowMeta,
    prefix: &[(u32, HotStepEntry)],
) -> Result<(), Status> {
    let Some(slot) = cx.core.get_execution(&new_key).cloned() else {
        return Err(Status::internal("reset run disappeared before it was registered"));
    };
    for &activity_id in &slot.extra_act_ids[..slot.extra_act_count as usize] {
        let scheduled = prefix.iter().map(|(_, s)| s).rev().find(|s| {
            s.kind == FusedStepKind::ActivityScheduled && s.activity_or_timer_id == activity_id
        });
        if let Some(step) = scheduled {
            let input = step_payload(cx.core, cx.driver, step)?;
            new_meta.activity_inputs.insert((0, activity_id), input);
        }
        if let Some(timeouts) = new_meta.activity_timeouts.get_mut(&(0, activity_id)) {
            timeouts.scheduled_at_ms = cx.now;
        }
        let spec = build_deadline_spec(
            new_meta.activity_timeouts.get(&(0, activity_id)).copied(),
            new_meta.activity_policies.get(&(0, activity_id)),
            cx.now,
        );
        cx.core
            .rehydrate_activity_deadline(cx.driver, &new_key, activity_id, spec, cx.now)
            .map_err(io_err_to_status)?;
    }
    Ok(())
}

/// Terminate the open runs of the workflow id's current root, as the resetter.
///
/// A parent workflow is not told: the run the reset creates reports to it instead. Children of
/// the base run are left running, because the new run inherits those its history started;
/// children of any other run get their parent close policy.
#[allow(clippy::too_many_arguments)]
fn terminate_current_runs<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    target: &ResetTarget,
    reason: &str,
    outcome: &mut ResetOutcome,
) -> Result<(), Status> {
    let term_bytes = WorkflowExecutionTerminatedEventAttributes {
        reason: reason.to_string(),
        details: None,
        identity: IDENTITY_RESETTER.to_string(),
    }
    .encode_to_vec();
    let current_keys: Vec<ExecutionKey> = branch_keys_of_root(
        cx.meta_map,
        target.base_key.namespace_id,
        target.current_root,
    )
    .collect();
    for &key in &current_keys {
        ensure_hot_if_cold_checked(cx.core, cx.driver, key, cx.now)?;
    }
    for key in current_keys {
        if !is_open(cx.core, &key) {
            continue;
        }
        fail_started_wft_before_server_close(cx.core, cx.meta_map, cx.meta_journal, key, cx.now);
        fidelity_records::snapshot_pending_activities_before_close(
            cx.core,
            cx.meta_map,
            cx.meta_journal,
            key,
            &[],
            cx.now,
        );
        let lsn = cx
            .core
            .terminate_workflow(cx.driver, key, &term_bytes, cx.now)
            .map_err(io_err_to_status)?;
        outcome.commit_lsn = outcome.commit_lsn.max(lsn);
        archive_closed_history_to_cas_or_meta(
            cx.core,
            cx.driver,
            key,
            cx.meta_map,
            cx.meta_journal,
        );
        ShardEdgeHandle::abort_buffered_ops_on_close(key, cx.buffered_ops, &mut outcome.requeue);
        clear_branch_activity_ephemeral_meta(
            cx.meta_map,
            cx.meta_journal,
            key.root_exec_id,
            key.branch_id,
        );
        cx.query_state.updates.fail_uncompleted_on_close(
            key,
            crate::grpc_server::ABORTED_BY_CLOSING_WORKFLOW_MSG,
        );
        if key == target.base_key {
            release_children_of_reset_run(cx, key);
        } else {
            outcome.deferred.extend(collect_parent_close_policy_for_children(
                key,
                cx.meta_map,
                cx.meta_journal,
                &mut cx.query_state.pending_close_policies,
                cx.now,
            ));
        }
        cx.query_state.dirty_vis_keys.push(key);
        cx.query_state.dirty_index_keys.push(key);
    }
    Ok(())
}

/// Drop the base run's record of its open children without applying their parent close policy.
fn release_children_of_reset_run<D: IoDriver>(cx: &mut ResetCtx<'_, D>, key: ExecutionKey) {
    let Some(m) = cx.meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    let released: Vec<u32> = m
        .active_children
        .values()
        .filter(|c| c.parent_branch_id == key.branch_id)
        .map(|c| c.child_seq)
        .collect();
    for child_seq in released {
        m.active_children.remove(&child_seq);
        cx.meta_journal
            .append_active_child_remove(key.root_exec_id, child_seq);
    }
}

/// Apply a reset. On an error nothing is left behind: the checks run before the first write, and
/// a failure after the history copy removes the copy.
fn execute<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    req: &ws_v1::ResetWorkflowExecutionRequest,
) -> Result<ResetOutcome, Status> {
    if !req.post_reset_operations.is_empty() {
        return Err(Status::unimplemented(
            "post_reset_operations are not supported",
        ));
    }
    let target = locate_runs(cx, req)?;

    // A retry of a reset that already happened answers with the run it created.
    let current_meta = cx.meta_map.get(&target.current_root);
    if !req.request_id.is_empty()
        && current_meta.is_some_and(|m| m.start_request_id == req.request_id)
    {
        let current_key = ExecutionKey {
            namespace_id: target.base_key.namespace_id,
            root_exec_id: target.current_root,
            branch_id: 0,
        };
        return Ok(ResetOutcome {
            run_id: format_run_id_for_root(target.current_root, 0),
            commit_lsn: cx
                .core
                .get_execution(&current_key)
                .map_or(0, |s| s.created_lsn.max(s.pending_commit_lsn)),
            requeue: Vec::new(),
            deferred: Vec::new(),
        });
    }

    let exclude = ReapplyExclusions::from_request(req);
    let base = load_base_run(cx.core, cx.driver, cx.meta_map, target.base_key, cx.now)?;
    let cut = select_reset_cut(
        &base.events,
        &base.event_step_seqs,
        req.workflow_task_finish_event_id,
    )?;
    let prefix_len = cut.prefix_len;
    let prefix_end = base
        .steps
        .iter()
        .position(|(_, s)| s.step_seq >= prefix_len)
        .unwrap_or(base.steps.len());
    let prefix = &base.steps[..prefix_end];
    let open_children = open_children_at(&base.steps, prefix_len);

    let base_meta_raw = cx
        .meta_map
        .get(&target.base_key.root_exec_id)
        .cloned()
        .ok_or_else(|| Status::not_found("workflow execution not found"))?;
    let base_meta = if base_meta_raw.stripped_on_close {
        hydrate_stripped_meta_if_needed(
            cx.core,
            cx.driver,
            &base_meta_raw,
            target.base_key.branch_id,
            &base.steps,
        )
    } else {
        base_meta_raw
    };
    let mut reapplied = Vec::new();
    collect_reapplied(
        cx.core,
        cx.driver,
        Some(&base_meta),
        &base.steps,
        prefix_len,
        exclude,
        Some(&open_children),
        &mut reapplied,
    )?;
    collect_reapplied_from_successors(cx, &target, exclude, &mut reapplied)?;

    let (new_root, run_seq) = allocate_new_root(cx, &target)?;
    let new_key = ExecutionKey {
        namespace_id: target.base_key.namespace_id,
        root_exec_id: new_root,
        branch_id: 0,
    };
    let new_run_id = format_run_id_for_root(new_root, 0);
    let base_run_id =
        format_run_id_for_root(target.base_key.root_exec_id, target.base_key.branch_id);
    let start_request_id = if req.request_id.is_empty() {
        base_meta.start_request_id.clone()
    } else {
        req.request_id.clone()
    };
    let mut new_meta = build_reset_meta(
        cx.core,
        cx.driver,
        &base_meta,
        target.base_key,
        prefix,
        run_seq,
        start_request_id,
        cx.now,
    )?;
    for &child_seq in open_children.keys() {
        let entry = inherited_child_entry(cx.core, cx.driver, &base_meta, prefix, child_seq)?;
        new_meta.active_children.insert(child_seq, entry);
        new_meta.reset.inherited_child_parents.insert(
            child_seq,
            base_meta
                .reset
                .parent_key_known_to_child(child_seq, target.base_key),
        );
    }
    let (base_original_run_id, base_points) = base_meta.reset.lineage_of(target.base_key);
    new_meta.reset.original_execution_run_id = base_original_run_id;
    new_meta.reset.points = base_points
        .iter()
        .filter(|p| p.at_step_seq < prefix_len)
        .cloned()
        .collect();
    new_meta.reset.points.push(build_reset_point(
        cut,
        &base_run_id,
        &new_run_id,
        &req.reason,
        cx.now,
    ));

    let clone_lsn = cx
        .core
        .clone_execution_prefix(cx.driver, target.base_key, new_root, prefix_len, cx.now)
        .map_err(clone_error_to_status)?;
    let mut outcome = ResetOutcome {
        run_id: new_run_id.clone(),
        commit_lsn: clone_lsn,
        requeue: Vec::new(),
        deferred: Vec::new(),
    };
    let finished = restore_updates_from_prefix(
        cx.core,
        cx.driver,
        &mut cx.query_state.updates,
        new_key,
        &new_meta.workflow_id,
        &new_run_id,
        prefix,
    )
    .and_then(|()| {
        apply_reapplied(
            cx,
            new_key,
            &new_run_id,
            &mut new_meta,
            reapplied,
            &mut outcome.commit_lsn,
        )
    })
    .and_then(|()| requeue_open_activities(cx, new_key, &mut new_meta, prefix))
    .and_then(|()| {
        terminate_current_runs(cx, &target, &req.reason, &mut outcome)
    });
    if let Err(status) = finished {
        discard_unregistered_run(cx, new_key);
        return Err(status);
    }
    // Temporal schedules the new run's workflow task after the events it reapplied.
    let resume_seq = cx
        .core
        .get_execution(&new_key)
        .map_or(prefix_len, |s| s.next_step_seq);
    if let Some(point) = new_meta.reset.points.last_mut() {
        point.resume_seq = resume_seq;
    }

    register_reset_run(cx, &target, new_key, &new_run_id, run_seq, new_meta);
    Ok(outcome)
}

/// Remove a copied run that could not be completed, so the reset can be tried again.
fn discard_unregistered_run<D: IoDriver>(cx: &mut ResetCtx<'_, D>, new_key: ExecutionKey) {
    let exec = (new_key.root_exec_id, new_key.branch_id);
    cx.query_state.updates.next_seq_by_exec.remove(&exec);
    for update_id in cx.query_state.updates.order_by_exec.remove(&exec).unwrap_or_default() {
        cx.query_state.updates.entries.remove(&(exec.0, exec.1, update_id));
    }
    // If this record cannot be written the WAL itself has failed and the shard halts; the next
    // reset of this workflow id removes whatever a restart brings back.
    let _ = cx.core.prune_branch(cx.driver, new_key);
}

/// Make the copied run the current run of its workflow id, in memory and in the journal.
fn register_reset_run<D: IoDriver>(
    cx: &mut ResetCtx<'_, D>,
    target: &ResetTarget,
    new_key: ExecutionKey,
    new_run_id: &str,
    run_seq: u32,
    new_meta: WorkflowMeta,
) {
    let new_root = new_key.root_exec_id;
    cx.meta_journal
        .append_root_snapshots(vec![(new_root, &new_meta)]);
    if new_meta.workflow_execution_timeout_ms.is_some() || new_meta.workflow_run_timeout_ms.is_some()
    {
        cx.query_state.deadline_roots.insert(new_root);
    }
    if !new_meta.active_children.is_empty() {
        cx.query_state.reconcile_roots.insert(new_root);
    }
    cx.latest_root_by_wf.insert(
        (target.ns_norm.clone(), target.workflow_id.clone()),
        (new_root, run_seq),
    );
    cx.run_id_to_root
        .insert(new_run_id.to_string(), (new_root, 0));
    cx.run_id_to_root
        .insert(format_legacy_v4_run_id_for_root(new_root, 0), (new_root, 0));
    cx.meta_map.insert(new_root, new_meta);

    let base_root = target.base_key.root_exec_id;
    if let Some(base) = cx.meta_map.get_mut(&base_root) {
        base.reset.successor_root = Some(new_root);
        cx.meta_journal.append_reset_successor(base_root, new_root);
    }
    cx.query_state.dirty_vis_keys.push(target.base_key);
    cx.query_state.dirty_vis_keys.push(new_key);
    cx.query_state.dirty_index_keys.push(target.base_key);
    cx.query_state.dirty_index_keys.push(new_key);
}

impl ShardEdgeHandle {
    /// Shard-loop arm for `ShardRpcCommand::ResetWorkflow`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_reset_workflow<D: IoDriver>(
        req: ws_v1::ResetWorkflowExecutionRequest,
        reply: oneshot::Sender<Result<ws_v1::ResetWorkflowExecutionResponse, Status>>,
        now: u64,
        shard_id: u32,
        replica_id: u8,
        core: &mut ShardCore,
        driver: &mut D,
        meta_map: &mut HashMap<u128, WorkflowMeta>,
        latest_root_by_wf: &mut HashMap<(String, String), (u128, u32)>,
        run_id_to_root: &mut HashMap<String, (u128, u32)>,
        query_state: &mut ShardQueryState,
        meta_journal: &mut MetaJournal,
        peer_stub: &mut Option<PeerNetBroadcaster>,
        cluster_txs: &mut Vec<PriorityShardSender>,
        outbound_scratch: &mut Vec<ReplicationMsg>,
        quorum_waiters: &mut Vec<QuorumWaiter>,
        buffered_ops: &mut HashMap<ExecutionKey, VecDeque<BufferedExternalOp>>,
        role_flag: &AtomicU8,
        leader_addr: &RwLock<Option<String>>,
        last_heartbeat_sent_ms: &mut u64,
        last_leader_contact_ms: &mut u64,
        notify_wf: &mut bool,
        notify_act: &mut bool,
        notify_done: &mut bool,
    ) {
        let applied = execute(
            &mut ResetCtx {
                core: &mut *core,
                driver: &mut *driver,
                meta_map: &mut *meta_map,
                latest_root_by_wf: &mut *latest_root_by_wf,
                run_id_to_root: &mut *run_id_to_root,
                query_state: &mut *query_state,
                meta_journal: &mut *meta_journal,
                buffered_ops: &mut *buffered_ops,
                now,
            },
            &req,
        );
        let ResetOutcome {
            run_id,
            commit_lsn,
            requeue,
            deferred,
        } = match applied {
            Ok(outcome) => outcome,
            Err(status) => {
                let _ = reply.send(Err(status));
                return;
            }
        };
        if let Err(e) = Self::seal_broadcast_and_reap(
            shard_id,
            core,
            driver,
            meta_journal,
            peer_stub.as_ref(),
            outbound_scratch,
        ) {
            let _ = reply.send(Err(e));
        } else {
            sync_shard_visibility_if_committed(core, driver, meta_map, query_state, commit_lsn);
            let txs = cluster_txs.to_vec();
            let net = peer_stub.clone();
            Self::complete_or_park_reply_on_quorum(
                core,
                meta_journal,
                commit_lsn,
                7,
                quorum_waiters,
                notify_wf,
                notify_act,
                notify_done,
                reply,
                move || {
                    dispatch_deferred_cross_shard_ops(replica_id, &txs, net.as_ref(), deferred);
                    ws_v1::ResetWorkflowExecutionResponse { run_id }
                },
            );
        }
        for cmd in requeue {
            Self::process_one_cmd(
                cmd,
                shard_id,
                replica_id,
                core,
                driver,
                meta_map,
                latest_root_by_wf,
                run_id_to_root,
                query_state,
                meta_journal,
                peer_stub,
                cluster_txs,
                outbound_scratch,
                quorum_waiters,
                buffered_ops,
                role_flag,
                leader_addr,
                last_heartbeat_sent_ms,
                last_leader_contact_ms,
                notify_wf,
                notify_act,
                notify_done,
            );
        }
    }
}

#[cfg(test)]
#[path = "reset_workflow_unit_tests.rs"]
mod unit_tests;
