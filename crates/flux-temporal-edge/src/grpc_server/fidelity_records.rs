//! Durable state behind fields of `DescribeWorkflowExecution` and the event history that the
//! DAG steps do not carry: who completed each workflow task, who asked for a cancellation,
//! where a signal came from, how a run in a chain was started, and how long a closed history
//! is. What an activity's previous attempt failed with is kept with its other attempt state
//! (`activity_parity`, frame kind 61).
//!
//! Journal frame in `.flux.meta`, tag 40. Builds that predate it skip unknown tags, so a
//! cluster upgraded one node at a time keeps replicating; an old node simply does not report
//! these fields:
//! `[40][root_exec_id u128][kind u8][a u32][b u32][payload ..]`

use super::*;
use crate::history_synth::{SignalOrigin, WftWorkerAttrs};
use std::collections::BTreeMap;

pub(super) const META_TAG_FIDELITY: u8 = 40;
const FIDELITY_HEADER_LEN: usize = 26;

/// `a` = branch, `b` = first step of the task; payload = `WorkflowTaskCompletedEventAttributes`.
const KIND_WFT_WORKER: u8 = 1;
/// `a` = branch, `b` = step; payload = `WorkflowExecutionCancelRequestedEventAttributes`.
const KIND_CANCEL_REQUEST: u8 = 2;
// Kind 3 is unassigned: it held an activity's previous failure on a branch that never
// shipped; that fact is journaled with the activity's attempt state (frame kind 61).
/// `a` = branch; payload = `[events i64][bytes i64]`.
const KIND_CLOSED_HISTORY: u8 = 4;
/// payload = `[initiator i32][flags u8]`.
const KIND_RUN_START: u8 = 5;
/// `a` = branch; payload = `[count u32]([len u32][PendingActivityInfo])*`.
const KIND_CLOSED_PENDING_ACTIVITIES: u8 = 6;

const RUN_START_FLAG_RUN_TIMEOUT_RECORDED: u8 = 1;

/// Identity Temporal's history service gives the requests it makes on a parent's behalf.
pub(super) const HISTORY_SERVICE_IDENTITY: &str = "history-service";
pub(super) const PARENT_CLOSE_POLICY_TERMINATE_REASON: &str = "by parent close policy";
pub(super) const DEFAULT_USER_TERMINATE_REASON: &str = "terminated by user via frontend";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ClosedHistoryStats {
    pub events: i64,
    pub bytes: i64,
}

#[derive(Clone, Default)]
pub(super) struct FidelityMeta {
    pub initiator: i32,
    pub run_timeout_recorded: bool,
    pub signal_origins: HashMap<u32, SignalOrigin>,
    pub cancel_requests: HashMap<(u32, u32), WorkflowExecutionCancelRequestedEventAttributes>,
    pub wft_workers: BTreeMap<(u32, u32), WftWorkerAttrs>,
    pub activity_cmd_flags: HashMap<(u32, u32), u8>,
    pub closed_history: HashMap<u32, ClosedHistoryStats>,
    pub closed_pending_activities: HashMap<u32, Vec<PendingActivityInfo>>,
}

impl FidelityMeta {
    /// Applies the part of a tag-40 frame that follows the root id.
    pub(super) fn apply_record(&mut self, rec: &[u8]) {
        if rec.len() < FIDELITY_HEADER_LEN - 17 {
            return;
        }
        let kind = rec[0];
        let a = u32::from_le_bytes(rec[1..5].try_into().unwrap());
        let b = u32::from_le_bytes(rec[5..9].try_into().unwrap());
        let payload = &rec[9..];
        match kind {
            KIND_WFT_WORKER => {
                if let Ok(attrs) = WorkflowTaskCompletedEventAttributes::decode(payload) {
                    self.wft_workers.insert(
                        (a, b),
                        WftWorkerAttrs {
                            identity: attrs.identity,
                            binary_checksum: attrs.binary_checksum,
                            worker_version: attrs.worker_version,
                            metering_metadata: attrs.metering_metadata,
                            worker_deployment_name: attrs.worker_deployment_name,
                        },
                    );
                }
            }
            KIND_CANCEL_REQUEST => {
                if let Ok(attrs) = WorkflowExecutionCancelRequestedEventAttributes::decode(payload)
                {
                    self.cancel_requests.insert((a, b), attrs);
                }
            }
            KIND_CLOSED_HISTORY if payload.len() >= 16 => {
                self.closed_history.insert(
                    a,
                    ClosedHistoryStats {
                        events: i64::from_le_bytes(payload[0..8].try_into().unwrap()),
                        bytes: i64::from_le_bytes(payload[8..16].try_into().unwrap()),
                    },
                );
            }
            KIND_RUN_START if payload.len() >= 5 => {
                self.initiator = i32::from_le_bytes(payload[0..4].try_into().unwrap());
                self.run_timeout_recorded = payload[4] & RUN_START_FLAG_RUN_TIMEOUT_RECORDED != 0;
            }
            KIND_CLOSED_PENDING_ACTIVITIES if payload.len() >= 4 => {
                let count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
                let mut cur = 4usize;
                let mut list = Vec::with_capacity(count.min(256));
                for _ in 0..count {
                    if cur + 4 > payload.len() {
                        break;
                    }
                    let len = u32::from_le_bytes(payload[cur..cur + 4].try_into().unwrap()) as usize;
                    cur += 4;
                    if cur + len > payload.len() {
                        break;
                    }
                    if let Ok(info) = PendingActivityInfo::decode(&payload[cur..cur + len]) {
                        list.push(info);
                    }
                    cur += len;
                }
                if !list.is_empty() {
                    self.closed_pending_activities.insert(a, list);
                }
            }
            _ => {}
        }
    }

    /// The last worker recorded on `branch_id`, which a new record is compared against.
    fn latest_wft_worker(&self, branch_id: u32) -> Option<&WftWorkerAttrs> {
        self.wft_workers
            .range((branch_id, 0)..=(branch_id, u32::MAX))
            .next_back()
            .map(|(_, attrs)| attrs)
    }
}

impl FidelityMeta {
    /// What a run created by a reset keeps of its base run's record: the facts its copied events
    /// show, for the steps of `prefix`, moved onto the new run's trunk as the reset moves the
    /// rest of the base run's metadata. Temporal's new run starts from a copy of those events,
    /// so they must render as they did in the base run.
    pub(super) fn for_reset_prefix(&self, prefix: &[(u32, HotStepEntry)], run_branch: u32) -> Self {
        let mut out = FidelityMeta {
            initiator: self.initiator,
            run_timeout_recorded: self.run_timeout_recorded,
            ..Default::default()
        };
        let mut worker_in_force: Option<&WftWorkerAttrs> = None;
        for &(chunk_branch, ref step) in prefix {
            let seq = step.step_seq;
            // A worker record holds until the next one on its branch; the copy keeps one record
            // per change, and an empty one where the base run had none in force.
            let worker = crate::history_synth::wft_worker_for(&self.wft_workers, chunk_branch, seq);
            if worker != worker_in_force {
                out.wft_workers
                    .insert((0, seq), worker.cloned().unwrap_or_default());
                worker_in_force = worker;
            }
            if let Some(attrs) = self
                .cancel_requests
                .get(&(chunk_branch, seq))
                .or_else(|| self.cancel_requests.get(&(run_branch, seq)))
            {
                out.cancel_requests.insert((0, seq), attrs.clone());
            }
            let id = step.activity_or_timer_id;
            match step.kind {
                FusedStepKind::WorkflowSignaled => {
                    if let Some(origin) = self.signal_origins.get(&id) {
                        out.signal_origins.insert(id, origin.clone());
                    }
                }
                FusedStepKind::ActivityScheduled => {
                    if let Some(&flags) = self
                        .activity_cmd_flags
                        .get(&(chunk_branch, id))
                        .or_else(|| self.activity_cmd_flags.get(&(run_branch, id)))
                        .or_else(|| self.activity_cmd_flags.get(&(0, id)))
                    {
                        out.activity_cmd_flags.insert((0, id), flags);
                    }
                }
                _ => {}
            }
        }
        out
    }
}

/// Applies the bytes that follow the request id in a tag-11 frame: the signal the request id
/// belongs to and, for a signal sent by a workflow, that workflow.
pub(super) fn apply_signal_origin_tail(m: &mut WorkflowMeta, request_id: &str, tail: &[u8]) {
    if tail.len() < 8 {
        return;
    }
    let sig_seq = u32::from_le_bytes(tail[0..4].try_into().unwrap());
    let wf_len = u16::from_le_bytes(tail[4..6].try_into().unwrap()) as usize;
    let run_len = u16::from_le_bytes(tail[6..8].try_into().unwrap()) as usize;
    if 8 + wf_len + run_len > tail.len() {
        return;
    }
    let external = (wf_len > 0).then(|| WorkflowExecution {
        workflow_id: String::from_utf8_lossy(&tail[8..8 + wf_len]).into_owned(),
        run_id: String::from_utf8_lossy(&tail[8 + wf_len..8 + wf_len + run_len]).into_owned(),
    });
    m.fidelity.signal_origins.insert(
        sig_seq,
        SignalOrigin {
            request_id: request_id.to_string(),
            external_workflow_execution: external,
        },
    );
}

impl MetaJournal {
    fn append_fidelity(&mut self, root_id: u128, kind: u8, a: u32, b: u32, payload: &[u8]) {
        let mut body = Vec::with_capacity(FIDELITY_HEADER_LEN + payload.len());
        body.push(META_TAG_FIDELITY);
        body.extend_from_slice(&root_id.to_le_bytes());
        body.push(kind);
        body.extend_from_slice(&a.to_le_bytes());
        body.extend_from_slice(&b.to_le_bytes());
        body.extend_from_slice(payload);
        self.write_frame(&body);
    }

    fn append_wft_worker(&mut self, root_id: u128, at: (u32, u32), worker: &WftWorkerAttrs) {
        let payload = WorkflowTaskCompletedEventAttributes {
            identity: worker.identity.clone(),
            binary_checksum: worker.binary_checksum.clone(),
            worker_version: worker.worker_version.clone(),
            metering_metadata: worker.metering_metadata,
            worker_deployment_name: worker.worker_deployment_name.clone(),
            ..Default::default()
        }
        .encode_to_vec();
        self.append_fidelity(root_id, KIND_WFT_WORKER, at.0, at.1, &payload);
    }

    fn append_run_start(&mut self, root_id: u128, initiator: i32, run_timeout_recorded: bool) {
        let mut payload = [0u8; 5];
        payload[0..4].copy_from_slice(&initiator.to_le_bytes());
        if run_timeout_recorded {
            payload[4] |= RUN_START_FLAG_RUN_TIMEOUT_RECORDED;
        }
        self.append_fidelity(root_id, KIND_RUN_START, 0, 0, &payload);
    }

    fn append_closed_history(&mut self, root_id: u128, branch_id: u32, stats: ClosedHistoryStats) {
        let mut payload = [0u8; 16];
        payload[0..8].copy_from_slice(&stats.events.to_le_bytes());
        payload[8..16].copy_from_slice(&stats.bytes.to_le_bytes());
        self.append_fidelity(root_id, KIND_CLOSED_HISTORY, branch_id, 0, &payload);
    }

    fn append_closed_pending_activities(
        &mut self,
        root_id: u128,
        branch_id: u32,
        activities: &[PendingActivityInfo],
    ) {
        let mut payload = Vec::with_capacity(4 + activities.len() * 64);
        payload.extend_from_slice(&(activities.len() as u32).to_le_bytes());
        for info in activities {
            let encoded = info.encode_to_vec();
            payload.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
            payload.extend_from_slice(&encoded);
        }
        self.append_fidelity(
            root_id,
            KIND_CLOSED_PENDING_ACTIVITIES,
            branch_id,
            0,
            &payload,
        );
    }

    /// A tag-11 request-id frame extended with the signal it belongs to. Builds that predate
    /// the extension read the request id and ignore the rest.
    fn append_signal_origin(&mut self, root_id: u128, sig_seq: u32, origin: &SignalOrigin) {
        let req = origin.request_id.as_bytes();
        let (wf, run) = origin
            .external_workflow_execution
            .as_ref()
            .map(|e| (e.workflow_id.as_bytes(), e.run_id.as_bytes()))
            .unwrap_or((&[], &[]));
        if req.len() > u16::MAX as usize || wf.len() > u16::MAX as usize || run.len() > u16::MAX as usize
        {
            return;
        }
        let mut body = Vec::with_capacity(27 + req.len() + wf.len() + run.len());
        body.push(11u8);
        body.extend_from_slice(&root_id.to_le_bytes());
        body.extend_from_slice(&(req.len() as u16).to_le_bytes());
        body.extend_from_slice(req);
        body.extend_from_slice(&sig_seq.to_le_bytes());
        body.extend_from_slice(&(wf.len() as u16).to_le_bytes());
        body.extend_from_slice(&(run.len() as u16).to_le_bytes());
        body.extend_from_slice(wf);
        body.extend_from_slice(run);
        self.write_frame(&body);
    }

    /// Rewrites everything `FidelityMeta` holds for one root, for journal compaction. Returns
    /// the request ids its signal frames already carry.
    pub(super) fn append_fidelity_snapshot<'a>(
        &mut self,
        root_id: u128,
        f: &'a FidelityMeta,
    ) -> HashSet<&'a str> {
        if f.initiator != 0 || f.run_timeout_recorded {
            self.append_run_start(root_id, f.initiator, f.run_timeout_recorded);
        }
        for (&at, worker) in &f.wft_workers {
            self.append_wft_worker(root_id, at, worker);
        }
        for (&(bid, seq), attrs) in &f.cancel_requests {
            self.append_fidelity(root_id, KIND_CANCEL_REQUEST, bid, seq, &attrs.encode_to_vec());
        }
        for (&bid, &stats) in &f.closed_history {
            self.append_closed_history(root_id, bid, stats);
        }
        for (&bid, activities) in &f.closed_pending_activities {
            if !activities.is_empty() {
                self.append_closed_pending_activities(root_id, bid, activities);
            }
        }
        let mut covered = HashSet::with_capacity(f.signal_origins.len());
        for (&sig_seq, origin) in &f.signal_origins {
            self.append_signal_origin(root_id, sig_seq, origin);
            covered.insert(origin.request_id.as_str());
        }
        covered
    }
}

/// Records how a run that follows another in its chain was started.
pub(super) fn record_run_start(
    meta: &mut WorkflowMeta,
    journal: &mut MetaJournal,
    root_id: u128,
    initiator: i32,
    run_timeout_recorded: bool,
) {
    if initiator == 0 && !run_timeout_recorded {
        return;
    }
    meta.fidelity.initiator = initiator;
    meta.fidelity.run_timeout_recorded = run_timeout_recorded;
    journal.append_run_start(root_id, initiator, run_timeout_recorded);
}

/// Records the worker that completed the workflow task starting at `first_step_seq`, unless
/// it is the worker already on record for the branch.
pub(super) fn record_wft_worker(
    meta: Option<&mut WorkflowMeta>,
    journal: &mut MetaJournal,
    key: ExecutionKey,
    first_step_seq: u32,
    req: &RespondWorkflowTaskCompletedRequest,
) {
    let Some(meta) = meta else {
        return;
    };
    let worker_deployment_name = req
        .deployment_options
        .as_ref()
        .map(|o| o.deployment_name.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            req.deployment
                .as_ref()
                .map(|d| d.series_name.as_str())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("")
        .to_string();
    let worker = WftWorkerAttrs {
        identity: req.identity.clone(),
        binary_checksum: req.binary_checksum.clone(),
        worker_version: req.worker_version_stamp.clone(),
        metering_metadata: req.metering_metadata,
        worker_deployment_name,
    };
    if meta.fidelity.latest_wft_worker(key.branch_id) == Some(&worker) {
        return;
    }
    let at = (key.branch_id, first_step_seq);
    journal.append_wft_worker(key.root_exec_id, at, &worker);
    meta.fidelity.wft_workers.insert(at, worker);
}

/// Records the request id of a delivered signal and, for a signal sent by a workflow, that
/// workflow. Replaces the plain request-id frame, which this one extends.
pub(super) fn record_signal_origin(
    meta: Option<&mut WorkflowMeta>,
    journal: &mut MetaJournal,
    root_id: u128,
    sig_seq: u32,
    request_id: &str,
    external_workflow_execution: Option<WorkflowExecution>,
) {
    if request_id.is_empty() && external_workflow_execution.is_none() {
        return;
    }
    let origin = SignalOrigin {
        request_id: request_id.to_string(),
        external_workflow_execution,
    };
    journal.append_signal_origin(root_id, sig_seq, &origin);
    if let Some(meta) = meta {
        meta.fidelity.signal_origins.insert(sig_seq, origin);
    }
}

/// Records who asked for the cancellation that step `step_seq` of `key` requests.
pub(super) fn record_cancel_request(
    meta: Option<&mut WorkflowMeta>,
    journal: &mut MetaJournal,
    key: ExecutionKey,
    step_seq: u32,
    attrs: WorkflowExecutionCancelRequestedEventAttributes,
) {
    journal.append_fidelity(
        key.root_exec_id,
        KIND_CANCEL_REQUEST,
        key.branch_id,
        step_seq,
        &attrs.encode_to_vec(),
    );
    if let Some(meta) = meta {
        meta.fidelity
            .cancel_requests
            .insert((key.branch_id, step_seq), attrs);
    }
}

/// Records the length and encoded size of a history at the moment it is archived, so that
/// listing closed workflows reports them without reading each archive.
pub(super) fn record_closed_history(
    meta: &mut WorkflowMeta,
    journal: &mut MetaJournal,
    key: ExecutionKey,
    history: &History,
) {
    let stats = history_stats(history);
    journal.append_closed_history(key.root_exec_id, key.branch_id, stats);
    meta.fidelity.closed_history.insert(key.branch_id, stats);
}

/// Snapshots `PendingActivityInfo` for any activities still open when `key` closes. Temporal
/// removes an `ActivityInfo` from `MutableState.pendingActivityInfoIDs` only when the activity
/// itself closes (`DeleteActivity`), so `DescribeWorkflowExecution` on a closed workflow still
/// reports pending or paused activities (`sdk-go` `TestActivityPause`).
pub(crate) fn snapshot_pending_activities_before_close(
    core: &ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    journal: &mut MetaJournal,
    key: ExecutionKey,
    excluded_aids: &[u32],
    now: u64,
) {
    let Some(slot) = core.get_execution(&key) else {
        return;
    };
    let count = slot.extra_act_count as usize;
    if count == 0 {
        return;
    }
    if meta_map
        .get(&key.root_exec_id)
        .is_some_and(|m| m.workflow_id.starts_with(STANDALONE_ACT_WF_PREFIX))
    {
        return;
    }
    let slot_snap = slot.clone();
    let pending: Vec<PendingActivityInfo> = {
        let meta = meta_map.get(&key.root_exec_id);
        (0..count)
            .filter(|&i| !excluded_aids.contains(&slot_snap.extra_act_ids[i]))
            .map(|i| grpc_activity_ext::build_pending_activity_info(core, &slot_snap, i, meta, now))
            .collect()
    };
    if pending.is_empty() {
        return;
    }
    let Some(meta) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    journal.append_closed_pending_activities(key.root_exec_id, key.branch_id, &pending);
    meta.fidelity
        .closed_pending_activities
        .insert(key.branch_id, pending);
}

pub(super) fn history_stats(history: &History) -> ClosedHistoryStats {
    ClosedHistoryStats {
        events: history.events.len() as i64,
        bytes: history.events.iter().map(|e| e.encoded_len() as i64).sum(),
    }
}

/// A link from an internal signal or cancel request back to the workflow event that caused
/// it. Only requests one shard sends another carry it; a client's own links are never read
/// as the origin of its request.
pub(super) fn sender_event_link(
    namespace: &str,
    sender: WorkflowExecution,
    event_id: i64,
) -> Link {
    use flux_proto::temporal::api::common::v1::link;
    Link {
        variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: namespace.to_string(),
            workflow_id: sender.workflow_id,
            run_id: sender.run_id,
            reference: (event_id > 0).then(|| {
                link::workflow_event::Reference::EventRef(link::workflow_event::EventReference {
                    event_id,
                    ..Default::default()
                })
            }),
        })),
    }
}

/// The sending workflow and the id of its initiating event, from an internal request's link.
pub(super) fn sender_of_internal_request(links: &[Link]) -> Option<(WorkflowExecution, i64)> {
    use flux_proto::temporal::api::common::v1::link;
    let Some(link::Variant::WorkflowEvent(ref ev)) = links.first()?.variant else {
        return None;
    };
    let event_id = match ev.reference {
        Some(link::workflow_event::Reference::EventRef(ref r)) => r.event_id,
        _ => 0,
    };
    Some((
        WorkflowExecution {
            workflow_id: ev.workflow_id.clone(),
            run_id: ev.run_id.clone(),
        },
        event_id,
    ))
}

/// What `DescribeWorkflowExecution` derives from the history it would return: its length and
/// size, and the footprint of the workers that completed its workflow tasks.
pub(super) fn apply_history_to_describe(
    resp: &mut DescribeWorkflowExecutionResponse,
    run_id: &str,
    history: &History,
) {
    let Some(info) = resp.workflow_execution_info.as_mut() else {
        return;
    };
    let stats = history_stats(history);
    info.history_length = stats.events;
    info.history_size_bytes = stats.bytes;
    let footprint = crate::history_synth::WorkerFootprint::from_history(run_id, &history.events);
    if let Some(build_ids) = footprint.build_ids_payload() {
        info.search_attributes
            .get_or_insert_with(SearchAttributes::default)
            .indexed_fields
            .insert("BuildIds".to_string(), build_ids);
    }
    if let Some(binary_checksums) = footprint.binary_checksums_payload() {
        info.search_attributes
            .get_or_insert_with(SearchAttributes::default)
            .indexed_fields
            .insert("BinaryChecksums".to_string(), binary_checksums);
    }
    info.most_recent_worker_version_stamp = footprint.most_recent_worker_version_stamp;
    info.worker_deployment_name = footprint.worker_deployment_name;
    info.auto_reset_points = Some(footprint.auto_reset_points);
}

/// Populates `BuildIds`, `BinaryChecksums`, `most_recent_worker_version_stamp`, and
/// `worker_deployment_name` on a `ListWorkflowExecutions` item directly from recorded
/// `wft_workers` without synthesizing history or reading CAS blobs.
pub(super) fn apply_wft_workers_to_list_info(
    meta: Option<&WorkflowMeta>,
    branch_id: u32,
    info: &mut WorkflowExecutionInfo,
) {
    let Some(meta) = meta else {
        return;
    };
    let mut build_ids: Vec<String> = Vec::new();
    let mut checksums: Vec<String> = Vec::new();
    let mut seen_pairs: Vec<(&str, &str)> = Vec::new();
    let mut latest: Option<&WftWorkerAttrs> = None;
    for (_, worker) in meta
        .fidelity
        .wft_workers
        .range((branch_id, 0)..=(branch_id, u32::MAX))
    {
        latest = Some(worker);
        if build_ids.is_empty() {
            build_ids.push("unversioned".to_string());
        }
        let bid = worker
            .worker_version
            .as_ref()
            .map(|v| v.build_id.as_str())
            .unwrap_or("");
        if !bid.is_empty() {
            let tagged = format!("unversioned:{bid}");
            if !build_ids.contains(&tagged) {
                build_ids.push(tagged);
            }
        }
        let cs = worker.binary_checksum.as_str();
        if !seen_pairs.contains(&(cs, bid)) {
            seen_pairs.push((cs, bid));
            if seen_pairs.len() > 20 {
                seen_pairs.remove(0);
            }
        }
    }
    for &(cs, _) in &seen_pairs {
        if !cs.is_empty() {
            checksums.push(cs.to_string());
        }
    }
    if let Some(payload) = crate::history_synth::keyword_list_payload(&build_ids) {
        info.search_attributes
            .get_or_insert_with(SearchAttributes::default)
            .indexed_fields
            .insert("BuildIds".to_string(), payload);
    }
    if let Some(payload) = crate::history_synth::keyword_list_payload(&checksums) {
        info.search_attributes
            .get_or_insert_with(SearchAttributes::default)
            .indexed_fields
            .insert("BinaryChecksums".to_string(), payload);
    }
    if let Some(last) = latest {
        info.most_recent_worker_version_stamp = last.worker_version.clone();
        info.worker_deployment_name = last.worker_deployment_name.clone();
    }
}

/// The history an external reader of `slot` is served, built the way
/// `GetWorkflowExecutionHistory` builds it but without reading payload blobs: the events and
/// every field `Describe` derives from them do not depend on payload bytes. Returns the
/// history and the bytes of the blobs left unread.
pub(super) fn external_history_view(
    core: &ShardCore,
    slot: &flux_core::ExecutionSlot,
    meta: Option<&WorkflowMeta>,
    now: u64,
) -> (History, i64) {
    let empty_names = HashMap::new();
    let empty_custom_ids = HashMap::new();
    let empty_sigs = HashMap::new();
    let empty_policies = HashMap::new();
    let empty_timeouts = HashMap::new();
    let max_visible_lsn = (core.quorum.cluster_size() > 1
        && core.quorum.role() == ReplicaRole::Leader)
        .then(|| core.quorum.committed_lsn().unwrap_or(0));
    let run_id = format_run_id_for_root(slot.key.root_exec_id, slot.key.branch_id);
    let mut unread_blob_bytes = 0i64;
    let mut run_links = make_run_links(meta);
    set_pending_wft_links(&mut run_links, meta, slot, now);
    let (history, _, _) = synthesize_temporal_history_full(
        &core.dag,
        slot,
        &run_id,
        run_links,
        meta.map(|m| m.workflow_type_name.as_str())
            .unwrap_or("AgentWorkflow"),
        meta.map(|m| m.task_queue_name.as_str()).unwrap_or("default"),
        meta.map(|m| &m.activity_names).unwrap_or(&empty_names),
        meta.map(|m| &m.activity_custom_ids)
            .unwrap_or(&empty_custom_ids),
        meta.map(|m| &m.signal_names).unwrap_or(&empty_sigs),
        meta.map(|m| &m.activity_policies)
            .unwrap_or(&empty_policies),
        meta.map(|m| &m.activity_timeouts)
            .unwrap_or(&empty_timeouts),
        max_visible_lsn,
        HistoryTailMode::ExternalRead,
        |ticket| {
            unread_blob_bytes = unread_blob_bytes.saturating_add(ticket.byte_len as i64);
            None
        },
    );
    (history, unread_blob_bytes)
}

/// Temporal reports the zero time for a run that has no run timeout.
const ZERO_TIME_EPOCH_SECONDS: i64 = -62_135_596_800;

/// `workflow_extended_info` and the run timeout of `execution_config`, from recorded state
/// and the history `Describe` would return.
pub(super) fn apply_run_facts_to_describe(
    resp: &mut DescribeWorkflowExecutionResponse,
    meta: Option<&WorkflowMeta>,
    branch_id: u32,
    history: &History,
) {
    let start_time = resp
        .workflow_execution_info
        .as_ref()
        .and_then(|i| i.start_time);
    let start_ms = start_time.map(|t| t.to_epoch_millis()).unwrap_or(0);
    let exec_timeout_ms = meta
        .and_then(|m| m.workflow_execution_timeout_ms)
        .filter(|&t| t > 0);
    let run_timeout_ms = crate::history_synth::effective_run_timeout_ms(
        meta.and_then(|m| m.workflow_run_timeout_ms),
        exec_timeout_ms,
    );
    let run_timeout_recorded =
        meta.is_some_and(|m| m.fidelity.run_timeout_recorded || m.parent_link.is_some());
    if let Some(cfg) = resp.execution_config.as_mut() {
        cfg.workflow_run_timeout = (run_timeout_ms > 0 || run_timeout_recorded)
            .then(|| ProtoDuration::from_millis(run_timeout_ms));
    }
    let run_start_ms = meta
        .map(|m| m.started_at_ms)
        .filter(|&t| t > 0)
        .unwrap_or(start_ms);
    let chain_start_ms = meta
        .map(|m| m.chain_started_at_ms)
        .filter(|&t| t > 0)
        .unwrap_or(start_ms);
    let first_backoff_ms = meta.map(|m| m.first_wft_backoff_ms).unwrap_or(0);
    let mut request_id_infos = HashMap::new();
    if let Some(req_id) = meta.map(|m| m.start_request_id.as_str()).filter(|s| !s.is_empty()) {
        request_id_infos.insert(
            req_id.to_string(),
            flux_proto::temporal::api::workflow::v1::RequestIdInfo {
                event_type: EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                event_id: 1,
                buffered: false,
            },
        );
    }
    let pause_info = if resp
        .workflow_execution_info
        .as_ref()
        .is_some_and(|i| i.status == WORKFLOW_EXECUTION_STATUS_PAUSED)
    {
        meta.and_then(|m| m.active_pause_transition(branch_id))
            .map(|tr| WorkflowExecutionPauseInfo {
                identity: tr.identity.clone(),
                paused_time: (tr.timestamp_ms > 0)
                    .then(|| ProtoTimestamp::from_epoch_millis(tr.timestamp_ms))
                    .or(start_time),
                reason: tr.reason.clone(),
            })
    } else {
        None
    };
    let exec_exp_ms = exec_timeout_ms.map(|t| chain_start_ms.saturating_add(t));
    resp.workflow_extended_info = Some(WorkflowExecutionExtendedInfo {
        execution_expiration_time: exec_exp_ms.map(ProtoTimestamp::from_epoch_millis),
        run_expiration_time: Some(if run_timeout_ms > 0 {
            let raw_run_exp = run_start_ms
                .saturating_add(first_backoff_ms)
                .saturating_add(run_timeout_ms);
            let clamped = exec_exp_ms.map_or(raw_run_exp, |ee| raw_run_exp.min(ee));
            ProtoTimestamp::from_epoch_millis(clamped)
        } else {
            ProtoTimestamp {
                seconds: ZERO_TIME_EPOCH_SECONDS,
                nanos: 0,
            }
        }),
        cancel_requested: history
            .events
            .iter()
            .any(|e| e.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED),
        original_start_time: start_time,
        request_id_infos,
        pause_info,
        ..Default::default()
    });
}

