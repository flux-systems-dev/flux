export interface EncodedPayloadItem {
  metadata: Record<string, string>; // key -> base64-encoded bytes (Temporal Codec Server compatible)
  data_base64: string;
  byte_len: number;
  preview: string;
  is_cas_ticket: boolean;
  cas_blake3?: string;
}

export interface FailureInfo {
  message: string;
  failure_type: string;
  stack_trace: string;
  retry_state?: string;
  cause_message?: string;
}

export interface ExecutionListItem {
  namespace: string;
  workflow_id: string;
  run_id: string;
  root_workflow_id: string;
  root_namespace?: string;
  root_run_id?: string;
  parent_workflow_id: string;
  parent_namespace?: string;
  parent_run_id?: string;
  workflow_type: string;
  task_queue: string;
  status: string;
  residency: "Hot" | "Cold" | "Archived" | string;
  shard_id: number;
  branch_id: number;
  total_branches: number;
  step_count: number;
  start_time_ms: number;
  close_time_ms: number | null;
  duration_ms: number;
  last_active_ms: number;
  waiting_summary: string;
  memo: Record<string, string>;
  search_attributes: Record<string, unknown>;
}

export interface ExecutionsListResponse {
  ok: boolean;
  namespace: string;
  namespaces: string[];
  total_matching: number;
  counts_by_status: Record<string, number>;
  workflow_types: string[];
  task_queues: string[];
  executions: ExecutionListItem[];
  server_now_ms?: number;
}

export interface WhyWaitingBanner {
  kind:
    | "terminal"
    | "activity_retrying"
    | "activity_running"
    | "activity_queued_no_worker"
    | "activity_queued"
    | "wft_queued_no_worker"
    | "wft_running"
    | "cold_sleeping"
    | "timer_sleeping"
    | "waiting_child"
    | "waiting_signal";
  severity: "ok" | "info" | "warn" | "error";
  headline: string;
  detail: string;
  target_task_queue?: string;
  connected_pollers?: number;
  next_wake_at_ms?: number | null;
  attempt?: number;
  max_attempts?: number;
  last_error?: string;
}

export interface PendingActivityItem {
  activity_id: string;
  activity_type: string;
  task_queue: string;
  state: "SCHEDULED" | "STARTED" | "BACKOFF" | "CANCEL_REQUESTED" | string;
  attempt: number;
  max_attempts: number;
  scheduled_time_ms: number;
  last_started_time_ms: number | null;
  next_retry_time_ms: number | null;
  heartbeat_preview: string;
  last_failure: string;
}

export interface ActiveTimerItem {
  namespace: string;
  workflow_id: string;
  run_id: string;
  workflow_type: string;
  timer_id: string;
  residency: "Hot" | "Cold" | string;
  shard_id: number;
  fire_at_ms: number;
  remaining_ms: number;
}

export interface ActiveChildItem {
  child_workflow_id: string;
  child_run_id: string;
  workflow_type: string;
  namespace: string;
  initiated_event_id: number;
}

export interface WaterfallSpan {
  span_id: string;
  kind:
    | "Workflow"
    | "Activity"
    | "Timer"
    | "ChildWorkflow"
    | "Signal"
    | "Update"
    | "Marker"
    | "Properties"
    | "Fork"
    | string;
  label: string;
  sublabel: string;
  status:
    | "Running"
    | "Retrying"
    | "Scheduled"
    | "Completed"
    | "Failed"
    | "Canceled"
    | "TimedOut"
    | string;
  start_time_ms: number;
  started_time_ms?: number | null;
  end_time_ms: number | null;
  duration_ms: number;
  attempt: number;
  max_attempts?: number;
  first_event_id: number;
  last_event_id: number;
  input_preview: string;
  output_preview: string;
  error_message?: string;
  stack_trace?: string;
  heartbeat_preview?: string;
  payload_bytes: number;
  cas_blake3?: string;
  child_namespace?: string | null;
  child_workflow_id?: string;
  child_run_id?: string;
}

export interface RawHistoryEventItem {
  event_id: number;
  event_type: string;
  event_type_code: number;
  timestamp_ms: number;
  summary: string;
  payload_preview: string;
  payload_bytes: number;
  cas_blake3?: string;
  is_failure?: boolean;
  payloads: EncodedPayloadItem[];
  attributes: Record<string, unknown>;
}

export interface ExecutionDetailResponse {
  ok: boolean;
  history_compacted?: boolean;
  server_now_ms?: number;
  execution: ExecutionListItem & {
    first_execution_run_id: string;
    continued_execution_run_id: string;
    next_execution_run_id: string | null;
    workflow_execution_timeout_ms: number | null;
    workflow_run_timeout_ms: number | null;
    workflow_task_timeout_ms: number | null;
    input_preview: string;
    input_payloads: EncodedPayloadItem[];
    result_preview: string;
    result_payloads: EncodedPayloadItem[];
    failure: FailureInfo | null;
    history_compacted?: boolean;
  };
  why_waiting: WhyWaitingBanner;
  pending_activities: PendingActivityItem[];
  active_timers: ActiveTimerItem[];
  active_children: ActiveChildItem[];
  timeline: WaterfallSpan[];
  events: RawHistoryEventItem[];
  cas_stats: {
    unique_cas_blobs: number;
    total_cas_bytes: number;
    inline_bytes: number;
  };
}

export interface DagStepItem {
  step_seq: number;
  kind: string;
  label: string;
  status: string;
  timestamp_ms: number;
  duration_ms: number;
  payload_preview: string;
  payload_bytes: number;
  cas_blake3?: string;
}

export interface DagBranchNode {
  branch_id: number;
  parent_branch_id?: number;
  workflow_id: string;
  run_id: string;
  label: string;
  status: string;
  residency: string;
  is_winner: boolean;
  is_pruned: boolean;
  fork_step: number;
  step_count: number;
  diverged_steps_count: number;
  start_time_ms: number;
  close_time_ms: number | null;
  duration_ms: number;
  output_preview: string;
  error_preview: string;
  steps: DagStepItem[];
}

export interface ForkDagResponse {
  ok: boolean;
  namespace: string;
  root_workflow_id: string;
  root_run_id: string;
  workflow_type: string;
  task_queue: string;
  has_forks: boolean;
  fork_point_step: number;
  total_branches: number;
  winner_branch_id: number | null;
  pruned_count: number;
  running_count: number;
  cas_dedup: {
    unique_blobs: number;
    physical_bytes: number;
    logical_referenced_bytes: number;
    zero_copy_saved_bytes: number;
  };
  trunk_steps: DagStepItem[];
  branches: DagBranchNode[];
}

export interface TaskQueuePollerItem {
  identity: string;
  last_access_ms: number;
  age_ms: number;
}

export interface TaskQueueSummaryItem {
  namespace: string;
  task_queue: string;
  is_sticky: boolean;
  normal_queue_name?: string;
  workflow_pollers: TaskQueuePollerItem[];
  activity_pollers: TaskQueuePollerItem[];
  running_workflows: number;
  queued_workflow_tasks: number;
  queued_activity_tasks: number;
  in_flight_activities: number;
}

export interface TaskQueuesResponse {
  ok: boolean;
  queues: TaskQueueSummaryItem[];
}

export interface ScheduleRunRecord {
  workflow_id: string;
  run_id: string;
  triggered_at_ms: number;
}

export interface ScheduleItem {
  schedule_id: string;
  namespace: string;
  workflow_type: string;
  task_queue: string;
  spec_kind: "interval" | "cron";
  spec_expr: string;
  interval_ms?: number;
  input_json: string;
  workflow_id_prefix: string;
  paused: boolean;
  notes: string;
  created_at_ms: number;
  next_run_at_ms: number | null;
  last_run_at_ms: number | null;
  total_runs: number;
  recent_runs: ScheduleRunRecord[];
}

export interface SchedulesResponse {
  ok: boolean;
  schedules: ScheduleItem[];
  active_timers: ActiveTimerItem[];
}

export interface ShardClusterItem {
  shard_id: number;
  replica_id: number;
  role: string;
  is_leader: boolean;
  leader_addr: string;
  consensus_term: number;
  wal_segment_epoch: number;
  wal_retention_segments?: number;
  wal_base_lsn: number;
  wal_next_lsn: number;
  quorum_committed_lsn: number;
  hot_executions: number;
  hot_executions_capacity: number;
  cold_sleeping_executions: number;
  terminal_lru_executions: number;
  archived_evictions_total: number;
  dag_live_chunks: number;
  dag_chunks_capacity: number;
  dag_live_steps: number;
  dag_steps_capacity: number;
  cas_unique_blobs: number;
  cas_dedup_hits: number;
  cas_bytes_written: number;
  cas_wraps_total: number;
  meta_roots: number;
  meta_journal_bytes: number;
}

export interface ClusterStatusResponse {
  ok: boolean;
  version: string;
  tenant_scoped?: boolean;
  shards_count: number;
  leaders_count: number;
  visibility_indexed_runs: number;
  visibility_pending_events: number;
  shards: ShardClusterItem[];
}
