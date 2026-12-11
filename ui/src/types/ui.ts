import type { EncodedPayloadItem } from "./api";

export interface FluxConsoleAppProps {
  apiBaseUrl?: string;
  defaultNamespace?: string;
  lockNamespace?: boolean;
  initialApiKey?: string;
  embeddedMode?: boolean;
  refreshSignal?: number | string;
}

export type PrimaryTab = "executions" | "task-queues" | "schedules" | "cluster";

export type InspectorTab =
  | "timeline"
  | "dag"
  | "events"
  | "queries"
  | "pending"
  | "metadata";

export interface SelectedExecutionRef {
  namespace: string;
  workflow_id: string;
  run_id: string;
  initialTab?: InspectorTab;
}

export interface CodecConfig {
  enabled: boolean;
  endpoint: string;
  bearerToken: string;
  customHeadersJson: string;
  encodeOutbound: boolean;
}

export interface DecodedPayloadView {
  index: number;
  decryptedByCodec: boolean;
  encoding: string;
  formattedText: string;
  isJson: boolean;
  byteLen: number;
  isCasTicket: boolean;
  casBlake3?: string;
  codecError?: string;
}

export interface ToastMessage {
  id: string;
  kind: "success" | "error" | "info" | "warn";
  title: string;
  detail?: string;
}

export interface PayloadResolveResponse {
  ok: boolean;
  event_id: number;
  byte_len: number;
  content_kind?: string;
  text_preview?: string;
  payloads: EncodedPayloadItem[];
}

export interface StartWorkflowPayload {
  namespace: string;
  workflow_type: string;
  task_queue: string;
  workflow_id?: string;
  input_json?: string;
  use_args_array?: boolean;
  encoded_payloads?: EncodedPayloadItem[];
  memo?: Record<string, string>;
  search_attributes?: Record<string, unknown>;
  workflow_execution_timeout_ms?: number;
  workflow_run_timeout_ms?: number;
  workflow_task_timeout_ms?: number;
}

export interface StartWorkflowResponse {
  ok: boolean;
  namespace?: string;
  workflow_id: string;
  run_id: string;
  error?: string;
}

export interface SignalWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  signal_name: string;
  input_json?: string;
  use_args_array?: boolean;
  encoded_payloads?: EncodedPayloadItem[];
}

export interface QueryWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  query_type: string;
  input_json?: string;
  use_args_array?: boolean;
  encoded_payloads?: EncodedPayloadItem[];
}

export interface QueryWorkflowResponse {
  ok: boolean;
  query_type?: string;
  result_preview?: string;
  result_json?: unknown;
  result?: unknown;
  payloads?: EncodedPayloadItem[];
  rejected_status?: string;
  error?: string;
}

export interface UpdateWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  update_name: string;
  update_id?: string;
  input_json?: string;
  use_args_array?: boolean;
  encoded_payloads?: EncodedPayloadItem[];
}

export interface UpdateWorkflowResponse {
  ok: boolean;
  update_id?: string;
  stage?: string;
  status?: string;
  result_preview?: string;
  result_json?: unknown;
  result?: unknown;
  payloads?: EncodedPayloadItem[];
  failure?: {
    message: string;
    failure_type?: string;
    stack_trace?: string;
  } | null;
  rejection?: string;
  error?: string;
}

export interface ForkWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  num_branches: number;
  branches?: number;
  count?: number;
}

export interface ForkWorkflowResponse {
  ok: boolean;
  workflow_id?: string;
  root_workflow_id?: string;
  num_branches?: number;
  fork_latency_ns?: number;
  latency_ns?: number;
  branch_workflow_ids?: string[];
  branches?: Array<{
    branch_id: number;
    workflow_id: string;
    run_id: string;
  }>;
  error?: string;
}

export interface PruneWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  branch_id?: number;
  reason?: string;
}

export interface CancelTerminatePayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
  reason?: string;
}

export interface RetryWorkflowPayload {
  namespace: string;
  workflow_id: string;
  run_id?: string;
}

export interface RetryWorkflowResponse {
  ok: boolean;
  namespace?: string;
  workflow_id?: string;
  run_id?: string;
  new_run_id?: string;
  error?: string;
}

export interface BatchActionItem {
  namespace: string;
  workflow_id: string;
  run_id: string;
}

export interface BatchActionPayload {
  namespace: string;
  action: "cancel" | "terminate";
  items: BatchActionItem[];
  executions?: BatchActionItem[];
  reason?: string;
}

export interface BatchActionResponse {
  ok: boolean;
  action?: string;
  succeeded?: number;
  failed?: number;
  total?: number;
  results?: Array<{
    workflow_id: string;
    run_id?: string;
    ok: boolean;
    error?: string;
  }>;
  error?: string;
}

export interface CreateSchedulePayload {
  schedule_id: string;
  namespace: string;
  workflow_type: string;
  task_queue: string;
  spec_kind: "interval" | "cron";
  spec_expr: string;
  interval_ms?: number;
  input_json: string;
  workflow_id_prefix: string;
  paused?: boolean;
  notes: string;
}

export interface SseStreamEvent {
  kind: string;
  namespace?: string;
  workflow_id?: string;
  run_id?: string;
  status?: string;
  schedule_id?: string;
  timestamp_ms?: number;
}
