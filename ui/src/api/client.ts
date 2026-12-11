import type {
  ClusterStatusResponse,
  ExecutionDetailResponse,
  ExecutionsListResponse,
  ForkDagResponse,
  SchedulesResponse,
  TaskQueuesResponse,
} from "../types/api";
import type {
  BatchActionPayload,
  BatchActionResponse,
  CancelTerminatePayload,
  CreateSchedulePayload,
  ForkWorkflowPayload,
  ForkWorkflowResponse,
  PayloadResolveResponse,
  PruneWorkflowPayload,
  QueryWorkflowPayload,
  QueryWorkflowResponse,
  RetryWorkflowPayload,
  RetryWorkflowResponse,
  SignalWorkflowPayload,
  StartWorkflowPayload,
  StartWorkflowResponse,
  UpdateWorkflowPayload,
  UpdateWorkflowResponse,
} from "../types/ui";

const API_KEY_STORAGE_KEY = "flux_console_api_key_v1";

export function loadStoredApiKey(): string {
  try {
    return window.localStorage.getItem(API_KEY_STORAGE_KEY) || "";
  } catch {
    return "";
  }
}

export function saveStoredApiKey(key: string): void {
  try {
    if (key.trim()) {
      window.localStorage.setItem(API_KEY_STORAGE_KEY, key.trim());
    } else {
      window.localStorage.removeItem(API_KEY_STORAGE_KEY);
    }
  } catch {
    // Ignore private mode restrictions
  }
}

export class FluxApiError extends Error {
  public readonly status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "FluxApiError";
    this.status = status;
  }
}

export interface ListExecutionsParams {
  namespace?: string;
  status?: string;
  workflow_type?: string;
  task_queue?: string;
  include_branches?: boolean;
  search?: string;
  query?: string;
  limit?: number;
  offset?: number;
}

export class FluxUiClient {
  private readonly baseUrl: string;
  private readonly apiKey: string;
  private readonly lockedNamespace?: string;

  constructor(opts: {
    baseUrl?: string;
    apiKey?: string;
    lockedNamespace?: string;
  }) {
    this.baseUrl = (opts.baseUrl || "/api/v1/ui").replace(/\/+$/, "");
    this.apiKey = (opts.apiKey || "").trim();
    this.lockedNamespace = opts.lockedNamespace?.trim() || undefined;
  }

  private effectiveNamespace(ns?: string): string | undefined {
    if (this.lockedNamespace) return this.lockedNamespace;
    return ns?.trim() || undefined;
  }

  private targetExecutionNamespace(ns?: string): string {
    const cleaned = ns?.trim();
    if (cleaned && cleaned !== "*") return cleaned;
    return this.lockedNamespace || "default";
  }

  private buildHeaders(namespace?: string, isJson = false): Record<string, string> {
    const headers: Record<string, string> = {};
    if (isJson) {
      headers["Content-Type"] = "application/json";
    }
    if (this.apiKey) {
      headers["Authorization"] = `Bearer ${this.apiKey}`;
    }
    const cleaned = namespace?.trim();
    const effNs =
      cleaned && cleaned !== "*" ? cleaned : this.effectiveNamespace(namespace);
    if (effNs && effNs !== "*") {
      headers["X-Flux-Namespace"] = effNs;
    }
    return headers;
  }

  private buildUrl(path: string, params?: Record<string, string | number | boolean | undefined>): string {
    const qs = new URLSearchParams();
    if (params) {
      for (const [k, v] of Object.entries(params)) {
        if (v !== undefined && v !== "") {
          qs.set(k, String(v));
        }
      }
    }
    const queryStr = qs.toString();
    return `${this.baseUrl}${path}${queryStr ? `?${queryStr}` : ""}`;
  }

  private async requestJson<T>(
    method: "GET" | "POST" | "DELETE",
    path: string,
    opts?: {
      params?: Record<string, string | number | boolean | undefined>;
      body?: unknown;
      namespace?: string;
      signal?: AbortSignal;
    }
  ): Promise<T> {
    const url = this.buildUrl(path, opts?.params);
    const hasBody = opts?.body !== undefined;
    const res = await fetch(url, {
      method,
      headers: this.buildHeaders(opts?.namespace, hasBody),
      body: hasBody ? JSON.stringify(opts.body) : undefined,
      signal: opts?.signal,
    });

    const rawText = await res.text();
    let parsed: unknown = null;
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = null;
      }
    }

    if (!res.ok) {
      const errObj = parsed as { error?: string; message?: string } | null;
      const errMsg =
        errObj?.error ||
        errObj?.message ||
        (res.status === 401
          ? "Unauthorized (401): Configure a valid Bearer API Key in Settings."
          : `HTTP ${res.status}: ${rawText.slice(0, 180) || res.statusText}`);
      throw new FluxApiError(errMsg, res.status);
    }

    if (parsed === null) {
      throw new FluxApiError(`Invalid JSON response from ${path}`, res.status);
    }

    const okCheck = parsed as { ok?: boolean; error?: string };
    if (okCheck.ok === false && okCheck.error) {
      throw new FluxApiError(okCheck.error, res.status);
    }

    return parsed as T;
  }

  public buildStreamUrl(namespace?: string): string {
    const effNs = this.effectiveNamespace(namespace);
    return this.buildUrl("/stream", {
      namespace: effNs && effNs !== "*" ? effNs : undefined,
    });
  }

  public getStreamHeaders(namespace?: string): Record<string, string> {
    return {
      Accept: "text/event-stream",
      ...this.buildHeaders(namespace, false),
    };
  }

  public async listExecutions(
    params: ListExecutionsParams,
    signal?: AbortSignal
  ): Promise<ExecutionsListResponse> {
    const effNs = this.effectiveNamespace(params.namespace);
    return this.requestJson<ExecutionsListResponse>("GET", "/executions", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs,
        status: params.status && params.status !== "All" ? params.status : undefined,
        workflow_type: params.workflow_type || undefined,
        task_queue: params.task_queue || undefined,
        include_branches: params.include_branches !== undefined ? params.include_branches : true,
        search: params.search || undefined,
        query: params.query || undefined,
        limit: params.limit ?? 250,
        offset: params.offset && params.offset > 0 ? params.offset : undefined,
      },
    });
  }

  public async getExecution(
    namespace: string,
    workflowId: string,
    runId?: string,
    signal?: AbortSignal
  ): Promise<ExecutionDetailResponse> {
    const effNs = this.targetExecutionNamespace(namespace);
    return this.requestJson<ExecutionDetailResponse>("GET", "/execution", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs,
        workflow_id: workflowId,
        run_id: runId || undefined,
      },
    });
  }

  public async downloadReplayJson(
    namespace: string,
    workflowId: string,
    runId: string
  ): Promise<void> {
    const effNs = this.targetExecutionNamespace(namespace);
    const url = this.buildUrl("/execution/replay.json", {
      namespace: effNs,
      workflow_id: workflowId,
      run_id: runId,
    });
    const res = await fetch(url, {
      method: "GET",
      headers: this.buildHeaders(effNs, false),
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => "");
      throw new FluxApiError(
        `Replay export failed (HTTP ${res.status})${txt ? `: ${txt.slice(0, 140)}` : ""}`,
        res.status
      );
    }
    const blob = await res.blob();
    const safeWf = workflowId.replace(/[^a-zA-Z0-9._#-]/g, "_");
    const filename = `${safeWf}-${runId.slice(0, 8)}-replay.json`;
    const objUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = objUrl;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(objUrl);
  }

  public async resolvePayload(
    namespace: string,
    workflowId: string,
    runId: string,
    eventId: number,
    signal?: AbortSignal
  ): Promise<PayloadResolveResponse> {
    const effNs = this.targetExecutionNamespace(namespace);
    return this.requestJson<PayloadResolveResponse>("GET", "/payload", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs,
        workflow_id: workflowId,
        run_id: runId,
        event_id: eventId,
        download: 0,
      },
    });
  }

  public async downloadRawPayload(
    namespace: string,
    workflowId: string,
    runId: string,
    eventId: number
  ): Promise<void> {
    const effNs = this.targetExecutionNamespace(namespace);
    const url = this.buildUrl("/payload", {
      namespace: effNs,
      workflow_id: workflowId,
      run_id: runId,
      event_id: eventId,
      download: 1,
    });
    const res = await fetch(url, {
      method: "GET",
      headers: this.buildHeaders(effNs, false),
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => "");
      throw new FluxApiError(
        `CAS blob download failed (HTTP ${res.status})${txt ? `: ${txt.slice(0, 140)}` : ""}`,
        res.status
      );
    }
    const disposition = res.headers.get("content-disposition") || "";
    const match = /filename="?([^";]+)"?/i.exec(disposition);
    const safeWf = workflowId.replace(/[^a-zA-Z0-9._#-]/g, "_");
    const filename = match?.[1] || `${safeWf}-event-${eventId}.bin`;
    const blob = await res.blob();
    const objUrl = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = objUrl;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(objUrl);
  }

  public async getForkDag(
    namespace: string,
    workflowId: string,
    runId?: string,
    signal?: AbortSignal
  ): Promise<ForkDagResponse> {
    const effNs = this.targetExecutionNamespace(namespace);
    return this.requestJson<ForkDagResponse>("GET", "/dag", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs,
        workflow_id: workflowId,
        run_id: runId || undefined,
      },
    });
  }

  public async startWorkflow(payload: StartWorkflowPayload): Promise<StartWorkflowResponse> {
    const effNs = this.effectiveNamespace(payload.namespace) || "default";
    return this.requestJson<StartWorkflowResponse>("POST", "/actions/start", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async retryWorkflow(payload: RetryWorkflowPayload): Promise<RetryWorkflowResponse> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<RetryWorkflowResponse>("POST", "/actions/retry", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async signalWorkflow(
    payload: SignalWorkflowPayload
  ): Promise<{ ok: boolean; error?: string }> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<{ ok: boolean; error?: string }>("POST", "/actions/signal", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async queryWorkflow(payload: QueryWorkflowPayload): Promise<QueryWorkflowResponse> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<QueryWorkflowResponse>("POST", "/actions/query", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async updateWorkflow(payload: UpdateWorkflowPayload): Promise<UpdateWorkflowResponse> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<UpdateWorkflowResponse>("POST", "/actions/update", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async forkWorkflow(payload: ForkWorkflowPayload): Promise<ForkWorkflowResponse> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<ForkWorkflowResponse>("POST", "/actions/fork", {
      namespace: effNs,
      body: {
        ...payload,
        namespace: effNs,
        num_branches: payload.num_branches,
        branches: payload.num_branches,
        count: payload.num_branches,
      },
    });
  }

  public async pruneWorkflow(
    payload: PruneWorkflowPayload
  ): Promise<{ ok: boolean; error?: string }> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<{ ok: boolean; error?: string }>("POST", "/actions/prune", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async cancelWorkflow(
    payload: CancelTerminatePayload
  ): Promise<{ ok: boolean; error?: string }> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<{ ok: boolean; error?: string }>("POST", "/actions/cancel", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async terminateWorkflow(
    payload: CancelTerminatePayload
  ): Promise<{ ok: boolean; error?: string }> {
    const effNs = this.targetExecutionNamespace(payload.namespace);
    return this.requestJson<{ ok: boolean; error?: string }>("POST", "/actions/terminate", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async batchAction(payload: BatchActionPayload): Promise<BatchActionResponse> {
    const fallbackNs =
      this.lockedNamespace ||
      (payload.namespace && payload.namespace !== "*" ? payload.namespace.trim() : "") ||
      "default";

    const groups = new Map<string, BatchActionPayload["items"]>();
    for (const item of payload.items) {
      const itemNs = this.lockedNamespace || (item.namespace?.trim() && item.namespace !== "*" ? item.namespace.trim() : fallbackNs);
      const list = groups.get(itemNs) ?? [];
      list.push({ ...item, namespace: itemNs });
      groups.set(itemNs, list);
    }

    if (groups.size <= 1) {
      const [singleNs, items] =
        groups.size === 1
          ? Array.from(groups.entries())[0]
          : [fallbackNs, payload.items];
      return this.requestJson<BatchActionResponse>("POST", "/actions/batch", {
        namespace: singleNs,
        body: {
          ...payload,
          namespace: singleNs,
          items,
          executions: items,
        },
      });
    }

    let totalSucceeded = 0;
    let totalFailed = 0;
    const allResults: NonNullable<BatchActionResponse["results"]> = [];
    const errors: string[] = [];

    for (const [groupNs, items] of groups.entries()) {
      try {
        const res = await this.requestJson<BatchActionResponse>("POST", "/actions/batch", {
          namespace: groupNs,
          body: {
            ...payload,
            namespace: groupNs,
            items,
            executions: items,
          },
        });
        totalSucceeded += res.succeeded ?? items.length;
        totalFailed += res.failed ?? 0;
        if (res.results) {
          allResults.push(...res.results);
        }
      } catch (err) {
        totalFailed += items.length;
        errors.push(
          `${groupNs}: ${err instanceof Error ? err.message : "Batch action failed"}`
        );
      }
    }

    if (totalSucceeded === 0 && errors.length > 0) {
      throw new FluxApiError(errors.join("; "), 400);
    }

    return {
      ok: totalFailed === 0,
      action: payload.action,
      succeeded: totalSucceeded,
      failed: totalFailed,
      total: payload.items.length,
      results: allResults,
      error: errors.length > 0 ? errors.join("; ") : undefined,
    };
  }

  public async getTaskQueues(
    namespace?: string,
    signal?: AbortSignal
  ): Promise<TaskQueuesResponse> {
    const effNs = this.effectiveNamespace(namespace);
    return this.requestJson<TaskQueuesResponse>("GET", "/task-queues", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs && effNs !== "*" ? effNs : undefined,
      },
    });
  }

  public async getSchedules(
    namespace?: string,
    signal?: AbortSignal
  ): Promise<SchedulesResponse> {
    const effNs = this.effectiveNamespace(namespace);
    return this.requestJson<SchedulesResponse>("GET", "/schedules", {
      namespace: effNs,
      signal,
      params: {
        namespace: effNs && effNs !== "*" ? effNs : undefined,
      },
    });
  }

  public async createSchedule(
    payload: CreateSchedulePayload
  ): Promise<{ ok: boolean; error?: string }> {
    const effNs = this.effectiveNamespace(payload.namespace) || "default";
    return this.requestJson<{ ok: boolean; error?: string }>("POST", "/schedules", {
      namespace: effNs,
      body: { ...payload, namespace: effNs },
    });
  }

  public async pauseSchedule(namespace: string, scheduleId: string): Promise<{ ok: boolean }> {
    const effNs = this.effectiveNamespace(namespace) || "default";
    return this.requestJson<{ ok: boolean }>("POST", "/schedules/pause", {
      namespace: effNs,
      body: { namespace: effNs, schedule_id: scheduleId },
    });
  }

  public async unpauseSchedule(namespace: string, scheduleId: string): Promise<{ ok: boolean }> {
    const effNs = this.effectiveNamespace(namespace) || "default";
    return this.requestJson<{ ok: boolean }>("POST", "/schedules/unpause", {
      namespace: effNs,
      body: { namespace: effNs, schedule_id: scheduleId },
    });
  }

  public async triggerSchedule(
    namespace: string,
    scheduleId: string
  ): Promise<{ ok: boolean; workflow_id?: string; run_id?: string }> {
    const effNs = this.effectiveNamespace(namespace) || "default";
    return this.requestJson<{ ok: boolean; workflow_id?: string; run_id?: string }>(
      "POST",
      "/schedules/trigger",
      {
        namespace: effNs,
        body: { namespace: effNs, schedule_id: scheduleId },
      }
    );
  }

  public async deleteSchedule(namespace: string, scheduleId: string): Promise<{ ok: boolean }> {
    const effNs = this.effectiveNamespace(namespace) || "default";
    return this.requestJson<{ ok: boolean }>("POST", "/schedules/delete", {
      namespace: effNs,
      body: { namespace: effNs, schedule_id: scheduleId },
    });
  }

  public async getClusterStatus(signal?: AbortSignal): Promise<ClusterStatusResponse> {
    return this.requestJson<ClusterStatusResponse>("GET", "/cluster", { signal });
  }
}
