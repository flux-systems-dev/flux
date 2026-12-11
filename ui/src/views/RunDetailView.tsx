import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertTriangle,
  ArrowLeft,
  ArrowRight,
  ChevronDown,
  ChevronRight,
  Download,
  Info,
  Lock,
  Play,
  RotateCcw,
} from "lucide-react";
import type {
  ExecutionDetailResponse,
  ForkDagResponse,
  TaskQueuesResponse,
} from "../types/api";
import type { CodecConfig, InspectorTab, SelectedExecutionRef } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import { decodePayloadsWithCodec, encodeJsonWithCodec } from "../api/codec";
import {
  capDomPreview,
  formatBytes,
  formatCountdownMs,
  formatDurationMs,
  formatLatencyNs,
  formatTimestamp,
  isRunningStatus,
  parseLosslessJson,
  shortId,
  stringifyLosslessJson,
  tryPrettyJson,
} from "../utils/format";
import { CopyButton, ExecutionStatusBadge, ResidencyBadge } from "../components/StatusBadges";
import { WhyWaitingBannerCard } from "../components/WhyWaitingBannerCard";
import { WaterfallTimeline } from "../components/WaterfallTimeline";
import { ForkDagView } from "../components/ForkDagView";
import { EventHistoryTable } from "../components/EventHistoryTable";
import { PayloadInspector } from "../components/PayloadInspector";
import { useLiveNow } from "../hooks/useLiveNow";
import { Button } from "../components/ui/button";
import { Badge } from "../components/ui/badge";
import { Card } from "../components/ui/card";
import { Input } from "../components/ui/input";
import { Textarea } from "../components/ui/textarea";
import { Checkbox } from "../components/ui/checkbox";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "../components/ui/tabs";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "../components/ui/dialog";
import { cn } from "../lib/utils";

interface RunDetailViewProps {
  selection: SelectedExecutionRef;
  detail: ExecutionDetailResponse | null;
  queuesData?: TaskQueuesResponse | null;
  loading: boolean;
  error: string | null;
  client: FluxUiClient;
  codecConfig: CodecConfig;
  onBackToList: () => void;
  onSelectExecution: (ref: SelectedExecutionRef) => void;
  onOpenTaskQueues: (taskQueue?: string) => void;
  onRefreshDetail: () => void;
  onToast: (kind: "success" | "error" | "info" | "warn", title: string, detail?: string) => void;
}

type OperatorModalKind = "signal" | "update" | "query" | "fork" | "cancel" | "terminate" | null;
type HistorySubMode = "timeline" | "compact" | "events";

function isRetryableTerminalStatus(status: string): boolean {
  const lower = (status || "").trim().toLowerCase();
  return (
    lower === "failed" ||
    lower === "timedout" ||
    lower === "timed_out" ||
    lower === "terminated" ||
    lower === "canceled" ||
    lower === "cancelled"
  );
}

export const RunDetailView: React.FC<RunDetailViewProps> = ({
  selection,
  detail: rawDetail,
  queuesData,
  loading,
  error,
  client,
  codecConfig,
  onBackToList,
  onSelectExecution,
  onOpenTaskQueues,
  onRefreshDetail,
  onToast,
}) => {
  const detail = useMemo(() => {
    if (!rawDetail) return null;
    if (rawDetail.execution.workflow_id !== selection.workflow_id) return null;
    if (selection.run_id && rawDetail.execution.run_id !== selection.run_id) return null;
    return rawDetail;
  }, [rawDetail, selection.workflow_id, selection.run_id]);
  const initialPrimarySubTab: InspectorTab =
    selection.initialTab === "events"
      ? "timeline"
      : selection.initialTab || "timeline";
  const initialHistorySubMode: HistorySubMode =
    selection.initialTab === "events" ? "events" : "timeline";

  const [subTab, setSubTab] = useState<InspectorTab>(initialPrimarySubTab);
  const [historyMode, setHistoryMode] = useState<HistorySubMode>(initialHistorySubMode);
  const [summaryExpanded, setSummaryExpanded] = useState<boolean>(false);
  const [ioExpanded, setIoExpanded] = useState<boolean>(false);

  const [dagData, setDagData] = useState<ForkDagResponse | null>(null);
  const [dagLoading, setDagLoading] = useState(false);
  const [dagError, setDagError] = useState<string | null>(null);
  const [downloadingReplay, setDownloadingReplay] = useState(false);
  const [retryingRun, setRetryingRun] = useState(false);

  const [activeModal, setActiveModal] = useState<OperatorModalKind>(null);
  const [modalBusy, setModalBusy] = useState(false);
  const [modalError, setModalError] = useState<string | null>(null);

  // Isolated state per Operator Modal & Tab so Signal, Update, and Query never cross-contaminate
  const [signalName, setSignalName] = useState("approve");
  const [signalArgsJson, setSignalArgsJson] = useState("{}");
  const [signalUnpackArray, setSignalUnpackArray] = useState(false);

  const [updateName, setUpdateName] = useState("set_goal");
  const [updateArgsJson, setUpdateArgsJson] = useState("{}");
  const [updateUnpackArray, setUpdateUnpackArray] = useState(false);
  const [updateResultText, setUpdateResultText] = useState<string | null>(null);
  const [updateResultDecrypted, setUpdateResultDecrypted] = useState(false);

  const [queryType, setQueryType] = useState("get_state");
  const [queryArgsJson, setQueryArgsJson] = useState("");
  const [queryUnpackArray, setQueryUnpackArray] = useState(false);
  const [queryBusy, setQueryBusy] = useState(false);
  const [queryError, setQueryError] = useState<string | null>(null);
  const [queryResultText, setQueryResultText] = useState<string | null>(null);
  const [queryResultDecrypted, setQueryResultDecrypted] = useState(false);

  const [forkTarget, setForkTarget] = useState<{ workflow_id: string; run_id: string }>({
    workflow_id: selection.workflow_id,
    run_id: selection.run_id,
  });
  const [forkCount, setForkCount] = useState<number>(4);
  const [lastForkLatency, setLastForkLatency] = useState<{
    workflowId: string;
    latencyNs: number;
  } | null>(null);

  const [reasonText, setReasonText] = useState("Operator action from Flux Console");
  const dagReqRef = useRef<{ seq: number; ctrl: AbortController | null }>({
    seq: 0,
    ctrl: null,
  });

  useEffect(() => {
    return () => {
      dagReqRef.current.seq += 1;
      dagReqRef.current.ctrl?.abort();
      dagReqRef.current.ctrl = null;
    };
  }, []);

  useEffect(() => {
    dagReqRef.current.seq += 1;
    dagReqRef.current.ctrl?.abort();
    dagReqRef.current.ctrl = null;

    const nextTab: InspectorTab =
      selection.initialTab === "events"
        ? "timeline"
        : selection.initialTab || "timeline";
    setSubTab(nextTab);
    setHistoryMode(selection.initialTab === "events" ? "events" : "timeline");
    setDagData(null);
    setDagError(null);
    setDagLoading(false);
    setActiveModal(null);
    setModalError(null);
    setUpdateResultText(null);
    setQueryResultText(null);
    setQueryError(null);
    setQueryArgsJson("");
    setLastForkLatency(null);
    setForkTarget({
      workflow_id: selection.workflow_id,
      run_id: selection.run_id,
    });
  }, [selection.namespace, selection.workflow_id, selection.run_id, selection.initialTab]);

  const fetchDag = useCallback(async () => {
    dagReqRef.current.ctrl?.abort();
    const seq = ++dagReqRef.current.seq;
    const ctrl = new AbortController();
    dagReqRef.current.ctrl = ctrl;

    const targetNs = selection.namespace;
    const targetWfId = selection.workflow_id;
    const targetRunId = selection.run_id;

    setDagLoading(true);
    setDagError(null);
    try {
      const d = await client.getForkDag(targetNs, targetWfId, targetRunId, ctrl.signal);
      if (seq !== dagReqRef.current.seq || ctrl.signal.aborted) return;
      setDagData(d);
    } catch (err) {
      if (
        seq !== dagReqRef.current.seq ||
        ctrl.signal.aborted ||
        (err instanceof Error && err.name === "AbortError")
      ) {
        return;
      }
      setDagError(err instanceof Error ? err.message : "Failed to load Fork DAG");
    } finally {
      if (seq === dagReqRef.current.seq) {
        setDagLoading(false);
      }
    }
  }, [client, selection.namespace, selection.workflow_id, selection.run_id]);

  useEffect(() => {
    const hasForks =
      (detail?.execution.total_branches ?? 0) > 1 ||
      (detail?.execution.branch_id ?? 0) > 0;
    if (subTab === "dag" || hasForks) {
      fetchDag();
    }
  }, [
    subTab,
    detail?.execution.total_branches,
    detail?.execution.branch_id,
    detail?.execution.step_count,
    fetchDag,
  ]);

  const exec = detail?.execution;
  const serverClockSkewMs = useMemo(() => {
    if (detail?.server_now_ms && detail.server_now_ms > 0) {
      return Date.now() - detail.server_now_ms;
    }
    return 0;
  }, [detail]);
  const hasLiveTimersOrRetries = Boolean(
    exec &&
      (isRunningStatus(exec.status) ||
        (detail?.active_timers.length ?? 0) > 0 ||
        (detail?.pending_activities.length ?? 0) > 0)
  );
  const rawNowMs = useLiveNow(300, hasLiveTimersOrRetries);
  const nowMs = rawNowMs - serverClockSkewMs;

  const openModal = (kind: OperatorModalKind) => {
    setModalError(null);
    setUpdateResultText(null);
    setUpdateResultDecrypted(false);
    if (kind === "fork" && exec) {
      setForkTarget({ workflow_id: exec.workflow_id, run_id: exec.run_id });
    }
    if (kind === "signal") {
      setSignalArgsJson("{}");
      setSignalUnpackArray(false);
    } else if (kind === "update") {
      setUpdateArgsJson("{}");
      setUpdateUnpackArray(false);
    } else if (kind === "query") {
      setQueryArgsJson("");
      setQueryUnpackArray(false);
      setQueryError(null);
      setQueryResultText(null);
      setQueryResultDecrypted(false);
    }
    setActiveModal(kind);
  };

  const handleDownloadReplay = async () => {
    if (!exec) return;
    setDownloadingReplay(true);
    try {
      await client.downloadReplayJson(exec.namespace, exec.workflow_id, exec.run_id);
      onToast("success", "Replay JSON downloaded", exec.workflow_id);
    } catch (err) {
      onToast(
        "error",
        "Replay download failed",
        err instanceof Error ? err.message : "Export error"
      );
    } finally {
      setDownloadingReplay(false);
    }
  };

  const handleRetryRun = async () => {
    if (!exec || retryingRun) return;
    setRetryingRun(true);
    try {
      const res = await client.retryWorkflow({
        namespace: exec.namespace,
        workflow_id: exec.workflow_id,
        run_id: exec.run_id,
      });
      const nextRunId = res.run_id || res.new_run_id || "";
      const nextWfId = res.workflow_id || exec.workflow_id;
      const nextNs = res.namespace || exec.namespace;
      onToast(
        "success",
        `Retried ${nextWfId}`,
        nextRunId ? `New run ${shortId(nextRunId, 8, 4)}` : undefined
      );
      onSelectExecution({
        namespace: nextNs,
        workflow_id: nextWfId,
        run_id: nextRunId,
        initialTab: "timeline",
      });
    } catch (err) {
      onToast(
        "error",
        "Retry failed",
        err instanceof Error ? err.message : "Could not retry workflow"
      );
    } finally {
      setRetryingRun(false);
    }
  };

  const prepareOutboundPayload = async (rawJson: string, unpackArray: boolean) => {
    const trimmed = rawJson.trim();
    if (trimmed) {
      parseLosslessJson(trimmed);
    }
    const shouldEncode =
      codecConfig.enabled &&
      codecConfig.encodeOutbound &&
      Boolean(codecConfig.endpoint.trim()) &&
      Boolean(trimmed);

    const encodedPayloads = shouldEncode
      ? await encodeJsonWithCodec(trimmed, codecConfig, unpackArray)
      : undefined;

    return {
      input_json: shouldEncode ? undefined : trimmed || undefined,
      encoded_payloads: encodedPayloads,
    };
  };

  const handleSignalSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!exec) return;
    setModalError(null);
    if (!signalName.trim()) {
      setModalError("Signal name is required.");
      return;
    }
    setModalBusy(true);
    try {
      const prepared = await prepareOutboundPayload(signalArgsJson, signalUnpackArray);
      await client.signalWorkflow({
        namespace: exec.namespace,
        workflow_id: exec.workflow_id,
        run_id: exec.run_id,
        signal_name: signalName.trim(),
        use_args_array: signalUnpackArray,
        ...prepared,
      });
      onToast("success", `Signal '${signalName.trim()}' delivered`);
      setActiveModal(null);
      onRefreshDetail();
    } catch (err) {
      setModalError(err instanceof Error ? err.message : "Signal failed");
    } finally {
      setModalBusy(false);
    }
  };

  const executeWorkflowQuery = async (e?: React.FormEvent) => {
    if (e) e.preventDefault();
    if (!exec) return;
    setQueryError(null);
    setModalError(null);
    setQueryResultText(null);
    if (!queryType.trim()) {
      const msg = "Query type is required.";
      setQueryError(msg);
      setModalError(msg);
      return;
    }
    setQueryBusy(true);
    setModalBusy(true);
    try {
      const prepared = await prepareOutboundPayload(queryArgsJson, queryUnpackArray);
      const res = await client.queryWorkflow({
        namespace: exec.namespace,
        workflow_id: exec.workflow_id,
        run_id: exec.run_id,
        query_type: queryType.trim(),
        use_args_array: queryUnpackArray,
        ...prepared,
      });

      if (res.rejected_status) {
        const rejectMsg = `Query rejected by workflow state: ${res.rejected_status}`;
        setQueryError(rejectMsg);
        setModalError(rejectMsg);
        return;
      }

      if (res.payloads && res.payloads.length > 0) {
        const decoded = await decodePayloadsWithCodec(res.payloads, codecConfig);
        setQueryResultDecrypted(decoded.some((d) => d.decryptedByCodec));
        setQueryResultText(capDomPreview(decoded.map((d) => d.formattedText).join("\n")));
      } else if (res.result_preview) {
        setQueryResultText(tryPrettyJson(res.result_preview).formatted);
      } else if (res.result_json !== undefined) {
        setQueryResultText(capDomPreview(stringifyLosslessJson(res.result_json, 2)));
      } else if (res.result !== undefined) {
        setQueryResultText(
          typeof res.result === "string"
            ? tryPrettyJson(res.result).formatted
            : capDomPreview(stringifyLosslessJson(res.result, 2))
        );
      } else {
        setQueryResultText("null");
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Query failed";
      setQueryError(msg);
      setModalError(msg);
    } finally {
      setQueryBusy(false);
      setModalBusy(false);
    }
  };

  const handleUpdateSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!exec) return;
    setModalError(null);
    setUpdateResultText(null);
    if (!updateName.trim()) {
      setModalError("Update handler name is required.");
      return;
    }
    setModalBusy(true);
    try {
      const prepared = await prepareOutboundPayload(updateArgsJson, updateUnpackArray);
      const res = await client.updateWorkflow({
        namespace: exec.namespace,
        workflow_id: exec.workflow_id,
        run_id: exec.run_id,
        update_name: updateName.trim(),
        use_args_array: updateUnpackArray,
        ...prepared,
      });

      const stageUpper = String(res.stage || res.status || "").toUpperCase();
      const isNonTerminalStage =
        stageUpper === "ADMITTED" ||
        stageUpper === "ACCEPTED" ||
        stageUpper.endsWith("_ADMITTED") ||
        stageUpper.endsWith("_ACCEPTED");

      if (res.rejection || res.failure) {
        setModalError(
          res.rejection || res.failure?.message || "Update rejected by workflow"
        );
      } else if (res.payloads && res.payloads.length > 0) {
        const decoded = await decodePayloadsWithCodec(res.payloads, codecConfig);
        setUpdateResultDecrypted(decoded.some((d) => d.decryptedByCodec));
        setUpdateResultText(capDomPreview(decoded.map((d) => d.formattedText).join("\n")));
      } else if (isNonTerminalStage && !res.result_preview && res.result_json === undefined && res.result === undefined) {
        const cleanStage = stageUpper.replace(/^UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_/, "");
        setUpdateResultText(
          `[Update ${cleanStage}${res.update_id ? ` · id=${res.update_id}` : ""} — accepted and awaiting workflow completion]`
        );
      } else if (res.result_preview) {
        setUpdateResultText(tryPrettyJson(res.result_preview).formatted);
      } else if (res.result_json !== undefined) {
        setUpdateResultText(capDomPreview(stringifyLosslessJson(res.result_json, 2)));
      } else if (res.result !== undefined) {
        setUpdateResultText(
          typeof res.result === "string"
            ? tryPrettyJson(res.result).formatted
            : capDomPreview(stringifyLosslessJson(res.result, 2))
        );
      } else {
        setUpdateResultText(
          tryPrettyJson(stringifyLosslessJson(res, 2)).formatted
        );
      }
      onRefreshDetail();
    } catch (err) {
      setModalError(err instanceof Error ? err.message : "Update failed");
    } finally {
      setModalBusy(false);
    }
  };

  const handleForkSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!exec) return;
    setModalError(null);
    const clampedN = Math.max(1, Math.min(128, Math.round(forkCount)));
    setModalBusy(true);
    try {
      const res = await client.forkWorkflow({
        namespace: exec.namespace,
        workflow_id: forkTarget.workflow_id,
        run_id: forkTarget.run_id,
        num_branches: clampedN,
      });
      const ns = res.fork_latency_ns ?? res.latency_ns ?? null;
      if (ns !== null) {
        setLastForkLatency({
          workflowId: exec.workflow_id,
          latencyNs: ns,
        });
      }
      onToast(
        "success",
        `Forked ${clampedN} branches${ns !== null ? ` in ${formatLatencyNs(ns)}` : ""}`
      );
      setActiveModal(null);
      setSubTab("dag");
      onRefreshDetail();
      fetchDag();
    } catch (err) {
      setModalError(err instanceof Error ? err.message : "Fork failed");
    } finally {
      setModalBusy(false);
    }
  };

  const handleCancelOrTerminate = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!exec || (activeModal !== "cancel" && activeModal !== "terminate")) return;
    setModalError(null);
    setModalBusy(true);
    try {
      if (activeModal === "cancel") {
        await client.cancelWorkflow({
          namespace: exec.namespace,
          workflow_id: exec.workflow_id,
          run_id: exec.run_id,
          reason: reasonText.trim() || undefined,
        });
        onToast("success", "Cancel requested", exec.workflow_id);
      } else {
        await client.terminateWorkflow({
          namespace: exec.namespace,
          workflow_id: exec.workflow_id,
          run_id: exec.run_id,
          reason: reasonText.trim() || undefined,
        });
        onToast("warn", "Execution terminated", exec.workflow_id);
      }
      setActiveModal(null);
      onRefreshDetail();
    } catch (err) {
      setModalError(err instanceof Error ? err.message : "Operation failed");
    } finally {
      setModalBusy(false);
    }
  };

  const startedEventId = useMemo(
    () => detail?.events[0]?.event_id ?? 1,
    [detail?.events]
  );
  const terminalEventId = useMemo(() => {
    const evs = detail?.events ?? [];
    return evs.length > 0 ? evs[evs.length - 1].event_id : undefined;
  }, [detail?.events]);

  const matchingQueues = useMemo(() => {
    if (!exec || !queuesData?.queues) return [];
    return queuesData.queues.filter(
      (q) =>
        q.namespace === exec.namespace &&
        (q.task_queue === exec.task_queue || q.normal_queue_name === exec.task_queue)
    );
  }, [exec, queuesData?.queues]);

  if (loading && !detail) {
    return (
      <div className="space-y-3">
        <Button type="button" variant="ghost" size="sm" onClick={onBackToList}>
          <ArrowLeft className="h-3.5 w-3.5" />
          <span>Workflows</span>
        </Button>
        <Card className="p-12 text-center font-mono text-xs text-muted-foreground">
          Loading workflow execution...
        </Card>
      </div>
    );
  }

  if (error && !detail) {
    return (
      <div className="space-y-3">
        <Button type="button" variant="ghost" size="sm" onClick={onBackToList}>
          <ArrowLeft className="h-3.5 w-3.5" />
          <span>Workflows</span>
        </Button>
        <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-4 text-xs text-[#FF6166]">
          {error}
        </div>
      </div>
    );
  }

  if (!detail || !exec) {
    return (
      <div className="space-y-3">
        <Button type="button" variant="ghost" size="sm" onClick={onBackToList}>
          <ArrowLeft className="h-3.5 w-3.5" />
          <span>Workflows</span>
        </Button>
        <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-4 text-xs text-[#FF6166]">
          {error || "Execution details unavailable or did not match the requested workflow run."}
        </div>
      </div>
    );
  }

  const running = isRunningStatus(exec.status) && !exec.close_time_ms;
  const retryableTerminal = !running && isRetryableTerminalStatus(exec.status);
  const liveDurationMs = running
    ? Math.max(exec.duration_ms, nowMs - exec.start_time_ms)
    : exec.duration_ms;

  const hasDistinctFailureCause = Boolean(
    exec.failure?.cause_message &&
      exec.failure.cause_message.trim().length > 0 &&
      exec.failure.cause_message.trim() !== (exec.failure.message || "").trim()
  );
  const historyCompacted = Boolean(detail.history_compacted || exec.history_compacted);

  const branchCountBadge = Math.max(
    exec.total_branches || 1,
    dagData?.total_branches || 1
  );

  const pendingTotal =
    detail.pending_activities.length + detail.active_timers.length;

  const showBlockerBanner =
    running ||
    detail.why_waiting.kind !== "terminal" ||
    detail.why_waiting.severity !== "ok";

  return (
    <div data-testid="run-detail-view" className="mx-auto max-w-[1180px] space-y-3.5">
      {error && (
        <div
          data-testid="detail-refresh-error-banner"
          className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[#F5A623]/35 bg-[#F5A623]/10 px-4 py-2.5 text-xs text-[#FFB224]"
        >
          <span>Live refresh failed (showing last loaded snapshot): {error}</span>
          <Button
            type="button"
            variant="outline"
            size="xs"
            onClick={onRefreshDetail}
          >
            Retry
          </Button>
        </div>
      )}

      {/* Unified Sleek Run Header + Telemetry Strip */}
      <div className="overflow-hidden rounded-xl border border-[#222222] bg-[#0E0E10]">
        {/* Primary Identity + Operator Actions Row */}
        <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <Button
              type="button"
              variant="ghost"
              size="xs"
              data-testid="back-to-executions-btn"
              onClick={onBackToList}
              className="-ml-1.5 px-2 text-[#8A8A93] hover:text-[#EDEDED]"
            >
              <ArrowLeft className="h-3.5 w-3.5" />
              <span>Workflows</span>
            </Button>

            <span className="text-[#3F3F46]">/</span>

            <h1
              data-testid="detail-workflow-id"
              className="truncate font-mono text-[15px] font-semibold tracking-[-0.01em] text-[#EDEDED]"
            >
              {exec.workflow_id}
            </h1>

            <ExecutionStatusBadge
              status={exec.status}
              size="sm"
              testId="detail-status-badge"
            />

            <span className="rounded-md border border-[#242428] bg-[#151518] px-2 py-0.5 font-mono text-[11px] text-[#A1A1AA]">
              {exec.workflow_type}
            </span>

            {lastForkLatency && lastForkLatency.workflowId === exec.workflow_id && (
              <Badge variant="blue" data-testid="last-fork-latency-pill">
                forked in {formatLatencyNs(lastForkLatency.latencyNs)}
              </Badge>
            )}
          </div>

          <div
            data-testid="operator-action-bar"
            className="flex flex-wrap items-center gap-1.5"
          >
            {retryableTerminal && (
              <Button
                type="button"
                variant="default"
                size="xs"
                data-testid="action-retry-btn"
                disabled={retryingRun}
                onClick={handleRetryRun}
              >
                <RotateCcw className={cn("h-3 w-3", retryingRun && "animate-spin")} />
                <span>{retryingRun ? "Retrying..." : "Retry"}</span>
              </Button>
            )}
            <Button
              type="button"
              variant="blue"
              size="xs"
              data-testid="action-fork-btn"
              onClick={() => openModal("fork")}
            >
              <Play className="h-3 w-3" />
              <span>Fork Run</span>
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-testid="action-signal-btn"
              onClick={() => openModal("signal")}
            >
              Signal
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-testid="action-update-btn"
              onClick={() => openModal("update")}
            >
              Update
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-testid="action-query-btn"
              onClick={() => openModal("query")}
            >
              Query
            </Button>
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-testid="action-download-replay-btn"
              disabled={downloadingReplay}
              onClick={handleDownloadReplay}
            >
              <Download className="h-3 w-3" />
              <span>{downloadingReplay ? "Exporting..." : "JSON"}</span>
            </Button>
            {running && (
              <>
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  data-testid="action-cancel-btn"
                  onClick={() => openModal("cancel")}
                >
                  Cancel
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  size="xs"
                  data-testid="action-terminate-btn"
                  onClick={() => openModal("terminate")}
                >
                  Terminate
                </Button>
              </>
            )}
          </div>
        </div>

        {/* Compact Telemetry + Quick Drawer Toggle Strip */}
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[#1A1A1D] bg-[#0A0A0C] px-4 py-2 text-[11.5px]">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[#8A8A93]">
            <span>
              Duration{" "}
              <strong
                className={cn(
                  "tabular-mono font-medium",
                  running ? "text-[#38BDF8]" : "text-[#EDEDED]"
                )}
              >
                {formatDurationMs(liveDurationMs)}
              </strong>
            </span>

            <span className="text-[#2E2E32]">·</span>

            <span>
              Queue{" "}
              <button
                type="button"
                onClick={() => onOpenTaskQueues(exec.task_queue)}
                className="text-[#D4D4D8] underline-offset-2 hover:text-[#EDEDED] hover:underline"
              >
                {exec.task_queue}
              </button>
            </span>

            <span className="text-[#2E2E32]">·</span>

            <span className="inline-flex items-center gap-1.5">
              <span className="tabular-mono text-[#D4D4D8]">{exec.step_count} steps</span>
              <ResidencyBadge residency={exec.residency} />
              <span className="text-[#52525B]">S{exec.shard_id}</span>
            </span>

            <span className="text-[#2E2E32]">·</span>

            <span className="inline-flex items-center gap-1">
              <span>Run {shortId(exec.run_id, 8, 4)}</span>
              <CopyButton value={exec.run_id} />
            </span>

            {exec.parent_workflow_id && (
              <>
                <span className="text-[#2E2E32]">·</span>
                <button
                  type="button"
                  data-testid="parent-workflow-link"
                  onClick={() =>
                    onSelectExecution({
                      namespace: exec.parent_namespace || exec.namespace,
                      workflow_id: exec.parent_workflow_id,
                      run_id: exec.parent_run_id || "",
                      initialTab: "timeline",
                    })
                  }
                  className="text-[#C084FC] hover:underline"
                >
                  Parent:{" "}
                  {exec.parent_namespace && exec.parent_namespace !== exec.namespace
                    ? `${exec.parent_namespace}/${exec.parent_workflow_id}`
                    : exec.parent_workflow_id}
                </button>
              </>
            )}

            {exec.root_workflow_id && exec.root_workflow_id !== exec.workflow_id && (
              <>
                <span className="text-[#2E2E32]">·</span>
                <button
                  type="button"
                  data-testid="root-workflow-link"
                  onClick={() =>
                    onSelectExecution({
                      namespace: exec.root_namespace || exec.parent_namespace || exec.namespace,
                      workflow_id: exec.root_workflow_id,
                      run_id: exec.root_run_id || "",
                      initialTab: "dag",
                    })
                  }
                  className="text-[#C084FC] hover:underline"
                >
                  Root: {exec.root_workflow_id}
                </button>
              </>
            )}

            {exec.continued_execution_run_id && (
              <>
                <span className="text-[#2E2E32]">·</span>
                <button
                  type="button"
                  data-testid="prev-run-chain-link"
                  onClick={() =>
                    onSelectExecution({
                      namespace: exec.namespace,
                      workflow_id: exec.workflow_id,
                      run_id: exec.continued_execution_run_id,
                      initialTab: "timeline",
                    })
                  }
                  className="inline-flex items-center gap-1 text-[#38BDF8] hover:underline"
                >
                  <ArrowLeft className="h-3 w-3" />
                  <span>Prev ({shortId(exec.continued_execution_run_id, 6, 4)})</span>
                </button>
              </>
            )}

            {exec.next_execution_run_id && (
              <>
                <span className="text-[#2E2E32]">·</span>
                <button
                  type="button"
                  data-testid="next-run-chain-link"
                  onClick={() =>
                    onSelectExecution({
                      namespace: exec.namespace,
                      workflow_id: exec.workflow_id,
                      run_id: exec.next_execution_run_id!,
                      initialTab: "timeline",
                    })
                  }
                  className="inline-flex items-center gap-1 text-[#38BDF8] hover:underline"
                >
                  <span>Next ({shortId(exec.next_execution_run_id, 6, 4)})</span>
                  <ArrowRight className="h-3 w-3" />
                </button>
              </>
            )}
          </div>

          <div className="flex items-center gap-1.5">
            <button
              type="button"
              onClick={() => setIoExpanded((v) => !v)}
              className={cn(
                "inline-flex h-6 items-center gap-1 rounded-md border px-2 text-[11px] font-medium transition-colors",
                ioExpanded
                  ? "border-[#38383E] bg-[#1F1F24] text-[#EDEDED]"
                  : "border-[#222226] bg-[#121215] text-[#A1A1AA] hover:text-[#EDEDED]"
              )}
            >
              {ioExpanded ? (
                <ChevronDown className="h-3 w-3" />
              ) : (
                <ChevronRight className="h-3 w-3" />
              )}
              <span>Input &amp; Result</span>
              {exec.failure && (
                <span className="ml-0.5 h-1.5 w-1.5 rounded-full bg-[#E5484D]" />
              )}
            </button>

            <button
              type="button"
              onClick={() => setSummaryExpanded((v) => !v)}
              className={cn(
                "inline-flex h-6 items-center gap-1 rounded-md border px-2 text-[11px] font-medium transition-colors",
                summaryExpanded
                  ? "border-[#38383E] bg-[#1F1F24] text-[#EDEDED]"
                  : "border-[#222226] bg-[#121215] text-[#A1A1AA] hover:text-[#EDEDED]"
              )}
            >
              {summaryExpanded ? (
                <ChevronDown className="h-3 w-3" />
              ) : (
                <ChevronRight className="h-3 w-3" />
              )}
              <span>Details</span>
            </button>
          </div>
        </div>

        {/* Optional Expandable Run Input & Result Drawer */}
        {ioExpanded && (
          <div className="grid grid-cols-1 gap-3 border-t border-[#1A1A1D] bg-[#0B0B0E] p-4 lg:grid-cols-2">
            <PayloadInspector
              title="Workflow Input"
              payloads={exec.input_payloads}
              fallbackPreview={exec.input_preview}
              codecConfig={codecConfig}
              client={client}
              namespace={exec.namespace}
              workflowId={exec.workflow_id}
              runId={exec.run_id}
              eventId={startedEventId}
              maxHeightClass="max-h-48"
              emptyLabel="Null / Empty input"
            />

            {exec.failure ? (
              <Card className="border-[#E5484D]/35 bg-[#E5484D]/10 p-3.5">
                <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="text-xs font-medium text-[#FF6166]">
                      Failure · {exec.failure.failure_type || "WorkflowFailure"}
                    </span>
                    {exec.failure.retry_state && (
                      <Badge variant="red" className="px-1.5 py-0 font-mono text-[10px]">
                        {exec.failure.retry_state.replace(/^RETRY_STATE_/, "")}
                      </Badge>
                    )}
                  </div>
                  <CopyButton
                    value={[
                      exec.failure.message,
                      hasDistinctFailureCause ? `Cause: ${exec.failure.cause_message}` : "",
                      exec.failure.stack_trace || "",
                    ]
                      .filter(Boolean)
                      .join("\n")}
                    label="Copy"
                  />
                </div>
                <div className="font-mono text-xs text-foreground">
                  {exec.failure.message}
                </div>
                {hasDistinctFailureCause && (
                  <div className="mt-2 rounded-md border border-[#E5484D]/30 border-l-2 border-l-[#E5484D] bg-[#0A0809] px-3 py-2 font-mono text-xs text-[#EDEDED]">
                    <span className="text-[#FF6166]">Root cause: </span>
                    <span>{exec.failure.cause_message}</span>
                  </div>
                )}
                {exec.failure.stack_trace && (
                  <pre className="tabular-mono mt-2 max-h-44 overflow-auto whitespace-pre-wrap break-words rounded border border-border bg-background p-2.5 text-[11px] text-muted-foreground">
                    {exec.failure.stack_trace}
                  </pre>
                )}
              </Card>
            ) : (
              <PayloadInspector
                title="Workflow Result"
                payloads={exec.result_payloads}
                fallbackPreview={exec.result_preview}
                codecConfig={codecConfig}
                client={client}
                namespace={exec.namespace}
                workflowId={exec.workflow_id}
                runId={exec.run_id}
                eventId={terminalEventId}
                maxHeightClass="max-h-48"
                emptyLabel={running ? "In progress" : "Null output"}
              />
            )}
          </div>
        )}

        {/* Optional Expandable Full Metadata Grid */}
        {summaryExpanded && (
          <div className="grid grid-cols-2 gap-x-6 gap-y-3 border-t border-[#1A1A1D] bg-[#0B0B0E] p-4 text-xs sm:grid-cols-4">
            <div>
              <div className="text-[11px] text-[#71717A]">Full Run ID</div>
              <div className="mt-0.5 flex items-center gap-1 font-mono text-[#EDEDED]">
                <span className="truncate" title={exec.run_id}>
                  {shortId(exec.run_id, 12, 6)}
                </span>
                <CopyButton value={exec.run_id} />
              </div>
            </div>

            <div>
              <div className="text-[11px] text-[#71717A]">Start Time</div>
              <div className="tabular-mono mt-0.5 font-mono text-[#EDEDED]">
                {formatTimestamp(exec.start_time_ms)}
              </div>
            </div>

            <div>
              <div className="text-[11px] text-[#71717A]">Close Time</div>
              <div className="tabular-mono mt-0.5 font-mono text-[#EDEDED]">
                {exec.close_time_ms ? formatTimestamp(exec.close_time_ms) : "In progress"}
              </div>
            </div>

            <div>
              <div className="text-[11px] text-[#71717A]">CAS Dedup / Size</div>
              <div className="tabular-mono mt-0.5 font-mono text-[#EDEDED]">
                {detail.cas_stats.unique_cas_blobs} blobs ·{" "}
                {formatBytes(
                  detail.cas_stats.total_cas_bytes + detail.cas_stats.inline_bytes
                )}
              </div>
            </div>
          </div>
        )}
      </div>

      {/* Workflow Failure Root-Cause Alert Card */}
      {exec.failure && (
        <div
          data-testid="workflow-failure-alert"
          className="rounded-xl border border-[#E5484D]/35 bg-[#E5484D]/[0.08] px-4 py-3"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-2">
              <AlertTriangle className="h-3.5 w-3.5 shrink-0 text-[#FF6166]" />
              <span className="text-xs font-semibold text-[#FF6166]">
                {exec.failure.failure_type || "WorkflowFailure"}
              </span>
              {exec.failure.retry_state && (
                <Badge
                  variant="red"
                  data-testid="workflow-failure-retry-state"
                  className="px-1.5 py-0 font-mono text-[10px]"
                >
                  {exec.failure.retry_state.replace(/^RETRY_STATE_/, "")}
                </Badge>
              )}
            </div>

            <CopyButton
              value={[
                exec.failure.message,
                hasDistinctFailureCause ? `Cause: ${exec.failure.cause_message}` : "",
                exec.failure.stack_trace || "",
              ]
                .filter(Boolean)
                .join("\n")}
              label="Copy"
            />
          </div>

          <div
            data-testid="workflow-failure-message"
            className="mt-1.5 font-mono text-xs text-[#EDEDED]"
          >
            {exec.failure.message}
          </div>

          {hasDistinctFailureCause && (
            <div
              data-testid="workflow-failure-cause"
              className="mt-2 rounded-md border border-[#E5484D]/30 border-l-2 border-l-[#E5484D] bg-[#0A0809] px-3 py-2 font-mono text-xs text-[#EDEDED]"
            >
              <span className="text-[#FF6166]">Root cause: </span>
              <span>{exec.failure.cause_message}</span>
            </div>
          )}

          {exec.failure.stack_trace && (
            <pre className="tabular-mono mt-2 max-h-36 overflow-auto whitespace-pre-wrap break-words rounded border border-white/[0.06] bg-[#09090B] p-2.5 font-mono text-[11px] text-[#A1A1AA]">
              {exec.failure.stack_trace}
            </pre>
          )}
        </div>
      )}

      {/* Compacted Archived History Notice */}
      {historyCompacted && (
        <div
          data-testid="history-compacted-banner"
          className="flex items-center gap-2.5 rounded-lg border border-[#38BDF8]/25 bg-[#38BDF8]/[0.06] px-4 py-2.5 text-xs text-[#D4D4D8]"
        >
          <Info className="h-3.5 w-3.5 shrink-0 text-[#38BDF8]" />
          <span>
            Intermediate DAG steps were compacted to{" "}
            <code className="rounded bg-white/[0.06] px-1 py-0.5 font-mono text-[11px] text-[#EDEDED]">
              ArchivedTerminalSummary
            </code>
            . Workflow input, final output, and terminal metadata remain available.
          </span>
        </div>
      )}

      {/* Live Blocker Callout (only shown when active, waiting, retrying, or non-ok) */}
      {showBlockerBanner && (
        <WhyWaitingBannerCard
          banner={detail.why_waiting}
          serverClockSkewMs={serverClockSkewMs}
          onOpenTaskQueues={onOpenTaskQueues}
        />
      )}

      {/* Consolidated Single-Row Underline Tabs + Trace View Switcher */}
      <Tabs value={subTab} onValueChange={(v) => setSubTab(v as InspectorTab)}>
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#222222]">
          <TabsList className="w-auto border-b-0">
            <TabsTrigger value="timeline" data-testid="inspector-subtab-timeline">
              <span>Trace</span>
              <span className="tabular-mono font-mono text-[11px] text-faint">
                {detail.events.length}
              </span>
            </TabsTrigger>

            <TabsTrigger value="dag" data-testid="inspector-subtab-dag">
              <span>Fork DAG &amp; Diff</span>
              {branchCountBadge > 1 && (
                <Badge variant="purple" className="px-1.5 py-0 text-[10px]">
                  {branchCountBadge}
                </Badge>
              )}
            </TabsTrigger>

            <TabsTrigger value="queries" data-testid="inspector-subtab-queries">
              <span>Queries</span>
            </TabsTrigger>

            <TabsTrigger value="pending" data-testid="inspector-subtab-pending">
              <span>Pending</span>
              {pendingTotal > 0 && (
                <Badge variant="amber" className="px-1.5 py-0 text-[10px]">
                  {pendingTotal}
                </Badge>
              )}
            </TabsTrigger>

            <TabsTrigger value="metadata" data-testid="inspector-subtab-metadata">
              <span>Workers &amp; Metadata</span>
            </TabsTrigger>
          </TabsList>

          {subTab === "timeline" && (
            <div className="mb-1.5 inline-flex items-center rounded-lg border border-[#222222] bg-[#0D0D0F] p-0.5">
              <button
                type="button"
                data-testid="history-mode-timeline"
                onClick={() => setHistoryMode("timeline")}
                className={cn(
                  "h-6 rounded-md px-2.5 text-[11px] font-medium transition-colors",
                  historyMode === "timeline"
                    ? "bg-[#222226] text-[#EDEDED]"
                    : "text-[#8A8A93] hover:text-[#EDEDED]"
                )}
              >
                Waterfall
              </button>
              <button
                type="button"
                data-testid="history-mode-compact"
                onClick={() => setHistoryMode("compact")}
                className={cn(
                  "h-6 rounded-md px-2.5 text-[11px] font-medium transition-colors",
                  historyMode === "compact"
                    ? "bg-[#222226] text-[#EDEDED]"
                    : "text-[#8A8A93] hover:text-[#EDEDED]"
                )}
              >
                Compact
              </button>
              <button
                type="button"
                data-testid="inspector-subtab-events"
                onClick={() => setHistoryMode("events")}
                className={cn(
                  "h-6 rounded-md px-2.5 text-[11px] font-medium transition-colors",
                  historyMode === "events"
                    ? "bg-[#222226] text-[#EDEDED]"
                    : "text-[#8A8A93] hover:text-[#EDEDED]"
                )}
              >
                Events ({detail.events.length})
              </button>
            </div>
          )}
        </div>

        {/* Tab 1: Trace Waterfall / Compact / Event Log */}
        <TabsContent value="timeline" className="pt-1">
          {historyMode === "events" ? (
            <EventHistoryTable
              events={detail.events}
              namespace={exec.namespace}
              workflowId={exec.workflow_id}
              runId={exec.run_id}
              codecConfig={codecConfig}
              client={client}
              onDownloadReplay={handleDownloadReplay}
              downloadingReplay={downloadingReplay}
            />
          ) : (
            <WaterfallTimeline
              spans={detail.timeline}
              events={detail.events}
              runStartTimeMs={exec.start_time_ms}
              runCloseTimeMs={exec.close_time_ms}
              runStatus={exec.status}
              workflowType={exec.workflow_type}
              namespace={exec.namespace}
              workflowId={exec.workflow_id}
              runId={exec.run_id}
              codecConfig={codecConfig}
              client={client}
              mode={historyMode}
              serverClockSkewMs={serverClockSkewMs}
              onSelectExecution={onSelectExecution}
            />
          )}
        </TabsContent>

        {/* Tab 2: Fork DAG & Diff */}
        <TabsContent value="dag">
          <ForkDagView
            dag={dagData}
            loading={dagLoading}
            error={dagError}
            currentRunId={exec.run_id}
            client={client}
            onSelectExecution={onSelectExecution}
            onOpenForkModalForTarget={(target) => {
              setForkTarget(target);
              setModalError(null);
              setActiveModal("fork");
            }}
            onRefreshDag={() => {
              fetchDag();
              onRefreshDetail();
            }}
            onToast={onToast}
          />
        </TabsContent>

        {/* Tab 3: Dedicated Interactive Queries Tab (Temporal Web UI style) */}
        <TabsContent value="queries">
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
            <Card className="p-4 lg:col-span-5">
              <form onSubmit={executeWorkflowQuery} className="space-y-3.5">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-semibold text-foreground">
                    Run @workflow.query
                  </span>
                  {codecConfig.enabled && codecConfig.encodeOutbound && (
                    <Badge variant="green">Codec Active</Badge>
                  )}
                </div>

                {queryError && (
                  <div className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]">
                    {queryError}
                  </div>
                )}

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-muted-foreground">
                    Query Type
                  </label>
                  <Input
                    type="text"
                    data-testid="tab-query-name-input"
                    value={queryType}
                    onChange={(e) => setQueryType(e.target.value)}
                    placeholder="get_state"
                    className="font-mono"
                  />
                  <div className="flex flex-wrap gap-1 pt-0.5">
                    {["get_state", "get_progress", "__stack_trace"].map((preset) => (
                      <Button
                        key={preset}
                        type="button"
                        variant="outline"
                        size="xs"
                        onClick={() => setQueryType(preset)}
                        className="h-6 px-2 font-mono text-[10.5px]"
                      >
                        {preset}
                      </Button>
                    ))}
                  </div>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-muted-foreground">
                    Query Arguments JSON <span className="text-faint">(optional)</span>
                  </label>
                  <Textarea
                    rows={4}
                    data-testid="tab-query-args-input"
                    value={queryArgsJson}
                    onChange={(e) => setQueryArgsJson(e.target.value)}
                    placeholder="Leave empty for 0-argument query"
                    className="font-mono"
                  />
                  <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
                    <Checkbox
                      checked={queryUnpackArray}
                      onCheckedChange={(c) => setQueryUnpackArray(c === true)}
                    />
                    <span>Unpack array into positional arguments</span>
                  </label>
                </div>

                <Button
                  type="submit"
                  variant="default"
                  size="sm"
                  data-testid="tab-query-submit-btn"
                  disabled={queryBusy}
                >
                  <Play className="h-3.5 w-3.5" />
                  <span>{queryBusy ? "Querying..." : "Run Query"}</span>
                </Button>
              </form>
            </Card>

            <Card className="flex flex-col overflow-hidden bg-background lg:col-span-7">
              <div className="flex items-center justify-between border-b border-border bg-card px-4 py-2.5">
                <div className="flex items-center gap-2">
                  <span className="text-xs font-medium text-foreground">Query Result</span>
                  {queryResultDecrypted && (
                    <Badge variant="green">Decrypted via Local Codec</Badge>
                  )}
                </div>
                {queryResultText && <CopyButton value={queryResultText} label="Copy" />}
              </div>
              {queryResultText !== null ? (
                <pre
                  data-testid="tab-query-result"
                  className="tabular-mono max-h-96 flex-1 overflow-auto whitespace-pre-wrap break-words p-4 text-xs leading-relaxed text-foreground"
                >
                  {queryResultText}
                </pre>
              ) : (
                <div className="flex flex-1 items-center justify-center p-12 font-mono text-xs text-faint">
                  Submit a query to inspect live workflow state without mutating history.
                </div>
              )}
            </Card>
          </div>
        </TabsContent>

        {/* Tab 4: Pending Activities & Active Timers */}
        <TabsContent value="pending" className="space-y-4">
          <Card className="overflow-hidden">
            <div className="border-b border-border bg-card px-4 py-2.5 text-xs font-medium text-foreground">
              Pending Activities ({detail.pending_activities.length})
            </div>
            {detail.pending_activities.length === 0 ? (
              <div className="p-8 text-center font-mono text-xs text-faint">
                No pending or retrying activities.
              </div>
            ) : (
              <Table>
                <TableHeader>
                  <TableRow className="bg-background/50 hover:bg-background/50">
                    <TableHead>Activity ID</TableHead>
                    <TableHead>Activity Type</TableHead>
                    <TableHead>State</TableHead>
                    <TableHead>Attempt</TableHead>
                    <TableHead>Next Retry</TableHead>
                    <TableHead>Heartbeat</TableHead>
                    <TableHead>Last Failure</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {detail.pending_activities.map((act) => {
                    const retryRem =
                      act.next_retry_time_ms && act.next_retry_time_ms > 0
                        ? Math.max(0, act.next_retry_time_ms - nowMs)
                        : null;
                    return (
                      <TableRow key={act.activity_id} className="font-mono text-xs">
                        <TableCell className="text-muted-foreground">
                          #{act.activity_id}
                        </TableCell>
                        <TableCell className="font-medium text-foreground">
                          {act.activity_type}
                        </TableCell>
                        <TableCell>
                          <ExecutionStatusBadge status={act.state} />
                        </TableCell>
                        <TableCell className="tabular-mono">
                          {act.attempt} / {act.max_attempts || "∞"}
                        </TableCell>
                        <TableCell className="tabular-mono text-[#FFB224]">
                          {retryRem !== null ? formatCountdownMs(retryRem) : "n/a"}
                        </TableCell>
                        <TableCell
                          data-testid={`pending-act-heartbeat-${act.activity_id}`}
                          className={cn(
                            "max-w-xs truncate",
                            act.heartbeat_preview ? "text-[#38BDF8]" : "text-faint"
                          )}
                          title={act.heartbeat_preview || undefined}
                        >
                          {act.heartbeat_preview || "n/a"}
                        </TableCell>
                        <TableCell
                          data-testid={`pending-act-failure-${act.activity_id}`}
                          className={cn(
                            "max-w-sm truncate",
                            act.last_failure ? "text-[#FF6166]" : "text-faint"
                          )}
                          title={act.last_failure || undefined}
                        >
                          {act.last_failure || "n/a"}
                        </TableCell>
                      </TableRow>
                    );
                  })}
                </TableBody>
              </Table>
            )}
          </Card>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card className="overflow-hidden">
              <div className="border-b border-border bg-card px-4 py-2.5 text-xs font-medium text-foreground">
                Active Timers ({detail.active_timers.length})
              </div>
              {detail.active_timers.length === 0 ? (
                <div className="p-6 text-center font-mono text-xs text-faint">
                  No sleeping user timers.
                </div>
              ) : (
                <div className="divide-y divide-border font-mono text-xs">
                  {detail.active_timers.map((tm) => {
                    const rem =
                      tm.fire_at_ms > 0
                        ? Math.max(0, tm.fire_at_ms - nowMs)
                        : Math.max(0, tm.remaining_ms);
                    return (
                      <div
                        key={tm.timer_id}
                        className="flex items-center justify-between px-4 py-2.5"
                      >
                        <div className="flex items-center gap-2">
                          <span className="text-foreground">Timer #{tm.timer_id}</span>
                          <ResidencyBadge residency={tm.residency} />
                        </div>
                        <span className="tabular-mono text-[#FFB224]">
                          fires in {formatCountdownMs(rem)}
                        </span>
                      </div>
                    );
                  })}
                </div>
              )}
            </Card>

            <Card className="overflow-hidden">
              <div className="border-b border-border bg-card px-4 py-2.5 text-xs font-medium text-foreground">
                Active Child Workflows ({detail.active_children.length})
              </div>
              {detail.active_children.length === 0 ? (
                <div className="p-6 text-center font-mono text-xs text-faint">
                  No active child workflows.
                </div>
              ) : (
                <div className="divide-y divide-border font-mono text-xs">
                  {detail.active_children.map((ch) => (
                    <div
                      key={`${ch.child_workflow_id}-${ch.initiated_event_id}`}
                      className="flex items-center justify-between px-4 py-2.5"
                    >
                      <span className="text-foreground">{ch.child_workflow_id}</span>
                      <Button
                        type="button"
                        variant="outline"
                        size="xs"
                        onClick={() =>
                          onSelectExecution({
                            namespace: ch.namespace || exec.namespace,
                            workflow_id: ch.child_workflow_id,
                            run_id: ch.child_run_id,
                            initialTab: "timeline",
                          })
                        }
                      >
                        Inspect
                      </Button>
                    </div>
                  ))}
                </div>
              )}
            </Card>
          </div>
        </TabsContent>

        {/* Tab 5: Workers & Metadata (Connected Pollers for exec.task_queue + Memo + SearchAttributes + Timeouts) */}
        <TabsContent value="metadata">
          <div data-testid="metadata-pending-tab" className="space-y-4">
            <Card className="overflow-hidden">
              <div className="flex items-center justify-between border-b border-border bg-card px-4 py-2.5">
                <span className="text-xs font-medium text-foreground">
                  Workers Polling Task Queue `{exec.task_queue}`
                </span>
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => onOpenTaskQueues(exec.task_queue)}
                >
                  Open Task Queues
                </Button>
              </div>
              {matchingQueues.length === 0 ||
              matchingQueues.every(
                (q) => q.workflow_pollers.length === 0 && q.activity_pollers.length === 0
              ) ? (
                <div className="p-6 text-center font-mono text-xs text-faint">
                  No active workers currently polling `{exec.task_queue}`.
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow className="bg-background/50 hover:bg-background/50">
                      <TableHead>Worker Identity</TableHead>
                      <TableHead>Poller Type</TableHead>
                      <TableHead>Queue Kind</TableHead>
                      <TableHead className="text-right">Last Poll Age</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {matchingQueues.flatMap((q) => [
                      ...q.workflow_pollers.map((p, idx) => (
                        <TableRow
                          key={`wf-${q.task_queue}-${p.identity}-${idx}`}
                          className="font-mono text-xs"
                        >
                          <TableCell className="text-foreground">{p.identity}</TableCell>
                          <TableCell>
                            <Badge variant="blue">Workflow Task</Badge>
                          </TableCell>
                          <TableCell className="text-muted-foreground">
                            {q.is_sticky ? "Sticky" : "Normal"}
                          </TableCell>
                          <TableCell className="tabular-mono text-right text-muted-foreground">
                            {formatDurationMs(p.age_ms)} ago
                          </TableCell>
                        </TableRow>
                      )),
                      ...q.activity_pollers.map((p, idx) => (
                        <TableRow
                          key={`act-${q.task_queue}-${p.identity}-${idx}`}
                          className="font-mono text-xs"
                        >
                          <TableCell className="text-foreground">{p.identity}</TableCell>
                          <TableCell>
                            <Badge variant="green">Activity Task</Badge>
                          </TableCell>
                          <TableCell className="text-muted-foreground">Normal</TableCell>
                          <TableCell className="tabular-mono text-right text-muted-foreground">
                            {formatDurationMs(p.age_ms)} ago
                          </TableCell>
                        </TableRow>
                      )),
                    ])}
                  </TableBody>
                </Table>
              )}
            </Card>

            <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
              <Card className="p-4">
                <div className="mb-2 text-xs font-medium text-foreground">Memo</div>
                {Object.keys(exec.memo || {}).length === 0 ? (
                  <div className="font-mono text-xs text-faint">None</div>
                ) : (
                  <dl className="space-y-1.5 font-mono text-xs">
                    {Object.entries(exec.memo).map(([k, v]) => (
                      <div key={k} className="flex justify-between gap-2">
                        <dt className="text-muted-foreground">{k}</dt>
                        <dd className="break-all text-right text-foreground">{String(v)}</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </Card>

              <Card className="p-4">
                <div className="mb-2 text-xs font-medium text-foreground">
                  Search Attributes
                </div>
                {Object.keys(exec.search_attributes || {}).length === 0 ? (
                  <div className="font-mono text-xs text-faint">None</div>
                ) : (
                  <dl className="space-y-1.5 font-mono text-xs">
                    {Object.entries(exec.search_attributes).map(([k, v]) => (
                      <div key={k} className="flex justify-between gap-2">
                        <dt className="text-muted-foreground">{k}</dt>
                        <dd className="break-all text-right text-foreground">
                          {typeof v === "string" ? v : stringifyLosslessJson(v)}
                        </dd>
                      </div>
                    ))}
                  </dl>
                )}
              </Card>

              <Card className="p-4">
                <div className="mb-2 text-xs font-medium text-foreground">
                  Timeout Configuration
                </div>
                <dl className="tabular-mono space-y-1.5 font-mono text-xs">
                  <div className="flex justify-between">
                    <dt className="text-muted-foreground">Execution Timeout</dt>
                    <dd className="text-foreground">
                      {exec.workflow_execution_timeout_ms
                        ? formatDurationMs(exec.workflow_execution_timeout_ms)
                        : "Unbounded"}
                    </dd>
                  </div>
                  <div className="flex justify-between">
                    <dt className="text-muted-foreground">Run Timeout</dt>
                    <dd className="text-foreground">
                      {exec.workflow_run_timeout_ms
                        ? formatDurationMs(exec.workflow_run_timeout_ms)
                        : "Unbounded"}
                    </dd>
                  </div>
                  <div className="flex justify-between">
                    <dt className="text-muted-foreground">Task Timeout</dt>
                    <dd className="text-foreground">
                      {exec.workflow_task_timeout_ms
                        ? formatDurationMs(exec.workflow_task_timeout_ms)
                        : "10.0s"}
                    </dd>
                  </div>
                </dl>
              </Card>
            </div>
          </div>
        </TabsContent>
      </Tabs>

      {/* Shadcn Operator Action Dialog */}
      <Dialog
        open={Boolean(activeModal)}
        onOpenChange={(open) => !open && setActiveModal(null)}
      >
        <DialogContent
          data-testid={activeModal ? `operator-modal-${activeModal}` : undefined}
        >
          <DialogHeader>
            <DialogTitle>
              {activeModal === "signal" && "Send Signal"}
              {activeModal === "update" && "Send @workflow.update"}
              {activeModal === "query" && "Run @workflow.query"}
              {activeModal === "fork" && "Fork Workflow Execution"}
              {activeModal === "cancel" && "Cancel Workflow Execution"}
              {activeModal === "terminate" && "Terminate Workflow Execution"}
            </DialogTitle>
            <DialogDescription className="font-mono text-xs">
              {activeModal === "fork" ? forkTarget.workflow_id : exec.workflow_id}
            </DialogDescription>
          </DialogHeader>

          {(activeModal === "signal" ||
            activeModal === "update" ||
            activeModal === "query") && (
            <form
              onSubmit={
                activeModal === "signal"
                  ? handleSignalSubmit
                  : activeModal === "update"
                    ? handleUpdateSubmit
                    : executeWorkflowQuery
              }
              className="space-y-3.5"
            >
              {codecConfig.enabled && codecConfig.encodeOutbound && (
                <div className="flex items-center gap-2 rounded-md border border-[#17B169]/30 bg-[#17B169]/10 px-3 py-1.5 text-xs text-[#3FB950]">
                  <Lock className="h-3.5 w-3.5" />
                  <span>Encrypted locally via PayloadCodec</span>
                </div>
              )}

              {modalError && (
                <div
                  data-testid="operator-modal-error"
                  className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]"
                >
                  {modalError}
                </div>
              )}

              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  {activeModal === "signal"
                    ? "Signal Name"
                    : activeModal === "update"
                      ? "Update Handler"
                      : "Query Type"}
                </label>
                <Input
                  type="text"
                  data-testid="operator-name-input"
                  value={
                    activeModal === "signal"
                      ? signalName
                      : activeModal === "update"
                        ? updateName
                        : queryType
                  }
                  onChange={(e) => {
                    if (activeModal === "signal") setSignalName(e.target.value);
                    else if (activeModal === "update") setUpdateName(e.target.value);
                    else setQueryType(e.target.value);
                  }}
                  className="font-mono"
                />
              </div>

              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  {activeModal === "query"
                    ? "Arguments JSON (optional)"
                    : "Arguments JSON"}
                </label>
                <Textarea
                  rows={5}
                  data-testid="operator-payload-input"
                  value={
                    activeModal === "signal"
                      ? signalArgsJson
                      : activeModal === "update"
                        ? updateArgsJson
                        : queryArgsJson
                  }
                  onChange={(e) => {
                    if (activeModal === "signal") setSignalArgsJson(e.target.value);
                    else if (activeModal === "update") setUpdateArgsJson(e.target.value);
                    else setQueryArgsJson(e.target.value);
                  }}
                  placeholder={
                    activeModal === "query"
                      ? "Leave empty for 0-argument query"
                      : "{}"
                  }
                  className="font-mono"
                />
                <label className="inline-flex cursor-pointer items-center gap-2 pt-1 text-xs text-muted-foreground">
                  <Checkbox
                    checked={
                      activeModal === "signal"
                        ? signalUnpackArray
                        : activeModal === "update"
                          ? updateUnpackArray
                          : queryUnpackArray
                    }
                    onCheckedChange={(c) => {
                      const val = c === true;
                      if (activeModal === "signal") setSignalUnpackArray(val);
                      else if (activeModal === "update") setUpdateUnpackArray(val);
                      else setQueryUnpackArray(val);
                    }}
                  />
                  <span>Unpack array into positional arguments</span>
                </label>
              </div>

              {((activeModal === "update" && updateResultText !== null) ||
                (activeModal === "query" && queryResultText !== null)) && (
                <Card data-testid="operator-inline-result" className="bg-background p-3">
                  <div className="mb-1.5 flex items-center justify-between">
                    <div className="flex items-center gap-2">
                      <span className="text-xs font-medium text-foreground">Response</span>
                      {((activeModal === "update" && updateResultDecrypted) ||
                        (activeModal === "query" && queryResultDecrypted)) && (
                        <Badge variant="green">Decrypted via Local Codec</Badge>
                      )}
                    </div>
                    <CopyButton
                      value={
                        (activeModal === "update" ? updateResultText : queryResultText) || ""
                      }
                      label="Copy"
                    />
                  </div>
                  <pre className="tabular-mono max-h-56 overflow-auto whitespace-pre-wrap break-words text-xs text-foreground">
                    {activeModal === "update" ? updateResultText : queryResultText}
                  </pre>
                </Card>
              )}

              <DialogFooter>
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  onClick={() => setActiveModal(null)}
                >
                  Close
                </Button>
                <Button
                  type="submit"
                  variant="default"
                  size="sm"
                  data-testid="operator-submit-btn"
                  disabled={modalBusy}
                >
                  {modalBusy ? "Running..." : "Submit"}
                </Button>
              </DialogFooter>
            </form>
          )}

          {activeModal === "fork" && (
            <form onSubmit={handleForkSubmit} className="space-y-4">
              {modalError && (
                <div className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]">
                  {modalError}
                </div>
              )}

              <div>
                <div className="mb-2 flex items-center justify-between">
                  <span className="text-xs font-medium text-foreground">
                    Branch count (2..128)
                  </span>
                  <Badge variant="blue" className="tabular-mono">
                    fork({forkCount})
                  </Badge>
                </div>

                <div className="mb-3 flex flex-wrap gap-1.5">
                  {[2, 4, 8, 16, 32, 64, 128].map((preset) => (
                    <Button
                      key={preset}
                      type="button"
                      variant={forkCount === preset ? "secondary" : "outline"}
                      size="xs"
                      data-testid={`fork-preset-${preset}`}
                      onClick={() => setForkCount(preset)}
                      className="tabular-mono font-mono"
                    >
                      {preset}x
                    </Button>
                  ))}
                </div>

                <input
                  type="range"
                  min={2}
                  max={128}
                  data-testid="fork-count-slider"
                  value={forkCount}
                  onChange={(e) => setForkCount(Number(e.target.value))}
                  className="w-full accent-[#3291FF]"
                />
              </div>

              <DialogFooter>
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  onClick={() => setActiveModal(null)}
                >
                  Cancel
                </Button>
                <Button
                  type="submit"
                  variant="default"
                  size="sm"
                  data-testid="confirm-fork-submit-btn"
                  disabled={modalBusy}
                >
                  {modalBusy ? "Forking..." : `Fork ${forkCount} branches`}
                </Button>
              </DialogFooter>
            </form>
          )}

          {(activeModal === "cancel" || activeModal === "terminate") && (
            <form onSubmit={handleCancelOrTerminate} className="space-y-4">
              {modalError && (
                <div className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]">
                  {modalError}
                </div>
              )}

              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">Reason</label>
                <Input
                  type="text"
                  data-testid="cancel-terminate-reason-input"
                  value={reasonText}
                  onChange={(e) => setReasonText(e.target.value)}
                  className="font-mono"
                />
              </div>

              <DialogFooter>
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  onClick={() => setActiveModal(null)}
                >
                  Back
                </Button>
                <Button
                  type="submit"
                  variant={activeModal === "terminate" ? "destructive" : "default"}
                  size="sm"
                  data-testid="confirm-cancel-terminate-btn"
                  disabled={modalBusy}
                >
                  {modalBusy
                    ? "Submitting..."
                    : activeModal === "terminate"
                      ? "Terminate"
                      : "Request Cancel"}
                </Button>
              </DialogFooter>
            </form>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
};
