import React, { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowDown,
  ArrowUp,
  ArrowUpRight,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Clock,
  Database,
  GitBranch,
  Loader2,
  Search,
  Tag,
  Workflow,
  X,
  XCircle,
  Zap,
} from "lucide-react";
import type { RawHistoryEventItem, WaterfallSpan } from "../types/api";
import type { CodecConfig, SelectedExecutionRef } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import {
  capDomPreview,
  formatBytes,
  formatDurationMs,
  isRunningStatus,
  tryPrettyJson,
} from "../utils/format";
import { CopyButton, ExecutionStatusBadge } from "./StatusBadges";
import { PayloadInspector } from "./PayloadInspector";
import { useLiveNow } from "../hooks/useLiveNow";
import { Button } from "./ui/button";
import { cn } from "../lib/utils";

interface WaterfallTimelineProps {
  spans: WaterfallSpan[];
  events: RawHistoryEventItem[];
  runStartTimeMs: number;
  runCloseTimeMs: number | null;
  runStatus: string;
  workflowType?: string;
  workflowId: string;
  namespace: string;
  runId: string;
  codecConfig: CodecConfig;
  client: FluxUiClient;
  mode?: "timeline" | "compact";
  serverClockSkewMs?: number;
  onSelectExecution: (ref: SelectedExecutionRef) => void;
}

type SpanFilterKind = "all" | "issues" | "activity" | "fork" | "timer" | "state";
type InspectorSubTab = "overview" | "payloads" | "events" | "raw";

function isRecoveredSpan(sp: WaterfallSpan): boolean {
  const st = sp.status.toLowerCase();
  return sp.attempt > 1 && (st === "completed" || st === "fired" || st === "signaled");
}

function isFailedSpan(sp: WaterfallSpan): boolean {
  const st = sp.status.toLowerCase();
  return (
    st === "failed" ||
    st === "timedout" ||
    st === "timed_out" ||
    st === "terminated" ||
    st === "canceled" ||
    st === "cancelled"
  );
}

function isSyntheticForkActivity(sp: WaterfallSpan): boolean {
  const lbl = sp.label.toLowerCase();
  return lbl.startsWith("__flux_sdk_sys_");
}

function displaySpanLabel(sp: WaterfallSpan): string {
  if (sp.label === "__flux_sdk_sys_rollout__") return "fork_rollout";
  if (sp.label === "__flux_sdk_sys_prune__") return "prune_branches";
  if (sp.label.startsWith("__flux_sdk_sys_")) {
    return sp.label.replace(/^__flux_sdk_sys_/, "").replace(/__$/, "");
  }
  return sp.label;
}

function cleanKindLabel(sp: WaterfallSpan): string {
  if (sp.label === "__flux_sdk_sys_rollout__") return "CoW Fork Rollout";
  if (sp.label === "__flux_sdk_sys_prune__") return "Branch Prune";
  const k = sp.kind.toLowerCase();
  if (k === "childworkflow") return "Child Workflow";
  if (k === "fork") return "CoW Fork";
  if (k === "activity") return "Activity";
  if (k === "marker") return "Local Activity";
  if (k === "properties") return "Properties";
  if (k === "timer") return "Timer";
  if (k === "signal") return "Signal";
  if (k === "update") return "Update";
  if (k === "workflow") return "Workflow";
  return sp.kind;
}

function isRetryingSpan(sp: WaterfallSpan): boolean {
  const st = sp.status.trim().toLowerCase();
  return st === "retrying" || st === "backoff";
}

function isLiveHeartbeatSpan(sp: WaterfallSpan): boolean {
  if (!sp.heartbeat_preview || !sp.heartbeat_preview.trim()) return false;
  return isRunningStatus(sp.status) || isRetryingSpan(sp);
}

function isCompletedActivitySpan(sp: WaterfallSpan): boolean {
  const k = sp.kind.toLowerCase();
  const st = sp.status.trim().toLowerCase();
  return (
    (k === "activity" || k === "marker") &&
    !isSyntheticForkActivity(sp) &&
    (st === "completed" || st === "recorded")
  );
}

function SpanKindIcon({
  sp,
  selected,
  runRunning,
}: {
  sp: WaterfallSpan;
  selected?: boolean;
  runRunning: boolean;
}) {
  const k = sp.kind.toLowerCase();
  const spanActive =
    runRunning &&
    (isRunningStatus(sp.status) || isRetryingSpan(sp)) &&
    !sp.end_time_ms;

  if (spanActive) {
    return (
      <Loader2
        className={cn(
          "h-3.5 w-3.5 shrink-0 animate-spin",
          isRetryingSpan(sp) ? "text-[#F5A623]" : "text-[#38BDF8]"
        )}
      />
    );
  }
  if (isFailedSpan(sp)) {
    return <XCircle className="h-3.5 w-3.5 shrink-0 text-[#E5484D]" />;
  }
  if (k === "workflow") {
    return <Workflow className="h-3.5 w-3.5 shrink-0 text-[#A1A1AA]" />;
  }
  if (k === "childworkflow" || k === "fork" || isSyntheticForkActivity(sp)) {
    return <GitBranch className="h-3.5 w-3.5 shrink-0 text-[#8B5CF6]" />;
  }
  if (k === "timer") {
    return <Clock className="h-3.5 w-3.5 shrink-0 text-[#38BDF8]" />;
  }
  if (k === "signal" || k === "update") {
    return <Zap className="h-3.5 w-3.5 shrink-0 text-[#2DD4BF]" />;
  }
  if (k === "marker") {
    return <Tag className="h-3.5 w-3.5 shrink-0 text-[#10B981]" />;
  }
  if (k === "properties") {
    return <Database className="h-3.5 w-3.5 shrink-0 text-[#A1A1AA]" />;
  }
  return (
    <Activity
      className={cn(
        "h-3.5 w-3.5 shrink-0 transition-colors",
        isRecoveredSpan(sp) || isCompletedActivitySpan(sp)
          ? "text-[#10B981]"
          : selected
            ? "text-[#38BDF8]"
            : "text-[#71717A]"
      )}
    />
  );
}

function spanBarColorClass(sp: WaterfallSpan, runRunning: boolean): string {
  const st = sp.status.toLowerCase();
  const k = sp.kind.toLowerCase();
  const ongoing = runRunning && isRunningStatus(sp.status) && !sp.end_time_ms;

  if (st === "failed" || st === "timedout" || st === "timed_out" || st === "terminated") {
    return "bg-[#E5484D]";
  }
  if (isRetryingSpan(sp)) {
    return runRunning ? "bg-[#F5A623]" : "bg-[#52525B]";
  }
  if (st === "canceled" || st === "cancelled" || st.includes("pruned")) {
    return "bg-[#52525B]";
  }
  if (!runRunning && isRunningStatus(sp.status) && !sp.end_time_ms) {
    return "bg-[#52525B]";
  }
  if (k === "childworkflow" || k === "fork" || isSyntheticForkActivity(sp)) {
    return ongoing ? "bg-[#8B5CF6] animate-pulse" : "bg-[#8B5CF6]";
  }
  if (k === "timer") {
    return ongoing ? "bg-[#38BDF8] animate-pulse" : "bg-[#38BDF8]";
  }
  if (k === "signal" || k === "update") {
    return "bg-[#2DD4BF]/85";
  }
  if (k === "properties") {
    return "bg-[#A1A1AA]/75";
  }
  if (ongoing) {
    return "bg-[#38BDF8] animate-pulse";
  }
  if (isCompletedActivitySpan(sp)) {
    return "bg-[#10B981]";
  }
  return "bg-[#38BDF8]/85";
}

export const WaterfallTimeline: React.FC<WaterfallTimelineProps> = ({
  spans,
  events,
  runStartTimeMs,
  runCloseTimeMs,
  runStatus,
  workflowType,
  workflowId,
  namespace,
  runId,
  codecConfig,
  client,
  mode = "timeline",
  serverClockSkewMs = 0,
  onSelectExecution,
}) => {
  const [searchQuery, setSearchQuery] = useState("");
  const [filterKind, setFilterKind] = useState<SpanFilterKind>("all");
  const [zoomFactor, setZoomFactor] = useState<1 | 2 | 4>(1);
  const [inspectorTab, setInspectorTab] = useState<InspectorSubTab>("overview");
  const [expandedEventIds, setExpandedEventIds] = useState<Record<number, boolean>>({});

  const running = isRunningStatus(runStatus) && !runCloseTimeMs;
  const rawNowMs = useLiveNow(300, running);
  const nowMs = rawNowMs - serverClockSkewMs;

  const rootWorkflowSpan = useMemo(
    () => spans.find((s) => s.kind.toLowerCase() === "workflow") || null,
    [spans]
  );

  const stepSpans = useMemo(
    () => spans.filter((s) => s.kind.toLowerCase() !== "workflow"),
    [spans]
  );

  // Default-select the first retried/failed span if any exists, otherwise the first step span,
  // so the sleek right-hand inspector is immediately populated and the waterfall stays tight.
  const defaultSelectedId = useMemo(() => {
    const flagged = stepSpans.find(
      (s) => isFailedSpan(s) || isRecoveredSpan(s) || s.attempt > 1
    );
    if (flagged) return flagged.span_id;
    if (stepSpans.length > 0) return stepSpans[0].span_id;
    return rootWorkflowSpan?.span_id ?? null;
  }, [stepSpans, rootWorkflowSpan]);

  const [selectedSpanId, setSelectedSpanId] = useState<string | null>(defaultSelectedId);

  useEffect(() => {
    setSelectedSpanId((prev) => {
      if (prev && spans.some((s) => s.span_id === prev)) return prev;
      return defaultSelectedId;
    });
  }, [workflowId, runId, defaultSelectedId, spans]);

  const terminalClampMs = useMemo(() => {
    if (runCloseTimeMs && runCloseTimeMs > 0) {
      return Math.max(runStartTimeMs || 0, runCloseTimeMs);
    }
    let maxTs = runStartTimeMs || 0;
    for (const ev of events) {
      if (ev.timestamp_ms > maxTs) {
        maxTs = ev.timestamp_ms;
      }
    }
    for (const sp of spans) {
      if (sp.start_time_ms > maxTs) {
        maxTs = sp.start_time_ms;
      }
      if (sp.started_time_ms && sp.started_time_ms > maxTs) {
        maxTs = sp.started_time_ms;
      }
      if (sp.end_time_ms && sp.end_time_ms > maxTs) {
        maxTs = sp.end_time_ms;
      }
    }
    return maxTs > 0 ? maxTs : Date.now();
  }, [runStartTimeMs, runCloseTimeMs, events, spans]);

  const resolveSpanTiming = (sp: WaterfallSpan) => {
    const spanOngoing =
      running && (isRunningStatus(sp.status) || isRetryingSpan(sp)) && !sp.end_time_ms;
    if (sp.end_time_ms != null && sp.end_time_ms > 0) {
      const effectiveEndMs = sp.end_time_ms;
      const totalDurMs = Math.max(sp.duration_ms, effectiveEndMs - sp.start_time_ms);
      return { spanOngoing, effectiveEndMs, totalDurMs };
    }
    if (spanOngoing) {
      const minLiveAnchor = Math.max(sp.start_time_ms, sp.started_time_ms ?? 0);
      const effectiveEndMs = Math.max(minLiveAnchor + 1, nowMs);
      const totalDurMs = Math.max(1, effectiveEndMs - sp.start_time_ms);
      return { spanOngoing, effectiveEndMs, totalDurMs };
    }
    const clampTarget = Math.max(sp.start_time_ms, terminalClampMs);
    const effectiveEndMs =
      sp.duration_ms > 0
        ? Math.min(sp.start_time_ms + sp.duration_ms, clampTarget)
        : clampTarget;
    const totalDurMs = Math.max(0, effectiveEndMs - sp.start_time_ms);
    return { spanOngoing: false, effectiveEndMs, totalDurMs };
  };

  const { minStartMs, totalWindowMs } = useMemo(() => {
    let minS = runStartTimeMs || terminalClampMs || Date.now();
    let maxE = running ? Math.max(minS + 1, nowMs) : Math.max(minS + 1, terminalClampMs);

    for (const sp of spans) {
      if (sp.start_time_ms > 0 && sp.start_time_ms < minS) {
        minS = sp.start_time_ms;
      }
      const spOngoing = running && isRunningStatus(sp.status) && !sp.end_time_ms;
      const end =
        sp.end_time_ms != null && sp.end_time_ms > 0
          ? sp.end_time_ms
          : spOngoing
            ? Math.max(sp.start_time_ms + 1, nowMs)
            : sp.duration_ms > 0
              ? Math.min(sp.start_time_ms + sp.duration_ms, Math.max(sp.start_time_ms, terminalClampMs))
              : Math.max(sp.start_time_ms, terminalClampMs);
      if (end > maxE) {
        maxE = end;
      }
    }
    return {
      minStartMs: minS,
      totalWindowMs: Math.max(1, maxE - minS),
    };
  }, [spans, runStartTimeMs, terminalClampMs, running, nowMs]);

  const filteredStepSpans = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return stepSpans.filter((sp) => {
      const k = sp.kind.toLowerCase();
      if (filterKind === "issues") {
        if (!isFailedSpan(sp) && !isRecoveredSpan(sp) && sp.attempt <= 1) {
          return false;
        }
      } else if (filterKind === "activity") {
        if ((k !== "activity" && k !== "marker") || isSyntheticForkActivity(sp)) {
          return false;
        }
      } else if (filterKind === "fork") {
        if (k !== "childworkflow" && k !== "fork" && !isSyntheticForkActivity(sp)) {
          return false;
        }
      } else if (filterKind === "timer") {
        if (k !== "timer" && k !== "signal" && k !== "update") return false;
      } else if (filterKind === "state") {
        if (k !== "update" && k !== "properties" && k !== "marker") return false;
      }

      if (!q) return true;
      return (
        sp.label.toLowerCase().includes(q) ||
        displaySpanLabel(sp).toLowerCase().includes(q) ||
        sp.kind.toLowerCase().includes(q) ||
        cleanKindLabel(sp).toLowerCase().includes(q) ||
        sp.status.toLowerCase().includes(q) ||
        (sp.error_message || "").toLowerCase().includes(q) ||
        (sp.heartbeat_preview || "").toLowerCase().includes(q) ||
        (sp.sublabel || "").toLowerCase().includes(q)
      );
    });
  }, [stepSpans, filterKind, searchQuery]);

  const issuesCount = useMemo(
    () =>
      stepSpans.filter((s) => isFailedSpan(s) || isRecoveredSpan(s) || s.attempt > 1)
        .length,
    [stepSpans]
  );

  const selectedSpan = useMemo(
    () => spans.find((s) => s.span_id === selectedSpanId) || null,
    [spans, selectedSpanId]
  );

  const navOrder = useMemo(
    () =>
      rootWorkflowSpan
        ? [rootWorkflowSpan, ...filteredStepSpans]
        : filteredStepSpans,
    [rootWorkflowSpan, filteredStepSpans]
  );

  const selectedNavIdx = useMemo(
    () =>
      selectedSpan
        ? navOrder.findIndex((s) => s.span_id === selectedSpan.span_id)
        : -1,
    [navOrder, selectedSpan]
  );

  const getSpanRelatedEvents = (sp: WaterfallSpan): RawHistoryEventItem[] => {
    const lo = Math.min(sp.first_event_id, sp.last_event_id);
    const hi = Math.max(sp.first_event_id, sp.last_event_id);
    if (sp.kind.toLowerCase() === "workflow") {
      return events;
    }
    const matched = events.filter((ev) => {
      if (ev.event_id === sp.first_event_id || ev.event_id === sp.last_event_id) {
        return true;
      }
      const attrs = ev.attributes || {};
      const scheduledId = Number(
        attrs.scheduled_event_id ??
          attrs.initiated_event_id ??
          attrs.started_event_id ??
          -1
      );
      if (scheduledId > 0 && scheduledId === sp.first_event_id) {
        return true;
      }
      if (ev.event_id >= lo && ev.event_id <= hi) {
        const summaryLower = (ev.summary || "").toLowerCase();
        const labelLower = sp.label.toLowerCase();
        if (
          summaryLower.includes(labelLower) ||
          String(attrs.activity_type || "").toLowerCase() === labelLower ||
          String(attrs.timer_id || "").toLowerCase() === labelLower
        ) {
          return true;
        }
      }
      return false;
    });

    if (matched.length > 0) return matched;
    return events.filter((ev) => ev.event_id >= lo && ev.event_id <= hi);
  };

  const computeSpanMetrics = (sp: WaterfallSpan) => {
    const related = getSpanRelatedEvents(sp);
    const firstEv =
      related[0] || events.find((e) => e.event_id === sp.first_event_id);
    const isRootWorkflow = sp.kind.toLowerCase() === "workflow";
    const startedEv = isRootWorkflow
      ? related.find((e) => {
          const upper = e.event_type.toUpperCase();
          const lower = e.event_type.toLowerCase();
          const norm = lower.replace(/_/g, "");
          if (
            upper === "EVENT_TYPE_WORKFLOW_EXECUTION_STARTED" ||
            lower === "workflowexecutionstarted" ||
            norm.includes("workflowexecutionstarted")
          ) {
            return false;
          }
          return (
            upper.includes("WORKFLOW_TASK_STARTED") ||
            norm.includes("workflowtaskstarted")
          );
        })
      : [...related].reverse().find((e) => {
          const upper = e.event_type.toUpperCase();
          const lower = e.event_type.toLowerCase();
          const norm = lower.replace(/_/g, "");
          if (
            upper === "EVENT_TYPE_WORKFLOW_EXECUTION_STARTED" ||
            lower === "workflowexecutionstarted" ||
            norm.includes("workflowexecutionstarted")
          ) {
            return false;
          }
          return (
            upper.includes("ACTIVITY_TASK_STARTED") ||
            norm.includes("activitytaskstarted") ||
            upper.includes("CHILD_WORKFLOW_EXECUTION_STARTED") ||
            norm.includes("childworkflowexecutionstarted")
          );
        });

    const { spanOngoing, effectiveEndMs, totalDurMs } = resolveSpanTiming(sp);

    const resolvedStartedMs =
      sp.started_time_ms != null && sp.started_time_ms > 0
        ? sp.started_time_ms
        : startedEv && startedEv.timestamp_ms > 0
          ? startedEv.timestamp_ms
          : null;

    let queueWaitMs: number | null = null;
    let execTimeMs: number | null = null;
    if (resolvedStartedMs !== null && resolvedStartedMs >= sp.start_time_ms) {
      const clampedEnd = Math.max(effectiveEndMs, resolvedStartedMs);
      queueWaitMs = Math.max(0, resolvedStartedMs - sp.start_time_ms);
      execTimeMs = Math.max(0, clampedEnd - resolvedStartedMs);
    } else if (
      spanOngoing &&
      (sp.status.trim().toLowerCase() === "scheduled" || isRetryingSpan(sp))
    ) {
      queueWaitMs = totalDurMs;
      execTimeMs = 0;
    }

    const workerIdentity =
      related
        .map((e) => String(e.attributes?.identity || ""))
        .find((id) => id.length > 0) || "";

    const offsetFromStartMs = Math.max(0, sp.start_time_ms - minStartMs);
    const sharePct = Math.min(
      100,
      Math.max(1, Math.round((totalDurMs / totalWindowMs) * 100))
    );

    const terminalEv =
      related[related.length - 1] ||
      events.find((e) => e.event_id === sp.last_event_id);

    return {
      related,
      firstEv,
      terminalEv,
      spanOngoing,
      totalDurMs,
      queueWaitMs,
      execTimeMs,
      workerIdentity,
      offsetFromStartMs,
      sharePct,
    };
  };

  const rawInspectorPreview = useMemo(() => {
    if (inspectorTab !== "raw" || !selectedSpan) return "";
    const related = getSpanRelatedEvents(selectedSpan);
    const sanitizedEvents = related.map((ev) => ({
      ...ev,
      payloads: Array.isArray(ev.payloads)
        ? ev.payloads.map((p) =>
            typeof p.data_base64 === "string" && p.data_base64.length > 4096
              ? {
                  ...p,
                  data_base64: `[base64 blob omitted (${formatBytes(p.byte_len || p.data_base64.length)})]`,
                }
              : p
          )
        : ev.payloads,
    }));
    return capDomPreview(
      JSON.stringify({ span: selectedSpan, events: sanitizedEvents }, null, 2)
    );
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [inspectorTab, selectedSpan, events]);

  // ============================================================================
  // COMPACT LIST MODE
  // ============================================================================
  if (mode === "compact") {
    return (
      <div
        data-testid="waterfall-timeline"
        className="overflow-hidden rounded-xl border border-[#222222] bg-[#0C0C0C]"
      >
        <div className="grid grid-cols-1 lg:grid-cols-[minmax(0,1fr)_380px]">
          <div className="min-w-0 divide-y divide-[#161616]">
            <div className="grid grid-cols-[minmax(180px,1.5fr)_110px_110px_88px_88px] items-center bg-[#101010] px-4 py-2 text-[10.5px] font-medium uppercase tracking-wider text-[#666666]">
              <span>Step</span>
              <span>Kind</span>
              <span>Status</span>
              <span className="text-right">Offset</span>
              <span className="text-right">Duration</span>
            </div>

            {(filteredStepSpans.length > 0 ? filteredStepSpans : spans).map((sp) => {
              const selected = selectedSpanId === sp.span_id;
              const recovered = isRecoveredSpan(sp);
              const offsetMs = Math.max(0, sp.start_time_ms - minStartMs);
              const { totalDurMs: compactDurMs } = resolveSpanTiming(sp);
              return (
                <button
                  key={sp.span_id}
                  type="button"
                  data-testid={`compact-span-${sp.span_id}`}
                  onClick={() =>
                    setSelectedSpanId((prev) =>
                      prev === sp.span_id ? null : sp.span_id
                    )
                  }
                  className={cn(
                    "grid w-full grid-cols-[minmax(180px,1.5fr)_110px_110px_88px_88px] items-center px-4 py-2.5 text-left text-xs transition-colors",
                    selected
                      ? "bg-white/[0.05] text-[#EDEDED]"
                      : "hover:bg-white/[0.025] text-[#D4D4D8]"
                  )}
                >
                  <span className="min-w-0 pr-3 font-mono">
                    <span className="flex min-w-0 items-center gap-2">
                      <SpanKindIcon sp={sp} selected={selected} runRunning={running} />
                      <span className="truncate font-medium">{displaySpanLabel(sp)}</span>
                      {sp.attempt > 1 && (
                        <span className="shrink-0 rounded bg-[#F5A623]/15 px-1.5 py-0.5 text-[10px] text-[#FBBF24]">
                          x{sp.attempt}
                        </span>
                      )}
                    </span>
                    {isLiveHeartbeatSpan(sp) && (
                      <span
                        data-testid={`compact-heartbeat-${sp.span_id}`}
                        className="mt-0.5 flex items-center gap-1 truncate pl-5 text-[10.5px] text-[#38BDF8]"
                        title={sp.heartbeat_preview}
                      >
                        <span className="h-1.5 w-1.5 shrink-0 animate-pulse rounded-full bg-[#38BDF8]" />
                        <span className="truncate">hb: {sp.heartbeat_preview}</span>
                      </span>
                    )}
                  </span>
                  <span className="font-mono text-[11px] text-[#8A8A93]">
                    {cleanKindLabel(sp)}
                  </span>
                  <span>
                    {recovered ? (
                      <span className="inline-flex items-center gap-1 rounded-full bg-[#10B981]/12 px-2 py-0.5 font-mono text-[10.5px] text-[#34D399]">
                        Recovered
                      </span>
                    ) : (
                      <ExecutionStatusBadge status={sp.status} size="sm" />
                    )}
                  </span>
                  <span className="tabular-mono text-right font-mono text-[11px] text-[#71717A]">
                    +{formatDurationMs(offsetMs)}
                  </span>
                  <span className="tabular-mono text-right font-mono text-[11.5px] text-[#EDEDED]">
                    {formatDurationMs(compactDurMs)}
                  </span>
                </button>
              );
            })}
          </div>

          {selectedSpan && renderDockedInspector(selectedSpan)}
        </div>
      </div>
    );
  }

  // ============================================================================
  // DOCKED RIGHT-SIDE STEP INSPECTOR RENDERER
  // ============================================================================
  function renderDockedInspector(sp: WaterfallSpan) {
    const metrics = computeSpanMetrics(sp);
    const recovered = isRecoveredSpan(sp);
    const retrying = isRetryingSpan(sp);
    const failed = isFailedSpan(sp);
    const queuePct =
      metrics.queueWaitMs !== null && metrics.totalDurMs > 0
        ? Math.min(92, Math.round((metrics.queueWaitMs / metrics.totalDurMs) * 100))
        : 0;
    const execPct = Math.max(8, 100 - queuePct);

    return (
      <aside
        data-testid="waterfall-span-detail"
        className="flex min-w-0 flex-col border-t border-[#1D1D1D] bg-[#09090B] lg:border-l lg:border-t-0"
      >
        {/* Inspector Header */}
        <div className="flex items-start justify-between gap-2 border-b border-[#1A1A1A] px-4 py-3">
          <div className="min-w-0 flex-1">
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="font-mono text-[10px] font-semibold uppercase tracking-wider text-[#71717A]">
                {cleanKindLabel(sp)}
              </span>
              <span className="text-[#3F3F46]">·</span>
              {recovered ? (
                <span className="inline-flex items-center gap-1 rounded-full border border-[#10B981]/30 bg-[#10B981]/10 px-2 py-0 text-[10.5px] font-medium text-[#34D399]">
                  <CheckCircle2 className="h-2.5 w-2.5" />
                  <span>Recovered ({sp.attempt}x)</span>
                </span>
              ) : (
                <ExecutionStatusBadge status={sp.status} size="sm" />
              )}
            </div>

            <div className="mt-1 flex items-center gap-1.5">
              <h3
                className="truncate font-mono text-[13px] font-semibold text-[#EDEDED]"
                title={sp.label}
              >
                {displaySpanLabel(sp)}
              </h3>
              <CopyButton value={displaySpanLabel(sp)} />
            </div>

            {isLiveHeartbeatSpan(sp) && (
              <div
                data-testid="inspector-header-heartbeat"
                className="mt-1 inline-flex max-w-full items-center gap-1.5 rounded-full border border-[#38BDF8]/25 bg-[#38BDF8]/10 px-2 py-0.5 font-mono text-[10.5px] text-[#38BDF8]"
                title={sp.heartbeat_preview}
              >
                <span className="h-1.5 w-1.5 shrink-0 animate-pulse rounded-full bg-[#38BDF8]" />
                <span className="truncate">Heartbeat: {sp.heartbeat_preview}</span>
              </div>
            )}
          </div>

          <div className="flex shrink-0 items-center gap-0.5">
            <button
              type="button"
              disabled={selectedNavIdx <= 0}
              onClick={() => {
                if (selectedNavIdx > 0) {
                  setSelectedSpanId(navOrder[selectedNavIdx - 1].span_id);
                }
              }}
              title="Previous span"
              className="grid h-6 w-6 place-items-center rounded text-[#71717A] transition-colors hover:bg-white/[0.06] hover:text-[#EDEDED] disabled:opacity-30"
            >
              <ArrowUp className="h-3.5 w-3.5" />
            </button>
            <button
              type="button"
              disabled={selectedNavIdx < 0 || selectedNavIdx >= navOrder.length - 1}
              onClick={() => {
                if (selectedNavIdx >= 0 && selectedNavIdx < navOrder.length - 1) {
                  setSelectedSpanId(navOrder[selectedNavIdx + 1].span_id);
                }
              }}
              title="Next span"
              className="grid h-6 w-6 place-items-center rounded text-[#71717A] transition-colors hover:bg-white/[0.06] hover:text-[#EDEDED] disabled:opacity-30"
            >
              <ArrowDown className="h-3.5 w-3.5" />
            </button>
            <button
              type="button"
              onClick={() => setSelectedSpanId(null)}
              title="Close inspector"
              className="ml-0.5 grid h-6 w-6 place-items-center rounded text-[#71717A] transition-colors hover:bg-white/[0.06] hover:text-[#EDEDED]"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>

        {/* Sleek Underline Sub-Menu Tabs */}
        <div className="flex items-center gap-4 border-b border-[#1A1A1A] bg-[#0B0B0D] px-4">
          {(
            [
              { id: "overview", label: "Overview" },
              { id: "payloads", label: "Payloads" },
              { id: "events", label: `Events (${metrics.related.length})` },
              { id: "raw", label: "Raw" },
            ] as const
          ).map((tab) => {
            const active = inspectorTab === tab.id;
            return (
              <button
                key={tab.id}
                type="button"
                onClick={() => setInspectorTab(tab.id)}
                className={cn(
                  "relative py-2 text-[11.5px] font-medium transition-colors",
                  active
                    ? "text-[#EDEDED]"
                    : "text-[#71717A] hover:text-[#D4D4D8]"
                )}
              >
                {tab.label}
                {active && (
                  <span className="absolute inset-x-0 bottom-0 h-[1.5px] bg-[#EDEDED]" />
                )}
              </button>
            );
          })}
        </div>

        {/* Sub-Menu Body */}
        <div className="max-h-[540px] flex-1 overflow-y-auto p-4">
          {/* Child Workflow / Fork Jump Link */}
          {sp.child_workflow_id && (
            <div className="mb-3">
              <Button
                type="button"
                variant="outline"
                size="xs"
                data-testid="span-open-child-btn"
                onClick={() =>
                  onSelectExecution({
                    namespace: sp.child_namespace || namespace,
                    workflow_id: sp.child_workflow_id!,
                    run_id: sp.child_run_id || "",
                    initialTab: "timeline",
                  })
                }
                className="w-full justify-between border-[#27272A] bg-[#121215] font-mono text-[11px]"
              >
                <span className="truncate">
                  {sp.kind.toLowerCase() === "childworkflow"
                    ? `Inspect child workflow: ${sp.child_workflow_id}`
                    : `Inspect branch: ${sp.child_workflow_id}`}
                </span>
                <ArrowUpRight className="h-3 w-3 shrink-0 text-[#8B5CF6]" />
              </Button>
            </div>
          )}

          {/* TAB 1: OVERVIEW */}
          {inspectorTab === "overview" && (
            <div className="space-y-3.5">
              {/* Auto-Recovery, Retry, or Failure Callout */}
              {(recovered || retrying || failed || sp.error_message) && (
                <div
                  className={cn(
                    "rounded-lg border p-3 text-xs",
                    recovered
                      ? "border-[#10B981]/25 bg-[#10B981]/[0.05]"
                      : retrying
                        ? "border-[#F5A623]/30 bg-[#F5A623]/[0.06]"
                        : "border-[#E5484D]/30 bg-[#E5484D]/[0.06]"
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span
                      className={cn(
                        "inline-flex items-center gap-1.5 text-[11.5px] font-medium",
                        recovered
                          ? "text-[#34D399]"
                          : retrying
                            ? "text-[#FBBF24]"
                            : "text-[#FF6166]"
                      )}
                    >
                      {recovered ? (
                        <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
                      ) : (
                        <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
                      )}
                      <span>
                        {recovered
                          ? `Auto-recovered on attempt ${sp.attempt}`
                          : retrying
                            ? `Retrying (attempt ${Math.max(1, sp.attempt)})`
                            : `Failed on attempt ${Math.max(1, sp.attempt)}`}
                      </span>
                    </span>
                    {sp.max_attempts ? (
                      <span className="font-mono text-[10.5px] text-[#71717A]">
                        max {sp.max_attempts}
                      </span>
                    ) : null}
                  </div>

                  {sp.error_message && (
                    <div
                      className={cn(
                        "mt-2 rounded border border-l-2 bg-[#090708] px-2.5 py-2 font-mono text-[11px] leading-relaxed text-[#E4E4E7]",
                        retrying
                          ? "border-[#F5A623]/25 border-l-[#F5A623]"
                          : "border-[#E5484D]/25 border-l-[#E5484D]"
                      )}
                    >
                      <span className={retrying ? "text-[#FBBF24]" : "text-[#FF6166]"}>
                        {recovered || retrying ? "Failed attempt error: " : "Error: "}
                      </span>
                      {sp.error_message}
                    </div>
                  )}

                  {sp.stack_trace && (
                    <pre className="tabular-mono mt-2 max-h-28 overflow-auto whitespace-pre-wrap break-words rounded border border-white/[0.06] bg-[#070708] p-2 text-[10.5px] text-[#8A8A93]">
                      {sp.stack_trace}
                    </pre>
                  )}
                </div>
              )}

              {/* Timing Breakdown Bar */}
              <div className="rounded-lg border border-[#1C1C1F] bg-[#0E0E11] p-3">
                <div className="flex items-center justify-between text-[11px]">
                  <span className="text-[#8A8A93]">Timing Breakdown</span>
                  <span className="tabular-mono font-mono font-medium text-[#EDEDED]">
                    {formatDurationMs(metrics.totalDurMs)} ({metrics.sharePct}% of run)
                  </span>
                </div>

                <div className="mt-2 flex h-1.5 w-full gap-[2px] overflow-hidden rounded-full bg-[#1C1C1F]">
                  {queuePct > 0 && (
                    <div
                      className={cn(
                        "h-full rounded-l-full",
                        recovered || failed || sp.attempt > 1
                          ? "bg-[#E5484D]/85"
                          : "bg-[#52525B]"
                      )}
                      style={{ width: `${queuePct}%` }}
                      title={
                        recovered || sp.attempt > 1
                          ? `Failed Attempts & Retry Backoff: ${formatDurationMs(
                              metrics.queueWaitMs || 0
                            )}`
                          : `Queue Wait: ${formatDurationMs(metrics.queueWaitMs || 0)}`
                      }
                    />
                  )}
                  <div
                    className={cn(
                      "h-full rounded-r-full",
                      failed
                        ? "bg-[#E5484D]"
                        : sp.kind.toLowerCase() === "childworkflow" ||
                            sp.kind.toLowerCase() === "fork" ||
                            isSyntheticForkActivity(sp)
                          ? "bg-[#8B5CF6]"
                          : recovered || isCompletedActivitySpan(sp)
                            ? "bg-[#10B981]"
                            : "bg-[#38BDF8]"
                    )}
                    style={{ width: `${execPct}%` }}
                    title={`Active Execution: ${formatDurationMs(
                      metrics.execTimeMs ?? metrics.totalDurMs
                    )}`}
                  />
                </div>

                <div className="mt-3 grid grid-cols-2 gap-x-4 gap-y-2.5 text-[11px]">
                  <div>
                    <div className="text-[#666666]">Start Offset</div>
                    <div className="tabular-mono mt-0.5 font-mono text-[#E4E4E7]">
                      +{formatDurationMs(metrics.offsetFromStartMs)}
                    </div>
                  </div>
                  <div>
                    <div className="text-[#666666]">Execution Time</div>
                    <div className="tabular-mono mt-0.5 font-mono text-[#E4E4E7]">
                      {metrics.execTimeMs !== null
                        ? metrics.execTimeMs === 0
                          ? "< 1 ms"
                          : formatDurationMs(metrics.execTimeMs)
                        : formatDurationMs(metrics.totalDurMs)}
                    </div>
                  </div>
                  <div>
                    <div className="text-[#666666]">Queue / Retry Wait</div>
                    <div className="tabular-mono mt-0.5 font-mono text-[#A1A1AA]">
                      {metrics.queueWaitMs !== null
                        ? formatDurationMs(metrics.queueWaitMs)
                        : "0 ms"}
                    </div>
                  </div>
                  <div>
                    <div className="text-[#666666]">Attempts & Events</div>
                    <div className="tabular-mono mt-0.5 font-mono text-[#A1A1AA]">
                      {Math.max(1, sp.attempt)}
                      {sp.max_attempts ? `/${sp.max_attempts}` : ""} · #
                      {sp.first_event_id}..#{sp.last_event_id}
                    </div>
                  </div>
                </div>

                {metrics.workerIdentity && (
                  <div className="mt-2.5 flex items-center justify-between border-t border-[#1A1A1D] pt-2 text-[11px]">
                    <span className="text-[#666666]">Worker</span>
                    <span className="truncate font-mono text-[#A1A1AA]">
                      {metrics.workerIdentity}
                    </span>
                  </div>
                )}
              </div>

              {/* Latest Heartbeat Preview */}
              {sp.heartbeat_preview && sp.heartbeat_preview.trim().length > 0 && (
                <div
                  data-testid="inspector-latest-heartbeat"
                  className="overflow-hidden rounded-lg border border-[#38BDF8]/25 bg-[#0A1017]"
                >
                  <div className="flex items-center justify-between border-b border-[#38BDF8]/15 px-3 py-1.5">
                    <span className="inline-flex items-center gap-1.5 font-mono text-[10.5px] uppercase tracking-wider text-[#38BDF8]">
                      <span
                        className={cn(
                          "h-1.5 w-1.5 rounded-full bg-[#38BDF8]",
                          isLiveHeartbeatSpan(sp) && "animate-pulse"
                        )}
                      />
                      <span>Latest Heartbeat</span>
                    </span>
                    <CopyButton value={sp.heartbeat_preview} label="Copy" />
                  </div>
                  <pre className="tabular-mono max-h-28 overflow-auto whitespace-pre-wrap break-words p-3 font-mono text-[11px] leading-relaxed text-[#E0F2FE]">
                    {tryPrettyJson(sp.heartbeat_preview).formatted}
                  </pre>
                </div>
              )}

              {/* Compact Input Preview */}
              <div className="overflow-hidden rounded-lg border border-[#1C1C1F] bg-[#0B0B0E]">
                <div className="flex items-center justify-between border-b border-[#18181B] px-3 py-1.5">
                  <span className="font-mono text-[10.5px] uppercase tracking-wider text-[#71717A]">
                    Input
                  </span>
                  {sp.input_preview && <CopyButton value={sp.input_preview} label="Copy" />}
                </div>
                <pre className="tabular-mono max-h-32 overflow-auto whitespace-pre-wrap break-words p-3 font-mono text-[11px] leading-relaxed text-[#D4D4D8]">
                  {sp.input_preview
                    ? tryPrettyJson(sp.input_preview).formatted
                    : "Empty input"}
                </pre>
              </div>

              {/* Compact Output Preview */}
              <div className="overflow-hidden rounded-lg border border-[#1C1C1F] bg-[#0B0B0E]">
                <div className="flex items-center justify-between border-b border-[#18181B] px-3 py-1.5">
                  <span className="font-mono text-[10.5px] uppercase tracking-wider text-[#71717A]">
                    Output
                  </span>
                  {sp.output_preview && (
                    <CopyButton value={sp.output_preview} label="Copy" />
                  )}
                </div>
                <pre className="tabular-mono max-h-36 overflow-auto whitespace-pre-wrap break-words p-3 font-mono text-[11px] leading-relaxed text-[#D4D4D8]">
                  {sp.output_preview
                    ? tryPrettyJson(sp.output_preview).formatted
                    : metrics.spanOngoing
                      ? "In progress..."
                      : failed
                        ? sp.error_message || "Step did not produce output"
                        : "Null / empty output"}
                </pre>
              </div>
            </div>
          )}

          {/* TAB 2: FULL PAYLOADS & CODEC */}
          {inspectorTab === "payloads" && (
            <div className="space-y-3">
              <PayloadInspector
                title="Input Payload"
                payloads={metrics.firstEv?.payloads}
                fallbackPreview={sp.input_preview}
                codecConfig={codecConfig}
                client={client}
                namespace={namespace}
                workflowId={workflowId}
                runId={runId}
                eventId={sp.first_event_id}
                maxHeightClass="max-h-52"
                emptyLabel="No input payload"
              />
              <PayloadInspector
                title="Output Payload"
                payloads={
                  metrics.terminalEv &&
                  metrics.terminalEv.event_id !== sp.first_event_id
                    ? metrics.terminalEv.payloads
                    : undefined
                }
                fallbackPreview={sp.output_preview}
                codecConfig={codecConfig}
                client={client}
                namespace={namespace}
                workflowId={workflowId}
                runId={runId}
                eventId={sp.last_event_id}
                maxHeightClass="max-h-52"
                emptyLabel={
                  metrics.spanOngoing ? "Step in progress" : "No output payload"
                }
              />
              {sp.cas_blake3 && (
                <div className="rounded-lg border border-[#1F1F23] bg-[#0E0E11] px-3 py-2 font-mono text-[10.5px] text-[#8A8A93]">
                  CAS BLAKE3: <span className="text-[#D4D4D8]">{sp.cas_blake3}</span>
                </div>
              )}
            </div>
          )}

          {/* TAB 3: LIFECYCLE EVENTS */}
          {inspectorTab === "events" && (
            <div className="space-y-1.5">
              {metrics.related.map((ev) => {
                const relMs = Math.max(0, ev.timestamp_ms - sp.start_time_ms);
                const open = Boolean(expandedEventIds[ev.event_id]);
                const hasDetails =
                  Object.keys(ev.attributes || {}).length > 0 ||
                  Boolean(ev.payload_preview);
                return (
                  <div
                    key={ev.event_id}
                    className="overflow-hidden rounded-lg border border-[#1B1B1E] bg-[#0D0D10]"
                  >
                    <button
                      type="button"
                      onClick={() =>
                        hasDetails &&
                        setExpandedEventIds((p) => ({
                          ...p,
                          [ev.event_id]: !p[ev.event_id],
                        }))
                      }
                      className="flex w-full items-center justify-between gap-2 px-3 py-2 text-left text-[11px] hover:bg-white/[0.02]"
                    >
                      <div className="flex min-w-0 items-center gap-2">
                        {hasDetails ? (
                          open ? (
                            <ChevronDown className="h-3 w-3 shrink-0 text-[#71717A]" />
                          ) : (
                            <ChevronRight className="h-3 w-3 shrink-0 text-[#71717A]" />
                          )
                        ) : (
                          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-[#52525B]" />
                        )}
                        <span className="font-mono text-[#71717A]">#{ev.event_id}</span>
                        <span className="truncate font-mono font-medium text-[#E4E4E7]">
                          {ev.event_type.replace(/^EVENT_TYPE_/, "")}
                        </span>
                      </div>
                      <span className="tabular-mono shrink-0 font-mono text-[10.5px] text-[#71717A]">
                        +{formatDurationMs(relMs)}
                      </span>
                    </button>

                    {open && (
                      <div className="border-t border-[#18181B] bg-[#08080A] p-2.5 font-mono text-[10.5px] text-[#A1A1AA]">
                        {ev.summary && (
                          <div className="mb-1.5 text-[#D4D4D8]">{ev.summary}</div>
                        )}
                        <pre className="max-h-36 overflow-auto whitespace-pre-wrap break-words text-[#8A8A93]">
                          {capDomPreview(JSON.stringify(ev.attributes || {}, null, 2))}
                        </pre>
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}

          {/* TAB 4: RAW JSON */}
          {inspectorTab === "raw" && (
            <div className="overflow-hidden rounded-lg border border-[#1C1C1F] bg-[#08080A]">
              <div className="flex items-center justify-between border-b border-[#18181B] px-3 py-1.5">
                <span className="font-mono text-[10.5px] text-[#71717A]">
                  span + wal_events.json
                </span>
                <CopyButton
                  value={rawInspectorPreview}
                  label="Copy JSON"
                />
              </div>
              <pre className="tabular-mono max-h-[420px] overflow-auto p-3 font-mono text-[10.5px] leading-relaxed text-[#A1A1AA]">
                {rawInspectorPreview}
              </pre>
            </div>
          )}
        </div>
      </aside>
    );
  }

  // ============================================================================
  // PRIMARY SLEEK SPLIT WATERFALL TRACE VIEW
  // ============================================================================
  const ticks = [0, 0.25, 0.5, 0.75, 1];

  return (
    <div
      data-testid="waterfall-timeline"
      className="overflow-hidden rounded-xl border border-[#222222] bg-[#0C0C0C]"
    >
      {/* Sleek Minimalist Trace Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#1A1A1A] bg-[#101010] px-3.5 py-2">
        <div className="flex flex-wrap items-center gap-1">
          {(
            [
              { id: "all", label: `All (${stepSpans.length})` },
              {
                id: "issues",
                label:
                  issuesCount > 0 ? `Retried / Failed (${issuesCount})` : "Retried",
              },
              { id: "activity", label: "Activities" },
              { id: "fork", label: "Forks & Children" },
              { id: "timer", label: "Timers & Signals" },
              { id: "state", label: "Updates & State" },
            ] as const
          ).map((item) => {
            const active = filterKind === item.id;
            const highlightIssues = item.id === "issues" && issuesCount > 0 && !active;
            return (
              <button
                key={item.id}
                type="button"
                onClick={() => setFilterKind(item.id)}
                className={cn(
                  "h-6 rounded-md px-2.5 text-[11px] font-medium transition-colors",
                  active
                    ? "bg-[#222225] text-[#EDEDED] shadow-[inset_0_0_0_1px_rgba(255,255,255,0.08)]"
                    : highlightIssues
                      ? "text-[#34D399] hover:bg-white/[0.04]"
                      : "text-[#8A8A93] hover:bg-white/[0.04] hover:text-[#D4D4D8]"
                )}
              >
                {item.label}
              </button>
            );
          })}
        </div>

        <div className="flex items-center gap-2">
          <div className="relative">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3 w-3 -translate-y-1/2 text-[#666666]" />
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Filter spans..."
              className="h-6 w-36 rounded-md border border-[#222222] bg-[#080808] pl-7 pr-2 text-[11px] text-[#EDEDED] placeholder:text-[#555555] focus:border-[#3A3A3A] focus:outline-none sm:w-44"
            />
          </div>

          <div className="inline-flex h-6 items-center rounded-md border border-[#222222] bg-[#080808] p-0.5 font-mono text-[10.5px]">
            {([1, 2, 4] as const).map((z) => (
              <button
                key={z}
                type="button"
                onClick={() => setZoomFactor(z)}
                className={cn(
                  "h-5 rounded px-1.5 transition-colors",
                  zoomFactor === z
                    ? "bg-[#222225] text-[#EDEDED]"
                    : "text-[#71717A] hover:text-[#D4D4D8]"
                )}
              >
                {z}x
              </button>
            ))}
          </div>
        </div>
      </div>

      {/* Master-Detail Split: Left Trace Table + Right Docked Step Inspector */}
      <div
        className={cn(
          "grid grid-cols-1",
          selectedSpan && "lg:grid-cols-[minmax(0,1fr)_380px]"
        )}
      >
        {/* LEFT PANE: Precision Trace Waterfall */}
        <div className="min-w-0 overflow-x-auto">
          <div
            style={{
              minWidth: zoomFactor > 1 ? `${zoomFactor * 560}px` : undefined,
            }}
          >
            {/* Time Ruler Header */}
            <div className="flex h-7 items-center border-b border-[#181818] bg-[#0A0A0C] text-[10px] font-mono text-[#666666]">
              <div className="w-[190px] shrink-0 px-3.5 uppercase tracking-wider sm:w-[225px]">
                Span
              </div>
              <div className="relative flex-1 h-full">
                {ticks.map((frac, idx) => (
                  <span
                    key={idx}
                    className={cn(
                      "tabular-mono absolute top-1/2 -translate-y-1/2",
                      idx === 0
                        ? "left-0"
                        : idx === ticks.length - 1
                          ? "right-0"
                          : "-translate-x-1/2"
                    )}
                    style={
                      idx > 0 && idx < ticks.length - 1
                        ? { left: `${frac * 100}%` }
                        : undefined
                    }
                  >
                    {idx === 0
                      ? "0ms"
                      : formatDurationMs(Math.round(totalWindowMs * frac))}
                  </span>
                ))}
              </div>
              <div className="w-[74px] shrink-0 pr-3.5 text-right uppercase tracking-wider">
                Time
              </div>
            </div>

            {/* Root Workflow Summary Track (Sleek Thin Progress Rail) */}
            {rootWorkflowSpan && (
              <button
                type="button"
                data-testid={`waterfall-span-${rootWorkflowSpan.span_id}`}
                onClick={() =>
                  setSelectedSpanId((prev) =>
                    prev === rootWorkflowSpan.span_id
                      ? null
                      : rootWorkflowSpan.span_id
                  )
                }
                className={cn(
                  "group relative flex h-8 w-full items-center border-b border-[#171717] text-left transition-colors",
                  selectedSpanId === rootWorkflowSpan.span_id
                    ? "bg-white/[0.05]"
                    : "bg-[#0E0E10]/70 hover:bg-white/[0.025]"
                )}
              >
                {selectedSpanId === rootWorkflowSpan.span_id && (
                  <span className="absolute inset-y-0 left-0 w-[2px] bg-[#EDEDED]" />
                )}

                <div className="flex w-[190px] shrink-0 items-center gap-2 px-3.5 sm:w-[225px]">
                  <Workflow className="h-3.5 w-3.5 shrink-0 text-[#A1A1AA]" />
                  <span className="truncate font-mono text-[11.5px] font-semibold text-[#EDEDED]">
                    {workflowType || rootWorkflowSpan.label}
                  </span>
                </div>

                <div className="relative flex h-full flex-1 items-center overflow-hidden">
                  {/* Subtle vertical gridlines */}
                  <div className="pointer-events-none absolute inset-0">
                    {[0.25, 0.5, 0.75].map((f) => (
                      <div
                        key={f}
                        className="absolute inset-y-0 border-l border-white/[0.035]"
                        style={{ left: `${f * 100}%` }}
                      />
                    ))}
                  </div>
                  <div
                    className={cn(
                      "h-[4px] w-full rounded-full",
                      isFailedSpan(rootWorkflowSpan)
                        ? "bg-[#E5484D]/75"
                        : running
                          ? "bg-[#38BDF8]/75"
                          : "bg-[#EDEDED]/30"
                    )}
                  />
                </div>

                <div className="tabular-mono w-[74px] shrink-0 pr-3.5 text-right font-mono text-[11px] font-medium text-[#D4D4D8]">
                  {formatDurationMs(totalWindowMs)}
                </div>
              </button>
            )}

            {/* Step Span Rows */}
            {filteredStepSpans.length === 0 ? (
              <div className="px-4 py-10 text-center text-xs text-[#71717A]">
                No spans match your current filter.
              </div>
            ) : (
              filteredStepSpans.map((sp) => {
                const selected = selectedSpanId === sp.span_id;
                const recovered = isRecoveredSpan(sp);
                const failed = isFailedSpan(sp);
                const liveHeartbeat = isLiveHeartbeatSpan(sp);
                const { totalDurMs: liveDurMs } = resolveSpanTiming(sp);

                const rawLeftPct = Math.max(
                  0,
                  Math.min(
                    97,
                    ((sp.start_time_ms - minStartMs) / totalWindowMs) * 100
                  )
                );
                const rawWidthPct = Math.max(
                  1.5,
                  Math.min(100 - rawLeftPct, (liveDurMs / totalWindowMs) * 100)
                );

                const attemptSegments =
                  recovered || (failed && sp.attempt > 1)
                    ? Math.min(Math.max(2, sp.attempt), 5)
                    : 1;

                return (
                  <button
                    key={sp.span_id}
                    type="button"
                    data-testid={`waterfall-span-${sp.span_id}`}
                    onClick={() =>
                      setSelectedSpanId((prev) =>
                        prev === sp.span_id ? null : sp.span_id
                      )
                    }
                    className={cn(
                      "group relative flex w-full items-center border-b border-[#141416] text-left transition-colors last:border-b-0",
                      liveHeartbeat ? "min-h-[44px] py-1" : "h-9",
                      selected
                        ? "bg-white/[0.055]"
                        : "hover:bg-white/[0.025]"
                    )}
                  >
                    {selected && (
                      <span
                        className={cn(
                          "absolute inset-y-0 left-0 w-[2px]",
                          failed
                            ? "bg-[#E5484D]"
                            : sp.kind.toLowerCase() === "childworkflow" ||
                                sp.kind.toLowerCase() === "fork" ||
                                isSyntheticForkActivity(sp)
                              ? "bg-[#8B5CF6]"
                              : recovered || isCompletedActivitySpan(sp)
                                ? "bg-[#10B981]"
                                : "bg-[#38BDF8]"
                        )}
                      />
                    )}

                    {/* Left Step Tree Label */}
                    <div className="flex w-[190px] shrink-0 flex-col justify-center pl-4 pr-2.5 sm:w-[225px]">
                      <div className="flex min-w-0 items-center gap-1.5">
                        <span className="font-mono text-[11px] text-[#3F3F46]">
                          └
                        </span>
                        <SpanKindIcon sp={sp} selected={selected} runRunning={running} />
                        <span
                          className={cn(
                            "truncate font-mono text-[11.5px] transition-colors",
                            selected
                              ? "font-medium text-[#EDEDED]"
                              : "text-[#D4D4D8] group-hover:text-[#EDEDED]"
                          )}
                          title={sp.label}
                        >
                          {displaySpanLabel(sp)}
                        </span>

                        {sp.attempt > 1 && (
                          <span
                            className={cn(
                              "ml-auto shrink-0 rounded px-1 py-0 font-mono text-[9.5px] font-medium",
                              failed
                                ? "bg-[#E5484D]/15 text-[#FF6166]"
                                : recovered
                                  ? "bg-[#E5484D]/15 text-[#FF7B80]"
                                  : "bg-[#F5A623]/15 text-[#FBBF24]"
                            )}
                          >
                            {sp.attempt}x
                          </span>
                        )}
                      </div>

                      {liveHeartbeat && (
                        <div
                          data-testid={`waterfall-heartbeat-${sp.span_id}`}
                          className="mt-0.5 flex items-center gap-1 truncate pl-4 font-mono text-[10px] text-[#38BDF8]"
                          title={sp.heartbeat_preview}
                        >
                          <span className="h-1.5 w-1.5 shrink-0 animate-pulse rounded-full bg-[#38BDF8]" />
                          <span className="truncate">{sp.heartbeat_preview}</span>
                        </div>
                      )}
                    </div>

                    {/* Middle Precision Hairline Waterfall Track */}
                    <div className="relative flex h-full flex-1 items-center overflow-hidden">
                      {/* Vertical time gridlines */}
                      <div className="pointer-events-none absolute inset-0">
                        {[0.25, 0.5, 0.75].map((f) => (
                          <div
                            key={f}
                            className="absolute inset-y-0 border-l border-white/[0.035]"
                            style={{ left: `${f * 100}%` }}
                          />
                        ))}
                      </div>

                      {/* Subtle horizontal row guide */}
                      <div className="pointer-events-none h-px w-full bg-white/[0.025]" />

                      {/* Precision Span Bar (Failed Attempts in Crisp Red, Final Recovery in Emerald) */}
                      <div
                        className="absolute top-1/2 flex -translate-y-1/2 items-center gap-[2px]"
                        style={{
                          left: `${rawLeftPct}%`,
                          width: `${rawWidthPct}%`,
                          minWidth: attemptSegments > 1 ? "28px" : "6px",
                        }}
                      >
                        {attemptSegments > 1 ? (
                          Array.from({ length: attemptSegments }).map((_, i) => {
                            const isFinalSuccess =
                              recovered && i === attemptSegments - 1;
                            return (
                              <span
                                key={i}
                                className={cn(
                                  "h-[8px] rounded-[2px] transition-opacity",
                                  isFinalSuccess
                                    ? "flex-[1.35] bg-[#10B981] ring-1 ring-inset ring-white/20"
                                    : "flex-1 bg-[#E5484D]/85 ring-1 ring-inset ring-[#FF6166]/45"
                                )}
                              />
                            );
                          })
                        ) : (
                          <span
                            className={cn(
                              "h-[8px] w-full rounded-[2px] ring-1 ring-inset ring-white/15 transition-all group-hover:brightness-110",
                              spanBarColorClass(sp, running)
                            )}
                          />
                        )}
                      </div>

                      {/* Clean Subtle Inline Tag Next to Recovered/Failed Bars */}
                      {(recovered || failed) && rawLeftPct + rawWidthPct < 84 && (
                        <span
                          className={cn(
                            "pointer-events-none absolute top-1/2 -translate-y-1/2 pl-2 font-mono text-[10px]",
                            failed ? "text-[#FF6166]" : "text-[#34D399]"
                          )}
                          style={{ left: `${rawLeftPct + rawWidthPct}%` }}
                        >
                          {failed ? "failed" : "recovered"}
                        </span>
                      )}
                    </div>

                    {/* Right Tabular Duration */}
                    <div
                      className={cn(
                        "tabular-mono w-[74px] shrink-0 pr-3.5 text-right font-mono text-[11px]",
                        selected
                          ? "font-medium text-[#EDEDED]"
                          : "text-[#8A8A93] group-hover:text-[#D4D4D8]"
                      )}
                    >
                      {formatDurationMs(liveDurMs)}
                    </div>
                  </button>
                );
              })
            )}
          </div>
        </div>

        {/* RIGHT PANE: Docked Step Inspector */}
        {selectedSpan && renderDockedInspector(selectedSpan)}
      </div>
    </div>
  );
};
