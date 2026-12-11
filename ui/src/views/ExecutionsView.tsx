import React, { useEffect, useMemo, useRef, useState } from "react";
import { ChevronLeft, ChevronRight, Plus, Search, X } from "lucide-react";
import type { ExecutionListItem, ExecutionsListResponse } from "../types/api";
import type { SelectedExecutionRef } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import {
  formatDurationMs,
  formatTimestamp,
  isRunningStatus,
} from "../utils/format";
import { ExecutionStatusBadge } from "../components/StatusBadges";
import { useLiveNow } from "../hooks/useLiveNow";
import { Button } from "../components/ui/button";
import { Input } from "../components/ui/input";
import { Badge } from "../components/ui/badge";
import { Card } from "../components/ui/card";
import { Checkbox } from "../components/ui/checkbox";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";
import { cn } from "../lib/utils";

const STATUS_PILLS = [
  { id: "All", value: "All", label: "All" },
  { id: "Running", value: "Running", label: "Running" },
  { id: "ColdSleeping", value: "ColdSleeping", label: "Sleeping" },
  { id: "Completed", value: "Completed", label: "Completed" },
  { id: "Failed", value: "Failed", label: "Failed" },
  { id: "ContinuedAsNew", value: "ContinuedAsNew", label: "Continued" },
  { id: "Canceled", value: "Canceled", label: "Canceled" },
  { id: "Terminated", value: "Terminated", label: "Terminated" },
  { id: "TimedOut", value: "TimedOut", label: "TimedOut" },
  { id: "Pruned", value: "Pruned", label: "Pruned" },
] as const;

interface ExecutionsViewProps {
  data: ExecutionsListResponse | null;
  loading: boolean;
  error: string | null;
  offset?: number;
  pageSize?: number;
  onChangeOffset?: (offset: number) => void;
  statusFilter: string;
  onChangeStatusFilter: (status: string) => void;
  searchQuery: string;
  onChangeSearchQuery: (q: string) => void;
  sqlQuery: string;
  onApplySqlQuery: (sql: string) => void;
  workflowTypeFilter: string;
  onChangeWorkflowTypeFilter: (wt: string) => void;
  taskQueueFilter: string;
  onChangeTaskQueueFilter: (tq: string) => void;
  includeBranches: boolean;
  onChangeIncludeBranches: (inc: boolean) => void;
  client: FluxUiClient;
  activeNamespace: string;
  onSelectExecution: (ref: SelectedExecutionRef) => void;
  onOpenInvokeDrawer: () => void;
  onAfterMutation: () => void;
  onToast: (kind: "success" | "error" | "info" | "warn", title: string, detail?: string) => void;
}

function rowKey(item: ExecutionListItem): string {
  return `${item.namespace}::${item.workflow_id}::${item.run_id}`;
}

export const ExecutionsView: React.FC<ExecutionsViewProps> = ({
  data,
  loading,
  error,
  offset = 0,
  pageSize = 250,
  onChangeOffset,
  statusFilter,
  onChangeStatusFilter,
  searchQuery,
  onChangeSearchQuery,
  sqlQuery,
  onApplySqlQuery,
  workflowTypeFilter,
  onChangeWorkflowTypeFilter,
  taskQueueFilter,
  onChangeTaskQueueFilter,
  includeBranches,
  onChangeIncludeBranches,
  client,
  activeNamespace,
  onSelectExecution,
  onOpenInvokeDrawer,
  onAfterMutation,
  onToast,
}) => {
  const searchInputRef = useRef<HTMLInputElement | null>(null);
  const [showSqlBar, setShowSqlBar] = useState<boolean>(Boolean(sqlQuery));
  const [draftSql, setDraftSql] = useState<string>(sqlQuery);
  const [selectedKeys, setSelectedKeys] = useState<Set<string>>(new Set());
  const [confirmBatchAction, setConfirmBatchAction] = useState<
    "cancel" | "terminate" | null
  >(null);
  const [batchReason, setBatchReason] = useState("Operator batch action");
  const [batchBusy, setBatchBusy] = useState(false);

  const executions = data?.executions ?? [];
  const serverClockSkewMs = useMemo(() => {
    if (data?.server_now_ms && data.server_now_ms > 0) {
      return Date.now() - data.server_now_ms;
    }
    return 0;
  }, [data]);
  const anyRunning = useMemo(
    () => executions.some((e) => isRunningStatus(e.status) && !e.close_time_ms),
    [executions]
  );
  const rawNowMs = useLiveNow(500, anyRunning);
  const nowMs = rawNowMs - serverClockSkewMs;

  useEffect(() => {
    setDraftSql(sqlQuery);
    if (sqlQuery) setShowSqlBar(true);
  }, [sqlQuery]);

  useEffect(() => {
    const onKeyDown = (ev: KeyboardEvent) => {
      if (ev.key === "/" && !ev.metaKey && !ev.ctrlKey && !ev.altKey) {
        const tag = (ev.target as HTMLElement | null)?.tagName?.toLowerCase();
        if (tag === "input" || tag === "textarea" || tag === "select") return;
        ev.preventDefault();
        searchInputRef.current?.focus();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    setSelectedKeys((prev) => {
      if (prev.size === 0) return prev;
      const present = new Set(executions.map(rowKey));
      const next = new Set<string>();
      prev.forEach((k) => {
        if (present.has(k)) next.add(k);
      });
      return next.size === prev.size ? prev : next;
    });
  }, [executions]);

  const countsByStatus = data?.counts_by_status ?? {};
  const totalCountAll = useMemo(() => {
    const vals = Object.values(countsByStatus);
    if (vals.length === 0) return data?.total_matching ?? executions.length;
    return vals.reduce((acc, v) => acc + v, 0);
  }, [countsByStatus, data?.total_matching, executions.length]);

  const getFacetCount = (pillId: string): number => {
    if (pillId === "All") return totalCountAll;
    if (countsByStatus[pillId] !== undefined) return countsByStatus[pillId];
    const lower = pillId.toLowerCase().replace(/_/g, "");
    for (const [k, v] of Object.entries(countsByStatus)) {
      if (k.toLowerCase().replace(/_/g, "") === lower) return v;
    }
    return 0;
  };

  const allVisibleSelected =
    executions.length > 0 && executions.every((item) => selectedKeys.has(rowKey(item)));

  const toggleSelectAll = () => {
    if (allVisibleSelected) {
      setSelectedKeys(new Set());
    } else {
      setSelectedKeys(new Set(executions.map(rowKey)));
    }
  };

  const toggleSelectRow = (item: ExecutionListItem) => {
    const key = rowKey(item);
    setSelectedKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) {
        next.delete(key);
      } else {
        next.add(key);
      }
      return next;
    });
  };

  const selectedItems = useMemo(
    () => executions.filter((item) => selectedKeys.has(rowKey(item))),
    [executions, selectedKeys]
  );

  const insertSqlSnippet = (snippet: string) => {
    setShowSqlBar(true);
    setDraftSql((prev) => {
      const trimmed = prev.trim();
      if (!trimmed) return snippet;
      return `${trimmed} AND ${snippet}`;
    });
  };

  const handleExecuteBatch = async () => {
    if (!confirmBatchAction || selectedItems.length === 0) return;
    setBatchBusy(true);
    try {
      const targetNs =
        activeNamespace && activeNamespace !== "*" ? activeNamespace : "*";

      const res = await client.batchAction({
        namespace: targetNs,
        action: confirmBatchAction,
        items: selectedItems.map((it) => ({
          namespace: it.namespace,
          workflow_id: it.workflow_id,
          run_id: it.run_id,
        })),
        reason: batchReason.trim() || undefined,
      });

      const succeeded = res.succeeded ?? selectedItems.length;
      const failed = res.failed ?? 0;
      onToast(
        failed > 0 ? "warn" : "success",
        `Batch ${confirmBatchAction} completed`,
        `${succeeded} succeeded${failed > 0 ? ` · ${failed} failed` : ""}`
      );
      setSelectedKeys(new Set());
      setConfirmBatchAction(null);
      onAfterMutation();
    } catch (err) {
      onToast(
        "error",
        `Batch ${confirmBatchAction} failed`,
        err instanceof Error ? err.message : "Request failed"
      );
    } finally {
      setBatchBusy(false);
    }
  };

  const workflowTypes = data?.workflow_types ?? [];
  const taskQueues = data?.task_queues ?? [];

  const quickSqlChips = [
    { label: 'ExecutionStatus = "Running"', expr: "ExecutionStatus = 'Running'" },
    { label: 'ExecutionStatus = "Failed"', expr: "ExecutionStatus = 'Failed'" },
    {
      label: workflowTypes[0] ? `WorkflowType = "${workflowTypes[0]}"` : "WorkflowType",
      expr: `WorkflowType = '${workflowTypes[0] || "SweAgentWorkflow"}'`,
    },
    {
      label: taskQueues[0] ? `TaskQueue = "${taskQueues[0]}"` : "TaskQueue",
      expr: `TaskQueue = '${taskQueues[0] || "default"}'`,
    },
  ];

  const hasAnyActiveFilter =
    statusFilter !== "All" ||
    Boolean(searchQuery.trim()) ||
    Boolean(sqlQuery.trim()) ||
    Boolean(workflowTypeFilter) ||
    Boolean(taskQueueFilter);

  const visibleStatusPills = STATUS_PILLS.filter((pill) => {
    if (
      pill.id === "All" ||
      pill.id === "Running" ||
      pill.id === "Completed" ||
      pill.id === "Failed"
    ) {
      return true;
    }
    return statusFilter === pill.id || getFacetCount(pill.id) > 0;
  });

  return (
    <div data-testid="executions-view" className="mx-auto max-w-[1180px] space-y-3">
      {/* Compact Unified Filter Bar (No Redundant Title or Duplicate Refresh/Start Buttons) */}
      <div className="flex flex-wrap items-center justify-between gap-2.5">
        <div
          data-testid="status-filter-pills"
          className="flex flex-wrap items-center gap-1 rounded-lg border border-[#222226] bg-[#0D0D10] p-0.5"
        >
          {visibleStatusPills.map((pill) => {
            const count = getFacetCount(pill.id);
            const active = statusFilter === pill.id;
            return (
              <button
                key={pill.id}
                type="button"
                data-testid={`status-pill-${pill.id}`}
                onClick={() => onChangeStatusFilter(pill.id)}
                className={cn(
                  "inline-flex h-6 items-center gap-1.5 rounded-md px-2.5 text-[11.5px] font-medium transition-colors",
                  active
                    ? "bg-[#222226] text-[#EDEDED]"
                    : "text-[#8A8A93] hover:text-[#EDEDED]"
                )}
              >
                <span>{pill.label}</span>
                {count > 0 && (
                  <span
                    className={cn(
                      "tabular-mono font-mono text-[10.5px]",
                      pill.id === "Failed" && count > 0
                        ? "text-[#FF6166]"
                        : "text-[#666666]"
                    )}
                  >
                    {count}
                  </span>
                )}
              </button>
            );
          })}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div className="relative w-56 sm:w-64">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3 w-3 -translate-y-1/2 text-[#666666]" />
            <input
              ref={searchInputRef}
              type="text"
              data-testid="executions-search-input"
              value={searchQuery}
              onChange={(e) => onChangeSearchQuery(e.target.value)}
              placeholder="Filter ID... (/)"
              className="h-7 w-full rounded-md border border-[#222226] bg-[#0B0B0D] pl-7 pr-6 font-mono text-[11.5px] text-[#EDEDED] placeholder:text-[#555555] focus:border-[#3A3A3E] focus:outline-none"
            />
            {searchQuery && (
              <button
                type="button"
                onClick={() => onChangeSearchQuery("")}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-[#666666] hover:text-[#EDEDED]"
                aria-label="Clear search"
              >
                <X className="h-3 w-3" />
              </button>
            )}
          </div>

          <select
            data-testid="workflow-type-filter"
            value={workflowTypeFilter}
            onChange={(e) => onChangeWorkflowTypeFilter(e.target.value)}
            className="h-7 rounded-md border border-[#222226] bg-[#0B0B0D] px-2 font-mono text-[11.5px] text-[#D4D4D8] outline-none transition-colors hover:border-[#323238]"
          >
            <option value="">All Types</option>
            {workflowTypes.map((wt) => (
              <option key={wt} value={wt}>
                {wt}
              </option>
            ))}
          </select>

          <select
            data-testid="task-queue-filter"
            value={taskQueueFilter}
            onChange={(e) => onChangeTaskQueueFilter(e.target.value)}
            className="h-7 rounded-md border border-[#222226] bg-[#0B0B0D] px-2 font-mono text-[11.5px] text-[#D4D4D8] outline-none transition-colors hover:border-[#323238]"
          >
            <option value="">All Queues</option>
            {taskQueues.map((tq) => (
              <option key={tq} value={tq}>
                {tq}
              </option>
            ))}
          </select>

          <Button
            type="button"
            variant={includeBranches ? "secondary" : "outline"}
            size="xs"
            data-testid="toggle-fork-branches-btn"
            onClick={() => onChangeIncludeBranches(!includeBranches)}
            className="h-7 px-2.5 text-[11.5px]"
          >
            {includeBranches ? "Branches: On" : "Branches"}
          </Button>

          <Button
            type="button"
            variant={showSqlBar || sqlQuery ? "secondary" : "outline"}
            size="xs"
            data-testid="toggle-sql-query-btn"
            onClick={() => setShowSqlBar((v) => !v)}
            className="h-7 px-2.5 text-[11.5px]"
          >
            SQL
          </Button>

          {hasAnyActiveFilter && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              data-testid="reset-all-filters-btn"
              onClick={() => {
                onChangeStatusFilter("All");
                onChangeSearchQuery("");
                onChangeWorkflowTypeFilter("");
                onChangeTaskQueueFilter("");
                setDraftSql("");
                onApplySqlQuery("");
              }}
              className="h-7 px-2 text-[11.5px]"
            >
              Reset
            </Button>
          )}
        </div>
      </div>

      {/* Expandable Temporal Visibility SQL Query Bar */}
      {showSqlBar && (
        <Card data-testid="visibility-sql-bar" className="space-y-2.5 p-3.5">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              onApplySqlQuery(draftSql.trim());
            }}
            className="flex flex-wrap items-center gap-2"
          >
            <div className="relative min-w-[260px] flex-1">
              <Input
                type="text"
                data-testid="visibility-sql-input"
                value={draftSql}
                onChange={(e) => setDraftSql(e.target.value)}
                placeholder='ExecutionStatus = "Running" AND WorkflowType = "SweAgentWorkflow"'
                className="pr-7 font-mono"
              />
              {draftSql && (
                <button
                  type="button"
                  onClick={() => {
                    setDraftSql("");
                    onApplySqlQuery("");
                  }}
                  className="absolute right-2 top-1/2 -translate-y-1/2 text-faint hover:text-foreground"
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              )}
            </div>
            <Button type="submit" variant="default" size="sm" data-testid="apply-sql-query-btn">
              Search
            </Button>
          </form>

          <div className="flex flex-wrap items-center gap-1.5">
            {quickSqlChips.map((chip) => (
              <Button
                key={chip.label}
                type="button"
                variant="outline"
                size="xs"
                onClick={() => insertSqlSnippet(chip.expr)}
                className="h-6 px-2 font-mono text-[11px]"
              >
                + {chip.label}
              </Button>
            ))}
          </div>
        </Card>
      )}

      {/* Batch Operations Toolbar */}
      {selectedItems.length > 0 && (
        <div
          data-testid="batch-operations-toolbar"
          className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-[#0070F3]/35 bg-[#0070F3]/10 px-4 py-2"
        >
          <div className="flex items-center gap-3 text-xs">
            <span className="tabular-mono font-medium text-[#52A8FF]">
              {selectedItems.length} selected
            </span>
            <button
              type="button"
              onClick={() => setSelectedKeys(new Set())}
              className="text-muted-foreground hover:text-foreground"
            >
              Clear
            </button>
          </div>

          {confirmBatchAction ? (
            <div className="flex flex-wrap items-center gap-2">
              <Input
                type="text"
                data-testid="batch-reason-input"
                value={batchReason}
                onChange={(e) => setBatchReason(e.target.value)}
                placeholder="Reason"
                className="h-7 w-52 font-mono"
              />
              <Button
                type="button"
                variant={confirmBatchAction === "terminate" ? "destructive" : "default"}
                size="xs"
                data-testid="confirm-batch-submit-btn"
                disabled={batchBusy}
                onClick={handleExecuteBatch}
              >
                {batchBusy
                  ? "Running..."
                  : `Confirm ${confirmBatchAction} (${selectedItems.length})`}
              </Button>
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => setConfirmBatchAction(null)}
              >
                Back
              </Button>
            </div>
          ) : (
            <div className="flex items-center gap-1.5">
              <Button
                type="button"
                variant="outline"
                size="xs"
                data-testid="batch-cancel-btn"
                onClick={() => setConfirmBatchAction("cancel")}
              >
                Batch Cancel
              </Button>
              <Button
                type="button"
                variant="destructive"
                size="xs"
                data-testid="batch-terminate-btn"
                onClick={() => setConfirmBatchAction("terminate")}
              >
                Batch Terminate
              </Button>
            </div>
          )}
        </div>
      )}

      {error && (
        <div
          data-testid="executions-error-banner"
          className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 px-4 py-2.5 text-xs text-[#FF6166]"
        >
          {error}
        </div>
      )}

      {/* Sleek High-Signal Workflows Table */}
      <Card className="overflow-hidden border-[#222226] bg-[#0C0C0E]">
        {loading && !data ? (
          <div
            data-testid="executions-loading-state"
            className="flex flex-col items-center justify-center px-6 py-14 text-center font-mono text-xs text-muted-foreground"
          >
            Loading workflows...
          </div>
        ) : executions.length === 0 ? (
          <div
            data-testid="executions-empty-state"
            className="flex flex-col items-center justify-center px-6 py-14 text-center"
          >
            <p className="text-sm font-medium text-foreground">
              {hasAnyActiveFilter ? "No matching workflows" : "No workflows yet"}
            </p>
            <p className="mt-1 text-xs text-muted-foreground">
              {hasAnyActiveFilter
                ? "Try adjusting or resetting your active filters."
                : "Connect a worker or start a workflow directly."}
            </p>
            <div className="mt-4 flex items-center gap-2">
              {hasAnyActiveFilter && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  onClick={() => {
                    onChangeStatusFilter("All");
                    onChangeSearchQuery("");
                    onChangeWorkflowTypeFilter("");
                    onChangeTaskQueueFilter("");
                    setDraftSql("");
                    onApplySqlQuery("");
                  }}
                >
                  Reset filters
                </Button>
              )}
              <Button
                type="button"
                variant="default"
                size="xs"
                onClick={onOpenInvokeDrawer}
              >
                <Plus className="h-3 w-3" />
                <span>Start Workflow</span>
              </Button>
            </div>
          </div>
        ) : (
          <Table data-testid="executions-table">
            <TableHeader>
              <TableRow className="border-[#1A1A1D] bg-[#0F0F12] hover:bg-[#0F0F12]">
                <TableHead className="h-8 w-9">
                  <Checkbox
                    data-testid="select-all-executions-checkbox"
                    checked={allVisibleSelected}
                    onCheckedChange={toggleSelectAll}
                    aria-label="Select all visible workflows"
                  />
                </TableHead>
                <TableHead className="h-8">Workflow</TableHead>
                <TableHead className="h-8 w-28">Status</TableHead>
                <TableHead className="h-8">Type</TableHead>
                <TableHead className="h-8">Queue</TableHead>
                <TableHead className="h-8">Started</TableHead>
                <TableHead className="h-8 text-right">Duration</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {executions.map((item) => {
                const key = rowKey(item);
                const checked = selectedKeys.has(key);
                const running = isRunningStatus(item.status) && !item.close_time_ms;
                const liveDurationMs = running
                  ? Math.max(item.duration_ms, nowMs - item.start_time_ms)
                  : item.duration_ms;
                const hasForks = item.total_branches > 1 || item.branch_id > 0;

                return (
                  <TableRow
                    key={key}
                    data-testid={`execution-row-${item.workflow_id}`}
                    data-state={checked ? "selected" : undefined}
                    onClick={() =>
                      onSelectExecution({
                        namespace: item.namespace,
                        workflow_id: item.workflow_id,
                        run_id: item.run_id,
                        initialTab: "timeline",
                      })
                    }
                    className="cursor-pointer border-[#161619] hover:bg-white/[0.025]"
                  >
                    <TableCell
                      className="py-2.5"
                      onClick={(e) => {
                        e.stopPropagation();
                      }}
                    >
                      <Checkbox
                        checked={checked}
                        onCheckedChange={() => toggleSelectRow(item)}
                        aria-label={`Select ${item.workflow_id}`}
                      />
                    </TableCell>

                    <TableCell className="max-w-[360px] py-2.5">
                      <div className="flex items-center gap-2">
                        <span className="tabular-mono truncate font-mono text-[12.5px] font-medium text-[#EDEDED]">
                          {item.workflow_id}
                        </span>
                        {hasForks && (
                          <Badge
                            variant="purple"
                            data-testid="fork-branch-pill"
                            onClick={(e) => {
                              e.stopPropagation();
                              onSelectExecution({
                                namespace: item.namespace,
                                workflow_id: item.workflow_id,
                                run_id: item.run_id,
                                initialTab: "dag",
                              });
                            }}
                            className="px-1.5 py-0 text-[10px] hover:border-[#C084FC]/60"
                            title="Open Fork DAG & Diff"
                          >
                            ⑂ {item.branch_id > 0 ? `#${item.branch_id}` : item.total_branches}
                          </Badge>
                        )}
                      </div>
                      {activeNamespace === "*" && (
                        <div className="font-mono text-[10.5px] text-[#666666]">
                          {item.namespace}
                        </div>
                      )}
                    </TableCell>

                    <TableCell className="whitespace-nowrap py-2.5">
                      <ExecutionStatusBadge status={item.status} size="sm" />
                    </TableCell>

                    <TableCell className="whitespace-nowrap py-2.5 font-mono text-[11.5px] text-[#A1A1AA]">
                      {item.workflow_type}
                    </TableCell>

                    <TableCell className="whitespace-nowrap py-2.5 font-mono text-[11.5px] text-[#71717A]">
                      {item.task_queue}
                    </TableCell>

                    <TableCell className="tabular-mono whitespace-nowrap py-2.5 font-mono text-[11.5px] text-[#71717A]">
                      {formatTimestamp(item.start_time_ms)}
                    </TableCell>

                    <TableCell className="tabular-mono whitespace-nowrap py-2.5 text-right font-mono text-[11.5px]">
                      <span
                        className={
                          running
                            ? "font-medium text-[#38BDF8]"
                            : "text-[#D4D4D8]"
                        }
                      >
                        {formatDurationMs(liveDurationMs)}
                      </span>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        )}

        {onChangeOffset &&
          ((data?.total_matching ?? 0) > pageSize || offset > 0) && (
            <div
              data-testid="executions-pagination-bar"
              className="flex flex-wrap items-center justify-between gap-2 border-t border-[#1A1A1D] bg-[#0A0A0C] px-4 py-2 text-xs text-[#8A8A93]"
            >
              <span className="tabular-mono font-mono">
                {executions.length > 0
                  ? `Showing ${offset + 1}–${offset + executions.length} of ${Math.max(
                      data?.total_matching ?? 0,
                      offset + executions.length
                    )}`
                  : `Offset ${offset} · ${data?.total_matching ?? 0} matching`}
              </span>
              <div className="flex items-center gap-1.5">
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  data-testid="executions-prev-page-btn"
                  disabled={offset <= 0}
                  onClick={() => onChangeOffset(Math.max(0, offset - pageSize))}
                >
                  <ChevronLeft className="h-3 w-3" />
                  <span>Prev</span>
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  data-testid="executions-next-page-btn"
                  disabled={
                    executions.length < pageSize ||
                    offset + executions.length >= (data?.total_matching ?? 0)
                  }
                  onClick={() => onChangeOffset(offset + pageSize)}
                >
                  <span>Next</span>
                  <ChevronRight className="h-3 w-3" />
                </Button>
              </div>
            </div>
          )}
      </Card>
    </div>
  );
};
