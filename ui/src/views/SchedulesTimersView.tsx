import React, { useState } from "react";
import { ChevronDown, ChevronRight, Plus, Trash2 } from "lucide-react";
import type { ScheduleItem, SchedulesResponse } from "../types/api";
import type { SelectedExecutionRef } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import {
  formatCountdownMs,
  formatTimestamp,
  parseLosslessJson,
  shortId,
} from "../utils/format";
import { ResidencyBadge } from "../components/StatusBadges";
import { useLiveNow } from "../hooks/useLiveNow";
import { Button } from "../components/ui/button";
import { Badge } from "../components/ui/badge";
import { Card } from "../components/ui/card";
import { Input } from "../components/ui/input";
import { Textarea } from "../components/ui/textarea";
import { Checkbox } from "../components/ui/checkbox";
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

interface SchedulesTimersViewProps {
  data: SchedulesResponse | null;
  loading: boolean;
  error: string | null;
  client: FluxUiClient;
  activeNamespace: string;
  lockNamespace?: boolean;
  knownWorkflowTypes: string[];
  knownTaskQueues: string[];
  onSelectExecution: (ref: SelectedExecutionRef) => void;
  onRefresh: () => void;
  onToast: (kind: "success" | "error" | "info" | "warn", title: string, detail?: string) => void;
}

function scheduleRowKey(sched: Pick<ScheduleItem, "namespace" | "schedule_id">): string {
  return `${sched.namespace}::${sched.schedule_id}`;
}

export const SchedulesTimersView: React.FC<SchedulesTimersViewProps> = ({
  data,
  loading,
  error,
  client,
  activeNamespace,
  lockNamespace = false,
  knownWorkflowTypes,
  knownTaskQueues,
  onSelectExecution,
  onRefresh,
  onToast,
}) => {
  const schedules = data?.schedules ?? [];
  const activeTimers = data?.active_timers ?? [];

  const hasLiveCountdowns =
    schedules.some((s) => !s.paused && s.next_run_at_ms) || activeTimers.length > 0;
  const nowMs = useLiveNow(250, hasLiveCountdowns);

  const [expandedScheduleIds, setExpandedScheduleIds] = useState<Set<string>>(new Set());
  const [busyScheduleId, setBusyScheduleId] = useState<string | null>(null);
  const [confirmDeleteSched, setConfirmDeleteSched] = useState<ScheduleItem | null>(null);

  const [createOpen, setCreateOpen] = useState(false);
  const [scheduleId, setScheduleId] = useState("");
  const [schedNamespace, setSchedNamespace] = useState(
    activeNamespace && activeNamespace !== "*" ? activeNamespace : "default"
  );
  const [workflowType, setWorkflowType] = useState("");
  const [taskQueue, setTaskQueue] = useState("default");
  const [specKind, setSpecKind] = useState<"interval" | "cron">("interval");
  const [specExpr, setSpecExpr] = useState("every 30s");
  const [workflowIdPrefix, setWorkflowIdPrefix] = useState("sched-job");
  const [inputJson, setInputJson] = useState('{\n  "scheduled": true\n}');
  const [notes, setNotes] = useState("");
  const [startPaused, setStartPaused] = useState(false);
  const [createBusy, setCreateBusy] = useState(false);
  const [createError, setCreateError] = useState<string | null>(null);

  const toggleExpand = (id: string) => {
    setExpandedScheduleIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) {
        next.delete(id);
      } else {
        next.add(id);
      }
      return next;
    });
  };

  const handleCreateSchedule = async (e: React.FormEvent) => {
    e.preventDefault();
    setCreateError(null);

    if (!scheduleId.trim()) {
      setCreateError("Schedule ID is required.");
      return;
    }
    if (!workflowType.trim()) {
      setCreateError("Workflow Type is required.");
      return;
    }
    if (!taskQueue.trim()) {
      setCreateError("Task Queue is required.");
      return;
    }
    if (!specExpr.trim()) {
      setCreateError("Schedule expression is required.");
      return;
    }
    if (inputJson.trim()) {
      try {
        parseLosslessJson(inputJson.trim());
      } catch (err) {
        setCreateError(
          `Input JSON syntax error: ${err instanceof Error ? err.message : "invalid JSON"}`
        );
        return;
      }
    }

    const effNs = lockNamespace
      ? activeNamespace && activeNamespace !== "*"
        ? activeNamespace
        : "default"
      : schedNamespace.trim() || "default";

    setCreateBusy(true);
    try {
      await client.createSchedule({
        schedule_id: scheduleId.trim(),
        namespace: effNs,
        workflow_type: workflowType.trim(),
        task_queue: taskQueue.trim(),
        spec_kind: specKind,
        spec_expr: specExpr.trim(),
        input_json: inputJson.trim() || "{}",
        workflow_id_prefix: workflowIdPrefix.trim() || scheduleId.trim(),
        paused: startPaused,
        notes: notes.trim(),
      });
      onToast("success", `Schedule '${scheduleId.trim()}' created`);
      setCreateOpen(false);
      setScheduleId("");
      onRefresh();
    } catch (err) {
      setCreateError(err instanceof Error ? err.message : "Failed to create schedule");
    } finally {
      setCreateBusy(false);
    }
  };

  const handleAction = async (
    sched: ScheduleItem,
    action: "trigger" | "pause" | "unpause" | "delete"
  ) => {
    const key = scheduleRowKey(sched);
    setBusyScheduleId(key);
    try {
      if (action === "trigger") {
        const res = await client.triggerSchedule(sched.namespace, sched.schedule_id);
        onToast(
          "success",
          `Triggered '${sched.schedule_id}'`,
          res.workflow_id || undefined
        );
      } else if (action === "pause") {
        await client.pauseSchedule(sched.namespace, sched.schedule_id);
        onToast("info", `Paused '${sched.schedule_id}'`);
      } else if (action === "unpause") {
        await client.unpauseSchedule(sched.namespace, sched.schedule_id);
        onToast("success", `Resumed '${sched.schedule_id}'`);
      } else if (action === "delete") {
        await client.deleteSchedule(sched.namespace, sched.schedule_id);
        onToast("warn", `Deleted '${sched.schedule_id}'`);
        setConfirmDeleteSched(null);
      }
      onRefresh();
    } catch (err) {
      onToast(
        "error",
        `Schedule ${action} failed`,
        err instanceof Error ? err.message : "Operation failed"
      );
    } finally {
      setBusyScheduleId(null);
    }
  };

  return (
    <div data-testid="schedules-timers-view" className="mx-auto max-w-[1180px] space-y-5">
      <div className="space-y-3">
        <div className="flex items-center justify-between gap-3">
          <span className="tabular-mono font-mono text-xs text-muted-foreground">
            {schedules.length} configured {schedules.length === 1 ? "schedule" : "schedules"}
          </span>

          <Button
            type="button"
            variant="default"
            size="sm"
            data-testid="open-create-schedule-btn"
            onClick={() => {
              setCreateError(null);
              if (!workflowType && knownWorkflowTypes.length > 0) {
                setWorkflowType(knownWorkflowTypes[0]);
              }
              if (taskQueue === "default" && knownTaskQueues.length > 0) {
                setTaskQueue(knownTaskQueues[0]);
              }
              setCreateOpen(true);
            }}
          >
            <Plus className="h-3.5 w-3.5" />
            <span>Create Schedule</span>
          </Button>
        </div>

        {error && (
          <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-3.5 text-xs text-[#FF6166]">
            {error}
          </div>
        )}

        <Card className="overflow-hidden">
          {loading && !data ? (
            <div
              data-testid="schedules-loading-state"
              className="p-10 text-center font-mono text-xs text-muted-foreground"
            >
              Loading schedules...
            </div>
          ) : schedules.length === 0 ? (
            <div
              data-testid="schedules-empty-state"
              className="p-10 text-center text-xs text-muted-foreground"
            >
              No recurring schedules configured.
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow className="bg-background/50 hover:bg-background/50">
                  <TableHead className="w-8" />
                  <TableHead>Status</TableHead>
                  <TableHead>Schedule ID</TableHead>
                  <TableHead>Spec</TableHead>
                  <TableHead>Next Run</TableHead>
                  <TableHead>Recent Run</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {schedules.map((sched) => {
                  const schedKey = scheduleRowKey(sched);
                  const expanded = expandedScheduleIds.has(schedKey);
                  const latestRun =
                    sched.recent_runs && sched.recent_runs.length > 0
                      ? sched.recent_runs[0]
                      : null;
                  const nextRemaining =
                    !sched.paused && sched.next_run_at_ms
                      ? Math.max(0, sched.next_run_at_ms - nowMs)
                      : null;
                  const busy = busyScheduleId === schedKey;

                  return (
                    <React.Fragment key={schedKey}>
                      <TableRow
                        data-testid={`schedule-row-${sched.schedule_id}`}
                        onClick={() => toggleExpand(schedKey)}
                        className="cursor-pointer"
                      >
                        <TableCell className="pr-0">
                          {expanded ? (
                            <ChevronDown className="h-3.5 w-3.5 text-foreground" />
                          ) : (
                            <ChevronRight className="h-3.5 w-3.5 text-faint" />
                          )}
                        </TableCell>

                        <TableCell>
                          {sched.paused ? (
                            <Badge variant="amber">
                              <span className="h-1.5 w-1.5 rounded-full bg-[#F5A623]" />
                              <span>Paused</span>
                            </Badge>
                          ) : (
                            <Badge variant="green">
                              <span className="h-1.5 w-1.5 rounded-full bg-[#17B169]" />
                              <span>Running</span>
                            </Badge>
                          )}
                        </TableCell>

                        <TableCell>
                          <div className="font-mono text-xs font-medium text-foreground">
                            {sched.schedule_id}
                          </div>
                          <div className="font-mono text-[11px] text-faint">
                            {sched.workflow_type} · {sched.task_queue}
                          </div>
                        </TableCell>

                        <TableCell>
                          <Badge variant="outline">
                            {sched.spec_kind}: {sched.spec_expr}
                          </Badge>
                        </TableCell>

                        <TableCell className="tabular-mono font-mono text-xs text-muted-foreground">
                          {sched.paused
                            ? "Paused"
                            : nextRemaining !== null
                              ? `in ${formatCountdownMs(nextRemaining)}`
                              : "n/a"}{" "}
                          <span className="text-faint">({sched.total_runs} runs)</span>
                        </TableCell>

                        <TableCell onClick={(e) => e.stopPropagation()}>
                          {latestRun ? (
                            <button
                              type="button"
                              data-testid={`schedule-last-run-link-${sched.schedule_id}`}
                              onClick={() =>
                                onSelectExecution({
                                  namespace: sched.namespace,
                                  workflow_id: latestRun.workflow_id,
                                  run_id: latestRun.run_id,
                                  initialTab: "timeline",
                                })
                              }
                              className="font-mono text-xs text-[#52A8FF] hover:underline"
                            >
                              {shortId(latestRun.workflow_id, 12, 4)}
                            </button>
                          ) : (
                            <span className="font-mono text-xs text-faint">None</span>
                          )}
                        </TableCell>

                        <TableCell
                          className="text-right"
                          onClick={(e) => e.stopPropagation()}
                        >
                          <div className="inline-flex items-center gap-1">
                            <Button
                              type="button"
                              variant="outline"
                              size="xs"
                              data-testid={`schedule-trigger-btn-${sched.schedule_id}`}
                              disabled={busy}
                              onClick={() => handleAction(sched, "trigger")}
                            >
                              Trigger
                            </Button>
                            <Button
                              type="button"
                              variant="ghost"
                              size="xs"
                              data-testid={`schedule-pause-toggle-btn-${sched.schedule_id}`}
                              disabled={busy}
                              onClick={() =>
                                handleAction(sched, sched.paused ? "unpause" : "pause")
                              }
                            >
                              {sched.paused ? "Unpause" : "Pause"}
                            </Button>
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon"
                              data-testid={`schedule-delete-btn-${sched.schedule_id}`}
                              disabled={busy}
                              onClick={() => setConfirmDeleteSched(sched)}
                              title="Delete schedule"
                              className="h-7 w-7 text-muted-foreground hover:text-[#FF6166]"
                            >
                              <Trash2 className="h-3.5 w-3.5" />
                            </Button>
                          </div>
                        </TableCell>
                      </TableRow>

                      {expanded && (
                        <TableRow className="bg-background/60 hover:bg-background/60">
                          <TableCell colSpan={7} className="p-4">
                            <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
                              <Card className="bg-background p-3">
                                <div className="mb-2 text-xs font-medium text-foreground">
                                  Recent Runs ({sched.recent_runs.length})
                                </div>
                                {sched.recent_runs.length === 0 ? (
                                  <div className="font-mono text-xs text-faint">None</div>
                                ) : (
                                  <div className="space-y-1.5 font-mono text-xs">
                                    {sched.recent_runs.map((r) => (
                                      <div
                                        key={`${r.workflow_id}-${r.run_id}`}
                                        className="flex items-center justify-between"
                                      >
                                        <span className="text-foreground">
                                          {r.workflow_id}
                                        </span>
                                        <Button
                                          type="button"
                                          variant="ghost"
                                          size="xs"
                                          onClick={() =>
                                            onSelectExecution({
                                              namespace: sched.namespace,
                                              workflow_id: r.workflow_id,
                                              run_id: r.run_id,
                                              initialTab: "timeline",
                                            })
                                          }
                                          className="h-6 px-2 text-[#52A8FF]"
                                        >
                                          Inspect
                                        </Button>
                                      </div>
                                    ))}
                                  </div>
                                )}
                              </Card>

                              <Card className="bg-background p-3">
                                <div className="mb-2 text-xs font-medium text-foreground">
                                  Input JSON · prefix `{sched.workflow_id_prefix}`
                                </div>
                                <pre className="tabular-mono max-h-40 overflow-auto whitespace-pre-wrap break-words text-xs text-muted-foreground">
                                  {sched.input_json || "{}"}
                                </pre>
                              </Card>
                            </div>
                          </TableCell>
                        </TableRow>
                      )}
                    </React.Fragment>
                  );
                })}
              </TableBody>
            </Table>
          )}
        </Card>
      </div>

      {/* Sleeping Workflow Timers Section */}
      <div data-testid="active-engine-timers-panel" className="space-y-3">
        <div className="flex items-baseline gap-2.5">
          <h2 className="text-sm font-semibold tracking-[-0.01em] text-foreground">
            Sleeping Workflow Timers
          </h2>
          <span className="tabular-mono text-xs text-muted-foreground">
            {activeTimers.length}
          </span>
        </div>

        <Card className="overflow-hidden">
          {activeTimers.length === 0 ? (
            <div className="p-8 text-center font-mono text-xs text-faint">
              No sleeping timers across cluster shards.
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow className="bg-background/50 hover:bg-background/50">
                  <TableHead>Workflow ID</TableHead>
                  <TableHead>Type</TableHead>
                  <TableHead>Timer</TableHead>
                  <TableHead>Residency</TableHead>
                  <TableHead>Wake At</TableHead>
                  <TableHead className="text-right">Remaining</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {activeTimers.map((tm, idx) => {
                  const rem =
                    tm.fire_at_ms > 0
                      ? Math.max(0, tm.fire_at_ms - nowMs)
                      : Math.max(0, tm.remaining_ms);
                  return (
                    <TableRow
                      key={`${tm.workflow_id}-${tm.run_id}-${tm.timer_id}-${idx}`}
                      onClick={() =>
                        onSelectExecution({
                          namespace: tm.namespace,
                          workflow_id: tm.workflow_id,
                          run_id: tm.run_id,
                          initialTab: "timeline",
                        })
                      }
                      className="cursor-pointer font-mono text-xs"
                    >
                      <TableCell className="font-medium text-foreground">
                        {tm.workflow_id}
                      </TableCell>
                      <TableCell className="text-muted-foreground">
                        {tm.workflow_type}
                      </TableCell>
                      <TableCell className="tabular-mono text-muted-foreground">
                        #{tm.timer_id} (S{tm.shard_id})
                      </TableCell>
                      <TableCell>
                        <ResidencyBadge residency={tm.residency} />
                      </TableCell>
                      <TableCell className="tabular-mono text-muted-foreground">
                        {formatTimestamp(tm.fire_at_ms)}
                      </TableCell>
                      <TableCell className="tabular-mono text-right font-medium text-[#FFB224]">
                        {formatCountdownMs(rem)}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          )}
        </Card>
      </div>

      {/* Delete Schedule Confirmation Dialog */}
      <Dialog
        open={Boolean(confirmDeleteSched)}
        onOpenChange={(next) => !next && setConfirmDeleteSched(null)}
      >
        <DialogContent data-testid="delete-schedule-confirm-modal" className="max-w-md">
          <DialogHeader>
            <DialogTitle>Delete Schedule</DialogTitle>
            <DialogDescription>
              Are you sure you want to permanently delete schedule{" "}
              <code className="font-mono text-foreground">
                {confirmDeleteSched?.schedule_id}
              </code>{" "}
              in namespace{" "}
              <code className="font-mono text-foreground">
                {confirmDeleteSched?.namespace}
              </code>
              ? Future scheduled runs will stop immediately.
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={() => setConfirmDeleteSched(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              variant="destructive"
              size="sm"
              data-testid="confirm-delete-schedule-btn"
              disabled={
                !confirmDeleteSched ||
                busyScheduleId === scheduleRowKey(confirmDeleteSched)
              }
              onClick={() => {
                if (confirmDeleteSched) {
                  void handleAction(confirmDeleteSched, "delete");
                }
              }}
            >
              {confirmDeleteSched &&
              busyScheduleId === scheduleRowKey(confirmDeleteSched)
                ? "Deleting..."
                : "Delete Schedule"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Create Schedule Dialog */}
      <Dialog open={createOpen} onOpenChange={setCreateOpen}>
        <DialogContent data-testid="create-schedule-modal" className="max-w-lg">
          <DialogHeader>
            <DialogTitle>Create Schedule</DialogTitle>
            <DialogDescription>
              Dispatch recurring workflow executions on an interval or 5-field cron.
            </DialogDescription>
          </DialogHeader>

          <form onSubmit={handleCreateSchedule} className="space-y-3.5">
            {createError && (
              <div className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]">
                {createError}
              </div>
            )}

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  Schedule ID
                </label>
                <Input
                  type="text"
                  data-testid="sched-id-input"
                  value={scheduleId}
                  onChange={(e) => setScheduleId(e.target.value)}
                  placeholder="hourly-sync"
                  className="font-mono"
                />
              </div>
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  Namespace
                </label>
                <Input
                  type="text"
                  disabled={lockNamespace}
                  value={
                    lockNamespace
                      ? activeNamespace && activeNamespace !== "*"
                        ? activeNamespace
                        : "default"
                      : schedNamespace
                  }
                  onChange={(e) => setSchedNamespace(e.target.value)}
                  className="font-mono"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  Workflow Type
                </label>
                <Input
                  type="text"
                  data-testid="sched-workflow-type-input"
                  value={workflowType}
                  onChange={(e) => setWorkflowType(e.target.value)}
                  placeholder="CleanupWorkflow"
                  className="font-mono"
                />
              </div>
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  Task Queue
                </label>
                <Input
                  type="text"
                  data-testid="sched-task-queue-input"
                  value={taskQueue}
                  onChange={(e) => setTaskQueue(e.target.value)}
                  placeholder="default"
                  className="font-mono"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">Spec</label>
                <select
                  data-testid="sched-spec-kind-select"
                  value={specKind}
                  onChange={(e) => {
                    const next = e.target.value as "interval" | "cron";
                    setSpecKind(next);
                    setSpecExpr(next === "interval" ? "every 30s" : "*/5 * * * *");
                  }}
                  className="h-8 w-full rounded-md border border-border bg-background px-2.5 font-mono text-xs text-foreground outline-none"
                >
                  <option value="interval">Interval</option>
                  <option value="cron">Cron</option>
                </select>
              </div>
              <div className="space-y-1 sm:col-span-2">
                <label className="block text-xs font-medium text-foreground">
                  Expression
                </label>
                <Input
                  type="text"
                  data-testid="sched-spec-expr-input"
                  value={specExpr}
                  onChange={(e) => setSpecExpr(e.target.value)}
                  className="font-mono"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">
                  Workflow ID Prefix
                </label>
                <Input
                  type="text"
                  data-testid="sched-prefix-input"
                  value={workflowIdPrefix}
                  onChange={(e) => setWorkflowIdPrefix(e.target.value)}
                  className="font-mono"
                />
              </div>
              <div className="space-y-1">
                <label className="block text-xs font-medium text-foreground">Notes</label>
                <Input
                  type="text"
                  data-testid="sched-notes-input"
                  value={notes}
                  onChange={(e) => setNotes(e.target.value)}
                  placeholder="Optional"
                />
              </div>
            </div>

            <div className="space-y-1">
              <label className="block text-xs font-medium text-foreground">
                Input JSON
              </label>
              <Textarea
                rows={3}
                data-testid="sched-input-json"
                value={inputJson}
                onChange={(e) => setInputJson(e.target.value)}
                className="font-mono"
              />
            </div>

            <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
              <Checkbox
                checked={startPaused}
                onCheckedChange={(c) => setStartPaused(c === true)}
              />
              <span>Create in paused state</span>
            </label>

            <DialogFooter>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                onClick={() => setCreateOpen(false)}
              >
                Cancel
              </Button>
              <Button
                type="submit"
                variant="default"
                size="sm"
                data-testid="submit-create-schedule-btn"
                disabled={createBusy}
              >
                {createBusy ? "Creating..." : "Create Schedule"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
};
