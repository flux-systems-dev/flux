import React, { useEffect, useMemo, useRef, useState } from "react";
import { ChevronDown, ChevronRight, Search, X } from "lucide-react";
import type { TaskQueueSummaryItem, TaskQueuesResponse } from "../types/api";
import { formatDurationMs, formatTimestamp } from "../utils/format";
import { Card } from "../components/ui/card";
import { Input } from "../components/ui/input";
import { Checkbox } from "../components/ui/checkbox";
import { Badge } from "../components/ui/badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";
import { cn } from "../lib/utils";

interface TaskQueuesViewProps {
  data: TaskQueuesResponse | null;
  loading: boolean;
  error: string | null;
  focusedQueue?: string | null;
  onClearFocusedQueue?: () => void;
}

function isQueueStalled(q: TaskQueueSummaryItem): boolean {
  const wfStalled = q.queued_workflow_tasks > 0 && q.workflow_pollers.length === 0;
  const actStalled = q.queued_activity_tasks > 0 && q.activity_pollers.length === 0;
  return wfStalled || actStalled;
}

export const TaskQueuesView: React.FC<TaskQueuesViewProps> = ({
  data,
  loading,
  error,
  focusedQueue,
  onClearFocusedQueue,
}) => {
  const [search, setSearch] = useState("");
  const [showSticky, setShowSticky] = useState(true);
  const [expandedKeys, setExpandedKeys] = useState<Set<string>>(new Set());
  const appliedFocusedQueueRef = useRef<string | null>(null);

  const queues = data?.queues ?? [];

  useEffect(() => {
    if (!focusedQueue) {
      appliedFocusedQueueRef.current = null;
      return;
    }
    if (appliedFocusedQueueRef.current === focusedQueue) {
      return;
    }
    setSearch(focusedQueue);
    const next = new Set<string>();
    queues.forEach((q) => {
      if (q.task_queue === focusedQueue || q.normal_queue_name === focusedQueue) {
        next.add(`${q.namespace}::${q.task_queue}`);
      }
    });
    if (next.size > 0 || !loading) {
      appliedFocusedQueueRef.current = focusedQueue;
      if (next.size > 0) {
        setExpandedKeys((prev) => new Set([...prev, ...next]));
      }
    }
  }, [focusedQueue, queues, loading]);

  const filteredQueues = useMemo(() => {
    const qStr = search.trim().toLowerCase();
    return queues.filter((q) => {
      if (!showSticky && q.is_sticky) return false;
      if (!qStr) return true;
      return (
        q.task_queue.toLowerCase().includes(qStr) ||
        (q.normal_queue_name || "").toLowerCase().includes(qStr) ||
        q.namespace.toLowerCase().includes(qStr) ||
        q.workflow_pollers.some((p) => p.identity.toLowerCase().includes(qStr)) ||
        q.activity_pollers.some((p) => p.identity.toLowerCase().includes(qStr))
      );
    });
  }, [queues, search, showSticky]);

  const toggleExpand = (key: string) => {
    setExpandedKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) {
        next.delete(key);
      } else {
        next.add(key);
      }
      return next;
    });
  };

  return (
    <div data-testid="task-queues-view" className="mx-auto max-w-[1180px] space-y-3.5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span className="tabular-mono font-mono text-xs text-muted-foreground">
          {filteredQueues.length} active {filteredQueues.length === 1 ? "queue" : "queues"}
        </span>

        <div className="flex flex-wrap items-center gap-3">
          <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
            <Checkbox
              data-testid="toggle-sticky-queues-checkbox"
              checked={showSticky}
              onCheckedChange={(c) => setShowSticky(c === true)}
            />
            <span>Show sticky queues</span>
          </label>

          <div className="relative w-64">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-faint" />
            <Input
              type="text"
              data-testid="task-queues-search-input"
              value={search}
              onChange={(e) => {
                setSearch(e.target.value);
                if (!e.target.value && onClearFocusedQueue) onClearFocusedQueue();
              }}
              placeholder="Filter queues or workers..."
              className="pl-8 pr-7 font-mono"
            />
            {search && (
              <button
                type="button"
                onClick={() => {
                  setSearch("");
                  if (onClearFocusedQueue) onClearFocusedQueue();
                }}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-faint hover:text-foreground"
              >
                <X className="h-3.5 w-3.5" />
              </button>
            )}
          </div>
        </div>
      </div>

      {error && (
        <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-3.5 text-xs text-[#FF6166]">
          {error}
        </div>
      )}

      <Card className="overflow-hidden">
        {filteredQueues.length === 0 ? (
          <div className="p-12 text-center">
            <div className="text-sm font-medium text-foreground">No task queues</div>
            <p className="mt-1 text-xs text-muted-foreground">
              Connect a worker or start a workflow to register queues.
            </p>
          </div>
        ) : (
          <Table>
            <TableHeader>
              <TableRow className="bg-background/50 hover:bg-background/50">
                <TableHead className="w-8" />
                <TableHead>Task Queue</TableHead>
                <TableHead>Status</TableHead>
                <TableHead className="text-right">Workflow Pollers</TableHead>
                <TableHead className="text-right">Activity Pollers</TableHead>
                <TableHead className="text-right">Running Workflows</TableHead>
                <TableHead className="text-right">Backlog (WFT / Act)</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {filteredQueues.map((q) => {
                const key = `${q.namespace}::${q.task_queue}`;
                const expanded = expandedKeys.has(key);
                const stalled = isQueueStalled(q);
                const totalPollers =
                  q.workflow_pollers.length + q.activity_pollers.length;

                return (
                  <React.Fragment key={key}>
                    <TableRow
                      data-testid={`task-queue-row-${q.task_queue}`}
                      onClick={() => toggleExpand(key)}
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
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-mono text-xs font-medium text-foreground">
                            {q.task_queue}
                          </span>
                          {q.is_sticky && (
                            <Badge variant="purple" className="px-1.5 py-0 text-[10px]">
                              sticky{q.normal_queue_name ? ` -> ${q.normal_queue_name}` : ""}
                            </Badge>
                          )}
                          <span className="font-mono text-[11px] text-faint">
                            {q.namespace}
                          </span>
                        </div>
                      </TableCell>

                      <TableCell>
                        {stalled ? (
                          <Badge
                            variant="amber"
                            data-testid={`queue-stalled-badge-${q.task_queue}`}
                          >
                            <span className="h-1.5 w-1.5 rounded-full bg-[#F5A623]" />
                            <span>0 pollers · waiting</span>
                          </Badge>
                        ) : totalPollers > 0 ? (
                          <Badge variant="green">
                            <span className="h-1.5 w-1.5 rounded-full bg-[#17B169]" />
                            <span>Healthy</span>
                          </Badge>
                        ) : (
                          <Badge variant="neutral">
                            <span className="h-1.5 w-1.5 rounded-full bg-[#71717A]" />
                            <span>Idle</span>
                          </Badge>
                        )}
                      </TableCell>

                      <TableCell className="tabular-mono text-right font-mono text-xs text-foreground">
                        {q.workflow_pollers.length}
                      </TableCell>

                      <TableCell className="tabular-mono text-right font-mono text-xs text-foreground">
                        {q.activity_pollers.length}
                      </TableCell>

                      <TableCell className="tabular-mono text-right font-mono text-xs text-muted-foreground">
                        {q.running_workflows}
                      </TableCell>

                      <TableCell
                        className={cn(
                          "tabular-mono text-right font-mono text-xs",
                          q.queued_workflow_tasks + q.queued_activity_tasks > 0
                            ? "text-[#FFB224]"
                            : "text-muted-foreground"
                        )}
                      >
                        {q.queued_workflow_tasks} / {q.queued_activity_tasks}
                      </TableCell>
                    </TableRow>

                    {expanded && (
                      <TableRow className="bg-background/60 hover:bg-background/60">
                        <TableCell colSpan={7} className="p-4">
                          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
                            <Card className="bg-background p-3">
                              <div className="mb-2 text-xs font-medium text-foreground">
                                Workflow Pollers ({q.workflow_pollers.length})
                              </div>
                              {q.workflow_pollers.length === 0 ? (
                                <div className="font-mono text-xs text-faint">None</div>
                              ) : (
                                <div className="space-y-1.5 font-mono text-xs">
                                  {q.workflow_pollers.map((p, idx) => (
                                    <div
                                      key={`${p.identity}-${idx}`}
                                      className="flex items-center justify-between gap-2"
                                    >
                                      <span className="truncate text-foreground">
                                        {p.identity}
                                      </span>
                                      <span className="tabular-mono shrink-0 text-[11px] text-muted-foreground">
                                        {formatDurationMs(p.age_ms)} ago ·{" "}
                                        {formatTimestamp(p.last_access_ms)}
                                      </span>
                                    </div>
                                  ))}
                                </div>
                              )}
                            </Card>

                            <Card className="bg-background p-3">
                              <div className="mb-2 text-xs font-medium text-foreground">
                                Activity Pollers ({q.activity_pollers.length}) ·{" "}
                                {q.in_flight_activities} in-flight
                              </div>
                              {q.activity_pollers.length === 0 ? (
                                <div className="font-mono text-xs text-faint">None</div>
                              ) : (
                                <div className="space-y-1.5 font-mono text-xs">
                                  {q.activity_pollers.map((p, idx) => (
                                    <div
                                      key={`${p.identity}-${idx}`}
                                      className="flex items-center justify-between gap-2"
                                    >
                                      <span className="truncate text-foreground">
                                        {p.identity}
                                      </span>
                                      <span className="tabular-mono shrink-0 text-[11px] text-muted-foreground">
                                        {formatDurationMs(p.age_ms)} ago ·{" "}
                                        {formatTimestamp(p.last_access_ms)}
                                      </span>
                                    </div>
                                  ))}
                                </div>
                              )}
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
  );
};
