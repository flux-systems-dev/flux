import React, { useMemo, useState } from "react";
import { ChevronDown, ChevronRight, Download, Search, X } from "lucide-react";
import type { RawHistoryEventItem } from "../types/api";
import type { CodecConfig } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import {
  capDomPreview,
  formatBytes,
  formatDurationMs,
  formatTimestamp,
} from "../utils/format";
import { PayloadInspector } from "./PayloadInspector";
import { CopyButton } from "./StatusBadges";
import { Button } from "./ui/button";
import { Input } from "./ui/input";
import { Badge, type BadgeProps } from "./ui/badge";
import { Card } from "./ui/card";
import { cn } from "../lib/utils";

interface EventHistoryTableProps {
  events: RawHistoryEventItem[];
  namespace: string;
  workflowId: string;
  runId: string;
  codecConfig: CodecConfig;
  client: FluxUiClient;
  onDownloadReplay: () => void;
  downloadingReplay: boolean;
}

const CATEGORY_FILTERS = [
  { id: "ALL", label: "All" },
  { id: "WORKFLOW", label: "Workflow" },
  { id: "ACTIVITY", label: "Activity" },
  { id: "TIMER", label: "Timer" },
  { id: "CHILD", label: "Child" },
  { id: "SIGNAL_UPDATE", label: "Signal & Update" },
  { id: "FAILURE", label: "Failures" },
] as const;

function isFailureEvent(ev: RawHistoryEventItem): boolean {
  if (ev.is_failure === true) return true;
  const upper = ev.event_type.toUpperCase();
  if (
    upper.includes("FAILED") ||
    upper.includes("TIMED_OUT") ||
    upper.includes("TERMINATED") ||
    upper.includes("REJECTED")
  ) {
    return true;
  }
  if (
    upper.includes("WORKFLOW_EXECUTION_UPDATE_COMPLETED") ||
    upper.includes("UPDATE_COMPLETED") ||
    upper.includes("MARKER_RECORDED") ||
    upper.includes("MARKERRECORDED")
  ) {
    const attrs = ev.attributes || {};
    const hasFailureAttr =
      Boolean(attrs.failure) ||
      Boolean(attrs.error) ||
      attrs.is_failure === true ||
      String(attrs.outcome || "").toLowerCase() === "failure";
    const summaryLower = (ev.summary || "").toLowerCase();
    if (hasFailureAttr || summaryLower.includes("failed")) {
      return true;
    }
  }
  return false;
}

function eventBadgeVariant(ev: RawHistoryEventItem): NonNullable<BadgeProps["variant"]> {
  if (isFailureEvent(ev)) {
    return "red";
  }
  const upper = ev.event_type.toUpperCase();
  if (upper.includes("COMPLETED") || upper.includes("FIRED")) {
    return "green";
  }
  if (upper.includes("SIGNAL") || upper.includes("UPDATE") || upper.includes("CHILD")) {
    return "purple";
  }
  if (upper.includes("TIMER") || upper.includes("CANCEL")) {
    return "amber";
  }
  if (upper.includes("STARTED") || upper.includes("SCHEDULED")) {
    return "blue";
  }
  return "neutral";
}

export const EventHistoryTable: React.FC<EventHistoryTableProps> = ({
  events,
  namespace,
  workflowId,
  runId,
  codecConfig,
  client,
  onDownloadReplay,
  downloadingReplay,
}) => {
  const [search, setSearch] = useState("");
  const [category, setCategory] = useState<string>("ALL");
  const [expandedIds, setExpandedIds] = useState<Set<number>>(new Set());

  const firstTimestampMs = events.length > 0 ? events[0].timestamp_ms : 0;

  const filteredEvents = useMemo(() => {
    const q = search.trim().toLowerCase();
    return events.filter((ev) => {
      const upper = ev.event_type.toUpperCase();
      if (
        category === "WORKFLOW" &&
        !upper.includes("WORKFLOW_EXECUTION") &&
        !upper.includes("WORKFLOW_TASK") &&
        !upper.includes("UPSERT_WORKFLOW_SEARCH_ATTRIBUTES") &&
        !upper.includes("WORKFLOW_PROPERTIES_MODIFIED") &&
        !upper.includes("REQUEST_CANCEL_EXTERNAL") &&
        !upper.includes("EXTERNAL_WORKFLOW_EXECUTION_CANCEL")
      ) {
        return false;
      }
      if (
        category === "ACTIVITY" &&
        !upper.includes("ACTIVITY") &&
        !upper.includes("MARKER_RECORDED") &&
        !upper.includes("MARKERRECORDED")
      ) {
        return false;
      }
      if (category === "TIMER" && !upper.includes("TIMER")) {
        return false;
      }
      if (
        category === "CHILD" &&
        !upper.includes("CHILD") &&
        !upper.includes("REQUEST_CANCEL_EXTERNAL") &&
        !upper.includes("EXTERNAL_WORKFLOW")
      ) {
        return false;
      }
      if (
        category === "SIGNAL_UPDATE" &&
        !upper.includes("SIGNAL") &&
        !upper.includes("UPDATE")
      ) {
        return false;
      }
      if (category === "FAILURE" && !isFailureEvent(ev)) {
        return false;
      }

      if (!q) return true;
      return (
        String(ev.event_id).includes(q) ||
        ev.event_type.toLowerCase().includes(q) ||
        (ev.summary || "").toLowerCase().includes(q) ||
        (ev.payload_preview || "").toLowerCase().includes(q)
      );
    });
  }, [events, search, category]);

  const toggleExpand = (eventId: number) => {
    setExpandedIds((prev) => {
      const next = new Set(prev);
      if (next.has(eventId)) {
        next.delete(eventId);
      } else {
        next.add(eventId);
      }
      return next;
    });
  };

  return (
    <div data-testid="event-history-view" className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2.5">
        <div className="flex flex-wrap items-center gap-1">
          {CATEGORY_FILTERS.map((cat) => (
            <button
              key={cat.id}
              type="button"
              onClick={() => setCategory(cat.id)}
              className={cn(
                "h-7 rounded-md px-2.5 text-xs font-medium transition-colors",
                category === cat.id
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:text-foreground"
              )}
            >
              {cat.label}
            </button>
          ))}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div className="relative w-56">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-faint" />
            <Input
              type="text"
              data-testid="event-history-search-input"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Filter events..."
              className="pl-8 pr-7 font-mono"
            />
            {search && (
              <button
                type="button"
                onClick={() => setSearch("")}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-faint hover:text-foreground"
              >
                <X className="h-3.5 w-3.5" />
              </button>
            )}
          </div>

          <Button
            type="button"
            variant="outline"
            size="sm"
            data-testid="events-download-replay-btn"
            disabled={downloadingReplay}
            onClick={onDownloadReplay}
          >
            <Download className="h-3.5 w-3.5" />
            <span>{downloadingReplay ? "Exporting..." : "Download Replay JSON"}</span>
          </Button>
        </div>
      </div>

      <Card className="overflow-hidden">
        <div className="divide-y divide-border">
          {filteredEvents.map((ev) => {
            const expanded = expandedIds.has(ev.event_id);
            const deltaMs =
              firstTimestampMs > 0 ? Math.max(0, ev.timestamp_ms - firstTimestampMs) : 0;
            const hasCas = Boolean(ev.cas_blake3) || ev.payload_bytes > 65536;
            const attrsJson = expanded
              ? capDomPreview(JSON.stringify(ev.attributes || {}, null, 2))
              : "";

            return (
              <div key={ev.event_id} data-testid={`history-event-row-${ev.event_id}`}>
                <div
                  onClick={() => toggleExpand(ev.event_id)}
                  className={cn(
                    "flex cursor-pointer flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 transition-colors",
                    expanded ? "bg-muted" : "hover:bg-muted/50"
                  )}
                >
                  <div className="flex min-w-0 flex-1 items-center gap-2.5">
                    {expanded ? (
                      <ChevronDown className="h-3.5 w-3.5 shrink-0 text-foreground" />
                    ) : (
                      <ChevronRight className="h-3.5 w-3.5 shrink-0 text-faint" />
                    )}
                    <span className="tabular-mono w-9 shrink-0 font-mono text-xs text-faint">
                      #{ev.event_id}
                    </span>
                    <Badge
                      variant={eventBadgeVariant(ev)}
                      className="shrink-0 px-2 py-0.5 text-[10.5px]"
                    >
                      {ev.event_type}
                    </Badge>
                    <span className="min-w-0 truncate font-mono text-xs text-muted-foreground">
                      {ev.summary || ev.payload_preview}
                    </span>
                  </div>

                  <div className="flex shrink-0 items-center gap-2.5">
                    {hasCas && (
                      <Badge variant="purple" className="px-1.5 py-0 text-[10px]">
                        CAS · {formatBytes(ev.payload_bytes)}
                      </Badge>
                    )}
                    <span className="tabular-mono font-mono text-xs text-muted-foreground">
                      +{formatDurationMs(deltaMs)}
                    </span>
                    <span className="tabular-mono hidden font-mono text-[11px] text-faint md:inline">
                      {formatTimestamp(ev.timestamp_ms)}
                    </span>
                  </div>
                </div>

                {expanded && (
                  <div className="space-y-3 border-t border-border bg-background/60 p-4">
                    {(ev.payloads?.length > 0 ||
                      ev.payload_preview ||
                      ev.payload_bytes > 0 ||
                      ev.cas_blake3) && (
                      <PayloadInspector
                        title={`Event #${ev.event_id} Payloads`}
                        payloads={ev.payloads}
                        fallbackPreview={ev.payload_preview}
                        payloadBytes={ev.payload_bytes}
                        casBlake3={ev.cas_blake3}
                        codecConfig={codecConfig}
                        client={client}
                        namespace={namespace}
                        workflowId={workflowId}
                        runId={runId}
                        eventId={ev.event_id}
                      />
                    )}

                    <Card className="overflow-hidden bg-background">
                      <div className="flex items-center justify-between border-b border-border bg-card px-3 py-1.5">
                        <span className="text-xs font-medium text-foreground">
                          Attributes
                        </span>
                        <CopyButton value={attrsJson} label="Copy" />
                      </div>
                      <pre className="tabular-mono max-h-60 overflow-auto whitespace-pre-wrap break-words p-3 text-xs text-muted-foreground">
                        {attrsJson}
                      </pre>
                    </Card>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      </Card>
    </div>
  );
};
