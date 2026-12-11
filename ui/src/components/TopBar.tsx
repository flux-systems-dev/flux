import React from "react";
import { Lock, Plus, RefreshCw, Settings } from "lucide-react";
import type { PrimaryTab } from "../types/ui";
import type { SseConnectionState } from "../hooks/useSseStream";
import { FluxMark } from "./ui/flux-mark";
import { Button } from "./ui/button";
import { cn } from "../lib/utils";

interface TopBarProps {
  version: string;
  activeTab: PrimaryTab;
  onSelectTab: (tab: PrimaryTab) => void;
  namespace: string;
  namespaces: string[];
  lockNamespace?: boolean;
  embeddedMode?: boolean;
  onChangeNamespace: (ns: string) => void;
  sseState: SseConnectionState;
  isRefreshing: boolean;
  onManualRefresh: () => void;
  onOpenInvokeDrawer: () => void;
  onOpenSettings: () => void;
  hasActiveSecurityOrCodec: boolean;
  codecEnabled: boolean;
  runningCount: number;
  totalMatchingCount: number;
  unhealthyQueueCount: number;
  activeScheduleCount: number;
  shardsCount: number;
}

export const TopBar: React.FC<TopBarProps> = ({
  version,
  activeTab,
  onSelectTab,
  namespace,
  namespaces,
  lockNamespace = false,
  embeddedMode = false,
  onChangeNamespace,
  sseState,
  isRefreshing,
  onManualRefresh,
  onOpenInvokeDrawer,
  onOpenSettings,
  hasActiveSecurityOrCodec,
  codecEnabled,
  totalMatchingCount,
  unhealthyQueueCount,
  activeScheduleCount,
  shardsCount: _shardsCount,
}) => {
  const uniqueNamespaces = Array.from(
    new Set([
      "default",
      ...(namespace && namespace !== "*" ? [namespace] : []),
      ...namespaces,
    ])
  );

  // Familiar Temporal Web UI navigation order & labels
  const navItems: Array<{
    id: PrimaryTab;
    label: string;
    count?: string | number;
    warn?: boolean;
  }> = [
    {
      id: "executions",
      label: "Workflows",
      count: totalMatchingCount > 0 ? totalMatchingCount : undefined,
    },
    {
      id: "schedules",
      label: "Schedules",
      count: activeScheduleCount > 0 ? activeScheduleCount : undefined,
    },
    {
      id: "task-queues",
      label: "Task Queues",
      count: unhealthyQueueCount > 0 ? unhealthyQueueCount : undefined,
      warn: unhealthyQueueCount > 0,
    },
    {
      id: "cluster",
      label: "Cluster",
    },
  ];

  // Embedded mode inside host dashboard
  if (embeddedMode) {
    return (
      <div
        data-testid="flux-topbar"
        className="flex h-10 flex-wrap items-center justify-between gap-3 border-b border-[#1D1D20] bg-[#0B0B0D] px-5"
      >
        <nav aria-label="Console Views" className="flex h-full items-center gap-4">
          {navItems.map((item) => {
            const active = activeTab === item.id;
            return (
              <button
                key={item.id}
                type="button"
                data-testid={`nav-tab-${item.id}`}
                onClick={() => onSelectTab(item.id)}
                className={cn(
                  "relative inline-flex h-full items-center gap-1.5 text-[12px] font-medium transition-colors",
                  active
                    ? "text-[#EDEDED]"
                    : "text-[#8A8A93] hover:text-[#D4D4D8]"
                )}
              >
                <span>{item.label}</span>
                {item.count !== undefined && (
                  <span
                    className={cn(
                      "tabular-mono font-mono text-[10.5px]",
                      item.warn ? "text-[#FFB224]" : "text-[#666666]"
                    )}
                  >
                    {item.count}
                  </span>
                )}
                {active && (
                  <span className="absolute inset-x-0 bottom-0 h-[1.5px] bg-[#EDEDED]" />
                )}
              </button>
            );
          })}
        </nav>

        <div className="flex items-center gap-1.5">
          {lockNamespace && (
            <span data-testid="locked-namespace-pill" className="sr-only">
              {namespace || "default"}
            </span>
          )}
          <span
            data-testid="sse-status-pill"
            className="inline-flex items-center gap-1.5 px-1.5 font-mono text-[10.5px] text-[#71717A]"
          >
            <span
              className={cn(
                "h-1.5 w-1.5 rounded-full",
                sseState === "live" ? "bg-[#10B981]" : "bg-[#F5A623]"
              )}
            />
            <span>{sseState === "live" ? "Live" : "Syncing"}</span>
          </span>

          <Button
            type="button"
            variant="ghost"
            size="icon"
            data-testid="manual-refresh-btn"
            onClick={onManualRefresh}
            title="Refresh"
            className="h-7 w-7 text-[#8A8A93] hover:text-[#EDEDED]"
          >
            <RefreshCw className={cn("h-3.5 w-3.5", isRefreshing && "animate-spin")} />
          </Button>

          <Button
            type="button"
            variant="ghost"
            size="xs"
            data-testid="open-settings-btn"
            onClick={onOpenSettings}
            title="Payload Codec & Auth"
            className="h-7 gap-1 px-2 text-[#8A8A93] hover:text-[#EDEDED]"
          >
            {hasActiveSecurityOrCodec ? (
              <Lock className="h-3 w-3 text-[#10B981]" />
            ) : (
              <Settings className="h-3 w-3" />
            )}
            <span>{codecEnabled ? "Codec On" : "Codec"}</span>
          </Button>

          <Button
            type="button"
            variant="default"
            size="xs"
            data-testid="open-invoke-drawer-btn"
            onClick={onOpenInvokeDrawer}
            className="ml-0.5 h-7 px-2.5 text-[11.5px]"
          >
            <Plus className="h-3 w-3" />
            <span>Start Workflow</span>
          </Button>
        </div>
      </div>
    );
  }

  // Standalone mode (:9090/ui): Pure Neutral Vercel Geist Sidebar
  return (
    <aside
      data-testid="flux-topbar"
      className="flex flex-col border-b border-border bg-card lg:w-[228px] lg:shrink-0 lg:border-b-0 lg:border-r"
    >
      {/* Brand Row */}
      <div className="flex h-12 items-center justify-between border-b border-border px-4">
        <button
          type="button"
          data-testid="brand-home-btn"
          onClick={() => onSelectTab("executions")}
          className="flex items-center gap-2 text-left"
        >
          <FluxMark className="h-5 w-5" />
          <span className="text-[14.5px] font-semibold tracking-[-0.02em] text-foreground">
            Flux
          </span>
        </button>

        <span
          data-testid="sse-status-pill"
          className="inline-flex items-center gap-1.5 font-mono text-[11px] text-muted-foreground"
        >
          <span
            className={cn(
              "h-1.5 w-1.5 rounded-full",
              sseState === "live" ? "bg-[#17B169]" : "bg-[#F5A623]"
            )}
          />
          <span>{sseState === "live" ? "Live" : "Syncing"}</span>
        </span>
      </div>

      {/* Namespace Selector */}
      <div className="border-b border-border p-3">
        <div className="mb-1.5 px-0.5 text-[11px] font-medium text-muted-foreground">
          Namespace
        </div>
        {lockNamespace ? (
          <div
            data-testid="locked-namespace-pill"
            className="flex h-8 items-center justify-between rounded-md border border-border bg-background px-2.5 font-mono text-xs text-foreground"
          >
            <span>{namespace || "default"}</span>
          </div>
        ) : (
          <select
            id="flux-namespace-select"
            aria-label="Active namespace"
            data-testid="namespace-select"
            value={namespace}
            onChange={(e) => onChangeNamespace(e.target.value)}
            className="h-8 w-full rounded-md border border-border bg-background px-2.5 font-mono text-xs text-foreground outline-none transition-colors focus:border-zinc-600"
          >
            {uniqueNamespaces.map((ns) => (
              <option key={ns} value={ns}>
                {ns}
              </option>
            ))}
            <option value="*">* (all namespaces)</option>
          </select>
        )}
      </div>

      {/* Navigation Links */}
      <nav
        aria-label="Primary Console Views"
        className="flex flex-row gap-1 overflow-x-auto p-2 lg:flex-1 lg:flex-col lg:space-y-0.5"
      >
        {navItems.map((item) => {
          const active = activeTab === item.id;
          return (
            <button
              key={item.id}
              type="button"
              data-testid={`nav-tab-${item.id}`}
              onClick={() => onSelectTab(item.id)}
              className={cn(
                "flex h-8 shrink-0 items-center justify-between gap-2 rounded-md px-2.5 text-[13px] font-medium transition-colors lg:w-full",
                active
                  ? "bg-secondary text-foreground"
                  : "text-muted-foreground hover:bg-muted hover:text-foreground"
              )}
            >
              <span>{item.label}</span>
              {item.count !== undefined && (
                <span
                  className={cn(
                    "tabular-mono text-[11px]",
                    item.warn
                      ? "text-[#FFB224]"
                      : active
                        ? "text-muted-foreground"
                        : "text-faint"
                  )}
                >
                  {item.count}
                </span>
              )}
            </button>
          );
        })}
      </nav>

      {/* Footer Actions */}
      <div className="flex items-center justify-between gap-2 border-t border-border p-3 lg:flex-col lg:items-stretch">
        <Button
          type="button"
          variant="default"
          size="sm"
          data-testid="open-invoke-drawer-btn"
          onClick={onOpenInvokeDrawer}
          className="justify-between lg:w-full"
        >
          <span className="inline-flex items-center gap-1.5">
            <Plus className="h-3.5 w-3.5" />
            <span>Start Workflow</span>
          </span>
          <kbd className="hidden font-mono text-[10px] opacity-60 lg:inline">⌘K</kbd>
        </Button>

        <div className="flex items-center justify-between gap-1 pt-0.5">
          <Button
            type="button"
            variant="ghost"
            size="xs"
            data-testid="open-settings-btn"
            onClick={onOpenSettings}
            className="px-2 text-xs"
          >
            {hasActiveSecurityOrCodec ? (
              <Lock className="h-3.5 w-3.5 text-[#3FB950]" />
            ) : (
              <Settings className="h-3.5 w-3.5" />
            )}
            <span>{codecEnabled ? "Codec Active" : "Codec & Auth"}</span>
          </Button>

          <div className="flex items-center gap-1">
            <span className="hidden font-mono text-[10.5px] text-faint xl:inline">
              {(version || "v1.26.0").replace(/-flux$/, "")}
            </span>
            <Button
              type="button"
              variant="ghost"
              size="icon"
              data-testid="manual-refresh-btn"
              onClick={onManualRefresh}
              title="Refresh view"
              className="h-7 w-7"
            >
              <RefreshCw className={cn("h-3.5 w-3.5", isRefreshing && "animate-spin")} />
            </Button>
          </div>
        </div>
      </div>
    </aside>
  );
};
