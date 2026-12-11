import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  QueryClient,
  QueryClientProvider,
  keepPreviousData,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import type {
  CodecConfig,
  FluxConsoleAppProps,
  PrimaryTab,
  SelectedExecutionRef,
  ToastMessage,
} from "./types/ui";
import {
  FluxApiError,
  FluxUiClient,
  loadStoredApiKey,
  saveStoredApiKey,
} from "./api/client";
import { loadCodecConfig, saveCodecConfig } from "./api/codec";
import { useSseStream } from "./hooks/useSseStream";
import { TopBar } from "./components/TopBar";
import { SettingsModal } from "./components/SettingsModal";
import { InvokeWorkflowDrawer } from "./components/InvokeWorkflowDrawer";
import { ToastStack } from "./components/ToastStack";
import { Button } from "./components/ui/button";
import { ExecutionsView } from "./views/ExecutionsView";
import { RunDetailView } from "./views/RunDetailView";
import { TaskQueuesView } from "./views/TaskQueuesView";
import { SchedulesTimersView } from "./views/SchedulesTimersView";
import { ClusterStorageView } from "./views/ClusterStorageView";
import { cn } from "./lib/utils";

const EXECUTIONS_PAGE_SIZE = 250;

function parseHashRoute(
  rawHash: string,
  defaultNs: string,
  lockNamespace?: boolean
): {
  tab: PrimaryTab;
  selected: SelectedExecutionRef | null;
} {
  const raw = rawHash.replace(/^#\/?/, "");
  if (!raw) return { tab: "executions", selected: null };
  const parts = raw.split("/").map((p) => {
    try {
      return decodeURIComponent(p);
    } catch {
      return p;
    }
  });
  if (parts[0] === "task-queues") return { tab: "task-queues", selected: null };
  if (parts[0] === "schedules") return { tab: "schedules", selected: null };
  if (parts[0] === "cluster") return { tab: "cluster", selected: null };
  if (parts[0] === "executions" && parts.length >= 3) {
    const ns = lockNamespace ? defaultNs : parts[1] || defaultNs;
    const wfId = parts[2];
    const runId = parts[3] || "";
    if (wfId) {
      return {
        tab: "executions",
        selected: {
          namespace: ns,
          workflow_id: wfId,
          run_id: runId,
          initialTab: "timeline",
        },
      };
    }
  }
  return { tab: "executions", selected: null };
}

function formatQueryError(err: unknown): string | null {
  if (!err) return null;
  return err instanceof Error ? err.message : "Unexpected API error";
}

function isUnauthorizedError(err: unknown): boolean {
  return err instanceof FluxApiError && err.status === 401;
}

const FluxConsoleAppInner: React.FC<FluxConsoleAppProps> = ({
  apiBaseUrl = "/api/v1/ui",
  defaultNamespace = "default",
  lockNamespace = false,
  initialApiKey,
  embeddedMode = false,
  refreshSignal,
}) => {
  const queryClient = useQueryClient();

  const initialRoute = useMemo(
    () =>
      embeddedMode || typeof window === "undefined"
        ? { tab: "executions" as PrimaryTab, selected: null }
        : parseHashRoute(window.location.hash, defaultNamespace, lockNamespace),
    [embeddedMode, defaultNamespace, lockNamespace]
  );

  const [activeTab, setActiveTab] = useState<PrimaryTab>(initialRoute.tab);
  const [selectedExecution, setSelectedExecution] =
    useState<SelectedExecutionRef | null>(initialRoute.selected);

  const [namespace, setNamespace] = useState<string>(
    initialRoute.selected?.namespace || defaultNamespace || "default"
  );
  const [apiKey, setApiKey] = useState<string>(() =>
    embeddedMode ? initialApiKey ?? "" : initialApiKey ?? loadStoredApiKey()
  );
  const [codecConfig, setCodecConfig] = useState<CodecConfig>(() => loadCodecConfig());

  const [settingsOpen, setSettingsOpen] = useState(false);
  const [invokeDrawerOpen, setInvokeDrawerOpen] = useState(false);

  // Executions filter + pagination state
  const [statusFilter, setStatusFilter] = useState<string>("All");
  const [searchQuery, setSearchQuery] = useState<string>("");
  const [debouncedSearch, setDebouncedSearch] = useState<string>("");
  const [sqlQuery, setSqlQuery] = useState<string>("");
  const [workflowTypeFilter, setWorkflowTypeFilter] = useState<string>("");
  const [taskQueueFilter, setTaskQueueFilter] = useState<string>("");
  const [includeBranches, setIncludeBranches] = useState<boolean>(false);
  const [executionsOffset, setExecutionsOffset] = useState<number>(0);
  const [focusedTaskQueue, setFocusedTaskQueue] = useState<string | null>(null);

  const [toasts, setToasts] = useState<ToastMessage[]>([]);

  useEffect(() => {
    if (initialApiKey !== undefined) {
      setApiKey(initialApiKey);
    }
  }, [initialApiKey]);

  useEffect(() => {
    if (lockNamespace && defaultNamespace) {
      setNamespace(defaultNamespace);
    }
  }, [lockNamespace, defaultNamespace]);

  useEffect(() => {
    const t = window.setTimeout(() => {
      setDebouncedSearch(searchQuery);
    }, 140);
    return () => window.clearTimeout(t);
  }, [searchQuery]);

  // Reset pagination offset when filters or namespace change
  useEffect(() => {
    setExecutionsOffset(0);
  }, [
    namespace,
    statusFilter,
    debouncedSearch,
    sqlQuery,
    workflowTypeFilter,
    taskQueueFilter,
    includeBranches,
  ]);

  // Listen to direct URL hash / history changes (syncing namespace when navigating across namespaces)
  useEffect(() => {
    if (embeddedMode || typeof window === "undefined") return;

    const handleHashChange = () => {
      const parsed = parseHashRoute(
        window.location.hash,
        defaultNamespace || "default",
        lockNamespace
      );
      setActiveTab(parsed.tab);
      if (!lockNamespace && parsed.selected?.namespace) {
        const targetNs = parsed.selected.namespace;
        setNamespace((prev) =>
          prev === "*" || prev === targetNs ? prev : targetNs
        );
      }
      setSelectedExecution((prev) => {
        if (!parsed.selected && !prev) return prev;
        if (!parsed.selected) return null;
        if (
          prev &&
          prev.namespace === parsed.selected.namespace &&
          prev.workflow_id === parsed.selected.workflow_id &&
          prev.run_id === parsed.selected.run_id
        ) {
          return prev;
        }
        return parsed.selected;
      });
    };

    window.addEventListener("hashchange", handleHashChange);
    window.addEventListener("popstate", handleHashChange);
    return () => {
      window.removeEventListener("hashchange", handleHashChange);
      window.removeEventListener("popstate", handleHashChange);
    };
  }, [embeddedMode, defaultNamespace, lockNamespace]);

  // Sync state changes back to URL hash when standalone (`replaceState` on initial load so Back works in 1 click)
  const isInitialHashSyncRef = useRef(true);
  useEffect(() => {
    if (embeddedMode || typeof window === "undefined") return;
    let nextHash = `#/${activeTab}`;
    if (activeTab === "executions" && selectedExecution) {
      const base = `#/executions/${encodeURIComponent(
        selectedExecution.namespace
      )}/${encodeURIComponent(selectedExecution.workflow_id)}`;
      nextHash = selectedExecution.run_id
        ? `${base}/${encodeURIComponent(selectedExecution.run_id)}`
        : base;
    }
    if (window.location.hash !== nextHash) {
      if (isInitialHashSyncRef.current) {
        window.history.replaceState(null, "", nextHash);
      } else {
        window.history.pushState(null, "", nextHash);
      }
    }
    isInitialHashSyncRef.current = false;
  }, [activeTab, selectedExecution, embeddedMode]);

  const pushToast = useCallback(
    (
      kind: "success" | "error" | "info" | "warn",
      title: string,
      detail?: string
    ) => {
      const id = `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
      setToasts((prev) => [...prev.slice(-4), { id, kind, title, detail }]);
      window.setTimeout(() => {
        setToasts((prev) => prev.filter((t) => t.id !== id));
      }, 4500);
    },
    []
  );

  const dismissToast = useCallback((id: string) => {
    setToasts((prev) => prev.filter((t) => t.id !== id));
  }, []);

  const effectiveApiKey = embeddedMode ? "" : apiKey;
  const effectiveNsKey = lockNamespace ? defaultNamespace || "default" : namespace;

  const client = useMemo(
    () =>
      new FluxUiClient({
        baseUrl: apiBaseUrl,
        apiKey: effectiveApiKey,
        lockedNamespace: lockNamespace ? defaultNamespace || "default" : undefined,
      }),
    [apiBaseUrl, effectiveApiKey, lockNamespace, defaultNamespace]
  );

  const sseThrottleRef = useRef<{ lastRunMs: number; timerId: number | null }>({
    lastRunMs: 0,
    timerId: null,
  });

  const invalidateActiveQueries = useCallback(() => {
    void queryClient.invalidateQueries(
      { queryKey: ["flux-ui", apiBaseUrl], refetchType: "active" },
      { cancelRefetch: false }
    );
  }, [queryClient, apiBaseUrl]);

  const scheduleThrottledInvalidation = useCallback(() => {
    const state = sseThrottleRef.current;
    const now = Date.now();
    const elapsed = now - state.lastRunMs;
    if (elapsed >= 500 && state.timerId === null) {
      state.lastRunMs = now;
      invalidateActiveQueries();
      return;
    }
    if (state.timerId !== null) return;
    const waitMs = Math.max(50, 500 - elapsed);
    state.timerId = window.setTimeout(() => {
      state.timerId = null;
      state.lastRunMs = Date.now();
      invalidateActiveQueries();
    }, waitMs);
  }, [invalidateActiveQueries]);

  useEffect(() => {
    return () => {
      if (sseThrottleRef.current.timerId !== null) {
        window.clearTimeout(sseThrottleRef.current.timerId);
        sseThrottleRef.current.timerId = null;
      }
    };
  }, []);

  const streamUrl = useMemo(
    () => client.buildStreamUrl(namespace),
    [client, namespace]
  );
  const streamHeaders = useMemo(
    () => client.getStreamHeaders(namespace),
    [client, namespace]
  );

  const { connectionState: sseState } = useSseStream({
    streamUrl,
    headers: streamHeaders,
    enabled: true,
    onDelta: () => {
      scheduleThrottledInvalidation();
    },
  });

  const pollIntervalMs = sseState === "live" ? 4000 : 2500;

  const executionsQuery = useQuery({
    queryKey: [
      "flux-ui",
      apiBaseUrl,
      effectiveApiKey,
      effectiveNsKey,
      "executions",
      {
        statusFilter,
        workflowTypeFilter,
        taskQueueFilter,
        includeBranches,
        debouncedSearch,
        sqlQuery,
        executionsOffset,
      },
    ],
    queryFn: ({ signal }) =>
      client.listExecutions(
        {
          namespace,
          status: statusFilter,
          workflow_type: workflowTypeFilter,
          task_queue: taskQueueFilter,
          include_branches: includeBranches,
          search: debouncedSearch,
          query: sqlQuery,
          limit: EXECUTIONS_PAGE_SIZE,
          offset: executionsOffset,
        },
        signal
      ),
    placeholderData: keepPreviousData,
    refetchInterval:
      activeTab === "executions" && !selectedExecution ? pollIntervalMs : false,
  });

  const detailQuery = useQuery({
    queryKey: [
      "flux-ui",
      apiBaseUrl,
      effectiveApiKey,
      selectedExecution?.namespace ?? "",
      "execution",
      selectedExecution?.workflow_id ?? "",
      selectedExecution?.run_id ?? "",
    ],
    enabled: Boolean(selectedExecution),
    queryFn: async ({ signal }) => {
      if (!selectedExecution) {
        throw new Error("No execution selected");
      }
      const res = await client.getExecution(
        selectedExecution.namespace,
        selectedExecution.workflow_id,
        selectedExecution.run_id,
        signal
      );
      if (
        res.execution.workflow_id !== selectedExecution.workflow_id ||
        (selectedExecution.run_id &&
          res.execution.run_id !== selectedExecution.run_id)
      ) {
        throw new FluxApiError(
          `Backend returned mismatched execution (${res.execution.workflow_id} / ${res.execution.run_id}).`,
          502
        );
      }
      return res;
    },
    refetchInterval:
      activeTab === "executions" && Boolean(selectedExecution)
        ? pollIntervalMs
        : false,
  });

  const queuesQuery = useQuery({
    queryKey: [
      "flux-ui",
      apiBaseUrl,
      effectiveApiKey,
      effectiveNsKey,
      "task-queues",
    ],
    queryFn: ({ signal }) => client.getTaskQueues(namespace, signal),
    refetchInterval:
      activeTab === "task-queues" ||
      (activeTab === "executions" && Boolean(selectedExecution))
        ? pollIntervalMs
        : false,
  });

  const schedulesQuery = useQuery({
    queryKey: [
      "flux-ui",
      apiBaseUrl,
      effectiveApiKey,
      effectiveNsKey,
      "schedules",
    ],
    queryFn: ({ signal }) => client.getSchedules(namespace, signal),
    refetchInterval: activeTab === "schedules" ? pollIntervalMs : false,
  });

  const clusterQuery = useQuery({
    queryKey: ["flux-ui", apiBaseUrl, effectiveApiKey, "cluster"],
    queryFn: ({ signal }) => client.getClusterStatus(signal),
    refetchInterval: activeTab === "cluster" ? pollIntervalMs : false,
  });

  const refreshActiveView = useCallback(() => {
    invalidateActiveQueries();
  }, [invalidateActiveQueries]);

  const prevRefreshSignalRef = useRef(refreshSignal);
  useEffect(() => {
    if (prevRefreshSignalRef.current === refreshSignal) return;
    prevRefreshSignalRef.current = refreshSignal;
    refreshActiveView();
  }, [refreshSignal, refreshActiveView]);

  useEffect(() => {
    const onKeyDown = (ev: KeyboardEvent) => {
      if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "k") {
        ev.preventDefault();
        setInvokeDrawerOpen((v) => !v);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const executionsData = executionsQuery.data ?? null;
  const detailData = detailQuery.data ?? null;
  const queuesData = queuesQuery.data ?? null;
  const schedulesData = schedulesQuery.data ?? null;
  const clusterData = clusterQuery.data ?? null;

  const authRequiredBanner =
    isUnauthorizedError(executionsQuery.error) ||
    isUnauthorizedError(detailQuery.error) ||
    isUnauthorizedError(queuesQuery.error) ||
    isUnauthorizedError(schedulesQuery.error) ||
    isUnauthorizedError(clusterQuery.error);

  const runningCount = useMemo(() => {
    const counts = executionsData?.counts_by_status ?? {};
    return (counts.Running ?? 0) + (counts.ColdSleeping ?? 0);
  }, [executionsData?.counts_by_status]);

  const unhealthyQueueCount = useMemo(() => {
    const qs = queuesData?.queues ?? [];
    return qs.filter(
      (q) =>
        (q.queued_workflow_tasks > 0 && q.workflow_pollers.length === 0) ||
        (q.queued_activity_tasks > 0 && q.activity_pollers.length === 0)
    ).length;
  }, [queuesData]);

  const activeScheduleCount = useMemo(() => {
    const sc = schedulesData?.schedules ?? [];
    return sc.filter((s) => !s.paused).length;
  }, [schedulesData]);

  const isAnyRefreshing =
    executionsQuery.isFetching ||
    detailQuery.isFetching ||
    queuesQuery.isFetching ||
    schedulesQuery.isFetching ||
    clusterQuery.isFetching;

  return (
    <div
      data-testid="flux-console-app"
      className={cn(
        "flux-geist-theme bg-background font-sans text-foreground",
        embeddedMode
          ? "flex min-h-[680px] flex-col"
          : "grid min-h-screen lg:grid-cols-[224px_minmax(0,1fr)]"
      )}
    >
      <TopBar
        version={clusterData?.version || "v1.26.0"}
        activeTab={activeTab}
        onSelectTab={(tab) => {
          setActiveTab(tab);
          if (tab === "executions" && activeTab === "executions") {
            setSelectedExecution(null);
          }
        }}
        namespace={namespace}
        namespaces={executionsData?.namespaces ?? []}
        lockNamespace={lockNamespace}
        embeddedMode={embeddedMode}
        onChangeNamespace={(ns) => {
          setNamespace(ns);
          setSelectedExecution(null);
        }}
        sseState={sseState}
        isRefreshing={isAnyRefreshing}
        onManualRefresh={refreshActiveView}
        onOpenInvokeDrawer={() => setInvokeDrawerOpen(true)}
        onOpenSettings={() => setSettingsOpen(true)}
        hasActiveSecurityOrCodec={
          (!embeddedMode && Boolean(apiKey.trim())) || codecConfig.enabled
        }
        codecEnabled={codecConfig.enabled}
        runningCount={runningCount}
        totalMatchingCount={executionsData?.total_matching ?? 0}
        unhealthyQueueCount={unhealthyQueueCount}
        activeScheduleCount={activeScheduleCount}
        shardsCount={clusterData?.shards_count ?? 0}
      />

      <main className="min-w-0 flex-1 px-5 py-5 lg:px-7 lg:py-6">
        <div className="mx-auto max-w-[1440px]">
          {authRequiredBanner && (
            <div
              data-testid="auth-required-banner"
              className="mb-4 flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border bg-muted/50 px-4 py-2.5 text-xs text-foreground"
            >
              <span className="inline-flex items-center gap-2">
                <span className="h-1.5 w-1.5 rounded-full bg-[#F5A623]" />
                <span>
                  {embeddedMode
                    ? "Session expired. Refresh the page or sign in again to continue."
                    : "Authentication required. Configure a Bearer API key to continue."}
                </span>
              </span>
              {!embeddedMode && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  onClick={() => setSettingsOpen(true)}
                >
                  Configure key
                </Button>
              )}
            </div>
          )}

          {activeTab === "executions" && !selectedExecution && (
            <ExecutionsView
              data={executionsData}
              loading={executionsQuery.isLoading}
              error={formatQueryError(executionsQuery.error)}
              offset={executionsOffset}
              pageSize={EXECUTIONS_PAGE_SIZE}
              onChangeOffset={setExecutionsOffset}
              statusFilter={statusFilter}
              onChangeStatusFilter={setStatusFilter}
              searchQuery={searchQuery}
              onChangeSearchQuery={setSearchQuery}
              sqlQuery={sqlQuery}
              onApplySqlQuery={setSqlQuery}
              workflowTypeFilter={workflowTypeFilter}
              onChangeWorkflowTypeFilter={setWorkflowTypeFilter}
              taskQueueFilter={taskQueueFilter}
              onChangeTaskQueueFilter={setTaskQueueFilter}
              includeBranches={includeBranches}
              onChangeIncludeBranches={setIncludeBranches}
              client={client}
              activeNamespace={namespace}
              onSelectExecution={(ref) => {
                setSelectedExecution(ref);
                setActiveTab("executions");
              }}
              onOpenInvokeDrawer={() => setInvokeDrawerOpen(true)}
              onAfterMutation={() => {
                void queryClient.invalidateQueries(
                  { queryKey: ["flux-ui", apiBaseUrl, effectiveApiKey, effectiveNsKey, "executions"] },
                  { cancelRefetch: false }
                );
              }}
              onToast={pushToast}
            />
          )}

          {activeTab === "executions" && selectedExecution && (
            <RunDetailView
              key={`${selectedExecution.namespace}::${selectedExecution.workflow_id}::${selectedExecution.run_id}`}
              selection={selectedExecution}
              detail={detailData}
              queuesData={queuesData}
              loading={detailQuery.isLoading}
              error={formatQueryError(detailQuery.error)}
              client={client}
              codecConfig={codecConfig}
              onBackToList={() => {
                setSelectedExecution(null);
                void queryClient.invalidateQueries(
                  { queryKey: ["flux-ui", apiBaseUrl, effectiveApiKey, effectiveNsKey, "executions"] },
                  { cancelRefetch: false }
                );
              }}
              onSelectExecution={(ref) => {
                if (
                  !lockNamespace &&
                  ref.namespace &&
                  namespace !== "*" &&
                  ref.namespace !== namespace
                ) {
                  setNamespace(ref.namespace);
                }
                setSelectedExecution(ref);
              }}
              onOpenTaskQueues={(tq) => {
                setFocusedTaskQueue(tq || null);
                setActiveTab("task-queues");
              }}
              onRefreshDetail={() => {
                void detailQuery.refetch({ cancelRefetch: false });
                void queryClient.invalidateQueries(
                  { queryKey: ["flux-ui", apiBaseUrl, effectiveApiKey, effectiveNsKey, "executions"] },
                  { cancelRefetch: false }
                );
              }}
              onToast={pushToast}
            />
          )}

          {activeTab === "task-queues" && (
            <TaskQueuesView
              data={queuesData}
              loading={queuesQuery.isLoading}
              error={formatQueryError(queuesQuery.error)}
              focusedQueue={focusedTaskQueue}
              onClearFocusedQueue={() => setFocusedTaskQueue(null)}
            />
          )}

          {activeTab === "schedules" && (
            <SchedulesTimersView
              data={schedulesData}
              loading={schedulesQuery.isLoading}
              error={formatQueryError(schedulesQuery.error)}
              client={client}
              activeNamespace={namespace}
              lockNamespace={lockNamespace}
              knownWorkflowTypes={executionsData?.workflow_types ?? []}
              knownTaskQueues={executionsData?.task_queues ?? []}
              onSelectExecution={(ref) => {
                setSelectedExecution(ref);
                setActiveTab("executions");
              }}
              onRefresh={() => {
                void schedulesQuery.refetch({ cancelRefetch: false });
                void queryClient.invalidateQueries(
                  { queryKey: ["flux-ui", apiBaseUrl, effectiveApiKey, effectiveNsKey, "executions"] },
                  { cancelRefetch: false }
                );
              }}
              onToast={pushToast}
            />
          )}

          {activeTab === "cluster" && (
            <ClusterStorageView
              data={clusterData}
              loading={clusterQuery.isLoading}
              error={formatQueryError(clusterQuery.error)}
            />
          )}
        </div>
      </main>

      <InvokeWorkflowDrawer
        open={invokeDrawerOpen}
        onClose={() => setInvokeDrawerOpen(false)}
        client={client}
        defaultNamespace={namespace}
        lockNamespace={lockNamespace}
        knownWorkflowTypes={executionsData?.workflow_types ?? []}
        knownTaskQueues={executionsData?.task_queues ?? []}
        codecConfig={codecConfig}
        onStarted={(started) => {
          pushToast(
            "success",
            `Started ${started.workflow_id}`,
            `Run ${started.run_id.slice(0, 12)}`
          );
          void queryClient.invalidateQueries(
            { queryKey: ["flux-ui", apiBaseUrl] },
            { cancelRefetch: false }
          );
          if (started.openImmediately) {
            setActiveTab("executions");
            setSelectedExecution({
              namespace: started.namespace,
              workflow_id: started.workflow_id,
              run_id: started.run_id,
              initialTab: "timeline",
            });
          }
        }}
      />

      <SettingsModal
        open={settingsOpen}
        apiKey={apiKey}
        codecConfig={codecConfig}
        embeddedMode={embeddedMode}
        onClose={() => setSettingsOpen(false)}
        onSave={(nextKey, nextCodec) => {
          if (!embeddedMode) {
            setApiKey(nextKey);
            saveStoredApiKey(nextKey);
          }
          setCodecConfig(nextCodec);
          saveCodecConfig(nextCodec);
          void queryClient.invalidateQueries(
            { queryKey: ["flux-ui", apiBaseUrl] },
            { cancelRefetch: false }
          );
          pushToast(
            "success",
            "Settings saved",
            nextCodec.enabled ? `PayloadCodec: ${nextCodec.endpoint}` : undefined
          );
        }}
      />

      <ToastStack toasts={toasts} onDismiss={dismissToast} />
    </div>
  );
};

export const FluxConsoleApp: React.FC<FluxConsoleAppProps> = (props) => {
  const [queryClient] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: {
            retry: false,
            refetchOnWindowFocus: false,
            staleTime: 0,
          },
        },
      })
  );

  return (
    <QueryClientProvider client={queryClient}>
      <FluxConsoleAppInner {...props} />
    </QueryClientProvider>
  );
};

export default FluxConsoleApp;
