import React, { useEffect, useRef, useState } from "react";
import { Lock } from "lucide-react";
import type { FluxUiClient } from "../api/client";
import { encodeJsonWithCodec } from "../api/codec";
import type { CodecConfig } from "../types/ui";
import { parseLosslessJson, stringifyLosslessJson } from "../utils/format";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "./ui/sheet";
import { Button } from "./ui/button";
import { Input } from "./ui/input";
import { Textarea } from "./ui/textarea";
import { Checkbox } from "./ui/checkbox";

interface InvokeWorkflowDrawerProps {
  open: boolean;
  onClose: () => void;
  client: FluxUiClient;
  defaultNamespace: string;
  lockNamespace?: boolean;
  knownWorkflowTypes: string[];
  knownTaskQueues: string[];
  codecConfig: CodecConfig;
  onStarted: (res: {
    namespace: string;
    workflow_id: string;
    run_id: string;
    openImmediately: boolean;
  }) => void;
}

const SAMPLE_TEMPLATES: Array<{
  label: string;
  workflowType: string;
  taskQueue: string;
  input: string;
}> = [
  {
    label: "Agent task",
    workflowType: "SweAgentWorkflow",
    taskQueue: "agent-workers",
    input: JSON.stringify(
      {
        repo: "flux-systems-dev/flux",
        goal: "Optimize NVMe zero-copy CAS read path",
        max_branches: 4,
      },
      null,
      2
    ),
  },
  {
    label: "Parallel fork(N)",
    workflowType: "BestOfNEvalWorkflow",
    taskQueue: "eval-queue",
    input: JSON.stringify(
      {
        prompt: "Synthesize deterministic consensus proof",
        candidates: 8,
      },
      null,
      2
    ),
  },
  {
    label: "Empty JSON",
    workflowType: "",
    taskQueue: "",
    input: "{\n  \n}",
  },
];

export const InvokeWorkflowDrawer: React.FC<InvokeWorkflowDrawerProps> = ({
  open,
  onClose,
  client,
  defaultNamespace,
  lockNamespace = false,
  knownWorkflowTypes,
  knownTaskQueues,
  codecConfig,
  onStarted,
}) => {
  const effectiveDefaultNs =
    defaultNamespace && defaultNamespace !== "*" ? defaultNamespace : "default";

  const [namespace, setNamespace] = useState(effectiveDefaultNs);
  const [workflowType, setWorkflowType] = useState("");
  const [taskQueue, setTaskQueue] = useState("default");
  const [workflowId, setWorkflowId] = useState("");
  const [inputJson, setInputJson] = useState('{\n  "hello": "flux"\n}');
  const [useArgsArray, setUseArgsArray] = useState(false);
  const [memoJson, setMemoJson] = useState("");
  const [searchAttrsJson, setSearchAttrsJson] = useState("");
  const [executionTimeoutSecs, setExecutionTimeoutSecs] = useState("");
  const [openImmediately, setOpenImmediately] = useState(true);
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const wasOpenRef = useRef(false);

  useEffect(() => {
    if (defaultNamespace && defaultNamespace !== "*") {
      setNamespace(defaultNamespace);
    }
  }, [defaultNamespace]);

  useEffect(() => {
    if (open && !wasOpenRef.current) {
      setErrorMsg(null);
      setWorkflowType((prev) =>
        !prev && knownWorkflowTypes.length > 0 ? knownWorkflowTypes[0] : prev
      );
      setTaskQueue((prev) =>
        (!prev || prev === "default") && knownTaskQueues.length > 0
          ? knownTaskQueues[0]
          : prev || "default"
      );
    }
    wasOpenRef.current = open;
  }, [open, knownWorkflowTypes, knownTaskQueues]);

  const parseJsonMap = <T,>(raw: string, fieldName: string): Record<string, T> | undefined => {
    const trimmed = raw.trim();
    if (!trimmed) return undefined;
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch (err) {
      throw new Error(
        `${fieldName} is not valid JSON: ${err instanceof Error ? err.message : "syntax error"}`
      );
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      throw new Error(`${fieldName} must be a JSON object`);
    }
    return parsed as Record<string, T>;
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setErrorMsg(null);

    if (!workflowType.trim()) {
      setErrorMsg("Workflow Type is required.");
      return;
    }
    if (!taskQueue.trim()) {
      setErrorMsg("Task Queue is required.");
      return;
    }

    const trimmedInput = inputJson.trim();
    if (trimmedInput) {
      try {
        parseLosslessJson(trimmedInput);
      } catch (err) {
        setErrorMsg(
          `Input JSON syntax error: ${err instanceof Error ? err.message : "invalid JSON"}`
        );
        return;
      }
    }

    let memoObj: Record<string, string> | undefined;
    let saObj: Record<string, unknown> | undefined;
    try {
      const rawMemo = parseJsonMap<unknown>(memoJson, "Memo JSON");
      if (rawMemo) {
        memoObj = {};
        for (const [k, v] of Object.entries(rawMemo)) {
          memoObj[k] = typeof v === "string" ? v : JSON.stringify(v);
        }
      }
      saObj = parseJsonMap<unknown>(searchAttrsJson, "Search Attributes JSON");
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Invalid metadata JSON");
      return;
    }

    let timeoutMs: number | undefined;
    if (executionTimeoutSecs.trim()) {
      const n = Number(executionTimeoutSecs.trim());
      if (Number.isNaN(n) || n <= 0) {
        setErrorMsg("Execution timeout must be a positive number of seconds.");
        return;
      }
      timeoutMs = Math.round(n * 1000);
    }

    setSubmitting(true);
    try {
      const useCodec =
        codecConfig.enabled &&
        codecConfig.encodeOutbound &&
        Boolean(codecConfig.endpoint.trim()) &&
        Boolean(trimmedInput);

      const encodedPayloads = useCodec
        ? await encodeJsonWithCodec(trimmedInput, codecConfig, useArgsArray)
        : undefined;

      const targetNs = lockNamespace ? effectiveDefaultNs : namespace.trim() || "default";

      const res = await client.startWorkflow({
        namespace: targetNs,
        workflow_type: workflowType.trim(),
        task_queue: taskQueue.trim(),
        workflow_id: workflowId.trim() || undefined,
        input_json: useCodec ? undefined : trimmedInput || undefined,
        use_args_array: useArgsArray,
        encoded_payloads: encodedPayloads,
        memo: memoObj,
        search_attributes: saObj,
        workflow_execution_timeout_ms: timeoutMs,
      });

      onStarted({
        namespace: res.namespace || targetNs,
        workflow_id: res.workflow_id,
        run_id: res.run_id,
        openImmediately,
      });
      onClose();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to start workflow");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Sheet open={open} onOpenChange={(next) => !next && onClose()}>
      <SheetContent data-testid="invoke-workflow-drawer">
        <SheetHeader>
          <SheetTitle>Start Workflow</SheetTitle>
          <SheetDescription>Start a new workflow execution.</SheetDescription>
        </SheetHeader>

        <form onSubmit={handleSubmit} className="flex-1 space-y-4 overflow-y-auto p-5">
          <div className="flex flex-wrap items-center gap-1.5">
            {SAMPLE_TEMPLATES.map((tpl) => (
              <Button
                key={tpl.label}
                type="button"
                variant="outline"
                size="xs"
                onClick={() => {
                  if (tpl.workflowType) setWorkflowType(tpl.workflowType);
                  if (tpl.taskQueue) setTaskQueue(tpl.taskQueue);
                  setInputJson(tpl.input);
                }}
              >
                {tpl.label}
              </Button>
            ))}
          </div>

          {codecConfig.enabled && codecConfig.encodeOutbound && (
            <div className="flex items-center gap-2 rounded-md border border-[#17B169]/30 bg-[#17B169]/10 px-3 py-2 text-xs text-[#3FB950]">
              <Lock className="h-3.5 w-3.5 shrink-0" />
              <span>
                Outbound E2EE active via <code className="font-mono">{codecConfig.endpoint}</code>
              </span>
            </div>
          )}

          {errorMsg && (
            <div
              data-testid="invoke-error-banner"
              className="rounded-md border border-[#E5484D]/35 bg-[#E5484D]/15 px-3 py-2 font-mono text-xs text-[#FF6166]"
            >
              {errorMsg}
            </div>
          )}

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="space-y-1">
              <label className="block text-xs font-medium text-foreground">Namespace</label>
              <Input
                type="text"
                data-testid="invoke-namespace-input"
                disabled={lockNamespace}
                value={lockNamespace ? effectiveDefaultNs : namespace}
                onChange={(e) => setNamespace(e.target.value)}
                className="font-mono"
              />
            </div>
            <div className="space-y-1">
              <label className="block text-xs font-medium text-foreground">
                Workflow ID <span className="text-faint">(optional)</span>
              </label>
              <Input
                type="text"
                data-testid="invoke-workflow-id-input"
                value={workflowId}
                onChange={(e) => setWorkflowId(e.target.value)}
                placeholder="Auto-generated UUID"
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
                list="known-workflow-types-list"
                data-testid="invoke-workflow-type-input"
                value={workflowType}
                onChange={(e) => setWorkflowType(e.target.value)}
                placeholder="SweAgentWorkflow"
                className="font-mono"
              />
              <datalist id="known-workflow-types-list">
                {knownWorkflowTypes.map((wt) => (
                  <option key={wt} value={wt} />
                ))}
              </datalist>
            </div>
            <div className="space-y-1">
              <label className="block text-xs font-medium text-foreground">Task Queue</label>
              <Input
                type="text"
                list="known-task-queues-list"
                data-testid="invoke-task-queue-input"
                value={taskQueue}
                onChange={(e) => setTaskQueue(e.target.value)}
                placeholder="default"
                className="font-mono"
              />
              <datalist id="known-task-queues-list">
                {knownTaskQueues.map((tq) => (
                  <option key={tq} value={tq} />
                ))}
              </datalist>
            </div>
          </div>

          <div className="space-y-1.5">
            <div className="flex items-center justify-between">
              <label className="text-xs font-medium text-foreground">Input JSON</label>
              <button
                type="button"
                onClick={() => {
                  try {
                    const parsed = parseLosslessJson(inputJson);
                    setInputJson(stringifyLosslessJson(parsed, 2));
                    setErrorMsg(null);
                  } catch (err) {
                    setErrorMsg(
                      `Invalid JSON: ${err instanceof Error ? err.message : ""}`
                    );
                  }
                }}
                className="font-mono text-[11px] text-muted-foreground hover:text-foreground"
              >
                Format
              </button>
            </div>
            <Textarea
              rows={8}
              data-testid="invoke-input-json"
              value={inputJson}
              onChange={(e) => setInputJson(e.target.value)}
              placeholder='{"key": "value"}'
              className="font-mono leading-relaxed"
            />
            <label className="inline-flex cursor-pointer items-center gap-2 pt-0.5 text-xs text-muted-foreground">
              <Checkbox
                checked={useArgsArray}
                onCheckedChange={(c) => setUseArgsArray(c === true)}
              />
              <span>Unpack top-level array into positional arguments</span>
            </label>
          </div>

          <div className="rounded-md border border-border">
            <button
              type="button"
              data-testid="invoke-toggle-advanced-btn"
              onClick={() => setShowAdvanced((v) => !v)}
              className="flex w-full items-center justify-between px-3 py-2 text-left text-xs font-medium text-muted-foreground hover:text-foreground"
            >
              <span>Memo, Search Attributes & Timeout</span>
              <span className="font-mono text-[11px]">{showAdvanced ? "−" : "+"}</span>
            </button>

            {showAdvanced && (
              <div className="space-y-3 border-t border-border p-3">
                <div className="space-y-1">
                  <label className="block text-[11px] text-muted-foreground">
                    Workflow Execution Timeout (seconds)
                  </label>
                  <Input
                    type="number"
                    min="1"
                    data-testid="invoke-timeout-input"
                    value={executionTimeoutSecs}
                    onChange={(e) => setExecutionTimeoutSecs(e.target.value)}
                    placeholder="Optional, e.g. 3600"
                    className="font-mono"
                  />
                </div>
                <div className="space-y-1">
                  <label className="block text-[11px] text-muted-foreground">Memo JSON</label>
                  <Textarea
                    rows={2}
                    data-testid="invoke-memo-input"
                    value={memoJson}
                    onChange={(e) => setMemoJson(e.target.value)}
                    placeholder='{"initiator": "console"}'
                    className="min-h-[56px] font-mono"
                  />
                </div>
                <div className="space-y-1">
                  <label className="block text-[11px] text-muted-foreground">
                    Search Attributes JSON
                  </label>
                  <Textarea
                    rows={2}
                    data-testid="invoke-search-attrs-input"
                    value={searchAttrsJson}
                    onChange={(e) => setSearchAttrsJson(e.target.value)}
                    placeholder='{"CustomerTier": "pro"}'
                    className="min-h-[56px] font-mono"
                  />
                </div>
              </div>
            )}
          </div>

          <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
            <Checkbox
              data-testid="invoke-open-detail-checkbox"
              checked={openImmediately}
              onCheckedChange={(c) => setOpenImmediately(c === true)}
            />
            <span>Open workflow execution immediately</span>
          </label>
        </form>

        <SheetFooter>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            data-testid="close-invoke-drawer-btn"
            onClick={onClose}
          >
            Cancel
          </Button>
          <Button
            type="button"
            variant="default"
            size="sm"
            data-testid="submit-invoke-workflow-btn"
            disabled={submitting}
            onClick={handleSubmit}
          >
            {submitting ? "Starting..." : "Start Workflow"}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
};
