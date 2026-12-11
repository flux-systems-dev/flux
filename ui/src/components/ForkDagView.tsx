import React, { useEffect, useMemo, useState } from "react";
import type { DagBranchNode, DagStepItem, ForkDagResponse } from "../types/api";
import type { SelectedExecutionRef } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import { formatBytes, formatDurationMs, isRunningStatus, shortId } from "../utils/format";
import { ExecutionStatusBadge } from "./StatusBadges";
import { Card } from "./ui/card";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { Checkbox } from "./ui/checkbox";
import { cn } from "../lib/utils";

interface ForkDagViewProps {
  dag: ForkDagResponse | null;
  loading: boolean;
  error: string | null;
  currentRunId: string;
  client: FluxUiClient;
  onSelectExecution: (ref: SelectedExecutionRef) => void;
  onOpenForkModalForTarget: (target: { workflow_id: string; run_id: string }) => void;
  onRefreshDag: () => void;
  onToast: (kind: "success" | "error" | "info" | "warn", title: string, detail?: string) => void;
}

function getBranchUniqueKey(branch: DagBranchNode): string {
  return branch.run_id || `${branch.workflow_id}::${branch.branch_id}`;
}

export const ForkDagView: React.FC<ForkDagViewProps> = ({
  dag,
  loading,
  error,
  currentRunId,
  client,
  onSelectExecution,
  onOpenForkModalForTarget,
  onRefreshDag,
  onToast,
}) => {
  const branches = dag?.branches ?? [];
  const [branchAKey, setBranchAKey] = useState<string>("");
  const [branchBKey, setBranchBKey] = useState<string>("");
  const [showTrunkInDiff, setShowTrunkInDiff] = useState<boolean>(false);
  const [pruningKey, setPruningKey] = useState<string | null>(null);

  const duplicateBranchIds = useMemo(() => {
    const counts = new Map<number, number>();
    for (const b of branches) {
      counts.set(b.branch_id, (counts.get(b.branch_id) || 0) + 1);
    }
    const dups = new Set<number>();
    for (const [bid, cnt] of counts.entries()) {
      if (cnt > 1) dups.add(bid);
    }
    return dups;
  }, [branches]);

  useEffect(() => {
    if (branches.length === 0) return;
    const hasA = branches.some((b) => getBranchUniqueKey(b) === branchAKey);
    const hasB = branches.some((b) => getBranchUniqueKey(b) === branchBKey);
    if (!hasA || !hasB || (branchAKey === branchBKey && branches.length > 1)) {
      const winner = branches.find((b) => b.is_winner);
      const first = winner ?? branches[0];
      const firstKey = getBranchUniqueKey(first);
      const second =
        branches.find((b) => getBranchUniqueKey(b) !== firstKey) ?? branches[0];
      setBranchAKey(firstKey);
      setBranchBKey(getBranchUniqueKey(second));
    }
  }, [branches, branchAKey, branchBKey]);

  const branchA: DagBranchNode | undefined = useMemo(
    () => branches.find((b) => getBranchUniqueKey(b) === branchAKey) ?? branches[0],
    [branches, branchAKey]
  );

  const branchB: DagBranchNode | undefined = useMemo(
    () =>
      branches.find((b) => getBranchUniqueKey(b) === branchBKey) ??
      branches[1] ??
      branches[0],
    [branches, branchBKey]
  );

  const { alignedDiffRows, commonPrefixMaxSeq } = useMemo(() => {
    if (!branchA || !branchB) {
      return { alignedDiffRows: [], commonPrefixMaxSeq: dag?.fork_point_step ?? 0 };
    }
    const sortedA = [...branchA.steps].sort((a, b) => a.step_seq - b.step_seq);
    const sortedB = [...branchB.steps].sort((a, b) => a.step_seq - b.step_seq);

    let prefixLen = 0;
    const minLen = Math.min(sortedA.length, sortedB.length);
    while (prefixLen < minLen) {
      const sa = sortedA[prefixLen];
      const sb = sortedB[prefixLen];
      const sameSeq = sa.step_seq === sb.step_seq;
      const sameStepContent =
        sa.cas_blake3 || sb.cas_blake3
          ? sa.cas_blake3 === sb.cas_blake3 &&
            sa.kind === sb.kind &&
            sa.label === sb.label
          : sa.kind === sb.kind &&
            sa.label === sb.label &&
            sa.status === sb.status &&
            (sa.payload_preview || "") === (sb.payload_preview || "");
      if (sameSeq && sameStepContent) {
        prefixLen += 1;
      } else {
        break;
      }
    }

    const lcpMaxSeq = prefixLen > 0 ? sortedA[prefixLen - 1].step_seq : 0;
    const stepsA = showTrunkInDiff
      ? sortedA
      : sortedA.filter((s) => s.step_seq > lcpMaxSeq);
    const stepsB = showTrunkInDiff
      ? sortedB
      : sortedB.filter((s) => s.step_seq > lcpMaxSeq);

    const mapA = new Map<number, DagStepItem>();
    const mapB = new Map<number, DagStepItem>();
    const allSeqs = new Set<number>();

    stepsA.forEach((s) => {
      mapA.set(s.step_seq, s);
      allSeqs.add(s.step_seq);
    });
    stepsB.forEach((s) => {
      mapB.set(s.step_seq, s);
      allSeqs.add(s.step_seq);
    });

    const rows = Array.from(allSeqs)
      .sort((a, b) => a - b)
      .map((seq) => {
        const left = mapA.get(seq) ?? null;
        const right = mapB.get(seq) ?? null;
        const sameLabel = left?.label === right?.label && left?.kind === right?.kind;
        const sameStatus = left?.status === right?.status;
        const samePayload =
          (left?.cas_blake3 && left.cas_blake3 === right?.cas_blake3) ||
          (!left?.cas_blake3 &&
            !right?.cas_blake3 &&
            (left?.payload_preview || "") === (right?.payload_preview || ""));
        const isDifferent = !left || !right || !sameLabel || !sameStatus || !samePayload;
        return { seq, left, right, isDifferent };
      });

    return { alignedDiffRows: rows, commonPrefixMaxSeq: lcpMaxSeq };
  }, [branchA, branchB, dag?.fork_point_step, showTrunkInDiff]);

  const handlePruneBranch = async (branch: DagBranchNode) => {
    if (!dag) return;
    const uniqueKey = getBranchUniqueKey(branch);
    setPruningKey(uniqueKey);
    try {
      await client.pruneWorkflow({
        namespace: dag.namespace,
        workflow_id: branch.workflow_id,
        run_id: branch.run_id,
        branch_id: branch.branch_id,
        reason: "Pruned from Fork DAG",
      });
      onToast("success", `Pruned ${branch.label}`);
      onRefreshDag();
    } catch (err) {
      onToast(
        "error",
        `Failed to prune ${branch.label}`,
        err instanceof Error ? err.message : "Prune failed"
      );
    } finally {
      setPruningKey((cur) => (cur === uniqueKey ? null : cur));
    }
  };

  if (loading && !dag) {
    return (
      <Card className="p-10 text-center font-mono text-xs text-muted-foreground">
        Loading Fork Merkle-DAG...
      </Card>
    );
  }

  if (error && !dag) {
    return (
      <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-4 text-xs text-[#FF6166]">
        {error}
      </div>
    );
  }

  if (!dag) return null;

  return (
    <div data-testid="fork-dag-view" className="space-y-4">
      {/* Clean Inline Summary Bar */}
      <Card
        data-testid="cas-zero-copy-savings-card"
        className="flex flex-wrap items-center justify-between gap-3 px-4 py-2.5"
      >
        <div className="tabular-mono flex flex-wrap items-center gap-x-2.5 gap-y-1 text-xs text-muted-foreground">
          <span>
            Shared trunk:{" "}
            <strong className="font-medium text-foreground">
              {dag.trunk_steps.length} steps
            </strong>
          </span>
          <span>·</span>
          <span>
            <strong className="font-medium text-foreground">{dag.total_branches}</strong>{" "}
            {dag.total_branches === 1 ? "branch" : "branches"}
          </span>
          {dag.pruned_count > 0 && (
            <>
              <span>·</span>
              <span>{dag.pruned_count} pruned</span>
            </>
          )}
          <span>·</span>
          <span>
            <strong className="font-medium text-[#C084FC]">
              {formatBytes(dag.cas_dedup.zero_copy_saved_bytes)}
            </strong>{" "}
            saved via BLAKE3 zero-copy CAS ({formatBytes(dag.cas_dedup.physical_bytes)} on
            disk vs {formatBytes(dag.cas_dedup.logical_referenced_bytes)} referenced)
          </span>
        </div>

        <Button
          type="button"
          variant="blue"
          size="xs"
          data-testid="dag-fork-root-btn"
          onClick={() => {
            const currentBranch = branches.find((b) => b.run_id === currentRunId);
            onOpenForkModalForTarget({
              workflow_id: currentBranch?.workflow_id || dag.root_workflow_id,
              run_id: currentRunId || dag.root_run_id,
            });
          }}
        >
          Fork from here
        </Button>
      </Card>

      {/* Trunk + Branches Grid */}
      <div className="grid grid-cols-1 items-start gap-4 xl:grid-cols-12">
        {/* Shared Trunk Card */}
        <Card className="p-4 xl:col-span-4">
          <div className="flex items-center justify-between border-b border-border pb-2.5">
            <div>
              <div className="text-xs font-medium text-foreground">Shared CoW Trunk</div>
              <div className="tabular-mono text-[11px] text-muted-foreground">
                Fork point at step #{dag.fork_point_step}
              </div>
            </div>
            <Badge variant="purple">0-Copy CoW</Badge>
          </div>

          {dag.trunk_steps.length === 0 ? (
            <div className="pt-3 font-mono text-xs text-faint">
              Forked at initial entry point.
            </div>
          ) : (
            <div className="mt-3 max-h-72 space-y-1.5 overflow-y-auto">
              {dag.trunk_steps.map((st) => (
                <div
                  key={st.step_seq}
                  className="flex items-center justify-between gap-2 rounded-md border border-border bg-background px-2.5 py-1.5 font-mono text-xs"
                >
                  <span className="truncate text-foreground">
                    <span className="text-faint">#{st.step_seq} </span>
                    {st.label}
                  </span>
                  <span className="tabular-mono shrink-0 text-[11px] text-muted-foreground">
                    {formatDurationMs(st.duration_ms)}
                  </span>
                </div>
              ))}
            </div>
          )}
        </Card>

        {/* Branch Nodes */}
        <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:col-span-8">
          {branches.map((br) => {
            const brKey = getBranchUniqueKey(br);
            const isCurrent = br.run_id === currentRunId;
            const running = isRunningStatus(br.status) && !br.is_pruned;
            const failed =
              br.status.toLowerCase() === "failed" ||
              br.status.toLowerCase() === "terminated" ||
              br.status.toLowerCase() === "timedout";
            const isSelectedA = branchA ? getBranchUniqueKey(branchA) === brKey : false;
            const isSelectedB = branchB ? getBranchUniqueKey(branchB) === brKey : false;
            const isPruningThis = pruningKey === brKey;

            let borderCls = "border-border";
            if (br.is_winner) borderCls = "border-[#17B169]/60";
            else if (br.is_pruned) borderCls = "border-zinc-800 opacity-65";
            else if (running) borderCls = "border-[#0070F3]/55";
            else if (failed) borderCls = "border-[#E5484D]/50";

            return (
              <Card
                key={brKey}
                data-testid={`dag-branch-card-${br.branch_id}`}
                className={cn(
                  "p-4 transition-colors",
                  borderCls,
                  isCurrent && "ring-1 ring-zinc-500"
                )}
              >
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="font-mono text-xs font-semibold text-foreground">
                        {br.label || (br.branch_id === 0 ? "trunk" : `#branch-${br.branch_id}`)}
                      </span>
                      {br.is_winner && (
                        <Badge variant="green" data-testid={`winner-badge-${br.branch_id}`}>
                          Winner
                        </Badge>
                      )}
                      {br.is_pruned && (
                        <Badge variant="neutral" data-testid={`pruned-badge-${br.branch_id}`}>
                          Pruned · halted early
                        </Badge>
                      )}
                    </div>
                    <div className="tabular-mono mt-0.5 text-[11px] text-faint">
                      {br.workflow_id} · {shortId(br.run_id, 8, 4)}
                    </div>
                    {br.branch_id > 0 && (
                      <div
                        data-testid={`branch-lineage-${br.branch_id}`}
                        className="tabular-mono mt-0.5 font-mono text-[11px] text-[#A78BFA]"
                      >
                        from{" "}
                        {(br.parent_branch_id ?? 0) > 0
                          ? `Branch #${br.parent_branch_id}`
                          : "Trunk #0"}{" "}
                        · step {br.fork_step}
                      </div>
                    )}
                  </div>

                  <ExecutionStatusBadge status={br.is_pruned ? "Pruned" : br.status} />
                </div>

                <div className="tabular-mono mt-2.5 flex items-center gap-2 text-xs text-muted-foreground">
                  <span>{br.step_count} steps</span>
                  <span>·</span>
                  <span>+{br.diverged_steps_count} diverged</span>
                  <span>·</span>
                  <span>{formatDurationMs(br.duration_ms)}</span>
                </div>

                {(br.output_preview || br.error_preview) && (
                  <div
                    className={cn(
                      "mt-2.5 truncate rounded border px-2.5 py-1.5 font-mono text-[11px]",
                      br.error_preview
                        ? "border-[#E5484D]/30 bg-[#E5484D]/10 text-[#FF6166]"
                        : "border-border bg-background text-muted-foreground"
                    )}
                    title={br.error_preview || br.output_preview}
                  >
                    {br.error_preview || br.output_preview}
                  </div>
                )}

                <div className="mt-3 flex flex-wrap items-center justify-between gap-1.5 border-t border-border pt-2.5">
                  <div className="flex items-center gap-1">
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      data-testid={`inspect-branch-btn-${br.branch_id}`}
                      onClick={() =>
                        onSelectExecution({
                          namespace: dag.namespace,
                          workflow_id: br.workflow_id,
                          run_id: br.run_id,
                          initialTab: "timeline",
                        })
                      }
                      className="h-6 px-2"
                    >
                      Inspect
                    </Button>

                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      data-testid={`fork-from-branch-btn-${br.branch_id}`}
                      onClick={() =>
                        onOpenForkModalForTarget({
                          workflow_id: br.workflow_id,
                          run_id: br.run_id,
                        })
                      }
                      className="h-6 px-2"
                    >
                      Fork
                    </Button>

                    {running && !br.is_pruned && (
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        data-testid={`prune-branch-btn-${br.branch_id}`}
                        disabled={isPruningThis}
                        onClick={() => handlePruneBranch(br)}
                        className="h-6 px-2 text-[#FFB224] hover:text-[#FFB224]"
                      >
                        {isPruningThis ? "Pruning..." : "Prune"}
                      </Button>
                    )}
                  </div>

                  {branches.length > 1 && (
                    <div className="flex items-center gap-1">
                      <Button
                        type="button"
                        variant={isSelectedA ? "secondary" : "ghost"}
                        size="xs"
                        onClick={() => setBranchAKey(brKey)}
                        className="h-6 px-2 font-mono text-[10.5px]"
                      >
                        Diff A
                      </Button>
                      <Button
                        type="button"
                        variant={isSelectedB ? "secondary" : "ghost"}
                        size="xs"
                        onClick={() => setBranchBKey(brKey)}
                        className="h-6 px-2 font-mono text-[10.5px]"
                      >
                        Diff B
                      </Button>
                    </div>
                  )}
                </div>
              </Card>
            );
          })}
        </div>
      </div>

      {/* Side-by-Side 2-Branch Diff */}
      {branches.length >= 2 && branchA && branchB && (
        <Card data-testid="branch-diff-viewer" className="overflow-hidden">
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-border px-4 py-3">
            <span className="text-xs font-medium text-foreground">
              Side-by-Side Branch Diff
            </span>

            <div className="flex flex-wrap items-center gap-2.5">
              <div className="flex items-center gap-1.5">
                <span className="font-mono text-xs text-[#52A8FF]">Branch A</span>
                <select
                  data-testid="diff-select-branch-a"
                  value={getBranchUniqueKey(branchA)}
                  onChange={(e) => setBranchAKey(e.target.value)}
                  className="h-7 rounded-md border border-border bg-background px-2 font-mono text-xs text-foreground outline-none"
                >
                  {branches.map((b) => {
                    const bKey = getBranchUniqueKey(b);
                    const suffix = duplicateBranchIds.has(b.branch_id)
                      ? ` · ${shortId(b.run_id, 6, 4)}`
                      : "";
                    return (
                      <option key={bKey} value={bKey}>
                        {b.label}
                        {suffix} ({b.status})
                      </option>
                    );
                  })}
                </select>
              </div>

              <span className="font-mono text-xs text-faint">vs</span>

              <div className="flex items-center gap-1.5">
                <span className="font-mono text-xs text-[#C084FC]">Branch B</span>
                <select
                  data-testid="diff-select-branch-b"
                  value={getBranchUniqueKey(branchB)}
                  onChange={(e) => setBranchBKey(e.target.value)}
                  className="h-7 rounded-md border border-border bg-background px-2 font-mono text-xs text-foreground outline-none"
                >
                  {branches.map((b) => {
                    const bKey = getBranchUniqueKey(b);
                    const suffix = duplicateBranchIds.has(b.branch_id)
                      ? ` · ${shortId(b.run_id, 6, 4)}`
                      : "";
                    return (
                      <option key={bKey} value={bKey}>
                        {b.label}
                        {suffix} ({b.status})
                      </option>
                    );
                  })}
                </select>
              </div>

              <label className="inline-flex cursor-pointer items-center gap-1.5 pl-1 text-xs text-muted-foreground">
                <Checkbox
                  checked={showTrunkInDiff}
                  onCheckedChange={(c) => setShowTrunkInDiff(c === true)}
                />
                <span>Include trunk</span>
              </label>
            </div>
          </div>

          {alignedDiffRows.length === 0 ? (
            <div className="p-6 text-center font-mono text-xs text-faint">
              No diverged steps past step #{commonPrefixMaxSeq}.
            </div>
          ) : (
            <div className="divide-y divide-border">
              {alignedDiffRows.map((row) => (
                <div
                  key={row.seq}
                  className={cn(
                    "grid grid-cols-1 md:grid-cols-12",
                    row.isDifferent && "bg-[#F5A623]/[0.04]"
                  )}
                >
                  <div className="flex items-center justify-between border-b border-border bg-background/50 px-3.5 py-2.5 font-mono text-xs md:col-span-2 md:flex-col md:items-start md:justify-center md:border-r md:border-b-0">
                    <span className="text-foreground">Step #{row.seq}</span>
                    {row.isDifferent ? (
                      <Badge variant="amber" className="mt-1 px-1.5 py-0 text-[10px]">
                        Diff
                      </Badge>
                    ) : (
                      <span className="mt-0.5 text-[10.5px] text-faint">Same</span>
                    )}
                  </div>

                  <div className="border-b border-border p-3 md:col-span-5 md:border-r md:border-b-0">
                    {row.left ? (
                      <div className="space-y-1">
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-mono text-xs font-medium text-foreground">
                            {row.left.label}
                          </span>
                          <div className="flex items-center gap-1.5">
                            <span className="tabular-mono font-mono text-[11px] text-muted-foreground">
                              {formatDurationMs(row.left.duration_ms)}
                            </span>
                            <ExecutionStatusBadge status={row.left.status} />
                          </div>
                        </div>
                        {row.left.payload_preview && (
                          <pre className="tabular-mono max-h-24 overflow-auto whitespace-pre-wrap break-words rounded border border-border bg-background p-2 text-[11px] text-muted-foreground">
                            {row.left.payload_preview}
                          </pre>
                        )}
                      </div>
                    ) : (
                      <span className="font-mono text-xs text-faint">Not executed</span>
                    )}
                  </div>

                  <div className="p-3 md:col-span-5">
                    {row.right ? (
                      <div className="space-y-1">
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-mono text-xs font-medium text-foreground">
                            {row.right.label}
                          </span>
                          <div className="flex items-center gap-1.5">
                            <span className="tabular-mono font-mono text-[11px] text-muted-foreground">
                              {formatDurationMs(row.right.duration_ms)}
                            </span>
                            <ExecutionStatusBadge status={row.right.status} />
                          </div>
                        </div>
                        {row.right.payload_preview && (
                          <pre className="tabular-mono max-h-24 overflow-auto whitespace-pre-wrap break-words rounded border border-border bg-background p-2 text-[11px] text-muted-foreground">
                            {row.right.payload_preview}
                          </pre>
                        )}
                      </div>
                    ) : (
                      <span className="font-mono text-xs text-faint">Not executed</span>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </Card>
      )}
    </div>
  );
};
