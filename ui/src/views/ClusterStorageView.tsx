import React, { useMemo } from "react";
import { Shield } from "lucide-react";
import type { ClusterStatusResponse } from "../types/api";
import { formatBytes } from "../utils/format";
import { Card } from "../components/ui/card";
import { Badge } from "../components/ui/badge";

interface ClusterStorageViewProps {
  data: ClusterStatusResponse | null;
  loading: boolean;
  error: string | null;
}

function GeistMeterBar({
  label,
  used,
  capacity,
  barColorClass = "bg-[#3291FF]",
}: {
  label: string;
  used: number;
  capacity: number;
  barColorClass?: string;
}) {
  const pct = capacity > 0 ? Math.min(100, Math.max(0, (used / capacity) * 100)) : 0;
  return (
    <div className="space-y-1.5">
      <div className="tabular-mono flex items-center justify-between text-xs">
        <span className="text-muted-foreground">{label}</span>
        <span className="font-mono text-foreground">
          {used.toLocaleString()} / {capacity.toLocaleString()}
        </span>
      </div>
      <div className="h-1 w-full overflow-hidden rounded-full bg-muted">
        <div
          style={{ width: `${pct}%` }}
          className={`h-full transition-all ${barColorClass}`}
        />
      </div>
    </div>
  );
}

export const ClusterStorageView: React.FC<ClusterStorageViewProps> = ({
  data,
  loading,
  error,
}) => {
  const shards = data?.shards ?? [];

  const totals = useMemo(() => {
    let hotUsed = 0;
    let hotCap = 0;
    let coldSleeping = 0;
    let casBlobs = 0;
    let casDedupHits = 0;
    let casBytesWritten = 0;
    let casWraps = 0;
    let metaBytes = 0;

    for (const s of shards) {
      hotUsed += s.hot_executions;
      hotCap += s.hot_executions_capacity;
      coldSleeping += s.cold_sleeping_executions;
      casBlobs += s.cas_unique_blobs;
      casDedupHits += s.cas_dedup_hits;
      casBytesWritten += s.cas_bytes_written;
      casWraps += s.cas_wraps_total;
      metaBytes += s.meta_journal_bytes;
    }

    return {
      hotUsed,
      hotCap,
      coldSleeping,
      casBlobs,
      casDedupHits,
      casBytesWritten,
      casWraps,
      metaBytes,
    };
  }, [shards]);

  if (loading && !data) {
    return (
      <Card className="p-12 text-center font-mono text-xs text-muted-foreground">
        Loading cluster status...
      </Card>
    );
  }

  if (error && !data) {
    return (
      <div className="rounded-lg border border-[#E5484D]/35 bg-[#E5484D]/15 p-4 text-xs text-[#FF6166]">
        {error}
      </div>
    );
  }

  if (!data) return null;

  const isTenantScoped =
    Boolean(data.tenant_scoped) ||
    (shards.length > 0 &&
      shards.every(
        (s) =>
          s.wal_next_lsn === 0 &&
          s.quorum_committed_lsn === 0 &&
          s.dag_live_chunks === 0 &&
          s.cas_bytes_written === 0 &&
          s.meta_journal_bytes === 0 &&
          !s.leader_addr
      ) &&
      (data.visibility_indexed_runs > 0 ||
        totals.hotUsed > 0 ||
        totals.coldSleeping > 0 ||
        shards.some((s) => s.dag_live_steps > 0 || s.meta_roots > 0)));

  return (
    <div data-testid="cluster-storage-view" className="mx-auto max-w-[1180px] space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-xs text-muted-foreground">
          Bare-metal VSR consensus shards &amp; BLAKE3 CAS storage
        </span>
        <div className="flex items-center gap-2">
          {isTenantScoped && (
            <Badge variant="blue" data-testid="isolated-tenant-badge">
              Isolated Tenant View
            </Badge>
          )}
          <span className="tabular-mono font-mono text-xs text-muted-foreground">
            {data.version}
          </span>
        </div>
      </div>

      {isTenantScoped && (
        <div
          data-testid="isolated-tenant-view-banner"
          className="flex items-center gap-2.5 rounded-lg border border-[#38BDF8]/25 bg-[#38BDF8]/[0.06] px-4 py-2.5 text-xs text-[#D4D4D8]"
        >
          <Shield className="h-3.5 w-3.5 shrink-0 text-[#38BDF8]" />
          <span>
            <strong className="font-medium text-[#EDEDED]">Isolated Tenant View:</strong>{" "}
            Execution counts, active DAG steps, and cold residency reflect your namespace
            only. Physical host WAL LSN and shared CAS disk gauges are redacted for tenant
            isolation.
          </span>
        </div>
      )}

      {/* Vercel Geist Summary Strip */}
      <Card className="grid grid-cols-2 divide-y divide-border sm:grid-cols-4 sm:divide-x sm:divide-y-0">
        <div className="p-4">
          <div className="text-xs text-muted-foreground">Active VSR Leaders</div>
          <div className="tabular-mono mt-1 text-xl font-semibold text-[#3FB950]">
            {data.leaders_count} / {data.shards_count}
          </div>
        </div>

        <div className="p-4">
          <div className="text-xs text-muted-foreground">Visibility Indexed Runs</div>
          <div className="tabular-mono mt-1 text-xl font-semibold text-foreground">
            {data.visibility_indexed_runs.toLocaleString()}
          </div>
        </div>

        <div className="p-4">
          <div className="text-xs text-muted-foreground">Hot RAM / .flux.cold</div>
          <div className="tabular-mono mt-1 text-xl font-semibold text-foreground">
            {totals.hotUsed.toLocaleString()} / {totals.coldSleeping.toLocaleString()}
          </div>
        </div>

        <div className="p-4">
          <div className="text-xs text-muted-foreground">BLAKE3 CAS Storage</div>
          {isTenantScoped ? (
            <div className="mt-1 text-sm font-medium text-[#38BDF8]">
              Isolated Tenant View
            </div>
          ) : (
            <div className="tabular-mono mt-1 text-xl font-semibold text-foreground">
              {formatBytes(totals.casBytesWritten)}{" "}
              <span className="text-xs font-normal text-[#C084FC]">
                ({totals.casDedupHits} dedup)
              </span>
            </div>
          )}
        </div>
      </Card>

      {/* Per-Shard Bare-Metal Cards */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
        {shards.map((s) => {
          const walRetentionSegments = s.wal_retention_segments;
          return (
            <Card key={s.shard_id} data-testid={`shard-card-${s.shard_id}`} className="p-4">
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border pb-3">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="font-mono text-xs font-semibold text-foreground">
                    Shard #{s.shard_id}
                  </span>
                  <Badge variant={s.is_leader ? "green" : "blue"}>
                    <span
                      className={`h-1.5 w-1.5 rounded-full ${
                        s.is_leader ? "bg-[#17B169]" : "bg-[#3291FF]"
                      }`}
                    />
                    <span>{s.role || (s.is_leader ? "Leader" : "Follower")}</span>
                  </Badge>
                  <span className="font-mono text-xs text-faint">
                    replica #{s.replica_id}
                  </span>
                  {s.leader_addr && s.leader_addr.trim().length > 0 && (
                    <span
                      data-testid={`shard-leader-addr-${s.shard_id}`}
                      className="rounded border border-border bg-background px-1.5 py-0.5 font-mono text-[11px] text-muted-foreground"
                    >
                      {s.is_leader ? s.leader_addr : `leader ${s.leader_addr}`}
                    </span>
                  )}
                </div>

                <div className="tabular-mono font-mono text-xs text-muted-foreground">
                  {isTenantScoped ? (
                    <span>term {s.consensus_term} · Isolated Tenant View</span>
                  ) : (
                    <span>
                      term {s.consensus_term} · epoch {s.wal_segment_epoch}
                      {walRetentionSegments !== undefined
                        ? ` · ${walRetentionSegments} seg`
                        : ""}{" "}
                      · LSN {s.wal_next_lsn.toLocaleString()}
                    </span>
                  )}
                </div>
              </div>

              <div className="mt-4 space-y-3">
                <GeistMeterBar
                  label="Active Executions"
                  used={s.hot_executions}
                  capacity={s.hot_executions_capacity}
                  barColorClass="bg-[#3291FF]"
                />
                {!isTenantScoped && (
                  <GeistMeterBar
                    label="Branch Chunks"
                    used={s.dag_live_chunks}
                    capacity={s.dag_chunks_capacity}
                    barColorClass="bg-[#8E4EC6]"
                  />
                )}
                <GeistMeterBar
                  label="Workflow Steps"
                  used={s.dag_live_steps}
                  capacity={s.dag_steps_capacity}
                  barColorClass="bg-[#17B169]"
                />
              </div>

              {isTenantScoped ? (
                <div className="tabular-mono mt-4 grid grid-cols-2 gap-3 border-t border-border pt-3 font-mono text-xs sm:grid-cols-3">
                  <div>
                    <div className="text-[11px] text-faint">Sleeping Runs</div>
                    <div className="mt-0.5 text-foreground">
                      {s.cold_sleeping_executions.toLocaleString()}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">Namespace Roots</div>
                    <div className="mt-0.5 text-foreground">
                      {s.meta_roots.toLocaleString()}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">Storage Scope</div>
                    <div className="mt-0.5 text-[#38BDF8]">Isolated Tenant View</div>
                  </div>
                </div>
              ) : (
                <div className="tabular-mono mt-4 grid grid-cols-2 gap-3 border-t border-border pt-3 font-mono text-xs sm:grid-cols-4">
                  <div>
                    <div className="text-[11px] text-faint">Sleeping Runs</div>
                    <div className="mt-0.5 text-foreground">
                      {s.cold_sleeping_executions.toLocaleString()}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">Quorum LSN</div>
                    <div className="mt-0.5 text-foreground">
                      {s.quorum_committed_lsn.toLocaleString()}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">CAS Blobs</div>
                    <div className="mt-0.5 text-foreground">
                      {s.cas_unique_blobs.toLocaleString()} ({s.cas_dedup_hits} hits)
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">Metadata Size</div>
                    <div className="mt-0.5 text-foreground">
                      {formatBytes(s.meta_journal_bytes)}
                    </div>
                  </div>
                </div>
              )}
            </Card>
          );
        })}
      </div>
    </div>
  );
};
