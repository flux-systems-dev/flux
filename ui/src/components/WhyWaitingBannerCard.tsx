import React from "react";
import { ArrowRight } from "lucide-react";
import type { WhyWaitingBanner } from "../types/api";
import { formatCountdownMs } from "../utils/format";
import { useLiveNow } from "../hooks/useLiveNow";
import { Button } from "./ui/button";
import { cn } from "../lib/utils";

interface WhyWaitingBannerCardProps {
  banner: WhyWaitingBanner;
  serverClockSkewMs?: number;
  onOpenTaskQueues?: (taskQueue?: string) => void;
}

export const WhyWaitingBannerCard: React.FC<WhyWaitingBannerCardProps> = ({
  banner,
  serverClockSkewMs = 0,
  onOpenTaskQueues,
}) => {
  const hasWakeTimer =
    banner.next_wake_at_ms !== undefined &&
    banner.next_wake_at_ms !== null &&
    banner.next_wake_at_ms > 0;
  const rawNowMs = useLiveNow(200, hasWakeTimer);
  const nowMs = rawNowMs - serverClockSkewMs;

  const remainingMs = hasWakeTimer
    ? Math.max(0, (banner.next_wake_at_ms as number) - nowMs)
    : null;

  let leftAccentCls = "border-l-[#3291FF]";
  let dotCls = "bg-[#3291FF]";

  if (banner.severity === "ok") {
    leftAccentCls = "border-l-[#17B169]";
    dotCls = "bg-[#17B169]";
  } else if (banner.severity === "warn") {
    leftAccentCls = "border-l-[#F5A623]";
    dotCls = "bg-[#F5A623]";
  } else if (banner.severity === "error") {
    leftAccentCls = "border-l-[#E5484D]";
    dotCls = "bg-[#E5484D]";
  } else if (banner.kind === "cold_sleeping" || banner.kind === "timer_sleeping") {
    leftAccentCls = "border-l-[#F5A623]";
    dotCls = "bg-[#F5A623]";
  }

  const noPollersWarning =
    banner.connected_pollers === 0 ||
    banner.kind === "activity_queued_no_worker" ||
    banner.kind === "wft_queued_no_worker";

  return (
    <div
      data-testid="why-waiting-banner"
      data-banner-kind={banner.kind}
      className={cn(
        "rounded-lg border border-border border-l-2 bg-card px-4 py-2.5",
        leftAccentCls
      )}
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2.5 gap-y-1 text-xs">
          <span className={cn("h-1.5 w-1.5 shrink-0 rounded-full", dotCls)} />
          <span className="font-medium text-foreground">{banner.headline}</span>
          {banner.detail && (
            <span className="text-muted-foreground">· {banner.detail}</span>
          )}
          {banner.attempt !== undefined && banner.attempt > 0 && (
            <span
              data-testid="why-waiting-attempt-pill"
              className="tabular-mono font-mono text-[11px] text-[#FFB224]"
            >
              (Attempt {banner.attempt}
              {banner.max_attempts && banner.max_attempts > 0
                ? ` / ${banner.max_attempts}`
                : ""}
              )
            </span>
          )}
        </div>

        <div className="flex shrink-0 items-center gap-2">
          {remainingMs !== null && (
            <span
              data-testid="why-waiting-countdown"
              className="tabular-mono rounded border border-[#F5A623]/30 bg-[#F5A623]/10 px-2 py-0.5 font-mono text-[11px] font-medium text-[#FFB224]"
            >
              Wake in {formatCountdownMs(remainingMs)}
            </span>
          )}

          {noPollersWarning && onOpenTaskQueues && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              data-testid="why-waiting-inspect-queues-btn"
              onClick={() => onOpenTaskQueues(banner.target_task_queue)}
              className="h-6 px-2 text-xs text-[#FFB224] hover:text-[#FFB224]"
            >
              <span>Inspect Task Queues</span>
              <ArrowRight className="h-3 w-3" />
            </Button>
          )}
        </div>
      </div>

      {banner.last_error && (
        <div
          data-testid="why-waiting-last-error"
          className="mt-1.5 truncate pl-4 font-mono text-[11px] text-[#FF6166]"
          title={banner.last_error}
        >
          {banner.last_error}
        </div>
      )}
    </div>
  );
};
