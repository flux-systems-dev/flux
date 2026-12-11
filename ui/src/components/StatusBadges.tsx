import React, { useState } from "react";
import { Check, Copy } from "lucide-react";
import { copyToClipboard } from "../utils/format";
import { cn } from "../lib/utils";
import { Badge, type BadgeProps } from "./ui/badge";
import { Button } from "./ui/button";

export function geistStatusStyle(status: string): {
  variant: NonNullable<BadgeProps["variant"]>;
  dotClass: string;
  pulse: boolean;
} {
  const lower = (status || "").trim().toLowerCase();

  if (lower.includes("pruned") || lower === "canceled" || lower === "cancelled") {
    return {
      variant: "neutral",
      dotClass: "bg-[#71717A]",
      pulse: false,
    };
  }
  if (lower === "running" || lower.startsWith("running") || lower === "started") {
    return {
      variant: "blue",
      dotClass: "bg-[#3291FF]",
      pulse: true,
    };
  }
  if (
    lower === "retrying" ||
    lower === "backoff" ||
    lower === "scheduled" ||
    lower === "coldsleeping" ||
    lower === "cold_sleeping" ||
    lower === "sleeping"
  ) {
    return {
      variant: "amber",
      dotClass: "bg-[#F5A623]",
      pulse: false,
    };
  }
  if (lower === "completed") {
    return {
      variant: "green",
      dotClass: "bg-[#17B169]",
      pulse: false,
    };
  }
  if (
    lower === "continuedasnew" ||
    lower === "continued_as_new" ||
    lower === "signal" ||
    lower === "child"
  ) {
    return {
      variant: "purple",
      dotClass: "bg-[#8E4EC6]",
      pulse: false,
    };
  }
  if (
    lower === "failed" ||
    lower === "terminated" ||
    lower === "timedout" ||
    lower === "timed_out" ||
    lower === "rejected"
  ) {
    return {
      variant: "red",
      dotClass: "bg-[#E5484D]",
      pulse: false,
    };
  }
  return {
    variant: "neutral",
    dotClass: "bg-[#71717A]",
    pulse: false,
  };
}

export const ExecutionStatusBadge: React.FC<{
  status: string;
  size?: "xs" | "sm";
  testId?: string;
  className?: string;
}> = ({ status, size = "xs", testId, className }) => {
  const norm = (status || "Unknown").trim();
  const displayLabel = norm === "ColdSleeping" ? "Sleeping" : norm;
  const { variant, dotClass, pulse } = geistStatusStyle(norm);

  return (
    <Badge
      variant={variant}
      data-testid={testId}
      className={cn(
        size === "sm" ? "px-2.5 py-0.5 text-xs" : "px-2 py-0.5 text-[11px]",
        className
      )}
    >
      <span
        className={cn(
          "h-1.5 w-1.5 shrink-0 rounded-full",
          dotClass,
          pulse && "animate-pulse"
        )}
      />
      <span>{displayLabel}</span>
    </Badge>
  );
};

export const ResidencyBadge: React.FC<{
  residency: string;
  verbose?: boolean;
}> = ({ residency, verbose = false }) => {
  const lower = (residency || "Hot").toLowerCase();

  if (lower === "cold" || lower.includes("cold")) {
    return (
      <Badge variant="amber">
        <span className="h-1.5 w-1.5 rounded-full bg-[#F5A623]" />
        <span>{verbose ? ".flux.cold NVMe" : ".flux.cold"}</span>
      </Badge>
    );
  }

  if (lower === "archived") {
    return (
      <Badge variant="neutral">
        <span>Archived</span>
      </Badge>
    );
  }

  return (
    <Badge variant="outline">
      <span>{verbose ? "Hot Arena" : "Hot RAM"}</span>
    </Badge>
  );
};

export const CopyButton: React.FC<{
  value: string;
  label?: string;
  className?: string;
  testId?: string;
}> = ({ value, label, className, testId }) => {
  const [copied, setCopied] = useState(false);

  const handleCopy = async (e: React.MouseEvent) => {
    e.stopPropagation();
    const ok = await copyToClipboard(value);
    if (ok) {
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1400);
    }
  };

  const trimmedLabel = (label || "").trim();
  const accessibleTitle = copied
    ? "Copied"
    : !trimmedLabel || trimmedLabel.toLowerCase() === "copy"
      ? "Copy to clipboard"
      : trimmedLabel.toLowerCase().startsWith("copy ")
        ? trimmedLabel
        : `Copy ${trimmedLabel}`;

  return (
    <Button
      type="button"
      variant="ghost"
      size="xs"
      data-testid={testId}
      onClick={handleCopy}
      title={accessibleTitle}
      aria-label={accessibleTitle}
      className={cn("h-6 px-2 font-mono text-[11px]", className)}
    >
      {copied ? (
        <>
          <Check className="h-3 w-3 text-[#3FB950]" />
          {label ? <span className="text-foreground">Copied</span> : null}
        </>
      ) : (
        <>
          <Copy className="h-3 w-3" />
          {label ? <span>{label}</span> : null}
        </>
      )}
    </Button>
  );
};
