import { LosslessNumber, parse as losslessParse, stringify as losslessStringify } from "lossless-json";

export { LosslessNumber };

export function parseLosslessJson(raw: string): unknown {
  return losslessParse(raw);
}

export function stringifyLosslessJson(value: unknown, space?: number): string {
  return losslessStringify(value, undefined, space) ?? "";
}

export function formatBytes(bytes: number | undefined | null): string {
  if (bytes === undefined || bytes === null || Number.isNaN(bytes)) return "0 B";
  if (bytes < 0) return "0 B";
  if (bytes >= 1024 * 1024 * 1024) {
    return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
  }
  if (bytes >= 1024 * 1024) {
    return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
  }
  if (bytes >= 1024) {
    return `${(bytes / 1024).toFixed(1)} KiB`;
  }
  return `${Math.round(bytes)} B`;
}

export function formatDurationMs(ms: number | undefined | null): string {
  if (ms === undefined || ms === null || Number.isNaN(ms)) return "0 ms";
  const clamped = Math.max(0, ms);
  if (clamped < 1) {
    return `${Math.round(clamped * 1000)} µs`;
  }
  if (clamped < 1000) {
    return `${clamped < 10 ? clamped.toFixed(1) : Math.round(clamped)} ms`;
  }
  if (clamped < 60_000) {
    const secs = clamped / 1000;
    return `${secs < 10 ? secs.toFixed(2) : secs.toFixed(1)}s`;
  }
  if (clamped < 3_600_000) {
    const mins = Math.floor(clamped / 60_000);
    const secs = Math.floor((clamped % 60_000) / 1000);
    return `${mins}m ${secs}s`;
  }
  const hours = Math.floor(clamped / 3_600_000);
  const mins = Math.floor((clamped % 3_600_000) / 60_000);
  const secs = Math.floor((clamped % 60_000) / 1000);
  return `${hours}h ${mins}m ${secs}s`;
}

export function formatLatencyNs(ns: number | undefined | null): string {
  if (ns === undefined || ns === null || Number.isNaN(ns)) return "0 µs";
  if (ns < 1_000) {
    return `${Math.round(ns)} ns`;
  }
  if (ns < 1_000_000) {
    return `${(ns / 1_000).toFixed(1)} µs`;
  }
  if (ns < 1_000_000_000) {
    return `${(ns / 1_000_000).toFixed(2)} ms`;
  }
  return `${(ns / 1_000_000_000).toFixed(2)} s`;
}

export function formatCountdownMs(remainingMs: number): string {
  if (remainingMs <= 0) return "due now";
  if (remainingMs < 1000) return `${Math.round(remainingMs)} ms`;
  if (remainingMs < 60_000) return `${(remainingMs / 1000).toFixed(1)}s`;
  if (remainingMs < 3_600_000) {
    const m = Math.floor(remainingMs / 60_000);
    const s = Math.floor((remainingMs % 60_000) / 1000);
    return `${m}m ${s.toString().padStart(2, "0")}s`;
  }
  const h = Math.floor(remainingMs / 3_600_000);
  const m = Math.floor((remainingMs % 3_600_000) / 60_000);
  const s = Math.floor((remainingMs % 60_000) / 1000);
  return `${h}h ${m.toString().padStart(2, "0")}m ${s.toString().padStart(2, "0")}s`;
}

export function formatTimestamp(ms: number | null | undefined): string {
  if (!ms || ms <= 0) return "n/a";
  try {
    const d = new Date(ms);
    const hh = d.getHours().toString().padStart(2, "0");
    const mm = d.getMinutes().toString().padStart(2, "0");
    const ss = d.getSeconds().toString().padStart(2, "0");
    const mmm = d.getMilliseconds().toString().padStart(3, "0");
    const month = (d.getMonth() + 1).toString().padStart(2, "0");
    const day = d.getDate().toString().padStart(2, "0");
    return `${month}-${day} ${hh}:${mm}:${ss}.${mmm}`;
  } catch {
    return String(ms);
  }
}

export function formatRelativeAgo(ms: number | null | undefined, nowMs: number): string {
  if (!ms || ms <= 0) return "never";
  const diff = Math.max(0, nowMs - ms);
  if (diff < 1000) return "just now";
  if (diff < 60_000) return `${Math.floor(diff / 1000)}s ago`;
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)}m ago`;
  if (diff < 86_400_000) return `${Math.floor(diff / 3_600_000)}h ago`;
  return `${Math.floor(diff / 86_400_000)}d ago`;
}

export function shortId(id: string | undefined | null, head = 8, tail = 4): string {
  if (!id) return "";
  if (id.length <= head + tail + 2) return id;
  return `${id.slice(0, head)}..${id.slice(-tail)}`;
}

export function isTerminalStatus(status: string | undefined | null): boolean {
  if (!status) return false;
  const s = status.trim().toLowerCase();
  return (
    s === "completed" ||
    s === "failed" ||
    s === "canceled" ||
    s === "cancelled" ||
    s === "terminated" ||
    s === "timedout" ||
    s === "timed_out" ||
    s === "continuedasnew" ||
    s === "continued_as_new" ||
    s === "pruned" ||
    s.includes("pruned")
  );
}

export function isRunningStatus(status: string | undefined | null): boolean {
  if (!status) return false;
  if (isTerminalStatus(status)) return false;
  const s = status.trim().toLowerCase();
  return (
    s === "running" ||
    s.startsWith("running") ||
    s === "coldsleeping" ||
    s === "cold_sleeping" ||
    s === "retrying" ||
    s === "scheduled" ||
    s === "started"
  );
}

export const MAX_DOM_PREVIEW_CHARS = 32_768;

export function capDomPreview(text: string): string {
  if (text.length <= MAX_DOM_PREVIEW_CHARS) return text;
  return `${text.slice(0, MAX_DOM_PREVIEW_CHARS)}\n\n... [Preview truncated at 32 KiB in browser · click Download Raw Blob for full file]`;
}

export function tryPrettyJson(raw: string | undefined | null): {
  formatted: string;
  isJson: boolean;
} {
  if (!raw) return { formatted: "", isJson: false };
  const trimmed = raw.trim();
  if (!trimmed) return { formatted: "", isJson: false };
  if (
    trimmed.length <= 524_288 &&
    (trimmed.startsWith("{") ||
      trimmed.startsWith("[") ||
      trimmed.startsWith('"') ||
      trimmed === "true" ||
      trimmed === "false" ||
      trimmed === "null" ||
      /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(trimmed))
  ) {
    try {
      const parsed = parseLosslessJson(trimmed);
      return {
        formatted: capDomPreview(stringifyLosslessJson(parsed, 2)),
        isJson: true,
      };
    } catch {
      return { formatted: capDomPreview(raw), isJson: false };
    }
  }
  return { formatted: capDomPreview(raw), isJson: false };
}

export async function copyToClipboard(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // Fallback below
  }
  try {
    const el = document.createElement("textarea");
    el.value = text;
    el.style.position = "fixed";
    el.style.opacity = "0";
    document.body.appendChild(el);
    el.select();
    document.execCommand("copy");
    document.body.removeChild(el);
    return true;
  } catch {
    return false;
  }
}
