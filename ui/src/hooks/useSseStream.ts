import { useEffect, useMemo, useRef, useState } from "react";
import type { SseStreamEvent } from "../types/ui";

export type SseConnectionState = "connecting" | "live" | "reconnecting" | "paused";

export function useSseStream(opts: {
  streamUrl: string;
  headers?: Record<string, string>;
  enabled?: boolean;
  onDelta: (event: SseStreamEvent) => void;
}): {
  connectionState: SseConnectionState;
  lastEventAtMs: number | null;
} {
  const { streamUrl, headers, enabled = true, onDelta } = opts;
  const [connectionState, setConnectionState] = useState<SseConnectionState>(
    enabled ? "connecting" : "paused"
  );
  const [lastEventAtMs, setLastEventAtMs] = useState<number | null>(null);
  const onDeltaRef = useRef(onDelta);
  onDeltaRef.current = onDelta;

  const headersKey = useMemo(() => {
    if (!headers) return "";
    return Object.entries(headers)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, v]) => `${k}:${v}`)
      .join("|");
  }, [headers]);

  const headersRef = useRef(headers);
  headersRef.current = headers;

  useEffect(() => {
    if (!enabled) {
      setConnectionState("paused");
      return;
    }

    if (typeof fetch === "undefined") {
      setConnectionState("reconnecting");
      return;
    }

    let closed = false;
    let retryTimer: number | null = null;
    let activeAbort: AbortController | null = null;

    const handlePayload = (rawData: string, eventName?: string) => {
      if (closed) return;
      setConnectionState("live");
      setLastEventAtMs(Date.now());
      if (!rawData || eventName === "hello") return;
      try {
        const parsed = JSON.parse(rawData) as SseStreamEvent;
        if (parsed && parsed.kind && parsed.kind !== "hello") {
          onDeltaRef.current(parsed);
        }
      } catch {
        // Non-JSON keepalive or comment
      }
    };

    const scheduleReconnect = () => {
      if (closed) return;
      setConnectionState("reconnecting");
      retryTimer = window.setTimeout(() => {
        retryTimer = null;
        void connect();
      }, 2500);
    };

    const connect = async () => {
      if (closed) return;
      const ctrl = new AbortController();
      activeAbort = ctrl;

      try {
        const res = await fetch(streamUrl, {
          method: "GET",
          headers: {
            Accept: "text/event-stream",
            ...(headersRef.current ?? {}),
          },
          credentials: "same-origin",
          cache: "no-store",
          signal: ctrl.signal,
        });

        if (closed || ctrl.signal.aborted) return;
        if (!res.ok || !res.body) {
          scheduleReconnect();
          return;
        }

        setConnectionState("live");
        setLastEventAtMs(Date.now());

        const reader = res.body.getReader();
        const decoder = new TextDecoder("utf-8");
        let buffer = "";

        while (!closed && !ctrl.signal.aborted) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });

          let sepIdx: number;
          while ((sepIdx = buffer.search(/\r?\n\r?\n/)) !== -1) {
            const match = /\r?\n\r?\n/.exec(buffer.slice(sepIdx));
            const sepLen = match ? match[0].length : 2;
            const frame = buffer.slice(0, sepIdx);
            buffer = buffer.slice(sepIdx + sepLen);

            let eventName = "message";
            const dataLines: string[] = [];

            for (const rawLine of frame.split(/\r?\n/)) {
              if (!rawLine || rawLine.startsWith(":")) {
                setLastEventAtMs(Date.now());
                continue;
              }
              const colonIdx = rawLine.indexOf(":");
              const field = colonIdx === -1 ? rawLine : rawLine.slice(0, colonIdx);
              let val = colonIdx === -1 ? "" : rawLine.slice(colonIdx + 1);
              if (val.startsWith(" ")) val = val.slice(1);
              if (field === "event") {
                eventName = val.trim();
              } else if (field === "data") {
                dataLines.push(val);
              }
            }

            if (dataLines.length > 0) {
              handlePayload(dataLines.join("\n"), eventName);
            }
          }
        }

        if (!closed && !ctrl.signal.aborted) {
          scheduleReconnect();
        }
      } catch {
        if (!closed && !ctrl.signal.aborted) {
          scheduleReconnect();
        }
      }
    };

    setConnectionState("connecting");
    void connect();

    return () => {
      closed = true;
      if (retryTimer !== null) {
        window.clearTimeout(retryTimer);
      }
      if (activeAbort) {
        activeAbort.abort();
      }
    };
  }, [streamUrl, headersKey, enabled]);

  return { connectionState, lastEventAtMs };
}
