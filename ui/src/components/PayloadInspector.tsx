import React, { useEffect, useMemo, useRef, useState } from "react";
import { Download, Lock, RefreshCw } from "lucide-react";
import type { EncodedPayloadItem } from "../types/api";
import type { CodecConfig, DecodedPayloadView } from "../types/ui";
import type { FluxUiClient } from "../api/client";
import { decodePayloadsWithCodec } from "../api/codec";
import { capDomPreview, formatBytes, tryPrettyJson } from "../utils/format";
import { CopyButton } from "./StatusBadges";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { Card } from "./ui/card";

const EMPTY_PAYLOADS: EncodedPayloadItem[] = [];

function fingerprintPayloads(items: EncodedPayloadItem[]): string {
  if (!items || items.length === 0) return "";
  return items
    .map((item) => {
      const metaEntries = item.metadata
        ? Object.entries(item.metadata)
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([k, v]) => `${k}=${v}`)
            .join("&")
        : "";
      const b64 = item.data_base64 || "";
      const b64Sample =
        b64.length <= 128 ? b64 : `${b64.length}:${b64.slice(0, 64)}:${b64.slice(-64)}`;
      return `${item.byte_len}|${item.is_cas_ticket ? 1 : 0}|${item.cas_blake3 || ""}|${metaEntries}|${b64Sample}|${item.preview || ""}`;
    })
    .join("||");
}

interface PayloadInspectorProps {
  title: string;
  payloads?: EncodedPayloadItem[];
  fallbackPreview?: string;
  payloadBytes?: number;
  casBlake3?: string;
  codecConfig: CodecConfig;
  client?: FluxUiClient;
  namespace?: string;
  workflowId?: string;
  runId?: string;
  eventId?: number;
  maxHeightClass?: string;
  emptyLabel?: string;
}

export const PayloadInspector: React.FC<PayloadInspectorProps> = ({
  title,
  payloads,
  fallbackPreview,
  payloadBytes,
  casBlake3,
  codecConfig,
  client,
  namespace,
  workflowId,
  runId,
  eventId,
  maxHeightClass = "max-h-72",
  emptyLabel = "Null / Empty",
}) => {
  const [resolvedPayloads, setResolvedPayloads] = useState<EncodedPayloadItem[] | null>(
    null
  );
  const [resolvedPreview, setResolvedPreview] = useState<string | null>(null);
  const [decodedViews, setDecodedViews] = useState<DecodedPayloadView[]>([]);
  const [loadingCas, setLoadingCas] = useState(false);
  const [downloadingCas, setDownloadingCas] = useState(false);
  const [casError, setCasError] = useState<string | null>(null);

  const targetIdentityKey = `${namespace ?? ""}::${workflowId ?? ""}::${runId ?? ""}::${eventId ?? ""}::${title}`;
  const casReqRef = useRef<{
    seq: number;
    targetKey: string;
    ctrl: AbortController | null;
  }>({
    seq: 0,
    targetKey: targetIdentityKey,
    ctrl: null,
  });

  // Only reset resolved CAS state when the inspected target identity changes, never on background poll array churn.
  useEffect(() => {
    casReqRef.current.seq += 1;
    casReqRef.current.targetKey = targetIdentityKey;
    casReqRef.current.ctrl?.abort();
    casReqRef.current.ctrl = null;
    setLoadingCas(false);
    setResolvedPayloads(null);
    setResolvedPreview(null);
    setCasError(null);
  }, [targetIdentityKey]);

  useEffect(() => {
    return () => {
      casReqRef.current.seq += 1;
      casReqRef.current.ctrl?.abort();
      casReqRef.current.ctrl = null;
    };
  }, []);

  const activePayloads = resolvedPayloads ?? payloads ?? EMPTY_PAYLOADS;
  const activePayloadsRef = useRef(activePayloads);
  activePayloadsRef.current = activePayloads;

  const codecConfigRef = useRef(codecConfig);
  codecConfigRef.current = codecConfig;

  const payloadFingerprint = useMemo(
    () => fingerprintPayloads(activePayloads),
    [activePayloads]
  );

  const codecFingerprint = useMemo(
    () =>
      `${codecConfig.enabled ? 1 : 0}|${codecConfig.endpoint}|${codecConfig.bearerToken}|${codecConfig.customHeadersJson}`,
    [
      codecConfig.enabled,
      codecConfig.endpoint,
      codecConfig.bearerToken,
      codecConfig.customHeadersJson,
    ]
  );

  useEffect(() => {
    let cancelled = false;
    const currentPayloads = activePayloadsRef.current;
    if (!currentPayloads || currentPayloads.length === 0) {
      setDecodedViews((prev) => (prev.length === 0 ? prev : []));
      return;
    }
    decodePayloadsWithCodec(currentPayloads, codecConfigRef.current).then((views) => {
      if (!cancelled) {
        setDecodedViews(views);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [payloadFingerprint, codecFingerprint]);

  const hasCasOrLarge =
    Boolean(casBlake3) ||
    (payloadBytes !== undefined && payloadBytes > 65536) ||
    activePayloads.some(
      (p) => p.is_cas_ticket || Boolean(p.cas_blake3) || p.byte_len > 65536
    );

  const canResolveEventPayload =
    Boolean(client) &&
    Boolean(namespace) &&
    Boolean(workflowId) &&
    Boolean(runId) &&
    eventId !== undefined &&
    eventId > 0;

  const handleLoadFullCas = async () => {
    if (!client || !namespace || !workflowId || !runId || !eventId) return;
    casReqRef.current.ctrl?.abort();
    const reqSeq = ++casReqRef.current.seq;
    const reqTarget = targetIdentityKey;
    const ctrl = new AbortController();
    casReqRef.current.targetKey = reqTarget;
    casReqRef.current.ctrl = ctrl;

    setLoadingCas(true);
    setCasError(null);
    try {
      const resp = await client.resolvePayload(
        namespace,
        workflowId,
        runId,
        eventId,
        ctrl.signal
      );
      if (
        ctrl.signal.aborted ||
        casReqRef.current.seq !== reqSeq ||
        casReqRef.current.targetKey !== reqTarget
      ) {
        return;
      }
      if (resp.payloads && resp.payloads.length > 0) {
        setResolvedPayloads(resp.payloads);
      }
      if (resp.text_preview) {
        setResolvedPreview(resp.text_preview);
      }
    } catch (err) {
      if (
        ctrl.signal.aborted ||
        casReqRef.current.seq !== reqSeq ||
        casReqRef.current.targetKey !== reqTarget ||
        (err instanceof Error && err.name === "AbortError")
      ) {
        return;
      }
      setCasError(err instanceof Error ? err.message : "Failed to load CAS payload");
    } finally {
      if (
        casReqRef.current.seq === reqSeq &&
        casReqRef.current.targetKey === reqTarget
      ) {
        setLoadingCas(false);
      }
    }
  };

  const handleDownloadBlob = async () => {
    if (!client || !namespace || !workflowId || !runId || !eventId) return;
    setDownloadingCas(true);
    setCasError(null);
    try {
      await client.downloadRawPayload(namespace, workflowId, runId, eventId);
    } catch (err) {
      setCasError(err instanceof Error ? err.message : "Failed to download raw blob");
    } finally {
      setDownloadingCas(false);
    }
  };

  const rawCombinedText =
    decodedViews.length > 0
      ? decodedViews.map((v) => v.formattedText).join("\n\n/* --- next payload --- */\n\n")
      : tryPrettyJson(resolvedPreview ?? fallbackPreview ?? "").formatted;

  const combinedText = capDomPreview(rawCombinedText);

  const anyDecrypted = decodedViews.some((v) => v.decryptedByCodec);
  const firstCodecError = decodedViews.find((v) => v.codecError)?.codecError;
  const effectiveBytes =
    (activePayloads.length > 0
      ? activePayloads.reduce((acc, p) => acc + (p.byte_len || 0), 0)
      : 0) ||
    payloadBytes ||
    combinedText.length;
  const effectiveBlake3 =
    casBlake3 || activePayloads.find((p) => p.cas_blake3)?.cas_blake3;

  return (
    <Card className="overflow-hidden bg-background">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-card px-3 py-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-xs font-medium text-foreground">{title}</span>
          {effectiveBytes > 0 && (
            <span className="tabular-mono text-[11px] text-muted-foreground">
              {formatBytes(effectiveBytes)}
            </span>
          )}
          {effectiveBlake3 && (
            <Badge
              variant="purple"
              title={`BLAKE3 CAS digest: ${effectiveBlake3}`}
              className="text-[10.5px]"
            >
              CAS · {effectiveBlake3.slice(0, 8)}
            </Badge>
          )}
          {anyDecrypted && (
            <Badge variant="green" data-testid="codec-decrypted-badge">
              <Lock className="h-2.5 w-2.5" />
              <span>Decrypted via Local Codec</span>
            </Badge>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {hasCasOrLarge && canResolveEventPayload && !resolvedPayloads && (
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-testid="load-cas-payload-btn"
              disabled={loadingCas}
              onClick={handleLoadFullCas}
              className="h-6 px-2 text-[11px]"
            >
              <RefreshCw className={`h-3 w-3 ${loadingCas ? "animate-spin" : ""}`} />
              <span>{loadingCas ? "Loading..." : "Load Full CAS Payload"}</span>
            </Button>
          )}
          {hasCasOrLarge && canResolveEventPayload && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              data-testid="download-cas-blob-btn"
              disabled={downloadingCas}
              onClick={handleDownloadBlob}
              className="h-6 px-2 text-[11px]"
            >
              <Download className="h-3 w-3" />
              <span>{downloadingCas ? "Downloading..." : "Download Raw Blob"}</span>
            </Button>
          )}
          {combinedText && <CopyButton value={combinedText} label="Copy" />}
        </div>
      </div>

      {(firstCodecError || casError) && (
        <div className="border-b border-[#F5A623]/25 bg-[#F5A623]/10 px-3 py-1.5 font-mono text-[11px] text-[#FFB224]">
          {casError || firstCodecError}
        </div>
      )}

      {combinedText ? (
        <pre
          className={`tabular-mono overflow-auto whitespace-pre-wrap break-words p-3 text-xs leading-relaxed text-foreground/95 ${maxHeightClass}`}
        >
          {combinedText}
        </pre>
      ) : (
        <div className="px-3 py-3 font-mono text-xs text-faint">{emptyLabel}</div>
      )}
    </Card>
  );
};
