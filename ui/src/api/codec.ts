import type { EncodedPayloadItem } from "../types/api";
import type { CodecConfig, DecodedPayloadView } from "../types/ui";
import {
  capDomPreview,
  parseLosslessJson,
  stringifyLosslessJson,
  tryPrettyJson,
} from "../utils/format";

const CODEC_STORAGE_KEY = "flux_console_codec_config_v1";

export const DEFAULT_CODEC_CONFIG: CodecConfig = {
  enabled: false,
  endpoint: "http://127.0.0.1:8888",
  bearerToken: "",
  customHeadersJson: "",
  encodeOutbound: true,
};

export function loadCodecConfig(): CodecConfig {
  try {
    const raw = window.localStorage.getItem(CODEC_STORAGE_KEY);
    if (!raw) return { ...DEFAULT_CODEC_CONFIG };
    const parsed = JSON.parse(raw) as Partial<CodecConfig>;
    return {
      enabled: Boolean(parsed.enabled),
      endpoint: typeof parsed.endpoint === "string" ? parsed.endpoint : DEFAULT_CODEC_CONFIG.endpoint,
      bearerToken: typeof parsed.bearerToken === "string" ? parsed.bearerToken : "",
      customHeadersJson:
        typeof parsed.customHeadersJson === "string" ? parsed.customHeadersJson : "",
      encodeOutbound:
        typeof parsed.encodeOutbound === "boolean" ? parsed.encodeOutbound : true,
    };
  } catch {
    return { ...DEFAULT_CODEC_CONFIG };
  }
}

export function saveCodecConfig(config: CodecConfig): void {
  try {
    window.localStorage.setItem(CODEC_STORAGE_KEY, JSON.stringify(config));
  } catch {
    // Ignore storage quota / private mode issues
  }
}

export function utf8ToBase64(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return window.btoa(binary);
}

export function base64ToBytes(b64: string, maxBytes?: number): Uint8Array {
  let normalized = b64.replace(/-/g, "+").replace(/_/g, "/");
  if (maxBytes !== undefined && maxBytes > 0) {
    // 4 base64 chars = 3 bytes
    const maxB64Chars = Math.ceil(maxBytes / 3) * 4;
    if (normalized.length > maxB64Chars) {
      normalized = normalized.slice(0, maxB64Chars);
    }
  }
  const padded = normalized + "=".repeat((4 - (normalized.length % 4)) % 4);
  const binary = window.atob(padded);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

export function base64ToUtf8(b64: string, maxBytes?: number): string {
  const bytes = base64ToBytes(b64, maxBytes);
  return new TextDecoder("utf-8", { fatal: false }).decode(bytes);
}

export function decodeMetadataEncoding(metadata?: Record<string, string>): string {
  if (!metadata) return "unknown";
  const raw = metadata.encoding ?? metadata.Encoding;
  if (!raw) return "binary/raw";
  if (raw.includes("/") && /^[\x20-\x7e]+$/.test(raw) && !raw.endsWith("=")) {
    try {
      const decoded = base64ToUtf8(raw);
      if (decoded.includes("/") && /^[\x20-\x7e]+$/.test(decoded)) {
        return decoded;
      }
    } catch {
      return raw;
    }
    return raw;
  }
  try {
    const decoded = base64ToUtf8(raw);
    if (decoded && /^[\x20-\x7e]+$/.test(decoded)) {
      return decoded;
    }
  } catch {
    // fallback
  }
  return raw;
}

export function isEncryptedMetadata(metadata?: Record<string, string>): boolean {
  const enc = decodeMetadataEncoding(metadata).toLowerCase();
  return (
    enc === "binary/encrypted" ||
    enc.includes("encrypted") ||
    enc.includes("cipher") ||
    enc.includes("codec") ||
    Boolean(metadata?.["encryption-key-id"] || metadata?.["x-key-id"])
  );
}

function buildCodecHeaders(config: CodecConfig): Record<string, string> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
  };
  if (config.bearerToken.trim()) {
    headers["Authorization"] = `Bearer ${config.bearerToken.trim()}`;
  }
  if (config.customHeadersJson.trim()) {
    try {
      const parsed = JSON.parse(config.customHeadersJson) as Record<string, unknown>;
      for (const [k, v] of Object.entries(parsed)) {
        if (typeof v === "string") {
          headers[k] = v;
        }
      }
    } catch {
      // Validated in SettingsModal
    }
  }
  return headers;
}

function normalizeCodecEndpoint(endpoint: string): string {
  return endpoint.trim().replace(/\/+$/, "");
}

function localDecodeSinglePayload(
  item: EncodedPayloadItem,
  index: number,
  codecError?: string
): DecodedPayloadView {
  const encoding = decodeMetadataEncoding(item.metadata);

  // Clean placeholder when payload is encrypted and Local PayloadCodec is off or unreachable
  if (isEncryptedMetadata(item.metadata)) {
    return {
      index,
      decryptedByCodec: false,
      encoding,
      formattedText: `[Encrypted Payload · ${encoding} · ${item.byte_len} B · Enable Local PayloadCodec in Settings to decrypt]`,
      isJson: false,
      byteLen: item.byte_len,
      isCasTicket: item.is_cas_ticket,
      casBlake3: item.cas_blake3,
      codecError,
    };
  }

  if (item.data_base64) {
    try {
      // Decode at most 64 KiB in browser when building DOM text preview so multi-MiB blobs never freeze the UI
      const wasSliced = item.byte_len > 65_536;
      const decodedSlice = base64ToUtf8(item.data_base64, wasSliced ? 65_536 : undefined);
      const isPrintable = !/[\x00-\x08\x0E-\x1F]/.test(decodedSlice);

      if (isPrintable && decodedSlice.trim().length > 0) {
        if (!wasSliced) {
          const pretty = tryPrettyJson(decodedSlice);
          return {
            index,
            decryptedByCodec: false,
            encoding,
            formattedText: pretty.formatted,
            isJson: pretty.isJson,
            byteLen: item.byte_len,
            isCasTicket: item.is_cas_ticket,
            casBlake3: item.cas_blake3,
            codecError,
          };
        }
        const capped = capDomPreview(decodedSlice);
        const formattedSlice = capped.includes("[Preview truncated")
          ? capped
          : `${capped}\n\n... [Preview truncated at 64 KiB in browser · Load or Download Raw Blob for full payload]`;
        return {
          index,
          decryptedByCodec: false,
          encoding,
          formattedText: formattedSlice,
          isJson: false,
          byteLen: item.byte_len,
          isCasTicket: item.is_cas_ticket,
          casBlake3: item.cas_blake3,
          codecError,
        };
      }
    } catch {
      // Fall back to preview below
    }
  }

  const pretty = tryPrettyJson(item.preview);
  return {
    index,
    decryptedByCodec: false,
    encoding,
    formattedText:
      pretty.formatted ||
      (item.is_cas_ticket
        ? `[CAS Blob · ${item.byte_len} bytes${item.cas_blake3 ? ` · blake3:${item.cas_blake3.slice(0, 16)}` : ""}]`
        : `[Binary Payload · ${item.byte_len} bytes]`),
    isJson: pretty.isJson,
    byteLen: item.byte_len,
    isCasTicket: item.is_cas_ticket,
    casBlake3: item.cas_blake3,
    codecError,
  };
}

interface TemporalWirePayload {
  metadata?: Record<string, string>;
  data?: string;
}

export async function decodePayloadsWithCodec(
  payloads: EncodedPayloadItem[],
  codecConfig: CodecConfig
): Promise<DecodedPayloadView[]> {
  if (!payloads || payloads.length === 0) return [];

  const endpoint = normalizeCodecEndpoint(codecConfig.endpoint);
  if (!codecConfig.enabled || !endpoint) {
    return payloads.map((p, idx) => localDecodeSinglePayload(p, idx));
  }

  const decodableIndices: number[] = [];
  const wirePayloads: TemporalWirePayload[] = [];

  payloads.forEach((p, idx) => {
    if (p.data_base64 && p.data_base64.length > 0) {
      decodableIndices.push(idx);
      wirePayloads.push({
        metadata: p.metadata || {},
        data: p.data_base64,
      });
    }
  });

  if (wirePayloads.length === 0) {
    return payloads.map((p, idx) => localDecodeSinglePayload(p, idx));
  }

  try {
    const res = await fetch(`${endpoint}/decode`, {
      method: "POST",
      headers: buildCodecHeaders(codecConfig),
      body: JSON.stringify({ payloads: wirePayloads }),
    });

    if (!res.ok) {
      const errText = await res.text().catch(() => "");
      const msg = `Codec /decode HTTP ${res.status}${errText ? `: ${errText.slice(0, 120)}` : ""}`;
      return payloads.map((p, idx) => localDecodeSinglePayload(p, idx, msg));
    }

    const body = (await res.json()) as { payloads?: TemporalWirePayload[] };
    const returned = Array.isArray(body.payloads) ? body.payloads : [];

    const results: DecodedPayloadView[] = payloads.map((p, idx) =>
      localDecodeSinglePayload(p, idx)
    );

    decodableIndices.forEach((origIdx, wireIdx) => {
      const orig = payloads[origIdx];
      const dec = returned[wireIdx];
      if (!dec) return;
      const newEncoding = decodeMetadataEncoding(dec.metadata);
      const origEncoding = decodeMetadataEncoding(orig.metadata);
      const changed =
        dec.data !== orig.data_base64 || newEncoding !== origEncoding;

      if (!changed && isEncryptedMetadata(orig.metadata)) {
        results[origIdx] = localDecodeSinglePayload(
          orig,
          origIdx,
          "Codec returned encrypted payload unchanged (key mismatch or pass-through)"
        );
        return;
      }

      if (dec.data) {
        const approxDecodedBytes = Math.floor(
          (dec.data.replace(/=+$/, "").length * 3) / 4
        );
        const wasTruncated = approxDecodedBytes > 65_536;
        const text = base64ToUtf8(dec.data, wasTruncated ? 65_536 : undefined);
        if (wasTruncated) {
          const capped = capDomPreview(text);
          const formattedTruncated = capped.includes("[Preview truncated")
            ? capped
            : `${capped}\n\n... [Codec preview truncated at 64 KiB in browser · Download Raw Blob for full payload]`;
          results[origIdx] = {
            index: origIdx,
            decryptedByCodec: changed,
            encoding: newEncoding,
            formattedText: formattedTruncated,
            isJson: false,
            byteLen: orig.byte_len,
            isCasTicket: orig.is_cas_ticket,
            casBlake3: orig.cas_blake3,
          };
        } else {
          const pretty = tryPrettyJson(text);
          results[origIdx] = {
            index: origIdx,
            decryptedByCodec: changed,
            encoding: newEncoding,
            formattedText: pretty.formatted,
            isJson: pretty.isJson,
            byteLen: orig.byte_len,
            isCasTicket: orig.is_cas_ticket,
            casBlake3: orig.cas_blake3,
          };
        }
      }
    });

    return results;
  } catch (err) {
    const msg =
      err instanceof Error
        ? `Local Codec unreachable (${err.message})`
        : "Local Codec unreachable";
    return payloads.map((p, idx) => localDecodeSinglePayload(p, idx, msg));
  }
}

export async function encodeJsonWithCodec(
  jsonText: string,
  codecConfig: CodecConfig,
  useArgsArray = false
): Promise<EncodedPayloadItem[]> {
  const endpoint = normalizeCodecEndpoint(codecConfig.endpoint);
  if (!endpoint) {
    throw new Error("PayloadCodec endpoint URL is empty");
  }

  const trimmed = jsonText.trim();
  if (!trimmed) {
    return [];
  }

  const parsed: unknown = parseLosslessJson(trimmed);
  const plainEncodingB64 = utf8ToBase64("json/plain");

  const plaintextPayloads: TemporalWirePayload[] =
    useArgsArray && Array.isArray(parsed)
      ? parsed.map((item) => ({
          metadata: { encoding: plainEncodingB64 },
          data: utf8ToBase64(stringifyLosslessJson(item)),
        }))
      : [
          {
            metadata: { encoding: plainEncodingB64 },
            data: utf8ToBase64(stringifyLosslessJson(parsed)),
          },
        ];

  const res = await fetch(`${endpoint}/encode`, {
    method: "POST",
    headers: buildCodecHeaders(codecConfig),
    body: JSON.stringify({ payloads: plaintextPayloads }),
  });

  if (!res.ok) {
    const errText = await res.text().catch(() => "");
    throw new Error(
      `PayloadCodec /encode failed with HTTP ${res.status}${errText ? `: ${errText.slice(0, 140)}` : ""}`
    );
  }

  const body = (await res.json()) as { payloads?: TemporalWirePayload[] };
  if (!Array.isArray(body.payloads)) {
    throw new Error("PayloadCodec /encode response missing `payloads` array");
  }

  return body.payloads.map((p) => {
    const dataB64 = p.data ?? "";
    const byteLen = dataB64 ? Math.floor((dataB64.replace(/=+$/, "").length * 3) / 4) : 0;
    return {
      metadata: p.metadata ?? {},
      data_base64: dataB64,
      byte_len: byteLen,
      preview: "[Encrypted via Local Codec]",
      is_cas_ticket: false,
    };
  });
}

export async function testCodecConnection(config: CodecConfig): Promise<{
  ok: boolean;
  latencyMs: number;
  roundtripOk: boolean;
  message: string;
}> {
  const endpoint = normalizeCodecEndpoint(config.endpoint);
  if (!endpoint) {
    return {
      ok: false,
      latencyMs: 0,
      roundtripOk: false,
      message: "Enter a valid Codec Server URL (e.g. http://127.0.0.1:8888).",
    };
  }

  const t0 = performance.now();
  const probeObj = { flux_codec_probe: true, ts: Date.now() };
  const probeJson = JSON.stringify(probeObj);

  try {
    const encoded = await encodeJsonWithCodec(probeJson, { ...config, enabled: true }, false);
    const decoded = await decodePayloadsWithCodec(encoded, { ...config, enabled: true });
    const latencyMs = Math.max(1, Math.round(performance.now() - t0));

    if (decoded.length > 0 && !decoded[0].codecError) {
      const parsedBack = JSON.parse(decoded[0].formattedText) as { flux_codec_probe?: boolean };
      if (parsedBack.flux_codec_probe === true) {
        return {
          ok: true,
          latencyMs,
          roundtripOk: true,
          message: `Connected (${latencyMs} ms) · /encode + /decode E2EE roundtrip verified`,
        };
      }
    }

    return {
      ok: false,
      latencyMs,
      roundtripOk: false,
      message: decoded[0]?.codecError || "Codec returned unexpected payload during roundtrip test",
    };
  } catch (err) {
    try {
      const plainItem: EncodedPayloadItem = {
        metadata: { encoding: utf8ToBase64("json/plain") },
        data_base64: utf8ToBase64(probeJson),
        byte_len: probeJson.length,
        preview: probeJson,
        is_cas_ticket: false,
      };
      const res = await fetch(`${endpoint}/decode`, {
        method: "POST",
        headers: buildCodecHeaders(config),
        body: JSON.stringify({
          payloads: [{ metadata: plainItem.metadata, data: plainItem.data_base64 }],
        }),
      });
      const latencyMs = Math.max(1, Math.round(performance.now() - t0));
      if (res.ok) {
        return {
          ok: true,
          latencyMs,
          roundtripOk: false,
          message: `Connected (${latencyMs} ms) · /decode verified (/encode not exposed by server)`,
        };
      }
    } catch {
      // fallthrough
    }

    const latencyMs = Math.max(1, Math.round(performance.now() - t0));
    return {
      ok: false,
      latencyMs,
      roundtripOk: false,
      message: err instanceof Error ? err.message : "Failed to reach Local Codec Server",
    };
  }
}
