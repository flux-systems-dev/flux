/**
 * `@flux-systems/temporal`: Canonical Flux companion for `@temporalio/client`.
 *
 * Provides:
 * - `Connection` & `Client` wrappers with exact loopback TLS auto-detection and 128 MiB CAS gRPC limits
 * - `FluxClient`: Ergonomic 1-call client wrapper
 * - `forkWorkflow` / `fork`: ~0.3-5 us Copy-on-Write speculative workflow branching
 * - `pruneBranches` / `prune`: O(1) arena ref-count release for losing branches
 * - `bestOfN` & `selectBestBranch`: BigInt-accurate scoring & abort-safe candidate evaluation
 */

const MAX_FORK_BRANCHES = 128;

async function newRequestId() {
  const webCrypto = globalThis.crypto;
  if (typeof webCrypto?.randomUUID === 'function') {
    return webCrypto.randomUUID();
  }
  const { randomUUID } = await import('node:crypto');
  return randomUUID();
}
// Explicit transient transport/failover gRPC status codes ONLY:
// DEADLINE_EXCEEDED=4, ABORTED=10, UNAVAILABLE=14 (UNKNOWN=2 excluded so server errors prune branches).
const TRANSIENT_GRPC_CODES = new Set([4, 10, 14]);
const TRANSIENT_SOCKET_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'EPIPE',
  'ETIMEDOUT',
  'ENETUNREACH',
  'EHOSTUNREACH',
  'EAI_AGAIN',
]);
const TRANSIENT_SOCKET_PATTERNS = [
  'econnrefused',
  'econnreset',
  'epipe',
  'etimedout',
  'enetunreach',
  'ehostunreach',
  'socket hang up',
  'connection refused',
  'connection reset',
  'broken pipe',
  'transport closing',
  'h2 protocol error',
];

const TEMPORAL_CLIENT_CTOR = Symbol.for('flux.temporal.clientCtor');
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function getEnv(name) {
  if (typeof globalThis.process !== 'undefined' && globalThis.process?.env) {
    const val = globalThis.process.env[name];
    return typeof val === 'string' && val.length > 0 ? val : undefined;
  }
  return undefined;
}

function encodeVarint(value) {
  let n = value >>> 0;
  const bytes = [];
  while (n >= 0x80) {
    bytes.push((n & 0x7f) | 0x80);
    n >>>= 7;
  }
  bytes.push(n);
  return Uint8Array.from(bytes);
}

function decodeVarint(buf, offset) {
  let result = 0;
  let shift = 0;
  let pos = offset;
  while (pos < buf.length) {
    const byte = buf[pos++];
    result |= (byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      return [result >>> 0, pos];
    }
    shift += 7;
    if (shift > 35) {
      throw new Error('Malformed varint in encrypted Temporal Payload');
    }
  }
  throw new Error('Truncated varint in encrypted Temporal Payload');
}

function concatBytes(chunks) {
  let total = 0;
  for (const c of chunks) total += c.length;
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}

function toUint8Array(val) {
  if (val instanceof Uint8Array) return val;
  if (typeof val === 'string') return textEncoder.encode(val);
  if (ArrayBuffer.isView(val)) {
    return new Uint8Array(val.buffer, val.byteOffset, val.byteLength);
  }
  if (val instanceof ArrayBuffer) return new Uint8Array(val);
  return new Uint8Array(0);
}

export function encodeTemporalPayloadProto(payload) {
  const parts = [];
  const meta = payload?.metadata ?? {};
  for (const key of Object.keys(meta)) {
    const val = meta[key];
    if (val == null) continue;
    const keyBytes = textEncoder.encode(key);
    const valBytes = toUint8Array(val);
    const entryParts = [Uint8Array.of(0x0a), encodeVarint(keyBytes.length), keyBytes];
    if (valBytes.length > 0) {
      entryParts.push(Uint8Array.of(0x12), encodeVarint(valBytes.length), valBytes);
    }
    const entryBuf = concatBytes(entryParts);
    parts.push(Uint8Array.of(0x0a), encodeVarint(entryBuf.length), entryBuf);
  }
  const dataBytes = payload?.data != null ? toUint8Array(payload.data) : new Uint8Array(0);
  if (dataBytes.length > 0) {
    parts.push(Uint8Array.of(0x12), encodeVarint(dataBytes.length), dataBytes);
  }
  return concatBytes(parts);
}

export function decodeTemporalPayloadProto(buf) {
  const bytes = toUint8Array(buf);
  const metadata = {};
  let data = new Uint8Array(0);
  let pos = 0;
  while (pos < bytes.length) {
    const [tag, afterTag] = decodeVarint(bytes, pos);
    pos = afterTag;
    const fieldNo = tag >>> 3;
    const wireType = tag & 0x07;
    if (wireType === 2) {
      const [len, afterLen] = decodeVarint(bytes, pos);
      pos = afterLen;
      if (pos + len > bytes.length) {
        throw new Error('Truncated length-delimited field in Temporal Payload');
      }
      const slice = bytes.subarray(pos, pos + len);
      pos += len;
      if (fieldNo === 1) {
        let ePos = 0;
        let kStr = '';
        let vBytes = new Uint8Array(0);
        while (ePos < slice.length) {
          const [eTag, afterETag] = decodeVarint(slice, ePos);
          ePos = afterETag;
          const eField = eTag >>> 3;
          const eWire = eTag & 0x07;
          if (eWire !== 2) {
            throw new Error(`Unexpected wireType ${eWire} in Payload.metadata entry`);
          }
          const [eLen, afterELen] = decodeVarint(slice, ePos);
          ePos = afterELen;
          const eVal = slice.subarray(ePos, ePos + eLen);
          ePos += eLen;
          if (eField === 1) kStr = textDecoder.decode(eVal);
          else if (eField === 2) vBytes = new Uint8Array(eVal);
        }
        metadata[kStr] = vBytes;
      } else if (fieldNo === 2) {
        data = new Uint8Array(slice);
      }
    } else if (wireType === 0) {
      const [, nextPos] = decodeVarint(bytes, pos);
      pos = nextPos;
    } else if (wireType === 1) {
      pos += 8;
    } else if (wireType === 5) {
      pos += 4;
    } else {
      throw new Error(`Unsupported protobuf wireType ${wireType}`);
    }
  }
  return { metadata, data };
}

/**
 * Cross-language zero-knowledge AES-256-GCM `PayloadCodec` compatible with Python
 * `flux_temporal.AesGcmPayloadCodec`, Go `fluxtemporal.AesGcmPayloadCodec`, and
 * Flux Web Console Browser Unlock.
 */
export class AesGcmPayloadCodec {
  static ENCODING = 'binary/encrypted';
  static CIPHER = 'AES-256-GCM-HKDF-SHA256';

  constructor(key, options = {}) {
    if (key === undefined || key === null || key === '') {
      throw new TypeError('AesGcmPayloadCodec requires a 32-byte Uint8Array key or passphrase string');
    }
    this._keySource = key;
    this._keyIdBytes = textEncoder.encode(String(options.keyId ?? 'default'));
    this._encBytes = textEncoder.encode(AesGcmPayloadCodec.ENCODING);
    this._cipherBytes = textEncoder.encode(AesGcmPayloadCodec.CIPHER);
    this._cryptoKeyPromise = null;
  }

  async _getCryptoKey() {
    if (!this._cryptoKeyPromise) {
      this._cryptoKeyPromise = (async () => {
        const subtle = globalThis.crypto?.subtle ?? (await import('node:crypto')).webcrypto.subtle;
        let rawKey;
        if (typeof this._keySource === 'string') {
          const digest = await subtle.digest('SHA-256', textEncoder.encode(this._keySource));
          rawKey = new Uint8Array(digest);
        } else {
          rawKey = toUint8Array(this._keySource);
          if (rawKey.length !== 32) {
            throw new RangeError('AES-256-GCM key must be 32 bytes (or pass a passphrase string)');
          }
        }
        return subtle.importKey('raw', rawKey, { name: 'AES-GCM' }, false, ['encrypt', 'decrypt']);
      })();
    }
    return this._cryptoKeyPromise;
  }

  async encode(payloads) {
    const subtle = globalThis.crypto?.subtle ?? (await import('node:crypto')).webcrypto.subtle;
    const getRandomValues =
      typeof globalThis.crypto?.getRandomValues === 'function'
        ? globalThis.crypto.getRandomValues.bind(globalThis.crypto)
        : (await import('node:crypto')).webcrypto.getRandomValues.bind(
            (await import('node:crypto')).webcrypto
          );
    const cryptoKey = await this._getCryptoKey();
    const out = [];
    for (const p of payloads ?? []) {
      const nonce = new Uint8Array(12);
      getRandomValues(nonce);
      const plainBytes = encodeTemporalPayloadProto(p);
      const ctBuf = await subtle.encrypt({ name: 'AES-GCM', iv: nonce, tagLength: 128 }, cryptoKey, plainBytes);
      out.push({
        metadata: {
          encoding: this._encBytes,
          'encryption-cipher': this._cipherBytes,
          'encryption-key-id': this._keyIdBytes,
        },
        data: concatBytes([nonce, new Uint8Array(ctBuf)]),
      });
    }
    return out;
  }

  async decode(payloads) {
    const subtle = globalThis.crypto?.subtle ?? (await import('node:crypto')).webcrypto.subtle;
    const cryptoKey = await this._getCryptoKey();
    const out = [];
    for (const p of payloads ?? []) {
      const encVal = p?.metadata?.encoding;
      const encStr = encVal ? textDecoder.decode(toUint8Array(encVal)) : '';
      if (encStr !== AesGcmPayloadCodec.ENCODING) {
        out.push(p);
        continue;
      }
      const raw = toUint8Array(p.data);
      if (raw.length < 28) {
        throw new Error('Encrypted payload is truncated (missing 12-byte nonce or GCM tag)');
      }
      const nonce = raw.subarray(0, 12);
      const ciphertext = raw.subarray(12);
      const plainBuf = await subtle.decrypt(
        { name: 'AES-GCM', iv: nonce, tagLength: 128 },
        cryptoKey,
        ciphertext
      );
      out.push(decodeTemporalPayloadProto(new Uint8Array(plainBuf)));
    }
    return out;
  }
}

export async function startCodecHttpServer(
  codec,
  { host = '127.0.0.1', port = 8888, allowedOrigin = '*' } = {}
) {
  const http = await import('node:http');
  const wireToPayload = (item) => {
    const metadata = {};
    for (const [k, v] of Object.entries(item?.metadata ?? {})) {
      metadata[k] = typeof v === 'string' ? Uint8Array.from(Buffer.from(v, 'base64')) : toUint8Array(v);
    }
    const data =
      typeof item?.data === 'string'
        ? Uint8Array.from(Buffer.from(item.data, 'base64'))
        : toUint8Array(item?.data);
    return { metadata, data };
  };
  const payloadToWire = (p) => {
    const metadata = {};
    for (const [k, v] of Object.entries(p?.metadata ?? {})) {
      metadata[k] = Buffer.from(toUint8Array(v)).toString('base64');
    }
    return {
      metadata,
      data: Buffer.from(toUint8Array(p?.data)).toString('base64'),
    };
  };

  const server = http.createServer(async (req, res) => {
    res.setHeader('Access-Control-Allow-Origin', allowedOrigin);
    res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Namespace');
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }
    const pathname = (req.url || '/').split('?')[0];
    if (req.method === 'POST' && (pathname === '/encode' || pathname === '/decode')) {
      try {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}');
        const inputPayloads = (parsed.payloads ?? []).map(wireToPayload);
        const outPayloads =
          pathname === '/encode'
            ? await codec.encode(inputPayloads)
            : await codec.decode(inputPayloads);
        const body = JSON.stringify({ payloads: outPayloads.map(payloadToWire) });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(body);
      } catch (err) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: String(err?.message ?? err) }));
      }
      return;
    }
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end('{"error":"not found"}');
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });
  return server;
}

/**
 * Return `true` ONLY when `addr` targets an exact local loopback host
 * (`localhost`, `127.0.0.1`, or `::1`).
 *
 * Never matches prefix lookalikes such as `127.evil.com`, `127.0.0.2`,
 * `localhost.evil.com`, or wildcard `0.0.0.0` / `::`.
 */
export function isLoopbackHost(addr) {
  let s = String(addr ?? '').trim().toLowerCase();
  const schemeIdx = s.indexOf('://');
  if (schemeIdx !== -1) {
    s = s.slice(schemeIdx + 3);
  }
  const slashIdx = s.indexOf('/');
  if (slashIdx !== -1) {
    s = s.slice(0, slashIdx);
  }
  if (!s) return false;
  if (s.startsWith('[')) {
    const close = s.indexOf(']');
    if (close === -1) return false;
    const ipv6 = s.slice(1, close);
    return ipv6 === '::1' || ipv6 === '0:0:0:0:0:0:0:1';
  }
  const firstColon = s.indexOf(':');
  const lastColon = s.lastIndexOf(':');
  if (firstColon !== -1 && firstColon !== lastColon) {
    return s === '::1' || s === '0:0:0:0:0:0:0:1';
  }
  const host = firstColon !== -1 ? s.slice(0, firstColon) : s;
  return host === 'localhost' || host === '127.0.0.1';
}

function resolveTlsOption(tls, defaultBool) {
  if (typeof tls === 'object' && tls !== null) {
    return tls;
  }
  if (tls !== undefined) {
    return Boolean(tls);
  }
  return defaultBool;
}

export function normalizeAddress(address = '127.0.0.1:7233', tls = undefined, apiKey = undefined) {
  const trimmed = String(address).trim();
  if (trimmed.startsWith('https://')) {
    const clean = trimmed.slice('https://'.length).replace(/\/+$/, '');
    return {
      address: clean,
      tls: typeof tls === 'object' && tls !== null ? tls : tls === false ? false : true,
    };
  }
  if (trimmed.startsWith('http://')) {
    const clean = trimmed.slice('http://'.length).replace(/\/+$/, '');
    return { address: clean, tls: resolveTlsOption(tls, false) };
  }
  const clean = trimmed.replace(/\/+$/, '');
  const autoTls = clean.endsWith(':443') || (Boolean(apiKey) && !isLoopbackHost(clean));
  return {
    address: clean,
    tls: resolveTlsOption(tls, autoTls),
  };
}

export const Connection = {
  async connect(options = {}) {
    const temporalClientMod = await import('@temporalio/client');
    const {
      address,
      tls = undefined,
      apiKey,
      channelArgs,
      ...rest
    } = options;
    const resolvedApiKey =
      apiKey !== undefined ? apiKey : (getEnv('FLUX_API_KEY') ?? getEnv('TEMPORAL_API_KEY'));
    const resolvedAddress =
      address ||
      getEnv('FLUX_ADDRESS') ||
      getEnv('TEMPORAL_ADDRESS') ||
      (resolvedApiKey ? 'grpc.tryflux.dev:443' : '127.0.0.1:7233');
    const normalized = normalizeAddress(resolvedAddress, tls, resolvedApiKey);
    const connOpts = {
      ...rest,
      address: normalized.address,
      tls: normalized.tls,
      channelArgs: {
        'grpc.max_receive_message_length': 128 * 1024 * 1024,
        'grpc.max_send_message_length': 128 * 1024 * 1024,
        ...(channelArgs || {}),
      },
    };
    if (resolvedApiKey !== undefined) {
      connOpts.apiKey = resolvedApiKey;
    }
    const conn = await temporalClientMod.Connection.connect(connOpts);
    if (conn && (typeof conn === 'object' || typeof conn === 'function')) {
      Object.defineProperty(conn, TEMPORAL_CLIENT_CTOR, {
        value: temporalClientMod.Client,
        configurable: true,
        enumerable: false,
      });
    }
    return conn;
  },
};

export class Client {
  constructor(options = {}) {
    const Ctor = options?.connection?.[TEMPORAL_CLIENT_CTOR];
    if (typeof Ctor === 'function') {
      return new Ctor(options);
    }
    this.options = { namespace: 'default', ...options };
    this.connection = options.connection ?? null;
    this.workflowService = options.connection?.workflowService;
    this.workflow = options.workflow ?? {
      getHandle: (workflowId, runId) => ({
        workflowId,
        runId,
        client: this,
      }),
    };
  }

  static async connect(options = {}) {
    const {
      namespace,
      dataConverter,
      encryptionKey,
      identity,
      interceptors,
      ...connOptions
    } = options;
    if (dataConverter !== undefined && encryptionKey !== undefined) {
      throw new Error(
        'Pass either dataConverter or encryptionKey, not both. To combine them, include new AesGcmPayloadCodec(key) in dataConverter.payloadCodecs.'
      );
    }
    const resolvedNamespace =
      namespace || getEnv('FLUX_NAMESPACE') || getEnv('TEMPORAL_NAMESPACE') || 'default';
    const resolvedEncKey =
      encryptionKey !== undefined
        ? encryptionKey
        : dataConverter === undefined
          ? (getEnv('FLUX_E2EE_KEY') ?? getEnv('FLUX_E2EE_PASSPHRASE'))
          : undefined;
    const resolvedConverter =
      dataConverter !== undefined
        ? dataConverter
        : resolvedEncKey !== undefined
          ? { payloadCodecs: [new AesGcmPayloadCodec(resolvedEncKey)] }
          : undefined;
    const connection = await Connection.connect(connOptions);
    const clientOpts = { connection, namespace: resolvedNamespace };
    if (resolvedConverter !== undefined) clientOpts.dataConverter = resolvedConverter;
    if (identity !== undefined) clientOpts.identity = identity;
    if (interceptors !== undefined) clientOpts.interceptors = interceptors;
    return new Client(clientOpts);
  }
}

function validateBranchCount(branchCount) {
  if (!Number.isInteger(branchCount) || branchCount < 1 || branchCount > MAX_FORK_BRANCHES) {
    throw new RangeError(`branchCount must be an integer between 1 and ${MAX_FORK_BRANCHES}`);
  }
}

function isWorkflowHandleLike(obj) {
  if (!obj || typeof obj !== 'object') return false;
  return (
    typeof obj.workflowId === 'string' ||
    typeof obj.query === 'function' ||
    obj instanceof FluxWorkflowHandle
  );
}

function unwrapHandle(target) {
  if (target instanceof FluxWorkflowHandle) {
    return target.rawHandle;
  }
  return target;
}

function unwrapWorkflowClient(clientOrNull, fallbackHandle = null) {
  if (!clientOrNull) {
    return fallbackHandle?.client ?? null;
  }
  if (clientOrNull instanceof FluxClient) {
    return clientOrNull.rawClient?.workflow ?? clientOrNull.rawClient;
  }
  return clientOrNull.workflow ?? clientOrNull;
}

async function rawFluxQuery(
  rawHandle,
  queryName,
  payloadObj,
  explicitRunId = '',
  explicitClient = null
) {
  const wfClient = unwrapWorkflowClient(explicitClient, rawHandle) ?? rawHandle?.client;
  const wfService = wfClient?.workflowService ?? explicitClient?.workflowService;
  if (wfService?.queryWorkflow) {
    const targetRunId =
      explicitRunId ||
      rawHandle?.runId ||
      rawHandle?.resultRunId ||
      rawHandle?.firstExecutionRunId ||
      '';
    const namespace =
      wfClient?.options?.namespace ||
      explicitClient?.options?.namespace ||
      explicitClient?.namespace ||
      'default';
    const resp = await wfService.queryWorkflow({
      namespace,
      execution: {
        workflowId: rawHandle.workflowId,
        runId: targetRunId,
      },
      query: {
        queryType: queryName,
        queryArgs: {
          payloads: [
            {
              metadata: { encoding: textEncoder.encode('json/plain') },
              data: textEncoder.encode(JSON.stringify(payloadObj)),
            },
          ],
        },
      },
    });
    const firstPayload = resp?.queryResult?.payloads?.[0]?.data;
    if (!firstPayload || firstPayload.length === 0) {
      return {};
    }
    return JSON.parse(textDecoder.decode(firstPayload)) ?? {};
  }

  const raw = await rawHandle.query(queryName, payloadObj);
  return raw ?? {};
}

export async function forkWorkflow(
  handleOrClient,
  branchCountOrHandle = 16,
  optionsOrBranchCount = {},
  maybeOptions = undefined
) {
  let explicitClient = null;
  let handle;
  let branchCount;
  let options;
  if (isWorkflowHandleLike(branchCountOrHandle)) {
    explicitClient = handleOrClient;
    handle = unwrapHandle(branchCountOrHandle);
    branchCount = typeof optionsOrBranchCount === 'number' ? optionsOrBranchCount : 16;
    options =
      (typeof optionsOrBranchCount === 'object' && optionsOrBranchCount !== null
        ? optionsOrBranchCount
        : maybeOptions) ?? {};
  } else {
    handle = unwrapHandle(handleOrClient);
    branchCount = branchCountOrHandle;
    options = optionsOrBranchCount ?? {};
  }

  validateBranchCount(branchCount);
  const raw = await rawFluxQuery(
    handle,
    '__flux_fork__',
    {
      branch_count: branchCount,
      // A fork travels as a query, which may be sent twice on a retry or a leader change. The
      // server only de-duplicates forks that carry a request id, so every call gets one.
      request_id: String(options?.requestId || (await newRequestId())),
      wake_sleeping_timers: Boolean(options?.wakeSleepingTimers ?? false),
    },
    options?.runId ?? '',
    explicitClient
  );
  const childExecutions = (raw.child_executions ?? []).map((c) => ({
    workflowId: c.workflow_id,
    runId: c.run_id,
  }));
  const runIds =
    Array.isArray(raw.run_ids) && raw.run_ids.length > 0
      ? Array.from(raw.run_ids)
      : childExecutions.map((c) => c.runId);
  if (runIds.length === 0) {
    throw new Error('forkWorkflow received empty runIds response (verify server is fluxd)');
  }
  return {
    workflowId: handle?.workflowId || childExecutions[0]?.workflowId || '',
    forkLatencyNs: Number(raw.fork_latency_ns ?? 0),
    runIds,
    childExecutions,
  };
}

export async function pruneBranches(handleOrClient, runIdsOrHandle, maybeRunIds = undefined) {
  let explicitClient = null;
  let handle;
  let runIds;
  if (maybeRunIds !== undefined || isWorkflowHandleLike(runIdsOrHandle)) {
    explicitClient = handleOrClient;
    handle = unwrapHandle(runIdsOrHandle);
    runIds = maybeRunIds;
  } else {
    handle = unwrapHandle(handleOrClient);
    runIds = runIdsOrHandle;
  }

  if (runIds == null) return 0;
  if (typeof runIds === 'string' || runIds instanceof Uint8Array) {
    throw new TypeError(
      'runIds must be an iterable of runId strings, not a single string or Uint8Array'
    );
  }
  const ids = Array.from(runIds, (r) => String(r));
  if (ids.length === 0) return 0;
  const raw = await rawFluxQuery(handle, '__flux_prune__', { run_ids: ids }, '', explicitClient);
  return Number(raw.pruned_count ?? 0);
}

function extractGrpcCode(reason) {
  const direct = reason?.code ?? reason?.cause?.code ?? reason?.cause?.cause?.code;
  if (typeof direct === 'number' && Number.isInteger(direct)) {
    return direct;
  }
  let cur = reason;
  for (let depth = 0; depth < 4 && cur != null; depth++) {
    if (typeof cur.code === 'number' && Number.isInteger(cur.code)) {
      return cur.code;
    }
    cur = cur.cause;
  }
  return undefined;
}

function isTransientTransportError(reason) {
  if (!reason || typeof reason !== 'object') return false;
  if (
    reason.name === 'WorkflowFailedError' ||
    reason.name === 'WorkflowContinuedAsNewError' ||
    reason.name === 'ApplicationFailure'
  ) {
    return false;
  }
  const grpcCode = extractGrpcCode(reason);
  if (typeof grpcCode === 'number') {
    return TRANSIENT_GRPC_CODES.has(grpcCode);
  }
  const strCode =
    typeof reason.code === 'string'
      ? reason.code.toUpperCase()
      : typeof reason.cause?.code === 'string'
        ? reason.cause.code.toUpperCase()
        : '';
  if (strCode && TRANSIENT_SOCKET_CODES.has(strCode)) {
    return true;
  }
  const combinedMsg = `${reason.message ?? ''} ${reason.cause?.message ?? ''}`.toLowerCase();
  return Boolean(combinedMsg && TRANSIENT_SOCKET_PATTERNS.some((pat) => combinedMsg.includes(pat)));
}

function makeAbortError(signal) {
  return signal?.reason ?? new DOMException('bestOfN aborted', 'AbortError');
}

function throwIfAborted(signal) {
  if (signal?.aborted) {
    throw makeAbortError(signal);
  }
}

async function raceWithAbort(promise, signal) {
  throwIfAborted(signal);
  if (!signal) {
    return promise;
  }
  let onAbort;
  const abortPromise = new Promise((_, reject) => {
    onAbort = () => reject(makeAbortError(signal));
    if (signal.aborted) {
      onAbort();
    } else {
      signal.addEventListener('abort', onAbort, { once: true });
    }
  });
  try {
    return await Promise.race([promise, abortPromise]);
  } finally {
    if (onAbort) {
      signal.removeEventListener('abort', onAbort);
    }
  }
}

function compareNumberToBigInt(num, big) {
  if (num === Infinity) return 1;
  if (num === -Infinity) return -1;
  const trunc = Math.trunc(num);
  const intPart = BigInt(trunc);
  if (intPart > big) return 1;
  if (intPart < big) return -1;
  const frac = num - trunc;
  return frac > 0 ? 1 : frac < 0 ? -1 : 0;
}

/**
 * Exact comparison between `number | bigint` scores without casting `bigint` to IEEE-754 `Number`.
 */
export function compareScores(a, b) {
  if (typeof a === 'bigint' && typeof b === 'bigint') {
    return a > b ? 1 : a < b ? -1 : 0;
  }
  if (typeof a === 'number' && typeof b === 'number') {
    return a > b ? 1 : a < b ? -1 : 0;
  }
  if (typeof a === 'bigint' && typeof b === 'number') {
    return -compareNumberToBigInt(b, a);
  }
  return compareNumberToBigInt(a, b);
}

export async function selectBestBranch(client, forkedOrHandle, scoreFnOrForked, maybeOptions = {}) {
  let forkRes;
  let scoreFn;
  let options;
  let rawParentHandle = null;

  if (typeof scoreFnOrForked === 'function') {
    forkRes = forkedOrHandle;
    scoreFn = scoreFnOrForked;
    options = maybeOptions ?? {};
  } else {
    rawParentHandle = unwrapHandle(forkedOrHandle);
    forkRes = scoreFnOrForked;
    scoreFn = maybeOptions?.scoreFn;
    options = maybeOptions ?? {};
  }
  if (typeof scoreFn !== 'function') {
    throw new TypeError('scoreFn must be a function');
  }

  const wfClient = unwrapWorkflowClient(client, rawParentHandle);
  if (!wfClient || typeof wfClient.getHandle !== 'function') {
    throw new TypeError('client must be a @temporalio/client Client, WorkflowClient, or FluxClient');
  }

  const signal = options?.signal;
  throwIfAborted(signal);

  const workflowId =
    options?.workflowId ||
    rawParentHandle?.workflowId ||
    forkRes?.workflowId ||
    forkRes?.childExecutions?.[0]?.workflowId ||
    '';
  if (!workflowId) {
    throw new Error('workflowId is required to evaluate forked branches');
  }

  const runIds = Array.from(forkRes.runIds ?? []);
  const pruneTarget = runIds.length > 0 ? wfClient.getHandle(workflowId, runIds[0]) : rawParentHandle;

  const resolvedParentRunId = String(
    options?.parentRunId ||
      rawParentHandle?.runId ||
      rawParentHandle?.resultRunId ||
      rawParentHandle?.firstExecutionRunId ||
      ''
  );
  const shouldPruneParent =
    options?.pruneParent === undefined
      ? Boolean(resolvedParentRunId && !runIds.includes(resolvedParentRunId))
      : Boolean(options.pruneParent && resolvedParentRunId && !runIds.includes(resolvedParentRunId));

  // Never prune the parent workflow until after a winning branch finishes (`V3-H5`).
  let losersToPrune = Array.from(runIds);
  let transportFailed = false;
  const branchTimeoutMs =
    typeof options?.branchTimeoutMs === 'number' && options.branchTimeoutMs > 0
      ? options.branchTimeoutMs
      : 0;

  const awaitBranchWithTimeout = (bh) => {
    const basePromise = bh.result();
    if (!branchTimeoutMs) return basePromise;
    let timerId = null;
    const timeoutPromise = new Promise((_, reject) => {
      timerId = setTimeout(() => {
        reject(new Error(`Candidate branch timed out after ${branchTimeoutMs}ms`));
      }, branchTimeoutMs);
    });
    return Promise.race([basePromise, timeoutPromise]).finally(() => {
      if (timerId !== null) clearTimeout(timerId);
    });
  };

  try {
    const branchHandles = runIds.map((rid) => wfClient.getHandle(workflowId, rid));
    const settled = await raceWithAbort(
      Promise.allSettled(branchHandles.map((bh) => awaitBranchWithTimeout(bh))),
      signal
    );
    throwIfAborted(signal);

    const allResults = settled.map((s) => (s.status === 'fulfilled' ? s.value : s.reason));
    let bestIdx = -1;
    let bestScore = undefined;
    let firstErr = null;

    for (let i = 0; i < settled.length; i++) {
      throwIfAborted(signal);
      const item = settled[i];
      if (item.status !== 'fulfilled') {
        const reason = item.reason;
        if (isTransientTransportError(reason)) {
          transportFailed = true;
          losersToPrune = [];
          throw reason;
        }
        if (firstErr === null) {
          firstErr = reason ?? new Error('candidate branch failed');
        }
        continue;
      }

      let rawSc;
      try {
        rawSc = await raceWithAbort(
          Promise.resolve().then(() => scoreFn(item.value)),
          signal
        );
        throwIfAborted(signal);
        if (typeof rawSc !== 'number' && typeof rawSc !== 'bigint') {
          throw new TypeError('scoreFn must return a number or bigint');
        }
      } catch (err) {
        throwIfAborted(signal);
        if (firstErr === null) {
          firstErr = err;
        }
        continue;
      }

      if (typeof rawSc === 'number' && Number.isNaN(rawSc)) {
        continue;
      }
      if (bestIdx === -1 || compareScores(rawSc, bestScore) > 0) {
        bestScore = rawSc;
        bestIdx = i;
      }
    }

    throwIfAborted(signal);
    if (bestIdx === -1) {
      throw firstErr ?? new Error('all candidate branches failed or returned NaN scores');
    }

    const winnerRunId = runIds[bestIdx];
    const toPrune = runIds.filter((_, idx) => idx !== bestIdx);
    if (shouldPruneParent && resolvedParentRunId) {
      toPrune.push(resolvedParentRunId);
    }
    losersToPrune = [];
    const prunedCount = await pruneBranches(client, pruneTarget, toPrune);

    return {
      winnerRunId,
      winnerResult: settled[bestIdx].value,
      winnerScore: bestScore,
      forkLatencyNs: Number(forkRes.forkLatencyNs ?? 0),
      prunedCount,
      allResults,
    };
  } finally {
    if (!transportFailed && losersToPrune.length > 0) {
      try {
        await pruneBranches(client, pruneTarget, losersToPrune);
      } catch {
        // Preserve original failure/cancellation error when unwinding.
      }
    }
  }
}

export async function bestOfN(client, handle, branchCount, scoreFn, options = {}) {
  validateBranchCount(branchCount);
  const rawHandle = unwrapHandle(handle);
  const wfClient = unwrapWorkflowClient(client, rawHandle);
  if (!wfClient || typeof wfClient.getHandle !== 'function') {
    throw new TypeError('client must be a @temporalio/client Client or WorkflowClient with getHandle()');
  }
  throwIfAborted(options?.signal);

  let resolvedParentRunId = String(
    options?.runId ||
      options?.parentRunId ||
      rawHandle?.runId ||
      rawHandle?.resultRunId ||
      rawHandle?.firstExecutionRunId ||
      ''
  );
  if (!resolvedParentRunId && options?.pruneParent !== false && typeof rawHandle?.describe === 'function') {
    try {
      const desc = await rawHandle.describe();
      resolvedParentRunId = String(desc?.runId || desc?.raw?.workflowExecutionInfo?.execution?.runId || '');
    } catch {
      resolvedParentRunId = '';
    }
  }

  const forkOpts = resolvedParentRunId ? { ...options, runId: resolvedParentRunId } : options;
  const forkRes = await forkWorkflow(client, rawHandle, branchCount, forkOpts);
  return selectBestBranch(client, rawHandle, forkRes, {
    ...options,
    parentRunId: resolvedParentRunId,
    scoreFn,
    workflowId: rawHandle.workflowId,
  });
}

export async function treeSearch(client, rootHandle, scoreFn, options = {}) {
  const beamWidth = options.beamWidth ?? 2;
  const branchFactor = options.branchFactor ?? 2;
  const maxDepth = options.maxDepth ?? 2;
  const stepFn = options.stepFn ?? null;
  const signal = options.signal;
  const wakeSleepingTimers = Boolean(options.wakeSleepingTimers ?? false);
  const pruneParent = options.pruneParent ?? true;
  const branchTimeoutMs =
    typeof options.branchTimeoutMs === 'number' && options.branchTimeoutMs > 0
      ? options.branchTimeoutMs
      : 0;

  if (!Number.isInteger(beamWidth) || beamWidth < 1) {
    throw new RangeError('beamWidth must be an integer >= 1');
  }
  validateBranchCount(branchFactor);
  if (!Number.isInteger(maxDepth) || maxDepth < 1) {
    throw new RangeError('maxDepth must be an integer >= 1');
  }
  if (typeof scoreFn !== 'function') {
    throw new TypeError('scoreFn must be a function');
  }
  const rawRoot = unwrapHandle(rootHandle);
  const wfClient = unwrapWorkflowClient(client, rawRoot);
  if (!wfClient || typeof wfClient.getHandle !== 'function') {
    throw new TypeError('client must provide getHandle(workflowId, runId)');
  }
  throwIfAborted(signal);

  const workflowId = rawRoot.workflowId;
  let rootRunId = String(
    options.runId ||
      rawRoot?.runId ||
      rawRoot?.resultRunId ||
      rawRoot?.firstExecutionRunId ||
      ''
  );
  if (!rootRunId && pruneParent && typeof rawRoot?.describe === 'function') {
    try {
      const desc = await rawRoot.describe();
      rootRunId = String(desc?.runId || desc?.raw?.workflowExecutionInfo?.execution?.runId || '');
    } catch {
      rootRunId = '';
    }
  }

  const awaitResultWithTimeout = (bh) => {
    const basePromise = bh.result();
    if (!branchTimeoutMs) return basePromise;
    let timerId = null;
    const timeoutPromise = new Promise((_, reject) => {
      timerId = setTimeout(
        () => reject(new Error(`Candidate branch timed out after ${branchTimeoutMs}ms`)),
        branchTimeoutMs
      );
    });
    return Promise.race([basePromise, timeoutPromise]).finally(() => {
      if (timerId !== null) clearTimeout(timerId);
    });
  };

  let frontier = [{ runId: rootRunId, handle: rawRoot }];
  let totalForked = 0;
  let totalPruned = 0;
  let totalForkLatencyNs = 0;
  const depths = [];
  let winnerRunId = '';
  let winnerResult = undefined;
  let winnerScore = undefined;

  for (let depth = 0; depth < maxDepth; depth++) {
    throwIfAborted(signal);
    const isLast = depth === maxDepth - 1;
    const candidates = [];
    const parentsToPrune = [];
    let anchorHandle = rawRoot;

    for (let pIdx = 0; pIdx < frontier.length; pIdx++) {
      const parent = frontier[pIdx];
      const forkRes = await forkWorkflow(client, parent.handle, branchFactor, {
        requestId: `${workflowId}:tree:d${depth}:p${pIdx}:${parent.runId || 'root'}`,
        wakeSleepingTimers,
        runId: parent.runId,
      });
      totalForked += forkRes.runIds.length;
      totalForkLatencyNs += Number(forkRes.forkLatencyNs ?? 0);
      for (const rid of forkRes.runIds) {
        const bh = wfClient.getHandle(workflowId, rid);
        anchorHandle = bh;
        candidates.push({ runId: rid, handle: bh });
      }
      if (parent.runId && (depth > 0 || pruneParent) && !forkRes.runIds.includes(parent.runId)) {
        parentsToPrune.push(parent.runId);
      }
    }

    if (parentsToPrune.length > 0) {
      totalPruned += await pruneBranches(client, anchorHandle, parentsToPrune);
    }

    const evalOne = async (cand, idx) => {
      let val = undefined;
      if (typeof stepFn === 'function') {
        val = await stepFn(cand.handle, depth, idx);
      }
      if (val === undefined && (stepFn === null || isLast)) {
        val = await awaitResultWithTimeout(cand.handle);
      }
      return val;
    };

    const settled = await raceWithAbort(
      Promise.allSettled(candidates.map((c, idx) => evalOne(c, idx))),
      signal
    );
    throwIfAborted(signal);

    const scored = [];
    let firstErr = null;
    for (let i = 0; i < settled.length; i++) {
      const item = settled[i];
      const cand = candidates[i];
      if (item.status !== 'fulfilled') {
        if (isTransientTransportError(item.reason)) {
          throw item.reason;
        }
        if (firstErr === null) firstErr = item.reason ?? new Error('candidate failed');
        continue;
      }
      let sc;
      try {
        sc = await raceWithAbort(Promise.resolve().then(() => scoreFn(item.value)), signal);
        if (typeof sc !== 'number' && typeof sc !== 'bigint') {
          throw new TypeError('scoreFn must return a number or bigint');
        }
      } catch (err) {
        throwIfAborted(signal);
        if (firstErr === null) firstErr = err;
        continue;
      }
      if (typeof sc === 'number' && Number.isNaN(sc)) continue;
      scored.push({ score: sc, idx: i, runId: cand.runId, handle: cand.handle, value: item.value });
    }

    if (scored.length === 0) {
      const allRids = candidates.map((c) => c.runId);
      if (allRids.length > 0) {
        try {
          totalPruned += await pruneBranches(client, anchorHandle, allRids);
        } catch {
          // preserve firstErr
        }
      }
      throw firstErr ?? new Error(`all treeSearch candidates failed at depth ${depth}`);
    }

    scored.sort((a, b) => {
      const cmp = compareScores(b.score, a.score);
      return cmp !== 0 ? cmp : a.idx - b.idx;
    });
    const keepK = isLast ? 1 : Math.min(beamWidth, scored.length);
    const survivors = scored.slice(0, keepK);
    const survivorSet = new Set(survivors.map((s) => s.runId));
    const losers = candidates.map((c) => c.runId).filter((rid) => !survivorSet.has(rid));
    let prunedHere = 0;
    if (losers.length > 0) {
      prunedHere = await pruneBranches(client, survivors[0].handle, losers);
      totalPruned += prunedHere;
    }

    depths.push({
      depth,
      expandedCount: candidates.length,
      survivorRunIds: survivors.map((s) => s.runId),
      bestScore: survivors[0].score,
      prunedCount: prunedHere,
    });
    frontier = survivors.map((s) => ({ runId: s.runId, handle: s.handle }));
    if (isLast) {
      winnerRunId = survivors[0].runId;
      winnerResult = survivors[0].value;
      winnerScore = survivors[0].score;
    }
  }

  return {
    winnerRunId,
    winnerResult,
    winnerScore,
    totalForked,
    totalPruned,
    totalForkLatencyNs,
    depths,
  };
}

export class FluxWorkflowHandle {
  constructor(fluxClient, rawHandle) {
    this.fluxClient = fluxClient;
    this.rawHandle = rawHandle;
  }

  get workflowId() {
    return this.rawHandle.workflowId;
  }

  get runId() {
    return (
      this.rawHandle.runId ||
      this.rawHandle.resultRunId ||
      this.rawHandle.firstExecutionRunId
    );
  }

  async result() {
    return this.rawHandle.result();
  }

  async cancel() {
    return this.rawHandle.cancel();
  }

  async signal(signalName, ...args) {
    return this.rawHandle.signal(signalName, ...args);
  }

  async query(queryName, ...args) {
    return this.rawHandle.query(queryName, ...args);
  }

  async fork(branchCount = 16, options = {}) {
    return forkWorkflow(this.fluxClient, this.rawHandle, branchCount, options);
  }

  async prune(runIds) {
    return pruneBranches(this.fluxClient, this.rawHandle, runIds);
  }

  async bestOfN(branchCount, scoreFn, options = {}) {
    return bestOfN(this.fluxClient, this.rawHandle, branchCount, scoreFn, options);
  }

  async treeSearch(scoreFn, options = {}) {
    return treeSearch(this.fluxClient, this.rawHandle, scoreFn, options);
  }
}

export class FluxClient {
  constructor(rawClient, connection = null, namespace = 'default') {
    this.rawClient = rawClient;
    this.connection = connection;
    this.namespace = namespace;
    return new Proxy(this, {
      get(target, prop, receiver) {
        if (prop in target) {
          return Reflect.get(target, prop, receiver);
        }
        const raw = target.rawClient;
        if (raw && prop in raw) {
          const val = raw[prop];
          return typeof val === 'function' ? val.bind(raw) : val;
        }
        return undefined;
      },
    });
  }

  static async connect(options = {}) {
    const {
      address,
      namespace,
      apiKey,
      tls = undefined,
      metadata,
      dataConverter,
      encryptionKey,
      channelArgs,
      client,
    } = options;

    const resolvedNamespace =
      namespace || getEnv('FLUX_NAMESPACE') || getEnv('TEMPORAL_NAMESPACE') || 'default';
    if (client) {
      return new FluxClient(client, null, resolvedNamespace);
    }

    const rawClient = await Client.connect({
      address,
      namespace: resolvedNamespace,
      apiKey,
      tls,
      metadata,
      dataConverter,
      encryptionKey,
      channelArgs,
    });
    return new FluxClient(rawClient, rawClient.connection ?? null, resolvedNamespace);
  }

  async start(workflowTypeOrFunc, options) {
    const wfClient = this.rawClient.workflow ?? this.rawClient;
    const rawHandle = await wfClient.start(workflowTypeOrFunc, options);
    return new FluxWorkflowHandle(this, rawHandle);
  }

  async execute(workflowTypeOrFunc, options) {
    const wfClient = this.rawClient.workflow ?? this.rawClient;
    return wfClient.execute(workflowTypeOrFunc, options);
  }

  getHandle(workflowId, runId) {
    const wfClient = this.rawClient.workflow ?? this.rawClient;
    return new FluxWorkflowHandle(this, wfClient.getHandle(workflowId, runId));
  }

  async fork(target, branchCount = 16, options = {}) {
    const rawHandle =
      typeof target === 'string'
        ? this.getHandle(target, options?.runId).rawHandle
        : unwrapHandle(target);
    return forkWorkflow(this, rawHandle, branchCount, options);
  }

  async prune(target, runIds) {
    const rawHandle =
      typeof target === 'string' ? this.getHandle(target).rawHandle : unwrapHandle(target);
    return pruneBranches(this, rawHandle, runIds);
  }

  async bestOfN(target, branchCount, scoreFn, options = {}) {
    const rawHandle =
      typeof target === 'string' ? this.getHandle(target).rawHandle : unwrapHandle(target);
    return bestOfN(this, rawHandle, branchCount, scoreFn, options);
  }

  async treeSearch(target, scoreFn, options = {}) {
    const rawHandle =
      typeof target === 'string' ? this.getHandle(target).rawHandle : unwrapHandle(target);
    return treeSearch(this, rawHandle, scoreFn, options);
  }

  async close() {
    if (this.connection && typeof this.connection.close === 'function') {
      await this.connection.close();
    }
  }
}

export { forkWorkflow as fork, pruneBranches as prune };
