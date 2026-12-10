/**
 * `@flux-systems/temporal/agent` (Layer 2):
 * Zero-Webpack, zero-V8-isolate, single-file Durable Agent & Stateful Entity SDK for Flux.
 *
 * Compiles single-file `agent()` functions, inline lexical `await ctx.run('step', fn)` closures,
 * parallel `Promise.all([ctx.run(...), ...])` fan-out, speculative `await ctx.bestOfN(N, ...)`,
 * durable `ctx.sleep` / `ctx.waitFor` / `ctx.awakeable`, and keyed Virtual Objects (`entity()`)
 * directly onto standard Temporal `WorkflowService` gRPC commands on `fluxd`.
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash, randomUUID } from 'node:crypto';
import * as nodeHttp from 'node:http';
import * as nodeHttps from 'node:https';
import {
  AesGcmPayloadCodec,
  Client as Layer1Client,
  compareScores,
  forkWorkflow,
  pruneBranches,
} from './index.mjs';

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

const LOCAL_MARKER_NAME = '__flux_local__';
const AWAKEABLE_PREFIX = '__flux_awakeable__:';
const ENTITY_CALL_SIGNAL = '__flux_entity_call__';
const ENTITY_RESULT_QUERY = '__flux_entity_result__';
const COHORT_BARRIER_WF = '__flux_layer2_cohort_barrier__';

// Standard `temporal.api.enums.v1` numeric values (`@temporalio/proto`)
const CMD = {
  SCHEDULE_ACTIVITY_TASK: 1,
  START_TIMER: 3,
  COMPLETE_WORKFLOW_EXECUTION: 4,
  FAIL_WORKFLOW_EXECUTION: 5,
  RECORD_MARKER: 9,
  CONTINUE_AS_NEW_WORKFLOW_EXECUTION: 10,
};
const TQ_KIND_NORMAL = 1;
const QUERY_ANSWERED = 1;
const QUERY_FAILED = 2;
const FILTER_CLOSE_EVENT = 2;
const WF_STATUS_COMPLETED = 2;
const CONFLICT_USE_EXISTING = 2;
const CONFLICT_TERMINATE_EXISTING = 3;
const WFT_CAUSE_UNHANDLED = 14;

const execModeStorage = new AsyncLocalStorage();
let ioGuardInstalled = false;

export class FluxError extends Error {
  constructor(message) {
    super(message);
    this.name = 'FluxError';
  }
}

export class FluxDeterminismError extends FluxError {
  constructor(message) {
    super(message);
    this.name = 'FluxDeterminismError';
  }
}

export class FluxNondeterminismError extends FluxError {
  constructor(message) {
    super(message);
    this.name = 'FluxNondeterminismError';
  }
}

export class FluxStepError extends FluxError {
  constructor(stepName, message, errorType = 'StepFailure') {
    super(`Step '${stepName}' failed: ${message}`);
    this.name = 'FluxStepError';
    this.stepName = stepName;
    this.rawMessage = message;
    this.errorType = errorType;
  }
}

export class FluxNonRetryableError extends FluxError {
  constructor(message) {
    super(message);
    this.name = 'FluxNonRetryableError';
  }
}

export class FluxCancelledError extends FluxError {
  constructor(message) {
    super(message);
    this.name = 'FluxCancelledError';
  }
}

class SuspendTurnSignal {
  constructor() {
    this.__fluxSuspendTurn = true;
  }
}

function installIoDeterminismGuard() {
  if (ioGuardInstalled) return;
  ioGuardInstalled = true;

  if (typeof globalThis.fetch === 'function') {
    const origFetch = globalThis.fetch.bind(globalThis);
    globalThis.fetch = function guardedFetch(input, init) {
      if (execModeStorage.getStore() === 'orchestration') {
        const target = typeof input === 'string' ? input : (input?.url ?? String(input));
        return Promise.reject(
          new FluxDeterminismError(
            `[FLUX1001] Direct fetch('${target}') called outside ctx.run(). Wrap HTTP/LLM calls in \`await ctx.run('step-name', () => ...)\`.`
          )
        );
      }
      return origFetch(input, init);
    };
  }

  for (const [mod, protoName] of [
    [nodeHttp, 'http'],
    [nodeHttps, 'https'],
  ]) {
    try {
      const origReq = mod.request.bind(mod);
      const origGet = mod.get.bind(mod);
      mod.request = function guardedRequest(...args) {
        if (execModeStorage.getStore() === 'orchestration') {
          throw new FluxDeterminismError(
            `[FLUX1001] Direct ${protoName}.request() called outside ctx.run(). Wrap network I/O in \`await ctx.run('step-name', () => ...)\`.`
          );
        }
        return origReq(...args);
      };
      mod.get = function guardedGet(...args) {
        if (execModeStorage.getStore() === 'orchestration') {
          throw new FluxDeterminismError(
            `[FLUX1001] Direct ${protoName}.get() called outside ctx.run(). Wrap network I/O in \`await ctx.run('step-name', () => ...)\`.`
          );
        }
        return origGet(...args);
      };
    } catch {
      // ESM namespace exports in strict runtimes may be read-only; globalThis.fetch remains guarded.
    }
  }
}

export function parseDurationSeconds(val, defaultSec = 600) {
  if (val === undefined || val === null) return defaultSec;
  if (typeof val === 'number') return Math.max(0.001, val);
  const s = String(val).trim().toLowerCase();
  if (s.endsWith('ms')) return Math.max(0.001, Number(s.slice(0, -2)) / 1000);
  if (s.endsWith('s')) return Math.max(0.001, Number(s.slice(0, -1)));
  if (s.endsWith('m')) return Math.max(0.001, Number(s.slice(0, -1)) * 60);
  if (s.endsWith('h')) return Math.max(0.001, Number(s.slice(0, -1)) * 3600);
  if (s.endsWith('d')) return Math.max(0.001, Number(s.slice(0, -1)) * 86400);
  const parsed = Number(s);
  return Number.isFinite(parsed) ? Math.max(0.001, parsed) : defaultSec;
}

function secondsToProtoDuration(sec) {
  let whole = Math.floor(sec);
  let nanos = Math.round((sec - whole) * 1_000_000_000);
  if (nanos >= 1_000_000_000) {
    whole += 1;
    nanos -= 1_000_000_000;
  }
  if (whole === 0 && nanos === 0 && sec > 0) {
    nanos = 1_000_000;
  }
  return { seconds: whole, nanos };
}

function toBytes(val) {
  if (val instanceof Uint8Array) return val;
  if (ArrayBuffer.isView(val)) return new Uint8Array(val.buffer, val.byteOffset, val.byteLength);
  if (val instanceof ArrayBuffer) return new Uint8Array(val);
  return new Uint8Array(0);
}

function toRawSinglePayload(val) {
  if (val === undefined) {
    return {
      metadata: { encoding: textEncoder.encode('binary/null') },
      data: new Uint8Array(0),
    };
  }
  if (val instanceof Uint8Array || ArrayBuffer.isView(val) || val instanceof ArrayBuffer) {
    return {
      metadata: { encoding: textEncoder.encode('binary/plain') },
      data: toBytes(val),
    };
  }
  return {
    metadata: { encoding: textEncoder.encode('json/plain') },
    data: textEncoder.encode(JSON.stringify(val)),
  };
}

async function encodeValue(val, codec = null) {
  const raw = toRawSinglePayload(val);
  const payloads = codec ? await codec.encode([raw]) : [raw];
  return { payloads };
}

async function encodeArgs(args, codec = null) {
  if (!args || args.length === 0) return { payloads: [] };
  const rawList = Array.from(args, (item) => toRawSinglePayload(item));
  const payloads = codec ? await codec.encode(rawList) : rawList;
  return { payloads };
}

async function decodePayloads(payloadsMsg, codec = null) {
  const list = payloadsMsg?.payloads;
  if (!Array.isArray(list) || list.length === 0) return [];
  const decodedList = codec ? await codec.decode(list) : list;
  const out = [];
  for (const p of decodedList) {
    const encBytes = p?.metadata?.encoding;
    const enc = encBytes ? textDecoder.decode(toBytes(encBytes)) : 'json/plain';
    if (enc === 'binary/null') {
      out.push(undefined);
    } else if (enc === 'binary/plain') {
      out.push(new Uint8Array(toBytes(p.data)));
    } else {
      const bytes = toBytes(p?.data);
      out.push(bytes.length === 0 ? undefined : JSON.parse(textDecoder.decode(bytes)));
    }
  }
  return out;
}

async function decodeFirst(payloadsMsg, codec = null) {
  const items = await decodePayloads(payloadsMsg, codec);
  return items.length > 0 ? items[0] : undefined;
}

function getEnv(name) {
  if (typeof globalThis.process !== 'undefined' && globalThis.process?.env) {
    const v = globalThis.process.env[name];
    return typeof v === 'string' && v.length > 0 ? v : undefined;
  }
  return undefined;
}

/**
 * Define a single-file, zero-Webpack durable Flux agent.
 */
export function agent(nameOrFn, maybeFn) {
  if (typeof nameOrFn === 'function') {
    const inferred = nameOrFn.name;
    if (!inferred) {
      throw new TypeError("Anonymous functions passed to agent() must specify an explicit name: agent('myAgent', async (ctx) => ...)");
    }
    return { kind: 'agent', name: inferred, fn: nameOrFn };
  }
  if (typeof nameOrFn !== 'string' || !nameOrFn.trim() || typeof maybeFn !== 'function') {
    throw new TypeError("Usage: agent('agentName', async (ctx, ...args) => ...)");
  }
  return { kind: 'agent', name: nameOrFn.trim(), fn: maybeFn };
}

/**
 * Define a keyed stateful Virtual Object (`entity()`) with single-writer `handlers`,
 * concurrent lock-free `shared` queries, and automatic `ContinueAsNew` history compaction.
 */
export function entity(name, spec) {
  if (typeof name !== 'string' || !name.trim()) {
    throw new TypeError('entity() requires a non-empty entity name');
  }
  if (!spec || typeof spec !== 'object') {
    throw new TypeError('entity() requires a specification object { initialState, handlers, shared, compactEvery }');
  }
  return {
    kind: 'entity',
    name: name.trim(),
    initialState: typeof spec.initialState === 'function' ? spec.initialState : () => ({}),
    compactEvery: Math.max(1, Number(spec.compactEvery ?? 200)),
    handlers: spec.handlers ?? {},
    shared: spec.shared ?? {},
  };
}

async function parseHistory(events, wfId, runId, wfTypeHint, codec) {
  const parsed = {
    workflowType: wfTypeHint || '',
    workflowId: wfId,
    runId,
    startedMs: 0,
    inputArgs: [],
    actById: new Map(), // activityId -> { name, schedEvKey }
    actCompleted: new Map(), // schedEvKey -> Payloads | null
    actFailed: new Map(), // schedEvKey -> { message, type }
    markersById: new Map(), // seq -> { name, ok, error, result }
    timersStarted: new Set(),
    timersFired: new Set(),
    signals: [], // Array<{ name, value }>
    cancelRequested: false,
  };

  for (const ev of events ?? []) {
    const evKey = String(ev.eventId ?? '');
    if (ev.workflowExecutionStartedEventAttributes) {
      const a = ev.workflowExecutionStartedEventAttributes;
      if (a.workflowType?.name) parsed.workflowType = a.workflowType.name;
      if (ev.eventTime) {
        const sec = Number(ev.eventTime.seconds ?? 0);
        const nanos = Number(ev.eventTime.nanos ?? 0);
        parsed.startedMs = sec * 1000 + Math.floor(nanos / 1_000_000);
      }
      parsed.inputArgs = await decodePayloads(a.input, codec);
    } else if (ev.activityTaskScheduledEventAttributes) {
      const a = ev.activityTaskScheduledEventAttributes;
      parsed.actById.set(String(a.activityId ?? ''), {
        name: a.activityType?.name ?? '',
        schedEvKey: evKey,
      });
    } else if (ev.activityTaskCompletedEventAttributes) {
      const a = ev.activityTaskCompletedEventAttributes;
      parsed.actCompleted.set(String(a.scheduledEventId ?? ''), a.result ?? null);
    } else if (ev.activityTaskFailedEventAttributes) {
      const a = ev.activityTaskFailedEventAttributes;
      parsed.actFailed.set(String(a.scheduledEventId ?? ''), {
        message: a.failure?.message || 'activity failed',
        type: a.failure?.applicationFailureInfo?.type || 'StepFailure',
      });
    } else if (ev.activityTaskTimedOutEventAttributes) {
      const a = ev.activityTaskTimedOutEventAttributes;
      parsed.actFailed.set(String(a.scheduledEventId ?? ''), {
        message: a.failure?.message || 'activity timed out',
        type: 'TimeoutError',
      });
    } else if (ev.activityTaskCanceledEventAttributes) {
      const a = ev.activityTaskCanceledEventAttributes;
      parsed.actFailed.set(String(a.scheduledEventId ?? ''), {
        message: 'activity canceled',
        type: 'CancelledError',
      });
    } else if (ev.markerRecordedEventAttributes) {
      const a = ev.markerRecordedEventAttributes;
      if (a.markerName === LOCAL_MARKER_NAME && a.details?.meta) {
        const metaObj = await decodeFirst(a.details.meta, null);
        const resVal = a.details.result ? await decodeFirst(a.details.result, codec) : undefined;
        if (metaObj && typeof metaObj === 'object' && metaObj.seq !== undefined) {
          parsed.markersById.set(String(metaObj.seq), {
            name: String(metaObj.name ?? ''),
            ok: Boolean(metaObj.ok ?? true),
            error: String(metaObj.error ?? ''),
            result: resVal,
          });
        }
      }
    } else if (ev.timerStartedEventAttributes) {
      parsed.timersStarted.add(String(ev.timerStartedEventAttributes.timerId ?? ''));
    } else if (ev.timerFiredEventAttributes) {
      parsed.timersFired.add(String(ev.timerFiredEventAttributes.timerId ?? ''));
    } else if (ev.workflowExecutionSignaledEventAttributes) {
      const a = ev.workflowExecutionSignaledEventAttributes;
      const sigVal = await decodeFirst(a.input, codec);
      parsed.signals.push({ name: String(a.signalName ?? ''), value: sigVal });
    } else if (ev.workflowExecutionCancelRequestedEventAttributes) {
      parsed.cancelRequested = true;
    }
  }

  return parsed;
}

async function waitUntilTimerStartedJs(client, workflowId, runId, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  const wfs = client.workflowService;
  while (Date.now() < deadline) {
    const hist = await wfs.getWorkflowExecutionHistory({
      namespace: client.namespace,
      execution: { workflowId, runId },
    });
    const events = hist?.history?.events ?? [];
    if (events.some((e) => Boolean(e.timerStartedEventAttributes))) {
      return;
    }
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new TimeoutErrorCompat(`Timed out waiting for cohort barrier timer on ${workflowId}/${runId}`);
}

class TimeoutErrorCompat extends FluxError {
  constructor(message) {
    super(message);
    this.name = 'TimeoutError';
  }
}

export class Context {
  constructor({ parsed, namespace, taskQueue, codec, hotClosures, client, hydrateTargetSeq = null }) {
    this._parsed = parsed;
    this._namespace = namespace;
    this._taskQueue = taskQueue;
    this._codec = codec;
    this._hotClosures = hotClosures;
    this._client = client;
    this._hydrateTargetSeq = hydrateTargetSeq;
    this.hydratedClosure = null;

    this._seq = 0;
    this._signalConsumed = new Set();
    this._queryHandlers = new Map();
    this._commands = [];
    this._continueAsNewArgs = null;
    this._activeLocalIo = 0;
    this._parkedCount = 0;
    this._resolveParked = null;
    this._parkedPromise = new Promise((res) => {
      this._resolveParked = res;
    });
  }

  get workflowId() {
    return this._parsed.workflowId;
  }

  get runId() {
    return this._parsed.runId;
  }

  get namespace() {
    return this._namespace;
  }

  get taskQueue() {
    return this._taskQueue;
  }

  get isCancelRequested() {
    return this._parsed.cancelRequested;
  }

  setQueryHandler(name, fn) {
    this._queryHandlers.set(name, fn);
  }

  _nextSeqStr() {
    this._seq += 1;
    return String(this._seq);
  }

  now() {
    const baseMs = this._parsed.startedMs > 0 ? this._parsed.startedMs : 1767225600000;
    return new Date(baseMs + this._seq);
  }

  uuid() {
    const buf = createHash('sha256')
      .update(`${this._parsed.runId}:uuid:${this._nextSeqStr()}`)
      .digest()
      .subarray(0, 16);
    const b = Uint8Array.from(buf);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    const hex = Buffer.from(b).toString('hex');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
  }

  random() {
    const buf = createHash('sha256')
      .update(`${this._parsed.runId}:rng:${this._nextSeqStr()}`)
      .digest();
    const uint32 = buf.readUInt32LE(0);
    return uint32 / 0x1_0000_0000;
  }

  async run(stepName, fn, options = {}) {
    const { retries = 3, timeout = '10m', local = false, taskQueue = undefined } = options;
    const stepId = this._nextSeqStr();

    if (this._hydrateTargetSeq === stepId) {
      this.hydratedClosure = fn;
      throw new SuspendTurnSignal();
    }

    // 1. Local marker replay check
    if (this._parsed.markersById.has(stepId)) {
      const rec = this._parsed.markersById.get(stepId);
      if (rec.name !== stepName) {
        throw new FluxNondeterminismError(
          `[FLUX1100] Replay cursor mismatch at local step #${stepId}: recorded history has '${rec.name}', but current code called '${stepName}'.`
        );
      }
      if (!rec.ok) {
        throw new FluxStepError(stepName, rec.error || 'local step failed');
      }
      return rec.result;
    }

    // 2. Scheduled activity replay check
    if (this._parsed.actById.has(stepId)) {
      const { name: recName, schedEvKey } = this._parsed.actById.get(stepId);
      if (local || recName !== stepName) {
        throw new FluxNondeterminismError(
          `[FLUX1100] Replay cursor mismatch at step #${stepId}: recorded history has '${recName}', but current code called '${stepName}'${local ? ' (local: true)' : ''}.`
        );
      }
      if (this._parsed.actCompleted.has(schedEvKey)) {
        this._activeLocalIo += 1;
        try {
          return await decodeFirst(this._parsed.actCompleted.get(schedEvKey), this._codec);
        } finally {
          this._activeLocalIo -= 1;
        }
      }
      if (this._parsed.actFailed.has(schedEvKey)) {
        const { message, type } = this._parsed.actFailed.get(schedEvKey);
        throw new FluxStepError(stepName, message, type);
      }
      const key = `${this._parsed.runId}:${stepId}`;
      if (!this._hotClosures.has(key)) {
        this._hotClosures.set(key, fn);
      }
      return this._parkUnresolved();
    }

    // 3. Brand-new step
    if (this._hydrateTargetSeq !== null) {
      throw new FluxNondeterminismError(
        `[FLUX1100] Cannot hydrate target step #${this._hydrateTargetSeq}: reached unrecorded step #${stepId} ('${stepName}') first.`
      );
    }

    if (local) {
      this._activeLocalIo += 1;
      try {
        const val = await execModeStorage.run('step', async () => await fn());
        const metaPl = await encodeValue({ seq: stepId, name: stepName, ok: true }, null);
        const resPl = await encodeValue(val, this._codec);
        this._commands.push({
          commandType: CMD.RECORD_MARKER,
          recordMarkerCommandAttributes: {
            markerName: LOCAL_MARKER_NAME,
            details: { meta: metaPl, result: resPl },
          },
        });
        return val;
      } catch (err) {
        const msg = String(err?.message ?? err);
        const metaPl = await encodeValue({ seq: stepId, name: stepName, ok: false, error: msg }, null);
        this._commands.push({
          commandType: CMD.RECORD_MARKER,
          recordMarkerCommandAttributes: {
            markerName: LOCAL_MARKER_NAME,
            details: { meta: metaPl },
          },
        });
        throw new FluxStepError(stepName, msg, err?.name || 'Error');
      } finally {
        this._activeLocalIo -= 1;
      }
    }

    const timeoutSec = parseDurationSeconds(timeout, 600);
    const hbSec = timeoutSec >= 15 ? Math.min(30, Math.max(10, timeoutSec / 2)) : 0;
    this._hotClosures.set(`${this._parsed.runId}:${stepId}`, fn);

    const stepEnvelope = toRawSinglePayload({
      __flux_inline__: true,
      wf_type: this._parsed.workflowType,
      wf_id: this._parsed.workflowId,
      run_id: this._parsed.runId,
      seq: stepId,
      step_name: stepName,
    });

    const schedAttrs = {
      activityId: stepId,
      activityType: { name: stepName },
      taskQueue: { name: taskQueue || this._taskQueue, kind: TQ_KIND_NORMAL },
      input: { payloads: [stepEnvelope] },
      startToCloseTimeout: secondsToProtoDuration(timeoutSec),
      retryPolicy: {
        initialInterval: secondsToProtoDuration(0.1),
        backoffCoefficient: 2.0,
        maximumInterval: secondsToProtoDuration(10.0),
        maximumAttempts: Math.max(1, Math.trunc(retries) + 1),
      },
    };
    if (hbSec > 0) {
      schedAttrs.heartbeatTimeout = secondsToProtoDuration(hbSec);
    }

    this._commands.push({
      commandType: CMD.SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: schedAttrs,
    });
    return this._parkUnresolved();
  }

  async sleep(duration) {
    const stepId = this._nextSeqStr();
    const timerId = `t-${stepId}`;
    if (this._parsed.timersFired.has(timerId)) {
      return;
    }
    if (!this._parsed.timersStarted.has(timerId)) {
      const sec = parseDurationSeconds(duration, 1);
      this._commands.push({
        commandType: CMD.START_TIMER,
        startTimerCommandAttributes: {
          timerId,
          startToFireTimeout: secondsToProtoDuration(sec),
        },
      });
    }
    return this._parkUnresolved();
  }

  _tryPopSignal(signalName) {
    for (let i = 0; i < this._parsed.signals.length; i++) {
      if (!this._signalConsumed.has(i) && this._parsed.signals[i].name === signalName) {
        this._signalConsumed.add(i);
        return { found: true, value: this._parsed.signals[i].value };
      }
    }
    return { found: false, value: undefined };
  }

  async waitFor(signalName, options = {}) {
    const stepId = this._nextSeqStr();
    const { found, value } = this._tryPopSignal(signalName);
    if (found) return value;

    if (options.timeout !== undefined && options.timeout !== null) {
      const timerId = `sig-to-${stepId}`;
      if (this._parsed.timersFired.has(timerId)) {
        throw new TimeoutErrorCompat(`Timed out waiting for signal '${signalName}'`);
      }
      if (!this._parsed.timersStarted.has(timerId)) {
        const sec = parseDurationSeconds(options.timeout, 3600);
        this._commands.push({
          commandType: CMD.START_TIMER,
          startTimerCommandAttributes: {
            timerId,
            startToFireTimeout: secondsToProtoDuration(sec),
          },
        });
      }
    }
    return this._parkUnresolved();
  }

  awakeable(options = {}) {
    const stepId = this._nextSeqStr();
    const sigName = `${AWAKEABLE_PREFIX}${stepId}`;
    const tokenObj = {
      ns: this._namespace,
      wf: this._parsed.workflowId,
      run: this._parsed.runId,
      sig: sigName,
    };
    const token = Buffer.from(JSON.stringify(tokenObj), 'utf8').toString('base64url');

    const self = this;
    const lazyThenable = {
      then(onFulfilled, onRejected) {
        return (async () => {
          const { found, value } = self._tryPopSignal(sigName);
          if (found) {
            if (value && typeof value === 'object' && value.__flux_awakeable_rejected__) {
              throw new FluxStepError('awakeable', String(value.reason || 'awakeable rejected'));
            }
            return value && typeof value === 'object' && 'value' in value ? value.value : value;
          }
          if (options.timeout !== undefined && options.timeout !== null) {
            const timerId = `awk-to-${stepId}`;
            if (self._parsed.timersFired.has(timerId)) {
              throw new TimeoutErrorCompat(`Timed out waiting for awakeable #${stepId}`);
            }
            if (!self._parsed.timersStarted.has(timerId)) {
              const sec = parseDurationSeconds(options.timeout, 3600);
              self._commands.push({
                commandType: CMD.START_TIMER,
                startTimerCommandAttributes: {
                  timerId,
                  startToFireTimeout: secondsToProtoDuration(sec),
                },
              });
            }
          }
          return self._parkUnresolved();
        })().then(onFulfilled, onRejected);
      },
    };
    return [token, lazyThenable];
  }

  async bestOfN(branchCount, candidateFn, options = {}) {
    if (!Number.isInteger(branchCount) || branchCount < 1 || branchCount > 128) {
      throw new RangeError('branchCount must be an integer between 1 and 128');
    }
    const scoreFn = options.score;
    if (typeof scoreFn !== 'function') {
      throw new TypeError('ctx.bestOfN requires `{ score: (candidate) => number }`');
    }
    const cohortSuffix = this.uuid().replace(/-/g, '').slice(0, 12);
    const cohortWfId = `${this._parsed.workflowId}__bon_${cohortSuffix}`;

    const rawDict = await this.run(
      `best_of_n[${branchCount}]`,
      async () => {
        const wfs = this._client.workflowService;
        const rawTemporalClient = this._client.temporalClient;
        const startResp = await wfs.startWorkflowExecution({
          namespace: this._namespace,
          workflowId: cohortWfId,
          workflowType: { name: COHORT_BARRIER_WF },
          taskQueue: { name: this._taskQueue, kind: TQ_KIND_NORMAL },
          input: await encodeArgs([{ parent: this._parsed.workflowId }], null),
          requestId: `${cohortWfId}:start`,
          workflowIdConflictPolicy: CONFLICT_TERMINATE_EXISTING,
        });
        const parentRunId = startResp.runId;
        await waitUntilTimerStartedJs(this._client, cohortWfId, parentRunId, 10_000);

        const parentHandle = rawTemporalClient.workflow.getHandle(cohortWfId, parentRunId);
        const forkRes = await forkWorkflow(rawTemporalClient, parentHandle, branchCount, {
          requestId: `${cohortWfId}:fork`,
          wakeSleepingTimers: true,
          runId: parentRunId,
        });

        try {
          await pruneBranches(rawTemporalClient, parentHandle, [parentRunId]);
        } catch {
          // Best-effort parent cleanup
        }

        const runSingleBranch = async (idx, branchRunId) => {
          const val = await candidateFn(idx);
          await wfs.signalWorkflowExecution({
            namespace: this._namespace,
            workflowExecution: { workflowId: cohortWfId, runId: branchRunId },
            signalName: 'complete_branch',
            input: await encodeArgs([val], this._codec),
            requestId: `${cohortWfId}:done:${idx}`,
          });
          for (let poll = 0; poll < 200; poll++) {
            const desc = await wfs.describeWorkflowExecution({
              namespace: this._namespace,
              execution: { workflowId: cohortWfId, runId: branchRunId },
            });
            if (desc?.workflowExecutionInfo?.status === WF_STATUS_COMPLETED) {
              break;
            }
            await new Promise((r) => setTimeout(r, 15));
          }
          return val;
        };

        const settled = await Promise.allSettled(
          forkRes.runIds.map((rid, i) => runSingleBranch(i, rid))
        );

        let winnerIdx = -1;
        let bestScore = undefined;
        let firstErr = null;
        const cleanResults = [];

        for (let i = 0; i < settled.length; i++) {
          const item = settled[i];
          if (item.status === 'rejected') {
            if (!firstErr) firstErr = item.reason;
            cleanResults.push(null);
            continue;
          }
          cleanResults.push(item.value);
          const sc = await scoreFn(item.value);
          if (typeof sc === 'number' && Number.isNaN(sc)) continue;
          if (winnerIdx === -1 || compareScores(sc, bestScore) > 0) {
            bestScore = sc;
            winnerIdx = i;
          }
        }

        const anchorH = rawTemporalClient.workflow.getHandle(cohortWfId, forkRes.runIds[0]);
        if (winnerIdx === -1) {
          await pruneBranches(rawTemporalClient, anchorH, forkRes.runIds);
          throw firstErr || new FluxError('All bestOfN candidate branches failed or returned NaN scores');
        }

        const winnerRunId = forkRes.runIds[winnerIdx];
        const losers = forkRes.runIds.filter((_, i) => i !== winnerIdx);
        const prunedCount =
          losers.length > 0
            ? await pruneBranches(
                rawTemporalClient,
                rawTemporalClient.workflow.getHandle(cohortWfId, winnerRunId),
                losers
              )
            : 0;

        return {
          winner: cleanResults[winnerIdx],
          winnerScore: typeof bestScore === 'bigint' ? Number(bestScore) : bestScore,
          winnerRunId,
          forkLatencyNs: forkRes.forkLatencyNs,
          prunedCount,
          allResults: cleanResults,
        };
      },
      { retries: 1, timeout: options.timeout ?? '10m' }
    );

    return rawDict;
  }

  continueAsNew(...args) {
    this._continueAsNewArgs = args;
    throw new SuspendTurnSignal();
  }

  _parkUnresolved() {
    this._parkedCount += 1;
    this._resolveParked();
    return new Promise(() => {});
  }
}

export class AgentHandle {
  constructor(client, workflowId, runId) {
    this.client = client;
    this.workflowId = workflowId;
    this.runId = runId;
  }

  async result(options = {}) {
    return this.client._awaitWorkflowResult(this.workflowId, this.runId, options);
  }

  async signal(signalName, payload = undefined) {
    return this.client.signal(this.workflowId, signalName, payload, { runId: this.runId });
  }

  async query(queryName, ...args) {
    return this.client.query(this.workflowId, queryName, ...args, { runId: this.runId });
  }

  async cancel() {
    await this.client.workflowService.requestCancelWorkflowExecution({
      namespace: this.client.namespace,
      workflowExecution: { workflowId: this.workflowId, runId: this.runId },
      requestId: randomUUID(),
    });
  }
}

function createEntityProxy(client, entityDef, key, taskQueue = 'default') {
  const strKey = String(key);
  const workflowId = `entity:${entityDef.name}:${strKey}`;
  const wfTypeName = `entity:${entityDef.name}`;
  const proxy = { workflowId, key: strKey };

  for (const hName of Object.keys(entityDef.handlers)) {
    proxy[hName] = async (...args) => {
      const callId = randomUUID().replace(/-/g, '');
      const initPayload = await encodeArgs([{ key: strKey }], client.codec);
      const sigPayload = await encodeArgs(
        [{ call_id: callId, handler: hName, args }],
        client.codec
      );
      await client.workflowService.signalWithStartWorkflowExecution({
        namespace: client.namespace,
        workflowId,
        workflowType: { name: wfTypeName },
        taskQueue: { name: taskQueue, kind: TQ_KIND_NORMAL },
        input: initPayload,
        signalName: ENTITY_CALL_SIGNAL,
        signalInput: sigPayload,
        requestId: callId,
        workflowIdConflictPolicy: CONFLICT_USE_EXISTING,
      });

      const deadline = Date.now() + 120_000;
      while (Date.now() < deadline) {
        try {
          const res = await client.query(workflowId, ENTITY_RESULT_QUERY, callId);
          if (res && typeof res === 'object' && res.done) {
            if (!res.ok) {
              throw new FluxStepError(hName, String(res.error || 'entity handler failed'));
            }
            return res.result;
          }
        } catch (err) {
          const code = err?.code ?? err?.cause?.code;
          // 4=DEADLINE_EXCEEDED, 5=NOT_FOUND, 9=FAILED_PRECONDITION, 14=UNAVAILABLE
          if (code !== undefined && ![4, 5, 9, 14].includes(code)) {
            throw err;
          }
        }
        await new Promise((r) => setTimeout(r, 20));
      }
      throw new TimeoutErrorCompat(`Timed out waiting for ${entityDef.name}.${hName}('${strKey}')`);
    };
  }

  for (const sName of Object.keys(entityDef.shared)) {
    proxy[sName] = async (...args) => client.query(workflowId, sName, ...args);
  }

  return proxy;
}

export class FluxAgentClient {
  constructor(temporalClient, codec = null) {
    this.temporalClient = temporalClient;
    this.codec = codec;
  }

  get namespace() {
    return this.temporalClient?.options?.namespace || 'default';
  }

  get workflowService() {
    return (
      this.temporalClient?.workflowService ??
      this.temporalClient?.connection?.workflowService ??
      this.temporalClient?.workflow?.workflowService
    );
  }

  static async connect(options = {}) {
    const resolvedEncKey =
      options.encryptionKey !== undefined
        ? options.encryptionKey
        : (getEnv('FLUX_E2EE_KEY') ?? getEnv('FLUX_E2EE_PASSPHRASE'));
    const codec = resolvedEncKey !== undefined ? new AesGcmPayloadCodec(resolvedEncKey) : null;
    const tClient = await Layer1Client.connect({
      ...options,
      ...(resolvedEncKey !== undefined && options.dataConverter === undefined
        ? { encryptionKey: resolvedEncKey }
        : {}),
    });
    return new FluxAgentClient(tClient, codec);
  }

  async start(agentOrName, ...rest) {
    const wfName = typeof agentOrName === 'string' ? agentOrName : agentOrName?.name;
    if (!wfName) {
      throw new TypeError('client.start() requires an agent() definition or workflow name string');
    }
    let args = rest;
    let opts = {};
    if (
      rest.length > 0 &&
      rest[rest.length - 1] &&
      typeof rest[rest.length - 1] === 'object' &&
      rest[rest.length - 1].__fluxStartOpts === true
    ) {
      opts = rest[rest.length - 1];
      args = rest.slice(0, -1);
    }
    const wfId = opts.id || `${wfName}-${randomUUID().replace(/-/g, '').slice(0, 10)}`;
    const taskQueue = opts.taskQueue || 'default';
    const resp = await this.workflowService.startWorkflowExecution({
      namespace: this.namespace,
      workflowId: wfId,
      workflowType: { name: wfName },
      taskQueue: { name: taskQueue, kind: TQ_KIND_NORMAL },
      input: await encodeArgs(args, this.codec),
      requestId: opts.requestId || randomUUID(),
    });
    return new AgentHandle(this, wfId, resp.runId);
  }

  async startWithOptions(agentOrName, options = {}, ...args) {
    return this.start(agentOrName, ...args, { ...options, __fluxStartOpts: true });
  }

  async run(agentOrName, ...args) {
    const handle = await this.start(agentOrName, ...args);
    return handle.result();
  }

  async runWithOptions(agentOrName, options = {}, ...args) {
    const handle = await this.startWithOptions(agentOrName, options, ...args);
    return handle.result({ timeoutMs: options.timeoutMs });
  }

  getHandle(workflowId, runId = '') {
    return new AgentHandle(this, workflowId, runId);
  }

  entity(entityDef, key, options = {}) {
    return createEntityProxy(this, entityDef, key, options.taskQueue || 'default');
  }

  async signal(workflowId, signalName, payload = undefined, options = {}) {
    await this.workflowService.signalWorkflowExecution({
      namespace: this.namespace,
      workflowExecution: { workflowId, runId: options.runId || '' },
      signalName,
      input: await encodeArgs([payload], this.codec),
      requestId: randomUUID(),
    });
  }

  async query(workflowId, queryName, ...rest) {
    let args = rest;
    let runId = '';
    if (
      rest.length > 0 &&
      rest[rest.length - 1] &&
      typeof rest[rest.length - 1] === 'object' &&
      Object.prototype.hasOwnProperty.call(rest[rest.length - 1], 'runId') &&
      Object.keys(rest[rest.length - 1]).length === 1
    ) {
      runId = rest[rest.length - 1].runId || '';
      args = rest.slice(0, -1);
    }
    const resp = await this.workflowService.queryWorkflow({
      namespace: this.namespace,
      execution: { workflowId, runId },
      query: {
        queryType: queryName,
        queryArgs: await encodeArgs(args, this.codec),
      },
    });
    return decodeFirst(resp?.queryResult, this.codec);
  }

  async resolveAwakeable(token, value = undefined) {
    const info = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
    await this.signal(
      info.wf,
      info.sig,
      { __flux_awakeable_rejected__: false, value },
      { runId: info.run || '' }
    );
  }

  async rejectAwakeable(token, reason) {
    const info = JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
    await this.signal(
      info.wf,
      info.sig,
      { __flux_awakeable_rejected__: true, reason: String(reason) },
      { runId: info.run || '' }
    );
  }

  async _awaitWorkflowResult(workflowId, runId = '', options = {}) {
    let curRun = runId || '';
    const deadline = options.timeoutMs ? Date.now() + options.timeoutMs : null;
    const conn = this.temporalClient?.connection;
    while (true) {
      if (deadline !== null && Date.now() >= deadline) {
        throw new TimeoutErrorCompat(`Timed out awaiting workflow '${workflowId}'`);
      }
      let resp;
      try {
        const fetchClose = () =>
          this.workflowService.getWorkflowExecutionHistory({
            namespace: this.namespace,
            execution: { workflowId, runId: curRun },
            waitNewEvent: true,
            historyEventFilterType: FILTER_CLOSE_EVENT,
          });
        resp =
          deadline !== null && conn && typeof conn.withDeadline === 'function'
            ? await conn.withDeadline(deadline, fetchClose)
            : await fetchClose();
      } catch (err) {
        const code = err?.code ?? err?.cause?.code;
        if (deadline !== null && (code === 4 || Date.now() >= deadline)) {
          throw new TimeoutErrorCompat(`Timed out awaiting workflow '${workflowId}'`);
        }
        throw err;
      }
      const events = resp?.history?.events ?? [];
      if (events.length > 0) {
        const ev = events[events.length - 1];
        if (ev.workflowExecutionCompletedEventAttributes) {
          return decodeFirst(ev.workflowExecutionCompletedEventAttributes.result, this.codec);
        }
        if (ev.workflowExecutionContinuedAsNewEventAttributes) {
          curRun = ev.workflowExecutionContinuedAsNewEventAttributes.newExecutionRunId;
          continue;
        }
        if (ev.workflowExecutionFailedEventAttributes) {
          const f = ev.workflowExecutionFailedEventAttributes.failure;
          const msg = f?.message || 'workflow failed';
          const fType = f?.applicationFailureInfo?.type || 'WorkflowFailure';
          if (fType === 'FluxDeterminismError') throw new FluxDeterminismError(msg);
          if (fType === 'FluxNondeterminismError') throw new FluxNondeterminismError(msg);
          throw new FluxError(`${fType}: ${msg}`);
        }
        if (ev.workflowExecutionCanceledEventAttributes) {
          throw new FluxCancelledError(`Workflow '${workflowId}' was canceled`);
        }
        if (ev.workflowExecutionTerminatedEventAttributes) {
          const reason = ev.workflowExecutionTerminatedEventAttributes.reason || 'terminated';
          throw new FluxError(`Workflow '${workflowId}' terminated: ${reason}`);
        }
        if (ev.workflowExecutionTimedOutEventAttributes) {
          throw new TimeoutErrorCompat(`Workflow '${workflowId}' timed out`);
        }
      }
      await new Promise((r) => setTimeout(r, 15));
    }
  }

  async close() {
    if (this.temporalClient?.connection?.close) {
      await this.temporalClient.connection.close();
    }
  }
}

export const Client = FluxAgentClient;

function compileEntityToAgent(entityDef) {
  const wfName = `entity:${entityDef.name}`;
  return {
    kind: 'agent',
    name: wfName,
    fn: async (ctx, initEnvelope = null) => {
      const env = initEnvelope && typeof initEnvelope === 'object' ? initEnvelope : {};
      let state = 'state' in env ? env.state : entityDef.initialState();
      const recentCalls = { ...(env.recent_calls || {}) };
      const selfObj = {
        key: env.key || '',
        get state() {
          return state;
        },
        set state(next) {
          state = next;
        },
      };
      let turnsInRun = 0;

      ctx.setQueryHandler(ENTITY_RESULT_QUERY, (callId) => {
        return recentCalls[String(callId)] ?? { done: false };
      });
      for (const [sName, sFn] of Object.entries(entityDef.shared)) {
        ctx.setQueryHandler(sName, (...qArgs) => sFn.call(selfObj, selfObj.state, ...qArgs));
      }

      while (true) {
        const req = await ctx.waitFor(ENTITY_CALL_SIGNAL);
        if (!req || typeof req !== 'object') continue;
        const callId = String(req.call_id || '');
        if (callId && recentCalls[callId]) continue;

        const hName = String(req.handler || '');
        const hArgs = Array.isArray(req.args) ? req.args : [];
        const hFn = entityDef.handlers[hName];
        if (typeof hFn !== 'function') {
          recentCalls[callId] = {
            done: true,
            ok: false,
            error: `Unknown handler '${hName}' on entity '${entityDef.name}'`,
          };
          continue;
        }

        try {
          const out = await hFn.call(selfObj, ctx, ...hArgs);
          recentCalls[callId] = { done: true, ok: true, result: out };
        } catch (err) {
          if (err?.__fluxSuspendTurn) throw err;
          recentCalls[callId] = { done: true, ok: false, error: String(err?.message ?? err) };
        }

        const keys = Object.keys(recentCalls);
        if (keys.length > 128) {
          delete recentCalls[keys[0]];
        }

        turnsInRun += 1;
        const hasMoreQueued = ctx._parsed.signals.some(
          (s, idx) => !ctx._signalConsumed.has(idx) && s.name === ENTITY_CALL_SIGNAL
        );
        if (turnsInRun >= entityDef.compactEvery && !hasMoreQueued) {
          ctx.continueAsNew({
            key: selfObj.key,
            state: selfObj.state,
            recent_calls: recentCalls,
          });
        }
      }
    },
  };
}

function buildCohortBarrierAgent() {
  return {
    kind: 'agent',
    name: COHORT_BARRIER_WF,
    fn: async (ctx) => {
      await ctx.sleep('365d');
      return ctx.waitFor('complete_branch', { timeout: '1h' });
    },
  };
}

export class Worker {
  constructor(client, items = [], options = {}) {
    installIoDeterminismGuard();
    this.client = client;
    this.taskQueue = options.taskQueue || 'default';
    this.workflowPollers = Math.max(1, Number(options.workflowPollers ?? 2));
    this.activityPollers = Math.max(1, Number(options.activityPollers ?? 4));
    this.identity =
      options.identity || `flux-ts-${process.pid}-${randomUUID().replace(/-/g, '').slice(0, 6)}`;
    this._hotClosures = new Map();
    this._agents = new Map([[COHORT_BARRIER_WF, buildCohortBarrierAgent()]]);
    this._stopped = false;
    this._bgPromise = null;
    this._pollAbort = null;

    for (const item of items) {
      if (item?.kind === 'agent') {
        this._agents.set(item.name, item);
      } else if (item?.kind === 'entity') {
        const compiled = compileEntityToAgent(item);
        this._agents.set(compiled.name, compiled);
      } else if (typeof item === 'function') {
        const ad = agent(item);
        this._agents.set(ad.name, ad);
      } else {
        throw new TypeError(`Unsupported item passed to Worker: ${String(item)}`);
      }
    }
  }

  start() {
    this._stopped = false;
    this._pollAbort = new AbortController();
    this._bgPromise = this.run();
    return this;
  }

  async stop() {
    this._stopped = true;
    const wfs = this.client?.workflowService;
    if (wfs && typeof wfs.shutdownWorker === 'function') {
      try {
        await wfs.shutdownWorker({
          namespace: this.client.namespace,
          stickyTaskQueue: '',
          identity: this.identity,
          taskQueue: this.taskQueue,
        });
      } catch {
        // Fallback to client-side AbortSignal stream cancellation below
      }
    }
    this._pollAbort?.abort();
    const bg = this._bgPromise;
    this._bgPromise = null;
    if (bg) {
      await bg;
    }
  }

  _callPollRpc(fn) {
    const conn = this.client?.temporalClient?.connection;
    const sig = this._pollAbort?.signal;
    if (conn && typeof conn.withAbortSignal === 'function' && sig) {
      return conn.withAbortSignal(sig, fn);
    }
    return fn();
  }

  async withRun(fn) {
    this.start();
    await new Promise((r) => setTimeout(r, 40));
    try {
      return await fn();
    } finally {
      await this.stop();
    }
  }

  async run() {
    if (!this._pollAbort || this._pollAbort.signal.aborted) {
      this._pollAbort = new AbortController();
    }
    this._stopped = false;
    const loops = [];
    for (let i = 0; i < this.workflowPollers; i++) loops.push(this._pollWorkflowsLoop());
    for (let i = 0; i < this.activityPollers; i++) loops.push(this._pollActivitiesLoop());
    await Promise.allSettled(loops);
  }

  async _fetchFullEvents(wft) {
    const events = [...(wft.history?.events ?? [])];
    let pageTok = wft.nextPageToken;
    const wfs = this.client.workflowService;
    while (pageTok && pageTok.length > 0) {
      const resp = await wfs.getWorkflowExecutionHistory({
        namespace: this.client.namespace,
        execution: wft.workflowExecution,
        nextPageToken: pageTok,
      });
      events.push(...(resp?.history?.events ?? []));
      pageTok = resp?.nextPageToken;
    }
    if (events.length === 0) {
      const resp = await wfs.getWorkflowExecutionHistory({
        namespace: this.client.namespace,
        execution: wft.workflowExecution,
      });
      events.push(...(resp?.history?.events ?? []));
    }
    return events;
  }

  async _driveCoroutineTurn(agentDef, ctx, args) {
    let finished = false;
    let resultVal = undefined;
    let caughtErr = null;

    const runPromise = execModeStorage.run('orchestration', async () => {
      try {
        resultVal = await agentDef.fn(ctx, ...args);
        finished = true;
      } catch (err) {
        if (err?.__fluxSuspendTurn) {
          finished = false;
          return;
        }
        caughtErr = err;
        finished = true;
      }
    });

    await Promise.race([runPromise, ctx._parkedPromise]);

    if (!finished) {
      while (ctx._activeLocalIo > 0 && !finished) {
        await new Promise((r) => setTimeout(r, 2));
      }
      for (let i = 0; i < 24 && !finished; i++) {
        await Promise.resolve();
        while (ctx._activeLocalIo > 0 && !finished) {
          await new Promise((r) => setTimeout(r, 2));
        }
      }
    }

    return { finished, resultVal, err: caughtErr };
  }

  async _handleWorkflowTask(wft) {
    const wfs = this.client.workflowService;
    const wfId = wft.workflowExecution?.workflowId || '';
    const runId = wft.workflowExecution?.runId || '';
    const wfTypeHint = wft.workflowType?.name || '';

    const events = await this._fetchFullEvents(wft);
    const parsed = await parseHistory(events, wfId, runId, wfTypeHint, this.client.codec);
    const agentDef = this._agents.get(parsed.workflowType);

    if (!agentDef) {
      await wfs.respondWorkflowTaskFailed({
        taskToken: wft.taskToken,
        cause: WFT_CAUSE_UNHANDLED,
        failure: { message: `Unregistered agent '${parsed.workflowType}'` },
        identity: this.identity,
        namespace: this.client.namespace,
      });
      return;
    }

    const ctx = new Context({
      parsed,
      namespace: this.client.namespace,
      taskQueue: this.taskQueue,
      codec: this.client.codec,
      hotClosures: this._hotClosures,
      client: this.client,
    });

    const isLegacyQueryOnly = Boolean(wft.query) && Number(wft.startedEventId ?? 0) === 0;
    const { finished, resultVal, err } = await this._driveCoroutineTurn(
      agentDef,
      ctx,
      parsed.inputArgs
    );

    if (isLegacyQueryOnly) {
      const qRes = await this._evalQuery(wft.query, ctx);
      await wfs.respondQueryTaskCompleted({
        taskToken: wft.taskToken,
        completedType: qRes.resultType,
        queryResult: qRes.answer,
        errorMessage: qRes.errorMessage || '',
        namespace: this.client.namespace,
      });
      return;
    }

    const queryResults = {};
    for (const [qId, qReq] of Object.entries(wft.queries ?? {})) {
      queryResults[qId] = await this._evalQuery(qReq, ctx);
    }

    if (ctx._continueAsNewArgs !== null) {
      ctx._commands.push({
        commandType: CMD.CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
        continueAsNewWorkflowExecutionCommandAttributes: {
          workflowType: { name: parsed.workflowType },
          taskQueue: { name: this.taskQueue, kind: TQ_KIND_NORMAL },
          input: await encodeArgs(ctx._continueAsNewArgs, this.client.codec),
        },
      });
    } else if (finished) {
      if (err) {
        const errType = err.name || 'Error';
        ctx._commands.push({
          commandType: CMD.FAIL_WORKFLOW_EXECUTION,
          failWorkflowExecutionCommandAttributes: {
            failure: {
              message: String(err.message ?? err),
              stackTrace: String(err.stack ?? ''),
              applicationFailureInfo: {
                type: errType,
                nonRetryable: true,
              },
            },
          },
        });
      } else {
        ctx._commands.push({
          commandType: CMD.COMPLETE_WORKFLOW_EXECUTION,
          completeWorkflowExecutionCommandAttributes: {
            result: await encodeValue(resultVal, this.client.codec),
          },
        });
      }
    }

    await wfs.respondWorkflowTaskCompleted({
      taskToken: wft.taskToken,
      commands: ctx._commands,
      queryResults,
      identity: this.identity,
      namespace: this.client.namespace,
    });
  }

  async _evalQuery(q, ctx) {
    if (q.queryType === '__stack_trace') {
      return {
        resultType: QUERY_ANSWERED,
        answer: await encodeValue(
          `flux.agent:${ctx._parsed.workflowType} at step #${ctx._seq}`,
          null
        ),
      };
    }
    const fn = ctx._queryHandlers.get(q.queryType);
    if (!fn) {
      return {
        resultType: QUERY_FAILED,
        errorMessage: `Unknown query '${q.queryType}'`,
      };
    }
    try {
      const qArgs = await decodePayloads(q.queryArgs, this.client.codec);
      const val = await fn(...qArgs);
      return {
        resultType: QUERY_ANSWERED,
        answer: await encodeValue(val, this.client.codec),
      };
    } catch (err) {
      return {
        resultType: QUERY_FAILED,
        errorMessage: String(err?.message ?? err),
      };
    }
  }

  async _hydrateClosureFromHistory(wfId, runId, wfTypeHint, stepId) {
    const wfs = this.client.workflowService;
    const events = [];
    let pageTok = undefined;
    while (true) {
      const resp = await wfs.getWorkflowExecutionHistory({
        namespace: this.client.namespace,
        execution: { workflowId: wfId, runId },
        ...(pageTok && pageTok.length > 0 ? { nextPageToken: pageTok } : {}),
      });
      events.push(...(resp?.history?.events ?? []));
      pageTok = resp?.nextPageToken;
      if (!pageTok || pageTok.length === 0) break;
    }

    const parsed = await parseHistory(events, wfId, runId, wfTypeHint, this.client.codec);
    const agentDef = this._agents.get(parsed.workflowType);
    if (!agentDef) {
      throw new FluxError(`Cannot hydrate unknown agent '${parsed.workflowType}'`);
    }

    const ctx = new Context({
      parsed,
      namespace: this.client.namespace,
      taskQueue: this.taskQueue,
      codec: this.client.codec,
      hotClosures: this._hotClosures,
      client: this.client,
      hydrateTargetSeq: stepId,
    });
    await this._driveCoroutineTurn(agentDef, ctx, parsed.inputArgs);
    if (!ctx.hydratedClosure) {
      throw new FluxError(
        `Replay hydration did not bind lexical closure for ${parsed.workflowType} step #${stepId}`
      );
    }
    return ctx.hydratedClosure;
  }

  async _handleActivityTask(act) {
    const wfs = this.client.workflowService;
    const wfId = act.workflowExecution?.workflowId || '';
    const runId = act.workflowExecution?.runId || '';
    const stepId = String(act.activityId ?? '');
    const wfType = act.workflowType?.name || '';
    const closureKey = `${runId}:${stepId}`;

    let closure = this._hotClosures.get(closureKey);
    if (!closure) {
      closure = await this._hydrateClosureFromHistory(wfId, runId, wfType, stepId);
    }

    let cancelRequested = false;
    const hbInterval = setInterval(async () => {
      try {
        const hb = await wfs.recordActivityTaskHeartbeat({
          taskToken: act.taskToken,
          identity: this.identity,
          namespace: this.client.namespace,
        });
        if (hb?.cancelRequested) cancelRequested = true;
      } catch {
        // Activity completed or worker shutting down
      }
    }, 5_000);
    hbInterval.unref?.();

    try {
      const out = await execModeStorage.run('step', async () => await closure());
      if (cancelRequested) {
        throw new FluxCancelledError('Step canceled during execution');
      }
      await wfs.respondActivityTaskCompleted({
        taskToken: act.taskToken,
        result: await encodeValue(out, this.client.codec),
        identity: this.identity,
        namespace: this.client.namespace,
      });
      this._hotClosures.delete(closureKey);
    } catch (err) {
      const nonRetryable =
        err instanceof FluxNonRetryableError ||
        err instanceof FluxDeterminismError ||
        err instanceof FluxNondeterminismError;
      try {
        await wfs.respondActivityTaskFailed({
          taskToken: act.taskToken,
          failure: {
            message: String(err?.message ?? err),
            stackTrace: String(err?.stack ?? ''),
            applicationFailureInfo: {
              type: err?.name || 'Error',
              nonRetryable,
            },
          },
          identity: this.identity,
          namespace: this.client.namespace,
        });
      } catch {
        // Ignore superseded lease errors after shutdown
      }
    } finally {
      clearInterval(hbInterval);
    }
  }

  async _pollWorkflowsLoop() {
    const wfs = this.client.workflowService;
    while (!this._stopped) {
      try {
        const resp = await this._callPollRpc(() =>
          wfs.pollWorkflowTaskQueue({
            namespace: this.client.namespace,
            taskQueue: { name: this.taskQueue, kind: TQ_KIND_NORMAL },
            identity: this.identity,
          })
        );
        if (resp?.taskToken && resp.taskToken.length > 0) {
          if (this._stopped) {
            try {
              await wfs.respondWorkflowTaskFailed({
                taskToken: resp.taskToken,
                cause: WFT_CAUSE_UNHANDLED,
                failure: { message: 'Worker stopped before executing leased workflow task' },
                identity: this.identity,
                namespace: this.client.namespace,
              });
            } catch {
              // Ignore errors if connection is already closing
            }
            return;
          }
          await this._handleWorkflowTask(resp);
        }
      } catch {
        if (this._stopped) return;
        await new Promise((r) => setTimeout(r, 50));
      }
    }
  }

  async _pollActivitiesLoop() {
    const wfs = this.client.workflowService;
    const inFlight = new Set();
    while (!this._stopped) {
      while (inFlight.size >= 16 && !this._stopped) {
        await Promise.race(inFlight);
      }
      if (this._stopped) break;
      try {
        const resp = await this._callPollRpc(() =>
          wfs.pollActivityTaskQueue({
            namespace: this.client.namespace,
            taskQueue: { name: this.taskQueue, kind: TQ_KIND_NORMAL },
            identity: this.identity,
          })
        );
        if (resp?.taskToken && resp.taskToken.length > 0) {
          if (this._stopped) {
            try {
              await wfs.respondActivityTaskFailed({
                taskToken: resp.taskToken,
                failure: {
                  message: 'Worker stopped before executing leased activity task',
                  applicationFailureInfo: { type: 'WorkerShutdown', nonRetryable: false },
                },
                identity: this.identity,
                namespace: this.client.namespace,
              });
            } catch {
              // Ignore errors if connection is already closing
            }
            break;
          }
          const p = this._handleActivityTask(resp).finally(() => inFlight.delete(p));
          inFlight.add(p);
        }
      } catch {
        if (this._stopped) break;
        await new Promise((r) => setTimeout(r, 50));
      }
    }
    await Promise.allSettled(inFlight);
  }
}

export async function serve(items, options = {}) {
  const client = options.client || (await FluxAgentClient.connect(options));
  const worker = new Worker(client, items, options);
  await worker.run();
}

export { AesGcmPayloadCodec };
