'use strict';

const TEMPORAL_CLIENT_CTOR = Symbol.for('flux.temporal.clientCtor');

let esmPromise = null;
function loadEsm() {
  if (!esmPromise) {
    esmPromise = import('./index.mjs');
  }
  return esmPromise;
}

function isLoopbackHost(addr) {
  let s = String(addr ?? '').trim().toLowerCase();
  const schemeIdx = s.indexOf('://');
  if (schemeIdx !== -1) s = s.slice(schemeIdx + 3);
  const slashIdx = s.indexOf('/');
  if (slashIdx !== -1) s = s.slice(0, slashIdx);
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
  if (typeof tls === 'object' && tls !== null) return tls;
  if (tls !== undefined) return Boolean(tls);
  return defaultBool;
}

function normalizeAddress(address = '127.0.0.1:7233', tls = undefined, apiKey = undefined) {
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
  return { address: clean, tls: resolveTlsOption(tls, autoTls) };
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

function compareScores(a, b) {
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

const Connection = {
  async connect(options = {}) {
    const mod = await loadEsm();
    return mod.Connection.connect(options);
  },
};

class Client {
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
    const mod = await loadEsm();
    return mod.Client.connect(options);
  }
}

class FluxWorkflowHandle {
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

const FluxClient = {
  async connect(options = {}) {
    const mod = await loadEsm();
    return mod.FluxClient.connect(options);
  },
};

async function forkWorkflow(...args) {
  const mod = await loadEsm();
  return mod.forkWorkflow(...args);
}

async function pruneBranches(...args) {
  const mod = await loadEsm();
  return mod.pruneBranches(...args);
}

async function selectBestBranch(...args) {
  const mod = await loadEsm();
  return mod.selectBestBranch(...args);
}

async function bestOfN(...args) {
  const mod = await loadEsm();
  return mod.bestOfN(...args);
}

async function treeSearch(...args) {
  const mod = await loadEsm();
  return mod.treeSearch(...args);
}

async function startCodecHttpServer(...args) {
  const mod = await loadEsm();
  return mod.startCodecHttpServer(...args);
}

module.exports = {
  isLoopbackHost,
  normalizeAddress,
  compareScores,
  Connection,
  Client,
  FluxWorkflowHandle,
  FluxClient,
  forkWorkflow,
  fork: forkWorkflow,
  pruneBranches,
  prune: pruneBranches,
  selectBestBranch,
  bestOfN,
  treeSearch,
  startCodecHttpServer,
};
