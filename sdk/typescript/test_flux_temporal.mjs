import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';

const capturedConnectCalls = [];

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === '@temporalio/client') {
      return {
        shortCircuit: true,
        url:
          'data:text/javascript,' +
          encodeURIComponent(`
            export const Connection = {
              async connect(opts) {
                globalThis.__fluxCapturedConnectCalls.push(opts);
                return { opts, async close() {} };
              },
            };
            export class Client {
              constructor(opts) {
                this.options = opts;
                this.connection = opts.connection;
                this.workflow = {
                  getHandle(workflowId, runId) {
                    return { workflowId, runId, client: this };
                  },
                };
              }
            }
          `),
      };
    }
    return nextResolve(specifier, context);
  },
});

globalThis.__fluxCapturedConnectCalls = capturedConnectCalls;

const {
  AesGcmPayloadCodec,
  Client,
  Connection,
  FluxClient,
  bestOfN,
  compareScores,
  forkWorkflow,
  isLoopbackHost,
  normalizeAddress,
  selectBestBranch,
  startCodecHttpServer,
  treeSearch,
} = await import('./index.mjs');

test('isLoopbackHost & normalizeAddress reject prefix spoofing and enable TLS for remote apiKey', async () => {
  for (const lo of [
    '127.0.0.1:7233',
    'localhost:7233',
    'LOCALHOST:7233',
    '[::1]:7233',
    '::1',
    '[0:0:0:0:0:0:0:1]:7233',
  ]) {
    assert.equal(isLoopbackHost(lo), true, `expected loopback=true for ${lo}`);
    const norm = normalizeAddress(lo, undefined, 'flx_key_secret');
    assert.equal(norm.tls, false, `expected tls=false for ${lo}`);
  }

  for (const remote of [
    '127.evil.com:7233',
    '127.attacker.example:7233',
    '127.0.0.2:7233',
    'localhost.evil.com:7233',
    '0.0.0.0:7233',
    '[::]:7233',
    'cluster.tryflux.dev:7233',
    'grpc.tryflux.dev:443',
  ]) {
    assert.equal(isLoopbackHost(remote), false, `expected loopback=false for ${remote}`);
    const norm = normalizeAddress(remote, undefined, 'flx_key_secret');
    assert.equal(norm.tls, true, `expected tls=true for ${remote}`);
  }

  capturedConnectCalls.length = 0;
  const conn = await Connection.connect({
    address: '127.evil.com:7233',
    apiKey: 'flx_key_secret',
  });
  assert.equal(capturedConnectCalls[0].tls, true);
  assert.equal(
    capturedConnectCalls[0].channelArgs['grpc.max_receive_message_length'],
    128 * 1024 * 1024
  );
  const client = new Client({ connection: conn, namespace: 'prod' });
  assert.equal(client.options.namespace, 'prod');
});

test('bestOfN compares 64-bit BigInt scores without IEEE-754 Number precision loss', async () => {
  assert.equal(compareScores(9007199254740993n, 9007199254740992n), 1);
  assert.equal(compareScores(9007199254740992n, 9007199254740993n), -1);
  assert.equal(compareScores(9007199254740993n, 9007199254740992), 1);

  const prunedBatches = [];
  const scoresByRun = {
    'run-low': 9007199254740992n,
    'run-high': 9007199254740993n,
  };

  const fakeHandle = {
    workflowId: 'wf-bigint',
    runId: 'run-parent',
    async query(name, payload) {
      if (name === '__flux_fork__') {
        return {
          fork_latency_ns: 333,
          run_ids: ['run-low', 'run-high'],
          child_executions: [
            { workflow_id: 'wf-bigint', run_id: 'run-low' },
            { workflow_id: 'wf-bigint', run_id: 'run-high' },
          ],
        };
      }
      prunedBatches.push(payload.run_ids);
      return { pruned_count: payload.run_ids.length };
    },
  };

  const fakeClient = {
    workflow: {
      getHandle(workflowId, runId) {
        return {
          workflowId,
          runId,
          query: fakeHandle.query,
          async result() {
            return { branch: runId, score: scoresByRun[runId] };
          },
        };
      },
    },
  };

  const winner = await bestOfN(fakeClient, fakeHandle, 2, (res) => res.score);
  assert.equal(winner.winnerRunId, 'run-high');
  assert.equal(winner.winnerScore, 9007199254740993n);
  assert.deepEqual(prunedBatches, [['run-low', 'run-parent']]);
});

test('bestOfN honors AbortSignal cancellation during slow async scoreFn and prunes all branches', async () => {
  const prunedBatches = [];
  const fakeHandle = {
    workflowId: 'wf-abort-score',
    runId: 'run-parent',
    async query(name, payload) {
      if (name === '__flux_fork__') {
        return {
          fork_latency_ns: 410,
          run_ids: ['run-a', 'run-b'],
          child_executions: [
            { workflow_id: 'wf-abort-score', run_id: 'run-a' },
            { workflow_id: 'wf-abort-score', run_id: 'run-b' },
          ],
        };
      }
      prunedBatches.push(payload.run_ids);
      return { pruned_count: payload.run_ids.length };
    },
  };

  const fakeClient = {
    workflow: {
      getHandle(workflowId, runId) {
        return {
          workflowId,
          runId,
          query: fakeHandle.query,
          async result() {
            return { runId };
          },
        };
      },
    },
  };

  const ac = new AbortController();
  let scorerStarted = false;

  const bonPromise = bestOfN(
    fakeClient,
    fakeHandle,
    2,
    async () => {
      scorerStarted = true;
      await new Promise((resolve) => setTimeout(resolve, 250));
      return 100;
    },
    { signal: ac.signal }
  );

  // Wait until async scorer is entered, then abort mid-scoring
  while (!scorerStarted) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  ac.abort(new DOMException('caller canceled during LLM judge', 'AbortError'));

  await assert.rejects(bonPromise, (err) => err?.name === 'AbortError');
  assert.deepEqual(prunedBatches, [['run-a', 'run-b']]);
});

test('forkWorkflow + selectBestBranch support (client, handle, count) signature and FluxClient', async () => {
  const prunedBatches = [];
  const fakeClient = {
    options: { namespace: 'default' },
    workflowService: {
      async queryWorkflow(req) {
        const qtype = req.query.queryType;
        const bodyObj = JSON.parse(new TextDecoder().decode(req.query.queryArgs.payloads[0].data));
        if (qtype === '__flux_fork__') {
          const out = {
            fork_latency_ns: 290,
            run_ids: ['r1', 'r2'],
            child_executions: [
              { workflow_id: req.execution.workflowId, run_id: 'r1' },
              { workflow_id: req.execution.workflowId, run_id: 'r2' },
            ],
          };
          return {
            queryResult: {
              payloads: [{ data: new TextEncoder().encode(JSON.stringify(out)) }],
            },
          };
        }
        prunedBatches.push(bodyObj.run_ids);
        return {
          queryResult: {
            payloads: [
              {
                data: new TextEncoder().encode(
                  JSON.stringify({ pruned_count: bodyObj.run_ids.length })
                ),
              },
            ],
          },
        };
      },
    },
    workflow: {
      getHandle(workflowId, runId) {
        return {
          workflowId,
          runId,
          client: fakeClient,
          async result() {
            return { score: runId === 'r2' ? 0.99 : 0.42 };
          },
        };
      },
    },
  };

  const handle = fakeClient.workflow.getHandle('ts-agent-001', 'r0');
  const forked = await forkWorkflow(fakeClient, handle, 2, { wakeSleepingTimers: true });
  assert.deepEqual(forked.runIds, ['r1', 'r2']);

  const winner = await selectBestBranch(fakeClient, forked, (r) => r.score);
  assert.equal(winner.winnerRunId, 'r2');
  assert.deepEqual(prunedBatches, [['r1']]);

  const fluxClient = await FluxClient.connect({ client: fakeClient });
  assert.ok(fluxClient);
});

test('Client.connect zero-arg env auto-detection + AesGcmPayloadCodec + Codec HTTP server', async () => {
  const prevAddr = process.env.FLUX_ADDRESS;
  const prevKey = process.env.FLUX_API_KEY;
  const prevNs = process.env.FLUX_NAMESPACE;
  const prevE2ee = process.env.FLUX_E2EE_KEY;
  try {
    delete process.env.FLUX_ADDRESS;
    delete process.env.FLUX_API_KEY;
    delete process.env.FLUX_NAMESPACE;
    delete process.env.FLUX_E2EE_KEY;

    capturedConnectCalls.length = 0;
    const localClient = await Client.connect();
    assert.equal(capturedConnectCalls[0].address, '127.0.0.1:7233');
    assert.equal(capturedConnectCalls[0].tls, false);
    assert.equal(localClient.options.namespace, 'default');

    process.env.FLUX_API_KEY = 'flx_key_env_test';
    process.env.FLUX_NAMESPACE = 'org-prod';
    process.env.FLUX_E2EE_KEY = 'shared-passphrase-123';
    capturedConnectCalls.length = 0;
    const cloudClient = await Client.connect();
    assert.equal(capturedConnectCalls[0].address, 'grpc.tryflux.dev:443');
    assert.equal(capturedConnectCalls[0].tls, true);
    assert.equal(capturedConnectCalls[0].apiKey, 'flx_key_env_test');
    assert.equal(cloudClient.options.namespace, 'org-prod');
    assert.equal(cloudClient.options.dataConverter.payloadCodecs.length, 1);
  } finally {
    if (prevAddr === undefined) delete process.env.FLUX_ADDRESS;
    else process.env.FLUX_ADDRESS = prevAddr;
    if (prevKey === undefined) delete process.env.FLUX_API_KEY;
    else process.env.FLUX_API_KEY = prevKey;
    if (prevNs === undefined) delete process.env.FLUX_NAMESPACE;
    else process.env.FLUX_NAMESPACE = prevNs;
    if (prevE2ee === undefined) delete process.env.FLUX_E2EE_KEY;
    else process.env.FLUX_E2EE_KEY = prevE2ee;
  }

  const codec = new AesGcmPayloadCodec('cross-lang-secret');
  const srv = await startCodecHttpServer(codec, { host: '127.0.0.1', port: 0 });
  const port = srv.address().port;
  try {
    const plainWire = {
      payloads: [
        {
          metadata: { encoding: Buffer.from('json/plain').toString('base64') },
          data: Buffer.from(JSON.stringify({ agent: 'ts', tokens: 4096 })).toString('base64'),
        },
      ],
    };
    const encRes = await fetch(`http://127.0.0.1:${port}/encode`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(plainWire),
    }).then((r) => r.json());
    assert.equal(
      Buffer.from(encRes.payloads[0].metadata.encoding, 'base64').toString('utf8'),
      'binary/encrypted'
    );
    const decRes = await fetch(`http://127.0.0.1:${port}/decode`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(encRes),
    }).then((r) => r.json());
    assert.deepEqual(
      JSON.parse(Buffer.from(decRes.payloads[0].data, 'base64').toString('utf8')),
      { agent: 'ts', tokens: 4096 }
    );
  } finally {
    await new Promise((resolve) => srv.close(resolve));
  }
});

test('treeSearch multi-depth beam search retains top beamWidth and prunes all losers', async () => {
  const prunedBatches = [];
  let seq = 0;
  const scores = {};

  const fakeHandle = {
    workflowId: 'wf-ts-tree',
    runId: 'root-0',
    async query(name, payload) {
      if (name === '__flux_fork__') {
        const rids = [];
        for (let i = 0; i < payload.branch_count; i++) {
          seq += 1;
          const rid = `n-${seq}`;
          scores[rid] = BigInt(seq * 100);
          rids.push(rid);
        }
        return {
          fork_latency_ns: 280,
          run_ids: rids,
          child_executions: rids.map((r) => ({ workflow_id: 'wf-ts-tree', run_id: r })),
        };
      }
      prunedBatches.push(payload.run_ids);
      return { pruned_count: payload.run_ids.length };
    },
  };

  const fakeClient = {
    workflow: {
      getHandle(workflowId, runId) {
        return {
          workflowId,
          runId,
          query: fakeHandle.query,
          async result() {
            return { runId, score: scores[runId] };
          },
        };
      },
    },
  };

  const res = await treeSearch(fakeClient, fakeHandle, (v) => v.score, {
    beamWidth: 2,
    branchFactor: 3,
    maxDepth: 2,
  });
  assert.equal(res.winnerRunId, 'n-9');
  assert.equal(res.winnerScore, 900n);
  assert.equal(res.totalForked, 9);
  assert.equal(res.totalPruned, 9);
  assert.equal(res.depths.length, 2);
});
