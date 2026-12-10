import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import * as fs from 'node:fs';
import { registerHooks } from 'node:module';
import * as net from 'node:net';
import * as os from 'node:os';
import * as path from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, '..', '..');

const SCRATCH_NODE_MODULES =
  process.env.FLUX_TEST_NODE_MODULES || path.resolve(__dirname, 'node_modules');

registerHooks({
  resolve(specifier, context, nextResolve) {
    try {
      return nextResolve(specifier, context);
    } catch (err) {
      if (specifier.startsWith('@temporalio/')) {
        const pkgDir = path.join(SCRATCH_NODE_MODULES, specifier);
        const pkgJson = JSON.parse(fs.readFileSync(path.join(pkgDir, 'package.json'), 'utf8'));
        const entry = path.join(pkgDir, pkgJson.main || 'index.js');
        return { shortCircuit: true, url: pathToFileURL(entry).href };
      }
      throw err;
    }
  },
});

const {
  Client,
  FluxDeterminismError,
  FluxNondeterminismError,
  Worker,
  agent,
  entity,
  serve,
} = await import('./agent.mjs');

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

async function waitTcp(port, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const ok = await new Promise((resolve) => {
      const sock = net.connect(port, '127.0.0.1');
      sock.once('connect', () => {
        sock.destroy();
        resolve(true);
      });
      sock.once('error', () => {
        sock.destroy();
        resolve(false);
      });
    });
    if (ok) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Port ${port} did not become ready within ${timeoutMs}ms`);
}

// Subprocess worker mode for real OS SIGKILL crash & fresh-process Replay Hydration test
if (process.argv[2] === '--child-worker') {
  const [, , , target, markerDir, mode] = process.argv;
  const sigkillAgent = agent('tsSigkillFailoverAgent', async (ctx, jobName) => {
    const s1 = await ctx.run(
      'prepare-context',
      async () => {
        const p = path.join(markerDir, 'step1_count.txt');
        const prev = fs.existsSync(p) ? Number(fs.readFileSync(p, 'utf8')) : 0;
        fs.writeFileSync(p, String(prev + 1), 'utf8');
        return { job: jobName, seed: 42 };
      },
      { timeout: '5s' }
    );

    const s2 = await ctx.run(
      'long-tool-call',
      async () => {
        fs.writeFileSync(path.join(markerDir, 'step2_started.flag'), 'started', 'utf8');
        if (mode === 'crash_worker_a') {
          await new Promise((r) => setTimeout(r, 30_000));
        }
        // Lexical closure access to `s1` bound in Step 1!
        return s1.seed * 10 + s1.job.length;
      },
      { timeout: '2s', retries: 5 }
    );

    const s3 = await ctx.run('finalize', () => `${jobName}:${s2}`, { local: true });
    return { final: s3, s1, s2 };
  });

  const client = await Client.connect({ address: target });
  await serve([sigkillAgent], { client, taskQueue: 'ts-sigkill-q' });
  process.exit(0);
}

test('TypeScript Layer 2 Zero-Webpack Agent SDK live against fluxd', async (t) => {
  const fluxdBin = process.env.FLUXD_BIN || path.join(process.env.CARGO_TARGET_DIR || path.join(REPO_ROOT, 'target'), 'release', 'fluxd');
  assert.ok(fs.existsSync(fluxdBin), `Missing release binary at ${fluxdBin}`);

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'flux_layer2_ts_'));
  const grpcPort = await getFreePort();
  const httpPort = await getFreePort();
  const target = `127.0.0.1:${grpcPort}`;

  const fluxdProc = spawn(
    fluxdBin,
    [
      'dev',
      '--listen',
      target,
      '--metrics-listen',
      `127.0.0.1:${httpPort}`,
      '--data-dir',
      tmpDir,
      '--fast-dev-nosync',
    ],
    {
      env: { ...process.env, FLUX_TELEMETRY: '0', DO_NOT_TRACK: '1' },
      stdio: 'ignore',
    }
  );

  t.after(async () => {
    if (fluxdProc.exitCode === null && fluxdProc.signalCode === null) {
      const exited = new Promise((resolve) => fluxdProc.once('exit', resolve));
      fluxdProc.kill('SIGTERM');
      const killTimer = setTimeout(() => {
        if (fluxdProc.exitCode === null && fluxdProc.signalCode === null) {
          fluxdProc.kill('SIGKILL');
        }
      }, 3_000);
      killTimer.unref?.();
      await exited;
      clearTimeout(killTimer);
    }
    fs.rmSync(tmpDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
  });

  await waitTcp(grpcPort);
  await waitTcp(httpPort);

  await t.test('01: single-file agent, Promise.all fan-out, 16 MiB binary CAS, E2EE & UI waterfall', async (subT) => {
    const client = await Client.connect({
      address: target,
      encryptionKey: 'correct-horse-battery-staple-ts-layer2',
    });
    subT.after(() => client.close());

    const raw16MiB = new Uint8Array(randomBytes(16 * 1024 * 1024));
    const expectedSha = createHash('sha256').update(raw16MiB).digest('hex');

    const researchAgent = agent('tsMultimodalAgent', async (ctx, topic) => {
      const normTopic = await ctx.run('normalize-topic', () => topic.trim().toUpperCase(), {
        local: true,
      });

      const [httpStatus, bVal, blob] = await Promise.all([
        ctx.run('tool-a-fetch', async () => {
          const r = await fetch(`http://127.0.0.1:${httpPort}/readyz`);
          return r.status;
        }),
        ctx.run('tool-b-calc', () => `${normTopic}:ok`),
        ctx.run('load-16mib-cas', () => raw16MiB),
      ]);

      assert.ok(blob instanceof Uint8Array);
      assert.equal(blob.byteLength, 16 * 1024 * 1024);

      const digest = await ctx.run('verify-16mib-sha', () =>
        createHash('sha256').update(blob).digest('hex')
      );
      return {
        topic: normTopic,
        httpStatus,
        bVal,
        sha256: digest,
        len: blob.byteLength,
        uid: ctx.uuid(),
      };
    });

    const wfId = 'ts-layer2-e2ee-16mib-1';
    const worker = new Worker(client, [researchAgent], { taskQueue: 'ts-l2-q1' });
    const out = await worker.withRun(async () => {
      const handle = await client.startWithOptions(
        researchAgent,
        { id: wfId, taskQueue: 'ts-l2-q1' },
        '  zero webpack  '
      );
      const res = await handle.result({ timeoutMs: 30_000 });

      // Verify raw history payload on fluxd is encrypted with AES-256-GCM!
      const hist = await client.workflowService.getWorkflowExecutionHistory({
        namespace: 'default',
        execution: { workflowId: wfId, runId: handle.runId },
      });
      const events = hist.history.events;
      const lastPl = events[events.length - 1].workflowExecutionCompletedEventAttributes.result.payloads[0];
      assert.equal(Buffer.from(lastPl.metadata.encoding).toString('utf8'), 'binary/encrypted');
      assert.equal(
        Buffer.from(lastPl.metadata['encryption-cipher']).toString('utf8'),
        'AES-256-GCM-HKDF-SHA256'
      );

      // Verify Web Console UI API waterfall sees human-readable step names!
      const uiResp = await fetch(
        `http://127.0.0.1:${httpPort}/api/v1/ui/execution?namespace=default&workflow_id=${wfId}&run_id=${handle.runId}`
      );
      const uiText = await uiResp.text();
      assert.ok(uiText.includes('tool-a-fetch'));
      assert.ok(uiText.includes('tool-b-calc'));
      assert.ok(uiText.includes('load-16mib-cas'));
      return res;
    });

    assert.equal(out.topic, 'ZERO WEBPACK');
    assert.equal(out.httpStatus, 200);
    assert.equal(out.bVal, 'ZERO WEBPACK:ok');
    assert.equal(out.sha256, expectedSha);
    assert.equal(out.len, 16 * 1024 * 1024);
  });

  await t.test('02: real OS SIGKILL worker crash & Replay Hydration with 0 duplicate side effects', async (subT) => {
    const markerDir = fs.mkdtempSync(path.join(os.tmpdir(), 'flux_ts_sigkill_'));
    const client = await Client.connect({ address: target });
    subT.after(async () => {
      await client.close();
      fs.rmSync(markerDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
    });

    const workerA = spawn(
      process.execPath,
      [__filename, '--child-worker', target, markerDir, 'crash_worker_a'],
      {
        env: { ...process.env, FLUX_TELEMETRY: '0', DO_NOT_TRACK: '1' },
        stdio: 'ignore',
      }
    );

    const handle = await client.startWithOptions(
      'tsSigkillFailoverAgent',
      { id: 'ts-sigkill-1', taskQueue: 'ts-sigkill-q' },
      'heedle-run'
    );

    const flagPath = path.join(markerDir, 'step2_started.flag');
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline && !fs.existsSync(flagPath)) {
      await new Promise((r) => setTimeout(r, 50));
    }
    assert.ok(fs.existsSync(flagPath), 'Worker A never entered step 2');

    // Hard SIGKILL Worker A mid-flight!
    workerA.kill('SIGKILL');

    const workerB = spawn(
      process.execPath,
      [__filename, '--child-worker', target, markerDir, 'healthy_worker_b'],
      {
        env: { ...process.env, FLUX_TELEMETRY: '0', DO_NOT_TRACK: '1' },
        stdio: 'ignore',
      }
    );

    try {
      const res = await handle.result({ timeoutMs: 25_000 });
      assert.equal(res.s2, 42 * 10 + 'heedle-run'.length);
      assert.equal(res.final, `heedle-run:${420 + 'heedle-run'.length}`);
      const step1Count = Number(fs.readFileSync(path.join(markerDir, 'step1_count.txt'), 'utf8'));
      assert.equal(step1Count, 1, 'Step 1 MUST execute exactly once across SIGKILL failover!');
    } finally {
      workerB.kill('SIGTERM');
    }
  });

  await t.test('03: [FLUX1001] direct fetch determinism guard & [FLUX1100] replay cursor diff', async (subT) => {
    const client = await Client.connect({ address: target });
    subT.after(() => client.close());

    const illegalFetchAgent = agent('tsIllegalFetch', async () => {
      await fetch(`http://127.0.0.1:${httpPort}/readyz`);
      return 'unreachable';
    });

    const w1 = new Worker(client, [illegalFetchAgent], { taskQueue: 'ts-guard-q' });
    await w1.withRun(async () => {
      await assert.rejects(
        () => client.runWithOptions(illegalFetchAgent, { taskQueue: 'ts-guard-q', timeoutMs: 10_000 }),
        (err) => err instanceof FluxDeterminismError && err.message.includes('[FLUX1001]')
      );
    });

    const v1Agent = agent('tsCursorDiffAgent', async (ctx) => {
      const x = await ctx.run('original-step', () => 'v1');
      await ctx.waitFor('proceed');
      return x;
    });
    const v2Agent = agent('tsCursorDiffAgent', async (ctx) => {
      return ctx.run('renamed-step', () => 'v2');
    });

    let h;
    const wV1 = new Worker(client, [v1Agent], { taskQueue: 'ts-diff-q' });
    await wV1.withRun(async () => {
      h = await client.startWithOptions(v1Agent, { id: 'ts-diff-1', taskQueue: 'ts-diff-q' });
      const parkDeadline = Date.now() + 10_000;
      while (Date.now() < parkDeadline) {
        const hist = await client.workflowService.getWorkflowExecutionHistory({
          namespace: 'default',
          execution: { workflowId: 'ts-diff-1', runId: h.runId },
        });
        const wftDoneCount = (hist.history?.events ?? []).filter((e) =>
          Boolean(e.workflowTaskCompletedEventAttributes)
        ).length;
        if (wftDoneCount >= 2) break;
        await new Promise((r) => setTimeout(r, 25));
      }
    });

    const wV2 = new Worker(client, [v2Agent], { taskQueue: 'ts-diff-q' });
    await wV2.withRun(async () => {
      await h.signal('proceed', { go: true });
      await assert.rejects(
        () => h.result({ timeoutMs: 10_000 }),
        (err) => err instanceof FluxNondeterminismError && err.message.includes('[FLUX1100]')
      );
    });
  });

  await t.test('04: sleep, waitFor, awakeable & 8-branch CoW bestOfN rollout', async (subT) => {
    const client = await Client.connect({ address: target });
    subT.after(() => client.close());

    const publishedTokens = [];
    const specAgent = agent('tsSpeculativeAgent', async (ctx, prompt) => {
      await ctx.sleep('50ms');
      const approval = await ctx.waitFor('human_approval', { timeout: '15s' });

      const [tok, awkPromise] = ctx.awakeable({ timeout: '15s' });
      await ctx.run('publish-token', () => {
        publishedTokens.push(tok);
        return true;
      });
      const webhook = await awkPromise;

      const scores = [11.5, 48.0, 93.2, 22.0, 99.8, 61.0, 4.0, 87.5];
      const bon = await ctx.bestOfN(
        8,
        async (idx) => ({
          branch: idx,
          patch: `${prompt}-cand-${idx}`,
          quality: scores[idx],
        }),
        { score: (cand) => cand.quality }
      );
      return {
        approval,
        webhook,
        winner: bon.winner,
        winnerScore: bon.winnerScore,
        prunedCount: bon.prunedCount,
      };
    });

    const worker = new Worker(client, [specAgent], { taskQueue: 'ts-spec-q' });
    const res = await worker.withRun(async () => {
      const h = await client.startWithOptions(
        specAgent,
        { id: 'ts-spec-1', taskQueue: 'ts-spec-q' },
        'fix-race'
      );
      await new Promise((r) => setTimeout(r, 150));
      await h.signal('human_approval', { approvedBy: 'reviewer' });

      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline && publishedTokens.length === 0) {
        await new Promise((r) => setTimeout(r, 50));
      }
      assert.equal(publishedTokens.length, 1);
      await client.resolveAwakeable(publishedTokens[0], { ciPassed: true });

      return h.result({ timeoutMs: 30_000 });
    });

    assert.deepEqual(res.approval, { approvedBy: 'reviewer' });
    assert.deepEqual(res.webhook, { ciPassed: true });
    assert.equal(res.winner.branch, 4);
    assert.equal(res.winnerScore, 99.8);
    assert.equal(res.prunedCount, 7);
  });

  await t.test('05: entity() Virtual Object handlers, shared queries & ContinueAsNew compaction', async (subT) => {
    const client = await Client.connect({ address: target });
    subT.after(() => client.close());

    const AgentSession = entity('TsAgentSession', {
      compactEvery: 3,
      initialState: () => ({ messages: [], tokensUsed: 0 }),
      handlers: {
        async appendTurn(ctx, text) {
          const tokCount = await ctx.run('count-tokens', () => text.trim().split(/\s+/).length * 10);
          this.state.messages.push(text);
          this.state.tokensUsed += tokCount;
          return { turn: this.state.messages.length, tokensUsed: this.state.tokensUsed };
        },
      },
      shared: {
        snapshot(state) {
          return { ...state };
        },
      },
    });

    const worker = new Worker(client, [AgentSession], { taskQueue: 'ts-entity-q' });
    await worker.withRun(async () => {
      const sess = client.entity(AgentSession, 'user-77', { taskQueue: 'ts-entity-q' });

      const r1 = await sess.appendTurn('hello world');
      assert.deepEqual(r1, { turn: 1, tokensUsed: 20 });

      const descBefore = await client.workflowService.describeWorkflowExecution({
        namespace: 'default',
        execution: { workflowId: sess.workflowId },
      });
      const firstRunId = descBefore.workflowExecutionInfo.execution.runId;

      for (let i = 2; i <= 5; i++) {
        const ri = await sess.appendTurn(`turn number ${i}`);
        assert.equal(ri.turn, i);
      }

      const snap = await sess.snapshot();
      assert.equal(snap.messages.length, 5);
      assert.equal(snap.tokensUsed, 20 + 4 * 30);

      const descAfter = await client.workflowService.describeWorkflowExecution({
        namespace: 'default',
        execution: { workflowId: sess.workflowId },
      });
      const secondRunId = descAfter.workflowExecutionInfo.execution.runId;
      assert.notEqual(
        firstRunId,
        secondRunId,
        'entity() with compactEvery=3 should have rotated runId via ContinueAsNew!'
      );
    });
  });
});
