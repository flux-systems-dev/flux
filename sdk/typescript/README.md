# `@flux-systems/temporal` (`v0.2.0`) — Flux TypeScript Companion & Zero-Webpack Agent SDK

Ships two Temporal gRPC wire-compatible entrypoints in a single package:

1. **`@flux-systems/temporal/agent` (Layer 2 — Zero-Webpack / Zero-V8-Isolate Agent & Entity SDK)**:
   - Runs directly on `@temporalio/client` with **zero `@temporalio/worker`, zero Webpack workflow bundling, and zero native Rust bridge**.
   - Single-file `agent('name', async (ctx, ...args) => ...)`, inline lexical `await ctx.run('step', async () => ...)`, `Promise.all([ctx.run(...), ...])`, automatic 5s heartbeats, `SIGKILL` worker crash failover hydration, `[FLUX1001]`/`[FLUX1100]` determinism guards, `ctx.sleep`, `ctx.waitFor`, `ctx.awakeable`, `ctx.bestOfN`, and keyed Virtual Objects (`entity()`).
2. **`@flux-systems/temporal` (Layer 1 — Companion for `@temporalio/client`)**:
   - Zero-arg env-aware `Connection.connect()` & `Client.connect()`, 128 MiB CAS transport defaults, zero-dependency WebCrypto `AesGcmPayloadCodec` + `startCodecHttpServer`, and Copy-on-Write `forkWorkflow`, `pruneBranches`, `bestOfN`, and `treeSearch`.

## Installation

```bash
npm install @temporalio/client "https://tryflux.dev/sdk/flux-temporal-0.2.0.tgz"
```

## Single-File Durable Agent (`@flux-systems/temporal/agent`)

```ts
import { Client, Worker, agent } from '@flux-systems/temporal/agent';

const codingAgent = agent('codingAgent', async (ctx, prompt: string) => {
  const plan = await ctx.run('plan', async () => `plan:${prompt}`);
  const outcome = await ctx.bestOfN(
    4,
    async (idx) => ({ branch: idx, patch: `${plan}#${idx}`, score: 0.7 + idx * 0.1 }),
    { score: (c) => c.score }
  );
  return outcome.winner;
});

const client = await Client.connect(); // localhost:7233 or FLUX_API_KEY -> grpc.tryflux.dev:443
const worker = new Worker(client, [codingAgent]);
const winner = await worker.withRun(() => client.run(codingAgent, 'optimize wal batching'));
console.log(winner);
await client.close();
```
