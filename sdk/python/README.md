# `flux-temporal` (`v0.2.0`) — Flux Python Companion & Native Agent SDK

Ships two 100% Temporal-wire-compatible Python modules in a single package:

1. **`flux` (Layer 2 — Zero-Sandbox Single-File Agent & Entity SDK)**:
   - Write durable `@flux.agent` coroutines with normal top-level Python imports (`openai`, `httpx`, `pydantic`, `numpy`), inline `await ctx.run("step", lambda: ...)` closures, `await asyncio.gather(ctx.run(...), ...)` parallel tool fan-out, automatic 5s heartbeats, `SIGKILL` worker crash failover hydration, `[FLUX1001]`/`[FLUX1100]` determinism guards, `ctx.sleep`, `ctx.wait_for`, `ctx.awakeable`, `await ctx.best_of_n(N, ...)`, and keyed Virtual Objects (`@flux.entity`).
2. **`flux_temporal` (Layer 1 — Companion for `temporalio`)**:
   - Zero-arg env-aware `Client.connect()`, 64 MiB CAS payload limits, cross-language zero-knowledge `AesGcmPayloadCodec` + local Web Console Codec HTTP server, and Copy-on-Write `fork`, `prune`, `best_of_n`, and `tree_search`.

## Installation

```bash
pip install temporalio "https://tryflux.dev/sdk/flux_temporal-0.2.0-py3-none-any.whl"
# With optional client-side AES-256-GCM zero-knowledge payload encryption:
pip install temporalio "flux-temporal[e2ee] @ https://tryflux.dev/sdk/flux_temporal-0.2.0-py3-none-any.whl"
```

## Single-File Durable Agent (`import flux`)

```python
import asyncio
import flux

@flux.agent
async def coding_agent(ctx: flux.Context, prompt: str) -> dict:
    plan = await ctx.run("plan", lambda: f"plan:{prompt}")
    outcome = await ctx.best_of_n(
        4,
        lambda idx: {"branch": idx, "patch": f"{plan}#{idx}", "score": 0.7 + idx * 0.1},
        score=lambda c: c["score"],
    )
    return outcome.winner

async def main() -> None:
    client = await flux.Client.connect()  # localhost:7233 or FLUX_API_KEY -> grpc.tryflux.dev:443
    async with flux.Worker(client, coding_agent):
        print(await client.run(coding_agent, "optimize wal batching"))

asyncio.run(main())
```
