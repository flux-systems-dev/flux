# 2-Minute Quickstart

This guide gets a local `fluxd` server running and executes your first durable workflow.

## 1. Start the Flux server

Run the multi-arch (`linux/amd64` and `linux/arm64`) container:

```bash
docker run --rm -p 7233:7233 -p 9090:9090 public.ecr.aws/q2q3q6n9/fluxd:latest
```

To persist workflow state across container restarts, mount a volume to `/var/lib/flux`:

```bash
docker run -d --name fluxd \
  -p 7233:7233 \
  -p 9090:9090 \
  -v flux-data:/var/lib/flux \
  public.ecr.aws/q2q3q6n9/fluxd:latest
```

*(Optional: pass `-e FLUX_TELEMETRY=0` or `-e DO_NOT_TRACK=1` to disable anonymous dev container counters. Source builds disable telemetry by default.)*

Verify the server is healthy and open the Web Console:

* **Health check:** `curl http://localhost:9090/healthz`
* **Web Console:** `http://localhost:9090/ui/`

## 2. Run your first workflow

Install the official Temporal Python SDK:

```bash
pip install temporalio
```

Save the following as `quickstart.py` and run `python quickstart.py`:

```python
import asyncio
from datetime import timedelta
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker

@activity.defn
async def greet(name: str) -> str:
    return f"Hello, {name}!"

@workflow.defn
class GreetingWorkflow:
    @workflow.run
    async def run(self, name: str) -> str:
        return await workflow.execute_activity(
            greet,
            name,
            start_to_close_timeout=timedelta(seconds=10),
        )

async def main() -> None:
    client = await Client.connect("localhost:7233", namespace="default")
    async with Worker(
        client,
        task_queue="quickstart-tq",
        workflows=[GreetingWorkflow],
        activities=[greet],
    ):
        result = await client.execute_workflow(
            GreetingWorkflow.run,
            "Flux",
            id="greeting-001",
            task_queue="quickstart-tq",
        )
        print(result)

if __name__ == "__main__":
    asyncio.run(main())
```

Open `http://localhost:9090/ui/` to inspect the completed execution and its event history.

## 3. Fork a running workflow

Install the optional `Apache-2.0 OR MIT` Python companion package (`https://tryflux.dev/sdk/flux_temporal-0.2.0-py3-none-any.whl`, or `./sdk/python` from a local clone) to unlock `64 MiB` gRPC message limits and typed `fork_workflow` / `prune_branches` helpers:

```bash
pip install "https://tryflux.dev/sdk/flux_temporal-0.2.0-py3-none-any.whl"
```

```python
from flux_temporal import Client, fork_workflow, prune_branches

client = await Client.connect("localhost:7233", namespace="default")
handle = client.get_workflow_handle("my-running-agent-id")

# Split an active workflow execution into 4 parallel live branches from its current checkpoint:
forked = await fork_workflow(handle, 4)
for branch in forked.child_executions:
    print(branch.workflow_id, branch.run_id)
```

## 4. Use Flux in GitHub Actions CI

Drop `fluxd` into `.github/workflows/ci.yml` as a single service container for integration tests:

```yaml
jobs:
  workflow-tests:
    runs-on: ubuntu-latest
    services:
      flux:
        image: public.ecr.aws/q2q3q6n9/fluxd:latest
        env:
          FLUX_TELEMETRY: "0"
        ports:
          - 7233:7233
          - 9090:9090
        options: >-
          --health-cmd="curl -fsS http://127.0.0.1:9090/healthz"
          --health-interval=2s
          --health-timeout=2s
          --health-retries=10
```

Next: see [SDK Connection Guides](./sdk-guides.md) for TypeScript, Go, Java, Ruby, and PHP examples.
