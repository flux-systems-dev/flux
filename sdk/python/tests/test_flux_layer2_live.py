from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
SDK_PY_ROOT = Path(__file__).resolve().parents[1]
if str(SDK_PY_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_PY_ROOT))

import flux  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_tcp(port: int, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"Port {port} did not become ready within {timeout_s}s")


# Child worker entrypoint invoked via `python test_flux_layer2_live.py --child-worker ...`
# to test real OS `SIGKILL` mid-step crash & fresh-process Replay Hydration!
def _run_sigkill_child_worker(target: str, marker_dir: str, mode: str) -> None:
    mdir = Path(marker_dir)

    @flux.agent(name="sigkill_failover_agent")
    async def sigkill_failover_agent(ctx: flux.Context, job_name: str) -> dict:
        def step1():
            p = mdir / "step1_count.txt"
            prev = int(p.read_text()) if p.exists() else 0
            p.write_text(str(prev + 1))
            return {"job": job_name, "seed": 42}

        s1 = await ctx.run("prepare-context", step1, timeout="5s")

        def step2():
            flag = mdir / "step2_started.flag"
            flag.write_text("started")
            if mode == "crash_worker_a":
                # Hold step 2 open until parent sends SIGKILL!
                time.sleep(30.0)
            p2 = mdir / "step2_attempts.txt"
            prev = int(p2.read_text()) if p2.exists() else 0
            p2.write_text(str(prev + 1))
            # Access lexical variable `s1` bound in Step 1!
            return s1["seed"] * 10 + len(s1["job"])

        s2 = await ctx.run("long-tool-call", step2, timeout="2s", retries=5)
        s3 = await ctx.run("finalize", lambda: f"{job_name}:{s2}", local=True)
        return {"final": s3, "s1": s1, "s2": s2}

    async def _serve():
        client = await flux.Client.connect(target)
        await flux.serve(sigkill_failover_agent, client=client, task_queue="sigkill-q")

    asyncio.run(_serve())


class TestFluxLayer2Live(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        fluxd_bin = pathlib.Path(os.environ.get("FLUXD_BIN") or (pathlib.Path(os.environ.get("CARGO_TARGET_DIR", str(REPO_ROOT / "target"))) / "release" / "fluxd"))
        if not fluxd_bin.exists():
            raise RuntimeError(f"Missing release binary at {fluxd_bin}")

        cls.tmpdir = tempfile.mkdtemp(prefix="flux_layer2_py_")
        cls.grpc_port = _free_port()
        cls.http_port = _free_port()
        cls.target = f"127.0.0.1:{cls.grpc_port}"

        env = os.environ.copy()
        env["FLUX_TELEMETRY"] = "0"
        env["DO_NOT_TRACK"] = "1"

        cls.fluxd_proc = subprocess.Popen(
            [
                str(fluxd_bin),
                "dev",
                "--listen",
                cls.target,
                "--metrics-listen",
                f"127.0.0.1:{cls.http_port}",
                "--data-dir",
                cls.tmpdir,
                "--fast-dev-nosync",
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_tcp(cls.grpc_port)
        _wait_tcp(cls.http_port)

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, "fluxd_proc", None) is not None:
            cls.fluxd_proc.terminate()
            try:
                cls.fluxd_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                cls.fluxd_proc.kill()
        shutil.rmtree(cls.tmpdir, ignore_errors=True)

    def test_01_single_file_agent_parallel_16mib_cas_e2ee_and_ui_waterfall(self) -> None:
        async def _scenario() -> None:
            e2ee_key = "correct-horse-battery-staple-layer2"
            client = await flux.Client.connect(self.target, encryption_key=e2ee_key)

            raw_16mib = (os.urandom(4096) * 4096)  # 16 MiB binary blob
            expected_sha = hashlib.sha256(raw_16mib).hexdigest()

            @flux.agent
            async def multimodal_research_agent(ctx: flux.Context, topic: str) -> dict:
                # 1. Local fast inline marker step
                norm_topic = await ctx.run("normalize-topic", lambda: topic.strip().upper(), local=True)

                # 2. Parallel `asyncio.gather` tool fan-out + real local HTTP fetch inside ctx.run!
                def fetch_health_http() -> int:
                    with urllib.request.urlopen(f"http://127.0.0.1:{self.http_port}/readyz", timeout=3.0) as r:
                        return r.status

                a_res, b_res, blob = await asyncio.gather(
                    ctx.run("tool-a-http", fetch_health_http),
                    ctx.run("tool-b-calc", lambda: f"{norm_topic}:ok"),
                    ctx.run("load-16mib-cas", lambda: raw_16mib),
                )

                assert isinstance(blob, bytes) and len(blob) == len(raw_16mib)
                digest = await ctx.run("verify-16mib-sha", lambda: hashlib.sha256(blob).hexdigest())
                uid = str(ctx.uuid4())
                return {
                    "topic": norm_topic,
                    "http_status": a_res,
                    "b": b_res,
                    "sha256": digest,
                    "len": len(blob),
                    "uuid": uid,
                }

            wf_id = "layer2-py-e2ee-16mib-1"
            async with flux.Worker(client, multimodal_research_agent, task_queue="py-l2-q1"):
                handle = await client.start(multimodal_research_agent, "  durable agents  ", id=wf_id, task_queue="py-l2-q1")
                out = await handle.result(timeout=30.0)

            self.assertEqual(out["topic"], "DURABLE AGENTS")
            self.assertEqual(out["http_status"], 200)
            self.assertEqual(out["b"], "DURABLE AGENTS:ok")
            self.assertEqual(out["sha256"], expected_sha)
            self.assertEqual(out["len"], 16 * 1024 * 1024)

            # Verify raw history on `fluxd` is zero-knowledge AES-256-GCM encrypted!
            import temporalio.api.common.v1 as common_v1
            import temporalio.api.workflowservice.v1 as ws_v1

            hist = await client.temporal_client.workflow_service.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace="default",
                    execution=common_v1.WorkflowExecution(workflow_id=wf_id, run_id=handle.run_id),
                )
            )
            completed_ev = hist.history.events[-1]
            completed_pl = completed_ev.workflow_execution_completed_event_attributes.result.payloads[0]
            self.assertEqual(bytes(completed_pl.metadata["encoding"]), b"binary/encrypted")
            self.assertEqual(bytes(completed_pl.metadata["encryption-cipher"]), b"AES-256-GCM-HKDF-SHA256")

            # Verify Web Console UI API sees human-readable `ctx.run` activity step names!
            ui_url = f"http://127.0.0.1:{self.http_port}/api/v1/ui/execution?namespace=default&workflow_id={wf_id}&run_id={handle.run_id}"
            with urllib.request.urlopen(ui_url, timeout=5.0) as resp:
                ui_json = json.loads(resp.read().decode("utf-8"))
            dumped = json.dumps(ui_json)
            self.assertIn("tool-a-http", dumped)
            self.assertIn("tool-b-calc", dumped)
            self.assertIn("load-16mib-cas", dumped)

        asyncio.run(_scenario())

    def test_02_real_sigkill_worker_crash_and_replay_hydration_zero_duplicate_side_effects(self) -> None:
        marker_dir = tempfile.mkdtemp(prefix="flux_sigkill_markers_")
        try:
            env = os.environ.copy()
            env["FLUX_TELEMETRY"] = "0"
            env["DO_NOT_TRACK"] = "1"

            # 1. Boot Worker A in an isolated OS child process
            worker_a = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--child-worker",
                    self.target,
                    marker_dir,
                    "crash_worker_a",
                ],
                env=env,
            )

            async def _drive_failover() -> dict:
                client = await flux.Client.connect(self.target)
                handle = await client.start(
                    "sigkill_failover_agent",
                    "customer-run",
                    id="sigkill-failover-1",
                    task_queue="sigkill-q",
                )

                # Wait until Worker A finishes Step 1 AND enters Step 2
                flag_path = Path(marker_dir) / "step2_started.flag"
                deadline = time.time() + 15.0
                while time.time() < deadline and not flag_path.exists():
                    await asyncio.sleep(0.05)
                self.assertTrue(flag_path.exists(), "Worker A never entered step 2")

                # Hard SIGKILL Worker A mid-flight!
                os.kill(worker_a.pid, signal.SIGKILL)
                worker_a.wait(timeout=5)

                # Boot completely fresh Worker B (zero `_hot_closures` RAM!)
                worker_b = subprocess.Popen(
                    [
                        sys.executable,
                        str(Path(__file__).resolve()),
                        "--child-worker",
                        self.target,
                        marker_dir,
                        "healthy_worker_b",
                    ],
                    env=env,
                )
                try:
                    return await handle.result(timeout=25.0)
                finally:
                    worker_b.terminate()
                    try:
                        worker_b.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        worker_b.kill()

            res = asyncio.run(_drive_failover())
            self.assertEqual(res["s2"], 42 * 10 + len("customer-run"))
            self.assertEqual(res["final"], f"customer-run:{420 + len('customer-run')}")
            # CRITICAL PROOF: Step 1 executed EXACTLY ONCE across SIGKILL + Replay Hydration!
            step1_count = int((Path(marker_dir) / "step1_count.txt").read_text())
            self.assertEqual(step1_count, 1)
        finally:
            shutil.rmtree(marker_dir, ignore_errors=True)

    def test_03_determinism_guard_flux1001_and_cursor_diff_flux1100(self) -> None:
        async def _scenario() -> None:
            client = await flux.Client.connect(self.target)

            @flux.agent
            async def illegal_io_agent(ctx: flux.Context) -> str:
                # Direct HTTP call outside `ctx.run()` MUST trigger [FLUX1001]!
                urllib.request.urlopen(f"http://127.0.0.1:{self.http_port}/readyz")
                return "unreachable"

            async with flux.Worker(client, illegal_io_agent, task_queue="py-guard-q"):
                with self.assertRaises(flux.FluxDeterminismError) as cm:
                    await client.run(illegal_io_agent, task_queue="py-guard-q", timeout=10.0)
                self.assertIn("[FLUX1001]", str(cm.exception))

            # Now test [FLUX1100] replay cursor mismatch when code changes mid-flight!
            @flux.agent(name="cursor_diff_agent")
            async def v1_agent(ctx: flux.Context) -> str:
                x = await ctx.run("original-step-name", lambda: "v1")
                await ctx.wait_for("proceed")
                return x

            @flux.agent(name="cursor_diff_agent")
            async def v2_mutated_agent(ctx: flux.Context) -> str:
                x = await ctx.run("accidental-renamed-step", lambda: "v2")
                return x

            async with flux.Worker(client, v1_agent, task_queue="py-diff-q"):
                h = await client.start(v1_agent, id="cursor-diff-1", task_queue="py-diff-q")
                await asyncio.sleep(0.4)

            async with flux.Worker(client, v2_mutated_agent, task_queue="py-diff-q"):
                await h.signal("proceed", {"go": True})
                with self.assertRaises(flux.FluxNondeterminismError) as cm2:
                    await h.result(timeout=10.0)
                self.assertIn("[FLUX1100]", str(cm2.exception))

        asyncio.run(_scenario())

    def test_04_sleep_wait_for_awakeable_and_best_of_n_8_cow_fork(self) -> None:
        async def _scenario() -> None:
            client = await flux.Client.connect(self.target)
            published_tokens: list[str] = []

            @flux.agent
            async def interactive_speculative_agent(ctx: flux.Context, prompt: str) -> dict:
                await ctx.sleep("50ms")
                approval = await ctx.wait_for("human_approval", timeout="15s")

                tok, awk_promise = ctx.awakeable(timeout="15s")
                await ctx.run("publish-webhook-token", lambda: published_tokens.append(tok) or True)
                webhook_payload = await awk_promise

                # Speculative 8-branch CoW fork + scoring + automatic loser pruning!
                scores_by_branch = [12.0, 44.5, 91.0, 18.0, 99.5, 63.0, 7.0, 88.0]
                bon = await ctx.best_of_n(
                    8,
                    lambda idx: {
                        "branch": idx,
                        "answer": f"{prompt}-candidate-{idx}",
                        "quality": scores_by_branch[idx],
                    },
                    score=lambda cand: cand["quality"],
                )
                return {
                    "approval": approval,
                    "webhook": webhook_payload,
                    "winner": bon.winner,
                    "winner_score": bon.winner_score,
                    "pruned_count": bon.pruned_count,
                    "fork_latency_ns": bon.fork_latency_ns,
                }

            async with flux.Worker(client, interactive_speculative_agent, task_queue="py-spec-q"):
                h = await client.start(
                    interactive_speculative_agent,
                    "patch-bug",
                    id="speculative-agent-1",
                    task_queue="py-spec-q",
                )
                await asyncio.sleep(0.15)
                await h.signal("human_approval", {"approved_by": "operator"})

                deadline = time.time() + 10.0
                while time.time() < deadline and not published_tokens:
                    await asyncio.sleep(0.05)
                self.assertEqual(len(published_tokens), 1)
                await client.resolve_awakeable(published_tokens[0], {"ci_passed": True})

                res = await h.result(timeout=30.0)

            self.assertEqual(res["approval"], {"approved_by": "operator"})
            self.assertEqual(res["webhook"], {"ci_passed": True})
            self.assertEqual(res["winner"]["branch"], 4)
            self.assertEqual(res["winner_score"], 99.5)
            self.assertEqual(res["pruned_count"], 7)

        asyncio.run(_scenario())

    def test_05_entity_virtual_object_handlers_shared_queries_and_continue_as_new_compaction(self) -> None:
        async def _scenario() -> None:
            client = await flux.Client.connect(self.target)

            @flux.entity(compact_every=3)
            class AgentMemorySession:
                def initial_state(self) -> dict:
                    return {"messages": [], "tokens_used": 0}

                @flux.handler
                async def append_turn(self, ctx: flux.Context, text: str) -> dict:
                    tok_count = await ctx.run("count-tokens", lambda: len(text.split()) * 10)
                    self.state["messages"].append(text)
                    self.state["tokens_used"] += tok_count
                    return {"turn": len(self.state["messages"]), "tokens_used": self.state["tokens_used"]}

                @flux.shared
                def snapshot(self) -> dict:
                    return dict(self.state)

            import temporalio.api.common.v1 as common_v1
            import temporalio.api.workflowservice.v1 as ws_v1

            async with flux.Worker(client, AgentMemorySession, task_queue="py-entity-q"):
                sess = client.entity(AgentMemorySession, "user-42", task_queue="py-entity-q")

                r1 = await sess.append_turn("hello world")
                self.assertEqual(r1, {"turn": 1, "tokens_used": 20})

                desc_before = await client.temporal_client.workflow_service.describe_workflow_execution(
                    ws_v1.DescribeWorkflowExecutionRequest(
                        namespace="default",
                        execution=common_v1.WorkflowExecution(workflow_id=sess.workflow_id),
                    )
                )
                first_run_id = desc_before.workflow_execution_info.execution.run_id

                # Drive turns 2, 3 (triggers ContinueAsNew compaction!), 4, and 5!
                for i in range(2, 6):
                    ri = await sess.append_turn(f"turn number {i}")
                    self.assertEqual(ri["turn"], i)

                snap = await sess.snapshot()
                self.assertEqual(len(snap["messages"]), 5)
                self.assertEqual(snap["tokens_used"], 20 + 4 * 30)

                desc_after = await client.temporal_client.workflow_service.describe_workflow_execution(
                    ws_v1.DescribeWorkflowExecutionRequest(
                        namespace="default",
                        execution=common_v1.WorkflowExecution(workflow_id=sess.workflow_id),
                    )
                )
                second_run_id = desc_after.workflow_execution_info.execution.run_id
                self.assertNotEqual(
                    first_run_id,
                    second_run_id,
                    "Entity with compact_every=3 should have rotated run_id via ContinueAsNew!",
                )

        asyncio.run(_scenario())


if __name__ == "__main__":
    if len(sys.argv) >= 5 and sys.argv[1] == "--child-worker":
        _run_sigkill_child_worker(sys.argv[2], sys.argv[3], sys.argv[4])
    else:
        unittest.main()
