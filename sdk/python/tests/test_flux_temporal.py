"""Unit tests for canonical `flux_temporal` Python SDK (`sdk/python`)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import AsyncMock, patch

SDK_PYTHON_ROOT = Path(__file__).resolve().parent.parent
if str(SDK_PYTHON_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_PYTHON_ROOT))

import temporalio.api.common.v1 as common_v1
import temporalio.api.workflowservice.v1 as ws_v1
from temporalio.exceptions import ApplicationError
import temporalio.service as t_service

import flux_temporal
from flux_temporal import (
    AesGcmPayloadCodec,
    Client,
    best_of_n,
    create_rollout_activities,
    execute_best_of_n,
    fork,
    fork_workflow,
    is_loopback_endpoint,
    normalize_endpoint,
    prune,
    select_best_branch,
    start_codec_http_server,
    tree_search,
)


class RPCError(Exception):
    def __init__(self, message: str, status: int) -> None:
        super().__init__(message)
        self.status = status


class TestFluxTemporalPythonSdk(unittest.IsolatedAsyncioTestCase):
    def test_exact_loopback_tls_detection_blocks_prefix_spoofing(self) -> None:
        # True loopback endpoints ONLY
        for lo in (
            "127.0.0.1:7233",
            "localhost:7233",
            "LOCALHOST:7233",
            "[::1]:7233",
            "::1",
            "[0:0:0:0:0:0:0:1]:7233",
        ):
            self.assertTrue(is_loopback_endpoint(lo), f"expected loopback=True for {lo}")
            _, use_tls = normalize_endpoint(lo, None, "flx_key_key")
            self.assertIs(use_tls, False, f"expected tls=False for {lo}")

        # Non-loopback endpoints including prefix lookalikes MUST enable TLS when api_key is set
        for remote in (
            "127.evil.com:7233",
            "127.attacker.example:7233",
            "127.0.0.2:7233",
            "localhost.evil.com:7233",
            "0.0.0.0:7233",
            "[::]:7233",
            "cluster.tryflux.dev:7233",
            "grpc.tryflux.dev:443",
        ):
            self.assertFalse(is_loopback_endpoint(remote), f"expected loopback=False for {remote}")
            _, use_tls = normalize_endpoint(remote, None, "flx_key_key")
            self.assertIs(use_tls, True, f"expected tls=True for {remote}")

        # Preserve explicit TLSConfig object
        tls_cfg = t_service.TLSConfig(domain="mtls.flux.internal")
        clean, resolved = normalize_endpoint("https://mtls.flux.internal:7233/", tls_cfg, "flx_key")
        self.assertEqual(clean, "mtls.flux.internal:7233")
        self.assertIs(resolved, tls_cfg)

    def test_optional_cryptography_lazy_import(self) -> None:
        # Simulate an environment where `cryptography` is not installed
        saved = {
            k: v
            for k, v in sys.modules.items()
            if k == "cryptography" or k.startswith("cryptography.")
        }
        try:
            for k in list(saved):
                sys.modules.pop(k, None)
            with patch.dict(
                sys.modules,
                {
                    "cryptography": None,
                    "cryptography.hazmat": None,
                    "cryptography.hazmat.primitives": None,
                    "cryptography.hazmat.primitives.ciphers": None,
                    "cryptography.hazmat.primitives.ciphers.aead": None,
                },
            ):
                # Importing flux_temporal and non-E2EE helpers works with zero cryptography
                self.assertTrue(callable(Client.connect))
                with self.assertRaises(ImportError) as ctx:
                    AesGcmPayloadCodec("secret-passphrase")
                self.assertIn("flux-temporal[e2ee]", str(ctx.exception))
        finally:
            sys.modules.update(saved)

    async def test_fork_workflow_and_select_best_branch_dual_signatures(self) -> None:
        pruned_batches: list[list[str]] = []

        async def fake_query_workflow(req: Any) -> Any:
            qtype = req.query.query_type
            qarg = json.loads(req.query.query_args.payloads[0].data.decode("utf-8"))
            if qtype == "__flux_fork__":
                rids = [f"run-{i}" for i in range(1, qarg["branch_count"] + 1)]
                body = {
                    "fork_latency_ns": 350,
                    "run_ids": rids,
                    "child_executions": [
                        {"workflow_id": req.execution.workflow_id, "run_id": r} for r in rids
                    ],
                }
            else:
                pruned_batches.append(list(qarg["run_ids"]))
                body = {"pruned_count": len(qarg["run_ids"])}
            return ws_v1.QueryWorkflowResponse(
                query_result=common_v1.Payloads(
                    payloads=[common_v1.Payload(data=json.dumps(body).encode("utf-8"))]
                )
            )

        scores_by_run = {
            "run-1": {"score": 9007199254740992},
            "run-2": {"score": 9007199254740993},
            "run-3": {"score": 42},
        }

        def get_workflow_handle(wf_id: str, run_id: str | None = None) -> Any:
            async def _result() -> Any:
                return scores_by_run[run_id or "run-1"]

            return SimpleNamespace(
                id=wf_id,
                run_id=run_id,
                result_run_id=None,
                first_execution_run_id=None,
                result=_result,
                _client=fake_client,
            )

        fake_client = SimpleNamespace(
            namespace="default",
            workflow_service=SimpleNamespace(query_workflow=fake_query_workflow),
            get_workflow_handle=get_workflow_handle,
        )
        root_handle = get_workflow_handle("agent-001", "run-0")

        # 1. Dashboard quickstart style: fork_workflow(client, handle, 3) + select_best_branch(client, forked, score_fn=...)
        forked = await fork_workflow(fake_client, root_handle, 3, wake_sleeping_timers=True)
        self.assertEqual(forked.workflow_id, "agent-001")
        self.assertEqual(forked.run_ids, ["run-1", "run-2", "run-3"])

        winner = await select_best_branch(
            fake_client,
            forked,
            score_fn=lambda r: r["score"],
        )
        self.assertEqual(winner.winner_run_id, "run-2")
        self.assertEqual(pruned_batches[-1], ["run-1", "run-3"])

        # 2. Classic style: fork(handle, 2) + prune(handle, [...])
        forked2 = await fork(root_handle, 2)
        self.assertEqual(len(forked2.run_ids), 2)
        pruned_n = await prune(root_handle, ["run-1"])
        self.assertEqual(pruned_n, 1)

    async def test_unknown_grpc_code_prunes_branches_instead_of_leaking(self) -> None:
        pruned_batches: list[list[str]] = []

        async def fake_query(name: str, payload: dict[str, Any]) -> dict[str, Any]:
            if name == "__flux_fork__":
                return {
                    "fork_latency_ns": 400,
                    "run_ids": ["b1", "b2"],
                    "child_executions": [
                        {"workflow_id": "wf-err", "run_id": "b1"},
                        {"workflow_id": "wf-err", "run_id": "b2"},
                    ],
                }
            pruned_batches.append(list(payload["run_ids"]))
            return {"pruned_count": len(payload["run_ids"])}

        def get_workflow_handle(wf_id: str, run_id: str | None = None) -> Any:
            async def _result() -> Any:
                raise RPCError("server unknown error", status=2)

            return SimpleNamespace(id=wf_id, run_id=run_id, query=fake_query, result=_result)

        fake_client = SimpleNamespace(
            namespace="default",
            get_workflow_handle=get_workflow_handle,
        )
        handle = SimpleNamespace(id="wf-err", run_id="r0", query=fake_query)
        with self.assertRaises(RPCError):
            await best_of_n(fake_client, handle, 2, score_fn=lambda x: 1.0)
        self.assertEqual(pruned_batches[-1], ["b1", "b2"])

    async def test_workflow_helpers_raise_application_error_and_prune_parent_immediately(self) -> None:
        # 1. Inside workflow context, invalid args and all-branch failures raise ApplicationError
        with patch("temporalio.workflow.in_workflow", return_value=True):
            with self.assertRaises(ApplicationError) as bad_cnt:
                await execute_best_of_n(0, "cand_act")
            self.assertTrue(bad_cnt.exception.non_retryable)

            fake_info = SimpleNamespace(workflow_id="wf-1", task_queue="tq-1")
            exec_act_calls: list[tuple[str, Any]] = []

            async def fake_execute_activity(name: str, *, args: list[Any], **_kw: Any) -> Any:
                exec_act_calls.append((name, args))
                if name == flux_temporal.SYS_ACTIVITY_ROLLOUT:
                    return {
                        "cohort_workflow_id": "wf-1__bon_test",
                        "parent_run_id": "",
                        "fork_latency_ns": 500,
                        "run_ids": ["r1", "r2"],
                        "results": [None, None],
                        "errors": ["boom-1", "boom-2"],
                    }
                return {"pruned_count": 2}

            with (
                patch("temporalio.workflow.info", return_value=fake_info),
                patch("temporalio.workflow.uuid4", return_value="abcd1234"),
                patch("temporalio.workflow.execute_activity", side_effect=fake_execute_activity),
            ):
                with self.assertRaises(ApplicationError) as bon_err:
                    await execute_best_of_n(2, "cand_act", "prompt")
                self.assertTrue(bon_err.exception.non_retryable)
                self.assertEqual(exec_act_calls[-1][0], flux_temporal.SYS_ACTIVITY_PRUNE)

        # 2. _sys_rollout prunes sleeping parent_run_id BEFORE awaiting slow candidate branches
        events_order: list[str] = []

        async def fake_start_workflow(*_args: Any, **_kwargs: Any) -> Any:
            return SimpleNamespace(
                id="wf-cohort",
                run_id="parent-0",
                cancel=AsyncMock(),
            )

        def get_workflow_handle(wf_id: str, run_id: str | None = None) -> Any:
            async def _result() -> Any:
                events_order.append(f"await_branch:{run_id}")
                return {"score": 1.0}

            async def _query(qname: str, payload: dict[str, Any]) -> dict[str, Any]:
                if qname == "__flux_fork__":
                    events_order.append("fork")
                    return {
                        "fork_latency_ns": 300,
                        "run_ids": ["child-1", "child-2"],
                        "child_executions": [
                            {"workflow_id": wf_id, "run_id": "child-1"},
                            {"workflow_id": wf_id, "run_id": "child-2"},
                        ],
                    }
                events_order.append(f"prune:{','.join(payload['run_ids'])}")
                return {"pruned_count": len(payload["run_ids"])}

            return SimpleNamespace(id=wf_id, run_id=run_id, result=_result, query=_query)

        raw_client = SimpleNamespace(
            namespace="default",
            start_workflow=fake_start_workflow,
            get_workflow_handle=get_workflow_handle,
        )
        # Attach query to parent handle too
        async def start_with_query(*_a: Any, **_kw: Any) -> Any:
            return get_workflow_handle("wf-cohort", "parent-0")

        raw_client.start_workflow = start_with_query

        with patch("flux_temporal.wait_until_timer_started", new_callable=AsyncMock):
            acts = {fn.__name__: fn for fn in create_rollout_activities(raw_client)}
            out = await acts["_sys_rollout"](
                {
                    "cohort_workflow_id": "wf-cohort",
                    "task_queue": "default",
                    "count": 2,
                    "activity_name": "cand_act",
                    "args": [],
                    "timeout_seconds": 30.0,
                    "retries": 0,
                }
            )
            self.assertEqual(out["parent_run_id"], "")
            self.assertEqual(events_order[0], "fork")
            self.assertEqual(events_order[1], "prune:parent-0")
            self.assertTrue(events_order[2].startswith("await_branch:"))

    async def test_zero_arg_env_connect_auto_resolves_cloud_and_local(self) -> None:
        captured: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

        async def fake_t_connect(*args: Any, **kwargs: Any) -> Any:
            captured.append((args, kwargs))
            return SimpleNamespace(args=args, kwargs=kwargs)

        with patch("temporalio.client.Client.connect", side_effect=fake_t_connect):
            with patch.dict("os.environ", {}, clear=True):
                await Client.connect()
                self.assertEqual(captured[-1][0][0], "127.0.0.1:7233")
                self.assertIs(captured[-1][1]["tls"], False)
                self.assertEqual(captured[-1][1]["namespace"], "default")

            with patch.dict(
                "os.environ",
                {"FLUX_API_KEY": "flx_key_abc123", "FLUX_NAMESPACE": "team-prod"},
                clear=True,
            ):
                await Client.connect()
                self.assertEqual(captured[-1][0][0], "grpc.tryflux.dev:443")
                self.assertIs(captured[-1][1]["tls"], True)
                self.assertEqual(captured[-1][1]["api_key"], "flx_key_abc123")
                self.assertEqual(captured[-1][1]["namespace"], "team-prod")

    async def test_tree_search_multi_depth_beam_and_pruning(self) -> None:
        pruned_batches: list[list[str]] = []
        fork_counter = 0
        run_scores: dict[str, float] = {}

        async def fake_query(name: str, payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal fork_counter
            if name == "__flux_fork__":
                rids = []
                for _ in range(payload["branch_count"]):
                    fork_counter += 1
                    rid = f"node-{fork_counter}"
                    run_scores[rid] = float(fork_counter * 10)
                    rids.append(rid)
                return {
                    "fork_latency_ns": 300,
                    "run_ids": rids,
                    "child_executions": [{"workflow_id": "wf-beam", "run_id": r} for r in rids],
                }
            pruned_batches.append(list(payload["run_ids"]))
            return {"pruned_count": len(payload["run_ids"])}

        def get_workflow_handle(wf_id: str, run_id: str | None = None) -> Any:
            async def _result() -> Any:
                return {"run_id": run_id, "score": run_scores[run_id or "node-1"]}

            return SimpleNamespace(
                id=wf_id,
                run_id=run_id,
                result=_result,
                query=fake_query,
            )

        fake_client = SimpleNamespace(namespace="default", get_workflow_handle=get_workflow_handle)
        root_h = get_workflow_handle("wf-beam", "root-0")

        res = await tree_search(
            fake_client,
            root_h,
            beam_width=2,
            branch_factor=3,
            max_depth=2,
            step_fn=lambda bh, d, idx: bh.result(),
            score_fn=lambda v: v["score"],
        )
        # Depth 0 forks 3 (node-1, node-2, node-3), keeps top 2 (node-3, node-2), prunes root-0 + node-1
        # Depth 1 forks 2*3 = 6 (node-4..node-9), keeps top 1 (node-9 = 90.0), prunes node-3, node-2 + node-4..node-8
        self.assertEqual(res.winner_run_id, "node-9")
        self.assertEqual(res.winner_score, 90.0)
        self.assertEqual(res.total_forked, 9)
        self.assertEqual(len(res.depths), 2)
        self.assertEqual(res.depths[0].survivor_run_ids, ["node-3", "node-2"])
        self.assertEqual(res.depths[1].survivor_run_ids, ["node-9"])
        # Every non-winning node + root-0 was pruned (1 root + 8 non-winners = 9 pruned!)
        self.assertEqual(res.total_pruned, 9)

    async def test_codec_http_server_browser_unlock_roundtrip(self) -> None:
        import base64
        import urllib.request

        codec = AesGcmPayloadCodec("my-super-secret-passphrase")
        srv = await start_codec_http_server(codec, host="127.0.0.1", port=0)
        port = srv.sockets[0].getsockname()[1]
        try:
            plain_req = {
                "payloads": [
                    {
                        "metadata": {"encoding": base64.b64encode(b"json/plain").decode("ascii")},
                        "data": base64.b64encode(b'{"secret_plan":"buy_gpus"}').decode("ascii"),
                    }
                ]
            }

            def _post(path: str, body: dict[str, Any]) -> dict[str, Any]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return json.loads(resp.read().decode("utf-8"))

            enc_resp = await asyncio.to_thread(_post, "/encode", plain_req)
            enc_meta = enc_resp["payloads"][0]["metadata"]
            self.assertEqual(
                base64.b64decode(enc_meta["encoding"]),
                b"binary/encrypted",
            )
            dec_resp = await asyncio.to_thread(_post, "/decode", enc_resp)
            dec_data = base64.b64decode(dec_resp["payloads"][0]["data"])
            self.assertEqual(json.loads(dec_data.decode("utf-8")), {"secret_plan": "buy_gpus"})
        finally:
            srv.close()
            await srv.wait_closed()


if __name__ == "__main__":
    unittest.main()
