"""
`flux_temporal`: Canonical Flux companion for the Temporal Python SDK (`temporalio>=1.20.0`).

Provides:
- `Client.connect(...)`: Drop-in `temporalio.client.Client` connection helper with exact
  loopback TLS auto-detection, 64 MiB CAS `PayloadLimitsConfig`, and optional lazy E2EE
  (`AesGcmPayloadCodec` via `pip install "flux-temporal[e2ee]"`).
- `fork` / `fork_workflow`: ~15-40 us server-side Copy-on-Write speculative workflow branching
  (one gRPC round-trip end-to-end).
- `prune` / `prune_branches`: Immediate O(1) arena ref-count state release for losing branches.
- `best_of_n` & `select_best_branch`: Parallel rollout, sync/async candidate scoring, and
  immediate loser/parent pruning (`prune_losers=True`, `prune_parent=True` by default; pass
  `prune_losers=False` / `prune_parent=False` to retain losing-branch histories for cost/eval auditing).
- `BranchRunnerWorkflow`, `create_rollout_activities`, `execute_best_of_n`: Non-blocking,
  replay-safe in-workflow Best-of-N rollout helpers that raise `ApplicationError` on
  validation/branch failures (never stalling workflow tasks) and immediately prune the
  sleeping barrier parent so it can never wake up and re-execute candidate side effects.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import inspect
import json
import math
import os
import sys
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, List, Sequence, TypeVar, Union

import temporalio.activity as _t_activity
import temporalio.client as _t_client
import temporalio.common as _t_common
from temporalio.common import RetryPolicy
import temporalio.converter as _t_converter
from temporalio.exceptions import ApplicationError, FailureError
import temporalio.service as _t_service
import temporalio.workflow as _t_workflow

from .codec import AesGcmPayloadCodec, start_codec_http_server

__version__ = "0.2.0"

T = TypeVar("T")

_MAX_FORK_BRANCHES = 128
_BARRIER_SLEEP_SECONDS = 86400 * 365

# Explicit transient transport/failover gRPC status codes ONLY:
# DEADLINE_EXCEEDED=4, ABORTED=10, UNAVAILABLE=14.
# Note: UNKNOWN=2 is intentionally excluded so server-side application/handler errors
# still prune spawned branches cleanly instead of leaking them.
_TRANSIENT_GRPC_CODES = frozenset((4, 10, 14))
# Non-retryable gRPC codes during history readiness polling (NOT_FOUND=5, PERMISSION_DENIED=7, UNAUTHENTICATED=16)
_FATAL_POLL_GRPC_CODES = frozenset((3, 5, 7, 12, 16))
_TRANSIENT_SOCKET_PATTERNS = (
    "econnrefused",
    "econnreset",
    "epipe",
    "etimedout",
    "enetunreach",
    "ehostunreach",
    "connection refused",
    "connection reset",
    "broken pipe",
    "socket hang up",
    "transport closing",
    "h2 protocol error",
)

SYS_ACTIVITY_FORK = "__flux_temporal_sys_fork__"
SYS_ACTIVITY_PRUNE = "__flux_temporal_sys_prune__"
SYS_ACTIVITY_ROLLOUT = "__flux_temporal_sys_rollout__"
SYS_WORKFLOW_BRANCH_RUNNER = "__flux_temporal_branch_runner__"


@dataclass(frozen=True)
class ChildBranch:
    workflow_id: str
    run_id: str


@dataclass(frozen=True)
class ForkResult:
    fork_latency_ns: int
    run_ids: List[str]
    child_executions: List[ChildBranch]
    workflow_id: str = ""


@dataclass(frozen=True)
class BestOfNResult:
    winner_run_id: str
    winner_result: Any
    winner_score: float
    fork_latency_ns: int
    pruned_count: int
    all_results: List[Any]


@dataclass(frozen=True)
class TreeSearchDepthSummary:
    depth: int
    expanded_count: int
    survivor_run_ids: List[str]
    best_score: float
    pruned_count: int


@dataclass(frozen=True)
class TreeSearchResult:
    winner_run_id: str
    winner_result: Any
    winner_score: float
    total_forked: int
    total_pruned: int
    total_fork_latency_ns: int
    depths: List[TreeSearchDepthSummary] = field(default_factory=list)


def _in_temporal_workflow() -> bool:
    try:
        return bool(_t_workflow.in_workflow())
    except Exception:
        return False


def _raise_workflow_safe(exc_cls: type[Exception], message: str) -> None:
    if _in_temporal_workflow():
        raise ApplicationError(message, type=exc_cls.__name__, non_retryable=True)
    raise exc_cls(message)


def _reraise_workflow_safe(exc: BaseException) -> None:
    if _in_temporal_workflow() and not isinstance(
        exc, (FailureError, asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    ):
        raise ApplicationError(
            str(exc) or type(exc).__name__,
            type=type(exc).__name__,
            non_retryable=True,
        ) from exc
    raise exc


def is_loopback_endpoint(endpoint: str) -> bool:
    """
    Return `True` ONLY when `endpoint` targets an exact local loopback host
    (`localhost`, `127.0.0.1`, or `::1`).

    Never matches prefix lookalikes such as `127.evil.com`, `127.0.0.2`,
    `localhost.evil.com`, or wildcard `0.0.0.0` / `::`.
    """
    s = endpoint.strip().lower()
    if "://" in s:
        s = s.split("://", 1)[1]
    s = s.split("/", 1)[0]
    if not s:
        return False
    if s.startswith("["):
        end = s.find("]")
        if end == -1:
            return False
        host = s[1:end]
        return host in ("::1", "0:0:0:0:0:0:0:1")
    if s.count(":") > 1:
        return s in ("::1", "0:0:0:0:0:0:0:1")
    host = s.rsplit(":", 1)[0] if ":" in s else s
    return host in ("localhost", "127.0.0.1")


def normalize_endpoint(
    endpoint: str,
    tls: bool | _t_service.TLSConfig | None = None,
    api_key: str | None = None,
) -> tuple[str, bool | _t_service.TLSConfig]:
    """
    Normalize a Flux gRPC endpoint and determine TLS configuration.

    When `tls` is omitted (`None`) and `api_key` is provided, TLS is enabled
    automatically for every non-loopback endpoint so credentials are never sent
    in cleartext over remote networks.
    """
    trimmed = endpoint.strip()
    if trimmed.startswith("https://"):
        clean = trimmed[len("https://") :].rstrip("/")
        if tls is not None and not isinstance(tls, bool):
            return clean, tls
        return clean, False if tls is False else True
    if trimmed.startswith("http://"):
        clean = trimmed[len("http://") :].rstrip("/")
        if tls is not None:
            return clean, tls if not isinstance(tls, bool) else bool(tls)
        return clean, False
    clean = trimmed.rstrip("/")
    if tls is not None:
        return clean, tls if not isinstance(tls, bool) else bool(tls)
    auto_tls = clean.endswith(":443") or (bool(api_key) and not is_loopback_endpoint(clean))
    return clean, auto_tls


class Client(_t_client.Client):
    """
    Drop-in `temporalio.client.Client` subclass with Flux 64 MiB CAS payload limits,
    environment-aware zero-arg `connect()`, safe remote API-key TLS auto-detection,
    and optional lazy AES-256-GCM E2EE.
    """

    @staticmethod  # type: ignore[override]
    async def connect(
        target_host: str | None = None,
        *,
        namespace: str | None = None,
        api_key: str | None = None,
        tls: bool | _t_service.TLSConfig | None = None,
        encryption_key: bytes | str | None = None,
        data_converter: _t_converter.DataConverter | None = None,
        rpc_metadata: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> _t_client.Client:
        resolved_api_key = (
            api_key
            if api_key is not None
            else (os.environ.get("FLUX_API_KEY") or os.environ.get("TEMPORAL_API_KEY") or None)
        )
        resolved_host = (
            target_host
            or os.environ.get("FLUX_ADDRESS")
            or os.environ.get("TEMPORAL_ADDRESS")
            or ("grpc.tryflux.dev:443" if resolved_api_key else "127.0.0.1:7233")
        )
        resolved_namespace = (
            namespace
            or os.environ.get("FLUX_NAMESPACE")
            or os.environ.get("TEMPORAL_NAMESPACE")
            or "default"
        )
        resolved_enc_key = (
            encryption_key
            if encryption_key is not None
            else (
                (os.environ.get("FLUX_E2EE_KEY") or os.environ.get("FLUX_E2EE_PASSPHRASE") or None)
                if data_converter is None
                else None
            )
        )
        clean_host, resolved_tls = normalize_endpoint(resolved_host, tls, resolved_api_key)
        if data_converter is not None and encryption_key is not None:
            raise ValueError(
                "pass either data_converter or encryption_key, not both: with both, payloads "
                "would be sent without the encryption the key asks for. To combine them, build "
                "the DataConverter with payload_codec=AesGcmPayloadCodec(key) yourself."
            )
        resolved_converter = data_converter
        if resolved_converter is None:
            if resolved_enc_key is not None:
                resolved_converter = _t_converter.DataConverter(
                    payload_codec=AesGcmPayloadCodec(resolved_enc_key)
                )
            else:
                resolved_converter = _t_converter.DataConverter.default

        merged_meta = dict(rpc_metadata or {})
        effective_api_key = resolved_api_key
        if resolved_api_key and resolved_tls is False:
            merged_meta.setdefault("authorization", f"Bearer {resolved_api_key}")
            effective_api_key = None

        connect_kwargs: dict[str, Any] = dict(kwargs)
        connect_kwargs.setdefault("grpc_compression", _t_service.GrpcCompression.NONE)
        if hasattr(_t_client, "PayloadLimitsConfig") and "payload_limits" not in connect_kwargs:
            connect_kwargs["payload_limits"] = _t_client.PayloadLimitsConfig(
                payloads_warn_size=64 * 1024 * 1024,
                memo_warn_size=1024 * 1024,
            )

        return await _t_client.Client.connect(
            clean_host,
            namespace=resolved_namespace,
            api_key=effective_api_key,
            tls=resolved_tls,
            rpc_metadata=merged_meta,
            data_converter=resolved_converter,
            **connect_kwargs,
        )


def _validate_branch_count(branch_count: int) -> None:
    if (
        isinstance(branch_count, bool)
        or not isinstance(branch_count, int)
        or branch_count < 1
        or branch_count > _MAX_FORK_BRANCHES
    ):
        _raise_workflow_safe(
            ValueError,
            f"branch_count must be an integer between 1 and {_MAX_FORK_BRANCHES}",
        )


def _is_workflow_handle_like(obj: Any) -> bool:
    if obj is None or isinstance(obj, (int, str, bytes, bytearray, bool)):
        return False
    return hasattr(obj, "id") or hasattr(obj, "query")


async def _raw_flux_query(
    handle: _t_client.WorkflowHandle[Any, Any],
    query_name: str,
    payload_obj: dict[str, Any],
    explicit_client: Any = None,
    explicit_run_id: str = "",
) -> dict[str, Any]:
    """
    Execute `__flux_fork__` / `__flux_prune__` using raw `json/plain` Payloads over the
    client's underlying `workflow_service` when available so custom `DataConverter`
    `PayloadCodec` encryption/compression never scrambles Flux control queries.
    Falls back to `handle.query(...)` for unit-test mocks.
    """
    client = explicit_client or getattr(handle, "_client", None)
    wf_service = getattr(client, "workflow_service", None) if client is not None else None
    if wf_service is not None and hasattr(wf_service, "query_workflow"):
        import temporalio.api.common.v1 as common_v1
        import temporalio.api.query.v1 as query_v1
        import temporalio.api.workflowservice.v1 as ws_v1

        raw_bytes = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")
        resolved_run_id = (
            explicit_run_id
            or getattr(handle, "run_id", None)
            or getattr(handle, "result_run_id", None)
            or getattr(handle, "first_execution_run_id", None)
            or ""
        )
        req = ws_v1.QueryWorkflowRequest(
            namespace=getattr(client, "namespace", "default") or "default",
            execution=common_v1.WorkflowExecution(
                workflow_id=handle.id,
                run_id=resolved_run_id,
            ),
            query=query_v1.WorkflowQuery(
                query_type=query_name,
                query_args=common_v1.Payloads(
                    payloads=[
                        common_v1.Payload(
                            metadata={"encoding": b"json/plain"},
                            data=raw_bytes,
                        )
                    ]
                ),
            ),
        )
        resp = await wf_service.query_workflow(req)
        if not resp.HasField("query_result") or not resp.query_result.payloads:
            return {}
        out = json.loads(resp.query_result.payloads[0].data.decode("utf-8"))
        return out if isinstance(out, dict) else {}

    raw = await handle.query(query_name, payload_obj)
    return raw if isinstance(raw, dict) else {}


async def fork(
    handle_or_client: Any,
    branch_count_or_handle: Any = 16,
    maybe_branch_count: int | None = None,
    *,
    request_id: str = "",
    wake_sleeping_timers: bool = False,
    run_id: str = "",
) -> ForkResult:
    """
    Fork a workflow handle into `branch_count` ~15-40 us server-side Copy-on-Write speculative
    workflow branches (one gRPC round-trip end-to-end).

    Supports both `(handle, branch_count=16, ...)` and `(client, handle, branch_count=16, ...)`.
    """
    if _is_workflow_handle_like(branch_count_or_handle):
        explicit_client = handle_or_client
        handle = branch_count_or_handle
        branch_count = 16 if maybe_branch_count is None else maybe_branch_count
    elif isinstance(branch_count_or_handle, str) and hasattr(handle_or_client, "get_workflow_handle"):
        explicit_client = handle_or_client
        handle = handle_or_client.get_workflow_handle(
            branch_count_or_handle, run_id=str(run_id) if run_id else None
        )
        branch_count = 16 if maybe_branch_count is None else maybe_branch_count
    else:
        explicit_client = None
        handle = handle_or_client
        branch_count = branch_count_or_handle

    _validate_branch_count(branch_count)
    # A fork travels as a query, which clients and the server's own forwarder may send twice.
    # The server only de-duplicates forks that carry a request id, so every call gets one.
    effective_request_id = str(request_id) or uuid.uuid4().hex
    raw = await _raw_flux_query(
        handle,
        "__flux_fork__",
        {
            "branch_count": int(branch_count),
            "request_id": effective_request_id,
            "wake_sleeping_timers": bool(wake_sleeping_timers),
        },
        explicit_client=explicit_client,
        explicit_run_id=str(run_id or ""),
    )
    children = [
        ChildBranch(workflow_id=c["workflow_id"], run_id=c["run_id"])
        for c in raw.get("child_executions", [])
    ]
    run_ids = list(raw.get("run_ids", []))
    if not run_ids and children:
        run_ids = [c.run_id for c in children]
    if not run_ids:
        _raise_workflow_safe(
            RuntimeError,
            "flux.fork received empty run_ids response (verify server is fluxd)",
        )
    wf_id = getattr(handle, "id", "") or (children[0].workflow_id if children else "")
    return ForkResult(
        fork_latency_ns=int(raw.get("fork_latency_ns", 0)),
        run_ids=run_ids,
        child_executions=children,
        workflow_id=wf_id,
    )


async def prune(
    handle_or_client: Any,
    run_ids_or_handle: Any,
    maybe_run_ids: Sequence[str] | None = None,
) -> int:
    """
    Prune losing speculative branch `run_ids` in O(1) arena ref-count release.

    `prune()` releases branch state immediately on the server; `best_of_n(...)` and
    `select_best_branch(...)` invoke `prune()` automatically unless `prune_losers=False`
    is passed to retain losing-branch histories for cost/eval auditing.

    Supports both `prune(handle, run_ids)` and `prune(client, handle, run_ids)`.
    """
    if maybe_run_ids is not None or _is_workflow_handle_like(run_ids_or_handle):
        explicit_client = handle_or_client
        handle = run_ids_or_handle
        run_ids = maybe_run_ids if maybe_run_ids is not None else ()
    else:
        explicit_client = None
        handle = handle_or_client
        run_ids = run_ids_or_handle

    if isinstance(run_ids, (str, bytes, bytearray)):
        _raise_workflow_safe(
            TypeError,
            "run_ids must be a sequence of run_id strings, not a single str or bytes",
        )
    ids = [str(r) for r in run_ids]
    if not ids:
        return 0
    raw = await _raw_flux_query(
        handle,
        "__flux_prune__",
        {"run_ids": ids},
        explicit_client=explicit_client,
    )
    return int(raw.get("pruned_count", 0))


def _extract_numeric_grpc_code(exc: BaseException) -> int | None:
    cur: BaseException | None = exc
    for _ in range(4):
        if cur is None:
            break
        for attr in ("status", "code"):
            raw = getattr(cur, attr, None)
            if raw is None or isinstance(raw, bool):
                continue
            if callable(raw):
                try:
                    raw = raw()
                except Exception:
                    continue
            val = getattr(raw, "value", raw)
            if isinstance(val, tuple) and val:
                val = val[0]
            try:
                return int(val)
            except (TypeError, ValueError):
                continue
        cur = getattr(cur, "__cause__", None)
    return None


def _is_transient_transport_rpc_error(exc: BaseException) -> bool:
    if any(
        cls.__name__ in ("WorkflowFailureError", "WorkflowContinuedAsNewError", "ApplicationError")
        for cls in type(exc).__mro__
    ):
        return False
    if isinstance(exc, ConnectionError):
        return True
    is_rpc_err = any(cls.__name__ == "RPCError" for cls in type(exc).__mro__)
    grpc_code = _extract_numeric_grpc_code(exc)
    if grpc_code is not None:
        return grpc_code in _TRANSIENT_GRPC_CODES
    if is_rpc_err:
        msg = f"{exc} {getattr(exc, '__cause__', '') or ''}".lower()
        return any(pat in msg for pat in _TRANSIENT_SOCKET_PATTERNS)
    return False


async def select_best_branch(
    client: _t_client.Client,
    forked_or_handle: Union[ForkResult, _t_client.WorkflowHandle[Any, T]],
    maybe_forked: ForkResult | Sequence[str] | None = None,
    *,
    score_fn: Callable[[T], Union[float, Awaitable[float]]],
    workflow_id: str | None = None,
    prune_losers: bool = True,
    prune_parent: bool = True,
    parent_run_id: str | None = None,
    branch_timeout_seconds: float | None = None,
) -> BestOfNResult:
    """
    Await all candidate branches from an existing `ForkResult`, score each candidate via
    `score_fn` (sync or async), and prune all losing branches when `prune_losers=True`
    (plus the sleeping parent trunk run when `prune_parent=True`) in `O(1)`.

    `prune()` releases branch state immediately unless `prune_losers=False` (and/or
    `prune_parent=False`) is passed to retain full losing-branch histories for cost/eval auditing.
    """
    raw_parent_handle = None
    if isinstance(forked_or_handle, ForkResult):
        fork_res = forked_or_handle
        resolved_wf_id = (
            workflow_id
            or fork_res.workflow_id
            or (fork_res.child_executions[0].workflow_id if fork_res.child_executions else "")
        )
        if not resolved_wf_id:
            _raise_workflow_safe(
                ValueError,
                "workflow_id is required when ForkResult has neither workflow_id nor child_executions",
            )
        prune_target = client.get_workflow_handle(resolved_wf_id, run_id=fork_res.run_ids[0])
    else:
        raw_parent_handle = forked_or_handle
        resolved_wf_id = workflow_id or raw_parent_handle.id
        if isinstance(maybe_forked, ForkResult):
            fork_res = maybe_forked
        elif maybe_forked is not None:
            rids = [str(r) for r in maybe_forked]
            fork_res = ForkResult(
                fork_latency_ns=0,
                run_ids=rids,
                child_executions=[ChildBranch(workflow_id=resolved_wf_id, run_id=r) for r in rids],
                workflow_id=resolved_wf_id,
            )
        else:
            _raise_workflow_safe(ValueError, "select_best_branch requires a ForkResult or run_ids")
            raise AssertionError("unreachable")
        prune_target = (
            client.get_workflow_handle(resolved_wf_id, run_id=fork_res.run_ids[0])
            if fork_res.run_ids
            else raw_parent_handle
        )

    resolved_parent_rid = str(
        parent_run_id
        or (
            (
                getattr(raw_parent_handle, "run_id", None)
                or getattr(raw_parent_handle, "result_run_id", None)
                or getattr(raw_parent_handle, "first_execution_run_id", None)
            )
            if raw_parent_handle is not None
            else ""
        )
        or ""
    )
    effective_prune_parent = True if prune_parent is None else bool(prune_parent)
    should_prune_parent = bool(
        effective_prune_parent and resolved_parent_rid and resolved_parent_rid not in fork_res.run_ids
    )

    # Never prune the parent before a winning branch finishes (`V3-H5`): if all candidate branches
    # fail or the caller times out / cancels, only the newly spawned candidate branches are pruned
    # (when `prune_losers=True`) and the caller's original parent workflow remains intact.
    losers_to_prune: List[str] = list(fork_res.run_ids) if prune_losers else []
    try:
        branch_handles = [
            client.get_workflow_handle(resolved_wf_id, run_id=rid)
            for rid in fork_res.run_ids
        ]

        async def _await_branch(bh: _t_client.WorkflowHandle[Any, Any]) -> Any:
            if branch_timeout_seconds is not None and branch_timeout_seconds > 0:
                return await asyncio.wait_for(bh.result(), timeout=float(branch_timeout_seconds))
            return await bh.result()

        outcomes = await asyncio.gather(
            *(_await_branch(bh) for bh in branch_handles),
            return_exceptions=True,
        )

        winner_idx: int | None = None
        best_score = float("-inf")
        best_exact_int: int | None = None
        first_exc: BaseException | None = None
        for idx, val in enumerate(outcomes):
            if isinstance(val, BaseException):
                if _is_transient_transport_rpc_error(val):
                    losers_to_prune = []
                    raise val
                if isinstance(val, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                    raise val
                if first_exc is None:
                    first_exc = val
                continue
            try:
                raw_sc = score_fn(val)
                resolved_sc = await raw_sc if inspect.isawaitable(raw_sc) else raw_sc
                if isinstance(resolved_sc, bool) or resolved_sc is None:
                    raise TypeError("score_fn must return a numeric score, not bool or None")
                exact_int = resolved_sc if isinstance(resolved_sc, int) else None
                sc = float(resolved_sc)
            except Exception as exc:
                if first_exc is None:
                    first_exc = exc
                continue
            if math.isnan(sc):
                continue
            is_better = False
            if winner_idx is None:
                is_better = True
            elif exact_int is not None and best_exact_int is not None:
                is_better = exact_int > best_exact_int
            else:
                is_better = sc > best_score
            if is_better:
                best_score = sc
                best_exact_int = exact_int
                winner_idx = idx

        if winner_idx is None:
            if first_exc is not None:
                _reraise_workflow_safe(first_exc)
            _raise_workflow_safe(ValueError, "all candidate branches failed or returned NaN scores")

        assert winner_idx is not None
        winner_run = fork_res.run_ids[winner_idx]
        to_prune: List[str] = (
            [rid for idx, rid in enumerate(fork_res.run_ids) if idx != winner_idx]
            if prune_losers
            else []
        )
        if should_prune_parent and resolved_parent_rid:
            to_prune.append(resolved_parent_rid)
        losers_to_prune = []
        pruned = await prune(client, prune_target, to_prune) if to_prune else 0

        return BestOfNResult(
            winner_run_id=winner_run,
            winner_result=outcomes[winner_idx],
            winner_score=best_score,
            fork_latency_ns=fork_res.fork_latency_ns,
            pruned_count=pruned,
            all_results=list(outcomes),
        )
    finally:
        active_exc = sys.exc_info()[1]
        if losers_to_prune and (
            active_exc is None or not _is_transient_transport_rpc_error(active_exc)
        ):
            unwinding = active_exc is not None
            try:
                await asyncio.shield(prune(client, prune_target, losers_to_prune))
            except Exception:
                if not unwinding:
                    raise


async def best_of_n(
    client: _t_client.Client,
    handle: _t_client.WorkflowHandle[Any, T],
    branch_count: int,
    score_fn: Callable[[T], Union[float, Awaitable[float]]],
    *,
    request_id: str = "",
    wake_sleeping_timers: bool = False,
    prune_losers: bool = True,
    prune_parent: bool = True,
    branch_timeout_seconds: float | None = None,
) -> BestOfNResult:
    """
    Fork `handle` into `branch_count` parallel candidate branches (~15-40 us server-side
    Copy-on-Write, one gRPC round-trip end-to-end), await all branch results, select the
    highest-scoring branch via `score_fn` (sync or async), and prune all `branch_count - 1`
    losers when `prune_losers=True` (plus the original parent trunk when `prune_parent=True`).

    `prune()` releases branch state immediately unless `prune_losers=False` (and/or
    `prune_parent=False`) is passed to retain full losing-branch histories for cost/eval auditing.
    """
    _validate_branch_count(branch_count)
    explicit_parent_rid = str(
        getattr(handle, "run_id", None)
        or getattr(handle, "result_run_id", None)
        or getattr(handle, "first_execution_run_id", None)
        or ""
    )
    if not explicit_parent_rid and prune_parent and callable(getattr(handle, "describe", None)):
        try:
            desc = await handle.describe()
            explicit_parent_rid = str(
                getattr(desc, "run_id", None)
                or getattr(getattr(desc, "raw_info", None), "execution", None)
                and getattr(desc.raw_info.execution, "run_id", "")
                or ""
            )
        except Exception:
            explicit_parent_rid = ""

    fork_res = await fork(
        client,
        handle,
        branch_count,
        request_id=request_id,
        wake_sleeping_timers=wake_sleeping_timers,
        run_id=explicit_parent_rid,
    )
    return await select_best_branch(
        client,
        handle,
        fork_res,
        score_fn=score_fn,
        prune_losers=prune_losers,
        prune_parent=prune_parent,
        parent_run_id=explicit_parent_rid,
        branch_timeout_seconds=branch_timeout_seconds,
    )


async def wait_until_timer_started(
    client: _t_client.Client,
    workflow_id: str,
    run_id: str,
    timeout_seconds: float = 5.0,
) -> None:
    """Poll `fluxd` event history briefly until the barrier workflow has committed `TimerStarted`."""
    import temporalio.api.common.v1 as common_v1
    import temporalio.api.workflowservice.v1 as ws_v1

    deadline = asyncio.get_running_loop().time() + timeout_seconds
    wf_service = client.workflow_service
    while True:
        try:
            resp = await wf_service.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace=client.namespace or "default",
                    execution=common_v1.WorkflowExecution(
                        workflow_id=workflow_id,
                        run_id=run_id,
                    ),
                )
            )
            if resp.HasField("history"):
                for ev in resp.history.events:
                    if ev.HasField("timer_started_event_attributes"):
                        return
        except Exception as exc:
            grpc_code = _extract_numeric_grpc_code(exc)
            if grpc_code in _FATAL_POLL_GRPC_CODES:
                raise
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout_seconds}s waiting for TimerStarted on "
                f"workflow_id={workflow_id!r} run_id={run_id!r}"
            )
        await asyncio.sleep(0.015)


@_t_workflow.defn(name=SYS_WORKFLOW_BRANCH_RUNNER, sandboxed=False)
class BranchRunnerWorkflow:
    """
    Internal sleeping-barrier cohort workflow for in-workflow `execute_best_of_n(...)`.

    The initial parent run sleeps on a 365-day timer and is pruned immediately after
    `fork(..., wake_sleeping_timers=True)` wakes only the `N` forked child branches,
    guaranteeing the parent never wakes up to execute duplicate candidate side effects.
    """

    @_t_workflow.run
    async def run(self, spec: dict[str, Any]) -> Any:
        await _t_workflow.sleep(_BARRIER_SLEEP_SECONDS)
        info = _t_workflow.info()
        # Extra defense-in-depth: if the root parent run were ever woken instead of pruned,
        # never execute the candidate activity on the un-forked root run.
        if info.first_execution_run_id and info.run_id == info.first_execution_run_id:
            await _t_workflow.wait_condition(lambda: False)
        activity_name = str(spec["activity_name"])
        activity_args = list(spec.get("args", []))
        timeout_s = float(spec.get("timeout_seconds", 30.0))
        retries = max(0, int(spec.get("retries", 0)))
        return await _t_workflow.execute_activity(
            activity_name,
            args=activity_args,
            start_to_close_timeout=datetime.timedelta(seconds=timeout_s),
            retry_policy=RetryPolicy(
                maximum_attempts=retries + 1,
                initial_interval=datetime.timedelta(seconds=0.05),
            ),
        )


def create_rollout_activities(
    client: _t_client.Client,
    *,
    default_task_queue: str = "default",
) -> list[Callable[..., Any]]:
    """
    Create the non-blocking async system activities (`__flux_temporal_sys_*__`) required
    on a Temporal `Worker` when workflows call `execute_best_of_n(...)`.
    """

    @_t_activity.defn(name=SYS_ACTIVITY_FORK)
    async def _sys_fork(req: dict[str, Any]) -> dict[str, Any]:
        wf_id = str(req["workflow_id"])
        r_id = str(req.get("run_id") or "") or None
        handle = client.get_workflow_handle(wf_id, run_id=r_id)
        # Stable across retries of this activity, so a retry returns the first attempt's cohort.
        act_info = _t_activity.info()
        retry_stable_id = f"{act_info.workflow_run_id}:{act_info.activity_id}"
        res = await fork(
            client,
            handle,
            int(req.get("count", 16)),
            request_id=str(req.get("request_id", "")) or retry_stable_id,
            wake_sleeping_timers=bool(req.get("wake_sleeping_timers", False)),
        )
        return {
            "fork_latency_ns": res.fork_latency_ns,
            "run_ids": res.run_ids,
            "child_executions": [
                {"workflow_id": c.workflow_id, "run_id": c.run_id}
                for c in res.child_executions
            ],
        }

    @_t_activity.defn(name=SYS_ACTIVITY_PRUNE)
    async def _sys_prune(req: dict[str, Any]) -> dict[str, Any]:
        wf_id = str(req["workflow_id"])
        run_ids = list(req.get("run_ids", []))
        cancel_run_id = str(req.get("cancel_run_id") or "")
        anchor_run_id = str(req.get("anchor_run_id") or "") or None
        handle = client.get_workflow_handle(wf_id, run_id=anchor_run_id)
        pruned = await prune(client, handle, run_ids) if run_ids else 0
        if cancel_run_id:
            try:
                await prune(client, handle, [cancel_run_id])
            except Exception:
                await client.get_workflow_handle(wf_id, run_id=cancel_run_id).cancel()
        return {"pruned_count": pruned}

    @_t_activity.defn(name=SYS_ACTIVITY_ROLLOUT)
    async def _sys_rollout(req: dict[str, Any]) -> dict[str, Any]:
        count = int(req["count"])
        _validate_branch_count(count)
        cohort_wf_id = str(req["cohort_workflow_id"])
        tq = str(req.get("task_queue") or default_task_queue)
        start_kwargs: dict[str, Any] = {
            "id": cohort_wf_id,
            "task_queue": tq,
        }
        conflict_enum = getattr(_t_common, "WorkflowIDConflictPolicy", None)
        reuse_enum = getattr(_t_common, "WorkflowIDReusePolicy", None)
        try:
            sig_params = inspect.signature(client.start_workflow).parameters
            has_var_kw = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
            )
        except (TypeError, ValueError):
            sig_params = {}
            has_var_kw = True
        if conflict_enum is not None and ("id_conflict_policy" in sig_params or has_var_kw):
            start_kwargs["id_conflict_policy"] = conflict_enum.TERMINATE_EXISTING
        elif reuse_enum is not None and ("id_reuse_policy" in sig_params or has_var_kw):
            start_kwargs["id_reuse_policy"] = reuse_enum.TERMINATE_IF_RUNNING

        parent_handle = await client.start_workflow(
            BranchRunnerWorkflow.run,
            {
                "activity_name": req["activity_name"],
                "args": list(req.get("args", [])),
                "timeout_seconds": float(req.get("timeout_seconds", 30.0)),
                "retries": int(req.get("retries", 0)),
            },
            **start_kwargs,
        )
        parent_run_id = (
            getattr(parent_handle, "run_id", None)
            or getattr(parent_handle, "result_run_id", None)
            or getattr(parent_handle, "first_execution_run_id", None)
            or ""
        )
        forked_run_ids: list[str] = []
        parent_pruned = False
        rollout_succeeded = False
        prune_anchor_handle = parent_handle

        async def _heartbeat_loop() -> None:
            while True:
                await asyncio.sleep(5.0)
                try:
                    _t_activity.heartbeat({"cohort_workflow_id": cohort_wf_id})
                except Exception:
                    return

        hb_task = asyncio.create_task(_heartbeat_loop())
        try:
            await wait_until_timer_started(client, cohort_wf_id, parent_run_id)
            fork_res = await fork(
                client,
                parent_handle,
                count,
                # Stable across retries of this activity: one cohort per barrier run.
                request_id=f"{cohort_wf_id}:{parent_run_id}:rollout",
                wake_sleeping_timers=True,
            )
            forked_run_ids = list(fork_res.run_ids)
            if forked_run_ids:
                prune_anchor_handle = client.get_workflow_handle(
                    cohort_wf_id, run_id=forked_run_ids[0]
                )
            # Immediately prune the sleeping barrier parent BEFORE awaiting candidate branches
            # so a long-running rollout (>5 min) can never wake the parent run.
            if parent_run_id:
                try:
                    await prune(client, parent_handle, [parent_run_id])
                    parent_pruned = True
                except Exception:
                    parent_pruned = False

            branch_handles = [
                client.get_workflow_handle(cohort_wf_id, run_id=rid)
                for rid in fork_res.run_ids
            ]
            raw_outcomes = await asyncio.gather(
                *(bh.result() for bh in branch_handles),
                return_exceptions=True,
            )
            results: list[Any] = []
            errors: list[str | None] = []
            for item in raw_outcomes:
                if isinstance(item, BaseException):
                    if isinstance(item, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                        raise item
                    if _is_transient_transport_rpc_error(item):
                        raise item
                    results.append(None)
                    errors.append(str(item))
                else:
                    results.append(item)
                    errors.append(None)
            rollout_succeeded = True
            return {
                "cohort_workflow_id": cohort_wf_id,
                "parent_run_id": "" if parent_pruned else parent_run_id,
                "fork_latency_ns": fork_res.fork_latency_ns,
                "run_ids": fork_res.run_ids,
                "results": results,
                "errors": errors,
            }
        finally:
            hb_task.cancel()
            active_exc = sys.exc_info()[1]
            cleanup_ids: list[str] = []
            if parent_run_id and not parent_pruned:
                cleanup_ids.append(parent_run_id)
            if (
                not rollout_succeeded
                and forked_run_ids
                and (active_exc is None or not _is_transient_transport_rpc_error(active_exc))
            ):
                cleanup_ids.extend(forked_run_ids)
            if cleanup_ids:
                try:
                    await asyncio.shield(prune(client, prune_anchor_handle, cleanup_ids))
                except Exception:
                    if parent_run_id and not parent_pruned:
                        try:
                            await asyncio.shield(parent_handle.cancel())
                        except Exception:
                            pass

    return [_sys_fork, _sys_prune, _sys_rollout]


async def execute_best_of_n(
    branch_count: int,
    activity: Callable[..., Any] | str,
    *args: Any,
    score_fn: Callable[[Any], Union[float, Awaitable[float]]] | None = None,
    timeout_seconds: float = 30.0,
    retries: int = 0,
    cohort_id_suffix: str | None = None,
    prune_losers: bool = True,
) -> BestOfNResult:
    """
    Execute a replay-safe speculative `best_of_n` rollout from inside a `@workflow.defn`.

    `prune()` releases losing branch state immediately unless `prune_losers=False` is passed
    to retain losing-branch histories for cost/eval auditing.

    Raises `temporalio.exceptions.ApplicationError(non_retryable=True)` on invalid arguments
    or when all candidate branches fail, so the workflow fails cleanly instead of stalling
    in infinite workflow-task retry loops.
    """
    _validate_branch_count(branch_count)
    if timeout_seconds <= 0:
        _raise_workflow_safe(ValueError, "timeout_seconds must be > 0")
    if retries < 0:
        _raise_workflow_safe(ValueError, "retries must be >= 0")

    act_name = (
        activity
        if isinstance(activity, str)
        else getattr(activity, "__temporal_activity_definition", None) and getattr(
            getattr(activity, "__temporal_activity_definition"), "name", None
        )
        or getattr(activity, "__name__", "")
    )
    if not act_name:
        _raise_workflow_safe(TypeError, "activity must be a @activity.defn callable or activity name")

    wf_info = _t_workflow.info()
    raw_uuid = _t_workflow.uuid4()
    suffix = cohort_id_suffix or getattr(raw_uuid, "hex", str(raw_uuid).replace("-", ""))[:16]
    cohort_wf_id = f"{wf_info.workflow_id}__bon_{suffix}"
    rollout_timeout_s = max(120.0, float(retries + 1) * float(timeout_seconds) + 60.0)

    rollout = await _t_workflow.execute_activity(
        SYS_ACTIVITY_ROLLOUT,
        args=[
            {
                "cohort_workflow_id": cohort_wf_id,
                "task_queue": wf_info.task_queue,
                "count": int(branch_count),
                "activity_name": act_name,
                "args": list(args),
                "timeout_seconds": float(timeout_seconds),
                "retries": int(retries),
            }
        ],
        start_to_close_timeout=datetime.timedelta(seconds=rollout_timeout_s),
        heartbeat_timeout=datetime.timedelta(seconds=30),
        retry_policy=RetryPolicy(
            maximum_attempts=2,
            initial_interval=datetime.timedelta(seconds=0.1),
        ),
    )

    run_ids: list[str] = list(rollout["run_ids"])
    outcomes: list[Any] = list(rollout["results"])
    errors: list[str | None] = list(rollout.get("errors", [None] * len(outcomes)))
    parent_run_id: str = str(rollout.get("parent_run_id", ""))
    fork_latency_ns = int(rollout.get("fork_latency_ns", 0))

    winner_idx: int | None = None
    best_score = float("-inf")
    first_err_msg: str | None = None

    for idx, val in enumerate(outcomes):
        err_msg = errors[idx] if idx < len(errors) else None
        if err_msg is not None:
            if first_err_msg is None:
                first_err_msg = err_msg
            continue
        try:
            if score_fn is not None:
                raw_sc = score_fn(val)
                resolved_sc = await raw_sc if inspect.isawaitable(raw_sc) else raw_sc
            elif isinstance(val, dict) and "score" in val:
                resolved_sc = val["score"]
            else:
                resolved_sc = float(val)
            if isinstance(resolved_sc, bool) or resolved_sc is None:
                raise TypeError("score_fn must return a numeric score, not bool or None")
            sc = float(resolved_sc)
        except Exception as exc:
            if first_err_msg is None:
                first_err_msg = f"{type(exc).__name__}: {exc}"
            continue
        if math.isnan(sc):
            continue
        if winner_idx is None or sc > best_score:
            best_score = sc
            winner_idx = idx

    anchor_run_id = run_ids[0] if run_ids else ""
    if winner_idx is None:
        fail_prune_ids = run_ids if prune_losers else []
        if fail_prune_ids or parent_run_id:
            await _t_workflow.execute_activity(
                SYS_ACTIVITY_PRUNE,
                args=[
                    {
                        "workflow_id": cohort_wf_id,
                        "run_ids": fail_prune_ids,
                        "cancel_run_id": parent_run_id,
                        "anchor_run_id": anchor_run_id,
                    }
                ],
                start_to_close_timeout=datetime.timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=3, initial_interval=datetime.timedelta(seconds=0.05)),
            )
        raise ApplicationError(
            first_err_msg or "all speculative branches failed or returned NaN scores",
            type="BestOfNFailure",
            non_retryable=True,
        )

    losers = [rid for idx, rid in enumerate(run_ids) if idx != winner_idx] if prune_losers else []
    if losers or parent_run_id:
        pruned_resp = await _t_workflow.execute_activity(
            SYS_ACTIVITY_PRUNE,
            args=[
                {
                    "workflow_id": cohort_wf_id,
                    "run_ids": losers,
                    "cancel_run_id": parent_run_id,
                    "anchor_run_id": run_ids[winner_idx],
                }
            ],
            start_to_close_timeout=datetime.timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=3, initial_interval=datetime.timedelta(seconds=0.05)),
        )
        pruned_cnt = int(pruned_resp.get("pruned_count", 0))
    else:
        pruned_cnt = 0

    return BestOfNResult(
        winner_run_id=run_ids[winner_idx],
        winner_result=outcomes[winner_idx],
        winner_score=best_score,
        fork_latency_ns=fork_latency_ns,
        pruned_count=pruned_cnt,
        all_results=outcomes,
    )


async def tree_search(
    client: _t_client.Client,
    root_handle: _t_client.WorkflowHandle[Any, T],
    *,
    beam_width: int = 2,
    branch_factor: int = 2,
    max_depth: int = 2,
    step_fn: Callable[[_t_client.WorkflowHandle[Any, T], int, int], Awaitable[Any]] | None = None,
    score_fn: Callable[[Any], Union[float, Awaitable[float]]],
    wake_sleeping_timers: bool = False,
    prune_parent: bool = True,
    branch_timeout_seconds: float | None = None,
) -> TreeSearchResult:
    """
    Multi-step Copy-on-Write Beam Search / Tree Search across live workflow executions.

    At each depth `0 .. max_depth - 1`:
    1. Forks every surviving frontier run into `branch_factor` CoW sibling branches.
    2. Optionally prunes the expanded parent frontier runs so sleeping barrier runs never leak.
    3. Invokes `await step_fn(branch_handle, depth, candidate_idx)` (or `await branch_handle.result()`
       when `step_fn` is omitted or on the final depth if `step_fn` returns `None`) to advance/evaluate
       each candidate branch.
    4. Scores every candidate via `score_fn`, keeps the top `beam_width` branches (or top `1` on
       the final depth), and prunes all losing branches in `O(1)`.
    """
    if beam_width < 1 or isinstance(beam_width, bool):
        raise ValueError("beam_width must be >= 1")
    _validate_branch_count(branch_factor)
    if max_depth < 1 or isinstance(max_depth, bool):
        raise ValueError("max_depth must be >= 1")

    wf_id = root_handle.id
    root_rid = str(
        getattr(root_handle, "run_id", None)
        or getattr(root_handle, "result_run_id", None)
        or getattr(root_handle, "first_execution_run_id", None)
        or ""
    )
    if not root_rid and prune_parent and callable(getattr(root_handle, "describe", None)):
        try:
            desc = await root_handle.describe()
            root_rid = str(getattr(desc, "run_id", None) or "")
        except Exception:
            root_rid = ""

    frontier: list[tuple[str, _t_client.WorkflowHandle[Any, Any]]] = [(root_rid, root_handle)]
    total_forked = 0
    total_pruned = 0
    total_fork_ns = 0
    depths: list[TreeSearchDepthSummary] = []
    winner_run_id = ""
    winner_result: Any = None
    winner_score = float("-inf")

    for depth in range(max_depth):
        is_last = depth == max_depth - 1
        candidates: list[tuple[str, _t_client.WorkflowHandle[Any, Any]]] = []
        parents_to_prune: list[str] = []
        anchor_handle: _t_client.WorkflowHandle[Any, Any] = root_handle

        for p_idx, (p_rid, p_handle) in enumerate(frontier):
            fork_res = await fork(
                client,
                p_handle,
                branch_factor,
                request_id=f"{wf_id}:tree:d{depth}:p{p_idx}:{p_rid or 'root'}",
                wake_sleeping_timers=wake_sleeping_timers,
                run_id=p_rid,
            )
            total_forked += len(fork_res.run_ids)
            total_fork_ns += fork_res.fork_latency_ns
            for rid in fork_res.run_ids:
                bh = client.get_workflow_handle(wf_id, run_id=rid)
                anchor_handle = bh
                candidates.append((rid, bh))
            if p_rid and (depth > 0 or prune_parent) and p_rid not in fork_res.run_ids:
                parents_to_prune.append(p_rid)

        if parents_to_prune:
            total_pruned += await prune(client, anchor_handle, parents_to_prune)

        async def _eval_candidate(idx: int, rid: str, bh: _t_client.WorkflowHandle[Any, Any]) -> Any:
            val: Any = None
            if step_fn is not None:
                val = await step_fn(bh, depth, idx)
            if val is None and (step_fn is None or is_last):
                if branch_timeout_seconds is not None and branch_timeout_seconds > 0:
                    val = await asyncio.wait_for(bh.result(), timeout=float(branch_timeout_seconds))
                else:
                    val = await bh.result()
            return val

        outcomes = await asyncio.gather(
            *(_eval_candidate(i, rid, bh) for i, (rid, bh) in enumerate(candidates)),
            return_exceptions=True,
        )

        scored: list[tuple[float, int, str, _t_client.WorkflowHandle[Any, Any], Any]] = []
        first_exc: BaseException | None = None
        for idx, ((rid, bh), val) in enumerate(zip(candidates, outcomes)):
            if isinstance(val, BaseException):
                if _is_transient_transport_rpc_error(val):
                    raise val
                if isinstance(val, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
                    raise val
                if first_exc is None:
                    first_exc = val
                continue
            try:
                raw_sc = score_fn(val)
                resolved_sc = await raw_sc if inspect.isawaitable(raw_sc) else raw_sc
                if isinstance(resolved_sc, bool) or resolved_sc is None:
                    raise TypeError("score_fn must return a numeric score")
                sc = float(resolved_sc)
            except Exception as exc:
                if first_exc is None:
                    first_exc = exc
                continue
            if math.isnan(sc):
                continue
            scored.append((sc, -idx, rid, bh, val))

        if not scored:
            all_cand_rids = [rid for rid, _ in candidates]
            if all_cand_rids:
                try:
                    total_pruned += await prune(client, anchor_handle, all_cand_rids)
                except Exception:
                    pass
            if first_exc is not None:
                raise first_exc
            raise ValueError(f"all tree_search candidates failed at depth {depth}")

        scored.sort(key=lambda t: (t[0], t[1]), reverse=True)
        keep_k = 1 if is_last else min(beam_width, len(scored))
        survivors = scored[:keep_k]
        survivor_rids = {t[2] for t in survivors}
        losers = [rid for rid, _ in candidates if rid not in survivor_rids]

        pruned_here = 0
        if losers:
            pruned_here = await prune(client, survivors[0][3], losers)
            total_pruned += pruned_here

        depths.append(
            TreeSearchDepthSummary(
                depth=depth,
                expanded_count=len(candidates),
                survivor_run_ids=[t[2] for t in survivors],
                best_score=survivors[0][0],
                pruned_count=pruned_here,
            )
        )
        frontier = [(t[2], t[3]) for t in survivors]
        if is_last:
            winner_score, _, winner_run_id, _, winner_result = survivors[0]

    return TreeSearchResult(
        winner_run_id=winner_run_id,
        winner_result=winner_result,
        winner_score=winner_score,
        total_forked=total_forked,
        total_pruned=total_pruned,
        total_fork_latency_ns=total_fork_ns,
        depths=depths,
    )


fork_workflow = fork
prune_branches = prune

__all__ = [
    "AesGcmPayloadCodec",
    "BestOfNResult",
    "BranchRunnerWorkflow",
    "ChildBranch",
    "Client",
    "ForkResult",
    "TreeSearchDepthSummary",
    "TreeSearchResult",
    "__version__",
    "best_of_n",
    "create_rollout_activities",
    "execute_best_of_n",
    "fork",
    "fork_workflow",
    "is_loopback_endpoint",
    "normalize_endpoint",
    "prune",
    "prune_branches",
    "select_best_branch",
    "start_codec_http_server",
    "tree_search",
    "wait_until_timer_started",
]
