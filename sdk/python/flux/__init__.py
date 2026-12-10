"""
`flux` (Layer 2): Zero-sandbox, single-file Durable Agent & Stateful Entity SDK for Flux.

Compiles single-file `@flux.agent` coroutines, inline lexical `await ctx.run("name", fn)` steps,
speculative `await ctx.best_of_n(N, ...)`, durable `ctx.wait_for` / `ctx.awakeable`, and keyed
Virtual Objects (`@flux.entity`) directly onto 100% standard Temporal `WorkflowService` gRPC
commands on `fluxd` (`localhost:7233` & `grpc.tryflux.dev:443`).
"""

from __future__ import annotations

import asyncio
import base64
import contextvars
import dataclasses
import datetime
import hashlib
import inspect
import json
import math
import os
import random
import socket
import traceback
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Generic, Sequence, TypeVar, Union

import temporalio.api.command.v1 as cmd_v1
import temporalio.api.common.v1 as common_v1
import temporalio.api.enums.v1 as enums_v1
import temporalio.api.failure.v1 as failure_v1
import temporalio.api.history.v1 as hist_v1
import temporalio.api.query.v1 as query_v1
import temporalio.api.taskqueue.v1 as tq_v1
import temporalio.api.workflowservice.v1 as ws_v1
from google.protobuf import duration_pb2
from temporalio.converter import PayloadCodec
from temporalio.service import RPCError, RPCStatusCode

import flux_temporal
from flux_temporal import AesGcmPayloadCodec, fork as _layer1_fork, prune as _layer1_prune

__version__ = "0.2.0"

T = TypeVar("T")
S = TypeVar("S")

_LOCAL_MARKER_NAME = "__flux_local__"
_AWAKEABLE_PREFIX = "__flux_awakeable__:"
_ENTITY_CALL_SIGNAL = "__flux_entity_call__"
_ENTITY_RESULT_QUERY = "__flux_entity_result__"
_COHORT_BARRIER_WF = "__flux_layer2_cohort_barrier__"

_EXEC_MODE: contextvars.ContextVar[str] = contextvars.ContextVar("flux_exec_mode", default="none")
_GUARD_INSTALLED = False
_ORIG_CREATE_CONNECTION = socket.create_connection
_ORIG_URLOPEN = urllib.request.urlopen


class FluxError(Exception):
    """Base exception for Flux Layer 2 SDK."""


class FluxDeterminismError(FluxError):
    """[FLUX1001] Raised when direct network/socket I/O is called outside `ctx.run()`."""


class FluxNondeterminismError(FluxError):
    """[FLUX1100] Raised when replayed workflow code diverges from recorded step history."""


class FluxStepError(FluxError):
    """Raised inside an `@flux.agent` when a `ctx.run()` step fails permanently."""

    def __init__(self, step_name: str, message: str, *, error_type: str = "StepFailure") -> None:
        super().__init__(f"Step '{step_name}' failed: {message}")
        self.step_name = step_name
        self.raw_message = message
        self.error_type = error_type


class FluxNonRetryableError(FluxError):
    """Raise inside `ctx.run()` to fail immediately without burning further retry attempts."""


class FluxCancelledError(FluxError):
    """Raised inside `ctx.run()` when activity cancellation is requested."""


class _SuspendTurn(BaseException):
    """Internal control-flow signal suspending an orchestration coroutine at an unresolved command."""


def _install_io_determinism_guard() -> None:
    global _GUARD_INSTALLED
    if _GUARD_INSTALLED:
        return

    def _guarded_create_connection(address: Any, *args: Any, **kwargs: Any) -> Any:
        if _EXEC_MODE.get() == "orchestration":
            host = address[0] if isinstance(address, tuple) and address else address
            raise FluxDeterminismError(
                f"[FLUX1001] Direct network connection to '{host}' called outside ctx.run(). "
                f"Wrap side effects in `await ctx.run('step-name', lambda: ...)`."
            )
        return _ORIG_CREATE_CONNECTION(address, *args, **kwargs)

    def _guarded_urlopen(url: Any, *args: Any, **kwargs: Any) -> Any:
        if _EXEC_MODE.get() == "orchestration":
            target = getattr(url, "full_url", url)
            raise FluxDeterminismError(
                f"[FLUX1001] Direct HTTP request to '{target}' called outside ctx.run(). "
                f"Wrap HTTP/LLM calls in `await ctx.run('step-name', lambda: ...)`."
            )
        return _ORIG_URLOPEN(url, *args, **kwargs)

    socket.create_connection = _guarded_create_connection  # type: ignore[assignment]
    urllib.request.urlopen = _guarded_urlopen  # type: ignore[assignment]
    _GUARD_INSTALLED = True


def parse_duration_seconds(val: Union[str, int, float, datetime.timedelta, None], default: float = 600.0) -> float:
    if val is None:
        return default
    if isinstance(val, datetime.timedelta):
        return max(0.001, val.total_seconds())
    if isinstance(val, (int, float)):
        return max(0.001, float(val))
    s = str(val).strip().lower()
    if s.endswith("ms"):
        return max(0.001, float(s[:-2]) / 1000.0)
    if s.endswith("s"):
        return max(0.001, float(s[:-1]))
    if s.endswith("m"):
        return max(0.001, float(s[:-1]) * 60.0)
    if s.endswith("h"):
        return max(0.001, float(s[:-1]) * 3600.0)
    if s.endswith("d"):
        return max(0.001, float(s[:-1]) * 86400.0)
    return max(0.001, float(s))


def _seconds_to_proto_duration(sec: float) -> duration_pb2.Duration:
    whole = int(sec)
    nanos = int(round((sec - whole) * 1_000_000_000))
    if nanos >= 1_000_000_000:
        whole += 1
        nanos -= 1_000_000_000
    if whole == 0 and nanos == 0 and sec > 0:
        nanos = 1_000_000
    return duration_pb2.Duration(seconds=whole, nanos=nanos)


async def _encode_value(val: Any, codec: PayloadCodec | None = None) -> common_v1.Payloads:
    if isinstance(val, (bytes, bytearray, memoryview)):
        raw = common_v1.Payload(
            metadata={"encoding": b"binary/plain"},
            data=bytes(val),
        )
    elif val is None:
        raw = common_v1.Payload(
            metadata={"encoding": b"binary/null"},
            data=b"",
        )
    else:
        raw = common_v1.Payload(
            metadata={"encoding": b"json/plain"},
            data=json.dumps(val, separators=(",", ":")).encode("utf-8"),
        )
    if codec is not None:
        encoded_list = await codec.encode([raw])
        return common_v1.Payloads(payloads=list(encoded_list))
    return common_v1.Payloads(payloads=[raw])


async def _encode_args(args: Sequence[Any], codec: PayloadCodec | None = None) -> common_v1.Payloads:
    if not args:
        return common_v1.Payloads()
    raw_list: list[common_v1.Payload] = []
    for item in args:
        single = await _encode_value(item, codec=None)
        raw_list.extend(single.payloads)
    if codec is not None:
        raw_list = list(await codec.encode(raw_list))
    return common_v1.Payloads(payloads=raw_list)


async def _decode_payloads(
    payloads_msg: common_v1.Payloads | None,
    codec: PayloadCodec | None = None,
) -> list[Any]:
    if payloads_msg is None or not payloads_msg.payloads:
        return []
    plist = list(payloads_msg.payloads)
    if codec is not None:
        plist = list(await codec.decode(plist))
    out: list[Any] = []
    for p in plist:
        enc = bytes(p.metadata.get("encoding", b"json/plain"))
        if enc == b"binary/null":
            out.append(None)
        elif enc == b"binary/plain":
            out.append(bytes(p.data))
        else:
            if not p.data:
                out.append(None)
            else:
                out.append(json.loads(bytes(p.data).decode("utf-8")))
    return out


async def _decode_first(
    payloads_msg: common_v1.Payloads | None,
    codec: PayloadCodec | None = None,
) -> Any:
    items = await _decode_payloads(payloads_msg, codec=codec)
    return items[0] if items else None


class _LazyAwaitable(Generic[T]):
    """Defers coroutine instantiation until `await` so suspending before `await promise` never triggers a RuntimeWarning."""

    def __init__(self, factory: Callable[[], Awaitable[T]]) -> None:
        self._factory = factory

    def __await__(self):
        return self._factory().__await__()


@dataclass(frozen=True)
class BestOfNOutcome(Generic[T]):
    winner: T
    winner_score: float
    winner_run_id: str
    fork_latency_ns: int
    pruned_count: int
    all_results: list[Any]


@dataclass
class AgentDef:
    name: str
    fn: Callable[..., Awaitable[Any]]


@dataclass
class EntityDef:
    name: str
    cls: type[Any]
    initial_state_fn: Callable[[], Any]
    compact_every: int
    handlers: dict[str, Callable[..., Awaitable[Any]]]
    shared: dict[str, Callable[..., Any]]


def agent(
    fn_or_name: Union[Callable[..., Awaitable[Any]], str, None] = None,
    *,
    name: str | None = None,
) -> Any:
    """Decorator registering a single-file zero-sandbox durable `@flux.agent`."""

    def _wrap(fn: Callable[..., Awaitable[Any]]) -> AgentDef:
        resolved = name or (fn_or_name if isinstance(fn_or_name, str) else None) or fn.__name__
        return AgentDef(name=resolved, fn=fn)

    if callable(fn_or_name):
        return _wrap(fn_or_name)
    return _wrap


def handler(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """Mark a method on an `@flux.entity` class as a serialized single-writer durable handler."""
    setattr(fn, "__flux_entity_handler__", True)
    return fn


def shared(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Mark a method on an `@flux.entity` class as a concurrent lock-free read query."""
    setattr(fn, "__flux_entity_shared__", True)
    return fn


def entity(
    cls_or_name: Union[type[Any], str, None] = None,
    *,
    name: str | None = None,
    compact_every: int = 200,
) -> Any:
    """Decorator registering a keyed stateful Virtual Object (`@flux.entity`) on `fluxd`."""

    def _wrap(cls: type[Any]) -> EntityDef:
        resolved = name or (cls_or_name if isinstance(cls_or_name, str) else None) or cls.__name__
        handlers_map: dict[str, Callable[..., Awaitable[Any]]] = {}
        shared_map: dict[str, Callable[..., Any]] = {}
        for attr_name, attr_val in inspect.getmembers(cls, predicate=callable):
            if getattr(attr_val, "__flux_entity_handler__", False):
                handlers_map[attr_name] = attr_val
            elif getattr(attr_val, "__flux_entity_shared__", False):
                shared_map[attr_name] = attr_val

        def _make_init_state() -> Any:
            inst = cls()
            if hasattr(inst, "initial_state") and callable(inst.initial_state):
                return inst.initial_state()
            if hasattr(inst, "state"):
                return inst.state
            return {}

        return EntityDef(
            name=resolved,
            cls=cls,
            initial_state_fn=_make_init_state,
            compact_every=max(1, int(compact_every)),
            handlers=handlers_map,
            shared=shared_map,
        )

    if isinstance(cls_or_name, type):
        return _wrap(cls_or_name)
    return _wrap


@dataclass
class _ParsedHistory:
    workflow_type: str
    workflow_id: str
    run_id: str
    started_ns: int
    input_args: list[Any]
    act_by_id: dict[str, tuple[str, int]] = field(default_factory=dict)  # act_id -> (act_type, sched_ev_id)
    act_completed: dict[int, common_v1.Payloads | None] = field(default_factory=dict)
    act_failed: dict[int, tuple[str, str]] = field(default_factory=dict)
    markers_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    timers_started: set[str] = field(default_factory=set)
    timers_fired: set[str] = field(default_factory=set)
    signals: list[tuple[str, Any]] = field(default_factory=list)
    cancel_requested: bool = False


async def _parse_history(
    events: Sequence[hist_v1.HistoryEvent],
    wf_id: str,
    run_id: str,
    wf_type_hint: str,
    codec: PayloadCodec | None,
) -> _ParsedHistory:
    wf_type = wf_type_hint
    started_ns = 0
    input_args: list[Any] = []
    parsed = _ParsedHistory(
        workflow_type=wf_type,
        workflow_id=wf_id,
        run_id=run_id,
        started_ns=0,
        input_args=[],
    )
    for ev in events:
        which = ev.WhichOneof("attributes")
        if which == "workflow_execution_started_event_attributes":
            attrs = ev.workflow_execution_started_event_attributes
            if attrs.workflow_type and attrs.workflow_type.name:
                parsed.workflow_type = attrs.workflow_type.name
            if ev.HasField("event_time"):
                parsed.started_ns = ev.event_time.seconds * 1_000_000_000 + ev.event_time.nanos
            parsed.input_args = await _decode_payloads(attrs.input if attrs.HasField("input") else None, codec=codec)
        elif which == "activity_task_scheduled_event_attributes":
            attrs = ev.activity_task_scheduled_event_attributes
            act_name = attrs.activity_type.name if attrs.HasField("activity_type") else ""
            parsed.act_by_id[attrs.activity_id] = (act_name, ev.event_id)
        elif which == "activity_task_completed_event_attributes":
            attrs = ev.activity_task_completed_event_attributes
            parsed.act_completed[attrs.scheduled_event_id] = attrs.result if attrs.HasField("result") else None
        elif which == "activity_task_failed_event_attributes":
            attrs = ev.activity_task_failed_event_attributes
            f_msg = attrs.failure.message if attrs.HasField("failure") else "activity failed"
            f_type = (
                attrs.failure.application_failure_info.type
                if attrs.HasField("failure") and attrs.failure.HasField("application_failure_info")
                else "StepFailure"
            )
            parsed.act_failed[attrs.scheduled_event_id] = (f_msg, f_type)
        elif which == "activity_task_timed_out_event_attributes":
            attrs = ev.activity_task_timed_out_event_attributes
            f_msg = attrs.failure.message if attrs.HasField("failure") else "activity timed out"
            parsed.act_failed[attrs.scheduled_event_id] = (f_msg, "TimeoutError")
        elif which == "activity_task_canceled_event_attributes":
            attrs = ev.activity_task_canceled_event_attributes
            parsed.act_failed[attrs.scheduled_event_id] = ("activity canceled", "CancelledError")
        elif which == "marker_recorded_event_attributes":
            attrs = ev.marker_recorded_event_attributes
            if attrs.marker_name == _LOCAL_MARKER_NAME and "meta" in attrs.details:
                meta_obj = await _decode_first(attrs.details["meta"], codec=None)
                res_val = (
                    await _decode_first(attrs.details["result"], codec=codec)
                    if "result" in attrs.details
                    else None
                )
                if isinstance(meta_obj, dict) and "seq" in meta_obj:
                    parsed.markers_by_id[str(meta_obj["seq"])] = {
                        "name": meta_obj.get("name", ""),
                        "ok": bool(meta_obj.get("ok", True)),
                        "error": meta_obj.get("error", ""),
                        "result": res_val,
                    }
        elif which == "timer_started_event_attributes":
            attrs = ev.timer_started_event_attributes
            parsed.timers_started.add(attrs.timer_id)
        elif which == "timer_fired_event_attributes":
            attrs = ev.timer_fired_event_attributes
            parsed.timers_fired.add(attrs.timer_id)
        elif which == "workflow_execution_signaled_event_attributes":
            attrs = ev.workflow_execution_signaled_event_attributes
            sig_val = await _decode_first(attrs.input if attrs.HasField("input") else None, codec=codec)
            parsed.signals.append((attrs.signal_name, sig_val))
        elif which == "workflow_execution_cancel_requested_event_attributes":
            parsed.cancel_requested = True
    return parsed


class Context:
    """Deterministic orchestration context passed as the first argument to `@flux.agent` and `@flux.handler`."""

    def __init__(
        self,
        *,
        parsed: _ParsedHistory,
        namespace: str,
        task_queue: str,
        codec: PayloadCodec | None,
        hot_closures: dict[tuple[str, str], Callable[[], Any]],
        client: "FluxAgentClient",
        hydrate_target_seq: str | None = None,
    ) -> None:
        self._parsed = parsed
        self._namespace = namespace
        self._task_queue = task_queue
        self._codec = codec
        self._hot_closures = hot_closures
        self._client = client
        self._hydrate_target_seq = hydrate_target_seq
        self.hydrated_closure: Callable[[], Any] | None = None

        self._seq = 0
        self._signal_consumed: set[int] = set()
        self._query_handlers: dict[str, Callable[..., Any]] = {}
        self._commands: list[cmd_v1.Command] = []
        self._continue_as_new_args: list[Any] | None = None
        self._active_local_io = 0
        self._parked_count = 0
        self._parked_event = asyncio.Event()

    @property
    def workflow_id(self) -> str:
        return self._parsed.workflow_id

    @property
    def run_id(self) -> str:
        return self._parsed.run_id

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def task_queue(self) -> str:
        return self._task_queue

    @property
    def is_cancel_requested(self) -> bool:
        return self._parsed.cancel_requested

    def set_query_handler(self, name: str, fn: Callable[..., Any]) -> None:
        self._query_handlers[name] = fn

    def _next_seq_str(self) -> str:
        self._seq += 1
        return str(self._seq)

    def now(self) -> datetime.datetime:
        base_s = (self._parsed.started_ns / 1_000_000_000.0) if self._parsed.started_ns > 0 else 1767225600.0
        return datetime.datetime.fromtimestamp(base_s + self._seq * 0.001, tz=datetime.timezone.utc)

    def uuid4(self) -> uuid.UUID:
        seed = hashlib.sha256(f"{self._parsed.run_id}:uuid:{self._next_seq_str()}".encode("utf-8")).digest()[:16]
        b = bytearray(seed)
        b[6] = (b[6] & 0x0F) | 0x40
        b[8] = (b[8] & 0x3F) | 0x80
        return uuid.UUID(bytes=bytes(b))

    def random(self) -> random.Random:
        digest = hashlib.sha256(f"{self._parsed.run_id}:rng:{self._next_seq_str()}".encode("utf-8")).digest()
        return random.Random(int.from_bytes(digest[:8], "little"))

    async def run(
        self,
        step_name: str,
        fn: Callable[[], Any],
        *,
        retries: int = 3,
        timeout: Union[str, int, float, datetime.timedelta] = "10m",
        local: bool = False,
        task_queue: str | None = None,
    ) -> Any:
        """
        Execute an inline lexical closure `fn` as a durable, memoized Flux step.

        Emits a first-class `ScheduleActivityTask` command (`activity_type = step_name`) with
        automatic 5s background heartbeating ($0 cost on Flux) and replay-hydrated failover recovery.
        """
        step_id = self._next_seq_str()

        if self._hydrate_target_seq == step_id:
            self.hydrated_closure = fn
            raise _SuspendTurn()

        # 1. Local inline marker check / replay
        if step_id in self._parsed.markers_by_id:
            rec = self._parsed.markers_by_id[step_id]
            if rec["name"] != step_name:
                raise FluxNondeterminismError(
                    f"[FLUX1100] Replay cursor mismatch at local step #{step_id}: "
                    f"recorded history has '{rec['name']}', but current code called '{step_name}'."
                )
            if not rec["ok"]:
                raise FluxStepError(step_name, str(rec.get("error") or "local step failed"))
            return rec["result"]

        # 2. Scheduled activity check / replay
        if step_id in self._parsed.act_by_id:
            rec_name, sched_ev_id = self._parsed.act_by_id[step_id]
            if local or rec_name != step_name:
                raise FluxNondeterminismError(
                    f"[FLUX1100] Replay cursor mismatch at step #{step_id}: "
                    f"recorded history has '{rec_name}', but current code called '{step_name}'"
                    f"{' (local=True)' if local else ''}."
                )
            if sched_ev_id in self._parsed.act_completed:
                return await _decode_first(self._parsed.act_completed[sched_ev_id], codec=self._codec)
            if sched_ev_id in self._parsed.act_failed:
                f_msg, f_type = self._parsed.act_failed[sched_ev_id]
                raise FluxStepError(step_name, f_msg, error_type=f_type)
            # Still in flight: bind hot closure if absent and suspend coroutine
            self._hot_closures.setdefault((self._parsed.run_id, step_id), fn)
            return await self._park_unresolved()

        # 3. Brand-new step not yet in history!
        if self._hydrate_target_seq is not None:
            raise FluxNondeterminismError(
                f"[FLUX1100] Cannot hydrate target step #{self._hydrate_target_seq}: "
                f"reached unrecorded step #{step_id} ('{step_name}') first."
            )

        if local:
            tok = _EXEC_MODE.set("step")
            self._active_local_io += 1
            try:
                raw_out = fn()
                val = await raw_out if inspect.isawaitable(raw_out) else raw_out
                meta_pl = await _encode_value({"seq": step_id, "name": step_name, "ok": True}, codec=None)
                res_pl = await _encode_value(val, codec=self._codec)
                self._commands.append(
                    cmd_v1.Command(
                        command_type=enums_v1.CommandType.COMMAND_TYPE_RECORD_MARKER,
                        record_marker_command_attributes=cmd_v1.RecordMarkerCommandAttributes(
                            marker_name=_LOCAL_MARKER_NAME,
                            details={"meta": meta_pl, "result": res_pl},
                        ),
                    )
                )
                return val
            except Exception as exc:
                meta_pl = await _encode_value(
                    {"seq": step_id, "name": step_name, "ok": False, "error": str(exc)},
                    codec=None,
                )
                self._commands.append(
                    cmd_v1.Command(
                        command_type=enums_v1.CommandType.COMMAND_TYPE_RECORD_MARKER,
                        record_marker_command_attributes=cmd_v1.RecordMarkerCommandAttributes(
                            marker_name=_LOCAL_MARKER_NAME,
                            details={"meta": meta_pl},
                        ),
                    )
                )
                raise FluxStepError(step_name, str(exc), error_type=type(exc).__name__) from exc
            finally:
                self._active_local_io -= 1
                _EXEC_MODE.reset(tok)

        timeout_s = parse_duration_seconds(timeout, default=600.0)
        hb_s = min(30.0, max(10.0, timeout_s / 2.0)) if timeout_s >= 15.0 else 0.0
        self._hot_closures[(self._parsed.run_id, step_id)] = fn
        step_envelope = await _encode_value(
            {
                "__flux_inline__": True,
                "wf_type": self._parsed.workflow_type,
                "wf_id": self._parsed.workflow_id,
                "run_id": self._parsed.run_id,
                "seq": step_id,
                "step_name": step_name,
            },
            codec=None,
        )
        sched_attrs = cmd_v1.ScheduleActivityTaskCommandAttributes(
            activity_id=step_id,
            activity_type=common_v1.ActivityType(name=step_name),
            task_queue=tq_v1.TaskQueue(
                name=task_queue or self._task_queue,
                kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
            ),
            input=step_envelope,
            start_to_close_timeout=_seconds_to_proto_duration(timeout_s),
            retry_policy=common_v1.RetryPolicy(
                initial_interval=_seconds_to_proto_duration(0.1),
                backoff_coefficient=2.0,
                maximum_interval=_seconds_to_proto_duration(10.0),
                maximum_attempts=max(1, int(retries) + 1),
            ),
        )
        if hb_s > 0:
            sched_attrs.heartbeat_timeout.CopyFrom(_seconds_to_proto_duration(hb_s))

        self._commands.append(
            cmd_v1.Command(
                command_type=enums_v1.CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                schedule_activity_task_command_attributes=sched_attrs,
            )
        )
        return await self._park_unresolved()

    async def sleep(self, duration: Union[str, int, float, datetime.timedelta]) -> None:
        """Durable non-blocking timer (`START_TIMER`) that consumes zero worker memory while sleeping."""
        step_id = self._next_seq_str()
        timer_id = f"t-{step_id}"
        if timer_id in self._parsed.timers_fired:
            return
        if timer_id not in self._parsed.timers_started:
            sec = parse_duration_seconds(duration, default=1.0)
            self._commands.append(
                cmd_v1.Command(
                    command_type=enums_v1.CommandType.COMMAND_TYPE_START_TIMER,
                    start_timer_command_attributes=cmd_v1.StartTimerCommandAttributes(
                        timer_id=timer_id,
                        start_to_fire_timeout=_seconds_to_proto_duration(sec),
                    ),
                )
            )
        await self._park_unresolved()

    def _try_pop_signal(self, signal_name: str) -> tuple[bool, Any]:
        for idx, (s_name, s_val) in enumerate(self._parsed.signals):
            if idx not in self._signal_consumed and s_name == signal_name:
                self._signal_consumed.add(idx)
                return True, s_val
        return False, None

    async def wait_for(
        self,
        signal_name: str,
        *,
        timeout: Union[str, int, float, datetime.timedelta, None] = None,
    ) -> Any:
        """Durable wait for an external signal (`signal_name`), with optional timeout."""
        step_id = self._next_seq_str()
        found, val = self._try_pop_signal(signal_name)
        if found:
            return val
        if timeout is not None:
            timer_id = f"sig-to-{step_id}"
            if timer_id in self._parsed.timers_fired:
                raise TimeoutError(f"Timed out waiting for signal '{signal_name}'")
            if timer_id not in self._parsed.timers_started:
                sec = parse_duration_seconds(timeout, default=3600.0)
                self._commands.append(
                    cmd_v1.Command(
                        command_type=enums_v1.CommandType.COMMAND_TYPE_START_TIMER,
                        start_timer_command_attributes=cmd_v1.StartTimerCommandAttributes(
                            timer_id=timer_id,
                            start_to_fire_timeout=_seconds_to_proto_duration(sec),
                        ),
                    )
                )
        return await self._park_unresolved()

    def awakeable(
        self,
        *,
        timeout: Union[str, int, float, datetime.timedelta, None] = None,
    ) -> tuple[str, Awaitable[Any]]:
        """
        Create a Restate-style durable external callback token & awaitable promise.

        External webhooks or services resolve it via `await client.resolve_awakeable(token, payload)`
        or reject it via `await client.reject_awakeable(token, reason)`.
        """
        step_id = self._next_seq_str()
        sig_name = f"{_AWAKEABLE_PREFIX}{step_id}"
        token_raw = json.dumps(
            {
                "ns": self._namespace,
                "wf": self._parsed.workflow_id,
                "run": self._parsed.run_id,
                "sig": sig_name,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        token = base64.urlsafe_b64encode(token_raw).decode("ascii").rstrip("=")

        async def _await_token() -> Any:
            found, val = self._try_pop_signal(sig_name)
            if found:
                if isinstance(val, dict) and val.get("__flux_awakeable_rejected__"):
                    raise FluxStepError("awakeable", str(val.get("reason") or "awakeable rejected"))
                return val.get("value") if isinstance(val, dict) and "value" in val else val
            if timeout is not None:
                timer_id = f"awk-to-{step_id}"
                if timer_id in self._parsed.timers_fired:
                    raise TimeoutError(f"Timed out waiting for awakeable #{step_id}")
                if timer_id not in self._parsed.timers_started:
                    sec = parse_duration_seconds(timeout, default=3600.0)
                    self._commands.append(
                        cmd_v1.Command(
                            command_type=enums_v1.CommandType.COMMAND_TYPE_START_TIMER,
                            start_timer_command_attributes=cmd_v1.StartTimerCommandAttributes(
                                timer_id=timer_id,
                                start_to_fire_timeout=_seconds_to_proto_duration(sec),
                            ),
                        )
                    )
            return await self._park_unresolved()

        return token, _LazyAwaitable(_await_token)

    async def best_of_n(
        self,
        branch_count: int,
        candidate_fn: Callable[[int], Any],
        *,
        score: Callable[[T], Union[float, Awaitable[float]]],
        timeout: Union[str, int, float, datetime.timedelta] = "10m",
    ) -> BestOfNOutcome[T]:
        """
        Fork a live Copy-on-Write cohort of `branch_count` executions on `fluxd` (~0.3-5 us),
        execute `candidate_fn(branch_index)` across all `branch_count` branches in parallel,
        score every candidate via `score`, prune the `branch_count - 1` losers in `O(1)`,
        and memoize the winning outcome in workflow history.
        """
        if branch_count < 1 or branch_count > 128:
            raise ValueError("branch_count must be between 1 and 128")

        cohort_suffix = self.uuid4().hex[:12]
        cohort_wf_id = f"{self._parsed.workflow_id}__bon_{cohort_suffix}"

        async def _execute_rollout() -> dict[str, Any]:
            raw_t_client = self._client.temporal_client
            wfs = raw_t_client.workflow_service
            # 1. Start sleeping barrier cohort run on `fluxd`
            start_resp = await wfs.start_workflow_execution(
                ws_v1.StartWorkflowExecutionRequest(
                    namespace=self._namespace,
                    workflow_id=cohort_wf_id,
                    workflow_type=common_v1.WorkflowType(name=_COHORT_BARRIER_WF),
                    task_queue=tq_v1.TaskQueue(
                        name=self._task_queue,
                        kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                    ),
                    input=await _encode_args([{"parent": self._parsed.workflow_id}], codec=None),
                    request_id=f"{cohort_wf_id}:start",
                    workflow_id_conflict_policy=enums_v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
                )
            )
            parent_run_id = start_resp.run_id
            await flux_temporal.wait_until_timer_started(
                raw_t_client, cohort_wf_id, parent_run_id, timeout_seconds=10.0
            )
            parent_h = raw_t_client.get_workflow_handle(cohort_wf_id, run_id=parent_run_id)

            # 2. Sub-microsecond Copy-on-Write fork into `branch_count` sibling runs on `fluxd`!
            fork_res = await _layer1_fork(
                raw_t_client,
                parent_h,
                branch_count,
                request_id=f"{cohort_wf_id}:fork",
                wake_sleeping_timers=True,
                run_id=parent_run_id,
            )
            # Prune sleeping parent immediately so it never leaks
            try:
                await _layer1_prune(raw_t_client, parent_h, [parent_run_id])
            except Exception:
                pass

            # 3. Run candidate_fn(branch_idx) across all N forked branches concurrently and signal
            #    each live branch on `fluxd` so every branch records its real completion in CAS/UI!
            async def _run_branch(idx: int, branch_rid: str) -> Any:
                raw_val = candidate_fn(idx)
                val = await raw_val if inspect.isawaitable(raw_val) else raw_val
                await wfs.signal_workflow_execution(
                    ws_v1.SignalWorkflowExecutionRequest(
                        namespace=self._namespace,
                        workflow_execution=common_v1.WorkflowExecution(
                            workflow_id=cohort_wf_id,
                            run_id=branch_rid,
                        ),
                        signal_name="complete_branch",
                        input=await _encode_args([val], codec=self._codec),
                        request_id=f"{cohort_wf_id}:done:{idx}",
                    )
                )
                bh = raw_t_client.get_workflow_handle(cohort_wf_id, run_id=branch_rid)
                # Wait for `fluxd` branch completion commit
                for _ in range(200):
                    desc = await wfs.describe_workflow_execution(
                        ws_v1.DescribeWorkflowExecutionRequest(
                            namespace=self._namespace,
                            execution=common_v1.WorkflowExecution(
                                workflow_id=cohort_wf_id,
                                run_id=branch_rid,
                            ),
                        )
                    )
                    if desc.workflow_execution_info.status == enums_v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED:
                        break
                    await asyncio.sleep(0.015)
                return val

            outcomes = await asyncio.gather(
                *(_run_branch(i, rid) for i, rid in enumerate(fork_res.run_ids)),
                return_exceptions=True,
            )

            winner_idx: int | None = None
            best_sc = float("-inf")
            first_err: BaseException | None = None
            clean_results: list[Any] = []
            for idx, item in enumerate(outcomes):
                if isinstance(item, BaseException):
                    if first_err is None:
                        first_err = item
                    clean_results.append(None)
                    continue
                clean_results.append(item)
                raw_sc = score(item)
                sc = float(await raw_sc if inspect.isawaitable(raw_sc) else raw_sc)
                if math.isnan(sc):
                    continue
                if winner_idx is None or sc > best_sc:
                    best_sc = sc
                    winner_idx = idx

            anchor_h = raw_t_client.get_workflow_handle(cohort_wf_id, run_id=fork_res.run_ids[0])
            if winner_idx is None:
                await _layer1_prune(raw_t_client, anchor_h, fork_res.run_ids)
                if first_err is not None:
                    raise first_err
                raise ValueError("All best_of_n candidate branches failed or returned NaN scores")

            winner_rid = fork_res.run_ids[winner_idx]
            losers = [r for i, r in enumerate(fork_res.run_ids) if i != winner_idx]
            pruned_cnt = await _layer1_prune(
                raw_t_client,
                raw_t_client.get_workflow_handle(cohort_wf_id, run_id=winner_rid),
                losers,
            ) if losers else 0
            return {
                "winner": clean_results[winner_idx],
                "winner_score": best_sc,
                "winner_run_id": winner_rid,
                "fork_latency_ns": fork_res.fork_latency_ns,
                "pruned_count": pruned_cnt,
                "all_results": clean_results,
            }

        raw_dict = await self.run(
            f"best_of_n[{branch_count}]",
            _execute_rollout,
            retries=1,
            timeout=timeout,
        )
        return BestOfNOutcome(
            winner=raw_dict["winner"],
            winner_score=float(raw_dict["winner_score"]),
            winner_run_id=str(raw_dict["winner_run_id"]),
            fork_latency_ns=int(raw_dict["fork_latency_ns"]),
            pruned_count=int(raw_dict["pruned_count"]),
            all_results=list(raw_dict["all_results"]),
        )

    def continue_as_new(self, *args: Any) -> None:
        self._continue_as_new_args = list(args)
        raise _SuspendTurn()

    async def _park_unresolved(self) -> Any:
        # Signal that at least one branch parked on an unresolved server command, while letting
        # sibling `asyncio.gather(ctx.run(...), ctx.run(...))` branches also enqueue their commands.
        self._parked_count += 1
        self._parked_event.set()
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        return await fut


@dataclass
class AgentHandle(Generic[T]):
    client: "FluxAgentClient"
    workflow_id: str
    run_id: str

    async def result(self, *, timeout: float | None = None) -> T:
        return await self.client._await_workflow_result(self.workflow_id, self.run_id, timeout=timeout)

    async def signal(self, signal_name: str, payload: Any = None) -> None:
        await self.client.signal(self.workflow_id, signal_name, payload, run_id=self.run_id)

    async def query(self, query_name: str, *args: Any) -> Any:
        return await self.client.query(self.workflow_id, query_name, *args, run_id=self.run_id)

    async def cancel(self) -> None:
        await self.client.temporal_client.workflow_service.request_cancel_workflow_execution(
            ws_v1.RequestCancelWorkflowExecutionRequest(
                namespace=self.client.namespace,
                workflow_execution=common_v1.WorkflowExecution(
                    workflow_id=self.workflow_id,
                    run_id=self.run_id,
                ),
                request_id=uuid.uuid4().hex,
            )
        )


class EntityProxy:
    """Typed client proxy for a keyed `@flux.entity` Virtual Object (`client.entity(Entity, key)`)."""

    def __init__(
        self,
        client: "FluxAgentClient",
        entity_def: EntityDef,
        key: str,
        *,
        task_queue: str = "default",
    ) -> None:
        self._client = client
        self._entity_def = entity_def
        self._key = str(key)
        self._task_queue = task_queue
        self.workflow_id = f"entity:{entity_def.name}:{self._key}"

        for h_name in entity_def.handlers:
            setattr(self, h_name, self._make_handler_caller(h_name))
        for s_name in entity_def.shared:
            setattr(self, s_name, self._make_shared_caller(s_name))

    def _make_handler_caller(self, handler_name: str) -> Callable[..., Awaitable[Any]]:
        async def _call(*args: Any, timeout: float = 120.0) -> Any:
            call_id = uuid.uuid4().hex
            wfs = self._client.temporal_client.workflow_service
            wf_type_name = f"entity:{self._entity_def.name}"
            init_payload = await _encode_args([{"key": self._key}], codec=self._client.codec)
            sig_payload = await _encode_args(
                [{"call_id": call_id, "handler": handler_name, "args": list(args)}],
                codec=self._client.codec,
            )
            await wfs.signal_with_start_workflow_execution(
                ws_v1.SignalWithStartWorkflowExecutionRequest(
                    namespace=self._client.namespace,
                    workflow_id=self.workflow_id,
                    workflow_type=common_v1.WorkflowType(name=wf_type_name),
                    task_queue=tq_v1.TaskQueue(
                        name=self._task_queue,
                        kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                    ),
                    input=init_payload,
                    signal_name=_ENTITY_CALL_SIGNAL,
                    signal_input=sig_payload,
                    request_id=call_id,
                    workflow_id_conflict_policy=enums_v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
                )
            )
            deadline = asyncio.get_running_loop().time() + timeout
            while asyncio.get_running_loop().time() < deadline:
                try:
                    res = await self._client.query(self.workflow_id, _ENTITY_RESULT_QUERY, call_id)
                    if isinstance(res, dict) and res.get("done"):
                        if not res.get("ok", True):
                            raise FluxStepError(handler_name, str(res.get("error") or "entity handler failed"))
                        return res.get("result")
                except RPCError as exc:
                    if exc.status not in (
                        RPCStatusCode.UNAVAILABLE,
                        RPCStatusCode.DEADLINE_EXCEEDED,
                        RPCStatusCode.FAILED_PRECONDITION,
                        RPCStatusCode.NOT_FOUND,
                    ):
                        raise
                await asyncio.sleep(0.02)
            raise TimeoutError(f"Timed out waiting for {self._entity_def.name}.{handler_name}({self._key!r})")

        return _call

    def _make_shared_caller(self, shared_name: str) -> Callable[..., Awaitable[Any]]:
        async def _query(*args: Any) -> Any:
            return await self._client.query(self.workflow_id, shared_name, *args)

        return _query


class FluxAgentClient:
    """Ergonomic Layer 2 client for starting/running `@flux.agent` workflows, `@flux.entity` actors, and awakeables."""

    def __init__(self, temporal_client: Any, *, codec: PayloadCodec | None = None) -> None:
        self.temporal_client = temporal_client
        self.codec = codec

    @property
    def namespace(self) -> str:
        return getattr(self.temporal_client, "namespace", "default") or "default"

    @staticmethod
    async def connect(
        target_host: str | None = None,
        *,
        namespace: str | None = None,
        api_key: str | None = None,
        tls: Any = None,
        encryption_key: bytes | str | None = None,
        **kwargs: Any,
    ) -> "FluxAgentClient":
        resolved_enc = (
            encryption_key
            if encryption_key is not None
            else (os.environ.get("FLUX_E2EE_KEY") or os.environ.get("FLUX_E2EE_PASSPHRASE") or None)
        )
        codec = AesGcmPayloadCodec(resolved_enc) if resolved_enc is not None else None
        t_client = await flux_temporal.Client.connect(
            target_host,
            namespace=namespace,
            api_key=api_key,
            tls=tls,
            encryption_key=resolved_enc,
            **kwargs,
        )
        return FluxAgentClient(t_client, codec=codec)

    async def start(
        self,
        agent_or_name: Union[AgentDef, str],
        *args: Any,
        id: str | None = None,
        task_queue: str = "default",
        request_id: str | None = None,
    ) -> AgentHandle[Any]:
        wf_name = agent_or_name.name if isinstance(agent_or_name, AgentDef) else str(agent_or_name)
        wf_id = id or f"{wf_name}-{uuid.uuid4().hex[:10]}"
        encoded_in = await _encode_args(args, codec=self.codec)
        resp = await self.temporal_client.workflow_service.start_workflow_execution(
            ws_v1.StartWorkflowExecutionRequest(
                namespace=self.namespace,
                workflow_id=wf_id,
                workflow_type=common_v1.WorkflowType(name=wf_name),
                task_queue=tq_v1.TaskQueue(
                    name=task_queue,
                    kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                ),
                input=encoded_in,
                request_id=request_id or uuid.uuid4().hex,
            )
        )
        return AgentHandle(client=self, workflow_id=wf_id, run_id=resp.run_id)

    async def run(
        self,
        agent_or_name: Union[AgentDef, str],
        *args: Any,
        id: str | None = None,
        task_queue: str = "default",
        timeout: float | None = None,
    ) -> Any:
        handle = await self.start(agent_or_name, *args, id=id, task_queue=task_queue)
        return await handle.result(timeout=timeout)

    def get_handle(self, workflow_id: str, *, run_id: str = "") -> AgentHandle[Any]:
        return AgentHandle(client=self, workflow_id=workflow_id, run_id=run_id)

    def entity(
        self,
        entity_def: EntityDef,
        key: str,
        *,
        task_queue: str = "default",
    ) -> EntityProxy:
        return EntityProxy(self, entity_def, key, task_queue=task_queue)

    async def signal(
        self,
        workflow_id: str,
        signal_name: str,
        payload: Any = None,
        *,
        run_id: str = "",
    ) -> None:
        await self.temporal_client.workflow_service.signal_workflow_execution(
            ws_v1.SignalWorkflowExecutionRequest(
                namespace=self.namespace,
                workflow_execution=common_v1.WorkflowExecution(
                    workflow_id=workflow_id,
                    run_id=run_id,
                ),
                signal_name=signal_name,
                input=await _encode_args([payload], codec=self.codec),
                request_id=uuid.uuid4().hex,
            )
        )

    async def query(
        self,
        workflow_id: str,
        query_name: str,
        *args: Any,
        run_id: str = "",
    ) -> Any:
        resp = await self.temporal_client.workflow_service.query_workflow(
            ws_v1.QueryWorkflowRequest(
                namespace=self.namespace,
                execution=common_v1.WorkflowExecution(
                    workflow_id=workflow_id,
                    run_id=run_id,
                ),
                query=query_v1.WorkflowQuery(
                    query_type=query_name,
                    query_args=await _encode_args(args, codec=self.codec),
                ),
            )
        )
        return await _decode_first(
            resp.query_result if resp.HasField("query_result") else None,
            codec=self.codec,
        )

    async def resolve_awakeable(self, token: str, value: Any = None) -> None:
        pad = "=" * ((4 - len(token) % 4) % 4)
        info = json.loads(base64.urlsafe_b64decode((token + pad).encode("ascii")).decode("utf-8"))
        await self.signal(
            info["wf"],
            info["sig"],
            {"__flux_awakeable_rejected__": False, "value": value},
            run_id=info.get("run", ""),
        )

    async def reject_awakeable(self, token: str, reason: str) -> None:
        pad = "=" * ((4 - len(token) % 4) % 4)
        info = json.loads(base64.urlsafe_b64decode((token + pad).encode("ascii")).decode("utf-8"))
        await self.signal(
            info["wf"],
            info["sig"],
            {"__flux_awakeable_rejected__": True, "reason": reason},
            run_id=info.get("run", ""),
        )

    async def _await_workflow_result(
        self,
        workflow_id: str,
        run_id: str = "",
        *,
        timeout: float | None = None,
    ) -> Any:
        wfs = self.temporal_client.workflow_service
        cur_run = run_id
        deadline = (asyncio.get_running_loop().time() + timeout) if timeout else None
        while True:
            if deadline is not None and asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"Timed out awaiting workflow '{workflow_id}'")
            resp = await wfs.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace=self.namespace,
                    execution=common_v1.WorkflowExecution(
                        workflow_id=workflow_id,
                        run_id=cur_run,
                    ),
                    wait_new_event=True,
                    history_event_filter_type=enums_v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
                )
            )
            if resp.HasField("history") and resp.history.events:
                ev = resp.history.events[-1]
                which = ev.WhichOneof("attributes")
                if which == "workflow_execution_completed_event_attributes":
                    attrs = ev.workflow_execution_completed_event_attributes
                    return await _decode_first(
                        attrs.result if attrs.HasField("result") else None,
                        codec=self.codec,
                    )
                if which == "workflow_execution_continued_as_new_event_attributes":
                    cur_run = ev.workflow_execution_continued_as_new_event_attributes.new_execution_run_id
                    continue
                if which == "workflow_execution_failed_event_attributes":
                    attrs = ev.workflow_execution_failed_event_attributes
                    msg = attrs.failure.message if attrs.HasField("failure") else "workflow failed"
                    f_type = (
                        attrs.failure.application_failure_info.type
                        if attrs.HasField("failure") and attrs.failure.HasField("application_failure_info")
                        else "WorkflowFailure"
                    )
                    if f_type == "FluxDeterminismError":
                        raise FluxDeterminismError(msg)
                    if f_type == "FluxNondeterminismError":
                        raise FluxNondeterminismError(msg)
                    raise FluxError(f"{f_type}: {msg}")
                if which == "workflow_execution_canceled_event_attributes":
                    raise FluxCancelledError(f"Workflow '{workflow_id}' was canceled")
                if which == "workflow_execution_terminated_event_attributes":
                    reason = ev.workflow_execution_terminated_event_attributes.reason or "terminated"
                    raise FluxError(f"Workflow '{workflow_id}' terminated: {reason}")
                if which == "workflow_execution_timed_out_event_attributes":
                    raise TimeoutError(f"Workflow '{workflow_id}' timed out")
            await asyncio.sleep(0.015)


Client = FluxAgentClient


def _compile_entity_to_agent(entity_def: EntityDef) -> AgentDef:
    wf_name = f"entity:{entity_def.name}"

    async def _entity_loop(ctx: Context, init_envelope: dict[str, Any] | None = None) -> Any:
        inst = entity_def.cls()
        env = init_envelope if isinstance(init_envelope, dict) else {}
        if "state" in env:
            inst.state = env["state"]
        else:
            inst.state = entity_def.initial_state_fn()
        recent_calls: dict[str, dict[str, Any]] = dict(env.get("recent_calls") or {})
        turns_in_run = 0

        ctx.set_query_handler(
            _ENTITY_RESULT_QUERY,
            lambda call_id: recent_calls.get(str(call_id), {"done": False}),
        )
        for s_name, s_fn in entity_def.shared.items():
            ctx.set_query_handler(
                s_name,
                lambda *q_args, _fn=s_fn: _fn(inst, *q_args),
            )

        while True:
            req = await ctx.wait_for(_ENTITY_CALL_SIGNAL)
            if not isinstance(req, dict):
                continue
            call_id = str(req.get("call_id") or "")
            if call_id and call_id in recent_calls:
                continue
            h_name = str(req.get("handler") or "")
            h_args = list(req.get("args") or [])
            h_fn = entity_def.handlers.get(h_name)
            if h_fn is None:
                recent_calls[call_id] = {
                    "done": True,
                    "ok": False,
                    "error": f"Unknown handler '{h_name}' on entity '{entity_def.name}'",
                }
                continue
            try:
                out = await h_fn(inst, ctx, *h_args)
                recent_calls[call_id] = {"done": True, "ok": True, "result": out}
            except _SuspendTurn:
                raise
            except Exception as exc:
                recent_calls[call_id] = {"done": True, "ok": False, "error": str(exc)}

            if len(recent_calls) > 128:
                oldest = next(iter(recent_calls))
                recent_calls.pop(oldest, None)

            turns_in_run += 1
            has_more_queued = any(
                idx not in ctx._signal_consumed and s_name == _ENTITY_CALL_SIGNAL
                for idx, (s_name, _) in enumerate(ctx._parsed.signals)
            )
            if turns_in_run >= entity_def.compact_every and not has_more_queued:
                state_val = dataclasses.asdict(inst.state) if dataclasses.is_dataclass(inst.state) else inst.state
                ctx.continue_as_new({"key": env.get("key", ""), "state": state_val, "recent_calls": recent_calls})

    return AgentDef(name=wf_name, fn=_entity_loop)


def _build_cohort_barrier_agent() -> AgentDef:
    async def _barrier(ctx: Context, _meta: Any = None) -> Any:
        # Sleep on a 365-day timer until `flux_temporal.fork(..., wake_sleeping_timers=True)` wakes forked branches
        await ctx.sleep("365d")
        return await ctx.wait_for("complete_branch", timeout="1h")

    return AgentDef(name=_COHORT_BARRIER_WF, fn=_barrier)


class Worker:
    """Zero-sandbox Flux Layer 2 Worker polling standard `WorkflowService` gRPC."""

    def __init__(
        self,
        client: FluxAgentClient,
        *items: Union[AgentDef, EntityDef, Callable[..., Awaitable[Any]]],
        task_queue: str = "default",
        workflow_pollers: int = 2,
        activity_pollers: int = 4,
        identity: str | None = None,
    ) -> None:
        _install_io_determinism_guard()
        self.client = client
        self.task_queue = task_queue
        self.workflow_pollers = max(1, int(workflow_pollers))
        self.activity_pollers = max(1, int(activity_pollers))
        self.identity = identity or f"flux-py-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self._hot_closures: dict[tuple[str, str], Callable[[], Any]] = {}
        self._agents: dict[str, AgentDef] = {_COHORT_BARRIER_WF: _build_cohort_barrier_agent()}
        self._stop_event = asyncio.Event()

        for item in items:
            if isinstance(item, AgentDef):
                self._agents[item.name] = item
            elif isinstance(item, EntityDef):
                compiled = _compile_entity_to_agent(item)
                self._agents[compiled.name] = compiled
            elif callable(item):
                ad = agent(item)
                self._agents[ad.name] = ad
            else:
                raise TypeError(f"Unsupported item passed to flux.Worker: {item!r}")

    async def __aenter__(self) -> "Worker":
        self._runner_task = asyncio.create_task(self.run())
        await asyncio.sleep(0.05)
        return self

    async def __aexit__(self, *_exc_info: Any) -> None:
        self._stop_event.set()
        self._runner_task.cancel()
        try:
            await self._runner_task
        except (asyncio.CancelledError, Exception):
            pass

    async def run(self) -> None:
        tasks = [
            *(asyncio.create_task(self._poll_workflows_loop(i)) for i in range(self.workflow_pollers)),
            *(asyncio.create_task(self._poll_activities_loop(i)) for i in range(self.activity_pollers)),
        ]
        try:
            await self._stop_event.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.wait(tasks, timeout=0.2)

    async def _fetch_full_events(
        self,
        wft: ws_v1.PollWorkflowTaskQueueResponse,
    ) -> list[hist_v1.HistoryEvent]:
        events = list(wft.history.events) if wft.HasField("history") else []
        page_tok = bytes(wft.next_page_token)
        wfs = self.client.temporal_client.workflow_service
        while page_tok:
            resp = await wfs.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace=self.client.namespace,
                    execution=wft.workflow_execution,
                    next_page_token=page_tok,
                )
            )
            if resp.HasField("history"):
                events.extend(resp.history.events)
            page_tok = bytes(resp.next_page_token)
        if not events:
            resp = await wfs.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace=self.client.namespace,
                    execution=wft.workflow_execution,
                )
            )
            if resp.HasField("history"):
                events.extend(resp.history.events)
        return events

    async def _drive_coroutine_turn(
        self,
        agent_def: AgentDef,
        ctx: Context,
        args: list[Any],
    ) -> tuple[bool, Any, BaseException | None]:
        tok = _EXEC_MODE.set("orchestration")
        task = asyncio.create_task(agent_def.fn(ctx, *args))
        park_waiter = asyncio.create_task(ctx._parked_event.wait())
        try:
            await asyncio.wait({task, park_waiter}, return_when=asyncio.FIRST_COMPLETED)
            if not task.done():
                # Wait for any in-flight `local=True` step I/O to finish, then yield micro-turns so
                # all parallel `asyncio.gather(ctx.run(...), ...)` branches append their commands.
                while ctx._active_local_io > 0 and not task.done():
                    await asyncio.sleep(0.002)
                for _ in range(24):
                    if task.done():
                        break
                    await asyncio.sleep(0)
                    while ctx._active_local_io > 0 and not task.done():
                        await asyncio.sleep(0.002)
            if task.done():
                try:
                    res = task.result()
                    return True, res, None
                except _SuspendTurn:
                    return False, None, None
                except BaseException as exc:
                    return True, None, exc
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, _SuspendTurn):
                pass
            except BaseException as exc:
                return True, None, exc
            return False, None, None
        finally:
            park_waiter.cancel()
            _EXEC_MODE.reset(tok)

    async def _handle_workflow_task(self, wft: ws_v1.PollWorkflowTaskQueueResponse) -> None:
        wfs = self.client.temporal_client.workflow_service
        wf_id = wft.workflow_execution.workflow_id
        run_id = wft.workflow_execution.run_id
        wf_type_hint = wft.workflow_type.name if wft.HasField("workflow_type") else ""

        events = await self._fetch_full_events(wft)
        parsed = await _parse_history(events, wf_id, run_id, wf_type_hint, self.client.codec)
        agent_def = self._agents.get(parsed.workflow_type)
        if agent_def is None:
            await wfs.respond_workflow_task_failed(
                ws_v1.RespondWorkflowTaskFailedRequest(
                    task_token=wft.task_token,
                    cause=enums_v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
                    failure=failure_v1.Failure(message=f"Unregistered @flux.agent '{parsed.workflow_type}'"),
                    identity=self.identity,
                    namespace=self.client.namespace,
                )
            )
            return

        ctx = Context(
            parsed=parsed,
            namespace=self.client.namespace,
            task_queue=self.task_queue,
            codec=self.client.codec,
            hot_closures=self._hot_closures,
            client=self.client,
        )

        # Legacy single-query task (`wft.query` without `started_event_id`)
        is_legacy_query_only = wft.HasField("query") and wft.started_event_id == 0
        finished, result_val, err = await self._drive_coroutine_turn(agent_def, ctx, parsed.input_args)

        if is_legacy_query_only:
            await self._answer_legacy_query(wft.task_token, wft.query, ctx)
            return

        query_results: dict[str, query_v1.WorkflowQueryResult] = {}
        for q_id, q_req in wft.queries.items():
            query_results[q_id] = await self._eval_query(q_req, ctx)

        if ctx._continue_as_new_args is not None:
            ctx._commands.append(
                cmd_v1.Command(
                    command_type=enums_v1.CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
                    continue_as_new_workflow_execution_command_attributes=cmd_v1.ContinueAsNewWorkflowExecutionCommandAttributes(
                        workflow_type=common_v1.WorkflowType(name=parsed.workflow_type),
                        task_queue=tq_v1.TaskQueue(
                            name=self.task_queue,
                            kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                        ),
                        input=await _encode_args(ctx._continue_as_new_args, codec=self.client.codec),
                    ),
                )
            )
        elif finished:
            if err is not None:
                err_type = type(err).__name__
                ctx._commands.append(
                    cmd_v1.Command(
                        command_type=enums_v1.CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
                        fail_workflow_execution_command_attributes=cmd_v1.FailWorkflowExecutionCommandAttributes(
                            failure=failure_v1.Failure(
                                message=str(err),
                                stack_trace="".join(traceback.format_exception(type(err), err, err.__traceback__)),
                                application_failure_info=failure_v1.ApplicationFailureInfo(
                                    type=err_type,
                                    non_retryable=True,
                                ),
                            )
                        ),
                    )
                )
            else:
                ctx._commands.append(
                    cmd_v1.Command(
                        command_type=enums_v1.CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                        complete_workflow_execution_command_attributes=cmd_v1.CompleteWorkflowExecutionCommandAttributes(
                            result=await _encode_value(result_val, codec=self.client.codec)
                        ),
                    )
                )

        await wfs.respond_workflow_task_completed(
            ws_v1.RespondWorkflowTaskCompletedRequest(
                task_token=wft.task_token,
                commands=ctx._commands,
                query_results=query_results,
                identity=self.identity,
                namespace=self.client.namespace,
            )
        )

    async def _eval_query(
        self,
        q: query_v1.WorkflowQuery,
        ctx: Context,
    ) -> query_v1.WorkflowQueryResult:
        if q.query_type == "__stack_trace":
            ans = await _encode_value(f"flux.agent:{ctx._parsed.workflow_type} at step #{ctx._seq}", codec=None)
            return query_v1.WorkflowQueryResult(
                result_type=enums_v1.QueryResultType.QUERY_RESULT_TYPE_ANSWERED,
                answer=ans,
            )
        fn = ctx._query_handlers.get(q.query_type)
        if fn is None:
            return query_v1.WorkflowQueryResult(
                result_type=enums_v1.QueryResultType.QUERY_RESULT_TYPE_FAILED,
                error_message=f"Unknown query '{q.query_type}'",
            )
        try:
            q_args = await _decode_payloads(q.query_args if q.HasField("query_args") else None, codec=self.client.codec)
            raw = fn(*q_args)
            val = await raw if inspect.isawaitable(raw) else raw
            return query_v1.WorkflowQueryResult(
                result_type=enums_v1.QueryResultType.QUERY_RESULT_TYPE_ANSWERED,
                answer=await _encode_value(val, codec=self.client.codec),
            )
        except Exception as exc:
            return query_v1.WorkflowQueryResult(
                result_type=enums_v1.QueryResultType.QUERY_RESULT_TYPE_FAILED,
                error_message=str(exc),
            )

    async def _answer_legacy_query(
        self,
        task_token: bytes,
        q: query_v1.WorkflowQuery,
        ctx: Context,
    ) -> None:
        res = await self._eval_query(q, ctx)
        await self.client.temporal_client.workflow_service.respond_query_task_completed(
            ws_v1.RespondQueryTaskCompletedRequest(
                task_token=task_token,
                completed_type=res.result_type,
                query_result=res.answer if res.HasField("answer") else None,
                error_message=res.error_message,
                namespace=self.client.namespace,
            )
        )

    async def _hydrate_closure_from_history(
        self,
        wf_id: str,
        run_id: str,
        wf_type_hint: str,
        step_id: str,
    ) -> Callable[[], Any]:
        wfs = self.client.temporal_client.workflow_service
        events: list[hist_v1.HistoryEvent] = []
        page_tok = b""
        while True:
            resp = await wfs.get_workflow_execution_history(
                ws_v1.GetWorkflowExecutionHistoryRequest(
                    namespace=self.client.namespace,
                    execution=common_v1.WorkflowExecution(workflow_id=wf_id, run_id=run_id),
                    next_page_token=page_tok,
                )
            )
            if resp.HasField("history"):
                events.extend(resp.history.events)
            page_tok = bytes(resp.next_page_token)
            if not page_tok:
                break

        parsed = await _parse_history(events, wf_id, run_id, wf_type_hint, self.client.codec)
        agent_def = self._agents.get(parsed.workflow_type)
        if agent_def is None:
            raise FluxError(f"Cannot hydrate unknown @flux.agent '{parsed.workflow_type}'")

        ctx = Context(
            parsed=parsed,
            namespace=self.client.namespace,
            task_queue=self.task_queue,
            codec=self.client.codec,
            hot_closures=self._hot_closures,
            client=self.client,
            hydrate_target_seq=step_id,
        )
        await self._drive_coroutine_turn(agent_def, ctx, parsed.input_args)
        if ctx.hydrated_closure is None:
            raise FluxError(
                f"Replay hydration did not bind lexical closure for {parsed.workflow_type} step #{step_id}"
            )
        return ctx.hydrated_closure

    async def _handle_activity_task(self, act: ws_v1.PollActivityTaskQueueResponse) -> None:
        wfs = self.client.temporal_client.workflow_service
        wf_id = act.workflow_execution.workflow_id
        run_id = act.workflow_execution.run_id
        step_id = act.activity_id
        wf_type = act.workflow_type.name if act.HasField("workflow_type") else ""

        closure = self._hot_closures.get((run_id, step_id))
        if closure is None:
            # Failover Replay Hydration: Worker A died mid-step; replay prefix to re-bind closure!
            closure = await self._hydrate_closure_from_history(wf_id, run_id, wf_type, step_id)

        cancel_requested = False

        async def _auto_heartbeat() -> None:
            nonlocal cancel_requested
            while True:
                await asyncio.sleep(5.0)
                try:
                    hb_resp = await wfs.record_activity_task_heartbeat(
                        ws_v1.RecordActivityTaskHeartbeatRequest(
                            task_token=act.task_token,
                            identity=self.identity,
                            namespace=self.client.namespace,
                        )
                    )
                    if hb_resp.cancel_requested:
                        cancel_requested = True
                except Exception:
                    return

        hb_task = asyncio.create_task(_auto_heartbeat())
        tok = _EXEC_MODE.set("step")
        try:
            if inspect.iscoroutinefunction(closure):
                out = await closure()
            else:
                raw_out = await asyncio.to_thread(closure)
                out = await raw_out if inspect.isawaitable(raw_out) else raw_out
            if cancel_requested:
                raise FluxCancelledError("Step canceled during execution")
            await wfs.respond_activity_task_completed(
                ws_v1.RespondActivityTaskCompletedRequest(
                    task_token=act.task_token,
                    result=await _encode_value(out, codec=self.client.codec),
                    identity=self.identity,
                    namespace=self.client.namespace,
                )
            )
            self._hot_closures.pop((run_id, step_id), None)
        except Exception as exc:
            non_retry = isinstance(exc, (FluxNonRetryableError, FluxDeterminismError, FluxNondeterminismError))
            try:
                await wfs.respond_activity_task_failed(
                    ws_v1.RespondActivityTaskFailedRequest(
                        task_token=act.task_token,
                        failure=failure_v1.Failure(
                            message=str(exc),
                            stack_trace=traceback.format_exc(),
                            application_failure_info=failure_v1.ApplicationFailureInfo(
                                type=type(exc).__name__,
                                non_retryable=non_retry,
                            ),
                        ),
                        identity=self.identity,
                        namespace=self.client.namespace,
                    )
                )
            except Exception:
                pass
        finally:
            _EXEC_MODE.reset(tok)
            hb_task.cancel()

    async def _poll_workflows_loop(self, _idx: int) -> None:
        wfs = self.client.temporal_client.workflow_service
        while not self._stop_event.is_set():
            try:
                resp = await wfs.poll_workflow_task_queue(
                    ws_v1.PollWorkflowTaskQueueRequest(
                        namespace=self.client.namespace,
                        task_queue=tq_v1.TaskQueue(
                            name=self.task_queue,
                            kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                        ),
                        identity=self.identity,
                    )
                )
                if resp.task_token:
                    await self._handle_workflow_task(resp)
            except asyncio.CancelledError:
                return
            except Exception:
                await asyncio.sleep(0.05)

    async def _poll_activities_loop(self, _idx: int) -> None:
        wfs = self.client.temporal_client.workflow_service
        sem = asyncio.Semaphore(16)
        in_flight: set[asyncio.Task[None]] = set()

        async def _run_bounded(act_resp: ws_v1.PollActivityTaskQueueResponse) -> None:
            try:
                await self._handle_activity_task(act_resp)
            finally:
                sem.release()

        try:
            while not self._stop_event.is_set():
                await sem.acquire()
                try:
                    resp = await wfs.poll_activity_task_queue(
                        ws_v1.PollActivityTaskQueueRequest(
                            namespace=self.client.namespace,
                            task_queue=tq_v1.TaskQueue(
                                name=self.task_queue,
                                kind=enums_v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL,
                            ),
                            identity=self.identity,
                        )
                    )
                except asyncio.CancelledError:
                    sem.release()
                    return
                except Exception:
                    sem.release()
                    await asyncio.sleep(0.05)
                    continue

                if resp.task_token:
                    t = asyncio.create_task(_run_bounded(resp))
                    in_flight.add(t)
                    t.add_done_callback(in_flight.discard)
                else:
                    sem.release()
        finally:
            for t in list(in_flight):
                t.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)


async def serve(
    *items: Union[AgentDef, EntityDef, Callable[..., Awaitable[Any]]],
    client: FluxAgentClient | None = None,
    task_queue: str = "default",
    target_host: str | None = None,
    namespace: str | None = None,
    api_key: str | None = None,
    encryption_key: bytes | str | None = None,
) -> None:
    """Connect outbound to `fluxd` (zero inbound ports) and serve `@flux.agent` and `@flux.entity` definitions."""
    resolved_client = client or await FluxAgentClient.connect(
        target_host,
        namespace=namespace,
        api_key=api_key,
        encryption_key=encryption_key,
    )
    worker = Worker(resolved_client, *items, task_queue=task_queue)
    await worker.run()


__all__ = [
    "AesGcmPayloadCodec",
    "AgentDef",
    "AgentHandle",
    "BestOfNOutcome",
    "Client",
    "Context",
    "EntityDef",
    "EntityProxy",
    "FluxAgentClient",
    "FluxCancelledError",
    "FluxDeterminismError",
    "FluxError",
    "FluxNonRetryableError",
    "FluxNondeterminismError",
    "FluxStepError",
    "Worker",
    "__version__",
    "agent",
    "entity",
    "handler",
    "serve",
    "shared",
]
