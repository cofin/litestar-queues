"""Plugin-owned WebSocket and SSE streaming endpoints for queue events.

Imported only when a stream config is present and enabled, so base package
imports stay free of routing and Channels-driver imports.

The router and both relays are private: `QueuePlugin` is their only caller,
and applications configure streaming through `EventStreamConfig` instead.
`StreamMetrics` stays public because it describes the observability surface
an application can record against.
"""

import asyncio
import contextlib
import inspect
import logging
import sys
import time
from collections import OrderedDict
from collections.abc import Container, Coroutine, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal, Protocol, cast

from litestar import Request, Router, WebSocket, get, websocket
from litestar.exceptions import PermissionDeniedException, WebSocketException
from litestar.params import PathParameter
from litestar.response import ServerSentEvent

from litestar_queues._compat import get_channels_history_source
from litestar_queues.events.channels import QueueChannels
from litestar_queues.events.models import QueueEvent, QueueEventActor, QueueEventEntityRef, QueueEventScope
from litestar_queues.events.query import QueueEventQuery
from litestar_queues.typing import asyncapi_message

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from litestar.types import SSEData

    from litestar_queues.config import QueueConfig
    from litestar_queues.events.history import QueueEventLog, QueueEventLogRecord
    from litestar_queues.events.stream_config import EventStreamConfig
    from litestar_queues.events.typing import ChannelsLike, ChannelsStreamBackend, ChannelsSubscriptionBackend
    from litestar_queues.namespace import QueueNamespace
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol

__all__ = ("StreamMetrics",)

logger = logging.getLogger(__name__)

_CLEANUP_TIMEOUT_SECONDS = 5.0
_STREAM_DEDUP_MAX_KEYS = 1024
_VALID_SCOPES = frozenset({"task", "queue", "worker", "global", "custom"})


@dataclass(frozen=True, slots=True)
class _StreamRouteSpec:
    scope: "QueueEventScope"
    path_suffix: "str"
    param_name: "str | None"


_STREAM_ROUTE_SPECS: "tuple[_StreamRouteSpec, ...]" = (
    _StreamRouteSpec("task", "/tasks/{task_id:str}", "task_id"),
    _StreamRouteSpec("queue", "/queues/{queue:str}", "queue"),
    _StreamRouteSpec("worker", "/workers/{worker_id:str}", "worker_id"),
    _StreamRouteSpec("global", "/global", None),
    _StreamRouteSpec("custom", "/custom/{scope_key:str}", "scope_key"),
)


def _build_scope_channel(scope: "QueueEventScope", key: "str | None", namespace: "QueueNamespace") -> "str":
    if scope == "task":
        return QueueChannels.task(cast("str", key), namespace=namespace)
    if scope == "queue":
        return QueueChannels.queue(cast("str", key), namespace=namespace)
    if scope == "worker":
        return QueueChannels.worker(cast("str", key), namespace=namespace)
    if scope == "custom":
        return QueueChannels.custom(cast("str", key), namespace=namespace)
    return QueueChannels.global_channel(namespace=namespace)


def _lookup_app_state(connection: "Any", key: "str") -> "Any | None":
    app = getattr(connection, "app", None)
    state = getattr(app, "state", None)
    if state is None:
        return None
    with contextlib.suppress(KeyError, TypeError):
        value = state[key]
        if value is not None:
            return value
    value = getattr(state, key, None)
    if value is not None:
        return value
    return None


async def _await_task_shielded(
    task: "asyncio.Task[Any]", *, deadline: "float"
) -> "tuple[asyncio.CancelledError | None, bool]":
    """Wait for ``task`` until completion or ``deadline``, returning ``(cancelled_exc, timed_out)``."""
    cancelled_exc: "asyncio.CancelledError | None" = None
    while not task.done():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
            if done:
                break
        except asyncio.CancelledError as exc:
            cancelled_exc = exc
    if task.done():
        return cancelled_exc, False
    task.cancel()
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as exc:
            cancelled_exc = exc
    return cancelled_exc, True


async def _run_shielded_cleanup(
    coro: "Coroutine[Any, Any, Any]", *, timeout: "float" = _CLEANUP_TIMEOUT_SECONDS
) -> "None":
    """Await teardown work shielded from outer cancellation up to ``timeout`` seconds."""
    task: "asyncio.Task[Any]" = asyncio.create_task(coro)
    deadline = time.monotonic() + timeout
    anyio_mod = sys.modules.get("anyio")
    cancel_scope_cls = getattr(anyio_mod, "CancelScope", None) if anyio_mod is not None else None
    if cancel_scope_cls is not None:
        with cancel_scope_cls(shield=True):
            cancelled_exc, timed_out = await _await_task_shielded(task, deadline=deadline)
    else:
        cancelled_exc, timed_out = await _await_task_shielded(task, deadline=deadline)

    if timed_out:
        logger.warning("Timed out waiting %.2fs for shielded stream cleanup", timeout)
        if task.done() and not task.cancelled():
            task.exception()
        if cancelled_exc is not None:
            raise cancelled_exc
        return
    if task.done() and not task.cancelled():
        if cancelled_exc is not None:
            exc = task.exception()
            if exc is not None:
                logger.warning(
                    "Shielded stream cleanup failed during cancellation", exc_info=(type(exc), exc, exc.__traceback__)
                )
            raise cancelled_exc
        task.result()
    if cancelled_exc is not None:
        raise cancelled_exc


async def _cancel_tasks(tasks: "Sequence[asyncio.Task[Any]]") -> "None":
    for task in tasks:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                await task


def _resolve_channels_backend(socket: "Any", *, config: "QueueConfig | None" = None) -> "ChannelsLike | None":
    if hasattr(socket, "channels_plugin"):
        return cast("ChannelsLike", socket.channels_plugin)
    state_keys: "list[str]" = []
    if config is not None:
        state_keys.append(config.event_channels_state_key)
    for fallback_key in ("queue_event_channels", "channels"):
        if fallback_key not in state_keys:
            state_keys.append(fallback_key)
    for key in state_keys:
        value = _lookup_app_state(socket, key)
        if value is not None:
            return cast("ChannelsLike", value)
    return None


async def _drain_subscriber(subscriber: "Any") -> "None":
    with contextlib.suppress(asyncio.CancelledError, Exception):
        async for _ in subscriber.iter_events():
            pass


async def _close_subscription(subscription: "Any", subscriber: "Any") -> "None":
    drain_task = asyncio.create_task(_drain_subscriber(subscriber))
    try:
        await subscription.__aexit__(None, None, None)
    finally:
        await _cancel_tasks((drain_task,))


@contextlib.asynccontextmanager
async def _event_stream(
    backend: "ChannelsLike", channels: "Sequence[str]", *, history: "int"
) -> "AsyncIterator[AsyncIterator[bytes]]":
    if hasattr(backend, "start_subscription"):
        subscription_backend = cast("ChannelsSubscriptionBackend", backend)
        subscription = subscription_backend.start_subscription(list(channels), history=history)
        subscriber = await subscription.__aenter__()
        try:
            yield subscriber.iter_events()
        finally:
            await _run_shielded_cleanup(_close_subscription(subscription, subscriber))
        return

    if not hasattr(backend, "subscribe") or not hasattr(backend, "stream_events"):
        msg = "Queue event streaming requires a ChannelsPlugin or ChannelsBackend-like object."
        raise RuntimeError(msg)

    stream_backend = cast("ChannelsStreamBackend", backend)
    allowed_channels = set(channels)
    await stream_backend.subscribe(list(channels))
    try:
        yield (payload async for channel, payload in stream_backend.stream_events() if channel in allowed_channels)
    finally:
        await _run_shielded_cleanup(stream_backend.unsubscribe(list(channels)))


def _decode_event(raw_event: "bytes | str") -> "QueueEvent | None":
    try:
        return QueueEvent.from_json(raw_event)
    except (KeyError, TypeError, ValueError) as exc:
        logger.debug("Dropped malformed queue event frame", exc_info=exc)
        return None


class StreamMetrics(Protocol):
    """Optional metric callbacks used by the WebSocket and SSE stream relays."""

    def on_connect(self, scope: "QueueEventScope") -> None:
        """Record a stream connection."""

    def on_event(self, scope: "QueueEventScope") -> None:
        """Record an event sent to a stream client."""

    def on_heartbeat(self, scope: "QueueEventScope") -> None:
        """Record a heartbeat sent to a stream client."""

    def on_dedup_drop(self, scope: "QueueEventScope") -> None:
        """Record a deduplicated event dropped by the stream relay."""

    def on_denial(self, scope: "QueueEventScope", reason: str) -> None:
        """Record an authorization denial."""

    def on_disconnect(self, scope: "QueueEventScope", duration_seconds: float) -> None:
        """Record stream connection lifetime."""


class _RuntimeStreamMetrics:
    """Record stream metrics through the queue observability runtime."""

    __slots__ = ("_runtime",)

    def __init__(self, runtime: "QueueObservabilityRuntimeProtocol") -> "None":
        self._runtime = runtime

    def on_connect(self, scope: "QueueEventScope") -> None:
        attributes = {"scope": scope}
        self._runtime.record_counter("litestar_queues.stream.connections", attributes=attributes)
        self._runtime.record_gauge_delta("litestar_queues.stream.active", 1, attributes=attributes)

    def on_event(self, scope: "QueueEventScope") -> None:
        self._runtime.record_counter("litestar_queues.stream.events_sent", attributes={"scope": scope})

    def on_heartbeat(self, scope: "QueueEventScope") -> None:
        self._runtime.record_counter("litestar_queues.stream.heartbeats", attributes={"scope": scope})

    def on_dedup_drop(self, scope: "QueueEventScope") -> None:
        self._runtime.record_counter("litestar_queues.stream.dedup_drops", attributes={"scope": scope})

    def on_denial(self, scope: "QueueEventScope", reason: str) -> None:
        self._runtime.record_counter(
            "litestar_queues.stream.auth_denials", attributes={"scope": scope, "reason": reason}
        )

    def on_disconnect(self, scope: "QueueEventScope", duration_seconds: float) -> None:
        attributes = {"scope": scope}
        self._runtime.record_gauge_delta("litestar_queues.stream.active", -1, attributes=attributes)
        self._runtime.record_duration(
            "litestar_queues.stream.connection.duration", duration_seconds, attributes=attributes
        )


async def _stream_queue_events_ws(
    socket: Any,
    channels: Sequence[str],
    *,
    history: int = 0,
    channels_backend: "ChannelsLike | None" = None,
    heartbeat_interval: float = 25.0,
    max_stream_duration: "float | None" = None,
    stream_metrics: StreamMetrics | None = None,
    scope: QueueEventScope = "task",
    config: "QueueConfig | None" = None,
) -> None:
    """Stream queue events to a WebSocket with a heartbeat and serialized sends.

    The caller owns route paths, guards, tenant filtering, and authorization.
    Subscriber backpressure is intentionally left to the configured Channels backend.
    """
    backend = channels_backend or _resolve_channels_backend(socket, config=config)
    if backend is None:
        msg = "A Litestar Channels backend or plugin is required to stream queue events."
        raise RuntimeError(msg)

    await socket.accept()
    if stream_metrics is not None:
        stream_metrics.on_connect(scope)
    started_at = time.perf_counter()
    send_lock = asyncio.Lock()
    stop = asyncio.Event()
    rolled_over = False
    try:
        async with _event_stream(backend, channels, history=history) as events:
            event_task = asyncio.create_task(_pump_events(socket, events, send_lock, stream_metrics, scope))
            heartbeat_task = asyncio.create_task(
                _pump_heartbeat(socket, send_lock, heartbeat_interval, stop, stream_metrics=stream_metrics, scope=scope)
            )
            disconnect_task = asyncio.create_task(_wait_for_disconnect(socket))
            rolled_over = await _wait_for_stream_tasks(
                event_task,
                heartbeat_task,
                stop,
                disconnect_task=disconnect_task,
                max_stream_duration=max_stream_duration,
            )
        if rolled_over:
            with contextlib.suppress(OSError, RuntimeError):
                await socket.close(code=1000)
    finally:
        if stream_metrics is not None:
            stream_metrics.on_disconnect(scope, time.perf_counter() - started_at)


async def _wait_for_disconnect(socket: Any) -> "None":
    while True:
        try:
            message = await socket.receive()
        except (OSError, RuntimeError):
            return
        except Exception as exc:
            if exc.__class__.__name__ == "WebSocketDisconnect":
                return
            raise
        if isinstance(message, dict) and message.get("type") == "websocket.disconnect":
            return


async def _wait_for_stream_tasks(
    event_task: "asyncio.Task[None]",
    heartbeat_task: "asyncio.Task[None]",
    stop: "asyncio.Event",
    *,
    disconnect_task: "asyncio.Task[None] | None" = None,
    max_stream_duration: "float | None" = None,
) -> "bool":
    tasks: "set[asyncio.Task[None]]" = {event_task, heartbeat_task}
    if disconnect_task is not None:
        tasks.add(disconnect_task)
    rolled_over = False
    try:
        done, _pending = await asyncio.wait(tasks, timeout=max_stream_duration, return_when=asyncio.FIRST_COMPLETED)
        if not done:
            rolled_over = True
        for task in done:
            task.result()
    finally:
        stop.set()
        await _run_shielded_cleanup(_cancel_tasks(tuple(tasks)))
    return rolled_over


async def _pump_events(
    socket: Any, events: "Any", send_lock: "asyncio.Lock", stream_metrics: StreamMetrics | None, scope: QueueEventScope
) -> None:
    seen_dedup_keys: "OrderedDict[str, None]" = OrderedDict()
    async for raw_event in events:
        event = _decode_event(raw_event)
        if event is None:
            continue
        if _record_dedup_key(seen_dedup_keys, event):
            if stream_metrics is not None:
                stream_metrics.on_dedup_drop(scope)
            continue
        if not await _send_json(socket, send_lock, event.to_dict()):
            return
        if stream_metrics is not None:
            stream_metrics.on_event(scope)


async def _pump_heartbeat(
    socket: Any,
    send_lock: "asyncio.Lock",
    interval: float,
    stop: "asyncio.Event",
    *,
    stream_metrics: StreamMetrics | None,
    scope: QueueEventScope,
) -> None:
    if interval <= 0:
        await stop.wait()
        return

    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except TimeoutError:
            pass
        else:
            return
        if not await _send_json(socket, send_lock, {"type": "ping"}):
            return
        if stream_metrics is not None:
            stream_metrics.on_heartbeat(scope)


async def _send_json(socket: Any, send_lock: "asyncio.Lock", payload: dict[str, object]) -> bool:
    async with send_lock:
        try:
            await socket.send_json(payload)
        except (OSError, RuntimeError):
            return False
        except Exception as exc:
            if exc.__class__.__name__ == "WebSocketDisconnect":
                return False
            raise
    return True


def _track_bounded_key(seen: "OrderedDict[str, None]", key: "str") -> "None":
    if key in seen:
        seen.move_to_end(key)
        return
    seen[key] = None
    if len(seen) > _STREAM_DEDUP_MAX_KEYS:
        seen.popitem(last=False)


def _record_dedup_key(
    seen_dedup_keys: "OrderedDict[str, None]",
    event: "QueueEvent",
    *,
    seen_event_ids: "OrderedDict[str, None] | None" = None,
) -> "bool":
    dedup_key = event.event_key if event.event_key is not None else event.id
    if dedup_key in seen_dedup_keys:
        seen_dedup_keys.move_to_end(dedup_key)
        if seen_event_ids is not None:
            _track_bounded_key(seen_event_ids, event.id)
        return True
    if seen_event_ids is not None and event.id in seen_event_ids:
        seen_event_ids.move_to_end(event.id)
        _track_bounded_key(seen_dedup_keys, dedup_key)
        return True
    _track_bounded_key(seen_dedup_keys, dedup_key)
    if seen_event_ids is not None:
        _track_bounded_key(seen_event_ids, event.id)
    return False


def _resolve_event_log(connection: Any, config: "QueueConfig | None") -> "QueueEventLog | None":
    if config is None:
        return None
    service = _lookup_app_state(connection, config.service_state_key)
    get_event_log = getattr(service, "get_event_log", None)
    if not callable(get_event_log):
        return None
    event_log = get_event_log()
    if event_log is None or not callable(getattr(event_log, "query_events", None)):
        return None
    return cast("QueueEventLog", event_log)


def _read_last_event_id(connection: Any) -> "str | None":
    headers = getattr(connection, "headers", None)
    if headers is None:
        return None
    raw = headers.get("last-event-id")
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    return cleaned or None


def _resolve_stream_metrics(connection: Any, config: "QueueConfig") -> "StreamMetrics | None":
    if config.observability is None:
        return None
    runtime = _lookup_app_state(connection, config.observability_runtime_state_key)
    if runtime is not None and runtime.enabled:
        return _RuntimeStreamMetrics(cast("QueueObservabilityRuntimeProtocol", runtime))
    return None


def _build_stream_router(
    config: "QueueConfig", stream_config: "EventStreamConfig", *, channels_backend: "ChannelsLike | None" = None
) -> "Router":
    """Build plugin-owned queue-event stream handlers for configured scopes.

    Returns:
        A router containing one handler per recognized configured scope for each
        enabled transport (WebSocket and/or SSE).
    """
    stream_config = stream_config.resolve(config.names)
    authorizer = stream_config.channel_authorizer
    history = stream_config.replay_limit
    configured_channels_backend = (
        channels_backend
        if channels_backend is not None
        else (config.events.channels if config.events is not None and config.events.channels is not False else None)
    )

    async def _authorize(
        connection: Any,
        scope: "QueueEventScope",
        key: str | None,
        *,
        websocket: bool,
        stream_metrics: StreamMetrics | None,
    ) -> None:
        if authorizer is None:
            return
        result = authorizer(connection, scope, key)
        if inspect.isawaitable(result):
            result = await result
        if not result:
            if stream_metrics is not None:
                stream_metrics.on_denial(scope, "authz")
            msg = "Channel authorization denied"
            if websocket:
                raise WebSocketException(detail=msg, code=4003)
            raise PermissionDeniedException(detail=msg)

    async def _relay(socket: "WebSocket", scope: "QueueEventScope", key: str | None, channel: str) -> None:
        stream_metrics = _resolve_stream_metrics(socket, config)
        await _authorize(socket, scope, key, websocket=True, stream_metrics=stream_metrics)
        await _stream_queue_events_ws(
            socket,
            [channel],
            history=history,
            channels_backend=configured_channels_backend,
            heartbeat_interval=stream_config.heartbeat_interval,
            max_stream_duration=stream_config.max_stream_duration,
            stream_metrics=stream_metrics,
            scope=scope,
            config=config,
        )

    async def _sse(connection: Any, scope: "QueueEventScope", key: str | None, channel: str) -> ServerSentEvent:
        stream_metrics = _resolve_stream_metrics(connection, config)
        await _authorize(connection, scope, key, websocket=False, stream_metrics=stream_metrics)
        return _stream_queue_events_sse(
            connection,
            [channel],
            history=history,
            channels_backend=configured_channels_backend,
            heartbeat_interval=stream_config.heartbeat_interval,
            max_stream_duration=stream_config.max_stream_duration,
            retry_ms=stream_config.retry_ms,
            stream_metrics=stream_metrics,
            scope=scope,
            scope_key=key,
            config=config,
        )

    handlers = _collect_stream_handlers(stream_config, ws_relay=_relay, sse_relay=_sse, namespace=config.names)

    return Router(
        path=stream_config.path,
        route_handlers=handlers,
        guards=list(stream_config.guards) if stream_config.guards else None,
        opt=dict(stream_config.opt) if stream_config.opt else None,
        include_in_schema=stream_config.include_in_schema,
    )


def _collect_stream_handlers(
    stream_config: "EventStreamConfig", *, ws_relay: Any, sse_relay: Any, namespace: "QueueNamespace"
) -> "list[Any]":
    handlers: list[Any] = []
    transports: 'tuple[tuple[Literal["websocket", "sse"], Any], ...]' = (("websocket", ws_relay), ("sse", sse_relay))
    for transport, relay in transports:
        if transport not in stream_config.transports:
            continue
        for spec in _STREAM_ROUTE_SPECS:
            _append_stream_handler(
                handlers, stream_config.scopes, spec, transport=transport, relay=relay, namespace=namespace
            )
    return handlers


def _stream_queue_events_sse(
    connection: Any,
    channels: Sequence[str],
    *,
    history: int = 0,
    channels_backend: "ChannelsLike | None" = None,
    heartbeat_interval: float = 25.0,
    max_stream_duration: "float | None" = None,
    retry_ms: "int | None" = None,
    stream_metrics: StreamMetrics | None = None,
    scope: QueueEventScope = "task",
    scope_key: "str | None" = None,
    config: "QueueConfig | None" = None,
) -> "ServerSentEvent":
    """Return a server-sent event stream for queue events."""
    backend = channels_backend or _resolve_channels_backend(connection, config=config)
    if backend is None:
        msg = "A Litestar Channels backend or plugin is required to stream queue events."
        raise RuntimeError(msg)
    return ServerSentEvent(
        _sse_events(
            connection,
            channels,
            history=history,
            channels_backend=backend,
            heartbeat_interval=heartbeat_interval,
            max_stream_duration=max_stream_duration,
            retry_ms=retry_ms,
            stream_metrics=stream_metrics,
            scope=scope,
            scope_key=scope_key,
            config=config,
        )
    )


async def _sse_events(
    connection: Any,
    channels: Sequence[str],
    *,
    history: int,
    channels_backend: "ChannelsLike",
    heartbeat_interval: float,
    max_stream_duration: "float | None" = None,
    retry_ms: "int | None" = None,
    stream_metrics: StreamMetrics | None,
    scope: QueueEventScope,
    scope_key: "str | None" = None,
    config: "QueueConfig | None" = None,
) -> "AsyncIterator[SSEData]":
    last_event_id = _read_last_event_id(connection)
    subscription_history = 0 if last_event_id is not None else history
    event_log = _resolve_event_log(connection, config) if last_event_id is not None and history > 0 else None

    stream_context = _event_stream(channels_backend, channels, history=subscription_history)
    events = await stream_context.__aenter__()
    started_at = time.perf_counter()
    connected = False
    try:
        if stream_metrics is not None:
            stream_metrics.on_connect(scope)
            connected = True
        if retry_ms is not None:
            yield {"retry": retry_ms, "data": None}
        seen_dedup_keys: "OrderedDict[str, None]" = OrderedDict()
        seen_event_ids: "OrderedDict[str, None] | None" = OrderedDict() if last_event_id is not None else None
        if last_event_id is not None and history > 0:
            replayed = await _load_replay_after_id(
                channels_backend,
                channels,
                event_log=event_log,
                scope=scope,
                scope_key=scope_key,
                last_event_id=last_event_id,
                limit=history,
                seen_dedup_keys=seen_dedup_keys,
                seen_event_ids=cast("OrderedDict[str, None]", seen_event_ids),
            )
            for replayed_event in replayed:
                replay_frame = _sse_frame_for_event(
                    replayed_event,
                    seen_dedup_keys,
                    stream_metrics,
                    scope,
                    retry_ms=retry_ms,
                    seen_event_ids=seen_event_ids,
                )
                if replay_frame is not None:
                    yield replay_frame
        async for frame in _sse_event_frames(
            events,
            heartbeat_interval=heartbeat_interval,
            max_stream_duration=max_stream_duration,
            retry_ms=retry_ms,
            stream_metrics=stream_metrics,
            scope=scope,
            seen_dedup_keys=seen_dedup_keys,
            seen_event_ids=seen_event_ids,
        ):
            yield frame
    finally:
        try:
            await stream_context.__aexit__(None, None, None)
        finally:
            if connected and stream_metrics is not None:
                stream_metrics.on_disconnect(scope, time.perf_counter() - started_at)


def _build_replay_query(scope: "QueueEventScope", scope_key: "str | None", limit: "int") -> "QueueEventQuery | None":
    if scope == "global":
        return QueueEventQuery(scope="global", order="desc", limit=limit)
    if scope_key is None:
        return None
    if scope == "task":
        return QueueEventQuery(task_id=scope_key, order="desc", limit=limit)
    if scope == "queue":
        return QueueEventQuery(scope="queue", scope_key=scope_key, order="desc", limit=limit)
    if scope == "worker":
        return QueueEventQuery(scope="worker", order="desc", limit=limit)
    return QueueEventQuery(scope="custom", scope_key=scope_key, order="desc", limit=limit)


def _event_from_log_record(record: "QueueEventLogRecord", *, default_scope: "QueueEventScope") -> "QueueEvent":
    actor = (
        QueueEventActor(type=record.actor_type, id=record.actor_id)
        if record.actor_type is not None or record.actor_id is not None
        else None
    )
    entity = None
    if record.entity is not None and ":" in record.entity:
        entity_type, entity_id = record.entity.split(":", 1)
        entity = QueueEventEntityRef(type=entity_type, id=entity_id)
    scope_value = cast("QueueEventScope", record.scope) if record.scope in _VALID_SCOPES else default_scope
    return QueueEvent(
        id=record.event_id,
        type=record.event_type,
        scope=scope_value,
        scope_key=record.scope_key,
        task_id=record.task_id,
        task_name=record.task_name,
        queue=record.queue,
        worker_id=record.worker_id,
        execution_backend=record.execution_backend,
        execution_profile=record.execution_profile,
        sequence=record.sequence,
        level=record.level,
        message=record.message,
        progress_current=record.progress_current,
        progress_total=record.progress_total,
        progress_percent=record.progress_percent,
        actor=actor,
        entity=entity,
        payload=dict(record.detail),
        occurred_at=record.occurred_at,
    )


async def _load_replay_after_id(
    backend: "ChannelsLike",
    channels: "Sequence[str]",
    *,
    event_log: "QueueEventLog | None",
    scope: "QueueEventScope",
    scope_key: "str | None",
    last_event_id: "str",
    limit: "int",
    seen_dedup_keys: "OrderedDict[str, None]",
    seen_event_ids: "OrderedDict[str, None]",
) -> "tuple[QueueEvent, ...]":
    fetch_limit = limit + 1
    if event_log is not None:
        query = _build_replay_query(scope, scope_key, fetch_limit)
        if query is not None:
            page = await event_log.query_events(query)
            records = list(reversed(page.items))
            if scope == "worker" and scope_key is not None:
                records = [record for record in records if record.worker_id == scope_key]
            match_index = next((idx for idx, record in enumerate(records) if record.event_id == last_event_id), None)
            if match_index is not None:
                for record in records[: match_index + 1]:
                    _track_bounded_key(seen_dedup_keys, record.event_id)
                    _track_bounded_key(seen_event_ids, record.event_id)
                return tuple(
                    _event_from_log_record(record, default_scope=scope)
                    for record in records[match_index + 1 : match_index + 1 + limit]
                )

    history_source = get_channels_history_source(backend)
    if history_source is None:
        _track_bounded_key(seen_event_ids, last_event_id)
        return ()

    replayed: "list[QueueEvent]" = []
    for channel in channels:
        try:
            raw_history = await history_source.get_history(channel, fetch_limit)
        except NotImplementedError:
            _track_bounded_key(seen_event_ids, last_event_id)
            return tuple(replayed)
        decoded = [event for raw in raw_history if (event := _decode_event(raw)) is not None]
        match_index = next((idx for idx, event in enumerate(decoded) if event.id == last_event_id), None)
        if match_index is None:
            _track_bounded_key(seen_event_ids, last_event_id)
            continue
        for event in decoded[: match_index + 1]:
            _record_dedup_key(seen_dedup_keys, event, seen_event_ids=seen_event_ids)
        replayed.extend(decoded[match_index + 1 : match_index + 1 + limit])
    return tuple(replayed)


def _next_sse_wait_timeout(heartbeat_interval: float, deadline: "float | None") -> "tuple[float | None, bool]":
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return (0.0, True)
        if heartbeat_interval > 0:
            return (min(heartbeat_interval, remaining), False)
        return (remaining, False)
    if heartbeat_interval > 0:
        return (heartbeat_interval, False)
    return (None, False)


async def _finish_prefetched_event_task(task: "asyncio.Task[Any]") -> "None":
    if task.done():
        if not task.cancelled():
            task.exception()
        return
    await _run_shielded_cleanup(_cancel_tasks((task,)))


async def _sse_event_frames(
    events: "Any",
    *,
    heartbeat_interval: float,
    max_stream_duration: "float | None" = None,
    retry_ms: "int | None" = None,
    stream_metrics: StreamMetrics | None,
    scope: QueueEventScope,
    seen_dedup_keys: "OrderedDict[str, None] | None" = None,
    seen_event_ids: "OrderedDict[str, None] | None" = None,
) -> "AsyncIterator[SSEData]":
    dedup_keys = seen_dedup_keys if seen_dedup_keys is not None else OrderedDict()
    iterator = events.__aiter__()
    next_event = asyncio.create_task(anext(iterator))
    deadline = (time.monotonic() + max_stream_duration) if max_stream_duration is not None else None
    try:
        while True:
            wait_timeout, expired = _next_sse_wait_timeout(heartbeat_interval, deadline)
            if expired:
                return
            if wait_timeout is None:
                try:
                    raw_event = await next_event
                except StopAsyncIteration:
                    return
            else:
                done, _pending = await asyncio.wait({next_event}, timeout=wait_timeout)
                if not done:
                    if deadline is not None and time.monotonic() >= deadline:
                        return
                    if heartbeat_interval > 0:
                        if stream_metrics is not None:
                            stream_metrics.on_heartbeat(scope)
                        yield {"comment": "ping", "data": None}
                    continue
                try:
                    raw_event = next_event.result()
                except StopAsyncIteration:
                    return
            next_event = asyncio.create_task(anext(iterator))
            event = _decode_event(raw_event)
            if event is None:
                continue
            frame = _sse_frame_for_event(
                event, dedup_keys, stream_metrics, scope, retry_ms=retry_ms, seen_event_ids=seen_event_ids
            )
            if frame is not None:
                yield frame
    finally:
        await _finish_prefetched_event_task(next_event)


def _sse_frame_for_event(
    event: "QueueEvent",
    seen_dedup_keys: "OrderedDict[str, None]",
    stream_metrics: StreamMetrics | None,
    scope: QueueEventScope,
    *,
    retry_ms: "int | None" = None,
    seen_event_ids: "OrderedDict[str, None] | None" = None,
) -> "dict[str, Any] | None":
    if _record_dedup_key(seen_dedup_keys, event, seen_event_ids=seen_event_ids):
        if stream_metrics is not None:
            stream_metrics.on_dedup_drop(scope)
        return None
    if stream_metrics is not None:
        stream_metrics.on_event(scope)
    frame: "dict[str, Any]" = {"id": event.id, "event": event.type, "data": event.to_json().decode("utf-8")}
    if retry_ms is not None:
        frame["retry"] = retry_ms
    return frame


def _append_stream_handler(
    handlers: list[Any],
    scopes: Container[str],
    spec: "_StreamRouteSpec",
    *,
    transport: 'Literal["websocket", "sse"]',
    relay: Any,
    namespace: "QueueNamespace",
) -> None:
    if spec.scope not in scopes:
        return
    param_name = spec.param_name
    is_sse = transport == "sse"
    handler_name = f"{spec.scope}_{'sse' if is_sse else 'stream'}"
    route_name = namespace.registration("event", "sse" if is_sse else "stream", spec.scope)
    path = f"/sse{spec.path_suffix}" if is_sse else spec.path_suffix
    conn_param = "request" if is_sse else "socket"
    conn_type: "Any" = Request if is_sse else WebSocket
    return_type: "Any" = ServerSentEvent if is_sse else None

    async def handler(*args: Any, **kwargs: Any) -> Any:
        connection = args[0] if args else kwargs[conn_param]
        key = kwargs[param_name] if param_name is not None else None
        return await relay(connection, spec.scope, key, _build_scope_channel(spec.scope, key, namespace))

    params = [inspect.Parameter(conn_param, inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=conn_type)]
    annotations: "dict[str, Any]" = {conn_param: conn_type, "return": return_type}
    if param_name is not None:
        path_param_annotation: "Any" = Annotated[str, PathParameter()]
        params.append(
            inspect.Parameter(param_name, inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=path_param_annotation)
        )
        annotations[param_name] = path_param_annotation
    handler.__name__ = handler_name
    handler.__qualname__ = handler_name
    handler.__signature__ = inspect.Signature(params, return_annotation=return_type)  # type: ignore[attr-defined]
    handler.__annotations__ = annotations
    route_decorator = (
        get(path, name=route_name, media_type="text/event-stream") if is_sse else websocket(path, name=route_name)
    )
    content_type = "text/event-stream" if is_sse else "application/json"
    handlers.append(
        asyncapi_message(action="send", payload=QueueEvent, name="QueueEvent", content_type=content_type)(
            route_decorator(handler)
        )
    )
