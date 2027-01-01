import asyncio
import sys
import types
from typing import TYPE_CHECKING, Any, cast

import pytest
from litestar import Litestar
from litestar.channels.backends.memory import MemoryChannelsBackend
from litestar.connection import ASGIConnection
from litestar.exceptions import WebSocketDisconnect, WebSocketException
from litestar.handlers.base import BaseRouteHandler
from litestar.handlers.http_handlers import HTTPRouteHandler
from litestar.handlers.websocket_handlers import WebsocketRouteHandler
from litestar.testing import create_test_client

from litestar_queues import WorkerConfig
from litestar_queues.config import QueueConfig
from litestar_queues.events import EventDeliveryConfig, EventStreamConfig, QueueChannels, QueueEvent, QueueEventsConfig
from litestar_queues.events.streaming import _build_stream_router
from litestar_queues.exceptions import QueueConfigurationError
from tests.helpers._timing import wait_until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable


def test_build_stream_router_registers_all_scopes_by_default() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"), EventStreamConfig()
    )

    assert _stream_paths(router) == {
        "/queues/events/tasks/{task_id:str}",
        "/queues/events/queues/{queue:str}",
        "/queues/events/workers/{worker_id:str}",
        "/queues/events/global",
        "/queues/events/custom/{scope_key:str}",
        "/queues/events/sse/tasks/{task_id:str}",
        "/queues/events/sse/queues/{queue:str}",
        "/queues/events/sse/workers/{worker_id:str}",
        "/queues/events/sse/global",
        "/queues/events/sse/custom/{scope_key:str}",
    }


def test_build_stream_router_without_litestar_asyncapi_is_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "litestar_asyncapi", None)
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"), EventStreamConfig()
    )

    assert len(_stream_paths(router)) == 10


@pytest.mark.parametrize(
    ("path", "expected_handler_type", "expected_content_type"),
    [
        ("/tasks/{task_id:str}", WebsocketRouteHandler, "application/json"),
        ("/queues/{queue:str}", WebsocketRouteHandler, "application/json"),
        ("/workers/{worker_id:str}", WebsocketRouteHandler, "application/json"),
        ("/global", WebsocketRouteHandler, "application/json"),
        ("/custom/{scope_key:str}", WebsocketRouteHandler, "application/json"),
        ("/sse/tasks/{task_id:str}", HTTPRouteHandler, "text/event-stream"),
        ("/sse/queues/{queue:str}", HTTPRouteHandler, "text/event-stream"),
        ("/sse/workers/{worker_id:str}", HTTPRouteHandler, "text/event-stream"),
        ("/sse/global", HTTPRouteHandler, "text/event-stream"),
        ("/sse/custom/{scope_key:str}", HTTPRouteHandler, "text/event-stream"),
    ],
)
def test_build_stream_router_attaches_asyncapi_metadata_to_route_handlers(
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    expected_handler_type: type[BaseRouteHandler],
    expected_content_type: str,
) -> None:
    stub = types.ModuleType("litestar_asyncapi")
    recorded_by_path: dict[str, tuple[type[Any], dict[str, Any]]] = {}

    def _fake_asyncapi_message(**kwargs: Any) -> "Callable[[Any], Any]":
        def _decorator(target: Any) -> Any:
            for route_path in target.paths:
                recorded_by_path[route_path] = (type(target), kwargs)
            return target

        return _decorator

    setattr(stub, "asyncapi_message", _fake_asyncapi_message)
    monkeypatch.setitem(sys.modules, "litestar_asyncapi", stub)

    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"), EventStreamConfig()
    )
    handler = _any_route_handler(router, path)

    assert isinstance(handler, expected_handler_type)
    recorded_type, recorded_kwargs = recorded_by_path[path]
    assert issubclass(recorded_type, expected_handler_type)
    assert recorded_kwargs == {
        "action": "send",
        "payload": QueueEvent,
        "name": "QueueEvent",
        "content_type": expected_content_type,
    }
    assert len(recorded_by_path) == 10


def test_build_stream_router_narrows_to_configured_scopes() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}),
    )

    assert _stream_paths(router) == {"/queues/events/tasks/{task_id:str}", "/queues/events/sse/tasks/{task_id:str}"}


def test_build_stream_router_websocket_only_registers_no_sse_routes() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}, transports={"websocket"}),
    )

    assert _stream_paths(router) == {"/queues/events/tasks/{task_id:str}"}


def test_build_stream_router_sse_only_registers_no_websocket_routes() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}, transports={"sse"}),
    )

    assert _stream_paths(router) == {"/queues/events/sse/tasks/{task_id:str}"}


def test_build_stream_router_names_handlers_from_namespace() -> None:
    router = _build_stream_router(
        QueueConfig(namespace="myapp", worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}),
    )

    assert _stream_handler_name(router, "/tasks/{task_id:str}") == "myapp_event_stream_task"
    assert _stream_handler_name(router, "/sse/tasks/{task_id:str}") == "myapp_event_sse_task"
    assert _stream_paths(router) == {"/myapp/events/tasks/{task_id:str}", "/myapp/events/sse/tasks/{task_id:str}"}


def test_build_stream_router_preserves_explicit_path_with_custom_namespace() -> None:
    router = _build_stream_router(
        QueueConfig(namespace="myapp", worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(path="/events", scopes={"task"}),
    )

    assert _stream_paths(router) == {"/events/tasks/{task_id:str}", "/events/sse/tasks/{task_id:str}"}


def test_stream_config_with_both_transports_disabled_raises_at_app_init() -> None:
    from litestar_queues.exceptions import QueueConfigurationError

    with pytest.raises(QueueConfigurationError, match="transports"):
        EventStreamConfig(transports=set())


def test_stream_config_rejects_unrecognized_scopes() -> None:
    with pytest.raises(QueueConfigurationError, match="scopes"):
        EventStreamConfig(scopes=cast("Any", {"task", "unknown"}))


def test_stream_router_applies_guards_and_denies_before_accept() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(guards=[_deny_guard], scopes={"task"}),
    )

    assert list(router.guards) == [_deny_guard]
    with (
        create_test_client(route_handlers=[router], openapi_config=None) as client,
        pytest.raises((WebSocketDisconnect, ExceptionGroup)) as exc_info,
        client.websocket_connect("/queues/events/tasks/abc"),
    ):
        pass

    assert _unwrap_ws_disconnect(exc_info.value).code == 4001


@pytest.mark.anyio
async def test_task_stream_relays_from_channels_backend() -> None:
    channels = MemoryChannelsBackend(history=0)
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
    )
    router = _build_stream_router(config, EventStreamConfig(scopes={"task"}))
    handler = _stream_handler(router, "/tasks/{task_id:str}")
    socket = _RecordingSocket()
    event = QueueEvent(type="task.progress", scope="task", task_id="task-1", message="working")

    async def publish() -> None:
        await socket.accepted.wait()
        channel = QueueChannels.task("task-1")
        await wait_until(
            lambda: channel in channels._channels, message=f"stream handler did not subscribe to {channel!r}"
        )
        await channels.publish(event.to_json(), [channel])

    await channels.on_startup()
    try:
        await asyncio.gather(handler.fn(socket, task_id="task-1"), publish())
    finally:
        await channels.on_shutdown()

    assert socket.accepted.is_set()
    assert socket.sent_json == [event.to_dict()]


@pytest.mark.anyio
async def test_task_stream_prefers_configured_channels_backend_to_connection_plugin() -> None:
    configured_channels = MemoryChannelsBackend(history=0)
    connection_channels = MemoryChannelsBackend(history=0)
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=configured_channels, delivery=EventDeliveryConfig()),
    )
    router = _build_stream_router(config, EventStreamConfig(scopes={"task"}))
    handler = _stream_handler(router, "/tasks/{task_id:str}")
    socket = _RecordingSocket(channels_plugin=connection_channels)
    event = QueueEvent(type="task.progress", scope="task", task_id="task-1", message="working")

    async def publish() -> None:
        await socket.accepted.wait()
        channel = QueueChannels.task("task-1")
        await wait_until(
            lambda: channel in configured_channels._channels, message=f"stream handler did not subscribe to {channel!r}"
        )
        await configured_channels.publish(event.to_json(), [channel])

    await configured_channels.on_startup()
    await connection_channels.on_startup()
    try:
        await asyncio.wait_for(asyncio.gather(handler.fn(socket, task_id="task-1"), publish()), timeout=1)
    finally:
        await connection_channels.on_shutdown()
        await configured_channels.on_shutdown()

    assert socket.sent_json == [event.to_dict()]


def test_stream_resolves_namespaced_event_channels_state_key() -> None:
    from types import SimpleNamespace

    from litestar_queues.events.streaming import _resolve_channels_backend

    backend = MemoryChannelsBackend(history=0)
    config = QueueConfig(namespace="billing", worker=WorkerConfig(placement="external"), queue_backend="memory")
    connection = SimpleNamespace(app=SimpleNamespace(state={config.event_channels_state_key: backend}), scope={})

    assert _resolve_channels_backend(connection, config=config) is backend


def test_stream_sse_raises_before_opening_response_when_backend_missing() -> None:
    from types import SimpleNamespace

    from litestar_queues.events.streaming import _stream_queue_events_sse

    connection = SimpleNamespace(app=SimpleNamespace(state={}), scope={})
    with pytest.raises(RuntimeError, match="Channels backend or plugin"):
        _stream_queue_events_sse(connection, [QueueChannels.task("task-1")], channels_backend=None)


@pytest.mark.anyio
async def test_sse_event_frames_skips_heartbeat_when_disabled_with_max_stream_duration() -> None:
    from collections import OrderedDict

    from litestar_queues.events.streaming import _sse_event_frames

    async def never_yield() -> "AsyncIterator[bytes]":
        await asyncio.sleep(60)
        yield b""

    frames = [
        frame
        async for frame in _sse_event_frames(
            never_yield(),
            heartbeat_interval=0.0,
            max_stream_duration=0.05,
            retry_ms=None,
            stream_metrics=None,
            scope="task",
            seen_dedup_keys=OrderedDict(),
        )
    ]

    assert frames == []


@pytest.mark.anyio
async def test_run_shielded_cleanup_does_not_busy_loop_under_anyio_cancellation(
    monkeypatch: "pytest.MonkeyPatch",
) -> None:
    import anyio

    from litestar_queues.events import streaming

    wait_calls = 0
    real_wait = asyncio.wait

    async def counting_wait(*args: "Any", **kwargs: "Any") -> "Any":
        nonlocal wait_calls
        wait_calls += 1
        return await real_wait(*args, **kwargs)

    monkeypatch.setattr(asyncio, "wait", counting_wait)
    cleanup_finished = False

    async def slow_cleanup() -> "None":
        nonlocal cleanup_finished
        await asyncio.sleep(0.08)
        cleanup_finished = True

    async def child() -> "None":
        try:
            await anyio.sleep(10)
        finally:
            await streaming._run_shielded_cleanup(slow_cleanup())

    async with anyio.create_task_group() as task_group:
        task_group.start_soon(child)
        await anyio.sleep(0.02)
        task_group.cancel_scope.cancel()

    assert cleanup_finished is True
    assert wait_calls == 1


@pytest.mark.anyio
async def test_run_shielded_cleanup_handles_native_cancel_timeout_errors_and_self_cancel() -> None:
    from litestar_queues.events import streaming

    cleanup_finished = False

    async def slow_cleanup() -> "None":
        nonlocal cleanup_finished
        await asyncio.sleep(0.05)
        cleanup_finished = True

    async def native_child() -> "None":
        try:
            await asyncio.sleep(10)
        finally:
            await streaming._run_shielded_cleanup(slow_cleanup())

    runner = asyncio.create_task(native_child())
    await asyncio.sleep(0.01)
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner
    assert cleanup_finished is True

    hung_cancelled = False

    async def hung_cleanup() -> "None":
        nonlocal hung_cancelled
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            hung_cancelled = True
            raise

    await streaming._run_shielded_cleanup(hung_cleanup(), timeout=0.04)
    assert hung_cancelled is True

    async def failing_cleanup() -> "None":
        msg = "cleanup boom"
        raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="cleanup boom"):
        await streaming._run_shielded_cleanup(failing_cleanup())

    async def self_cancelling_cleanup() -> "None":
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        await asyncio.sleep(0)

    await streaming._run_shielded_cleanup(self_cancelling_cleanup())


@pytest.mark.anyio
async def test_global_scope_stream_handler_relays_events() -> None:
    channels = MemoryChannelsBackend(history=0)
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
    )
    router = _build_stream_router(config, EventStreamConfig(scopes={"global"}))
    handler = _stream_handler(router, "/global")
    socket = _RecordingSocket()
    event = QueueEvent(type="task.completed", scope="global", task_name="tasks.global")

    async def publish() -> None:
        await socket.accepted.wait()
        channel = QueueChannels.global_channel()
        await wait_until(
            lambda: channel in channels._channels, message=f"stream handler did not subscribe to {channel!r}"
        )
        await channels.publish(event.to_json(), [channel])

    await channels.on_startup()
    try:
        await asyncio.wait_for(asyncio.gather(handler.fn(socket), publish()), timeout=1.0)
    finally:
        await channels.on_shutdown()

    assert socket.sent_json == [event.to_dict()]


def _unwrap_ws_disconnect(exc: BaseException) -> WebSocketDisconnect:
    if isinstance(exc, WebSocketDisconnect):
        return exc
    if isinstance(exc, ExceptionGroup):
        for nested in exc.exceptions:
            if isinstance(nested, WebSocketDisconnect):
                return nested
    msg = f"Expected WebSocketDisconnect, got {exc!r}"
    raise AssertionError(msg)


def _stream_paths(router: Any) -> "set[str]":
    app = Litestar(route_handlers=[router], openapi_config=None)
    return {route.path for route in app.routes}


def _stream_handler(router: Any, path: str) -> "WebsocketRouteHandler":
    app = Litestar(route_handlers=[router], openapi_config=None)
    full_path = f"{router.path.rstrip('/')}{path}"
    for route in app.routes:
        handler = getattr(route, "route_handler", None)
        if handler is not None and (path in handler.paths or full_path in handler.paths):
            return cast("WebsocketRouteHandler", handler)
    msg = f"No stream handler registered for {path!r}."
    raise AssertionError(msg)


def _any_route_handler(router: Any, path: str) -> BaseRouteHandler:
    app = Litestar(route_handlers=[router], openapi_config=None)
    full_path = f"{router.path.rstrip('/')}{path}"
    for route in app.routes:
        handlers = getattr(route, "route_handlers", None)
        if handlers is None:
            handler = getattr(route, "route_handler", None)
            handlers = () if handler is None else (handler,)
        for handler in handlers:
            if getattr(handler, "http_methods", None) == {"OPTIONS"}:
                continue
            if path in handler.paths or full_path in handler.paths:
                return cast("BaseRouteHandler", handler)
    msg = f"No stream handler registered for {path!r}."
    raise AssertionError(msg)


def _stream_handler_name(router: Any, path: str) -> "str | None":
    return _any_route_handler(router, path).name


def _deny_guard(connection: ASGIConnection, route_handler: BaseRouteHandler) -> None:
    raise WebSocketException(detail="denied", code=4001)


class _RecordingSocket:
    def __init__(self, channels_plugin: object | None = None) -> None:
        self.accepted = asyncio.Event()
        self.sent_json: "list[dict[str, object]]" = []
        self.channels_plugin = channels_plugin

    async def accept(self) -> None:
        self.accepted.set()

    async def send_json(self, data: "dict[str, object]") -> None:
        self.sent_json.append(data)
        msg = "stop after first event"
        raise RuntimeError(msg)

    async def receive(self) -> "dict[str, object]":
        await asyncio.Event().wait()
        return {"type": "websocket.disconnect"}
