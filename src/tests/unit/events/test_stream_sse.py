import asyncio
import json
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal

import pytest
from litestar import Litestar
from litestar.channels import ChannelsPlugin
from litestar.channels.backends.memory import MemoryChannelsBackend
from litestar.connection import ASGIConnection
from litestar.exceptions import PermissionDeniedException
from litestar.handlers.base import BaseRouteHandler
from litestar.response import ServerSentEvent
from litestar.routes import HTTPRoute
from litestar.testing import create_test_client

from litestar_queues import WorkerConfig
from litestar_queues.backends.memory.event_log import InMemoryQueueEventLog
from litestar_queues.config import QueueConfig
from litestar_queues.events import (
    EventDeliveryConfig,
    EventHistoryConfig,
    EventStreamConfig,
    QueueChannels,
    QueueEvent,
    QueueEventsConfig,
)
from litestar_queues.events.streaming import _build_replay_query, _build_stream_router, _sse_events

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from litestar.handlers.http_handlers import HTTPRouteHandler

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    ("scope", "path"),
    [
        ("task", "/sse/tasks/{task_id:str}"),
        ("queue", "/sse/queues/{queue:str}"),
        ("worker", "/sse/workers/{worker_id:str}"),
        ("global", "/sse/global"),
        ("custom", "/sse/custom/{scope_key:str}"),
    ],
)
async def test_sse_handlers_annotate_server_sent_event_return_type(
    scope: Literal["task", "queue", "worker", "global", "custom"], path: str
) -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={scope}, transports={"sse"}),
    )

    handler = _sse_handler(router, path)

    assert handler.parsed_fn_signature.return_type.is_subclass_of(ServerSentEvent) is True
    assert handler.media_type == "text/event-stream"


async def test_sse_endpoint_registered_for_scopes() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}),
    )

    assert _stream_paths(router) == {"/queues/events/tasks/{task_id:str}", "/queues/events/sse/tasks/{task_id:str}"}


async def test_sse_disabled_registers_no_sse_routes() -> None:
    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}, transports={"websocket"}),
    )

    assert _stream_paths(router) == {"/queues/events/tasks/{task_id:str}"}


async def test_sse_client_receives_event_frames() -> None:
    event = QueueEvent(type="task.progress", scope="task", task_id="task-1", message="working")
    channels = _FakeChannelsPlugin([event.to_json()])
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0),
    )

    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(_Connection(), task_id="task-1")
    frames = await _response_frames(response)

    assert channels.subscribed_channels == [QueueChannels.task("task-1")]
    assert b"event: task.progress" in frames[0]
    data = _frame_data(frames[0])
    assert json.loads(data) == event.to_dict()


async def test_sse_authorizer_denies_before_subscribe() -> None:
    channels = _FakeChannelsPlugin([])
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, channel_authorizer=lambda *_: False),
    )

    with pytest.raises(PermissionDeniedException):
        await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(_Connection(), task_id="task-1")

    assert channels.subscribed_channels is None


async def test_sse_task_route_serves_event_stream_content_type() -> None:
    event = QueueEvent(type="task.progress", scope="task", task_id="task-1", message="working")
    channels = _FakeChannelsPlugin([event.to_json()])
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0),
    )

    with create_test_client(route_handlers=[router], openapi_config=None) as client:
        response = client.get("/queues/events/sse/tasks/task-1")

    assert response.headers["content-type"].startswith("text/event-stream")


async def test_sse_custom_route_serves_event_stream_content_type() -> None:
    event = QueueEvent(type="task.progress", scope="custom", message="working")
    channels = _FakeChannelsPlugin([event.to_json()])
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"custom"}, heartbeat_interval=0),
    )

    with create_test_client(route_handlers=[router], openapi_config=None) as client:
        response = client.get("/queues/events/sse/custom/key-1")

    assert response.headers["content-type"].startswith("text/event-stream")


async def test_sse_guard_denies_before_authorizer() -> None:
    calls: list[object] = []

    def authorize(*args: object) -> bool:
        calls.append(args)
        return True

    router = _build_stream_router(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        EventStreamConfig(scopes={"task"}, guards=[_deny_guard], channel_authorizer=authorize),
    )

    with create_test_client(route_handlers=[router], openapi_config=None) as client:
        response = client.get("/queues/events/sse/tasks/task-1")

    assert response.status_code == 403
    assert calls == []


async def test_sse_keepalive_comment_and_dedup() -> None:
    first = QueueEvent(type="task.progress", scope="task", id="evt-1", task_id="task-1", event_key="same")
    duplicate = QueueEvent(type="task.progress", scope="task", id="evt-2", task_id="task-1", event_key="same")
    second = QueueEvent(type="task.log", scope="task", id="evt-3", task_id="task-1")
    channels = _FakeChannelsPlugin([first.to_json(), duplicate.to_json(), second.to_json()], delay_between_events=0.03)
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0.005),
    )

    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(_Connection(), task_id="task-1")
    frames = await _response_frames(response)

    data_frames = [frame for frame in frames if frame.startswith(b"event:") or b"\nevent:" in frame]
    comment_frames = [frame for frame in frames if frame.startswith(b":")]
    assert [json.loads(_frame_data(frame))["id"] for frame in data_frames] == ["evt-1", "evt-3"]
    assert comment_frames


async def test_sse_emits_id_and_retry_hint_and_rolls_over_at_max_stream_duration() -> None:
    event = QueueEvent(type="task.progress", scope="task", id="evt-42", task_id="task-1", message="step")

    class _HangingChannelsPlugin:
        def __init__(self) -> None:
            self.closed = False

        @asynccontextmanager
        async def start_subscription(
            self, channels: "Sequence[str]", history: int | None = None
        ) -> "AsyncIterator[Any]":
            class _Sub:
                async def iter_events(self) -> "AsyncIterator[bytes]":
                    yield event.to_json()
                    await asyncio.Future()

            try:
                yield _Sub()
            finally:
                await asyncio.sleep(0.01)
                self.closed = True

    channels = _HangingChannelsPlugin()
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0, max_stream_duration=0.03, retry_ms=2500),
    )

    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(_Connection(), task_id="task-1")
    frames = await _response_frames(response)

    assert channels.closed is True
    joined = b"".join(frames).decode("utf-8")
    assert "retry: 2500" in joined
    assert "id: evt-42" in joined
    assert "event: task.progress" in joined


async def test_sse_shields_subscription_cleanup_under_anyio_cancel_scope() -> None:
    import anyio

    entered = asyncio.Event()
    cleaned_up = False

    class _SlowExitChannelsPlugin:
        @asynccontextmanager
        async def start_subscription(
            self, channels: "Sequence[str]", history: int | None = None
        ) -> "AsyncIterator[Any]":
            nonlocal cleaned_up

            class _Sub:
                async def iter_events(self) -> "AsyncIterator[bytes]":
                    entered.set()
                    await asyncio.Future()
                    if not entered.is_set():
                        yield b""

            try:
                yield _Sub()
            finally:
                await anyio.sleep(0.01)
                cleaned_up = True

    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=_SlowExitChannelsPlugin(), delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0),
    )
    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(_Connection(), task_id="task-1")

    async with anyio.create_task_group() as tg:

        async def _consume() -> None:
            with anyio.CancelScope() as scope:

                async def _cancel_when_entered() -> None:
                    await entered.wait()
                    scope.cancel()

                tg.start_soon(_cancel_when_entered)
                async for _chunk in response.iterator:
                    pass

        tg.start_soon(_consume)

    assert cleaned_up is True


class _FakeSubscriber:
    def __init__(self, events: "Sequence[bytes]", *, delay_between_events: float = 0.0) -> None:
        self._events = events
        self._delay_between_events = delay_between_events

    async def iter_events(self) -> "AsyncIterator[bytes]":
        for index, event in enumerate(self._events):
            if index:
                await asyncio.sleep(self._delay_between_events)
            yield event


class _FakeChannelsPlugin:
    def __init__(self, events: "Sequence[bytes]", *, delay_between_events: float = 0.0) -> None:
        self._events = events
        self._delay_between_events = delay_between_events
        self.subscribed_channels: "list[str] | None" = None
        self.last_history: "int | None" = None

    @asynccontextmanager
    async def start_subscription(
        self, channels: "Sequence[str]", history: int | None = None
    ) -> "AsyncIterator[_FakeSubscriber]":
        self.subscribed_channels = list(channels)
        self.last_history = history
        yield _FakeSubscriber(self._events, delay_between_events=self._delay_between_events)


class _Connection:
    def __init__(self, headers: "dict[str, str] | None" = None, state: "dict[str, object] | None" = None) -> None:
        self.headers = headers or {}
        self.app = type("_App", (), {"state": state or {}})()


class _RecordingStreamMetrics:
    def __init__(self) -> None:
        self.events: "list[tuple[str, tuple[object, ...]]]" = []

    def on_connect(self, scope: str) -> None:
        self.events.append(("connect", (scope,)))

    def on_event(self, scope: str) -> None:
        self.events.append(("event", (scope,)))

    def on_heartbeat(self, scope: str) -> None:
        self.events.append(("heartbeat", (scope,)))

    def on_dedup_drop(self, scope: str) -> None:
        self.events.append(("dedup_drop", (scope,)))

    def on_denial(self, scope: str, reason: str) -> None:
        self.events.append(("denial", (scope, reason)))

    def on_disconnect(self, scope: str, duration_seconds: float) -> None:
        self.events.append(("disconnect", (scope,)))


async def test_sse_aenter_failure_does_not_leak_active_gauge() -> None:
    class _FailingEnterChannels:
        @asynccontextmanager
        async def start_subscription(
            self, channels: "Sequence[str]", history: int | None = None
        ) -> "AsyncIterator[Any]":
            del channels, history
            msg = "subscribe failed"
            raise RuntimeError(msg)
            yield  # type: ignore[unreachable]

    metrics = _RecordingStreamMetrics()
    with pytest.raises(RuntimeError, match="subscribe failed"):
        async for _chunk in _sse_events(
            _Connection(),
            [QueueChannels.task("task-1")],
            history=0,
            channels_backend=_FailingEnterChannels(),
            heartbeat_interval=0,
            stream_metrics=metrics,
            scope="task",
        ):
            pass

    assert metrics.events == []


async def test_sse_aexit_failure_still_records_disconnect() -> None:
    class _FailingExitChannels:
        @asynccontextmanager
        async def start_subscription(
            self, channels: "Sequence[str]", history: int | None = None
        ) -> "AsyncIterator[Any]":
            del channels, history
            yield _FakeSubscriber([])
            msg = "unsubscribe failed"
            raise RuntimeError(msg)

    metrics = _RecordingStreamMetrics()
    with pytest.raises(RuntimeError, match="unsubscribe failed"):
        async for _chunk in _sse_events(
            _Connection(),
            [QueueChannels.task("task-1")],
            history=0,
            channels_backend=_FailingExitChannels(),
            heartbeat_interval=0,
            stream_metrics=metrics,
            scope="task",
        ):
            pass

    assert metrics.events == [("connect", ("task",)), ("disconnect", ("task",))]


async def test_sse_last_event_id_replays_from_event_log_and_deduplicates_live_overlap() -> None:
    event_log = InMemoryQueueEventLog(EventHistoryConfig())
    first = QueueEvent(type="task.log", scope="task", id="evt-1", task_id="task-1", sequence=1, message="one")
    second = QueueEvent(type="task.log", scope="task", id="evt-2", task_id="task-1", sequence=2, message="two")
    third = QueueEvent(
        type="task.log", scope="task", id="evt-3", task_id="task-1", sequence=3, message="three", event_key="k-3"
    )
    await event_log.publish_event(first)
    await event_log.publish_event(second)
    await event_log.publish_event(third)

    channels = _FakeChannelsPlugin([second.to_json(), third.to_json()])
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
    )
    service = type("_Service", (), {"get_event_log": lambda _self: event_log})()
    router = _build_stream_router(config, EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=10))
    connection = _Connection(headers={"last-event-id": " evt-1 "}, state={config.service_state_key: service})

    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(connection, task_id="task-1")
    frames = await _response_frames(response)

    data_frames = [frame for frame in frames if b"\nevent:" in frame or frame.startswith(b"event:")]
    assert [json.loads(_frame_data(frame))["id"] for frame in data_frames] == ["evt-2", "evt-3"]
    assert channels.last_history == 0


async def test_sse_last_event_id_replays_from_channels_history_and_skips_unknown_without_stalling() -> None:
    first = QueueEvent(type="task.log", scope="task", id="evt-1", task_id="task-1", message="one")
    second = QueueEvent(type="task.log", scope="task", id="evt-2", task_id="task-1", message="two")
    live = QueueEvent(type="task.log", scope="task", id="evt-3", task_id="task-1", message="three")
    channel = QueueChannels.task("task-1")

    class _HistoryChannelsPlugin(_FakeChannelsPlugin):
        def __init__(self, events: "Sequence[bytes]", history_items: "Sequence[bytes]") -> None:
            super().__init__(events)
            self._history_items = list(history_items)

        async def get_history(self, requested_channel: str, limit: int | None = None) -> "list[bytes]":
            assert requested_channel == channel
            return self._history_items[-limit:] if limit else self._history_items

    channels = _HistoryChannelsPlugin([second.to_json(), live.to_json()], [first.to_json(), second.to_json()])
    router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=10),
    )

    response = await _sse_handler(router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "evt-1"}), task_id="task-1"
    )
    frames = await _response_frames(response)
    assert [json.loads(_frame_data(frame))["id"] for frame in frames] == ["evt-2", "evt-3"]

    unknown_channels = _HistoryChannelsPlugin([live.to_json()], [first.to_json(), second.to_json()])
    unknown_router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=unknown_channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=10),
    )
    unknown_response = await _sse_handler(unknown_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "missing-id"}), task_id="task-1"
    )
    unknown_frames = await _response_frames(unknown_response)
    assert [json.loads(_frame_data(frame))["id"] for frame in unknown_frames] == ["evt-3"]

    no_history_channels = _FakeChannelsPlugin([live.to_json()])
    no_history_router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=no_history_channels, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=10),
    )
    no_history_response = await _sse_handler(no_history_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "missing-id"}), task_id="task-1"
    )
    no_history_frames = await _response_frames(no_history_response)
    assert [json.loads(_frame_data(frame))["id"] for frame in no_history_frames] == ["evt-3"]

    plugin = ChannelsPlugin(backend=MemoryChannelsBackend(history=5), channels=[channel])
    async with plugin:
        plugin.publish(first.to_json(), [channel])
        plugin.publish(second.to_json(), [channel])
        plugin_router = _build_stream_router(
            QueueConfig(
                worker=WorkerConfig(placement="external"),
                queue_backend="memory",
                events=QueueEventsConfig(channels=plugin, delivery=EventDeliveryConfig()),
            ),
            EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=1, max_stream_duration=0.05),
        )
        plugin_response = await _sse_handler(plugin_router, "/sse/tasks/{task_id:str}").fn(
            _Connection(headers={"last-event-id": "evt-1"}), task_id="task-1"
        )
        plugin_frames = await _response_frames(plugin_response)
    plugin_data_frames = [frame for frame in plugin_frames if b"\nevent:" in frame or frame.startswith(b"event:")]
    assert [json.loads(_frame_data(frame))["id"] for frame in plugin_data_frames] == ["evt-2"]


async def test_sse_replay_handles_not_implemented_and_limit_plus_one() -> None:
    first = QueueEvent(type="task.log", scope="task", id="evt-1", task_id="task-1", sequence=1, message="one")
    second = QueueEvent(type="task.log", scope="task", id="evt-2", task_id="task-1", sequence=2, message="two")
    third = QueueEvent(type="task.log", scope="task", id="evt-3", task_id="task-1", sequence=3, message="three")
    live = QueueEvent(type="task.log", scope="task", id="evt-4", task_id="task-1", message="four")

    class _NoHistoryErrorPlugin(_FakeChannelsPlugin):
        async def get_history(self, requested_channel: str, limit: int | None = None) -> "list[bytes]":
            del requested_channel, limit
            raise NotImplementedError

    no_history = _NoHistoryErrorPlugin([live.to_json()])
    no_history_router = _build_stream_router(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=no_history, delivery=EventDeliveryConfig()),
        ),
        EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=2),
    )
    response = await _sse_handler(no_history_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "evt-1"}), task_id="task-1"
    )
    frames = await _response_frames(response)
    assert [json.loads(_frame_data(frame))["id"] for frame in frames] == ["evt-4"]

    event_log = InMemoryQueueEventLog(EventHistoryConfig())
    await event_log.publish_event(first)
    await event_log.publish_event(second)
    service = type("_Service", (), {"get_event_log": lambda _self: event_log})()
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=_FakeChannelsPlugin([]), delivery=EventDeliveryConfig()),
    )
    log_router = _build_stream_router(config, EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=1))
    log_response = await _sse_handler(log_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "evt-1"}, state={config.service_state_key: service}), task_id="task-1"
    )
    log_frames = await _response_frames(log_response)
    assert [json.loads(_frame_data(frame))["id"] for frame in log_frames] == ["evt-2"]

    class _FallbackHistoryPlugin(_FakeChannelsPlugin):
        async def get_history(self, requested_channel: str, limit: int | None = None) -> "list[bytes]":
            del requested_channel, limit
            return [first.to_json(), second.to_json(), third.to_json()]

    fallback_config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=_FallbackHistoryPlugin([]), delivery=EventDeliveryConfig()),
    )
    fallback_router = _build_stream_router(
        fallback_config, EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=1)
    )
    fallback_response = await _sse_handler(fallback_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "missing-in-log"}, state={fallback_config.service_state_key: service}),
        task_id="task-1",
    )
    assert await _response_frames(fallback_response) == []

    miss_log_config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        events=QueueEventsConfig(channels=_FallbackHistoryPlugin([]), delivery=EventDeliveryConfig()),
    )
    empty_log = InMemoryQueueEventLog(EventHistoryConfig())
    empty_service = type("_Service", (), {"get_event_log": lambda _self: empty_log})()
    miss_log_router = _build_stream_router(
        miss_log_config, EventStreamConfig(scopes={"task"}, heartbeat_interval=0, replay_limit=1)
    )
    miss_log_response = await _sse_handler(miss_log_router, "/sse/tasks/{task_id:str}").fn(
        _Connection(headers={"last-event-id": "evt-1"}, state={miss_log_config.service_state_key: empty_service}),
        task_id="task-1",
    )
    miss_log_frames = await _response_frames(miss_log_response)
    assert [json.loads(_frame_data(frame))["id"] for frame in miss_log_frames] == ["evt-2"]

    assert _build_replay_query("global", None, 5) is not None


@pytest.mark.parametrize("scope", ["task", "queue", "worker", "custom"])
def test_build_replay_query_returns_none_when_keyed_scope_lacks_key(
    scope: Literal["task", "queue", "worker", "custom"],
) -> None:
    assert _build_replay_query(scope, None, 5) is None


async def test_sse_on_connect_failure_exits_stream_context_without_disconnect_metric() -> None:
    exited = False

    class _TrackingChannels:
        @asynccontextmanager
        async def start_subscription(
            self, channels: "Sequence[str]", history: int | None = None
        ) -> "AsyncIterator[_FakeSubscriber]":
            del channels, history
            try:
                yield _FakeSubscriber([])
            finally:
                nonlocal exited
                exited = True

    class _FailingConnectMetrics(_RecordingStreamMetrics):
        def on_connect(self, scope: str) -> None:
            del scope
            msg = "connect metric failed"
            raise RuntimeError(msg)

    metrics = _FailingConnectMetrics()
    with pytest.raises(RuntimeError, match="connect metric failed"):
        async for _chunk in _sse_events(
            _Connection(),
            [QueueChannels.task("task-1")],
            history=0,
            channels_backend=_TrackingChannels(),
            heartbeat_interval=0,
            stream_metrics=metrics,
            scope="task",
        ):
            pass

    assert exited is True
    assert metrics.events == []


def _stream_paths(router: Any) -> "set[str]":
    app = Litestar(route_handlers=[router], openapi_config=None)
    return {route.path for route in app.routes if route.path.startswith("/queues/events")}


def _sse_handler(router: Any, path: str) -> "HTTPRouteHandler":
    app = Litestar(route_handlers=[router], openapi_config=None)
    for route in app.routes:
        if isinstance(route, HTTPRoute) and route.path.endswith(path):
            for handler in route.route_handlers:
                if "GET" in handler.http_methods:
                    return handler
    msg = f"No SSE handler registered for {path!r}."
    raise AssertionError(msg)


async def _response_frames(response: Any) -> "list[bytes]":
    return [chunk async for chunk in response.iterator]


def _frame_data(frame: bytes) -> str:
    lines = frame.decode().splitlines()
    return "\n".join(line.removeprefix("data: ") for line in lines if line.startswith("data: "))


def _deny_guard(connection: ASGIConnection, route_handler: BaseRouteHandler) -> None:
    msg = "denied"
    raise PermissionDeniedException(detail=msg)
