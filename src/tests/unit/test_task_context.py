from typing import cast

import pytest

from litestar_queues import JobCancelledError, QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.events import (
    EventBufferConfig,
    EventDeliveryConfig,
    InMemoryQueueEventSink,
    QueueEventPublisher,
    QueueEventsConfig,
    TaskBeatSink,
    TaskExecutionContext,
    beat,
    bind_beat_sink,
    bind_task_context,
    get_current_task_context,
    publish_task_event,
    publish_task_log,
    publish_task_progress,
    require_current_task_context,
)
from litestar_queues.events.context import _cancel_task_context

pytestmark = pytest.mark.anyio


def test_current_task_context_helpers_outside_task() -> "None":
    assert get_current_task_context() is None
    with pytest.raises(RuntimeError, match="No queue task execution context"):
        require_current_task_context()


async def test_task_context_cooperative_cancellation_helpers() -> "None":
    context = _build_context()

    assert context.is_cancelled is False
    from litestar_queues.events.context import _cancel_task_context

    with bind_task_context(context):
        _cancel_task_context(context.task_id)
        await context.wait_cancelled()
        with pytest.raises(JobCancelledError):
            context.raise_if_cancelled()
        assert context.is_cancelled is True


async def test_task_context_is_bound_and_helpers_publish_task_events() -> "None":
    sink = InMemoryQueueEventSink()
    captured_context: "TaskExecutionContext | None" = None

    @task("tasks.with_context")
    async def with_context(*, _task_context: "TaskExecutionContext") -> "str":
        nonlocal captured_context
        captured_context = _task_context
        assert get_current_task_context() is _task_context
        await _task_context.progress(current=None, total=10, message="extracting", payload={"workspace_id": None})
        await publish_task_log("loaded page", level="debug", payload={"page": 1})
        await publish_task_event("task.custom", message="custom", payload={"value": "ok"})
        return "ok"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="immediate",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        )
    ) as service:
        result = await service.enqueue(with_context)
        await result.refresh()

    assert result.status == "completed"
    assert captured_context is not None
    assert captured_context.task_id == str(result.id)
    assert captured_context.task_name == "tasks.with_context"
    assert captured_context.queue == "default"
    assert get_current_task_context() is None

    event_types = [event.type for event in sink.events]
    assert event_types == ["task.started", "task.progress", "task.log", "task.custom", "task.completed"]
    progress = sink.events[1]
    assert progress.progress_current is None
    assert progress.progress_total == 10
    assert progress.message == "extracting"
    assert progress.payload["workspace_id"] is None
    assert all(event.task_id == str(result.id) for event in sink.events)


async def test_task_context_keyword_is_not_injected_when_callable_does_not_accept_it() -> "None":
    sink = InMemoryQueueEventSink()
    received_kwargs: "dict[str, object] | None" = None

    @task("tasks.plain")
    async def plain() -> "dict[str, object]":
        nonlocal received_kwargs
        received_kwargs = {}
        await publish_task_progress(percent=50)
        return received_kwargs

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="immediate",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        )
    ) as service:
        result = await service.enqueue(plain)
        await result.refresh()

    assert result.status == "completed"
    assert received_kwargs == {}
    assert "task.progress" in [event.type for event in sink.events]


async def test_context_progress_immediate_flushes_prior() -> "None":
    sink = InMemoryQueueEventSink()
    publisher = QueueEventPublisher(sink, buffer_config=EventBufferConfig(batch_size=10))
    context = _build_context(event_publisher=publisher)

    await context.log("buffered")

    assert sink.events == []

    await context.progress(current=1, total=2, immediate=True)

    assert [event.type for event in sink.events] == ["task.log", "task.progress"]
    assert [event.message for event in sink.events] == ["buffered", None]


async def test_module_helper_immediate_flushes_prior() -> "None":
    sink = InMemoryQueueEventSink()
    publisher = QueueEventPublisher(sink, buffer_config=EventBufferConfig(batch_size=10))
    context = _build_context(event_publisher=publisher)

    await context.log("buffered")

    with bind_task_context(context):
        await publish_task_progress(current=1, total=2, immediate=True)

    assert [event.type for event in sink.events] == ["task.log", "task.progress"]


def test_beat_outside_context_is_noop() -> "None":
    beat("row 30000")


async def test_publish_task_helpers_outside_context_are_noop_by_default_and_raise_when_strict() -> "None":
    await publish_task_progress(current=1, total=2)
    await publish_task_log("outside")
    await publish_task_event("task.custom")

    with pytest.raises(RuntimeError, match="No queue task execution context is currently bound"):
        await publish_task_progress(current=1, total=2, strict=True)
    with pytest.raises(RuntimeError, match="No queue task execution context is currently bound"):
        await publish_task_log("outside", strict=True)
    with pytest.raises(RuntimeError, match="No queue task execution context is currently bound"):
        await publish_task_event("task.custom", strict=True)


def test_ctx_beat_forwards_to_bound_sink() -> "None":
    sink = _RecordingBeatSink()
    context = _build_context()

    with bind_beat_sink(sink):
        context.beat("row 30000")

    assert sink.records == [("task-1", "row 30000")]


def test_module_beat_forwards_current_context_to_bound_sink() -> "None":
    sink = _RecordingBeatSink()
    context = _build_context()

    with bind_task_context(context), bind_beat_sink(sink):
        beat("row 30000")

    assert sink.records == [("task-1", "row 30000")]


def test_beat_performs_no_await_and_no_backend_call() -> "None":
    sink = _RecordingBeatSink()
    context = _build_context(event_publisher=_FailingPublisher())

    with bind_beat_sink(sink):
        context.beat("sync progress")

    assert sink.records == [("task-1", "sync progress")]


def test_bind_task_context_public_contextmanager() -> "None":
    context = _build_context()
    with bind_task_context(context) as bound:
        assert bound is context
        assert get_current_task_context() is context
    assert get_current_task_context() is None


def test_bind_beat_sink_public_contextmanager() -> "None":
    sink = _RecordingBeatSink()
    context = _build_context()
    with bind_task_context(context), bind_beat_sink(sink):
        context.beat("halfway")
    assert sink.records == [(context.task_id, "halfway")]


def test_public_beat_sink_protocol_is_importable_at_runtime() -> "None":
    sink: "TaskBeatSink" = _RecordingBeatSink()
    sink.record_beat("task-1", "detail")
    assert TaskBeatSink.__name__ == "TaskBeatSink"


async def test_bind_task_context_supports_cancellation_fanin() -> "None":
    from litestar_queues.events.context import _cancel_task_context

    context = _build_context()
    with bind_task_context(context):
        _cancel_task_context(context.task_id)
        assert context.is_cancelled is True

    unbound = _build_context()
    _cancel_task_context(unbound.task_id)
    assert unbound.is_cancelled is False


async def test_nested_bind_task_context_restores_previous_entry() -> "None":
    outer = _build_context()
    inner = _build_context()
    with bind_task_context(outer):
        with bind_task_context(inner):
            _cancel_task_context(outer.task_id)
            assert inner.is_cancelled is True
            assert outer.is_cancelled is False
        _cancel_task_context(outer.task_id)
        assert outer.is_cancelled is True


def _build_context(*, event_publisher: "object | None" = None) -> "TaskExecutionContext":
    return TaskExecutionContext(
        task_id="task-1",
        task_name="tasks.context",
        queue="default",
        worker_id="worker-1",
        execution_backend="local",
        execution_profile=None,
        attempt=1,
        event_publisher=cast("QueueEventPublisher", event_publisher or _FailingPublisher()),
    )


class _RecordingBeatSink:
    __slots__ = ("records",)

    def __init__(self) -> "None":
        self.records: "list[tuple[str, str | None]]" = []

    def record_beat(self, task_id: "str", detail: "str | None") -> "None":
        self.records.append((task_id, detail))


class _FailingPublisher:
    async def publish(self, *_args: "object", **_kwargs: "object") -> "None":
        msg = "beat must not publish events"
        raise AssertionError(msg)
