import asyncio
import logging
from contextlib import suppress
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import create_autospec
from uuid import UUID

import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.consumer import TaskExitCode
from litestar_queues.execution.pubsub import PubSubExecutionBackend, PubSubExecutionConfig
from litestar_queues.execution.pubsub import backend as pubsub_backend
from litestar_queues.execution.pubsub.backend import _StreamingPullRequests

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

pytestmark = pytest.mark.anyio


def _delivery(data: "bytes", attempt: "str | None", *, ack_id: "str" = "ack-1") -> "SimpleNamespace":
    attributes = {} if attempt is None else {"litestar_queues_attempt": attempt}
    return SimpleNamespace(ack_id=ack_id, message=SimpleNamespace(data=data, attributes=attributes))


async def _next_control_request(requests: "_StreamingPullRequests") -> "Any":
    await requests.__anext__()
    return await requests.__anext__()


async def test_request_stream_starts_subscription_then_carries_ack_and_nack() -> "None":
    config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    requests = _StreamingPullRequests(config, 7)

    initial = await requests.__anext__()
    await requests.ack("ack-1")
    ack = await requests.__anext__()
    await requests.nack("ack-2")
    nack = await requests.__anext__()

    assert initial.subscription == config.subscription_path
    assert initial.stream_ack_deadline_seconds == config.ack_deadline
    assert initial.max_outstanding_messages == 7
    assert list(ack.ack_ids) == ["ack-1"]
    assert list(nack.modify_deadline_ack_ids) == ["ack-2"]
    assert list(nack.modify_deadline_seconds) == [0]


@pytest.mark.parametrize(
    "delivery", [_delivery(b"not-a-uuid", None), _delivery(str(UUID(int=1)).encode(), "invalid-attempt")]
)
async def test_poison_delivery_is_acknowledged(delivery: "SimpleNamespace") -> "None":
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config)
    requests = _StreamingPullRequests(execution_config, 1)
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    async with QueueService(config, queue_backend=InMemoryQueueBackend(), execution_backend=backend) as service:
        await backend._consume_message(service, delivery, requests, asyncio.Semaphore(1))

    ack = await _next_control_request(requests)
    assert list(ack.ack_ids) == [delivery.ack_id]


async def test_missing_delivery_is_acknowledged() -> "None":
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config)
    requests = _StreamingPullRequests(execution_config, 1)
    attempt = f"pubsub:0:1:{UUID(int=2)}"
    delivery = _delivery(str(UUID(int=3)).encode(), attempt)
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    async with QueueService(config, queue_backend=InMemoryQueueBackend(), execution_backend=backend) as service:
        await backend._consume_message(service, delivery, requests, asyncio.Semaphore(1))

    ack = await _next_control_request(requests)
    assert list(ack.ack_ids) == [delivery.ack_id]


async def test_successful_delivery_passes_attempt_fence_then_acknowledges(monkeypatch: "pytest.MonkeyPatch") -> "None":
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    record = await queue_backend.enqueue("tasks.pubsub-consume", execution_backend="pubsub")
    attempt = f"pubsub:0:1:{UUID(int=4)}"
    await queue_backend.reserve_external_dispatch(record.id, "pubsub", attempt, expected_retry_count=0)
    delivery = _delivery(str(record.id).encode(), attempt)
    seen: "list[tuple[UUID, int, str]]" = []

    async def fake_consume_one(
        _service: "QueueService", task_id: "UUID", *, expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "TaskExitCode":
        seen.append((task_id, expected_retry_count, expected_execution_ref))
        return TaskExitCode.SUCCESS

    monkeypatch.setattr("litestar_queues.execution.pubsub.backend.consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config)
    requests = _StreamingPullRequests(execution_config, 1)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        await backend._consume_message(service, delivery, requests, asyncio.Semaphore(1))

    ack = await _next_control_request(requests)
    assert seen == [(record.id, 0, attempt)]
    assert list(ack.ack_ids) == [delivery.ack_id]


async def test_cancelled_delivery_is_nacked(monkeypatch: "pytest.MonkeyPatch") -> "None":
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    record = await queue_backend.enqueue("tasks.pubsub-cancel", execution_backend="pubsub")
    attempt = f"pubsub:0:1:{UUID(int=5)}"
    await queue_backend.reserve_external_dispatch(record.id, "pubsub", attempt, expected_retry_count=0)

    async def cancelled(*args: "object", **kwargs: "object") -> "TaskExitCode":
        del args, kwargs
        raise asyncio.CancelledError

    monkeypatch.setattr("litestar_queues.execution.pubsub.backend.consume_one", cancelled)
    backend = PubSubExecutionBackend(config, execution_config=execution_config)
    requests = _StreamingPullRequests(execution_config, 1)
    delivery = _delivery(str(record.id).encode(), attempt)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        with pytest.raises(asyncio.CancelledError):
            await backend._consume_message(service, delivery, requests, asyncio.Semaphore(1))

    nack = await _next_control_request(requests)
    assert list(nack.modify_deadline_ack_ids) == [delivery.ack_id]
    assert list(nack.modify_deadline_seconds) == [0]


async def test_delivery_metric_includes_pubsub_backend_label() -> "None":
    recorded: "list[tuple[str, dict[str, str]]]" = []

    class RecordingRuntime:
        def record_counter(self, name: "str", *, attributes: "dict[str, str]") -> "None":
            recorded.append((name, attributes))

    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config)
    service = SimpleNamespace(observability_runtime=RecordingRuntime())

    backend._record_delivery_metric(service, "acked")  # type: ignore[arg-type]

    assert recorded == [
        ("litestar_queues.execution.delivery", {"queue.execution.backend": "pubsub", "queue.delivery.outcome": "acked"})
    ]


@pytest.mark.parametrize("stream_error", [None, RuntimeError("stream broke")])
async def test_run_consumer_closes_request_stream_on_exit(stream_error: "Exception | None") -> "None":
    captured: "list[_StreamingPullRequests]" = []

    class FakeResponses:
        def __aiter__(self) -> "FakeResponses":
            return self

        async def __anext__(self) -> "Any":
            if stream_error is not None:
                raise stream_error
            raise StopAsyncIteration

    class FakeSubscriber:
        async def streaming_pull(self, *, requests: "Any") -> "FakeResponses":
            captured.append(requests)
            return FakeResponses()

        async def acknowledge(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
            del request, timeout

        async def modify_ack_deadline(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
            del request, timeout

    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config, subscriber=FakeSubscriber())
    if stream_error is None:
        await backend.run_consumer(SimpleNamespace(), max_concurrency=1, drain_timeout=0)  # type: ignore[arg-type]
    else:
        with pytest.raises(RuntimeError, match="stream broke"):
            await backend.run_consumer(SimpleNamespace(), max_concurrency=1, drain_timeout=0)  # type: ignore[arg-type]

    assert len(captured) == 1
    assert captured[0]._queue.get_nowait() is None


async def test_drain_tasks_handles_second_cancellation(caplog: "pytest.LogCaptureFixture") -> "None":
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def worker() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.create_task(worker())
    await started.wait()
    drain_task = asyncio.create_task(backend._drain_tasks({task}, 5.0))
    await asyncio.sleep(0)
    drain_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await drain_task
    assert cancelled.is_set()

    async def boom() -> "None":
        msg = "consumer boom"
        raise RuntimeError(msg)

    failing = asyncio.create_task(boom())
    running: "set[asyncio.Task[None]]" = {failing}
    await asyncio.gather(failing, return_exceptions=True)
    with caplog.at_level("ERROR"):
        backend._consumer_task_done(running, failing)

    assert running == set()
    assert "pubsub delivery processing failed" in caplog.text


async def test_run_consumer_closes_request_stream_when_streaming_pull_raises() -> "None":
    captured: "list[_StreamingPullRequests]" = []

    class FailingSubscriber:
        async def streaming_pull(self, *, requests: "_StreamingPullRequests") -> "Any":
            captured.append(requests)
            msg = "pull setup failed"
            raise RuntimeError(msg)

        async def acknowledge(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
            del request, timeout

        async def modify_ack_deadline(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
            del request, timeout

    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    backend = PubSubExecutionBackend(execution_config=execution_config, subscriber=FailingSubscriber())  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="pull setup failed"):
        await backend.run_consumer(SimpleNamespace(), max_concurrency=1, drain_timeout=0)  # type: ignore[arg-type]

    assert len(captured) == 1
    assert captured[0]._queue.get_nowait() is None


class _GrpcLikeSubscriber:
    """Fake subscriber that cancels its request poller when response reading is cancelled."""

    def __init__(
        self,
        batches: "list[list[SimpleNamespace]]",
        *,
        on_ack: "Callable[[dict[str, Any], float], Awaitable[None]] | None" = None,
        on_modack: "Callable[[dict[str, Any], float], Awaitable[None]] | None" = None,
        stream_error: "Exception | None" = None,
        fail_event: "asyncio.Event | None" = None,
        write_gate: "asyncio.Event | None" = None,
    ) -> "None":
        self._batches = list(batches)
        self._on_ack = on_ack
        self._on_modack = on_modack
        self._stream_error = stream_error
        self._fail_event = fail_event
        self._write_gate = write_gate
        self.request_stream: "_StreamingPullRequests | None" = None
        self.streamed_requests: "list[Any]" = []
        self.ack_calls: "list[tuple[dict[str, Any], float]]" = []
        self.modack_calls: "list[tuple[dict[str, Any], float]]" = []
        self.stream_cancelled = False
        self.poller_task: "asyncio.Task[None] | None" = None
        self.initial_sent = asyncio.Event()
        self.control_write_started = asyncio.Event()

    async def streaming_pull(self, *, requests: "AsyncIterator[Any]") -> "AsyncIterator[SimpleNamespace]":
        assert isinstance(requests, _StreamingPullRequests)
        self.request_stream = requests
        self.poller_task = asyncio.create_task(self._poll_requests(requests))
        return self._iter_responses()

    async def acknowledge(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
        self.ack_calls.append((request, timeout))
        if self._on_ack is not None:
            await self._on_ack(request, timeout)

    async def modify_ack_deadline(self, *, request: "dict[str, Any]", timeout: "float") -> "None":
        self.modack_calls.append((request, timeout))
        if self._on_modack is not None:
            await self._on_modack(request, timeout)

    async def _poll_requests(self, requests: "AsyncIterator[Any]") -> "None":
        async for request in requests:
            if not self.streamed_requests:
                self.streamed_requests.append(request)
                self.initial_sent.set()
                continue
            if self._write_gate is not None:
                self.control_write_started.set()
                await self._write_gate.wait()
            self.streamed_requests.append(request)

    async def _iter_responses(self) -> "AsyncIterator[SimpleNamespace]":
        try:
            for batch in self._batches:
                yield SimpleNamespace(received_messages=batch)
            if self._fail_event is not None:
                await self._fail_event.wait()
                if self._stream_error is not None:
                    raise self._stream_error
                return
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.stream_cancelled = True
            if self.poller_task is not None:
                self.poller_task.cancel()
                with suppress(asyncio.CancelledError):
                    await self.poller_task
            raise


async def _enqueue_pubsub_delivery(
    queue_backend: "InMemoryQueueBackend", *, task_name: "str", ack_id: "str", seed: "int"
) -> "tuple[UUID, SimpleNamespace]":
    record = await queue_backend.enqueue(task_name, execution_backend="pubsub")
    attempt = f"pubsub:0:1:{UUID(int=seed)}"
    await queue_backend.reserve_external_dispatch(record.id, "pubsub", attempt, expected_retry_count=0)
    return record.id, _delivery(str(record.id).encode(), attempt, ack_id=ack_id)


async def _wait_until_draining(
    subscriber: "_GrpcLikeSubscriber", *, sleep: "Callable[[float], Awaitable[Any]]" = asyncio.sleep
) -> "None":
    while subscriber.request_stream is None or not subscriber.request_stream.is_draining:
        await sleep(0)


async def test_run_consumer_drain_acks_completing_delivery_via_unary_rpc(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A delivery finishing during shutdown drain is acknowledged via unary RPC, not behind ``None``."""
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", api_timeout=12.5
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-drain-ack", ack_id="ack-drain-1", seed=10
    )
    subscriber = _GrpcLikeSubscriber([[delivery]])
    started = asyncio.Event()
    release = asyncio.Event()
    outcomes: "list[str]" = []

    async def fake_consume_one(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        started.set()
        await release.wait()
        return TaskExitCode.SUCCESS

    def record_metric(_self: "PubSubExecutionBackend", _service: "QueueService", outcome: "str") -> "None":
        outcomes.append(outcome)

    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    monkeypatch.setattr(PubSubExecutionBackend, "_record_delivery_metric", record_metric)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=5.0))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.wait_for(subscriber.initial_sent.wait(), timeout=2.0)
        runner.cancel()
        await asyncio.wait_for(_wait_until_draining(subscriber), timeout=2.0)
        assert subscriber.stream_cancelled is True
        assert subscriber.request_stream is not None
        assert subscriber.request_stream.is_draining is True
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=2.0)

    assert subscriber.ack_calls == [
        ({"subscription": execution_config.subscription_path, "ack_ids": ["ack-drain-1"]}, 12.5)
    ]
    assert subscriber.modack_calls == []
    assert len(subscriber.streamed_requests) == 1
    assert outcomes == ["acked"]
    assert subscriber.request_stream is not None
    assert subscriber.request_stream._queue.get_nowait() is None
    assert subscriber.request_stream._queue.empty()


@pytest.mark.parametrize("failure_mode", ["timeout", "error"])
async def test_run_consumer_drain_nacks_after_stopping_extension(
    monkeypatch: "pytest.MonkeyPatch", failure_mode: "str"
) -> "None":
    """Timed-out or failing deliveries stop deadline extension before sending a unary zero-second nack."""
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", api_timeout=9.0
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name=f"tasks.pubsub-drain-{failure_mode}", ack_id="ack-nack-1", seed=11
    )
    events: "list[str]" = []
    started = asyncio.Event()
    extend_started = asyncio.Event()
    release = asyncio.Event()

    async def on_modack(_request: "dict[str, Any]", _timeout: "float") -> "None":
        events.append("nack")

    async def tracked_extend(_self: "_StreamingPullRequests", _ack_id: "str") -> "None":
        extend_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            events.append("extend_stopped")

    async def fake_consume_one(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        started.set()
        await release.wait()
        msg = "boom"
        raise RuntimeError(msg)

    subscriber = _GrpcLikeSubscriber([[delivery]], on_modack=on_modack)
    monkeypatch.setattr(_StreamingPullRequests, "extend", tracked_extend)
    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)
    drain_timeout = 0.05 if failure_mode == "timeout" else 5.0

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=drain_timeout))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.wait_for(extend_started.wait(), timeout=2.0)
        runner.cancel()
        if failure_mode == "error":
            await asyncio.wait_for(_wait_until_draining(subscriber), timeout=2.0)
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=2.0)

    assert events == ["extend_stopped", "nack"]
    assert subscriber.modack_calls == [
        (
            {"subscription": execution_config.subscription_path, "ack_ids": ["ack-nack-1"], "ack_deadline_seconds": 0},
            9.0,
        )
    ]
    assert subscriber.ack_calls == []


async def test_run_consumer_drain_extends_deadline_then_acks(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A long-running drain sends unary deadline extensions and then acknowledges on completion."""
    execution_config = PubSubExecutionConfig(
        project_id="project",
        topic_id="tasks",
        subscription_id="workers",
        ack_deadline=60,
        ack_extension_interval=30,
        api_timeout=15.0,
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-drain-extend", ack_id="ack-ext-1", seed=12
    )
    started = asyncio.Event()
    tick = asyncio.Event()
    extended = asyncio.Event()
    release = asyncio.Event()
    original_sleep = asyncio.sleep

    async def controlled_sleep(delay: "float", result: "Any" = None) -> "Any":
        if delay == execution_config.ack_extension_interval:
            await tick.wait()
            tick.clear()
            return result
        return await original_sleep(delay, result)

    async def on_modack(_request: "dict[str, Any]", _timeout: "float") -> "None":
        extended.set()

    async def fake_consume_one(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        started.set()
        await release.wait()
        return TaskExitCode.SUCCESS

    subscriber = _GrpcLikeSubscriber([[delivery]], on_modack=on_modack)
    monkeypatch.setattr(asyncio, "sleep", controlled_sleep)
    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=5.0))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        runner.cancel()
        await asyncio.wait_for(_wait_until_draining(subscriber, sleep=original_sleep), timeout=2.0)
        tick.set()
        await asyncio.wait_for(extended.wait(), timeout=2.0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=2.0)

    assert subscriber.modack_calls == [
        (
            {"subscription": execution_config.subscription_path, "ack_ids": ["ack-ext-1"], "ack_deadline_seconds": 60},
            15.0,
        )
    ]
    assert subscriber.ack_calls == [
        ({"subscription": execution_config.subscription_path, "ack_ids": ["ack-ext-1"]}, 15.0)
    ]


async def test_begin_drain_coalesces_pending_and_in_flight_before_new_unary_calls() -> "None":
    """Buffered and mid-write updates coalesce and finish before newer drain-time unary calls."""
    config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers", api_timeout=7.0)
    requests = _StreamingPullRequests(config, 4)
    await requests.__anext__()

    await requests._modify_deadline("a", 60)
    in_flight = await requests.__anext__()
    assert list(in_flight.modify_deadline_ack_ids) == ["a"]

    await requests.ack("a")
    await requests.ack("b")
    await requests._modify_deadline("b", 60)
    await requests._modify_deadline("c", 60)
    await requests.nack("c")
    await requests._modify_deadline("d", 60)

    flush_started = asyncio.Event()
    release_flush = asyncio.Event()
    order: "list[str]" = []

    async def on_ack(request: "dict[str, Any]", _timeout: "float") -> "None":
        order.append(f"ack:{','.join(request['ack_ids'])}")
        flush_started.set()
        await release_flush.wait()

    async def on_modack(request: "dict[str, Any]", _timeout: "float") -> "None":
        order.append(f"modack:{request['ack_deadline_seconds']}:{','.join(request['ack_ids'])}")

    subscriber = _GrpcLikeSubscriber([], on_ack=on_ack, on_modack=on_modack)
    drain_task = asyncio.create_task(requests.begin_drain(subscriber))
    await asyncio.wait_for(flush_started.wait(), timeout=2.0)

    assert requests._queue.get_nowait() is None
    assert requests._queue.empty()

    newer_nack = asyncio.create_task(requests.nack("d"))
    await asyncio.sleep(0)
    assert order == ["ack:a,b"]

    release_flush.set()
    await asyncio.wait_for(asyncio.gather(drain_task, newer_nack), timeout=2.0)

    assert order == ["ack:a,b", "modack:0:c", "modack:60:d", "modack:0:d"]


async def test_begin_drain_chunks_large_pending_batch(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """Buffered acknowledgments are split into bounded unary request chunks."""
    monkeypatch.setattr(pubsub_backend, "_MAX_ACK_IDS_PER_REQUEST", 2)
    config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers", api_timeout=5.0)
    requests = _StreamingPullRequests(config, 5)
    for index in range(5):
        await requests.ack(f"ack-{index}")

    subscriber = _GrpcLikeSubscriber([])
    await requests.begin_drain(subscriber)

    assert [call[0]["ack_ids"] for call in subscriber.ack_calls] == [["ack-0", "ack-1"], ["ack-2", "ack-3"], ["ack-4"]]
    with pytest.raises(StopAsyncIteration):
        await requests.__anext__()


@pytest.mark.parametrize("mode", ["after_release", "timeout"])
async def test_run_consumer_drain_nacks_unstarted_delivery_without_consuming(
    monkeypatch: "pytest.MonkeyPatch", mode: "str"
) -> "None":
    """A delivery queued behind the concurrency limit is nacked without running ``consume_one``."""
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    first_id, first = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-first", ack_id="ack-1", seed=20
    )
    _second_id, second = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-second", ack_id="ack-2", seed=21
    )
    started = asyncio.Event()
    release = asyncio.Event()
    consumed: "list[UUID]" = []

    async def fake_consume_one(_service: "QueueService", task_id: "UUID", **_kwargs: "object") -> "TaskExitCode":
        consumed.append(task_id)
        started.set()
        await release.wait()
        return TaskExitCode.SUCCESS

    subscriber = _GrpcLikeSubscriber([[first, second]])
    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)
    drain_timeout = 5.0 if mode == "after_release" else 0.05

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=drain_timeout))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        runner.cancel()
        if mode == "after_release":
            await asyncio.wait_for(_wait_until_draining(subscriber), timeout=2.0)
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=2.0)

    assert consumed == [first_id]
    nacked = {
        ack_id
        for request, _timeout in subscriber.modack_calls
        if request["ack_deadline_seconds"] == 0
        for ack_id in request["ack_ids"]
    }
    if mode == "after_release":
        assert [request["ack_ids"] for request, _timeout in subscriber.ack_calls] == [["ack-1"]]
        assert nacked == {"ack-2"}
    else:
        assert subscriber.ack_calls == []
        assert nacked == {"ack-1", "ack-2"}


async def test_run_consumer_drains_and_acks_on_stream_error(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A stream error drains active deliveries and sends their unary acks before re-raising."""
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-stream-err", ack_id="ack-err-1", seed=30
    )
    started = asyncio.Event()
    fail_event = asyncio.Event()
    release = asyncio.Event()

    async def fake_consume_one(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        started.set()
        await release.wait()
        return TaskExitCode.SUCCESS

    subscriber = _GrpcLikeSubscriber([[delivery]], stream_error=RuntimeError("UNAVAILABLE"), fail_event=fail_event)
    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=5.0))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        fail_event.set()
        await asyncio.wait_for(_wait_until_draining(subscriber), timeout=2.0)
        assert subscriber.request_stream is not None
        assert subscriber.request_stream.is_draining is True
        release.set()
        with pytest.raises(RuntimeError, match="UNAVAILABLE"):
            await asyncio.wait_for(runner, timeout=2.0)

    assert [request["ack_ids"] for request, _timeout in subscriber.ack_calls] == [["ack-err-1"]]


async def test_run_consumer_drain_handles_unary_rpc_errors(
    monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture"
) -> "None":
    """Unary RPC failures log warnings, omit ``acked`` on failed ack, and keep ``extend`` running."""
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", ack_deadline=60, ack_extension_interval=30
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-unary-err", ack_id="ack-fail-1", seed=40
    )
    outcomes: "list[str]" = []
    modack_attempts = 0
    second_extend = asyncio.Event()
    original_sleep = asyncio.sleep

    rpc_error = "rpc down"

    async def fail_ack(_request: "dict[str, Any]", _timeout: "float") -> "None":
        raise RuntimeError(rpc_error)

    async def flaky_modack(_request: "dict[str, Any]", _timeout: "float") -> "None":
        nonlocal modack_attempts
        modack_attempts += 1
        if modack_attempts == 2:
            second_extend.set()
            return
        raise RuntimeError(rpc_error)

    async def fast_sleep(delay: "float", result: "Any" = None) -> "Any":
        target = 0 if delay == execution_config.ack_extension_interval else delay
        return await original_sleep(target, result)

    subscriber = _GrpcLikeSubscriber([], on_ack=fail_ack, on_modack=flaky_modack)
    requests = _StreamingPullRequests(execution_config, 1)
    await requests.begin_drain(subscriber)

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)
    monkeypatch.setattr(
        PubSubExecutionBackend, "_record_delivery_metric", lambda _self, _service, outcome: outcomes.append(outcome)
    )
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)

    with caplog.at_level(logging.WARNING, logger="litestar_queues.execution.pubsub.backend"):
        extend_task = asyncio.create_task(requests.extend("ack-ext"))
        await asyncio.wait_for(second_extend.wait(), timeout=2.0)
        extend_task.cancel()
        await asyncio.gather(extend_task, return_exceptions=True)

        async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
            await backend._settle_outcome(
                service,
                UUID(int=1),
                attempt="pubsub:0:1:0",
                ack_id="ack-fail-1",
                outcome=TaskExitCode.SUCCESS,
                requests=requests,
            )

            live_requests = _StreamingPullRequests(execution_config, 1)

            async def drain_then_cancel(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
                await live_requests.begin_drain(subscriber)
                raise asyncio.CancelledError

            monkeypatch.setattr(pubsub_backend, "consume_one", drain_then_cancel)
            with pytest.raises(asyncio.CancelledError):
                await backend._consume_message(service, delivery, live_requests, asyncio.Semaphore(1))

    assert "acked" not in outcomes
    assert "cancelled" in outcomes
    assert modack_attempts >= 3
    assert "Pub/Sub unary acknowledge failed during drain" in caplog.text
    assert "Pub/Sub unary modify_ack_deadline failed during drain" in caplog.text


async def test_run_consumer_second_cancel_during_begin_drain_cancels_immediately(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """A second cancellation during the initial flush cancels active tasks without waiting or deadlocking."""
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    _task_id, delivery = await _enqueue_pubsub_delivery(
        queue_backend, task_name="tasks.pubsub-double-cancel", ack_id="ack-live", seed=50
    )
    started = asyncio.Event()
    flush_started = asyncio.Event()
    write_gate = asyncio.Event()

    async def blocking_ack(_request: "dict[str, Any]", _timeout: "float") -> "None":
        flush_started.set()
        await asyncio.Event().wait()

    async def fake_consume_one(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        started.set()
        await asyncio.Event().wait()
        return TaskExitCode.SUCCESS

    subscriber = _GrpcLikeSubscriber([[delivery]], on_ack=blocking_ack, write_gate=write_gate)
    monkeypatch.setattr(pubsub_backend, "consume_one", fake_consume_one)
    backend = PubSubExecutionBackend(config, execution_config=execution_config, subscriber=subscriber)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        runner = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=30.0))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.wait_for(subscriber.initial_sent.wait(), timeout=2.0)
        assert subscriber.request_stream is not None
        await subscriber.request_stream.ack("ack-in-flight")
        await asyncio.wait_for(subscriber.control_write_started.wait(), timeout=2.0)

        runner.cancel()
        await asyncio.wait_for(flush_started.wait(), timeout=2.0)
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=2.0)

    assert [request["ack_ids"] for request, _timeout in subscriber.ack_calls] == [["ack-in-flight"]]
    assert [(request["ack_ids"], request["ack_deadline_seconds"]) for request, _timeout in subscriber.modack_calls] == [
        (["ack-live"], 0)
    ]


async def test_begin_drain_matches_subscriber_async_client_contract() -> "None":
    """Unary drain calls match ``SubscriberAsyncClient`` and its protobuf request schemas."""
    subscriber_module = pytest.importorskip("google.pubsub_v1.services.subscriber")
    pubsub_types = pytest.importorskip("google.pubsub_v1.types.pubsub")

    subscriber = create_autospec(subscriber_module.SubscriberAsyncClient, instance=True, spec_set=True)
    subscriber.acknowledge.return_value = None
    subscriber.modify_ack_deadline.return_value = None

    config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers", api_timeout=11.0)
    requests = _StreamingPullRequests(config, 2)
    await requests.begin_drain(subscriber)
    assert await requests.ack("ack-1") is True
    await requests.nack("ack-2")

    subscriber.acknowledge.assert_awaited_once_with(
        request={"subscription": config.subscription_path, "ack_ids": ["ack-1"]}, timeout=11.0
    )
    subscriber.modify_ack_deadline.assert_awaited_once_with(
        request={"subscription": config.subscription_path, "ack_ids": ["ack-2"], "ack_deadline_seconds": 0},
        timeout=11.0,
    )
    ack_request = pubsub_types.AcknowledgeRequest(subscriber.acknowledge.call_args.kwargs["request"])
    modack_request = pubsub_types.ModifyAckDeadlineRequest(subscriber.modify_ack_deadline.call_args.kwargs["request"])
    assert ack_request.subscription == config.subscription_path
    assert list(ack_request.ack_ids) == ["ack-1"]
    assert modack_request.subscription == config.subscription_path
    assert list(modack_request.ack_ids) == ["ack-2"]
    assert modack_request.ack_deadline_seconds == 0
