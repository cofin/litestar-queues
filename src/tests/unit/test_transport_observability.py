import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from litestar_queues import QueueConfig, QueueService, TaskRequest, Worker, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.events import EventBufferConfig, QueueEvent, QueueEventPublisher
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.kafka import KafkaExecutionBackend, KafkaExecutionConfig
from litestar_queues.execution.rabbitmq import RabbitMQExecutionBackend, RabbitMQExecutionConfig

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

pytestmark = pytest.mark.anyio


class _RecordingRuntime:
    enabled = True
    sqlcommenter_enabled = False

    def __init__(self) -> "None":
        self.counters: "list[tuple[str, int, dict[str, str]]]" = []
        self.durations: "list[tuple[str, float, dict[str, str]]]" = []
        self.histograms: "list[tuple[str, float, str, dict[str, str]]]" = []
        self.spans: "list[tuple[str, str, dict[str, object]]]" = []
        self.ended_spans: "list[object]" = []
        self.span_errors: "list[tuple[object, str]]" = []

    def start_span(
        self, name: "str", *, kind: "str", attributes: "Mapping[str, object]", parent: "object | None" = None
    ) -> "object":
        del parent
        token = (name, kind, dict(attributes))
        self.spans.append(token)
        return token

    def end_span(self, span: "Any | None") -> "None":
        self.ended_spans.append(span)

    def record_exception(self, span: "Any | None", exc: "BaseException") -> "None":
        del span, exc

    def set_status_error(self, span: "Any | None", description: "str") -> "None":
        self.span_errors.append((span, description))

    def set_attribute(self, span: "Any | None", key: "str", value: "object") -> "None":
        del span, key, value

    def inject_trace_context(self, metadata: "dict[str, Any]") -> "None":
        del metadata

    def extract_trace_context(self, metadata: "Mapping[str, Any]") -> "None":
        del metadata

    def record_counter(self, name: "str", value: "int" = 1, *, attributes: "Mapping[str, str]") -> "None":
        self.counters.append((name, value, dict(attributes)))

    def record_gauge_delta(self, name: "str", delta: "int" = 1, *, attributes: "Mapping[str, str]") -> "None":
        del name, delta, attributes

    def record_duration(self, name: "str", seconds: "float", *, attributes: "Mapping[str, str]") -> "None":
        self.durations.append((name, seconds, dict(attributes)))

    def record_histogram(self, name: "str", value: "float", *, unit: "str", attributes: "Mapping[str, str]") -> "None":
        self.histograms.append((name, value, unit, dict(attributes)))


class _BatchSink:
    def __init__(self, *, fail: "bool" = False) -> "None":
        self.fail = fail
        self.batches: "list[tuple[tuple[QueueEvent, tuple[str, ...]], ...]]" = []

    async def publish(self, event: "QueueEvent", *, channels: "Sequence[str]") -> "None":
        self.batches.append(((event, tuple(channels)),))

    async def publish_many(self, batch: "Sequence[tuple[QueueEvent, Sequence[str]]]") -> "None":
        if self.fail:
            msg = "sink unavailable"
            raise RuntimeError(msg)
        self.batches.append(tuple((event, tuple(channels)) for event, channels in batch))


class _FailingWaitBackend(InMemoryQueueBackend):
    __slots__ = ("wait_calls",)

    def __init__(self, config: "QueueConfig") -> "None":
        super().__init__(config)
        self.wait_calls = 0

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        self.wait_calls += 1
        if self.wait_calls == 1:
            msg = "listener disconnected"
            raise RuntimeError(msg)
        await asyncio.sleep(timeout or 0)
        return False


def _config() -> "QueueConfig":
    return QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")


async def test_batch_enqueue_records_size_and_coalesced_wakeup() -> "None":
    config = _config()
    runtime = _RecordingRuntime()
    backend = InMemoryQueueBackend(config)
    async with QueueService(config, queue_backend=backend, observability_runtime=runtime):
        await backend.enqueue_many([TaskRequest(f"tasks.batch.{index}") for index in range(3)])

    assert (
        "litestar_queues.enqueue.batch.size",
        3,
        "records",
        {"queue.backend": "memory", "queue.operation": "enqueue_many"},
    ) in runtime.histograms
    assert (
        "litestar_queues.wakeup.emitted",
        1,
        {"queue.backend": "memory", "queue.transport": "asyncio-event"},
    ) in runtime.counters
    assert (
        "litestar_queues.wakeup.coalesced",
        2,
        {"queue.backend": "memory", "queue.transport": "asyncio-event"},
    ) in runtime.counters


async def test_claim_batch_records_actual_short_batch_size() -> "None":
    config = _config()
    runtime = _RecordingRuntime()
    backend = InMemoryQueueBackend(config)
    async with QueueService(config, queue_backend=backend, observability_runtime=runtime) as service:
        await backend.enqueue_many([TaskRequest("tasks.claim.one"), TaskRequest("tasks.claim.two")])
        runtime.histograms.clear()

        claimed = await service.claim_tasks(limit=5)

    assert len(claimed) == 2
    assert runtime.histograms == [
        ("litestar_queues.claim.batch.size", 2, "records", {"queue.backend": "memory", "queue.operation": "claim_many"})
    ]


async def test_worker_records_empty_poll_wait_and_wakeup_to_claim() -> "None":
    config = _config()
    runtime = _RecordingRuntime()
    backend = InMemoryQueueBackend(config)
    async with QueueService(config, queue_backend=backend, observability_runtime=runtime) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.001, poll_backoff_max=None))

        assert await worker.run_once() == 0
        assert await worker._wait_for_work() is False

        await backend.enqueue("tasks.woken")
        assert await worker._wait_for_work() is True
        assert len(await worker._claim_available(limit=1)) == 1

    assert ("litestar_queues.worker.poll.empty", 1, {"queue.backend": "memory"}) in runtime.counters
    assert any(
        sample[0] == "litestar_queues.worker.poll.delay"
        and sample[2:] == ("s", {"queue.backend": "memory", "worker.wait.kind": "native"})
        for sample in runtime.histograms
    )
    assert any(
        sample[0] == "litestar_queues.worker.wait.duration"
        and sample[2] == {"queue.backend": "memory", "worker.wait.kind": "native"}
        for sample in runtime.durations
    )
    assert any(
        sample[0] == "litestar_queues.worker.wakeup_to_claim.duration"
        and sample[2] == {"queue.backend": "memory", "queue.transport": "asyncio-event"}
        for sample in runtime.durations
    )


async def test_listener_failure_and_reconnect_emit_bounded_metrics() -> "None":
    config = _config()
    runtime = _RecordingRuntime()
    backend = _FailingWaitBackend(config)
    async with QueueService(config, queue_backend=backend, observability_runtime=runtime) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.001, poll_backoff_max=None))

        assert await worker._wait_for_work() is None
        assert await worker._wait_for_work() is False

    assert (
        "litestar_queues.listener.error",
        1,
        {"queue.backend": "memory", "queue.transport": "asyncio-event", "queue.outcome": "read_failed"},
    ) in runtime.counters
    assert (
        "litestar_queues.listener.reconnect",
        1,
        {"queue.backend": "memory", "queue.transport": "asyncio-event"},
    ) in runtime.counters


async def test_event_buffer_records_successful_flush_and_overflow_drop() -> "None":
    runtime = _RecordingRuntime()
    sink = _BatchSink()
    publisher = QueueEventPublisher(
        sink,
        buffer_config=EventBufferConfig(batch_size=10, max_pending=2, overflow="drop_newest"),
        observability_runtime=runtime,
        transport="custom",
    )

    await publisher.publish(QueueEvent(type="one", scope="task", task_id="task-a"))
    await publisher.publish(QueueEvent(type="two", scope="task", task_id="task-b"))
    await publisher.publish(QueueEvent(type="three", scope="task", task_id="task-c"))
    await publisher.flush_buffer()

    assert (
        "litestar_queues.event.dropped",
        1,
        {"queue.transport": "custom", "queue.outcome": "overflow"},
    ) in runtime.counters
    assert (
        "litestar_queues.event.flush.size",
        2,
        "events",
        {"queue.transport": "custom", "queue.outcome": "success"},
    ) in runtime.histograms
    assert any(
        sample[0] == "litestar_queues.event.flush.duration"
        and sample[2] == {"queue.transport": "custom", "queue.outcome": "success"}
        for sample in runtime.durations
    )


async def test_event_buffer_records_failed_flush_once() -> "None":
    runtime = _RecordingRuntime()
    publisher = QueueEventPublisher(
        _BatchSink(fail=True),
        buffer_config=EventBufferConfig(batch_size=10),
        observability_runtime=runtime,
        transport="custom",
    )
    await publisher.publish(QueueEvent(type="one", scope="task", task_id="task-a"))

    await publisher.flush_buffer()

    assert runtime.histograms == [
        ("litestar_queues.event.flush.size", 1, "events", {"queue.transport": "custom", "queue.outcome": "failed"})
    ]
    assert len([sample for sample in runtime.durations if sample[0] == "litestar_queues.event.flush.duration"]) == 1


@pytest.mark.parametrize("transport", ["kafka", "rabbitmq"])
async def test_kafka_and_rabbitmq_dispatch_emit_spans_and_outcome_counters(transport: "str") -> "None":
    if transport == "rabbitmq":
        pytest.importorskip("aio_pika")

    @task(f"tasks.dispatch_telemetry.{transport}")
    async def sample_task() -> "None":
        return None

    class _KafkaProducer:
        def __init__(self) -> "None":
            self.fail = False

        async def start(self) -> "None":
            return None

        async def stop(self) -> "None":
            return None

        async def send_and_wait(self, *_args: "Any", **_kwargs: "Any") -> "object":
            if self.fail:
                msg = "broker unavailable"
                raise RuntimeError(msg)
            return object()

    class _RabbitExchange:
        def __init__(self) -> "None":
            self.fail = False

        async def publish(self, *_args: "Any", **_kwargs: "Any") -> "bool":
            if self.fail:
                msg = "broker unavailable"
                raise RuntimeError(msg)
            return True

    class _RabbitChannel:
        def __init__(self, exchange: "_RabbitExchange") -> "None":
            self.default_exchange = exchange

        async def declare_queue(self, *_args: "Any", **_kwargs: "Any") -> "object":
            return object()

    class _RabbitConnection:
        def __init__(self, exchange: "_RabbitExchange") -> "None":
            self.server_properties = {"version": "4.3.0"}
            self._channel = _RabbitChannel(exchange)

        async def channel(self, **_kwargs: "Any") -> "_RabbitChannel":
            return self._channel

        async def close(self) -> "None":
            return None

    runtime = _RecordingRuntime()
    queue_backend = InMemoryQueueBackend()
    if transport == "kafka":
        producer = _KafkaProducer()
        exec_cfg: "Any" = KafkaExecutionConfig(bootstrap_servers="localhost:9092", topic="tasks")
        config = QueueConfig(
            queue_backend="memory", execution_backend=exec_cfg, worker=WorkerConfig(placement="external")
        )
        exec_backend: "Any" = KafkaExecutionBackend(config, execution_config=exec_cfg, producer=producer)
        fail_switch: "Any" = producer
    else:
        exchange = _RabbitExchange()
        exec_cfg = RabbitMQExecutionConfig(amqp_url="amqp://guest:guest@localhost/", queue_name="tasks")
        config = QueueConfig(
            queue_backend="memory", execution_backend=exec_cfg, worker=WorkerConfig(placement="external")
        )
        exec_backend = RabbitMQExecutionBackend(
            config, execution_config=exec_cfg, connection=_RabbitConnection(exchange)
        )
        fail_switch = exchange

    async with QueueService(
        config, queue_backend=queue_backend, execution_backend=exec_backend, observability_runtime=runtime
    ) as service:
        dispatched_handle = await service.enqueue(sample_task.using(execution_backend=transport))
        dispatched_record = await queue_backend.get_task(dispatched_handle.id)
        assert dispatched_record is not None
        assert await exec_backend.dispatch(service, dispatched_record) is not None

        skipped_handle = await service.enqueue(sample_task.using(execution_backend=transport))
        await service.cancel_task(skipped_handle.id)
        skipped_record = await queue_backend.get_task(skipped_handle.id)
        assert skipped_record is not None
        assert await exec_backend.dispatch(service, skipped_record) is None

        fail_switch.fail = True
        failed_handle = await service.enqueue(sample_task.using(execution_backend=transport))
        failed_record = await queue_backend.get_task(failed_handle.id)
        assert failed_record is not None
        with pytest.raises(QueueDispatchError):
            await exec_backend.dispatch(service, failed_record)

    dispatch_spans = [span for span in runtime.spans if span[0] == "litestar_queues.dispatch"]
    ended_dispatch_spans = [
        span for span in runtime.ended_spans if isinstance(span, tuple) and span[0] == "litestar_queues.dispatch"
    ]
    assert len(dispatch_spans) == 3
    assert len(ended_dispatch_spans) == 3
    assert all(span[1] == "producer" for span in dispatch_spans)
    assert len(runtime.span_errors) == 1
    statuses = [
        attrs["queue.execution.status"]
        for name, _value, attrs in runtime.counters
        if name == "litestar_queues.execution.dispatch" and attrs.get("queue.execution.backend") == transport
    ]
    assert statuses == ["dispatched", "skipped", "error"]
