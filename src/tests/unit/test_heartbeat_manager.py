import asyncio
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig
from litestar_queues.backends.ephemeral import EphemeralQueueBackend
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import HeartbeatTouch, HeartbeatTouchResult, QueuedTaskRecord
from litestar_queues.namespace import QueueNamespace
from litestar_queues.task import clear_task_registry, task
from litestar_queues.worker.heartbeat import SingleTaskBeatSink, WorkerHeartbeatManager
from tests.helpers._timing import wait_until

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from litestar_queues.backends.base import ThreadedHeartbeater

pytestmark = pytest.mark.anyio


async def test_one_touch_call_per_tick_for_many_tasks() -> "None":
    """A tick should issue one backend bulk call for all registered tasks."""
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)
    task_ids = [uuid4() for _ in range(1000)]

    for task_id in task_ids:
        manager.register(task_id, expected_retry_count=1)
    await manager._tick()

    assert len(backend.touch_calls) == 1
    assert len(backend.touch_calls[0]) == 1000
    assert {touch.task_id for touch in backend.touch_calls[0]} == set(task_ids)
    assert service.observability_runtime.counters == [
        ("litestar_queues.heartbeat.flush", 1000, {"queue.backend": "memory"})
    ]
    assert service.observability_runtime.durations[0][0] == "litestar_queues.heartbeat.flush.duration"


async def test_single_miss_does_not_claim_lost() -> "None":
    """The first missed heartbeat should be retained for the next tick."""
    task_id = uuid4()
    backend = FakeBackend()
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={task_id}))
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=3)
    await manager._tick()

    assert service.claim_lost_calls == []
    assert task_id in manager._registrations
    assert manager._registrations[task_id].consecutive_misses == 1
    assert ("litestar_queues.heartbeat.flush", 0, {"queue.backend": "memory"}) in service.observability_runtime.counters


async def test_second_consecutive_miss_claims_lost() -> "None":
    """The second consecutive missed heartbeat should publish claim-lost and unregister."""
    task_id = uuid4()
    record = QueuedTaskRecord(task_name="heartbeat.missed", id=task_id, retry_count=5)
    backend = FakeBackend(records={task_id: record})
    backend.touch_results.extend([
        HeartbeatTouchResult(missed_task_ids={task_id}),
        HeartbeatTouchResult(missed_task_ids={task_id}),
    ])
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=5)
    await manager._tick()
    await manager._tick()

    assert service.claim_lost_calls == [(record, "heartbeat", "worker-a", 5)]
    assert backend.get_task_calls == [task_id]
    assert task_id not in manager._registrations


async def test_claim_lost_invokes_callback_after_unregister() -> "None":
    """Claim loss should hand the task id to the owner's cancel callback."""
    task_id = uuid4()
    record = QueuedTaskRecord(task_name="heartbeat.callback", id=task_id, retry_count=0)
    backend = FakeBackend(records={task_id: record})
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={task_id}))
    service = FakeService(backend)
    seen: "list[UUID]" = []
    manager = WorkerHeartbeatManager(
        service, interval=30, miss_threshold=1, worker_id="worker-a", jitter_fraction=0, on_claim_lost=seen.append
    )

    manager.register(task_id, expected_retry_count=0)
    await manager._tick()

    assert seen == [task_id]
    assert task_id not in manager._registrations


async def test_claim_lost_callback_failure_is_contained() -> "None":
    """A raising cancel callback should be recorded, not propagated."""
    task_id = uuid4()
    record = QueuedTaskRecord(task_name="heartbeat.callback_error", id=task_id, retry_count=0)
    backend = FakeBackend(records={task_id: record})
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={task_id}))
    service = FakeService(backend)

    def explode(task_id: "UUID") -> "None":
        del task_id
        msg = "cancel failed"
        raise RuntimeError(msg)

    manager = WorkerHeartbeatManager(
        service, interval=30, miss_threshold=1, worker_id="worker-a", jitter_fraction=0, on_claim_lost=explode
    )

    manager.register(task_id, expected_retry_count=0)
    await manager._tick()

    failures = [
        name for name, _value, _attributes in service.observability_runtime.counters if name.endswith("failure")
    ]
    assert failures == ["litestar_queues.heartbeat.failure"]
    assert task_id not in manager._registrations


async def test_shutdown_flush_and_clear() -> "None":
    """Closing should final-flush current registrations and leave no loop task running."""
    task_id = uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=60, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "current detail")
    await manager.start()
    loop_task = manager._task
    assert loop_task is not None
    assert loop_task.done() is False

    await manager.aclose()

    assert len(backend.touch_calls) == 1
    assert backend.touch_calls[0][0].task_id == task_id
    assert manager._registrations == {}
    assert manager._beats == {}
    assert loop_task.done() is True


async def test_aclose_waits_for_in_flight_tick_before_final_flush() -> "None":
    """Closing should not cancel an in-flight backend heartbeat write."""
    task_id = uuid4()
    backend = BlockingBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=0.001, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    await manager.start()
    await asyncio.wait_for(backend.touch_started.wait(), timeout=1)

    close_task = asyncio.create_task(manager.aclose())
    await asyncio.sleep(0)

    assert close_task.done() is False
    assert backend.cancelled is False

    backend.release_touch.set()
    await asyncio.wait_for(close_task, timeout=1)

    assert backend.cancelled is False
    assert len(backend.touch_calls) == 2
    assert manager._registrations == {}


async def test_metrics_use_bounded_labels() -> "None":
    """Metrics should not include task ids, and active gauge deltas should balance."""
    task_id = uuid4()
    backend = FakeBackend()
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={task_id}))
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    await manager._tick()
    manager.unregister(task_id)

    metric_samples = [
        *service.observability_runtime.counters,
        *service.observability_runtime.durations,
        *service.observability_runtime.gauges,
    ]
    for _name, _value, attributes in metric_samples:
        assert "task_id" not in attributes
        assert str(task_id) not in attributes.values()
    active_deltas = [
        delta
        for name, delta, _attributes in service.observability_runtime.gauges
        if name == "litestar_queues.heartbeat.active"
    ]
    assert active_deltas == [1, -1]
    assert sum(active_deltas) == 0


async def test_record_beat_is_noop_safe_and_caps_detail() -> "None":
    """Beat details should only store for registered tasks and cap at 256 chars."""
    task_id = uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.record_beat(str(task_id), "ignored")
    manager.record_beat("not-a-uuid", "ignored")
    assert manager._beats == {}

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "x" * 300)

    assert manager._beats == {task_id: "x" * 256}


async def test_last_value_wins_before_tick() -> "None":
    """Only the latest beat before a tick should be delivered."""
    task_id = uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "row 1")
    manager.record_beat(str(task_id), "row 2")
    await manager._tick()

    assert backend.touch_calls[0][0].metadata_patch == {"progress_detail": "row 2"}


async def test_beat_cap_256_delivered_in_metadata_patch() -> "None":
    """Beat details should be capped before delivery."""
    task_id = uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "x" * 500)
    await manager._tick()

    assert backend.touch_calls[0][0].metadata_patch == {"progress_detail": "x" * 256}


async def test_beat_cleared_after_successful_touch() -> "None":
    """Delivered beats should be cleared after a successful touch."""
    task_id = uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "row 1")
    await manager._tick()
    await manager._tick()

    assert backend.touch_calls[0][0].metadata_patch == {"progress_detail": "row 1"}
    assert backend.touch_calls[1][0].metadata_patch is None


async def test_beat_retained_when_missed() -> "None":
    """Missed touches should keep the latest beat for the next tick."""
    task_id = uuid4()
    backend = FakeBackend()
    backend.touch_results.extend([
        HeartbeatTouchResult(missed_task_ids={task_id}),
        HeartbeatTouchResult(touched_task_ids={task_id}),
    ])
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(task_id, expected_retry_count=1)
    manager.record_beat(str(task_id), "row 1")
    await manager._tick()
    await manager._tick()

    assert backend.touch_calls[0][0].metadata_patch == {"progress_detail": "row 1"}
    assert backend.touch_calls[1][0].metadata_patch == {"progress_detail": "row 1"}
    assert manager._beats == {}


def test_no_taskgroup_in_manager() -> "None":
    """The manager must manage its background loop task directly without TaskGroup."""
    manager_text = Path("src/litestar_queues/worker/heartbeat.py").read_text()

    assert "TaskGroup" not in manager_text


@pytest.mark.parametrize("backend_kind", ["memory", "ephemeral"])
async def test_threaded_heartbeat_touches_while_event_loop_blocked(backend_kind: "str") -> "None":
    """Threaded heartbeat ticks keep advancing heartbeat_at while the event loop is blocked."""
    clear_task_registry()

    @task("tasks.heartbeat.threaded_blocked")
    async def threaded_blocked() -> "str":
        return "ok"

    ctx = EphemeralServerContext(nonce="test-nonce") if backend_kind == "ephemeral" else nullcontext()
    with ctx:
        config = QueueConfig(
            queue_backend=backend_kind, worker=WorkerConfig(placement="external", threaded_heartbeat=True)
        )
        async with QueueService(config) as service:
            backend = service.get_queue_backend()
            result = await service.enqueue(threaded_blocked)
            claimed, _ = await service.claim_task(result.id)
            assert claimed is not None
            initial_heartbeat = claimed.heartbeat_at

            manager = WorkerHeartbeatManager(
                service, interval=0.03, worker_id="worker-threaded", jitter_fraction=0.0, threaded=True
            )
            manager.register(claimed.id, expected_retry_count=claimed.retry_count)
            manager.record_beat(str(claimed.id), "step-1")
            await manager.start()
            try:
                time.sleep(0.2)  # noqa: ASYNC251 - intentionally block event loop to verify threaded heartbeat.
                updated = await backend.get_task(claimed.id)
            finally:
                await manager.aclose()

            assert updated is not None
            assert updated.heartbeat_at is not None
            assert initial_heartbeat is not None
            assert updated.heartbeat_at > initial_heartbeat
            assert updated.metadata.get("progress_detail") == "step-1"
            assert manager._thread is None
            assert manager._heartbeater is None
            assert manager.has_registrations is False
            assert manager._beats == {}


async def test_threaded_claim_loss_hands_off_to_event_loop_via_call_soon_threadsafe() -> "None":
    """Claim loss on the heartbeat thread invokes publish_claim_lost and on_claim_lost on the event loop thread."""
    clear_task_registry()

    @task("tasks.heartbeat.threaded_claim_lost")
    async def threaded_claim_lost() -> "str":
        return "ok"

    main_thread_ident = threading.get_ident()
    callback_threads: "list[int]" = []
    seen_callbacks: "list[UUID]" = []
    publish_threads: "list[int]" = []

    def on_claim_lost(task_id: "UUID") -> "None":
        callback_threads.append(threading.get_ident())
        seen_callbacks.append(task_id)

    class _TrackedService(QueueService):
        async def publish_claim_lost(
            self,
            record: "QueuedTaskRecord",
            *,
            phase: "str",
            task_context: "object" = None,
            worker_id: "str | None" = None,
            expected_retry_count: "int | None" = None,
        ) -> "QueuedTaskRecord":
            publish_threads.append(threading.get_ident())
            return await super().publish_claim_lost(
                record,
                phase=phase,
                task_context=task_context,  # type: ignore[arg-type]
                worker_id=worker_id,
                expected_retry_count=expected_retry_count,
            )

    config = QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external", threaded_heartbeat=True))
    async with _TrackedService(config) as service:
        result = await service.enqueue(threaded_claim_lost)
        claimed, _ = await service.claim_task(result.id)
        assert claimed is not None

        manager = WorkerHeartbeatManager(
            service,
            interval=0.02,
            miss_threshold=1,
            worker_id="worker-threaded-loss",
            jitter_fraction=0.0,
            on_claim_lost=on_claim_lost,
            threaded=True,
        )
        manager.register(claimed.id, expected_retry_count=claimed.retry_count + 1)
        await manager.start()
        try:
            await wait_until(lambda: len(seen_callbacks) == 1, timeout=2.0)
            await asyncio.sleep(0.06)
        finally:
            await manager.aclose()

    assert seen_callbacks == [claimed.id]
    assert callback_threads == [main_thread_ident]
    assert publish_threads == [main_thread_ident]


async def test_threaded_aclose_runs_final_flush_and_closes_heartbeater_on_heartbeat_thread() -> "None":
    """aclose() stops the daemon thread and runs final flush + close on that same thread."""
    clear_task_registry()

    @task("tasks.heartbeat.threaded_aclose")
    async def threaded_aclose() -> "str":
        return "ok"

    call_threads: "list[tuple[str, int]]" = []

    class _SpyThreadedHeartbeater:
        def __init__(self, inner: "ThreadedHeartbeater") -> "None":
            self._inner = inner

        def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            call_threads.append(("touch", threading.get_ident()))
            return self._inner.touch_heartbeats(touches)

        def close(self) -> "None":
            call_threads.append(("close", threading.get_ident()))
            self._inner.close()

    class _SpyEphemeralBackend(EphemeralQueueBackend):
        def open_threaded_heartbeater(self) -> "ThreadedHeartbeater":
            return _SpyThreadedHeartbeater(super().open_threaded_heartbeater())

    with EphemeralServerContext(nonce="test-nonce"):
        config = QueueConfig(
            queue_backend="ephemeral", worker=WorkerConfig(placement="external", threaded_heartbeat=True)
        )
        backend = _SpyEphemeralBackend(config)
        async with QueueService(config, queue_backend=backend) as service:
            result = await service.enqueue(threaded_aclose)
            claimed, _ = await service.claim_task(result.id)
            assert claimed is not None

            manager = WorkerHeartbeatManager(
                service, interval=60.0, worker_id="worker-aclose", jitter_fraction=0.0, threaded=True
            )
            manager.register(claimed.id, expected_retry_count=claimed.retry_count)
            manager.record_beat(str(claimed.id), "final-flush")
            await manager.start()
            thread = manager._thread
            assert thread is not None
            assert thread.is_alive() is True
            heartbeat_thread_ident = thread.ident
            assert heartbeat_thread_ident is not None

            await manager.aclose()

            assert thread.is_alive() is False
            assert call_threads == [("touch", heartbeat_thread_ident), ("close", heartbeat_thread_ident)]
            assert manager._registrations == {}
            assert manager._beats == {}

            stored = await backend.get_task(claimed.id)
            assert stored is not None
            assert stored.metadata.get("progress_detail") == "final-flush"


async def test_threaded_start_fails_fast_on_unsupported_backend() -> "None":
    """Starting a threaded heartbeat manager fails fast when backend lacks threaded support."""
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=1.0, worker_id="worker-unsupported", threaded=True)

    with pytest.raises(QueueConfigurationError, match="does not support"):
        await manager.start()


def test_single_task_beat_sink_is_thread_safe_and_caps_detail() -> "None":
    """SingleTaskBeatSink safely updates, peeks, clears, and caps progress details."""
    task_id = uuid4()
    other_id = uuid4()
    sink = SingleTaskBeatSink(task_id)

    sink.record_beat(str(other_id), "ignored")
    assert sink.peek_detail() is None

    sink.record_beat(str(task_id), "x" * 300)
    assert sink.peek_detail() == "x" * 256

    sink.clear_detail("x" * 256)
    assert sink.peek_detail() is None


class FakeBackend:
    __slots__ = ("get_task_calls", "records", "touch_calls", "touch_results")

    def __init__(self, *, records: "Mapping[UUID, QueuedTaskRecord] | None" = None) -> "None":
        self.records = dict(records or {})
        self.touch_results: "list[HeartbeatTouchResult]" = []
        self.touch_calls: "list[list[HeartbeatTouch]]" = []
        self.get_task_calls: "list[UUID]" = []

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(list(touches))
        if self.touch_results:
            return self.touch_results.pop(0)
        return HeartbeatTouchResult(touched_task_ids={touch.task_id for touch in touches})

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        self.get_task_calls.append(task_id)
        return self.records.get(task_id)

    def open_threaded_heartbeater(self) -> "ThreadedHeartbeater":
        msg = "FakeBackend does not support threaded heartbeats"
        raise QueueConfigurationError(msg)


class BlockingBackend(FakeBackend):
    __slots__ = ("cancelled", "release_touch", "touch_started")

    def __init__(self) -> "None":
        super().__init__()
        self.touch_started = asyncio.Event()
        self.release_touch = asyncio.Event()
        self.cancelled = False

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(list(touches))
        if len(self.touch_calls) == 1:
            self.touch_started.set()
            try:
                await self.release_touch.wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise
        return HeartbeatTouchResult(touched_task_ids={touch.task_id for touch in touches})


class FakeService:
    __slots__ = ("backend", "claim_lost_calls", "config", "observability_runtime")

    def __init__(self, backend: "FakeBackend") -> "None":
        self.backend = backend
        self.config = SimpleNamespace(names=QueueNamespace(), queue_backend="memory")
        self.observability_runtime = FakeObservabilityRuntime()
        self.claim_lost_calls: "list[tuple[QueuedTaskRecord, str, str, int | None]]" = []

    def get_queue_backend(self) -> "FakeBackend":
        return self.backend

    async def publish_claim_lost(
        self, record: "QueuedTaskRecord", *, phase: "str", worker_id: "str", expected_retry_count: "int | None"
    ) -> "None":
        self.claim_lost_calls.append((record, phase, worker_id, expected_retry_count))


class FakeObservabilityRuntime:
    __slots__ = ("counters", "durations", "enabled", "gauges")

    def __init__(self) -> "None":
        self.enabled = True
        self.counters: "list[tuple[str, int, dict[str, str]]]" = []
        self.durations: "list[tuple[str, float, dict[str, str]]]" = []
        self.gauges: "list[tuple[str, int, dict[str, str]]]" = []

    def record_counter(self, name: "str", value: "int" = 1, *, attributes: "Mapping[str, str]") -> "None":
        self.counters.append((name, value, dict(attributes)))

    def record_duration(self, name: "str", seconds: "float", *, attributes: "Mapping[str, str]") -> "None":
        self.durations.append((name, seconds, dict(attributes)))

    def record_gauge_delta(self, name: "str", delta: "int" = 1, *, attributes: "Mapping[str, str]") -> "None":
        self.gauges.append((name, delta, dict(attributes)))


@pytest.mark.parametrize("failure_site", ["get_task", "publish_claim_lost"])
async def test_claim_lost_unregisters_and_invokes_callback_when_publish_fails(failure_site: "str") -> "None":
    """A get_task or publish_claim_lost error must still unregister and invoke on_claim_lost."""
    task_id = uuid4()
    record = QueuedTaskRecord(task_name="heartbeat.publish_fail", id=task_id, retry_count=0)

    class _FailingLookupBackend(FakeBackend):
        async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
            self.get_task_calls.append(task_id)
            if failure_site == "get_task":
                msg = "lookup failed"
                raise RuntimeError(msg)
            return self.records.get(task_id)

    class _FailingPublishService(FakeService):
        async def publish_claim_lost(
            self, record: "QueuedTaskRecord", *, phase: "str", worker_id: "str", expected_retry_count: "int | None"
        ) -> "None":
            if failure_site == "publish_claim_lost":
                msg = "publish failed"
                raise RuntimeError(msg)
            await super().publish_claim_lost(
                record, phase=phase, worker_id=worker_id, expected_retry_count=expected_retry_count
            )

    backend = _FailingLookupBackend(records={task_id: record})
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={task_id}))
    service = _FailingPublishService(backend)
    seen: "list[UUID]" = []
    manager = WorkerHeartbeatManager(
        service, interval=30, miss_threshold=1, worker_id="worker-a", jitter_fraction=0, on_claim_lost=seen.append
    )

    manager.register(task_id, expected_retry_count=0)
    await manager._tick()

    assert seen == [task_id]
    assert task_id not in manager._registrations
    failures = [
        name for name, _value, _attributes in service.observability_runtime.counters if name.endswith("failure")
    ]
    assert failures == ["litestar_queues.heartbeat.failure"]


async def test_missed_counter_emits_once_per_tick_with_total_count() -> "None":
    """Multiple misses in one tick emit a single missed counter with value equal to the miss count."""
    first, second, third = uuid4(), uuid4(), uuid4()
    backend = FakeBackend()
    backend.touch_results.append(HeartbeatTouchResult(missed_task_ids={first, second, third}))
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, miss_threshold=2, worker_id="worker-a", jitter_fraction=0)

    for task_id in (first, second, third):
        manager.register(task_id, expected_retry_count=0)
    await manager._tick()

    missed_entries = [
        (name, value)
        for name, value, _attributes in service.observability_runtime.counters
        if name == "litestar_queues.heartbeat.missed"
    ]
    assert missed_entries == [("litestar_queues.heartbeat.missed", 3)]


def test_threaded_missed_counter_emits_once_per_tick_with_total_count() -> "None":
    """Threaded ticks emit a single missed counter with value equal to the miss count."""
    first, second = uuid4(), uuid4()
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, miss_threshold=2, worker_id="worker-a", jitter_fraction=0)

    class _SyncMissHeartbeater:
        def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})

        def close(self) -> "None":
            return None

    manager._heartbeater = _SyncMissHeartbeater()
    manager.register(first, expected_retry_count=0)
    manager.register(second, expected_retry_count=0)
    manager._tick_threaded()

    missed_entries = [
        (name, value)
        for name, value, _attributes in service.observability_runtime.counters
        if name == "litestar_queues.heartbeat.missed"
    ]
    assert missed_entries == [("litestar_queues.heartbeat.missed", 2)]


async def test_claim_lost_does_not_unregister_reclaimed_newer_generation() -> "None":
    """A stale claim-loss notification must leave a newer generation registered and running."""
    task_id = uuid4()
    record = QueuedTaskRecord(task_name="heartbeat.reclaimed", id=task_id, retry_count=1)
    backend = FakeBackend(records={task_id: record})
    service = FakeService(backend)
    seen: "list[UUID]" = []
    manager = WorkerHeartbeatManager(
        service, interval=30, miss_threshold=1, worker_id="worker-a", jitter_fraction=0, on_claim_lost=seen.append
    )

    manager.register(task_id, expected_retry_count=2)
    await manager._publish_claim_lost(task_id, manager._registrations[task_id].__class__(expected_retry_count=1))

    assert seen == []
    assert task_id in manager._registrations
    assert manager._registrations[task_id].expected_retry_count == 2


async def test_snapshot_touches_sorts_by_task_id() -> "None":
    """Heartbeats are emitted in ascending task_id order regardless of registration order."""
    high_id = UUID("ffffffff-ffff-ffff-ffff-ffffffffffff")
    low_id = UUID("00000000-0000-0000-0000-000000000001")
    mid_id = UUID("80000000-0000-0000-0000-000000000000")
    backend = FakeBackend()
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)

    manager.register(high_id, expected_retry_count=0)
    manager.register(low_id, expected_retry_count=1)
    manager.register(mid_id, expected_retry_count=2)
    await manager._tick()

    assert [touch.task_id for touch in backend.touch_calls[0]] == [low_id, mid_id, high_id]


async def test_heartbeat_tick_preserves_newer_detail_written_during_in_flight_touch() -> "None":
    task_id = uuid4()

    class _ConcurrentBeatBackend(FakeBackend):
        __slots__ = ("_on_first_touch",)

        def __init__(self, on_first_touch: "Callable[[], None] | None") -> "None":
            super().__init__()
            self._on_first_touch = on_first_touch

        async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            if self._on_first_touch is not None:
                callback, self._on_first_touch = self._on_first_touch, None
                callback()
            return await super().touch_heartbeats(touches)

    manager_ref: "list[WorkerHeartbeatManager]" = []
    backend = _ConcurrentBeatBackend(lambda: manager_ref[0].record_beat(str(task_id), "step-2"))
    service = FakeService(backend)
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)
    manager_ref.append(manager)
    manager.register(task_id, expected_retry_count=0)
    manager.record_beat(str(task_id), "step-1")

    await manager._tick()
    await manager._tick()

    assert backend.touch_calls[0][0].metadata_patch == {"progress_detail": "step-1"}
    assert backend.touch_calls[1][0].metadata_patch == {"progress_detail": "step-2"}


def test_threaded_heartbeat_tick_preserves_newer_detail_written_during_in_flight_touch() -> "None":
    task_id = uuid4()
    seen_patches: "list[dict[str, str] | None]" = []
    manager_ref: "list[WorkerHeartbeatManager]" = []

    class _ConcurrentThreadedHeartbeater:
        def __init__(self) -> "None":
            self._first = True

        def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            seen_patches.append(dict(touches[0].metadata_patch) if touches[0].metadata_patch else None)
            if self._first:
                self._first = False
                manager_ref[0].record_beat(str(task_id), "threaded-step-2")
            return HeartbeatTouchResult(touched_task_ids={touch.task_id for touch in touches})

        def close(self) -> "None":
            return None

    service = FakeService(FakeBackend())
    manager = WorkerHeartbeatManager(service, interval=30, worker_id="worker-a", jitter_fraction=0)
    manager_ref.append(manager)
    manager._heartbeater = _ConcurrentThreadedHeartbeater()
    manager.register(task_id, expected_retry_count=0)
    manager.record_beat(str(task_id), "threaded-step-1")

    manager._tick_threaded()
    manager._tick_threaded()

    assert seen_patches == [{"progress_detail": "threaded-step-1"}, {"progress_detail": "threaded-step-2"}]


def test_single_task_beat_sink_clear_detail_preserves_newer_beat() -> "None":
    task_id = uuid4()
    sink = SingleTaskBeatSink(task_id)
    sink.record_beat(str(task_id), "step-1")
    inflight = sink.peek_detail()
    sink.record_beat(str(task_id), "step-2")

    sink.clear_detail(inflight)
    assert sink.peek_detail() == "step-2"

    sink.clear_detail("step-2")
    assert sink.peek_detail() is None
