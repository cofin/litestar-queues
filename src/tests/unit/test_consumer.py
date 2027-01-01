"""Unit tests for the click-free external-executor consumer core."""

import asyncio
import logging
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from types import ModuleType
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig, consumer, task
from litestar_queues import models as models_module
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.backends.memory import backend as memory_backend_module
from litestar_queues.consumer import (
    TaskExitCode,
    _completed_cleanly,
    _env_name,
    _heartbeat_loop,
    _recover_and_claim_stale_record,
    consume_one,
    run_task,
)
from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink, QueueEventsConfig
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.cloudrun import CloudRunExecutionConfig
from litestar_queues.models import HeartbeatTouchResult, QueuedTaskRecord
from litestar_queues.worker.heartbeat import SingleTaskBeatSink

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence
    from typing import Literal
    from uuid import UUID

    from litestar_queues.models import HeartbeatTouch

pytestmark = pytest.mark.anyio


class _NoopServiceContext:
    def __init__(self, service: "QueueService") -> "None":
        self.service = service

    async def __aenter__(self) -> "QueueService":
        return self.service

    async def __aexit__(self, *_exc_info: object) -> "None":
        return None


class _RecordingHeartbeatBackend(InMemoryQueueBackend):
    __slots__ = ("touch_calls",)

    def __init__(self) -> "None":
        super().__init__()
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        return await super().touch_heartbeats(touches)


class _BeatDetailRecordingBackend(InMemoryQueueBackend):
    """Records every heartbeat touch and signals once one carries beat detail."""

    __slots__ = ("beat_delivered", "touch_calls")

    def __init__(self) -> "None":
        super().__init__()
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []
        self.beat_delivered = asyncio.Event()

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        result = await super().touch_heartbeats(touches)
        if any(touch.metadata_patch for touch in touches):
            self.beat_delivered.set()
        return result


class _MultiTouchRecordingBackend(InMemoryQueueBackend):
    """Records heartbeat touches and signals once at least ``required`` occurred."""

    __slots__ = ("_required", "enough_touches", "touch_calls")

    def __init__(self, *, required: "int") -> "None":
        super().__init__()
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []
        self.enough_touches = asyncio.Event()
        self._required = required

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        if len(self.touch_calls) >= self._required:
            self.enough_touches.set()
        return await super().touch_heartbeats(touches)


class _DelayedClaimBackend(InMemoryQueueBackend):
    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        await asyncio.sleep(0.1)
        return await super().claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )


async def test_consume_one_claims_and_executes_persisted_record() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    @task("tasks.consumer")
    async def consumer_task(value: "int") -> "int":
        return value + 1

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_task.using(execution_backend="cloudrun"), 41)
        record = await queue_backend.get_task(result.id)
        assert record is not None
        exit_code = await consume_one(service, record.id)
        await result.refresh()

    assert exit_code == TaskExitCode.SUCCESS
    assert result.status == "completed"
    assert result.result == 42


async def test_consume_one_rejects_stale_external_attempt() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    @task("tasks.fenced-consumer")
    async def fenced_consumer() -> "None":
        return None

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(fenced_consumer.using(execution_backend="cloudrun"))
        reserved = await queue_backend.reserve_external_dispatch(
            result.id, "cloudrun", "sqs:1:1000:attempt", expected_retry_count=0
        )
        assert reserved is not None
        exit_code = await consume_one(
            service, result.id, expected_retry_count=1, expected_execution_ref="sqs:1:1000:attempt"
        )

    assert exit_code == TaskExitCode.CLAIM_LOST


async def test_consume_one_publishes_expiration_when_deadline_crosses_during_claim() -> "None":
    from litestar_queues import (
        EventDeliveryConfig,
        InMemoryQueueEventSink,
        QueueConfig,
        QueueEventsConfig,
        QueueService,
        task,
    )
    from litestar_queues.consumer import TaskExitCode, consume_one

    @task("tasks.consumer_claim_expiry")
    async def consumer_claim_expiry() -> "None":
        return None

    sink = InMemoryQueueEventSink()
    queue_backend = _DelayedClaimBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_claim_expiry.using(execution_backend="cloudrun"), expires_in=0.05)
        exit_code = await consume_one(service, result.id)
        stored = await queue_backend.get_task(result.id)

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert stored is not None
    assert stored.status == "expired"
    assert [event.type for event in sink.events] == ["task.expired"]


async def test_consume_one_claims_dispatched_record_after_queue_deadline() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    @task("tasks.consumer_dispatched_before_expiry")
    async def consumer_dispatched_before_expiry() -> "str":
        return "completed"

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(
            consumer_dispatched_before_expiry.using(execution_backend="cloudrun"), expires_in=0.5
        )
        await queue_backend.set_execution_ref(result.id, "cloudrun", "operations/accepted-before-deadline")
        await asyncio.sleep(0.55)

        exit_code = await consume_one(service, result.id)
        await result.refresh()

    assert exit_code == TaskExitCode.SUCCESS
    assert result.status == "completed"
    assert result.result == "completed"


async def test_run_task_loads_factory_before_neutral_task_id() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, run_task
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig

    @task("tasks.consumer_prefixed")
    async def consumer_prefixed(value: "int") -> "int":
        return value + 1

    queue_backend = InMemoryQueueBackend()
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend=CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", env_prefix="PREFIX", schedules_on_enqueue=False
        ),
    )
    factory_module = ModuleType("consumer_test_config_factory")
    sys.modules[factory_module.__name__] = factory_module
    try:
        async with QueueService(config, queue_backend=queue_backend) as service:
            factory_module.create_service = lambda: _NoopServiceContext(service)  # type: ignore[attr-defined]
            result = await service.enqueue(consumer_prefixed.using(execution_backend="cloudrun"), 41)
            record = await queue_backend.get_task(result.id)
            assert record is not None

            exit_code = await run_task(
                env={
                    "QUEUES_CONFIG_FACTORY": f"{factory_module.__name__}:create_service",
                    "QUEUES_TASK_ID": str(record.id),
                }
            )
            await result.refresh()
    finally:
        sys.modules.pop(factory_module.__name__, None)

    assert exit_code == TaskExitCode.SUCCESS
    assert result.status == "completed"
    assert result.result == 42


async def test_run_task_requires_config_factory() -> "None":
    from litestar_queues.consumer import TaskExitCode, run_task

    exit_code = await run_task(env={"QUEUES_TASK_ID": str(uuid4())})

    assert exit_code == TaskExitCode.MISSING_CONFIG_FACTORY


async def test_consume_one_returns_claim_lost_when_heartbeat_loses_ownership() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    heartbeat_seen = asyncio.Event()
    release_task = asyncio.Event()
    task_id: "UUID | None" = None

    @task("tasks.consumer_claim_lost")
    async def consumer_claim_lost() -> "str":
        assert task_id is not None
        stored = await queue_backend.get_task(task_id)
        assert stored is not None
        stored.status = "pending"
        stored.retry_count += 1
        stored.started_at = None
        stored.heartbeat_at = None
        heartbeat_seen.set()
        await release_task.wait()
        return "too late"

    queue_backend = _RecordingHeartbeatBackend()
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_claim_lost.using(execution_backend="cloudrun"), retries=1)
        task_id = result.id
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(heartbeat_seen.wait(), timeout=1)
        try:
            exit_code = await runner
        finally:
            release_task.set()
        stored = await queue_backend.get_task(result.id)

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert stored is not None
    assert stored.status == "pending"
    assert stored.retry_count == 1
    assert len(queue_backend.touch_calls) == 2
    assert queue_backend.touch_calls[0][0].task_id == result.id
    assert queue_backend.touch_calls[0][0].expected_retry_count == 0


async def test_run_task_missing_and_invalid_task_id() -> "None":
    from litestar_queues import QueueConfig, QueueService
    from litestar_queues.consumer import TaskExitCode, run_task

    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        missing = await run_task(service=service, env={})
        invalid = await run_task(service=service, env={"QUEUES_TASK_ID": "not-a-uuid"})

    assert missing == TaskExitCode.MISSING_TASK_ID
    assert invalid == TaskExitCode.INVALID_TASK_ID


async def test_consume_one_delivers_beat_detail_on_next_heartbeat_touch() -> "None":
    from litestar_queues import QueueConfig, QueueService, beat, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    ready = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.consumer_beat_detail")
    async def consumer_beat_detail() -> "str":
        beat("phase one")
        ready.set()
        await release.wait()
        return "ok"

    queue_backend = _BeatDetailRecordingBackend()
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_beat_detail.using(execution_backend="cloudrun"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(ready.wait(), timeout=1)
        await asyncio.wait_for(queue_backend.beat_delivered.wait(), timeout=1)
        release.set()
        exit_code = await runner
        stored = await queue_backend.get_task(result.id)

    delivered = [touch.metadata_patch for calls in queue_backend.touch_calls for touch in calls if touch.metadata_patch]
    assert exit_code == TaskExitCode.SUCCESS
    assert delivered == [{"progress_detail": "phase one"}]
    assert stored is not None
    assert stored.status == "completed"


async def test_consume_one_beat_detail_is_last_value_wins_and_capped_at_256() -> "None":
    from litestar_queues import QueueConfig, QueueService, beat, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    ready = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.consumer_beat_overwrite")
    async def consumer_beat_overwrite() -> "str":
        beat("row 1")
        beat("x" * 500)
        ready.set()
        await release.wait()
        return "ok"

    queue_backend = _BeatDetailRecordingBackend()
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_beat_overwrite.using(execution_backend="cloudrun"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(ready.wait(), timeout=1)
        await asyncio.wait_for(queue_backend.beat_delivered.wait(), timeout=1)
        release.set()
        exit_code = await runner

    delivered = [touch.metadata_patch for calls in queue_backend.touch_calls for touch in calls if touch.metadata_patch]
    assert exit_code == TaskExitCode.SUCCESS
    assert delivered == [{"progress_detail": "x" * 256}]


async def test_consume_one_clears_beat_detail_after_successful_touch() -> "None":
    from litestar_queues import QueueConfig, QueueService, beat, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    ready = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.consumer_beat_clear")
    async def consumer_beat_clear() -> "str":
        beat("only once")
        ready.set()
        await release.wait()
        return "ok"

    queue_backend = _MultiTouchRecordingBackend(required=2)
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_beat_clear.using(execution_backend="cloudrun"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(ready.wait(), timeout=1)
        await asyncio.wait_for(queue_backend.enough_touches.wait(), timeout=1)
        release.set()
        exit_code = await runner

    assert exit_code == TaskExitCode.SUCCESS
    assert queue_backend.touch_calls[0][0].metadata_patch == {"progress_detail": "only once"}
    assert queue_backend.touch_calls[1][0].metadata_patch is None


async def test_consume_one_without_beat_calls_stays_healthy_across_intervals() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    started = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.consumer_no_beat")
    async def consumer_no_beat() -> "str":
        started.set()
        await release.wait()
        return "ok"

    queue_backend = _MultiTouchRecordingBackend(required=3)
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_no_beat.using(execution_backend="cloudrun"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(started.wait(), timeout=1)
        await asyncio.wait_for(queue_backend.enough_touches.wait(), timeout=1)
        release.set()
        exit_code = await runner
        stored = await queue_backend.get_task(result.id)

    assert exit_code == TaskExitCode.SUCCESS
    assert len(queue_backend.touch_calls) >= 3
    assert all(touch.metadata_patch is None for calls in queue_backend.touch_calls for touch in calls)
    assert stored is not None
    assert stored.status == "completed"


class _RunningOnlyFailureBackend(InMemoryQueueBackend):
    """Refuses to fail a record nobody is holding.

    Every persistent backend behaves this way -- ``fail_task`` is a conditional
    update over a row that is still ``running`` -- and the in-memory backend is
    the one that does not, which is exactly why an ordering mistake here can
    pass the unit tier and strand records in production.
    """

    async def fail_task(
        self,
        task_id: "UUID",
        error: "str",
        *,
        retry: "bool" = True,
        expected_retry_count: "int | None" = None,
        retry_at: "datetime | None" = None,
        queued_at: "datetime | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "QueuedTaskRecord | None":
        current = await self.get_task(task_id)
        if current is None or current.status != "running":
            return None
        return await super().fail_task(
            task_id,
            error,
            retry=retry,
            expected_retry_count=expected_retry_count,
            retry_at=retry_at,
            queued_at=queued_at,
            expected_execution_ref=expected_execution_ref,
            expected_status=expected_status,
            clear_execution_ref=clear_execution_ref,
        )


async def test_an_unregistered_task_fails_durably_on_a_backend_that_needs_the_claim() -> "None":
    """A task name this process cannot resolve has to end the record, not skip it.

    Nothing polls a self-dispatching queue, so a record left pending here is a
    record that waits forever. The failure therefore has to be written under the
    claim, which means claiming before resolving the name.
    """
    from litestar_queues import QueueConfig, QueueService
    from litestar_queues.consumer import TaskExitCode, consume_one

    queue_backend = _RunningOnlyFailureBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.never_registered", max_retries=0)
        exit_code = await consume_one(service, record.id)
        stored = await queue_backend.get_task(record.id)

    assert exit_code == TaskExitCode.UNKNOWN_TASK
    assert stored is not None
    assert stored.status == "failed"
    assert stored.is_terminal


async def test_an_unregistered_task_that_someone_else_claimed_first_is_not_failed() -> "None":
    """Losing the claim means another owner decides this attempt's outcome."""
    from litestar_queues import QueueConfig, QueueService
    from litestar_queues.consumer import TaskExitCode, consume_one

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.never_registered_claimed", max_retries=0)
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        exit_code = await consume_one(service, record.id)
        stored = await queue_backend.get_task(record.id)

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert stored is not None
    assert stored.status == "running"


async def test_a_cancelled_consumer_reports_no_outcome_at_all() -> "None":
    """Cancelling the caller is not the queue deciding anything.

    A consumer that answered here would be telling its caller the delivery is
    settled while the record is still running. The cancellation has to reach the
    caller instead, so nothing is acknowledged.
    """
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import consume_one

    started = asyncio.Event()
    body_cancelled = asyncio.Event()

    @task("tasks.consumer_cancelled")
    async def consumer_cancelled() -> "None":
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            body_cancelled.set()
            raise

    queue_backend = _RecordingHeartbeatBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_cancelled.using(execution_backend="cloudrun"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(started.wait(), timeout=1)
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner
        stored = await queue_backend.get_task(record.id)

    assert body_cancelled.is_set()
    assert stored is not None
    assert stored.status == "running"
    assert stored.heartbeat_at is None


async def test_two_consumers_racing_one_record_run_the_task_once() -> "None":
    """At-least-once delivery is the transport's contract; running once is the queue's.

    Two consumer processes genuinely can hold the same delivery -- a response
    the transport never saw is re-sent while the first attempt is still
    running. Only one may execute the body and reach a terminal state; the
    other has to find out it lost and say so without touching the record.
    """
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    started = asyncio.Event()
    release = asyncio.Event()
    executions: "list[int]" = []

    @task("tasks.consumer_race")
    async def consumer_race() -> "None":
        executions.append(1)
        started.set()
        await release.wait()

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(consumer_race.using(execution_backend="cloudrun"))
        winner = asyncio.create_task(consume_one(service, result.id))
        await asyncio.wait_for(started.wait(), timeout=2)
        loser_code = await consume_one(service, result.id)
        release.set()
        winner_code = await asyncio.wait_for(winner, timeout=2)
        stored = await queue_backend.get_task(result.id)

    assert executions == [1]
    assert winner_code == TaskExitCode.SUCCESS
    assert loser_code == TaskExitCode.CLAIM_LOST
    assert stored is not None
    assert stored.status == "completed"
    assert stored.retry_count == 0
    assert stored.heartbeat_at is None


async def test_consumer_runtime_manages_dependency_provider() -> "None":
    import contextlib

    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, run_task

    class _LifecycleDependencyProvider:
        def __init__(self, order: "list[str]") -> "None":
            self.order = order

        async def open(self) -> "None":
            self.order.append("provider.open")

        async def close(self) -> "None":
            self.order.append("provider.close")

        from collections.abc import AsyncIterator

        from litestar_queues import Task, TaskExecutionContext
        from litestar_queues.models import QueuedTaskRecord

        def __call__(self, _task: "Any", _record: "Any", _context: "Any") -> "Any":
            @contextlib.asynccontextmanager
            async def _scope() -> "AsyncIterator[dict[str, object]]":
                self.order.append("provider.call")
                yield {}

            return _scope()

    order: "list[str]" = []

    @task("tasks.consumer_provider_test")
    async def consumer_provider_test() -> "str":
        order.append("task.run")
        return "ok"

    queue_backend = InMemoryQueueBackend()
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend="cloudrun",
        task_dependency_provider=cast("Any", _LifecycleDependencyProvider(order)),
    )

    factory_module = ModuleType("consumer_provider_test_factory")
    sys.modules[factory_module.__name__] = factory_module
    try:
        async with QueueService(config, queue_backend=queue_backend) as service:
            factory_module.create_service = lambda: QueueService(config, queue_backend=queue_backend)  # type: ignore[attr-defined]
            result = await service.enqueue(consumer_provider_test.using(execution_backend="cloudrun"))
            record = await queue_backend.get_task(result.id)
            assert record is not None

            order.clear()

            exit_code = await run_task(
                env={
                    "QUEUES_CONFIG_FACTORY": f"{factory_module.__name__}:create_service",
                    "QUEUES_TASK_ID": str(record.id),
                }
            )

            assert exit_code == TaskExitCode.SUCCESS
            assert order == ["provider.open", "provider.call", "task.run", "provider.close"]
    finally:
        sys.modules.pop(factory_module.__name__, None)


async def test_consume_one_recovers_and_executes_stale_running_record() -> "None":
    from datetime import datetime, timedelta

    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    executions: "list[int]" = []

    @task("tasks.consumer_stale_inline_recover", retries=1)
    async def stale_inline_recover(value: "int") -> "int":
        executions.append(value)
        return value * 2

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", stale_after=30.0),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(stale_inline_recover.using(execution_backend="cloudrun"), 21)
        claimed, _ = await service.claim_task(result.id)
        assert claimed is not None
        stored = await queue_backend.get_task(result.id)
        assert stored is not None
        stored.heartbeat_at = datetime.now(UTC) - timedelta(seconds=60)

        exit_code = await consume_one(service, result.id)
        await result.refresh()

    assert exit_code == TaskExitCode.SUCCESS
    assert executions == [21]
    assert result.status == "completed"
    assert result.result == 42


async def test_consume_one_keeps_execution_ref_when_recovering_its_own_stale_attempt() -> "None":
    """A container restarted inside the same execution stays linked to that execution."""
    observed: "list[str | None]" = []
    queue_backend = InMemoryQueueBackend()

    @task("tasks.consumer_stale_inline_ref", retries=1)
    async def stale_inline_ref() -> "None":
        current = await queue_backend.get_task(record.id)
        assert current is not None
        observed.append(current.execution_ref)

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", stale_after=30.0),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=queue_backend,
    ) as service:
        record = await queue_backend.enqueue(
            "tasks.consumer_stale_inline_ref", execution_backend="cloudrun", max_retries=1
        )
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-1", execution_profile="small")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        claimed.heartbeat_at = datetime.now(UTC) - timedelta(seconds=60)

        exit_code = await consume_one(service, record.id)
        stored = await queue_backend.get_task(record.id)

    assert exit_code == TaskExitCode.SUCCESS
    assert observed == ["executions/run-1"]
    assert stored is not None
    assert stored.execution_ref == "executions/run-1"
    assert stored.execution_profile == "small"


async def test_consume_one_recovers_and_fails_stale_running_record_without_retries() -> "None":
    from datetime import datetime, timedelta

    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one

    @task("tasks.consumer_stale_inline_fail", retries=0)
    async def stale_inline_fail() -> "str":
        return "unreachable"

    queue_backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", stale_after=30.0),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=queue_backend,
    ) as service:
        result = await service.enqueue(stale_inline_fail.using(execution_backend="cloudrun"))
        claimed, _ = await service.claim_task(result.id)
        assert claimed is not None
        stored = await queue_backend.get_task(result.id)
        assert stored is not None
        stored.heartbeat_at = datetime.now(UTC) - timedelta(seconds=60)

        exit_code = await consume_one(service, result.id)
        await result.refresh()

    assert exit_code == TaskExitCode.SUCCESS
    assert result.status == "failed"


@pytest.mark.parametrize("backend_kind", ["memory", "ephemeral"])
async def test_consume_one_threaded_heartbeat_keeps_alive_and_closes_on_heartbeat_thread(backend_kind: "str") -> "None":
    import threading
    import time
    from contextlib import nullcontext

    from litestar_queues import QueueConfig, QueueService, beat, task
    from litestar_queues.backends.ephemeral import EphemeralQueueBackend
    from litestar_queues.backends.ephemeral.server import EphemeralServerContext
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.task import clear_task_registry

    clear_task_registry()
    main_thread_ident = threading.get_ident()
    call_threads: "list[tuple[str, int]]" = []

    class _TrackedHeartbeater:
        def __init__(self, inner: "Any") -> "None":
            self._inner = inner

        def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            call_threads.append(("touch", threading.get_ident()))
            return cast("HeartbeatTouchResult", self._inner.touch_heartbeats(touches))

        def close(self) -> "None":
            call_threads.append(("close", threading.get_ident()))
            self._inner.close()

    class _TrackedMemoryBackend(InMemoryQueueBackend):
        def open_threaded_heartbeater(self) -> "Any":
            return _TrackedHeartbeater(super().open_threaded_heartbeater())

    class _TrackedEphemeralBackend(EphemeralQueueBackend):
        def open_threaded_heartbeater(self) -> "Any":
            return _TrackedHeartbeater(super().open_threaded_heartbeater())

    @task("tasks.consumer_threaded_alive")
    async def consumer_threaded_alive() -> "str":
        beat("step-1")
        time.sleep(0.18)  # noqa: ASYNC251 - intentionally block event loop to verify threaded heartbeat.
        return "ok"

    ctx = EphemeralServerContext(nonce="test-nonce") if backend_kind == "ephemeral" else nullcontext()
    with ctx:
        config = QueueConfig(
            worker=WorkerConfig(placement="external", heartbeat_interval=0.03, threaded_heartbeat=True),
            queue_backend=backend_kind,
            execution_backend="cloudrun",
        )
        backend: "Any" = _TrackedEphemeralBackend(config) if backend_kind == "ephemeral" else _TrackedMemoryBackend()
        async with QueueService(config, queue_backend=backend) as service:
            result = await service.enqueue(consumer_threaded_alive.using(execution_backend="cloudrun"))
            exit_code = await consume_one(service, result.id)
            stored = await backend.get_task(result.id)

    assert exit_code == TaskExitCode.SUCCESS
    assert stored is not None
    assert stored.status == "completed"
    assert stored.heartbeat_at is None
    assert stored.metadata.get("progress_detail") == "step-1"
    touch_calls = [item for item in call_threads if item[0] == "touch"]
    close_calls = [item for item in call_threads if item[0] == "close"]
    assert len(touch_calls) >= 2
    assert len(close_calls) == 1
    assert call_threads[-1][0] == "close"
    thread_idents = {tid for _, tid in call_threads}
    assert len(thread_idents) == 1
    assert main_thread_ident not in thread_idents


async def test_consume_one_threaded_heartbeat_returns_claim_lost() -> "None":
    import threading

    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink, QueueEventsConfig
    from litestar_queues.task import clear_task_registry

    clear_task_registry()
    started = asyncio.Event()
    first_touch = threading.Event()
    call_threads: "list[tuple[str, int]]" = []

    @task("tasks.consumer_threaded_claim_lost")
    async def consumer_threaded_claim_lost() -> "str":
        started.set()
        await asyncio.sleep(2.0)
        return "unreachable"

    class _TrackedClaimLostBackend(InMemoryQueueBackend):
        def open_threaded_heartbeater(self) -> "Any":
            inner = super().open_threaded_heartbeater()

            class _TrackedHeartbeater:
                def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
                    call_threads.append(("touch", threading.get_ident()))
                    first_touch.set()
                    return inner.touch_heartbeats(touches)

                def close(self) -> "None":
                    call_threads.append(("close", threading.get_ident()))
                    inner.close()

            return _TrackedHeartbeater()

    queue_backend = _TrackedClaimLostBackend()
    sink = InMemoryQueueEventSink()
    config = QueueConfig(
        worker=WorkerConfig(placement="external", heartbeat_interval=0.02, threaded_heartbeat=True),
        queue_backend="memory",
        execution_backend="cloudrun",
        events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
    )
    async with QueueService(config, queue_backend=queue_backend) as service:
        result = await service.enqueue(consumer_threaded_claim_lost.using(execution_backend="cloudrun"))
        runner = asyncio.create_task(consume_one(service, result.id))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.wait_for(asyncio.to_thread(first_touch.wait, 2.0), timeout=2.5)
        stored = await queue_backend.get_task(result.id)
        assert stored is not None
        stored.retry_count += 1

        exit_code = await asyncio.wait_for(runner, timeout=2.0)

    assert exit_code == TaskExitCode.CLAIM_LOST
    claim_lost_events = [event for event in sink.events if event.type == "task.claim_lost"]
    assert len(claim_lost_events) == 1
    assert claim_lost_events[0].payload.get("phase") == "heartbeat"
    assert call_threads[-1][0] == "close"
    assert len({tid for _, tid in call_threads}) == 1


async def test_consume_one_threaded_heartbeat_fails_fast_on_unsupported_backend() -> "None":
    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import consume_one
    from litestar_queues.exceptions import QueueConfigurationError
    from litestar_queues.task import clear_task_registry

    clear_task_registry()

    @task("tasks.consumer_threaded_unsupported")
    async def consumer_threaded_unsupported() -> "str":
        return "ok"

    class _UnsupportedBackend(InMemoryQueueBackend):
        def open_threaded_heartbeater(self) -> "Any":
            msg = "unsupported threaded heartbeater"
            raise QueueConfigurationError(msg)

    backend = _UnsupportedBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", threaded_heartbeat=True),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(consumer_threaded_unsupported.using(execution_backend="cloudrun"))
        with pytest.raises(QueueConfigurationError, match="unsupported threaded heartbeater"):
            await consume_one(service, result.id)


@pytest.mark.parametrize(("resident_only", "expected_count"), [(True, 1), (False, 2)])
async def test_consume_one_resident_only_schedule_reschedule_behavior(
    resident_only: "bool", expected_count: "int"
) -> "None":
    from datetime import datetime, timedelta

    from litestar_queues import QueueConfig, QueueService, task
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.task import clear_task_registry

    clear_task_registry()

    @task("tasks.consumer_scheduled_resident_check", interval=60, resident_only=resident_only)
    async def scheduled_job() -> "str":
        return "ok"

    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=backend,
    ) as service:
        scheduled = await service.initialize_schedules(include_resident_only=True)
        assert len(scheduled) == 1
        stored = await backend.get_task(scheduled[0].id)
        assert stored is not None
        stored.scheduled_at = datetime.now(UTC) - timedelta(seconds=1)
        exit_code = await consume_one(service, scheduled[0].id)
        all_records = await service.list_tasks(task_name="tasks.consumer_scheduled_resident_check")

    assert exit_code == TaskExitCode.SUCCESS
    assert len(all_records.items) == expected_count


def test_consumer_main_parses_flags_and_returns_int_exit_code(monkeypatch: "pytest.MonkeyPatch") -> "None":
    captured: "dict[str, object]" = {}

    async def fake_run_task(
        *,
        task_id: "str | None" = None,
        config_factory: "str | None" = None,
        task_modules: "str | None" = None,
        env: "object" = None,
    ) -> "TaskExitCode":
        captured["task_id"] = task_id
        captured["config_factory"] = config_factory
        captured["task_modules"] = task_modules
        captured["has_env"] = env is not None
        return TaskExitCode.SUCCESS

    monkeypatch.setattr(consumer, "run_task", fake_run_task)
    code = consumer.main([
        "--task-id",
        "00000000-0000-0000-0000-000000000001",
        "--config-factory",
        "pkg.mod:build",
        "--task-modules",
        "pkg.tasks_a,pkg.tasks_b",
    ])

    assert code == 0
    assert captured == {
        "task_id": "00000000-0000-0000-0000-000000000001",
        "config_factory": "pkg.mod:build",
        "task_modules": "pkg.tasks_a,pkg.tasks_b",
        "has_env": True,
    }


def test_consumer_module_entrypoint_is_click_free() -> "None":
    clean_env = {k: v for k, v in os.environ.items() if k not in {"QUEUES_TASK_ID", "QUEUES_CONFIG_FACTORY"}}
    main_result = subprocess.run(
        [sys.executable, "-m", "litestar_queues.consumer"], check=False, capture_output=True, text=True, env=clean_env
    )
    assert main_result.returncode == int(TaskExitCode.MISSING_TASK_ID), main_result.stderr

    click_check = subprocess.run(
        [sys.executable, "-c", "import sys; import litestar_queues.consumer; raise SystemExit('click' in sys.modules)"],
        check=False,
        capture_output=True,
        text=True,
        env=clean_env,
    )
    assert click_check.returncode == 0, click_check.stderr


async def test_run_task_explicit_empty_env_does_not_fall_back_to_os_environ(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    monkeypatch.setenv("QUEUES_CONFIG_FACTORY", "does_not_exist:factory")
    monkeypatch.setenv("QUEUES_TASK_ID", str(uuid4()))

    missing_task = await run_task(env={})
    missing_factory = await run_task(task_id=str(uuid4()), env={})

    assert missing_task == TaskExitCode.MISSING_TASK_ID
    assert missing_factory == TaskExitCode.MISSING_CONFIG_FACTORY


async def test_recover_and_claim_stale_record_skips_schedule_for_running_and_redispatches_siblings(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    @task("tasks.consumer_stale_sibling", retries=1)
    async def stale_sibling() -> "str":
        return "ok"

    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", stale_after=30.0),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=backend,
    ) as service:
        primary = await service.enqueue(stale_sibling.using(execution_backend="cloudrun"))
        sibling = await service.enqueue(stale_sibling.using(execution_backend="cloudrun"))
        claimed_primary, _ = await service.claim_task(primary.id)
        claimed_sibling, _ = await service.claim_task(sibling.id)
        assert claimed_primary is not None
        assert claimed_sibling is not None
        stale_time = datetime.now(UTC) - timedelta(seconds=60)
        stored_primary = await backend.get_task(primary.id)
        stored_sibling = await backend.get_task(sibling.id)
        assert stored_primary is not None
        assert stored_sibling is not None
        stored_primary.heartbeat_at = stale_time
        stored_sibling.heartbeat_at = stale_time

        redispatched: "list[list[UUID]]" = []
        scheduled: "list[UUID]" = []

        async def fake_redispatch(self: "QueueService", task_ids: "Sequence[UUID]") -> "None":
            del self
            redispatched.append(list(task_ids))

        async def fake_schedule(self: "QueueService", record: "QueuedTaskRecord") -> "QueuedTaskRecord":
            del self
            scheduled.append(record.id)
            return record

        original_get_task = service.get_task

        async def get_task_as_running(self: "QueueService", task_id: "UUID") -> "QueuedTaskRecord | None":
            del self
            record = await original_get_task(task_id)
            if record is not None and task_id == primary.id and record.status == "pending":
                record.status = "running"
                record.scheduled_at = datetime.now(UTC) + timedelta(minutes=5)
            return record

        monkeypatch.setattr(QueueService, "_redispatch_requeued_tasks", fake_redispatch)
        monkeypatch.setattr(QueueService, "schedule_persisted", fake_schedule)
        monkeypatch.setattr(QueueService, "get_task", get_task_as_running)
        claimed, exit_code = await _recover_and_claim_stale_record(
            service, claimed_primary, expected_retry_count=None, expected_execution_ref=None
        )

    assert redispatched == [[sibling.id]]
    assert scheduled == []
    assert claimed is None
    assert exit_code is None


async def test_consumer_heartbeat_loop_logs_and_continues_after_transient_error(
    caplog: "pytest.LogCaptureFixture",
) -> "None":
    task_id = uuid4()
    attempts = 0

    class _FlakyHeartbeatBackend(InMemoryQueueBackend):
        async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                msg = "transient db blip"
                raise RuntimeError(msg)
            return HeartbeatTouchResult(missed_task_ids={touches[0].task_id})

    backend = _FlakyHeartbeatBackend()
    sink = SingleTaskBeatSink(task_id)
    sink.record_beat(str(task_id), "still-here")
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external", heartbeat_interval=0.01), queue_backend="memory"),
        queue_backend=backend,
    ) as service:
        with caplog.at_level(logging.WARNING, logger="queues.consumer"):
            lost = not await asyncio.wait_for(
                _heartbeat_loop(service, task_id, expected_retry_count=0, beat_sink=sink), timeout=1.0
            )

    assert lost is True
    assert attempts == 3
    assert sink.peek_detail() == "still-here"
    assert "Consumer heartbeat touch failed" in caplog.text


@pytest.mark.parametrize("threaded", [False, True])
async def test_consume_one_does_not_report_claim_lost_when_execution_completed_cleanly(
    threaded: "bool", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    @task("tasks.consumer_clean_race")
    async def clean_race() -> "str":
        return "done"

    class _InstantLossBackend(InMemoryQueueBackend):
        async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})

        def open_threaded_heartbeater(self) -> "Any":
            class _LossHeartbeater:
                def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
                    return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})

                def close(self) -> "None":
                    return None

            return _LossHeartbeater()

    async def fake_heartbeat_loop(*_args: "object", **_kwargs: "object") -> "bool":
        return False

    original_wait = asyncio.wait

    async def wait_for_all(
        fs: "Any", timeout: "float | None" = None, return_when: "str" = asyncio.ALL_COMPLETED
    ) -> "Any":
        del return_when
        return await original_wait(fs, timeout=timeout, return_when=asyncio.ALL_COMPLETED)

    monkeypatch.setattr(consumer, "_heartbeat_loop", fake_heartbeat_loop)
    monkeypatch.setattr(asyncio, "wait", wait_for_all)

    backend = _InstantLossBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", heartbeat_interval=0.001, threaded_heartbeat=threaded),
            queue_backend="memory",
            execution_backend="cloudrun",
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(clean_race.using(execution_backend="cloudrun"))
        exit_code = await consume_one(service, result.id)
        await result.refresh()

    assert exit_code == TaskExitCode.SUCCESS
    assert result.status == "completed"


@pytest.mark.parametrize(("returned_status", "expected"), [("running", False), ("completed", True), ("pending", True)])
async def test_completed_cleanly_rejects_non_terminal_running_record(
    returned_status: "str", expected: "bool"
) -> "None":
    record = QueuedTaskRecord(task_name="tasks.status_check", status=cast("Any", returned_status))

    async def produce() -> "QueuedTaskRecord":
        return record

    execution_task = asyncio.create_task(produce())
    await execution_task

    assert _completed_cleanly(execution_task) is expected


def test_consumer_env_name_checks_secondary_cloudrun_backend() -> "None":
    config = QueueConfig(
        queue_backend="memory",
        execution_backend="local",
        execution_backends=(
            CloudRunExecutionConfig(
                project_id="test-project", job_name="worker", env_prefix="SECONDARY", schedules_on_enqueue=False
            ),
        ),
        worker=WorkerConfig(placement="external"),
    )

    assert _env_name(config, "TASK_MODULES") == "SECONDARY_TASK_MODULES"
    assert _env_name(config, "TASK_ID") == "QUEUES_TASK_ID"


class _FailingUnsealProtector:
    def seal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any]":
        del task_name
        return dict(kwargs)

    def unseal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any]":
        del task_name, kwargs
        msg = "unseal failed"
        raise RuntimeError(msg)


async def test_consume_one_unseal_failure_returns_failure_without_claim_lost() -> "None":
    @task("tasks.consumer_unseal_fail", interval=60, resident_only=True)
    async def consumer_unseal_fail() -> "str":
        return "ok"

    sink = InMemoryQueueEventSink()
    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            payload_protector=_FailingUnsealProtector(),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        ),
        queue_backend=backend,
    ) as service:
        scheduled = await service.initialize_schedules(include_resident_only=True)
        assert len(scheduled) == 1
        pending = await backend.get_task(scheduled[0].id)
        assert pending is not None
        pending.scheduled_at = datetime.now(UTC) - timedelta(seconds=1)
        exit_code = await consume_one(service, scheduled[0].id)
        stored = await backend.get_task(scheduled[0].id)
        page = await service.list_tasks(task_name="tasks.consumer_unseal_fail")

    assert exit_code == TaskExitCode.FAILURE
    assert stored is not None
    assert stored.status == "failed"
    assert page.total == 1
    event_types = [event.type for event in sink.events]
    assert "task.claim_lost" not in event_types
    assert "task.failed" in event_types


async def test_consume_one_unseal_failure_propagates_retry_dispatch_error(monkeypatch: "pytest.MonkeyPatch") -> "None":
    @task("tasks.consumer_unseal_retry_dispatch", retries=1)
    async def consumer_unseal_retry_dispatch(value: "str") -> "str":
        return value

    sink = InMemoryQueueEventSink()
    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            payload_protector=_FailingUnsealProtector(),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(
            consumer_unseal_retry_dispatch.using(execution_backend="cloudrun"), value="secret"
        )

        async def fail_dispatch(self: "QueueService", record: "QueuedTaskRecord") -> "QueuedTaskRecord":
            msg = "retry dispatch failed"
            raise QueueDispatchError(msg, task_id=record.id, committed=True)

        monkeypatch.setattr(QueueService, "schedule_persisted", fail_dispatch)
        with pytest.raises(QueueDispatchError, match="retry dispatch failed"):
            await consume_one(service, result.id)
        stored = await backend.get_task(result.id)

    assert stored is not None
    assert stored.status in {"pending", "scheduled"}
    assert stored.retry_count == 1
    assert "task.claim_lost" not in [event.type for event in sink.events]


class _AfterClaimMemoryBackend(InMemoryQueueBackend):
    """In-memory backend that invokes a callback right after a claim attempt."""

    def __init__(self) -> "None":
        super().__init__()
        self.after_claim: "Any" = None

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        result = await super().claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        if self.after_claim is not None:
            self.after_claim(task_id)
        return result


def _freeze_consumer_clock(monkeypatch: "pytest.MonkeyPatch") -> "list[datetime]":
    clock = [datetime.now(UTC)]

    class _Clock(datetime):
        @classmethod
        def now(cls, tz: "Any" = None) -> "_Clock":
            return cls.fromtimestamp(clock[0].timestamp(), tz)

    for module in (consumer, models_module, memory_backend_module):
        monkeypatch.setattr(module, "datetime", _Clock)
    return clock


@pytest.mark.parametrize("cross_during_claim", [False, True])
async def test_consume_one_skips_claim_lost_for_near_due_record(
    monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture", cross_during_claim: "bool"
) -> "None":
    """Near-due unclaimed records return ``CLAIM_LOST`` without emitting ``task.claim_lost``."""

    @task("tasks.consumer_near_due")
    async def near_due() -> "None":
        return None

    clock = _freeze_consumer_clock(monkeypatch)
    sink = InMemoryQueueEventSink()
    backend = _AfterClaimMemoryBackend()
    offset = timedelta(milliseconds=20) if cross_during_claim else timedelta(seconds=2)
    if cross_during_claim:

        def advance(_task_id: "UUID") -> "None":
            clock[0] += timedelta(milliseconds=50)

        backend.after_claim = advance

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(near_due.name, execution_backend="cloudrun", scheduled_at=clock[0] + offset)
        with caplog.at_level(logging.WARNING):
            exit_code = await consume_one(service, record.id)

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert "task.claim_lost" not in [event.type for event in sink.events]
    assert "Queue task ownership lost" not in caplog.text


@pytest.mark.parametrize(
    "case",
    [
        "far_future",
        "wrong_retry_count",
        "wrong_execution_ref",
        "dispatch_reservation",
        "expired_undispatched",
        "retry_count_changed",
    ],
)
async def test_consume_one_publishes_claim_lost_for_ineligible_future_record(
    monkeypatch: "pytest.MonkeyPatch", case: "str"
) -> "None":
    """Far-future, fenced-out, reserved, expired, and moved attempts still emit ``task.claim_lost``."""

    @task("tasks.consumer_ineligible_future")
    async def ineligible() -> "None":
        return None

    clock = _freeze_consumer_clock(monkeypatch)
    sink = InMemoryQueueEventSink()
    backend = _AfterClaimMemoryBackend()
    offset = timedelta(hours=1) if case == "far_future" else timedelta(seconds=2)
    expires_at = clock[0] - timedelta(seconds=1) if case == "expired_undispatched" else None
    expected_retry_count = 1 if case == "wrong_retry_count" else None
    expected_execution_ref = "pubsub:0:1:other" if case == "wrong_execution_ref" else None

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(
            ineligible.name, execution_backend="cloudrun", scheduled_at=clock[0] + offset, expires_at=expires_at
        )
        if case == "wrong_execution_ref":
            await backend.set_execution_ref(record.id, "cloudrun", "pubsub:0:1:current")
        elif case == "dispatch_reservation":
            await backend.set_execution_ref(
                record.id, "cloudrun", f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok"
            )
        elif case == "retry_count_changed":

            def bump_retry(task_id: "UUID") -> "None":
                backend._records[task_id].retry_count += 1

            backend.after_claim = bump_retry

        exit_code = await consume_one(
            service, record.id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )

    assert exit_code == TaskExitCode.CLAIM_LOST
    claim_lost = [event for event in sink.events if event.type == "task.claim_lost"]
    assert len(claim_lost) == 1
    assert claim_lost[0].payload["phase"] == "claim"


async def test_consume_one_waits_for_active_dispatch_reservation_and_claims_on_finalize(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """A due task holding an active dispatch reservation waits briefly and claims once finalized."""
    executed: "list[str]" = []

    @task("tasks.consumer_reservation_finalize")
    async def run_job() -> "str":
        executed.append("ran")
        return "done"

    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_WAIT_TIMEOUT", 1.0)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_INITIAL", 0.01)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_MAX", 0.02)

    sink = InMemoryQueueEventSink()
    backend = InMemoryQueueBackend()
    reservation_ref = f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok-live"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(run_job.name, execution_backend="cloudrun")
        reserved = await backend.reserve_external_dispatch(record.id, "cloudrun", reservation_ref)
        assert reserved is not None

        async def finalize_soon() -> "None":
            await asyncio.sleep(0.03)
            finalized = await backend.finalize_external_dispatch(
                record.id, reservation_ref, "cloudrun", "projects/p/locations/l/jobs/j/executions/e-1"
            )
            assert finalized is not None

        finalize_task = asyncio.create_task(finalize_soon())
        exit_code = await consume_one(service, record.id)
        await finalize_task
        stored = await backend.get_task(record.id)

    assert exit_code == TaskExitCode.SUCCESS
    assert executed == ["ran"]
    assert stored is not None and stored.status == "completed"
    assert [event for event in sink.events if event.type == "task.claim_lost"] == []


async def test_consume_one_reclaims_when_reservation_finalizes_between_claim_and_recheck() -> "None":
    """If finalization lands right after the first missed claim, consume_one reclaims immediately."""

    @task("tasks.consumer_reservation_race")
    async def run_job() -> "str":
        return "ok"

    sink = InMemoryQueueEventSink()
    backend = _AfterClaimMemoryBackend()
    reservation_ref = f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok-race"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(run_job.name, execution_backend="cloudrun")
        assert await backend.reserve_external_dispatch(record.id, "cloudrun", reservation_ref) is not None

        def finalize_after_first_claim(task_id: "UUID") -> "None":
            backend._records[task_id].execution_ref = "projects/p/locations/l/jobs/j/executions/e-race"
            backend.after_claim = None

        backend.after_claim = finalize_after_first_claim
        exit_code = await consume_one(service, record.id)
        stored = await backend.get_task(record.id)

    assert exit_code == TaskExitCode.SUCCESS
    assert stored is not None and stored.status == "completed"
    assert [event for event in sink.events if event.type == "task.claim_lost"] == []


@pytest.mark.parametrize(
    ("expired_record", "expected_exit", "expected_status"),
    [
        pytest.param(False, TaskExitCode.SUCCESS, "completed", id="released_due"),
        pytest.param(True, TaskExitCode.CLAIM_LOST, "expired", id="released_expired"),
    ],
)
async def test_consume_one_waits_for_released_dispatch_reservation(
    monkeypatch: "pytest.MonkeyPatch", expired_record: "bool", expected_exit: "TaskExitCode", expected_status: "str"
) -> "None":
    """Releasing a reservation lets consume_one claim a due record or expire an overdue one."""

    @task("tasks.consumer_reservation_release")
    async def run_job() -> "str":
        return "ok"

    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_WAIT_TIMEOUT", 1.0)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_INITIAL", 0.01)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_MAX", 0.02)

    sink = InMemoryQueueEventSink()
    backend = InMemoryQueueBackend()
    reservation_ref = f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok-rel"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(run_job.name, execution_backend="cloudrun")
        assert await backend.reserve_external_dispatch(record.id, "cloudrun", reservation_ref) is not None
        if expired_record:
            record.expires_at = datetime.now(UTC) - timedelta(seconds=1)

        async def release_soon() -> "None":
            await asyncio.sleep(0.02)
            released = await backend.release_external_dispatch(record.id, reservation_ref, "cloudrun")
            assert released is not None

        release_task = asyncio.create_task(release_soon())
        exit_code = await consume_one(service, record.id)
        await release_task
        stored = await backend.get_task(record.id)

    assert exit_code == expected_exit
    assert stored is not None and stored.status == expected_status
    assert [event for event in sink.events if event.type == "task.claim_lost"] == []
    if expired_record:
        assert [event.type for event in sink.events if event.type == "task.expired"] == ["task.expired"]


async def test_consume_one_times_out_when_dispatch_reservation_never_clears(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """An active reservation that stays stuck emits task.claim_lost after the bounded wait."""

    @task("tasks.consumer_reservation_timeout")
    async def run_job() -> "None":
        return None

    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_WAIT_TIMEOUT", 0.04)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_INITIAL", 0.01)
    monkeypatch.setattr(consumer, "_DISPATCH_RESERVATION_POLL_MAX", 0.02)

    sink = InMemoryQueueEventSink()
    backend = InMemoryQueueBackend()
    reservation_ref = f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok-stuck"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(run_job.name, execution_backend="cloudrun")
        assert await backend.reserve_external_dispatch(record.id, "cloudrun", reservation_ref) is not None

        exit_code = await consume_one(service, record.id)

    assert exit_code == TaskExitCode.CLAIM_LOST
    claim_lost = [event for event in sink.events if event.type == "task.claim_lost"]
    assert len(claim_lost) == 1
    assert claim_lost[0].payload["phase"] == "claim"


@pytest.mark.parametrize(
    "case",
    [
        "stale_reservation",
        "future_scheduled",
        "moved_to_running",
        "moved_to_terminal",
        "retry_count_changed",
        "explicit_expected_ref",
    ],
)
async def test_consume_one_does_not_wait_on_ineligible_reservation_states(
    monkeypatch: "pytest.MonkeyPatch", case: "str"
) -> "None":
    """Stale, future-scheduled, moved, and explicitly-fenced reservations return CLAIM_LOST without sleeping."""

    @task("tasks.consumer_reservation_no_wait")
    async def run_job() -> "None":
        return None

    sleep_calls: "list[float]" = []

    async def fail_if_slept(delay: "float") -> "None":
        sleep_calls.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fail_if_slept)

    sink = InMemoryQueueEventSink()
    backend = _AfterClaimMemoryBackend()
    scheduled_at = datetime.now(UTC) + timedelta(minutes=5) if case == "future_scheduled" else None
    expected_execution_ref = "executions/expected" if case == "explicit_expected_ref" else None

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue(run_job.name, execution_backend="cloudrun", scheduled_at=scheduled_at)
        reservation_ref = (
            f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}1:stale"
            if case == "stale_reservation"
            else f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:active"
        )
        await backend.set_execution_ref(record.id, "cloudrun", reservation_ref)

        if case == "moved_to_running":

            def move_to_live_running(task_id: "UUID") -> "None":
                backend._records[task_id].status = "running"
                backend._records[task_id].heartbeat_at = datetime.now(UTC)

            backend.after_claim = move_to_live_running
        elif case == "moved_to_terminal":
            backend.after_claim = lambda task_id: setattr(backend._records[task_id], "status", "cancelled")
        elif case == "retry_count_changed":

            def bump(task_id: "UUID") -> "None":
                backend._records[task_id].retry_count += 1

            backend.after_claim = bump

        exit_code = await consume_one(service, record.id, expected_execution_ref=expected_execution_ref)

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert sleep_calls == []
    assert len([event for event in sink.events if event.type == "task.claim_lost"]) == 1


class _ScriptedHeartbeatBackend(InMemoryQueueBackend):
    """Queue backend returning scripted HeartbeatTouchResult sequences for async and threaded paths."""

    __slots__ = ("_results", "touch_calls")

    def __init__(self, results: "Sequence[HeartbeatTouchResult]") -> "None":
        super().__init__()
        self._results = list(results)
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []

    def _next_result(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        if self._results:
            return self._results.pop(0)
        return HeartbeatTouchResult(touched_task_ids={touch.task_id for touch in touches})

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        return self._next_result(touches)

    def open_threaded_heartbeater(self) -> "Any":
        backend = self

        class _Heartbeater:
            def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
                return backend._next_result(touches)

            def close(self) -> "None":
                return None

        return _Heartbeater()


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("miss_threshold", [1, 2, 3])
async def test_consume_one_honors_heartbeat_miss_threshold(threaded: "bool", miss_threshold: "int") -> "None":
    """consume_one triggers claim loss only after heartbeat_miss_threshold consecutive misses."""
    release = asyncio.Event()

    @task("tasks.consumer_miss_threshold")
    async def wait_forever() -> "str":
        await release.wait()
        return "too late"

    class _CountingMissBackend(_ScriptedHeartbeatBackend):
        async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            self.touch_calls.append(tuple(touches))
            return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})

        def open_threaded_heartbeater(self) -> "Any":
            backend = self

            class _Heartbeater:
                def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
                    backend.touch_calls.append(tuple(touches))
                    return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})

                def close(self) -> "None":
                    return None

            return _Heartbeater()

    backend = _CountingMissBackend([])
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(
                placement="external",
                heartbeat_interval=0.01,
                heartbeat_miss_threshold=miss_threshold,
                threaded_heartbeat=threaded,
            ),
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(wait_forever.using(execution_backend="cloudrun"))
        try:
            exit_code = await asyncio.wait_for(consume_one(service, result.id), timeout=2.0)
        finally:
            release.set()

    assert exit_code == TaskExitCode.CLAIM_LOST
    assert len(backend.touch_calls) == miss_threshold


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("scenario", ["miss_then_touch_resets", "skipped_locked_rows"])
async def test_consume_one_handles_miss_reset_and_skipped_locked_heartbeats(
    threaded: "bool", scenario: "str"
) -> "None":
    """A touch resets consecutive misses, and skipped locked rows retain beat detail without claim loss."""
    from litestar_queues import beat

    release = asyncio.Event()
    beat_recorded = asyncio.Event()

    @task("tasks.consumer_heartbeat_semantics")
    async def work() -> "str":
        beat("checkpoint-1")
        beat_recorded.set()
        await release.wait()
        return "done"

    backend_holder: "dict[str, Any]" = {}

    class _ObservedScriptBackend(_ScriptedHeartbeatBackend):
        def _next_result(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
            result = super()._next_result(touches)
            if len(self.touch_calls) >= 5:
                loop = backend_holder["loop"]
                loop.call_soon_threadsafe(release.set)
            return result

    backend = _ObservedScriptBackend([])
    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(
                placement="external", heartbeat_interval=0.01, heartbeat_miss_threshold=2, threaded_heartbeat=threaded
            ),
        ),
        queue_backend=backend,
    ) as service:
        backend_holder["loop"] = asyncio.get_running_loop()
        result = await service.enqueue(work.using(execution_backend="cloudrun"))
        if scenario == "miss_then_touch_resets":
            backend._results.extend([
                HeartbeatTouchResult(missed_task_ids={result.id}),
                HeartbeatTouchResult(touched_task_ids={result.id}),
                HeartbeatTouchResult(missed_task_ids={result.id}),
                HeartbeatTouchResult(touched_task_ids={result.id}),
                HeartbeatTouchResult(touched_task_ids={result.id}),
            ])
        else:
            backend._results.extend([
                HeartbeatTouchResult(),
                HeartbeatTouchResult(),
                HeartbeatTouchResult(),
                HeartbeatTouchResult(touched_task_ids={result.id}),
                HeartbeatTouchResult(touched_task_ids={result.id}),
            ])
        exit_code = await asyncio.wait_for(consume_one(service, result.id), timeout=2.0)

    assert exit_code == TaskExitCode.SUCCESS
    assert len(backend.touch_calls) >= 5
    if scenario == "skipped_locked_rows":
        assert backend.touch_calls[2][0].metadata_patch == {"progress_detail": "checkpoint-1"}
        assert backend.touch_calls[3][0].metadata_patch == {"progress_detail": "checkpoint-1"}
        assert backend.touch_calls[4][0].metadata_patch is None


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("outcome", ["success", "failure", "cancelled"])
async def test_consume_one_guards_null_heartbeats_failure_in_teardown(
    threaded: "bool", outcome: "str", caplog: "pytest.LogCaptureFixture"
) -> "None":
    """null_heartbeats exceptions in teardown log a warning and preserve the primary outcome."""
    started = asyncio.Event()

    @task("tasks.consumer_null_heartbeat_guard")
    async def guarded_task() -> "str":
        started.set()
        if outcome == "failure":
            msg = "primary failure"
            raise RuntimeError(msg)
        if outcome == "cancelled":
            await asyncio.sleep(10)
        return "ok"

    class _FailingNullHeartbeatBackend(InMemoryQueueBackend):
        async def null_heartbeats(
            self, task_ids: "Sequence[UUID]", *, expected_retry_count: "int | None" = None
        ) -> "None":
            del task_ids, expected_retry_count
            msg = "db connection dropped"
            raise RuntimeError(msg)

    backend = _FailingNullHeartbeatBackend()
    config = QueueConfig(
        queue_backend="memory",
        execution_backend="cloudrun",
        worker=WorkerConfig(placement="external", heartbeat_interval=0.05, threaded_heartbeat=threaded),
    )
    async with QueueService(config, queue_backend=backend) as service:
        result = await service.enqueue(guarded_task.using(execution_backend="cloudrun"))
        with caplog.at_level(logging.WARNING, logger=config.names.logger("consumer")):
            if outcome == "cancelled":
                runner = asyncio.create_task(consume_one(service, result.id))
                await asyncio.wait_for(started.wait(), timeout=1.0)
                runner.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await runner
            else:
                exit_code = await consume_one(service, result.id)
                expected_exit = TaskExitCode.SUCCESS if outcome == "success" else TaskExitCode.FAILURE
                assert exit_code == expected_exit

    warnings = [
        record
        for record in caplog.records
        if "Clearing heartbeat during consumer teardown failed" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert isinstance(warnings[0].exc_info, tuple)
    assert warnings[0].exc_info[0] is RuntimeError
    assert getattr(warnings[0], "queue_task_id", None) == str(result.id)


@pytest.mark.parametrize("via_env", [False, True])
@pytest.mark.parametrize("scenario", ["import_error", "call_error", "bad_return", "config_error", "storage_error"])
async def test_run_task_exit_code_8_only_covers_factory_and_configuration_errors(
    monkeypatch: "pytest.MonkeyPatch", via_env: "bool", scenario: "str"
) -> "None":
    from litestar_queues._environment import CONFIG_FACTORY_ENV, TASK_ID_ENV
    from litestar_queues.consumer import _run_task
    from litestar_queues.exceptions import QueueConfigurationError

    class _FailingOpenContext:
        def __init__(self, error: "Exception") -> "None":
            self._error = error

        async def __aenter__(self) -> "Any":
            raise self._error

        async def __aexit__(self, *_exc: "object") -> "None":
            return None

    def _boom_factory() -> "Any":
        msg = "factory exploded"
        raise RuntimeError(msg)

    def _bad_return_factory() -> "None":
        return None

    def _config_error_open_factory() -> "Any":
        msg = "bad backend config"
        raise QueueConfigurationError(msg)

    def _storage_error_open_factory() -> "Any":
        msg = "database unreachable"
        return _FailingOpenContext(OSError(msg))

    factories: "dict[str, tuple[str, Any | None]]" = {
        "import_error": ("tests.unit.test_consumer:does_not_exist", None),
        "call_error": ("tests.unit.test_consumer:_test_factory", _boom_factory),
        "bad_return": ("tests.unit.test_consumer:_test_factory", _bad_return_factory),
        "config_error": (
            "tests.unit.test_consumer:_test_factory",
            lambda: _FailingOpenContext(QueueConfigurationError("bad")),
        ),
        "storage_error": ("tests.unit.test_consumer:_test_factory", _storage_error_open_factory),
    }
    factory_path, factory_fn = factories[scenario]
    if factory_fn is not None:
        monkeypatch.setattr("tests.unit.test_consumer._test_factory", factory_fn, raising=False)
    env = {TASK_ID_ENV: str(uuid4())}
    kwargs: "dict[str, Any]" = {"env": env}
    if via_env:
        env[CONFIG_FACTORY_ENV] = factory_path
    else:
        kwargs["config_factory"] = factory_path

    if scenario == "storage_error":
        with pytest.raises(OSError, match="database unreachable"):
            await _run_task(**kwargs)
    else:
        assert await _run_task(**kwargs) == TaskExitCode.MISSING_CONFIG_FACTORY
