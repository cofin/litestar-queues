"""Contract tests for the server-local ephemeral SQLite queue backend."""

import asyncio
import os
import sqlite3
import subprocess
import sys
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest

from litestar_queues import QueueConfig, WorkerConfig
from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX, ThreadedHeartbeater
from litestar_queues.backends.ephemeral import NONCE_ENV_VAR, EphemeralQueueBackend
from litestar_queues.backends.ephemeral import backend as ephemeral_backend_module
from litestar_queues.backends.ephemeral.codec import MAGIC, encode_payload, record_from_payload, record_to_payload
from litestar_queues.backends.ephemeral.schema import (
    SCHEMA_VERSION,
    EphemeralDatabaseError,
    connect,
    initialize_database,
)
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.events import EventHistoryConfig, QueueEvent, QueueEventActor
from litestar_queues.events.query import QueueEventQuery
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import HeartbeatTouch, HeartbeatTouchResult, QueuedTaskRecord, TaskListPage, TaskRequest
from tests.helpers._timing import MutableClock
from tests.integration._expiry_contract import assert_claim_many_preserves_expired_dispatch_reservation

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator, Sequence

    from litestar_queues.events import QueueEventLog
    from litestar_queues.models import TaskStatus

pytestmark = pytest.mark.anyio


@pytest.fixture
def server_context() -> "Iterator[EphemeralServerContext]":
    with EphemeralServerContext(nonce="test-nonce") as context:
        yield context


@pytest.fixture
async def backend(server_context: "EphemeralServerContext") -> "AsyncIterator[EphemeralQueueBackend]":
    del server_context
    instance = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral", worker=WorkerConfig(poll_interval=0.01)))
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


async def _second_backend() -> "EphemeralQueueBackend":
    instance = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))
    await instance.open()
    return instance


async def test_open_requires_a_server_owned_database() -> "None":
    backend = EphemeralQueueBackend(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))

    with pytest.raises(QueueConfigurationError, match="litestar run"):
        await backend.open()


async def test_open_rejects_a_nonce_from_another_invocation(server_context: "EphemeralServerContext") -> "None":
    del server_context
    os.environ[NONCE_ENV_VAR] = "a-different-invocation"
    backend = EphemeralQueueBackend(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))

    with pytest.raises(QueueConfigurationError, match="does not belong to this server invocation"):
        await backend.open()


async def test_capabilities_report_sqlite_poll(backend: "EphemeralQueueBackend") -> "None":
    capabilities = backend.capabilities

    assert capabilities.supports_worker_wakeups is True
    assert capabilities.wakeup_backend == "sqlite-poll"
    assert capabilities.wakeups_durable is False
    assert capabilities.supports_maintenance is True


async def test_enqueue_and_get_round_trip_every_field(backend: "EphemeralQueueBackend") -> "None":
    scheduled = datetime.now(UTC) + timedelta(hours=1)
    expires = scheduled + timedelta(hours=2)
    record = await backend.enqueue(
        "tasks.render",
        args=(1, "two"),
        kwargs={"three": [4]},
        queue="reports",
        priority=7,
        max_retries=3,
        scheduled_at=scheduled,
        expires_at=expires,
        key="report:1",
        execution_backend="local",
        metadata={"requested_by": "user-1"},
    )

    stored = await backend.get_task(record.id)

    assert stored is not None
    assert stored.id == record.id
    assert stored.task_name == "tasks.render"
    assert stored.args == (1, "two")
    assert stored.kwargs == {"three": [4]}
    assert stored.queue == "reports"
    assert stored.priority == 7
    assert stored.max_retries == 3
    assert stored.status == "scheduled"
    assert stored.scheduled_at == scheduled
    assert stored.expires_at == expires
    assert stored.key == "report:1"
    assert stored.metadata == {"requested_by": "user-1"}


async def test_enqueue_returns_the_active_record_for_a_duplicate_key(backend: "EphemeralQueueBackend") -> "None":
    first = await backend.enqueue("tasks.unique", key="only-one")
    second = await backend.enqueue("tasks.unique", key="only-one")

    assert second.id == first.id

    await backend.claim_task(first.id)
    await backend.complete_task(first.id)
    third = await backend.enqueue("tasks.unique", key="only-one")

    assert third.id != first.id


async def test_enqueue_many_preserves_order_and_reuses_active_keys(backend: "EphemeralQueueBackend") -> "None":
    existing = await backend.enqueue("tasks.batch", key="shared")
    expires = datetime.now(UTC) + timedelta(hours=1)

    records = await backend.enqueue_many([
        TaskRequest(task_name="tasks.batch", key="shared"),
        TaskRequest(task_name="tasks.batch", priority=2, expires_at=expires),
        TaskRequest(task_name="tasks.batch", priority=1),
    ])

    assert [record.task_name for record in records] == ["tasks.batch"] * 3
    assert records[0].id == existing.id
    assert records[1].priority == 2
    assert records[1].expires_at == expires

    stored = await backend.get_task(records[1].id)
    assert stored is not None
    assert stored.expires_at == expires


async def test_claim_orders_by_priority_then_creation(backend: "EphemeralQueueBackend") -> "None":
    low = await backend.enqueue("tasks.low", priority=0)
    high = await backend.enqueue("tasks.high", priority=10)

    claimed = await backend.claim_many(limit=2)

    assert [record.id for record in claimed] == [high.id, low.id]
    assert all(record.status == "running" for record in claimed)
    assert all(record.heartbeat_at is not None for record in claimed)


async def test_claim_task_skips_records_that_are_not_due(backend: "EphemeralQueueBackend") -> "None":
    future = await backend.enqueue("tasks.future", scheduled_at=datetime.now(UTC) + timedelta(hours=1))

    assert await backend.claim_task(future.id) is None


async def test_expired_record_is_hidden_and_fenced_at_claim(backend: "EphemeralQueueBackend") -> "None":
    expired = await backend.enqueue("tasks.expired", expires_at=datetime.now(UTC) - timedelta(seconds=1))
    available = await backend.enqueue("tasks.available")

    pending = await backend.list_pending(limit=10)
    claimed = await backend.claim_task(expired.id)
    stored = await backend.get_task(expired.id)

    assert [record.id for record in pending] == [available.id]
    assert claimed is None
    assert stored is not None
    assert stored.status == "expired"
    assert stored.completed_at is not None


def test_schema_version_bump_forces_rebuild(tmp_path: "Path") -> "None":
    from litestar_queues.backends.ephemeral.schema import SCHEMA_VERSION, connect, initialize_database, read_runtime

    path = tmp_path / "queue.sqlite3"

    conn = connect(path, create=True)
    conn.execute("CREATE TABLE queue_runtime (singleton INTEGER, schema_version INTEGER, invocation_nonce TEXT)")
    conn.execute("INSERT INTO queue_runtime VALUES (1, 1, 'old-nonce')")
    conn.execute("CREATE TABLE queue_task (id TEXT)")
    conn.close()

    initialize_database(path, nonce="new-nonce")

    runtime = read_runtime(path)
    assert runtime is not None
    v, n = runtime
    assert v == SCHEMA_VERSION
    assert n == "new-nonce"

    conn = connect(path, create=False)
    cur = conn.execute("PRAGMA table_info(queue_task)")
    cols = [r["name"] for r in cur.fetchall()]
    assert "task_name" in cols


async def test_claim_many_transitions_expired_records(backend: "EphemeralQueueBackend") -> "None":
    expired = await backend.enqueue("tasks.expired_batch", expires_at=datetime.now(UTC) - timedelta(seconds=1))
    available = await backend.enqueue("tasks.available_batch")

    claimed = await backend.claim_many(limit=10)
    stored = await backend.get_task(expired.id)

    assert [record.id for record in claimed] == [available.id]
    assert stored is not None
    assert stored.status == "expired"


async def test_claim_many_preserves_expired_dispatch_reservation(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr(ephemeral_backend_module, "_utc_now", clock)

    await assert_claim_many_preserves_expired_dispatch_reservation(backend, clock)


async def test_expire_overdue_is_bounded_idempotent_and_terminal(backend: "EphemeralQueueBackend") -> "None":
    past = datetime.now(UTC) - timedelta(seconds=1)
    records = [await backend.enqueue(f"tasks.expire_{index}", expires_at=past) for index in range(3)]

    first = await backend.expire_overdue(limit=2)
    second = await backend.expire_overdue(limit=2)
    third = await backend.expire_overdue(limit=2)
    statistics = await backend.get_statistics()
    removed = await backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1))

    assert [record.id for record in first] == [records[0].id, records[1].id]
    assert [record.id for record in second] == [records[2].id]
    assert third == []
    assert statistics.expired == 3
    assert removed == 3


async def test_complete_and_fail_respect_retry_fencing(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.fence", max_retries=1)
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    assert await backend.complete_task(record.id, expected_retry_count=99) is None

    failed = await backend.fail_task(record.id, "boom", expected_retry_count=claimed.retry_count)
    assert failed is not None
    assert failed.status == "pending"
    assert failed.retry_count == 1

    reclaimed = await backend.claim_task(record.id)
    assert reclaimed is not None
    terminal = await backend.fail_task(record.id, "boom again", expected_retry_count=reclaimed.retry_count)
    assert terminal is not None
    assert terminal.status == "failed"


async def test_complete_task_stores_the_result(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.result")
    await backend.claim_task(record.id)

    completed = await backend.complete_task(record.id, result={"rows": 3})

    assert completed is not None
    assert completed.status == "completed"
    assert completed.result == {"rows": 3}
    assert completed.heartbeat_at is None


async def test_cancel_task_and_cancel_tasks_filter_by_status(backend: "EphemeralQueueBackend") -> "None":
    pending = await backend.enqueue("tasks.cancel", queue="q1")
    running = await backend.enqueue("tasks.cancel", queue="q1")
    await backend.claim_task(running.id)

    assert await backend.cancel_task(pending.id) is True
    assert await backend.cancel_task(running.id) is False
    assert await backend.cancel_task(running.id, include_running=True) is True

    await backend.enqueue("tasks.cancel", queue="q2")
    assert await backend.cancel_tasks(queue="q2") == 1


async def test_touch_and_null_heartbeats(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.beat")
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    result = await backend.touch_heartbeats([
        HeartbeatTouch(task_id=record.id, expected_retry_count=0, metadata_patch={"progress": 50})
    ])
    assert result.touched_task_ids == {record.id}

    stale = await backend.touch_heartbeats([HeartbeatTouch(task_id=record.id, expected_retry_count=9)])
    assert stale.missed_task_ids == {record.id}

    stored = await backend.get_task(record.id)
    assert stored is not None
    assert stored.metadata["progress"] == 50

    await backend.null_heartbeats([record.id])
    cleared = await backend.get_task(record.id)
    assert cleared is not None
    assert cleared.heartbeat_at is None


async def test_requeue_stale_running_requeues_then_fails(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.stale", max_retries=1)
    await backend.claim_task(record.id)
    await backend.null_heartbeats([record.id])

    first = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    assert first.requeued == 1

    await backend.claim_task(record.id)
    await backend.null_heartbeats([record.id])
    second = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))

    assert second.failed == 1
    assert second.failed_task_ids == [record.id]


async def test_requeue_stale_running_honours_requeue_on_stale_false(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.no_requeue", max_retries=5, metadata={"requeue_on_stale": False})
    await backend.claim_task(record.id)
    await backend.null_heartbeats([record.id])

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))

    assert result.failed == 1
    assert result.handler_needed == 1
    assert result.handler_needed_task_ids == [record.id]


async def test_execution_reference_and_external_listing(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.remote")
    await backend.claim_task(record.id)

    await backend.set_execution_ref(record.id, "cloudrun", "jobs/1")
    running = await backend.list_running_external()
    assert [item.id for item in running] == [record.id]

    reassigned = await backend.set_execution_backend(record.id, "local")
    assert reassigned is not None
    assert reassigned.execution_ref is None
    assert await backend.list_running_external() == []


async def test_statistics_and_completed_listing(backend: "EphemeralQueueBackend") -> "None":
    done = await backend.enqueue("tasks.stats")
    await backend.claim_task(done.id)
    await backend.complete_task(done.id)
    await backend.enqueue("tasks.stats")

    statistics = await backend.get_statistics()
    assert statistics.completed == 1
    assert statistics.pending == 1

    completed = await backend.list_completed_by_task("tasks.stats")
    assert [record.id for record in completed] == [done.id]


async def test_cleanup_terminal_removes_only_old_terminal_records(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.cleanup")
    await backend.claim_task(record.id)
    await backend.complete_task(record.id)
    await backend.enqueue("tasks.cleanup")

    removed = await backend.cleanup_terminal(datetime.now(UTC) + timedelta(minutes=1))

    assert removed == 1
    assert await backend.get_task(record.id) is None


async def test_maintenance_ownership_is_token_fenced(backend: "EphemeralQueueBackend") -> "None":
    assert await backend.acquire_maintenance("sweep", "token-a", ttl=timedelta(minutes=5)) is True
    assert await backend.acquire_maintenance("sweep", "token-b", ttl=timedelta(minutes=5)) is False
    assert await backend.acquire_maintenance("sweep", "token-a", ttl=timedelta(minutes=5)) is True

    assert await backend.release_maintenance("sweep", "token-b") is False
    assert await backend.release_maintenance("sweep", "token-a") is True
    assert await backend.acquire_maintenance("sweep", "token-b", ttl=timedelta(minutes=5)) is True


async def test_reservations_have_one_winner(backend: "EphemeralQueueBackend") -> "None":
    task_id = uuid4()

    assert await backend.reserve_identity("forever", task_id=task_id, task_name="tasks.once") is None
    existing = await backend.reserve_identity("forever", task_id=uuid4(), task_name="tasks.once")
    assert existing is not None
    assert existing.task_id == task_id

    assert await backend.has_identity("forever") is not None
    assert await backend.reset_identity("forever", expected_task_id=uuid4()) is False
    assert await backend.reset_identity("forever", expected_task_id=task_id) is True
    assert await backend.has_identity("forever") is None


async def test_time_until_next_due_uses_the_earliest_scheduled_record(backend: "EphemeralQueueBackend") -> "None":
    assert await backend.time_until_next_due() is None

    await backend.enqueue("tasks.later", scheduled_at=datetime.now(UTC) + timedelta(seconds=120))
    remaining = await backend.time_until_next_due()

    assert remaining is not None
    assert 0 < remaining <= 120


async def test_clear_removes_every_row(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.clear")
    await backend.reserve_identity("k", task_id=record.id, task_name="tasks.clear")

    await backend.clear()

    assert await backend.get_task(record.id) is None
    assert await backend.has_identity("k") is None


async def test_wait_for_wakeups_returns_false_when_no_work_arrives(backend: "EphemeralQueueBackend") -> "None":
    assert await backend.wait_for_wakeups(timeout=0.05) is False


async def test_wait_for_wakeups_notices_another_instance_commit(backend: "EphemeralQueueBackend") -> "None":
    producer = await _second_backend()
    try:
        waiter = asyncio.ensure_future(backend.wait_for_wakeups(timeout=30.0))
        await producer.enqueue("tasks.cross_process")

        assert await asyncio.wait_for(waiter, timeout=2.0) is True
    finally:
        await producer.close()


async def test_wait_for_wakeups_cancellation_leaves_no_pending_read(backend: "EphemeralQueueBackend") -> "None":
    waiter = asyncio.ensure_future(backend.wait_for_wakeups(timeout=30.0))
    await asyncio.sleep(0.05)
    waiter.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiter

    await backend.close()


async def test_two_instances_share_one_keyed_winner(backend: "EphemeralQueueBackend") -> "None":
    other = await _second_backend()
    try:
        first, second = await asyncio.gather(
            backend.enqueue("tasks.race", key="one"), other.enqueue("tasks.race", key="one")
        )

        assert first.id == second.id
    finally:
        await other.close()


async def test_simultaneous_claim_many_returns_disjoint_rows(backend: "EphemeralQueueBackend") -> "None":
    other = await _second_backend()
    try:
        for index in range(6):
            await backend.enqueue("tasks.disjoint", priority=index)

        left, right = await asyncio.gather(backend.claim_many(limit=3), other.claim_many(limit=3))
        ids = [record.id for record in (*left, *right)]

        assert len(ids) == len(set(ids)) == 6
    finally:
        await other.close()


async def test_only_one_instance_wins_a_forever_reservation(backend: "EphemeralQueueBackend") -> "None":
    other = await _second_backend()
    try:
        results = await asyncio.gather(
            backend.reserve_identity("shared", task_id=uuid4(), task_name="tasks.once"),
            other.reserve_identity("shared", task_id=uuid4(), task_name="tasks.once"),
        )

        assert sum(1 for result in results if result is None) == 1
    finally:
        await other.close()


async def test_only_one_instance_wins_maintenance(backend: "EphemeralQueueBackend") -> "None":
    other = await _second_backend()
    try:
        results = await asyncio.gather(
            backend.acquire_maintenance("sweep", "token-a", ttl=timedelta(minutes=5)),
            other.acquire_maintenance("sweep", "token-b", ttl=timedelta(minutes=5)),
        )

        assert sum(1 for granted in results if granted) == 1
    finally:
        await other.close()


def test_codec_rejects_non_json_arguments() -> "None":
    with pytest.raises(QueueConfigurationError, match="JSON-serializable"):
        encode_payload({"value": object()})


def test_codec_error_never_leaks_the_rejected_value() -> "None":
    secret = "s3cret-token"

    with pytest.raises(QueueConfigurationError) as caught:
        encode_payload({"value": {secret: object()}})

    assert secret not in str(caught.value)


def test_codec_rejects_a_missing_magic_prefix() -> "None":
    with pytest.raises(EphemeralDatabaseError, match="unreadable"):
        record_from_payload(b'{"schema_version": 1}')


def test_codec_round_trips_a_record_with_every_field() -> "None":
    now = datetime.now(UTC)
    record = QueuedTaskRecord(
        task_name="tasks.round_trip",
        args=(1, None, "x"),
        kwargs={"a": {"b": [1, 2]}},
        queue="q",
        execution_backend="local",
        execution_profile="p",
        execution_ref="ref",
        status="running",
        priority=3,
        max_retries=2,
        retry_count=1,
        scheduled_at=now,
        expires_at=now,
        started_at=now,
        completed_at=now,
        heartbeat_at=now,
        result={"ok": True},
        error="err",
        key="k",
        metadata={"m": 1},
    )

    restored = record_from_payload(record_to_payload(record))

    assert restored == record


def test_payload_uses_the_private_magic_prefix() -> "None":
    assert record_to_payload(QueuedTaskRecord(task_name="tasks.magic")).startswith(MAGIC)


def _event_log(backend: "EphemeralQueueBackend", config: "EventHistoryConfig") -> "QueueEventLog":
    log = backend.get_event_log(config)
    assert log is not None
    return log


def _event(index: "int", *, second: "int | None" = None, task_name: "str" = "tasks.bounded") -> "QueueEvent":
    return QueueEvent(
        type="task.log",
        scope="task",
        task_id=f"task-{index}",
        task_name=task_name,
        sequence=index,
        payload={"index": index},
        occurred_at=datetime(2026, 1, 1, 0, 0, index if second is None else second, tzinfo=UTC),
    )


async def test_event_log_prunes_the_oldest_records_beyond_capacity(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig(memory_capacity=3))

    for index in range(5):
        await log.publish_event(_event(index))

    records = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items

    assert [record.detail["index"] for record in records] == [2, 3, 4]


async def test_event_log_prunes_by_sequence_when_timestamps_tie(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig(memory_capacity=2))

    for index in range(4):
        await log.publish_event(_event(index, second=0))

    records = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items

    assert [record.detail["index"] for record in records] == [2, 3]


async def test_event_log_filters_by_task_id_task_name_and_limit(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    for index in range(3):
        await log.publish_event(_event(index))
    await log.publish_event(_event(9, task_name="tasks.other"))

    by_id = (await log.query_events(QueueEventQuery(task_id="task-1"))).items
    by_name = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    limited = (await log.query_events(QueueEventQuery(task_name="tasks.bounded", limit=2))).items
    other = (await log.query_events(QueueEventQuery(task_name="tasks.other"))).items

    assert [record.detail["index"] for record in by_id] == [1]
    assert [record.detail["index"] for record in by_name] == [0, 1, 2]
    assert [record.detail["index"] for record in limited] == [0, 1]
    assert [record.detail["index"] for record in other] == [9]


async def test_event_log_round_trips_every_history_field(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    occurred = datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC)

    await log.publish_event(
        QueueEvent(
            type="task.progress",
            scope="task",
            id="event-1",
            task_id="task-1",
            task_name="tasks.detailed",
            queue="reports",
            worker_id="worker-1",
            execution_backend="local",
            execution_profile="profile",
            sequence=7,
            level="info",
            message="halfway",
            progress_current=2,
            progress_total=4,
            progress_percent=50.0,
            payload={"stage": "load", "duration_ms": 11},
            occurred_at=occurred,
        )
    )
    record = (await log.query_events(QueueEventQuery(task_name="tasks.detailed"))).items[0]

    assert record.event_id == "event-1"
    assert record.event_type == "task.progress"
    assert record.queue == "reports"
    assert record.worker_id == "worker-1"
    assert record.execution_backend == "local"
    assert record.execution_profile == "profile"
    assert record.stage == "load"
    assert record.level == "info"
    assert record.message == "halfway"
    assert record.detail == {"stage": "load", "duration_ms": 11}
    assert record.progress_current == 2.0
    assert record.progress_total == 4.0
    assert record.progress_percent == 50.0
    assert record.duration_ms == 11.0
    assert record.sequence == 7
    assert record.occurred_at == occurred


async def test_event_log_filters_by_actor(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    for index, actor in enumerate((
        QueueEventActor(type="user", id="u-1", name="Alice"),
        QueueEventActor(type="service", id="svc-1"),
        None,
    )):
        await log.publish_event(
            QueueEvent(
                type="task.log",
                scope="task",
                task_id=f"task-{index}",
                task_name="tasks.actor",
                sequence=index,
                actor=actor,
                payload={"index": index},
                occurred_at=datetime(2026, 1, 1, 0, 0, index, tzinfo=UTC),
            )
        )

    recorded = (await log.query_events(QueueEventQuery(task_name="tasks.actor"))).items
    assert [(record.actor_type, record.actor_id) for record in recorded] == [
        ("user", "u-1"),
        ("service", "svc-1"),
        (None, None),
    ]


async def test_event_log_cleanup_events_is_bounded_and_idempotent(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig(memory_capacity=3))
    for index in range(5):
        await log.publish_event(_event(index))
    cutoff = datetime(2026, 1, 1, 0, 0, 4, tzinfo=UTC)

    first_deleted = await log.cleanup_events(before=cutoff, limit=1)
    after_first = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    second_deleted = await log.cleanup_events(before=cutoff, limit=1)
    after_second = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    final_deleted = await log.cleanup_events(before=cutoff, limit=1)
    after_final = (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items

    assert first_deleted == 1
    assert [record.detail["index"] for record in after_first] == [3, 4]
    assert second_deleted == 1
    assert [record.detail["index"] for record in after_second] == [4]
    assert final_deleted == 0
    assert [record.detail["index"] for record in after_final] == [4]


async def test_backend_clear_clears_the_event_log(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    await log.publish_event(_event(0))

    await backend.clear()

    assert (await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items == []


async def test_event_log_flush_is_a_no_op(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    await log.publish_event(_event(0))

    await log.flush_events()

    assert len((await log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items) == 1


async def test_two_instances_publish_events_concurrently(backend: "EphemeralQueueBackend") -> "None":
    config = EventHistoryConfig(memory_capacity=100)
    other = await _second_backend()
    try:
        first = _event_log(backend, config)
        second = _event_log(other, config)

        await asyncio.gather(
            *(first.publish_event(_event(index)) for index in range(0, 20, 2)),
            *(second.publish_event(_event(index)) for index in range(1, 20, 2)),
        )
        records = (await first.query_events(QueueEventQuery(task_name="tasks.bounded"))).items

        assert sorted(record.detail["index"] for record in records) == list(range(20))
    finally:
        await other.close()


async def test_enqueue_rejects_metadata_that_is_not_json_serializable(backend: "EphemeralQueueBackend") -> "None":
    with pytest.raises(QueueConfigurationError, match="JSON-serializable"):
        await backend.enqueue("tasks.metadata", metadata={"handle": object()})


async def test_complete_task_rejects_a_result_that_is_not_json_serializable(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.result")
    await backend.claim_task(record.id)

    with pytest.raises(QueueConfigurationError, match="JSON-serializable"):
        await backend.complete_task(record.id, result=object())


async def test_publish_event_rejects_detail_that_is_not_json_serializable(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())

    with pytest.raises(QueueConfigurationError, match="JSON-serializable"):
        await log.publish_event(QueueEvent(type="task.log", scope="task", payload={"handle": object()}))


async def test_a_corrupt_payload_raises_the_database_error(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.corrupt")
    _write_raw_payload(backend.path, record.id, b'{"schema_version": 1}')

    with pytest.raises(EphemeralDatabaseError, match="unreadable"):
        await backend.get_task(record.id)


async def test_an_unknown_payload_schema_version_raises_the_database_error(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.version")
    _write_raw_payload(backend.path, record.id, encode_payload({"schema_version": 99}))

    with pytest.raises(EphemeralDatabaseError, match="unreadable"):
        await backend.get_task(record.id)


async def test_a_corrupt_payload_never_leaks_arguments_or_the_database_path(backend: "EphemeralQueueBackend") -> "None":
    credential = "postgres://user:s3cret-token@example.invalid/db"
    record = await backend.enqueue("tasks.secret", args=(credential,), metadata={"token": credential})
    _write_raw_payload(backend.path, record.id, b"not-a-payload")

    with pytest.raises(EphemeralDatabaseError) as caught:
        await backend.get_task(record.id)

    message = str(caught.value)
    assert credential not in message
    assert "s3cret-token" not in message
    assert backend.path not in message


async def test_a_locked_database_raises_the_database_error_after_the_busy_timeout(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    from litestar_queues.backends.ephemeral import schema

    monkeypatch.setattr(schema, "BUSY_TIMEOUT_MS", 25)
    blocker = sqlite3.connect(backend.path, isolation_level=None)
    blocker.execute("BEGIN EXCLUSIVE")
    try:
        with pytest.raises(EphemeralDatabaseError, match="busy"):
            await backend.enqueue("tasks.locked")
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()


def _delete_database(path: "str") -> "None":
    database = Path(path)
    for target in (database, database.with_name(f"{database.name}-wal"), database.with_name(f"{database.name}-shm")):
        target.unlink(missing_ok=True)


async def test_a_deleted_database_raises_the_database_error(backend: "EphemeralQueueBackend") -> "None":
    record = await backend.enqueue("tasks.missing")
    _delete_database(backend.path)

    with pytest.raises(EphemeralDatabaseError, match="no longer available"):
        await backend.enqueue("tasks.missing")

    with pytest.raises(EphemeralDatabaseError, match="no longer available"):
        await backend.get_task(record.id)


async def test_database_errors_never_leak_the_database_path(backend: "EphemeralQueueBackend") -> "None":
    _delete_database(backend.path)

    with pytest.raises(EphemeralDatabaseError) as caught:
        await backend.enqueue("tasks.missing")

    assert backend.path not in str(caught.value)


def _write_raw_payload(path: "str", task_id: "object", payload: "bytes") -> "None":
    connection = sqlite3.connect(path, isolation_level=None)
    try:
        connection.execute("UPDATE queue_task SET payload = ? WHERE id = ?", (payload, str(task_id)))
    finally:
        connection.close()


def test_the_ephemeral_backend_imports_no_optional_database_driver() -> "None":
    """Importing the backend must not load SQLSpec or any SQLite driver package."""
    code = """
import sys

from litestar_queues.backends.ephemeral import EphemeralQueueBackend

forbidden = [name for name in ("sqlspec", "aiosqlite", "psycopg", "asyncpg") if name in sys.modules]
assert not forbidden, forbidden
assert EphemeralQueueBackend.__name__ == "EphemeralQueueBackend"
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, text=True)

    assert result.returncode == 0, result.stderr


def test_the_ephemeral_sources_never_import_pickle_or_an_optional_database_package() -> "None":
    package = Path(__file__).resolve().parents[3] / "litestar_queues" / "backends" / "ephemeral"
    sources = {module.name: module.read_text(encoding="utf-8") for module in sorted(package.glob("*.py"))}

    offenders = {
        name: line.strip()
        for name, text in sources.items()
        for line in text.splitlines()
        if line.startswith(("import ", "from "))
        and any(banned in line for banned in ("pickle", "sqlspec", "aiosqlite", "sqlalchemy", "advanced_alchemy"))
    }

    assert offenders == {}
    assert set(sources) == {"__init__.py", "backend.py", "codec.py", "event_log.py", "schema.py", "server.py"}


async def test_dispatch_repair_candidates(backend: "EphemeralQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_dispatch_repair_candidates

    await assert_dispatch_repair_candidates(backend)


async def test_scheduled_execution_ref_contenders(backend: "EphemeralQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_contenders

    second = await _second_backend()
    try:
        await assert_scheduled_execution_ref_contenders(backend, second)
    finally:
        await second.close()


async def test_scheduled_execution_ref_rejects_mismatches(backend: "EphemeralQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_rejects_mismatches

    await assert_scheduled_execution_ref_rejects_mismatches(backend)


async def test_dispatch_repair_equal_timestamps_rotate(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    from uuid import UUID

    from tests.helpers._timing import MutableClock

    clock = MutableClock()
    monkeypatch.setattr("litestar_queues.backends.ephemeral.backend._utc_now", clock)
    for number in (3, 1, 2):
        await backend.enqueue("repair.equal", execution_backend="cloudtasks", id=UUID(int=number))
    clock.advance(timedelta(seconds=1))
    selected = [await backend.list_dispatch_repair_candidates("cloudtasks", limit=1) for _ in range(3)]
    assert [result.records[0].id for result in selected] == [UUID(int=number) for number in (1, 2, 3)]
    assert all(result.records[0].dispatch_checked_at == clock() for result in selected)


async def test_dispatch_repair_concurrent_marks_preserve_newest(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    record = await backend.enqueue("repair.clock", execution_backend="cloudtasks")
    newer = datetime.now(UTC) + timedelta(seconds=1)
    older = newer - timedelta(seconds=1)
    times = iter((newer, older))
    monkeypatch.setattr("litestar_queues.backends.ephemeral.backend._utc_now", lambda: next(times))
    results = await asyncio.gather(
        backend.list_dispatch_repair_candidates("cloudtasks", limit=1),
        backend.list_dispatch_repair_candidates("cloudtasks", limit=1),
    )
    assert all(result.examined == 1 for result in results)
    stored = await backend.get_task(record.id)
    assert stored is not None
    assert stored.dispatch_checked_at == newer


async def test_dispatch_repair_zero_does_not_open_database() -> "None":
    from litestar_queues.backends.base import DispatchRepairCandidates

    unopened = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))
    assert await unopened.list_dispatch_repair_candidates("cloudtasks", limit=0) == DispatchRepairCandidates()
    with pytest.raises(QueueConfigurationError, match="non-negative"):
        await unopened.list_dispatch_repair_candidates("cloudtasks", limit=-1)


async def test_dispatch_repair_marks_persist_across_instances(backend: "EphemeralQueueBackend") -> "None":
    first = await backend.enqueue("repair.first", execution_backend="cloudtasks")
    second = await backend.enqueue("repair.second", execution_backend="cloudtasks")
    selected = await backend.list_dispatch_repair_candidates("cloudtasks", limit=1)
    assert selected.records[0].id == first.id
    fresh = await _second_backend()
    try:
        next_pass = await fresh.list_dispatch_repair_candidates("cloudtasks", limit=1)
        assert next_pass.records[0].id == second.id
        await fresh.complete_task(first.id)
        stored = await fresh.get_task(first.id)
        assert stored is not None
        assert stored.dispatch_checked_at == selected.records[0].dispatch_checked_at
    finally:
        await fresh.close()


async def test_dispatch_repair_hydrates_only_selected_rows(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    for _ in range(5):
        await backend.enqueue("repair.bounded", execution_backend="cloudtasks")
    decoded = []
    original_decode = ephemeral_backend_module._decode

    def count_decodes(row: "sqlite3.Row") -> "QueuedTaskRecord":
        decoded.append(row)
        return original_decode(row)

    monkeypatch.setattr(ephemeral_backend_module, "_decode", count_decodes)
    result = await backend.list_dispatch_repair_candidates("cloudtasks", limit=1)
    assert len(decoded) == result.examined == 1


def test_dispatch_checked_at_codec_round_trip() -> "None":
    stamp = datetime(2026, 9, 7, 12, 0, tzinfo=timezone(timedelta(hours=2)))
    record = QueuedTaskRecord("repair.codec", dispatch_checked_at=stamp)
    restored = record_from_payload(record_to_payload(record))
    assert restored.dispatch_checked_at == stamp.astimezone(UTC)
    assert restored.dispatch_checked_at is not None
    assert restored.dispatch_checked_at.tzinfo == UTC


async def _seed_listing_records(
    backend: "EphemeralQueueBackend", clock: "MutableClock"
) -> "tuple[QueuedTaskRecord, QueuedTaskRecord, QueuedTaskRecord, QueuedTaskRecord, QueuedTaskRecord]":
    r1 = await backend.enqueue("tasks.send", queue="emails", key="k-1")
    await backend.claim_task(r1.id)
    completed = await backend.complete_task(r1.id, result={"ok": True})
    assert completed is not None
    clock.advance(timedelta(seconds=1))

    r2 = await backend.enqueue("tasks.render", queue="reports", key="k-2")
    clock.advance(timedelta(seconds=1))

    r3 = await backend.enqueue("tasks.send", queue="emails", key="k-3")
    await backend.claim_task(r3.id)
    failed = await backend.fail_task(r3.id, "boom", retry=False)
    assert failed is not None
    clock.advance(timedelta(seconds=1))

    r4 = await backend.enqueue("tasks.send", queue="emails", scheduled_at=clock() + timedelta(hours=1), key="k-4")
    clock.advance(timedelta(seconds=1))

    r5 = await backend.enqueue("tasks.audit", queue="emails", key="k-1")
    running = await backend.claim_task(r5.id)
    assert running is not None
    return completed, r2, failed, r4, running


def test_ephemeral_schema_creates_listing_indexes(tmp_path: "Path") -> "None":
    assert SCHEMA_VERSION == 6
    with EphemeralServerContext(nonce="nonce-listing-indexes") as context:
        connection = connect(context.path, create=False)
        try:
            index_names = {
                str(row["name"])
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'queue_task'"
                ).fetchall()
            }
            created_cols = [
                str(row["name"]) for row in connection.execute("PRAGMA index_info('ix_queue_task_created')")
            ]
            list_cols = [str(row["name"]) for row in connection.execute("PRAGMA index_info('ix_queue_task_list')")]
        finally:
            connection.close()

    assert {"ix_queue_task_created", "ix_queue_task_list"} <= index_names
    assert created_cols == ["created_at", "id"]
    assert list_cols == ["status", "queue", "created_at", "id"]

    upgrade_path = tmp_path / "upgrade_v5.sqlite3"
    conn = connect(upgrade_path, create=True)
    try:
        conn.execute("CREATE TABLE queue_runtime (singleton INTEGER, schema_version INTEGER, invocation_nonce TEXT)")
        conn.execute("INSERT INTO queue_runtime VALUES (1, 5, 'old-v5')")
        conn.execute("CREATE TABLE queue_task (id TEXT)")
    finally:
        conn.close()

    initialize_database(upgrade_path, nonce="v6-nonce")
    upgraded = connect(upgrade_path, create=False)
    try:
        upgraded_indexes = {
            str(row["name"])
            for row in upgraded.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'queue_task'"
            ).fetchall()
        }
    finally:
        upgraded.close()
    assert {"ix_queue_task_created", "ix_queue_task_list"} <= upgraded_indexes


@dataclass(frozen=True, slots=True)
class _ListCase:
    status: "TaskStatus | Sequence[TaskStatus] | None" = None
    queue: "str | None" = None
    task_name: "str | None" = None
    key: "str | None" = None
    limit: "int" = 50
    offset: "int" = 0
    expected_indices: "tuple[int, ...]" = ()
    expected_total: "int" = 0
    expected_has_more: "bool" = False


@pytest.mark.parametrize(
    "case",
    [
        _ListCase(
            status=("completed", "failed"),
            queue="emails",
            limit=1,
            offset=1,
            expected_indices=(0,),
            expected_total=2,
            expected_has_more=False,
        ),
        _ListCase(
            status=["failed", "completed", "failed"],
            queue="emails",
            limit=1,
            offset=0,
            expected_indices=(2,),
            expected_total=2,
            expected_has_more=True,
        ),
        _ListCase(status="pending", expected_indices=(1,), expected_total=1, expected_has_more=False),
        _ListCase(
            queue="emails",
            task_name="tasks.send",
            expected_indices=(3, 2, 0),
            expected_total=3,
            expected_has_more=False,
        ),
        _ListCase(key="k-1", expected_indices=(4, 0), expected_total=2, expected_has_more=False),
        _ListCase(limit=2, offset=0, expected_indices=(4, 3), expected_total=5, expected_has_more=True),
        _ListCase(limit=2, offset=2, expected_indices=(2, 1), expected_total=5, expected_has_more=True),
        _ListCase(limit=2, offset=4, expected_indices=(0,), expected_total=5, expected_has_more=False),
        _ListCase(limit=2, offset=5, expected_indices=(), expected_total=5, expected_has_more=False),
        _ListCase(queue="missing", expected_indices=(), expected_total=0, expected_has_more=False),
    ],
)
async def test_list_tasks_filters_and_paginates(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch", case: "_ListCase"
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr(ephemeral_backend_module, "_utc_now", clock)
    seeded = await _seed_listing_records(backend, clock)

    page = await backend.list_tasks(
        status=case.status,
        queue=case.queue,
        task_name=case.task_name,
        key=case.key,
        limit=case.limit,
        offset=case.offset,
    )

    assert [record.id for record in page.items] == [seeded[index].id for index in case.expected_indices]
    assert page.limit == case.limit
    assert page.offset == case.offset
    assert page.total == case.expected_total
    assert page.has_more is case.expected_has_more


async def test_list_tasks_breaks_equal_timestamp_ties_by_id_desc(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr(ephemeral_backend_module, "_utc_now", clock)
    await backend.enqueue("tasks.tie", id=UUID(int=2))
    await backend.enqueue("tasks.tie", id=UUID(int=1))
    await backend.enqueue("tasks.tie", id=UUID(int=3))

    page_one = await backend.list_tasks(limit=2, offset=0)
    page_two = await backend.list_tasks(limit=2, offset=2)

    assert [record.id for record in page_one.items] == [UUID(int=3), UUID(int=2)]
    assert page_one.total == 3
    assert page_one.has_more is True
    assert [record.id for record in page_two.items] == [UUID(int=1)]
    assert page_two.total == 3
    assert page_two.has_more is False


async def test_list_tasks_hydrates_only_the_requested_page_slice(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    await backend.enqueue_many([TaskRequest(task_name="tasks.slice")] * 5)
    decoded: "list[sqlite3.Row]" = []
    original_decode = ephemeral_backend_module._decode

    def count_decodes(row: "sqlite3.Row") -> "QueuedTaskRecord":
        decoded.append(row)
        return original_decode(row)

    monkeypatch.setattr(ephemeral_backend_module, "_decode", count_decodes)

    page = await backend.list_tasks(limit=2, offset=1)
    assert len(page.items) == 2
    assert page.total == 5
    assert page.has_more is True
    assert len(decoded) == 2

    decoded.clear()
    past_end = await backend.list_tasks(limit=2, offset=10)
    assert past_end.items == []
    assert past_end.total == 5
    assert past_end.has_more is False
    assert len(decoded) == 0

    no_match = await backend.list_tasks(queue="empty")
    assert no_match.items == []
    assert no_match.total == 0
    assert no_match.has_more is False
    assert len(decoded) == 0


@pytest.mark.parametrize("empty_status", [(), []])
async def test_list_tasks_empty_status_short_circuits_without_opening(empty_status: "Sequence[TaskStatus]") -> "None":
    unopened = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))

    page = await unopened.list_tasks(status=empty_status, limit=10, offset=3)

    assert page == TaskListPage(items=[], limit=10, offset=3, total=0)
    assert page.has_more is False


@pytest.mark.parametrize(
    ("status", "limit", "offset"),
    [
        (None, 0, 0),
        (None, -1, 0),
        (None, True, 0),
        (None, 10, -1),
        (None, 10, False),
        ("bogus", 10, 0),
        (["pending", "bogus"], 10, 0),
        (b"pending", 10, 0),
        (123, 10, 0),
        ((), 0, 0),
        ((), 10, -1),
    ],
)
async def test_list_tasks_rejects_invalid_query_before_opening(
    status: "object", limit: "object", offset: "object"
) -> "None":
    unopened = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))

    with pytest.raises(QueueConfigurationError):
        await unopened.list_tasks(status=status, limit=limit, offset=offset)  # type: ignore[arg-type]


async def test_list_tasks_requires_open_backend() -> "None":
    unopened = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))

    with pytest.raises(QueueConfigurationError, match="litestar run"):
        await unopened.list_tasks()


async def test_list_tasks_raises_database_error_without_leaking_path_when_deleted(
    backend: "EphemeralQueueBackend",
) -> "None":
    await backend.enqueue("tasks.missing")
    _delete_database(backend.path)

    with pytest.raises(EphemeralDatabaseError, match="no longer available") as caught:
        await backend.list_tasks()

    assert backend.path not in str(caught.value)


async def test_list_tasks_raises_database_error_without_leaking_path_on_corrupt_payload(
    backend: "EphemeralQueueBackend",
) -> "None":
    record = await backend.enqueue("tasks.corrupt")
    _write_raw_payload(backend.path, record.id, b"corrupt-payload")

    with pytest.raises(EphemeralDatabaseError, match="unreadable") as caught:
        await backend.list_tasks()

    assert backend.path not in str(caught.value)


def test_open_threaded_heartbeater_requires_open_backend() -> "None":
    unopened = EphemeralQueueBackend(QueueConfig(queue_backend="ephemeral"))

    with pytest.raises(QueueConfigurationError, match="litestar run"):
        unopened.open_threaded_heartbeater()


async def test_ephemeral_threaded_heartbeater_updates_sqlite_from_thread(backend: "EphemeralQueueBackend") -> "None":
    queued = await backend.enqueue("tasks.ephemeral_threaded")
    claimed = await backend.claim_task(queued.id)
    assert claimed is not None
    initial_heartbeat = claimed.heartbeat_at
    assert initial_heartbeat is not None
    await asyncio.sleep(0.02)

    heartbeater = backend.open_threaded_heartbeater()
    assert isinstance(heartbeater, ThreadedHeartbeater)
    outcomes: "list[HeartbeatTouchResult]" = []
    connection_states: "list[bool]" = []

    def run_heartbeat() -> "None":
        touch_result = heartbeater.touch_heartbeats([
            HeartbeatTouch(
                task_id=claimed.id,
                expected_retry_count=claimed.retry_count,
                metadata_patch={"progress_detail": {"phase": "upload", "percent": 50}},
            )
        ])
        connection_states.append(getattr(heartbeater, "_connection", None) is not None)
        heartbeater.close()
        heartbeater.close()
        connection_states.append(getattr(heartbeater, "_connection", None) is None)
        outcomes.append(touch_result)

    worker_thread = threading.Thread(target=run_heartbeat)
    worker_thread.start()
    worker_thread.join(timeout=5.0)
    assert not worker_thread.is_alive()

    assert connection_states == [True, True]
    assert len(outcomes) == 1
    result = outcomes[0]
    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == set()

    persisted = await backend.get_task(claimed.id)
    assert persisted is not None
    assert persisted.heartbeat_at is not None
    assert persisted.heartbeat_at > initial_heartbeat
    assert persisted.metadata["progress_detail"] == {"phase": "upload", "percent": 50}


@pytest.mark.parametrize("case", ["retry_mismatch", "pending", "missing"])
async def test_ephemeral_threaded_heartbeater_reports_missed_tasks(
    backend: "EphemeralQueueBackend", case: "str"
) -> "None":
    target_id = uuid4()
    expected_retry_count: "int | None" = 0
    if case in {"retry_mismatch", "pending"}:
        queued = await backend.enqueue("tasks.ephemeral_missed")
        target_id = queued.id
        if case == "retry_mismatch":
            claimed = await backend.claim_task(queued.id)
            assert claimed is not None
            expected_retry_count = claimed.retry_count + 1

    heartbeater = backend.open_threaded_heartbeater()
    outcomes: "list[HeartbeatTouchResult]" = []

    def run_heartbeat() -> "None":
        outcomes.append(
            heartbeater.touch_heartbeats([HeartbeatTouch(task_id=target_id, expected_retry_count=expected_retry_count)])
        )
        heartbeater.close()

    worker_thread = threading.Thread(target=run_heartbeat)
    worker_thread.start()
    worker_thread.join(timeout=5.0)
    assert not worker_thread.is_alive()

    assert len(outcomes) == 1
    result = outcomes[0]
    assert result.touched_task_ids == set()
    assert result.missed_task_ids == {target_id}


async def test_ephemeral_threaded_heartbeater_empty_touch_does_not_open_connection(
    backend: "EphemeralQueueBackend",
) -> "None":
    heartbeater = backend.open_threaded_heartbeater()

    result = heartbeater.touch_heartbeats([])
    assert getattr(heartbeater, "_connection", None) is None
    heartbeater.close()
    heartbeater.close()

    assert result.touched_task_ids == set()
    assert result.missed_task_ids == set()


async def test_claim_many_enforces_queue_limits_without_recursing(backend: "EphemeralQueueBackend") -> "None":
    await backend.enqueue_many([
        TaskRequest(task_name="tasks.zero", queue="blocked", priority=200),
        *(TaskRequest(task_name=f"tasks.email.{index}", queue="email", priority=100 - index) for index in range(70)),
        TaskRequest(task_name="tasks.reports.1", queue="reports", priority=1),
        TaskRequest(task_name="tasks.other.1", queue="other", priority=0),
    ])

    claimed, expired = await backend.claim_many_with_expired(
        limit=3, queue_limits={"blocked": 0, "email": 1, "reports": 1}
    )

    assert expired == []
    assert [record.task_name for record in claimed] == ["tasks.email.0", "tasks.reports.1", "tasks.other.1"]
    assert all(record.status == "running" for record in claimed)


async def test_requeue_stale_running_records_requeued_task_ids_and_respects_limit(
    backend: "EphemeralQueueBackend",
) -> "None":
    first = await backend.enqueue("tasks.stale.1", max_retries=1)
    second = await backend.enqueue("tasks.stale.2", max_retries=1)
    await backend.claim_task(first.id)
    await backend.claim_task(second.id)
    await backend.null_heartbeats([first.id, second.id])

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1), limit=1)

    expected_first = min(first.id, second.id, key=str)
    assert result.requeued == 1
    assert result.requeued_task_ids == [expected_first]


async def test_ephemeral_filtering_scans_past_reserved_rows_and_preserves_overdue_ref(
    backend: "EphemeralQueueBackend",
) -> "None":
    reserved = await backend.enqueue(
        "tasks.reserved", priority=100, execution_backend="cloudrun", expires_at=datetime.now(UTC) + timedelta(hours=1)
    )
    await backend.reserve_external_dispatch(reserved.id, "cloudrun", f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}1")
    eligible = await backend.enqueue("tasks.eligible", priority=1)
    overdue_with_ref = await backend.enqueue(
        "tasks.overdue_ref", execution_backend="cloudrun", expires_at=datetime.now(UTC) - timedelta(seconds=10)
    )
    await backend.set_execution_ref(overdue_with_ref.id, "cloudrun", "operations/accepted")
    overdue_plain = await backend.enqueue("tasks.overdue_plain", expires_at=datetime.now(UTC) - timedelta(seconds=1))

    pending = await backend.list_pending(limit=1)
    claimed, expired = await backend.claim_many_with_expired(limit=1)
    stored_ref = await backend.get_task(overdue_with_ref.id)

    assert [record.id for record in pending] == [eligible.id]
    assert [record.id for record in claimed] == [eligible.id]
    assert [record.id for record in expired] == [overdue_plain.id]
    assert stored_ref is not None
    assert stored_ref.status == "pending"


async def test_expire_overdue_scans_past_rows_with_execution_ref(backend: "EphemeralQueueBackend") -> "None":
    with_ref = await backend.enqueue(
        "tasks.ref", execution_backend="cloudrun", expires_at=datetime.now(UTC) - timedelta(seconds=10)
    )
    await backend.set_execution_ref(with_ref.id, "cloudrun", "operations/accepted")
    plain = await backend.enqueue("tasks.plain", expires_at=datetime.now(UTC) - timedelta(seconds=1))

    expired = await backend.expire_overdue(limit=1)

    assert [record.id for record in expired] == [plain.id]


async def test_get_tasks_chunks_queries_and_preserves_order(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    records = await backend.enqueue_many([TaskRequest(task_name=f"tasks.chunk.{index}") for index in range(505)])
    missing_id = uuid4()
    requested = [records[504].id, missing_id, records[0].id, records[504].id]
    connections = 0
    original_connect = connect

    def counting_connect(*args: "object", **kwargs: "object") -> "sqlite3.Connection":
        nonlocal connections
        connections += 1
        return original_connect(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(ephemeral_backend_module, "connect", counting_connect)

    fetched = await backend.get_tasks(requested)

    assert connections == 1
    assert [record.id for record in fetched] == [records[504].id, records[0].id, records[504].id]
    assert len(await backend.get_tasks([record.id for record in records])) == 505


async def test_enqueue_skips_wakeup_notification_for_duplicate_key(
    backend: "EphemeralQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    notified: "list[UUID]" = []

    async def record_notify(self: "EphemeralQueueBackend", record: "QueuedTaskRecord") -> "None":
        notified.append(record.id)

    monkeypatch.setattr(EphemeralQueueBackend, "notify_new_task", record_notify)

    first = await backend.enqueue("tasks.dedup", key="same")
    second = await backend.enqueue("tasks.dedup", key="same")

    assert second.id == first.id
    assert notified == [first.id]


async def test_wait_for_wakeups_wakes_immediately_on_same_process_notify(backend: "EphemeralQueueBackend") -> "None":
    waiter = asyncio.ensure_future(backend.wait_for_wakeups(timeout=5.0))
    await asyncio.sleep(0.01)
    await backend.notify_new_task(QueuedTaskRecord(task_name="tasks.wake"))

    assert await asyncio.wait_for(waiter, timeout=0.5) is True


async def test_event_log_normalizes_timezone_and_enforces_immutability(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig(memory_capacity=2))
    utc_time = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    offset_time = datetime(2026, 1, 1, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    await log.publish_event(
        QueueEvent(id="evt-1", type="task.log", scope="task", sequence=1, message="same", occurred_at=utc_time)
    )
    await log.publish_event(
        QueueEvent(id="evt-2", type="task.log", scope="task", sequence=2, message="other", occurred_at=offset_time)
    )
    await log.publish_event(
        QueueEvent(id="evt-1", type="task.log", scope="task", sequence=1, message="same", occurred_at=offset_time)
    )

    with pytest.raises(QueueConfigurationError, match="Conflicting immutable queue event history record"):
        await log.publish_event(
            QueueEvent(id="evt-1", type="task.log", scope="task", sequence=1, message="mutated", occurred_at=utc_time)
        )

    deleted = await log.cleanup_events(before=utc_time + timedelta(seconds=1), limit=1)
    remaining = (await log.query_events()).items
    assert deleted == 1
    assert [record.event_id for record in remaining] == ["evt-2"]


class _SampleState(StrEnum):
    READY = "ready"


async def test_event_log_stores_actor_and_deduplicates_rich_json_payloads(backend: "EphemeralQueueBackend") -> "None":
    log = _event_log(backend, EventHistoryConfig())
    occurred = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    rich_payload = {
        "ref_id": UUID("00000000-0000-4000-8000-000000000099"),
        "at": occurred,
        "amount": Decimal("12.50"),
        "pair": ("a", "b"),
        "state": _SampleState.READY,
    }
    first = QueueEvent(
        id="evt-rich",
        type="task.log",
        scope="task",
        actor=QueueEventActor(type="user", id="u-1"),
        payload=rich_payload,
        occurred_at=occurred,
    )
    await log.publish_event(first)
    await log.publish_event(first)

    with pytest.raises(QueueConfigurationError, match="Conflicting immutable queue event history record"):
        await log.publish_event(
            QueueEvent(
                id="evt-rich",
                type="task.log",
                scope="task",
                actor=QueueEventActor(type="user", id="u-1"),
                payload={**rich_payload, "amount": Decimal("99.00")},
                occurred_at=occurred,
            )
        )

    await log.publish_event(
        QueueEvent(
            id="evt-actor-none-id",
            type="task.log",
            scope="task",
            actor=QueueEventActor(type="user", id=None),
            occurred_at=occurred,
        )
    )

    with sqlite3.connect(backend.path) as conn:
        rows = dict(conn.execute("SELECT event_id, actor FROM queue_event").fetchall())
    assert rows["evt-rich"] == "user:u-1"
    assert rows["evt-actor-none-id"] is None


@pytest.mark.parametrize("limit", [0, -1])
async def test_requeue_stale_running_non_positive_limit_returns_empty(
    backend: "EphemeralQueueBackend", limit: "int"
) -> "None":
    record = await backend.enqueue("tasks.stale.non_positive", max_retries=1)
    assert await backend.claim_task(record.id) is not None

    recovered = await backend.requeue_stale_running(stale_after=timedelta(seconds=-1), limit=limit)

    assert recovered.requeued == 0
    assert recovered.failed == 0
    assert recovered.requeued_task_ids == []
    assert recovered.failed_task_ids == []


def test_initialize_database_quotes_table_names_and_skips_sqlite_internals(tmp_path: "Path") -> "None":
    path = tmp_path / "rebuild.sqlite3"
    conn = connect(path, create=True)
    try:
        conn.execute("CREATE TABLE queue_runtime (singleton INTEGER, schema_version INTEGER, invocation_nonce TEXT)")
        conn.execute("INSERT INTO queue_runtime VALUES (1, 1, 'old')")
        conn.execute('CREATE TABLE "weird-""table" (id INTEGER PRIMARY KEY AUTOINCREMENT)')
        conn.execute('INSERT INTO "weird-""table" DEFAULT VALUES')
    finally:
        conn.close()

    initialize_database(path, nonce="rebuilt")

    rebuilt = connect(path, create=False)
    try:
        tables = {
            str(row["name"])
            for row in rebuilt.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        }
    finally:
        rebuilt.close()
    assert 'weird-"table' not in tables
    assert "queue_task" in tables


def test_ephemeral_server_context_cleans_up_directory_if_open_fails(
    monkeypatch: "pytest.MonkeyPatch", tmp_path: "Path"
) -> "None":
    created_dir = tmp_path / "ephemeral-open-fail"
    created_dir.mkdir()

    def fake_mkdtemp(*_args: "object", **_kwargs: "object") -> "str":
        return str(created_dir)

    monkeypatch.setattr("litestar_queues.backends.ephemeral.server.tempfile.mkdtemp", fake_mkdtemp)

    def fail_open(*_args: "object", **_kwargs: "object") -> "int":
        msg = "disk full"
        raise OSError(msg)

    monkeypatch.setattr("litestar_queues.backends.ephemeral.server.os.open", fail_open)

    with pytest.raises(OSError, match="disk full"), EphemeralServerContext(nonce="fail-open"):
        pass

    assert not created_dir.exists()


async def test_ephemeral_backend_reconciliation_fences_on_fail_cancel_and_complete(
    backend: "EphemeralQueueBackend",
) -> "None":
    retryable = await backend.enqueue("tasks.preclaim_retry", execution_backend="cloudrun", max_retries=1)
    await backend.set_execution_ref(retryable.id, "cloudrun", "executions/run-1")

    assert (
        await backend.fail_task(
            retryable.id, "wrong-status", expected_retry_count=0, expected_execution_ref="executions/run-1"
        )
        is None
    )
    assert (
        await backend.fail_task(
            retryable.id,
            "wrong-ref",
            expected_retry_count=0,
            expected_execution_ref="executions/other",
            expected_status="unclaimed",
        )
        is None
    )
    retried = await backend.fail_task(
        retryable.id,
        "preclaim-oom",
        expected_retry_count=0,
        expected_execution_ref="executions/run-1",
        expected_status="unclaimed",
        clear_execution_ref=True,
    )
    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1
    assert retried.execution_ref is None

    cancellable = await backend.enqueue("tasks.preclaim_cancel", execution_backend="cloudrun")
    await backend.set_execution_ref(cancellable.id, "cloudrun", "executions/run-2")
    assert await backend.cancel_task(cancellable.id, expected_execution_ref="executions/other") is False
    assert await backend.cancel_task(cancellable.id, expected_execution_ref="executions/run-2") is True

    completable = await backend.enqueue("tasks.running_complete", execution_backend="cloudrun")
    await backend.set_execution_ref(completable.id, "cloudrun", "executions/run-3")
    claimed = await backend.claim_task(completable.id)
    assert claimed is not None
    assert (
        await backend.complete_task(
            completable.id, result="ok", expected_retry_count=0, expected_execution_ref="executions/other"
        )
        is None
    )
    completed = await backend.complete_task(
        completable.id, result="ok", expected_retry_count=0, expected_execution_ref="executions/run-3"
    )
    assert completed is not None
    assert completed.status == "completed"


@pytest.mark.parametrize("limit", [0, -1])
async def test_ephemeral_backend_non_positive_limits_return_empty(
    backend: "EphemeralQueueBackend", limit: "int"
) -> "None":
    record = await backend.enqueue("tasks.ephemeral_limits")
    await backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
    assert await backend.list_running_external(limit=limit) == []
    assert await backend.complete_task(record.id, result="ok") is not None
    assert await backend.list_completed_by_task("tasks.ephemeral_limits", limit=limit) == []
    assert await backend.cleanup_terminal(datetime.now(UTC) + timedelta(minutes=1), limit=limit) == 0
    assert await backend.get_task(record.id) is not None


async def test_ephemeral_backend_normalizes_naive_datetimes_and_guards_terminal_complete_and_overdue_reserve(
    backend: "EphemeralQueueBackend",
) -> "None":
    record = await backend.enqueue("tasks.ephemeral_naive")
    assert await backend.complete_task(record.id, result="ok") is not None
    assert await backend.complete_task(record.id, result="overwrite") is None

    naive_past = (datetime.now(UTC) - timedelta(minutes=1)).replace(tzinfo=None)
    naive_future = (datetime.now(UTC) + timedelta(minutes=1)).replace(tzinfo=None)
    assert len(await backend.list_completed_by_task("tasks.ephemeral_naive", since=naive_past, limit=10)) == 1
    assert await backend.cleanup_terminal(naive_future, limit=10) == 1

    overdue = await backend.enqueue(
        "tasks.ephemeral_overdue", execution_backend="cloudrun", expires_at=datetime.now(UTC) - timedelta(seconds=1)
    )
    assert await backend.reserve_external_dispatch(overdue.id, "cloudrun", "ref-1") is None
    still_pending = await backend.get_task(overdue.id)
    assert still_pending is not None
    assert still_pending.status == "pending"
    assert [item.id for item in await backend.expire_overdue()] == [overdue.id]


@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled", "expired"])
@pytest.mark.parametrize("retry", [True, False])
async def test_ephemeral_backend_fail_task_does_not_overwrite_terminal_records(
    backend: "EphemeralQueueBackend", terminal_status: "str", retry: "bool"
) -> "None":
    expires_at = datetime.now(UTC) - timedelta(seconds=1) if terminal_status == "expired" else None
    record = await backend.enqueue("tasks.ephemeral_terminal_fail", max_retries=2, expires_at=expires_at)

    if terminal_status == "completed":
        await backend.claim_task(record.id)
        assert await backend.complete_task(record.id, result="ok") is not None
    elif terminal_status == "failed":
        await backend.claim_task(record.id)
        assert await backend.fail_task(record.id, "original error", retry=False) is not None
    elif terminal_status == "cancelled":
        assert await backend.cancel_task(record.id) is True
    else:
        assert [item.id for item in await backend.expire_overdue()] == [record.id]

    before = await backend.get_task(record.id)
    assert before is not None

    assert await backend.fail_task(record.id, "late overwrite", retry=retry) is None
    after = await backend.get_task(record.id)
    assert after is not None
    assert after.status == terminal_status
    assert after.completed_at == before.completed_at
    assert after.retry_count == before.retry_count
    assert after.error == before.error
