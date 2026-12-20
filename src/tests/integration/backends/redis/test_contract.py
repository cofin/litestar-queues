"""Redis backend contract suite against a real Redis 7 container.

Covers real-server semantics: ZSET score filtering, HSET round-trip,
atomic token-checked Lua release, ZADD/zrem on stale-task recovery.
The fixtures (``redis_client`` + ``redis_backend``) live in this
directory's conftest.
"""

import asyncio
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest

pytest.importorskip("redis")

from litestar_queues import TaskRequest
from litestar_queues.backends import get_queue_backend_class, list_queue_backends
from litestar_queues.backends.redis import RedisBackendConfig
from litestar_queues.backends.redis import backend as redis_backend_module
from litestar_queues.backends.redis._codec import eval_script_raw, script_sha, serialize_datetime
from litestar_queues.models import HeartbeatTouch
from tests.helpers._timing import MutableClock
from tests.helpers.redis_protocol import wait_for_channel_subscribers
from tests.integration._expiry_contract import (
    assert_claim_many_preserves_expired_dispatch_reservation,
    assert_claim_many_reports_owned_expirations,
    assert_expire_overdue_transitions_and_reports,
    assert_expired_claim_is_fenced,
    assert_expiry_fences_retry_requeue,
    assert_external_dispatch_reservation_is_fenced,
    assert_finalized_dispatch_claims_after_queue_deadline,
    assert_future_deadline_is_claimable,
)
from tests.integration.backends._list_tasks_asserts import assert_list_tasks_filters_tie_breaks_and_paginates

if TYPE_CHECKING:
    from litestar_queues.backends.redis import RedisQueueBackend

pytestmark = pytest.mark.anyio


async def test_redis_expired_claim_is_fenced(redis_backend: "RedisQueueBackend") -> "None":
    await assert_expired_claim_is_fenced(redis_backend)


async def test_redis_expire_overdue_transitions_and_reports(redis_backend: "RedisQueueBackend") -> "None":
    await assert_expire_overdue_transitions_and_reports(redis_backend)


async def test_redis_claim_many_reports_owned_expirations(redis_backend: "RedisQueueBackend") -> "None":
    await assert_claim_many_reports_owned_expirations(redis_backend)


async def test_redis_expiry_fences_retry_requeue(redis_backend: "RedisQueueBackend") -> "None":
    await assert_expiry_fences_retry_requeue(redis_backend)


async def test_redis_future_deadline_is_claimable(redis_backend: "RedisQueueBackend") -> "None":
    await assert_future_deadline_is_claimable(redis_backend)


async def test_redis_external_dispatch_reservation_is_fenced(redis_backend: "RedisQueueBackend") -> "None":
    await assert_external_dispatch_reservation_is_fenced(redis_backend)


async def test_redis_external_attempt_operations_require_retry_and_reference_fences(
    redis_backend: "RedisQueueBackend",
) -> "None":
    record = await redis_backend.enqueue("tasks.redis.sqs-fences", execution_backend="sqs")
    first_ref = f"sqs:{record.retry_count}:1:{record.id}"
    second_ref = f"sqs:{record.retry_count}:2:{record.id}"

    assert await redis_backend.reserve_external_dispatch(record.id, "sqs", first_ref, expected_retry_count=1) is None
    assert await redis_backend.reserve_external_dispatch(record.id, "sqs", first_ref, expected_retry_count=0)
    assert await redis_backend.claim_task(record.id, expected_execution_ref=second_ref) is None
    assert await redis_backend.clear_execution_ref(record.id, 1, first_ref) is None
    assert await redis_backend.replace_execution_ref(record.id, 0, second_ref, first_ref) is None
    replaced = await redis_backend.replace_execution_ref(record.id, 0, first_ref, second_ref)
    assert replaced is not None and replaced.execution_ref == second_ref
    cleared = await redis_backend.clear_execution_ref(record.id, 0, second_ref)
    assert cleared is not None and cleared.execution_ref is None


async def test_redis_claim_many_preserves_expired_dispatch_reservation(
    redis_backend: "RedisQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr(redis_backend_module, "_utc_now", clock)

    await assert_claim_many_preserves_expired_dispatch_reservation(redis_backend, clock)


async def test_redis_finalized_dispatch_claims_after_queue_deadline(redis_backend: "RedisQueueBackend") -> "None":
    await assert_finalized_dispatch_claims_after_queue_deadline(redis_backend)


def test_top_level_litestar_queues_import_does_not_pull_in_redis_or_valkey() -> "None":
    """Importing ``litestar_queues`` must NOT import the redis or valkey clients."""
    code = """
import builtins
import sys

original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name in {"redis", "valkey"} or name.startswith(("redis.", "valkey.")):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import
import litestar_queues
from litestar_queues import InMemoryQueueBackend

assert "InMemoryQueueBackend" in litestar_queues.__all__
assert "RedisQueueBackend" not in litestar_queues.__all__
assert "ValkeyQueueBackend" not in litestar_queues.__all__
assert "redis" not in sys.modules
assert "valkey" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


def test_redis_valkey_backends_are_registered() -> "None":
    from litestar_queues.backends.redis import RedisQueueBackend
    from litestar_queues.backends.valkey import ValkeyQueueBackend

    assert get_queue_backend_class("redis") is RedisQueueBackend
    assert get_queue_backend_class("valkey") is ValkeyQueueBackend
    assert "redis" in list_queue_backends()
    assert "valkey" in list_queue_backends()


async def test_redis_backend_keeps_claim_fallback_without_batch_capability(
    redis_backend: "RedisQueueBackend",
) -> "None":
    """Redis must not advertise native batch claim yet still batch via the fallback.

    The sorted set is ordered by due time only, so a bounded atomic
    ``claim_many`` would require a ready-by-priority index migration. Until then
    the inherited ``claim_next`` loop must preserve priority ordering and hand
    each task to exactly one caller.
    """

    high = await redis_backend.enqueue("tasks.redis.batch.high", priority=10)
    mid = await redis_backend.enqueue("tasks.redis.batch.mid", priority=5)
    low = await redis_backend.enqueue("tasks.redis.batch.low", priority=1)

    claimed = await redis_backend.claim_many(limit=2)

    assert [record.id for record in claimed] == [high.id, mid.id]
    assert all(record.status == "running" for record in claimed)
    stored_low = await redis_backend.get_task(low.id)
    assert stored_low is not None
    assert stored_low.status == "pending"

    remaining = await redis_backend.claim_many(limit=5)
    assert [record.id for record in remaining] == [low.id]
    assert remaining[0].status == "running"
    assert await redis_backend.claim_many(limit=5) == []


async def test_redis_backend_deduplicates_active_keys_and_replaces_terminal_keys(
    redis_backend: "RedisQueueBackend",
) -> "None":
    first = await redis_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-1"}, key="sync:acct-1")
    duplicate = await redis_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert duplicate.id == first.id
    assert duplicate.kwargs == {"account_id": "acct-1"}

    await redis_backend.claim_task(first.id)
    await redis_backend.complete_task(first.id, result={"ok": True})
    replacement = await redis_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")
    keyed = await redis_backend.get_task_by_key("sync:acct-1")

    assert replacement.id != first.id
    assert replacement.kwargs == {"account_id": "acct-2"}
    assert keyed is not None
    assert keyed.id == replacement.id


async def test_redis_backend_claims_due_tasks_once_by_priority_and_filters_execution(
    redis_backend: "RedisQueueBackend",
) -> "None":
    later = datetime.now(UTC) + timedelta(minutes=5)

    low = await redis_backend.enqueue("tasks.low", priority=1, execution_backend="local")
    await redis_backend.enqueue("tasks.later", priority=100, scheduled_at=later, execution_backend="local")
    high = await redis_backend.enqueue("tasks.high", priority=10, execution_backend="cloudrun")

    local_pending = await redis_backend.list_pending(limit=10, execution_backend="local")
    cloud_pending = await redis_backend.list_pending(limit=10, execution_backend="cloudrun")

    assert [record.id for record in local_pending] == [low.id]
    assert [record.id for record in cloud_pending] == [high.id]

    claimed_results = await asyncio.gather(redis_backend.claim_task(high.id), redis_backend.claim_task(high.id))
    claimed = [record for record in claimed_results if record is not None]

    assert len(claimed) == 1
    assert claimed[0].id == high.id
    assert claimed[0].status == "running"
    assert claimed[0].started_at is not None
    stored_low = await redis_backend.get_task(low.id)
    assert stored_low is not None
    assert stored_low.status == "pending"


async def test_redis_backend_expires_pending_tasks(redis_backend: "RedisQueueBackend") -> "None":
    past = datetime.now(UTC) - timedelta(seconds=1)
    claim_overdue = await redis_backend.enqueue("tasks.redis.expired.claim", expires_at=past)
    sweep_overdue = await redis_backend.enqueue("tasks.redis.expired.sweep", expires_at=past)
    batch_overdue = await redis_backend.enqueue("tasks.redis.expired.batch", expires_at=past)
    live = await redis_backend.enqueue("tasks.redis.live", expires_at=datetime.now(UTC) + timedelta(hours=1))

    assert [record.id for record in await redis_backend.list_pending(limit=10)] == [live.id]
    assert await redis_backend.claim_task(claim_overdue.id) is None
    swept = await redis_backend.expire_overdue(limit=1)
    assert len(swept) == 1
    assert swept[0].id in {sweep_overdue.id, batch_overdue.id}
    assert [record.id for record in await redis_backend.claim_many(limit=10)] == [live.id]
    assert await redis_backend.expire_overdue(limit=1) == []

    stored = await redis_backend.get_task(claim_overdue.id)
    swept_stored = await redis_backend.get_task(sweep_overdue.id)
    batch_stored = await redis_backend.get_task(batch_overdue.id)
    statistics = await redis_backend.get_statistics()

    assert stored is not None
    assert stored.status == "expired"
    assert swept_stored is not None
    assert swept_stored.status == "expired"
    assert batch_stored is not None
    assert batch_stored.status == "expired"
    assert statistics.expired == 3
    assert await redis_backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1)) == 3


async def test_redis_enqueue_many_records_remain_claimable_when_batch_marker_is_dropped(
    redis_backend: "RedisQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    async def drop_marker(self: "RedisQueueBackend", records: "object") -> "None":
        del self, records

    monkeypatch.setattr(type(redis_backend), "notify_new_tasks", drop_marker)

    records = await redis_backend.enqueue_many([
        TaskRequest(task_name=f"tasks.batch.{index}", kwargs={"index": index}) for index in range(25)
    ])
    pending = await redis_backend.list_pending(limit=30)
    claimed = [await redis_backend.claim_task(record.id) for record in pending]

    assert [record.kwargs["index"] for record in records] == list(range(25))
    assert {record.id for record in pending} == {record.id for record in records}
    assert {record.id for record in claimed if record is not None} == {record.id for record in records}


async def test_redis_backend_retries_cancels_heartbeats_and_cleans_up(redis_backend: "RedisQueueBackend") -> "None":
    flaky = await redis_backend.enqueue("tasks.flaky", max_retries=1)

    await redis_backend.claim_task(flaky.id)
    retried = await redis_backend.fail_task(flaky.id, "first failure")
    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1

    await redis_backend.claim_task(flaky.id)
    failed = await redis_backend.fail_task(flaky.id, "second failure")
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error == "second failure"
    assert failed.completed_at is not None
    assert failed.heartbeat_at is None

    cancellable = await redis_backend.enqueue("tasks.cancel")
    assert await redis_backend.cancel_task(cancellable.id) is True
    assert await redis_backend.cancel_task(cancellable.id) is False

    running = await redis_backend.enqueue("tasks.running", execution_backend="cloudrun", max_retries=1)
    claimed = await redis_backend.claim_task(running.id)
    assert claimed is not None

    await redis_backend.set_execution_ref(claimed.id, "cloudrun", "jobs/abc-123", execution_profile="batch-small")
    await redis_backend.null_heartbeats([claimed.id])
    running_external = await redis_backend.list_running_external()
    stale_result = await redis_backend.requeue_stale_running(stale_after=timedelta(seconds=0))

    assert [record.id for record in running_external] == [claimed.id]
    assert running_external[0].execution_ref == "jobs/abc-123"
    assert stale_result.requeued == 1
    requeued = await redis_backend.get_task(claimed.id)
    assert requeued is not None
    assert requeued.status == "pending"
    assert requeued.retry_count == 1

    completed = await redis_backend.enqueue("tasks.completed")
    await redis_backend.claim_task(completed.id)
    completed_record = await redis_backend.complete_task(completed.id, result={"ok": True})
    assert completed_record is not None
    assert completed_record.heartbeat_at is None
    statistics = await redis_backend.get_statistics()
    completed_records = await redis_backend.list_completed_by_task("tasks.completed")
    cleanup_count = await redis_backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1))

    assert statistics.failed == 1
    assert statistics.cancelled == 1
    assert statistics.completed == 1
    assert [record.id for record in completed_records] == [completed.id]
    assert cleanup_count >= 3
    assert await redis_backend.get_task(completed.id) is None


async def test_redis_backend_touch_heartbeats_fences_and_merges_metadata(redis_backend: "RedisQueueBackend") -> "None":
    empty_result = await redis_backend.touch_heartbeats([])
    assert empty_result.touched_task_ids == set()
    assert empty_result.missed_task_ids == set()

    record = await redis_backend.enqueue("tasks.redis.heartbeat.metadata", max_retries=1, metadata={"existing": "kept"})
    claimed = await redis_backend.claim_task(record.id)
    assert claimed is not None

    result = await redis_backend.touch_heartbeats([
        HeartbeatTouch(task_id=claimed.id, expected_retry_count=claimed.retry_count + 1),
        HeartbeatTouch(
            task_id=claimed.id, expected_retry_count=claimed.retry_count, metadata_patch={"progress_detail": "row 5"}
        ),
    ])
    touched = await redis_backend.get_task(claimed.id)

    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == {claimed.id}
    assert touched is not None
    assert touched.metadata == {"existing": "kept", "progress_detail": "row 5"}


async def test_redis_backend_rejects_unserializable_results(redis_backend: "RedisQueueBackend") -> "None":
    record = await redis_backend.enqueue("tasks.unserializable")
    claimed = await redis_backend.claim_task(record.id)

    assert claimed is not None
    with pytest.raises(TypeError, match="Unsupported type"):
        await redis_backend.complete_task(record.id, result=object())

    stored = await redis_backend.get_task(record.id)
    assert stored is not None
    assert stored.status == "running"
    assert stored.result is None


async def test_redis_backend_claim_many_orders_by_priority_then_created(redis_backend: "RedisQueueBackend") -> "None":
    first_high = await redis_backend.enqueue("tasks.h1", priority=5)
    await asyncio.sleep(0.005)
    second_high = await redis_backend.enqueue("tasks.h2", priority=5)
    await asyncio.sleep(0.005)
    first_low = await redis_backend.enqueue("tasks.l1", priority=1)
    await asyncio.sleep(0.005)
    second_low = await redis_backend.enqueue("tasks.l2", priority=1)

    claimed = await redis_backend.claim_many(limit=4)

    assert [record.id for record in claimed] == [first_high.id, second_high.id, first_low.id, second_low.id]
    assert all(record.status == "running" for record in claimed)


async def test_redis_claim_many_enforces_queue_limits_in_script(
    redis_backend: "RedisQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Per-queue caps are applied inside the claim script, not by a generic fallback loop."""
    from litestar_queues.backends.base import BaseQueueBackend

    email_first = await redis_backend.enqueue("tasks.caps.email1", queue="email", priority=100)
    email_second = await redis_backend.enqueue("tasks.caps.email2", queue="email", priority=90)
    bulk = await redis_backend.enqueue("tasks.caps.bulk", queue="bulk", priority=50)
    reports = await redis_backend.enqueue("tasks.caps.reports", queue="reports", priority=1)

    def _fail(*args: "Any", **kwargs: "Any") -> "Any":
        del args, kwargs
        msg = "fell back to generic claim loop"
        raise AssertionError(msg)

    monkeypatch.setattr(BaseQueueBackend, "claim_many", _fail)
    monkeypatch.setattr(BaseQueueBackend, "claim_next", _fail)

    claimed = await redis_backend.claim_many(limit=4, queue_limits={"email": 1, "reports": 2})

    assert [record.id for record in claimed] == [email_first.id, bulk.id, reports.id]
    stored = await redis_backend.get_task(email_second.id)
    assert stored is not None
    assert stored.status == "pending"

    later = await redis_backend.claim_many(limit=4)
    assert [record.id for record in later] == [email_second.id]


async def test_redis_queue_filtered_claim_reaches_beyond_ready_window(redis_backend: "RedisQueueBackend") -> "None":
    """A queue-filtered claim finds records sitting far behind other queues' head-of-set traffic."""
    noise = [await redis_backend.enqueue(f"tasks.noise.{index}", queue="noise", priority=10) for index in range(40)]
    wanted = [await redis_backend.enqueue(f"tasks.wanted.{index}", queue="wanted", priority=1) for index in range(3)]

    claimed = await redis_backend.claim_many(limit=3, queues=("wanted",))

    assert {record.id for record in claimed} == {record.id for record in wanted}
    assert all(record.queue == "wanted" for record in claimed)
    assert all(record.status == "running" for record in claimed)
    for record in noise:
        stored = await redis_backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "pending"


async def test_redis_list_pending_orders_retries_behind_newer_work(redis_backend: "RedisQueueBackend") -> "None":
    """``list_pending`` ranks a retried record behind newer same-priority work."""
    old = await redis_backend.enqueue("tasks.fairness.old", priority=5, max_retries=3)
    await asyncio.sleep(0.005)
    newer = await redis_backend.enqueue("tasks.fairness.newer", priority=5, max_retries=3)

    assert await redis_backend.claim_task(old.id) is not None
    retried = await redis_backend.fail_task(old.id, "boom", retry=True, expected_retry_count=0)
    assert retried is not None
    assert retried.status == "pending"

    pending = await redis_backend.list_pending(limit=2)

    assert [record.id for record in pending] == [newer.id, old.id]


async def test_redis_backend_claim_many_filters_queue_and_execution_backend(
    redis_backend: "RedisQueueBackend",
) -> "None":
    match = await redis_backend.enqueue("tasks.match", queue="a", execution_backend="local")
    wrong_eb = await redis_backend.enqueue("tasks.wrong_eb", queue="a", execution_backend="cloudrun")
    wrong_queue = await redis_backend.enqueue("tasks.wrong_queue", queue="b", execution_backend="local")
    wrong_both = await redis_backend.enqueue("tasks.wrong_both", queue="b", execution_backend="cloudrun")

    claimed = await redis_backend.claim_many(limit=10, queues=("a",), execution_backend="local")

    assert [record.id for record in claimed] == [match.id]
    for other in (wrong_eb, wrong_queue, wrong_both):
        stored = await redis_backend.get_task(other.id)
        assert stored is not None
        assert stored.status == "pending"


async def test_redis_backend_claim_many_promotes_due_scheduled(redis_backend: "RedisQueueBackend") -> "None":
    soon = datetime.now(UTC) + timedelta(milliseconds=200)
    far = datetime.now(UTC) + timedelta(minutes=5)
    due_soon = await redis_backend.enqueue("tasks.soon", scheduled_at=soon)
    scheduled_far = await redis_backend.enqueue("tasks.far", scheduled_at=far)
    await asyncio.sleep(0.3)

    claimed = await redis_backend.claim_many(limit=10)

    assert [record.id for record in claimed] == [due_soon.id]
    assert claimed[0].status == "running"
    stored_far = await redis_backend.get_task(scheduled_far.id)
    assert stored_far is not None
    assert stored_far.status == "scheduled"


async def test_redis_backend_scheduled_zset_holds_future_tasks(redis_backend: "RedisQueueBackend") -> "None":
    far = datetime.now(UTC) + timedelta(minutes=5)
    scheduled = await redis_backend.enqueue("tasks.future", scheduled_at=far)

    client = cast("Any", await redis_backend._get_client())
    scheduled_members = {str(member) for member in await client.zrange(redis_backend._scheduled_key, 0, -1)}
    ready_members = {str(member) for member in await client.zrange(redis_backend._ready_key, 0, -1)}

    assert str(scheduled.id) in scheduled_members
    assert str(scheduled.id) not in ready_members


async def test_redis_backend_complete_clears_heartbeat_and_publishes(redis_backend: "RedisQueueBackend") -> "None":
    record = await redis_backend.enqueue("tasks.publish")
    claimed = await redis_backend.claim_task(record.id)
    assert claimed is not None

    client = cast("Any", await redis_backend._get_client())
    pubsub = client.pubsub()
    await pubsub.subscribe(redis_backend._completion_channel)
    await wait_for_channel_subscribers(redis_backend, redis_backend._completion_channel)

    completed = await redis_backend.complete_task(record.id, result={"ok": True})

    message = None
    deadline = asyncio.get_running_loop().time() + 2.0
    while asyncio.get_running_loop().time() < deadline:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
        if message is not None:
            break
    await pubsub.aclose()

    assert completed is not None
    assert completed.heartbeat_at is None
    assert message is not None
    assert str(message["data"]) == str(record.id)


async def _drain_messages(pubsub: "object", *, window: "float") -> "list[object]":
    messages: "list[object]" = []
    deadline = asyncio.get_running_loop().time() + window
    while asyncio.get_running_loop().time() < deadline:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)  # type: ignore[attr-defined]
        if message is not None:
            messages.append(message)
    return messages


async def _status_memberships(backend: "RedisQueueBackend", task_id: "object") -> "list[str]":
    client = cast("Any", await backend._get_client())
    statuses = ("pending", "scheduled", "running", "completed", "failed", "cancelled", "expired")
    return [
        status
        for status in statuses
        if str(task_id) in {str(member) for member in await client.smembers(backend._status_key(status))}
    ]


async def _zset_members(backend: "RedisQueueBackend") -> "tuple[set[str], set[str]]":
    client = cast("Any", await backend._get_client())
    ready = {str(member) for member in await client.zrange(backend._ready_key, 0, -1)}
    scheduled = {str(member) for member in await client.zrange(backend._scheduled_key, 0, -1)}
    return ready, scheduled


async def test_redis_backend_enqueue_places_record_in_single_status_set(redis_backend: "RedisQueueBackend") -> "None":
    record = await redis_backend.enqueue("tasks.single")

    client = cast("Any", await redis_backend._get_client())
    statuses = ("pending", "scheduled", "running", "completed", "failed", "cancelled", "expired")
    memberships = [
        status
        for status in statuses
        if str(record.id) in {str(member) for member in await client.smembers(redis_backend._status_key(status))}
    ]

    assert memberships == ["pending"]


async def test_redis_backend_enqueue_future_scheduled_indexes_without_publish(
    redis_backend: "RedisQueueBackend",
) -> "None":
    client = cast("Any", await redis_backend._get_client())
    pubsub = client.pubsub()
    await pubsub.subscribe(redis_backend._wakeup_channel)
    await wait_for_channel_subscribers(redis_backend, redis_backend._wakeup_channel)

    far = datetime.now(UTC) + timedelta(minutes=5)
    record = await redis_backend.enqueue("tasks.future", scheduled_at=far)
    messages = await _drain_messages(pubsub, window=0.3)
    await pubsub.aclose()

    scheduled_members = {str(member) for member in await client.zrange(redis_backend._scheduled_key, 0, -1)}
    ready_members = {str(member) for member in await client.zrange(redis_backend._ready_key, 0, -1)}

    assert record.status == "scheduled"
    assert str(record.id) in scheduled_members
    assert str(record.id) not in ready_members
    assert messages == []


async def test_redis_backend_enqueue_due_publishes_single_notification(redis_backend: "RedisQueueBackend") -> "None":
    client = cast("Any", await redis_backend._get_client())
    pubsub = client.pubsub()
    await pubsub.subscribe(redis_backend._wakeup_channel)
    await wait_for_channel_subscribers(redis_backend, redis_backend._wakeup_channel)

    await redis_backend.enqueue("tasks.due")
    messages = await _drain_messages(pubsub, window=0.5)
    await pubsub.aclose()

    assert len(messages) == 1


async def test_redis_backend_enqueue_many_coalesces_single_notification(redis_backend: "RedisQueueBackend") -> "None":
    client = cast("Any", await redis_backend._get_client())
    pubsub = client.pubsub()
    await pubsub.subscribe(redis_backend._wakeup_channel)
    await wait_for_channel_subscribers(redis_backend, redis_backend._wakeup_channel)

    records = await redis_backend.enqueue_many([TaskRequest(task_name=f"tasks.batch.{index}") for index in range(5)])
    messages = await _drain_messages(pubsub, window=0.5)
    await pubsub.aclose()

    assert len(records) == 5
    assert len(messages) == 1


async def test_redis_backend_cancel_leaves_single_status_membership(redis_backend: "RedisQueueBackend") -> "None":
    record = await redis_backend.enqueue("tasks.cancel.membership")

    assert await redis_backend.cancel_task(record.id) is True

    ready, scheduled = await _zset_members(redis_backend)
    assert await _status_memberships(redis_backend, record.id) == ["cancelled"]
    assert str(record.id) not in ready
    assert str(record.id) not in scheduled


async def test_redis_backend_stale_requeue_leaves_single_membership_in_ready(
    redis_backend: "RedisQueueBackend",
) -> "None":
    record = await redis_backend.enqueue("tasks.stale.requeue", max_retries=1)
    await redis_backend.claim_task(record.id)

    result = await redis_backend.requeue_stale_running(stale_after=timedelta(seconds=0))

    assert result.requeued == 1
    ready, scheduled = await _zset_members(redis_backend)
    assert await _status_memberships(redis_backend, record.id) == ["pending"]
    assert str(record.id) in ready
    assert str(record.id) not in scheduled
    requeued = await redis_backend.get_task(record.id)
    assert requeued is not None
    assert requeued.status == "pending"
    assert requeued.retry_count == 1
    assert requeued.heartbeat_at is None


async def test_redis_backend_stale_failure_leaves_single_failed_membership(
    redis_backend: "RedisQueueBackend",
) -> "None":
    record = await redis_backend.enqueue("tasks.stale.fail")
    await redis_backend.claim_task(record.id)

    result = await redis_backend.requeue_stale_running(stale_after=timedelta(seconds=0))

    assert result.failed == 1
    ready, scheduled = await _zset_members(redis_backend)
    assert await _status_memberships(redis_backend, record.id) == ["failed"]
    assert str(record.id) not in ready
    assert str(record.id) not in scheduled
    failed = await redis_backend.get_task(record.id)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.heartbeat_at is None


async def test_redis_backend_concurrent_keyed_enqueue_yields_one_record(redis_backend: "RedisQueueBackend") -> "None":
    first, second = await asyncio.gather(
        redis_backend.enqueue("tasks.keyed.race", kwargs={"n": 1}, key="race:1"),
        redis_backend.enqueue("tasks.keyed.race", kwargs={"n": 2}, key="race:1"),
    )

    assert first.id == second.id
    keyed = await redis_backend.get_task_by_key("race:1")
    assert keyed is not None
    assert keyed.id == first.id
    statistics = await redis_backend.get_statistics()
    assert statistics.pending == 1
    assert await _status_memberships(redis_backend, first.id) == ["pending"]


async def test_redis_backend_claim_task_honors_due_gating_and_fences(redis_backend: "RedisQueueBackend") -> "None":
    later = datetime.now(UTC) + timedelta(minutes=5)
    scheduled = await redis_backend.enqueue("tasks.claim.future", scheduled_at=later)

    assert await redis_backend.claim_task(scheduled.id) is None
    stored = await redis_backend.get_task(scheduled.id)
    assert stored is not None
    assert stored.status == "scheduled"

    due = await redis_backend.enqueue("tasks.claim.due")
    claimed = await redis_backend.claim_task(due.id)
    assert claimed is not None
    assert claimed.status == "running"
    assert claimed.started_at is not None
    assert await redis_backend.claim_task(due.id) is None

    ready, _ = await _zset_members(redis_backend)
    assert await _status_memberships(redis_backend, due.id) == ["running"]
    assert str(due.id) not in ready


async def test_redis_forever_reservation_returns_owner_on_conflict(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration._uniqueness_contract import assert_reserve_returns_owner_on_conflict

    await assert_reserve_returns_owner_on_conflict(redis_backend)


async def test_redis_forever_reset_is_only_deletion_path(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration._uniqueness_contract import assert_reset_is_only_deletion_path

    await assert_reset_is_only_deletion_path(redis_backend)


async def test_redis_forever_reservation_survives_terminal_cleanup(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration._uniqueness_contract import assert_reservation_survives_terminal_cleanup

    await assert_reservation_survives_terminal_cleanup(redis_backend)


async def test_redis_forever_concurrent_reservation_single_winner(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration._uniqueness_contract import assert_concurrent_reservation_has_single_winner

    await assert_concurrent_reservation_has_single_winner(redis_backend)


async def test_redis_assign_worker_persists_ownership(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_assign_worker_persists_ownership

    await assert_assign_worker_persists_ownership(redis_backend)


async def test_redis_interrupts_owned_running_record(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_interrupts_owned_running_record

    await assert_interrupts_owned_running_record(redis_backend)


async def test_redis_worker_shutdown_requeues_running_task(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_worker_shutdown_requeues_running_task

    await assert_worker_shutdown_requeues_running_task(redis_backend)


async def test_redis_interruption_does_not_consume_retry_budget(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_retry_budget

    await assert_interruption_does_not_consume_retry_budget(redis_backend)


async def test_redis_interruption_does_not_consume_failure_budget(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_failure_budget

    await assert_interruption_does_not_consume_failure_budget(redis_backend)


async def test_redis_stale_requeue_priority_policy(redis_backend: "Any") -> "None":
    from tests.integration._interrupt_contract import assert_stale_requeue_priority_policy

    await assert_stale_requeue_priority_policy(redis_backend)


async def test_redis_dispatch_repair_candidates(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_dispatch_repair_candidates

    await assert_dispatch_repair_candidates(redis_backend)


async def test_redis_scheduled_execution_ref_contenders(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_contenders

    second = type(redis_backend)(
        backend_config=RedisBackendConfig(url=redis_backend._url, key_prefix=redis_backend._key_prefix)
    )
    await second.open()
    try:
        await assert_scheduled_execution_ref_contenders(redis_backend, second)
    finally:
        await second.close()


async def test_redis_scheduled_execution_ref_rejects_mismatches(redis_backend: "RedisQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_rejects_mismatches

    await assert_scheduled_execution_ref_rejects_mismatches(redis_backend)


async def test_redis_backend_list_tasks_filters_tie_breaks_and_paginates(
    redis_backend: "RedisQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    await assert_list_tasks_filters_tie_breaks_and_paginates(redis_backend, monkeypatch, redis_backend_module)


async def test_redis_touch_heartbeat_preserves_empty_containers_and_rejects_malformed_json(
    redis_backend: "RedisQueueBackend",
) -> "None":
    record = await redis_backend.enqueue("tasks.hb.json", metadata={"arr": [], "obj": {}})
    claimed = await redis_backend.claim_task(record.id)
    assert claimed is not None

    result = await redis_backend.touch_heartbeats([
        HeartbeatTouch(task_id=record.id, expected_retry_count=claimed.retry_count, metadata_patch={"ok": True})
    ])
    assert result.touched_task_ids == {record.id}
    updated = await redis_backend.get_task(record.id)
    assert updated is not None
    assert updated.metadata == {"arr": [], "obj": {}, "ok": True}

    client = cast("Any", await redis_backend._get_client())
    now = datetime.now(UTC)
    raw_bad = await eval_script_raw(
        client,
        redis_backend_module._TOUCH_HEARTBEAT_SCRIPT,
        [redis_backend._task_key(record.id)],
        [
            str(claimed.retry_count),
            serialize_datetime(now),
            '{"broken": [}',
            repr(now.timestamp() * 1000.0),
            redis_backend._key_prefix,
            str(record.id),
        ],
    )
    assert int(raw_bad) == 1
    after_bad = await redis_backend.get_task(record.id)
    assert after_bad is not None
    assert after_bad.metadata == {"arr": [], "obj": {}, "ok": True}

    await client.hset(redis_backend._task_key(record.id), "metadata", "[]")
    await redis_backend.touch_heartbeats([
        HeartbeatTouch(task_id=record.id, expected_retry_count=claimed.retry_count, metadata_patch={"fresh": 1})
    ])
    after_array = await redis_backend.get_task(record.id)
    assert after_array is not None
    assert after_array.metadata == {"fresh": 1}


async def test_redis_claim_many_skips_overdue_finalized_and_avoids_due_limit_starvation(
    redis_backend: "RedisQueueBackend",
) -> "None":
    now = datetime.now(UTC)
    past = now - timedelta(seconds=5)
    future = now + timedelta(minutes=5)
    client = cast("Any", await redis_backend._get_client())

    overdue_ready = await redis_backend.enqueue(
        "tasks.overdue.ready", queue="target", execution_backend="cloudrun", expires_at=past
    )
    assert await redis_backend.set_execution_ref(overdue_ready.id, "cloudrun", "ops/ready-finalized") is not None

    overdue_sched = await redis_backend.enqueue(
        "tasks.overdue.sched", queue="target", execution_backend="cloudrun", scheduled_at=future, expires_at=past
    )
    assert overdue_sched.status == "scheduled"
    assert await redis_backend.set_execution_ref(overdue_sched.id, "cloudrun", "ops/sched-finalized") is not None
    await client.zadd(redis_backend._scheduled_key, {str(overdue_sched.id): past.timestamp() * 1000.0})

    claimed_overdue, expired_overdue = await redis_backend.claim_many_with_expired(
        limit=10, queues=("target",), execution_backend="cloudrun"
    )
    assert claimed_overdue == []
    assert expired_overdue == []
    stored_sched = await redis_backend.get_task(overdue_sched.id)
    assert stored_sched is not None
    assert stored_sched.status == "scheduled"
    assert await client.zscore(redis_backend._ready_key, str(overdue_sched.id)) is None

    await redis_backend.enqueue_many([
        TaskRequest("tasks.other.due", queue="other", scheduled_at=future) for _ in range(520)
    ])
    other_ids = await client.zrange(redis_backend._scheduled_key, 0, -1)
    pipe = client.pipeline(transaction=False)
    for raw_id in other_ids:
        if str(raw_id) != str(overdue_sched.id):
            pipe.zadd(redis_backend._scheduled_key, {str(raw_id): (past - timedelta(seconds=10)).timestamp() * 1000.0})
    await pipe.execute()
    target = await redis_backend.enqueue("tasks.target.due", queue="starve-target", scheduled_at=future)
    await client.zadd(redis_backend._scheduled_key, {str(target.id): past.timestamp() * 1000.0})
    claimed = await redis_backend.claim_many(limit=1, queues=("starve-target",))
    assert [record.id for record in claimed] == [target.id]


async def test_redis_fail_script_clamps_attempts_preserves_retry_at_and_reindexes_expiry(
    redis_backend: "RedisQueueBackend",
) -> "None":
    clamped = await redis_backend.enqueue("tasks.fail.clamped", max_retries=0, metadata={"interruptions": 2})
    assert await redis_backend.claim_task(clamped.id) is not None
    failed = await redis_backend.fail_task(clamped.id, "boom", retry=True, expected_retry_count=0)
    assert failed is not None
    assert failed.status == "failed"

    now = datetime.now(UTC)
    past_retry_at = now - timedelta(seconds=5)
    expires_at = now + timedelta(minutes=10)
    retried_src = await redis_backend.enqueue("tasks.fail.retry", max_retries=2, expires_at=expires_at)
    assert await redis_backend.claim_task(retried_src.id) is not None
    retried = await redis_backend.fail_task(
        retried_src.id, "retry-now", retry=True, expected_retry_count=0, retry_at=past_retry_at, queued_at=now
    )
    assert retried is not None
    assert retried.status == "pending"
    assert retried.scheduled_at is not None
    assert abs((retried.scheduled_at - past_retry_at).total_seconds()) < 0.001
    client = cast("Any", await redis_backend._get_client())
    assert await client.zscore(redis_backend._maintenance_expiry_key, str(retried.id)) is not None


async def test_redis_lua_dispatch_clear_maintenance_rebuild_and_partial_noscript(
    redis_backend: "RedisQueueBackend",
) -> "None":
    client = cast("Any", await redis_backend._get_client())
    future_due = datetime.now(UTC) + timedelta(minutes=5)
    scheduled = await redis_backend.enqueue(
        "tasks.reserve.future", execution_backend="cloudrun", scheduled_at=future_due
    )
    assert await redis_backend.reserve_external_dispatch(scheduled.id, "cloudrun", "res:future") is None

    expiring = await redis_backend.enqueue(
        "tasks.clear.ref", execution_backend="cloudrun", expires_at=datetime.now(UTC) + timedelta(minutes=5)
    )
    assert await redis_backend.reserve_external_dispatch(expiring.id, "cloudrun", "res:clear") is not None
    assert await client.zscore(redis_backend._maintenance_external_key, str(expiring.id)) is not None
    assert await client.zscore(redis_backend._maintenance_expiry_key, str(expiring.id)) is None
    cleared = await redis_backend.clear_execution_ref(expiring.id, 0, "res:clear")
    assert cleared is not None
    assert await client.zscore(redis_backend._maintenance_external_key, str(expiring.id)) is None
    assert await client.zscore(redis_backend._maintenance_expiry_key, str(expiring.id)) is not None

    assert await redis_backend.acquire_maintenance("job", "tok-1", ttl=timedelta(seconds=5)) is True
    assert await redis_backend.acquire_maintenance("job", "tok-1", ttl=timedelta(seconds=60)) is True
    assert int(await client.pttl(redis_backend._maintenance_key("job"))) > 10_000

    pre_index = await redis_backend.enqueue("tasks.rebuild.exp", expires_at=datetime.now(UTC) - timedelta(seconds=2))
    await client.hdel(redis_backend._task_key(pre_index.id), "expires_score")
    await client.zrem(redis_backend._maintenance_expiry_key, str(pre_index.id))
    rebuilt = await redis_backend.rebuild_maintenance_indexes()
    assert rebuilt >= 1
    assert await client.zscore(redis_backend._maintenance_expiry_key, str(pre_index.id)) is not None

    await client.script_flush()
    plain_sha = script_sha(redis_backend_module._ENQUEUE_SCRIPT)
    await client.script_load(redis_backend_module._ENQUEUE_SCRIPT)
    loaded = await redis_backend.enqueue_many([
        TaskRequest("tasks.partial.plain"),
        TaskRequest("tasks.partial.keyed", key=f"k-{plain_sha[:8]}"),
    ])
    assert len(loaded) == 2
    assert await redis_backend.get_task(loaded[0].id) is not None
    assert await redis_backend.get_task(loaded[1].id) is not None
