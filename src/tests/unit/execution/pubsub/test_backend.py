import asyncio
from typing import Any
from unittest.mock import AsyncMock, create_autospec
from uuid import UUID

import pytest
from google.api_core.exceptions import InvalidArgument

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.pubsub import PubSubExecutionBackend, PubSubExecutionConfig

pytestmark = pytest.mark.anyio


class FakePublisher:
    def __init__(self, error: "Exception | None" = None) -> "None":
        self.error = error
        self.requests: "list[dict[str, Any]]" = []
        self.closed = False

    async def publish(self, *, request: "dict[str, Any]", timeout: "float") -> "object":
        self.requests.append({"request": request, "timeout": timeout})
        if self.error is not None:
            raise self.error
        return object()


class FakeOwnedClient:
    def __init__(self, close_error: "BaseException | None" = None) -> "None":
        self.close_error = close_error
        self.aexit_calls: "list[tuple[object, object, object]]" = []

    async def __aexit__(self, exc_type: "object", exc_val: "object", exc_tb: "object") -> "None":
        self.aexit_calls.append((exc_type, exc_val, exc_tb))
        if self.close_error is not None:
            raise self.close_error


@pytest.mark.parametrize("priority", [-5, 0, 40])
async def test_dispatch_publishes_only_uuid_and_attempt_attribute(priority: "int") -> "None":
    @task("tasks.pubsub-secret", priority=priority)
    async def secret_task(secret: "str") -> "None":
        del secret

    publisher = FakePublisher()
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(config, execution_config=execution_config, publisher=publisher)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        result = await service.enqueue(secret_task.using(execution_backend="pubsub"), "never-on-the-wire")
        record = await queue_backend.get_task(result.id)
        assert record is not None
        attempt_ref = await backend.dispatch(service, record)

    request = publisher.requests[0]["request"]
    assert request["topic"] == execution_config.topic_path
    assert request["messages"] == [
        {"data": str(result.id).encode(), "attributes": {"litestar_queues_attempt": attempt_ref}}
    ]
    assert "never-on-the-wire" not in repr(request)


async def test_repair_rotates_stale_attempt_before_republishing(monkeypatch: "pytest.MonkeyPatch") -> "None":
    publisher = FakePublisher()
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", dispatch_stale_after=1
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(config, execution_config=execution_config, publisher=publisher)
    record = await queue_backend.enqueue("tasks.pubsub-repair", execution_backend="pubsub")
    old_ref = f"pubsub:0:1:{UUID(int=1)}"
    await queue_backend.reserve_external_dispatch(record.id, "pubsub", old_ref, expected_retry_count=0)
    monkeypatch.setattr("litestar_queues.execution.base.time.time", lambda: 10.0)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        repaired = await backend.repair(service, limit=1)

    stored = await queue_backend.get_task(record.id)
    assert repaired.examined == 1
    assert repaired.changed == 1
    assert repaired.failed == 0
    assert repaired.unchanged == 0
    assert repaired.limit_reached is True
    assert stored is not None
    assert stored.execution_ref != old_ref
    assert publisher.requests[0]["request"]["messages"][0]["data"] == str(record.id).encode()


async def test_repair_filters_other_backends_and_partitions_outcomes(monkeypatch: "pytest.MonkeyPatch") -> "None":
    publisher = FakePublisher()
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", dispatch_stale_after=5
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(config, execution_config=execution_config, publisher=publisher)

    other = await queue_backend.enqueue("tasks.other", execution_backend="sqs")
    await queue_backend.reserve_external_dispatch(other.id, "sqs", f"sqs:0:1:{UUID(int=10)}", expected_retry_count=0)
    fresh = await queue_backend.enqueue("tasks.fresh", execution_backend="pubsub")
    await queue_backend.reserve_external_dispatch(
        fresh.id, "pubsub", f"pubsub:0:9500:{UUID(int=11)}", expected_retry_count=0
    )
    stale = await queue_backend.enqueue("tasks.stale", execution_backend="pubsub")
    await queue_backend.reserve_external_dispatch(
        stale.id, "pubsub", f"pubsub:0:1:{UUID(int=12)}", expected_retry_count=0
    )
    monkeypatch.setattr("litestar_queues.execution.base.time.time", lambda: 10.0)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        repaired = await backend.repair(service, limit=10)

    assert repaired.examined == 2
    assert repaired.changed == 1
    assert repaired.unchanged == 1
    assert repaired.failed == 0
    assert repaired.limit_reached is False


async def test_repair_counts_failed_republish(monkeypatch: "pytest.MonkeyPatch") -> "None":
    publisher = FakePublisher(error=TimeoutError("boom"))
    execution_config = PubSubExecutionConfig(
        project_id="project", topic_id="tasks", subscription_id="workers", dispatch_stale_after=1
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(config, execution_config=execution_config, publisher=publisher)
    record = await queue_backend.enqueue("tasks.pubsub-repair-fail", execution_backend="pubsub")
    await queue_backend.reserve_external_dispatch(
        record.id, "pubsub", f"pubsub:0:1:{UUID(int=13)}", expected_retry_count=0
    )
    monkeypatch.setattr("litestar_queues.execution.base.time.time", lambda: 10.0)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        repaired = await backend.repair(service, limit=5)

    assert repaired.examined == 1
    assert repaired.changed == 0
    assert repaired.failed == 1
    assert repaired.unchanged == 0
    assert repaired.limit_reached is False


@pytest.mark.parametrize(
    "error, retained",
    [(TimeoutError(), True), (InvalidArgument("invalid"), False)],  # type: ignore[no-untyped-call]
)
async def test_dispatch_retains_only_ambiguous_publish_reservations(error: "Exception", retained: "bool") -> "None":
    publisher = FakePublisher(error)
    execution_config = PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(config, execution_config=execution_config, publisher=publisher)
    record = await queue_backend.enqueue("tasks.pubsub-failure", execution_backend="pubsub")

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        if retained:
            with pytest.raises(QueueDispatchError, match="outcome is unknown") as exc_info:
                await backend.dispatch(service, record)
            assert exc_info.value.committed is True
        else:
            with pytest.raises(InvalidArgument):
                await backend.dispatch(service, record)

    stored = await queue_backend.get_task(record.id)
    assert stored is not None
    assert (stored.execution_ref is not None) is retained


async def test_close_does_not_close_or_clear_injected_clients() -> "None":
    publisher: Any = FakeOwnedClient()
    subscriber: Any = FakeOwnedClient()
    backend = PubSubExecutionBackend(
        execution_config=PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers"),
        publisher=publisher,
        subscriber=subscriber,
    )

    await backend.close()

    assert publisher.aexit_calls == []
    assert subscriber.aexit_calls == []
    assert backend._publisher is publisher
    assert backend._subscriber is subscriber


async def test_close_uses_aexit_for_autospecced_pubsub_clients() -> "None":
    pytest.importorskip("google.cloud.pubsub_v1")
    from google.pubsub_v1.services.publisher import PublisherAsyncClient
    from google.pubsub_v1.services.subscriber import SubscriberAsyncClient

    publisher = create_autospec(PublisherAsyncClient, instance=True, spec_set=True)
    subscriber = create_autospec(SubscriberAsyncClient, instance=True, spec_set=True)
    publisher.__aexit__ = AsyncMock(return_value=None)
    subscriber.__aexit__ = AsyncMock(return_value=None)
    backend = PubSubExecutionBackend(
        execution_config=PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    )
    backend._publisher = publisher
    backend._subscriber = subscriber
    backend._owns_publisher = True
    backend._owns_subscriber = True

    await backend.close()

    subscriber.__aexit__.assert_awaited_once_with(None, None, None)
    publisher.__aexit__.assert_awaited_once_with(None, None, None)
    publisher.transport.close.assert_not_called()
    subscriber.transport.close.assert_not_called()
    assert backend._publisher is None
    assert backend._subscriber is None
    assert backend._owns_publisher is False
    assert backend._owns_subscriber is False


@pytest.mark.parametrize(
    ("sub_error", "pub_error", "expected_type"),
    [
        (RuntimeError("sub"), None, RuntimeError),
        (None, RuntimeError("pub"), RuntimeError),
        (RuntimeError("sub"), asyncio.CancelledError(), asyncio.CancelledError),
    ],
)
async def test_close_isolates_owned_client_errors(
    sub_error: "BaseException | None", pub_error: "BaseException | None", expected_type: "type[BaseException]"
) -> "None":
    publisher = FakeOwnedClient(pub_error)
    subscriber = FakeOwnedClient(sub_error)
    backend = PubSubExecutionBackend(
        execution_config=PubSubExecutionConfig(project_id="project", topic_id="tasks", subscription_id="workers")
    )
    backend._publisher = publisher  # type: ignore[assignment]
    backend._subscriber = subscriber  # type: ignore[assignment]
    backend._owns_publisher = True
    backend._owns_subscriber = True

    with pytest.raises(expected_type):
        await backend.close()

    assert subscriber.aexit_calls == [(None, None, None)]
    assert publisher.aexit_calls == [(None, None, None)]
    assert backend._publisher is None
    assert backend._subscriber is None
    assert backend._owns_publisher is False
    assert backend._owns_subscriber is False
