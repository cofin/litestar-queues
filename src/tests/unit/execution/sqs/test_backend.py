import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.events import EventHistoryConfig, QueueEventsConfig
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.sqs import SqsExecutionBackend, SqsExecutionConfig

pytestmark = pytest.mark.anyio


class FakeSqsClient:
    def __init__(self) -> "None":
        self.sent: "list[dict[str, Any]]" = []
        self.deleted: "list[dict[str, Any]]" = []
        self.visibility_changes: "list[dict[str, Any]]" = []

    async def send_message(self, **request: "Any") -> "dict[str, str]":
        self.sent.append(request)
        return {"MessageId": "message-1"}

    async def delete_message(self, **request: "Any") -> "None":
        self.deleted.append(request)

    async def change_message_visibility(self, **request: "Any") -> "None":
        self.visibility_changes.append(request)


class FailingSqsClient(FakeSqsClient):
    def __init__(self, error: "Exception") -> "None":
        super().__init__()
        self.error = error

    async def send_message(self, **request: "Any") -> "dict[str, str]":
        self.sent.append(request)
        raise self.error


class ClientError(Exception):
    def __init__(self, status: "int") -> "None":
        self.response = {"ResponseMetadata": {"HTTPStatusCode": status}}


@pytest.mark.parametrize("fifo", [False, True])
async def test_dispatch_sends_uuid_only_with_private_attempt_attribute(fifo: "bool") -> "None":
    @task("tasks.sqs-secret")
    async def secret_task(secret: "str") -> "None":
        del secret

    client = FakeSqsClient()
    execution_config = SqsExecutionConfig(queue_url="http://sqs.test/queue", fifo=fifo)
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = SqsExecutionBackend(config, execution_config=execution_config, client=client)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        result = await service.enqueue(secret_task.using(execution_backend="sqs"), "never-on-the-wire")
        record = await queue_backend.get_task(result.id)
        assert record is not None
        attempt_ref = await backend.dispatch(service, record)

    request = client.sent[0]
    assert request["MessageBody"] == str(result.id)
    assert "never-on-the-wire" not in repr(request)
    assert request["MessageAttributes"]["litestar_queues_attempt"]["StringValue"] == attempt_ref
    assert ("MessageGroupId" in request) is fifo
    assert ("MessageDeduplicationId" in request) is fifo


async def test_repair_rotates_stale_attempt_before_republishing(monkeypatch: "pytest.MonkeyPatch") -> "None":
    client = FakeSqsClient()
    execution_config = SqsExecutionConfig(queue_url="http://sqs.test/queue", dispatch_stale_after=1)
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = SqsExecutionBackend(config, execution_config=execution_config, client=client)
    record = await queue_backend.enqueue("tasks.sqs-repair", execution_backend="sqs")
    old_ref = f"sqs:0:1:{UUID(int=1)}"
    await queue_backend.reserve_external_dispatch(record.id, "sqs", old_ref, expected_retry_count=0)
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
    assert client.sent[0]["MessageBody"] == str(record.id)
    assert client.sent[0]["MessageAttributes"]["litestar_queues_attempt"]["StringValue"] == stored.execution_ref


@pytest.mark.parametrize("error, retained", [(TimeoutError(), True), (ClientError(400), False)])
async def test_dispatch_retains_only_ambiguous_send_reservations(error: "Exception", retained: "bool") -> "None":
    client = FailingSqsClient(error)
    execution_config = SqsExecutionConfig(queue_url="http://sqs.test/queue")
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = SqsExecutionBackend(config, execution_config=execution_config, client=client)
    record = await queue_backend.enqueue("tasks.sqs-failure", execution_backend="sqs")

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        if retained:
            with pytest.raises(QueueDispatchError, match="outcome is unknown") as exc_info:
                await backend.dispatch(service, record)
            assert exc_info.value.committed is True
        else:
            with pytest.raises(ClientError):
                await backend.dispatch(service, record)

    stored = await queue_backend.get_task(record.id)
    assert stored is not None
    assert (stored.execution_ref is not None) is retained


async def test_visibility_extension_targets_only_the_active_receipt(monkeypatch: "pytest.MonkeyPatch") -> "None":
    client = FakeSqsClient()
    config = SqsExecutionConfig(
        queue_url="http://sqs.test/queue", visibility_timeout=2, visibility_extension_interval=1
    )
    backend = SqsExecutionBackend(execution_config=config, client=client)
    first_sleep = True
    parked = asyncio.Event()
    real_sleep = asyncio.sleep

    async def controlled_sleep(_seconds: "float") -> "None":
        nonlocal first_sleep
        if first_sleep:
            first_sleep = False
            return
        await parked.wait()

    monkeypatch.setattr("litestar_queues.execution.sqs.backend.asyncio.sleep", controlled_sleep)
    task = asyncio.create_task(backend._extend_visibility("receipt-1"))
    while not client.visibility_changes:
        await real_sleep(0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert client.visibility_changes == [
        {"QueueUrl": config.queue_url, "ReceiptHandle": "receipt-1", "VisibilityTimeout": config.visibility_timeout}
    ]


async def test_failed_client_enter_does_not_store_client_context(monkeypatch: "pytest.MonkeyPatch") -> "None":
    class FailingContext:
        async def __aenter__(self) -> "object":
            msg = "enter failed"
            raise RuntimeError(msg)

        async def __aexit__(self, *_args: "object") -> "None":
            msg = "should not exit failed enter"
            raise AssertionError(msg)

    class FakeSession:
        def create_client(self, *_args: "object", **_kwargs: "object") -> "FailingContext":
            return FailingContext()

    monkeypatch.setattr(
        "litestar_queues.execution.base.import_module",
        lambda name: (
            type("M", (), {"get_session": FakeSession})
            if name == "aiobotocore.session"
            else type("C", (), {"Config": lambda **_kwargs: object()})
        ),
    )
    backend = SqsExecutionBackend(execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue"))

    with pytest.raises(RuntimeError, match="enter failed"):
        await backend._get_client()

    assert backend._client_context is None
    assert backend._client is None


async def test_close_resets_owned_context_even_when_aexit_raises() -> "None":
    class FailingExitContext:
        def __init__(self) -> "None":
            self.exited = False

        async def __aexit__(self, *_args: "object") -> "None":
            self.exited = True
            msg = "exit failed"
            raise RuntimeError(msg)

    context: Any = FailingExitContext()
    client: Any = FakeSqsClient()
    backend = SqsExecutionBackend(execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue"))
    backend._client_context = context
    backend._client = client

    with pytest.raises(RuntimeError, match="exit failed"):
        await backend.close()

    assert context.exited is True
    assert backend._client_context is None
    assert backend._client is None


async def test_close_preserves_injected_client() -> "None":
    client = FakeSqsClient()
    backend = SqsExecutionBackend(execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue"), client=client)

    await backend.close()

    assert backend._client is client
    assert backend._client_context is None


async def test_concurrent_close_exits_owned_context_once() -> "None":
    entered = asyncio.Event()
    release = asyncio.Event()

    class SlowExitContext:
        def __init__(self) -> "None":
            self.exit_calls = 0

        async def __aexit__(self, *_args: "object") -> "None":
            self.exit_calls += 1
            entered.set()
            await release.wait()

    context = SlowExitContext()
    backend = SqsExecutionBackend(execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue"))
    backend._client_context = context
    backend._client = FakeSqsClient()

    first = asyncio.create_task(backend.close())
    await entered.wait()
    await backend.close()
    release.set()
    await first

    assert context.exit_calls == 1


async def test_sqs_zero_visibility_timeout_omits_receive_override_and_skips_extension() -> "None":
    receive_calls: "list[dict[str, object]]" = []
    visibility_changes: "list[dict[str, object]]" = []
    first_call = asyncio.Event()

    class _ZeroVisibilityClient:
        async def receive_message(self, **kwargs: "object") -> "dict[str, object]":
            receive_calls.append(dict(kwargs))
            first_call.set()
            await asyncio.Event().wait()
            return {"Messages": []}

        async def change_message_visibility(self, **kwargs: "object") -> "None":
            visibility_changes.append(dict(kwargs))

    backend = SqsExecutionBackend(
        execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue", visibility_timeout=0),
        client=_ZeroVisibilityClient(),
    )
    consumer_task = asyncio.create_task(
        backend.run_consumer(cast("Any", object()), max_concurrency=1, drain_timeout=0.05)
    )
    try:
        await asyncio.wait_for(first_call.wait(), timeout=1.0)
    finally:
        consumer_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer_task

    assert len(receive_calls) == 1
    assert "VisibilityTimeout" not in receive_calls[0]
    assert visibility_changes == []


@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled", "expired"])
async def test_sqs_consume_message_deletes_terminal_deliveries_without_running_consumer(
    monkeypatch: "pytest.MonkeyPatch", terminal_status: "str"
) -> "None":
    client = FakeSqsClient()
    outcomes: "list[str]" = []
    execution_config = SqsExecutionConfig(queue_url="http://sqs.test/queue")
    config = QueueConfig(
        queue_backend="memory",
        execution_backend=execution_config,
        worker=WorkerConfig(placement="external"),
        events=QueueEventsConfig(history=EventHistoryConfig()),
    )
    queue_backend = InMemoryQueueBackend()
    backend = SqsExecutionBackend(config, execution_config=execution_config, client=client)
    monkeypatch.setattr(
        SqsExecutionBackend, "_record_delivery_metric", lambda _self, _service, outcome: outcomes.append(outcome)
    )

    async def unexpected_consume_one(*_args: "object", **_kwargs: "object") -> "object":
        msg = "consume_one must not run for terminal SQS deliveries"
        raise AssertionError(msg)

    monkeypatch.setattr("litestar_queues.execution.sqs.backend.consume_one", unexpected_consume_one)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        expires_at = datetime.now(UTC) - timedelta(seconds=1) if terminal_status == "expired" else None
        record = await queue_backend.enqueue("tasks.sqs_terminal", execution_backend="sqs", expires_at=expires_at)
        if terminal_status == "completed":
            await queue_backend.claim_task(record.id)
            await queue_backend.complete_task(record.id, result="done")
        elif terminal_status == "failed":
            await queue_backend.claim_task(record.id)
            await queue_backend.fail_task(record.id, "boom", retry=False)
        elif terminal_status == "cancelled":
            await queue_backend.cancel_task(record.id)
        else:
            await queue_backend.expire_overdue()

        attempt = f"sqs:0:1:{UUID(int=42)}"
        message = {
            "Body": str(record.id),
            "ReceiptHandle": "receipt-terminal",
            "MessageAttributes": {"litestar_queues_attempt": {"StringValue": attempt}},
        }
        await backend._consume_message(service, message, asyncio.Semaphore(1))
        event_log = service.get_event_log()
        assert event_log is not None
        page = await event_log.query_events()

    assert client.deleted == [{"QueueUrl": execution_config.queue_url, "ReceiptHandle": "receipt-terminal"}]
    assert outcomes == ["terminal"]
    assert all(event.event_type != "task.claim_lost" for event in page.items)


async def test_close_waits_for_in_flight_client_creation_and_exits_context(monkeypatch: "pytest.MonkeyPatch") -> "None":
    enter_started = asyncio.Event()
    release_enter = asyncio.Event()
    created_contexts: "list[Any]" = []

    class SlowEnterContext:
        def __init__(self) -> "None":
            self.exited = False
            self.client = FakeSqsClient()

        async def __aenter__(self) -> "FakeSqsClient":
            enter_started.set()
            await release_enter.wait()
            return self.client

        async def __aexit__(self, *_args: "object") -> "None":
            self.exited = True

    class FakeSession:
        def create_client(self, *_args: "object", **_kwargs: "object") -> "SlowEnterContext":
            context = SlowEnterContext()
            created_contexts.append(context)
            return context

    monkeypatch.setattr(
        "litestar_queues.execution.base.import_module",
        lambda name: (
            type("M", (), {"get_session": FakeSession})
            if name == "aiobotocore.session"
            else type("C", (), {"Config": lambda **_kwargs: object()})
        ),
    )
    backend = SqsExecutionBackend(execution_config=SqsExecutionConfig(queue_url="http://sqs.test/queue"))

    getting = asyncio.create_task(backend._get_client())
    await asyncio.wait_for(enter_started.wait(), timeout=1.0)
    closing = asyncio.create_task(backend.close())
    await asyncio.sleep(0)
    assert not closing.done()

    release_enter.set()
    await asyncio.wait_for(asyncio.gather(getting, closing), timeout=1.0)

    assert len(created_contexts) == 1
    assert created_contexts[0].exited is True
    assert backend._client is None
    assert backend._client_context is None


@pytest.mark.parametrize(("retries", "expected_status", "expected_sends"), [(1, "pending", 2), (0, "failed", 1)])
async def test_sqs_crash_redelivery_recovered_by_default_stale_sweep(
    retries: "int", expected_status: "str", expected_sends: "int"
) -> "None":
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.worker import Worker

    @task(f"tasks.sqs_crash_recover_{retries}", retries=retries, execution_backend="sqs")
    async def crash() -> "None":
        return None

    execution_config = SqsExecutionConfig(queue_url="http://sqs.test/queue")
    client = FakeSqsClient()
    queue_backend = InMemoryQueueBackend()
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    execution_backend = SqsExecutionBackend(config, execution_config=execution_config, client=client)

    async with QueueService(config, queue_backend=queue_backend, execution_backend=execution_backend) as service:
        enqueued = await service.enqueue(crash)
        worker = Worker(service)
        await worker.run_once()
        dispatched = await queue_backend.get_task(enqueued.id)
        assert dispatched is not None
        attempt_ref = dispatched.execution_ref
        assert attempt_ref is not None
        await queue_backend.claim_task(enqueued.id, expected_retry_count=0, expected_execution_ref=attempt_ref)

        outcome = await consume_one(service, enqueued.id, expected_retry_count=0, expected_execution_ref=attempt_ref)
        assert outcome is TaskExitCode.CLAIM_LOST

        queue_backend._records[enqueued.id].heartbeat_at = datetime.now(UTC) - timedelta(seconds=301)
        await worker._maybe_requeue_stale()
        await worker._maybe_reconcile_external()
        await worker.run_once()
        final = await queue_backend.get_task(enqueued.id)

    assert final is not None
    assert final.status == expected_status
    assert len(client.sent) == expected_sends
