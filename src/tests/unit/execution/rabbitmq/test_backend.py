import asyncio
from types import SimpleNamespace
from typing import Any, Self
from uuid import UUID

import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.consumer import TaskExitCode
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.rabbitmq import RabbitMQExecutionBackend, RabbitMQExecutionConfig
from litestar_queues.execution.rabbitmq.backend import _is_definitive_publish_error

pytestmark = pytest.mark.anyio


class FakeExchange:
    def __init__(self) -> "None":
        self.published: "list[tuple[Any, str, bool]]" = []

    async def publish(self, message: "Any", routing_key: "str", mandatory: "bool") -> "bool":
        self.published.append((message, routing_key, mandatory))
        return True


class FakeChannel:
    def __init__(self) -> "None":
        self.default_exchange = FakeExchange()
        self.declarations: "list[tuple[str, dict[str, Any]]]" = []

    async def declare_queue(self, name: "str", **kwargs: "Any") -> "object":
        self.declarations.append((name, kwargs))
        return object()


class FakeConnection:
    def __init__(self) -> "None":
        self.channel_value = FakeChannel()
        self.server_properties = {"version": "4.3.0"}

    async def channel(self, **_kwargs: "Any") -> "FakeChannel":
        return self.channel_value

    async def close(self) -> "None":
        return None


class FakeMessage:
    def __init__(self, body: "bytes", attempt: "object") -> "None":
        self.body = body
        self.headers = {"litestar_queues_attempt": attempt}
        self.acked = False
        self.nacked = False

    async def ack(self) -> "None":
        self.acked = True

    async def nack(self, *, requeue: "bool") -> "None":
        assert requeue is True
        self.nacked = True


class StorageUnavailableError(Exception):
    pass


async def test_dispatch_publishes_persistent_uuid_with_attempt_and_priority() -> "None":
    aio_pika = pytest.importorskip("aio_pika")

    @task("tasks.rabbit-secret", priority=100)
    async def secret_task(secret: "str") -> "None":
        del secret

    connection = FakeConnection()
    execution_config = RabbitMQExecutionConfig(amqp_url="amqp://guest:guest@localhost/")
    config = QueueConfig(
        namespace="tests",
        queue_backend="memory",
        execution_backend=execution_config,
        worker=WorkerConfig(placement="external"),
    )
    queue_backend = InMemoryQueueBackend()
    backend = RabbitMQExecutionBackend(config, execution_config=execution_config, connection=connection)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        result = await service.enqueue(secret_task.using(execution_backend="rabbitmq"), "never-on-the-wire")
        record = await queue_backend.get_task(result.id)
        assert record is not None
        attempt_ref = await backend.dispatch(service, record)

    message, routing_key, mandatory = connection.channel_value.default_exchange.published[0]
    assert message.body == str(result.id).encode()
    assert message.message_id == str(result.id)
    assert message.headers["litestar_queues_attempt"] == attempt_ref
    assert message.priority == 31
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    assert routing_key == "tests-rabbitmq"
    assert mandatory is True
    name, declaration = connection.channel_value.declarations[0]
    assert name == routing_key
    assert declaration["durable"] is True
    assert declaration["arguments"]["x-queue-type"] == "quorum"
    assert "x-max-priority" not in declaration["arguments"]


async def test_poison_delivery_is_acknowledged() -> "None":
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"),
        connection=FakeConnection(),
    )
    message = FakeMessage(b"not-a-uuid", "bad-attempt")

    await backend._consume_message(object(), message)  # type: ignore[arg-type]

    assert message.acked is True
    assert message.nacked is False


async def test_storage_failure_nacks_for_redelivery() -> "None":
    class FailingService:
        async def get_task(self, _task_id: "object") -> "None":
            raise StorageUnavailableError

    task_id = UUID(int=1)
    message = FakeMessage(task_id.hex.encode(), f"rabbitmq:0:1:{UUID(int=2)}")
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"),
        connection=FakeConnection(),
    )

    await backend._consume_message(FailingService(), message)  # type: ignore[arg-type]

    assert message.acked is False
    assert message.nacked is True


async def test_close_preserves_injected_connection_and_isolates_channel_errors() -> "None":
    class ClosingChannel:
        def __init__(self, error: "BaseException | None" = None) -> "None":
            self.error = error
            self.closed = False
            self.is_closed = False

        async def close(self) -> "None":
            self.closed = True
            self.is_closed = True
            if self.error is not None:
                raise self.error

    class TrackingConnection(FakeConnection):
        def __init__(self) -> "None":
            super().__init__()
            self.closed = False
            self.is_closed = False

        async def close(self) -> "None":
            self.closed = True

    connection = TrackingConnection()
    consumer_channel: Any = ClosingChannel(RuntimeError("consumer close"))
    publisher_channel: Any = ClosingChannel()
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"), connection=connection
    )
    backend._consumer_channel = consumer_channel
    backend._publisher_channel = publisher_channel

    with pytest.raises(RuntimeError, match="consumer close"):
        await backend.close()

    assert consumer_channel.closed is True
    assert publisher_channel.closed is True
    assert connection.closed is False
    assert backend._consumer_channel is None
    assert backend._publisher_channel is None
    assert backend._connection is connection


async def test_close_isolates_errors_with_owned_connection() -> "None":
    class ClosingResource:
        def __init__(self, error: "BaseException | None" = None) -> "None":
            self.error = error
            self.closed = False
            self.is_closed = False

        async def close(self) -> "None":
            self.closed = True
            if self.error is not None:
                raise self.error

    consumer_channel: Any = ClosingResource(RuntimeError("consumer"))
    publisher_channel: Any = ClosingResource()
    connection: Any = ClosingResource(asyncio.CancelledError())
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks")
    )
    backend._consumer_channel = consumer_channel
    backend._publisher_channel = publisher_channel
    backend._connection = connection
    backend._owns_connection = True

    with pytest.raises(asyncio.CancelledError):
        await backend.close()

    assert consumer_channel.closed is True
    assert publisher_channel.closed is True
    assert connection.closed is True
    assert backend._consumer_channel is None
    assert backend._publisher_channel is None
    assert backend._connection is None
    assert backend._owns_connection is False


async def test_get_connection_closes_and_does_not_cache_old_server(monkeypatch: "pytest.MonkeyPatch") -> "None":
    class OldConnection:
        def __init__(self) -> "None":
            self.server_properties = {"version": "4.2.0"}
            self.is_closed = False
            self.closed = False

        async def close(self) -> "None":
            self.closed = True
            self.is_closed = True

    created: "list[OldConnection]" = []

    async def fake_connect(_url: "str", *, timeout: "float") -> "OldConnection":
        del timeout
        conn = OldConnection()
        created.append(conn)
        return conn

    monkeypatch.setattr(
        "litestar_queues.execution.rabbitmq.backend._aio_pika", lambda: SimpleNamespace(connect_robust=fake_connect)
    )
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks")
    )

    with pytest.raises(QueueConfigurationError, match=r"4\.3 or newer"):
        await backend._get_connection()

    assert created[0].closed is True
    assert backend._connection is None
    assert backend._owns_connection is False


@pytest.mark.parametrize("fail_step", ["set_qos", "declare_queue"])
async def test_consumer_closes_channel_when_setup_fails(fail_step: "str") -> "None":
    class FailingChannel:
        def __init__(self) -> "None":
            self.is_closed = False
            self.closed = False

        async def set_qos(self, *, prefetch_count: "int") -> "None":
            del prefetch_count
            if fail_step == "set_qos":
                msg = "qos failed"
                raise RuntimeError(msg)

        async def declare_queue(self, *_args: "object", **_kwargs: "object") -> "object":
            if fail_step == "declare_queue":
                msg = "declare failed"
                raise RuntimeError(msg)
            return object()

        async def close(self) -> "None":
            self.closed = True
            self.is_closed = True

    channel = FailingChannel()

    class SetupConnection:
        server_properties = {"version": "4.3.0"}

        async def channel(self) -> "FailingChannel":
            return channel

    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"),
        connection=SetupConnection(),
    )

    with pytest.raises(RuntimeError, match="failed"):
        await backend._consumer(4)

    assert channel.closed is True
    assert backend._consumer_channel is None


@pytest.mark.parametrize("latest_record", [None, SimpleNamespace(is_terminal=False, retry_count=1)])
async def test_consume_message_nacks_when_retry_clear_cannot_confirm(
    monkeypatch: "pytest.MonkeyPatch", latest_record: "object | None"
) -> "None":
    task_id = UUID(int=1)
    attempt = f"rabbitmq:0:1:{UUID(int=2)}"
    message = FakeMessage(str(task_id).encode(), attempt)
    records = iter([SimpleNamespace(is_terminal=False, retry_count=0), latest_record])

    async def get_task(_task_id: "UUID") -> "object | None":
        return next(records)

    async def clear_none(*_args: "object") -> "None":
        return None

    async def fail_consume(*_args: "object", **_kwargs: "object") -> "TaskExitCode":
        return TaskExitCode.FAILURE

    service = SimpleNamespace(
        get_task=get_task, get_queue_backend=lambda: SimpleNamespace(clear_execution_ref=clear_none)
    )
    monkeypatch.setattr("litestar_queues.execution.rabbitmq.backend.consume_one", fail_consume)
    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"),
        connection=FakeConnection(),
    )

    await backend._consume_message(service, message)  # type: ignore[arg-type]

    assert message.acked is False
    assert message.nacked is True


async def test_run_consumer_logs_errors_and_handles_second_cancel(
    monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture"
) -> "None":
    class FakeIterator:
        def __init__(self, messages: "list[Any]") -> "None":
            self._messages = iter(messages)

        async def __aenter__(self) -> "Self":
            return self

        async def __aexit__(self, *_args: "object") -> "None":
            return None

        def __aiter__(self) -> "FakeIterator":
            return self

        async def __anext__(self) -> "Any":
            try:
                return next(self._messages)
            except StopIteration:
                await asyncio.Event().wait()

    class FakeQueue:
        def __init__(self, messages: "list[Any]") -> "None":
            self._messages = messages

        def iterator(self) -> "FakeIterator":
            return FakeIterator(self._messages)

    class FakeConsumerConnection:
        server_properties = {"version": "4.3.0"}

        def __init__(self, messages: "list[Any]") -> "None":
            self._messages = messages

        async def channel(self) -> "Any":
            messages = self._messages

            class Channel:
                is_closed = False

                async def set_qos(self, *, prefetch_count: "int") -> "None":
                    del prefetch_count

                async def declare_queue(self, *_args: "object", **_kwargs: "object") -> "FakeQueue":
                    return FakeQueue(messages)

            return Channel()

    first_failed = asyncio.Event()
    drain_started = asyncio.Event()
    drain_cancelled = asyncio.Event()
    first_id = UUID(int=9)
    second_id = UUID(int=11)
    first_message = FakeMessage(str(first_id).encode(), f"rabbitmq:0:1:{UUID(int=10)}")
    second_message = FakeMessage(str(second_id).encode(), f"rabbitmq:0:1:{UUID(int=12)}")

    async def scripted_consume(self: "object", _service: "object", msg: "Any") -> "None":
        if msg is first_message:
            first_failed.set()
            err = "rabbit task exploded"
            raise RuntimeError(err)
        drain_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            drain_cancelled.set()
            raise

    backend = RabbitMQExecutionBackend(
        execution_config=RabbitMQExecutionConfig(amqp_url="amqp://localhost", queue_name="tasks"),
        connection=FakeConsumerConnection([first_message, second_message]),
    )
    monkeypatch.setattr(RabbitMQExecutionBackend, "_consume_message", scripted_consume)
    with caplog.at_level("ERROR"):
        runner = asyncio.create_task(backend.run_consumer(object(), max_concurrency=2, drain_timeout=5.0))  # type: ignore[arg-type]
        await asyncio.wait_for(first_failed.wait(), timeout=1.0)
        await asyncio.wait_for(drain_started.wait(), timeout=1.0)
        runner.cancel()
        await asyncio.sleep(0)
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runner, timeout=1.0)

    assert drain_cancelled.is_set()
    assert "rabbitmq delivery processing failed" in caplog.text


def test_definitive_publish_error_excludes_nonexistent_nack_error() -> "None":
    class DeliveryError(Exception):
        pass

    class PublishError(Exception):
        pass

    class NackError(Exception):
        pass

    fake_aio_pika = SimpleNamespace(
        exceptions=SimpleNamespace(DeliveryError=DeliveryError, PublishError=PublishError, NackError=NackError)
    )

    assert _is_definitive_publish_error(DeliveryError(), fake_aio_pika) is True
    assert _is_definitive_publish_error(PublishError(), fake_aio_pika) is True
    assert _is_definitive_publish_error(NackError(), fake_aio_pika) is False
