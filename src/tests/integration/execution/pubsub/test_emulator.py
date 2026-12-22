import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import grpc  # type: ignore[import-untyped]
import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.execution.pubsub import PubSubExecutionBackend, PubSubExecutionConfig

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from pytest_databases.docker.pubsub import PubSubService

pytestmark = pytest.mark.anyio


async def test_official_emulator_dispatches_and_streaming_consumer_executes(pubsub_service: "PubSubService") -> "None":
    publisher_module = pytest.importorskip("google.pubsub_v1.services.publisher")
    subscriber_module = pytest.importorskip("google.pubsub_v1.services.subscriber")
    publisher_transport_module = pytest.importorskip("google.pubsub_v1.services.publisher.transports.grpc_asyncio")
    subscriber_transport_module = pytest.importorskip("google.pubsub_v1.services.subscriber.transports.grpc_asyncio")
    channel = grpc.aio.insecure_channel(pubsub_service.emulator_host)
    publisher = publisher_module.PublisherAsyncClient(
        transport=publisher_transport_module.PublisherGrpcAsyncIOTransport(channel=channel)
    )
    subscriber = subscriber_module.SubscriberAsyncClient(
        transport=subscriber_transport_module.SubscriberGrpcAsyncIOTransport(channel=channel)
    )
    prefix = f"litestar-queues-{uuid4().hex[:8]}-"
    topic_id = f"{prefix}dispatch"
    subscription_id = f"{prefix}workers"
    topic_path = publisher.topic_path(pubsub_service.project, topic_id)
    subscription_path = subscriber.subscription_path(pubsub_service.project, subscription_id)
    await publisher.create_topic(request={"name": topic_path})
    await subscriber.create_subscription(request={"name": subscription_path, "topic": topic_path})

    @task("tests.pubsub.emulator.delivered")
    async def delivered() -> "str":
        return "done"

    execution_config = PubSubExecutionConfig(
        project_id=pubsub_service.project,
        topic_id=topic_id,
        subscription_id=subscription_id,
        api_endpoint=pubsub_service.emulator_host,
        api_insecure=True,
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(
        config, execution_config=execution_config, publisher=publisher, subscriber=subscriber
    )
    try:
        async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
            result = await service.enqueue(delivered.using(execution_backend="pubsub"))
            record = await queue_backend.get_task(result.id)
            assert record is not None
            await backend.dispatch(service, record)
            consumer = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=1))
            try:
                stored: "Any | None" = None
                for _ in range(100):
                    stored = await queue_backend.get_task(result.id)
                    if stored is not None and stored.status == "completed":
                        break
                    await asyncio.sleep(0.05)
                assert stored is not None
                assert stored.status == "completed"
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
    finally:
        await subscriber.delete_subscription(request={"subscription": subscription_path})
        await publisher.delete_topic(request={"topic": topic_path})
        await subscriber.transport.close()
        await publisher.transport.close()
        await channel.close()


@asynccontextmanager
async def _emulator_subscription(
    pubsub_service: "PubSubService", *, ack_deadline: "int" = 60, ack_extension_interval: "int" = 30
) -> "AsyncIterator[tuple[QueueConfig, PubSubExecutionBackend, InMemoryQueueBackend, Any, str]]":
    publisher_module = pytest.importorskip("google.pubsub_v1.services.publisher")
    subscriber_module = pytest.importorskip("google.pubsub_v1.services.subscriber")
    publisher_transport_module = pytest.importorskip("google.pubsub_v1.services.publisher.transports.grpc_asyncio")
    subscriber_transport_module = pytest.importorskip("google.pubsub_v1.services.subscriber.transports.grpc_asyncio")
    channel = grpc.aio.insecure_channel(pubsub_service.emulator_host)
    publisher = publisher_module.PublisherAsyncClient(
        transport=publisher_transport_module.PublisherGrpcAsyncIOTransport(channel=channel)
    )
    subscriber = subscriber_module.SubscriberAsyncClient(
        transport=subscriber_transport_module.SubscriberGrpcAsyncIOTransport(channel=channel)
    )
    prefix = f"litestar-queues-{uuid4().hex[:8]}-"
    topic_id = f"{prefix}dispatch"
    subscription_id = f"{prefix}workers"
    topic_path = publisher.topic_path(pubsub_service.project, topic_id)
    subscription_path = subscriber.subscription_path(pubsub_service.project, subscription_id)
    await publisher.create_topic(request={"name": topic_path})
    await subscriber.create_subscription(
        request={"name": subscription_path, "topic": topic_path, "ack_deadline_seconds": ack_deadline}
    )
    execution_config = PubSubExecutionConfig(
        project_id=pubsub_service.project,
        topic_id=topic_id,
        subscription_id=subscription_id,
        ack_deadline=ack_deadline,
        ack_extension_interval=ack_extension_interval,
        api_endpoint=pubsub_service.emulator_host,
        api_insecure=True,
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = PubSubExecutionBackend(
        config, execution_config=execution_config, publisher=publisher, subscriber=subscriber
    )
    try:
        yield config, backend, queue_backend, subscriber, subscription_path
    finally:
        await subscriber.delete_subscription(request={"subscription": subscription_path})
        await publisher.delete_topic(request={"topic": topic_path})
        await subscriber.transport.close()
        await publisher.transport.close()
        await channel.close()


async def test_official_emulator_drain_nacks_cancelled_delivery_immediately(pubsub_service: "PubSubService") -> "None":
    """A delivery still blocked past ``drain_timeout`` is nacked via unary RPC for immediate redelivery."""
    started = asyncio.Event()

    @task("tests.pubsub.emulator.drain_nack")
    async def blocked() -> "None":
        started.set()
        await asyncio.Event().wait()

    async with (
        _emulator_subscription(pubsub_service, ack_deadline=60, ack_extension_interval=30) as (
            config,
            backend,
            queue_backend,
            subscriber,
            subscription_path,
        ),
        QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service,
    ):
        result = await service.enqueue(blocked.using(execution_backend="pubsub"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        await backend.dispatch(service, record)

        consumer = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=0.1))
        try:
            await asyncio.wait_for(started.wait(), timeout=10.0)
        finally:
            consumer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(consumer, timeout=10.0)

        pulled = await subscriber.pull(request={"subscription": subscription_path, "max_messages": 1}, timeout=5.0)
        assert [item.message.data for item in pulled.received_messages] == [str(result.id).encode()]
        await subscriber.acknowledge(
            request={"subscription": subscription_path, "ack_ids": [item.ack_id for item in pulled.received_messages]},
            timeout=5.0,
        )


async def test_official_emulator_drain_acks_completing_delivery(pubsub_service: "PubSubService") -> "None":
    """A delivery completing during shutdown drain is acknowledged and not redelivered after ``ack_deadline``."""
    started = asyncio.Event()
    release = asyncio.Event()

    @task("tests.pubsub.emulator.drain_ack")
    async def finishing() -> "str":
        started.set()
        await release.wait()
        return "done"

    async with (
        _emulator_subscription(pubsub_service, ack_deadline=10, ack_extension_interval=5) as (
            config,
            backend,
            queue_backend,
            subscriber,
            subscription_path,
        ),
        QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service,
    ):
        result = await service.enqueue(finishing.using(execution_backend="pubsub"))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        await backend.dispatch(service, record)

        consumer = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=5.0))
        try:
            await asyncio.wait_for(started.wait(), timeout=10.0)
            consumer.cancel()
            await asyncio.sleep(0.1)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(consumer, timeout=10.0)
        finally:
            release.set()
            if not consumer.done():
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)

        stored = await queue_backend.get_task(result.id)
        assert stored is not None
        assert stored.status == "completed"

        api_exceptions = pytest.importorskip("google.api_core.exceptions")
        await asyncio.sleep(11.0)
        try:
            pulled = await subscriber.pull(request={"subscription": subscription_path, "max_messages": 1}, timeout=1.5)
        except api_exceptions.DeadlineExceeded:
            received = []
        else:
            received = list(pulled.received_messages)
        assert received == []
