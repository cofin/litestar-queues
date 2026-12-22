import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

pytest.importorskip("aio_pika")

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.execution.rabbitmq import RabbitMQExecutionBackend, RabbitMQExecutionConfig

if TYPE_CHECKING:
    from pytest_databases.docker.rabbitmq import RabbitMQService

pytestmark = pytest.mark.anyio


async def test_dispatch_consume_and_complete(rabbitmq_service: "RabbitMQService") -> "None":
    completed = asyncio.Event()

    @task(f"tasks.rabbitmq-{uuid4()}")
    async def delivered(value: "str") -> "None":
        assert value == "persisted-only"
        completed.set()

    execution_config = RabbitMQExecutionConfig(
        amqp_url=rabbitmq_service.amqp_url, queue_name=f"litestar-queues-{uuid4()}"
    )
    config = QueueConfig(
        queue_backend="memory", execution_backend=execution_config, worker=WorkerConfig(placement="external")
    )
    queue_backend = InMemoryQueueBackend()
    backend = RabbitMQExecutionBackend(config, execution_config=execution_config)
    async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
        result = await service.enqueue(delivered.using(execution_backend="rabbitmq"), "persisted-only")
        record = await queue_backend.get_task(result.id)
        assert record is not None
        consumer = asyncio.create_task(backend.run_consumer(service, max_concurrency=1, drain_timeout=5))
        completed_wait = asyncio.create_task(completed.wait())
        try:
            await backend.dispatch(service, record)
            done, _ = await asyncio.wait((consumer, completed_wait), timeout=30, return_when=asyncio.FIRST_COMPLETED)
            if consumer in done and not completed.is_set():
                await consumer
                pytest.fail("RabbitMQ consumer exited before delivering the task.")
            assert completed.is_set(), "Timed out waiting for RabbitMQ task delivery."
            stored = await queue_backend.get_task(result.id)
            for _ in range(100):
                if stored is not None and stored.status == "completed":
                    break
                await asyncio.sleep(0.05)
                stored = await queue_backend.get_task(result.id)
        finally:
            completed_wait.cancel()
            consumer.cancel()
            await asyncio.gather(completed_wait, consumer, return_exceptions=True)

    assert stored is not None
    assert stored.status == "completed"
