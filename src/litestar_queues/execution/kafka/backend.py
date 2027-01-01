"""Apache Kafka ID-only execution dispatch and consumer group backend."""

import asyncio
from contextlib import suppress
from typing import TYPE_CHECKING, Any, ClassVar, cast

from litestar_queues.consumer import TaskExitCode, consume_one
from litestar_queues.exceptions import MissingDependencyError
from litestar_queues.execution.base import (
    ATTEMPT_METADATA_KEY,
    BaseConsumerExecutionBackend,
    _close_resources,
    _import_optional_module,
)
from litestar_queues.execution.kafka.config import KafkaExecutionConfig, _execution_config_from_queue_config

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from litestar_queues.config import QueueConfig
    from litestar_queues.execution.kafka._typing import KafkaConsumer, KafkaProducer
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("KafkaExecutionBackend",)

ATTEMPT_HEADER = ATTEMPT_METADATA_KEY
_REDELIVERY_BACKOFF_SECONDS = 1.0


class KafkaExecutionBackend(BaseConsumerExecutionBackend):
    """Dispatch bare task identifiers through a Kafka consumer group."""

    __slots__ = (
        "_consumer",
        "_drain_timeout",
        "_execution_config",
        "_inflight",
        "_listener",
        "_owns_consumer",
        "_owns_producer",
        "_producer",
        "_producer_lock",
    )

    backend_name: "ClassVar[str]" = "kafka"

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "KafkaExecutionConfig | None" = None,
        producer: "KafkaProducer | None" = None,
        consumer: "KafkaConsumer | None" = None,
    ) -> "None":
        super().__init__(config=config)
        self._execution_config = execution_config
        self._producer = producer
        self._consumer = consumer
        self._owns_producer = False
        self._owns_consumer = False
        self._inflight: "dict[Any, asyncio.Task[None]]" = {}
        self._listener: "Any | None" = None
        self._drain_timeout = 0.0
        self._producer_lock = asyncio.Lock()

    @property
    def execution_config(self) -> "KafkaExecutionConfig":
        """Resolved Kafka execution transport configuration."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        return self._execution_config

    @property
    def _dispatch_stale_after(self) -> "float":
        return self.execution_config.dispatch_stale_after

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        producer = await self._get_producer()
        await self._run_publish(
            service,
            record,
            attempt_ref,
            asyncio.wait_for(
                producer.send_and_wait(
                    self.execution_config.topic,
                    str(record.id).encode(),
                    headers=[(ATTEMPT_HEADER, attempt_ref.encode())],
                ),
                timeout=self.execution_config.api_timeout,
            ),
            is_definitive=_is_definitive_publish_error,
            label="Kafka",
        )

    async def _get_producer(self) -> "KafkaProducer":
        if self._producer is not None:
            return self._producer
        async with self._producer_lock:
            if self._producer is None:
                aiokafka = _aiokafka()
                producer = cast(
                    "KafkaProducer",
                    aiokafka.AIOKafkaProducer(
                        bootstrap_servers=self.execution_config.bootstrap_servers,
                        acks="all",
                        **self.execution_config.producer_options,
                    ),
                )
                try:
                    await producer.start()
                except BaseException:
                    with suppress(Exception):
                        await producer.stop()
                    raise
                self._producer = producer
                self._owns_producer = True
            return self._producer

    async def _get_consumer(self) -> "KafkaConsumer":
        if self._consumer is None:
            aiokafka = _aiokafka()
            self._consumer = cast(
                "KafkaConsumer",
                aiokafka.AIOKafkaConsumer(
                    bootstrap_servers=self.execution_config.bootstrap_servers,
                    group_id=self.execution_config.consumer_group,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                    **self.execution_config.consumer_options,
                ),
            )
            self._owns_consumer = True
        return self._consumer

    async def run_consumer(self, service: "QueueService", *, max_concurrency: "int", drain_timeout: "float") -> "None":
        """Run the Kafka consumer group loop and execute received task IDs via `consume_one()`."""
        consumer = await self._get_consumer()
        self._drain_timeout = drain_timeout

        async def drain_revoked(revoked: "set[Any]") -> "None":
            await self._drain_inflight(self._drain_timeout, revoked)

        self._listener = _create_rebalance_listener(drain_revoked)
        try:
            consumer.subscribe([self.execution_config.topic], listener=self._listener)
            await consumer.start()
        except BaseException:
            self._listener = None
            if self._owns_consumer:
                self._consumer = None
                self._owns_consumer = False
                with suppress(Exception):
                    await consumer.stop()
            raise
        try:
            while True:
                batches = await consumer.getmany(timeout_ms=1_000, max_records=max_concurrency)
                tasks = [
                    self._start_partition(service, consumer, partition, messages)
                    for partition, messages in batches.items()
                ]
                if tasks:
                    results = await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))
                    for result in results:
                        if isinstance(result, asyncio.CancelledError):
                            continue
                        if isinstance(result, BaseException):
                            self._logger.error(
                                "Kafka partition consumer failed", exc_info=(type(result), result, result.__traceback__)
                            )
                            raise result
        except asyncio.CancelledError:
            await self._drain_inflight(drain_timeout)
            raise
        finally:
            try:
                if self._owns_consumer:
                    await consumer.stop()
            finally:
                self._listener = None
                if self._owns_consumer:
                    self._consumer = None
                    self._owns_consumer = False

    def _start_partition(
        self, service: "QueueService", consumer: "KafkaConsumer", partition: "Any", messages: "list[Any]"
    ) -> "asyncio.Task[None]":
        task = asyncio.create_task(self._consume_partition(service, consumer, partition, messages))
        self._inflight[partition] = task

        def discard(completed: "asyncio.Task[None]") -> "None":
            if self._inflight.get(partition) is completed:
                self._inflight.pop(partition, None)

        task.add_done_callback(discard)
        return task

    async def _drain_inflight(self, timeout: "float", partitions: "set[Any] | None" = None) -> "None":
        tasks = {task for partition, task in self._inflight.items() if partitions is None or partition in partitions}
        await self._drain_tasks(tasks, timeout)

    async def _consume_partition(
        self, service: "QueueService", consumer: "KafkaConsumer", partition: "Any", messages: "list[Any]"
    ) -> "None":
        """Process one partition in order and commit only its contiguous durable prefix."""
        for message in messages:
            if not _is_assigned(consumer, partition):
                return
            if not await self._consume_message(service, message):
                if _is_assigned(consumer, partition):
                    consumer.seek(partition, message.offset)
                    await asyncio.sleep(_REDELIVERY_BACKOFF_SECONDS)
                return
            try:
                await consumer.commit({partition: message.offset + 1})
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.warning("Kafka offset commit failed", exc_info=True)
                if _is_assigned(consumer, partition):
                    consumer.seek(partition, message.offset + 1)
                return

    async def _consume_message(self, service: "QueueService", message: "Any") -> "bool":
        parsed = self._parse_attempt_delivery(
            getattr(message, "value", None), dict(message.headers or ()).get(ATTEMPT_HEADER)
        )
        if parsed is None:
            return True
        task_id, retry_count, attempt = parsed
        try:
            current = await service.get_task(task_id)
            if current is None or current.is_terminal:
                return True
            outcome = await consume_one(
                service, task_id, expected_retry_count=retry_count, expected_execution_ref=attempt
            )
            return await self._finalize_failure_outcome(
                service, task_id, attempt=attempt, failed=outcome is TaskExitCode.FAILURE
            )
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 -- leave the offset uncommitted for broker redelivery
            return False

    async def close(self) -> "None":
        """Stop owned Kafka producer and consumer clients and clear in-flight state."""
        closers = []
        if self._owns_consumer:
            consumer = self._consumer
            self._consumer = None
            self._owns_consumer = False
            if consumer is not None:
                closers.append(consumer.stop)
        producer: "KafkaProducer | None" = None
        async with self._producer_lock:
            if self._owns_producer:
                producer = self._producer
                self._producer = None
                self._owns_producer = False
        if producer is not None:
            closers.append(producer.stop)
        self._inflight.clear()
        self._listener = None
        await _close_resources(closers)


def _is_assigned(consumer: "KafkaConsumer", partition: "Any") -> "bool":
    assignment = getattr(consumer, "assignment", None)
    return assignment is None or partition in assignment()


def _create_rebalance_listener(on_revoked: "Callable[[set[Any]], Awaitable[None]]") -> "Any":
    try:
        base_class: type[object] = _aiokafka().ConsumerRebalanceListener
    except MissingDependencyError:
        base_class = object

    async def revoked(_self: "object", partitions: "set[Any]") -> "None":
        await on_revoked(partitions)

    async def assigned(_self: "object", partitions: "set[Any]") -> "None":
        del partitions

    listener_type = type(
        "KafkaRebalanceListener", (base_class,), {"on_partitions_revoked": revoked, "on_partitions_assigned": assigned}
    )
    return listener_type()


def _aiokafka() -> "Any":
    return _import_optional_module("aiokafka", package="aiokafka", extra="kafka")


def _is_definitive_publish_error(exc: "BaseException") -> "bool":
    return exc.__class__.__name__ in {
        "InvalidTopicError",
        "MessageSizeTooLargeError",
        "TopicAuthorizationFailedError",
        "UnsupportedVersionError",
    }
