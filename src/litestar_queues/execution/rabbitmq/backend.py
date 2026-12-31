"""RabbitMQ 4.3+ quorum-queue ID-only execution dispatch and consumer backend."""

import asyncio
from contextlib import suppress
from dataclasses import replace
from typing import TYPE_CHECKING, Any, ClassVar

from litestar_queues.consumer import consume_one
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.base import (
    ATTEMPT_METADATA_KEY,
    BaseConsumerExecutionBackend,
    _close_resources,
    _import_optional_module,
)
from litestar_queues.execution.rabbitmq.config import RabbitMQExecutionConfig, _execution_config_from_queue_config
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("RabbitMQExecutionBackend",)

ATTEMPT_HEADER = ATTEMPT_METADATA_KEY


class RabbitMQExecutionBackend(BaseConsumerExecutionBackend):
    """Dispatch bare task identifiers through a RabbitMQ quorum queue."""

    __slots__ = (
        "_connection",
        "_consumer_channel",
        "_execution_config",
        "_owns_connection",
        "_publisher_channel",
        "_queue",
        "_setup_lock",
    )

    backend_name: "ClassVar[str]" = "rabbitmq"

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "RabbitMQExecutionConfig | None" = None,
        connection: "Any | None" = None,
    ) -> "None":
        super().__init__(config=config)
        self._execution_config = execution_config
        self._connection = connection
        self._owns_connection = False
        self._publisher_channel: "Any | None" = None
        self._consumer_channel: "Any | None" = None
        self._queue: "Any | None" = None
        self._setup_lock = asyncio.Lock()

    @property
    def execution_config(self) -> "RabbitMQExecutionConfig":
        """Resolved RabbitMQ execution transport configuration."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        elif self._execution_config.queue_name is None:
            names = self.config.names if self.config is not None else QueueNamespace()
            self._execution_config = replace(self._execution_config, queue_name=names.resource("rabbitmq"))
        return self._execution_config

    @property
    def _dispatch_stale_after(self) -> "float":
        return self.execution_config.dispatch_stale_after

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        aio_pika = _aio_pika()
        channel = await self._publisher()
        message = aio_pika.Message(
            str(record.id).encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(record.id),
            priority=max(0, min(31, record.priority)),
            headers={ATTEMPT_HEADER: attempt_ref},
        )
        confirmed = await self._run_publish(
            service,
            record,
            attempt_ref,
            asyncio.wait_for(
                channel.default_exchange.publish(message, routing_key=self.execution_config.queue_name, mandatory=True),
                timeout=self.execution_config.api_timeout,
            ),
            is_definitive=lambda exc: _is_definitive_publish_error(exc, aio_pika),
            label="RabbitMQ",
        )
        if confirmed is False:
            with suppress(Exception):
                await service.get_queue_backend().clear_execution_ref(record.id, record.retry_count, attempt_ref)
            msg = "RabbitMQ rejected the published routing slip."
            raise _NegativePublishError(msg)

    async def _get_connection(self) -> "Any":
        async with self._setup_lock:
            return await self._get_connection_locked()

    async def _get_connection_locked(self) -> "Any":
        if self._connection is None:
            aio_pika = _aio_pika()
            connection = await aio_pika.connect_robust(
                self.execution_config.amqp_url, timeout=self.execution_config.api_timeout
            )
            try:
                _validate_server_version(connection)
            except BaseException:
                with suppress(Exception):
                    if not getattr(connection, "is_closed", False):
                        await connection.close()
                raise
            self._connection = connection
            self._owns_connection = True
        else:
            _validate_server_version(self._connection)
        return self._connection

    async def _publisher(self) -> "Any":
        """Return an open publisher channel, serializing setup and queue declaration.

        RabbitMQ records a new quorum queue before starting its Ra cluster and
        returns ``existing`` to a second concurrent declaration right away.
        Holding the setup lock avoids duplicate connections and prevents a
        concurrent consumer from calling ``basic.consume`` before the first
        declaration finishes starting the Ra leader.

        Returns:
            An open publisher channel with publisher confirms enabled.
        """
        channel = self._publisher_channel
        if channel is not None and not getattr(channel, "is_closed", False):
            return channel
        async with self._setup_lock:
            if self._publisher_channel is None or getattr(self._publisher_channel, "is_closed", False):
                connection = await self._get_connection_locked()
                channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
                try:
                    await self._declare_queue(channel)
                except BaseException:
                    await self._close_channel_quietly(channel)
                    raise
                self._publisher_channel = channel
            return self._publisher_channel

    async def _consumer(self, max_concurrency: "int") -> "tuple[Any, Any]":
        """Open a consumer channel and declare the queue under the setup lock.

        Returns:
            The configured consumer channel and declared queue.
        """
        async with self._setup_lock:
            connection = await self._get_connection_locked()
            channel = await connection.channel()
            try:
                await channel.set_qos(prefetch_count=max_concurrency)
                queue = await self._declare_queue(channel)
            except BaseException:
                await self._close_channel_quietly(channel)
                raise
            self._consumer_channel = channel
            self._queue = queue
            return channel, queue

    @staticmethod
    async def _close_channel_quietly(channel: "Any") -> "None":
        close = getattr(channel, "close", None)
        if close is not None and not getattr(channel, "is_closed", False):
            with suppress(Exception):
                await close()

    async def _declare_queue(self, channel: "Any") -> "Any":
        arguments: "dict[str, object]" = {"x-queue-type": "quorum"}
        config = self.execution_config
        if config.delayed_retry_type != "disabled":
            arguments.update({
                "x-delayed-retry-type": config.delayed_retry_type,
                "x-delayed-retry-min": config.delayed_retry_min_ms,
                "x-delayed-retry-max": config.delayed_retry_max_ms,
            })
        if config.consumer_timeout_ms is not None:
            arguments["x-consumer-timeout"] = config.consumer_timeout_ms
        return await channel.declare_queue(
            config.queue_name,
            durable=True,
            exclusive=False,
            auto_delete=False,
            passive=not config.declare_queue,
            arguments=None if not config.declare_queue else arguments,
        )

    async def run_consumer(self, service: "QueueService", *, max_concurrency: "int", drain_timeout: "float") -> "None":
        """Run the RabbitMQ consumer loop and execute received task IDs via `consume_one()`."""
        _channel, queue = await self._consumer(max_concurrency)
        running: "set[asyncio.Task[None]]" = set()
        try:
            async with queue.iterator() as iterator:
                async for message in iterator:
                    task = asyncio.create_task(self._consume_message(service, message))
                    running.add(task)
                    task.add_done_callback(lambda completed: self._consumer_task_done(running, completed))
        finally:
            await self._drain_tasks(running, drain_timeout)

    async def _consume_message(self, service: "QueueService", message: "Any") -> "None":
        parsed = self._parse_attempt_delivery(
            getattr(message, "body", None), (message.headers or {}).get(ATTEMPT_HEADER)
        )
        if parsed is None:
            await message.ack()
            return
        task_id, retry_count, attempt = parsed
        try:
            current = await service.get_task(task_id)
            if current is None or current.is_terminal:
                await message.ack()
                return
            outcome = await consume_one(
                service, task_id, expected_retry_count=retry_count, expected_execution_ref=attempt
            )
            if not await self._finalize_failure_outcome(service, task_id, attempt=attempt, outcome=outcome):
                await message.nack(requeue=True)
                return
            await message.ack()
        except asyncio.CancelledError:
            with suppress(Exception):
                await message.nack(requeue=True)
            raise
        except Exception:  # noqa: BLE001 -- infrastructure failures must be returned to the broker
            with suppress(Exception):
                await message.nack(requeue=True)

    async def close(self) -> "None":
        """Close open RabbitMQ channels and any AMQP connection owned by this backend."""
        async with self._setup_lock:
            closers = []
            for channel_name in ("_consumer_channel", "_publisher_channel"):
                channel = getattr(self, channel_name)
                setattr(self, channel_name, None)
                close = getattr(channel, "close", None)
                if channel is not None and close is not None and not getattr(channel, "is_closed", False):
                    closers.append(close)
            if self._owns_connection:
                connection = self._connection
                self._connection = None
                self._owns_connection = False
                if connection is not None and not getattr(connection, "is_closed", False):
                    closers.append(connection.close)
            self._queue = None
            await _close_resources(closers)


class _NegativePublishError(Exception):
    pass


def _aio_pika() -> "Any":
    return _import_optional_module("aio_pika", package="aio-pika", extra="rabbitmq")


def _is_definitive_publish_error(exc: "BaseException", aio_pika: "Any") -> "bool":
    exceptions = getattr(aio_pika, "exceptions", None)
    definitive = tuple(
        error
        for name in ("DeliveryError", "PublishError")
        if isinstance((error := getattr(exceptions, name, None)), type)
    )
    return bool(definitive) and isinstance(exc, definitive)


def _validate_server_version(connection: "Any") -> "None":
    properties = getattr(connection, "server_properties", None)
    version = properties.get("version") if isinstance(properties, dict) else None
    if isinstance(version, bytes):
        version = version.decode(errors="replace")
    if not isinstance(version, str):
        return
    try:
        parts = tuple(int(value) for value in version.split(".")[:2])
    except ValueError:
        return
    if parts < (4, 3):
        msg = f"RabbitMQ 4.3 or newer is required; server reported {version}."
        raise QueueConfigurationError(msg)
