"""Google Cloud Pub/Sub ID-only execution dispatch and pull-consumer backend."""

import asyncio
import logging
from collections import defaultdict
from contextlib import suppress
from importlib import import_module
from typing import TYPE_CHECKING, Any, ClassVar, cast
from uuid import UUID

from litestar_queues.consumer import TaskExitCode, consume_one
from litestar_queues.events.sinks import _select_lifecycle_error
from litestar_queues.exceptions import MissingDependencyError, QueueDispatchError
from litestar_queues.execution.base import (
    BaseConsumerExecutionBackend,
    _close_owned_client,
    _queue_observability_attributes,
)
from litestar_queues.execution.pubsub.config import PubSubExecutionConfig, _execution_config_from_queue_config

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig
    from litestar_queues.execution.pubsub._typing import PubSubPublisherClient, PubSubSubscriberClient
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("PubSubExecutionBackend",)

ATTEMPT_ATTRIBUTE = "litestar_queues_attempt"
_MAX_ACK_IDS_PER_REQUEST = 1000
logger = logging.getLogger(__name__)


class PubSubExecutionBackend(BaseConsumerExecutionBackend):
    """Dispatch bare task identifiers through Google Cloud Pub/Sub."""

    __slots__ = ("_execution_config", "_owns_publisher", "_owns_subscriber", "_publisher", "_subscriber")

    backend_name: "ClassVar[str]" = "pubsub"

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "PubSubExecutionConfig | None" = None,
        publisher: "PubSubPublisherClient | None" = None,
        subscriber: "PubSubSubscriberClient | None" = None,
    ) -> "None":
        super().__init__(config=config)
        self._execution_config = execution_config
        self._publisher = publisher
        self._subscriber = subscriber
        self._owns_publisher = False
        self._owns_subscriber = False

    @property
    def is_external(self) -> "bool":
        """Return whether execution occurs in another process."""
        return True

    @property
    def execution_config(self) -> "PubSubExecutionConfig":
        """Return the effective Pub/Sub configuration."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        return self._execution_config

    @property
    def _dispatch_stale_after(self) -> "float":
        return self.execution_config.dispatch_stale_after

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Reserve and publish one task-id delivery."""
        runtime = service.observability_runtime
        attributes = _queue_observability_attributes("dispatch", record)
        attributes["messaging.message.id"] = str(record.id)
        span = runtime.start_span("litestar_queues.dispatch", kind="producer", attributes=attributes)
        attempt_ref = self._new_attempt(record.retry_count)
        try:
            reserved = await service.get_queue_backend().reserve_external_dispatch(
                record.id,
                "pubsub",
                attempt_ref,
                execution_profile=record.execution_profile,
                expected_retry_count=record.retry_count,
            )
            if reserved is None:
                self._record_metric(service, record, "dispatch", "skipped")
                return None
            await self._send(service, reserved, attempt_ref)
            self._record_metric(service, reserved, "dispatch", "dispatched")
        except asyncio.CancelledError:
            self._record_metric(service, record, "dispatch", "cancelled")
            raise
        except Exception:
            runtime.set_status_error(span, "pubsub.dispatch_failed")
            self._record_metric(service, record, "dispatch", "error")
            raise
        else:
            return attempt_ref
        finally:
            runtime.end_span(span)

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        request = {
            "topic": self.execution_config.topic_path,
            "messages": [{"data": str(record.id).encode(), "attributes": {ATTEMPT_ATTRIBUTE: attempt_ref}}],
        }
        try:
            publisher = await self._get_publisher()
            await publisher.publish(request=request, timeout=self.execution_config.api_timeout)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if _definitive_publish_error(exc):
                with suppress(Exception):
                    await service.get_queue_backend().clear_execution_ref(record.id, record.retry_count, attempt_ref)
                raise
            msg = "Pub/Sub dispatch outcome is unknown"
            raise QueueDispatchError(msg, task_id=record.id, committed=True) from exc

    async def _get_publisher(self) -> "PubSubPublisherClient":
        if self._publisher is None:
            publisher_module = _pubsub_module("google.pubsub_v1.services.publisher")
            self._publisher = cast(
                "PubSubPublisherClient",
                _create_async_client(publisher_module.PublisherAsyncClient, "Publisher", self.execution_config),
            )
            self._owns_publisher = True
        return self._publisher

    async def _get_subscriber(self) -> "PubSubSubscriberClient":
        if self._subscriber is None:
            subscriber_module = _pubsub_module("google.pubsub_v1.services.subscriber")
            self._subscriber = cast(
                "PubSubSubscriberClient",
                _create_async_client(subscriber_module.SubscriberAsyncClient, "Subscriber", self.execution_config),
            )
            self._owns_subscriber = True
        return self._subscriber

    async def close(self) -> "None":
        """Close clients created by this backend."""
        errors: "list[BaseException]" = []
        if self._owns_subscriber:
            subscriber = self._subscriber
            self._subscriber = None
            self._owns_subscriber = False
            if subscriber is not None:
                try:
                    await _close_owned_client(subscriber)
                except BaseException as exc:  # noqa: BLE001 -- re-raised via _select_lifecycle_error after sibling closes
                    errors.append(exc)
        if self._owns_publisher:
            publisher = self._publisher
            self._publisher = None
            self._owns_publisher = False
            if publisher is not None:
                try:
                    await _close_owned_client(publisher)
                except BaseException as exc:  # noqa: BLE001 -- re-raised via _select_lifecycle_error after sibling closes
                    errors.append(exc)
        error = _select_lifecycle_error(errors)
        if error is not None:
            raise error

    async def run_consumer(self, service: "QueueService", *, max_concurrency: "int", drain_timeout: "float") -> "None":
        """Consume streaming-pull deliveries until cancelled."""
        request_stream = _StreamingPullRequests(self.execution_config, max_concurrency)
        subscriber = await self._get_subscriber()
        semaphore = asyncio.Semaphore(max_concurrency)
        running: "set[asyncio.Task[None]]" = set()
        try:
            responses = await subscriber.streaming_pull(requests=request_stream)
            async for response in responses:
                for received in response.received_messages:
                    task = asyncio.create_task(self._consume_message(service, received, request_stream, semaphore))
                    running.add(task)
                    task.add_done_callback(lambda completed: self._consumer_task_done(running, completed))
        finally:
            effective_timeout = drain_timeout
            try:
                await request_stream.begin_drain(subscriber)
            except asyncio.CancelledError:
                effective_timeout = 0.0
                raise
            finally:
                await self._drain_tasks(running, effective_timeout)

    async def _consume_message(
        self,
        service: "QueueService",
        received: "Any",
        requests: "_StreamingPullRequests",
        semaphore: "asyncio.Semaphore",
    ) -> "None":
        ack_id = received.ack_id
        try:
            await semaphore.acquire()
        except asyncio.CancelledError:
            await requests.nack(ack_id)
            raise
        try:
            if requests.is_draining:
                await requests.nack(ack_id)
                return
            resolved = await self._resolve_delivery(service, received, requests)
            if resolved is None:
                return
            task_id, retry_count, attempt = resolved
            extension_task = asyncio.create_task(requests.extend(ack_id))
            try:
                outcome = await consume_one(
                    service, task_id, expected_retry_count=retry_count, expected_execution_ref=attempt
                )
            except asyncio.CancelledError:
                await self._stop_extension_task(extension_task)
                self._record_delivery_metric(service, "cancelled")
                await requests.nack(ack_id)
                raise
            except Exception:  # noqa: BLE001 -- infrastructure failures must be retried by Pub/Sub
                await self._stop_extension_task(extension_task)
                self._record_delivery_metric(service, "execution_error")
                await requests.nack(ack_id)
                return
            finally:
                await self._stop_extension_task(extension_task)
            await self._settle_outcome(
                service, task_id, attempt=attempt, ack_id=ack_id, outcome=outcome, requests=requests
            )
        finally:
            semaphore.release()

    async def _resolve_delivery(
        self, service: "QueueService", received: "Any", requests: "_StreamingPullRequests"
    ) -> "tuple[UUID, int, str] | None":
        ack_id = received.ack_id
        message = received.message
        attempt = message.attributes.get(ATTEMPT_ATTRIBUTE)
        parsed = self._parse_attempt(attempt)
        try:
            task_id = UUID(message.data.decode())
        except (ValueError, UnicodeDecodeError, AttributeError):
            task_id = None
        if task_id is None or parsed is None or not isinstance(attempt, str):
            self._record_delivery_metric(service, "poison")
            await requests.ack(ack_id)
            return None
        retry_count, _attempt_ms = parsed
        try:
            current = await service.get_task(task_id)
        except asyncio.CancelledError:
            await requests.nack(ack_id)
            raise
        except Exception:  # noqa: BLE001 -- storage failures must be retried by Pub/Sub
            self._record_delivery_metric(service, "storage_error")
            await requests.nack(ack_id)
            return None
        if current is None:
            self._record_delivery_metric(service, "missing")
            await requests.ack(ack_id)
            return None
        if current.is_terminal:
            self._record_delivery_metric(service, "terminal")
            await requests.ack(ack_id)
            return None
        if requests.is_draining:
            await requests.nack(ack_id)
            return None
        return task_id, retry_count, attempt

    async def _settle_outcome(
        self,
        service: "QueueService",
        task_id: "UUID",
        *,
        attempt: "str",
        ack_id: "str",
        outcome: "TaskExitCode",
        requests: "_StreamingPullRequests",
    ) -> "None":
        if outcome == TaskExitCode.FAILURE:
            latest = await service.get_task(task_id)
            if latest is None:
                await requests.nack(ack_id)
                return
            if not latest.is_terminal:
                cleared = await service.get_queue_backend().clear_execution_ref(task_id, latest.retry_count, attempt)
                if cleared is None:
                    self._record_delivery_metric(service, "retry_clear_lost")
                    await requests.nack(ack_id)
                    return
        if await requests.ack(ack_id):
            self._record_delivery_metric(service, "acked")

    @staticmethod
    async def _stop_extension_task(task: "asyncio.Task[None]") -> "None":
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def _pubsub_module(module: "str") -> "Any":
    try:
        return import_module(module)
    except ImportError as exc:
        package = "google-cloud-pubsub"
        extra = "pubsub"
        raise MissingDependencyError(package, extra) from exc


def _create_async_client(client_class: "Any", service_name: "str", config: "PubSubExecutionConfig") -> "Any":
    if config.api_endpoint is None:
        return client_class()
    if not config.api_insecure:
        return client_class(client_options={"api_endpoint": config.api_endpoint})
    grpc = _pubsub_module("grpc")
    transport_module = _pubsub_module(f"google.pubsub_v1.services.{service_name.lower()}.transports.grpc_asyncio")
    transport_class = getattr(transport_module, f"{service_name}GrpcAsyncIOTransport")
    channel = grpc.aio.insecure_channel(config.api_endpoint)
    return client_class(transport=transport_class(channel=channel))


def _definitive_publish_error(exc: "BaseException") -> "bool":
    return exc.__class__.__name__ in {
        "FailedPrecondition",
        "InvalidArgument",
        "NotFound",
        "PermissionDenied",
        "Unauthenticated",
    }


class _StreamingPullRequests:
    """Keep the bidirectional request stream alive and switch to unary RPCs on drain."""

    __slots__ = (
        "_config",
        "_drain_subscriber",
        "_draining",
        "_flush_done",
        "_in_flight",
        "_max_concurrency",
        "_queue",
        "_started",
    )

    def __init__(self, config: "PubSubExecutionConfig", max_concurrency: "int") -> "None":
        self._config = config
        self._max_concurrency = max_concurrency
        self._queue: "asyncio.Queue[Any | None]" = asyncio.Queue()
        self._started = False
        self._draining = False
        self._drain_subscriber: "PubSubSubscriberClient | None" = None
        self._in_flight: "Any | None" = None
        self._flush_done = asyncio.Event()

    @property
    def is_draining(self) -> "bool":
        """Whether the stream is closed and control updates use unary RPCs."""
        return self._draining

    def __aiter__(self) -> "_StreamingPullRequests":
        return self

    async def __anext__(self) -> "Any":
        self._in_flight = None
        if not self._started:
            if self._draining:
                raise StopAsyncIteration
            pubsub = _pubsub_module("google.pubsub_v1.types.pubsub")
            self._started = True
            return pubsub.StreamingPullRequest(
                subscription=self._config.subscription_path,
                stream_ack_deadline_seconds=self._config.ack_deadline,
                max_outstanding_messages=self._max_concurrency,
            )
        request = await self._queue.get()
        if request is None:
            raise StopAsyncIteration
        self._in_flight = request
        return request

    async def ack(self, ack_id: "str") -> "bool":
        """Queue an acknowledgment on the stream or send a unary RPC during drain.

        Returns:
            ``True`` when queued or confirmed, or ``False`` when a unary RPC failed.
        """
        subscriber = self._drain_subscriber
        if subscriber is not None:
            await self._flush_done.wait()
            return await self._send_unary_ack(subscriber, [ack_id])
        pubsub = _pubsub_module("google.pubsub_v1.types.pubsub")
        self._queue.put_nowait(pubsub.StreamingPullRequest(ack_ids=[ack_id]))
        return True

    async def nack(self, ack_id: "str") -> "None":
        """Release a message for immediate redelivery."""
        await self._modify_deadline(ack_id, 0)

    async def extend(self, ack_id: "str") -> "None":
        """Periodically extend a message's acknowledgment deadline until cancelled."""
        while True:
            await asyncio.sleep(self._config.ack_extension_interval)
            await self._modify_deadline(ack_id, self._config.ack_deadline)

    async def begin_drain(self, subscriber: "PubSubSubscriberClient") -> "None":
        """Close the request stream and flush buffered updates through unary RPCs."""
        if self._draining:
            await self._flush_done.wait()
            return
        self._draining = True
        self._drain_subscriber = subscriber
        pending = self._take_pending_and_close()
        try:
            if pending:
                await self._flush_pending(subscriber, pending)
        finally:
            self._flush_done.set()

    def _take_pending_and_close(self) -> "list[Any]":
        pending: "list[Any]" = []
        if self._in_flight is not None:
            pending.append(self._in_flight)
            self._in_flight = None
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if item is not None:
                pending.append(item)
        self._queue.put_nowait(None)
        return pending

    async def _flush_pending(self, subscriber: "PubSubSubscriberClient", pending: "list[Any]") -> "None":
        ack_ids, by_deadline = self._coalesce_pending(pending)
        for offset in range(0, len(ack_ids), _MAX_ACK_IDS_PER_REQUEST):
            await self._send_unary_ack(subscriber, ack_ids[offset : offset + _MAX_ACK_IDS_PER_REQUEST])
        for seconds, deadline_ack_ids in by_deadline.items():
            for offset in range(0, len(deadline_ack_ids), _MAX_ACK_IDS_PER_REQUEST):
                await self._send_unary_modify_deadline(
                    subscriber, deadline_ack_ids[offset : offset + _MAX_ACK_IDS_PER_REQUEST], seconds
                )

    @staticmethod
    def _coalesce_pending(pending: "list[Any]") -> "tuple[list[str], dict[int, list[str]]]":
        actions: "dict[str, int | None]" = {}
        for request in pending:
            for ack_id in request.ack_ids:
                actions[str(ack_id)] = None
            for ack_id, seconds in zip(request.modify_deadline_ack_ids, request.modify_deadline_seconds, strict=True):
                key = str(ack_id)
                if key in actions and actions[key] is None:
                    continue
                actions[key] = int(seconds)
        ack_ids: "list[str]" = []
        by_deadline: "defaultdict[int, list[str]]" = defaultdict(list)
        for ack_id, seconds in actions.items():
            if seconds is None:
                ack_ids.append(ack_id)
            else:
                by_deadline[seconds].append(ack_id)
        return ack_ids, by_deadline

    async def _modify_deadline(self, ack_id: "str", seconds: "int") -> "None":
        subscriber = self._drain_subscriber
        if subscriber is not None:
            await self._flush_done.wait()
            await self._send_unary_modify_deadline(subscriber, [ack_id], seconds)
            return
        pubsub = _pubsub_module("google.pubsub_v1.types.pubsub")
        self._queue.put_nowait(
            pubsub.StreamingPullRequest(modify_deadline_ack_ids=[ack_id], modify_deadline_seconds=[seconds])
        )

    async def _send_unary_ack(self, subscriber: "PubSubSubscriberClient", ack_ids: "list[str]") -> "bool":
        try:
            await subscriber.acknowledge(
                request={"subscription": self._config.subscription_path, "ack_ids": ack_ids},
                timeout=self._config.api_timeout,
            )
        except Exception:
            logger.warning("Pub/Sub unary acknowledge failed during drain", exc_info=True)
            return False
        return True

    async def _send_unary_modify_deadline(
        self, subscriber: "PubSubSubscriberClient", ack_ids: "list[str]", seconds: "int"
    ) -> "None":
        try:
            await subscriber.modify_ack_deadline(
                request={
                    "subscription": self._config.subscription_path,
                    "ack_ids": ack_ids,
                    "ack_deadline_seconds": seconds,
                },
                timeout=self._config.api_timeout,
            )
        except Exception:
            logger.warning("Pub/Sub unary modify_ack_deadline failed during drain", exc_info=True)
