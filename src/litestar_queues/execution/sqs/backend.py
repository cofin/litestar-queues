"""Amazon SQS ID-only execution dispatch and long-poll consumer backend."""

import asyncio
import hashlib
from contextlib import suppress
from importlib import import_module
from typing import TYPE_CHECKING, Any, ClassVar
from uuid import UUID

from litestar_queues.consumer import TaskExitCode, consume_one
from litestar_queues.exceptions import MissingDependencyError, QueueDispatchError
from litestar_queues.execution.base import BaseConsumerExecutionBackend, _queue_observability_attributes
from litestar_queues.execution.sqs.config import SqsExecutionConfig, _execution_config_from_queue_config

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("SqsExecutionBackend",)

ATTEMPT_ATTRIBUTE = "litestar_queues_attempt"


class SqsExecutionBackend(BaseConsumerExecutionBackend):
    """Dispatch bare task identifiers through Amazon SQS."""

    __slots__ = ("_client", "_client_context", "_execution_config")

    backend_name: "ClassVar[str]" = "sqs"

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "SqsExecutionConfig | None" = None,
        client: "Any | None" = None,
    ) -> "None":
        super().__init__(config=config)
        self._execution_config = execution_config
        self._client = client
        self._client_context: "Any | None" = None

    @property
    def is_external(self) -> "bool":
        """Whether this backend dispatches records to an external broker consumer."""
        return True

    @property
    def execution_config(self) -> "SqsExecutionConfig":
        """Resolved Amazon SQS execution transport configuration."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        return self._execution_config

    @property
    def _dispatch_stale_after(self) -> "float":
        return self.execution_config.dispatch_stale_after

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Reserve external dispatch and publish the task ID to the configured SQS queue."""
        runtime = service.observability_runtime
        attributes = _queue_observability_attributes("dispatch", record)
        attributes["messaging.message.id"] = str(record.id)
        span = runtime.start_span("litestar_queues.dispatch", kind="producer", attributes=attributes)
        attempt_ref = self._new_attempt(record.retry_count)
        queue_backend = service.get_queue_backend()
        try:
            reserved = await queue_backend.reserve_external_dispatch(
                record.id,
                "sqs",
                attempt_ref,
                execution_profile=record.execution_profile,
                expected_retry_count=record.retry_count,
            )
            if reserved is None:
                self._record_metric(service, record, "dispatch", "skipped")
                return None
            await self._send(service, reserved, attempt_ref)
            self._record_metric(service, record, "dispatch", "dispatched")
        except asyncio.CancelledError:
            self._record_metric(service, record, "dispatch", "cancelled")
            raise
        except Exception:
            runtime.set_status_error(span, "sqs.dispatch_failed")
            self._record_metric(service, record, "dispatch", "error")
            raise
        else:
            return attempt_ref
        finally:
            runtime.end_span(span)

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        """Publish an already-owned attempt, preserving ambiguous reservations."""
        queue_backend = service.get_queue_backend()
        request: "dict[str, Any]" = {
            "QueueUrl": self.execution_config.queue_url,
            "MessageBody": str(record.id),
            "MessageAttributes": {ATTEMPT_ATTRIBUTE: {"DataType": "String", "StringValue": attempt_ref}},
        }
        if self.execution_config.fifo:
            request["MessageGroupId"] = (
                self.execution_config.message_group_id
                or f"queue-{hashlib.sha256(record.queue.encode()).hexdigest()[:32]}"
            )
            request["MessageDeduplicationId"] = attempt_ref
        try:
            client = await self._get_client()
            await asyncio.wait_for(client.send_message(**request), timeout=self.execution_config.api_timeout)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._definitive_client_error(exc):
                with suppress(Exception):
                    await queue_backend.clear_execution_ref(record.id, record.retry_count, attempt_ref)
                raise
            msg = "SQS dispatch outcome is unknown"
            raise QueueDispatchError(msg, task_id=record.id, committed=True) from exc

    async def _get_client(self) -> "Any":
        if self._client is not None:
            return self._client
        try:
            session_module = import_module("aiobotocore.session")
            config_module = import_module("botocore.config")
        except ImportError as exc:
            package = "aiobotocore"
            extra = "sqs"
            raise MissingDependencyError(package, extra) from exc
        session = session_module.get_session()
        client_context = session.create_client(
            "sqs",
            region_name=self.execution_config.region_name,
            endpoint_url=self.execution_config.endpoint_url,
            config=config_module.Config(
                connect_timeout=self.execution_config.api_timeout, read_timeout=self.execution_config.api_timeout
            ),
        )
        client = await client_context.__aenter__()
        self._client_context = client_context
        self._client = client
        return self._client

    async def close(self) -> "None":
        """Close the owned `aiobotocore` SQS client context."""
        if self._client_context is not None:
            client_context = self._client_context
            self._client_context = None
            self._client = None
            await client_context.__aexit__(None, None, None)

    async def run_consumer(self, service: "QueueService", *, max_concurrency: "int", drain_timeout: "float") -> "None":
        """Run the SQS long-poll consumer loop and execute received task IDs via `consume_one()`."""
        semaphore = asyncio.Semaphore(max_concurrency)
        running: "set[asyncio.Task[None]]" = set()
        client = await self._get_client()
        try:
            while True:
                available = max_concurrency - len(running)
                if available <= 0:
                    done, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                    running.difference_update(done)
                    continue
                response = await client.receive_message(
                    QueueUrl=self.execution_config.queue_url,
                    MaxNumberOfMessages=min(self.execution_config.receive_batch_size, available),
                    WaitTimeSeconds=self.execution_config.wait_time_seconds,
                    VisibilityTimeout=self.execution_config.visibility_timeout,
                    MessageAttributeNames=[ATTEMPT_ATTRIBUTE],
                )
                for message in response.get("Messages", ()):
                    task = asyncio.create_task(self._consume_message(service, message, semaphore))
                    running.add(task)
                    task.add_done_callback(lambda completed: self._consumer_task_done(running, completed))
        except asyncio.CancelledError:
            await self._drain_tasks(running, drain_timeout)
            raise

    async def _resolve_delivery(
        self, service: "QueueService", message: "dict[str, Any]", receipt: "str | None"
    ) -> "tuple[UUID, int, str, QueuedTaskRecord] | None":
        """Validate a raw delivery and load its record.

        Returns ``None`` when the delivery cannot be acted on. Undeliverable
        messages are acknowledged so they stop redelivering; a storage failure
        deliberately leaves the delivery unacknowledged so SQS retries it.
        """
        attempt = message.get("MessageAttributes", {}).get(ATTEMPT_ATTRIBUTE, {}).get("StringValue")
        parsed = self._parse_attempt(attempt)
        try:
            task_id = UUID(message.get("Body", ""))
        except (ValueError, TypeError, AttributeError):
            task_id = None
        if task_id is None or parsed is None:
            self._record_delivery_metric(service, "poison")
            if receipt:
                await self._delete(receipt)
            return None
        retry_count, _attempt_ms = parsed
        try:
            current = await service.get_task(task_id)
        except Exception:  # noqa: BLE001 -- storage failures must leave the delivery unacknowledged
            self._record_delivery_metric(service, "storage_error")
            return None
        if current is None:
            self._record_delivery_metric(service, "missing")
            if receipt:
                await self._delete(receipt)
            return None
        return task_id, retry_count, attempt, current

    async def _consume_message(
        self, service: "QueueService", message: "dict[str, Any]", semaphore: "asyncio.Semaphore"
    ) -> "None":
        async with semaphore:
            receipt = message.get("ReceiptHandle")
            resolved = await self._resolve_delivery(service, message, receipt)
            if resolved is None:
                return
            task_id, retry_count, attempt, current = resolved
            runtime = service.observability_runtime
            attributes = _queue_observability_attributes("deliver", current)
            attributes["messaging.message.id"] = str(task_id)
            span = runtime.start_span("litestar_queues.deliver", kind="consumer", attributes=attributes)
            visibility_task = (
                asyncio.create_task(self._extend_visibility(receipt))
                if receipt and self.execution_config.visibility_timeout
                else None
            )
            try:
                outcome = await consume_one(
                    service, task_id, expected_retry_count=retry_count, expected_execution_ref=attempt
                )
            except asyncio.CancelledError:
                self._record_delivery_metric(service, "cancelled")
                raise
            except Exception:  # noqa: BLE001 -- infrastructure failures must leave the delivery unacknowledged
                runtime.set_status_error(span, "sqs.delivery_failed")
                self._record_delivery_metric(service, "execution_error")
                return
            finally:
                if visibility_task is not None:
                    visibility_task.cancel()
                    await asyncio.gather(visibility_task, return_exceptions=True)
                runtime.end_span(span)
            if outcome == TaskExitCode.FAILURE:
                latest = await service.get_task(task_id)
                if latest is None:
                    return
                if not latest.is_terminal:
                    cleared = await service.get_queue_backend().clear_execution_ref(
                        task_id, latest.retry_count, attempt
                    )
                    if cleared is None:
                        self._record_delivery_metric(service, "retry_clear_lost")
                        return
            if receipt:
                await self._delete(receipt)
            self._record_delivery_metric(service, "deleted")

    async def _delete(self, receipt: "str") -> "None":
        client = await self._get_client()
        await client.delete_message(QueueUrl=self.execution_config.queue_url, ReceiptHandle=receipt)

    async def _extend_visibility(self, receipt: "str") -> "None":
        client = await self._get_client()
        while True:
            await asyncio.sleep(self.execution_config.visibility_extension_interval)
            try:
                await client.change_message_visibility(
                    QueueUrl=self.execution_config.queue_url,
                    ReceiptHandle=receipt,
                    VisibilityTimeout=self.execution_config.visibility_timeout,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.warning("SQS visibility extension failed", exc_info=True)

    @staticmethod
    def _definitive_client_error(exc: "BaseException") -> "bool":
        response = getattr(exc, "response", None)
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode") if isinstance(response, dict) else None
        return isinstance(status, int) and 400 <= status < 500 and status not in {408, 429}  # noqa: PLR2004
