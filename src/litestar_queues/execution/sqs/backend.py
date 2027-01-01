"""Amazon SQS ID-only execution dispatch and long-poll consumer backend."""

import asyncio
import hashlib
from typing import TYPE_CHECKING, Any, ClassVar

from litestar_queues.consumer import TaskExitCode, consume_one
from litestar_queues.execution.base import (
    ATTEMPT_METADATA_KEY,
    BaseConsumerExecutionBackend,
    _import_optional_module,
    _queue_observability_attributes,
    _stop_background_task,
)
from litestar_queues.execution.sqs.config import SqsExecutionConfig, _execution_config_from_queue_config

if TYPE_CHECKING:
    from uuid import UUID

    from litestar_queues.config import QueueConfig
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("SqsExecutionBackend",)

ATTEMPT_ATTRIBUTE = ATTEMPT_METADATA_KEY


class SqsExecutionBackend(BaseConsumerExecutionBackend):
    """Dispatch bare task identifiers through Amazon SQS."""

    __slots__ = ("_client", "_client_context", "_client_lock", "_execution_config")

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
        self._client_lock = asyncio.Lock()

    @property
    def execution_config(self) -> "SqsExecutionConfig":
        """Resolved Amazon SQS execution transport configuration."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        return self._execution_config

    @property
    def _dispatch_stale_after(self) -> "float":
        return self.execution_config.dispatch_stale_after

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        """Publish an already-owned attempt, preserving ambiguous reservations."""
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

        async def _publish() -> "None":
            client = await self._get_client()
            await asyncio.wait_for(client.send_message(**request), timeout=self.execution_config.api_timeout)

        await self._run_publish(
            service, record, attempt_ref, _publish(), is_definitive=self._definitive_client_error, label="SQS"
        )

    async def _get_client(self) -> "Any":
        if self._client is not None:
            return self._client
        async with self._client_lock:
            if self._client is None:
                session_module = _import_optional_module("aiobotocore.session", package="aiobotocore", extra="sqs")
                config_module = _import_optional_module("botocore.config", package="botocore", extra="sqs")
                session = session_module.get_session()
                client_context = session.create_client(
                    "sqs",
                    region_name=self.execution_config.region_name,
                    endpoint_url=self.execution_config.endpoint_url,
                    config=config_module.Config(
                        connect_timeout=self.execution_config.api_timeout,
                        read_timeout=self.execution_config.api_timeout,
                    ),
                )
                client = await client_context.__aenter__()
                self._client_context = client_context
                self._client = client
            return self._client

    async def close(self) -> "None":
        """Close the owned `aiobotocore` SQS client context."""
        async with self._client_lock:
            client_context = self._client_context
            if client_context is not None:
                self._client_context = None
                self._client = None
        if client_context is not None:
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
                receive_kwargs: "dict[str, Any]" = {
                    "QueueUrl": self.execution_config.queue_url,
                    "MaxNumberOfMessages": min(self.execution_config.receive_batch_size, available),
                    "WaitTimeSeconds": self.execution_config.wait_time_seconds,
                    "MessageAttributeNames": [ATTEMPT_ATTRIBUTE],
                }
                if self.execution_config.visibility_timeout > 0:
                    receive_kwargs["VisibilityTimeout"] = self.execution_config.visibility_timeout
                response = await client.receive_message(**receive_kwargs)
                for message in response.get("Messages", ()):
                    task = asyncio.create_task(self._consume_message(service, message, semaphore))
                    running.add(task)
                    task.add_done_callback(lambda completed: self._consumer_task_done(running, completed))
        finally:
            await self._drain_tasks(running, drain_timeout)

    async def _resolve_delivery(
        self, service: "QueueService", message: "dict[str, Any]", receipt: "str | None"
    ) -> "tuple[UUID, int, str, QueuedTaskRecord] | None":
        """Validate a raw delivery and load its record.

        Returns ``None`` when the delivery cannot be acted on. Undeliverable
        messages are acknowledged so they stop redelivering; a storage failure
        deliberately leaves the delivery unacknowledged so SQS retries it.
        """
        parsed = self._parse_attempt_delivery(
            message.get("Body"), message.get("MessageAttributes", {}).get(ATTEMPT_ATTRIBUTE, {}).get("StringValue")
        )
        if parsed is None:
            self._record_delivery_metric(service, "poison")
            if receipt:
                await self._delete(receipt)
            return None
        task_id, retry_count, attempt = parsed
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
        if current.is_terminal:
            self._record_delivery_metric(service, "terminal")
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
                await _stop_background_task(visibility_task)
                runtime.end_span(span)
            if not await self._finalize_failure_outcome(
                service, task_id, attempt=attempt, failed=outcome is TaskExitCode.FAILURE, record_metric=True
            ):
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
