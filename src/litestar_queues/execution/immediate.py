"""Immediate inline execution backend for synchronous testing and development."""

import os
from typing import TYPE_CHECKING

from litestar_queues.events import bind_beat_sink
from litestar_queues.execution.base import BaseExecutionBackend
from litestar_queues.worker.heartbeat import WorkerHeartbeatManager

if TYPE_CHECKING:
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("ImmediateExecutionBackend",)


class ImmediateExecutionBackend(BaseExecutionBackend):
    """Execution backend that runs records inline."""

    __slots__ = ()

    async def execute(
        self, service: "QueueService", record: "QueuedTaskRecord", *, worker_id: "str | None" = None
    ) -> "QueuedTaskRecord":
        """Execute a task immediately in the current event loop.

        Returns:
            The updated queue record.
        """
        worker_config = service.config.worker
        effective_worker_id = worker_id or worker_config.id or f"worker-{os.getpid()}"
        heartbeat_manager = WorkerHeartbeatManager(
            service,
            interval=worker_config.heartbeat_interval,
            miss_threshold=worker_config.heartbeat_miss_threshold,
            worker_id=effective_worker_id,
            jitter_fraction=worker_config.heartbeat_jitter_fraction,
            threaded=worker_config.threaded_heartbeat,
        )
        await heartbeat_manager.start()
        heartbeat_manager.register(record.id, expected_retry_count=record.retry_count)
        try:
            with bind_beat_sink(heartbeat_manager):
                return await service.execute_record(record, worker_id=effective_worker_id)
        finally:
            heartbeat_manager.unregister(record.id)
            await heartbeat_manager.aclose()
