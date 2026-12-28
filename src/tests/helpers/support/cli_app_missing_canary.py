"""App factory used by the scheduler-health missing-canary test."""

import inspect
from typing import Any

from litestar import Litestar

from litestar_queues import QueueConfig, QueuePlugin, WorkerConfig


def create_app() -> "Litestar":
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="immediate",
            worker=WorkerConfig(placement="external"),
            task_modules=(),
            scheduler_canary_task="not.a.registered.task",
        )
    )
    app_kwargs: "dict[str, Any]" = (
        {"logging_config": None} if "logging_config" in inspect.signature(Litestar.__init__).parameters else {}
    )
    return Litestar(plugins=[plugin], **app_kwargs)


app = create_app()
