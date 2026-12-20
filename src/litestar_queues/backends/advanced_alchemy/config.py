"""Advanced Alchemy backend configuration."""

from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar

from litestar_queues.backends.advanced_alchemy.models import (
    QueueEventHistoryModel,
    QueueMaintenanceModel,
    QueueTaskModel,
    QueueTaskReservationModel,
)

if TYPE_CHECKING:
    from advanced_alchemy.config.asyncio import SQLAlchemyAsyncConfig
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ("SQLAlchemyBackendConfig",)


@dataclass(slots=True)
class SQLAlchemyBackendConfig:
    """Configuration values for the SQLAlchemy queue backend."""

    backend_name: "ClassVar[str]" = "advanced-alchemy"
    """Registered queue storage backend identifier (``"advanced-alchemy"``)."""

    sqlalchemy_config: "SQLAlchemyAsyncConfig | None" = None
    """Advanced Alchemy async configuration; required by ``SQLAlchemyBackend``."""

    heartbeat_session_maker: "async_sessionmaker[AsyncSession] | None" = None
    """Dedicated heartbeat session factory; ``None`` reuses the configured database path."""

    model_class: "type[object] | None" = QueueTaskModel
    """Queue-task ORM model class; required (passing ``None`` raises ``QueueConfigurationError``)."""

    event_history_model_class: "type[object] | None" = QueueEventHistoryModel
    """Task-event history ORM model class; required (passing ``None`` raises ``QueueConfigurationError``)."""

    maintenance_model_class: "type[object] | None" = QueueMaintenanceModel
    """Maintenance coordination ORM model class; required (passing ``None`` raises ``QueueConfigurationError``)."""

    task_reservation_model_class: "type[object] | None" = QueueTaskReservationModel
    """Permanent task-reservation ORM model class; required (passing ``None`` raises ``QueueConfigurationError``)."""

    worker_wakeups: "bool" = False
    """Whether workers listen for database wakeup hints between polling passes."""

    wakeup_channel: "str | None" = None
    """Database notification channel; ``None`` derives it from ``QueueConfig.namespace``."""

    wakeup_poll_interval: "float | None" = None
    """Wakeup-listener fallback poll interval in seconds; ``None`` uses the backend default."""
