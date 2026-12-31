"""Configuration for RabbitMQ 4.3+ quorum-queue execution dispatch."""

from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, ClassVar, Literal
from urllib.parse import urlsplit

from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.base import resolve_execution_config
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig

__all__ = ("RabbitMQExecutionConfig",)


@dataclass(slots=True)
class RabbitMQExecutionConfig:
    """RabbitMQ execution-dispatch configuration."""

    backend_name: "ClassVar[str]" = "rabbitmq"
    """Registered execution backend identifier (`"rabbitmq"`)."""

    amqp_url: "str" = field(repr=False)
    """AMQP or AMQPS connection URL; excluded from representations and telemetry."""
    queue_name: "str | None" = None
    """Broker queue name, derived from the queue namespace when omitted."""
    declare_queue: "bool" = True
    """Declare the quorum queue when true; otherwise verify it passively."""
    dispatch_stale_after: "int" = 60
    """Age in seconds after which an owned attempt can be rotated and republished."""
    api_timeout: "float" = 30
    """Timeout in seconds for connection and publish operations."""
    delayed_retry_type: "Literal['disabled', 'all', 'failed', 'returned']" = "returned"
    """RabbitMQ 4.3 quorum-queue delayed retry category."""
    delayed_retry_min_ms: "int" = 1_000
    """Minimum broker-managed redelivery delay in milliseconds."""
    delayed_retry_max_ms: "int" = 30_000
    """Maximum broker-managed redelivery delay in milliseconds."""
    consumer_timeout_ms: "int | None" = None
    """Optional acknowledgement timeout; must exceed legitimate task duration."""

    def __post_init__(self) -> "None":
        parsed = urlsplit(self.amqp_url)
        if parsed.scheme not in {"amqp", "amqps"} or not parsed.hostname:
            msg = "RabbitMQExecutionConfig.amqp_url must be an absolute amqp:// or amqps:// URL."
            raise QueueConfigurationError(msg)
        if self.queue_name is not None and not self.queue_name.strip():
            msg = "RabbitMQExecutionConfig.queue_name must not be empty."
            raise QueueConfigurationError(msg)
        if self.dispatch_stale_after <= 0 or self.api_timeout <= 0:
            msg = "dispatch_stale_after and api_timeout must be positive."
            raise QueueConfigurationError(msg)
        delayed_retry_type: "object" = self.delayed_retry_type
        if delayed_retry_type not in {"disabled", "all", "failed", "returned"}:
            msg = "delayed_retry_type must be disabled, all, failed, or returned."
            raise QueueConfigurationError(msg)
        if self.delayed_retry_min_ms <= 0 or self.delayed_retry_max_ms < self.delayed_retry_min_ms:
            msg = "delayed retry bounds must be positive and ordered."
            raise QueueConfigurationError(msg)
        if self.consumer_timeout_ms is not None and self.consumer_timeout_ms <= 0:
            msg = "consumer_timeout_ms must be positive when configured."
            raise QueueConfigurationError(msg)

    def resolve(self, names: "QueueNamespace | None" = None) -> "RabbitMQExecutionConfig":
        """Return a config with ``queue_name`` defaulted from ``names``."""
        if self.queue_name is not None:
            return self
        effective_names = names if names is not None else QueueNamespace()
        return replace(self, queue_name=effective_names.resource("rabbitmq"))


def _execution_config_from_queue_config(config: "QueueConfig | None") -> "RabbitMQExecutionConfig":
    resolved = resolve_execution_config(
        config,
        RabbitMQExecutionConfig,
        backend_name="rabbitmq",
        error_message="RabbitMQ execution requires QueueConfig.execution_backend=RabbitMQExecutionConfig(...).",
    )
    return resolved.resolve(config.names if config is not None else None)
