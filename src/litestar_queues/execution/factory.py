"""Execution backend registry and factory functions."""

from typing import TYPE_CHECKING

from litestar_queues._registry import _BackendRegistry
from litestar_queues.config import ExecutionBackendConfig, QueueConfig, execution_backend_name

if TYPE_CHECKING:
    from collections.abc import Callable

    from litestar_queues.execution.base import BaseExecutionBackend

__all__ = ("execution_backend", "get_execution_backend", "get_execution_backend_class", "list_execution_backends")

_BUILTIN_BACKENDS: "dict[str, str]" = {
    "cloudrun": "litestar_queues.execution.cloudrun:CloudRunExecutionBackend",
    "cloudtasks": "litestar_queues.execution.cloudtasks:CloudTasksExecutionBackend",
    "immediate": "litestar_queues.execution.immediate:ImmediateExecutionBackend",
    "kafka": "litestar_queues.execution.kafka:KafkaExecutionBackend",
    "local": "litestar_queues.execution.local:LocalExecutionBackend",
    "pubsub": "litestar_queues.execution.pubsub:PubSubExecutionBackend",
    "rabbitmq": "litestar_queues.execution.rabbitmq:RabbitMQExecutionBackend",
    "sqs": "litestar_queues.execution.sqs:SqsExecutionBackend",
}

_REGISTRY: "_BackendRegistry[BaseExecutionBackend]" = _BackendRegistry(
    kind="execution", config_kwarg="execution_config", builtins=_BUILTIN_BACKENDS
)
_execution_backend_registry = _REGISTRY.entries


def execution_backend(name: "str") -> "Callable[[type[BaseExecutionBackend]], type[BaseExecutionBackend]]":
    """Decorator to register an execution backend class with a short name.

    Returns:
        A decorator that registers the backend class.
    """
    return _REGISTRY.register_decorator(name)


def get_execution_backend_class(backend_path: "str") -> "type[BaseExecutionBackend]":
    """Get an execution backend class by short name or import path.

    Returns:
        The resolved execution backend class.

    Raises:
        ValueError: If a short backend name is unknown.
    """
    return _REGISTRY.get_class(backend_path)


def get_execution_backend(
    backend: "ExecutionBackendConfig" = "immediate", config: "QueueConfig | None" = None
) -> "BaseExecutionBackend":
    """Get an instantiated execution backend.

    Returns:
        A configured execution backend instance.

    Raises:
        TypeError: If a typed execution config selects a backend class that
            does not accept ``execution_config``.
    """
    return _REGISTRY.instantiate(
        backend_name=execution_backend_name(backend),
        typed_config=None if isinstance(backend, str) else backend,
        config=config,
    )


def list_execution_backends() -> "list[str]":
    """Return registered execution backend names."""
    return _REGISTRY.list_names()
