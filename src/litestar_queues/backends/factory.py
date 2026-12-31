"""Queue backend registry and factory functions."""

from typing import TYPE_CHECKING

from litestar_queues._registry import _BackendRegistry
from litestar_queues.config import QueueBackendConfig, QueueConfig, queue_backend_name

if TYPE_CHECKING:
    from collections.abc import Callable

    from litestar_queues.backends.base import BaseQueueBackend

__all__ = ("get_queue_backend", "get_queue_backend_class", "list_queue_backends", "queue_backend")

_BUILTIN_BACKENDS: "dict[str, str]" = {
    "advanced-alchemy": "litestar_queues.backends.advanced_alchemy:SQLAlchemyBackend",
    "ephemeral": "litestar_queues.backends.ephemeral:EphemeralQueueBackend",
    "memory": "litestar_queues.backends.memory:InMemoryQueueBackend",
    "redis": "litestar_queues.backends.redis:RedisQueueBackend",
    "sqlspec": "litestar_queues.backends.sqlspec:SQLSpecQueueBackend",
    "valkey": "litestar_queues.backends.valkey:ValkeyQueueBackend",
}

_BUILTIN_BACKEND_EXTRAS: "dict[str, tuple[tuple[str, ...], str]]" = {
    "advanced-alchemy": (("advanced_alchemy", "sqlalchemy"), "advanced-alchemy"),
    "redis": (("redis",), "redis"),
    "sqlspec": (("sqlspec", "sqlglot"), "sqlspec"),
    "valkey": (("valkey",), "valkey"),
}

_REGISTRY: "_BackendRegistry[BaseQueueBackend]" = _BackendRegistry(
    kind="queue",
    config_kwarg="backend_config",
    config_label="backend",
    builtins=_BUILTIN_BACKENDS,
    extras=_BUILTIN_BACKEND_EXTRAS,
)
_queue_backend_registry = _REGISTRY.entries


def queue_backend(name: "str") -> "Callable[[type[BaseQueueBackend]], type[BaseQueueBackend]]":
    """Decorator to register a queue backend class with a short name.

    Returns:
        A decorator that registers the backend class.
    """
    return _REGISTRY.register_decorator(name)


def get_queue_backend_class(backend_path: "str") -> "type[BaseQueueBackend]":
    """Get a queue backend class by short name or import path.

    Optional backends are imported lazily on first lookup so unused adapters do
    not require their driver extras to be installed.

    Returns:
        The resolved queue backend class.

    Raises:
        ValueError: If a short backend name is unknown.
    """
    return _REGISTRY.get_class(backend_path)


def get_queue_backend(
    backend: "QueueBackendConfig" = "memory", config: "QueueConfig | None" = None
) -> "BaseQueueBackend":
    """Get an instantiated queue backend.

    Returns:
        A configured queue backend instance.

    Raises:
        TypeError: If a typed backend config selects a backend class that does
            not accept ``backend_config``.
    """
    return _REGISTRY.instantiate(
        backend_name=queue_backend_name(backend),
        typed_config=None if isinstance(backend, str) else backend,
        config=config,
    )


def list_queue_backends() -> "list[str]":
    """Return registered queue backend names (built-ins + dynamically registered)."""
    return _REGISTRY.list_names()
