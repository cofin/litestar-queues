"""Internal typing helpers for the SQLSpec queue backend."""

from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, TypeAlias, cast

from litestar_queues.exceptions import QueueConfigurationError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence
    from pathlib import Path

    from sqlspec.adapters.asyncpg import AsyncpgConfig
    from sqlspec.adapters.sqlite import SqliteConfig

__all__ = (
    "ADVISORY_LOCK_ADAPTERS",
    "DEFAULT_MAINTENANCE_COORDINATION_MODE",
    "DEFAULT_MIGRATION_MODE",
    "VALID_MAINTENANCE_COORDINATION_MODES",
    "VALID_MIGRATION_MODES",
    "DatetimeParam",
    "ExtensionMigrationMode",
    "MaintenanceCoordinationMode",
    "SQLSpecConfig",
    "SQLSpecDriver",
    "SQLSpecManager",
    "SQLSpecSessionConfig",
    "SQLSpecStoreConfig",
    "validate_advisory_lock_adapter",
    "validate_maintenance_coordination",
    "validate_migration_mode",
)


class SQLSpecConfig(Protocol):
    """Structural subset used from SQLSpec adapter configs."""

    statement_config: Any
    extension_config: Any
    migration_config: Any
    is_async: ClassVar[bool]
    supports_reliable_rowcount: ClassVar[bool]

    def add_extension_migrations(
        self,
        name: str,
        migrations_path: "str | Path",
        settings: "dict[str, Any] | None" = None,
        *,
        migration_mode: "ExtensionMigrationMode | None" = None,
    ) -> None: ...

    def remove_extension_migrations(self, name: str) -> bool: ...

    def close_pool(self) -> Any: ...

    def get_migration_commands(self) -> Any: ...

    def get_observability_runtime(self) -> Any: ...

    def migrate_up(self, *args: Any, **kwargs: Any) -> Any: ...

    def set_migration_config(self, config: Any) -> None: ...


class SQLSpecStoreConfig(Protocol):
    """Structural subset needed by queue stores and the store factory."""

    is_async: ClassVar[bool]
    statement_config: Any
    extension_config: Any


class SQLSpecSessionConfig(Protocol):
    """Structural subset needed to obtain a SQLSpec session."""

    is_async: ClassVar[bool]


class SQLSpecManager(Protocol):
    """Structural subset used from ``sqlspec.SQLSpec``."""

    def provide_session(self, config: Any) -> Any: ...


class SQLSpecDriver(Protocol):
    """Awaitable driver surface used by the queue backend."""

    async def begin(self) -> Any: ...

    async def commit(self) -> Any: ...

    async def rollback(self) -> Any: ...

    async def execute(self, statement: Any, *parameters: Any, **kwargs: Any) -> Any: ...

    async def execute_many(self, statement: Any, parameters: "Sequence[dict[str, Any]]") -> Any: ...

    async def execute_script(self, statement: str) -> Any: ...

    async def load_from_records(self, table_name: str, records: "Sequence[dict[str, Any]]") -> Any: ...

    async def select(self, statement: Any, *parameters: Any, **kwargs: Any) -> list[Any]: ...

    async def select_one_or_none(self, statement: Any, *parameters: Any, **kwargs: Any) -> Any | None: ...

    def select_stream(self, statement: Any, *, chunk_size: int | None = None) -> "AsyncIterator[Any] | Any": ...


if TYPE_CHECKING:
    _sync_config_contract: SQLSpecConfig = SqliteConfig()
    _async_config_contract: SQLSpecConfig = AsyncpgConfig()
    _sync_session_contract: SQLSpecSessionConfig = SqliteConfig()
    _async_session_contract: SQLSpecSessionConfig = AsyncpgConfig()


DatetimeParam: TypeAlias = datetime | str
ExtensionMigrationMode: TypeAlias = Literal["versioned", "reconcile"]
VALID_MIGRATION_MODES: "frozenset[str]" = frozenset({"versioned", "reconcile"})
DEFAULT_MIGRATION_MODE: "ExtensionMigrationMode" = "reconcile"
MaintenanceCoordinationMode: TypeAlias = Literal["table", "advisory_lock"]
VALID_MAINTENANCE_COORDINATION_MODES: "frozenset[str]" = frozenset({"table", "advisory_lock"})
DEFAULT_MAINTENANCE_COORDINATION_MODE: "MaintenanceCoordinationMode" = "table"
ADVISORY_LOCK_ADAPTERS: "frozenset[str]" = frozenset({"asyncpg", "psycopg", "psqlpy"})
_ADAPTERS_MODULE_PREFIX = "sqlspec.adapters."
_MIN_ADAPTER_MODULE_PARTS = 3


def validate_migration_mode(migration_mode: "object") -> "ExtensionMigrationMode":
    """Validate SQLSpec extension migration mode and reject booleans or unknown strings."""
    if (
        isinstance(migration_mode, bool)
        or not isinstance(migration_mode, str)
        or migration_mode not in VALID_MIGRATION_MODES
    ):
        valid = ", ".join(sorted(VALID_MIGRATION_MODES))
        msg = f"Invalid SQLSpec migration_mode {migration_mode!r}; expected one of: {valid}."
        raise QueueConfigurationError(msg)
    return cast("ExtensionMigrationMode", migration_mode)


def validate_maintenance_coordination(mode: "object") -> "MaintenanceCoordinationMode":
    """Validate SQLSpec maintenance coordination mode and reject booleans or unknown strings."""
    if isinstance(mode, bool) or not isinstance(mode, str) or mode not in VALID_MAINTENANCE_COORDINATION_MODES:
        valid = ", ".join(sorted(VALID_MAINTENANCE_COORDINATION_MODES))
        msg = f"Invalid SQLSpec maintenance_coordination {mode!r}; expected one of: {valid}."
        raise QueueConfigurationError(msg)
    return cast("MaintenanceCoordinationMode", mode)


def _extract_bound_config(config_or_store: "object", target_cls: "type[object]") -> "object | None":
    has_slot = any("_config" in getattr(cls, "__slots__", ()) for cls in target_cls.__mro__)
    has_attr = "_config" in getattr(config_or_store, "__dict__", {}) or has_slot
    if not has_attr:
        return None
    return getattr(config_or_store, "_config", None)


def _resolve_adapter_name_from_mro(target_cls: "type[object]") -> "str | None":
    for cls in target_cls.__mro__:
        explicit = cls.__dict__.get("adapter_name")
        if isinstance(explicit, str):
            stripped = explicit.strip()
            if stripped:
                return stripped
        module_name = cls.__module__
        if module_name.startswith(_ADAPTERS_MODULE_PREFIX):
            parts = module_name.split(".")
            if len(parts) >= _MIN_ADAPTER_MODULE_PARTS and parts[2]:
                return parts[2]
    return None


def _resolve_config_adapter_name(config: "object", *, _seen: "set[int] | None" = None) -> "str":
    if config is None:
        return ""
    seen = _seen if _seen is not None else set()
    config_id = id(config)
    if config_id in seen:
        return ""
    seen.add(config_id)
    target_cls = config if isinstance(config, type) else type(config)
    resolved_mro = _resolve_adapter_name_from_mro(target_cls)
    if resolved_mro is not None:
        return resolved_mro
    if not isinstance(config, type):
        instance_dict = getattr(config, "__dict__", {})
        is_mock = hasattr(config, "_mock_return_value")
        val = instance_dict.get("adapter_name") if is_mock else getattr(config, "adapter_name", None)
        if isinstance(val, str) and val.strip():
            return val.strip()
        inner_config = instance_dict.get("_config") if is_mock else _extract_bound_config(config, target_cls)
        if inner_config is not None and inner_config is not config:
            return _resolve_config_adapter_name(inner_config, _seen=seen)
    return ""


def validate_advisory_lock_adapter(
    sqlspec_config: "object", *, parameter_name: "str" = "SQLSpecBackendConfig.sqlspec_config"
) -> "None":
    """Validate that ``sqlspec_config`` uses a supported PostgreSQL adapter for advisory locks.

    Raises:
        QueueConfigurationError: If the resolved adapter is not one of ``asyncpg``,
            ``psycopg``, or ``psqlpy``.
    """
    adapter = _resolve_config_adapter_name(sqlspec_config)
    if adapter not in ADVISORY_LOCK_ADAPTERS:
        supported = ", ".join(sorted(ADVISORY_LOCK_ADAPTERS))
        resolved = adapter or "unknown"
        msg = (
            f"{parameter_name} cannot use maintenance_coordination='advisory_lock' with adapter {resolved!r}; "
            f"supported adapters: {supported}."
        )
        raise QueueConfigurationError(msg)
