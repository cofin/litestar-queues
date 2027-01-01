"""Schema and migration helpers for the SQLSpec queue backend."""

import math
from collections.abc import Mapping
from hashlib import sha1
from importlib.resources import files
from pathlib import Path

from sqlspec.utils.text import quote_identifier, split_qualified_identifier

from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.namespace import _is_unquoted_identifier_part

__all__ = (
    "DEFAULT_COLUMN_MAP",
    "DEFAULT_EVENT_HISTORY_TABLE_SUFFIX",
    "DEFAULT_MAINTENANCE_TABLE_SUFFIX",
    "DEFAULT_TABLE_NAME",
    "DEFAULT_TASK_RESERVATION_TABLE_SUFFIX",
    "EVENT_HISTORY_COLUMNS",
    "QUEUE_EXTENSION_NAME",
    "event_history_table_name_for",
    "maintenance_table_name_for",
    "migration_directory",
    "resolve_column_map",
    "task_reservation_table_name_for",
    "validate_column_map",
    "validate_native_json_columns",
    "validate_native_uuid_id",
    "validate_positive_finite_float",
    "validate_queue_sqlspec_config",
    "validate_table_name",
)

QUEUE_EXTENSION_NAME = "litestar_queues"

DEFAULT_TABLE_NAME = "queue_task"
DEFAULT_EVENT_HISTORY_TABLE_SUFFIX = "_event_history"
DEFAULT_MAINTENANCE_TABLE_SUFFIX = "_maintenance"
DEFAULT_TASK_RESERVATION_TABLE_SUFFIX = "_reservation"
DEFAULT_COLUMN_MAP = {
    "args_json": "task_args",
    "kwargs_json": "task_kwargs",
    "result_json": "result",
    "metadata_json": "metadata",
}
_TASK_COLUMN_SPECS: "tuple[tuple[str, str, bool, bool, bool], ...]" = (
    ("id", "id", True, True, False),
    ("task_name", "indexed_text", True, False, False),
    ("args_json", "payload_json", True, False, False),
    ("kwargs_json", "payload_json", True, False, False),
    ("queue", "indexed_text", True, False, False),
    ("execution_backend", "indexed_text", True, False, False),
    ("execution_profile", "indexed_text", False, False, False),
    ("execution_ref", "indexed_text", False, False, False),
    ("worker_id", "indexed_text", False, False, False),
    ("status", "indexed_text", True, False, False),
    ("priority", "integer", True, False, False),
    ("max_retries", "integer", True, False, False),
    ("retry_count", "integer", True, False, False),
    ("scheduled_at", "timestamp", False, False, False),
    ("expires_at", "timestamp", False, False, False),
    ("created_at", "timestamp", True, False, False),
    ("queued_at", "timestamp", True, False, False),
    ("started_at", "timestamp", False, False, False),
    ("completed_at", "timestamp", False, False, False),
    ("heartbeat_at", "timestamp", False, False, False),
    ("dispatch_checked_at", "dispatch_checked", False, False, False),
    ("result_json", "result_json", True, False, False),
    ("error", "error", False, False, False),
    ("task_key", "indexed_text", False, False, True),
    ("metadata_json", "metadata_json", True, False, False),
)
_CANONICAL_COLUMNS = frozenset(name for name, *_ in _TASK_COLUMN_SPECS)
_JSON_COLUMNS = frozenset({"args_json", "kwargs_json", "result_json", "metadata_json"})
_MAX_IDENTIFIER_LENGTH = 63

_EVENT_COLUMN_SPECS: "tuple[tuple[str, str, bool, bool], ...]" = (
    ("event_id", "id", True, True),
    ("event_type", "indexed_text", True, False),
    ("task_id", "id", False, False),
    ("task_name", "indexed_text", False, False),
    ("queue", "indexed_text", False, False),
    ("worker_id", "indexed_text", False, False),
    ("execution_backend", "indexed_text", False, False),
    ("execution_profile", "indexed_text", False, False),
    ("actor_type", "indexed_text", False, False),
    ("actor_id", "indexed_text", False, False),
    ("stage", "indexed_text", False, False),
    ("level", "indexed_text", False, False),
    ("message", "text", False, False),
    ("detail", "json", True, False),
    ("progress_current", "float", False, False),
    ("progress_total", "float", False, False),
    ("progress_percent", "float", False, False),
    ("duration_ms", "float", False, False),
    ("sequence", "integer", False, False),
    ("occurred_at", "timestamp", True, False),
    ("created_at", "timestamp", True, False),
    ("scope", "indexed_text", False, False),
    ("scope_key", "indexed_text", False, False),
    ("actor", "indexed_text", False, False),
    ("entity", "indexed_text", False, False),
)
EVENT_HISTORY_COLUMNS: "tuple[str, ...]" = tuple(name for name, *_ in _EVENT_COLUMN_SPECS)
"""Physical columns the package owns on the SQLSpec event-history table."""


def validate_table_name(table_name: "str") -> "str":
    """Validate a SQL identifier used for the queue table name.

    Returns:
        The validated table name, normalized to unquoted SQLSpec identifier
        parts.

    Raises:
        QueueConfigurationError: If the table name is not a valid SQL identifier.
    """
    cleaned = table_name.strip()
    parts = split_qualified_identifier(cleaned)
    if (
        not parts
        or cleaned.count(".") != len(parts) - 1
        or any(not _is_unquoted_identifier_part(part) for part in parts)
        or split_qualified_identifier(".".join(quote_identifier(part) for part in parts)) != parts
    ):
        msg = f"Invalid SQLSpec queue table name: {table_name!r}"
        raise QueueConfigurationError(msg)
    return ".".join(parts)


def validate_column_map(column_map: "Mapping[str, str]") -> "dict[str, str]":
    """Validate a canonical-to-adopter column map.

    Returns:
        A defensive copy of the validated map.

    Raises:
        QueueConfigurationError: If a canonical name is unknown or a mapped
            name is not a valid SQL identifier.
    """
    resolved: "dict[str, str]" = {}
    for canonical, mapped in column_map.items():
        if canonical not in _CANONICAL_COLUMNS:
            msg = f"Unknown canonical column in column_map: {canonical!r}"
            raise QueueConfigurationError(msg)
        if not _is_unquoted_identifier_part(mapped):
            msg = f"Invalid SQL identifier in column_map: {mapped!r}"
            raise QueueConfigurationError(msg)
        resolved[canonical] = mapped

    physical_to_canonical: "dict[str, str]" = {}
    for canonical in sorted(_CANONICAL_COLUMNS):
        mapped = resolved.get(canonical, canonical)
        previous = physical_to_canonical.get(mapped)
        if previous is not None:
            msg = f"Duplicate physical column in column_map: {mapped!r} is used for {previous!r} and {canonical!r}."
            raise QueueConfigurationError(msg)
        physical_to_canonical[mapped] = canonical
    return resolved


def resolve_column_map(column_map: "Mapping[str, str] | None" = None) -> "dict[str, str]":
    """Return the default physical column map with adopter overrides applied."""
    return validate_column_map({**DEFAULT_COLUMN_MAP, **dict(column_map or {})})


def validate_native_json_columns(columns: "frozenset[str]") -> "frozenset[str]":
    """Validate native JSON passthrough columns.

    Returns:
        The validated column set.

    Raises:
        QueueConfigurationError: If any column is not a canonical JSON column.
    """
    unknown = columns - _JSON_COLUMNS
    if unknown:
        msg = f"native_json_columns contains non-JSON canonical names: {sorted(unknown)!r}"
        raise QueueConfigurationError(msg)
    return columns


def validate_native_uuid_id(value: "object", *, name: "str") -> "bool":
    """Validate a boolean ``native_uuid_id`` flag.

    Returns:
        The validated boolean flag.

    Raises:
        QueueConfigurationError: If ``value`` is not a ``bool``.
    """
    if not isinstance(value, bool):
        msg = f"{name} must be a bool."
        raise QueueConfigurationError(msg)
    return value


def validate_positive_finite_float(value: "object", *, name: "str") -> "float":
    """Validate a strictly positive finite numeric setting.

    Returns:
        The validated float value.

    Raises:
        QueueConfigurationError: If ``value`` is a bool, non-numeric, non-finite, or ``<= 0``.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        msg = f"{name} must be a finite number greater than 0."
        raise QueueConfigurationError(msg)
    try:
        resolved = float(value)
    except OverflowError as exc:
        msg = f"{name} must be a finite number greater than 0."
        raise QueueConfigurationError(msg) from exc
    if not math.isfinite(resolved):
        msg = f"{name} must be a finite number greater than 0."
        raise QueueConfigurationError(msg)
    if resolved <= 0:
        msg = f"{name} must be greater than 0."
        raise QueueConfigurationError(msg)
    return resolved


def validate_queue_sqlspec_config(sqlspec_config: "object", *, parameter_name: "str" = "sqlspec_config") -> "None":
    """Validate that a SQLSpec configuration uses an unscoped primary pool.

    Queue operations, worker heartbeats, maintenance sweeps, and schema
    reconciliation require read-write access outside request-scoped tenant
    contexts.

    Raises:
        QueueConfigurationError: If ``sqlspec_config`` is a derived read-replica
            configuration or enables ``driver_features['tenant_strategy']``.
    """
    if getattr(sqlspec_config, "is_replica", False) is True or getattr(sqlspec_config, "_is_replica", False) is True:
        msg = (
            f"{parameter_name} cannot use a read-replica SQLSpec configuration; "
            "pass the primary read-write configuration instead."
        )
        raise QueueConfigurationError(msg)
    driver_features = getattr(sqlspec_config, "driver_features", None)
    if isinstance(driver_features, Mapping) and driver_features.get("tenant_strategy") not in (None, False):
        msg = (
            f"{parameter_name} cannot use a SQLSpec configuration with driver_features['tenant_strategy'] enabled; "
            "pass a dedicated administrative primary configuration without tenant_strategy for queue operations."
        )
        raise QueueConfigurationError(msg)


def _derived_table_name_for(table_name: "str", suffix: "str", *, default_override: "str | None" = None) -> "str":
    validated = validate_table_name(table_name)
    parts = validated.rsplit(".", maxsplit=1)
    if len(parts) == 1:
        if default_override is not None and validated == DEFAULT_TABLE_NAME:
            return default_override
        return validate_table_name(_bounded_table_part(validated, suffix))
    schema, table = parts
    if default_override is not None and table == DEFAULT_TABLE_NAME:
        return validate_table_name(f"{schema}.{default_override}")
    return validate_table_name(f"{schema}.{_bounded_table_part(table, suffix)}")


def event_history_table_name_for(table_name: "str") -> "str":
    """Return the default event-history table for a queue table name.

    Schema-qualified names keep their schema and append
    ``DEFAULT_EVENT_HISTORY_TABLE_SUFFIX`` to the table part. Long derived
    names use the same deterministic shortening as maintenance tables.
    """
    return _derived_table_name_for(table_name, DEFAULT_EVENT_HISTORY_TABLE_SUFFIX)


def _bounded_table_part(table: "str", suffix: "str") -> "str":
    candidate = f"{table}{suffix}"
    if len(candidate) <= _MAX_IDENTIFIER_LENGTH:
        return candidate
    digest = sha1(table.encode()).hexdigest()[:8]  # noqa: S324 - non-cryptographic name shortening.
    keep = _MAX_IDENTIFIER_LENGTH - len(suffix) - len(digest) - 1
    return f"{table[:keep]}_{digest}{suffix}"


def maintenance_table_name_for(table_name: "str") -> "str":
    """Return the default maintenance table for a queue table name.

    Schema-qualified names keep their schema and append
    ``DEFAULT_MAINTENANCE_TABLE_SUFFIX`` to the table part. When the
    derived name would exceed the portable identifier limit it is
    deterministically shortened (truncated table part plus a stable hash) so the
    packaged migration and the runtime backend agree on one name.
    """
    return _derived_table_name_for(table_name, DEFAULT_MAINTENANCE_TABLE_SUFFIX, default_override="queue_maintenance")


def task_reservation_table_name_for(table_name: "str") -> "str":
    """Return the default forever-uniqueness reservation table for a queue table.

    Schema-qualified names keep their schema and append
    ``DEFAULT_TASK_RESERVATION_TABLE_SUFFIX`` to the table part. Long derived
    names use the same portable deterministic shortening as maintenance tables.
    """
    return _derived_table_name_for(table_name, DEFAULT_TASK_RESERVATION_TABLE_SUFFIX)


def migration_directory() -> "Path":
    """Return the packaged SQLSpec queue extension migration directory."""
    return Path(str(files("litestar_queues.backends.sqlspec").joinpath("migrations")))
