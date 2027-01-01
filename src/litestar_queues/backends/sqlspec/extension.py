"""SQLSpec queue extension configuration."""

from typing import TYPE_CHECKING, Any

from litestar_queues.backends.sqlspec._typing import (
    DEFAULT_MAINTENANCE_COORDINATION_MODE,
    VALID_MAINTENANCE_COORDINATION_MODES,
    validate_advisory_lock_adapter,
    validate_maintenance_coordination,
)
from litestar_queues.backends.sqlspec.schema import (
    DEFAULT_TABLE_NAME,
    QUEUE_EXTENSION_NAME,
    event_history_table_name_for,
    maintenance_table_name_for,
    migration_directory,
    resolve_column_map,
    task_reservation_table_name_for,
    validate_native_uuid_id,
    validate_positive_finite_float,
    validate_table_name,
)
from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore, _adapter_name, _validate_queue_store_class
from litestar_queues.events import validate_event_history_extra_columns

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    from litestar_queues.backends.sqlspec._typing import MaintenanceCoordinationMode, SQLSpecConfig
    from litestar_queues.events import EventHistoryExtraColumn

__all__ = (
    "DEFAULT_MAINTENANCE_COORDINATION_MODE",
    "QUEUE_EXTENSION_NAME",
    "VALID_MAINTENANCE_COORDINATION_MODES",
    "configure_events_migration_extension",
    "configure_queue_migration_extension",
    "queue_migration_directory",
    "validate_maintenance_coordination",
)

_EVENTS_EXTENSION_NAME = "events"
_EVENTS_MIGRATIONS_SPEC = "sqlspec.extensions.events:migrations"


def configure_events_migration_extension(
    sqlspec_config: "SQLSpecConfig",
    *,
    backend: "str | None",
    queue_table: "str | None" = None,
    manage_schema: "bool" = True,
) -> "None":
    """Register SQLSpec's events queue reconciler for native wakeup provisioning.

    Registering the events extension via ``add_extension_migrations`` in
    reconcile mode lets SQLSpec converge its bundled events queue table on
    migrate-up, so a capability-native backend gets its durable events queue
    table with no manual step. Existing events settings and adopter-supplied
    ``migrations_path`` values are preserved; only unset keys are filled in.

    The events queue table is package-owned, so ``manage_schema=False`` leaves
    nothing registered: any events settings and reconciler registration already
    on the config are removed, so an application that owns its schema receives
    no package DDL whatever ran before. That holds whether or not a durable
    events table would otherwise be provisioned.

    A ``backend`` of ``None`` means no durable events table is needed and leaves
    the config untouched. The events extension is SQLSpec's own rather than this
    package's, so an application may have registered it for its own use, and a
    transport that needs no events table is not grounds for removing it.
    """
    if not manage_schema:
        sqlspec_config.remove_extension_migrations(_EVENTS_EXTENSION_NAME)
        return
    if backend is None:
        return
    extension_config = dict(sqlspec_config.extension_config or {})
    events_settings = dict(extension_config.get(_EVENTS_EXTENSION_NAME, {}) or {})
    events_settings.setdefault("backend", backend)
    if queue_table is not None:
        events_settings.setdefault("queue_table", queue_table)
    migrations_path = events_settings.get("migrations_path") or _EVENTS_MIGRATIONS_SPEC
    sqlspec_config.add_extension_migrations(
        _EVENTS_EXTENSION_NAME, migrations_path, events_settings, migration_mode="reconcile"
    )


def queue_migration_directory() -> "Path":
    """Return the queue extension migration directory."""
    return migration_directory()


def configure_queue_migration_extension(
    sqlspec_config: "SQLSpecConfig",
    *,
    queue_table_name: "str" = DEFAULT_TABLE_NAME,
    event_history_enabled: "bool" = False,
    event_history_table_name: "str | None" = None,
    event_history_extra_columns: "Sequence[EventHistoryExtraColumn]" = (),
    maintenance_table_name: "str | None" = None,
    maintenance_coordination: "MaintenanceCoordinationMode" = DEFAULT_MAINTENANCE_COORDINATION_MODE,
    task_reservation_table_name: "str | None" = None,
    column_map: "Mapping[str, str] | None" = None,
    manage_schema: "bool" = True,
    terminal_ttl: "float | None" = None,
    native_uuid_id: "bool" = False,
    queue_store_class: "type[SQLSpecQueueStore] | None" = None,
) -> "None":
    """Register the packaged queue reconciler with SQLSpec's extension runner.

    Registers the queue extension in reconcile mode via
    ``add_extension_migrations``. ``manage_schema=False`` declares that the
    application owns the queue schema, so nothing stays registered: no
    extension settings, no migration directory, and no reconciler for SQLSpec
    to discover or apply. A registration written by an earlier call on the same
    config is removed, so the postcondition holds regardless of call order.
    For Spanner without an explicit ``queue_store_class``, settings are
    preserved without registering a reconciler and tables are created by
    ``create_schema()``.
    """
    validated_coordination = validate_maintenance_coordination(maintenance_coordination)
    if validated_coordination == "advisory_lock":
        validate_advisory_lock_adapter(sqlspec_config, parameter_name="sqlspec_config")
    if not manage_schema:
        sqlspec_config.remove_extension_migrations(QUEUE_EXTENSION_NAME)
        return
    queue_settings = _configure_extension_settings(
        sqlspec_config,
        queue_table_name=queue_table_name,
        event_history_enabled=event_history_enabled,
        event_history_table_name=event_history_table_name,
        event_history_extra_columns=event_history_extra_columns,
        maintenance_table_name=maintenance_table_name,
        maintenance_coordination=validated_coordination,
        task_reservation_table_name=task_reservation_table_name,
        column_map=column_map,
        terminal_ttl=terminal_ttl,
        native_uuid_id=native_uuid_id,
        queue_store_class=queue_store_class,
    )
    if (
        _adapter_name(sqlspec_config) == "spanner"
        and queue_store_class is None
        and getattr(sqlspec_config, "queue_store_class", None) is None
    ):
        queue_settings.pop("migrations_path", None)
        queue_settings.pop("migration_mode", None)
        sqlspec_config.remove_extension_migrations(QUEUE_EXTENSION_NAME)
        extension_config = dict(sqlspec_config.extension_config or {})
        extension_config[QUEUE_EXTENSION_NAME] = queue_settings
        sqlspec_config.extension_config = extension_config
        return
    sqlspec_config.add_extension_migrations(
        QUEUE_EXTENSION_NAME, queue_migration_directory(), queue_settings, migration_mode="reconcile"
    )


def _configure_extension_settings(
    sqlspec_config: "SQLSpecConfig",
    *,
    queue_table_name: "str",
    event_history_enabled: "bool" = False,
    event_history_table_name: "str | None" = None,
    event_history_extra_columns: "Sequence[EventHistoryExtraColumn]" = (),
    maintenance_table_name: "str | None" = None,
    maintenance_coordination: "MaintenanceCoordinationMode" = DEFAULT_MAINTENANCE_COORDINATION_MODE,
    task_reservation_table_name: "str | None" = None,
    column_map: "Mapping[str, str] | None" = None,
    terminal_ttl: "float | None" = None,
    native_uuid_id: "bool" = False,
    queue_store_class: "type[SQLSpecQueueStore] | None" = None,
) -> "dict[str, Any]":
    validated_coordination = validate_maintenance_coordination(maintenance_coordination)
    validated_native_uuid_id = validate_native_uuid_id(native_uuid_id, name="SQLSpec queue extension native_uuid_id")
    validated_store_class = _validate_queue_store_class(
        queue_store_class, name="SQLSpec queue extension queue_store_class"
    )
    extension_config = dict(sqlspec_config.extension_config or {})
    queue_settings = dict(extension_config.get(QUEUE_EXTENSION_NAME, {}) or {})
    queue_settings.pop("table_name", None)
    queue_settings["queue_table_name"] = validate_table_name(queue_table_name)
    queue_settings["maintenance_coordination"] = validated_coordination
    if event_history_enabled:
        queue_settings["event_history_enabled"] = True
        queue_settings["event_history_table_name"] = validate_table_name(
            event_history_table_name or event_history_table_name_for(queue_table_name)
        )
        queue_settings["event_history_extra_columns"] = tuple(
            {"name": column.name, "source": column.source, "indexed": column.indexed}
            for column in validate_event_history_extra_columns(event_history_extra_columns)
        )
    else:
        queue_settings.pop("event_history_enabled", None)
        queue_settings.pop("event_history_table_name", None)
        queue_settings.pop("event_history_extra_columns", None)
    if validated_coordination == "advisory_lock":
        queue_settings.pop("maintenance_table_name", None)
    else:
        queue_settings["maintenance_table_name"] = validate_table_name(
            maintenance_table_name or maintenance_table_name_for(queue_table_name)
        )
    queue_settings["task_reservation_table_name"] = validate_table_name(
        task_reservation_table_name or task_reservation_table_name_for(queue_table_name)
    )
    if column_map is not None:
        queue_settings["column_map"] = resolve_column_map(column_map)
    if terminal_ttl is not None:
        queue_settings["terminal_ttl"] = validate_positive_finite_float(
            terminal_ttl, name="SQLSpec queue extension terminal_ttl"
        )
    else:
        queue_settings.pop("terminal_ttl", None)
    if validated_native_uuid_id:
        queue_settings["native_uuid_id"] = True
    else:
        queue_settings.pop("native_uuid_id", None)
    if validated_store_class is not None:
        queue_settings["queue_store_class"] = validated_store_class
    else:
        queue_settings.pop("queue_store_class", None)
    extension_config[QUEUE_EXTENSION_NAME] = queue_settings
    sqlspec_config.extension_config = extension_config
    return queue_settings
