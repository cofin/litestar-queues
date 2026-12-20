import dataclasses
import inspect
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast, get_args
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("sqlspec")

from litestar import Litestar
from sqlspec import ReplicaSpec, SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig

from litestar_queues import QueueConfig, QueuePlugin
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend, SQLSpecWorkerWakeupConfig
from litestar_queues.backends.sqlspec import extension as sqlspec_extension
from litestar_queues.backends.sqlspec import typing as sqlspec_typing
from litestar_queues.backends.sqlspec.event_sink import SQLSpecQueueEventSink
from litestar_queues.backends.sqlspec.extension import (
    DEFAULT_MAINTENANCE_COORDINATION_MODE,
    DEFAULT_MIGRATION_MODE,
    QUEUE_EXTENSION_NAME,
    VALID_MAINTENANCE_COORDINATION_MODES,
    VALID_MIGRATION_MODES,
    configure_events_migration_extension,
    configure_queue_migration_extension,
    queue_migration_directory,
    validate_maintenance_coordination,
    validate_migration_mode,
)
from litestar_queues.backends.sqlspec.schema import event_history_table_name_for, validate_positive_finite_float
from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore, _adapter_name
from litestar_queues.events import EventHistoryConfig, EventHistoryExtraColumn, QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import QueuedTaskRecord

_AsyncpgConfig: Any
try:
    from sqlspec.adapters.asyncpg import AsyncpgConfig as _AsyncpgConfig
except ImportError:
    _AsyncpgConfig = None

if TYPE_CHECKING:
    from pathlib import Path

    from sqlspec.extensions.events import AsyncEventChannel


class _EventChannel:
    _backend_name = "poll_queue"

    def __init__(self) -> None:
        self.published: list[str] = []

    async def publish(self, channel: str, *_args: Any) -> None:
        self.published.append(channel)

    async def shutdown(self) -> None:
        return None


@pytest.mark.anyio
async def test_sqlspec_events_extension_does_not_select_worker_wakeup_transport() -> None:
    """Worker wakeup transport has one typed selection path."""
    sqlspec_config = AiosqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"events": {"backend": "poll_queue"}}
    )
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))

    await backend.open()
    try:
        assert backend.capabilities.supports_worker_wakeups is False
        assert backend.capabilities.wakeup_backend is None
    finally:
        await backend.close()


@pytest.mark.anyio
async def test_sqlspec_legacy_queue_settings_do_not_override_typed_worker_wakeups() -> None:
    """Only SQLSpecWorkerWakeupConfig controls wakeup enablement and channel naming."""
    channel = _EventChannel()
    sqlspec_config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={QUEUE_EXTENSION_NAME: {"notifications": False, "wakeup_channel": "legacy"}},
    )
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=sqlspec_config,
            worker_wakeups=SQLSpecWorkerWakeupConfig(channel=cast("AsyncEventChannel", channel), channel_name="typed"),
        )
    )

    await backend.open()
    try:
        await backend.notify_new_task(QueuedTaskRecord(task_name="tasks.typed_wakeup"))
        assert backend.capabilities.supports_worker_wakeups is True
        assert channel.published == ["typed"]
    finally:
        await backend.close()


def test_the_sqlspec_backend_registers_its_own_migrations_through_the_plugin() -> None:
    """QueuePlugin reaches SQLSpec migrations through the backend-owned hook."""
    sqlspec_config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={QUEUE_EXTENSION_NAME: {"table_name": "legacy_jobs"}},
    )
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config, queue_table_name="jobs")

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    queue_settings = commands.extension_configs[QUEUE_EXTENSION_NAME]
    assert queue_settings["queue_table_name"] == "jobs"
    assert "table_name" not in queue_settings
    assert queue_settings["maintenance_table_name"] == "jobs_maintenance"
    assert QUEUE_EXTENSION_NAME in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations


def test_only_backends_that_own_migrations_advertise_the_hook() -> None:
    """The plugin's extension point is a protocol, not a hard-coded backend list."""
    from litestar_queues.backends.redis import RedisBackendConfig
    from litestar_queues.config import MigrationConfiguringBackend

    assert isinstance(SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig()), MigrationConfiguringBackend)
    assert not isinstance(RedisBackendConfig(url="redis://localhost:6379/0"), MigrationConfiguringBackend)


@pytest.mark.anyio
async def test_sqlspec_worker_control_publishes_on_its_own_channel() -> None:
    """The control hint rides the events channel under its own NOTIFY identifier."""
    channel = _EventChannel()
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=sqlspec_config,
            worker_wakeups=SQLSpecWorkerWakeupConfig(channel=cast("AsyncEventChannel", channel)),
        )
    )

    await backend.open()
    try:
        await backend.notify_worker_control("worker-a")
        assert channel.published == ["litestar_queues_worker_control"]
    finally:
        await backend.close()


@pytest.mark.anyio
async def test_sqlspec_worker_control_falls_back_to_polling_without_wakeups() -> None:
    """A polling-only adapter keeps the base no-op publish and poll wait."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))

    await backend.open()
    try:
        assert backend.capabilities.supports_worker_wakeups is False
        await backend.notify_worker_control("worker-a")
        assert await backend.wait_for_worker_control(worker_id="worker-a", timeout=0) is False
    finally:
        await backend.close()


def test_dispatch_checked_mapping_is_carried_into_migrations() -> None:
    from litestar_queues import QueueConfig

    config = AiosqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"unrelated": {"enabled": True}}
    )
    backend_config = SQLSpecBackendConfig(sqlspec_config=config, column_map={"dispatch_checked_at": "last_scan"})
    backend_config.configure_migrations(QueueConfig(queue_backend=backend_config))
    settings = cast("dict[str, Any]", config.extension_config[QUEUE_EXTENSION_NAME])
    assert settings["column_map"]["dispatch_checked_at"] == "last_scan"
    assert config.extension_config["unrelated"] == {"enabled": True}


def test_dispatch_checked_store_mapping_precedence() -> None:
    from litestar_queues.backends.sqlspec.extension import configure_queue_migration_extension
    from litestar_queues.backends.sqlspec.stores import create_queue_store

    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(config, column_map={"dispatch_checked_at": "configured_check"})
    configure_queue_migration_extension(config)
    inherited = create_queue_store(config)
    overridden = create_queue_store(config, column_map={"dispatch_checked_at": "explicit_check"})
    assert "configured_check" in inherited.dispatch_repair_index_sql()
    assert "explicit_check" in overridden.dispatch_repair_index_sql()


def test_manage_schema_false_registers_no_packaged_queue_migration() -> None:
    """An application that owns its schema receives no packaged queue revision."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config, manage_schema=False)

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert QUEUE_EXTENSION_NAME not in commands.extension_configs
    assert QUEUE_EXTENSION_NAME not in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_configs
    assert QUEUE_EXTENSION_NAME not in (sqlspec_config.extension_config or {})


def test_manage_schema_false_registers_no_packaged_events_migration() -> None:
    """The package-owned events queue table is schema-managing and follows the same rule."""
    from litestar import Litestar

    from litestar_queues import QueueConfig, QueuePlugin

    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend_config = SQLSpecBackendConfig(
        sqlspec_config=sqlspec_config,
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="poll_queue"),
        manage_schema=False,
    )

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    assert "events" not in (sqlspec_config.extension_config or {})


def test_manage_schema_true_still_registers_both_packaged_migrations() -> None:
    """Owning the schema keeps packaged migrations registered with unchanged settings."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend_config = SQLSpecBackendConfig(
        sqlspec_config=sqlspec_config,
        queue_table_name="jobs",
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="poll_queue"),
    )

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    queue_settings = commands.extension_configs[QUEUE_EXTENSION_NAME]
    assert queue_settings["queue_table_name"] == "jobs"
    assert queue_settings["maintenance_table_name"] == "jobs_maintenance"
    assert queue_settings["task_reservation_table_name"] == "jobs_reservation"
    assert QUEUE_EXTENSION_NAME in reconciler_names
    assert "events" in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert "events" not in commands.runner.extension_migrations
    assert commands.runner.extension_configs[QUEUE_EXTENSION_NAME] == queue_settings
    events_settings = cast("dict[str, Any]", (sqlspec_config.extension_config or {})["events"])
    assert events_settings["backend"] == "poll_queue"


@pytest.mark.parametrize(
    ("migration_mode", "expect_reconciler", "expect_versioned"),
    [(None, True, False), ("reconcile", True, False), ("versioned", False, True)],
)
def test_plugin_discovery_partitions_extensions_by_migration_mode(
    migration_mode: Any, expect_reconciler: bool, expect_versioned: bool
) -> None:
    """QueuePlugin discovery partitions queue and events extensions by migration_mode."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend_kwargs: dict[str, Any] = {
        "sqlspec_config": sqlspec_config,
        "queue_table_name": "jobs",
        "worker_wakeups": SQLSpecWorkerWakeupConfig(transport="poll_queue"),
    }
    if migration_mode is not None:
        backend_kwargs["migration_mode"] = migration_mode
    backend_config = SQLSpecBackendConfig(**backend_kwargs)

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert (QUEUE_EXTENSION_NAME in reconciler_names) is expect_reconciler
    assert ("events" in reconciler_names) is expect_reconciler
    assert (QUEUE_EXTENSION_NAME in commands.runner.extension_migrations) is expect_versioned
    assert ("events" in commands.runner.extension_migrations) is expect_versioned
    assert QUEUE_EXTENSION_NAME in commands.extension_configs
    assert "events" in commands.extension_configs


def test_manage_schema_false_on_the_direct_extension_call_registers_nothing() -> None:
    """The documented standalone migration path honors adopter-owned schema too."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(sqlspec_config, queue_table_name="jobs", manage_schema=False)
    configure_events_migration_extension(sqlspec_config, backend="poll_queue", manage_schema=False)

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert QUEUE_EXTENSION_NAME not in commands.extension_configs
    assert "events" not in commands.extension_configs
    assert QUEUE_EXTENSION_NAME not in reconciler_names
    assert "events" not in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert "events" not in commands.runner.extension_migrations
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_configs
    assert sqlspec_config.extension_config in (None, {})


def test_manage_schema_false_removes_an_earlier_queue_registration() -> None:
    """A registration made before the plugin runs does not survive adopter-owned schema."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(sqlspec_config)
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config, manage_schema=False)

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert QUEUE_EXTENSION_NAME not in commands.extension_configs
    assert QUEUE_EXTENSION_NAME not in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_configs
    assert QUEUE_EXTENSION_NAME not in (sqlspec_config.extension_config or {})


def test_manage_schema_false_on_the_direct_extension_call_removes_an_earlier_registration() -> None:
    """The documented standalone recipe is undone by a later adopter-owned call."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(sqlspec_config, queue_table_name="jobs")
    configure_queue_migration_extension(sqlspec_config, queue_table_name="jobs", manage_schema=False)

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert QUEUE_EXTENSION_NAME not in commands.extension_configs
    assert QUEUE_EXTENSION_NAME not in reconciler_names
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_configs
    assert QUEUE_EXTENSION_NAME not in (sqlspec_config.extension_config or {})


def test_manage_schema_false_removes_an_earlier_events_registration() -> None:
    """The packaged events queue migration is deregistered the same way."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_events_migration_extension(sqlspec_config, backend="poll_queue")
    configure_events_migration_extension(sqlspec_config, backend="poll_queue", manage_schema=False)

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert "events" not in commands.extension_configs
    assert "events" not in reconciler_names
    assert "events" not in commands.runner.extension_migrations
    assert "events" not in commands.runner.extension_configs
    assert "events" not in (sqlspec_config.extension_config or {})
    assert "events" not in (sqlspec_config.migration_config or {}).get("include_extensions", [])


def test_manage_schema_false_removes_an_earlier_events_registration_through_the_plugin() -> None:
    """The plugin path deregisters an events registration made before it ran."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_events_migration_extension(sqlspec_config, backend="poll_queue")
    backend_config = SQLSpecBackendConfig(
        sqlspec_config=sqlspec_config,
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="poll_queue"),
        manage_schema=False,
    )

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert "events" not in commands.extension_configs
    assert "events" not in reconciler_names
    assert "events" not in commands.runner.extension_migrations
    assert "events" not in commands.runner.extension_configs
    assert "events" not in (sqlspec_config.extension_config or {})


def test_manage_schema_false_removes_an_earlier_events_registration_without_wakeups() -> None:
    """Disabled wakeups do not exempt an events registration from adopter-owned schema."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_events_migration_extension(sqlspec_config, backend="poll_queue")
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config, worker_wakeups=None, manage_schema=False)

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert "events" not in commands.extension_configs
    assert "events" not in reconciler_names
    assert "events" not in commands.runner.extension_migrations
    assert "events" not in commands.runner.extension_configs
    assert "events" not in (sqlspec_config.extension_config or {})


def test_an_adopter_events_registration_survives_a_transport_that_needs_no_events_table() -> None:
    """A polling adapter leaves SQLSpec's own events extension registration alone."""
    from litestar import Litestar

    from litestar_queues import QueueConfig, QueuePlugin
    from litestar_queues.backends.sqlspec.extension import configure_events_migration_extension

    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_events_migration_extension(sqlspec_config, backend="poll_queue")
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config)

    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    events_settings = cast("dict[str, Any]", (sqlspec_config.extension_config or {})["events"])
    assert events_settings["backend"] == "poll_queue"


@pytest.mark.anyio
async def test_manage_schema_switching_to_false_leaves_the_applied_revision_alone(tmp_path: "Path") -> None:
    """Switching an already-migrated database to adopter-owned schema is a no-op.

    SQLSpec's ``auto_sync`` reconciliation does not delete the applied
    ``ext_litestar_queues_0001`` row when the revision stops being discoverable,
    and it drops no packaged table: the second ``migrate_up`` simply finds
    nothing to do.
    """
    from litestar_queues.backends.sqlspec.extension import configure_queue_migration_extension

    database = str(tmp_path / "queue.db")
    script_location = tmp_path / "migrations"
    script_location.mkdir()

    def make_config() -> AiosqliteConfig:
        return AiosqliteConfig(
            connection_config={"database": database}, migration_config={"script_location": str(script_location)}
        )

    async def applied_revisions(config: AiosqliteConfig) -> "list[str]":
        async with config.provide_session() as driver:
            rows = await driver.select("SELECT version_num FROM ddl_migrations ORDER BY version_num")
        return [str(row["version_num"]) for row in rows]

    async def table_names(config: AiosqliteConfig) -> "list[str]":
        async with config.provide_session() as driver:
            rows = await driver.select("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        return [str(row["name"]) for row in rows]

    owned = make_config()
    configure_queue_migration_extension(owned, queue_table_name="queue_task", migration_mode="versioned")
    await owned.migrate_up(echo=False)
    try:
        assert await applied_revisions(owned) == ["ext_litestar_queues_0001"]
        migrated_tables = await table_names(owned)
    finally:
        await owned.close_pool()
    assert "queue_task" in migrated_tables

    adopter = make_config()
    configure_queue_migration_extension(
        adopter, queue_table_name="queue_task", manage_schema=False, migration_mode="versioned"
    )
    await adopter.migrate_up(echo=False)
    try:
        assert await applied_revisions(adopter) == ["ext_litestar_queues_0001"]
        assert await table_names(adopter) == migrated_tables
    finally:
        await adopter.close_pool()


@pytest.mark.anyio
async def test_migration_registration_toggle_preserves_adopter_options_and_history(tmp_path: "Path") -> None:
    from litestar_queues.backends.sqlspec.extension import configure_queue_migration_extension

    scripts = tmp_path / "application_migrations"
    scripts.mkdir()
    unrelated = tmp_path / "other_migrations"
    unrelated.mkdir()
    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "toggle.db")},
        migration_config={"script_location": str(scripts), "version_table_name": "application_revisions"},
    )
    config.add_extension_migrations("unrelated", unrelated, {"application_option": "preserved"})
    config.get_migration_commands()
    configure_queue_migration_extension(config, queue_table_name="jobs", manage_schema=False)
    try:
        await config.migrate_up(echo=False)
        async with config.provide_session() as driver:
            assert await driver.select("SELECT version_num FROM application_revisions") == []
            assert await driver.select("SELECT name FROM sqlite_master WHERE name='jobs'") == []

        configure_queue_migration_extension(config, queue_table_name="jobs", migration_mode="versioned")
        commands = config.get_migration_commands()
        assert commands.extension_configs[QUEUE_EXTENSION_NAME]["queue_table_name"] == "jobs"
        await config.migrate_up(echo=False)
        async with config.provide_session() as driver:
            before = await driver.select("SELECT * FROM application_revisions ORDER BY version_num")
            tables = await driver.select("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        assert [row["version_num"] for row in before] == ["ext_litestar_queues_0001"]

        for manage_schema in (False, False, True):
            config.get_migration_commands()
            configure_queue_migration_extension(
                config, queue_table_name="jobs", manage_schema=manage_schema, migration_mode="versioned"
            )
            commands = config.get_migration_commands()
            assert (QUEUE_EXTENSION_NAME in commands.runner.extension_migrations) is manage_schema
            unrelated_settings = cast("dict[str, Any]", config.extension_config["unrelated"])
            assert unrelated_settings["application_option"] == "preserved"
            assert config.migration_config["script_location"] == str(scripts)
            assert config.migration_config["version_table_name"] == "application_revisions"
            assert "unrelated" in config.migration_config["include_extensions"]
            await config.migrate_up(echo=False)
            async with config.provide_session() as driver:
                assert await driver.select("SELECT * FROM application_revisions ORDER BY version_num") == before
                assert await driver.select("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name") == tables
    finally:
        await config.close_pool()


@pytest.mark.parametrize(
    ("symbol_name", "expected_literal_args"), [("ExtensionMigrationMode", ("versioned", "reconcile"))]
)
def test_sqlspec_typing_facade_exports_extension_migration_mode(
    symbol_name: str, expected_literal_args: tuple[str, ...]
) -> None:
    """The SQLSpec typing facade exposes ExtensionMigrationMode with versioned and reconcile literals."""
    assert symbol_name in sqlspec_typing.__all__
    assert get_args(getattr(sqlspec_typing, symbol_name)) == expected_literal_args


@pytest.mark.parametrize(
    ("param_name", "expected_kind", "expected_default", "expected_annotation"),
    [
        ("name", inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.empty, str),
        ("migrations_path", inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.empty, "str | Path"),
        ("settings", inspect.Parameter.POSITIONAL_OR_KEYWORD, None, "dict[str, Any] | None"),
        ("migration_mode", inspect.Parameter.KEYWORD_ONLY, None, "ExtensionMigrationMode | None"),
    ],
)
def test_sqlspec_config_protocol_add_extension_migrations_signature(
    param_name: str, expected_kind: Any, expected_default: Any, expected_annotation: Any
) -> None:
    """SQLSpecConfig.add_extension_migrations accepts keyword-only migration_mode."""
    params = inspect.signature(sqlspec_typing.SQLSpecConfig.add_extension_migrations).parameters

    assert param_name in params
    parameter = params[param_name]
    assert parameter.kind is expected_kind
    assert parameter.default is expected_default
    assert parameter.annotation == expected_annotation


class _SpySQLSpecConfig:
    """Minimal spy double recording extension migration calls and config mutations."""

    __slots__ = ("calls", "extension_config", "migration_config", "removed")

    def __init__(self, extension_config: "dict[str, Any] | None" = None) -> None:
        self.extension_config: dict[str, Any] = {} if extension_config is None else dict(extension_config)
        self.migration_config: dict[str, Any] = {}
        self.calls: list[tuple[str, Any, dict[str, Any] | None, Any]] = []
        self.removed: list[str] = []

    def add_extension_migrations(
        self, name: str, migrations_path: Any, settings: "dict[str, Any] | None" = None, *, migration_mode: Any = None
    ) -> None:
        self.calls.append((name, migrations_path, None if settings is None else dict(settings), migration_mode))
        merged = dict(self.extension_config.get(name) or {})
        if settings:
            merged.update(settings)
        merged["migrations_path"] = migrations_path
        if migration_mode is not None:
            merged["migration_mode"] = migration_mode
        self.extension_config[name] = merged

    def remove_extension_migrations(self, name: str) -> bool:
        self.removed.append(name)
        return self.extension_config.pop(name, None) is not None


@pytest.mark.parametrize(
    ("symbol_name", "expected_value"),
    [("DEFAULT_MIGRATION_MODE", "reconcile"), ("VALID_MIGRATION_MODES", frozenset({"versioned", "reconcile"}))],
)
def test_extension_module_exports_migration_mode_constants(symbol_name: str, expected_value: Any) -> None:
    """The SQLSpec extension module exports migration mode defaults, valid set, and validator."""
    assert symbol_name in sqlspec_extension.__all__
    assert "validate_migration_mode" in sqlspec_extension.__all__
    assert getattr(sqlspec_extension, symbol_name) == expected_value


@pytest.mark.parametrize("mode", ["versioned", "reconcile"])
def test_validate_migration_mode_accepts_valid_modes(mode: str) -> None:
    """validate_migration_mode returns valid literal mode strings unchanged."""
    assert validate_migration_mode(mode) == mode
    assert mode in VALID_MIGRATION_MODES


@pytest.mark.parametrize("bad_mode", [True, False, None, "", "auto", 123])
def test_validate_migration_mode_rejects_invalid_values(bad_mode: Any) -> None:
    """validate_migration_mode rejects booleans, None, and unknown mode strings."""
    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec migration_mode"):
        validate_migration_mode(bad_mode)


@pytest.mark.parametrize("bad_mode", [True, False, "", "auto", 123])
@pytest.mark.parametrize("manage_schema", [True, False])
@pytest.mark.parametrize("backend", ["poll_queue", None])
def test_configure_events_migration_extension_rejects_invalid_migration_mode_immediately(
    bad_mode: Any, manage_schema: bool, backend: "str | None"
) -> None:
    """Invalid non-None migration_mode fails before removal or early return."""
    spy_cfg = _SpySQLSpecConfig({"events": {"backend": "custom"}})

    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec migration_mode"):
        configure_events_migration_extension(
            cast("Any", spy_cfg), backend=backend, manage_schema=manage_schema, migration_mode=bad_mode
        )

    assert spy_cfg.calls == []
    assert spy_cfg.removed == []
    assert spy_cfg.extension_config == {"events": {"backend": "custom"}}


@pytest.mark.parametrize("bad_mode", [True, False, "", "auto", 123])
@pytest.mark.parametrize("manage_schema", [True, False])
def test_configure_queue_migration_extension_rejects_invalid_migration_mode_immediately(
    bad_mode: Any, manage_schema: bool
) -> None:
    """Invalid non-None migration_mode fails before queue registration or removal."""
    spy_cfg = _SpySQLSpecConfig({QUEUE_EXTENSION_NAME: {"queue_table_name": "existing"}})

    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec migration_mode"):
        configure_queue_migration_extension(cast("Any", spy_cfg), manage_schema=manage_schema, migration_mode=bad_mode)

    assert spy_cfg.calls == []
    assert spy_cfg.removed == []
    assert spy_cfg.extension_config == {QUEUE_EXTENSION_NAME: {"queue_table_name": "existing"}}


@pytest.mark.parametrize("mode", [None, "versioned", "reconcile"])
def test_configure_events_migration_extension_forwards_migration_mode_spy(mode: Any) -> None:
    """configure_events_migration_extension resolves None and forwards migration_mode via add_extension_migrations."""
    spy_cfg = _SpySQLSpecConfig()
    expected_mode = DEFAULT_MIGRATION_MODE if mode is None else mode

    configure_events_migration_extension(
        cast("Any", spy_cfg), backend="poll_queue", queue_table="custom_events", migration_mode=mode
    )

    assert spy_cfg.calls == [
        (
            "events",
            "sqlspec.extensions.events:migrations",
            {"backend": "poll_queue", "queue_table": "custom_events"},
            expected_mode,
        )
    ]
    assert spy_cfg.extension_config["events"] == {
        "backend": "poll_queue",
        "queue_table": "custom_events",
        "migrations_path": "sqlspec.extensions.events:migrations",
        "migration_mode": expected_mode,
    }


@pytest.mark.parametrize("mode", [None, "versioned", "reconcile"])
def test_configure_queue_migration_extension_forwards_migration_mode_spy(mode: Any) -> None:
    """configure_queue_migration_extension resolves None and forwards migration_mode via add_extension_migrations."""
    spy_cfg = _SpySQLSpecConfig()
    expected_mode = DEFAULT_MIGRATION_MODE if mode is None else mode

    configure_queue_migration_extension(cast("Any", spy_cfg), queue_table_name="jobs", migration_mode=mode)

    assert len(spy_cfg.calls) == 1
    name, migrations_path, settings, recorded_mode = spy_cfg.calls[0]
    assert name == QUEUE_EXTENSION_NAME
    assert migrations_path == queue_migration_directory()
    assert settings is not None
    assert settings["queue_table_name"] == "jobs"
    assert settings["maintenance_table_name"] == "jobs_maintenance"
    assert settings["task_reservation_table_name"] == "jobs_reservation"
    assert recorded_mode == expected_mode
    assert spy_cfg.extension_config[QUEUE_EXTENSION_NAME]["migration_mode"] == expected_mode


@pytest.mark.parametrize("mode", [None, "versioned", "reconcile"])
def test_configure_events_preserves_custom_migrations_path_and_none_backend(mode: Any) -> None:
    """Adopter events migrations_path is forwarded and backend=None leaves adopter config untouched."""
    expected_mode = DEFAULT_MIGRATION_MODE if mode is None else mode
    custom_cfg = _SpySQLSpecConfig({"events": {"migrations_path": "custom.pkg:migrations"}})

    configure_events_migration_extension(cast("Any", custom_cfg), backend="poll_queue", migration_mode=mode)

    assert custom_cfg.calls == [
        (
            "events",
            "custom.pkg:migrations",
            {"migrations_path": "custom.pkg:migrations", "backend": "poll_queue"},
            expected_mode,
        )
    ]

    preserved_cfg = _SpySQLSpecConfig({"events": {"backend": "custom", "migrations_path": "adopter.pkg:migrations"}})
    configure_events_migration_extension(cast("Any", preserved_cfg), backend=None, migration_mode=mode)

    assert preserved_cfg.calls == []
    assert preserved_cfg.removed == []
    assert preserved_cfg.extension_config == {
        "events": {"backend": "custom", "migrations_path": "adopter.pkg:migrations"}
    }


@pytest.mark.parametrize("mode", [None, "versioned", "reconcile"])
def test_configure_extensions_manage_schema_false_removes_without_adding(mode: Any) -> None:
    """manage_schema=False removes registrations without writing stale migration_mode."""
    spy_cfg = _SpySQLSpecConfig({
        "events": {"backend": "poll_queue", "migration_mode": "reconcile"},
        QUEUE_EXTENSION_NAME: {"queue_table_name": "jobs", "migration_mode": "reconcile"},
    })

    configure_events_migration_extension(
        cast("Any", spy_cfg), backend="poll_queue", manage_schema=False, migration_mode=mode
    )
    configure_queue_migration_extension(cast("Any", spy_cfg), manage_schema=False, migration_mode=mode)

    assert spy_cfg.calls == []
    assert spy_cfg.removed == ["events", QUEUE_EXTENSION_NAME]
    assert spy_cfg.extension_config == {}


@pytest.mark.parametrize(
    ("mode", "expected_mode", "expect_reconciler", "expect_versioned"),
    [
        (None, "reconcile", True, False),
        ("reconcile", "reconcile", True, False),
        ("versioned", "versioned", False, True),
    ],
)
def test_aiosqlite_get_migration_commands_includes_migration_mode(
    mode: Any, expected_mode: str, expect_reconciler: bool, expect_versioned: bool
) -> None:
    """Live AiosqliteConfig partitions queue and events extensions by migration_mode."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})

    configure_events_migration_extension(sqlspec_config, backend="poll_queue", migration_mode=mode)
    configure_queue_migration_extension(sqlspec_config, migration_mode=mode)

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert commands.extension_configs["events"]["migration_mode"] == expected_mode
    assert commands.extension_configs[QUEUE_EXTENSION_NAME]["migration_mode"] == expected_mode
    assert ("events" in reconciler_names) is expect_reconciler
    assert (QUEUE_EXTENSION_NAME in reconciler_names) is expect_reconciler
    assert ("events" in commands.runner.extension_migrations) is expect_versioned
    assert (QUEUE_EXTENSION_NAME in commands.runner.extension_migrations) is expect_versioned


def test_sqlspec_backend_config_default_migration_mode() -> None:
    """SQLSpecBackendConfig defaults migration_mode to reconcile."""
    config = SQLSpecBackendConfig()

    assert config.migration_mode == "reconcile"
    assert config.migration_mode == DEFAULT_MIGRATION_MODE


@pytest.mark.parametrize("mode", ["versioned", "reconcile"])
def test_sqlspec_backend_config_accepts_valid_migration_mode(mode: Any) -> None:
    """SQLSpecBackendConfig accepts versioned and reconcile migration modes."""
    config = SQLSpecBackendConfig(migration_mode=mode)

    assert config.migration_mode == mode


@pytest.mark.parametrize("bad_mode", [True, False, None, "", "auto", 123])
def test_sqlspec_backend_config_rejects_invalid_migration_mode(bad_mode: Any) -> None:
    """SQLSpecBackendConfig rejects invalid, boolean, and None migration_mode values in __post_init__."""
    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec migration_mode"):
        SQLSpecBackendConfig(migration_mode=bad_mode)


@pytest.mark.parametrize("mode", ["versioned", "reconcile"])
def test_sqlspec_backend_config_configure_migrations_forwards_mode_to_both_extensions(mode: Any) -> None:
    """configure_migrations forwards migration_mode to events then litestar_queues in order."""
    spy_cfg = _SpySQLSpecConfig()
    backend_config = SQLSpecBackendConfig(
        sqlspec_config=cast("Any", spy_cfg),
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="poll_queue"),
        migration_mode=mode,
    )

    backend_config.configure_migrations(QueueConfig(queue_backend=backend_config))

    assert [(name, path, recorded_mode) for name, path, _settings, recorded_mode in spy_cfg.calls] == [
        ("events", "sqlspec.extensions.events:migrations", mode),
        (QUEUE_EXTENSION_NAME, queue_migration_directory(), mode),
    ]
    assert spy_cfg.extension_config["events"]["migration_mode"] == mode
    assert spy_cfg.extension_config[QUEUE_EXTENSION_NAME]["migration_mode"] == mode


@pytest.mark.parametrize("mode", ["versioned", "reconcile"])
@pytest.mark.parametrize("pre_registered", [False, True])
def test_sqlspec_backend_config_manage_schema_false_removes_both_in_both_modes(mode: Any, pre_registered: bool) -> None:
    """manage_schema=False removes both extension registrations under both migration modes."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    if pre_registered:
        configure_events_migration_extension(sqlspec_config, backend="poll_queue", migration_mode="versioned")
        configure_queue_migration_extension(sqlspec_config, migration_mode="versioned")

    backend_config = SQLSpecBackendConfig(
        sqlspec_config=sqlspec_config,
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="poll_queue"),
        manage_schema=False,
        migration_mode=mode,
    )
    Litestar(plugins=[QueuePlugin(QueueConfig(queue_backend=backend_config))])

    commands = sqlspec_config.get_migration_commands()
    reconciler_names = {descriptor.name for descriptor in commands.extension_reconcilers}
    assert "events" not in commands.extension_configs
    assert QUEUE_EXTENSION_NAME not in commands.extension_configs
    assert "events" not in reconciler_names
    assert QUEUE_EXTENSION_NAME not in reconciler_names
    assert "events" not in commands.runner.extension_migrations
    assert QUEUE_EXTENSION_NAME not in commands.runner.extension_migrations
    assert "events" not in (sqlspec_config.extension_config or {})
    assert QUEUE_EXTENSION_NAME not in (sqlspec_config.extension_config or {})


def _build_rejected_pool_config(kind: str) -> Any:
    if kind == "replica":
        primary = AiosqliteConfig(
            connection_config={"database": ":memory:"},
            replicas=[ReplicaSpec(config=AiosqliteConfig(connection_config={"database": ":memory:"}))],
        )
        return primary.replica_groups["default"].configs[0]
    if _AsyncpgConfig is not None:
        return _AsyncpgConfig(
            connection_config={"dsn": "postgresql://localhost/app"}, driver_features={"tenant_strategy": "rls"}
        )
    return SimpleNamespace(driver_features={"tenant_strategy": "rls"})


def test_sqlspec_backend_config_accepts_primary_config_with_attached_replicas() -> None:
    """Primary read-write configurations owning replica groups remain valid for queue storage."""
    primary = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        replicas=[ReplicaSpec(config=AiosqliteConfig(connection_config={"database": ":memory:"}))],
    )
    assert primary.has_replicas is True
    assert primary.is_replica is False

    backend_config = SQLSpecBackendConfig(sqlspec_config=primary)
    assert backend_config.sqlspec_config is primary


@pytest.mark.parametrize(
    ("kind", "expected_match"), [("replica", "read-replica SQLSpec configuration"), ("tenant", "tenant_strategy")]
)
@pytest.mark.parametrize("field_name", ["sqlspec_config", "heartbeat_pool_config"])
def test_sqlspec_backend_config_rejects_replica_and_tenant_pools(
    kind: str, expected_match: str, field_name: str
) -> None:
    """SQLSpecBackendConfig rejects derived read-replica and tenant_strategy pools on both config slots."""
    bad_pool = _build_rejected_pool_config(kind)
    valid_primary = AiosqliteConfig(connection_config={"database": ":memory:"})
    kwargs: dict[str, Any] = (
        {"sqlspec_config": bad_pool}
        if field_name == "sqlspec_config"
        else {"sqlspec_config": valid_primary, "heartbeat_pool_config": bad_pool}
    )

    with pytest.raises(QueueConfigurationError, match=expected_match):
        SQLSpecBackendConfig(**kwargs)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("kind", "expected_match"), [("replica", "read-replica SQLSpec configuration"), ("tenant", "tenant_strategy")]
)
async def test_sqlspec_manager_single_config_resolution_rejects_replica_and_tenant_pools(
    kind: str, expected_match: str
) -> None:
    """Single-config SQLSpec manager resolution rejects derived replica and tenant_strategy pools."""
    bad_pool = _build_rejected_pool_config(kind)
    manager = SQLSpec()
    manager.add_config(bad_pool)
    backend_config = SQLSpecBackendConfig(sqlspec=manager)

    with pytest.raises(QueueConfigurationError, match=expected_match):
        backend_config.configure_migrations(QueueConfig(queue_backend=backend_config))

    backend = SQLSpecQueueBackend(backend_config=backend_config)
    with pytest.raises(QueueConfigurationError, match=expected_match):
        await backend.open()


def _stub_adapter_config(adapter: str, *, inner_config: Any = None) -> Any:
    if inner_config is not None:
        return SimpleNamespace(_config=inner_config)
    cls = type(
        f"Stub{adapter.title().replace('_', '')}Config",
        (),
        {"__module__": f"sqlspec.adapters.{adapter}.config", "extension_config": {}},
    )
    instance = cls()
    instance.extension_config = {}
    instance.add_extension_migrations = lambda *_args, **_kwargs: None
    instance.remove_extension_migrations = lambda *_args, **_kwargs: False
    return instance


def test_typing_facade_exports_maintenance_coordination_mode() -> None:
    """The SQLSpec public typing facade exports MaintenanceCoordinationMode."""
    assert "MaintenanceCoordinationMode" in sqlspec_typing.__all__
    assert get_args(sqlspec_typing.MaintenanceCoordinationMode) == ("table", "advisory_lock")
    assert "DEFAULT_MAINTENANCE_COORDINATION_MODE" in sqlspec_extension.__all__
    assert "VALID_MAINTENANCE_COORDINATION_MODES" in sqlspec_extension.__all__
    assert "validate_maintenance_coordination" in sqlspec_extension.__all__
    assert DEFAULT_MAINTENANCE_COORDINATION_MODE == "table"
    assert frozenset({"table", "advisory_lock"}) == VALID_MAINTENANCE_COORDINATION_MODES


@pytest.mark.parametrize("mode", ["table", "advisory_lock"])
def test_validate_maintenance_coordination_accepts_valid_modes(mode: str) -> None:
    """validate_maintenance_coordination accepts table and advisory_lock."""
    assert validate_maintenance_coordination(mode) == mode
    assert mode in VALID_MAINTENANCE_COORDINATION_MODES


@pytest.mark.parametrize("bad_mode", [True, False, None, 123, "", "postgres", "lock"])
def test_validate_maintenance_coordination_rejects_invalid_values(bad_mode: Any) -> None:
    """validate_maintenance_coordination rejects booleans, non-strings, and unknown strings."""
    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec maintenance_coordination"):
        validate_maintenance_coordination(bad_mode)


@pytest.mark.parametrize("adapter", ["asyncpg", "psycopg", "psqlpy"])
def test_advisory_lock_accepts_supported_postgres_adapters(adapter: str) -> None:
    """SQLSpecBackendConfig and configure_queue_migration_extension accept asyncpg, psycopg, and psqlpy."""
    stub = _stub_adapter_config(adapter)
    config = SQLSpecBackendConfig(sqlspec_config=stub, maintenance_coordination="advisory_lock")

    assert config.maintenance_coordination == "advisory_lock"

    spy = type(f"AdapterSpy_{adapter}", (_SpySQLSpecConfig,), {"adapter_name": adapter})()
    configure_queue_migration_extension(cast("Any", spy), maintenance_coordination="table")
    assert spy.extension_config[QUEUE_EXTENSION_NAME]["maintenance_coordination"] == "table"
    assert "maintenance_table_name" in spy.extension_config[QUEUE_EXTENSION_NAME]

    configure_queue_migration_extension(cast("Any", spy), maintenance_coordination="advisory_lock")
    assert spy.extension_config[QUEUE_EXTENSION_NAME]["maintenance_coordination"] == "advisory_lock"
    assert "maintenance_table_name" not in spy.extension_config[QUEUE_EXTENSION_NAME]


@pytest.mark.parametrize(
    "adapter",
    [
        "cockroach_asyncpg",
        "cockroach_psycopg",
        "sqlite",
        "aiosqlite",
        "duckdb",
        "adbc",
        "aiomysql",
        "asyncmy",
        "mysqlconnector",
        "pymysql",
        "oracledb",
        "spanner",
        "mssql_python",
        "pymssql",
        "arrow_odbc",
    ],
)
def test_advisory_lock_rejects_non_postgres_adapters(adapter: str) -> None:
    """Advisory-lock coordination rejects CockroachDB and all non-PostgreSQL SQLSpec adapters."""
    stub = _stub_adapter_config(adapter)
    with pytest.raises(QueueConfigurationError, match="asyncpg, psqlpy, psycopg"):
        SQLSpecBackendConfig(sqlspec_config=stub, maintenance_coordination="advisory_lock")

    with pytest.raises(QueueConfigurationError, match="asyncpg, psqlpy, psycopg"):
        configure_queue_migration_extension(cast("Any", stub), maintenance_coordination="advisory_lock")


def test_advisory_lock_accepts_wrapped_config_and_allows_deferred_sqlspec_config() -> None:
    """Wrapped _config resolves adapter eligibility and sqlspec_config=None defers validation to open/migrations."""
    wrapped = _stub_adapter_config("ignored", inner_config=_stub_adapter_config("psycopg"))
    assert SQLSpecBackendConfig(sqlspec_config=wrapped, maintenance_coordination="advisory_lock")

    deferred = SQLSpecBackendConfig(maintenance_coordination="advisory_lock")
    assert deferred.maintenance_coordination == "advisory_lock"

    manager = SQLSpec()
    manager.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    bad_deferred = SQLSpecBackendConfig(sqlspec=manager, maintenance_coordination="advisory_lock")
    with pytest.raises(QueueConfigurationError, match="asyncpg, psqlpy, psycopg"):
        bad_deferred.configure_migrations(QueueConfig(queue_backend=bad_deferred))


def test_advisory_lock_configure_migrations_persists_extension_setting() -> None:
    """configure_migrations validates and writes maintenance_coordination='advisory_lock' for PostgreSQL configs."""
    if _AsyncpgConfig is None:
        pytest.skip("asyncpg adapter is not installed")
    pg_config = _AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/app"})
    backend_config = SQLSpecBackendConfig(sqlspec_config=pg_config, maintenance_coordination="advisory_lock")

    backend_config.configure_migrations(QueueConfig(queue_backend=backend_config))

    settings = cast("dict[str, Any]", pg_config.extension_config[QUEUE_EXTENSION_NAME])
    assert settings["maintenance_coordination"] == "advisory_lock"
    assert "maintenance_table_name" not in settings


def test_advisory_lock_accepts_asyncpg_config_subclass() -> None:
    """Subclassing AsyncpgConfig without overriding module metadata preserves advisory_lock support."""
    if _AsyncpgConfig is None:
        pytest.skip("asyncpg adapter is not installed")

    custom_asyncpg_cls = type("CustomAsyncpgConfig", (_AsyncpgConfig,), {})
    custom_config = custom_asyncpg_cls(connection_config={"dsn": "postgresql://localhost/app"})
    backend_config = SQLSpecBackendConfig(sqlspec_config=custom_config, maintenance_coordination="advisory_lock")
    assert backend_config.maintenance_coordination == "advisory_lock"

    configure_queue_migration_extension(custom_config, maintenance_coordination="advisory_lock")
    settings = cast("dict[str, Any]", custom_config.extension_config[QUEUE_EXTENSION_NAME])
    assert settings["maintenance_coordination"] == "advisory_lock"
    assert "maintenance_table_name" not in settings


@pytest.mark.parametrize("bad_value", [True, False, "10", float("nan"), float("inf"), float("-inf"), 0, -1.5])
def test_sqlspec_positive_finite_float_validation(bad_value: Any) -> None:
    """terminal_ttl, poll_interval, and extension terminal_ttl reject bool, non-number, non-finite, and <= 0."""
    with pytest.raises(QueueConfigurationError):
        SQLSpecBackendConfig(terminal_ttl=bad_value)
    with pytest.raises(QueueConfigurationError):
        SQLSpecWorkerWakeupConfig(poll_interval=bad_value)
    spy = _SpySQLSpecConfig()
    with pytest.raises(QueueConfigurationError):
        configure_queue_migration_extension(cast("Any", spy), terminal_ttl=bad_value)


@pytest.mark.parametrize("bad_flag", [1, 0, "true", None])
def test_sqlspec_backend_config_rejects_non_bool_native_uuid_id(bad_flag: Any) -> None:
    """native_uuid_id requires an explicit bool."""
    with pytest.raises(QueueConfigurationError, match="native_uuid_id must be a bool"):
        SQLSpecBackendConfig(native_uuid_id=bad_flag)


@pytest.mark.parametrize("bad_store", [object, dict, "CustomStore", 123])
def test_sqlspec_backend_config_rejects_invalid_queue_store_class(bad_store: Any) -> None:
    """queue_store_class rejects non-types and types not subclassing SQLSpecQueueStore."""
    with pytest.raises(QueueConfigurationError, match="SQLSpecQueueStore subclass"):
        SQLSpecBackendConfig(queue_store_class=bad_store)


def test_configure_migrations_inherits_event_log_extra_columns() -> None:
    """configure_migrations inherits config.events.history.extra_columns when backend leaves them empty."""
    extra = (EventHistoryExtraColumn(name="tenant_id", source="tenant_id", indexed=True),)
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlspec_config)
    queue_config = QueueConfig(
        queue_backend=backend_config, events=QueueEventsConfig(history=EventHistoryConfig(extra_columns=extra))
    )

    backend_config.configure_migrations(queue_config)

    settings = cast("dict[str, Any]", sqlspec_config.extension_config[QUEUE_EXTENSION_NAME])
    assert settings["event_history_enabled"] is True
    assert settings["event_history_extra_columns"] == ({"name": "tenant_id", "source": "tenant_id", "indexed": True},)


def test_configure_migrations_rejects_multiple_registered_configs() -> None:
    """configure_migrations raises mentioning sqlspec_config when multiple configs are registered."""
    manager = SQLSpec()
    manager.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    manager.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    backend_config = SQLSpecBackendConfig(sqlspec=manager)

    with pytest.raises(QueueConfigurationError, match="sqlspec_config"):
        backend_config.configure_migrations(QueueConfig(queue_backend=backend_config))


def test_configure_migrations_preserves_prior_column_map_unless_explicit() -> None:
    """Omitting column_map preserves prior extension column_map while explicit {} resets it."""
    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(sqlspec_config, column_map={"dispatch_checked_at": "prior_scan"})

    implicit = SQLSpecBackendConfig(sqlspec_config=sqlspec_config)
    implicit.configure_migrations(QueueConfig(queue_backend=implicit))
    implicit_settings = cast("dict[str, Any]", sqlspec_config.extension_config[QUEUE_EXTENSION_NAME])
    assert implicit_settings["column_map"]["dispatch_checked_at"] == "prior_scan"

    explicit_reset = SQLSpecBackendConfig(sqlspec_config=sqlspec_config, column_map={})
    explicit_reset.configure_migrations(QueueConfig(queue_backend=explicit_reset))
    reset_settings = cast("dict[str, Any]", sqlspec_config.extension_config[QUEUE_EXTENSION_NAME])
    assert "dispatch_checked_at" not in reset_settings["column_map"]


def test_configure_queue_migration_extension_clears_disabled_event_history() -> None:
    """Disabling event_history_enabled clears previously stored event history settings."""
    spy = _SpySQLSpecConfig()
    configure_queue_migration_extension(cast("Any", spy), event_history_enabled=True, event_history_table_name="evts")
    assert spy.extension_config[QUEUE_EXTENSION_NAME]["event_history_enabled"] is True

    configure_queue_migration_extension(cast("Any", spy), event_history_enabled=False)
    queue_settings = spy.extension_config[QUEUE_EXTENSION_NAME]
    assert not queue_settings.get("event_history_enabled")
    assert "event_history_table_name" not in queue_settings
    assert "event_history_extra_columns" not in queue_settings


@pytest.mark.parametrize("schema", [None, "app"])
def test_event_history_table_name_for_bounds_long_names(schema: "str | None") -> None:
    """event_history_table_name_for bounds derived names to 63 characters while keeping schema."""
    base = "queue_task_" + "x" * 60
    qualified = f"{schema}.{base}" if schema is not None else base
    derived = event_history_table_name_for(qualified)
    part = derived.rsplit(".", maxsplit=1)[-1]
    assert len(part) <= 63
    assert part.endswith("_event_history")
    if schema is not None:
        assert derived.startswith(f"{schema}.")


@pytest.mark.anyio
async def test_event_sink_close_isolates_channel_error_and_reports_sqlspec_config() -> None:
    """SQLSpecQueueEventSink closes owned pools on channel failure and names sqlspec_config."""
    error = RuntimeError("shutdown boom")
    channel = SimpleNamespace(shutdown=AsyncMock(side_effect=error))
    pool = SimpleNamespace(close_all_pools=AsyncMock())
    sink = SQLSpecQueueEventSink(sqlspec=pool)
    sink._channel = cast("Any", channel)
    sink._owns_channel = True
    sink._owns_sqlspec = True

    with pytest.raises(RuntimeError, match="shutdown boom"):
        await sink.close()

    assert sink._channel is None
    assert sink._sqlspec is None
    pool.close_all_pools.assert_awaited_once()

    multi_manager = SQLSpec()
    multi_manager.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    multi_manager.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    multi_sink = SQLSpecQueueEventSink(sqlspec=multi_manager)
    with pytest.raises(QueueConfigurationError, match="sqlspec_config"):
        multi_sink._get_sqlspec_config()


def test_column_map_replace_equality_and_runtime_inheritance() -> None:
    """dataclasses.replace preserves unset column_map and backend inherits extension column_map."""
    implicit = SQLSpecBackendConfig()
    replaced = dataclasses.replace(implicit, manage_schema=False)
    explicit_default = SQLSpecBackendConfig(column_map={})
    assert implicit._column_map_explicit is False
    assert replaced._column_map_explicit is False
    assert explicit_default._column_map_explicit is True
    assert implicit == explicit_default

    sqlspec_config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={QUEUE_EXTENSION_NAME: {"column_map": {"dispatch_checked_at": "ext_checked"}}},
    )
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))
    assert backend._get_store()._col("dispatch_checked_at") == "ext_checked"


def test_configure_migrations_rejects_conflicting_extra_columns_and_preserves_flags() -> None:
    """configure_migrations rejects conflicting extra_columns and preserves native_uuid_id and store class."""

    class CustomStore(SQLSpecQueueStore):
        __slots__ = ()

    sqlspec_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    configure_queue_migration_extension(sqlspec_config, native_uuid_id=True, queue_store_class=CustomStore)
    implicit = SQLSpecBackendConfig(sqlspec_config=sqlspec_config)
    implicit.configure_migrations(QueueConfig(queue_backend=implicit))
    settings = cast("dict[str, Any]", sqlspec_config.extension_config[QUEUE_EXTENSION_NAME])
    assert settings["native_uuid_id"] is True
    assert settings["queue_store_class"] is CustomStore

    conflict_config = SQLSpecBackendConfig(
        sqlspec_config=sqlspec_config,
        event_history_extra_columns=(EventHistoryExtraColumn(name="tenant_id", source="tenant_id"),),
    )
    queue_config = QueueConfig(
        queue_backend=conflict_config,
        events=QueueEventsConfig(
            history=EventHistoryConfig(extra_columns=(EventHistoryExtraColumn(name="org_id", source="org_id"),))
        ),
    )
    with pytest.raises(QueueConfigurationError, match="extra_columns"):
        conflict_config.configure_migrations(queue_config)


def test_validate_positive_finite_float_rejects_overflow_int() -> None:
    """Large integers that overflow float conversion raise QueueConfigurationError."""
    with pytest.raises(QueueConfigurationError, match="finite number"):
        validate_positive_finite_float(10**400, name="terminal_ttl")


def test_config_cycle_handles_property_config() -> None:
    """Adapter name resolution traverses @property _config and stops on cycles."""

    class PropertyWrapper:
        def __init__(self, inner: "Any") -> None:
            self._inner = inner

        @property
        def _config(self) -> "Any":
            return self._inner

    cyclic = PropertyWrapper(None)
    cyclic._inner = cyclic
    assert _adapter_name(cyclic) == ""

    wrapped = PropertyWrapper(AiosqliteConfig(connection_config={"database": ":memory:"}))
    assert _adapter_name(wrapped) == "aiosqlite"
