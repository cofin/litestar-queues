"""Advanced Alchemy custom queue model integration tests."""

import asyncio
import contextlib
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol, cast
from uuid import uuid4

import pytest

pytest.importorskip("advanced_alchemy")
pytest.importorskip("aiosqlite")
pytest.importorskip("alembic")
pytest.importorskip("sqlalchemy")

from advanced_alchemy.base import UUIDAuditBase
from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig
from alembic import autogenerate as alembic_autogenerate
from alembic import migration as alembic_migration
from alembic import operations as alembic_operations
from sqlalchemy import MetaData, String, create_engine, inspect
from sqlalchemy.orm import Mapped, mapped_column

from litestar_queues import EventHistoryConfig, QueueConfig, WorkerConfig
from litestar_queues.backends.advanced_alchemy import SQLAlchemyBackend, SQLAlchemyBackendConfig
from litestar_queues.backends.advanced_alchemy.mixins import QueueEventHistoryModelMixin, QueueTaskModelMixin
from litestar_queues.backends.advanced_alchemy.models import (
    QueueEventHistoryModel,
    QueueMaintenanceModel,
    QueueTaskModel,
    QueueTaskReservationModel,
)
from litestar_queues.events import QueueEvent, QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from tests.integration.backends.advanced_alchemy._aa_schema import create_tables

if TYPE_CHECKING:
    from pathlib import Path

    from sqlalchemy import Connection, Table

pytestmark = pytest.mark.anyio


class MappedQueueModel(Protocol):
    """Structural type for app-owned SQLAlchemy queue models."""

    __table__: "Table"


class BareQueueTaskModel(UUIDAuditBase, QueueTaskModelMixin):
    __tablename__ = "bare_queue_task"


class AppQueueTask(UUIDAuditBase, QueueTaskModelMixin):
    __tablename__ = "app_queue_task"


class CustomQueueTaskModel(UUIDAuditBase, QueueTaskModelMixin):
    __tablename__ = "custom_queue_task"


class CustomQueueEventHistoryModel(UUIDAuditBase, QueueEventHistoryModelMixin):
    __tablename__ = "custom_queue_task_event_log"


class AbstractQueueTaskModel(QueueTaskModelMixin):
    __abstract__ = True


class AbstractQueueEventHistoryModel(QueueEventHistoryModelMixin):
    __abstract__ = True


class RenamedColumnQueueTaskModel(UUIDAuditBase, QueueTaskModelMixin):
    __tablename__ = "renamed_column_queue_task"

    task_name: "Mapped[str]" = mapped_column("queue_task_name", String(length=500), nullable=False)


def test_queue_task_model_mixin_adds_queue_schema_to_app_owned_model() -> "None":
    assert {"id", "created_at", "updated_at"} <= _column_names(BareQueueTaskModel)
    assert {"task_name", "task_args", "task_kwargs", "execution_ref", "metadata"} <= _column_names(BareQueueTaskModel)
    assert {
        "ix_bare_queue_task_pending",
        "ix_bare_queue_task_heartbeat",
        "ix_bare_queue_task_execution",
    } <= _index_names(BareQueueTaskModel)


def test_queue_task_model_mixin_composes_with_custom_advanced_alchemy_base() -> "None":
    assert {"id", "created_at", "updated_at"} <= _column_names(AppQueueTask)
    assert {"task_name", "task_args", "task_kwargs", "execution_ref", "metadata"} <= _column_names(AppQueueTask)
    assert {"ix_app_queue_task_pending", "ix_app_queue_task_heartbeat", "ix_app_queue_task_execution"} <= _index_names(
        AppQueueTask
    )


def test_queue_event_history_model_mixin_adds_generic_event_history_schema() -> "None":
    assert {"id", "created_at", "updated_at"} <= _column_names(CustomQueueEventHistoryModel)
    assert {
        "event_id",
        "event_type",
        "task_id",
        "task_name",
        "queue",
        "worker_id",
        "execution_backend",
        "execution_profile",
        "actor_type",
        "actor_id",
        "level",
        "message",
        "detail_json",
        "progress_current",
        "progress_total",
        "progress_percent",
        "sequence",
        "occurred_at",
        "scope",
        "scope_key",
        "actor",
        "entity",
        "stage",
        "duration_ms",
    } <= _column_names(CustomQueueEventHistoryModel)
    assert {"actor_name"}.isdisjoint(_column_names(CustomQueueEventHistoryModel))
    assert {
        "ix_custom_queue_task_event_log_task_id",
        "ix_custom_queue_task_event_log_task_name",
        "ix_custom_queue_task_event_log_event_type",
        "ix_custom_queue_task_event_log_actor_id",
        "ix_custom_queue_task_event_log_occurred_at",
        "ix_custom_queue_task_event_log_scope_key",
        "ix_custom_queue_task_event_log_entity",
    } <= _index_names(CustomQueueEventHistoryModel)


def test_queue_task_model_mixin_preserves_canonical_python_attributes() -> "None":
    assert _mapped_column_name(BareQueueTaskModel, "task_key") == "task_key"
    assert _mapped_column_name(BareQueueTaskModel, "task_name") == "task_name"
    assert _mapped_column_name(BareQueueTaskModel, "args_json") == "task_args"
    assert _mapped_column_name(BareQueueTaskModel, "kwargs_json") == "task_kwargs"
    assert _mapped_column_name(BareQueueTaskModel, "execution_backend") == "execution_backend"
    assert _mapped_column_name(BareQueueTaskModel, "result_json") == "result"
    assert _mapped_column_name(BareQueueTaskModel, "metadata_json") == "metadata"


def test_advanced_alchemy_backend_uses_default_model_class(tmp_path: "Path") -> "None":
    from litestar_queues.backends.advanced_alchemy import QueueEventHistoryModel, QueueTaskModel

    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=_sqlite_config(tmp_path / "default-model.db"))
    )

    assert backend._model_class is QueueTaskModel
    assert backend._event_history_model_class is QueueEventHistoryModel
    assert _table(QueueTaskModel).name == "queue_task"
    assert _table(QueueEventHistoryModel).name == "queue_task_event_history"


async def test_advanced_alchemy_schema_is_created_by_native_sqlalchemy_lifecycle(tmp_path: "Path") -> "None":
    disabled_db = tmp_path / "event-log-disabled.db"
    disabled_config = _sqlite_config(disabled_db)
    await create_tables(disabled_config, CustomQueueTaskModel)
    disabled_backend = SQLAlchemyBackend(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"),
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=disabled_config,
            model_class=CustomQueueTaskModel,
            event_history_model_class=CustomQueueEventHistoryModel,
        ),
    )

    await disabled_backend.open()
    await disabled_backend.close()

    assert "custom_queue_task" in _sqlite_table_names(disabled_db)
    assert "custom_queue_task_event_log" not in _sqlite_table_names(disabled_db)

    enabled_db = tmp_path / "event-log-enabled.db"
    enabled_config = _sqlite_config(enabled_db)
    await create_tables(enabled_config, CustomQueueTaskModel, CustomQueueEventHistoryModel)
    enabled_backend = SQLAlchemyBackend(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(history=EventHistoryConfig()),
        ),
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=enabled_config,
            model_class=CustomQueueTaskModel,
            event_history_model_class=CustomQueueEventHistoryModel,
        ),
    )

    await enabled_backend.open()
    await enabled_backend.close()

    assert "custom_queue_task" in _sqlite_table_names(enabled_db)
    assert "custom_queue_task_event_log" in _sqlite_table_names(enabled_db)


async def test_advanced_alchemy_backend_uses_supplied_model_class(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "custom-model.db")
    await create_tables(config, CustomQueueTaskModel)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=CustomQueueTaskModel)
    )
    await backend.open()
    try:
        enqueued = await backend.enqueue("tasks.custom", kwargs={"tenant": "acme"}, key="tenant:acme")
        claimed = await backend.claim_task(enqueued.id)
        completed = await backend.complete_task(enqueued.id, result={"ok": True})
    finally:
        await backend.close()

    assert claimed is not None
    assert claimed.status == "running"
    assert completed is not None
    assert completed.result == {"ok": True}
    assert _table(CustomQueueTaskModel).name == "custom_queue_task"


async def test_advanced_alchemy_keyed_enqueue_recovers_from_racing_insert(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    from litestar_queues.backends.advanced_alchemy.service import QueueTaskService

    config = _sqlite_config(tmp_path / "key-race.db")
    await create_tables(config, CustomQueueTaskModel)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=CustomQueueTaskModel)
    )
    select_count = 0
    select_gate = asyncio.Event()
    original_select_task_by_key = QueueTaskService._select_task_by_key

    async def select_task_by_key_with_race(self: "QueueTaskService", key: "str") -> "Any | None":
        nonlocal select_count
        model = await original_select_task_by_key(self, key)
        if key == "race:key" and model is None:
            select_count += 1
            if select_count == 2:
                select_gate.set()
            await asyncio.wait_for(select_gate.wait(), timeout=5)
        return model

    monkeypatch.setattr(QueueTaskService, "_select_task_by_key", select_task_by_key_with_race)

    await backend.open()
    try:
        first, second = await asyncio.gather(
            backend.enqueue("tasks.race", key="race:key"), backend.enqueue("tasks.race", key="race:key")
        )
        stored = await backend.get_task_by_key("race:key")
    finally:
        await backend.close()

    assert first.id == second.id
    assert stored is not None
    assert stored.id == first.id


def test_advanced_alchemy_insert_values_use_mapped_attributes_for_renamed_columns() -> "None":
    from litestar_queues.backends.advanced_alchemy.service import _model_insert_values, _serialize_json

    model = RenamedColumnQueueTaskModel(
        id=uuid4(),
        task_name="tasks.renamed",
        args_json=_serialize_json([]),
        kwargs_json=_serialize_json({}),
        queue="default",
        execution_backend="local",
        status="pending",
        priority=0,
        max_retries=0,
        retry_count=0,
        result_json=_serialize_json(None),
        task_key="renamed:key",
        metadata_json=_serialize_json({}),
    )

    values = _model_insert_values(model, RenamedColumnQueueTaskModel)

    assert values["queue_task_name"] == "tasks.renamed"
    assert "task_name" not in values


async def test_advanced_alchemy_core_updates_touch_updated_at(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    from litestar_queues.backends.advanced_alchemy import service as service_module

    claim_time = datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    config = _sqlite_config(tmp_path / "updated-at.db")
    await create_tables(config, CustomQueueTaskModel)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=CustomQueueTaskModel)
    )

    await backend.open()
    try:
        record = await backend.enqueue("tasks.audit")
        monkeypatch.setattr(service_module, "_utc_now", lambda: claim_time)
        claimed = await backend.claim_task(record.id)
        async with backend._service() as service:
            model = await service._select_task(record.id)
    finally:
        await backend.close()

    assert claimed is not None
    assert model is not None
    assert _as_utc(model.updated_at) == claim_time


async def test_advanced_alchemy_requeues_heartbeat_at_exact_stale_cutoff(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    from litestar_queues.backends.advanced_alchemy import service as service_module

    fixed_now = datetime(2026, 5, 25, tzinfo=UTC)
    monkeypatch.setattr(service_module, "_utc_now", lambda: fixed_now)
    config = _sqlite_config(tmp_path / "stale-cutoff.db")
    await create_tables(config, CustomQueueTaskModel)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=CustomQueueTaskModel)
    )
    await backend.open()
    try:
        enqueued = await backend.enqueue("tasks.stale", max_retries=1)
        claimed = await backend.claim_task(enqueued.id)
        requeued = await backend.requeue_stale_running(stale_after=timedelta(seconds=0))
        stored = await backend.get_task(enqueued.id)
    finally:
        await backend.close()

    assert claimed is not None
    assert claimed.heartbeat_at == fixed_now
    assert requeued.requeued == 1
    assert stored is not None
    assert stored.status == "pending"


def test_advanced_alchemy_backend_rejects_invalid_model_class(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "invalid-model.db")

    with pytest.raises(QueueConfigurationError, match="QueueTaskModelMixin"):
        SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=object))

    with pytest.raises(QueueConfigurationError, match="__tablename__"):
        SQLAlchemyBackend(
            backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=AbstractQueueTaskModel)
        )

    with pytest.raises(QueueConfigurationError, match="QueueEventHistoryModelMixin"):
        SQLAlchemyBackend(
            backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, event_history_model_class=object)
        )

    with pytest.raises(QueueConfigurationError, match="__tablename__"):
        SQLAlchemyBackend(
            backend_config=SQLAlchemyBackendConfig(
                sqlalchemy_config=config, event_history_model_class=AbstractQueueEventHistoryModel
            )
        )


def _sqlite_config(path: "Path") -> "SQLAlchemyAsyncConfig":
    return SQLAlchemyAsyncConfig(connection_string=f"sqlite+aiosqlite:///{path}")


def _table(model: "type[object]") -> "Table":
    return cast("MappedQueueModel", model).__table__


def _column_names(model: "type[object]") -> "set[str]":
    return {column.name for column in _table(model).columns}


def _index_names(model: "type[object]") -> "set[str]":
    return {str(index.name) for index in _table(model).indexes if index.name is not None}


def _sqlite_table_names(path: "Path") -> "set[str]":
    with contextlib.closing(sqlite3.connect(path)) as connection:
        rows = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        return {cast("str", row[0]) for row in rows}


def _mapped_column_name(model: "type[object]", attribute_name: "str") -> "str":
    return str(getattr(model, attribute_name).property.columns[0].name)


def _as_utc(value: "datetime") -> "datetime":
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def test_dispatch_checked_column_and_repair_index() -> "None":
    from sqlalchemy.dialects import mysql, oracle, postgresql

    from litestar_queues.backends.advanced_alchemy import QueueTaskModel

    for model in (QueueTaskModel, CustomQueueTaskModel):
        table = _table(model)
        column = table.c.dispatch_checked_at
        assert column.nullable is True
        assert str(column.type.compile(dialect=cast("Any", mysql.dialect)())) == "DATETIME(6)"
        assert str(column.type.compile(dialect=cast("Any", oracle.dialect)())) == "TIMESTAMP WITH TIME ZONE"
        assert str(column.type.compile(dialect=cast("Any", postgresql.dialect)())) == "TIMESTAMP WITH TIME ZONE"
        repair_index = next(index for index in table.indexes if index.name == f"ix_{table.name}_dispatch_repair")
        assert [column.name for column in repair_index.columns] == [
            "execution_backend",
            "status",
            "dispatch_checked_at",
            "created_at",
            "id",
        ]


async def test_dispatch_checked_upgrade_preserves_populated_custom_table(tmp_path: "Path") -> "None":
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy import Column, MetaData, Table

    config = _sqlite_config(tmp_path / "repair-upgrade.db")
    current = _table(CustomQueueTaskModel)
    legacy = Table(
        current.name,
        MetaData(),
        *(column._copy() for column in current.columns if column.name != "dispatch_checked_at"),
    )
    task_id = uuid4()
    stamp = datetime.now(UTC)
    engine = config.get_engine()
    async with engine.begin() as connection:
        await connection.run_sync(legacy.create)
        await connection.execute(
            legacy.insert().values(
                id=task_id,
                task_name="repair.legacy",
                task_args=[],
                task_kwargs={},
                metadata={},
                queue="default",
                execution_backend="cloudtasks",
                execution_ref=None,
                status="scheduled",
                priority=0,
                retry_count=0,
                max_retries=3,
                created_at=stamp,
                queued_at=stamp,
                updated_at=stamp,
                scheduled_at=stamp + timedelta(hours=1),
            )
        )

    def upgrade(connection: "Connection") -> "None":
        operations = Operations(MigrationContext.configure(connection))
        operations.add_column(
            current.name, Column("dispatch_checked_at", current.c.dispatch_checked_at.type, nullable=True)
        )
        operations.create_index(
            operations.f(f"ix_{current.name}_dispatch_repair"),
            current.name,
            ["execution_backend", "status", "dispatch_checked_at", "created_at", "id"],
        )

    async with engine.begin() as connection:
        await connection.run_sync(upgrade)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=CustomQueueTaskModel)
    )
    await backend.open()
    try:
        stored = await backend.get_task(task_id)
        assert stored is not None
        assert stored.task_name == "repair.legacy"
        assert stored.status == "scheduled"
        assert stored.max_retries == 3
        assert stored.dispatch_checked_at is None
        repaired = await backend.list_dispatch_repair_candidates("cloudtasks", limit=1)
        assert [record.id for record in repaired.records] == [task_id]
        assert repaired.records[0].dispatch_checked_at is not None
    finally:
        await backend.close()
    with contextlib.closing(sqlite3.connect(tmp_path / "repair-upgrade.db")) as sqlite_connection:
        names = {row[1] for row in sqlite_connection.execute(f"PRAGMA index_list({current.name})")}
    assert f"ix_{current.name}_dispatch_repair" in names


def test_dispatch_checked_missing_custom_mapping_fails_configuration(tmp_path: "Path") -> "None":
    class MissingDispatchMapping(UUIDAuditBase, QueueTaskModelMixin):
        __tablename__ = "missing_dispatch_mapping"
        __mapper_args__ = {"exclude_properties": ["dispatch_checked_at"]}

    with pytest.raises(QueueConfigurationError, match="dispatch_checked_at"):
        SQLAlchemyBackend(
            backend_config=SQLAlchemyBackendConfig(
                sqlalchemy_config=_sqlite_config(tmp_path / "missing-dispatch.db"), model_class=MissingDispatchMapping
            )
        )


def test_dispatch_repair_index_compiles_for_long_custom_table_name() -> "None":
    from sqlalchemy.dialects import postgresql
    from sqlalchemy.schema import CreateIndex

    class LongNameQueueTask(UUIDAuditBase, QueueTaskModelMixin):
        __tablename__ = "q" * 49

    table = _table(LongNameQueueTask)
    index = next(index for index in table.indexes if str(index.name).endswith("_dispatch_repair"))
    dialect = cast("Any", postgresql.dialect)()
    assert "dispatch_checked_at" in str(CreateIndex(index).compile(dialect=dialect))
    assert len(dialect.identifier_preparer.format_index(index)) <= 63


@pytest.mark.parametrize(
    ("config_attr", "missing_column"),
    [
        pytest.param("model_class", "expires_at", id="task-expires-at"),
        pytest.param("event_history_model_class", "actor_type", id="event-actor-type"),
        pytest.param("event_history_model_class", "actor_id", id="event-actor-id"),
        pytest.param("event_history_model_class", "stage", id="event-stage"),
        pytest.param("event_history_model_class", "scope", id="event-scope"),
        pytest.param("event_history_model_class", "scope_key", id="event-scope-key"),
        pytest.param("event_history_model_class", "actor", id="event-actor"),
        pytest.param("event_history_model_class", "entity", id="event-entity"),
        pytest.param("event_history_model_class", "duration_ms", id="event-duration-ms"),
    ],
)
def test_missing_required_model_columns_fail_configuration(
    tmp_path: "Path", config_attr: "str", missing_column: "str"
) -> "None":
    mixin = QueueTaskModelMixin if config_attr == "model_class" else QueueEventHistoryModelMixin
    model = type(
        f"Missing_{missing_column}",
        (UUIDAuditBase, mixin),
        {
            "__module__": __name__,
            "__tablename__": f"missing_{missing_column}_{uuid4().hex[:8]}",
            "__mapper_args__": {"exclude_properties": [missing_column]},
        },
    )
    config_kwargs: dict[str, Any] = {
        "sqlalchemy_config": _sqlite_config(tmp_path / f"missing-{missing_column}.db"),
        config_attr: model,
    }
    with pytest.raises(QueueConfigurationError, match=missing_column):
        SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(**config_kwargs))


def test_alembic_autogenerate_produces_default_tables_and_indexes_with_no_second_diff(tmp_path: "Path") -> "None":
    """Alembic autogenerate emits all four default AA tables and indexes cleanly.

    Uses Alembic's default ``compare_type=False`` because SQLite reflects
    Advanced Alchemy's ``GUID(binary=True)`` primary keys back as
    ``NUMERIC(precision=16)``.
    """
    models = (QueueTaskModel, QueueEventHistoryModel, QueueMaintenanceModel, QueueTaskReservationModel)
    target_metadata = MetaData()
    for model in models:
        _table(model).to_metadata(target_metadata)
    expected_tables = {table.name for table in target_metadata.tables.values()}
    expected_indexes = {
        index.name for table in target_metadata.tables.values() for index in table.indexes if index.name is not None
    }

    engine = create_engine(f"sqlite:///{tmp_path / 'alembic_aa.db'}")
    try:
        with engine.begin() as connection:
            context = alembic_migration.MigrationContext.configure(
                connection, opts={"target_metadata": target_metadata, "compare_type": False}
            )
            migration_script = alembic_autogenerate.produce_migrations(context, target_metadata)
            assert migration_script.upgrade_ops is not None
            operations = alembic_operations.Operations(context)
            for op in migration_script.upgrade_ops.ops:
                nested = getattr(op, "ops", None)
                if nested is not None:
                    for inner in nested:
                        operations.invoke(inner)
                else:
                    operations.invoke(op)

        inspector = inspect(engine)
        actual_tables = set(inspector.get_table_names())
        assert expected_tables <= actual_tables
        actual_indexes = {
            index["name"]
            for table_name in expected_tables
            for index in inspector.get_indexes(table_name)
            if index.get("name") is not None
        }
        assert expected_indexes <= actual_indexes

        with engine.connect() as connection:
            context = alembic_migration.MigrationContext.configure(
                connection, opts={"target_metadata": target_metadata, "compare_type": False}
            )
            assert alembic_autogenerate.compare_metadata(context, target_metadata) == []
    finally:
        engine.dispose()


@pytest.mark.parametrize("operation", ["cleanup_terminal", "list_completed_by_task", "cleanup_events"])
async def test_aa_naive_datetime_bounds_are_treated_as_utc(tmp_path: "Path", operation: "str") -> "None":
    sa_config = _sqlite_config(tmp_path / f"naive-{operation}.db")
    await create_tables(sa_config, QueueTaskModel, QueueEventHistoryModel)
    event_history = EventHistoryConfig(strict=True)
    backend = SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=sa_config))
    await backend.open()
    try:
        old_time = datetime(2025, 1, 1, 12, 0, 0, tzinfo=UTC)
        naive_cutoff = datetime(2025, 1, 2, 0, 0, 0, tzinfo=UTC).replace(tzinfo=None)
        if operation == "cleanup_events":
            event_log = backend.get_event_log(event_history)
            await event_log.publish_event(
                QueueEvent(
                    type="task.completed",
                    scope="task",
                    task_id=str(uuid4()),
                    task_name="tasks.naive_ev",
                    queue="default",
                    occurred_at=old_time,
                )
            )
            await event_log.flush_events()
            assert await event_log.cleanup_events(before=naive_cutoff) == 1
        else:
            record = await backend.enqueue("tasks.naive_aa")
            claimed = await backend.claim_task(record.id)
            assert claimed is not None
            completed = await backend.complete_task(record.id, result="ok")
            assert completed is not None
            if operation == "cleanup_terminal":
                cutoff = datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=1)
                assert await backend.cleanup_terminal(cutoff) == 1
            else:
                since = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
                listed = await backend.list_completed_by_task("tasks.naive_aa", since=since, limit=10)
                assert [item.id for item in listed] == [record.id]
    finally:
        await backend.close()
        await sa_config.get_engine().dispose()
