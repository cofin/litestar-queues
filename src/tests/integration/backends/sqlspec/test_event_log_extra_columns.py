"""Adopter-declared scoping columns on the SQLSpec event-history table."""

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

pytest.importorskip("sqlspec")

from datetime import UTC, datetime

from msgspec.structs import replace as replace_event

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
from litestar_queues.backends.sqlspec.event_log import create_event_log_store
from litestar_queues.backends.sqlspec.extension import QUEUE_EXTENSION_NAME, configure_queue_migration_extension
from litestar_queues.events import (
    EventHistoryConfig,
    EventHistoryExtraColumn,
    QueueEvent,
    QueueEventActor,
    QueueEventEntityRef,
    QueueEventsConfig,
    publish_task_log,
)
from litestar_queues.events._log_records import event_entity_key
from litestar_queues.events.query import QueueEventQuery
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.task import clear_task_registry
from tests.integration._names import table_name_for_test
from tests.integration.backends.sqlspec._schema import bootstrap_queue_schema

if TYPE_CHECKING:
    from pathlib import Path

    from pytest_databases.docker.postgres import PostgresService

    from litestar_queues.backends.sqlspec.event_log import SQLSpecQueueEventLog

pytestmark = pytest.mark.anyio

_TENANT_COLUMN = EventHistoryExtraColumn(name="tenant_id", source="tenant_id", indexed=True)


@pytest.fixture
def aiosqlite_history_config(tmp_path: "Path") -> "Any":
    """Return a name-binding SQLSpec adapter config."""
    pytest.importorskip("aiosqlite")
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    return AiosqliteConfig(connection_config={"database": str(tmp_path / "extra-columns.db")})


@pytest.fixture
def psycopg_history_config(postgres_service: "PostgresService", request: "pytest.FixtureRequest") -> "Any":
    """Return a positional-binding SQLSpec adapter config backed by a real PostgreSQL service."""
    pytest.importorskip("psycopg")
    from sqlspec.adapters.psycopg import PsycopgAsyncConfig

    return PsycopgAsyncConfig(
        connection_config={
            "host": postgres_service.host,
            "port": postgres_service.port,
            "user": postgres_service.user,
            "password": postgres_service.password,
            "dbname": postgres_service.database,
        },
        extension_config={
            QUEUE_EXTENSION_NAME: {
                "queue_table_name": table_name_for_test("lq_extra_cols", "psycopg", request.node.nodeid)
            }
        },
    )


@pytest.fixture(params=["aiosqlite", "psycopg"])
def event_history_config(request: "pytest.FixtureRequest") -> "Any":
    """Return a SQLSpec adapter config for a name-binding and a positional-binding engine."""
    return request.getfixturevalue(f"{request.param}_history_config")


async def _run_scoped_task(config: "Any", *, tenants: "tuple[str, ...]") -> "list[Any]":
    clear_task_registry()

    @task("tasks.tenant_scoped")
    async def tenant_scoped(*, tenant: "str") -> "str":
        await publish_task_log("scoped", payload={"tenant_id": tenant, "stage": "load", "note": "kept"})
        return tenant

    history = EventHistoryConfig(batch_size=1, flush_interval=60, extra_columns=(_TENANT_COLUMN,))
    backend_config = SQLSpecBackendConfig(sqlspec_config=config, event_history_extra_columns=(_TENANT_COLUMN,))
    await bootstrap_queue_schema(backend_config, event_history_enabled=True)
    queue_config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend=backend_config,
        execution_backend="immediate",
        events=QueueEventsConfig(history=history),
    )

    async with QueueService(queue_config) as service:
        for tenant in tenants:
            await service.enqueue(tenant_scoped, tenant=tenant)

        event_log = cast("SQLSpecQueueEventLog", service.get_queue_backend().get_event_log(history))
        await event_log.flush_events()

        scoped = (await event_log.query_events(QueueEventQuery(), extra={"tenant_id": tenants[0]})).items
        everything = (await event_log.query_events(QueueEventQuery())).items

        with pytest.raises(QueueConfigurationError):
            await event_log.query_events(QueueEventQuery(), extra={"unknown": "x"})

    assert len(everything) > len(scoped)
    return list(scoped)


async def test_extra_column_is_created_written_and_filterable(event_history_config: "Any") -> "None":
    """A declared extra column is provisioned, populated from the payload, and filterable."""
    scoped = await _run_scoped_task(event_history_config, tenants=("t-1", "t-2"))

    assert scoped, "expected at least one event for tenant t-1"
    assert {record.detail["tenant_id"] for record in scoped} == {"t-1"}
    assert all(record.detail["note"] == "kept" for record in scoped)


@pytest.mark.parametrize("adapter", ["aiosqlite", "duckdb", "psycopg"])
async def test_packaged_migration_ddl_matches_managed_schema(
    adapter: "str", request: "pytest.FixtureRequest", tmp_path: "Path"
) -> "None":
    """The packaged migration emits the same event-history DDL as the managed store."""
    if adapter == "duckdb":
        pytest.importorskip("duckdb")
        from sqlspec.adapters.duckdb import DuckDBConfig

        config: "Any" = DuckDBConfig(connection_config={"database": str(tmp_path / "extra.duckdb")})
    else:
        config = request.getfixturevalue(f"{adapter}_history_config")

    configure_queue_migration_extension(
        config, queue_table_name="queue_task", event_history_enabled=True, event_history_extra_columns=(_TENANT_COLUMN,)
    )
    settings = config.get_migration_commands().extension_configs[QUEUE_EXTENSION_NAME]
    config.extension_config = {QUEUE_EXTENSION_NAME: settings}

    from litestar_queues.backends.sqlspec.migrations.reconcile import _resolve_stores

    stores = _resolve_stores(cast("Any", SimpleNamespace(config=config, extension_config={})), config)
    statements = [statement for store in stores for statement in store.create_statements()]

    expected = create_event_log_store(
        config, queue_table_name="queue_task", extra_columns=(_TENANT_COLUMN,)
    ).create_statements()

    assert settings["event_history_extra_columns"] == ({"name": "tenant_id", "source": "tenant_id", "indexed": True},)
    assert any("tenant_id" in statement for statement in expected)
    for statement in expected:
        assert statement in statements


@pytest.mark.parametrize("adapter", ["aiosqlite", "duckdb", "psycopg"])
async def test_packaged_migration_ddl_includes_dimensions(
    adapter: "str", request: "pytest.FixtureRequest", tmp_path: "Path"
) -> "None":
    """The packaged migration DDL includes the package-owned dimensions."""
    if adapter == "duckdb":
        pytest.importorskip("duckdb")
        from sqlspec.adapters.duckdb import DuckDBConfig

        config: "Any" = DuckDBConfig(connection_config={"database": str(tmp_path / "extra.duckdb")})
    else:
        config = request.getfixturevalue(f"{adapter}_history_config")

    configure_queue_migration_extension(
        config, queue_table_name="queue_task", event_history_enabled=True, event_history_extra_columns=(_TENANT_COLUMN,)
    )
    settings = config.get_migration_commands().extension_configs[QUEUE_EXTENSION_NAME]
    config.extension_config = {QUEUE_EXTENSION_NAME: settings}

    from litestar_queues.backends.sqlspec.migrations.reconcile import _resolve_stores

    stores = _resolve_stores(cast("Any", SimpleNamespace(config=config, extension_config={})), config)
    statements = [statement for store in stores for statement in store.create_statements()]

    create_table = next(s for s in statements if s.startswith("CREATE TABLE") and "event_history" in s)
    for dimension in ("scope", "scope_key", "actor", "entity"):
        assert dimension in create_table
    assert any("scope_key" in s and s.startswith("CREATE INDEX") for s in statements)
    assert any("entity" in s and s.startswith("CREATE INDEX") for s in statements)


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("offset,limit", [(0, 2), (2, 2), (8, 2), (0, None)])
async def test_filtered_history_total_precedes_page_window(
    aiosqlite_history_config: "Any", *, descending: bool, offset: int, limit: "int | None"
) -> None:
    backend_config = SQLSpecBackendConfig(
        sqlspec_config=aiosqlite_history_config, event_history_extra_columns=(_TENANT_COLUMN,)
    )
    await bootstrap_queue_schema(backend_config, event_history_enabled=True)
    backend = SQLSpecQueueBackend(backend_config=backend_config)
    await backend.open()
    try:
        log = backend.get_event_log(EventHistoryConfig(batch_size=20, extra_columns=(_TENANT_COLUMN,), strict=True))
        assert log is not None
        entity = QueueEventEntityRef(type="document", id="1")
        base = QueueEvent(
            type="task.log",
            scope="task",
            task_id="task",
            task_name="demo",
            scope_key="scope",
            level="info",
            entity=entity,
            actor=QueueEventActor(type="user", id="actor"),
            payload={"tenant_id": "tenant"},
            occurred_at=datetime(2026, 1, 1, tzinfo=UTC),
            sequence=1,
        )
        for index in range(5):
            await log.publish_event(replace_event(base, id=f"match-{index}"))
        mismatches: list[dict[str, Any]] = [
            {"task_id": "other"},
            {"task_name": "other"},
            {"type": "task.progress"},
            {"scope": "queue"},
            {"scope_key": "other"},
            {"level": "error"},
            {"entity": QueueEventEntityRef(type="document", id="2")},
            {"actor": QueueEventActor(type="other", id="actor")},
            {"actor": QueueEventActor(type="user", id="other")},
            {"payload": {"tenant_id": "other"}},
        ]
        for index, changes in enumerate(mismatches):
            await log.publish_event(replace_event(base, id=f"other-{index}", **changes))
        query = QueueEventQuery(
            task_id="task",
            task_name="demo",
            event_type="task.log",
            scope="task",
            scope_key="scope",
            level="info",
            entity=event_entity_key(entity),
            order="desc" if descending else "asc",
            limit=limit,
            offset=offset,
        )
        extra = {"tenant_id": "tenant", "actor_id": "actor", "actor_type": "user"}
        page = await log.query_events(query, extra=extra)
        expected = [f"match-{index}" for index in range(5)]
        if descending:
            expected.reverse()
        expected = expected[offset:] if limit is None else expected[offset : offset + limit]
        assert [record.event_id for record in page.items] == expected
        assert page.total == 5
        assert page.offset == offset
        assert page.limit == (5 if limit is None else limit)
        empty = await log.query_events(query, extra={**extra, "tenant_id": "absent"})
        assert empty.total == 0
        assert empty.items == []
        with pytest.raises(QueueConfigurationError):
            await log.query_events(query, extra={"undeclared": "value"})
    finally:
        await backend.close()


@pytest.mark.parametrize("adapter_name", ["asyncpg", "cockroach_asyncpg"])
@pytest.mark.parametrize(("codecs_enabled", "expected_type"), [(True, bytes), (False, str)])
def test_event_log_serialize_detail_matches_json_codec_setting(
    adapter_name: "str", codecs_enabled: "bool", expected_type: "type[object]"
) -> "None":
    """Asyncpg and cockroach_asyncpg encode detail as UTF-8 bytes when JSON codecs are enabled."""
    config_cls = type(
        f"Fake{adapter_name}Config",
        (SimpleNamespace,),
        {"__module__": f"sqlspec.adapters.{adapter_name}.config", "is_async": True},
    )
    config = config_cls(
        extension_config={},
        statement_config=SimpleNamespace(dialect="postgres"),
        driver_features={"enable_json_codecs": codecs_enabled},
    )
    store = create_event_log_store(cast("Any", config), queue_table_name="queue_task")
    encoded = store.serialize_detail({"ok": True})
    assert isinstance(encoded, expected_type)


def test_spanner_event_log_serialize_detail_uses_native_json() -> "None":
    """SpannerQueueEventLogStore delegates detail serialization to native Spanner JSON."""
    pytest.importorskip("google.cloud.spanner_v1")
    from sqlspec.adapters.spanner import SpannerSyncConfig

    config = SpannerSyncConfig(connection_config={"project": "p", "instance": "i", "database": "d"})
    store = create_event_log_store(config, queue_table_name="queue_task")
    encoded = store.serialize_detail({"ok": True})
    assert store.deserialize_detail(encoded) == {"ok": True}


async def test_get_event_log_preserves_and_inherits_extra_columns(tmp_path: "Path") -> "None":
    """get_event_log preserves configured extra columns, inherits empty defaults, and rejects live changes."""
    pytest.importorskip("aiosqlite")
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    db_path = tmp_path / "extra-inherit.db"
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(db_path)}),
            event_history_extra_columns=(_TENANT_COLUMN,),
            worker_wakeups=None,
        )
    )
    await backend.open()
    try:
        log = backend.get_event_log(EventHistoryConfig(batch_size=5))
        assert log is not None
        assert getattr(log, "extra_columns", ()) == (_TENANT_COLUMN,)
        assert backend.get_event_log(EventHistoryConfig(batch_size=5)) is log
        other = EventHistoryExtraColumn(name="project_id", source="project_id")
        with pytest.raises(QueueConfigurationError, match="extra_columns"):
            backend.get_event_log(EventHistoryConfig(extra_columns=(other,)))
    finally:
        await backend.close()

    inherited_backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(db_path)}), worker_wakeups=None
        )
    )
    await inherited_backend.open()
    try:
        inherited_log = inherited_backend.get_event_log(EventHistoryConfig(extra_columns=(_TENANT_COLUMN,)))
        assert inherited_log is not None
        assert getattr(inherited_log, "extra_columns", ()) == (_TENANT_COLUMN,)
        assert inherited_backend.get_event_log(EventHistoryConfig()) is inherited_log
    finally:
        await inherited_backend.close()

    queue_config = QueueConfig(
        queue_backend=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(db_path)}), worker_wakeups=None
        ),
        events=QueueEventsConfig(history=EventHistoryConfig(extra_columns=(_TENANT_COLUMN,))),
    )
    store_backend = SQLSpecQueueBackend(
        config=queue_config, backend_config=cast("SQLSpecBackendConfig", queue_config.queue_backend)
    )
    assert store_backend._get_event_log_store().extra_columns == (_TENANT_COLUMN,)
    assert store_backend._get_event_log_store().table_name == "queue_task_event_history"


async def test_sqlspec_event_log_sql_summarize_stages_and_cleanup_semantics(aiosqlite_history_config: "Any") -> "None":
    """summarize_stages aggregates in SQL and cleanup_events pushes NULL-safe exclusions and sequence ordering."""
    backend_config = SQLSpecBackendConfig(sqlspec_config=aiosqlite_history_config, worker_wakeups=None)
    await bootstrap_queue_schema(backend_config, event_history_enabled=True)
    backend = SQLSpecQueueBackend(backend_config=backend_config)
    await backend.open()
    try:
        log = backend.get_event_log(EventHistoryConfig(batch_size=10, strict=True))
        assert log is not None
        base_time = datetime(2026, 1, 1, tzinfo=UTC)
        events = (
            QueueEvent(
                id="e1",
                type="task.log",
                scope="task",
                task_name=None,
                level="trace",
                message="first",
                payload={"stage": "load", "duration_ms": 2.5},
                occurred_at=base_time,
                sequence=None,
            ),
            QueueEvent(
                id="e2",
                type="task.log",
                scope="task",
                task_name="keep",
                level="notice",
                message="second",
                payload={"stage": "load", "duration_ms": 3.5},
                occurred_at=base_time,
                sequence=2,
            ),
            QueueEvent(
                id="e3",
                type="task.log",
                scope="task",
                task_name=None,
                level=None,
                message="unstaged",
                payload={},
                occurred_at=base_time,
                sequence=1,
            ),
        )
        for event in events:
            await log.publish_event(event)
        empty_page = await log.query_events(QueueEventQuery(task_name="missing"))
        assert empty_page.total == 0
        assert empty_page.limit == 0
        ordered_ids = [record.event_id for record in (await log.query_events(QueueEventQuery())).items]
        assert ordered_ids == ["e1", "e3", "e2"]

        summaries = await log.summarize_stages()
        assert [summary.stage for summary in summaries] == [None, "load"]
        load = summaries[1]
        assert load.event_count == 2
        assert load.total_duration_ms == 6.0
        assert load.latest_sequence == 2
        assert load.latest_message == "second"
        assert load.worst_level == "notice"
        assert summaries[0].worst_level is None

        with pytest.raises(QueueConfigurationError):
            await log.summarize_stages(QueueEventQuery(limit=1))

        cutoff = datetime(2026, 1, 2, tzinfo=UTC)
        await log.publish_event(
            QueueEvent(
                id="e4",
                type="task.log",
                scope="task",
                task_name=None,
                level="",
                message="empty level",
                payload={},
                occurred_at=base_time,
                sequence=3,
            )
        )
        assert await log.cleanup_events(before=cutoff, exclude=(QueueEventQuery(),)) == 0
        assert len((await log.query_events(QueueEventQuery())).items) == 4
        deleted = await log.cleanup_events(before=cutoff, exclude=(QueueEventQuery(task_name="keep"),), limit=1)
        assert deleted == 1
        remaining = [record.event_id for record in (await log.query_events(QueueEventQuery())).items]
        assert remaining == ["e3", "e2", "e4"]
        empty_level_summaries = await log.summarize_stages()
        assert empty_level_summaries[0].worst_level is None
    finally:
        await backend.close()
