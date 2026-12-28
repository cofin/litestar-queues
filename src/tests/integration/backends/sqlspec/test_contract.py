"""SQLSpec queue backend contract tests.

Two flavours of tests live here:

1. **Registry-parametrized tests** consume the ``queue_backend`` fixture exposed by
   the integration conftest, exercising shared queue-backend contracts across
   every registered backend (memory + SQLSpec adapters).
2. **SQLSpec-pinned tests** target SQLSpec-specific behaviour (config resolution,
   store factory dispatch, packaged migrations, etc.) and use the aiosqlite-pinned
   ``sqlspec_backend`` fixture defined in the local ``conftest.py``.
"""

import asyncio
import importlib
import logging
import sqlite3
import sys
from contextlib import asynccontextmanager, closing
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from subprocess import run
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, cast
from uuid import uuid4

import pytest

pytest.importorskip("aiosqlite")
pytest.importorskip("sqlspec")

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.exceptions import UniqueViolationError

from litestar_queues import EventHistoryConfig, HeartbeatTouch, QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend, get_queue_backend_class, list_queue_backends
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend, SQLSpecWorkerWakeupConfig
from litestar_queues.backends.sqlspec.backend import _bridge_session, _transaction
from litestar_queues.backends.sqlspec.extension import QUEUE_EXTENSION_NAME
from litestar_queues.backends.sqlspec.schema import migration_directory
from litestar_queues.backends.sqlspec.stores import create_queue_store
from litestar_queues.backends.sqlspec.stores.aiomysql import AiomysqlQueueStore
from litestar_queues.backends.sqlspec.stores.aiosqlite import AiosqliteQueueStore
from litestar_queues.backends.sqlspec.stores.arrow_odbc import ArrowOdbcQueueStore
from litestar_queues.backends.sqlspec.stores.asyncmy import AsyncmyQueueStore
from litestar_queues.backends.sqlspec.stores.asyncpg import AsyncpgQueueStore
from litestar_queues.backends.sqlspec.stores.cockroach_asyncpg import CockroachAsyncpgQueueStore
from litestar_queues.backends.sqlspec.stores.cockroach_psycopg import (
    CockroachPsycopgAsyncQueueStore,
    CockroachPsycopgSyncQueueStore,
)
from litestar_queues.backends.sqlspec.stores.duckdb import DuckDBQueueStore
from litestar_queues.backends.sqlspec.stores.mssql_python import MssqlPythonQueueStore
from litestar_queues.backends.sqlspec.stores.mysqlconnector import (
    MysqlConnectorAsyncQueueStore,
    MysqlConnectorSyncQueueStore,
)
from litestar_queues.backends.sqlspec.stores.oracledb import OracledbAsyncQueueStore, OracledbSyncQueueStore
from litestar_queues.backends.sqlspec.stores.psqlpy import PsqlpyQueueStore
from litestar_queues.backends.sqlspec.stores.psycopg import PsycopgAsyncQueueStore, PsycopgSyncQueueStore
from litestar_queues.backends.sqlspec.stores.pymysql import PymysqlQueueStore
from litestar_queues.backends.sqlspec.stores.spanner import SpannerQueueStore
from litestar_queues.backends.sqlspec.stores.sqlite import SqliteQueueStore
from litestar_queues.events import QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import QueuedTaskRecord, TaskListPage, TaskRequest
from tests.integration._backends import QUEUE_BACKENDS
from tests.integration._names import table_name_for_test
from tests.integration.backends.sqlspec._schema import bootstrap_queue_schema, run_queue_migrations

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping
    from pathlib import Path
    from uuid import UUID

    from pytest import FixtureRequest

    from litestar_queues.backends import BaseQueueBackend
    from tests.integration._backends import BackendCase, PostgresService
    from tests.integration.backends.sqlspec.conftest import SqliteConfigFactory

pytestmark = pytest.mark.anyio


class FakeSQLSpecConfig(SimpleNamespace):
    """Structural config used by SQLSpec store dispatch tests."""

    is_async: ClassVar[bool] = False
    extension_config: "dict[str, object]"
    statement_config: "SimpleNamespace"
    connection_config: "dict[str, object]"


def _assert_store_module(store: "object", adapter_name: "str") -> "None":
    """Assert each adapter's store class is defined in the module named after it."""
    assert store.__class__.__module__ == f"litestar_queues.backends.sqlspec.stores.{adapter_name}"


def _fake_adapter_config(
    adapter_name: "str",
    *,
    dialect: "str | None" = None,
    config_type_name: "str | None" = None,
    is_async: "bool" = False,
    connection_config: "dict[str, object] | None" = None,
    extension_config: "dict[str, object] | None" = None,
    driver_features: "dict[str, object] | None" = None,
    supports_native_arrow_import: "bool | None" = None,
) -> "FakeSQLSpecConfig":
    class_attrs: "dict[str, object]" = {"__module__": f"sqlspec.adapters.{adapter_name}.config", "is_async": is_async}
    if supports_native_arrow_import is not None:
        class_attrs["supports_native_arrow_import"] = supports_native_arrow_import
    config_type = cast(
        "type[FakeSQLSpecConfig]",
        type(
            config_type_name or f"Fake{adapter_name.title().replace('_', '')}Config", (FakeSQLSpecConfig,), class_attrs
        ),
    )
    config = config_type()
    config.extension_config = extension_config or {}
    config.statement_config = SimpleNamespace(dialect=dialect)
    config.connection_config = connection_config or {}
    config.driver_features = driver_features or {}
    return config


async def test_backend_contract_enqueue_claim_complete_cycle(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    """A backend must support the full enqueue → claim → complete cycle."""
    record = await queue_backend.enqueue("tasks.contract.cycle", priority=10)

    claimed = await queue_backend.claim_task(record.id)
    assert claimed is not None
    assert claimed.id == record.id
    assert claimed.status == "running"

    await queue_backend.complete_task(claimed.id, result={"ok": True})

    stored = await queue_backend.get_task(record.id)
    assert stored is not None
    assert stored.status == "completed"


async def test_backend_contract_concurrent_claim_next_never_double_claims(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    """Concurrent ``claim_next`` must never hand the same task to two workers.

    On adapters that advertise SKIP LOCKED (Postgres family, MySQL 8+, …) the
    claim selects under ``FOR UPDATE SKIP LOCKED``; on the rest it falls back to
    the optimistic CAS claim. Either way the invariant is identical: no task is
    claimed twice, and every due task is eventually claimed exactly once. Runs
    against the real container behind each ``queue_backend`` case.

    Single-writer sync drivers (sqlite, duckdb, …) share one DBAPI connection
    and cannot be driven concurrently through the bridge; their CAS strategy is
    asserted by the capability-introspection tests instead.
    """
    if "sync-driver" in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: single-writer sync driver cannot claim concurrently")

    task_count = 8
    enqueued_ids = {(await queue_backend.enqueue("tasks.contract.contended", priority=5)).id for _ in range(task_count)}

    burst = await asyncio.gather(*(queue_backend.claim_next() for _ in range(task_count)))
    claimed = [record for record in burst if record is not None]
    claimed_ids = [record.id for record in claimed]

    while (straggler := await queue_backend.claim_next()) is not None:
        claimed.append(straggler)
        claimed_ids.append(straggler.id)

    assert all(record.status == "running" for record in claimed)
    assert len(claimed_ids) == len(set(claimed_ids)), "a task was claimed by more than one worker"
    assert set(claimed_ids) == enqueued_ids, "every due task should be claimed exactly once"


async def test_backend_contract_requeue_stale_running_recovers_every_task(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    """Stale recovery must requeue every stale running task.

    For SQLSpec backends the per-row stale-recovery writes are batched into a
    single ``StatementStack`` / ``execute_stack`` call (pipelined on Oracle
    >=23ai and psycopg, sequential elsewhere). This asserts the batched writes
    actually apply on the real container behind each adapter.
    """
    stale_count = 5
    records = [
        await queue_backend.enqueue(f"tasks.contract.stale.{index}", max_retries=3) for index in range(stale_count)
    ]
    for record in records:
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

    result = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2))

    assert result.requeued == stale_count
    for record in records:
        stored = await queue_backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "pending"
        assert stored.retry_count == 1


async def test_sqlspec_backend_supports_sync_sqlspec_config_via_sync_tools_bridge(tmp_path: "Path") -> "None":
    """SQLSpecQueueBackend must support sync SQLSpec configs via sqlspec.utils.sync_tools."""
    from sqlspec.adapters.sqlite import SqliteConfig

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=SqliteConfig(connection_config={"database": str(tmp_path / "queue-sync.db")})
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.sync_bridge", kwargs={"a": 1})
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert claimed.id == record.id
        assert claimed.status == "running"
        await backend.complete_task(claimed.id, result={"ok": True})
        stored = await backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "completed"
        statistics = await backend.get_statistics()
        streamed = [record async for record in backend.iter_all()]
        assert statistics.completed == 1
        assert [record.id for record in streamed] == [stored.id]
    finally:
        await backend.close()


async def test_sqlspec_identity_reset_only_removes_expected_owner(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    key = "identity:expected-owner"
    owner_task_id = uuid4()
    successor_task_id = uuid4()

    assert await sqlspec_backend.reserve_identity(key, task_id=owner_task_id, task_name="tasks.identity.owner") is None
    assert await sqlspec_backend.reset_identity(key, expected_task_id=successor_task_id) is False
    owner = await sqlspec_backend.has_identity(key)
    assert owner is not None
    assert owner.task_id == owner_task_id

    assert await sqlspec_backend.reset_identity(key, expected_task_id=owner_task_id) is True
    assert await sqlspec_backend.has_identity(key) is None


async def test_adbc_sqlite_completed_query_survives_prior_aiosqlite_query(tmp_path: "Path") -> "None":
    """ADBC SQLite completed queries must survive prior SQLite-family builder execution."""
    pytest.importorskip("adbc_driver_manager")
    pytest.importorskip("adbc_driver_sqlite")
    from sqlspec.adapters.adbc import AdbcConfig

    aiosqlite_backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(tmp_path / "aiosqlite.db")})
        )
    )
    await aiosqlite_backend.open()
    await aiosqlite_backend.create_schema()
    try:
        await _complete_report_task(aiosqlite_backend)
        aiosqlite_records = await aiosqlite_backend.list_completed_by_task("tasks.report")
    finally:
        await aiosqlite_backend.close()

    adbc_backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AdbcConfig(
                connection_config={"driver_name": "adbc_driver_sqlite", "uri": str(tmp_path / "adbc-sqlite.db")}
            )
        )
    )
    await adbc_backend.open()
    await adbc_backend.create_schema()
    try:
        completed_id = await _complete_report_task(adbc_backend)
        adbc_records = await adbc_backend.list_completed_by_task("tasks.report")
    finally:
        await adbc_backend.close()

    assert [record.task_name for record in aiosqlite_records] == ["tasks.report"]
    assert [record.id for record in adbc_records] == [completed_id]


async def test_sqlspec_backend_is_registered_without_advanced_alchemy() -> "None":
    assert "sqlspec" in list_queue_backends()
    assert get_queue_backend_class("sqlspec") is SQLSpecQueueBackend


def test_sqlspec_backend_serializes_text_bound_datetimes_as_iso_by_default() -> "None":
    backend = SQLSpecQueueBackend()
    backend._store = cast("Any", SimpleNamespace(bind_datetime_as_text=True))

    serialized = backend._serialize_datetime(datetime(2026, 7, 2, 12, 34, 56, 789012, tzinfo=UTC))

    assert serialized == "2026-07-02T12:34:56.789012+00:00"


def test_sqlspec_backend_serializes_arrow_odbc_datetimes_for_sql_server_datetime() -> "None":
    backend = SQLSpecQueueBackend()
    backend._store = create_queue_store(
        _fake_adapter_config(
            "arrow_odbc",
            dialect="tsql",
            config_type_name="ArrowOdbcConfig",
            driver_features={"dbms_name": "Microsoft SQL Server"},
        )
    )

    serialized = backend._serialize_datetime(datetime(2026, 7, 2, 12, 34, 56, 789012, tzinfo=UTC))

    assert isinstance(backend._store, ArrowOdbcQueueStore)
    assert serialized == "2026-07-02 12:34:56.789"


def test_top_level_litestar_queues_import_does_not_pull_in_sqlspec() -> "None":
    """Importing ``litestar_queues`` must succeed without sqlspec installed."""
    code = """
import builtins
import sys

original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name == "sqlspec" or name.startswith("sqlspec."):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import
import litestar_queues
from litestar_queues import InMemoryQueueBackend

assert "InMemoryQueueBackend" in litestar_queues.__all__
assert "SQLSpecQueueBackend" not in litestar_queues.__all__
assert "sqlspec" not in sys.modules
"""
    result = run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


def test_sqlspec_backend_store_factory_does_not_import_optional_adapter_drivers() -> "None":
    code = """
import builtins
from types import SimpleNamespace

blocked_prefixes = (
    "adbc_driver_manager",
    "adbc_driver_sqlite",
    "aiomysql",
    "aiosqlite",
    "asyncmy",
    "asyncpg",
    "arrow_odbc",
    "duckdb",
    "cockroach_asyncpg",
    "cockroach_psycopg",
    "mssql_python",
    "mysql.connector",
    "pymysql",
    "oracledb",
    "pymssql",
    "psqlpy",
    "psycopg",
    "sqlspec.adapters.adbc",
    "sqlspec.adapters.aiomysql",
    "sqlspec.adapters.aiosqlite",
    "sqlspec.adapters.asyncmy",
    "sqlspec.adapters.asyncpg",
    "sqlspec.adapters.arrow_odbc",
    "sqlspec.adapters.cockroach_asyncpg",
    "sqlspec.adapters.cockroach_psycopg",
    "sqlspec.adapters.duckdb",
    "sqlspec.adapters.mssql_python",
    "sqlspec.adapters.mysqlconnector",
    "sqlspec.adapters.pymysql",
    "sqlspec.adapters.oracledb",
    "sqlspec.adapters.pymssql",
    "sqlspec.adapters.psqlpy",
    "sqlspec.adapters.psycopg",
    "sqlspec.adapters.spanner",
    "google.cloud.spanner_v1",
)
blocked_package_prefixes = tuple(f"{name}." for name in blocked_prefixes)
original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name in blocked_prefixes or name.startswith(blocked_package_prefixes):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import

from litestar_queues.backends.sqlspec.stores import create_queue_store
from litestar_queues.backends.sqlspec.stores.adbc import AdbcSqliteQueueStore
from litestar_queues.backends.sqlspec.stores.aiomysql import AiomysqlQueueStore
from litestar_queues.backends.sqlspec.stores.aiosqlite import AiosqliteQueueStore
from litestar_queues.backends.sqlspec.stores.asyncmy import AsyncmyQueueStore
from litestar_queues.backends.sqlspec.stores.asyncpg import AsyncpgQueueStore
from litestar_queues.backends.sqlspec.stores.cockroach_asyncpg import CockroachAsyncpgQueueStore
from litestar_queues.backends.sqlspec.stores.cockroach_psycopg import CockroachPsycopgAsyncQueueStore, CockroachPsycopgSyncQueueStore
from litestar_queues.backends.sqlspec.stores.mysqlconnector import MysqlConnectorAsyncQueueStore, MysqlConnectorSyncQueueStore
from litestar_queues.backends.sqlspec.stores.psqlpy import PsqlpyQueueStore
from litestar_queues.backends.sqlspec.stores.psycopg import PsycopgAsyncQueueStore, PsycopgSyncQueueStore
from litestar_queues.backends.sqlspec.stores.sqlite import SqliteQueueStore
from litestar_queues.backends.sqlspec.stores.duckdb import DuckDBQueueStore
from litestar_queues.backends.sqlspec.stores.oracledb import OracledbAsyncQueueStore, OracledbSyncQueueStore
from litestar_queues.backends.sqlspec.stores.spanner import SpannerQueueStore

def fake_config(adapter_name, dialect, config_type_name, is_async):
    config_type = type(config_type_name, (), {"__module__": f"sqlspec.adapters.{adapter_name}.config", "is_async": is_async})
    config = config_type()
    config.extension_config = {}
    config.statement_config = SimpleNamespace(dialect=dialect)
    config.connection_config = {}
    return config

expected = (
    ("adbc", "sqlite", "AdbcConfig", AdbcSqliteQueueStore),
    ("aiomysql", "mysql", "AiomysqlConfig", AiomysqlQueueStore),
    ("aiosqlite", "sqlite", "AiosqliteConfig", AiosqliteQueueStore),
    ("asyncmy", "mysql", "AsyncmyConfig", AsyncmyQueueStore),
    ("asyncpg", "postgres", "AsyncpgConfig", AsyncpgQueueStore),
    ("cockroach_asyncpg", "postgres", "CockroachAsyncpgConfig", CockroachAsyncpgQueueStore),
    ("cockroach_psycopg", "postgres", "CockroachPsycopgAsyncConfig", CockroachPsycopgAsyncQueueStore),
    ("cockroach_psycopg", "postgres", "CockroachPsycopgSyncConfig", CockroachPsycopgSyncQueueStore),
    ("duckdb", "duckdb", "DuckDBConfig", DuckDBQueueStore),
    ("mysqlconnector", "mysql", "MysqlConnectorSyncConfig", MysqlConnectorSyncQueueStore),
    ("mysqlconnector", "mysql", "MysqlConnectorAsyncConfig", MysqlConnectorAsyncQueueStore),
    ("oracledb", "oracle", "OracleSyncConfig", OracledbSyncQueueStore),
    ("oracledb", "oracle", "OracleAsyncConfig", OracledbAsyncQueueStore),
    ("psqlpy", "postgres", "PsqlpyConfig", PsqlpyQueueStore),
    ("psycopg", "postgres", "PsycopgSyncConfig", PsycopgSyncQueueStore),
    ("psycopg", "postgres", "PsycopgAsyncConfig", PsycopgAsyncQueueStore),
    ("spanner", "spanner", "SpannerConfig", SpannerQueueStore),
    ("sqlite", "sqlite", "SqliteConfig", SqliteQueueStore),
)

for adapter_name, dialect, config_type_name, expected_store in expected:
    store = create_queue_store(fake_config(adapter_name, dialect, config_type_name, "Async" in config_type_name), table_name="queue_tasks")
    assert isinstance(store, expected_store), adapter_name
"""
    result = run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


async def test_sqlspec_backend_exposes_config_type_and_builder_store(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    backend_config = SQLSpecBackendConfig(queue_table_name="queue_tasks")
    store = create_queue_store(sqlite_config_factory(tmp_path / "queue.db"), table_name=backend_config.queue_table_name)

    assert backend_config.queue_table_name == "queue_tasks"
    assert isinstance(store, AiosqliteQueueStore)
    assert store.table_name == "queue_tasks"
    assert any('"queue_tasks"' in statement for statement in store.create_statements())

    insert_statement = store.insert_task({"id": "task-1", "task_name": "tasks.sync"}).build(dialect="sqlite")
    pending_statement = store.list_pending(now=datetime.now(UTC).isoformat(), limit=10, queue="default").build(
        dialect="sqlite"
    )

    assert 'INSERT INTO "queue_tasks"' in insert_statement.sql
    assert "task-1" in insert_statement.parameters.values()
    assert 'FROM "queue_tasks"' in pending_statement.sql
    assert "queue" in pending_statement.sql


def test_postgres_and_duckdb_stores_build_bulk_heartbeat_updates() -> "None":
    """Postgres-family and DuckDB stores expose one VALUES-driven heartbeat update."""
    postgres_store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")
    duckdb_store = DuckDBQueueStore(_fake_adapter_config("duckdb", dialect="duckdb"), table_name="queue_tasks")
    touches: "list[Mapping[str, Any]]" = [
        {"task_id": "task-1", "expected_retry_count": 0, "metadata_json": {"progress_detail": "row 1"}},
        {"task_id": "task-2", "expected_retry_count": None, "metadata_json": None},
    ]

    postgres_statement = postgres_store.bulk_touch_heartbeats(touches=touches, heartbeat_at="2026-07-06T22:00:00Z")
    duckdb_statement = duckdb_store.bulk_touch_heartbeats(touches=touches, heartbeat_at="2026-07-06T22:00:00Z")

    assert postgres_statement is not None
    assert duckdb_statement is not None
    assert postgres_statement.sql.count("VALUES") == 1
    assert duckdb_statement.sql.count("VALUES") == 1
    assert 'UPDATE "queue_tasks" AS target' in postgres_statement.sql
    assert 'UPDATE "queue_tasks" AS target' in duckdb_statement.sql
    assert 'RETURNING target."id" AS id' in postgres_statement.sql
    assert 'RETURNING target."id" AS id' in duckdb_statement.sql
    assert "CAST(:expected_retry_count_0 AS INTEGER)" in postgres_statement.sql
    assert 'ORDER BY target."id" ASC' in postgres_statement.sql
    assert "FOR NO KEY UPDATE OF target SKIP LOCKED" in postgres_statement.sql
    assert 'target."metadata" || locked_targets.metadata_json' in postgres_statement.sql
    assert "CAST(? AS INTEGER)" in duckdb_statement.sql
    assert "json_group_object(combined.key, combined.value)" in duckdb_statement.sql
    assert isinstance(postgres_statement.parameters, dict)
    assert isinstance(duckdb_statement.parameters, list)
    assert postgres_statement.parameters["task_id_0"] == "task-1"
    assert postgres_statement.parameters["expected_retry_count_1"] is None
    assert duckdb_statement.parameters == [
        "task-1",
        0,
        {"progress_detail": "row 1"},
        "task-2",
        None,
        None,
        "2026-07-06T22:00:00Z",
    ]


def test_sqlspec_claim_batch_sql_is_cached() -> "None":
    """Hot-path RETURNING builders are built once per store instance and reused by identity."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    claim_first = store.claim_batch_returning_sql(queue_count=1, filter_execution_backend=True)
    claim_second = store.claim_batch_returning_sql(queue_count=1, filter_execution_backend=True)

    assert claim_first is claim_second
    assert store._cached_sql["claim_batch:1:1:0"] is claim_first
    assert store.complete_returning_sql(fence_retry_count=True) is store.complete_returning_sql(fence_retry_count=True)
    assert store.fail_returning_sql(fence_retry_count=True) is store.fail_returning_sql(fence_retry_count=True)
    assert store.insert_returning_sql() is store.insert_returning_sql()
    assert store.claim_batch_returning_sql(
        queue_count=0, filter_execution_backend=False
    ) is not store.claim_batch_returning_sql(queue_count=1, filter_execution_backend=True)
    assert store.complete_returning_sql(fence_retry_count=False) is not store.complete_returning_sql(
        fence_retry_count=True
    )


def test_sqlspec_claim_batch_returning_sql_shape() -> "None":
    """The batched claim statement locks, orders, filters, and returns full rows."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    sql = store.claim_batch_returning_sql(queue_count=2, filter_execution_backend=True)

    assert "FOR UPDATE SKIP LOCKED" in sql
    assert 'ORDER BY "priority" DESC, "queued_at" ASC, "created_at" ASC, "id" ASC' in sql
    assert "RETURNING" in sql
    assert "\"status\" = 'running'" in sql
    assert '"started_at" = :started_at' in sql
    assert '"heartbeat_at" = :heartbeat_at' in sql
    assert '"queue" IN (:queue_0, :queue_1)' in sql
    assert '"execution_backend" = :execution_backend' in sql
    assert "LIMIT :limit" in sql

    unfiltered = store.claim_batch_returning_sql(queue_count=0, filter_execution_backend=False)
    assert '"queue" IN' not in unfiltered
    assert '"execution_backend" = :execution_backend' not in unfiltered


def test_sqlspec_claim_batch_sql_with_caps_shape() -> "None":
    """Per-queue caps rank inside a CTE so the locking stage stays window-function free."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    capped = store.claim_batch_returning_sql(queue_count=0, filter_execution_backend=False, cap_count=2)

    assert 'PARTITION BY "queue"' in capped
    assert '"qrank" <= c."cap"' in capped
    assert "FOR UPDATE SKIP LOCKED" in capped
    assert ":qc_queue_0" in capped
    assert ":qc_cap_1" in capped
    ranked_select = capped.split("picked AS")[0]
    assert "row_number()" in ranked_select
    assert "FOR UPDATE" not in ranked_select

    assert store.claim_batch_returning_sql(
        queue_count=0, filter_execution_backend=False, cap_count=0
    ) == store.claim_batch_returning_sql(queue_count=0, filter_execution_backend=False)


def test_postgres_claim_with_expired_sql_with_caps_shape() -> "None":
    """The combined Postgres statement applies caps in a ranking CTE too."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    capped = store.claim_batch_with_expired_returning_sql(queue_count=0, filter_execution_backend=False, cap_count=1)

    assert 'PARTITION BY "queue"' in capped
    assert '"qrank" <= c."cap"' in capped
    assert capped.count("FOR UPDATE SKIP LOCKED") == 2
    assert store.claim_batch_with_expired_returning_sql(
        queue_count=0, filter_execution_backend=False, cap_count=0
    ) == store.claim_batch_with_expired_returning_sql(queue_count=0, filter_execution_backend=False)


def test_postgres_claim_with_expired_sql_is_one_tagged_statement() -> "None":
    """PostgreSQL expiry and claim share one statement with disjoint locked candidates."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    sql = store.claim_batch_with_expired_returning_sql(queue_count=1, filter_execution_backend=True)

    assert sql.startswith("WITH expired_candidates AS")
    assert sql.count("FOR UPDATE SKIP LOCKED") == 2
    assert "NOT IN (SELECT" not in sql
    assert "UNION ALL" in sql
    assert "'expired' AS \"_claim_outcome\"" in sql
    assert "'claimed' AS \"_claim_outcome\"" in sql
    assert '"queue" IN (:queue_0)' in sql
    assert '"execution_backend" = :execution_backend' in sql


def test_postgres_claim_with_expired_sql_orders_by_queued_at() -> "None":
    """The combined expiry/claim statement uses the canonical fairness ordering."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    sql = store.claim_batch_with_expired_returning_sql(queue_count=0, filter_execution_backend=False)

    assert 'ORDER BY "priority" DESC, "queued_at" ASC, "created_at" ASC, "id" ASC' in sql
    assert 'ORDER BY "priority" DESC, "created_at" ASC ' not in sql


def test_postgres_pending_index_covers_queued_at() -> "None":
    """The Postgres partial pending index matches the canonical claim ordering."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    pending_index = next(
        statement for statement in store.create_statements() if store._quoted_index_name("pending") in statement
    )

    assert '"priority" DESC, "queued_at", "created_at"' in pending_index


def test_sqlspec_complete_returning_sql_clears_heartbeat_and_fences() -> "None":
    """The completion statement clears the heartbeat and fences on running status."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    fenced = store.complete_returning_sql(fence_retry_count=True)

    assert "\"status\" = 'completed'" in fenced
    assert '"heartbeat_at" = NULL' in fenced
    assert "\"status\" = 'running'" in fenced
    assert '"retry_count" = :expected_retry_count' in fenced
    assert '"error" = NULL' in fenced
    assert ":expected_retry_count" not in store.complete_returning_sql(fence_retry_count=False)


def test_sqlspec_fail_returning_sql_uses_case_retry_branch() -> "None":
    """The fail statement branches retry vs terminal with a CASE and clears the heartbeat."""
    store = AsyncpgQueueStore(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    sql = store.fail_returning_sql(fence_retry_count=False)

    can_retry = f':retry = TRUE AND GREATEST("retry_count" - {store.interruptions_expression()}, 0) < "max_retries"'
    assert (
        f"CASE WHEN {can_retry} THEN "
        "CASE WHEN CAST(:retry_at AS TIMESTAMPTZ) IS NOT NULL "
        "AND CAST(:retry_at AS TIMESTAMPTZ) > CAST(:queued_at AS TIMESTAMPTZ) "
        "THEN 'scheduled' ELSE 'pending' END ELSE 'failed' END" in sql
    )
    assert '"heartbeat_at" = NULL' in sql
    assert '"error" = :error' in sql
    assert f'"completed_at" = CASE WHEN {can_retry} THEN NULL ELSE CAST(:completed_at AS TIMESTAMPTZ) END' in sql


def test_sqlspec_returning_columns_alias_remapped_columns() -> "None":
    """RETURNING aliases physical columns back to canonical names for record reads."""
    store = AsyncpgQueueStore(
        _fake_adapter_config("asyncpg", dialect="postgres"),
        table_name="queue_tasks",
        column_map={"task_key": "dedupe_key"},
    )

    insert_sql = store.insert_returning_sql()

    assert '"result" AS "result_json"' in insert_sql
    assert '"metadata" AS "metadata_json"' in insert_sql
    assert '"dedupe_key" AS "task_key"' in insert_sql
    assert 't."dedupe_key" AS "task_key"' in store.claim_batch_returning_sql(
        queue_count=0, filter_execution_backend=False
    )


def test_sqlspec_backend_accepts_adbc_sqlite_adapter() -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            "adbc",
            dialect="sqlite",
            config_type_name="AdbcConfig",
            connection_config={"driver_name": "adbc_driver_sqlite", "uri": "/tmp/queue.db"},
        ),
        table_name="queue_tasks",
    )

    assert store.__class__.__name__ == "AdbcSqliteQueueStore"
    _assert_store_module(store, "adbc")
    assert '"queue_tasks"' in "\n".join(store.create_statements())


def test_sqlspec_backend_store_factory_resolves_adapter_config_subclasses(tmp_path: "Path") -> "None":
    class CustomAiosqliteConfig(AiosqliteConfig):
        pass

    config = CustomAiosqliteConfig(connection_config={"database": str(tmp_path / "queue.db")})

    store = create_queue_store(config, table_name="queue_tasks")

    assert isinstance(store, AiosqliteQueueStore)


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "config_type_name", "expected_store_name"),
    (
        ("pymssql", "tsql", "PymssqlConfig", "PymssqlQueueStore"),
        ("mssql_python", "tsql", "MssqlPythonConfig", "MssqlPythonQueueStore"),
    ),
)
def test_sqlspec_backend_store_factory_supports_sql_server_adapters(
    adapter_name: "str", dialect: "str | None", config_type_name: "str", expected_store_name: "str"
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name, dialect=dialect, config_type_name=config_type_name, is_async="Async" in config_type_name
        ),
        table_name="queue_tasks",
    )

    assert store.__class__.__name__ == expected_store_name
    _assert_store_module(store, adapter_name)


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "config_type_name"),
    (("pymssql", "tsql", "PymssqlConfig"), ("mssql_python", "tsql", "MssqlPythonConfig")),
)
def test_sqlspec_sql_server_queue_store_uses_sql_server_types(
    adapter_name: "str", dialect: "str | None", config_type_name: "str"
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name, dialect=dialect, config_type_name=config_type_name, is_async="Async" in config_type_name
        ),
        table_name="queue_tasks",
    )

    ddl = "\n".join(store.create_statements())

    assert "NVARCHAR(255)" in ddl
    assert "NVARCHAR(MAX)" in ddl
    assert "DATETIME2(6)" in ddl
    assert " INT " in f" {ddl} "
    assert "CREATE UNIQUE INDEX" in ddl
    assert "[task_key] IS NOT NULL" in ddl
    assert store.supports_skip_locked is False


@pytest.mark.parametrize(("adapter_name", "dialect", "config_type_name"), (("bigquery", "bigquery", "BigQueryConfig"),))
def test_sqlspec_backend_rejects_unsupported_sqlspec_adapter(
    adapter_name: "str", dialect: "str | None", config_type_name: "str"
) -> "None":
    with pytest.raises(QueueConfigurationError, match=adapter_name):
        create_queue_store(
            _fake_adapter_config(
                adapter_name, dialect=dialect, config_type_name=config_type_name, is_async="Async" in config_type_name
            ),
            table_name="queue_tasks",
        )


@pytest.mark.parametrize(("dialect",), (("bigquery",), ("postgres",)))
def test_sqlspec_backend_rejects_non_sqlite_adbc_adapter(dialect: "str") -> "None":
    with pytest.raises(QueueConfigurationError, match="sqlite"):
        create_queue_store(
            _fake_adapter_config(
                "adbc",
                dialect=dialect,
                config_type_name="AdbcConfig",
                connection_config={"driver_name": "adbc_driver_sqlite", "uri": "/tmp/queue.db"},
            ),
            table_name="queue_tasks",
        )


def test_sqlspec_backend_rejects_arrow_odbc_unknown_target_dialect() -> "None":
    with pytest.raises(QueueConfigurationError, match="Supported target dialect"):
        create_queue_store(
            _fake_adapter_config("arrow_odbc", dialect=None, config_type_name="ArrowOdbcConfig"),
            table_name="queue_tasks",
        )


def test_sqlspec_backend_rejects_arrow_odbc_unsupported_target_dialect() -> "None":
    with pytest.raises(QueueConfigurationError, match="postgres"):
        create_queue_store(
            _fake_adapter_config("arrow_odbc", dialect="postgres", config_type_name="ArrowOdbcConfig"),
            table_name="queue_tasks",
        )


def test_sqlspec_backend_accepts_arrow_odbc_sql_server_target() -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            "arrow_odbc",
            dialect="tsql",
            config_type_name="ArrowOdbcConfig",
            connection_config={
                "connection_string": (
                    "encrypt=no;TrustServerCertificate=yes;driver={ODBC Driver 18 for SQL Server};"
                    "server=localhost,1433;database=pytest_databases;UID=sa;PWD=Super-secret1"
                )
            },
        ),
        table_name="queue_tasks",
    )

    ddl = "\n".join(store.create_statements())

    _assert_store_module(store, "arrow_odbc")
    assert "DATETIME" in ddl
    assert "NVARCHAR(MAX)" in ddl
    assert "[task_key] VARCHAR(255) UNIQUE" not in ddl
    assert "CREATE UNIQUE INDEX" in ddl
    assert "WHERE [task_key] IS NOT NULL" in ddl


@pytest.mark.parametrize(
    ("adapter_name", "config_type_name", "expected_store_name"),
    (
        ("cockroach_asyncpg", "CockroachAsyncpgConfig", "CockroachAsyncpgQueueStore"),
        ("cockroach_psycopg", "CockroachPsycopgAsyncConfig", "CockroachPsycopgAsyncQueueStore"),
        ("cockroach_psycopg", "CockroachPsycopgSyncConfig", "CockroachPsycopgSyncQueueStore"),
    ),
)
def test_sqlspec_backend_accepts_cockroach_sqlspec_adapters(
    adapter_name: "str", config_type_name: "str", expected_store_name: "str"
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name, dialect="postgres", config_type_name=config_type_name, is_async="Async" in config_type_name
        ),
        table_name="queue_tasks",
    )

    created_statements = "\n".join(store.create_statements())
    _assert_store_module(store, adapter_name)
    assert store.__class__.__name__ == expected_store_name
    assert "WITH (fillfactor = 80)" not in created_statements
    assert "autovacuum_vacuum_scale_factor" not in created_statements
    assert store.supports_skip_locked is False


@pytest.mark.parametrize(
    ("adapter_name", "config_type_name", "expected"),
    (
        ("psycopg", "PsycopgAsyncConfig", '["alpha","beta"]'),
        ("cockroach_psycopg", "CockroachPsycopgAsyncConfig", '["alpha","beta"]'),
        ("psqlpy", "PsqlpyConfig", ["alpha", "beta"]),
    ),
)
def test_postgres_native_json_array_bind_shape_matches_adapter(
    adapter_name: "str", config_type_name: "str", expected: "object"
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name, dialect="postgres", config_type_name=config_type_name, is_async="Async" in config_type_name
        ),
        table_name="queue_tasks",
    )

    assert store.serialize_json("args_json", ("alpha", "beta")) == expected


@pytest.mark.parametrize(
    (
        "adapter_name",
        "dialect",
        "config_type_name",
        "connection_config",
        "expected_store_type",
        "expected_sql_fragment",
    ),
    (
        ("aiomysql", "mysql", "AiomysqlConfig", {}, AiomysqlQueueStore, "ENGINE=InnoDB"),
        ("aiosqlite", "sqlite", "AiosqliteConfig", {}, AiosqliteQueueStore, '"queue_tasks"'),
        ("asyncmy", "mysql", "AsyncmyConfig", {}, AsyncmyQueueStore, "ENGINE=InnoDB"),
        ("asyncpg", "postgres", "AsyncpgConfig", {}, AsyncpgQueueStore, 'WHERE "status" IN'),
        (
            "cockroach_asyncpg",
            "postgres",
            "CockroachAsyncpgConfig",
            {},
            CockroachAsyncpgQueueStore,
            'WHERE "status" IN',
        ),
        (
            "cockroach_psycopg",
            "postgres",
            "CockroachPsycopgAsyncConfig",
            {},
            CockroachPsycopgAsyncQueueStore,
            'WHERE "status" IN',
        ),
        (
            "cockroach_psycopg",
            "postgres",
            "CockroachPsycopgSyncConfig",
            {},
            CockroachPsycopgSyncQueueStore,
            'WHERE "status" IN',
        ),
        ("duckdb", "duckdb", "DuckDBConfig", {}, DuckDBQueueStore, "JSON"),
        ("mssql_python", "tsql", "MssqlPythonConfig", {}, MssqlPythonQueueStore, "NVARCHAR(MAX)"),
        ("mysqlconnector", "mysql", "MysqlConnectorSyncConfig", {}, MysqlConnectorSyncQueueStore, "ENGINE=InnoDB"),
        ("mysqlconnector", "mysql", "MysqlConnectorAsyncConfig", {}, MysqlConnectorAsyncQueueStore, "ENGINE=InnoDB"),
        ("oracledb", "oracle", "OracleSyncConfig", {}, OracledbSyncQueueStore, "BLOB CHECK (task_args IS JSON)"),
        ("oracledb", "oracle", "OracleAsyncConfig", {}, OracledbAsyncQueueStore, "BLOB CHECK (task_args IS JSON)"),
        ("pymysql", "mysql", "PyMysqlConfig", {}, PymysqlQueueStore, "ENGINE=InnoDB"),
        ("psqlpy", "postgres", "PsqlpyConfig", {}, PsqlpyQueueStore, 'WHERE "status" IN'),
        ("psycopg", "postgres", "PsycopgSyncConfig", {}, PsycopgSyncQueueStore, 'WHERE "status" IN'),
        ("psycopg", "postgres", "PsycopgAsyncConfig", {}, PsycopgAsyncQueueStore, 'WHERE "status" IN'),
        ("spanner", "spanner", "SpannerConfig", {}, SpannerQueueStore, "CREATE UNIQUE NULL_FILTERED INDEX"),
        ("sqlite", "sqlite", "SqliteConfig", {}, SqliteQueueStore, '"queue_tasks"'),
    ),
)
async def test_sqlspec_backend_store_factory_covers_sqlspec_adapter_modules(
    *,
    adapter_name: "str",
    dialect: "str | None",
    config_type_name: "str",
    connection_config: "dict[str, object]",
    expected_store_type: "type[object]",
    expected_sql_fragment: "str",
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name,
            dialect=dialect,
            config_type_name=config_type_name,
            is_async="Async" in config_type_name,
            connection_config=connection_config,
        ),
        table_name="queue_tasks",
    )

    assert isinstance(store, expected_store_type)
    _assert_store_module(store, adapter_name)
    assert expected_sql_fragment in "\n".join(store.create_statements())


def test_sqlspec_backend_registry_includes_mssql_python_adapter() -> "None":
    names = {case.name for case in QUEUE_BACKENDS}
    service_attrs = {case.name: case.service_attr for case in QUEUE_BACKENDS}

    assert "mssql-python" in names
    assert "pymssql" in names
    assert service_attrs["pymssql"] == "mssql_service"
    assert service_attrs["mssql-python"] == "mssql_service"


def test_sqlspec_spanner_store_uses_spanner_ddl_and_native_json_columns() -> "None":
    store = create_queue_store(_fake_adapter_config("spanner", dialect="spanner", config_type_name="SpannerConfig"))

    ddl = "\n".join(store.create_statements())

    assert isinstance(store, SpannerQueueStore)
    assert "STRING(64)" in ddl
    assert "INT64" in ddl
    assert "TIMESTAMP" in ddl
    assert "IF NOT EXISTS" not in ddl
    assert "PRIMARY KEY (`id`)" in ddl
    assert "`result_json` JSON NOT NULL" not in ddl
    assert "`metadata` JSON NOT NULL" in ddl
    assert "CREATE UNIQUE NULL_FILTERED INDEX" in ddl
    assert store._native_json_columns == frozenset({"args_json", "kwargs_json", "metadata_json", "result_json"})
    assert type(store.serialize_json("result_json", None)).__name__ == "JsonObject"
    assert type(store.serialize_json("metadata_json", {"source": "spanner"})).__name__ == "JsonObject"


async def test_sqlspec_backend_uses_spanner_update_ddl_for_schema_bootstrap() -> "None":
    class FakeOperation:
        def result(self) -> "None":
            return None

    class FakeDatabase:
        def __init__(self) -> "None":
            self.statement_batches: "list[tuple[str, ...]]" = []

        def update_ddl(self, ddl_statements: "list[str]") -> "FakeOperation":
            self.statement_batches.append(tuple(ddl_statements))
            return FakeOperation()

    database = FakeDatabase()
    config = _fake_adapter_config("spanner", dialect="spanner", config_type_name="SpannerSyncConfig")
    config.get_database = lambda: database
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=config, queue_table_name="queue_tasks", worker_wakeups=None)
    )

    await backend.open()
    await backend.create_schema()
    await backend.close()

    from litestar_queues.backends.sqlspec.maintenance import create_maintenance_store
    from litestar_queues.backends.sqlspec.reservation import create_task_reservation_store

    expected_queue = create_queue_store(config, table_name="queue_tasks").create_statements()
    expected_maintenance = create_maintenance_store(config, queue_table_name="queue_tasks").create_statements()
    expected_reservation = create_task_reservation_store(config, queue_table_name="queue_tasks").create_statements()
    assert database.statement_batches == [
        tuple(expected_queue),
        tuple(expected_maintenance),
        tuple(expected_reservation),
    ]
    statements = [statement for batch in database.statement_batches for statement in batch]
    assert "PRIMARY KEY (`id`)" in statements[0]
    assert any("queue_tasks_maintenance" in statement for statement in statements)
    assert any("queue_tasks_reservation" in statement for statement in statements)
    assert all("IF NOT EXISTS" not in statement for statement in statements)


async def test_sqlspec_backend_uses_spanner_update_ddl_for_event_log_schema_bootstrap() -> "None":
    class FakeOperation:
        def result(self) -> "None":
            return None

    class FakeDatabase:
        def __init__(self) -> "None":
            self.statement_batches: "list[tuple[str, ...]]" = []

        def update_ddl(self, ddl_statements: "list[str]") -> "FakeOperation":
            self.statement_batches.append(tuple(ddl_statements))
            return FakeOperation()

    database = FakeDatabase()
    config = _fake_adapter_config("spanner", dialect="spanner", config_type_name="SpannerSyncConfig")
    config.get_database = lambda: database
    backend = SQLSpecQueueBackend(
        config=QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(history=EventHistoryConfig()),
        ),
        backend_config=SQLSpecBackendConfig(sqlspec_config=config, queue_table_name="queue_tasks", worker_wakeups=None),
    )

    await backend.open()
    await backend.create_schema()
    await backend.close()

    statements = [statement for batch in database.statement_batches for statement in batch]
    assert any("queue_tasks_event_history" in statement for statement in statements)
    assert any("queue_tasks_maintenance" in statement for statement in statements)
    assert any("queue_tasks_reservation" in statement for statement in statements)
    assert all("IF NOT EXISTS" not in statement for statement in statements)
    assert all("DATETIME" not in statement for statement in statements)
    assert not any("PRIMARY KEY" in statement and "PRIMARY KEY (`" not in statement for statement in statements)


@pytest.mark.parametrize("config_type_name", ("OracleSyncConfig", "OracleAsyncConfig"))
async def test_sqlspec_oracle_queue_schema_uses_retry_safe_version_compatible_ddl(config_type_name: "str") -> "None":
    migration = importlib.import_module("litestar_queues.backends.sqlspec.migrations.0001_create_queue_tasks")
    from litestar_queues.backends.sqlspec.reservation import create_task_reservation_store

    config = _fake_adapter_config(
        "oracledb",
        dialect="oracle",
        config_type_name=config_type_name,
        is_async="Async" in config_type_name,
        extension_config={QUEUE_EXTENSION_NAME: {"queue_table_name": "queue_tasks"}},
    )
    store = create_task_reservation_store(config, queue_table_name="queue_tasks")

    assert type(store).__name__ == "OracleQueueReservationStore"
    runtime_insert = (
        store
        .insert_reservation({
            "identity_key": "identity",
            "task_id": "task-id",
            "task_name": "tasks.example",
            "created_at": datetime.now(UTC),
        })
        .build(dialect=store.dialect_name)
        .sql
    )
    create_statements = [
        statement
        for statement in await migration.up(SimpleNamespace(config=config))
        if "_maintenance" in statement or "_reservation" in statement
    ]
    drop_statements = [
        statement
        for statement in await migration.down(SimpleNamespace(config=config))
        if "_maintenance" in statement or "_reservation" in statement
    ]
    assert len(create_statements) == 2
    assert len(drop_statements) == 2
    assert all("EXECUTE IMMEDIATE 'CREATE TABLE " in statement for statement in create_statements)
    assert all("SQLCODE != -955" in statement for statement in create_statements)
    assert all("IF NOT EXISTS" not in statement for statement in create_statements)
    assert all("EXECUTE IMMEDIATE 'DROP TABLE " in statement for statement in drop_statements)
    assert all("SQLCODE != -942" in statement for statement in drop_statements)
    assert all("IF EXISTS" not in statement for statement in drop_statements)
    assert "CREATE TABLE queue_tasks_reservation" in create_statements[1]
    assert "INTO queue_tasks_reservation" in runtime_insert
    assert "DROP TABLE queue_tasks_reservation" in drop_statements[0]


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "expected"),
    (
        ("asyncpg", "postgres", False),
        ("asyncmy", "mysql", False),
        ("pymysql", "mysql", False),
        ("psqlpy", "postgres", False),
        ("spanner", "spanner", False),
        ("aiosqlite", "sqlite", False),
        ("duckdb", "duckdb", False),
    ),
)
def test_sqlspec_store_locking_capability_is_unresolved_before_open(
    adapter_name: "str", dialect: "str", expected: "bool"
) -> "None":
    """An unopened store has not established connected-server capabilities."""
    store = create_queue_store(_fake_adapter_config(adapter_name, dialect=dialect), table_name="queue_tasks")

    assert store.supports_skip_locked is expected


def test_sqlspec_oracledb_async_store_supports_skip_locked_from_data_dictionary() -> "None":
    """Async Oracle resolves its locking capability when opened."""
    store = create_queue_store(
        _fake_adapter_config("oracledb", dialect="oracle", config_type_name="FakeOracleAsyncConfig", is_async=True),
        table_name="queue_tasks",
    )

    assert isinstance(store, OracledbAsyncQueueStore)
    assert store.supports_skip_locked is False
    assert store.claim_select_stream_chunk_size == 1


def test_sqlspec_oracledb_sync_store_uses_cas_until_safe_streaming_claims() -> "None":
    """Sync Oracle stays on CAS because the sync bridge cannot bound locked rows."""
    store = create_queue_store(
        _fake_adapter_config("oracledb", dialect="oracle", config_type_name="FakeOracleSyncConfig"),
        table_name="queue_tasks",
    )

    assert isinstance(store, OracledbSyncQueueStore)
    assert store.supports_skip_locked is False


async def test_sqlspec_claim_next_skips_serialization_conflict_candidate(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """Optimistic CAS claims should treat serialization conflicts as claim contention."""
    from sqlspec.exceptions import SerializationConflictError

    first_id = uuid4()
    second_id = uuid4()
    claimed_record = QueuedTaskRecord(task_name="tasks.claimed", id=second_id, status="running")
    backend = SQLSpecQueueBackend()
    claim_attempts: "list[UUID]" = []

    class NoSkipLockedStore:
        supports_skip_locked = False

    async def select_pending_rows(
        self: "SQLSpecQueueBackend", *, limit: int, queue: str | None, execution_backend: str | None
    ) -> "list[dict[str, Any]]":
        del self, limit, queue, execution_backend
        return [{"id": str(first_id)}, {"id": str(second_id)}]

    async def claim_task(self: "SQLSpecQueueBackend", task_id: "UUID") -> "QueuedTaskRecord | None":
        del self
        claim_attempts.append(task_id)
        if task_id == first_id:
            msg = "restart transaction: WriteTooOldError"
            raise SerializationConflictError(msg)
        return claimed_record

    monkeypatch.setattr(SQLSpecQueueBackend, "_get_store", lambda _self: NoSkipLockedStore())
    monkeypatch.setattr(SQLSpecQueueBackend, "_select_pending_rows", select_pending_rows)
    monkeypatch.setattr(SQLSpecQueueBackend, "claim_task", claim_task)

    assert await backend.claim_next() is claimed_record
    assert claim_attempts == [first_id, second_id]


def test_sqlspec_store_supports_skip_locked_defaults_false_without_dialect() -> "None":
    """A config without dialect metadata degrades to optimistic CAS."""
    store = create_queue_store(_fake_adapter_config("aiosqlite", dialect=None), table_name="queue_tasks")

    assert store.supports_skip_locked is False


def test_sqlspec_store_select_claimable_uses_skip_locked_on_supporting_dialect() -> "None":
    """``select_claimable`` builds a due-task SELECT that locks rows with SKIP LOCKED."""
    store = create_queue_store(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")
    store.set_locking_capabilities(for_update=True, skip_locked=True)

    built = store.select_claimable(now="2026-01-01T00:00:00+00:00", limit=1, queue="default").build(dialect="postgres")

    assert "FOR UPDATE SKIP LOCKED" in built.sql
    assert 'FROM "queue_tasks"' in built.sql


def test_sqlspec_store_claim_tasks_builds_fenced_bulk_update() -> "None":
    """``claim_tasks`` transitions a batch of ids fenced on due status and time."""
    store = create_queue_store(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    built = store.claim_tasks(
        task_ids=["id-a", "id-b"],
        due_at="2026-01-01T00:00:00+00:00",
        started_at="2026-01-01T00:00:00+00:00",
        heartbeat_at="2026-01-01T00:00:00+00:00",
    ).build(dialect="postgres")
    sql_text = built.sql.upper()

    assert "UPDATE" in sql_text
    assert '"status" = ' in built.sql
    assert '"id" IN (' in built.sql
    assert '"status" IN (' in built.sql
    assert "SCHEDULED_AT" in sql_text
    assert "running" in str(built.parameters)


def test_sqlspec_store_select_tasks_by_ids_filters_to_requested_ids() -> "None":
    """``select_tasks_by_ids`` reloads exactly the requested rows for batch claim."""
    store = create_queue_store(_fake_adapter_config("asyncpg", dialect="postgres"), table_name="queue_tasks")

    built = store.select_tasks_by_ids(["id-a", "id-b"]).build(dialect="postgres")

    assert '"id" IN (' in built.sql
    assert 'FROM "queue_tasks"' in built.sql


async def test_sqlspec_aiosqlite_backend_falls_back_to_sequential_claim_many(
    sqlspec_backend: "SQLSpecQueueBackend",
) -> "None":
    """Adapters without RETURNING claims still batch through the sequential fallback."""
    high = await sqlspec_backend.enqueue("tasks.batch.high", priority=10)
    mid = await sqlspec_backend.enqueue("tasks.batch.mid", priority=5)
    low = await sqlspec_backend.enqueue("tasks.batch.low", priority=1)

    claimed = await sqlspec_backend.claim_many(limit=2)

    assert [record.id for record in claimed] == [high.id, mid.id]
    assert all(record.status == "running" for record in claimed)
    assert all(record.started_at is not None and record.heartbeat_at is not None for record in claimed)
    stored_low = await sqlspec_backend.get_task(low.id)
    assert stored_low is not None
    assert stored_low.status == "pending"


async def test_sqlspec_batch_claim_uses_single_transaction(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Supported SQLSpec stores must claim a batch in exactly one session/transaction."""
    if not (
        isinstance(queue_backend, SQLSpecQueueBackend) and type(queue_backend._get_store()).supports_returning_claim
    ):
        pytest.skip(f"{queue_backend_case.name}: store has no native RETURNING batch claim")

    for index in range(5):
        await queue_backend.enqueue(f"tasks.batch.count.{index}", priority=5)

    original_session = SQLSpecQueueBackend._session
    session_calls = 0

    def counting_session(self: "SQLSpecQueueBackend", *args: "Any", **kwargs: "Any") -> "Any":
        nonlocal session_calls
        session_calls += 1
        return original_session(self, *args, **kwargs)

    monkeypatch.setattr(SQLSpecQueueBackend, "_session", counting_session)

    claimed = await queue_backend.claim_many(limit=5)

    assert len(claimed) == 5
    assert session_calls == 1


async def test_sqlspec_batch_claim_concurrent_workers_never_double_claim(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    """Two and four concurrent batch claimers must skip locked rows, never duplicate."""
    if not (
        isinstance(queue_backend, SQLSpecQueueBackend) and type(queue_backend._get_store()).supports_returning_claim
    ):
        pytest.skip(f"{queue_backend_case.name}: store has no native RETURNING batch claim")

    for worker_count in (2, 4):
        task_count = 12
        enqueued = {
            (await queue_backend.enqueue(f"tasks.batch.contended.{worker_count}", priority=5)).id
            for _ in range(task_count)
        }

        bursts = await asyncio.gather(*(queue_backend.claim_many(limit=task_count) for _ in range(worker_count)))
        claimed = [record for burst in bursts for record in burst]
        claimed_ids = [record.id for record in claimed]
        while remainder := await queue_backend.claim_many(limit=task_count):
            claimed.extend(remainder)
            claimed_ids.extend(record.id for record in remainder)

        assert all(record.status == "running" for record in claimed)
        assert len(claimed_ids) == len(set(claimed_ids)), "a task was claimed by more than one batch worker"
        assert {task_id for task_id in claimed_ids if task_id in enqueued} == enqueued


async def test_sqlspec_sync_bridge_rolls_back_read_transactions_before_pool_return() -> "None":
    """Sync sessions must not return pooled connections with stale read snapshots."""
    manager = _FakeSyncSQLSpec()

    async with _bridge_session(manager, _FakeSyncConfig()) as driver:
        assert await driver.select("SELECT 1") == []

    assert manager.driver.rollback_count == 1


async def test_sqlspec_sync_bridge_skips_cleanup_rollback_after_commit() -> "None":
    """Committed sync sessions must not be rolled back during pool cleanup."""
    manager = _FakeSyncSQLSpec()

    async with _bridge_session(manager, _FakeSyncConfig()) as driver:
        await driver.begin()
        await driver.commit()

    assert manager.driver.begin_count == 1
    assert manager.driver.commit_count == 1
    assert manager.driver.rollback_count == 0


async def test_sqlspec_sync_bridge_can_skip_explicit_begin_for_driver_managed_transactions() -> "None":
    """Some sync drivers rely on their DB-API transaction lifecycle."""
    manager = _FakeSyncSQLSpec()

    async with _bridge_session(manager, _FakeSyncConfig(), skip_explicit_begin=True) as driver:
        await driver.begin()
        await driver.commit()

    assert manager.driver.begin_count == 0
    assert manager.driver.commit_count == 1
    assert manager.driver.rollback_count == 0


async def test_sqlspec_sync_bridge_can_skip_cleanup_rollback_for_driver_owned_sessions() -> "None":
    """Some sync drivers own cleanup in their session context manager."""
    manager = _FakeSyncSQLSpec()

    async with _bridge_session(manager, _FakeSyncConfig(), skip_cleanup_rollback=True) as driver:
        assert await driver.select("SELECT 1") == []

    assert manager.driver.rollback_count == 0
    assert manager.session.exit_count == 1


@pytest.mark.parametrize(
    ("table_name", "expected"),
    (
        ("queue_tasks", "queue_tasks"),
        ("tenant.queue_tasks", "tenant.queue_tasks"),
        ('"tenant"."queue_tasks"', "tenant.queue_tasks"),
        ("[tenant].[queue_tasks]", "tenant.queue_tasks"),
    ),
)
def test_sqlspec_backend_accepts_sqlspec_qualified_table_names(table_name: "str", expected: "str") -> "None":
    """Table-name validation follows SQLSpec's identifier splitter."""
    backend_config = SQLSpecBackendConfig(queue_table_name=table_name)
    store = create_queue_store(
        _fake_adapter_config("aiosqlite", dialect="sqlite"), table_name=backend_config.queue_table_name
    )

    assert backend_config.queue_table_name == expected
    assert store.table_name == expected
    assert ".".join(f'"{part}"' for part in expected.split(".")) in "\n".join(store.create_statements())


@pytest.mark.parametrize(
    "table_name", ("", "queue tasks", "queue;drop", "schema.", ".queue_tasks", "schema..queue_tasks")
)
def test_sqlspec_backend_rejects_invalid_table_names(table_name: "str") -> "None":
    with pytest.raises(QueueConfigurationError, match="Invalid SQLSpec queue table name"):
        SQLSpecBackendConfig(queue_table_name=table_name)


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "config_type_name", "connection_config", "expected_fragment", "native_json_columns"),
    (
        ("aiosqlite", "sqlite", "AiosqliteConfig", {}, '"task_args" TEXT NOT NULL', frozenset()),
        ("duckdb", "duckdb", "DuckDBConfig", {}, '"task_args" JSON NOT NULL', frozenset()),
        (
            "asyncpg",
            "postgres",
            "AsyncpgConfig",
            {},
            '"task_args" JSONB NOT NULL',
            frozenset({"args_json", "kwargs_json", "metadata_json", "result_json"}),
        ),
        (
            "psqlpy",
            "postgres",
            "PsqlpyConfig",
            {},
            '"result" TEXT NOT NULL',
            frozenset({"args_json", "kwargs_json", "metadata_json"}),
        ),
        (
            "asyncmy",
            "mysql",
            "AsyncmyConfig",
            {},
            "`task_args` JSON NOT NULL",
            frozenset({"args_json", "kwargs_json", "metadata_json", "result_json"}),
        ),
        (
            "pymysql",
            "mysql",
            "PyMysqlConfig",
            {},
            "`task_args` JSON NOT NULL",
            frozenset({"args_json", "kwargs_json", "metadata_json", "result_json"}),
        ),
        (
            "spanner",
            "spanner",
            "SpannerConfig",
            {},
            "STRING(64)",
            frozenset({"args_json", "kwargs_json", "metadata_json", "result_json"}),
        ),
    ),
)
def test_sqlspec_store_capability_matrix_pins_json_and_bulk_capabilities(
    *,
    adapter_name: "str",
    dialect: "str | None",
    config_type_name: "str",
    connection_config: "dict[str, object]",
    expected_fragment: "str",
    native_json_columns: "frozenset[str]",
) -> "None":
    """Pin the matrix-visible JSON codec and bulk-ingest capability per store."""
    pytest.importorskip("pyarrow")
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name,
            dialect=dialect,
            config_type_name=config_type_name,
            is_async="Async" in config_type_name,
            connection_config=connection_config,
            supports_native_arrow_import=True,
        ),
        table_name="queue_tasks",
    )

    assert expected_fragment in "\n".join(store.create_statements())
    assert store.supports_native_bulk_ingest is True
    assert store._native_json_columns == native_json_columns


@pytest.mark.parametrize(
    ("adapter_name", "config_type_name"),
    (
        ("aiomysql", "AiomysqlConfig"),
        ("asyncmy", "AsyncmyConfig"),
        ("pymysql", "PyMysqlConfig"),
        ("mysqlconnector", "MysqlConnectorSyncConfig"),
        ("mysqlconnector", "MysqlConnectorAsyncConfig"),
    ),
)
async def test_sqlspec_mysql_queue_store_uses_safe_index_prefixes(
    adapter_name: "str", config_type_name: "str"
) -> "None":
    store = create_queue_store(
        _fake_adapter_config(
            adapter_name, dialect="mysql", config_type_name=config_type_name, is_async="Async" in config_type_name
        ),
        table_name="queue_tasks",
    )

    ddl = "\n".join(store.create_statements())

    assert "`status`(32), `queue`(191)" in ddl
    assert "`execution_backend`(191), `scheduled_at`" in ddl
    assert "`status`(32), `heartbeat_at`" in ddl
    assert "`task_key` VARCHAR(255) UNIQUE" in ddl


async def test_sqlspec_backend_deduplicates_active_keys_and_replaces_terminal_keys(
    sqlspec_backend: "SQLSpecQueueBackend",
) -> "None":
    first = await sqlspec_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-1"}, key="sync:acct-1")
    duplicate = await sqlspec_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert duplicate.id == first.id
    assert duplicate.kwargs == {"account_id": "acct-1"}

    claimed = await sqlspec_backend.claim_task(first.id)
    assert claimed is not None
    await sqlspec_backend.complete_task(claimed.id, result={"ok": True})
    replacement = await sqlspec_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert replacement.id != first.id
    assert replacement.kwargs == {"account_id": "acct-2"}
    keyed = await sqlspec_backend.get_task_by_key("sync:acct-1")
    assert keyed is not None
    assert keyed.id == replacement.id


async def test_sqlspec_backend_reuses_winner_when_key_insert_races(monkeypatch: "pytest.MonkeyPatch") -> "None":
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig()))
    driver = _UniqueViolationDriver()
    winner = await InMemoryQueueBackend().enqueue("tasks.race", kwargs={"attempt": 1}, key="sync:race")

    @asynccontextmanager
    async def fake_session(_self: "SQLSpecQueueBackend") -> "AsyncIterator[_UniqueViolationDriver]":
        yield driver

    async def select_no_winner(_self: "SQLSpecQueueBackend", _driver: "Any", _key: "str") -> "None":
        return None

    async def get_winner(_self: "SQLSpecQueueBackend", key: "str") -> "QueuedTaskRecord | None":
        return winner if key == "sync:race" else None

    monkeypatch.setattr(SQLSpecQueueBackend, "_session", fake_session)
    monkeypatch.setattr(SQLSpecQueueBackend, "_select_task_by_key", select_no_winner)
    monkeypatch.setattr(SQLSpecQueueBackend, "_get_store", lambda _self: _InsertOnlyStore())
    monkeypatch.setattr(SQLSpecQueueBackend, "get_task_by_key", get_winner)

    record = await backend.enqueue("tasks.race", kwargs={"attempt": 2}, key="sync:race")

    assert record is winner
    assert driver.rolled_back is True


@pytest.mark.parametrize("constraint", ["foreign key", "check", "not null"])
async def test_sqlspec_keyed_enqueue_propagates_nonduplicate_integrity_error(
    monkeypatch: "pytest.MonkeyPatch", constraint: "str"
) -> "None":
    from sqlspec.exceptions import IntegrityError

    class ConstraintError(IntegrityError):
        sqlstate = "23000"

    error = ConstraintError(f"{constraint} constraint failed")
    driver = _UniqueViolationDriver(error)
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig()))
    winner = await InMemoryQueueBackend().enqueue("tasks.race", key="sync:race")

    @asynccontextmanager
    async def fake_session(_self: "SQLSpecQueueBackend") -> "AsyncIterator[_UniqueViolationDriver]":
        yield driver

    async def select_no_winner(_self: "SQLSpecQueueBackend", _driver: "Any", _key: "str") -> "None":
        return None

    async def get_winner(_self: "SQLSpecQueueBackend", _key: "str") -> "QueuedTaskRecord":
        return winner

    monkeypatch.setattr(SQLSpecQueueBackend, "_session", fake_session)
    monkeypatch.setattr(SQLSpecQueueBackend, "_select_task_by_key", select_no_winner)
    monkeypatch.setattr(SQLSpecQueueBackend, "_get_store", lambda _self: _InsertOnlyStore())
    monkeypatch.setattr(SQLSpecQueueBackend, "get_task_by_key", get_winner)

    with pytest.raises(ConstraintError) as caught:
        await backend.enqueue("tasks.race", key="sync:race")
    assert caught.value is error
    assert driver.rolled_back is True


@pytest.mark.parametrize("message", ["duplicate key in unrelated operation", "serialization setup failed"])
async def test_sqlspec_identity_reservation_propagates_untyped_failure(
    monkeypatch: "pytest.MonkeyPatch", message: "str"
) -> "None":
    from sqlspec.exceptions import SQLSpecError

    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig()))
    error = SQLSpecError(message)
    calls = 0

    async def fail_reservation(*args: "Any", **kwargs: "Any") -> "None":
        nonlocal calls
        calls += 1
        raise error

    monkeypatch.setattr(SQLSpecQueueBackend, "_get_task_reservation_store", lambda _self: object())
    monkeypatch.setattr(SQLSpecQueueBackend, "_reserve_identity_once", fail_reservation)
    with pytest.raises(SQLSpecError) as caught:
        await backend.reserve_identity("key", task_id=uuid4(), task_name="tasks.race")
    assert caught.value is error
    assert calls == 1


async def test_sqlspec_backend_claims_due_tasks_by_priority(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    later = datetime.now(UTC) + timedelta(minutes=5)

    low = await sqlspec_backend.enqueue("tasks.low", priority=1)
    scheduled = await sqlspec_backend.enqueue("tasks.later", priority=100, scheduled_at=later)
    high = await sqlspec_backend.enqueue("tasks.high", priority=10)

    claimed = await sqlspec_backend.claim_next()

    assert claimed is not None
    assert claimed.id == high.id
    assert claimed.status == "running"
    assert claimed.started_at is not None
    stored_low = await sqlspec_backend.get_task(low.id)
    stored_scheduled = await sqlspec_backend.get_task(scheduled.id)
    assert stored_low is not None
    assert stored_scheduled is not None
    assert stored_low.status == "pending"
    assert stored_scheduled.status == "scheduled"


async def test_sqlspec_backend_fail_task_retries_then_fails_permanently(
    sqlspec_backend: "SQLSpecQueueBackend",
) -> "None":
    record = await sqlspec_backend.enqueue("tasks.flaky", max_retries=1)

    await sqlspec_backend.claim_task(record.id)
    retried = await sqlspec_backend.fail_task(record.id, "first failure")

    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1

    await sqlspec_backend.claim_task(record.id)
    failed = await sqlspec_backend.fail_task(record.id, "second failure")

    assert failed is not None
    assert failed.status == "failed"
    assert failed.error == "second failure"
    assert failed.completed_at is not None


@pytest.mark.parametrize("reported_count", [0, -1])
async def test_sqlspec_cancel_verifies_configured_unreliable_rowcount(
    sqlspec_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch", reported_count: "int"
) -> "None":
    pending = await sqlspec_backend.enqueue("tasks.cancel_unknown")
    config = sqlspec_backend._get_sqlspec_config()
    monkeypatch.setattr(type(config), "supports_reliable_rowcount", False)
    resolve_count = SQLSpecQueueBackend._resolve_rows_affected
    monkeypatch.setattr(
        SQLSpecQueueBackend,
        "_resolve_rows_affected",
        lambda self, _result: resolve_count(self, SimpleNamespace(rows_affected=reported_count)),
    )

    assert not await sqlspec_backend.cancel_task(pending.id, expected_retry_count=1)
    unchanged = await sqlspec_backend.get_task(pending.id)
    assert unchanged is not None and unchanged.status == "pending"
    assert await sqlspec_backend.cancel_task(pending.id, expected_retry_count=0)
    assert not await sqlspec_backend.cancel_task(pending.id, expected_retry_count=0)
    assert not await sqlspec_backend.cancel_task(uuid4())
    cancelled = await sqlspec_backend.get_task(pending.id)
    assert cancelled is not None and cancelled.status == "cancelled"


@pytest.mark.parametrize(
    ("reliable", "reported_count", "expected"),
    [(True, 0, 0), (False, 0, -1), (True, -1, -1), (False, -1, -1), (True, 1, 1), (False, 2, 2)],
)
async def test_sqlspec_rowcount_uses_actual_config_capability(
    sqlspec_backend: "SQLSpecQueueBackend",
    monkeypatch: "pytest.MonkeyPatch",
    reliable: "bool",
    reported_count: "int",
    expected: "int",
) -> "None":
    monkeypatch.setattr(type(sqlspec_backend._get_sqlspec_config()), "supports_reliable_rowcount", reliable)
    assert sqlspec_backend._resolve_rows_affected(SimpleNamespace(rows_affected=reported_count)) == expected


async def test_sqlspec_backend_cancels_heartbeats_and_requeues_stale_running(
    sqlspec_backend: "SQLSpecQueueBackend",
) -> "None":
    pending = await sqlspec_backend.enqueue("tasks.cancel")

    assert await sqlspec_backend.cancel_task(pending.id)
    assert not await sqlspec_backend.cancel_task(pending.id)

    cancelled = await sqlspec_backend.get_task(pending.id)
    assert cancelled is not None
    assert cancelled.status == "cancelled"

    running = await sqlspec_backend.enqueue("tasks.heartbeat", max_retries=1)
    claimed = await sqlspec_backend.claim_task(running.id)

    assert claimed is not None
    assert claimed.heartbeat_at is not None

    result = await sqlspec_backend.touch_heartbeats([
        HeartbeatTouch(task_id=claimed.id, expected_retry_count=claimed.retry_count)
    ])
    touched = await sqlspec_backend.get_task(claimed.id)

    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == set()
    assert touched is not None
    assert touched.heartbeat_at is not None
    assert touched.heartbeat_at >= claimed.heartbeat_at

    stale_result = await sqlspec_backend.requeue_stale_running(stale_after=timedelta(seconds=0))
    assert stale_result.requeued == 1
    requeued = await sqlspec_backend.get_task(claimed.id)

    assert requeued is not None
    assert requeued.status == "pending"
    assert requeued.retry_count == 1

    exhausted = await sqlspec_backend.enqueue("tasks.exhausted", max_retries=0)
    exhausted_claim = await sqlspec_backend.claim_task(exhausted.id)
    assert exhausted_claim is not None
    exhausted_result = await sqlspec_backend.requeue_stale_running(stale_after=timedelta(seconds=0))
    exhausted_stored = await sqlspec_backend.get_task(exhausted.id)

    assert exhausted_result.failed == 1
    assert exhausted_stored is not None
    assert exhausted_stored.status == "failed"
    assert exhausted_stored.error == "Task heartbeat stale"


async def test_sqlspec_backend_touch_heartbeats_merges_metadata_patch(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    record = await sqlspec_backend.enqueue("tasks.heartbeat.metadata", metadata={"existing": "kept"})
    claimed = await sqlspec_backend.claim_task(record.id)

    assert claimed is not None

    result = await sqlspec_backend.touch_heartbeats([
        HeartbeatTouch(
            task_id=claimed.id, expected_retry_count=claimed.retry_count, metadata_patch={"progress_detail": "row 5"}
        )
    ])
    touched = await sqlspec_backend.get_task(claimed.id)

    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == set()
    assert touched is not None
    assert touched.metadata == {"existing": "kept", "progress_detail": "row 5"}


async def test_sqlspec_duckdb_touch_heartbeats_uses_bulk_path(
    duckdb_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    first = await duckdb_backend.enqueue(
        "tasks.heartbeat.duckdb.first",
        metadata={"existing": "kept", "nested": {"a": 1, "b": 2}, "nullable": "original"},
    )
    second = await duckdb_backend.enqueue("tasks.heartbeat.duckdb.second")
    mismatch = await duckdb_backend.enqueue("tasks.heartbeat.duckdb.mismatch")
    first_claim = await duckdb_backend.claim_task(first.id)
    second_claim = await duckdb_backend.claim_task(second.id)
    mismatch_claim = await duckdb_backend.claim_task(mismatch.id)

    assert first_claim is not None
    assert second_claim is not None
    assert mismatch_claim is not None

    async def fail_per_task_select(*_args: "object", **_kwargs: "object") -> "None":
        msg = "bulk heartbeat path must not use per-task _select_task"
        raise AssertionError(msg)

    with monkeypatch.context() as scoped:
        scoped.setattr(SQLSpecQueueBackend, "_select_task", fail_per_task_select)
        result = await duckdb_backend.touch_heartbeats([
            HeartbeatTouch(
                task_id=first_claim.id,
                expected_retry_count=first_claim.retry_count,
                metadata_patch={"progress_detail": "row 10", "nested": {"a": 3}, "nullable": None},
            ),
            HeartbeatTouch(task_id=second_claim.id, expected_retry_count=second_claim.retry_count),
            HeartbeatTouch(task_id=mismatch_claim.id, expected_retry_count=mismatch_claim.retry_count + 1),
        ])

    first_stored = await duckdb_backend.get_task(first.id)
    second_stored = await duckdb_backend.get_task(second.id)
    mismatch_stored = await duckdb_backend.get_task(mismatch.id)

    assert result.touched_task_ids == {first_claim.id, second_claim.id}
    assert result.missed_task_ids == {mismatch_claim.id}
    assert first_stored is not None
    assert first_stored.metadata == {
        "existing": "kept",
        "nested": {"a": 3},
        "nullable": None,
        "progress_detail": "row 10",
    }
    assert second_stored is not None
    assert second_stored.heartbeat_at is not None
    assert mismatch_stored is not None
    assert mismatch_stored.heartbeat_at == mismatch_claim.heartbeat_at


async def test_sqlspec_postgres_touch_heartbeats_uses_bulk_path(
    postgres_service: "PostgresService", request: "FixtureRequest", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    table_name = table_name_for_test("lq_heartbeat_asyncpg", "asyncpg", request.node.nodeid)
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AsyncpgConfig(
                connection_config={
                    "host": postgres_service.host,
                    "port": postgres_service.port,
                    "user": postgres_service.user,
                    "password": postgres_service.password,
                    "database": postgres_service.database,
                }
            ),
            queue_table_name=table_name,
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        first = await backend.enqueue("tasks.heartbeat.postgres.first", metadata={"existing": "kept"})
        second = await backend.enqueue("tasks.heartbeat.postgres.second")
        mismatch = await backend.enqueue("tasks.heartbeat.postgres.mismatch")
        first_claim = await backend.claim_task(first.id)
        second_claim = await backend.claim_task(second.id)
        mismatch_claim = await backend.claim_task(mismatch.id)

        assert first_claim is not None
        assert second_claim is not None
        assert mismatch_claim is not None

        async def fail_per_task_select(*_args: "object", **_kwargs: "object") -> "None":
            msg = "bulk heartbeat path must not use per-task _select_task"
            raise AssertionError(msg)

        with monkeypatch.context() as scoped:
            scoped.setattr(SQLSpecQueueBackend, "_select_task", fail_per_task_select)
            result = await backend.touch_heartbeats([
                HeartbeatTouch(
                    task_id=first_claim.id,
                    expected_retry_count=first_claim.retry_count,
                    metadata_patch={"progress_detail": "row 20"},
                ),
                HeartbeatTouch(task_id=second_claim.id, expected_retry_count=second_claim.retry_count),
                HeartbeatTouch(task_id=mismatch_claim.id, expected_retry_count=mismatch_claim.retry_count + 1),
            ])

        first_stored = await backend.get_task(first.id)
        second_stored = await backend.get_task(second.id)
        mismatch_stored = await backend.get_task(mismatch.id)

        assert result.touched_task_ids == {first_claim.id, second_claim.id}
        assert result.missed_task_ids == {mismatch_claim.id}
        assert first_stored is not None
        assert first_stored.metadata == {"existing": "kept", "progress_detail": "row 20"}
        assert second_stored is not None
        assert second_stored.heartbeat_at is not None
        assert mismatch_stored is not None
        assert mismatch_stored.heartbeat_at == mismatch_claim.heartbeat_at
    finally:
        await backend.close()


@asynccontextmanager
async def _postgres_asyncpg_backend(
    postgres_service: "PostgresService", request: "FixtureRequest", prefix: "str"
) -> "AsyncIterator[SQLSpecQueueBackend]":
    """Yield an opened asyncpg-backed SQLSpec queue backend on a per-test table.

    Yields:
        The opened backend, closed on exit.
    """
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    table_name = table_name_for_test(prefix, "asyncpg", request.node.nodeid)
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AsyncpgConfig(
                connection_config={
                    "host": postgres_service.host,
                    "port": postgres_service.port,
                    "user": postgres_service.user,
                    "password": postgres_service.password,
                    "database": postgres_service.database,
                }
            ),
            queue_table_name=table_name,
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        yield backend
    finally:
        await backend.close()


async def test_sqlspec_postgres_claim_many_single_statement_orders_and_fences(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The native ``claim_many`` orders, filters, and never double-claims under SKIP LOCKED."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_claim_many") as backend:
        assert type(backend._get_store()).supports_returning_claim is True

        high_first = await backend.enqueue("tasks.claim_many.high1", queue="q1", priority=10)
        high_second = await backend.enqueue("tasks.claim_many.high2", queue="q1", priority=10)
        mid = await backend.enqueue("tasks.claim_many.mid", queue="q1", priority=5)
        low = await backend.enqueue("tasks.claim_many.low", queue="q1", priority=1)
        other_queue = await backend.enqueue("tasks.claim_many.other_queue", queue="q2", priority=100)
        other_backend = await backend.enqueue(
            "tasks.claim_many.other_backend", queue="q1", priority=100, execution_backend="external"
        )

        claimed_order: "list[UUID]" = []
        for _ in range(4):
            batch = await backend.claim_many(limit=1, queues=("q1",), execution_backend="local")
            assert len(batch) == 1
            assert batch[0].status == "running"
            claimed_order.append(batch[0].id)

        assert claimed_order == [high_first.id, high_second.id, mid.id, low.id]
        assert await backend.claim_many(limit=5, queues=("q1",), execution_backend="local") == []

        untouched_queue = await backend.get_task(other_queue.id)
        untouched_backend = await backend.get_task(other_backend.id)
        assert untouched_queue is not None
        assert untouched_queue.status == "pending"
        assert untouched_backend is not None
        assert untouched_backend.status == "pending"

        concurrent_ids = {
            (await backend.enqueue("tasks.claim_many.concurrent", queue="q3", priority=5)).id for _ in range(8)
        }
        first, second = await asyncio.gather(
            backend.claim_many(limit=4, queues=("q3",)), backend.claim_many(limit=4, queues=("q3",))
        )
        claimed_ids = [record.id for record in (*first, *second)]
        assert len(claimed_ids) == len(set(claimed_ids)), "a task was claimed by more than one worker"
        while straggler := await backend.claim_many(limit=4, queues=("q3",)):
            claimed_ids.extend(record.id for record in straggler)
        assert len(claimed_ids) == len(set(claimed_ids))
        assert set(claimed_ids) == concurrent_ids


def _forbid_generic_claim_loop(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """Make any fall back to the generic per-record claim loop fail loudly."""
    from litestar_queues.backends.base import BaseQueueBackend

    def _fail(*args: "Any", **kwargs: "Any") -> "Any":
        del args, kwargs
        msg = "fell back to generic claim loop"
        raise AssertionError(msg)

    monkeypatch.setattr(BaseQueueBackend, "claim_many", _fail)
    monkeypatch.setattr(BaseQueueBackend, "claim_next", _fail)


async def test_sqlspec_postgres_claim_many_enforces_queue_limits_natively(
    postgres_service: "PostgresService", request: "FixtureRequest", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Per-queue caps ride the single-statement claim instead of the generic loop."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_caps_claim") as backend:
        email_first = await backend.enqueue("tasks.caps.email1", queue="email", priority=100)
        email_second = await backend.enqueue("tasks.caps.email2", queue="email", priority=90)
        reports = await backend.enqueue("tasks.caps.reports", queue="reports", priority=1)
        bulk = await backend.enqueue("tasks.caps.bulk", queue="bulk", priority=50)

        _forbid_generic_claim_loop(monkeypatch)
        claimed = await backend.claim_many(limit=4, queue_limits={"email": 1, "reports": 2})

        assert {record.id for record in claimed} == {email_first.id, bulk.id, reports.id}
        stored = await backend.get_task(email_second.id)
        assert stored is not None
        assert stored.status == "pending"


async def test_sqlspec_postgres_claim_many_with_expired_enforces_queue_limits_natively(
    postgres_service: "PostgresService", request: "FixtureRequest", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """The combined statement honours per-queue caps and still reports expirations."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_caps_combined") as backend:
        email_first = await backend.enqueue("tasks.caps.email1", queue="email", priority=100)
        email_second = await backend.enqueue("tasks.caps.email2", queue="email", priority=90)
        reports = await backend.enqueue("tasks.caps.reports", queue="reports", priority=1)
        bulk = await backend.enqueue("tasks.caps.bulk", queue="bulk", priority=50)
        overdue = await backend.enqueue(
            "tasks.caps.overdue", queue="email", priority=200, expires_at=datetime.now(UTC) - timedelta(seconds=1)
        )

        _forbid_generic_claim_loop(monkeypatch)
        claimed, expired = await backend.claim_many_with_expired(limit=4, queue_limits={"email": 1, "reports": 2})

        assert {record.id for record in claimed} == {email_first.id, bulk.id, reports.id}
        assert [record.id for record in expired] == [overdue.id]
        stored = await backend.get_task(email_second.id)
        assert stored is not None
        assert stored.status == "pending"


async def test_sqlspec_postgres_combined_claim_retries_behind_newer_work(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """A retried record re-enters behind newer same-priority work on the combined hot path."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_claim_fair") as backend:
        assert type(backend._get_store()).supports_combined_expiry_claim is True

        old = await backend.enqueue("tasks.fairness.old", queue="q1", priority=5, max_retries=3)
        newer = await backend.enqueue("tasks.fairness.newer", queue="q1", priority=5, max_retries=3)

        first, _ = await backend.claim_many_with_expired(limit=1, queues=("q1",))
        assert [record.id for record in first] == [old.id]

        retried = await backend.fail_task(old.id, "boom", retry=True, expected_retry_count=0)
        assert retried is not None
        assert retried.status == "pending"

        second, _ = await backend.claim_many_with_expired(limit=1, queues=("q1",))

        assert [record.id for record in second] == [newer.id]


async def test_sqlspec_postgres_claim_many_returns_owned_expirations(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The combined PostgreSQL statement returns disjoint expired and claimed rows."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_claim_expired") as backend:
        expired_record = await backend.enqueue(
            "tasks.claim.expired", expires_at=datetime.now(UTC) - timedelta(seconds=1)
        )
        high = await backend.enqueue("tasks.claim.high", priority=10)
        low = await backend.enqueue("tasks.claim.low", priority=1)

        claimed, expired = await backend.claim_many_with_expired(limit=2)

        assert [record.id for record in claimed] == [high.id, low.id]
        assert [record.id for record in expired] == [expired_record.id]
        assert expired[0].status == "expired"
        assert expired[0].execution_ref is None
        claimed_again, expired_again = await backend.claim_many_with_expired(limit=2)
        assert claimed_again == []
        assert expired_again == []


async def test_sqlspec_postgres_complete_clears_heartbeat_single_statement(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The single-statement completion path clears the heartbeat and stores the result."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_complete") as backend:
        record = await backend.enqueue("tasks.complete.single")
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert claimed.heartbeat_at is not None

        completed = await backend.complete_task(claimed.id, result={"ok": True})

        assert completed is not None
        assert completed.status == "completed"
        assert completed.heartbeat_at is None
        assert completed.result == {"ok": True}
        stored = await backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "completed"
        assert stored.heartbeat_at is None


async def test_sqlspec_postgres_fail_retry_and_terminal_single_statement(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The CASE-based fail path branches retry then terminal, clearing the heartbeat both times."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_fail") as backend:
        record = await backend.enqueue("tasks.fail.single", max_retries=1)
        claimed = await backend.claim_task(record.id)
        assert claimed is not None

        retried = await backend.fail_task(record.id, "first failure")
        assert retried is not None
        assert retried.status == "pending"
        assert retried.retry_count == 1
        assert retried.heartbeat_at is None

        reclaimed = await backend.claim_task(record.id)
        assert reclaimed is not None
        assert reclaimed.retry_count == 1

        failed = await backend.fail_task(record.id, "second failure")
        assert failed is not None
        assert failed.status == "failed"
        assert failed.error == "second failure"
        assert failed.heartbeat_at is None
        assert failed.completed_at is not None


async def test_sqlspec_postgres_complete_fence_rejects_stale_retry_count(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The completion fence rejects a stale ``expected_retry_count`` without mutating the row."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_fence") as backend:
        record = await backend.enqueue("tasks.fence.stale", max_retries=1)
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert claimed.retry_count == 0

        retried = await backend.fail_task(record.id, "requeue")
        assert retried is not None
        assert retried.retry_count == 1
        reclaimed = await backend.claim_task(record.id)
        assert reclaimed is not None
        heartbeat = reclaimed.heartbeat_at

        rejected = await backend.complete_task(record.id, result="late", expected_retry_count=0)

        assert rejected is None
        stored = await backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "running"
        assert stored.retry_count == 1
        assert stored.heartbeat_at == heartbeat
        assert stored.result is None


async def test_sqlspec_postgres_enqueue_returns_persisted_record(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """The RETURNING enqueue round-trips and keyed enqueue keeps deduplication."""
    async with _postgres_asyncpg_backend(postgres_service, request, "lq_enqueue") as backend:
        record = await backend.enqueue("tasks.enqueue.persisted", kwargs={"n": 1})
        stored = await backend.get_task(record.id)

        assert stored is not None
        assert stored.id == record.id
        assert stored.kwargs == {"n": 1}

        first = await backend.enqueue("tasks.enqueue.keyed", kwargs={"n": 1}, key="dedupe:enqueue")
        duplicate = await backend.enqueue("tasks.enqueue.keyed", kwargs={"n": 2}, key="dedupe:enqueue")

        assert duplicate.id == first.id
        assert duplicate.kwargs == {"n": 1}


async def test_sqlspec_duckdb_uses_the_non_returning_paths(
    duckdb_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """DuckDB has no RETURNING gate, so enqueue/complete/fail route through the non-RETURNING methods."""
    store = duckdb_backend._get_store()
    assert type(store).supports_dml_returning is False
    assert type(store).supports_returning_claim is False

    invoked: "set[str]" = set()
    original_enqueue = SQLSpecQueueBackend._enqueue_without_returning
    original_complete = SQLSpecQueueBackend._complete_task_without_returning
    original_fail = SQLSpecQueueBackend._fail_task_without_returning

    async def spy_enqueue(self: "SQLSpecQueueBackend", record: "QueuedTaskRecord") -> "QueuedTaskRecord":
        invoked.add("enqueue")
        return await original_enqueue(self, record)

    async def spy_complete(self: "SQLSpecQueueBackend", task_id: "UUID", **kwargs: "Any") -> "QueuedTaskRecord | None":
        invoked.add("complete")
        return await original_complete(self, task_id, **kwargs)

    async def spy_fail(
        self: "SQLSpecQueueBackend", task_id: "UUID", error: "str", **kwargs: "Any"
    ) -> "QueuedTaskRecord | None":
        invoked.add("fail")
        return await original_fail(self, task_id, error, **kwargs)

    monkeypatch.setattr(SQLSpecQueueBackend, "_enqueue_without_returning", spy_enqueue)
    monkeypatch.setattr(SQLSpecQueueBackend, "_complete_task_without_returning", spy_complete)
    monkeypatch.setattr(SQLSpecQueueBackend, "_fail_task_without_returning", spy_fail)

    completed = await duckdb_backend.enqueue("tasks.legacy.complete")
    claimed = await duckdb_backend.claim_task(completed.id)
    assert claimed is not None
    done = await duckdb_backend.complete_task(claimed.id, result={"ok": True})
    assert done is not None
    assert done.status == "completed"

    flaky = await duckdb_backend.enqueue("tasks.legacy.fail", max_retries=1)
    claimed_flaky = await duckdb_backend.claim_task(flaky.id)
    assert claimed_flaky is not None
    retried = await duckdb_backend.fail_task(flaky.id, "boom")
    assert retried is not None
    assert retried.status == "pending"

    assert invoked == {"enqueue", "complete", "fail"}


async def test_sqlspec_backend_uses_sqlspec_json_serializer(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    encoded_at = datetime.now(UTC)

    record = await sqlspec_backend.enqueue("tasks.metadata", metadata={"encoded_at": encoded_at})
    stored = await sqlspec_backend.get_task(record.id)

    assert stored is not None
    assert stored.metadata["encoded_at"] == encoded_at.isoformat().replace("+00:00", "Z")


def test_sqlspec_backend_does_not_create_sqlspec_litestar_plugin() -> "None":
    with pytest.raises(TypeError):
        SQLSpecQueueBackend(register_plugin=True)  # type: ignore[call-arg]


async def test_sqlspec_backend_can_start_with_packaged_migrations(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    db_path = tmp_path / "migrated.db"

    first_config = sqlite_config_factory(db_path)
    await run_queue_migrations(first_config, migration_mode="versioned")

    first = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=first_config))
    await first.open()
    await first.create_schema()
    await first.close()

    second_config = sqlite_config_factory(db_path)
    await run_queue_migrations(second_config, migration_mode="versioned")

    second = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=second_config))
    await second.open()
    await second.create_schema()
    try:
        record = await second.enqueue("tasks.migrated")
    finally:
        await second.close()

    assert record.task_name == "tasks.migrated"

    discovered = [
        f"ext_{QUEUE_EXTENSION_NAME}_{path.name.split('_', maxsplit=1)[0]}"
        for path in sorted(migration_directory().glob("[0-9]*.py"))
    ]

    with closing(sqlite3.connect(db_path)) as connection:
        versions = [
            row[0]
            for row in connection.execute("SELECT version_num FROM ddl_migrations")
            if str(row[0]).startswith(f"ext_{QUEUE_EXTENSION_NAME}_")
        ]

    assert versions == discovered

    third_config = sqlite_config_factory(db_path)
    await run_queue_migrations(third_config, migration_mode="versioned")

    with closing(sqlite3.connect(db_path)) as connection:
        after_second = [
            row[0]
            for row in connection.execute("SELECT version_num FROM ddl_migrations")
            if str(row[0]).startswith(f"ext_{QUEUE_EXTENSION_NAME}_")
        ]

    assert after_second == discovered


async def test_sqlspec_backend_can_start_with_default_reconcile_migrations(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    db_path = tmp_path / "reconciled.db"
    sqlspec_config = sqlite_config_factory(db_path)
    await run_queue_migrations(sqlspec_config)

    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))
    await backend.open()
    try:
        record = await backend.enqueue("tasks.reconciled")
    finally:
        await backend.close()

    assert record.task_name == "tasks.reconciled"
    with closing(sqlite3.connect(db_path)) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert "queue_task" in tables
        if "ddl_migrations" in tables:
            versions = [
                row[0]
                for row in connection.execute("SELECT version_num FROM ddl_migrations")
                if str(row[0]).startswith(f"ext_{QUEUE_EXTENSION_NAME}_")
            ]
            assert versions == []


async def test_sqlspec_backend_packaged_migrations_publish_extension_preserving_other_migration_options(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory", caplog: "pytest.LogCaptureFixture"
) -> "None":
    db_path = tmp_path / "migrated-config.db"
    sqlspec_config = sqlite_config_factory(db_path)
    original_extension_config = deepcopy(sqlspec_config.extension_config)
    original_migration_config = deepcopy(sqlspec_config.migration_config)
    await run_queue_migrations(sqlspec_config)

    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))

    caplog.set_level(logging.WARNING, logger="sqlspec.migrations.base")
    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.migrated_config")
    finally:
        await backend.close()

    assert record.task_name == "tasks.migrated_config"
    assert not any("Extension litestar_queues not found" in entry.message for entry in caplog.records)
    configured = deepcopy(sqlspec_config.extension_config)
    queue_settings = cast("dict[str, Any]", configured.pop(QUEUE_EXTENSION_NAME))
    assert queue_settings["queue_table_name"] == "queue_task"
    assert configured == original_extension_config
    expected_included = list(original_migration_config.get("include_extensions", []))
    expected_included.append(QUEUE_EXTENSION_NAME)
    original_migration_config["include_extensions"] = expected_included
    assert deepcopy(sqlspec_config.migration_config) == original_migration_config


async def test_sqlspec_backend_uses_configured_table_name(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    db_path = tmp_path / "custom-table.db"
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=sqlite_config_factory(db_path), queue_table_name="queue_tasks"
        )
    )

    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.custom_table")
    finally:
        await backend.close()

    assert record.task_name == "tasks.custom_table"
    with closing(sqlite3.connect(db_path)) as connection:
        table_names = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    assert "queue_tasks" in table_names
    assert "queue_task" not in table_names


async def test_sqlspec_backend_uses_structured_extension_config_when_explicit_values_are_absent(
    tmp_path: "Path",
) -> "None":
    db_path = tmp_path / "extension-config.db"
    sqlspec_config = AiosqliteConfig(
        connection_config={"database": str(db_path)},
        extension_config={QUEUE_EXTENSION_NAME: {"queue_table_name": "extension_queue_tasks"}},
    )
    backend = SQLSpecQueueBackend(backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config))

    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.extension_config")
    finally:
        await backend.close()

    assert record.task_name == "tasks.extension_config"
    with closing(sqlite3.connect(db_path)) as connection:
        table_names = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    assert "extension_queue_tasks" in table_names
    assert "queue_task" not in table_names


async def test_sqlspec_backend_explicit_config_values_override_sqlspec_extension_config(tmp_path: "Path") -> "None":
    db_path = tmp_path / "explicit-config.db"
    sqlspec_config = AiosqliteConfig(
        connection_config={"database": str(db_path)},
        extension_config={QUEUE_EXTENSION_NAME: {"queue_table_name": "extension_queue_tasks"}},
    )
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=sqlspec_config, queue_table_name="explicit_queue_tasks")
    )

    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.explicit_config")
    finally:
        await backend.close()

    assert record.task_name == "tasks.explicit_config"
    with closing(sqlite3.connect(db_path)) as connection:
        table_names = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    assert "explicit_queue_tasks" in table_names
    assert "extension_queue_tasks" not in table_names


async def test_queue_service_uses_sqlspec_backend_from_config(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    @task("tasks.lower", retries=1)
    async def lowercase(value: "str") -> "str":
        return value.lower()

    backend_config = SQLSpecBackendConfig(sqlspec_config=sqlite_config_factory(tmp_path / "service.db"))
    await bootstrap_queue_schema(backend_config)
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend=backend_config, execution_backend="local"
    )

    async with QueueService(config) as service:
        result = await service.enqueue(lowercase, "QUEUE")

        pending_status = result.status
        assert pending_status == "pending"

        record = await service.get_queue_backend().claim_next()
        assert record is not None
        await service.execute_record(record)
        await result.refresh()

    completed_status = result.status
    assert completed_status == "completed"
    assert result.result == "queue"


async def _complete_report_task(backend: "BaseQueueBackend") -> "UUID":
    completed = await backend.enqueue("tasks.report")
    claimed = await backend.claim_task(completed.id)
    assert claimed is not None

    await backend.complete_task(claimed.id, result={"ok": True})

    return completed.id


class _InsertOnlyStore:
    bind_datetime_as_naive_utc = False
    bind_datetime_as_text = False

    def insert_task(self, params: "dict[str, object]") -> "str":
        del params
        return "insert into queue_tasks"

    def insert_tasks_template(self) -> "str":
        return "insert into queue_tasks"

    def bulk_values(self, rows: "list[dict[str, object]]") -> "list[dict[str, object]]":
        return rows

    def serialize_json(self, canonical: "str", value: "object") -> "object":
        del canonical
        return value

    def serialize_id(self, value: "Any") -> "str":
        return str(value)


class _UniqueViolationDriver:
    def __init__(self, error: "Exception | None" = None) -> "None":
        self.rolled_back = False
        self.error = error

    async def begin(self) -> "None":
        return None

    async def commit(self) -> "None":
        return None

    async def rollback(self) -> "None":
        self.rolled_back = True

    async def execute(self, statement: "object", *parameters: "object") -> "None":
        del statement, parameters
        msg = "UNIQUE constraint failed: queue_task.task_key"
        raise self.error or UniqueViolationError(msg)


class _FakeSyncConfig:
    is_async: ClassVar[bool] = False


class _FakeSyncSQLSpec:
    def __init__(self) -> "None":
        self.driver = _FakeSyncDriver()
        self.session = _FakeSyncSession(self.driver)

    def provide_session(self, config: "_FakeSyncConfig") -> "_FakeSyncSession":
        return self.session


class _FakeSyncSession:
    def __init__(self, driver: "_FakeSyncDriver") -> "None":
        self.driver = driver
        self.exit_count = 0

    def __enter__(self) -> "_FakeSyncDriver":
        return self.driver

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        _ = (exc_type, exc, traceback)
        self.exit_count += 1


class _FakeSyncDriver:
    def __init__(self) -> "None":
        self.begin_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.selected: "list[object]" = []

    def begin(self) -> "None":
        self.begin_count += 1

    def commit(self) -> "None":
        self.commit_count += 1

    def select(self, statement: "object") -> "list[object]":
        self.selected.append(statement)
        return []

    def rollback(self) -> "None":
        self.rollback_count += 1


async def test_sqlspec_dispatch_repair_candidates(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_dispatch_repair_candidates

    await assert_dispatch_repair_candidates(sqlspec_backend)


async def test_sqlspec_scheduled_execution_ref(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import (
        assert_scheduled_execution_ref_contenders,
        assert_scheduled_execution_ref_rejects_mismatches,
    )

    await assert_scheduled_execution_ref_contenders(sqlspec_backend)
    await assert_scheduled_execution_ref_rejects_mismatches(sqlspec_backend)


async def test_sqlspec_registry_dispatch_repair(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase", tmp_path: "Path"
) -> "None":
    if not isinstance(queue_backend, SQLSpecQueueBackend):
        pytest.skip("SQLSpec implementation contract")
    from tests.integration.backends._dispatch_repair_asserts import (
        assert_dispatch_repair_candidates,
        assert_scheduled_execution_ref_contenders,
        assert_scheduled_execution_ref_rejects_mismatches,
    )

    await assert_dispatch_repair_candidates(queue_backend)
    if queue_backend_case.name == "adbc-sqlite":
        from sqlspec.adapters.adbc import AdbcConfig

        await assert_scheduled_execution_ref_contenders(queue_backend)

        other = SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=AdbcConfig(
                    connection_config={
                        "driver_name": "adbc_driver_sqlite",
                        "uri": str(tmp_path / "queue-adbc-sqlite.db"),
                    }
                ),
                queue_table_name=queue_backend._queue_table_name,
            )
        )
        await other.open()
        try:
            await assert_scheduled_execution_ref_contenders(queue_backend, other)
        finally:
            await other.close()
    else:
        await assert_scheduled_execution_ref_contenders(queue_backend)
    await assert_scheduled_execution_ref_rejects_mismatches(queue_backend)


async def test_sqlspec_dispatch_repair_progress_survives_reopen(tmp_path: "Path") -> "None":
    path = tmp_path / "repair.db"

    def build() -> "SQLSpecQueueBackend":
        return SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=AiosqliteConfig(connection_config={"database": str(path)})
            )
        )

    first = build()
    await first.open()
    try:
        await first.create_schema()
        one = await first.enqueue("one", execution_backend="cloudtasks")
        two = await first.enqueue("two", execution_backend="cloudtasks")
        selected = await first.list_dispatch_repair_candidates("cloudtasks", limit=1)
        assert selected.records[0].id == one.id
    finally:
        await first.close()
    second = build()
    await second.open()
    try:
        selected = await second.list_dispatch_repair_candidates("cloudtasks", limit=1)
        assert selected.records[0].id == two.id
    finally:
        await second.close()


async def test_sqlspec_dispatch_repair_preserves_newer_marks(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    record = await sqlspec_backend.enqueue("checked", execution_backend="cloudtasks")
    newer = datetime.now(UTC) + timedelta(minutes=1)
    older = newer - timedelta(seconds=1)
    store = sqlspec_backend._get_store()
    async with sqlspec_backend._session() as driver:
        await driver.begin()
        for stamp in (newer, older, newer):
            await driver.execute(
                store.mark_dispatch_checked(
                    task_id=str(record.id),
                    execution_backend="cloudtasks",
                    now=sqlspec_backend._serialize_datetime(stamp),
                )
            )
        await driver.commit()
    page = await sqlspec_backend.list_dispatch_repair_candidates("cloudtasks", limit=1)
    assert page.examined == 1 and page.records[0].dispatch_checked_at == newer


async def test_sqlspec_duckdb_independent_scheduled_execution_ref(tmp_path: "Path") -> "None":
    from sqlspec.adapters.duckdb import DuckDBConfig

    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_contenders

    def build() -> "SQLSpecQueueBackend":
        return SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=DuckDBConfig(connection_config={"database": str(tmp_path / "competing.duckdb")})
            )
        )

    first, second = build(), build()
    await first.open()
    await second.open()
    try:
        await first.create_schema()
        await assert_scheduled_execution_ref_contenders(first, second)
    finally:
        await second.close()
        await first.close()


@pytest.mark.parametrize("commit_contender", [True, False], ids=["commit", "rollback"])
@pytest.mark.parametrize("clear_cause", [True, False], ids=["mapped", "chained"])
async def test_sqlspec_duckdb_scheduled_execution_ref_open_contender(
    duckdb_backend: "SQLSpecQueueBackend",
    tmp_path: "Path",
    monkeypatch: "pytest.MonkeyPatch",
    commit_contender: "bool",
    clear_cause: "bool",
) -> "None":
    """Verify contender handling when competing write is uncommitted or native cause is cleared."""
    from sqlspec.adapters.duckdb import DuckDBConfig
    from sqlspec.exceptions import SQLSpecError

    if clear_cause:
        reserve_once = SQLSpecQueueBackend._reserve_scheduled_execution_ref_once

        async def without_native_cause(
            self: "SQLSpecQueueBackend", *args: "Any", **kwargs: "Any"
        ) -> "QueuedTaskRecord | None":
            try:
                return await reserve_once(self, *args, **kwargs)
            except SQLSpecError as exc:
                raise exc from None

        monkeypatch.setattr(SQLSpecQueueBackend, "_reserve_scheduled_execution_ref_once", without_native_cause)

    second = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=DuckDBConfig(connection_config={"database": str(tmp_path / "queue.duckdb")})
        )
    )
    await second.open()
    try:
        record = await duckdb_backend.enqueue("held-reservation", execution_backend="cloudtasks")
        async with duckdb_backend._session() as driver:
            await driver.begin()
            await driver.execute(
                duckdb_backend._get_store().reserve_scheduled_execution_ref(
                    task_id=str(record.id),
                    execution_backend="cloudtasks",
                    execution_ref="contender",
                    expected_retry_count=0,
                    expected_execution_ref=None,
                    now=datetime.now(UTC),
                )
            )
            assert (
                await second.reserve_scheduled_execution_ref(
                    record.id, "cloudtasks", "loser", expected_retry_count=0, expected_execution_ref=None
                )
                is None
            )
            if commit_contender:
                await driver.commit()
            else:
                await driver.rollback()

        stored = await second.get_task(record.id)
        assert stored is not None
        assert stored.execution_ref == ("contender" if commit_contender else None)
        replacement = await second.reserve_scheduled_execution_ref(
            record.id, "cloudtasks", "replacement", expected_retry_count=0, expected_execution_ref=stored.execution_ref
        )
        assert replacement is not None
        assert replacement.execution_ref == "replacement"
    finally:
        await second.close()


@pytest.mark.parametrize("failure_kind", ["native", "mapped", "untyped"])
async def test_sqlspec_duckdb_dispatch_nonconflict_is_not_retried(
    duckdb_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch", failure_kind: "str"
) -> "None":
    from duckdb import TransactionException
    from sqlspec.exceptions import SQLSpecError

    calls = 0
    error = (
        RuntimeError("DuckDB database error: TransactionContext Error: Conflict on update!")
        if failure_kind == "untyped"
        else SQLSpecError("transaction failed")
    )
    if failure_kind == "native":
        error.__cause__ = TransactionException("cannot start a transaction within a transaction")

    async def broken_transaction(*args: "Any", **kwargs: "Any") -> "None":
        nonlocal calls
        calls += 1
        raise error

    monkeypatch.setattr(SQLSpecQueueBackend, "_reserve_scheduled_execution_ref_once", broken_transaction)
    with pytest.raises(type(error)) as caught:
        await duckdb_backend.reserve_scheduled_execution_ref(
            uuid4(), "cloudtasks", "new", expected_retry_count=0, expected_execution_ref=None
        )
    assert caught.value is error
    assert calls == 1


async def test_sqlspec_registry_dispatch_mark_preserves_fractional_newer_time(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if queue_backend_case.name != "oracle-oracledb":
        pytest.skip("Oracle timestamp binding regression")
    assert isinstance(queue_backend, SQLSpecQueueBackend)
    record = await queue_backend.enqueue("fractional-check", execution_backend="cloudtasks")
    newer = (datetime.now(UTC) + timedelta(minutes=1)).replace(microsecond=654321)
    older = newer.replace(microsecond=123456)
    store = queue_backend._get_store()
    async with queue_backend._session() as driver:
        await driver.begin()
        for stamp in (newer, older, newer):
            await driver.execute(
                store.mark_dispatch_checked(task_id=str(record.id), execution_backend="cloudtasks", now=stamp)
            )
        await driver.commit()
    persisted = await queue_backend.get_task(record.id)
    assert persisted is not None
    assert persisted.dispatch_checked_at == newer


@asynccontextmanager
async def _asyncpg_config(postgres_service: "PostgresService") -> "AsyncIterator[Any]":
    """Yield an asyncpg SQLSpec config bound to the integration PostgreSQL service.

    Yields:
        The config, with its pool closed on exit.
    """
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    config = AsyncpgConfig(
        connection_config={
            "host": postgres_service.host,
            "port": postgres_service.port,
            "user": postgres_service.user,
            "password": postgres_service.password,
            "database": postgres_service.database,
        }
    )
    try:
        yield config
    finally:
        await config.close_pool()


async def test_sqlspec_postgres_events_queue_missing_table_raises_configuration_error(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """A durable wakeup transport whose events queue table is absent must say so."""
    pytest.importorskip("asyncpg")
    queue_table = table_name_for_test("lq_evqmiss", "asyncpg", request.node.nodeid)
    events_table = table_name_for_test("lq_evqmissev", "asyncpg", request.node.nodeid)

    async with _asyncpg_config(postgres_service) as owner_config:
        owner = SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=owner_config, queue_table_name=queue_table, worker_wakeups=None
            )
        )
        await owner.open()
        await owner.create_schema()
        await owner.close()

    async with _asyncpg_config(postgres_service) as config:
        backend = SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=config,
                queue_table_name=queue_table,
                manage_schema=False,
                worker_wakeups=SQLSpecWorkerWakeupConfig(queue_table_name=events_table),
            )
        )
        await backend.open()
        try:
            assert backend._wakeup_backend == "notify_queue"
            with pytest.raises(QueueConfigurationError) as caught:
                await backend.enqueue("tasks.events_queue_missing.probe")
        finally:
            await backend.close()

    message = str(caught.value)
    assert events_table in message
    assert "notify_queue" in message
    assert "migration" in message
    assert "worker_wakeups=None" in message


async def test_sqlspec_postgres_events_queue_missing_check_reads_catalog_once_when_present(
    postgres_service: "PostgresService", request: "FixtureRequest", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """A provisioned events queue table is verified once and never blocks enqueue."""
    pytest.importorskip("asyncpg")
    queue_table = table_name_for_test("lq_evqok", "asyncpg", request.node.nodeid)
    events_table = table_name_for_test("lq_evqokev", "asyncpg", request.node.nodeid)

    async with _asyncpg_config(postgres_service) as config:
        backend = SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=config,
                queue_table_name=queue_table,
                worker_wakeups=SQLSpecWorkerWakeupConfig(queue_table_name=events_table),
            )
        )
        await backend.open()
        await backend.create_schema()
        calls = _count_events_queue_catalog_reads(monkeypatch)
        try:
            first = await backend.enqueue("tasks.events_queue_missing.present.first")
            second = await backend.enqueue("tasks.events_queue_missing.present.second")
        finally:
            await backend.close()

    assert first.status == "pending"
    assert second.status == "pending"
    assert calls == [1]


async def test_sqlspec_postgres_events_queue_missing_check_skipped_without_wakeups(
    postgres_service: "PostgresService", request: "FixtureRequest", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """A backend that needs no events queue table must never read the catalog."""
    pytest.importorskip("asyncpg")
    queue_table = table_name_for_test("lq_evqoff", "asyncpg", request.node.nodeid)

    async with _asyncpg_config(postgres_service) as config:
        backend = SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=config, queue_table_name=queue_table, worker_wakeups=None
            )
        )
        await backend.open()
        await backend.create_schema()
        calls = _count_events_queue_catalog_reads(monkeypatch)
        try:
            await backend.enqueue("tasks.events_queue_missing.disabled")
            assert await backend.wait_for_wakeups(timeout=0.01) is False
        finally:
            await backend.close()

    assert calls == [0]


def _count_events_queue_catalog_reads(monkeypatch: "pytest.MonkeyPatch") -> "list[int]":
    """Patch the data-dictionary read used by the events queue check with a counter.

    Returns:
        A single-element list holding the number of catalog reads performed.
    """
    from litestar_queues.backends.sqlspec import backend as sqlspec_backend_module

    counter = [0]
    original = sqlspec_backend_module._events_queue_table_names

    async def counting_read(driver: "Any", schema: "str | None") -> "set[str]":
        counter[0] += 1
        return await original(driver, schema)

    monkeypatch.setattr(sqlspec_backend_module, "_events_queue_table_names", counting_read)
    return counter


@pytest.mark.parametrize("autocommit", [False, True])
async def test_pymssql_native_commit_rollback_after_write_error(
    request: "FixtureRequest", autocommit: "bool"
) -> "None":
    from sqlspec import SQLSpec
    from sqlspec.adapters.pymssql import PymssqlConfig
    from sqlspec.exceptions import UniqueViolationError

    svc = request.getfixturevalue("mssql_service")
    config = PymssqlConfig(
        connection_config={
            "host": svc.host,
            "port": svc.port,
            "user": svc.user,
            "password": svc.password,
            "database": svc.database,
            "autocommit": autocommit,
        }
    )
    manager = SQLSpec()
    manager.add_config(config)
    table = "queue_native_tx_" + uuid4().hex
    try:
        with manager.provide_session(config) as driver:
            driver.execute_script(f"CREATE TABLE [{table}] (id INT PRIMARY KEY)")
            driver.commit()
        with manager.provide_session(config) as driver:
            driver.begin()
            driver.execute(f"INSERT INTO [{table}] (id) VALUES (1)")
            driver.commit()
            if autocommit:
                assert driver.select_value("SELECT @@TRANCOUNT") == 0
        with manager.provide_session(config) as driver:
            assert driver.select_value(f"SELECT COUNT(*) FROM [{table}] WHERE id=1") == 1
            driver.rollback()
            driver.begin()
            driver.execute(f"INSERT INTO [{table}] (id) VALUES (2)")
            driver.rollback()
            if autocommit:
                assert driver.select_value("SELECT @@TRANCOUNT") == 0
        with manager.provide_session(config) as driver:
            driver.rollback()
            driver.begin()
            driver.execute(f"INSERT INTO [{table}] (id) VALUES (3)")
            with pytest.raises(UniqueViolationError):
                driver.execute(f"INSERT INTO [{table}] (id) VALUES (1)")
            driver.rollback()
            if autocommit:
                assert driver.select_value("SELECT @@TRANCOUNT") == 0
        with manager.provide_session(config) as driver:
            assert driver.select_value(f"SELECT COUNT(*) FROM [{table}] WHERE id=3") == 0
            driver.rollback()
            driver.begin()
            driver.execute(f"INSERT INTO [{table}] (id) VALUES (4)")
            driver.commit()
        with manager.provide_session(config) as driver:
            assert driver.select_value(f"SELECT COUNT(*) FROM [{table}]") == 2
            driver.rollback()
    finally:
        with manager.provide_session(config) as driver:
            driver.execute_script(f"DROP TABLE IF EXISTS [{table}]")
            driver.commit()
        await manager.close_all_pools()


@pytest.mark.parametrize(("limit", "offset"), ((5, 0), (10, 5)))
@pytest.mark.parametrize(
    ("adapter_name", "dialect", "config_type_name"),
    (
        ("aiosqlite", "sqlite", "AiosqliteConfig"),
        ("duckdb", "duckdb", "DuckDBConfig"),
        ("asyncpg", "postgres", "AsyncpgConfig"),
        ("asyncmy", "mysql", "AsyncmyConfig"),
        ("oracledb", "oracle", "OracleSyncConfig"),
        ("pymssql", "tsql", "PymssqlConfig"),
        ("spanner", "spanner", "SpannerConfig"),
    ),
)
def test_sqlspec_store_list_tasks_and_count_tasks_compile_across_dialects(
    adapter_name: "str", dialect: "str", config_type_name: "str", limit: "int", offset: "int"
) -> "None":
    """Store list_tasks and count_tasks compile valid dialect pagination and empty-status SQL."""
    store = create_queue_store(
        _fake_adapter_config(adapter_name, dialect=dialect, config_type_name=config_type_name), table_name="queue_task"
    )

    built = store.list_tasks(
        statuses=("pending", "failed"), queue="critical", task_name="tasks.sync", key="k1", limit=limit, offset=offset
    ).build(dialect=dialect)
    empty_list = store.list_tasks(statuses=(), limit=limit, offset=offset).build(dialect=dialect)
    empty_count = store.count_tasks(statuses=()).build(dialect=dialect)
    upper_sql = built.sql.upper()
    created_order = {
        "sqlite": '"CREATED_AT" DESC',
        "duckdb": '"CREATED_AT" DESC',
        "postgres": '"CREATED_AT" DESC',
        "mysql": "`CREATED_AT` DESC",
        "spanner": "`CREATED_AT` DESC",
        "tsql": "[CREATED_AT] DESC",
        "oracle": "CREATED_AT DESC",
    }[dialect]
    id_order = {
        "sqlite": '"ID" DESC',
        "duckdb": '"ID" DESC',
        "postgres": '"ID" DESC',
        "mysql": "`ID` DESC",
        "spanner": "`ID` DESC",
        "tsql": "[ID] DESC",
        "oracle": "ID DESC",
    }[dialect]

    assert "ORDER BY" in upper_sql
    assert created_order in upper_sql
    assert id_order in upper_sql
    assert upper_sql.index(created_order) < upper_sql.index(id_order)
    if dialect in {"oracle", "tsql"}:
        assert f"OFFSET {offset} ROWS" in upper_sql
        assert f"FETCH FIRST {limit} ROWS ONLY" in upper_sql
    else:
        assert f"LIMIT {limit}" in upper_sql
        assert f"OFFSET {offset}" in upper_sql
    assert "LIMIT 0" not in upper_sql
    assert "FETCH FIRST 0" not in upper_sql
    assert "WHERE FALSE" not in empty_list.sql.upper()
    assert "IN ()" not in empty_list.sql.upper()
    assert "IS NULL" in empty_list.sql.upper()
    assert "WHERE FALSE" not in empty_count.sql.upper()
    assert "IN ()" not in empty_count.sql.upper()
    assert "IS NULL" in empty_count.sql.upper()


@pytest.mark.parametrize("suffix", ("list", "created", "heartbeat", "pending"))
@pytest.mark.parametrize(
    ("table_name", "expected_table_sql"), (("queue_task", "[queue_task]"), ("app.queue_task", "[app].[queue_task]"))
)
def test_sqlspec_arrow_odbc_drop_statements_and_companion_indexes(
    table_name: "str", expected_table_sql: "str", suffix: "str"
) -> "None":
    """ArrowOdbcQueueStore creates and drops created/list indexes with T-SQL ON <table> syntax."""
    store = create_queue_store(
        _fake_adapter_config("arrow_odbc", dialect="tsql", config_type_name="ArrowOdbcConfig"), table_name=table_name
    )

    companion = dict(store.companion_indexes())
    created_sql = "\n".join(store.create_statements())
    drops = store.drop_statements()

    assert isinstance(store, ArrowOdbcQueueStore)
    assert store._index_name("created") in companion
    assert store._index_name("list") in companion
    assert store._index_name("created") in created_sql
    assert store._index_name("list") in created_sql
    assert f"DROP INDEX IF EXISTS [{store._index_name(suffix)}] ON {expected_table_sql}" in drops

    unmanaged = create_queue_store(
        _fake_adapter_config("arrow_odbc", dialect="tsql", config_type_name="ArrowOdbcConfig"),
        table_name=table_name,
        manage_schema=False,
    )
    assert unmanaged.companion_indexes() == ()
    assert unmanaged.create_statements() == []
    assert unmanaged.drop_statements() == []


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "config_type_name"),
    (
        ("sqlite", "sqlite", "SqliteConfig"),
        ("aiosqlite", "sqlite", "AiosqliteConfig"),
        ("duckdb", "duckdb", "DuckDBConfig"),
    ),
)
def test_sqlspec_base_store_companion_indexes_and_drop_statements_omit_on_table(
    adapter_name: "str", dialect: "str", config_type_name: "str"
) -> "None":
    """SQLite and DuckDB inherit created/list companion indexes and drop without ON <table>."""
    store = create_queue_store(
        _fake_adapter_config(adapter_name, dialect=dialect, config_type_name=config_type_name), table_name="queue_task"
    )

    companion = dict(store.companion_indexes())
    drops = store.drop_statements()

    assert "ix_queue_task_created" in companion
    assert "ix_queue_task_list" in companion
    assert 'DROP INDEX IF EXISTS "ix_queue_task_list"' in drops
    assert 'DROP INDEX IF EXISTS "ix_queue_task_created"' in drops
    assert 'DROP INDEX IF EXISTS "ix_queue_task_heartbeat"' in drops
    assert 'DROP INDEX IF EXISTS "ix_queue_task_pending"' in drops
    assert all(" ON " not in statement for statement in drops if statement.startswith("DROP INDEX"))


async def test_sqlspec_backend_list_tasks_empty_status_short_circuits_without_session() -> "None":
    """Empty status sequences return an empty page without opening a database session."""
    backend = SQLSpecQueueBackend()

    default_page = await backend.list_tasks(status=())
    paged = await backend.list_tasks(status=[], limit=10, offset=5)

    assert default_page == TaskListPage(items=[], limit=50, offset=0, total=0)
    assert default_page.has_more is False
    assert paged == TaskListPage(items=[], limit=10, offset=5, total=0)
    assert paged.has_more is False


@pytest.mark.parametrize(
    "kwargs",
    (
        {"limit": 0},
        {"limit": -1},
        {"limit": True},
        {"offset": -1},
        {"offset": False},
        {"status": "bogus"},
        {"status": b"pending"},
    ),
)
async def test_sqlspec_backend_list_tasks_rejects_invalid_query_before_session(kwargs: "dict[str, Any]") -> "None":
    """Invalid list_tasks parameters raise QueueConfigurationError without opening a session."""
    backend = SQLSpecQueueBackend()

    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(**kwargs)


async def _assert_list_tasks_single_session_skip(
    backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    await backend.enqueue("tasks.list.one", queue="alpha")
    await backend.enqueue("tasks.list.two", queue="alpha")

    original_session = SQLSpecQueueBackend._session
    original_select_rows = SQLSpecQueueBackend._select_rows
    counts = {"sessions": 0, "selects": 0}

    def counting_session(self: "SQLSpecQueueBackend", *args: "Any", **kwargs: "Any") -> "Any":
        counts["sessions"] += 1
        return original_session(self, *args, **kwargs)

    async def counting_select_rows(
        self: "SQLSpecQueueBackend", driver: "Any", statement: "Any", *parameters: "Any", **kwargs: "Any"
    ) -> "list[dict[str, Any]]":
        counts["selects"] += 1
        return await original_select_rows(self, driver, statement, *parameters, **kwargs)

    monkeypatch.setattr(SQLSpecQueueBackend, "_session", counting_session)
    monkeypatch.setattr(SQLSpecQueueBackend, "_select_rows", counting_select_rows)

    past_end = await backend.list_tasks(limit=5, offset=10)
    assert past_end == TaskListPage(items=[], limit=5, offset=10, total=2)
    assert counts == {"sessions": 1, "selects": 1}

    counts["sessions"] = 0
    counts["selects"] = 0
    zero_total = await backend.list_tasks(queue="missing")
    assert zero_total == TaskListPage(items=[], limit=50, offset=0, total=0)
    assert counts == {"sessions": 1, "selects": 1}

    counts["sessions"] = 0
    counts["selects"] = 0
    first_page = await backend.list_tasks(limit=1, offset=0)
    assert first_page.total == 2
    assert len(first_page.items) == 1
    assert first_page.has_more is True
    assert counts == {"sessions": 1, "selects": 2}


async def test_sqlspec_backend_list_tasks_runs_single_session_and_skips_empty_page(
    sqlspec_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Count and page queries share one session, skipping row fetch when total == 0 or offset >= total."""
    await _assert_list_tasks_single_session_skip(sqlspec_backend, monkeypatch)


async def test_sqlspec_duckdb_list_tasks_runs_single_session_and_skips_empty_page(
    duckdb_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """DuckDB count and page queries share one session and skip row fetch on empty pages."""
    await _assert_list_tasks_single_session_skip(duckdb_backend, monkeypatch)


async def test_sqlspec_get_tasks_preserves_order_and_chunks_in_one_session(
    sqlspec_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """get_tasks uses chunked IN queries in one session and preserves input ordering."""
    assert await sqlspec_backend.get_tasks([]) == []
    first = await sqlspec_backend.enqueue("tasks.bulk.get.first")
    second = await sqlspec_backend.enqueue("tasks.bulk.get.second")
    missing = uuid4()
    requested = [second.id, missing, first.id, second.id, *(uuid4() for _ in range(505))]

    original_select_rows = SQLSpecQueueBackend._select_rows
    original_session = SQLSpecQueueBackend._session
    select_calls = 0
    session_calls = 0

    async def counting_select_rows(
        self: "SQLSpecQueueBackend", driver: "Any", statement: "Any", *parameters: "Any", **kwargs: "Any"
    ) -> "list[dict[str, Any]]":
        nonlocal select_calls
        select_calls += 1
        return await original_select_rows(self, driver, statement, *parameters, **kwargs)

    @asynccontextmanager
    async def counting_session(self: "SQLSpecQueueBackend") -> "AsyncIterator[Any]":
        nonlocal session_calls
        session_calls += 1
        async with original_session(self) as driver:
            yield driver

    monkeypatch.setattr(SQLSpecQueueBackend, "_select_rows", counting_select_rows)
    monkeypatch.setattr(SQLSpecQueueBackend, "_session", counting_session)

    found = await sqlspec_backend.get_tasks(requested)
    assert [record.id for record in found] == [second.id, first.id, second.id]
    assert select_calls == 2
    assert session_calls == 1


async def test_sqlspec_null_heartbeats_fences_in_sql_without_selects(
    sqlspec_backend: "SQLSpecQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """null_heartbeats updates matching retry counts directly in SQL without per-row SELECTs."""
    first = await sqlspec_backend.enqueue("tasks.hb.fence.first")
    second = await sqlspec_backend.enqueue("tasks.hb.fence.second", max_retries=1)
    claimed_first = await sqlspec_backend.claim_task(first.id)
    claimed_second = await sqlspec_backend.claim_task(second.id)
    assert claimed_first is not None and claimed_second is not None
    await sqlspec_backend.fail_task(second.id, "retry once")
    reclaimed_second = await sqlspec_backend.claim_task(second.id)
    assert reclaimed_second is not None and reclaimed_second.retry_count == 1

    async def fail_select(*_args: "Any", **_kwargs: "Any") -> "Any":
        msg = "null_heartbeats must not issue SELECT queries"
        raise AssertionError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(SQLSpecQueueBackend, "_select_task", fail_select)
        await sqlspec_backend.null_heartbeats([claimed_first.id, reclaimed_second.id], expected_retry_count=0)
    stored_first = await sqlspec_backend.get_task(first.id)
    stored_second = await sqlspec_backend.get_task(second.id)
    assert stored_first is not None and stored_first.heartbeat_at is None
    assert stored_second is not None and stored_second.heartbeat_at is not None


async def test_sqlspec_claim_task_with_expired_respects_fences(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    """claim_task_with_expired does not expire an overdue task when caller fences do not match."""
    overdue = datetime.now(UTC) - timedelta(seconds=5)
    record = await sqlspec_backend.enqueue("tasks.expire.fenced", expires_at=overdue)

    assert await sqlspec_backend.claim_task_with_expired(record.id, expected_retry_count=9) == (None, None)
    assert await sqlspec_backend.claim_task_with_expired(record.id, expected_execution_ref="other-ref") == (None, None)
    stored = await sqlspec_backend.get_task(record.id)
    assert stored is not None and stored.status == "pending"

    claimed, expired = await sqlspec_backend.claim_task_with_expired(record.id, expected_retry_count=0)
    assert claimed is None
    assert expired is not None and expired.id == record.id and expired.status == "expired"


async def test_sqlspec_select_one_row_closes_stream_after_first_row() -> "None":
    """_select_one_row stops after the first row and closes the driver stream."""
    closed = False
    yielded = 0

    class CountingStream:
        def __aiter__(self) -> "CountingStream":
            return self

        async def __anext__(self) -> "dict[str, int]":
            nonlocal yielded
            yielded += 1
            if yielded > 5:
                raise StopAsyncIteration
            return {"id": yielded}

        async def aclose(self) -> "None":
            nonlocal closed
            closed = True

    class StreamDriver:
        def select_stream(self, *_args: "Any", **_kwargs: "Any") -> "CountingStream":
            return CountingStream()

    backend = SQLSpecQueueBackend()
    row = await backend._select_one_row(cast("Any", StreamDriver()), "SELECT 1", chunk_size=1)
    assert row == {"id": 1}
    assert yielded == 1
    assert closed is True


async def test_sqlspec_open_skips_closing_preexisting_pool(tmp_path: "Path") -> "None":
    """Pre-opened main and heartbeat pools passed into SQLSpecQueueBackend are not closed by backend.close()."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "preopened.db")})
    hb_config = AiosqliteConfig(connection_config={"database": str(tmp_path / "preopened-hb.db")})
    pool = await config.provide_pool()
    hb_pool = await hb_config.provide_pool()
    config.connection_instance = pool
    hb_config.connection_instance = hb_pool
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=config, heartbeat_pool_config=hb_config, worker_wakeups=None)
    )
    await backend.open()
    await backend.create_schema()
    await backend.close()
    assert config.connection_instance is pool
    assert hb_config.connection_instance is hb_pool
    await config.close_pool()
    await hb_config.close_pool()


async def test_sqlspec_transaction_rolls_back_when_commit_fails() -> "None":
    """_transaction rolls back when commit raises an error or cancellation."""
    events: list[str] = []

    class FailingCommitDriver:
        async def begin(self) -> "None":
            events.append("begin")

        async def commit(self) -> "None":
            events.append("commit")
            msg = "commit boom"
            raise RuntimeError(msg)

        async def rollback(self) -> "None":
            events.append("rollback")

    with pytest.raises(RuntimeError, match="commit boom"):
        async with _transaction(cast("Any", FailingCommitDriver())):
            events.append("body")

    assert events == ["begin", "body", "commit", "rollback"]


async def test_sqlspec_backend_forwards_native_uuid_id_and_store_class(tmp_path: "Path") -> "None":
    """SQLSpecQueueBackend forwards native_uuid_id and queue_store_class to create_queue_store."""

    class CustomAiosqliteStore(AiosqliteQueueStore):
        __slots__ = ()

    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "custom-store.db")})
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=config, native_uuid_id=True, queue_store_class=CustomAiosqliteStore, worker_wakeups=None
        )
    )
    store = backend._get_store()
    assert type(store) is CustomAiosqliteStore
    assert store._native_uuid_id is True


async def test_sqlspec_postgres_native_uuid_id_round_trip(
    postgres_service: "PostgresService", request: "FixtureRequest"
) -> "None":
    """native_uuid_id=True creates a PostgreSQL uuid column and supports core task operations."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    table_name = table_name_for_test("lq_native_uuid", "asyncpg", request.node.nodeid)
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AsyncpgConfig(
                connection_config={
                    "host": postgres_service.host,
                    "port": postgres_service.port,
                    "user": postgres_service.user,
                    "password": postgres_service.password,
                    "database": postgres_service.database,
                }
            ),
            queue_table_name=table_name,
            native_uuid_id=True,
            worker_wakeups=None,
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        async with backend._session() as driver:
            col = await driver.select_one_or_none(
                "SELECT data_type FROM information_schema.columns WHERE table_name = :table_name AND column_name = 'id'",
                {"table_name": table_name.lower()},
            )
        assert col is not None
        assert col["data_type"] == "uuid"

        first = await backend.enqueue("tasks.uuid.one", metadata={"keep": 1})
        batch = await backend.enqueue_many([
            TaskRequest(task_name="tasks.uuid.two", max_retries=0),
            TaskRequest(task_name="tasks.uuid.three"),
        ])
        assert len(batch) == 2
        fetched = await backend.get_tasks([batch[1].id, first.id])
        assert [item.id for item in fetched] == [batch[1].id, first.id]

        claimed_first = await backend.claim_task(first.id)
        claimed_second = await backend.claim_task(batch[0].id)
        assert claimed_first is not None
        assert claimed_second is not None

        touched = await backend.touch_heartbeats([
            HeartbeatTouch(
                task_id=claimed_first.id,
                expected_retry_count=claimed_first.retry_count,
                metadata_patch={"step": "done"},
            ),
            HeartbeatTouch(task_id=claimed_second.id, expected_retry_count=claimed_second.retry_count),
        ])
        assert touched.touched_task_ids == {first.id, batch[0].id}
        await backend.null_heartbeats([first.id])

        completed = await backend.complete_task(
            first.id, result={"ok": True}, expected_retry_count=claimed_first.retry_count
        )
        assert completed is not None
        assert completed.status == "completed"
        assert completed.metadata == {"keep": 1, "step": "done"}

        failed = await backend.fail_task(batch[0].id, "boom", expected_retry_count=claimed_second.retry_count)
        assert failed is not None
        assert failed.status == "failed"

        assert await backend.cancel_tasks(task_name="tasks.uuid.three") == 1
        cancelled = await backend.get_task(batch[1].id)
        assert cancelled is not None
        assert cancelled.status == "cancelled"
    finally:
        await backend.close()


async def _run_heartbeat_touches(
    backend: "SQLSpecQueueBackend", heartbeater: "Any", touches: "list[HeartbeatTouch]"
) -> "Any":
    if heartbeater is not None:
        return await asyncio.wait_for(asyncio.to_thread(heartbeater.touch_heartbeats, touches), timeout=2.0)
    return await asyncio.wait_for(backend.touch_heartbeats(touches), timeout=2.0)


def _build_heartbeat_pool_config(
    mode: "str", postgres_service: "PostgresService", connection_config: "dict[str, Any]"
) -> "Any":
    if mode == "threaded-async":
        from sqlspec.adapters.asyncpg import AsyncpgConfig

        return AsyncpgConfig(connection_config=dict(connection_config))
    if mode == "threaded-sync":
        pytest.importorskip("psycopg")
        from sqlspec.adapters.psycopg import PsycopgSyncConfig

        psycopg_dsn = (
            f"postgresql://{postgres_service.user}:{postgres_service.password}"
            f"@{postgres_service.host}:{postgres_service.port}/{postgres_service.database}"
        )
        return PsycopgSyncConfig(connection_config={"conninfo": psycopg_dsn})
    return None


@pytest.mark.parametrize(
    ("mode", "native_uuid_id", "column_map"),
    [
        pytest.param("async", False, None, id="async-default"),
        pytest.param(
            "async", True, {"id": "job_id", "status": "job_status", "retry_count": "attempts"}, id="async-uuid-mapped"
        ),
        pytest.param("threaded-async", False, None, id="threaded-async"),
        pytest.param("threaded-sync", False, None, id="threaded-sync"),
    ],
)
async def test_sqlspec_postgres_touch_heartbeats_skips_locked_rows_without_false_misses(
    postgres_service: "PostgresService",
    request: "FixtureRequest",
    mode: "str",
    native_uuid_id: "bool",
    column_map: "dict[str, str] | None",
) -> "None":
    """PostgreSQL bulk heartbeat updates skip FOR SHARE locked rows without reporting false misses."""
    asyncpg = pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    table_name = table_name_for_test("lq_hb_skip_locked", "asyncpg", request.node.nodeid)
    connection_config: "dict[str, Any]" = {
        "host": postgres_service.host,
        "port": postgres_service.port,
        "user": postgres_service.user,
        "password": postgres_service.password,
        "database": postgres_service.database,
    }
    heartbeat_pool_config = _build_heartbeat_pool_config(mode, postgres_service, connection_config)
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AsyncpgConfig(connection_config=connection_config),
            heartbeat_pool_config=heartbeat_pool_config,
            queue_table_name=table_name,
            native_uuid_id=native_uuid_id,
            column_map=column_map or {},
            worker_wakeups=None,
        )
    )
    await backend.open()
    await backend.create_schema()
    locker = await asyncpg.connect(**connection_config)
    heartbeater = backend.open_threaded_heartbeater() if heartbeat_pool_config is not None else None
    try:
        locked_claim = await backend.claim_task((await backend.enqueue("tasks.hb.locked")).id)
        unlocked_claim = await backend.claim_task((await backend.enqueue("tasks.hb.unlocked")).id)
        superseded_claim = await backend.claim_task((await backend.enqueue("tasks.hb.superseded")).id)
        missing_id = uuid4()
        assert locked_claim is not None and unlocked_claim is not None and superseded_claim is not None

        id_col = column_map["id"] if column_map else "id"
        lock_param: "Any" = locked_claim.id if native_uuid_id else str(locked_claim.id)
        tx = locker.transaction()
        await tx.start()
        try:
            await locker.fetchrow(
                f'SELECT "{id_col}" FROM "{table_name.lower()}" WHERE "{id_col}" = $1 FOR SHARE', lock_param
            )
            result = await _run_heartbeat_touches(
                backend,
                heartbeater,
                [
                    HeartbeatTouch(
                        task_id=locked_claim.id,
                        expected_retry_count=locked_claim.retry_count,
                        metadata_patch={"progress_detail": "pending-unlock"},
                    ),
                    HeartbeatTouch(
                        task_id=unlocked_claim.id,
                        expected_retry_count=unlocked_claim.retry_count,
                        metadata_patch={"progress_detail": "sibling-ok"},
                    ),
                    HeartbeatTouch(task_id=superseded_claim.id, expected_retry_count=superseded_claim.retry_count + 1),
                    HeartbeatTouch(task_id=missing_id, expected_retry_count=0),
                ],
            )
        finally:
            await tx.rollback()

        assert result.touched_task_ids == {unlocked_claim.id}
        assert result.missed_task_ids == {superseded_claim.id, missing_id}
        assert locked_claim.id not in result.touched_task_ids | result.missed_task_ids

        unlocked_after = await backend.get_task(unlocked_claim.id)
        locked_before = await backend.get_task(locked_claim.id)
        assert unlocked_after is not None and unlocked_after.metadata.get("progress_detail") == "sibling-ok"
        assert locked_before is not None and locked_before.metadata.get("progress_detail") is None

        after_unlock = await _run_heartbeat_touches(
            backend,
            heartbeater,
            [
                HeartbeatTouch(
                    task_id=locked_claim.id,
                    expected_retry_count=locked_claim.retry_count,
                    metadata_patch={"progress_detail": "flushed-after-unlock"},
                )
            ],
        )
        assert after_unlock.touched_task_ids == {locked_claim.id}
        assert after_unlock.missed_task_ids == set()
        locked_after = await backend.get_task(locked_claim.id)
        assert locked_after is not None and locked_after.metadata.get("progress_detail") == "flushed-after-unlock"
    finally:
        if heartbeater is not None:
            await asyncio.to_thread(heartbeater.close)
        await locker.close()
        await backend.close()
