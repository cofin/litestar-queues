"""Advanced Alchemy queue-backend contract suite.

Smoke tests (registration + import isolation + schema bootstrap config) stay
unparametrized. The 6 behavior tests consume the ``advanced_alchemy_backend``
fixture parametrized over ``AA_ENGINES`` (aiosqlite + Postgres + MySQL +
Oracle async configs) by the subdir conftest.
"""

import asyncio
import sys
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from subprocess import run
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import MetaData, event, select
from sqlalchemy.dialects import mysql, oracle, postgresql, sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateIndex

pytest.importorskip("advanced_alchemy")
pytest.importorskip("aiosqlite")
pytest.importorskip("sqlalchemy")

from advanced_alchemy.base import UUIDAuditBase
from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig
from advanced_alchemy.operations import MergeStatement

from litestar_queues import HeartbeatTouch, QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends import get_queue_backend_class, list_queue_backends
from litestar_queues.backends.advanced_alchemy import QueueTaskModelMixin, SQLAlchemyBackend, SQLAlchemyBackendConfig
from litestar_queues.backends.advanced_alchemy import service as advanced_alchemy_service_module
from litestar_queues.backends.advanced_alchemy.models import QueueMaintenanceModel
from litestar_queues.backends.advanced_alchemy.service import QueueTaskService, _serialize_json
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import QueuedTaskRecord, TaskListPage, TaskRequest
from litestar_queues.task import clear_task_registry
from tests.integration._expiry_contract import (
    assert_claim_many_reports_owned_expirations,
    assert_expire_overdue_transitions_and_reports,
    assert_expired_claim_is_fenced,
    assert_expiry_fences_retry_requeue,
    assert_external_dispatch_reservation_is_fenced,
    assert_finalized_dispatch_claims_after_queue_deadline,
    assert_future_deadline_is_claimable,
)
from tests.integration.backends.advanced_alchemy._aa_schema import create_tables

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from sqlalchemy import Table

    from tests.integration._backends import PostgresService

pytestmark = pytest.mark.anyio

_PG_NOTIFY_DRIVERS = (
    pytest.param(("postgresql+asyncpg", "asyncpg"), id="asyncpg"),
    pytest.param(("postgresql+psycopg", "psycopg"), id="psycopg"),
)


async def test_advanced_alchemy_external_attempt_operations_require_retry_and_reference_fences(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    record = await advanced_alchemy_backend.enqueue("tasks.aa.sqs-fences", execution_backend="sqs")
    first_ref = f"sqs:{record.retry_count}:1:{record.id}"
    second_ref = f"sqs:{record.retry_count}:2:{record.id}"

    assert (
        await advanced_alchemy_backend.reserve_external_dispatch(
            record.id, "sqs", first_ref, expected_retry_count=record.retry_count + 1
        )
        is None
    )
    assert await advanced_alchemy_backend.reserve_external_dispatch(
        record.id, "sqs", first_ref, expected_retry_count=record.retry_count
    )
    assert await advanced_alchemy_backend.claim_task(record.id, expected_execution_ref=second_ref) is None
    assert await advanced_alchemy_backend.clear_execution_ref(record.id, record.retry_count + 1, first_ref) is None
    assert (
        await advanced_alchemy_backend.replace_execution_ref(record.id, record.retry_count, second_ref, first_ref)
        is None
    )
    replaced = await advanced_alchemy_backend.replace_execution_ref(
        record.id, record.retry_count, first_ref, second_ref
    )
    assert replaced is not None and replaced.execution_ref == second_ref
    cleared = await advanced_alchemy_backend.clear_execution_ref(record.id, record.retry_count, second_ref)
    assert cleared is not None and cleared.execution_ref is None


def _pg_notify_config(driver: "str", service: "PostgresService") -> "SQLAlchemyAsyncConfig":
    return SQLAlchemyAsyncConfig(
        connection_string=(
            f"{driver}://{service.user}:{service.password}@{service.host}:{service.port}/{service.database}"
        )
    )


@pytest.fixture(autouse=True)
def clean_task_registry() -> "None":
    clear_task_registry()


class ContractQueueTask(UUIDAuditBase, QueueTaskModelMixin):
    __tablename__ = "aa_contract_queue_task"


async def test_advanced_alchemy_expired_claim_is_fenced(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    await assert_expired_claim_is_fenced(advanced_alchemy_backend)


async def test_advanced_alchemy_expire_overdue_transitions_and_reports(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    await assert_expire_overdue_transitions_and_reports(advanced_alchemy_backend)


async def test_advanced_alchemy_claim_many_reports_owned_expirations(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    await assert_claim_many_reports_owned_expirations(advanced_alchemy_backend)


async def test_advanced_alchemy_expiry_fences_retry_requeue(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    await assert_expiry_fences_retry_requeue(advanced_alchemy_backend)


async def test_advanced_alchemy_future_deadline_is_claimable(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    await assert_future_deadline_is_claimable(advanced_alchemy_backend)


async def test_advanced_alchemy_external_dispatch_reservation_is_fenced(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    await assert_external_dispatch_reservation_is_fenced(advanced_alchemy_backend)


async def test_advanced_alchemy_finalized_dispatch_claims_after_queue_deadline(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    await assert_finalized_dispatch_claims_after_queue_deadline(advanced_alchemy_backend)


async def test_advanced_alchemy_concurrent_expiry_sweeps_report_one_owner(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    record = await advanced_alchemy_backend.enqueue(
        "tasks.concurrent_expiry", expires_at=datetime.now(UTC) - timedelta(seconds=1)
    )

    outcomes = await asyncio.gather(
        advanced_alchemy_backend.expire_overdue(limit=1), advanced_alchemy_backend.expire_overdue(limit=1)
    )

    assert [expired.id for batch in outcomes for expired in batch] == [record.id]


async def test_advanced_alchemy_backend_is_registered_without_sqlspec() -> "None":
    assert "advanced-alchemy" in list_queue_backends()
    assert get_queue_backend_class("advanced-alchemy") is SQLAlchemyBackend


def test_top_level_litestar_queues_import_does_not_require_advanced_alchemy() -> "None":
    """Importing ``litestar_queues`` must succeed without advanced_alchemy installed."""
    code = """
import builtins

blocked_prefixes = ("advanced_alchemy", "sqlalchemy")
blocked_package_prefixes = tuple(f"{name}." for name in blocked_prefixes)
original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name in blocked_prefixes or name.startswith(blocked_package_prefixes):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import

import litestar_queues
from litestar_queues import InMemoryQueueBackend, QueueConfig

assert "InMemoryQueueBackend" in litestar_queues.__all__
assert "SQLAlchemyBackend" not in litestar_queues.__all__
assert QueueConfig().queue_backend == "ephemeral"
"""
    result = run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


def test_advanced_alchemy_backend_uses_upstream_schema_lifecycle(tmp_path: "Path") -> "None":
    sqlalchemy_config = _sqlite_config(tmp_path / "configured.db")
    backend_config = SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config, model_class=ContractQueueTask)

    assert backend_config.model_class is ContractQueueTask
    assert sqlalchemy_config.create_all is False
    assert not hasattr(backend_config, "create_schema")


def test_advanced_alchemy_mixin_uses_native_json_column_types() -> "None":
    column_type = ContractQueueTask.args_json.property.columns[0].type

    assert column_type.compile(dialect=_postgresql_dialect()) == "JSONB"
    assert column_type.compile(dialect=_sqlite_dialect()) == "JSON"


def test_advanced_alchemy_claim_statement_uses_skip_locked_for_locking_dialects() -> "None":
    from litestar_queues.backends.advanced_alchemy.service import (
        _build_claim_candidate_statement,
        _build_claim_lock_statement,
        _supports_batch_claim,
        _supports_skip_locked_claim,
    )

    claim_time = datetime.now(UTC)
    postgres_statement = _build_claim_candidate_statement(
        ContractQueueTask,
        queue=None,
        execution_backend=None,
        now=claim_time,
        limit=1,
        skip_locked=_supports_skip_locked_claim("postgresql"),
    )
    sqlite_statement = _build_claim_candidate_statement(
        ContractQueueTask,
        queue=None,
        execution_backend=None,
        now=claim_time,
        limit=1,
        skip_locked=_supports_skip_locked_claim("sqlite"),
    )
    oracle_statement = _build_claim_candidate_statement(
        ContractQueueTask, queue=None, execution_backend=None, now=claim_time, limit=10, skip_locked=False
    )
    oracle_lock_statement = _build_claim_lock_statement(ContractQueueTask, uuid4())

    assert "FOR UPDATE SKIP LOCKED" in str(postgres_statement.compile(dialect=_postgresql_dialect()))
    assert "FOR UPDATE" not in str(sqlite_statement.compile(dialect=_sqlite_dialect()))
    oracle_sql = str(oracle_statement.compile(dialect=_oracle_dialect()))
    oracle_lock_sql = str(oracle_lock_statement.compile(dialect=_oracle_dialect()))
    assert "FOR UPDATE" not in oracle_sql
    assert "FETCH FIRST" in oracle_sql
    assert "FOR UPDATE SKIP LOCKED" in oracle_lock_sql
    assert not _supports_skip_locked_claim("mysql")
    assert not _supports_skip_locked_claim("mariadb")
    assert _supports_batch_claim("postgresql")
    assert not _supports_batch_claim("oracle")
    assert not _supports_batch_claim("mysql")
    assert not _supports_batch_claim("sqlite")


async def test_advanced_alchemy_cas_claim_scans_past_first_failed_batch() -> "None":
    from litestar_queues.backends.advanced_alchemy.service import QueueTaskService

    records = [QueuedTaskRecord(task_name=f"tasks.cas.{index}") for index in range(11)]
    target = records[-1]
    service = _CasClaimService(records, target)

    claimed = await QueueTaskService.claim_next(cast("QueueTaskService", service), queue=None, execution_backend=None)

    assert claimed is target
    assert service.list_limits == [10, 20]


def test_advanced_alchemy_keyed_enqueue_uses_native_upsert_for_supported_dialects() -> "None":
    from litestar_queues.backends.advanced_alchemy.service import (
        _build_keyed_enqueue_upsert,
        _supports_native_keyed_enqueue,
    )

    values = {
        "id": uuid4(),
        "task_name": "tasks.native_upsert",
        "task_key": "native:upsert",
        "task_args": [],
        "task_kwargs": {},
        "metadata": {},
    }

    postgres_statement, postgres_params = _build_keyed_enqueue_upsert(
        ContractQueueTask.__table__, values, dialect_name="postgresql", key_column="task_key"
    )
    mysql_statement, mysql_params = _build_keyed_enqueue_upsert(
        ContractQueueTask.__table__, values, dialect_name="mysql", key_column="task_key"
    )
    oracle_statement, oracle_params = _build_keyed_enqueue_upsert(
        ContractQueueTask.__table__, values, dialect_name="oracle", key_column="task_key"
    )

    assert _supports_native_keyed_enqueue("postgresql")
    assert not _supports_native_keyed_enqueue("sqlite")
    assert "ON CONFLICT" in str(postgres_statement.compile(dialect=_postgresql_dialect()))
    assert "ON DUPLICATE KEY UPDATE" in str(mysql_statement.compile(dialect=_mysql_dialect()))
    assert isinstance(oracle_statement, MergeStatement)
    assert "MERGE INTO" in str(oracle_statement.compile(dialect=_oracle_dialect()))
    assert postgres_params == {}
    assert mysql_params == {}
    assert set(oracle_params).issubset(ContractQueueTask.__table__.c)


async def test_advanced_alchemy_backend_deduplicates_active_keys_and_replaces_terminal_keys(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    first = await advanced_alchemy_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-1"}, key="sync:acct-1")
    duplicate = await advanced_alchemy_backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert duplicate.id == first.id
    assert duplicate.kwargs == {"account_id": "acct-1"}

    await advanced_alchemy_backend.complete_task(first.id, result={"ok": True})
    replacement = await advanced_alchemy_backend.enqueue(
        "tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1"
    )

    assert replacement.id != first.id
    assert replacement.kwargs == {"account_id": "acct-2"}
    keyed = await advanced_alchemy_backend.get_task_by_key("sync:acct-1")
    assert keyed is not None
    assert keyed.id == replacement.id


async def test_advanced_alchemy_enqueue_many_uses_one_operation_and_coalesces_due_wakeups(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "bulk.db")
    await create_tables(config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        later = datetime.now(UTC) + timedelta(minutes=5)
        records = await backend.enqueue_many([
            TaskRequest("tasks.bulk.first", key="bulk:active", kwargs={"value": 1}),
            TaskRequest("tasks.bulk.future", scheduled_at=later),
            TaskRequest("tasks.bulk.duplicate", key="bulk:active", kwargs={"value": 2}),
        ])

        assert backend.operation_count == 1
        assert [record.task_name for record in records] == ["tasks.bulk.first", "tasks.bulk.future", "tasks.bulk.first"]
        assert records[0].id == records[2].id
        assert records[1].status == "scheduled"
        assert len(backend.notification_batches) == 1
        assert [record.id for record in backend.notification_batches[0]] == [records[0].id]
    finally:
        await backend.close()


async def test_advanced_alchemy_enqueue_many_empty_batch_opens_no_operation(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "empty-bulk.db")
    await create_tables(config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        assert await backend.enqueue_many([]) == []
        assert backend.operation_count == 0
        assert backend.notification_batches == []
    finally:
        await backend.close()


async def test_advanced_alchemy_enqueue_many_rolls_back_and_skips_notification_on_failure(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "bulk-failure.db")
    await create_tables(config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    failing_service = type(
        "FailingBulkService", (backend._service_class,), {"enqueue_many_with_created": _failing_enqueue_many}
    )
    backend._service_class = failing_service
    try:
        with pytest.raises(RuntimeError, match="bulk failed"):
            await backend.enqueue_many([TaskRequest("tasks.bulk.failure")])

        assert backend.notification_batches == []
        assert (await backend.get_statistics()).total == 0
    finally:
        await backend.close()


async def test_advanced_alchemy_enqueue_many_handles_large_batch_with_bounded_operation(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "bulk-large.db")
    await create_tables(config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        records = await backend.enqueue_many([TaskRequest(f"tasks.bulk.{index}") for index in range(1000)])
        pending = await backend.list_pending(limit=1000)

        assert len(records) == 1000
        assert len(pending) == 1000
        assert backend.operation_count == 1
        assert len(backend.notification_batches) == 1
    finally:
        await backend.close()


async def test_advanced_alchemy_claim_many_falls_back_safely_on_sqlite(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    first = await advanced_alchemy_backend.enqueue("tasks.claim.first", priority=1)
    second = await advanced_alchemy_backend.enqueue("tasks.claim.second", priority=10)
    future = await advanced_alchemy_backend.enqueue(
        "tasks.claim.future", priority=100, scheduled_at=datetime.now(UTC) + timedelta(minutes=5)
    )

    claimed = await advanced_alchemy_backend.claim_many(limit=5)

    assert [record.id for record in claimed] == [second.id, first.id]
    assert all(record.status == "running" for record in claimed)
    stored_future = await advanced_alchemy_backend.get_task(future.id)
    assert stored_future is not None
    assert stored_future.status == "scheduled"


async def test_advanced_alchemy_capabilities_are_polling_only_without_postgres_notifications(
    tmp_path: "Path",
) -> "None":
    sqlite_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=_sqlite_config(tmp_path / "polling.db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )
    postgres_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(connection_string="postgresql+asyncpg://user:pass@localhost/db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )
    postgres_psycopg_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(connection_string="postgresql+psycopg://user:pass@localhost/db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )
    mysql_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(connection_string="mysql+asyncmy://user:pass@localhost/db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )
    oracle_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(
                connection_string="oracle+oracledb_async://user:pass@localhost:1521/?service_name=FREEPDB1"
            ),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )

    assert sqlite_backend.capabilities.supports_worker_wakeups is False
    assert sqlite_backend.capabilities.wakeup_backend is None
    assert sqlite_backend.capabilities.wakeups_durable is False
    assert mysql_backend.capabilities.supports_worker_wakeups is False
    assert oracle_backend.capabilities.supports_worker_wakeups is False
    assert oracle_backend.capabilities.wakeup_backend not in {"aq", "txeventq"}
    assert oracle_backend.capabilities.wakeup_backend is None
    for pg_backend in (postgres_backend, postgres_psycopg_backend):
        assert pg_backend.capabilities.supports_worker_wakeups is True
        assert pg_backend.capabilities.wakeup_backend == "postgres-listen-notify"
        assert pg_backend.capabilities.wakeups_durable is False


async def test_advanced_alchemy_wait_for_wakeups_uses_dedicated_listener(tmp_path: "Path") -> "None":
    backend = _FakeListenerSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(connection_string="postgresql+asyncpg://user:pass@localhost/db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
        )
    )
    backend.listener.due_on_reconcile = True

    assert await backend.wait_for_wakeups(timeout=0.01) is True
    assert backend.listener.started == 1
    assert backend.listener.waits == []

    backend.listener.mark_notified()

    assert await backend.wait_for_wakeups(timeout=0.01) is True
    assert backend.listener.started == 1
    assert backend.listener.waits == [0.01]

    await backend.close()
    assert backend.listener.closed is True


@pytest.mark.parametrize("pg_notify_driver", _PG_NOTIFY_DRIVERS)
async def test_advanced_alchemy_postgres_notifications_wake_waiter(
    postgres_service: "PostgresService", pg_notify_driver: "tuple[str, str]"
) -> "None":
    driver, extra = pg_notify_driver
    pytest.importorskip(extra)
    table_name = f"aa_notify_{uuid4().hex}"
    model_class = _dynamic_queue_model(table_name)
    sqlalchemy_config = _pg_notify_config(driver, postgres_service)
    await create_tables(sqlalchemy_config, model_class)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config,
            model_class=model_class,
            worker_wakeups=True,
            wakeup_channel=f"lq_notify_{uuid4().hex}",
        )
    )
    await backend.open()
    try:
        assert await backend.wait_for_wakeups(timeout=0.01) is False
        listener = cast("Any", backend._notification_listener)
        assert listener is not None
        waiter = asyncio.create_task(listener.wait(timeout=2.0))
        record = await backend.enqueue("tasks.pg.notify")

        assert await waiter is True
        assert backend.capabilities.supports_worker_wakeups is True
        assert backend.capabilities.wakeup_backend == "postgres-listen-notify"

        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert await backend.wait_for_wakeups(timeout=0.01) is False
    finally:
        with suppress(Exception):
            await _drop_dynamic_queue_model(backend, model_class)
        await backend.close()


@pytest.mark.parametrize("pg_notify_driver", _PG_NOTIFY_DRIVERS)
async def test_advanced_alchemy_postgres_notification_after_timeout_reuses_listener(
    postgres_service: "PostgresService", pg_notify_driver: "tuple[str, str]"
) -> "None":
    driver, extra = pg_notify_driver
    pytest.importorskip(extra)
    table_name = f"aa_notify_reuse_{uuid4().hex}"
    model_class = _dynamic_queue_model(table_name)
    sqlalchemy_config = _pg_notify_config(driver, postgres_service)
    await create_tables(sqlalchemy_config, model_class)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config,
            model_class=model_class,
            worker_wakeups=True,
            wakeup_channel=f"lq_reuse_{uuid4().hex}",
        )
    )
    await backend.open()
    try:
        assert await backend.wait_for_wakeups(timeout=0.2) is False
        listener = cast("Any", backend._notification_listener)
        assert listener is not None
        connection = listener._connection
        assert connection is not None
        assert listener._pending_read.has_pending is True

        waiter = asyncio.create_task(listener.wait(timeout=2.0))
        await backend.enqueue("tasks.pg.reuse")

        assert await waiter is True
        assert listener._connection is connection
        assert bool(listener._pending_read.has_pending) is False
        assert backend._notification_listener is listener
    finally:
        with suppress(Exception):
            await _drop_dynamic_queue_model(backend, model_class)
        await backend.close()
        assert backend._notification_listener is None


@pytest.mark.parametrize("pg_notify_driver", _PG_NOTIFY_DRIVERS)
async def test_advanced_alchemy_postgres_dropped_marker_is_reconciled_from_durable_table(
    postgres_service: "PostgresService", pg_notify_driver: "tuple[str, str]"
) -> "None":
    """A committed task enqueued before anyone listens is still claimed.

    The NOTIFY marker fires while no listener is subscribed (it is "dropped"),
    proving durable reconciliation on ``start()`` closes the startup race.
    """
    driver, extra = pg_notify_driver
    pytest.importorskip(extra)
    table_name = f"aa_notify_drop_{uuid4().hex}"
    model_class = _dynamic_queue_model(table_name)
    sqlalchemy_config = _pg_notify_config(driver, postgres_service)
    await create_tables(sqlalchemy_config, model_class)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config,
            model_class=model_class,
            worker_wakeups=True,
            wakeup_channel=f"lq_drop_{uuid4().hex}",
        )
    )
    await backend.open()
    try:
        record = await backend.enqueue("tasks.pg.dropped")

        assert await backend.wait_for_wakeups(timeout=1.0) is True
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert claimed.status == "running"
    finally:
        with suppress(Exception):
            await _drop_dynamic_queue_model(backend, model_class)
        await backend.close()


@pytest.mark.parametrize("pg_notify_driver", _PG_NOTIFY_DRIVERS)
async def test_advanced_alchemy_postgres_uncommitted_row_does_not_wake_committed_does(
    postgres_service: "PostgresService", pg_notify_driver: "tuple[str, str]"
) -> "None":
    """An uncommitted enqueue produces no actionable wakeup; the commit does."""
    driver, extra = pg_notify_driver
    pytest.importorskip(extra)
    table_name = f"aa_notify_commit_{uuid4().hex}"
    model_class = _dynamic_queue_model(table_name)
    sqlalchemy_config = _pg_notify_config(driver, postgres_service)
    await create_tables(sqlalchemy_config, model_class)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config,
            model_class=model_class,
            worker_wakeups=True,
            wakeup_channel=f"lq_commit_{uuid4().hex}",
        )
    )
    await backend.open()
    session_maker = sqlalchemy_config.create_session_maker()
    try:
        async with session_maker() as session, session.begin():
            service = backend._service_class(session=session)
            record = await service.enqueue(
                "tasks.pg.uncommitted",
                args=(),
                kwargs={},
                queue="default",
                priority=0,
                max_retries=0,
                scheduled_at=None,
                key=None,
                execution_backend="local",
                execution_profile=None,
                metadata={},
            )
            await session.flush()
            assert await backend.wait_for_wakeups(timeout=0.4) is False
        await backend.notify_new_task(record)
        assert await backend.wait_for_wakeups(timeout=1.0) is True
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert claimed.id == record.id
    finally:
        with suppress(Exception):
            await _drop_dynamic_queue_model(backend, model_class)
        await backend.close()


@pytest.mark.parametrize("pg_notify_driver", _PG_NOTIFY_DRIVERS)
async def test_advanced_alchemy_postgres_unnotified_commit_does_not_reset_wait_backoff(
    postgres_service: "PostgresService", pg_notify_driver: "tuple[str, str]"
) -> "None":
    """Rows committed without a wakeup wait for the next claim pass instead of waking the listener."""
    driver, extra = pg_notify_driver
    pytest.importorskip(extra)
    table_name = f"aa_notify_raw_{uuid4().hex}"
    model_class = _dynamic_queue_model(table_name)
    sqlalchemy_config = _pg_notify_config(driver, postgres_service)
    await create_tables(sqlalchemy_config, model_class)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config,
            model_class=model_class,
            worker_wakeups=True,
            wakeup_channel=f"lq_raw_{uuid4().hex}",
        )
    )
    await backend.open()
    session_maker = sqlalchemy_config.create_session_maker()
    try:
        assert await backend.wait_for_wakeups(timeout=0.2) is False
        async with session_maker() as session, session.begin():
            service = backend._service_class(session=session)
            record = await service.enqueue(
                "tasks.pg.unnotified",
                args=(),
                kwargs={},
                queue="default",
                priority=0,
                max_retries=0,
                scheduled_at=None,
                key=None,
                execution_backend="local",
                execution_profile=None,
                metadata={},
            )
        assert await backend.wait_for_wakeups(timeout=0.3) is False
        claimed = await backend.claim_next()
        assert claimed is not None
        assert claimed.id == record.id
    finally:
        with suppress(Exception):
            await _drop_dynamic_queue_model(backend, model_class)
        await backend.close()


async def test_advanced_alchemy_backend_claims_due_tasks_by_priority(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    later = datetime.now(UTC) + timedelta(minutes=5)

    low = await advanced_alchemy_backend.enqueue("tasks.low", priority=1)
    scheduled = await advanced_alchemy_backend.enqueue("tasks.later", priority=100, scheduled_at=later)
    high = await advanced_alchemy_backend.enqueue("tasks.high", priority=10)

    claimed = await advanced_alchemy_backend.claim_next()

    assert claimed is not None
    assert claimed.id == high.id
    assert claimed.status == "running"
    assert claimed.started_at is not None
    stored_low = await advanced_alchemy_backend.get_task(low.id)
    stored_scheduled = await advanced_alchemy_backend.get_task(scheduled.id)
    assert stored_low is not None
    assert stored_scheduled is not None
    assert stored_low.status == "pending"
    assert stored_scheduled.status == "scheduled"


async def test_advanced_alchemy_backend_fail_task_retries_then_fails_permanently(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    record = await advanced_alchemy_backend.enqueue("tasks.flaky", max_retries=1)

    await advanced_alchemy_backend.claim_task(record.id)
    retried = await advanced_alchemy_backend.fail_task(record.id, "first failure")

    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1

    await advanced_alchemy_backend.claim_task(record.id)
    failed = await advanced_alchemy_backend.fail_task(record.id, "second failure")

    assert failed is not None
    assert failed.status == "failed"
    assert failed.error == "second failure"
    assert failed.completed_at is not None


async def test_advanced_alchemy_backend_preserves_json_string_results(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    record = await advanced_alchemy_backend.enqueue("tasks.string-result")
    claimed = await advanced_alchemy_backend.claim_task(record.id)

    assert claimed is not None
    completed = await advanced_alchemy_backend.complete_task(claimed.id, result="123")
    stored = await advanced_alchemy_backend.get_task(record.id)

    assert completed is not None
    assert completed.result == "123"
    assert stored is not None
    assert stored.result == "123"


async def test_advanced_alchemy_backend_cancels_heartbeats_and_requeues_stale_running(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    pending = await advanced_alchemy_backend.enqueue("tasks.cancel")

    assert await advanced_alchemy_backend.cancel_task(pending.id)
    assert not await advanced_alchemy_backend.cancel_task(pending.id)

    cancelled = await advanced_alchemy_backend.get_task(pending.id)
    assert cancelled is not None
    assert cancelled.status == "cancelled"

    running = await advanced_alchemy_backend.enqueue("tasks.heartbeat", max_retries=1, metadata={"existing": "kept"})
    claimed = await advanced_alchemy_backend.claim_task(running.id)

    assert claimed is not None
    assert claimed.heartbeat_at is not None

    result = await advanced_alchemy_backend.touch_heartbeats([
        HeartbeatTouch(
            task_id=claimed.id, expected_retry_count=claimed.retry_count, metadata_patch={"progress_detail": "row 5"}
        )
    ])
    touched = await advanced_alchemy_backend.get_task(claimed.id)

    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == set()
    assert touched is not None
    assert touched.heartbeat_at is not None
    assert touched.heartbeat_at >= claimed.heartbeat_at
    assert touched.metadata == {"existing": "kept", "progress_detail": "row 5"}

    stale_result = await advanced_alchemy_backend.requeue_stale_running(stale_after=timedelta(seconds=0))
    assert stale_result.requeued == 1
    requeued = await advanced_alchemy_backend.get_task(claimed.id)

    assert requeued is not None
    assert requeued.status == "pending"
    assert requeued.retry_count == 1

    exhausted = await advanced_alchemy_backend.enqueue("tasks.exhausted", max_retries=0)
    exhausted_claim = await advanced_alchemy_backend.claim_task(exhausted.id)
    assert exhausted_claim is not None
    exhausted_result = await advanced_alchemy_backend.requeue_stale_running(stale_after=timedelta(seconds=0))
    exhausted_stored = await advanced_alchemy_backend.get_task(exhausted.id)

    assert exhausted_result.failed == 1
    assert exhausted_stored is not None
    assert exhausted_stored.status == "failed"
    assert exhausted_stored.error == "Task heartbeat stale"


async def test_advanced_alchemy_backend_touch_heartbeats_handles_mixed_metadata_patches(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    patched = await advanced_alchemy_backend.enqueue(
        "tasks.heartbeat.patched", metadata={"existing": "kept", "patch": "old"}
    )
    heartbeat_only = await advanced_alchemy_backend.enqueue("tasks.heartbeat.only", metadata={"existing": "untouched"})
    patched_claim = await advanced_alchemy_backend.claim_task(patched.id)
    heartbeat_only_claim = await advanced_alchemy_backend.claim_task(heartbeat_only.id)

    assert patched_claim is not None
    assert heartbeat_only_claim is not None
    assert patched_claim.heartbeat_at is not None
    assert heartbeat_only_claim.heartbeat_at is not None

    result = await advanced_alchemy_backend.touch_heartbeats([
        HeartbeatTouch(
            task_id=patched_claim.id, expected_retry_count=patched_claim.retry_count, metadata_patch={"patch": "new"}
        ),
        HeartbeatTouch(task_id=heartbeat_only_claim.id, expected_retry_count=heartbeat_only_claim.retry_count),
    ])
    touched_patched = await advanced_alchemy_backend.get_task(patched_claim.id)
    touched_heartbeat_only = await advanced_alchemy_backend.get_task(heartbeat_only_claim.id)

    assert result.touched_task_ids == {patched_claim.id, heartbeat_only_claim.id}
    assert result.missed_task_ids == set()
    assert touched_patched is not None
    assert touched_heartbeat_only is not None
    assert touched_patched.heartbeat_at is not None
    assert touched_heartbeat_only.heartbeat_at is not None
    assert touched_patched.heartbeat_at >= patched_claim.heartbeat_at
    assert touched_heartbeat_only.heartbeat_at >= heartbeat_only_claim.heartbeat_at
    assert touched_patched.metadata == {"existing": "kept", "patch": "new"}
    assert touched_heartbeat_only.metadata == {"existing": "untouched"}


async def test_advanced_alchemy_backend_operational_queries_and_execution_refs(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    local = await advanced_alchemy_backend.enqueue("tasks.local", priority=100, execution_backend="local")
    external = await advanced_alchemy_backend.enqueue(
        "tasks.remote", execution_backend="cloudrun", execution_profile="batch-small"
    )
    completed = await advanced_alchemy_backend.enqueue("tasks.report", metadata={"encoded_at": datetime.now(UTC)})

    pending = await advanced_alchemy_backend.list_pending(limit=10, execution_backend="cloudrun")
    claimed = await advanced_alchemy_backend.claim_next(execution_backend="cloudrun")
    completed_claim = await advanced_alchemy_backend.claim_task(completed.id)

    assert [record.id for record in pending] == [external.id]
    assert claimed is not None
    assert claimed.id == external.id
    assert completed_claim is not None

    await advanced_alchemy_backend.set_execution_ref(
        claimed.id, "cloudrun", "jobs/abc-123", execution_profile="batch-small"
    )
    await advanced_alchemy_backend.complete_task(completed_claim.id, result={"ok": True})

    running_external = await advanced_alchemy_backend.list_running_external()
    stored_local = await advanced_alchemy_backend.get_task(local.id)
    statistics = await advanced_alchemy_backend.get_statistics()
    completed_records = await advanced_alchemy_backend.list_completed_by_task("tasks.report")
    cleanup_count = await advanced_alchemy_backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1))

    assert [record.id for record in running_external] == [external.id]
    assert running_external[0].execution_ref == "jobs/abc-123"
    assert stored_local is not None
    assert stored_local.status == "pending"
    assert statistics.pending == 1
    assert statistics.running == 1
    assert statistics.completed == 1
    assert completed_records[0].metadata["encoded_at"].endswith("Z")
    assert cleanup_count == 1
    assert await advanced_alchemy_backend.get_task(completed.id) is None


async def test_queue_service_uses_advanced_alchemy_backend(tmp_path: "Path") -> "None":
    @task("tasks.aa")
    async def aa_task() -> "str":
        return "ok"

    sqlalchemy_config = _sqlite_config(tmp_path / "service.db")
    await create_tables(sqlalchemy_config, ContractQueueTask)
    queue_config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend=SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config, model_class=ContractQueueTask),
    )

    async with QueueService(queue_config) as service:
        result = await service.enqueue("tasks.aa", execution_backend="local")
        stored = await service.get_task(result.id)

    assert result.status == "pending"
    assert stored is not None
    assert stored.task_name == "tasks.aa"


def _sqlite_config(path: "Path") -> "SQLAlchemyAsyncConfig":
    return SQLAlchemyAsyncConfig(connection_string=f"sqlite+aiosqlite:///{path}")


def _postgresql_dialect() -> "Any":
    return postgresql.dialect()  # type: ignore[no-untyped-call]


def _sqlite_dialect() -> "Any":
    return sqlite.dialect()


def _mysql_dialect() -> "Any":
    return mysql.dialect()


def _oracle_dialect() -> "Any":
    return oracle.dialect()  # type: ignore[no-untyped-call]


def _dynamic_queue_model(table_name: "str") -> "type[object]":
    return type(
        f"NotificationQueueTask{table_name[-8:]}",
        (UUIDAuditBase, QueueTaskModelMixin),
        {"__module__": __name__, "__tablename__": table_name},
    )


async def _drop_dynamic_queue_model(backend: "SQLAlchemyBackend", model_class: "type[object]") -> "None":
    sqlalchemy_config = backend._sqlalchemy_config
    if sqlalchemy_config is None:
        return
    engine = sqlalchemy_config.get_engine()
    async with engine.begin() as connection:
        await connection.run_sync(cast("Any", model_class).__table__.drop, checkfirst=True)


async def test_advanced_alchemy_forever_reservation_returns_owner_on_conflict(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_reserve_returns_owner_on_conflict

    await assert_reserve_returns_owner_on_conflict(advanced_alchemy_backend)


async def test_advanced_alchemy_forever_reset_is_only_deletion_path(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_reset_is_only_deletion_path

    await assert_reset_is_only_deletion_path(advanced_alchemy_backend)


async def test_advanced_alchemy_forever_reservation_survives_terminal_cleanup(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_reservation_survives_terminal_cleanup

    await assert_reservation_survives_terminal_cleanup(advanced_alchemy_backend)


async def test_advanced_alchemy_forever_concurrent_reservation_single_winner(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_concurrent_reservation_has_single_winner

    await assert_concurrent_reservation_has_single_winner(advanced_alchemy_backend)


class _CasClaimService:
    def __init__(self, records: "list[QueuedTaskRecord]", target: "QueuedTaskRecord") -> "None":
        self.records = records
        self.target = target
        self.list_limits: "list[int]" = []

    def _dialect_name(self) -> "str":
        return "sqlite"

    async def list_pending(
        self, *, limit: "int", queue: "str | None", execution_backend: "str | None"
    ) -> "list[QueuedTaskRecord]":
        del queue, execution_backend
        self.list_limits.append(limit)
        return self.records[:limit]

    async def claim_task(self, task_id: "object") -> "QueuedTaskRecord | None":
        if task_id == self.target.id:
            return self.target
        return None


async def _failing_enqueue_many(self: "Any", specs: "Any") -> "Any":
    del self, specs
    msg = "bulk failed"
    raise RuntimeError(msg)


class _CountingSQLAlchemyBackend(SQLAlchemyBackend):
    __slots__ = ("notification_batches", "operation_count", "service_count")

    def __init__(self, *args: "Any", **kwargs: "Any") -> "None":
        super().__init__(*args, **kwargs)
        self.operation_count = 0
        self.service_count = 0
        self.notification_batches: "list[tuple[QueuedTaskRecord, ...]]" = []

    @asynccontextmanager
    async def _operation(self) -> "Any":
        self.operation_count += 1
        async with super()._operation() as service:
            yield service

    @asynccontextmanager
    async def _service(self) -> "Any":
        self.service_count += 1
        async with super()._service() as service:
            yield service

    async def notify_new_tasks(self, records: "Sequence[QueuedTaskRecord]") -> "None":
        for record in records:
            if record.is_due and record.status in {"pending", "scheduled"}:
                self.notification_batches.append((record,))
                return


class _FakeNotificationListener:
    __slots__ = ("closed", "due_on_reconcile", "notified", "started", "waits")

    def __init__(self) -> "None":
        self.closed = False
        self.due_on_reconcile = False
        self.notified = False
        self.started = 0
        self.waits: "list[float | None]" = []

    async def start(self) -> "bool":
        if self.started:
            return False
        self.started += 1
        return True

    async def wait(self, timeout: "float | None") -> "bool":
        self.waits.append(timeout)
        notified = self.notified
        self.notified = False
        return notified

    async def close(self) -> "None":
        self.closed = True

    def mark_notified(self) -> "None":
        self.notified = True


class _FakeListenerSQLAlchemyBackend(SQLAlchemyBackend):
    __slots__ = ("listener",)

    def __init__(self, *args: "Any", **kwargs: "Any") -> "None":
        super().__init__(*args, **kwargs)
        self.listener = _FakeNotificationListener()

    def _create_notification_listener(self) -> "_FakeNotificationListener":
        return self.listener

    async def _has_due_tasks(self) -> "bool":
        return self.listener.due_on_reconcile


async def test_advanced_alchemy_assign_worker_persists_ownership(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_assign_worker_persists_ownership

    await assert_assign_worker_persists_ownership(advanced_alchemy_backend)


async def test_advanced_alchemy_interrupts_owned_running_record(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_interrupts_owned_running_record

    await assert_interrupts_owned_running_record(advanced_alchemy_backend)


async def test_advanced_alchemy_worker_shutdown_requeues_running_task(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_worker_shutdown_requeues_running_task

    await assert_worker_shutdown_requeues_running_task(advanced_alchemy_backend)


async def test_advanced_alchemy_interruption_does_not_consume_retry_budget(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_retry_budget

    await assert_interruption_does_not_consume_retry_budget(advanced_alchemy_backend)


async def test_advanced_alchemy_interruption_does_not_consume_failure_budget(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_failure_budget

    await assert_interruption_does_not_consume_failure_budget(advanced_alchemy_backend)


async def test_advanced_alchemy_stale_requeue_priority_policy(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    from tests.integration._interrupt_contract import assert_stale_requeue_priority_policy

    await assert_stale_requeue_priority_policy(advanced_alchemy_backend)


async def test_dispatch_repair_candidates(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_dispatch_repair_candidates

    await assert_dispatch_repair_candidates(advanced_alchemy_backend)


async def test_scheduled_execution_ref_contenders(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_contenders

    first = advanced_alchemy_backend
    second = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=first._sqlalchemy_config,
            model_class=first._model_class,
            maintenance_model_class=first._maintenance_model_class,
            task_reservation_model_class=first._task_reservation_model_class,
        )
    )
    await second.open()
    try:
        await assert_scheduled_execution_ref_contenders(first, second)
    finally:
        await second.close()


async def test_scheduled_execution_ref_rejects_mismatches(advanced_alchemy_backend: "SQLAlchemyBackend") -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_rejects_mismatches

    await assert_scheduled_execution_ref_rejects_mismatches(advanced_alchemy_backend)


@pytest.mark.parametrize(
    ("dialect_name", "max_identifier_length"),
    [
        pytest.param("sqlite", None, id="sqlite"),
        pytest.param("postgresql", None, id="pg"),
        pytest.param("mysql", None, id="my"),
        pytest.param("oracle", 30, id="ora30"),
    ],
)
def test_advanced_alchemy_mixin_listing_indexes_compile_across_dialects(
    dialect_name: "str", max_identifier_length: "int | None"
) -> "None":
    class _IsolatedBase(UUIDAuditBase):
        __abstract__ = True
        metadata = MetaData()

    table_name = "aa_listing_long_" + "x" * 27
    assert len(table_name) == 43

    class _LongListingTask(_IsolatedBase, QueueTaskModelMixin):
        __tablename__ = table_name

    table = cast("Table", _LongListingTask.__table__)
    indexes_by_name = {str(index.name): index for index in table.indexes}
    created_name = f"ix_{table_name}_created"
    list_name = f"ix_{table_name}_list"
    assert created_name in indexes_by_name
    assert list_name in indexes_by_name

    created_index = indexes_by_name[created_name]
    list_index = indexes_by_name[list_name]
    assert [column.name for column in created_index.columns] == ["created_at", "id"]
    assert [column.name for column in list_index.columns] == ["status", "queue", "created_at", "id"]

    dialect_factories = {
        "sqlite": _sqlite_dialect,
        "postgresql": _postgresql_dialect,
        "mysql": _mysql_dialect,
        "oracle": _oracle_dialect,
    }
    dialect = dialect_factories[dialect_name]()
    if max_identifier_length is not None:
        dialect.max_identifier_length = max_identifier_length

    created_ddl = str(CreateIndex(created_index).compile(dialect=dialect))
    list_ddl = str(CreateIndex(list_index).compile(dialect=dialect))
    created_compiled_name = dialect.identifier_preparer.format_index(created_index)
    list_compiled_name = dialect.identifier_preparer.format_index(list_index)

    assert "(created_at, id)" in created_ddl
    if dialect_name == "mysql":
        assert "(status(32), queue(191), created_at, id)" in list_ddl
    else:
        assert "(status, queue, created_at, id)" in list_ddl

    if max_identifier_length is not None:
        assert len(created_compiled_name) <= max_identifier_length
        assert len(list_compiled_name) <= max_identifier_length
        assert created_compiled_name != list_compiled_name
    else:
        assert created_compiled_name == created_name
        assert list_compiled_name == list_name


@pytest.mark.parametrize(
    "query_kwargs",
    [
        pytest.param({"limit": 0}, id="limit-zero"),
        pytest.param({"limit": -1}, id="limit-negative"),
        pytest.param({"limit": True}, id="limit-bool"),
        pytest.param({"offset": -1}, id="offset-negative"),
        pytest.param({"offset": False}, id="offset-bool"),
        pytest.param({"status": "bogus"}, id="status-invalid"),
        pytest.param({"status": b"pending"}, id="status-bytes"),
        pytest.param({"status": ("pending", "bogus")}, id="status-sequence-invalid"),
    ],
)
async def test_advanced_alchemy_list_tasks_validates_inputs_before_opening_session(
    tmp_path: "Path", query_kwargs: "dict[str, Any]"
) -> "None":
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=_sqlite_config(tmp_path / "unopened-invalid.db"), model_class=ContractQueueTask
        )
    )
    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(**query_kwargs)


@pytest.mark.parametrize(
    ("empty_status", "limit", "offset"),
    [pytest.param((), 50, 0, id="empty-tuple-defaults"), pytest.param([], 10, 2, id="empty-list-bounds")],
)
async def test_advanced_alchemy_list_tasks_empty_status_returns_empty_page_without_opening_session(
    tmp_path: "Path", empty_status: "Sequence[Any]", limit: "int", offset: "int"
) -> "None":
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=_sqlite_config(tmp_path / "unopened-empty.db"), model_class=ContractQueueTask
        )
    )
    page = await backend.list_tasks(status=empty_status, limit=limit, offset=offset)
    assert page == TaskListPage(items=[], limit=limit, offset=offset, total=0)
    assert page.has_more is False


async def test_advanced_alchemy_list_tasks_filters_and_paginates(
    advanced_alchemy_backend: "SQLAlchemyBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    current_now = [datetime(2026, 11, 10, 12, 0, 0, tzinfo=UTC)]
    monkeypatch.setattr(advanced_alchemy_service_module, "_utc_now", lambda: current_now[0])

    first = await advanced_alchemy_backend.enqueue("tasks.email.send", queue="emails", key="sync:1")
    claimed_first = await advanced_alchemy_backend.claim_task(first.id)
    assert claimed_first is not None
    await advanced_alchemy_backend.complete_task(claimed_first.id, result={"done": 1})

    current_now[0] += timedelta(seconds=10)
    second = await advanced_alchemy_backend.enqueue("tasks.report.build", queue="reports", max_retries=0)
    claimed_second = await advanced_alchemy_backend.claim_task(second.id)
    assert claimed_second is not None
    await advanced_alchemy_backend.fail_task(claimed_second.id, "report failed", retry=False)

    current_now[0] += timedelta(seconds=10)
    third = await advanced_alchemy_backend.enqueue("tasks.email.digest", queue="emails", max_retries=0)
    claimed_third = await advanced_alchemy_backend.claim_task(third.id)
    assert claimed_third is not None
    await advanced_alchemy_backend.fail_task(claimed_third.id, "digest failed", retry=False)

    current_now[0] += timedelta(seconds=10)
    fourth = await advanced_alchemy_backend.enqueue("tasks.email.send", queue="emails")
    claimed_fourth = await advanced_alchemy_backend.claim_task(fourth.id)
    assert claimed_fourth is not None

    current_now[0] += timedelta(seconds=10)
    fifth = await advanced_alchemy_backend.enqueue("tasks.email.send", queue="emails", key="sync:1")

    page_one = await advanced_alchemy_backend.list_tasks(
        status=("completed", "failed"), queue="emails", limit=1, offset=0
    )
    assert [record.id for record in page_one.items] == [third.id]
    assert page_one.total == 2
    assert page_one.limit == 1
    assert page_one.offset == 0
    assert page_one.has_more is True

    page_two = await advanced_alchemy_backend.list_tasks(
        status=("completed", "failed"), queue="emails", limit=1, offset=1
    )
    assert [record.id for record in page_two.items] == [first.id]
    assert page_two.total == 2
    assert page_two.limit == 1
    assert page_two.offset == 1
    assert page_two.has_more is False

    past_end = await advanced_alchemy_backend.list_tasks(
        status=("completed", "failed"), queue="emails", limit=1, offset=2
    )
    assert past_end == TaskListPage(items=[], limit=1, offset=2, total=2)
    assert past_end.has_more is False

    running_only = await advanced_alchemy_backend.list_tasks(status="running")
    assert [record.id for record in running_only.items] == [fourth.id]
    assert running_only.total == 1

    by_task_name = await advanced_alchemy_backend.list_tasks(task_name="tasks.email.send")
    assert [record.id for record in by_task_name.items] == [fifth.id, fourth.id, first.id]
    assert by_task_name.total == 3

    by_key = await advanced_alchemy_backend.list_tasks(key="sync:1")
    assert [record.id for record in by_key.items] == [fifth.id]
    assert by_key.total == 1

    all_tasks = await advanced_alchemy_backend.list_tasks(limit=10, offset=0)
    assert [record.id for record in all_tasks.items] == [fifth.id, fourth.id, third.id, second.id, first.id]
    assert all_tasks.total == 5
    assert all_tasks.has_more is False


async def test_advanced_alchemy_list_tasks_uses_single_session_and_skips_empty_get_many(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    current_now = [datetime(2026, 11, 10, 14, 0, 0, tzinfo=UTC)]
    monkeypatch.setattr(advanced_alchemy_service_module, "_utc_now", lambda: current_now[0])

    sqlalchemy_config = _sqlite_config(tmp_path / "list-session.db")
    await create_tables(sqlalchemy_config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config, model_class=ContractQueueTask)
    )
    executed_sql: "list[str]" = []
    engine = sqlalchemy_config.get_engine()

    def _record_statement(
        _conn: "Any", _cursor: "Any", statement: "str", _parameters: "Any", _context: "Any", _executemany: "bool"
    ) -> "None":
        executed_sql.append(statement)

    await backend.open()
    event.listen(engine.sync_engine, "before_cursor_execute", _record_statement)
    try:
        await backend.enqueue("tasks.session.one", queue="emails", key="sync:1")
        current_now[0] += timedelta(seconds=10)
        newer = await backend.enqueue("tasks.session.two", queue="emails")

        backend.service_count = 0
        executed_sql.clear()
        assert await backend.list_tasks(status=()) == TaskListPage(items=[], limit=50, offset=0, total=0)
        assert backend.service_count == 0
        assert executed_sql == []

        backend.service_count = 0
        executed_sql.clear()
        page = await backend.list_tasks(status="pending", queue="emails", limit=1, offset=0)
        assert backend.service_count == 1
        assert len(executed_sql) == 2
        assert [record.id for record in page.items] == [newer.id]
        assert page.total == 2
        assert page.has_more is True

        backend.service_count = 0
        executed_sql.clear()
        beyond = await backend.list_tasks(status="pending", queue="emails", limit=1, offset=5)
        assert backend.service_count == 1
        assert len(executed_sql) == 1
        assert beyond == TaskListPage(items=[], limit=1, offset=5, total=2)

        backend.service_count = 0
        executed_sql.clear()
        zero_matches = await backend.list_tasks(queue="missing")
        assert backend.service_count == 1
        assert len(executed_sql) == 1
        assert zero_matches == TaskListPage(items=[], limit=50, offset=0, total=0)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _record_statement)
        await backend.close()
        await engine.dispose()


async def test_advanced_alchemy_service_list_tasks_validates_and_short_circuits_directly(
    advanced_alchemy_backend: "SQLAlchemyBackend",
) -> "None":
    seeded = await advanced_alchemy_backend.enqueue("tasks.service.direct", queue="emails", key="direct:1")
    async with advanced_alchemy_backend._service() as service:
        with pytest.raises(QueueConfigurationError):
            await service.list_tasks(limit=0)
        empty_page = await service.list_tasks(status=(), limit=5, offset=1)
        assert empty_page == TaskListPage(items=[], limit=5, offset=1, total=0)
        direct_key = await service.list_tasks(key="direct:1")
        assert [record.id for record in direct_key.items] == [seeded.id]


async def test_advanced_alchemy_list_tasks_orders_equal_timestamps_by_id_desc(
    advanced_alchemy_backend: "SQLAlchemyBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    fixed_now = datetime(2026, 11, 10, 16, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(advanced_alchemy_service_module, "_utc_now", lambda: fixed_now)

    low = await advanced_alchemy_backend.enqueue("tasks.equal_ts", id=UUID(int=1))
    high = await advanced_alchemy_backend.enqueue("tasks.equal_ts", id=UUID(int=2))
    assert low.created_at == fixed_now
    assert high.created_at == fixed_now

    first_page = await advanced_alchemy_backend.list_tasks(task_name="tasks.equal_ts", limit=1, offset=0)
    assert [record.id for record in first_page.items] == [UUID(int=2)]
    assert first_page.total == 2
    assert first_page.has_more is True

    second_page = await advanced_alchemy_backend.list_tasks(task_name="tasks.equal_ts", limit=1, offset=1)
    assert [record.id for record in second_page.items] == [UUID(int=1)]
    assert second_page.total == 2
    assert second_page.has_more is False

    combined = await advanced_alchemy_backend.list_tasks(task_name="tasks.equal_ts", limit=2, offset=0)
    assert [record.id for record in combined.items] == [UUID(int=2), UUID(int=1)]


async def test_advanced_alchemy_touch_heartbeats_preserves_healthy_siblings(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "hb-siblings.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        healthy = await backend.enqueue("tasks.hb.healthy")
        finished = await backend.enqueue("tasks.hb.finished")
        healthy_claim = await backend.claim_task(healthy.id)
        finished_claim = await backend.claim_task(finished.id)
        assert healthy_claim is not None and finished_claim is not None
        completed = await backend.complete_task(finished.id, expected_retry_count=finished_claim.retry_count)
        assert completed is not None and completed.heartbeat_at is None

        result = await backend.touch_heartbeats([
            HeartbeatTouch(task_id=healthy.id, expected_retry_count=healthy_claim.retry_count),
            HeartbeatTouch(task_id=finished.id, expected_retry_count=finished_claim.retry_count),
        ])

        assert result.touched_task_ids == {healthy.id}
        assert result.missed_task_ids == {finished.id}
    finally:
        await backend.close()


async def test_advanced_alchemy_claim_with_expired_checks_fences_before_expiring(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "expiry-fence.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        overdue = await backend.enqueue("tasks.overdue.fenced", expires_at=datetime.now(UTC) - timedelta(seconds=1))
        assert await backend.claim_task_with_expired(overdue.id, expected_retry_count=99) == (None, None)
        assert await backend.claim_task_with_expired(overdue.id, expected_execution_ref="other") == (None, None)
        stored = await backend.get_task(overdue.id)
        assert stored is not None and stored.status == "pending"
    finally:
        await backend.close()


async def test_advanced_alchemy_terminal_transitions_and_retry_scheduling(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "terminal-hb.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        queued_at = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
        task_record = await backend.enqueue("tasks.fail.immediate", max_retries=2)
        assert await backend.claim_task(task_record.id) is not None
        retried_now = await backend.fail_task(task_record.id, "boom", retry_at=queued_at, queued_at=queued_at)
        assert retried_now is not None and retried_now.status == "pending"

        assert await backend.claim_task(task_record.id) is not None
        retried_later = await backend.fail_task(
            task_record.id, "boom", retry_at=queued_at + timedelta(seconds=10), queued_at=queued_at
        )
        assert retried_later is not None and retried_later.status == "scheduled"

        terminal = await backend.enqueue("tasks.fail.terminal", max_retries=0)
        assert await backend.claim_task(terminal.id) is not None
        failed = await backend.fail_task(terminal.id, "final", retry=False)
        assert failed is not None and failed.heartbeat_at is None
    finally:
        await backend.close()


async def test_advanced_alchemy_get_tasks_chunks_and_preserves_order(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "get-tasks.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        records = await backend.enqueue_many([TaskRequest(f"tasks.chunk.{index}") for index in range(505)])
        missing_id = uuid4()
        requested = [records[504].id, missing_id, records[0].id, records[504].id]
        found = await backend.get_tasks(requested)
        assert [record.id for record in found] == [records[504].id, records[0].id, records[504].id]
        assert len(await backend.get_tasks([record.id for record in records])) == 505
        assert await backend.get_tasks([]) == []
    finally:
        await backend.close()


async def test_advanced_alchemy_expire_overdue_chunks_large_batches(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "expire-chunks.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        past = datetime.now(UTC) - timedelta(seconds=5)
        await backend.enqueue_many([TaskRequest(f"tasks.exp.{index}", expires_at=past) for index in range(505)])
        expired = await backend.expire_overdue()
        assert len(expired) == 505
        assert all(record.status == "expired" and record.execution_ref is None for record in expired)
    finally:
        await backend.close()


async def test_advanced_alchemy_maintenance_renews_same_token_and_requires_open(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "maint-token.db")
    await create_tables(config, ContractQueueTask)
    await create_tables(config, QueueMaintenanceModel)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    with pytest.raises(RuntimeError, match="open"):
        await backend.acquire_maintenance("job", "tok-1", ttl=timedelta(seconds=30))
    with pytest.raises(RuntimeError, match="open"):
        await backend.release_maintenance("job", "tok-1")

    await backend.open()
    try:
        assert await backend.acquire_maintenance("job", "tok-1", ttl=timedelta(seconds=30)) is True
        async with backend._session() as session:
            initial_expires_at = (
                await session.execute(
                    select(QueueMaintenanceModel.expires_at).where(QueueMaintenanceModel.name == "job")
                )
            ).scalar_one()
        assert await backend.acquire_maintenance("job", "tok-1", ttl=timedelta(seconds=60)) is True
        async with backend._session() as session:
            renewed_expires_at = (
                await session.execute(
                    select(QueueMaintenanceModel.expires_at).where(QueueMaintenanceModel.name == "job")
                )
            ).scalar_one()
        assert renewed_expires_at > initial_expires_at
        assert await backend.acquire_maintenance("job", "tok-2", ttl=timedelta(seconds=60)) is False
        assert await backend.release_maintenance("job", "tok-1") is True
    finally:
        await backend.close()


async def test_advanced_alchemy_cancel_tasks_bulk_and_null_heartbeats_empty(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "bulk-cancel.db")
    await create_tables(config, ContractQueueTask)
    backend = _CountingSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        await backend.null_heartbeats([])
        assert backend.operation_count == 0
        await backend.enqueue_many([
            TaskRequest("tasks.cancel.a", queue="q1"),
            TaskRequest("tasks.cancel.a", queue="q1"),
            TaskRequest("tasks.cancel.b", queue="q2"),
        ])
        assert await backend.cancel_tasks(task_name="tasks.cancel.a", queue="q1") == 2
        stats = await backend.get_statistics()
        assert stats.cancelled == 2
        assert stats.pending == 1
    finally:
        await backend.close()


async def test_advanced_alchemy_wait_for_wakeups_caps_poll_interval_with_timeout() -> "None":
    backend = _FakeListenerSQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=SQLAlchemyAsyncConfig(connection_string="postgresql+asyncpg://user:pass@localhost/db"),
            model_class=ContractQueueTask,
            worker_wakeups=True,
            wakeup_poll_interval=30.0,
        )
    )
    backend.listener.due_on_reconcile = False
    await backend.wait_for_wakeups(timeout=0.05)
    assert backend.listener.waits == [0.05]
    await backend.close()


async def test_advanced_alchemy_insert_task_record_raises_if_keyed_row_vanishes(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    config = _sqlite_config(tmp_path / "vanish.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )

    async def _noop_execute(self: "Any", *args: "Any", **kwargs: "Any") -> "Any":
        return None

    async def _always_none(self: "Any", *args: "Any", **kwargs: "Any") -> "None":
        return None

    monkeypatch.setattr(QueueTaskService, "_dialect_name", lambda _self: "postgresql")
    monkeypatch.setattr(QueueTaskService, "_select_task", _always_none)
    monkeypatch.setattr(QueueTaskService, "_select_task_by_key", _always_none)

    await backend.open()
    try:
        async with backend._operation() as service:
            monkeypatch.setattr(
                service.repository.session, "execute", _noop_execute.__get__(service.repository.session)
            )
            with pytest.raises(RuntimeError, match=r"did not persist"):
                await service._insert_task_record(QueuedTaskRecord(task_name="tasks.vanish", key="k"), key="k")
    finally:
        await backend.close()


async def test_advanced_alchemy_enqueue_reraises_integrity_error_for_terminal_existing(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    config = _sqlite_config(tmp_path / "integrity-terminal.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        task_record = await backend.enqueue("tasks.dup.term", key="term:1")
        completed = await backend.complete_task(task_record.id)
        assert completed is not None and completed.is_terminal

        async def _raise_integrity(self: "Any", *args: "Any", **kwargs: "Any") -> "Any":
            statement = "INSERT"
            raise IntegrityError(statement, {}, RuntimeError("duplicate"))

        monkeypatch.setattr(QueueTaskService, "enqueue_with_created", _raise_integrity)
        with pytest.raises(IntegrityError):
            await backend.enqueue("tasks.dup.term", key="term:1")
    finally:
        await backend.close()


async def test_advanced_alchemy_interrupt_task_copies_metadata_and_uses_expected_retry(tmp_path: "Path") -> "None":
    config = _sqlite_config(tmp_path / "interrupt-copy.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        record = await backend.enqueue("tasks.interrupt.copy", metadata={"keep": True})
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assigned = await backend.assign_worker(record.id, worker_id="w-1", expected_retry_count=claimed.retry_count)
        assert assigned is not None

        requeued = await backend.interrupt_task(
            record.id, expected_retry_count=claimed.retry_count, worker_id="w-1", queued_at=datetime.now(UTC)
        )
        assert requeued is not None
        assert requeued.retry_count == claimed.retry_count + 1
        assert requeued.metadata == {"keep": True, "interruptions": 1}
    finally:
        await backend.close()


def test_advanced_alchemy_serialize_json_returns_fresh_empty_containers() -> "None":
    raw_list: "list[Any]" = []
    raw_dict: "dict[str, Any]" = {}

    encoded_list = _serialize_json(raw_list)
    encoded_dict = _serialize_json(raw_dict)

    assert encoded_list == []
    assert encoded_list is not raw_list
    assert encoded_dict == {}
    assert encoded_dict is not raw_dict
    assert _serialize_json(1.5) == 1.5
    assert _serialize_json(float("inf")) is None


@pytest.mark.parametrize("dialect_name", ["mysql", "mariadb"])
async def test_advanced_alchemy_touch_heartbeat_rows_reselects_on_negative_rowcount_with_share_lock(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch", dialect_name: "str"
) -> "None":
    config = _sqlite_config(tmp_path / f"hb-neg-{dialect_name}.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        touched_rec = await backend.enqueue("tasks.hb.alive")
        missed_rec = await backend.enqueue("tasks.hb.gone")
        claimed_rec = await backend.claim_task(touched_rec.id)
        assert claimed_rec is not None
        statements: "list[Any]" = []

        async with backend._operation() as service:
            real_execute = service.repository.session.execute

            async def wrapped_execute(statement: "Any", *args: "Any", **kwargs: "Any") -> "Any":
                statements.append(statement)
                result = await real_execute(statement, *args, **kwargs)
                if statement.is_update:

                    class _NegativeRowcountResult:
                        rowcount = -1

                    return _NegativeRowcountResult()
                return result

            monkeypatch.setattr(service.repository.session.get_bind().dialect, "update_returning", False)
            monkeypatch.setattr(service, "_dialect_name", lambda: dialect_name)
            monkeypatch.setattr(service.repository.session, "execute", wrapped_execute)
            hb_result = await service.touch_heartbeats([
                HeartbeatTouch(task_id=touched_rec.id, expected_retry_count=claimed_rec.retry_count),
                HeartbeatTouch(task_id=missed_rec.id, expected_retry_count=claimed_rec.retry_count),
            ])

        assert hb_result.touched_task_ids == {touched_rec.id}
        assert hb_result.missed_task_ids == {missed_rec.id}
        assert statements[1]._for_update_arg is not None
        assert statements[1]._for_update_arg.read is True
    finally:
        await backend.close()


@pytest.mark.parametrize("dialect_name", ["mysql", "mariadb"])
async def test_advanced_alchemy_insert_task_record_locks_fallback_lookup_on_mysql_family(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch", dialect_name: "str"
) -> "None":
    config = _sqlite_config(tmp_path / f"keyed-lock-{dialect_name}.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        existing = await backend.enqueue("tasks.keyed.existing", key="dup-key")
        lock_flags: "list[bool]" = []

        async with backend._operation() as service:
            existing_model = await service.repository.get_one_or_none(task_key="dup-key")

            async def _noop_execute(self: "Any", *args: "Any", **kwargs: "Any") -> "Any":
                return None

            async def _no_task(self: "Any", *args: "Any", **kwargs: "Any") -> "None":
                return None

            async def _capture_by_key(self: "Any", key: "str", *, with_for_update: "bool" = False) -> "Any":
                del key
                lock_flags.append(with_for_update)
                return existing_model

            monkeypatch.setattr(QueueTaskService, "_dialect_name", lambda _self: dialect_name)
            monkeypatch.setattr(QueueTaskService, "_select_task", _no_task)
            monkeypatch.setattr(QueueTaskService, "_select_task_by_key", _capture_by_key)
            monkeypatch.setattr(
                service.repository.session, "execute", _noop_execute.__get__(service.repository.session)
            )
            resolved, created = await service._insert_task_record(
                QueuedTaskRecord(task_name="tasks.keyed.new", key="dup-key"), key="dup-key"
            )

        assert resolved.id == existing.id
        assert created is False
        assert lock_flags == [True]
    finally:
        await backend.close()


async def test_advanced_alchemy_stale_zero_cutoff_recovers_future_heartbeat_and_complete_rejects_terminal(
    tmp_path: "Path",
) -> "None":
    config = _sqlite_config(tmp_path / "stale-zero-and-terminal.db")
    await create_tables(config, ContractQueueTask)
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=config, model_class=ContractQueueTask)
    )
    await backend.open()
    try:
        record = await backend.enqueue("tasks.stale_zero", max_retries=1)
        claimed = await backend.claim_task(record.id)
        assert claimed is not None

        async with backend._operation() as service:
            model = await service._select_task(record.id)
            assert model is not None
            model.heartbeat_at = datetime.now(UTC) + timedelta(minutes=5)

        recovered = await backend.requeue_stale_running(stale_after=timedelta(0))
        assert recovered.requeued == 1

        completed = await backend.complete_task(record.id, result="done")
        assert completed is not None
        assert completed.status == "completed"
        assert await backend.complete_task(record.id, result="overwrite") is None
    finally:
        await backend.close()
