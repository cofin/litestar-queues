"""SQLSpec distributed maintenance coordination and bounded-operation contract."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest

pytest.importorskip("aiosqlite")
pytest.importorskip("sqlspec")

from sqlspec.adapters.aiosqlite import AiosqliteConfig

from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
from litestar_queues.backends.sqlspec.schema import maintenance_table_name_for, task_reservation_table_name_for
from tests.integration._names import table_name_for_test
from tests.integration.backends._maintenance_asserts import (
    assert_bounded_cleanup_terminal,
    assert_bounded_stale_recovery,
    assert_coordination_expiry,
    assert_cross_instance_coordination,
)

if TYPE_CHECKING:
    from pathlib import Path

    from litestar_queues.backends.sqlspec import SQLSpecQueueBackend as _Backend
    from tests.integration._backends import PostgresService

pytestmark = pytest.mark.anyio


async def test_sqlspec_backend_bounded_cleanup_terminal(sqlspec_backend: "_Backend") -> "None":
    await assert_bounded_cleanup_terminal(sqlspec_backend)


async def test_sqlspec_backend_bounded_stale_recovery(sqlspec_backend: "_Backend") -> "None":
    await assert_bounded_stale_recovery(sqlspec_backend)


async def test_sqlspec_backend_coordination_expiry(sqlspec_backend: "_Backend") -> "None":
    await assert_coordination_expiry(sqlspec_backend)


async def test_sqlspec_backend_coordination_is_not_process_local(tmp_path: "Path") -> "None":
    """Two independently opened SQLSpec backends share the persisted ownership row."""
    db_path = str(tmp_path / "ownership.db")
    first = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig(connection_config={"database": db_path}))
    )
    second = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=AiosqliteConfig(connection_config={"database": db_path}))
    )
    await first.open()
    await first.create_schema()
    await second.open()
    try:
        tokens = ("race-token-a", "race-token-b")
        outcomes = await asyncio.gather(
            first.acquire_maintenance("queue-maintenance-race", tokens[0], ttl=timedelta(seconds=60)),
            second.acquire_maintenance("queue-maintenance-race", tokens[1], ttl=timedelta(seconds=60)),
        )
        assert outcomes.count(True) == 1
        winner = outcomes.index(True)
        loser = 1 - winner
        backends = (first, second)
        assert await backends[loser].release_maintenance("queue-maintenance-race", tokens[loser]) is False
        assert await backends[winner].release_maintenance("queue-maintenance-race", tokens[winner]) is True
        await assert_cross_instance_coordination(first, second)
    finally:
        await first.close()
        await second.close()


def _postgres_advisory_config(
    adapter_name: "str", postgres_service: "PostgresService", *, max_size: "int" = 4
) -> "Any":
    if adapter_name == "asyncpg":
        pytest.importorskip("asyncpg")
        from sqlspec.adapters.asyncpg import AsyncpgConfig

        return AsyncpgConfig(
            connection_config={
                "host": postgres_service.host,
                "port": postgres_service.port,
                "user": postgres_service.user,
                "password": postgres_service.password,
                "database": postgres_service.database,
                "min_size": 1,
                "max_size": max_size,
            }
        )
    if adapter_name == "psycopg_async":
        pytest.importorskip("psycopg")
        from sqlspec.adapters.psycopg import PsycopgAsyncConfig

        return PsycopgAsyncConfig(
            connection_config={
                "host": postgres_service.host,
                "port": postgres_service.port,
                "user": postgres_service.user,
                "password": postgres_service.password,
                "dbname": postgres_service.database,
                "min_size": 1,
                "max_size": max_size,
            }
        )
    if adapter_name == "psycopg_sync":
        pytest.importorskip("psycopg")
        from sqlspec.adapters.psycopg import PsycopgSyncConfig

        return PsycopgSyncConfig(
            connection_config={
                "host": postgres_service.host,
                "port": postgres_service.port,
                "user": postgres_service.user,
                "password": postgres_service.password,
                "dbname": postgres_service.database,
                "min_size": 1,
                "max_size": max_size,
            }
        )
    pytest.importorskip("psqlpy")
    from sqlspec.adapters.psqlpy import PsqlpyConfig

    return PsqlpyConfig(
        connection_config={
            "host": postgres_service.host,
            "port": postgres_service.port,
            "username": postgres_service.user,
            "password": postgres_service.password,
            "db_name": postgres_service.database,
            "max_db_pool_size": max_size,
        }
    )


async def _drop_advisory_test_tables(backend: "SQLSpecQueueBackend", queue_table: "str") -> "None":
    reservation_table = task_reservation_table_name_for(queue_table)
    async with backend._session() as driver:
        for table in (reservation_table, queue_table):
            await driver.execute_script(f'DROP TABLE IF EXISTS "{table}"')
        await driver.commit()


@pytest.mark.parametrize("adapter_name", ["asyncpg", "psycopg_async", "psycopg_sync", "psqlpy"])
async def test_sqlspec_postgres_advisory_lock_coordination(
    adapter_name: "str", postgres_service: "PostgresService", request: "pytest.FixtureRequest"
) -> "None":
    """PostgreSQL advisory-lock coordination skips maintenance DDL and enforces cross-connection locks."""
    queue_table = table_name_for_test("lq_adv_lock", adapter_name, request.node.nodeid)
    maintenance_table = maintenance_table_name_for(queue_table)
    first = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=_postgres_advisory_config(adapter_name, postgres_service),
            queue_table_name=queue_table,
            maintenance_coordination="advisory_lock",
            worker_wakeups=None,
        )
    )
    second = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=_postgres_advisory_config(adapter_name, postgres_service),
            queue_table_name=queue_table,
            maintenance_coordination="advisory_lock",
            worker_wakeups=None,
        )
    )
    await first.open()
    await first.create_schema()
    await second.open()
    try:
        async with first._session() as driver:
            row = await first._select_one_row(
                driver,
                "SELECT COUNT(*) AS table_count FROM information_schema.tables WHERE table_name = :table_name",
                {"table_name": maintenance_table},
            )
            assert row is not None
            assert int(row["table_count"]) == 0

        assert await first.acquire_maintenance("sweep", "token-a", ttl=timedelta(seconds=30)) is True
        assert await second.acquire_maintenance("sweep", "token-b", ttl=timedelta(seconds=30)) is False
        task = await first.enqueue("advisory_concurrent_task")
        assert (await first.get_task(task.id)) is not None
        assert await first.release_maintenance("sweep", "wrong-token") is False
        assert await second.acquire_maintenance("sweep", "token-c", ttl=timedelta(seconds=30)) is False
        assert await first.release_maintenance("sweep", "token-a") is True
        assert await second.acquire_maintenance("sweep", "token-b", ttl=timedelta(seconds=30)) is True
        assert await second.release_maintenance("sweep", "token-b") is True

        assert await first.acquire_worker_lock("worker-ttl", ttl=timedelta(milliseconds=50)) is True
        assert await second.acquire_worker_lock("worker-ttl", ttl=timedelta(seconds=30)) is False
        await asyncio.sleep(0.1)
        assert await second.acquire_worker_lock("worker-ttl", ttl=timedelta(seconds=30)) is True

        assert await first.acquire_maintenance("close-release", "token-close", ttl=timedelta(seconds=30)) is True
        await first.close()
        assert await second.acquire_maintenance("close-release", "token-after-close", ttl=timedelta(seconds=30)) is True
        assert await second.release_maintenance("close-release", "token-after-close") is True
    finally:
        await first.close()
        await _drop_advisory_test_tables(second, queue_table)
        await second.close()


async def test_sqlspec_advisory_lock_renews_returns_released_and_unlocks_on_commit_error() -> "None":
    """Advisory locks renew matching tokens, return pg_advisory_unlock status, and unlock if commit fails."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    pg_config = AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/db"})
    events: list[str] = []
    fail_acquire_commit = False
    unlock_returns = True

    class FakeDataDictionary:
        async def get_feature_flag(self, _driver: "Any", _flag: "str") -> "bool":
            return True

    class FakeDriver:
        data_dictionary = FakeDataDictionary()

        async def select(self, statement: "Any", _parameters: "dict[str, Any]") -> "list[dict[str, Any]]":
            if "pg_try_advisory_lock" in str(statement):
                events.append("try_lock")
                return [{"acquired": True}]
            if "pg_advisory_unlock_all" in str(statement):
                events.append("unlock_all")
                return [{"released": ""}]
            if "pg_advisory_unlock" in str(statement):
                events.append("unlock")
                return [{"released": unlock_returns}]
            raise AssertionError(statement)

        async def commit(self) -> "None":
            events.append("commit")
            if fail_acquire_commit:
                msg = "commit failed"
                raise ConnectionError(msg)

        async def rollback(self) -> "None":
            events.append("rollback")

        def _connection_in_transaction(self) -> "bool":
            return True

    class FakeSQLSpec:
        def __init__(self) -> "None":
            self.configs = {0: pg_config}

        @asynccontextmanager
        async def provide_session(self, _config: "Any") -> "Any":
            yield FakeDriver()

        async def close_all_pools(self) -> "None":
            return None

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec=cast("Any", FakeSQLSpec()),
            sqlspec_config=pg_config,
            maintenance_coordination="advisory_lock",
            worker_wakeups=None,
        )
    )
    await backend.open()
    try:
        fail_acquire_commit = True
        with pytest.raises(ConnectionError, match="commit failed"):
            await backend.acquire_maintenance("sweep", "tok-fail", ttl=timedelta(seconds=30))
        assert events == ["try_lock", "commit", "rollback", "unlock", "commit", "rollback", "unlock_all", "commit"]

        events.clear()
        fail_acquire_commit = False
        assert await backend.acquire_maintenance("sweep", "tok-1", ttl=timedelta(seconds=5)) is True
        first_expires = backend._advisory_locks["sweep"].expires_at
        assert await backend.acquire_maintenance("sweep", "tok-1", ttl=timedelta(seconds=60)) is True
        assert backend._advisory_locks["sweep"].expires_at > first_expires
        assert await backend.acquire_maintenance("sweep", "tok-2", ttl=timedelta(seconds=60)) is False
        assert events.count("try_lock") == 1

        unlock_returns = False
        assert await backend.release_maintenance("sweep", "tok-1") is False
    finally:
        await backend.close()


@pytest.mark.parametrize("adapter_name", ["asyncpg", "psycopg_async", "psycopg_sync", "psqlpy"])
async def test_sqlspec_postgres_advisory_lock_multiplexes_four_worker_locks_on_small_pool(
    adapter_name: "str", postgres_service: "PostgresService", request: "pytest.FixtureRequest"
) -> "None":
    """All four periodic worker locks share one advisory session, leaving headroom on a max_size=2 pool."""
    queue_table = table_name_for_test("lq_adv_mux", adapter_name, request.node.nodeid)
    first = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=_postgres_advisory_config(adapter_name, postgres_service, max_size=2),
            queue_table_name=queue_table,
            maintenance_coordination="advisory_lock",
            worker_wakeups=None,
        )
    )
    second = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=_postgres_advisory_config(adapter_name, postgres_service, max_size=2),
            queue_table_name=queue_table,
            maintenance_coordination="advisory_lock",
            worker_wakeups=None,
        )
    )
    await first.open()
    await first.create_schema()
    await second.open()
    try:
        assert await first.acquire_worker_lock("stale_recovery", ttl=timedelta(seconds=30)) is True
        assert await first.acquire_worker_lock("expiry_sweep", ttl=timedelta(seconds=30)) is True
        assert await first.acquire_worker_lock("external_reconcile", ttl=timedelta(seconds=30)) is True
        assert await first.acquire_worker_lock("terminal_cleanup", ttl=timedelta(seconds=30)) is True

        assert await second.acquire_worker_lock("stale_recovery", ttl=timedelta(seconds=30)) is False
        assert await second.acquire_worker_lock("terminal_cleanup", ttl=timedelta(seconds=30)) is False

        record = await first.enqueue("multiplexed_work")
        claimed = await first.claim_task(record.id)
        assert claimed is not None
        assert claimed.id == record.id
    finally:
        await first.close()
        await _drop_advisory_test_tables(second, queue_table)
        await second.close()


@pytest.mark.parametrize("adapter_name", ["asyncpg", "psycopg_async", "psycopg_sync", "psqlpy"])
async def test_sqlspec_postgres_advisory_locks_are_free_after_cancelled_acquire(
    adapter_name: "str",
    postgres_service: "PostgresService",
    request: "pytest.FixtureRequest",
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """Resetting the shared session releases every lock before its connection returns to the pool."""
    queue_table = table_name_for_test("lq_adv_cancel", adapter_name, request.node.nodeid)
    first, second = (
        SQLSpecQueueBackend(
            backend_config=SQLSpecBackendConfig(
                sqlspec_config=_postgres_advisory_config(adapter_name, postgres_service, max_size=2),
                queue_table_name=queue_table,
                maintenance_coordination="advisory_lock",
                worker_wakeups=None,
            )
        )
        for _ in range(2)
    )
    original_select = SQLSpecQueueBackend._select_one_row

    async def cancel_after_lock(
        self: "SQLSpecQueueBackend", driver: "Any", statement: "Any", *args: "Any", **kwargs: "Any"
    ) -> "Any":
        row = await original_select(self, driver, statement, *args, **kwargs)
        if "pg_try_advisory_lock" in str(statement):
            raise asyncio.CancelledError
        return row

    ttl = timedelta(seconds=30)
    await first.open()
    await first.create_schema()
    await second.open()
    try:
        assert await first.acquire_worker_lock("stale_recovery", ttl=ttl) is True
        with monkeypatch.context() as patch:
            patch.setattr(SQLSpecQueueBackend, "_select_one_row", cancel_after_lock)
            with pytest.raises(asyncio.CancelledError):
                await first.acquire_worker_lock("expiry_sweep", ttl=ttl)

        assert await second.acquire_worker_lock("stale_recovery", ttl=ttl) is True
        assert await second.acquire_worker_lock("expiry_sweep", ttl=ttl) is True
    finally:
        await first.close()
        await _drop_advisory_test_tables(second, queue_table)
        await second.close()
