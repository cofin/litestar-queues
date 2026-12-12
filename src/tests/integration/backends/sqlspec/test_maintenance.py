"""SQLSpec distributed maintenance coordination and bounded-operation contract."""

import asyncio
from datetime import timedelta
from typing import TYPE_CHECKING, Any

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


def _postgres_advisory_config(adapter_name: "str", postgres_service: "PostgresService") -> "Any":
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
                "max_size": 4,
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
                "max_size": 4,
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
