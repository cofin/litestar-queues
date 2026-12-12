"""Heartbeat-pool isolation tests for the SQLSpec queue backend.

Covers the dedicated heartbeat pool feature (``heartbeat_pool_config``):
the default-pool path, isolated-write path, registration-failure fallback,
and concurrent-heartbeat correctness. All cases pin to aiosqlite.
"""

import asyncio
import contextlib
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

pytest.importorskip("aiosqlite")
pytest.importorskip("sqlspec")

from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.utils.sync_tools import get_default_async_executor, shutdown_default_async_executor

from litestar_queues import HeartbeatTouch, QueueConfigurationError
from litestar_queues.backends.base import ThreadedHeartbeater
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
from litestar_queues.backends.sqlspec.backend import (
    _AsyncSQLSpecThreadedHeartbeater,
    _clone_detached_async_pool_config,
    _SyncSQLSpecThreadedHeartbeater,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from litestar_queues.models import HeartbeatTouchResult
    from tests.integration._backends import PostgresService
    from tests.integration.backends.sqlspec.conftest import SqliteConfigFactory

pytestmark = pytest.mark.anyio


async def test_sqlspec_backend_default_heartbeat_uses_main_pool(sqlspec_backend: "SQLSpecQueueBackend") -> "None":
    """When heartbeat_pool_config is None, heartbeat writes use the main pool."""
    record = await sqlspec_backend.enqueue("tasks.heartbeat")
    claimed = await sqlspec_backend.claim_task(record.id)

    assert claimed is not None
    assert sqlspec_backend._heartbeat_pool_enabled is False
    assert sqlspec_backend._heartbeat_pool_registered is False

    result = await sqlspec_backend.touch_heartbeats([
        HeartbeatTouch(task_id=claimed.id, expected_retry_count=claimed.retry_count)
    ])
    touched = await sqlspec_backend.get_task(claimed.id)
    assert result.touched_task_ids == {claimed.id}
    assert result.missed_task_ids == set()
    assert touched is not None
    assert touched.heartbeat_at is not None


async def test_sqlspec_backend_sync_sessions_use_sqlspec_managed_async_executor(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Sync SQLSpec drivers are bridged through sqlspec.async_()."""
    from sqlspec.adapters.sqlite import SqliteConfig

    shutdown_default_async_executor()
    monkeypatch.setenv("SQLSPEC_ASYNC_THREAD_LIMIT", "1")
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=SqliteConfig(connection_config={"database": str(tmp_path / "sync-queue.db")})
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        record = await backend.enqueue("tasks.sync_bridge")
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        assert get_default_async_executor()._max_workers == 1
    finally:
        await backend.close()
        shutdown_default_async_executor()


async def test_sqlspec_backend_dedicated_heartbeat_pool_isolates_heartbeat_writes(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    """touch_heartbeats / null_heartbeats hit the dedicated pool only."""
    queue_path = tmp_path / "queue.db"
    main_config = sqlite_config_factory(queue_path)
    heartbeat_config = sqlite_config_factory(queue_path)
    sqlspec = SQLSpec()
    sqlspec.add_config(main_config)

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec=sqlspec, sqlspec_config=main_config, heartbeat_pool_config=heartbeat_config
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        assert id(heartbeat_config) in sqlspec.configs
        assert backend._heartbeat_pool_registered is True

        record = await backend.enqueue("tasks.isolated_heartbeat")
        claimed = await backend.claim_task(record.id)
        assert claimed is not None

        original_session = SQLSpecQueueBackend._session
        original_heartbeat = SQLSpecQueueBackend._heartbeat_session
        main_calls = 0
        heartbeat_calls = 0

        @contextlib.asynccontextmanager
        async def counting_session(self: "SQLSpecQueueBackend") -> "AsyncIterator[object]":
            nonlocal main_calls
            main_calls += 1
            async with original_session(self) as driver:
                yield driver

        @contextlib.asynccontextmanager
        async def counting_heartbeat(self: "SQLSpecQueueBackend") -> "AsyncIterator[object]":
            nonlocal heartbeat_calls
            heartbeat_calls += 1
            async with original_heartbeat(self) as driver:
                yield driver

        monkeypatch.setattr(SQLSpecQueueBackend, "_session", counting_session)
        monkeypatch.setattr(SQLSpecQueueBackend, "_heartbeat_session", counting_heartbeat)

        result = await backend.touch_heartbeats([
            HeartbeatTouch(task_id=claimed.id, expected_retry_count=claimed.retry_count)
        ])
        await backend.null_heartbeats([claimed.id])

        assert result.touched_task_ids == {claimed.id}
        assert heartbeat_calls == 2
        assert main_calls == 0
    finally:
        await backend.close()


async def test_sqlspec_backend_heartbeat_pool_failure_falls_back_to_main(
    tmp_path: "Path",
    monkeypatch: "pytest.MonkeyPatch",
    caplog: "pytest.LogCaptureFixture",
    sqlite_config_factory: "SqliteConfigFactory",
) -> "None":
    """Dedicated pool registration failure does not prevent backend.open()."""
    main_config = sqlite_config_factory(tmp_path / "main.db")
    bad_heartbeat_config = sqlite_config_factory(tmp_path / "main.db")

    real_add_config = SQLSpec.add_config

    def failing_add_config(self: "SQLSpec", config: "AiosqliteConfig") -> "AiosqliteConfig":
        if config is bad_heartbeat_config:
            msg = "simulated heartbeat pool registration failure"
            raise RuntimeError(msg)
        return real_add_config(self, config)

    monkeypatch.setattr(SQLSpec, "add_config", failing_add_config)

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=main_config, heartbeat_pool_config=bad_heartbeat_config)
    )
    with caplog.at_level("WARNING", logger="litestar_queues"):
        await backend.open()
        await backend.create_schema()
    try:
        assert backend._heartbeat_pool_registered is False
        assert backend._heartbeat_pool_enabled is False
        assert any("heartbeat pool registration failed" in entry.getMessage() for entry in caplog.records)
        record = await backend.enqueue("tasks.fallback_heartbeat")
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        result = await backend.touch_heartbeats([
            HeartbeatTouch(task_id=claimed.id, expected_retry_count=claimed.retry_count)
        ])
        touched = await backend.get_task(claimed.id)
        assert result.touched_task_ids == {claimed.id}
        assert touched is not None
        assert touched.heartbeat_at is not None
    finally:
        await backend.close()


async def test_sqlspec_backend_dedicated_heartbeat_pool_handles_concurrent_heartbeats(
    tmp_path: "Path", sqlite_config_factory: "SqliteConfigFactory"
) -> "None":
    """Many concurrent heartbeats on the dedicated pool must not deadlock."""
    queue_path = tmp_path / "queue.db"
    main_config = sqlite_config_factory(queue_path)
    heartbeat_config = sqlite_config_factory(queue_path)
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=main_config, heartbeat_pool_config=heartbeat_config)
    )
    await backend.open()
    await backend.create_schema()
    try:
        records = [await backend.enqueue(f"tasks.bulk-{i}") for i in range(16)]
        claimed = []
        for record in records:
            c = await backend.claim_task(record.id)
            assert c is not None
            claimed.append(c)

        await asyncio.wait_for(
            asyncio.gather(
                *(
                    backend.touch_heartbeats([
                        HeartbeatTouch(task_id=record.id, expected_retry_count=record.retry_count)
                    ])
                    for _ in range(4)
                    for record in claimed
                )
            ),
            timeout=10.0,
        )
        for record in claimed:
            stored = await backend.get_task(record.id)
            assert stored is not None
            assert stored.heartbeat_at is not None
    finally:
        await backend.close()


class _CustomAiosqliteConfig(AiosqliteConfig):
    """Distinct AiosqliteConfig subclass to verify subclass preservation across derive_pool()."""


async def test_sqlspec_open_threaded_heartbeater_requires_open_backend(tmp_path: "Path") -> "None":
    """open_threaded_heartbeater() rejects unopened backends with RuntimeError."""
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=SqliteConfig(connection_config={"database": str(tmp_path / "unopened.db")})
        )
    )
    with pytest.raises(RuntimeError, match="open\\(\\) must be called"):
        backend.open_threaded_heartbeater()


async def test_sqlspec_open_threaded_heartbeater_async_without_pool_raises(
    sqlspec_backend: "SQLSpecQueueBackend",
) -> "None":
    """Async SQLSpec backends without heartbeat_pool_config reject threaded heartbeats."""
    with pytest.raises(QueueConfigurationError, match="heartbeat_pool_config"):
        sqlspec_backend.open_threaded_heartbeater()


async def test_sqlspec_open_threaded_heartbeater_sync_registration_failure_raises(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Sync heartbeat_pool_config failing registration fails fast in open_threaded_heartbeater()."""
    queue_path = tmp_path / "sync-reg-failure.db"
    main_config = SqliteConfig(connection_config={"database": str(queue_path)})
    bad_heartbeat_config = SqliteConfig(connection_config={"database": str(queue_path)})
    real_add_config = SQLSpec.add_config

    def failing_add_config(self: "SQLSpec", config: "Any") -> "Any":
        if config is bad_heartbeat_config:
            msg = "simulated sync heartbeat pool registration failure"
            raise RuntimeError(msg)
        return real_add_config(self, config)

    monkeypatch.setattr(SQLSpec, "add_config", failing_add_config)

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=main_config, heartbeat_pool_config=bad_heartbeat_config)
    )
    await backend.open()
    try:
        with pytest.raises(QueueConfigurationError, match="failed to register"):
            backend.open_threaded_heartbeater()
    finally:
        await backend.close()


async def test_sqlspec_sync_sqlite_threaded_heartbeater_updates_and_fences(tmp_path: "Path") -> "None":
    """Sync SqliteConfig runs fenced heartbeat touches directly on a background thread."""
    queue_path = tmp_path / "sync-threaded.db"
    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=SqliteConfig(connection_config={"database": str(queue_path), "timeout": 30.0})
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        active_task = await backend.enqueue("tasks.sync_threaded_active")
        fenced_task = await backend.enqueue("tasks.sync_threaded_fenced")
        claimed_active = await backend.claim_task(active_task.id)
        claimed_fenced = await backend.claim_task(fenced_task.id)
        assert claimed_active is not None
        assert claimed_fenced is not None

        heartbeater = backend.open_threaded_heartbeater()
        assert isinstance(heartbeater, ThreadedHeartbeater)
        assert isinstance(heartbeater, _SyncSQLSpecThreadedHeartbeater)

        results: "list[HeartbeatTouchResult]" = []

        def run_heartbeats() -> "list[HeartbeatTouchResult]":
            try:
                return [
                    heartbeater.touch_heartbeats([]),
                    heartbeater.touch_heartbeats([
                        HeartbeatTouch(
                            task_id=claimed_active.id,
                            expected_retry_count=claimed_active.retry_count,
                            metadata_patch={"progress_detail": {"step": 2}},
                        ),
                        HeartbeatTouch(task_id=claimed_fenced.id, expected_retry_count=claimed_fenced.retry_count + 1),
                        HeartbeatTouch(task_id=uuid4(), expected_retry_count=0),
                    ]),
                ]
            finally:
                heartbeater.close()
                heartbeater.close()

        with ThreadPoolExecutor(max_workers=1) as executor:
            results = await asyncio.wrap_future(executor.submit(run_heartbeats))

        assert len(results) == 2
        assert results[0].touched_task_ids == set()
        assert results[0].missed_task_ids == set()
        assert results[1].touched_task_ids == {claimed_active.id}
        assert claimed_fenced.id in results[1].missed_task_ids
        assert len(results[1].missed_task_ids) == 2

        after_close = heartbeater.touch_heartbeats([
            HeartbeatTouch(task_id=claimed_active.id, expected_retry_count=claimed_active.retry_count)
        ])
        assert after_close.touched_task_ids == set()
        assert after_close.missed_task_ids == set()

        stored_active = await backend.get_task(claimed_active.id)
        assert stored_active is not None
        assert stored_active.heartbeat_at is not None
        assert stored_active.metadata["progress_detail"] == {"step": 2}
    finally:
        await backend.close()


def _heartbeat_config_for_kind(queue_path: "Path", heartbeat_kind: "str") -> "Any":
    if heartbeat_kind == "sync_sqlite":
        return SqliteConfig(connection_config={"database": str(queue_path), "timeout": 30.0})
    if heartbeat_kind == "custom_aiosqlite":
        return _CustomAiosqliteConfig(connection_config={"database": str(queue_path), "timeout": 30.0})
    return AiosqliteConfig(connection_config={"database": str(queue_path), "timeout": 30.0})


def _run_threaded_heartbeat_while_blocked(
    heartbeater: "ThreadedHeartbeater", touches: "list[HeartbeatTouch]"
) -> "tuple[HeartbeatTouchResult, type[Any] | None, asyncio.AbstractEventLoop | None]":
    started = threading.Event()

    def worker_heartbeat_thread() -> "tuple[HeartbeatTouchResult, type[Any] | None, asyncio.AbstractEventLoop | None]":
        started.set()
        try:
            result = heartbeater.touch_heartbeats(touches)
            detached_type = (
                type(heartbeater._pool_config) if isinstance(heartbeater, _AsyncSQLSpecThreadedHeartbeater) else None
            )
            loop = heartbeater._loop if isinstance(heartbeater, _AsyncSQLSpecThreadedHeartbeater) else None
            return result, detached_type, loop
        finally:
            heartbeater.close()
            heartbeater.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(worker_heartbeat_thread)
        assert started.wait(timeout=5.0)
        return future.result(timeout=5.0)


@pytest.mark.parametrize("heartbeat_kind", ["sync_sqlite", "async_aiosqlite", "custom_aiosqlite"])
async def test_sqlspec_async_threaded_heartbeater_runs_while_event_loop_blocked(
    tmp_path: "Path", heartbeat_kind: "str"
) -> "None":
    """Threaded heartbeater persists fenced heartbeats while the main event loop is blocked."""
    queue_path = tmp_path / f"threaded-{heartbeat_kind}.db"
    main_config = AiosqliteConfig(connection_config={"database": str(queue_path), "timeout": 30.0})
    heartbeat_config = _heartbeat_config_for_kind(queue_path, heartbeat_kind)

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=main_config, heartbeat_pool_config=heartbeat_config)
    )
    await backend.open()
    await backend.create_schema()
    try:
        active_task = await backend.enqueue(f"tasks.blocked_loop_{heartbeat_kind}")
        fenced_task = await backend.enqueue(f"tasks.blocked_loop_fenced_{heartbeat_kind}")
        claimed_active = await backend.claim_task(active_task.id)
        claimed_fenced = await backend.claim_task(fenced_task.id)
        assert claimed_active is not None
        assert claimed_fenced is not None

        heartbeater = backend.open_threaded_heartbeater()
        assert isinstance(heartbeater, ThreadedHeartbeater)
        expected_cls = (
            _SyncSQLSpecThreadedHeartbeater if heartbeat_kind == "sync_sqlite" else _AsyncSQLSpecThreadedHeartbeater
        )
        assert isinstance(heartbeater, expected_cls)

        result, detached_type, observed_loop = _run_threaded_heartbeat_while_blocked(
            heartbeater,
            [
                HeartbeatTouch(
                    task_id=claimed_active.id,
                    expected_retry_count=claimed_active.retry_count,
                    metadata_patch={"progress_detail": {"phase": heartbeat_kind}},
                ),
                HeartbeatTouch(task_id=claimed_fenced.id, expected_retry_count=claimed_fenced.retry_count + 1),
            ],
        )

        assert result.touched_task_ids == {claimed_active.id}
        assert result.missed_task_ids == {claimed_fenced.id}

        if isinstance(heartbeater, _AsyncSQLSpecThreadedHeartbeater):
            assert heartbeater._loop is None
            assert heartbeater._sqlspec is None
            assert observed_loop is not None
            assert observed_loop.is_closed()
            if heartbeat_kind == "custom_aiosqlite":
                assert detached_type is _CustomAiosqliteConfig
                assert heartbeater._pool_config is not heartbeat_config

        stored_active = await backend.get_task(claimed_active.id)
        assert stored_active is not None
        assert stored_active.heartbeat_at is not None
        assert stored_active.metadata["progress_detail"] == {"phase": heartbeat_kind}
    finally:
        await backend.close()


def test_sqlspec_asyncpg_subclass_preserves_type_through_derive_pool() -> "None":
    """AsyncpgConfig subclass preserves its concrete type via derive_pool() for _AsyncSQLSpecThreadedHeartbeater."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    class CustomAsyncpgConfig(AsyncpgConfig):
        pass

    config = CustomAsyncpgConfig(connection_config={"dsn": "postgresql://postgres:postgres@localhost:5432/postgres"})
    detached = _clone_detached_async_pool_config(config)
    assert type(detached) is CustomAsyncpgConfig
    assert detached is not config
    assert getattr(detached, "connection_instance", None) is None

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(sqlspec_config=config, heartbeat_pool_config=config)
    )
    heartbeater = _AsyncSQLSpecThreadedHeartbeater(backend=backend, pool_config=config)
    assert type(heartbeater._pool_config) is CustomAsyncpgConfig


def test_sqlspec_clone_detached_fallback_replaces_only_asyncio_locks() -> "None":
    """Fallback cloning resets connection_instance and asyncio.Lock fields while keeping threading.RLock."""

    class CustomFallbackConfig:
        __slots__ = ("_migration_lock", "_pool_lock", "connection_instance", "is_async")

        def __init__(self) -> "None":
            self.is_async = True
            self.connection_instance = object()
            self._migration_lock = threading.RLock()
            self._pool_lock = asyncio.Lock()

    config = CustomFallbackConfig()
    detached = cast("CustomFallbackConfig", _clone_detached_async_pool_config(cast("Any", config)))
    assert detached is not config
    assert detached.connection_instance is None
    assert detached._migration_lock is config._migration_lock
    assert isinstance(detached._pool_lock, asyncio.Lock)
    assert detached._pool_lock is not config._pool_lock


async def test_sqlspec_postgres_asyncpg_threaded_heartbeater(
    postgres_service: "PostgresService", request: "pytest.FixtureRequest"
) -> "None":
    """Asyncpg main and heartbeat pools run bulk threaded heartbeats and close cleanly."""
    pytest.importorskip("asyncpg")
    from sqlspec.adapters.asyncpg import AsyncpgConfig

    table_name = f"lq_hb_pool_{abs(hash(request.node.nodeid)) % 100000}"

    def make_config() -> "AsyncpgConfig":
        return AsyncpgConfig(
            connection_config={
                "host": postgres_service.host,
                "port": postgres_service.port,
                "user": postgres_service.user,
                "password": postgres_service.password,
                "database": postgres_service.database,
            }
        )

    backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=make_config(), heartbeat_pool_config=make_config(), queue_table_name=table_name
        )
    )
    await backend.open()
    await backend.create_schema()
    try:
        records = [await backend.enqueue(f"tasks.pg_threaded_{i}") for i in range(3)]
        claimed = []
        for record in records:
            item = await backend.claim_task(record.id)
            assert item is not None
            claimed.append(item)

        heartbeater = backend.open_threaded_heartbeater()
        assert isinstance(heartbeater, _AsyncSQLSpecThreadedHeartbeater)

        def run_pg_heartbeats() -> "HeartbeatTouchResult":
            try:
                return heartbeater.touch_heartbeats([
                    HeartbeatTouch(
                        task_id=item.id,
                        expected_retry_count=item.retry_count,
                        metadata_patch={"progress_detail": {"index": index}},
                    )
                    for index, item in enumerate(claimed)
                ])
            finally:
                heartbeater.close()

        with ThreadPoolExecutor(max_workers=1) as executor:
            result = await asyncio.wrap_future(executor.submit(run_pg_heartbeats))

        assert result.touched_task_ids == {item.id for item in claimed}
        assert result.missed_task_ids == set()
        assert heartbeater._loop is None
        assert heartbeater._sqlspec is None
    finally:
        async with backend._session() as driver:
            await driver.execute(f'DROP TABLE IF EXISTS "{table_name}"')
            await driver.commit()
        await backend.close()
