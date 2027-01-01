"""Advanced Alchemy backend configuration and notification-listener tests."""

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from tests.helpers._timing import wait_until

pytest.importorskip("advanced_alchemy")
pytest.importorskip("sqlalchemy")

from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig
from advanced_alchemy.extensions.litestar.plugins.init.config.engine import EngineConfig

from litestar_queues.backends.advanced_alchemy import (
    QueueEventHistoryModel,
    QueueTaskModel,
    SQLAlchemyBackend,
    SQLAlchemyBackendConfig,
)
from litestar_queues.backends.advanced_alchemy._notifications import (
    _AsyncpgNotificationListener,
    _PsycopgNotificationListener,
)
from litestar_queues.backends.advanced_alchemy.repository import (
    _MAX_MODEL_SUBCLASS_CACHE,
    _build_model_subclass,
    _cached_model_subclass,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable


def test_advanced_alchemy_config_defaults_to_singular_queue_task_model() -> "None":
    """Default Advanced Alchemy config should use the built-in queue task model."""
    from litestar_queues.backends.advanced_alchemy import QueueTaskModel, SQLAlchemyBackendConfig

    config = SQLAlchemyBackendConfig()

    assert config.model_class is QueueTaskModel
    assert QueueTaskModel.__tablename__ == "queue_task"


def test_create_notification_listener_selects_driver_specific_listener() -> "None":
    """The factory dispatches on the exact SQLAlchemy driver name."""
    from litestar_queues.backends.advanced_alchemy._notifications import (
        SUPPORTED_NOTIFY_DRIVERS,
        _AsyncpgNotificationListener,
        _PsycopgNotificationListener,
        create_notification_listener,
    )

    asyncpg_listener = create_notification_listener(
        connection_string="postgresql+asyncpg://user:secret@localhost/db", channel="lq"
    )
    psycopg_listener = create_notification_listener(
        connection_string="postgresql+psycopg://user:secret@localhost/db", channel="lq"
    )

    assert isinstance(asyncpg_listener, _AsyncpgNotificationListener)
    assert isinstance(psycopg_listener, _PsycopgNotificationListener)
    assert frozenset({"postgresql+asyncpg", "postgresql+psycopg"}) == SUPPORTED_NOTIFY_DRIVERS


def test_create_notification_listener_rejects_unsupported_driver_without_leaking_secret() -> "None":
    from litestar_queues.backends.advanced_alchemy._notifications import create_notification_listener
    from litestar_queues.exceptions import QueueConfigurationError

    with pytest.raises(QueueConfigurationError) as exc_info:
        create_notification_listener(connection_string="mysql+asyncmy://user:secret@localhost/db", channel="lq")

    assert "secret" not in str(exc_info.value)


class _FakeAsyncpgConnection:
    """Minimal asyncpg connection double for listener lifecycle tests."""

    __slots__ = ("added", "closed", "removed")

    def __init__(self) -> "None":
        self.added: "list[tuple[str, Callable[..., None]]]" = []
        self.removed: "list[tuple[str, Callable[..., None]]]" = []
        self.closed = False

    def is_closed(self) -> "bool":
        return self.closed

    async def add_listener(self, channel: "str", callback: "Callable[..., None]") -> "None":
        self.added.append((channel, callback))

    async def remove_listener(self, channel: "str", callback: "Callable[..., None]") -> "None":
        self.removed.append((channel, callback))

    async def close(self) -> "None":
        self.closed = True


@pytest.mark.anyio
async def test_asyncpg_listener_retains_one_read_across_timeouts() -> "None":
    from litestar_queues.backends.advanced_alchemy._notifications import _AsyncpgNotificationListener

    connections: "list[_FakeAsyncpgConnection]" = []

    class _FakeConnectListener(_AsyncpgNotificationListener):
        async def _connect(self) -> "_FakeAsyncpgConnection":
            connection = _FakeAsyncpgConnection()
            connections.append(connection)
            return connection

    listener = _FakeConnectListener(dsn="postgresql://ignored/db", channel="lq")

    assert await listener.wait(timeout=0.01) is False
    assert await listener.wait(timeout=0.01) is False
    assert _has_pending(listener) is True
    assert len(connections) == 1
    assert len(connections[0].added) == 1

    listener._handle_notification(connections[0], 0, "lq", "tasks")
    assert await listener.wait(timeout=0.01) is True
    assert _has_pending(listener) is False
    assert len(connections[0].added) == 1
    assert await listener.wait(timeout=0.01) is False

    await listener.close()
    assert _has_pending(listener) is False
    assert connections[0].closed is True
    assert len(connections[0].removed) == 1


class _FakePumpError(Exception):
    """Stand-in for a psycopg OperationalError raised by a dropped pump."""


class _FakePsycopgConnection:
    """Minimal psycopg ``AsyncConnection`` double for listener lifecycle tests."""

    __slots__ = ("_auto_deliver", "_fail", "_signal", "autocommit", "closed", "executed")

    def __init__(self, *, fail_pump: "bool" = False, auto_deliver: "bool" = False) -> "None":
        self.autocommit = False
        self.closed = False
        self.executed: "list[str]" = []
        self._auto_deliver = auto_deliver
        self._fail = fail_pump
        self._signal = __import__("asyncio").Event()

    async def execute(self, statement: "Any") -> "None":
        self.executed.append(statement.as_string(None))

    async def notifies(
        self, *, timeout: "float | None" = None, stop_after: "int | None" = None
    ) -> "AsyncIterator[Any]":
        if self._fail:
            msg = "connection lost"
            raise _FakePumpError(msg)
        if not self._auto_deliver:
            await self._signal.wait()
            self._signal.clear()
        yield object()

    async def close(self) -> "None":
        self.closed = True

    def deliver(self) -> "None":
        self._signal.set()


def _psycopg_connect_factory(
    connections: "list[_FakePsycopgConnection]", *specs: "dict[str, bool]"
) -> "Callable[..., Any]":
    """Return a fake ``AsyncConnection.connect`` yielding fakes per ``specs``."""

    async def connect(conninfo: "str", *, autocommit: "bool" = False, **_kwargs: "Any") -> "_FakePsycopgConnection":
        spec = specs[len(connections)] if len(connections) < len(specs) else {}
        connection = _FakePsycopgConnection(
            fail_pump=spec.get("fail_pump", False), auto_deliver=spec.get("auto_deliver", False)
        )
        connection.autocommit = autocommit
        connections.append(connection)
        return connection

    return connect


@pytest.mark.anyio
async def test_psycopg_listener_opens_autocommit_and_composes_safe_identifier(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    import psycopg

    from litestar_queues.backends.advanced_alchemy._notifications import _PsycopgNotificationListener

    connections: "list[_FakePsycopgConnection]" = []
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_psycopg_connect_factory(connections)))

    listener = _PsycopgNotificationListener(conninfo="postgresql://user:secret@localhost/db", channel="lq-notify")
    await listener.start()

    assert len(connections) == 1
    assert connections[0].autocommit is True
    assert connections[0].executed == ['LISTEN "lq-notify"']


@pytest.mark.anyio
async def test_psycopg_listener_retains_one_pump_across_timeouts(monkeypatch: "pytest.MonkeyPatch") -> "None":
    import psycopg

    from litestar_queues.backends.advanced_alchemy._notifications import _PsycopgNotificationListener

    connections: "list[_FakePsycopgConnection]" = []
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_psycopg_connect_factory(connections)))

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")

    assert await listener.wait(timeout=0.01) is False
    assert await listener.wait(timeout=0.01) is False
    assert _has_pending(listener) is True
    assert len(connections) == 1
    assert connections[0].executed == ['LISTEN "lq"']

    connections[0].deliver()
    assert await listener.wait(timeout=0.5) is True
    assert _has_pending(listener) is False
    assert len(connections) == 1

    await listener.close()
    assert _has_pending(listener) is False
    assert connections[0].closed is True
    assert connections[0].executed[-1] == 'UNLISTEN "lq"'


@pytest.mark.anyio
async def test_psycopg_listener_reconnects_and_relistens_after_pump_failure(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    import psycopg

    from litestar_queues.backends.advanced_alchemy._notifications import _PsycopgNotificationListener

    connections: "list[_FakePsycopgConnection]" = []
    monkeypatch.setattr(
        psycopg.AsyncConnection,
        "connect",
        staticmethod(_psycopg_connect_factory(connections, {"fail_pump": True}, {"auto_deliver": True})),
    )

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")

    assert await listener.wait(timeout=0.5) is False
    assert connections[0].closed is True
    assert _has_pending(listener) is False

    assert await listener.wait(timeout=0.5) is True
    assert len(connections) == 2
    assert connections[1].executed[0] == 'LISTEN "lq"'
    assert connections[1].closed is False

    await listener.close()


@pytest.mark.anyio
async def test_psycopg_listener_missing_dependency_raises_only_when_path_used(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    import importlib

    from litestar_queues.backends.advanced_alchemy import _notifications
    from litestar_queues.exceptions import MissingDependencyError

    real_import_module = importlib.import_module

    def blocked_import(name: "str") -> "Any":
        if name == "psycopg" or name.startswith("psycopg."):
            msg = f"No module named {name!r}"
            raise ModuleNotFoundError(msg, name=name)
        return real_import_module(name)

    monkeypatch.setattr(_notifications, "import_module", blocked_import)

    listener = _notifications.create_notification_listener(
        connection_string="postgresql+psycopg://user:secret@localhost/db", channel="lq"
    )

    with pytest.raises(MissingDependencyError) as exc_info:
        await listener.start()

    message = str(exc_info.value)
    assert "psycopg" in message
    assert "litestar-queues[psycopg]" not in message
    assert "secret" not in message
    assert "postgresql://" not in message


@pytest.mark.anyio
async def test_psycopg_listener_double_close_and_partial_setup_leave_no_state(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    import psycopg

    from litestar_queues.backends.advanced_alchemy._notifications import _PsycopgNotificationListener

    connections: "list[_FakePsycopgConnection]" = []
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_psycopg_connect_factory(connections)))

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")
    await listener.wait(timeout=0.01)
    assert _has_pending(listener) is True

    await listener.close()
    await listener.close()
    assert _has_pending(listener) is False
    assert listener._connection is None
    assert connections[0].closed is True

    failing: "list[_FakePsycopgConnection]" = []

    class _FailingListenConnection(_FakePsycopgConnection):
        __slots__ = ()

        async def execute(self, statement: "Any") -> "None":
            msg = "listen failed"
            raise _FakePumpError(msg)

    async def failing_connect(
        conninfo: "str", *, autocommit: "bool" = False, **_kwargs: "Any"
    ) -> "_FakePsycopgConnection":
        connection = _FailingListenConnection()
        connection.autocommit = autocommit
        failing.append(connection)
        return connection

    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(failing_connect))
    partial = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")
    with pytest.raises(_FakePumpError):
        await partial.start()

    assert partial._connection is None
    assert _has_pending(partial) is False
    assert failing[0].closed is True


@pytest.mark.anyio
async def test_psycopg_listener_cancel_during_wait_retains_read_then_close_cleans_up(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    import asyncio

    import psycopg

    from litestar_queues.backends.advanced_alchemy._notifications import _PsycopgNotificationListener

    connections: "list[_FakePsycopgConnection]" = []
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(_psycopg_connect_factory(connections)))

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")
    waiter = asyncio.ensure_future(listener.wait(timeout=None))
    await wait_until(lambda: _has_pending(listener), message="notification read was not retained")
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    assert _has_pending(listener) is True
    assert len(connections) == 1
    assert connections[0].closed is False

    await listener.close()
    assert _has_pending(listener) is False
    assert connections[0].closed is True


def _has_pending(listener: "Any") -> "bool":
    return bool(listener._pending_read.has_pending)


@pytest.mark.parametrize(("server_version", "expected_ddl"), [((19, 0, 0), "BLOB"), ((23, 26, 0), "JSON")])
@pytest.mark.parametrize(
    ("model_cls", "attr_name", "value"),
    [
        (QueueTaskModel, "args_json", []),
        (QueueTaskModel, "args_json", [1, "two", {"nested": True}]),
        (QueueTaskModel, "kwargs_json", {"account_id": "acct-1"}),
        (QueueTaskModel, "metadata_json", {"interruptions": 1}),
        (QueueTaskModel, "result_json", "ok"),
        (QueueTaskModel, "result_json", "123"),
        (QueueTaskModel, "result_json", 42),
        (QueueTaskModel, "result_json", None),
        (QueueEventHistoryModel, "detail_json", {"nested": {"value": [1, 2]}}),
    ],
)
def test_advanced_alchemy_oracle_jsonb_round_trips_without_double_encoding(
    server_version: "tuple[int, int, int]", expected_ddl: "str", model_cls: "Any", attr_name: "str", value: "Any"
) -> "None":
    """Queue models bind and decode JsonB values in a single pass across Oracle 19c and 26ai."""
    pytest.importorskip("oracledb")
    config = SQLAlchemyAsyncConfig(
        connection_string="oracle+oracledb_async://scott:tiger@localhost:1521/?service_name=freepdb1"
    )
    dialect = config.get_engine().dialect
    dialect.server_version_info = server_version

    column_type = getattr(model_cls, attr_name).property.columns[0].type
    assert column_type.compile(dialect=dialect) == expected_ddl

    dialect_impl = column_type.dialect_impl(dialect)
    bind_processor = dialect_impl.bind_processor(dialect)
    result_processor = dialect_impl.result_processor(dialect, None)
    assert bind_processor is not None
    assert result_processor is not None

    bound = bind_processor(value)
    decoded = result_processor(bound)
    assert decoded == value
    assert type(decoded) is type(value)


@pytest.mark.anyio
async def test_asyncpg_listener_closes_connection_when_add_listener_fails() -> "None":
    connections: "list[_FakeAsyncpgConnection]" = []

    class _FailingAddListenerConnection(_FakeAsyncpgConnection):
        __slots__ = ()

        async def add_listener(self, channel: "str", callback: "Callable[..., None]") -> "None":
            msg = "add_listener failed"
            raise _FakePumpError(msg)

    class _FakeConnectListener(_AsyncpgNotificationListener):
        async def _connect(self) -> "_FakeAsyncpgConnection":
            connection = _FailingAddListenerConnection()
            connections.append(connection)
            return connection

    listener = _FakeConnectListener(dsn="postgresql://ignored/db", channel="lq")
    with pytest.raises(_FakePumpError, match="add_listener failed"):
        await listener.start()

    assert listener._connection is None
    assert connections[0].closed is True


@pytest.mark.parametrize("listener_kind", ["asyncpg", "psycopg"])
@pytest.mark.anyio
async def test_notification_listener_close_closes_connection_on_cancelled_unsubscribe(listener_kind: "str") -> "None":
    if listener_kind == "asyncpg":

        class _CancelledAsyncpgConnection(_FakeAsyncpgConnection):
            __slots__ = ()

            async def remove_listener(self, channel: "str", callback: "Callable[..., None]") -> "None":
                raise asyncio.CancelledError

        connection: "Any" = _CancelledAsyncpgConnection()
        listener: "Any" = _AsyncpgNotificationListener(dsn="postgresql://ignored/db", channel="lq")
    else:

        class _CancelledPsycopgConnection(_FakePsycopgConnection):
            __slots__ = ()

            async def execute(self, statement: "Any") -> "None":
                raise asyncio.CancelledError

        connection = _CancelledPsycopgConnection()
        listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")

    listener._connection = connection
    with pytest.raises(asyncio.CancelledError):
        await listener.close()

    assert listener._connection is None
    assert connection.closed is True


@pytest.mark.anyio
async def test_psycopg_listener_read_one_returns_false_when_notifies_empty() -> "None":
    class _EmptyPsycopgConnection(_FakePsycopgConnection):
        __slots__ = ()

        async def notifies(
            self, *, timeout: "float | None" = None, stop_after: "int | None" = None
        ) -> "AsyncIterator[Any]":
            for _ in ():
                yield object()

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")
    listener._connection = _EmptyPsycopgConnection()

    assert await listener._read_one() is False


def test_create_notification_listener_forwards_connect_args_and_backend_caches_driver() -> "None":
    sqlalchemy_config = SQLAlchemyAsyncConfig(
        connection_string="postgresql+asyncpg://user:secret@localhost/db",
        engine_config=EngineConfig(connect_args={"ssl": "require"}),
    )
    backend = SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config))

    listener = backend._create_notification_listener()
    assert isinstance(listener, _AsyncpgNotificationListener)
    assert listener._connect_args == {"ssl": "require"}
    assert backend._driver_name() == "postgresql+asyncpg"
    assert backend._driver_name_resolved is True
    assert backend._driver_name() == "postgresql+asyncpg"


def test_driver_name_resolves_from_engine_instance_without_connection_string() -> "None":
    engine_source = SQLAlchemyAsyncConfig(connection_string="sqlite+aiosqlite:///:memory:")
    engine = engine_source.get_engine()
    sqlalchemy_config = SQLAlchemyAsyncConfig(engine_instance=engine)
    backend = SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config))

    assert backend._driver_name() == "sqlite+aiosqlite"
    assert backend._driver_name_resolved is True


def test_notification_listener_and_driver_name_for_engine_instance_and_empty_config() -> "None":
    engine_source = SQLAlchemyAsyncConfig(connection_string="postgresql+asyncpg://user:secret@localhost/db")
    engine = engine_source.get_engine()
    engine_config = SQLAlchemyAsyncConfig(engine_instance=engine)
    backend = SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=engine_config))

    listener = backend._create_notification_listener()
    assert isinstance(listener, _AsyncpgNotificationListener)

    empty_backend = SQLAlchemyBackend(backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=SQLAlchemyAsyncConfig()))
    assert empty_backend._driver_name() is None
    assert empty_backend._driver_name_resolved is False


@pytest.mark.parametrize(
    ("listener_kind", "module_name", "connect_args", "expected_kwargs"),
    [
        (
            "asyncpg",
            "asyncpg",
            {
                "async_creator_fn": object(),
                "prepared_statement_cache_size": 0,
                "prepared_statement_name_func": object(),
                "dsn": "postgresql://override",
                "ssl": "require",
            },
            {"dsn": "postgresql://ignored/db", "ssl": "require"},
        ),
        (
            "psycopg",
            "psycopg",
            {"async_creator_fn": object(), "conninfo": "postgresql://override", "connect_timeout": 5},
            {"connect_timeout": 5, "autocommit": True},
        ),
    ],
)
@pytest.mark.anyio
async def test_notification_listener_strips_sqlalchemy_only_connect_args(
    monkeypatch: "pytest.MonkeyPatch",
    listener_kind: "str",
    module_name: "str",
    connect_args: "dict[str, Any]",
    expected_kwargs: "dict[str, Any]",
) -> "None":
    captured: "list[tuple[tuple[Any, ...], dict[str, Any]]]" = []

    async def fake_connect(*args: "Any", **kwargs: "Any") -> "object":
        captured.append((args, kwargs))
        return object()

    class _FakeAsyncConnection:
        connect = staticmethod(fake_connect)

    fake_module = type(
        "FakeDriver", (), {"connect": staticmethod(fake_connect), "AsyncConnection": _FakeAsyncConnection}
    )
    monkeypatch.setattr(
        "litestar_queues.backends.advanced_alchemy._notifications.import_module",
        lambda name: fake_module if name == module_name else None,
    )
    listener: "Any" = (
        _AsyncpgNotificationListener(dsn="postgresql://ignored/db", channel="lq", connect_args=connect_args)
        if listener_kind == "asyncpg"
        else _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq", connect_args=connect_args)
    )

    await listener._connect()

    expected_args = () if listener_kind == "asyncpg" else ("postgresql://ignored/db",)
    assert captured == [(expected_args, expected_kwargs)]


@pytest.mark.anyio
async def test_asyncpg_listener_wakes_and_reconnects_on_termination() -> "None":
    class _TerminatingAsyncpgConnection(_FakeAsyncpgConnection):
        __slots__ = ("termination_callbacks",)

        def __init__(self) -> "None":
            super().__init__()
            self.termination_callbacks: "list[Callable[[Any], None]]" = []

        def add_termination_listener(self, callback: "Callable[[Any], None]") -> "None":
            self.termination_callbacks.append(callback)

        def remove_termination_listener(self, callback: "Callable[[Any], None]") -> "None":
            if callback in self.termination_callbacks:
                self.termination_callbacks.remove(callback)

        def terminate(self) -> "None":
            self.closed = True
            for callback in tuple(self.termination_callbacks):
                callback(self)

    connections: "list[_TerminatingAsyncpgConnection]" = []

    class _FakeConnectListener(_AsyncpgNotificationListener):
        async def _connect(self) -> "_TerminatingAsyncpgConnection":
            connection = _TerminatingAsyncpgConnection()
            connections.append(connection)
            return connection

    listener = _FakeConnectListener(dsn="postgresql://ignored/db", channel="lq")
    wait_task = asyncio.create_task(listener.wait(timeout=5.0))
    await asyncio.sleep(0)
    assert len(connections) == 1
    connections[0].terminate()

    assert await wait_task is False
    assert await listener.wait(timeout=0.01) is False
    assert len(connections) == 2
    await listener.close()


def test_cached_model_subclass_reuses_and_bounds_cache() -> "None":
    class _Base:
        pass

    _build_model_subclass.cache_clear()
    first_model = type("DynamicModel0", (), {})
    first_sub = _cached_model_subclass(_Base, first_model, {"model_type": first_model})
    assert _cached_model_subclass(_Base, first_model, {"model_type": first_model}) is first_sub

    for idx in range(1, _MAX_MODEL_SUBCLASS_CACHE + 5):
        model = type(f"DynamicModel{idx}", (), {})
        _cached_model_subclass(_Base, model, {"model_type": model})

    info = _build_model_subclass.cache_info()
    assert info.currsize == _MAX_MODEL_SUBCLASS_CACHE
    assert _cached_model_subclass(_Base, first_model, {"model_type": first_model}) is not first_sub
    _build_model_subclass.cache_clear()


@pytest.mark.anyio
async def test_psycopg_listener_wait_returns_false_when_pending_read_is_cancelled() -> "None":
    read_started = asyncio.Event()

    class _BlockingPsycopgConnection:
        __slots__ = ("closed",)

        def __init__(self) -> "None":
            self.closed = False

        async def execute(self, statement: "Any") -> "None":
            del statement

        async def notifies(
            self, *, timeout: "float | None" = None, stop_after: "int | None" = None
        ) -> "AsyncIterator[Any]":
            del timeout, stop_after
            read_started.set()
            await asyncio.Event().wait()
            yield object()

        async def close(self) -> "None":
            self.closed = True

    listener = _PsycopgNotificationListener(conninfo="postgresql://ignored/db", channel="lq")
    listener._connection = _BlockingPsycopgConnection()

    wait_task = asyncio.create_task(listener.wait(timeout=5.0))
    await asyncio.wait_for(read_started.wait(), timeout=1.0)
    await listener.close()

    assert await asyncio.wait_for(wait_task, timeout=1.0) is False
