"""SQLSpec queue store factory."""

from typing import TYPE_CHECKING, Any

from litestar_queues.backends.sqlspec.schema import validate_native_uuid_id
from litestar_queues.backends.sqlspec.stores.adbc import AdbcSqliteQueueStore
from litestar_queues.backends.sqlspec.stores.aiomysql import AiomysqlQueueStore
from litestar_queues.backends.sqlspec.stores.aiosqlite import AiosqliteQueueStore
from litestar_queues.backends.sqlspec.stores.arrow_odbc import ArrowOdbcQueueStore
from litestar_queues.backends.sqlspec.stores.asyncmy import AsyncmyQueueStore
from litestar_queues.backends.sqlspec.stores.asyncpg import AsyncpgQueueStore
from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore, _adapter_name, _validate_queue_store_class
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
from litestar_queues.backends.sqlspec.stores.pymssql import PymssqlQueueStore
from litestar_queues.backends.sqlspec.stores.pymysql import PymysqlQueueStore
from litestar_queues.backends.sqlspec.stores.spanner import SpannerQueueStore
from litestar_queues.backends.sqlspec.stores.sqlite import SqliteQueueStore
from litestar_queues.exceptions import QueueConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from litestar_queues.backends.sqlspec._typing import SQLSpecStoreConfig

__all__ = ("create_queue_store",)

_ADAPTER_STORE_TYPES: "dict[str, type[SQLSpecQueueStore]]" = {
    "aiomysql": AiomysqlQueueStore,
    "aiosqlite": AiosqliteQueueStore,
    "asyncmy": AsyncmyQueueStore,
    "asyncpg": AsyncpgQueueStore,
    "arrow_odbc": ArrowOdbcQueueStore,
    "cockroach_asyncpg": CockroachAsyncpgQueueStore,
    "duckdb": DuckDBQueueStore,
    "mssql_python": MssqlPythonQueueStore,
    "psqlpy": PsqlpyQueueStore,
    "pymssql": PymssqlQueueStore,
    "pymysql": PymysqlQueueStore,
    "spanner": SpannerQueueStore,
    "sqlite": SqliteQueueStore,
}
_ADBC_SQLITE_DIALECT = "sqlite"
_ASYNC_OR_SYNC_ADAPTER_NAMES = frozenset({"cockroach_psycopg", "mysqlconnector", "oracledb", "psycopg"})
_SUPPORTED_ADAPTER_NAMES = frozenset(_ADAPTER_STORE_TYPES) | _ASYNC_OR_SYNC_ADAPTER_NAMES | {"adbc"}


def create_queue_store(
    config: "SQLSpecStoreConfig",
    *,
    table_name: "str | None" = None,
    column_map: "Mapping[str, str] | None" = None,
    native_json_columns: "frozenset[str] | None" = None,
    manage_schema: "bool" = True,
    terminal_ttl: "float | None" = None,
    native_uuid_id: "bool" = False,
    queue_store_class: "type[SQLSpecQueueStore] | None" = None,
) -> "SQLSpecQueueStore":
    """Create a queue store for a SQLSpec adapter configuration.

    Returns:
        The queue store implementation for the SQLSpec adapter.
    """
    validated_native_uuid_id = validate_native_uuid_id(native_uuid_id, name="create_queue_store native_uuid_id")
    validated_store_class = _validate_queue_store_class(queue_store_class, name="create_queue_store queue_store_class")
    store_type = _adapter_store_type(config, queue_store_class=validated_store_class)
    kwargs: "dict[str, Any]" = {
        "table_name": table_name,
        "column_map": column_map,
        "native_json_columns": native_json_columns or None,
        "manage_schema": manage_schema,
        "terminal_ttl": terminal_ttl,
    }
    if validated_native_uuid_id:
        kwargs["native_uuid_id"] = True
    return store_type(config, **kwargs)


def _adapter_store_type(
    config: "SQLSpecStoreConfig", *, queue_store_class: "type[SQLSpecQueueStore] | None" = None
) -> "type[SQLSpecQueueStore]":
    if queue_store_class is not None:
        return queue_store_class
    explicit_store = getattr(config, "queue_store_class", None)
    if not isinstance(explicit_store, type):
        explicit_store = getattr(type(config), "queue_store_class", None)
    if isinstance(explicit_store, type) and issubclass(explicit_store, SQLSpecQueueStore):
        return explicit_store

    name = _adapter_name(config)
    if name == "adbc":
        return _adbc_store_type(config)
    if name == "mysqlconnector":
        return _async_or_sync_store_type(
            config, async_store_type=MysqlConnectorAsyncQueueStore, sync_store_type=MysqlConnectorSyncQueueStore
        )
    if name == "oracledb":
        return _async_or_sync_store_type(
            config, async_store_type=OracledbAsyncQueueStore, sync_store_type=OracledbSyncQueueStore
        )
    if name == "psycopg":
        return _async_or_sync_store_type(
            config, async_store_type=PsycopgAsyncQueueStore, sync_store_type=PsycopgSyncQueueStore
        )
    if name == "cockroach_psycopg":
        return _async_or_sync_store_type(
            config, async_store_type=CockroachPsycopgAsyncQueueStore, sync_store_type=CockroachPsycopgSyncQueueStore
        )
    if name in _ADAPTER_STORE_TYPES:
        return _ADAPTER_STORE_TYPES[name]
    if name:
        supported = ", ".join(sorted(_SUPPORTED_ADAPTER_NAMES))
        msg = f"SQLSpec adapter {name!r} is not supported by this queue backend. Supported adapters: {supported}."
        raise QueueConfigurationError(msg)
    return SQLSpecQueueStore


def _adbc_store_type(config: "SQLSpecStoreConfig") -> "type[SQLSpecQueueStore]":
    statement_config = getattr(config, "statement_config", None)
    dialect = str(getattr(statement_config, "dialect", "") or "")
    if dialect == _ADBC_SQLITE_DIALECT:
        return AdbcSqliteQueueStore
    resolved_dialect = dialect or "unknown"
    msg = (
        "SQLSpec ADBC support in this queue backend is limited to the sqlite dialect; "
        f"resolved dialect was {resolved_dialect!r}."
    )
    raise QueueConfigurationError(msg)


def _async_or_sync_store_type(
    config: "SQLSpecStoreConfig",
    *,
    async_store_type: "type[SQLSpecQueueStore]",
    sync_store_type: "type[SQLSpecQueueStore]",
) -> "type[SQLSpecQueueStore]":
    if config.is_async:
        return async_store_type
    return sync_store_type
