"""Shared SQLSpec queue store primitives."""

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from importlib.util import find_spec
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast
from uuid import UUID

from sqlglot import exp
from sqlglot.dialects import Dialect
from sqlspec import sql
from sqlspec.data_dictionary import get_dialect_config
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.text import quote_backtick_identifier, quote_identifier, split_qualified_identifier

from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.backends.sqlspec._typing import _resolve_config_adapter_name
from litestar_queues.backends.sqlspec.schema import (
    _TASK_COLUMN_SPECS,
    DEFAULT_TABLE_NAME,
    QUEUE_EXTENSION_NAME,
    resolve_column_map,
    validate_native_json_columns,
    validate_native_uuid_id,
    validate_positive_finite_float,
    validate_table_name,
)
from litestar_queues.exceptions import QueueConfigurationError

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from sqlspec.builder import CreateIndex, CreateTable, Delete, DropIndex, DropTable, Insert, Select, Update
    from sqlspec.data_dictionary import DialectConfig

    from litestar_queues.backends.sqlspec._typing import DatetimeParam, SQLSpecStoreConfig
    from litestar_queues.models import TaskStatus

__all__ = ("BulkHeartbeatStatement", "SQLSpecQueueStore")

_TASK_COLUMNS = tuple(name for name, *_ in _TASK_COLUMN_SPECS)
_DUE_STATUSES = ("pending", "scheduled")
_MAX_REPAIR_INDEX_LENGTH = 63
_MAX_BULK_HEARTBEAT_CACHE_BATCH_SIZE = 128
_MAX_CACHED_SQL_ENTRIES = 64
_BOUNDED_INDEX_SUFFIXES = frozenset({"dispatch_repair", "created", "list"})
_SQLGLOT_DIALECT_ALIASES: "dict[str, str]" = {
    "cockroachdb": "postgres",
    "mariadb": "mysql",
    "mssql": "tsql",
    "postgresql": "postgres",
}


@dataclass(frozen=True, slots=True)
class BulkHeartbeatStatement:
    """Raw SQL and parameters for a store-specific bulk heartbeat update."""

    sql: str
    """Parametrized SQL statement for updating running task heartbeats."""

    parameters: dict[str, Any] | list[Any]
    """Bound parameter mapping or sequence for ``sql``."""


class SQLSpecQueueStore:
    """Base SQLSpec queue statement store."""

    __slots__ = (
        "_cached_sql",
        "_column_map",
        "_config",
        "_manage_schema",
        "_native_json_columns",
        "_native_uuid_id",
        "_supports_for_update",
        "_supports_skip_locked",
        "_table_name",
        "_terminal_ttl",
    )

    data_dictionary_dialect: "ClassVar[str | None]" = None
    identifier_quote_style: 'ClassVar[Literal["double", "backtick", "none"]]' = "double"
    claim_select_stream_chunk_size: "ClassVar[int | None]" = None
    select_stream_chunk_size: "ClassVar[int | None]" = None
    skip_explicit_begin: "ClassVar[bool]" = False
    skip_cleanup_rollback: "ClassVar[bool]" = False
    supports_bulk_touch_heartbeats: "ClassVar[bool]" = False
    supports_bulk_touch_skip_locked: "ClassVar[bool]" = False
    auto_native_json_columns: "ClassVar[frozenset[str]]" = frozenset()
    bind_datetime_as_text: "ClassVar[bool]" = False
    bind_datetime_as_naive_utc: "ClassVar[bool]" = False
    supports_dml_returning: "ClassVar[bool]" = False
    supports_returning_claim: "ClassVar[bool]" = False
    supports_combined_expiry_claim: "ClassVar[bool]" = False
    supports_native_uuid_id: "ClassVar[bool]" = True
    bind_native_uuid_id: "ClassVar[bool]" = False
    result_json_not_null: "ClassVar[bool]" = True

    def __init__(
        self,
        config: "SQLSpecStoreConfig",
        *,
        table_name: "str | None" = None,
        column_map: "Mapping[str, str] | None" = None,
        native_json_columns: "frozenset[str] | None" = None,
        manage_schema: "bool" = True,
        terminal_ttl: "float | None" = None,
        native_uuid_id: "bool" = False,
    ) -> "None":
        self._config = config
        self._native_uuid_id = validate_native_uuid_id(native_uuid_id, name="SQLSpecQueueStore native_uuid_id")
        if self._native_uuid_id and not type(self).supports_native_uuid_id:
            msg = f"{type(self).__name__} does not support native_uuid_id=True."
            raise QueueConfigurationError(msg)
        self._table_name = _configured_table_name(config, table_name)
        extension = config.extension_config or {}
        settings = cast("Mapping[str, Any]", extension.get(QUEUE_EXTENSION_NAME, {}) or {})
        configured_map = cast("Mapping[str, str] | None", settings.get("column_map"))
        self._column_map = resolve_column_map(column_map if column_map is not None else configured_map)
        configured = validate_native_json_columns(native_json_columns or frozenset())
        self._native_json_columns = configured | type(self).auto_native_json_columns
        self._manage_schema = manage_schema
        raw_ttl = terminal_ttl if terminal_ttl is not None else settings.get("terminal_ttl")
        self._terminal_ttl: "float | None" = (
            validate_positive_finite_float(raw_ttl, name="SQLSpecQueueStore terminal_ttl")
            if raw_ttl is not None
            else None
        )
        self._cached_sql: "dict[str, str]" = {}
        self._supports_for_update = False
        self._supports_skip_locked = False

    @property
    def table_name(self) -> "str":
        """Configured queue table name."""
        return self._table_name

    @property
    def terminal_ttl(self) -> "float | None":
        """Configured retention window in seconds for terminal rows, if any."""
        return self._terminal_ttl

    @property
    def dialect_name(self) -> "str | None":
        """SQLSpec dialect configured for this store."""
        statement_config = getattr(self._config, "statement_config", None)
        dialect = getattr(statement_config, "dialect", None)
        return str(dialect) if dialect is not None else None

    @property
    def requires_locking_capability_probe(self) -> "bool":
        """Whether this dialect has row-locking paths requiring live resolution."""
        dialect = self._dialect_config()
        return dialect is not None and dialect.get_feature_flag("supports_for_update") is not False

    def set_locking_capabilities(self, *, for_update: "bool", skip_locked: "bool") -> "None":
        """Cache connected-server capabilities and invalidate rendered statements."""
        self._supports_for_update = for_update
        self._supports_skip_locked = for_update and skip_locked
        self._cached_sql.clear()

    @property
    def supports_for_update(self) -> "bool":
        """Whether the opened backend resolved row-locking support."""
        return self._supports_for_update

    @property
    def supports_skip_locked(self) -> "bool":
        """Whether the opened backend resolved skip-locked row support."""
        return self._supports_skip_locked

    @property
    def supports_native_bulk_ingest(self) -> "bool":
        """Whether the adapter can ingest records via the native Arrow import path.

        Gated on the SQLSpec config's ``supports_native_arrow_import`` ClassVar
        (asyncpg COPY, MySQL/Oracle executemany-Arrow, or DuckDB zero-copy)
        *and* ``pyarrow`` being importable,
        since ``load_from_records`` normalizes rows through an Arrow table.
        Adapters without the capability fall back to the universal
        ``execute_many`` bulk tier, so this only ever upgrades throughput.
        """
        if not getattr(type(self._config), "supports_native_arrow_import", False):
            return False
        return find_spec("pyarrow") is not None

    def serialize_id(self, value: "UUID | str") -> "UUID | str":
        """Shape a task ID bind parameter for this store's column type and driver.

        Returns:
            A ``UUID`` instance for stores that bind native UUID parameters,
            otherwise the string representation.
        """
        if self._native_uuid_id and type(self).bind_native_uuid_id:
            return UUID(value) if isinstance(value, str) else value
        return str(value)

    def sqlglot_dialect(self) -> "str | None":
        """Return the SQLGlot dialect name compatible with ``SchemaTarget.from_ddl``."""
        dialect = self._data_dictionary_dialect_name()
        if dialect is None:
            return None
        lowered = dialect.lower()
        return _SQLGLOT_DIALECT_ALIASES.get(lowered, lowered)

    def create_table_statement(self) -> "str":
        """Return the table-only ``CREATE TABLE`` statement, or empty string when unmanaged."""
        if not self._manage_schema:
            return ""
        return self._create_table_sql()

    def companion_indexes(self) -> "tuple[tuple[str, str], ...]":
        """Return ``(index_name, create_sql)`` pairs for non-table indexes."""
        if not self._manage_schema:
            return ()
        return self._companion_index_specs()

    def companion_index_columns(self) -> "Mapping[str, tuple[str, ...]]":
        """Return optional canonical column-order tuples keyed by companion index name."""
        return {}

    def prepare_schema_sync(self, driver: "Any") -> "None":
        """Prepare dialect capabilities using a synchronous driver prior to DDL inspection."""

    async def prepare_schema_async(self, driver: "Any") -> "None":
        """Prepare dialect capabilities using an asynchronous driver prior to DDL inspection."""

    def reconcile_storage_options_sync(self, driver: "Any") -> "None":
        """Reconcile dialect-specific table storage options on a synchronous driver."""

    async def reconcile_storage_options_async(self, driver: "Any") -> "None":
        """Reconcile dialect-specific table storage options on an asynchronous driver."""

    def create_statements(self) -> "list[str]":
        """Return statements that create the queue table and indexes."""
        if not self._manage_schema:
            return []
        return [self.create_table_statement(), *(stmt for _, stmt in self.companion_indexes())]

    def drop_statements(self) -> "list[str]":
        """Return statements that drop queue artifacts."""
        if not self._manage_schema:
            return []
        return [
            self._drop_index_statement("list"),
            self._drop_index_statement("created"),
            self._drop_index_statement("dispatch_repair"),
            self._drop_index_statement("heartbeat"),
            self._drop_index_statement("pending"),
            self._to_sql(sql.drop_table(self.table_name).if_exists()),
        ]

    def insert_task(self, values: "dict[str, Any]") -> "Insert":
        """Return an INSERT statement for a queued task."""
        mapped_values = self._mapped_values(values)
        return sql.insert(self.table_name).columns(*mapped_values.keys()).values(**mapped_values)

    def insert_tasks_template(self) -> "str":
        """Return a parametrized multi-row INSERT for ``driver.execute_many``.

        The template carries one named placeholder per physical column so a
        sequence of ``bulk_values`` rows can be batched in a single
        ``execute_many`` call. Identifiers are quoted per the store dialect.
        """

        def build() -> "str":
            columns = [self._col(canonical) for canonical in _TASK_COLUMNS]
            quoted_columns = ", ".join(self._quote_identifier(column) for column in columns)
            placeholders = ", ".join(f":{column}" for column in columns)
            return f"INSERT INTO {self._quoted_table_name()} ({quoted_columns}) VALUES ({placeholders})"  # noqa: S608

        return self._cached("insert_tasks_template", build)

    def bulk_values(self, rows: "Sequence[dict[str, Any]]") -> "list[dict[str, Any]]":
        """Return column-mapped parameter rows for bulk insert.

        Shared by the ``execute_many`` template path and the native
        ``load_from_records`` Arrow path; both consume physical-column keys.
        JSON serialization is already applied upstream by the backend.

        Columns are emitted in ``_TASK_COLUMNS`` (CREATE TABLE) order.
        This ordering is mandatory: the native Arrow ingest path inserts
        positionally on some adapters (DuckDB runs
        ``INSERT INTO t SELECT * FROM arrow``), so an Arrow column order that
        differs from the table DDL silently lands each value in the wrong
        column. Name-binding adapters (asyncpg COPY, SQLite) are order-immune,
        which is exactly why a column scramble can pass on one adapter and
        fail on another.
        """
        return [{self._col(column): row[column] for column in _TASK_COLUMNS} for row in rows]

    def _cached(self, key: "str", build: "Callable[[], str]") -> "str":
        cached = self._cached_sql.get(key)
        if cached is None:
            cached = build()
            self._cached_sql[key] = cached
        return cached

    def _returning_columns_sql(self) -> "str":
        return ", ".join(self._returning_column(canonical) for canonical in _TASK_COLUMNS)

    def _returning_column(self, canonical: "str") -> "str":
        column = self._quoted_col(canonical)
        if self._col(canonical) == canonical:
            return column
        return f"{column} AS {self._quote_identifier(canonical)}"

    def _prefixed_returning_columns_sql(self, alias: "str") -> "str":
        parts: "list[str]" = []
        for canonical in _TASK_COLUMNS:
            column = f"{alias}.{self._quoted_col(canonical)}"
            if self._col(canonical) == canonical:
                parts.append(column)
            else:
                parts.append(f"{column} AS {self._quote_identifier(canonical)}")
        return ", ".join(parts)

    def insert_returning_sql(self) -> "str":
        """Return a cached single-row ``INSERT ... RETURNING`` for the hot enqueue path.

        Returns:
            A parametrized ``INSERT ... VALUES (...) RETURNING`` statement.
        """

        def build() -> "str":
            columns = [self._col(canonical) for canonical in _TASK_COLUMNS]
            quoted = ", ".join(self._quote_identifier(column) for column in columns)
            placeholders = ", ".join(f":{column}" for column in columns)
            return (
                f"INSERT INTO {self._quoted_table_name()} ({quoted}) "  # noqa: S608
                f"VALUES ({placeholders}) RETURNING {self._returning_columns_sql()}"
            )

        return self._cached("insert_returning", build)

    def _claim_order_sql(self, *, alias: "str" = "") -> "str":
        """Return the canonical claim ordering, optionally prefixed with a table alias."""
        prefix = f"{alias}." if alias else ""
        return (
            f"{prefix}{self._quoted_col('priority')} DESC, {prefix}{self._quoted_col('queued_at')} ASC, "
            f"{prefix}{self._quoted_col('created_at')} ASC, {prefix}{self._quoted_col('id')} ASC"
        )

    def _capped_candidate_ctes_sql(self, *, cap_count: "int", where: "str") -> "str":
        """Return ``caps``/``ranked``/``picked`` CTE text applying per-queue claim caps.

        PostgreSQL rejects ``FOR UPDATE`` in a query level that contains a window
        function, so ranking happens here and the caller locks the picked ids in a
        separate stage.

        Returns:
            Comma-terminated CTE definitions ending with the ``picked`` CTE.
        """
        table = self._quoted_table_name()
        id_col = self._quoted_col("id")
        queue_col = self._quoted_col("queue")
        cap_rows = ", ".join(
            f"(CAST(:qc_queue_{index} AS {self._indexed_text_type()}), CAST(:qc_cap_{index} AS INTEGER))"
            for index in range(cap_count)
        )
        ranked_columns = ", ".join(
            self._quoted_col(canonical) for canonical in ("id", "queue", "priority", "queued_at", "created_at")
        )
        return (
            f'caps("queue", "cap") AS (VALUES {cap_rows}), '  # noqa: S608
            f"ranked AS (SELECT {ranked_columns}, row_number() OVER ("
            f"PARTITION BY {queue_col} ORDER BY {self._claim_order_sql()}"
            f') AS "qrank" FROM {table} WHERE {where}), '
            f"picked AS (SELECT r.{id_col} FROM ranked AS r "
            f'LEFT JOIN caps AS c ON c."queue" = r.{queue_col} '
            f'WHERE c."cap" IS NULL OR r."qrank" <= c."cap" '
            f"ORDER BY {self._claim_order_sql(alias='r')} LIMIT :limit), "
        )

    def _claim_where_sql(self, *, queue_count: "int", filter_execution_backend: "bool") -> "str":
        status_col = self._quoted_col("status")
        scheduled_col = self._quoted_col("scheduled_at")
        expires_col = self._quoted_col("expires_at")
        execution_ref_col = self._quoted_col("execution_ref")
        conditions = [
            f"{status_col} IN ('pending', 'scheduled')",
            f"({scheduled_col} IS NULL OR {scheduled_col} <= :now)",
            f"({expires_col} IS NULL OR {expires_col} > :expires_now)",
            self._not_reserved_sql(execution_ref_col),
        ]
        if queue_count:
            placeholders = ", ".join(f":queue_{index}" for index in range(queue_count))
            conditions.append(f"{self._quoted_col('queue')} IN ({placeholders})")
        if filter_execution_backend:
            conditions.append(f"{self._quoted_col('execution_backend')} = :execution_backend")
        return " AND ".join(conditions)

    def _claim_candidates_cte_sql(self, *, cap_count: "int", where: "str") -> "str":
        table = self._quoted_table_name()
        id_col = self._quoted_col("id")
        if cap_count:
            return (
                f"{self._capped_candidate_ctes_sql(cap_count=cap_count, where=where)}"  # noqa: S608
                f"claim_candidates AS (SELECT {id_col} FROM {table} "
                f"WHERE {id_col} IN (SELECT {id_col} FROM picked) AND {where} "
                f"FOR UPDATE SKIP LOCKED)"
            )
        return (
            f"claim_candidates AS (SELECT {id_col} FROM {table} WHERE {where} "  # noqa: S608
            f"ORDER BY {self._claim_order_sql()} FOR UPDATE SKIP LOCKED LIMIT :limit)"
        )

    def claim_batch_returning_sql(
        self, *, queue_count: "int", filter_execution_backend: "bool", cap_count: "int" = 0
    ) -> "str":
        """Return a cached batched claim statement locking rows with SKIP LOCKED.

        Returns:
            An ``UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED LIMIT :limit) ... RETURNING`` statement.
        """
        cache_key = f"claim_batch:{queue_count}:{int(filter_execution_backend)}:{cap_count}"

        def build() -> "str":
            table = self._quoted_table_name()
            id_col = self._quoted_col("id")
            status_col = self._quoted_col("status")
            where = self._claim_where_sql(queue_count=queue_count, filter_execution_backend=filter_execution_backend)
            update_sql = (
                f"UPDATE {table} AS t "  # noqa: S608
                f"SET {status_col} = 'running', {self._quoted_col('started_at')} = :started_at, "
                f"{self._quoted_col('heartbeat_at')} = :heartbeat_at "
            )
            if cap_count:
                return (
                    f"WITH {self._claim_candidates_cte_sql(cap_count=cap_count, where=where)} "
                    f"{update_sql}"
                    f"FROM claim_candidates AS c WHERE t.{id_col} = c.{id_col} "
                    f"RETURNING {self._prefixed_returning_columns_sql('t')}"
                )
            return (
                f"{update_sql}"  # noqa: S608
                f"FROM (SELECT {id_col} FROM {table} WHERE {where} "
                f"ORDER BY {self._claim_order_sql()} FOR UPDATE SKIP LOCKED LIMIT :limit) AS sub "
                f"WHERE t.{id_col} = sub.{id_col} "
                f"RETURNING {self._prefixed_returning_columns_sql('t')}"
            )

        return self._cached(cache_key, build)

    def claim_batch_with_expired_returning_sql(
        self, *, queue_count: "int", filter_execution_backend: "bool", cap_count: "int" = 0
    ) -> "str":
        """Return a tagged expiry-and-claim statement for capable stores."""
        raise NotImplementedError

    def complete_returning_sql(self, *, fence_retry_count: "bool", fence_execution_ref: "bool" = False) -> "str":
        """Return a cached ``UPDATE ... RETURNING`` that completes a task.

        Returns:
            An ``UPDATE ... RETURNING`` statement fenced when retry or ref guards are requested.
        """
        cache_key = f"complete_returning:{int(fence_retry_count)}:{int(fence_execution_ref)}"

        def build() -> "str":
            where = f"{self._quoted_col('id')} = :id"
            if fence_retry_count or fence_execution_ref:
                where += f" AND {self._quoted_col('status')} = 'running'"
            else:
                where += f" AND {self._quoted_col('status')} IN ('pending', 'scheduled', 'running')"
            if fence_retry_count:
                where += f" AND {self._quoted_col('retry_count')} = :expected_retry_count"
            if fence_execution_ref:
                where += f" AND {self._quoted_col('execution_ref')} = :expected_execution_ref"
            return (
                f"UPDATE {self._quoted_table_name()} SET "  # noqa: S608
                f"{self._quoted_col('status')} = 'completed', "
                f"{self._quoted_col('completed_at')} = :completed_at, "
                f"{self._quoted_col('heartbeat_at')} = NULL, "
                f"{self._quoted_col('result_json')} = :result_json, "
                f"{self._quoted_col('error')} = NULL "
                f"WHERE {where} RETURNING {self._returning_columns_sql()}"
            )

        return self._cached(cache_key, build)

    def fail_returning_sql(
        self,
        *,
        fence_retry_count: "bool",
        fence_execution_ref: "bool" = False,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "str":
        """Return a cached fenced ``UPDATE ... RETURNING`` handling retry and terminal fail in one statement.

        Returns:
            A fenced CASE-based ``UPDATE ... RETURNING`` statement.
        """
        cache_key = (
            f"fail_returning:{int(fence_retry_count)}:{int(fence_execution_ref)}:"
            f"{expected_status}:{int(clear_execution_ref)}"
        )

        def build() -> "str":
            retry_count_col = self._quoted_col("retry_count")
            max_retries_col = self._quoted_col("max_retries")
            timestamp_type = self._timestamp_type()
            retry_at = f"CAST(:retry_at AS {timestamp_type})"
            queued_at = f"CAST(:queued_at AS {timestamp_type})"
            can_retry = (
                f":retry = TRUE AND GREATEST({retry_count_col} - {self.interruptions_expression()}, 0) "
                f"< {max_retries_col}"
            )
            status_predicate = (
                f"{self._quoted_col('status')} IN ('pending', 'scheduled')"
                if expected_status == "unclaimed"
                else f"{self._quoted_col('status')} = 'running'"
            )
            where = f"{self._quoted_col('id')} = :id AND {status_predicate}"
            if fence_retry_count:
                where += f" AND {retry_count_col} = :expected_retry_count"
            if fence_execution_ref:
                where += f" AND {self._quoted_col('execution_ref')} = :expected_execution_ref"
            execution_ref_assignment = (
                f", {self._quoted_col('execution_ref')} = CASE WHEN {can_retry} THEN NULL "
                f"ELSE {self._quoted_col('execution_ref')} END"
                if clear_execution_ref
                else ""
            )
            return (
                f"UPDATE {self._quoted_table_name()} SET "  # noqa: S608
                f"{self._quoted_col('error')} = :error, "
                f"{self._quoted_col('status')} = CASE WHEN {can_retry} THEN "
                f"CASE WHEN {retry_at} IS NOT NULL AND {retry_at} > {queued_at} THEN 'scheduled' ELSE 'pending' END "
                f"ELSE 'failed' END, "
                f"{retry_count_col} = CASE WHEN {can_retry} THEN {retry_count_col} + 1 ELSE {retry_count_col} END, "
                f"{self._quoted_col('queued_at')} = CASE WHEN {can_retry} THEN :queued_at "
                f"ELSE {self._quoted_col('queued_at')} END, "
                f"{self._quoted_col('scheduled_at')} = CASE WHEN {can_retry} THEN {retry_at} "
                f"ELSE {self._quoted_col('scheduled_at')} END, "
                f"{self._quoted_col('started_at')} = CASE WHEN {can_retry} THEN NULL "
                f"ELSE {self._quoted_col('started_at')} END, "
                f"{self._quoted_col('completed_at')} = CASE WHEN {can_retry} THEN NULL "
                f"ELSE CAST(:completed_at AS {timestamp_type}) END, "
                f"{self._quoted_col('heartbeat_at')} = NULL"
                f"{execution_ref_assignment} "
                f"WHERE {where} RETURNING {self._returning_columns_sql()}"
            )

        return self._cached(cache_key, build)

    def select_task(self, task_id: "UUID | str") -> "Select":
        """Return a SELECT statement for one task id."""
        return self._select_all().where_eq(self._col("id"), self.serialize_id(task_id))

    def select_task_by_key(self, key: "str") -> "Select":
        """Return a SELECT statement for one task key."""
        return self._select_all().where_eq(self._col("task_key"), key)

    def select_tasks_by_keys(self, keys: "Sequence[str]") -> "Select":
        """Return a SELECT statement for all tasks matching any of ``keys``.

        Used by bulk enqueue to resolve existing deduplication keys in a single
        round trip before inserting the remaining rows.
        """
        return self._select_all().where_in(self._col("task_key"), list(keys))

    def select_tasks_by_ids(self, task_ids: "Sequence[UUID | str]") -> "Select":
        """Return a SELECT statement for all tasks matching any of ``task_ids``.

        Used by the native batch claim to reload the rows it transitioned to
        ``running`` in the same transaction, preserving candidate order.
        """
        return self._select_all().where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])

    def select_heartbeat_ownership(self, task_ids: "Sequence[UUID | str]") -> "Select":
        """Return a non-locking SELECT of id, status, and retry_count for omitted heartbeat rows."""
        return (
            sql
            .select(self._select_column("id"), self._select_column("status"), self._select_column("retry_count"))
            .from_(self.table_name)
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
        )

    def list_pending(
        self, *, now: "DatetimeParam", limit: "int", queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "Select":
        """Return a SELECT statement for due pending tasks."""
        statement = (
            self
            ._select_all()
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('scheduled_at')} IS NULL OR {self._col('scheduled_at')} <= :now", now=now)
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :expires_now", expires_now=now)
            .where(
                self._not_reserved_sql(self._col("execution_ref")), reservation_prefix=self.reservation_prefix_param()
            )
        )
        if queue is not None:
            statement = statement.where_eq(self._col("queue"), queue)
        if execution_backend is not None:
            statement = statement.where_eq(self._col("execution_backend"), execution_backend)
        return statement.order_by(
            _raw_order(f"{self._col('priority')} DESC"),
            _raw_order(f"{self._col('queued_at')} ASC"),
            _raw_order(f"{self._col('created_at')} ASC"),
            _raw_order(f"{self._col('id')} ASC"),
        ).limit(limit)

    def next_scheduled_at(
        self, *, now: "DatetimeParam", expires_now: "DatetimeParam | None" = None, queues: "Sequence[str]" = ()
    ) -> "Select":
        """Return a SELECT statement for the earliest not-yet-due ``scheduled_at``.

        Used to bound the worker's adaptive polling wait so a scheduled or
        retried task is never discovered later than its own due time.
        """
        effective_expires_now = now if expires_now is None else expires_now
        statement = (
            sql
            .select(sql.raw(f"MIN({self._col('scheduled_at')}) AS next_scheduled_at"))
            .from_(self.table_name)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('scheduled_at')} > :now", now=now)
            .where(
                f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :expires_now",
                expires_now=effective_expires_now,
            )
        )
        if queues:
            statement = statement.where_in(self._col("queue"), list(queues))
        return statement

    def select_claimable(
        self, *, now: "DatetimeParam", limit: "int", queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "Select":
        """Return a due-task SELECT using resolved skip-locked support.

        Add row-level locking when the connected server supports it; unresolved
        or unsupported stores retain the ordinary pending-row selection.
        """
        statement = self.list_pending(now=now, limit=limit, queue=queue, execution_backend=execution_backend)
        return statement.for_update(skip_locked=True) if self.supports_skip_locked else statement

    def claim_task(
        self,
        *,
        task_id: "UUID | str",
        due_at: "DatetimeParam",
        started_at: "DatetimeParam",
        heartbeat_at: "DatetimeParam",
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "Update":
        """Return an UPDATE statement that claims a due task."""
        statement = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"status": "running", "started_at": started_at, "heartbeat_at": heartbeat_at}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('scheduled_at')} IS NULL OR {self._col('scheduled_at')} <= :due_at", due_at=due_at)
            .where(
                f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :expires_due_at "
                f"OR {self._col('execution_ref')} IS NOT NULL",
                expires_due_at=due_at,
            )
            .where(
                self._not_reserved_sql(self._col("execution_ref")), reservation_prefix=self.reservation_prefix_param()
            )
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is not None:
            statement = statement.where_eq(self._col("execution_ref"), expected_execution_ref)
        return statement

    def claim_tasks(
        self,
        *,
        task_ids: "Sequence[UUID | str]",
        due_at: "DatetimeParam",
        started_at: "DatetimeParam",
        heartbeat_at: "DatetimeParam",
    ) -> "Update":
        """Return an UPDATE statement that claims a batch of due tasks.

        Mirrors ``claim_task`` for a set of ids: only rows still due and in
        a due status transition to ``running``, so a competitor that already
        claimed a locked candidate leaves that row untouched.
        """
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"status": "running", "started_at": started_at, "heartbeat_at": heartbeat_at}))
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('scheduled_at')} IS NULL OR {self._col('scheduled_at')} <= :due_at", due_at=due_at)
            .where(
                f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :expires_due_at",
                expires_due_at=due_at,
            )
            .where(
                self._not_reserved_sql(self._col("execution_ref")), reservation_prefix=self.reservation_prefix_param()
            )
        )

    def select_expired(self, *, now: "DatetimeParam", limit: "int | None" = None) -> "Select":
        """Return overdue pending or scheduled record IDs in deterministic order."""
        statement = (
            sql
            .select(self._select_column("id"))
            .from_(self.table_name)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('execution_ref')} IS NULL")
            .where(
                f"{self._col('expires_at')} IS NOT NULL AND {self._col('expires_at')} <= :expires_before",
                expires_before=now,
            )
            .order_by(_raw_order(f"{self._col('expires_at')} ASC"), _raw_order(f"{self._col('created_at')} ASC"))
        )
        return statement.limit(limit) if limit is not None else statement

    def expire_task(self, *, task_id: "UUID | str", now: "DatetimeParam") -> "Update":
        """Return a fenced update transitioning one overdue record to expired."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"status": "expired", "completed_at": now, "heartbeat_at": None}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('execution_ref')} IS NULL")
            .where(
                f"{self._col('expires_at')} IS NOT NULL AND {self._col('expires_at')} <= :expires_before",
                expires_before=now,
            )
        )

    def expire_task_owned(
        self,
        *,
        task_id: "UUID | str",
        now: "DatetimeParam",
        ownership_ref: "str",
        expected_execution_ref: "str | None",
        expected_retry_count: "int | None" = None,
    ) -> "Update":
        """Return a fenced single-record expiry update with reporting ownership."""
        statement = (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "status": "expired",
                    "completed_at": now,
                    "heartbeat_at": None,
                    "execution_ref": ownership_ref,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(
                f"{self._col('expires_at')} IS NOT NULL AND {self._col('expires_at')} <= :expires_before",
                expires_before=now,
            )
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is None:
            return statement.where(f"{self._col('execution_ref')} IS NULL")
        return statement.where_eq(self._col("execution_ref"), expected_execution_ref)

    def expire_tasks(self, *, task_ids: "Sequence[UUID | str]", now: "DatetimeParam", ownership_ref: "str") -> "Update":
        """Return one fenced update transitioning overdue records to expired."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "status": "expired",
                    "completed_at": now,
                    "heartbeat_at": None,
                    "execution_ref": ownership_ref,
                })
            )
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('execution_ref')} IS NULL")
            .where(
                f"{self._col('expires_at')} IS NOT NULL AND {self._col('expires_at')} <= :expires_before",
                expires_before=now,
            )
        )

    def clear_expiry_ownership(self, *, task_ids: "Sequence[UUID | str]", ownership_ref: "str") -> "Update":
        """Clear the temporary marker owned by one expiry sweep."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"execution_ref": None}))
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
            .where_eq(self._col("execution_ref"), ownership_ref)
        )

    def complete_task(
        self,
        *,
        task_id: "UUID | str",
        completed_at: "DatetimeParam",
        heartbeat_at: "DatetimeParam | None" = None,
        result_json: "Any",
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "Update":
        """Return an UPDATE statement that completes a task."""
        del heartbeat_at
        statement = (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "status": "completed",
                    "completed_at": completed_at,
                    "heartbeat_at": None,
                    "result_json": result_json,
                    "error": None,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )
        if expected_retry_count is not None or expected_execution_ref is not None:
            statement = statement.where_eq(self._col("status"), "running")
        else:
            statement = statement.where_in(self._col("status"), ("pending", "scheduled", "running"))
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is not None:
            statement = statement.where_eq(self._col("execution_ref"), expected_execution_ref)
        return statement

    def retry_task(
        self,
        *,
        task_id: "UUID | str",
        error: "str",
        retry_count: "int",
        expected_retry_count: "int | None" = None,
        heartbeat_cutoff: "DatetimeParam | None" = None,
        priority: "int | None" = None,
        retry_at: "DatetimeParam | None" = None,
        queued_at: "DatetimeParam | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "Update":
        """Return an UPDATE statement that schedules a retry."""
        values: "dict[str, Any]" = {
            "status": "scheduled" if _is_future_retry(retry_at, queued_at) else "pending",
            "retry_count": retry_count,
            "queued_at": queued_at,
            "scheduled_at": retry_at,
            "started_at": None,
            "heartbeat_at": None,
            "error": self.serialize_error(error),
        }
        if priority is not None:
            values["priority"] = priority
        if clear_execution_ref:
            values["execution_ref"] = None
        statement = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values(values))
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )
        statement = (
            statement.where_in(self._col("status"), _DUE_STATUSES)
            if expected_status == "unclaimed"
            else statement.where_eq(self._col("status"), "running")
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is not None:
            statement = statement.where_eq(self._col("execution_ref"), expected_execution_ref)
        if heartbeat_cutoff is not None:
            statement = statement.where(
                f"{self._col('heartbeat_at')} IS NULL OR {self._col('heartbeat_at')} < :heartbeat_cutoff",
                heartbeat_cutoff=heartbeat_cutoff,
            )
        return statement

    def fail_task(
        self,
        *,
        task_id: "UUID | str",
        completed_at: "DatetimeParam",
        heartbeat_at: "DatetimeParam | None" = None,
        error: "str",
        expected_retry_count: "int | None" = None,
        heartbeat_cutoff: "DatetimeParam | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
    ) -> "Update":
        """Return an UPDATE statement that permanently fails a task."""
        del heartbeat_at
        statement = (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "status": "failed",
                    "completed_at": completed_at,
                    "heartbeat_at": None,
                    "error": self.serialize_error(error),
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )
        statement = (
            statement.where_in(self._col("status"), _DUE_STATUSES)
            if expected_status == "unclaimed"
            else statement.where_eq(self._col("status"), "running")
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is not None:
            statement = statement.where_eq(self._col("execution_ref"), expected_execution_ref)
        if heartbeat_cutoff is not None:
            statement = statement.where(
                f"{self._col('heartbeat_at')} IS NULL OR {self._col('heartbeat_at')} < :heartbeat_cutoff",
                heartbeat_cutoff=heartbeat_cutoff,
            )
        return statement

    def assign_worker(self, *, task_id: "UUID | str", worker_id: "str", expected_retry_count: "int") -> "Update":
        """Return a fenced UPDATE statement that persists running-record ownership."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"worker_id": worker_id}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("status"), "running")
            .where_eq(self._col("retry_count"), expected_retry_count)
        )

    def interrupt_task(
        self,
        *,
        task_id: "UUID | str",
        expected_retry_count: "int",
        worker_id: "str",
        queued_at: "DatetimeParam",
        retry_count: "int",
        metadata_json: "Any",
    ) -> "Update":
        """Return a fenced UPDATE statement that returns an owned running task to pending."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "status": "pending",
                    "queued_at": queued_at,
                    "scheduled_at": None,
                    "started_at": None,
                    "heartbeat_at": None,
                    "completed_at": None,
                    "execution_ref": None,
                    "worker_id": None,
                    "retry_count": retry_count,
                    "metadata_json": metadata_json,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("status"), "running")
            .where_eq(self._col("retry_count"), expected_retry_count)
            .where_eq(self._col("worker_id"), worker_id)
        )

    def cancel_task(
        self,
        *,
        task_id: "UUID | str",
        completed_at: "DatetimeParam",
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "Update":
        """Return an UPDATE statement that cancels a due or running task."""
        statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES
        stmt = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"status": "cancelled", "completed_at": completed_at, "heartbeat_at": None}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), statuses)
        )
        if expected_retry_count is not None:
            stmt = stmt.where_eq(self._col("retry_count"), expected_retry_count)
        if expected_execution_ref is not None:
            stmt = stmt.where_eq(self._col("execution_ref"), expected_execution_ref)
        return stmt

    def cancel_tasks(
        self, *, task_ids: "Sequence[UUID | str]", completed_at: "DatetimeParam", include_running: "bool" = False
    ) -> "Update":
        """Return an UPDATE statement that cancels a batch of due or running tasks."""
        statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"status": "cancelled", "completed_at": completed_at, "heartbeat_at": None}))
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
            .where_in(self._col("status"), statuses)
        )

    def list_cancellable(
        self, *, include_running: "bool" = False, task_name: "str | None" = None, queue: "str | None" = None
    ) -> "Select":
        """Return a SELECT statement for task records eligible for cancellation."""
        statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES
        statement = self._select_all().where_in(self._col("status"), statuses)
        if task_name is not None:
            statement = statement.where_eq(self._col("task_name"), task_name)
        if queue is not None:
            statement = statement.where_eq(self._col("queue"), queue)
        return statement

    def touch_heartbeats(
        self,
        *,
        task_id: "UUID | str",
        heartbeat_at: "DatetimeParam",
        expected_retry_count: "int | None" = None,
        metadata_json: "Any" = None,
    ) -> "Update":
        """Return an UPDATE statement that touches a running task heartbeat."""
        values = {"heartbeat_at": heartbeat_at}
        if metadata_json is not None:
            values["metadata_json"] = metadata_json
        statement = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values(values))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("status"), "running")
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        return statement

    def _bulk_touch_heartbeats_sql(self, batch_size: "int") -> "str":
        id_type = self._id_type()
        integer_type = self._integer_type()
        metadata_type = self._metadata_json_type("metadata_json")
        timestamp_type = self._timestamp_type()
        value_rows = [
            (
                f"(CAST(:task_id_{index} AS {id_type}), "
                f"CAST(:expected_retry_count_{index} AS {integer_type}), "
                f"CAST(:metadata_json_{index} AS {metadata_type}))"
            )
            for index in range(batch_size)
        ]
        table_name = self._quoted_table_name()
        target = "target"
        source = "heartbeat_updates"
        id_col = self._quoted_col("id")
        status_col = self._quoted_col("status")
        retry_count_col = self._quoted_col("retry_count")
        heartbeat_col = self._quoted_col("heartbeat_at")
        metadata_col = self._quoted_col("metadata_json")
        target_metadata = f"{target}.{metadata_col}"
        values_sql = ", ".join(value_rows)
        if type(self).supports_bulk_touch_skip_locked:
            locked = "locked_targets"
            return f"""
WITH {source}(task_id, expected_retry_count, metadata_json) AS (
    VALUES {values_sql}
),
{locked} AS (
    SELECT {target}.{id_col} AS task_id,
           {source}.metadata_json AS metadata_json
    FROM {table_name} AS {target}
    JOIN {source}
      ON {target}.{id_col} = {source}.task_id
    WHERE {target}.{status_col} = 'running'
      AND ({source}.expected_retry_count IS NULL OR {target}.{retry_count_col} = {source}.expected_retry_count)
    ORDER BY {target}.{id_col} ASC
    FOR NO KEY UPDATE OF {target} SKIP LOCKED
)
UPDATE {table_name} AS {target}
SET {heartbeat_col} = CAST(:heartbeat_at AS {timestamp_type}),
    {metadata_col} = {
                self._bulk_metadata_merge_expression(
                    target_metadata=target_metadata, source_metadata=f"{locked}.metadata_json"
                )
            }
FROM {locked}
WHERE {target}.{id_col} = {locked}.task_id
RETURNING {target}.{id_col} AS id
""".strip()  # noqa: S608
        return f"""
WITH {source}(task_id, expected_retry_count, metadata_json) AS (
    VALUES {values_sql}
)
UPDATE {table_name} AS {target}
SET {heartbeat_col} = CAST(:heartbeat_at AS {timestamp_type}),
    {metadata_col} = {
            self._bulk_metadata_merge_expression(
                target_metadata=target_metadata, source_metadata=f"{source}.metadata_json"
            )
        }
FROM {source}
WHERE {target}.{id_col} = {source}.task_id
  AND {target}.{status_col} = 'running'
  AND ({source}.expected_retry_count IS NULL OR {target}.{retry_count_col} = {source}.expected_retry_count)
RETURNING {target}.{id_col} AS id
""".strip()  # noqa: S608

    def bulk_touch_heartbeats(
        self, *, touches: "Sequence[Mapping[str, Any]]", heartbeat_at: "DatetimeParam"
    ) -> "BulkHeartbeatStatement | None":
        """Return one fenced bulk heartbeat UPDATE for stores that opt in."""
        if not type(self).supports_bulk_touch_heartbeats or not touches:
            return None

        batch_size = len(touches)
        parameters: "dict[str, Any]" = {"heartbeat_at": heartbeat_at}
        for index, touch in enumerate(touches):
            parameters[f"task_id_{index}"] = self.serialize_id(touch["task_id"])
            parameters[f"expected_retry_count_{index}"] = touch["expected_retry_count"]
            parameters[f"metadata_json_{index}"] = touch["metadata_json"]

        sql_text = (
            self._bulk_touch_heartbeats_sql(batch_size)
            if batch_size > _MAX_BULK_HEARTBEAT_CACHE_BATCH_SIZE or len(self._cached_sql) >= _MAX_CACHED_SQL_ENTRIES
            else self._cached(
                f"bulk_touch_heartbeats:{batch_size}", lambda: self._bulk_touch_heartbeats_sql(batch_size)
            )
        )
        return BulkHeartbeatStatement(sql=sql_text, parameters=parameters)

    def _bulk_metadata_merge_expression(self, *, target_metadata: "str", source_metadata: "str") -> "str":
        return f"COALESCE({source_metadata}, {target_metadata})"

    def null_heartbeats(self, *, task_ids: "list[UUID | str]", expected_retry_count: "int | None" = None) -> "Update":
        """Return an UPDATE statement that clears task heartbeats."""
        statement = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"heartbeat_at": None}))
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        return statement

    def list_stale_running(self, *, cutoff: "DatetimeParam", limit: "int | None" = None) -> "Select":
        """Return a SELECT statement for stale running tasks.

        When ``limit`` is provided the candidates are ordered oldest-first
        (coalescing NULL heartbeats to ``created_at`` so never-heartbeated rows
        sort first) then by id, and capped so one maintenance batch is bounded.
        """
        statement = (
            self
            ._select_all()
            .where_eq(self._col("status"), "running")
            .where(f"{self._col('heartbeat_at')} IS NULL OR {self._col('heartbeat_at')} < :cutoff", cutoff=cutoff)
        )
        if limit is not None:
            statement = statement.order_by(
                _raw_order(f"COALESCE({self._col('heartbeat_at')}, {self._col('created_at')}) ASC"),
                _raw_order(f"{self._col('id')} ASC"),
            ).limit(limit)
        return statement

    def clear_key(self, *, task_id: "UUID | str") -> "Update":
        """Return an UPDATE statement that releases a terminal task key."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"task_key": None}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )

    def clear_keys(self, *, task_ids: "Sequence[UUID | str]") -> "Update":
        """Return an UPDATE statement that releases terminal task keys in batch."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"task_key": None}))
            .where_in(self._col("id"), [self.serialize_id(task_id) for task_id in task_ids])
        )

    def set_execution_ref(
        self, *, task_id: "UUID | str", execution_backend: "str", execution_ref: "str", execution_profile: "str | None"
    ) -> "Update":
        """Return an UPDATE statement that stores an external execution reference."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "execution_backend": execution_backend,
                    "execution_profile": execution_profile,
                    "execution_ref": execution_ref,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )

    def reserve_external_dispatch(
        self,
        *,
        task_id: "UUID | str",
        execution_backend: "str",
        execution_ref: "str",
        execution_profile: "str | None",
        now: "DatetimeParam",
        expected_retry_count: "int | None" = None,
    ) -> "Update":
        """Return the fenced external-dispatch reservation update."""
        statement = (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "execution_backend": execution_backend,
                    "execution_profile": execution_profile,
                    "execution_ref": execution_ref,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(
                f"{self._col('scheduled_at')} IS NULL OR {self._col('scheduled_at')} <= :dispatch_now", dispatch_now=now
            )
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :expires_now", expires_now=now)
            .where(f"{self._col('execution_ref')} IS NULL")
        )
        if expected_retry_count is not None:
            statement = statement.where_eq(self._col("retry_count"), expected_retry_count)
        return statement

    def clear_execution_ref(
        self, *, task_id: "UUID | str", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "Update":
        """Return a fenced UPDATE statement that clears ``execution_ref``."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"execution_ref": None}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where_eq(self._col("retry_count"), expected_retry_count)
            .where_eq(self._col("execution_ref"), expected_execution_ref)
        )

    def replace_execution_ref(
        self, *, task_id: "UUID | str", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "Update":
        """Return a fenced UPDATE statement that replaces ``execution_ref``."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"execution_ref": execution_ref}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_in(self._col("status"), _DUE_STATUSES)
            .where_eq(self._col("retry_count"), expected_retry_count)
            .where_eq(self._col("execution_ref"), expected_execution_ref)
        )

    def release_external_dispatch(
        self,
        *,
        task_id: "UUID | str",
        reservation_ref: "str",
        execution_backend: "str",
        execution_profile: "str | None",
    ) -> "Update":
        """Return a compare-and-clear external-dispatch reservation update."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "execution_backend": execution_backend,
                    "execution_profile": execution_profile,
                    "execution_ref": None,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("execution_ref"), reservation_ref)
        )

    def finalize_external_dispatch(
        self,
        *,
        task_id: "UUID | str",
        reservation_ref: "str",
        execution_backend: "str",
        execution_profile: "str | None",
        execution_ref: "str",
    ) -> "Update":
        """Return a compare-and-set external-dispatch finalization update."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "execution_backend": execution_backend,
                    "execution_profile": execution_profile,
                    "execution_ref": execution_ref,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("execution_ref"), reservation_ref)
            .where_in(self._col("status"), _DUE_STATUSES)
        )

    def set_execution_backend(
        self, *, task_id: "UUID | str", execution_backend: "str", execution_profile: "str | None"
    ) -> "Update":
        """Return an UPDATE statement that changes execution routing."""
        return (
            sql
            .update(self.table_name)
            .set(
                **self._mapped_values({
                    "execution_backend": execution_backend,
                    "execution_profile": execution_profile,
                    "execution_ref": None,
                })
            )
            .where_eq(self._col("id"), self.serialize_id(task_id))
        )

    def list_dispatch_repair_candidates(
        self, *, execution_backend: "str", now: "DatetimeParam", limit: "int"
    ) -> "Select":
        """Select a bounded page of eligible delivery record IDs, including unnamed attempts."""
        checked_order = f"COALESCE({self._col('dispatch_checked_at')}, {self._col('created_at')})"
        orders = (
            (
                exp.Ordered(this=sql.raw(checked_order), desc=False, nulls_first=True),
                exp.Ordered(this=exp.column(self._col("id")), desc=False, nulls_first=True),
            )
            if self.data_dictionary_dialect == "spanner"
            else (_raw_order(f"{checked_order} ASC"), _raw_order(f"{self._col('id')} ASC"))
        )
        return (
            sql
            .select(self._select_column("id"))
            .from_(self.table_name)
            .where_eq(self._col("execution_backend"), execution_backend)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :repair_now", repair_now=now)
            .order_by(*orders)
            .limit(limit)
        )

    def mark_dispatch_checked(
        self, *, task_id: "UUID | str", execution_backend: "str", now: "DatetimeParam"
    ) -> "Update":
        """Advance an eligible record's scan time without overwriting a newer mark."""
        return (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"dispatch_checked_at": now}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("execution_backend"), execution_backend)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :repair_now", repair_now=now)
            .where(
                f"{self._col('dispatch_checked_at')} IS NULL OR {self._col('dispatch_checked_at')} < :checked_now",
                checked_now=now,
            )
        )

    def get_dispatch_repair_candidate(
        self, *, task_id: "UUID | str", execution_backend: "str", now: "DatetimeParam"
    ) -> "Select":
        """Recheck eligibility using a current read on snapshot-isolated databases."""
        statement = (
            self
            ._select_all()
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("execution_backend"), execution_backend)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :repair_now", repair_now=now)
        )
        if self.supports_for_update:
            return statement.for_update()
        return statement

    def reserve_scheduled_execution_ref(
        self,
        *,
        task_id: "UUID | str",
        execution_backend: "str",
        execution_ref: "str",
        expected_retry_count: "int",
        expected_execution_ref: "str | None",
        now: "DatetimeParam",
    ) -> "Update":
        """Fence a reference change without requiring the delivery to be due."""
        statement = (
            sql
            .update(self.table_name)
            .set(**self._mapped_values({"execution_ref": execution_ref}))
            .where_eq(self._col("id"), self.serialize_id(task_id))
            .where_eq(self._col("execution_backend"), execution_backend)
            .where_eq(self._col("retry_count"), expected_retry_count)
            .where_in(self._col("status"), _DUE_STATUSES)
            .where(f"{self._col('expires_at')} IS NULL OR {self._col('expires_at')} > :repair_now", repair_now=now)
        )
        statement = (
            statement.where(f"{self._col('execution_ref')} IS NULL")
            if expected_execution_ref is None
            else statement.where_eq(self._col("execution_ref"), expected_execution_ref)
        )
        if self._data_dictionary_dialect_name() == "sqlite":
            return statement.returning(self._col("id"))
        if self._data_dictionary_dialect_name() == "mssql":
            return statement.returning(exp.column(self._col("id"), table="inserted"))
        return statement

    def dispatch_repair_index_sql(self) -> "str":
        """Return the additive repair index DDL, with no unsupported existence clause."""
        columns = ", ".join(
            self._quote_identifier(self._dispatch_ddl_name(self._col(c)))
            for c in ("execution_backend", "status", "dispatch_checked_at", "created_at", "id")
        )
        return f"CREATE INDEX {self._quote_identifier(self.dispatch_repair_index_name)} ON {self._quote_identifier(self.dispatch_repair_table_name)} ({columns})"

    def drop_dispatch_repair_index_sql(self) -> "str":
        """Return the dialect-specific repair index removal statement."""
        statement = f"DROP INDEX {self._quote_identifier(self.dispatch_repair_index_name)}"
        if self._data_dictionary_dialect_name() in {"mysql", "mssql"}:
            statement += f" ON {self._quote_identifier(self.dispatch_repair_table_name)}"
        return statement

    def _dispatch_checked_type(self) -> "str":
        return "DATETIME(6)" if self._data_dictionary_dialect_name() == "mysql" else self._timestamp_type()

    @property
    def dispatch_repair_table_name(self) -> "str":
        """Physical table name used by additive dispatch DDL."""
        return ".".join(self._dispatch_ddl_name(part) for part in split_qualified_identifier(self.table_name))

    @property
    def dispatch_repair_index_name(self) -> "str":
        """Physical repair index name emitted by this store's DDL."""
        return self._dispatch_ddl_name(self._index_name("dispatch_repair"))

    def _dispatch_ddl_name(self, name: "str") -> "str":
        if self._data_dictionary_dialect_name() not in {"oracle", "mysql", "mssql", "spanner"}:
            return str(Dialect.get_or_raise(self.dialect_name).normalize_identifier(exp.to_identifier(name)).name)
        return name

    def list_running_external(self, *, limit: "int | None" = None) -> "Select":
        """Return a SELECT statement for externally dispatched records."""
        statement = (
            self
            ._select_all()
            .where(f"{self._col('status')} IN ('pending', 'scheduled', 'running')")
            .where(f"{self._col('execution_ref')} IS NOT NULL")
            .order_by(
                _raw_order(f"COALESCE({self._col('started_at')}, {self._col('created_at')}) ASC"),
                _raw_order(f"{self._col('id')} ASC"),
            )
        )
        return statement.limit(limit) if limit is not None else statement

    def list_all(self) -> "Select":
        """Return a SELECT statement for all queue records."""
        return self._select_all()

    def count_tasks(
        self,
        *,
        statuses: "Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
    ) -> "Select":
        """Return a COUNT statement matching the task listing predicates."""
        return self._filter_tasks(
            sql.select(sql.count("*").as_("total")).from_(self.table_name),
            statuses=statuses,
            queue=queue,
            task_name=task_name,
            key=key,
        )

    def list_tasks(
        self,
        *,
        statuses: "Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
        limit: "int" = 50,
        offset: "int" = 0,
    ) -> "Select":
        """Return a paginated SELECT statement ordered newest-first."""
        statement = self._filter_tasks(self._select_all(), statuses=statuses, queue=queue, task_name=task_name, key=key)
        return (
            statement
            .order_by(_raw_order(f"{self._col('created_at')} DESC"), _raw_order(f"{self._col('id')} DESC"))
            .offset(offset)
            .limit(limit)
        )

    def statistics(self, *, queue: "str | None" = None) -> "Select":
        """Return grouped status counts, optionally scoped to one queue."""
        status = self._col("status")
        statement = sql.select(self._select_column("status"), sql.count("*").as_("total")).from_(self.table_name)
        if queue is not None:
            statement = statement.where_eq(self._col("queue"), queue)
        return statement.group_by(status)

    def list_completed_by_task(
        self, *, task_name: "str", since: "DatetimeParam | None" = None, limit: "int" = 10
    ) -> "Select":
        """Return a SELECT statement for completed records by task name."""
        statement = (
            self
            ._select_all()
            .where_eq(self._col("task_name"), task_name)
            .where_eq(self._col("status"), "completed")
            .where(f"{self._col('completed_at')} IS NOT NULL")
        )
        if since is not None:
            statement = statement.where(f"{self._col('completed_at')} >= :completed_since", completed_since=since)
        return statement.order_by(_raw_order(f"{self._col('completed_at')} DESC")).limit(limit)

    def count_terminal(self, *, before: "DatetimeParam") -> "Select":
        """Return a COUNT statement matching the same predicate as cleanup_terminal.

        Used by the backend to return a deterministic row count even when the
        underlying driver cannot report ``rows_affected`` for DELETE.
        """
        return (
            sql
            .select(sql.raw("COUNT(*) AS terminal_count"))
            .from_(self.table_name)
            .where_in(self._col("status"), ("completed", "failed", "cancelled", "expired"))
            .where(
                f"{self._col('completed_at')} IS NOT NULL AND {self._col('completed_at')} < :terminal_before",
                terminal_before=before,
            )
        )

    def cleanup_terminal(self, *, before: "DatetimeParam") -> "Delete":
        """Return a DELETE statement for terminal records before a cutoff."""
        return (
            sql
            .delete(self.table_name)
            .where_in(self._col("status"), ("completed", "failed", "cancelled", "expired"))
            .where(
                f"{self._col('completed_at')} IS NOT NULL AND {self._col('completed_at')} < :terminal_before",
                terminal_before=before,
            )
        )

    def select_terminal_ids(self, *, before: "DatetimeParam", limit: "int") -> "Select":
        """Return a SELECT of the oldest bounded terminal ids before a cutoff.

        Ordered by oldest ``completed_at`` then id so a bounded delete is
        deterministic and portable (no ``DELETE ... LIMIT`` dependency).
        """
        return (
            sql
            .select(self._select_column("id"))
            .from_(self.table_name)
            .where_in(self._col("status"), ("completed", "failed", "cancelled", "expired"))
            .where(
                f"{self._col('completed_at')} IS NOT NULL AND {self._col('completed_at')} < :terminal_before",
                terminal_before=before,
            )
            .order_by(_raw_order(f"{self._col('completed_at')} ASC"), _raw_order(f"{self._col('id')} ASC"))
            .limit(limit)
        )

    def delete_by_ids(self, *, task_ids: "Sequence[UUID | str]") -> "Delete":
        """Return a DELETE statement scoped to the given record ids."""
        return sql.delete(self.table_name).where_in(
            self._col("id"), [self.serialize_id(task_id) for task_id in task_ids]
        )

    def serialize_json(self, canonical: "str", value: "Any") -> "Any":
        """Serialize a JSON value for a canonical queue column.

        Native JSON columns on helper-serialized drivers (such as psycopg
        JSONB and MySQL JSON) accept dictionaries directly, while arrays and
        primitives are pre-encoded so adapters do not confuse Python lists
        with SQL arrays and so scalar strings remain valid JSON text. Driver
        stores with binary JSON codecs (such as ``asyncpg`` and
        ``cockroach_asyncpg``) override this method. TEXT columns receive the
        JSON-encoded string from ``_serialize_json``.

        Returns:
            The value shaped for the configured adapter.
        """
        if canonical in self._native_json_columns:
            if isinstance(value, dict):
                return value
            return self._serialize_json(list(value) if isinstance(value, tuple) else value)
        return self._serialize_json(value)

    def deserialize_json(self, canonical: "str", value: "Any") -> "Any":
        """Deserialize a task JSON value returned by the database driver.

        When ``canonical`` is in ``_native_json_columns`` the driver has
        already decoded the JSON value (e.g. psycopg JSONB → Python value);
        pass the value through. Otherwise the value is a JSON-encoded
        ``str``/``bytes`` and must be decoded with ``from_json``.

        Returns:
            The decoded Python JSON value.
        """
        if value is None:
            return None
        read = getattr(value, "read", None)
        if callable(read):
            value = read()
        if canonical in self._native_json_columns:
            return value
        if isinstance(value, (list, dict, int, float, bool)):
            return value

        return from_json(value)

    def _col(self, canonical: "str") -> "str":
        """Return the configured database column name for ``canonical``."""
        return self._column_map.get(canonical, canonical)

    def _select_all(self) -> "Select":
        columns = tuple(self._select_column(canonical) for canonical in _TASK_COLUMNS)
        return sql.select(*columns).from_(self.table_name)

    def _filter_tasks(
        self,
        statement: "Select",
        *,
        statuses: "Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
    ) -> "Select":
        if statuses is not None:
            if not statuses:
                statement = statement.where(f"{self._col('id')} IS NULL")
            else:
                statement = statement.where_in(self._col("status"), list(statuses))
        if queue is not None:
            statement = statement.where_eq(self._col("queue"), queue)
        if task_name is not None:
            statement = statement.where_eq(self._col("task_name"), task_name)
        if key is not None:
            statement = statement.where_eq(self._col("task_key"), key)
        return statement

    def reservation_prefix_param(self) -> "str":
        """Return the escaped ``LIKE`` pattern matching external-dispatch reservations."""
        return f"{_escape_like_prefix(EXTERNAL_DISPATCH_RESERVATION_PREFIX)}%"

    def _not_reserved_sql(self, column: "str") -> "str":
        return f"({column} IS NULL OR {column} NOT LIKE :reservation_prefix ESCAPE '!')"

    def _task_column_type(self, name: "str", kind: "str") -> "str":
        if kind == "id":
            return self._id_type()
        if kind == "indexed_text":
            return self._indexed_text_type()
        if kind == "payload_json":
            return self._payload_json_type(name)
        if kind == "result_json":
            return self._result_json_type(name)
        if kind == "metadata_json":
            return self._metadata_json_type(name)
        if kind == "integer":
            return self._integer_type()
        if kind == "timestamp":
            return self._timestamp_type()
        if kind == "dispatch_checked":
            return self._dispatch_checked_type()
        return self._error_type()

    def _render_task_columns(
        self,
        *,
        inline_primary_key: "bool" = True,
        inline_unique_task_key: "bool | None" = None,
        quote: "bool" = True,
        json_type_resolver: "Callable[[str], str] | None" = None,
    ) -> "list[str]":
        unique_task_key = self._inline_unique_task_key() if inline_unique_task_key is None else inline_unique_task_key
        columns: "list[str]" = []
        for name, kind, not_null, primary_key, is_unique in _TASK_COLUMN_SPECS:
            physical = self._col(name)
            col_sql = self._quoted_col(name) if quote else physical
            if json_type_resolver is not None and kind in {"payload_json", "result_json", "metadata_json"}:
                type_sql = json_type_resolver(physical)
            else:
                type_sql = self._task_column_type(name, kind)
            effective_not_null = not_null and (name != "result_json" or type(self).result_json_not_null)
            suffix = ""
            if primary_key and inline_primary_key:
                suffix = " PRIMARY KEY"
            elif effective_not_null:
                suffix = " NOT NULL"
            elif is_unique and unique_task_key:
                suffix = " UNIQUE"
            columns.append(f"{col_sql} {type_sql}{suffix}")
        return columns

    def _create_table_statement(self) -> "CreateTable":
        statement = sql.create_table(self.table_name).if_not_exists()
        for name, kind, not_null, primary_key, is_unique in _TASK_COLUMN_SPECS:
            effective_not_null = (
                not_null and not primary_key and (name != "result_json" or type(self).result_json_not_null)
            )
            statement = statement.column(
                self._col(name),
                self._task_column_type(name, kind),
                not_null=effective_not_null,
                primary_key=primary_key,
                unique=is_unique and self._inline_unique_task_key(),
            )
        return statement

    def _create_table_sql(self) -> "str":
        rendered = self._to_sql(self._create_table_statement())
        return self._qualify_created_table(rendered)

    def _qualify_created_table(self, rendered: "str") -> "str":
        unsplit_target = self._quote_unsplit_identifier(self.table_name)
        split_target = self._quoted_table_name()
        if unsplit_target != split_target:
            rendered = rendered.replace(unsplit_target, split_target, 1)
        return rendered

    def _companion_index_specs(self) -> "tuple[tuple[str, str], ...]":
        pending_columns = (
            "status",
            "queue",
            "execution_backend",
            "scheduled_at",
            "expires_at",
            "priority",
            "queued_at",
            "created_at",
        )
        dispatch_repair_name = self._index_name("dispatch_repair")
        pending_name = self._index_name("pending")
        heartbeat_name = self._index_name("heartbeat")
        created_name = self._index_name("created")
        list_name = self._index_name("list")
        oracle_dialect = self._data_dictionary_dialect_name() == "oracle"
        created_columns: "tuple[str | exp.Ordered, ...]" = (
            (self._col("created_at"), self._col("id"))
            if oracle_dialect
            else (
                exp.Ordered(this=exp.column(self._col("created_at")), desc=True),
                exp.Ordered(this=exp.column(self._col("id")), desc=True),
            )
        )
        list_columns: "tuple[str | exp.Ordered, ...]" = (
            (self._col("status"), self._col("queue"), self._col("created_at"), self._col("id"))
            if oracle_dialect
            else (
                self._col("status"),
                self._col("queue"),
                exp.Ordered(this=exp.column(self._col("created_at")), desc=True),
                exp.Ordered(this=exp.column(self._col("id")), desc=True),
            )
        )
        return (
            (
                dispatch_repair_name,
                self._to_sql(
                    sql
                    .create_index(dispatch_repair_name)
                    .if_not_exists()
                    .on_table(self.table_name)
                    .columns(
                        *(
                            self._col(c)
                            for c in ("execution_backend", "status", "dispatch_checked_at", "created_at", "id")
                        )
                    )
                ),
            ),
            (
                pending_name,
                self._to_sql(
                    sql
                    .create_index(pending_name)
                    .if_not_exists()
                    .on_table(self.table_name)
                    .columns(*(self._col(canonical) for canonical in pending_columns))
                ),
            ),
            (
                heartbeat_name,
                self._to_sql(
                    sql
                    .create_index(heartbeat_name)
                    .if_not_exists()
                    .on_table(self.table_name)
                    .columns(*(self._col(canonical) for canonical in ("status", "heartbeat_at")))
                ),
            ),
            (
                created_name,
                self._to_sql(
                    sql.create_index(created_name).if_not_exists().on_table(self.table_name).columns(*created_columns)
                ),
            ),
            (
                list_name,
                self._to_sql(
                    sql.create_index(list_name).if_not_exists().on_table(self.table_name).columns(*list_columns)
                ),
            ),
        )

    def _drop_index_statement(self, suffix: "str") -> "str":
        statement = sql.drop_index(self._index_name(suffix)).if_exists()
        if self._data_dictionary_dialect_name() in {"mssql", "tsql"}:
            statement = statement.on_table(self.table_name)
        return self._to_sql(statement)

    def _select_column(self, canonical: "str") -> "str":
        column = self._col(canonical)
        if column == canonical:
            return canonical
        return f"{column} AS {canonical}"

    def _mapped_values(self, values: "dict[str, Any]") -> "dict[str, Any]":
        return {self._col(column): value for column, value in values.items()}

    def _index_name(self, suffix: "str") -> "str":
        name = f"ix_{self.table_name.replace('.', '_')}_{suffix}"
        if suffix in _BOUNDED_INDEX_SUFFIXES and len(name) > _MAX_REPAIR_INDEX_LENGTH:
            return f"{name[: _MAX_REPAIR_INDEX_LENGTH - 9]}_{sha256(name.encode()).hexdigest()[:8]}"
        return name

    def _id_type(self) -> "str":
        if self._native_uuid_id:
            return "UUID"
        return self._string_type(64)

    def _text_type(self) -> "str":
        return self._dialect_type("text", fallback="TEXT")

    def _string_type(self, length: "int | None" = None) -> "str":
        return self._text_type() if length is None else f"VARCHAR({length})"

    def _indexed_text_type(self) -> "str":
        return self._string_type(255)

    def _integer_type(self) -> "str":
        return self._dialect_type("integer", fallback="INTEGER")

    def _json_type(self) -> "str":
        return self._dialect_type("json", fallback=self._text_type())

    def _payload_json_type(self, column_name: "str") -> "str":
        return self._json_type()

    def _result_json_type(self, column_name: "str") -> "str":
        return self._json_type()

    def interruptions_expression(self) -> "str":
        """Return SQL reading the record's shutdown-interruption count from its metadata.

        Only stores that answer ``supports_dml_returning`` settle a task in one
        statement, so only they need to read the counter in SQL; every other
        store subtracts it in Python from the row it already fetched.

        Raises:
            NotImplementedError: When a store enables single-statement settling
                without telling the queue how to read the counter.
        """
        msg = (
            f"{type(self).__name__} enables supports_dml_returning but does not implement "
            f"interruptions_expression(), so its single-statement retry budget would count "
            f"shutdown interruptions as failed attempts."
        )
        raise NotImplementedError(msg)

    def _metadata_json_type(self, column_name: "str") -> "str":
        return self._json_type()

    def _inline_unique_task_key(self) -> "bool":
        return True

    def _timestamp_type(self) -> "str":
        return self._dialect_type("timestamp", fallback=self._text_type())

    def _error_type(self) -> "str":
        return self._text_type()

    def serialize_error(self, error: "str") -> "str":
        """Return an error value shaped for the configured backend column."""
        return error

    def _serialize_json(self, value: "Any") -> "str":
        return to_json(value)

    def _to_sql(self, statement: "CreateIndex | CreateTable | DropIndex | DropTable") -> "str":
        return statement.build(dialect=self.dialect_name).sql

    def _data_dictionary_dialect_name(self) -> "str | None":
        return type(self).data_dictionary_dialect or self.dialect_name

    def _dialect_config(self) -> "DialectConfig | None":
        dialect_name = self._data_dictionary_dialect_name()
        if dialect_name is None:
            return None
        try:
            return get_dialect_config(dialect_name)
        except ValueError:
            return None

    def _dialect_type(self, logical_type: "str", *, fallback: "str") -> "str":
        dialect_config = self._dialect_config()
        if dialect_config is not None and logical_type in dialect_config.type_mappings:
            return dialect_config.get_optimal_type(logical_type)
        return fallback

    def _quoted_table_name(self) -> "str":
        return self._quote_identifier(self.table_name)

    def _quoted_index_name(self, suffix: "str") -> "str":
        return self._quote_identifier(self._index_name(suffix))

    def _quoted_col(self, canonical: "str") -> "str":
        return self._quote_identifier(self._col(canonical))

    def _quote_unsplit_identifier(self, identifier: "str") -> "str":
        if type(self).identifier_quote_style == "none":
            return identifier
        quote = quote_backtick_identifier if type(self).identifier_quote_style == "backtick" else quote_identifier
        return quote(identifier)

    def _quote_identifier(self, identifier: "str") -> "str":
        if type(self).identifier_quote_style == "none":
            return identifier
        quote = quote_backtick_identifier if type(self).identifier_quote_style == "backtick" else quote_identifier
        parts = split_qualified_identifier(identifier)
        if not parts:
            return quote(identifier)
        return ".".join(quote(part) for part in parts)


class _CompanionStoreMixin(SQLSpecQueueStore):
    """Shared no-op schema lifecycle hooks for non-task SQLSpec companion stores."""

    __slots__ = ()

    def companion_indexes(self) -> "tuple[tuple[str, str], ...]":
        """Return empty companion index tuple by default."""
        return ()

    def create_statements(self) -> "list[str]":
        """Return statements that create the companion table and any indexes."""
        if not self._manage_schema:
            return []
        statement = self.create_table_statement()
        if not statement:
            return []
        return [statement, *(stmt for _, stmt in self.companion_indexes())]

    def prepare_schema_sync(self, driver: "Any") -> "None":
        """Prevent inherited queue-store schema prep from running on companion tables."""

    async def prepare_schema_async(self, driver: "Any") -> "None":
        """Prevent inherited queue-store schema prep from running on companion tables."""

    def reconcile_storage_options_sync(self, driver: "Any") -> "None":
        """Prevent inherited queue-store storage options from running on companion tables."""

    async def reconcile_storage_options_async(self, driver: "Any") -> "None":
        """Prevent inherited queue-store storage options from running on companion tables."""


def _oracle_ddl_block(statement: "str", *, ignored_codes: "int | Sequence[int]") -> "str":
    """Wrap one Oracle DDL statement in a PL/SQL block ignoring expected SQLCODEs."""
    codes = (ignored_codes,) if isinstance(ignored_codes, int) else tuple(ignored_codes)
    condition = " AND ".join(f"SQLCODE != {code}" for code in codes)
    escaped = statement.replace("'", "''")
    return f"""
    BEGIN
        EXECUTE IMMEDIATE '{escaped}';
    EXCEPTION
        WHEN OTHERS THEN
            IF {condition} THEN
                RAISE;
            END IF;
    END;
    """


def _configured_table_name(config: "SQLSpecStoreConfig", table_name: "str | None") -> "str":
    if table_name is not None:
        return validate_table_name(table_name)
    extension_config = config.extension_config or {}
    queue_settings = extension_config.get(QUEUE_EXTENSION_NAME, {}) or {}
    return validate_table_name(str(queue_settings.get("queue_table_name", DEFAULT_TABLE_NAME)))


def _validate_queue_store_class(value: "object", *, name: "str") -> "type[SQLSpecQueueStore] | None":
    if value is None:
        return None
    if not (isinstance(value, type) and issubclass(value, SQLSpecQueueStore)):
        msg = f"{name} must be a SQLSpecQueueStore subclass."
        raise QueueConfigurationError(msg)
    return value


def _adapter_name(config: "object") -> "str":
    """Resolve the adapter name for a SQLSpec configuration or store."""
    return _resolve_config_adapter_name(config)


def _escape_like_prefix(prefix: "str", *, escape_char: "str" = "!") -> "str":
    return (
        prefix
        .replace(escape_char, f"{escape_char}{escape_char}")
        .replace("%", f"{escape_char}%")
        .replace("_", f"{escape_char}_")
    )


def _is_future_retry(retry_at: "DatetimeParam | None", queued_at: "DatetimeParam | None") -> "bool":
    if retry_at is None:
        return False
    if queued_at is None:
        return True
    parsed_retry = datetime.fromisoformat(retry_at) if isinstance(retry_at, str) else retry_at
    parsed_queued = datetime.fromisoformat(queued_at) if isinstance(queued_at, str) else queued_at
    return parsed_retry > parsed_queued


def _raw_order(expression: "str") -> "Any":
    return sql.raw(expression)
