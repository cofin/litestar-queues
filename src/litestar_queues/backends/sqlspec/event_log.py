"""SQLSpec-backed queue event history."""

import asyncio
import logging
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import replace
from hashlib import sha1
from typing import TYPE_CHECKING, Any, cast

from sqlspec import sql
from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.serializers import to_json
from sqlspec.utils.text import quote_backtick_identifier, quote_identifier, split_qualified_identifier

from litestar_queues.backends.sqlspec.schema import (
    EVENT_HISTORY_COLUMNS,
    event_history_table_name_for,
    validate_table_name,
)
from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore, _adapter_name
from litestar_queues.backends.sqlspec.stores.spanner import SpannerQueueStore
from litestar_queues.events import (
    EventHistoryExtraColumn,
    event_actor_key,
    validate_event_extra_filter,
    validate_event_history_extra_columns,
)
from litestar_queues.events._history_buffer import _HistoryBuffer
from litestar_queues.events._log_records import (
    event_log_record_from_event,
    optional_float,
    optional_int,
    parse_datetime,
    require_identical_event,
)
from litestar_queues.events.history import EventHistoryConfig, QueueEventLogRecord, QueueEventStageSummary
from litestar_queues.events.query import QueueEventQuery, event_level_rank, require_unpaginated_query
from litestar_queues.events.typing import OffsetPagination

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from contextlib import AbstractAsyncContextManager
    from datetime import datetime

    from sqlspec.builder import CreateIndex, CreateTable, Delete, DropIndex, DropTable, Select

    from litestar_queues.backends.sqlspec._typing import DatetimeParam, SQLSpecDriver, SQLSpecStoreConfig
    from litestar_queues.events.models import QueueEvent

__all__ = (
    "SQLSpecQueueEventLog",
    "SQLSpecQueueEventLogStore",
    "SpannerQueueEventLogStore",
    "create_event_log_store",
    "resolve_event_history_table_name",
)

_PORTABLE_INDEX_NAME_LENGTH = 63
_EVENT_DELETE_CHUNK_SIZE = 500
_EVENT_COLUMN_SPECS: "tuple[tuple[str, str, bool, bool], ...]" = (
    ("event_id", "id", True, True),
    ("event_type", "indexed_text", True, False),
    ("task_id", "id", False, False),
    ("task_name", "indexed_text", False, False),
    ("queue", "indexed_text", False, False),
    ("worker_id", "indexed_text", False, False),
    ("execution_backend", "indexed_text", False, False),
    ("execution_profile", "indexed_text", False, False),
    ("actor_type", "indexed_text", False, False),
    ("actor_id", "indexed_text", False, False),
    ("stage", "indexed_text", False, False),
    ("level", "indexed_text", False, False),
    ("message", "text", False, False),
    ("detail", "json", True, False),
    ("progress_current", "float", False, False),
    ("progress_total", "float", False, False),
    ("progress_percent", "float", False, False),
    ("duration_ms", "float", False, False),
    ("sequence", "integer", False, False),
    ("occurred_at", "timestamp", True, False),
    ("created_at", "timestamp", True, False),
    ("scope", "indexed_text", False, False),
    ("scope_key", "indexed_text", False, False),
    ("actor", "indexed_text", False, False),
    ("entity", "indexed_text", False, False),
)

logger = logging.getLogger(__name__)


class SQLSpecQueueEventLogStore(SQLSpecQueueStore):
    """SQLSpec statement store for backend-managed queue event history."""

    __slots__ = ("_extra_columns",)

    def __init__(
        self, *args: "Any", extra_columns: "Sequence[EventHistoryExtraColumn] | None" = None, **kwargs: "Any"
    ) -> "None":
        super().__init__(*args, **kwargs)
        if self._event_dialect_name() in {"postgres", "cockroachdb"}:
            self._table_name = self._table_name.lower()
        self._column_map = {"level": "event_level"} if self._event_dialect_name() == "oracle" else {}
        self._extra_columns = validate_event_history_extra_columns(extra_columns or ())

    @property
    def extra_columns(self) -> "tuple[EventHistoryExtraColumn, ...]":
        """Adopter-declared extra scoping columns on this event-history table."""
        return self._extra_columns

    def _all_columns(self) -> "tuple[str, ...]":
        return (*EVENT_HISTORY_COLUMNS, *(column.name for column in self._extra_columns))

    def _event_dialect_name(self) -> "str | None":
        dialect = self._data_dictionary_dialect_name()
        return "mssql" if dialect == "tsql" else dialect

    def _quote_identifier(self, identifier: "str") -> "str":
        if self._event_dialect_name() == "oracle":
            return ".".join(part.upper() for part in split_qualified_identifier(identifier) or (identifier,))
        quote = quote_backtick_identifier if self._event_dialect_name() in {"mysql", "spanner"} else quote_identifier
        parts = split_qualified_identifier(identifier)
        if not parts:
            return quote(identifier)
        return ".".join(quote(part) for part in parts)

    def _quote_unsplit_identifier(self, identifier: "str") -> "str":
        if self._event_dialect_name() == "oracle":
            return identifier.upper()
        quote = quote_backtick_identifier if self._event_dialect_name() in {"mysql", "spanner"} else quote_identifier
        return quote(identifier)

    def _index_name(self, suffix: "str") -> "str":
        name = super()._index_name(suffix)
        if len(name) <= _PORTABLE_INDEX_NAME_LENGTH:
            return name
        digest = sha1(name.encode()).hexdigest()[:8]  # noqa: S324 - stable identifier shortening.
        prefix_length = _PORTABLE_INDEX_NAME_LENGTH - len(digest) - 1
        return f"{name[:prefix_length]}_{digest}"

    def create_table_statement(self) -> "str":
        """Return table-only event-log DDL, omitting inline MySQL indexes."""
        if not self._manage_schema:
            return ""
        return self._create_event_table_sql(include_indexes=False)

    def companion_indexes(self) -> "tuple[tuple[str, str], ...]":
        """Return ``(index_name, create_sql)`` tuples for all event-history indexes."""
        if not self._manage_schema:
            return ()
        dialect = self._event_dialect_name()
        definitions = self._event_index_definitions()
        if dialect == "mysql":
            return tuple(
                (
                    self._index_name(suffix),
                    (
                        f"ALTER TABLE {self._quoted_table_name()} ADD INDEX {self._quoted_index_name(suffix)} "
                        f"({', '.join(self._quoted_col(col) for col in cols)})"
                    ),
                )
                for suffix, cols in definitions
            )
        if dialect == "mssql":
            return tuple(
                (
                    self._index_name(suffix),
                    (
                        "IF NOT EXISTS (SELECT 1 FROM sys.indexes "  # noqa: S608
                        f"WHERE name = N'{self._index_name(suffix)}' AND object_id = OBJECT_ID(N'{self.table_name}')) "
                        f"CREATE INDEX {self._quoted_index_name(suffix)} ON {self._quoted_table_name()} "
                        f"({', '.join(self._quoted_col(col) for col in cols)});"
                    ),
                )
                for suffix, cols in definitions
            )
        if dialect == "oracle":
            return tuple(
                (self._index_name(suffix), self._oracle_create_index_sql(suffix, cols)) for suffix, cols in definitions
            )
        return tuple(
            (
                self._index_name(suffix),
                self._to_sql(
                    sql
                    .create_index(self._index_name(suffix))
                    .if_not_exists()
                    .on_table(self.table_name)
                    .columns(*(self._col(col) for col in cols))
                ),
            )
            for suffix, cols in definitions
        )

    def create_statements(self) -> "list[str]":
        """Return statements that create the event-log table and indexes."""
        if not self._manage_schema:
            return []
        if self._event_dialect_name() == "mysql":
            return [self._create_event_table_sql(include_indexes=True)]
        return [self.create_table_statement(), *(stmt for _, stmt in self.companion_indexes())]

    def prepare_schema_sync(self, driver: "Any") -> "None":
        """No-op hook preventing queue-store schema prep leakage."""

    async def prepare_schema_async(self, driver: "Any") -> "None":
        """No-op hook preventing queue-store schema prep leakage."""

    def reconcile_storage_options_sync(self, driver: "Any") -> "None":
        """No-op hook preventing queue-store storage option leakage."""

    async def reconcile_storage_options_async(self, driver: "Any") -> "None":
        """No-op hook preventing queue-store storage option leakage."""

    def drop_statements(self) -> "list[str]":
        """Return statements that drop event-log artifacts."""
        if not self._manage_schema:
            return []
        if self._event_dialect_name() == "oracle":

            def _oracle_drop(name: "str") -> "str":
                return f"""
                BEGIN
                    EXECUTE IMMEDIATE 'DROP INDEX {self._index_name(name)}';
                EXCEPTION
                    WHEN OTHERS THEN
                        IF SQLCODE != -1418 AND SQLCODE != -942 THEN
                            RAISE;
                        END IF;
                END;
                """

            def _oracle_drop_tbl() -> "str":
                return f"""
                BEGIN
                    EXECUTE IMMEDIATE 'DROP TABLE {self._quoted_table_name()} CASCADE CONSTRAINTS';
                EXCEPTION
                    WHEN OTHERS THEN
                        IF SQLCODE != -942 THEN
                            RAISE;
                        END IF;
                END;
                """

            return [
                *(_oracle_drop(column.name) for column in reversed(self._extra_columns) if column.indexed),
                _oracle_drop("occurred_at"),
                _oracle_drop("actor_id"),
                _oracle_drop("task_name"),
                _oracle_drop("task_id"),
                _oracle_drop_tbl(),
            ]
        if self._event_dialect_name() == "mssql":

            def _mssql_drop(name: "str") -> "str":
                return (
                    "IF EXISTS (SELECT 1 FROM sys.indexes "  # noqa: S608
                    f"WHERE name = N'{self._index_name(name)}' AND object_id = OBJECT_ID(N'{self.table_name}')) "
                    f"DROP INDEX [{self._index_name(name)}] ON {self._quoted_table_name()};"
                )

            return [
                *(_mssql_drop(column.name) for column in reversed(self._extra_columns) if column.indexed),
                _mssql_drop("occurred_at"),
                _mssql_drop("actor_id"),
                _mssql_drop("task_name"),
                _mssql_drop("task_id"),
                f"IF OBJECT_ID(N'{self.table_name}', N'U') IS NOT NULL DROP TABLE {self._quoted_table_name()};",
            ]
        if self._event_dialect_name() == "mysql":
            return [self._to_sql(sql.drop_table(self.table_name).if_exists())]
        return [
            *(
                self._to_sql(sql.drop_index(self._index_name(column.name)).if_exists())
                for column in reversed(self._extra_columns)
                if column.indexed
            ),
            self._to_sql(sql.drop_index(self._index_name("entity")).if_exists()),
            self._to_sql(sql.drop_index(self._index_name("scope_key")).if_exists()),
            self._to_sql(sql.drop_index(self._index_name("occurred_at")).if_exists()),
            self._to_sql(sql.drop_index(self._index_name("actor_id")).if_exists()),
            self._to_sql(sql.drop_index(self._index_name("task_name")).if_exists()),
            self._to_sql(sql.drop_index(self._index_name("task_id")).if_exists()),
            self._to_sql(sql.drop_table(self.table_name).if_exists()),
        ]

    def insert_events_template(self) -> "str":
        """Return a parametrized batch INSERT template for event rows."""
        names = self._all_columns()
        columns = ", ".join(self._quoted_col(column) for column in names)
        placeholders = ", ".join(f":{self.parameter_name(column)}" for column in names)
        return f"INSERT INTO {self._quoted_table_name()} ({columns}) VALUES ({placeholders})"  # noqa: S608

    def select_existing_event_ids(self, event_ids: "Sequence[str]") -> "Select":
        """Fetch immutable content for one bounded replay lookup."""
        return (
            sql.select(*self._select_columns()).from_(self.table_name).where_in(self._col("event_id"), list(event_ids))
        )

    def parameter_name(self, column: "str") -> "str":
        """Return the bind parameter name for a public event column."""
        return self._col(column)

    def _select_columns(self) -> "tuple[Any, ...]":
        return tuple(self._col(column) if self._col(column) != column else column for column in self._all_columns())

    def select_events(self, query: "QueueEventQuery", extra: "Mapping[str, str] | None" = None) -> "Select":
        """Return a SELECT for event-log records.

        Raises:
            ValueError: If ``extra`` names a column that was not declared.
        """
        statement = self._filter_events(sql.select(*self._select_columns()).from_(self.table_name), query, extra)

        if query.order == "asc":
            statement = statement.order_by(
                _raw_order("occurred_at ASC"), _raw_order("COALESCE(sequence, 0) ASC"), _raw_order("event_id ASC")
            )
        else:
            statement = statement.order_by(
                _raw_order("occurred_at DESC"), _raw_order("COALESCE(sequence, 0) DESC"), _raw_order("event_id DESC")
            )

        if query.offset:
            statement = statement.offset(query.offset)
        return statement.limit(query.limit) if query.limit is not None else statement

    def count_events(self, query: "QueueEventQuery", extra: "Mapping[str, str] | None" = None) -> "Select":
        """Count matching event-log records before ordering and pagination."""
        return self._filter_events(sql.select(sql.count("*").as_("total")).from_(self.table_name), query, extra)

    def _filter_events(
        self, statement: "Select", query: "QueueEventQuery", extra: "Mapping[str, str] | None"
    ) -> "Select":
        filters = dict(query.filters())
        if extra:
            filters.update(validate_event_extra_filter(extra, self._extra_columns))
        for name, value in filters.items():
            statement = statement.where_eq(self._col(name), value)
        return statement

    def _query_where_sql(self, query: "QueueEventQuery | None") -> "tuple[str, dict[str, Any]]":
        if query is None:
            return "", {}
        clauses: "list[str]" = []
        params: "dict[str, Any]" = {}
        for name, value in query.filters():
            param_name = f"summary_filter_{name}"
            clauses.append(f"{self._quoted_col(name)} = :{param_name}")
            params[param_name] = value
        if not clauses:
            return "", {}
        return f" WHERE {' AND '.join(clauses)}", params

    def summarize_stages(self, *, task_name: "str | None" = None) -> "tuple[str, dict[str, Any]]":
        """Return SQL and parameters for per-stage event summaries."""
        params: "dict[str, Any]" = {}
        where = ""
        if task_name is not None:
            where = f" WHERE {self._quoted_col('task_name')} = :task_name"
            params["task_name"] = task_name
        statement = (
            f"SELECT {self._quoted_col('stage')} AS stage, "  # noqa: S608
            "COUNT(*) AS event_count, "
            f"COALESCE(SUM({self._quoted_col('duration_ms')}), 0) AS total_duration_ms, "
            f"MIN({self._quoted_col('occurred_at')}) AS first_event_at, "
            f"MAX({self._quoted_col('occurred_at')}) AS last_event_at "
            f"FROM {self._quoted_table_name()}"
            f"{where} "
            f"GROUP BY {self._quoted_col('stage')} "
            f"ORDER BY {self._quoted_col('stage')} ASC"
        )
        return statement, params

    def stage_summary_queries(
        self, query: "QueueEventQuery | None" = None
    ) -> "tuple[tuple[str, dict[str, Any]], tuple[str, dict[str, Any]], tuple[str, dict[str, Any]]]":
        """Return aggregate, distinct-level, and latest-row SQL queries for ``summarize_stages``.

        Uses ``GROUP BY`` and ``ROW_NUMBER()`` window functions over derived
        subqueries so no correlated scalar subqueries are emitted. Aliases the
        level column as ``stage_level`` to avoid Oracle's reserved ``LEVEL``
        keyword.
        """
        table = self._quoted_table_name()
        stage_col = self._quoted_col("stage")
        duration_col = self._quoted_col("duration_ms")
        occurred_col = self._quoted_col("occurred_at")
        sequence_col = self._quoted_col("sequence")
        event_id_col = self._quoted_col("event_id")
        message_col = self._quoted_col("message")
        level_col = self._quoted_col("level")
        where, params = self._query_where_sql(query)
        non_empty_level = (
            f"{level_col} IS NOT NULL"
            if self._event_dialect_name() == "oracle"
            else f"({level_col} IS NOT NULL AND {level_col} <> '')"
        )
        level_where = f"{where} AND {non_empty_level}" if where else f" WHERE {non_empty_level}"
        agg_sql = (
            f"SELECT {stage_col} AS stage, "  # noqa: S608
            "COUNT(*) AS event_count, "
            f"COALESCE(SUM({duration_col}), 0) AS total_duration_ms, "
            f"MIN({occurred_col}) AS first_event_at, "
            f"MAX({occurred_col}) AS last_event_at "
            f"FROM {table}{where} "
            f"GROUP BY {stage_col}"
        )
        levels_sql = (
            f"SELECT stage, stage_level FROM ("  # noqa: S608
            f"SELECT {stage_col} AS stage, {level_col} AS stage_level, "
            f"{occurred_col} AS occurred_at, {sequence_col} AS sequence, {event_id_col} AS event_id, "
            f"ROW_NUMBER() OVER (PARTITION BY {stage_col}, {level_col} "
            f"ORDER BY {occurred_col} DESC, COALESCE({sequence_col}, 0) DESC, {event_id_col} DESC) AS rn "
            f"FROM {table}{level_where}) ranked_levels "
            "WHERE rn = 1 "
            "ORDER BY occurred_at ASC, COALESCE(sequence, 0) ASC, event_id ASC"
        )
        newest_sql = (
            f"SELECT stage, sequence, message, stage_level FROM ("  # noqa: S608
            f"SELECT {stage_col} AS stage, {sequence_col} AS sequence, "
            f"{message_col} AS message, {level_col} AS stage_level, "
            f"ROW_NUMBER() OVER (PARTITION BY {stage_col} "
            f"ORDER BY {occurred_col} DESC, COALESCE({sequence_col}, 0) DESC, {event_id_col} DESC) AS rn "
            f"FROM {table}{where}) ranked_events "
            "WHERE rn = 1"
        )
        return (agg_sql, dict(params)), (levels_sql, dict(params)), (newest_sql, dict(params))

    def select_event_ids_before(
        self,
        *,
        before: "DatetimeParam",
        limit: "int | None",
        match: "QueueEventQuery | None" = None,
        exclude: "Sequence[QueueEventQuery]" = (),
    ) -> "Select":
        """Return a SELECT of the oldest bounded event ids before a cutoff.

        Uses ``CASE WHEN (...) THEN 1 ELSE 0 END = 0`` for exclusion predicates
        so rows with ``NULL`` in an excluded column remain eligible for deletion.

        Raises:
            ValueError: If ``limit`` is less than 1.
        """
        if limit is not None and limit < 1:
            msg = f"Event cleanup limit must be at least 1, got {limit}."
            raise ValueError(msg)
        statement = (
            sql
            .select("event_id")
            .from_(self.table_name)
            .where("occurred_at < :event_log_before", event_log_before=before)
        )
        if match is not None:
            statement = self._filter_events(statement, match, None)
        for index, excluded in enumerate(exclude):
            excluded_filters = excluded.filters()
            if not excluded_filters:
                statement = statement.where("1 = 0")
                continue
            conditions: "list[str]" = []
            params: "dict[str, Any]" = {}
            for column, value in excluded_filters:
                param_name = f"event_log_excl_{index}_{column}"
                conditions.append(f"{self._col(column)} = :{param_name}")
                params[param_name] = value
            statement = statement.where(f"CASE WHEN ({' AND '.join(conditions)}) THEN 1 ELSE 0 END = 0", **params)
        statement = statement.order_by(
            _raw_order("occurred_at ASC"), _raw_order("COALESCE(sequence, 0) ASC"), _raw_order("event_id ASC")
        )
        return statement.limit(limit) if limit is not None else statement

    def delete_events_by_ids(self, *, event_ids: "Sequence[str]") -> "Delete":
        """Return a DELETE statement scoped to the given event ids."""
        return sql.delete(self.table_name).where_in("event_id", list(event_ids))

    def serialize_detail(self, detail: "dict[str, Any]") -> "Any":
        """Serialize event detail payloads with the SQLSpec JSON serializer.

        SQLSpec's ``asyncpg`` and ``cockroach_asyncpg`` JSON/JSONB codecs
        JSON-encode ``str`` inputs while passing ``bytes`` payloads through
        verbatim as UTF-8 JSON.

        Returns:
            The adapter-shaped serialized detail payload.
        """
        adapter = _adapter_name(self._config)
        if adapter == "psqlpy":
            return detail
        if adapter in {"asyncpg", "cockroach_asyncpg"}:
            features = getattr(self._config, "driver_features", None)
            codecs_enabled = bool(features.get("enable_json_codecs", True)) if isinstance(features, Mapping) else True
            if codecs_enabled:
                return to_json(detail, as_bytes=True)
        return self._serialize_json(detail)

    def deserialize_detail(self, value: "Any") -> "dict[str, Any]":
        """Deserialize event detail payloads returned by a SQLSpec driver.

        Returns:
            The decoded detail mapping, or an empty mapping for non-object JSON.
        """
        if isinstance(value, dict):
            return value
        detail = self.deserialize_json("detail", value)
        return detail if isinstance(detail, dict) else {}

    def _column_sql_type(self, kind: "str") -> "str":
        if kind == "id":
            return self._id_type()
        if kind == "indexed_text":
            return self._indexed_text_type()
        if kind == "text":
            return self._text_type()
        if kind == "json":
            return self._json_type()
        if kind == "float":
            return self._float_type()
        if kind == "integer":
            return self._integer_type()
        return self._timestamp_type()

    def _create_event_table_statement(self) -> "CreateTable":
        statement = sql.create_table(self.table_name).if_not_exists()
        for name, kind, not_null, primary_key in _EVENT_COLUMN_SPECS:
            statement = statement.column(
                self._col(name),
                self._column_sql_type(kind),
                not_null=not_null and not primary_key,
                primary_key=primary_key,
            )
        for column in self._extra_columns:
            statement = statement.column(column.name, self._indexed_text_type())
        return statement

    def _event_index_definitions(self) -> "tuple[tuple[str, tuple[str, ...]], ...]":
        """Return canonical ``(suffix, columns)`` index definitions for event history."""
        return (
            ("task_id", ("task_id", "sequence", "occurred_at")),
            ("task_name", ("task_name", "stage", "occurred_at")),
            ("actor_id", ("actor_id", "occurred_at")),
            ("occurred_at", ("occurred_at",)),
            ("scope_key", ("scope_key", "occurred_at")),
            ("entity", ("entity", "occurred_at")),
            *((column.name, (column.name, "occurred_at")) for column in self._extra_columns if column.indexed),
        )

    def _raw_event_column_definitions(self) -> "list[str]":
        definitions: "list[str]" = []
        for name, kind, not_null, primary_key in _EVENT_COLUMN_SPECS:
            suffix = " PRIMARY KEY" if primary_key else (" NOT NULL" if not_null else "")
            definitions.append(f"{self._quoted_col(name)} {self._column_sql_type(kind)}{suffix}")
        definitions.extend(
            f"{self._quoted_col(column.name)} {self._indexed_text_type()}" for column in self._extra_columns
        )
        return definitions

    def _create_event_table_sql(self, *, include_indexes: "bool" = True) -> "str":
        dialect = self._event_dialect_name()
        if dialect == "mssql":
            column_sql = ",\n  ".join(self._raw_event_column_definitions())
            return f"""
            IF OBJECT_ID(N'{self.table_name}', N'U') IS NULL
            BEGIN
                CREATE TABLE {self._quoted_table_name()} (
                    {column_sql}
                )
            END
            """
        if dialect == "oracle":
            column_sql = ",\n  ".join(self._raw_event_column_definitions())
            return f"""
            BEGIN
                EXECUTE IMMEDIATE 'CREATE TABLE {self._quoted_table_name()} (
                    {column_sql}
                )';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE != -955 THEN
                        RAISE;
                    END IF;
            END;
            """
        if dialect == "mysql":
            entries = self._raw_event_column_definitions()
            if include_indexes:
                entries.extend(
                    f"INDEX {self._quoted_index_name(suffix)} ({', '.join(self._quoted_col(col) for col in cols)})"
                    for suffix, cols in self._event_index_definitions()
                )
            column_sql = ",\n  ".join(entries)
            return f"CREATE TABLE IF NOT EXISTS {self._quoted_table_name()} (\n  {column_sql}\n)"

        return self._qualify_created_table(self._to_sql(self._create_event_table_statement()))

    def _oracle_create_index_sql(self, suffix: "str", columns: "tuple[str, ...]") -> "str":
        cols_sql = ", ".join(self._quoted_col(col) for col in columns)
        return f"""
        BEGIN
            EXECUTE IMMEDIATE 'CREATE INDEX {self._index_name(suffix)} ON {self._quoted_table_name()} ({cols_sql})';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -955 AND SQLCODE != -1408 THEN
                    RAISE;
                END IF;
        END;
        """

    def _float_type(self) -> "str":
        return self._dialect_type("float", fallback="REAL")

    def _to_sql(self, statement: "CreateIndex | CreateTable | DropIndex | DropTable") -> "str":
        return statement.build(dialect=self.dialect_name).sql


class SpannerQueueEventLogStore(SQLSpecQueueEventLogStore, SpannerQueueStore):
    """Spanner event-log store using native DDL operations."""

    __slots__ = ()

    auto_native_json_columns = frozenset({"detail"})

    def serialize_detail(self, detail: "dict[str, Any]") -> "Any":
        """Serialize event detail payloads as native Spanner JSON parameters.

        Returns:
            A Spanner JSON parameter value wrapping ``detail``.
        """
        return self.serialize_json("detail", detail)

    def create_table_statement(self) -> "str":
        """Return the Spanner event-log ``CREATE TABLE`` statement."""
        if not self._manage_schema:
            return ""
        columns = [
            f"{self._quote_identifier(name)} {self._column_sql_type(kind)}{' NOT NULL' if not_null else ''}"
            for name, kind, not_null, _ in _EVENT_COLUMN_SPECS
        ]
        columns.extend(
            f"{self._quote_identifier(column.name)} {self._indexed_text_type()}" for column in self._extra_columns
        )
        column_sql = ",\n  ".join(columns)
        return (
            f"CREATE TABLE {self._quoted_table_name()} (\n  {column_sql}\n) "
            f"PRIMARY KEY ({self._quote_identifier('event_id')})"
        )

    def companion_indexes(self) -> "tuple[tuple[str, str], ...]":
        """Return ``(index_name, create_sql)`` tuples for Spanner event-log indexes."""
        if not self._manage_schema:
            return ()
        return tuple(
            (
                self._index_name(suffix),
                (
                    f"CREATE INDEX {self._quoted_index_name(suffix)} ON {self._quoted_table_name()} "
                    f"({', '.join(self._quote_identifier(col) for col in cols)})"
                ),
            )
            for suffix, cols in self._event_index_definitions()
        )

    def create_statements(self) -> "list[str]":
        """Return Spanner-compatible event-log table and index statements."""
        if not self._manage_schema:
            return []
        return [self.create_table_statement(), *(stmt for _, stmt in self.companion_indexes())]

    def drop_statements(self) -> "list[str]":
        """Return Spanner-compatible event-log DROP statements."""
        if not self._manage_schema:
            return []
        return [
            *(
                f"DROP INDEX {self._quoted_index_name(column.name)}"
                for column in reversed(self._extra_columns)
                if column.indexed
            ),
            f"DROP INDEX {self._quoted_index_name('entity')}",
            f"DROP INDEX {self._quoted_index_name('scope_key')}",
            f"DROP INDEX {self._quoted_index_name('occurred_at')}",
            f"DROP INDEX {self._quoted_index_name('actor_id')}",
            f"DROP INDEX {self._quoted_index_name('task_name')}",
            f"DROP INDEX {self._quoted_index_name('task_id')}",
            f"DROP TABLE {self._quoted_table_name()}",
        ]


class SQLSpecQueueEventLog:
    """Buffered SQLSpec event-history writer and query interface."""

    __slots__ = ("_buffer", "_datetime_serializer", "_logger", "_session_factory", "_store")

    def __init__(
        self,
        *,
        session_factory: "Callable[[], AbstractAsyncContextManager[SQLSpecDriver]]",
        datetime_serializer: "Callable[[datetime], datetime | str]",
        config: "EventHistoryConfig",
        store: "SQLSpecQueueEventLogStore",
        runtime_logger: "logging.Logger | None" = None,
    ) -> "None":
        self._session_factory = session_factory
        self._datetime_serializer = datetime_serializer
        self._store = store
        self._buffer = _HistoryBuffer(config, self._write_history_batch)
        self._logger = runtime_logger or logger

    @property
    def extra_columns(self) -> "tuple[EventHistoryExtraColumn, ...]":
        """Declared extra scoping columns for this event log."""
        return self._store.extra_columns

    async def publish_event(self, event: "QueueEvent") -> "None":
        """Accept an immutable event for bounded, timed persistence."""
        await self._buffer.enqueue(self._record_from_event(event))

    async def publish_event_after_commit(
        self, event: "QueueEvent", *, release: "Callable[[], Awaitable[None]]", barrier: "bool" = False
    ) -> "None":
        """Release the live callback only after history commits."""
        await self._buffer.enqueue(self._record_from_event(event), release=release, barrier=barrier)

    async def flush_events(self) -> "None":
        """Attempt accepted history and its ordered live releases."""
        await self._buffer.flush()

    async def aclose(self) -> "None":
        """Stop admission and finish the history coordinator before pool cleanup."""
        await self._buffer.stop()

    def _record_from_event(self, event: "QueueEvent") -> "QueueEventLogRecord":
        record = event_log_record_from_event(event, extra_columns=self._store.extra_columns)
        return replace(record, actor=event_actor_key(event.actor))

    async def _write_history_batch(self, records: "Sequence[QueueEventLogRecord]") -> "None":
        for attempt in range(2):
            try:
                await self._write_transaction(records)
            except Exception as exc:
                if attempt == 0 and _is_duplicate_event_error(exc):
                    continue
                raise
            else:
                return

    async def _write_transaction(self, records: "Sequence[QueueEventLogRecord]") -> "None":
        primary: BaseException | None = None
        try:
            async with self._session_factory() as driver:
                try:
                    await driver.begin()
                    await self._insert_missing_records(driver, records)
                    await driver.commit()
                except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001
                    primary = exc
                    try:
                        await driver.rollback()
                    except asyncio.CancelledError as cancelled:
                        primary = cancelled
                    except Exception:
                        with suppress(Exception):
                            self._logger.warning("SQLSpec event history rollback failed", exc_info=True)
                    raise primary from primary.__cause__
        except BaseException as cleanup:
            if isinstance(cleanup, asyncio.CancelledError):
                raise
            if primary is not None:
                if cleanup is not primary:
                    with suppress(Exception):
                        self._logger.warning("SQLSpec event history session cleanup also failed", exc_info=True)
                raise primary from primary.__cause__
            raise
        if primary is not None:
            raise primary

    async def _insert_missing_records(
        self, driver: "SQLSpecDriver", records: "Sequence[QueueEventLogRecord]"
    ) -> "None":
        incoming: dict[str, tuple[QueueEventLogRecord | None, dict[str, Any]]] = {}
        for record in records:
            params = self._params_from_record(record)
            previous = incoming.get(record.event_id)
            if previous is not None:
                previous_canonical = previous[0] if previous[0] is not None else self._record_from_row(previous[1])
                canonical = self._record_from_row(params)
                normalized = await self._comparison_records(driver, (previous_canonical, canonical))
                require_identical_event(*normalized)
                if previous[0] is None:
                    incoming[record.event_id] = (previous_canonical, previous[1])
            else:
                incoming[record.event_id] = (None, params)
        missing = dict(incoming)
        event_ids = tuple(incoming)
        for start in range(0, len(event_ids), 500):
            rows = await driver.select(self._store.select_existing_event_ids(event_ids[start : start + 500]))
            if not rows:
                continue
            existing = [self._record_from_row(cast("dict[str, Any]", row)) for row in rows]
            candidates = [
                (item[0] if item[0] is not None else self._record_from_row(item[1]))
                for record in existing
                for item in (incoming[record.event_id],)
            ]
            compared = await self._comparison_records(driver, candidates)
            for stored, candidate in zip(existing, compared, strict=True):
                stored = self._record_from_row(self._params_from_record(stored))
                require_identical_event(stored, candidate)
                missing.pop(stored.event_id, None)
        if missing:
            statement = self._store.insert_events_template()
            values = [item[1] for item in missing.values()]
            if _adapter_name(self._store._config) == "arrow_odbc":  # noqa: SLF001
                for params in values:
                    await driver.execute(statement, params)
            else:
                await driver.execute_many(statement, values)

    async def _comparison_records(
        self, driver: "SQLSpecDriver", records: "Sequence[QueueEventLogRecord]"
    ) -> "list[QueueEventLogRecord]":
        if not records:
            return list(records)
        dialect = self._store._event_dialect_name()  # noqa: SLF001
        float_type = self._store._float_type()  # noqa: SLF001
        normalized: list[QueueEventLogRecord] = []
        for start in range(0, len(records), 100):
            batch = records[start : start + 100]
            parameters: dict[str, Any] = {}
            projections = []
            changes: list[dict[str, Any]] = [{} for _ in batch]
            bindings: list[tuple[int, str, str]] = []
            for index, record in enumerate(batch):
                columns = [
                    (column, getattr(record, column), float_type)
                    for column in ("progress_current", "progress_total", "progress_percent", "duration_ms")
                    if getattr(record, column) is not None
                ]
                if dialect == "mysql":
                    columns.append(("occurred_at", self._datetime_serializer(record.occurred_at), "DATETIME"))
                for column, value, data_type in columns:
                    name = f"value_{len(parameters)}"
                    parameters[name] = value
                    projections.append(f"CAST(:{name} AS {data_type}) AS {name}")
                    bindings.append((index, column, name))
            if parameters:
                statement = "SELECT " + ", ".join(projections)
                if dialect == "oracle":
                    statement += " FROM DUAL"
                rows = await driver.select(statement, parameters)
                for index, column, name in bindings:
                    value = rows[0][name]
                    changes[index][column] = parse_datetime(value) if column == "occurred_at" else optional_float(value)
            normalized.extend(replace(record, **change) for record, change in zip(batch, changes, strict=True))
        return normalized

    async def query_events(
        self, query: "QueueEventQuery | None" = None, *, extra: "Mapping[str, str] | None" = None
    ) -> "OffsetPagination[QueueEventLogRecord]":
        """Query durable event history with the total before pagination.

        Page and count statements share a session; their consistency under
        concurrent writes follows the configured transaction isolation.
        """
        query = query or QueueEventQuery()
        await self.flush_events()
        async with self._session_factory() as driver:
            rows = await driver.select(self._store.select_events(query, extra=extra))
            count_rows = await driver.select(self._store.count_events(query, extra=extra))
        records = [self._record_from_row(cast("dict[str, Any]", row)) for row in rows]
        total = int(count_rows[0]["total"])
        limit = total if query.limit is None else query.limit
        return OffsetPagination(items=records, total=total, offset=query.offset, limit=limit)

    async def summarize_stages(self, query: "QueueEventQuery | None" = None) -> "list[QueueEventStageSummary]":
        """Return per-stage event history aggregates computed in SQL."""
        require_unpaginated_query(query)
        await self.flush_events()
        (agg_sql, agg_params), (levels_sql, levels_params), (newest_sql, newest_params) = (
            self._store.stage_summary_queries(query)
        )
        async with self._session_factory() as driver:
            agg_rows = await driver.select(agg_sql, agg_params)
            if not agg_rows:
                return []
            level_rows = await driver.select(levels_sql, levels_params)
            newest_rows = await driver.select(newest_sql, newest_params)
        worst_by_stage: dict[str | None, tuple[int, str]] = {}
        worst_by_fold: dict[str, tuple[int, str]] = {}
        for row in level_rows:
            stage = cast("str | None", row["stage"])
            level = str(row["stage_level"])
            rank = event_level_rank(level)
            current = worst_by_stage.get(stage)
            if current is None or rank >= current[0]:
                worst_by_stage[stage] = (rank, level)
                if stage is not None:
                    worst_by_fold[stage.casefold()] = (rank, level)
        newest_by_stage = {cast("str | None", row["stage"]): row for row in newest_rows}
        newest_by_fold = {stage.casefold(): row for stage, row in newest_by_stage.items() if stage is not None}
        summaries: list[QueueEventStageSummary] = []
        for row in agg_rows:
            stage = cast("str | None", row["stage"])
            newest_row = newest_by_stage.get(stage)
            if newest_row is None and stage is not None:
                newest_row = newest_by_fold.get(stage.casefold())
            raw_duration = row["total_duration_ms"]
            first_raw = row["first_event_at"]
            last_raw = row["last_event_at"]
            worst = worst_by_stage.get(stage)
            if worst is None and stage is not None:
                worst = worst_by_fold.get(stage.casefold())
            summaries.append(
                QueueEventStageSummary(
                    stage=stage,
                    event_count=int(row["event_count"]),
                    total_duration_ms=float(raw_duration) if raw_duration is not None else 0.0,
                    first_event_at=parse_datetime(first_raw) if first_raw is not None else None,
                    last_event_at=parse_datetime(last_raw) if last_raw is not None else None,
                    latest_sequence=optional_int(newest_row["sequence"]) if newest_row is not None else None,
                    latest_message=cast("str | None", newest_row["message"]) if newest_row is not None else None,
                    worst_level=worst[1] if worst is not None else None,
                )
            )
        summaries.sort(key=lambda summary: (summary.stage is not None, summary.stage or ""))
        return summaries

    async def cleanup_events(
        self,
        *,
        before: "datetime",
        match: "QueueEventQuery | None" = None,
        exclude: "Sequence[QueueEventQuery]" = (),
        limit: "int | None" = None,
    ) -> "int":
        """Delete event history older than ``before``.

        ``limit`` bounds one batch, deleting the oldest matching rows first
        (oldest ``occurred_at``, then ``COALESCE(sequence, 0)``, then ``event_id``).

        Returns:
            Number of deleted event-history rows.
        """
        await self.flush_events()
        if (limit is not None and limit <= 0) or any(not excluded.filters() for excluded in exclude):
            return 0
        serialized_before = self._datetime_serializer(before)
        reliable_rowcount = bool(getattr(self._store._config, "supports_reliable_rowcount", False))  # noqa: SLF001
        deleted_count = 0
        async with self._session_factory() as driver:
            await driver.begin()
            try:
                rows = await driver.select(
                    self._store.select_event_ids_before(
                        before=serialized_before, limit=limit, match=match, exclude=exclude
                    )
                )
                event_ids = [str(row["event_id"]) for row in rows]
                for start in range(0, len(event_ids), _EVENT_DELETE_CHUNK_SIZE):
                    chunk = event_ids[start : start + _EVENT_DELETE_CHUNK_SIZE]
                    result = await driver.execute(self._store.delete_events_by_ids(event_ids=chunk))
                    if reliable_rowcount:
                        deleted_count += int(getattr(result, "rows_affected", 0) or 0)
                    else:
                        deleted_count += len(chunk)
                await driver.commit()
            except BaseException:
                with suppress(Exception):
                    await driver.rollback()
                raise
        return deleted_count

    def _params_from_record(self, record: "QueueEventLogRecord") -> "dict[str, Any]":
        params = {column: getattr(record, column) for column in EVENT_HISTORY_COLUMNS}
        params["detail"] = self._store.serialize_detail(record.detail)
        params["occurred_at"] = self._datetime_serializer(record.occurred_at)
        params["created_at"] = self._datetime_serializer(record.created_at)
        params.update({column.name: record.extra.get(column.name) for column in self._store.extra_columns})
        level_parameter = self._store.parameter_name("level")
        if level_parameter != "level":
            params[level_parameter] = params.pop("level")
        if self._store._event_dialect_name() == "oracle":  # noqa: SLF001
            params = {key: None if value == "" else value for key, value in params.items()}
        return params

    def _record_from_row(self, row: "dict[str, Any]") -> "QueueEventLogRecord":
        extra = {
            column.name: str(row[column.name])
            for column in self._store.extra_columns
            if column.name in row and row[column.name] is not None
        }
        return QueueEventLogRecord(
            event_id=str(row["event_id"]),
            event_type=str(row["event_type"]),
            task_id=cast("str | None", row["task_id"]),
            task_name=cast("str | None", row["task_name"]),
            queue=cast("str | None", row["queue"]),
            worker_id=cast("str | None", row["worker_id"]),
            execution_backend=cast("str | None", row["execution_backend"]),
            execution_profile=cast("str | None", row["execution_profile"]),
            actor_type=cast("str | None", row["actor_type"]),
            actor_id=cast("str | None", row["actor_id"]),
            stage=cast("str | None", row["stage"]),
            level=cast("str | None", row.get("level", row.get("event_level"))),
            message=cast("str | None", row["message"]),
            detail=self._store.deserialize_detail(row["detail"]),
            progress_current=optional_float(row["progress_current"]),
            progress_total=optional_float(row["progress_total"]),
            progress_percent=optional_float(row["progress_percent"]),
            duration_ms=optional_float(row["duration_ms"]),
            sequence=optional_int(row["sequence"]),
            extra=extra,
            occurred_at=parse_datetime(row["occurred_at"]),
            created_at=parse_datetime(row["created_at"]),
            scope=cast("str | None", row.get("scope")),
            scope_key=cast("str | None", row.get("scope_key")),
            actor=cast("str | None", row.get("actor")),
            entity=cast("str | None", row.get("entity")),
        )


def create_event_log_store(
    config: "SQLSpecStoreConfig",
    *,
    queue_table_name: "str",
    event_history_table_name: "str | None" = None,
    manage_schema: "bool" = True,
    extra_columns: "Sequence[EventHistoryExtraColumn]" = (),
) -> "SQLSpecQueueEventLogStore":
    """Create an event-log store for a SQLSpec adapter configuration.

    Returns:
        SQLSpec event-log store configured for the resolved event-log table.
    """
    store_type = SpannerQueueEventLogStore if _adapter_name(config) == "spanner" else SQLSpecQueueEventLogStore
    return store_type(
        config,
        table_name=resolve_event_history_table_name(
            queue_table_name, event_history_table_name=event_history_table_name
        ),
        manage_schema=manage_schema,
        extra_columns=extra_columns,
    )


def resolve_event_history_table_name(
    queue_table_name: "str", *, event_history_table_name: "str | None" = None
) -> "str":
    """Resolve the SQLSpec event-log table name for a queue table.

    Returns:
        The explicit event-log table name, or the derived queue-table event log name.
    """
    if event_history_table_name is not None:
        return validate_table_name(event_history_table_name)
    return event_history_table_name_for(queue_table_name)


def _is_duplicate_event_error(error: "BaseException") -> "bool":
    return isinstance(error, UniqueViolationError)


def _raw_order(expression: "str") -> "Any":
    return sql.raw(expression)
