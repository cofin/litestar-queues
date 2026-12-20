"""spanner SQLSpec queue store."""

import math
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from sqlspec.utils.serializers import from_json

from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore, _escape_like_prefix

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ("SpannerQueueStore",)


class SpannerQueueStore(SQLSpecQueueStore):
    """spanner-specific SQLSpec queue statement store."""

    __slots__ = ()

    data_dictionary_dialect: "ClassVar[str | None]" = "spanner"
    identifier_quote_style: 'ClassVar[Literal["double", "backtick", "none"]]' = "backtick"
    skip_cleanup_rollback: "ClassVar[bool]" = True
    auto_native_json_columns: "ClassVar[frozenset[str]]" = frozenset({
        "args_json",
        "kwargs_json",
        "metadata_json",
        "result_json",
    })
    supports_native_uuid_id: "ClassVar[bool]" = False

    def create_statements(self) -> "list[str]":
        """Return statements that create the Spanner queue table and indexes."""
        if not self._manage_schema:
            return []
        return [self._build_create_table_sql(), *self._create_index_statements()]

    def drop_statements(self) -> "list[str]":
        """Return statements that drop Spanner queue artifacts."""
        if not self._manage_schema:
            return []
        return [
            self.drop_dispatch_repair_index_sql().replace("DROP INDEX ", "DROP INDEX IF EXISTS ", 1),
            f"DROP INDEX {self._quoted_index_name('task_key')}",
            f"DROP INDEX {self._quoted_index_name('list')}",
            f"DROP INDEX {self._quoted_index_name('created')}",
            f"DROP INDEX {self._quoted_index_name('heartbeat')}",
            f"DROP INDEX {self._quoted_index_name('pending')}",
            f"DROP TABLE {self._quoted_table_name()}",
        ]

    def create_schema_for_config(self, config: "Any") -> "None":
        """Create Spanner schema objects through the native DDL operation API."""
        if not self._manage_schema:
            return
        get_database = getattr(config, "get_database", None)
        if not callable(get_database):
            msg = "Spanner queue schema creation requires a SQLSpec SpannerSyncConfig."
            raise TypeError(msg)
        database = get_database()
        _execute_spanner_ddl_batch(database, self.create_statements())

    def reservation_prefix_param(self) -> "str":
        """Return the backslash-escaped ``LIKE`` pattern for Spanner GoogleSQL."""
        escaped = _escape_like_prefix(EXTERNAL_DISPATCH_RESERVATION_PREFIX, escape_char="\\")
        return f"{escaped}%"

    def _not_reserved_sql(self, column: "str") -> "str":
        return f"({column} IS NULL OR {column} NOT LIKE :reservation_prefix)"

    def serialize_json(self, canonical: "str", value: "Any") -> "Any":
        """Serialize JSON values as native Spanner JSON parameters.

        Returns:
            A Spanner JSON parameter value for JSON columns, otherwise a
            serialized JSON value.
        """
        if canonical in self._native_json_columns:
            from sqlspec.adapters.spanner import spanner_json

            return spanner_json(value)
        return super().serialize_json(canonical, value)

    def deserialize_json(self, canonical: "str", value: "Any") -> "Any":
        """Deserialize native Spanner JSON wrappers into Python values.

        Returns:
            The decoded Python JSON value.
        """
        if canonical in self._native_json_columns:
            return _deserialize_spanner_json(value)
        return super().deserialize_json(canonical, value)

    def _build_create_table_sql(self) -> "str":
        columns = [
            f"{self._quoted_col('id')} {self._id_type()} NOT NULL",
            f"{self._quoted_col('task_name')} {self._indexed_text_type()} NOT NULL",
            f"{self._quoted_col('args_json')} {self._payload_json_type('args_json')} NOT NULL",
            f"{self._quoted_col('kwargs_json')} {self._payload_json_type('kwargs_json')} NOT NULL",
            f"{self._quoted_col('queue')} {self._indexed_text_type()} NOT NULL",
            f"{self._quoted_col('execution_backend')} {self._indexed_text_type()} NOT NULL",
            f"{self._quoted_col('execution_profile')} {self._indexed_text_type()}",
            f"{self._quoted_col('execution_ref')} {self._indexed_text_type()}",
            f"{self._quoted_col('worker_id')} {self._indexed_text_type()}",
            f"{self._quoted_col('status')} {self._indexed_text_type()} NOT NULL",
            f"{self._quoted_col('priority')} {self._integer_type()} NOT NULL",
            f"{self._quoted_col('max_retries')} {self._integer_type()} NOT NULL",
            f"{self._quoted_col('retry_count')} {self._integer_type()} NOT NULL",
            f"{self._quoted_col('scheduled_at')} {self._timestamp_type()}",
            f"{self._quoted_col('expires_at')} {self._timestamp_type()}",
            f"{self._quoted_col('created_at')} {self._timestamp_type()} NOT NULL",
            f"{self._quoted_col('queued_at')} {self._timestamp_type()} NOT NULL",
            f"{self._quoted_col('started_at')} {self._timestamp_type()}",
            f"{self._quoted_col('completed_at')} {self._timestamp_type()}",
            f"{self._quoted_col('heartbeat_at')} {self._timestamp_type()}",
            f"{self._quoted_col('dispatch_checked_at')} {self._dispatch_checked_type()}",
            f"{self._quoted_col('result_json')} {self._result_json_type('result_json')}",
            f"{self._quoted_col('error')} {self._error_type()}",
            f"{self._quoted_col('task_key')} {self._indexed_text_type()}",
            f"{self._quoted_col('metadata_json')} {self._metadata_json_type('metadata_json')} NOT NULL",
        ]
        column_sql = ",\n  ".join(columns)
        ddl = f"CREATE TABLE {self._quoted_table_name()} (\n  {column_sql}\n) PRIMARY KEY ({self._quoted_col('id')})"
        if self._terminal_ttl is not None:
            ttl_days = max(1, math.ceil(self._terminal_ttl / 86400))
            ddl += f",\nROW DELETION POLICY (OLDER_THAN({self._quoted_col('completed_at')}, INTERVAL {ttl_days} DAY))"
        return ddl

    def _create_index_statements(self) -> "list[str]":
        return [
            self.dispatch_repair_index_sql(),
            (
                f"CREATE INDEX {self._quoted_index_name('pending')} ON {self._quoted_table_name()} "
                f"({self._quoted_col('status')}, {self._quoted_col('queue')}, "
                f"{self._quoted_col('execution_backend')}, {self._quoted_col('scheduled_at')}, "
                f"{self._quoted_col('priority')}, {self._quoted_col('queued_at')}, {self._quoted_col('created_at')})"
            ),
            (
                f"CREATE INDEX {self._quoted_index_name('heartbeat')} ON {self._quoted_table_name()} "
                f"({self._quoted_col('status')}, {self._quoted_col('heartbeat_at')})"
            ),
            (
                f"CREATE UNIQUE NULL_FILTERED INDEX {self._quoted_index_name('task_key')} "
                f"ON {self._quoted_table_name()} ({self._quoted_col('task_key')})"
            ),
            (
                f"CREATE INDEX {self._quoted_index_name('created')} ON {self._quoted_table_name()} "
                f"({self._quoted_col('created_at')} DESC, {self._quoted_col('id')} DESC)"
            ),
            (
                f"CREATE INDEX {self._quoted_index_name('list')} ON {self._quoted_table_name()} "
                f"({self._quoted_col('status')}, {self._quoted_col('queue')}, "
                f"{self._quoted_col('created_at')} DESC, {self._quoted_col('id')} DESC)"
            ),
        ]

    def _string_type(self, length: "int | None" = None) -> "str":
        return "STRING(MAX)" if length is None else f"STRING({length})"

    def _integer_type(self) -> "str":
        return "INT64"

    def _timestamp_type(self) -> "str":
        return "TIMESTAMP"


def _is_spanner_already_exists_error(exc: "Exception") -> "bool":
    try:
        from google.api_core.exceptions import AlreadyExists
    except ImportError:
        return "already exists" in str(exc).lower()
    return isinstance(exc, AlreadyExists) or "already exists" in str(exc).lower()


def _deserialize_spanner_json(value: "Any") -> "Any":
    if value is None:
        return None
    if not callable(getattr(value, "serialize", None)) or not type(value).__module__.startswith("google.cloud.spanner"):
        return value
    serialized = value.serialize()
    if serialized is None:
        return None
    return from_json(serialized)


def _execute_spanner_ddl(database: "Any", statement: "str") -> "None":
    try:
        database.update_ddl([statement]).result()
    except Exception as exc:
        if _is_spanner_already_exists_error(exc):
            return
        raise


def _execute_spanner_ddl_batch(database: "Any", statements: "Sequence[str]") -> "None":
    pending = [statement for statement in statements if statement.strip()]
    if not pending:
        return
    try:
        database.update_ddl(pending).result()
    except Exception as exc:
        if not _is_spanner_already_exists_error(exc):
            raise
        for statement in pending:
            _execute_spanner_ddl(database, statement)
