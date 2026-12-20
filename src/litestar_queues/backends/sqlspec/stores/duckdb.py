"""duckdb SQLSpec queue store."""

from typing import TYPE_CHECKING, Any, ClassVar

from litestar_queues.backends.sqlspec.stores.base import (
    _MAX_BULK_HEARTBEAT_CACHE_BATCH_SIZE,
    _MAX_CACHED_SQL_ENTRIES,
    BulkHeartbeatStatement,
    SQLSpecQueueStore,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from litestar_queues.backends.sqlspec._typing import DatetimeParam

__all__ = ("DuckDBQueueStore",)


class DuckDBQueueStore(SQLSpecQueueStore):
    """duckdb-specific SQLSpec queue statement store."""

    __slots__ = ()

    data_dictionary_dialect: "ClassVar[str | None]" = "duckdb"
    bind_datetime_as_naive_utc: "ClassVar[bool]" = True
    supports_bulk_touch_heartbeats: "ClassVar[bool]" = True
    bind_native_uuid_id: "ClassVar[bool]" = True

    def bulk_touch_heartbeats(
        self, *, touches: "Sequence[Mapping[str, Any]]", heartbeat_at: "DatetimeParam"
    ) -> "BulkHeartbeatStatement | None":
        """Return one positional fenced bulk heartbeat UPDATE for DuckDB."""
        if not touches:
            return None

        batch_size = len(touches)
        parameters: "list[Any]" = []
        for touch in touches:
            parameters.extend((
                self.serialize_id(touch["task_id"]),
                touch["expected_retry_count"],
                touch["metadata_json"],
            ))
        parameters.append(heartbeat_at)

        def build() -> "str":
            id_type = self._id_type()
            integer_type = self._integer_type()
            metadata_type = self._metadata_json_type("metadata_json")
            timestamp_type = self._timestamp_type()
            value_row = f"(CAST(? AS {id_type}), CAST(? AS {integer_type}), CAST(? AS {metadata_type}))"
            values_sql = ", ".join(value_row for _ in range(batch_size))
            table_name = self._quoted_table_name()
            target = "target"
            source = "heartbeat_updates"
            id_col = self._quoted_col("id")
            status_col = self._quoted_col("status")
            retry_count_col = self._quoted_col("retry_count")
            heartbeat_col = self._quoted_col("heartbeat_at")
            metadata_col = self._quoted_col("metadata_json")
            return f"""
WITH {source}(task_id, expected_retry_count, metadata_json) AS (
    VALUES {values_sql}
),
existing_entries AS (
    SELECT {target}.{id_col} AS task_id, existing.key AS key, existing.value AS value
    FROM {table_name} AS {target}
    JOIN {source} AS source
      ON {target}.{id_col} = source.task_id
     AND {target}.{status_col} = 'running'
     AND (source.expected_retry_count IS NULL OR {target}.{retry_count_col} = source.expected_retry_count)
     AND source.metadata_json IS NOT NULL
    CROSS JOIN json_each({target}.{metadata_col}) AS existing
    LEFT JOIN json_each(source.metadata_json) AS patch_keys
      ON patch_keys.key = existing.key
    WHERE patch_keys.key IS NULL
),
patch_entries AS (
    SELECT {target}.{id_col} AS task_id, patch.key AS key, patch.value AS value
    FROM {table_name} AS {target}
    JOIN {source} AS source
      ON {target}.{id_col} = source.task_id
     AND {target}.{status_col} = 'running'
     AND (source.expected_retry_count IS NULL OR {target}.{retry_count_col} = source.expected_retry_count)
     AND source.metadata_json IS NOT NULL
    CROSS JOIN json_each(source.metadata_json) AS patch
),
merged_metadata AS (
    SELECT combined.task_id, json_group_object(combined.key, combined.value) AS metadata_json
    FROM (
        SELECT task_id, key, value FROM existing_entries
        UNION ALL
        SELECT task_id, key, value FROM patch_entries
    ) AS combined
    GROUP BY combined.task_id
)
UPDATE {table_name} AS {target}
SET {heartbeat_col} = CAST(? AS {timestamp_type}),
    {metadata_col} = CASE
        WHEN {source}.metadata_json IS NULL THEN {target}.{metadata_col}
        ELSE COALESCE(merged_metadata.metadata_json, CAST('{{}}' AS {metadata_type}))
    END
FROM {source}
LEFT JOIN merged_metadata
  ON merged_metadata.task_id = {source}.task_id
WHERE {target}.{id_col} = {source}.task_id
  AND {target}.{status_col} = 'running'
  AND ({source}.expected_retry_count IS NULL OR {target}.{retry_count_col} = {source}.expected_retry_count)
RETURNING {target}.{id_col} AS id
""".strip()  # noqa: S608

        sql_text = (
            build()
            if batch_size > _MAX_BULK_HEARTBEAT_CACHE_BATCH_SIZE or len(self._cached_sql) >= _MAX_CACHED_SQL_ENTRIES
            else self._cached(f"duckdb_bulk_touch_heartbeats:{batch_size}", build)
        )
        return BulkHeartbeatStatement(sql=sql_text, parameters=parameters)
