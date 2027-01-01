"""File-backed queue event history for the ephemeral SQLite backend."""

from typing import TYPE_CHECKING, Any

from litestar_queues.backends.ephemeral.codec import event_from_payload, event_to_payload
from litestar_queues.events._log_records import event_log_record_from_event, require_identical_event
from litestar_queues.events.history import event_extra_filter_matches, validate_event_extra_filter
from litestar_queues.events.query import (
    match_event_record,
    paginate_event_records,
    require_unpaginated_query,
    sort_event_records,
    summarize_event_records,
)
from litestar_queues.models import _ensure_utc_datetime

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from datetime import datetime

    from litestar_queues.backends.ephemeral.backend import EphemeralQueueBackend
    from litestar_queues.events import EventHistoryConfig, QueueEvent, QueueEventLogRecord, QueueEventStageSummary
    from litestar_queues.events.query import QueueEventQuery
    from litestar_queues.events.typing import OffsetPagination

__all__ = ("EphemeralQueueEventLog",)


class EphemeralQueueEventLog:
    """Bounded queue event history stored in the server-owned database."""

    __slots__ = ("_backend", "_config")

    def __init__(self, config: "EventHistoryConfig", *, backend: "EphemeralQueueBackend") -> "None":
        self._config = config
        self._backend = backend

    async def publish_event(self, event: "QueueEvent") -> "None":
        """Append an immutable event record and prune the oldest rows beyond capacity.

        Raises:
            QueueConfigurationError: If an existing row shares ``event.id``
                with differing field values (excluding ``created_at``).
        """
        record = event_log_record_from_event(event, extra_columns=self._config.extra_columns)
        payload = event_to_payload(record)
        capacity = self._config.memory_capacity

        def operation(connection: "sqlite3.Connection") -> "None":
            existing_row = connection.execute(
                "SELECT payload FROM queue_event WHERE event_id = ?", (record.event_id,)
            ).fetchone()
            if existing_row is not None:
                require_identical_event(event_from_payload(existing_row["payload"]), event_from_payload(payload))
                return
            connection.execute(
                "INSERT INTO queue_event "
                "(event_id, event_type, task_id, task_name, stage, level, scope, scope_key, actor, entity, "
                "occurred_at, created_at, sequence, payload) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.event_id,
                    record.event_type,
                    record.task_id,
                    record.task_name,
                    record.stage,
                    record.level,
                    record.scope,
                    record.scope_key,
                    record.actor,
                    record.entity,
                    _ensure_utc_datetime(record.occurred_at).isoformat(),
                    _ensure_utc_datetime(record.created_at).isoformat(),
                    record.sequence,
                    payload,
                ),
            )
            connection.execute(
                "DELETE FROM queue_event WHERE event_id IN ("
                "SELECT event_id FROM queue_event "
                "ORDER BY occurred_at DESC, COALESCE(sequence, 0) DESC, event_id DESC LIMIT -1 OFFSET ?)",
                (capacity,),
            )

        await self._backend._transaction(operation)  # noqa: SLF001

    async def publish_event_after_commit(
        self, event: "QueueEvent", *, release: "Callable[[], Awaitable[None]]", barrier: "bool" = False
    ) -> "None":
        """Commit the event before attempting its live delivery callback."""
        await self.publish_event(event)
        await release()

    async def aclose(self) -> "None":
        """Finish immediate history writes; this log owns no background resources."""

    async def flush_events(self) -> "None":
        """Flush buffered events.

        Each publish commits immediately, so this is intentionally a no-op.
        """

    async def query_events(
        self, query: "QueueEventQuery | None" = None, *, extra: "Mapping[str, str] | None" = None
    ) -> "OffsetPagination[QueueEventLogRecord]":
        """Return a filtered, ordered page of event history records."""
        where, values = _where(query)
        resolved_extra = validate_event_extra_filter(extra, self._config.extra_columns)

        def operation(connection: "sqlite3.Connection") -> "list[QueueEventLogRecord]":
            rows = connection.execute(f"SELECT payload FROM queue_event WHERE {where}", values).fetchall()  # noqa: S608
            matched = [event_from_payload(row["payload"]) for row in rows]
            if resolved_extra:
                matched = [record for record in matched if event_extra_filter_matches(record, resolved_extra)]
            return matched

        records = await self._backend._run(operation)  # noqa: SLF001
        ordered = sort_event_records(records, order="asc" if query is None else query.order)
        return paginate_event_records(ordered, query)

    async def summarize_stages(self, query: "QueueEventQuery | None" = None) -> "list[QueueEventStageSummary]":
        """Return per-stage aggregates for the matching records."""
        require_unpaginated_query(query)
        where, values = _where(query)

        def operation(connection: "sqlite3.Connection") -> "list[QueueEventLogRecord]":
            rows = connection.execute(f"SELECT payload FROM queue_event WHERE {where}", values).fetchall()  # noqa: S608
            return [event_from_payload(row["payload"]) for row in rows]

        records = await self._backend._run(operation)  # noqa: SLF001
        return summarize_event_records(records)

    async def cleanup_events(
        self,
        *,
        before: "datetime",
        match: "QueueEventQuery | None" = None,
        exclude: "Sequence[QueueEventQuery]" = (),
        limit: "int | None" = None,
    ) -> "int":
        """Delete the oldest matching records occurring before ``before``."""
        if limit is not None and limit <= 0:
            return 0
        where, values = _where(match)

        def operation(connection: "sqlite3.Connection") -> "int":
            sql = (
                f"SELECT event_id, payload FROM queue_event WHERE occurred_at < ? AND {where} "  # noqa: S608
                "ORDER BY occurred_at ASC, COALESCE(sequence, 0) ASC, event_id ASC"
            )
            rows = connection.execute(sql, [_ensure_utc_datetime(before).isoformat(), *values]).fetchall()

            doomed_ids: "list[str]" = []
            for row in rows:
                if limit is not None and len(doomed_ids) >= limit:
                    break
                record = event_from_payload(row["payload"])
                if not any(match_event_record(record, other) for other in exclude):
                    doomed_ids.append(row["event_id"])

            if not doomed_ids:
                return 0

            connection.executemany("DELETE FROM queue_event WHERE event_id = ?", [(i,) for i in doomed_ids])
            return len(doomed_ids)

        return await self._backend._transaction(operation)  # noqa: SLF001

    async def clear(self) -> "None":
        """Remove every stored event record."""
        await self._backend._transaction(lambda connection: connection.execute("DELETE FROM queue_event"))  # noqa: SLF001


def _where(query: "QueueEventQuery | None") -> "tuple[str, list[Any]]":
    if query is None:
        return "1 = 1", []
    sql = "1 = 1"
    values: "list[Any]" = []
    for field in ("task_id", "task_name", "event_type", "level", "scope", "scope_key", "entity"):
        val = getattr(query, field)
        if val is not None:
            sql += f" AND {field} = ?"
            values.append(val)
    return sql, values
