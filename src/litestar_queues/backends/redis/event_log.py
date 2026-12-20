"""Redis-protocol queue event history."""

# ruff: noqa: SLF001

import hashlib
from typing import TYPE_CHECKING, Any, cast

from litestar_queues.backends.redis._codec import decode as _decode
from litestar_queues.backends.redis._codec import decode_flat_mapping as _decode_flat_mapping
from litestar_queues.backends.redis._codec import decode_json as _decode_json
from litestar_queues.backends.redis._codec import decode_mapping as _decode_mapping
from litestar_queues.backends.redis._codec import encode_json as _encode_json
from litestar_queues.backends.redis._codec import eval_script_pipeline as _eval_script_pipeline
from litestar_queues.backends.redis._codec import execute_pipeline as _execute_pipeline
from litestar_queues.backends.redis._codec import serialize_datetime as _serialize_datetime
from litestar_queues.events._history_buffer import _HistoryBuffer
from litestar_queues.events._log_records import (
    event_entity_key,
    event_log_record_from_event,
    event_log_record_sort_key,
    optional_float,
    optional_int,
    optional_str,
    parse_datetime,
    require_identical_event,
)
from litestar_queues.events.history import QueueEventLogRecord, event_extra_filter_matches, validate_event_extra_filter
from litestar_queues.events.query import (
    match_event_record,
    paginate_event_records,
    require_unpaginated_query,
    sort_event_records,
    summarize_event_records,
)
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import _ensure_utc_datetime

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from datetime import datetime

    from litestar_queues.backends._protocol import ClientLike
    from litestar_queues.backends.redis.backend import RedisQueueBackend
    from litestar_queues.events import EventHistoryConfig, QueueEvent, QueueEventStageSummary
    from litestar_queues.events.query import QueueEventQuery
    from litestar_queues.events.typing import OffsetPagination

__all__ = ("RedisQueueEventLog",)

_INITIALIZE_EVENT_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], unpack(ARGV))
    return nil
end
return redis.call('HGETALL', KEYS[1])
"""


class RedisQueueEventLog:
    """Buffered Redis-protocol event-history writer and query interface."""

    __slots__ = ("_backend", "_buffer", "_config")

    def __init__(self, *, backend: "RedisQueueBackend", config: "EventHistoryConfig") -> "None":
        self._backend = backend
        self._config = config
        self._buffer = _HistoryBuffer(config, self._write_history_batch)

    async def publish_event(self, event: "QueueEvent") -> "None":
        """Accept an immutable event for bounded, timed persistence."""
        await self._buffer.enqueue(event_log_record_from_event(event, extra_columns=self._config.extra_columns))

    async def publish_event_after_commit(
        self, event: "QueueEvent", *, release: "Callable[[], Awaitable[None]]", barrier: "bool" = False
    ) -> "None":
        """Release live publication after the hash and all indexes are acknowledged."""
        await self._buffer.enqueue(
            event_log_record_from_event(event, extra_columns=self._config.extra_columns),
            release=release,
            barrier=barrier,
        )

    async def flush_events(self) -> "None":
        """Attempt accepted history and its ordered live releases."""
        await self._buffer.flush()

    async def aclose(self) -> "None":
        """Stop admission and drain history before its client closes."""
        await self._buffer.stop()

    async def query_events(
        self, query: "QueueEventQuery | None" = None, *, extra: "Mapping[str, str] | None" = None
    ) -> "OffsetPagination[QueueEventLogRecord]":
        """Return a filtered, ordered page of event history records.

        Returns:
            The matching page.
        """
        resolved_extra = validate_event_extra_filter(extra, self._config.extra_columns)
        await self.flush_events()
        client = await self._backend._get_client()
        index_key = self._select_index_key(query)
        event_ids = await client.zrangebyscore(index_key, "-inf", "+inf")
        records = [
            record for record in await self._records_from_ids(client, event_ids) if match_event_record(record, query)
        ]
        if resolved_extra:
            records = [record for record in records if event_extra_filter_matches(record, resolved_extra)]
        ordered = sort_event_records(records, order="asc" if query is None else query.order)
        return paginate_event_records(ordered, query)

    async def summarize_stages(self, query: "QueueEventQuery | None" = None) -> "list[QueueEventStageSummary]":
        """Return per-stage event history aggregates."""
        require_unpaginated_query(query)
        await self.flush_events()
        client = await self._backend._get_client()
        index_key = self._select_index_key(query)
        event_ids = await client.zrangebyscore(index_key, "-inf", "+inf")
        records = [
            record for record in await self._records_from_ids(client, event_ids) if match_event_record(record, query)
        ]
        return summarize_event_records(records)

    async def cleanup_events(
        self,
        *,
        before: "datetime",
        match: "QueueEventQuery | None" = None,
        exclude: "Sequence[QueueEventQuery]" = (),
        limit: "int | None" = None,
    ) -> "int":
        """Delete event history older than ``before``.

        Returns:
            Number of removed event-history records.
        """
        if limit is not None and limit <= 0:
            return 0
        if exclude and any(not ex.filters() for ex in exclude):
            return 0
        await self.flush_events()
        client = await self._backend._get_client()
        index_key = self._select_index_key(match)
        filtered, orphans = await self._collect_cleanup_candidates(
            client, index_key=index_key, before=before, match=match, exclude=exclude, limit=limit
        )
        filtered.sort(key=lambda item: event_log_record_sort_key(item[0]))
        if limit is not None:
            filtered = filtered[:limit]
        global_key = self._backend._event_log_global_key()
        pipeline = client.pipeline(transaction=False)
        delete_positions: "list[int]" = []
        op_index = 0
        for orphan_id in orphans:
            pipeline.zrem(global_key, orphan_id)
            op_index += 1
            if index_key != global_key:
                pipeline.zrem(index_key, orphan_id)
                op_index += 1
        for record, mapping in filtered:
            index_keys = _decode_json(mapping.get("index_keys"), [])
            event_key = self._backend._event_log_event_key(record.event_id)
            pipeline.delete(event_key)
            delete_positions.append(op_index)
            op_index += 1
            pipeline.zrem(global_key, record.event_id)
            op_index += 1
            for i_key in index_keys:
                if str(i_key) != global_key:
                    pipeline.zrem(str(i_key), record.event_id)
                    op_index += 1
        if op_index == 0:
            return 0
        results = await _execute_pipeline(pipeline)
        return sum(int(results[position]) for position in delete_positions)

    async def _collect_cleanup_candidates(
        self,
        client: "ClientLike",
        *,
        index_key: "str",
        before: "datetime",
        match: "QueueEventQuery | None",
        exclude: "Sequence[QueueEventQuery]",
        limit: "int | None",
    ) -> "tuple[list[tuple[QueueEventLogRecord, dict[str, Any]]], list[str]]":
        max_score = f"({_score_datetime(before)}"
        filtered: "list[tuple[QueueEventLogRecord, dict[str, Any]]]" = []
        orphans: "list[str]" = []
        if limit is None:
            event_ids = await client.zrangebyscore(index_key, "-inf", max_score)
            self._partition_cleanup_batch(
                event_ids,
                await self._mappings_from_ids(client, event_ids),
                before=before,
                match=match,
                exclude=exclude,
                filtered=filtered,
                orphans=orphans,
            )
            return filtered, orphans
        batch_size = max(limit * 4, 64)
        offset = 0
        exhausted = False
        last_score: "float | None" = None
        seen_ids: "set[str]" = set()
        while len(filtered) < limit:
            event_ids = await client.zrangebyscore(index_key, "-inf", max_score, start=offset, num=batch_size)
            if not event_ids:
                exhausted = True
                break
            mappings = await self._mappings_from_ids(client, event_ids)
            seen_ids.update(str(_decode(event_id)) for event_id in event_ids)
            self._partition_cleanup_batch(
                event_ids, mappings, before=before, match=match, exclude=exclude, filtered=filtered, orphans=orphans
            )
            for mapping in reversed(mappings):
                if mapping and mapping.get("occurred_at"):
                    last_score = _score_datetime(parse_datetime(mapping["occurred_at"]))
                    break
            if len(event_ids) < batch_size:
                exhausted = True
                break
            offset += len(event_ids)
        if not exhausted and last_score is not None:
            tied_ids = await client.zrangebyscore(index_key, last_score, last_score)
            extra_ids = [event_id for event_id in tied_ids if str(_decode(event_id)) not in seen_ids]
            if extra_ids:
                self._partition_cleanup_batch(
                    extra_ids,
                    await self._mappings_from_ids(client, extra_ids),
                    before=before,
                    match=match,
                    exclude=exclude,
                    filtered=filtered,
                    orphans=orphans,
                )
        return filtered, orphans

    @staticmethod
    def _partition_cleanup_batch(
        event_ids: "Sequence[Any]",
        mappings: "Sequence[dict[str, Any]]",
        *,
        before: "datetime",
        match: "QueueEventQuery | None",
        exclude: "Sequence[QueueEventQuery]",
        filtered: "list[tuple[QueueEventLogRecord, dict[str, Any]]]",
        orphans: "list[str]",
    ) -> "None":
        for event_id, mapping in zip(event_ids, mappings, strict=True):
            if not mapping:
                orphans.append(str(_decode(event_id)))
                continue
            record = _record_from_mapping(mapping)
            if record.occurred_at >= before:
                continue
            if match and not match_event_record(record, match):
                continue
            if exclude and any(match_event_record(record, ex) for ex in exclude):
                continue
            filtered.append((record, mapping))

    async def _write_history_batch(self, records: "Sequence[QueueEventLogRecord]") -> "None":
        client = await self._backend._get_client()
        mappings = [self._mapping_from_record(record) for record in records]
        calls = [
            (
                _INITIALIZE_EVENT_SCRIPT,
                [self._backend._event_log_event_key(mapping["event_id"])],
                [item for pair in mapping.items() for item in pair],
            )
            for mapping in mappings
        ]
        initialized = await _eval_script_pipeline(client, calls)

        conflict: QueueConfigurationError | None = None
        pipeline = client.pipeline(transaction=False)
        for record, incoming, raw in zip(records, mappings, initialized, strict=True):
            if raw is None:
                event_id = record.event_id
                score = _score_datetime(record.occurred_at)
                index_keys = _decode_json(incoming["index_keys"], [])
            else:
                stored_mapping = _decode_flat_mapping(raw)
                stored = _record_from_mapping(stored_mapping)
                candidate = _record_from_mapping(incoming)
                try:
                    require_identical_event(stored, candidate)
                except QueueConfigurationError as exc:
                    conflict = conflict or exc
                event_id = stored.event_id
                score = _score_datetime(stored.occurred_at)
                index_keys = _decode_json(self._mapping_from_record(stored)["index_keys"], [])
            for index_key in index_keys:
                pipeline.zadd(str(index_key), {event_id: score})
        await _execute_pipeline(pipeline)
        if conflict is not None:
            raise conflict

    def _mapping_from_record(self, record: "QueueEventLogRecord") -> "dict[str, str]":
        index_keys = [self._backend._event_log_global_key(), self._backend._event_log_event_type_key(record.event_type)]
        if record.task_id is not None:
            index_keys.append(self._backend._event_log_task_key(record.task_id))
        if record.task_name is not None:
            index_keys.append(self._backend._event_log_task_name_key(record.task_name))
        if record.scope_key is not None:
            index_keys.append(self._backend._event_log_scope_key_key(record.scope_key))
        if record.entity is not None:
            index_keys.append(self._backend._event_log_entity_key(record.entity))
        result_mapping = {
            "event_id": record.event_id,
            "event_type": record.event_type,
            "task_id": record.task_id or "",
            "task_name": record.task_name or "",
            "queue": record.queue or "",
            "worker_id": record.worker_id or "",
            "execution_backend": record.execution_backend or "",
            "execution_profile": record.execution_profile or "",
            "actor_type": record.actor_type or "",
            "actor_id": record.actor_id or "",
            "level": record.level or "",
            "message": record.message or "",
            "detail": _encode_json(record.detail),
            "progress_current": _optional_number(record.progress_current),
            "progress_total": _optional_number(record.progress_total),
            "progress_percent": _optional_number(record.progress_percent),
            "sequence": "" if record.sequence is None else str(record.sequence),
            "occurred_at": _serialize_datetime(record.occurred_at),
            "created_at": _serialize_datetime(record.created_at),
            "scope": record.scope or "",
            "scope_key": record.scope_key or "",
            "actor": record.actor or "",
            "entity": record.entity or "",
            "index_keys": _encode_json(index_keys),
        }
        for extra_key, extra_val in record.extra.items():
            result_mapping[f"extra:{extra_key}"] = str(extra_val)
        return result_mapping

    async def _records_from_ids(self, client: "ClientLike", event_ids: "list[Any]") -> "list[QueueEventLogRecord]":
        return [
            _record_from_mapping(mapping) for mapping in await self._mappings_from_ids(client, event_ids) if mapping
        ]

    async def _mappings_from_ids(self, client: "ClientLike", event_ids: "list[Any]") -> "list[dict[str, Any]]":
        event_keys = [self._backend._event_log_event_key(str(_decode(event_id))) for event_id in event_ids]
        if not event_keys:
            return []
        pipeline = client.pipeline(transaction=False)
        for key in event_keys:
            pipeline.hgetall(key)
        return [_decode_mapping(cast("dict[Any, Any]", result)) for result in await _execute_pipeline(pipeline)]

    def _select_index_key(self, query: "QueueEventQuery | None") -> "str":
        if query is None:
            return self._backend._event_log_global_key()
        if query.task_id is not None:
            return self._backend._event_log_task_key(query.task_id)
        if query.entity is not None:
            entity_key = query.entity if isinstance(query.entity, str) else event_entity_key(query.entity)
            if entity_key is not None:
                return self._backend._event_log_entity_key(entity_key)
        if query.scope_key is not None:
            return self._backend._event_log_scope_key_key(query.scope_key)
        if query.task_name is not None:
            return self._backend._event_log_task_name_key(query.task_name)
        if query.event_type is not None:
            return self._backend._event_log_event_type_key(query.event_type)
        return self._backend._event_log_global_key()


def _record_from_mapping(mapping: "dict[str, Any]") -> "QueueEventLogRecord":
    detail = _decode_json(mapping.get("detail"), {})
    if not isinstance(detail, dict):
        detail = {}
    extra = {key[6:]: str(val) for key, val in mapping.items() if key.startswith("extra:")}
    return QueueEventLogRecord(
        event_id=str(mapping["event_id"]),
        event_type=str(mapping["event_type"]),
        task_id=_optional_mapping_str(mapping.get("task_id")),
        task_name=_optional_mapping_str(mapping.get("task_name")),
        queue=_optional_mapping_str(mapping.get("queue")),
        worker_id=_optional_mapping_str(mapping.get("worker_id")),
        execution_backend=_optional_mapping_str(mapping.get("execution_backend")),
        execution_profile=_optional_mapping_str(mapping.get("execution_profile")),
        actor_type=_optional_mapping_str(mapping.get("actor_type")),
        actor_id=_optional_mapping_str(mapping.get("actor_id")),
        stage=optional_str(detail.get("stage")),
        level=_optional_mapping_str(mapping.get("level")),
        message=_optional_mapping_str(mapping.get("message")),
        detail=detail,
        progress_current=optional_float(_decode_json(mapping.get("progress_current"), None)),
        progress_total=optional_float(_decode_json(mapping.get("progress_total"), None)),
        progress_percent=optional_float(_decode_json(mapping.get("progress_percent"), None)),
        duration_ms=optional_float(detail.get("duration_ms")),
        sequence=optional_int(mapping.get("sequence") or None),
        occurred_at=parse_datetime(mapping["occurred_at"]),
        created_at=parse_datetime(mapping["created_at"]),
        scope=_optional_mapping_str(mapping.get("scope")),
        scope_key=_optional_mapping_str(mapping.get("scope_key")),
        actor=_optional_mapping_str(mapping.get("actor")),
        entity=_optional_mapping_str(mapping.get("entity")),
        extra=extra,
    )


def _optional_number(value: "float | None") -> "str":
    return "" if value is None else _encode_json(value)


def _optional_mapping_str(value: "Any") -> "str | None":
    if value in {None, ""}:
        return None
    return optional_str(value)


def _score_datetime(value: "datetime") -> "float":
    return _ensure_utc_datetime(value).timestamp()


def hashed_index_value(value: "str") -> "str":
    """Return a stable Redis-key-safe index value."""
    return hashlib.sha256(value.encode()).hexdigest()
