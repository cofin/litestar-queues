"""Advanced Alchemy queue persistence service."""

import math
from collections.abc import Mapping
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

from advanced_alchemy.operations import OnConflictUpsert
from advanced_alchemy.service import SQLAlchemyAsyncRepositoryService
from advanced_alchemy.utils.serialization import decode_json as _decode_json
from advanced_alchemy.utils.serialization import encode_json as _encode_json
from sqlalchemy import and_, case, delete, desc, func, literal, or_, select, text, update
from sqlalchemy import cast as sql_cast
from sqlalchemy import inspect as sqlalchemy_inspect
from sqlalchemy.dialects import mysql, oracle
from sqlalchemy.orm.exc import UnmappedColumnError

from litestar_queues.backends._transitions import build_new_record, build_record_from_request
from litestar_queues.backends.advanced_alchemy.repository import (
    QueueEventLogRepository,
    QueueTaskRepository,
    QueueTaskReservationRepository,
    _cached_model_subclass,
)
from litestar_queues.backends.base import (
    EXTERNAL_DISPATCH_RESERVATION_PREFIX,
    NEXT_DUE_LOOKBACK_SECONDS,
    STALE_HEARTBEAT_ERROR,
    STALE_REQUEUE_PRIORITY,
    DispatchRepairCandidates,
    attempts_consumed,
    coerce_task_status,
    interruption_count,
    normalize_task_list_query,
    record_matches_filters,
    retry_schedule,
    stale_requeue_error,
    stale_requeue_priority,
)
from litestar_queues.events import QueueEventLogRecord, QueueEventStageSummary
from litestar_queues.events._log_records import optional_float, require_identical_event
from litestar_queues.events.history import BUILTIN_EVENT_EXTRA_FILTERS, event_extra_filter_matches
from litestar_queues.events.query import EVENT_LEVEL_RANKS, require_unpaginated_query
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import (
    TERMINAL_STATUSES,
    HeartbeatTouchResult,
    QueuedTaskRecord,
    QueueStatistics,
    StaleTaskRecoveryResult,
    TaskListPage,
    TaskStatus,
    _ensure_utc_datetime,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Literal

    from litestar_queues.backends.advanced_alchemy.mixins import (
        QueueEventHistoryModelMixin,
        QueueTaskModelMixin,
        QueueTaskReservationModelMixin,
    )
    from litestar_queues.config import StaleRequeuePriority
    from litestar_queues.events import QueueEventQuery
    from litestar_queues.models import HeartbeatTouch, TaskRequest

__all__ = ("QueueEventLogService", "QueueTaskReservationService", "QueueTaskService")

_DUE_STATUSES = ("pending", "scheduled")
_TERMINAL_STATUSES = tuple(sorted(TERMINAL_STATUSES))
_SKIP_LOCKED_CLAIM_DIALECTS = frozenset({"oracle", "postgresql"})
_NATIVE_KEYED_ENQUEUE_DIALECTS = frozenset({"mariadb", "mysql", "oracle", "postgresql"})
_ORACLE_CLAIM_CANDIDATE_LIMIT = 10
_CAS_CLAIM_BATCH_SIZE = 10
_QUERY_CHUNK_SIZE = 500
_KEYED_ENQUEUE_MAX_ATTEMPTS = 3
_MICROSECOND_PRECISION = 6
_JSON_SCALAR_TYPES = frozenset({bool, int, float, str})
_RESERVATION_LIKE_PATTERN = (
    f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX.replace('!', '!!').replace('%', '!%').replace('_', '!_')}%"
)


class QueueEventLogService(SQLAlchemyAsyncRepositoryService[Any]):
    """Persistence operations for Advanced Alchemy queue event-history records."""

    @classmethod
    def for_model(cls, model_class: "type[QueueEventHistoryModelMixin]") -> 'type["QueueEventLogService"]':
        """Return a service subclass bound to ``model_class``."""
        return _cached_model_subclass(
            cls, model_class, {"repository_type": QueueEventLogRepository.for_model(model_class)}
        )

    async def add_records(self, records: "Sequence[QueueEventLogRecord]") -> "None":
        """Add missing immutable events within the caller-owned transaction."""
        incoming: dict[str, QueueEventLogRecord] = {}
        pending_models: dict[str, Any] = {}
        for record in records:
            model = self.model_from_record(record)
            canonical = self.record_from_model(model)
            previous = incoming.get(record.event_id)
            if previous is not None:
                normalized = await self._comparison_records((previous, canonical))
                require_identical_event(*normalized, include_fields=True)
            else:
                incoming[record.event_id] = canonical
                pending_models[record.event_id] = model
        event_ids = tuple(incoming)
        for start in range(0, len(event_ids), _QUERY_CHUNK_SIZE):
            statement = select(self.model_type).where(
                self.model_type.event_id.in_(event_ids[start : start + _QUERY_CHUNK_SIZE])
            )
            models = (await self.repository.session.execute(statement)).scalars().all()
            stored = [self.record_from_model(model) for model in models]
            compared = await self._comparison_records([incoming[record.event_id] for record in stored])
            for original, candidate in zip(stored, compared, strict=True):
                require_identical_event(original, candidate, include_fields=True)
                pending_models.pop(original.event_id)
        self.repository.session.add_all(list(pending_models.values()))

    async def _comparison_records(self, records: "Sequence[QueueEventLogRecord]") -> "list[QueueEventLogRecord]":
        session = self.repository.session
        dialect = session.get_bind().dialect
        if not records:
            return list(records)
        comparison_type = self._comparison_timestamp_type()
        normalized: list[QueueEventLogRecord] = []
        for start in range(0, len(records), 100):
            batch = records[start : start + 100]
            projections: list[Any] = []
            projected_fields: list[tuple[int, str]] = []
            changes: list[dict[str, Any]] = [{} for _ in batch]
            for index, record in enumerate(batch):
                if comparison_type is not None:
                    projections.append(sql_cast(literal(record.occurred_at), comparison_type))
                    projected_fields.append((index, "occurred_at"))
                for name in ("progress_current", "progress_total", "progress_percent", "duration_ms"):
                    value = getattr(record, name)
                    if value is not None:
                        type_name = getattr(self.model_type, name).type.compile(dialect=dialect)
                        parameter = f"history_{index}_{name}"
                        projections.append(text(f"CAST(:{parameter} AS {type_name})").bindparams(**{parameter: value}))
                        projected_fields.append((index, name))
                if dialect.name == "oracle":
                    changes[index].update({
                        field.name: None for field in fields(record) if getattr(record, field.name) == ""
                    })
            if projections:
                row = (await session.execute(select(*projections))).one()
                for (index, name), value in zip(projected_fields, row, strict=True):
                    changes[index][name] = _coerce_datetime(value) if name == "occurred_at" else optional_float(value)
            normalized.extend(replace(record, **values) for record, values in zip(batch, changes, strict=True))
        return normalized

    def _comparison_timestamp_type(self) -> "Any":
        dialect = self.repository.session.get_bind().dialect
        mapped_type = self.model_type.occurred_at.type
        column_type = mapped_type.dialect_impl(dialect)
        if dialect.name == "postgresql":
            declaration = mapped_type.compile(dialect=dialect)
            if "(" in declaration and f"({_MICROSECOND_PRECISION})" not in declaration:
                return mapped_type
        elif dialect.name in {"mysql", "mariadb"}:
            return mysql.DATETIME(fsp=getattr(column_type, "fsp", None) or 0)
        elif dialect.name == "oracle":
            return oracle.DATE() if isinstance(column_type, oracle.DATE) else mapped_type
        return None

    def _criteria(self, query: "QueueEventQuery") -> "list[Any]":
        model = self.model_type
        return [getattr(model, name) == value for name, value in query.filters()]

    async def query_events(
        self, query: "QueueEventQuery", *, extra: "Mapping[str, str] | None" = None
    ) -> "tuple[int, list[QueueEventLogRecord]]":
        """Query persisted queue events matching ``query`` and return total plus page rows."""
        model_type = self.model_type
        criteria = self._criteria(query)
        detail_extra: dict[str, str] = {}
        if extra:
            for key, value in extra.items():
                if key in BUILTIN_EVENT_EXTRA_FILTERS:
                    criteria.append(getattr(model_type, key) == value)
                else:
                    detail_extra[key] = value
        statement = select(model_type).where(*criteria)
        sequence_order = func.coalesce(model_type.sequence, 0)

        if query.order == "asc":
            statement = statement.order_by(
                model_type.occurred_at.asc(), sequence_order.asc(), model_type.event_id.asc()
            )
        else:
            statement = statement.order_by(
                model_type.occurred_at.desc(), sequence_order.desc(), model_type.event_id.desc()
            )

        if detail_extra:
            models = await self.get_many(statement=statement)
            filtered = [
                record
                for model in models
                if event_extra_filter_matches(record := self.record_from_model(model), detail_extra)
            ]
            total = len(filtered)
            window = filtered[query.offset :]
            page = window[: query.limit] if query.limit is not None else window
            return total, page

        if query.offset:
            statement = statement.offset(query.offset)

        if query.limit is not None:
            statement = statement.limit(query.limit)

        models = await self.get_many(statement=statement)
        records = [self.record_from_model(model) for model in models]

        total = await self.count(*criteria)
        return total, records

    async def summarize_stages(self, query: "QueueEventQuery | None" = None) -> "list[QueueEventStageSummary]":
        """Aggregate persisted event records by execution stage."""
        require_unpaginated_query(query)

        model_type = self.model_type
        criteria = self._criteria(query) if query else []

        agg_stmt = (
            select(
                model_type.stage,
                func.count().label("event_count"),
                func.sum(model_type.duration_ms).label("total_duration_ms"),
                func.min(model_type.occurred_at).label("first_event_at"),
                func.max(model_type.occurred_at).label("last_event_at"),
            )
            .where(*criteria)
            .group_by(model_type.stage)
        )

        agg_results = (await self.repository.session.execute(agg_stmt)).all()
        if not agg_results:
            return []

        level_rank_expr = case(
            (or_(model_type.level.is_(None), model_type.level == ""), 0),
            *((func.lower(model_type.level) == name, rank) for name, rank in EVENT_LEVEL_RANKS.items()),
            else_=1,
        )
        worst_ranked_subquery = (
            select(
                model_type.stage.label("stage"),
                model_type.level.label("level"),
                func
                .row_number()
                .over(
                    partition_by=model_type.stage,
                    order_by=(
                        level_rank_expr.desc(),
                        model_type.occurred_at.desc(),
                        func.coalesce(model_type.sequence, 0).desc(),
                        model_type.event_id.desc(),
                    ),
                )
                .label("row_num"),
            )
            .where(*criteria)
            .subquery()
        )
        worst_stmt = select(worst_ranked_subquery.c.stage, worst_ranked_subquery.c.level).where(
            worst_ranked_subquery.c.row_num == 1
        )
        worst_by_stage = {
            row.stage: (row.level or None) for row in (await self.repository.session.execute(worst_stmt)).all()
        }

        ranked_subquery = (
            select(
                model_type.stage.label("stage"),
                model_type.sequence.label("sequence"),
                model_type.message.label("message"),
                func
                .row_number()
                .over(
                    partition_by=model_type.stage,
                    order_by=(
                        model_type.occurred_at.desc(),
                        func.coalesce(model_type.sequence, 0).desc(),
                        model_type.event_id.desc(),
                    ),
                )
                .label("row_num"),
            )
            .where(*criteria)
            .subquery()
        )
        newest_stmt = select(ranked_subquery.c.stage, ranked_subquery.c.sequence, ranked_subquery.c.message).where(
            ranked_subquery.c.row_num == 1
        )
        newest_by_stage = {row.stage: row for row in (await self.repository.session.execute(newest_stmt)).all()}

        summaries = []
        for row in agg_results:
            newest_row = newest_by_stage.get(row.stage)
            summaries.append(
                QueueEventStageSummary(
                    stage=row.stage,
                    event_count=row.event_count,
                    total_duration_ms=row.total_duration_ms or 0.0,
                    first_event_at=_coerce_datetime(row.first_event_at) if row.first_event_at else None,
                    last_event_at=_coerce_datetime(row.last_event_at) if row.last_event_at else None,
                    latest_sequence=(
                        int(newest_row.sequence) if newest_row is not None and newest_row.sequence is not None else None
                    ),
                    latest_message=newest_row.message if newest_row is not None else None,
                    worst_level=worst_by_stage.get(row.stage),
                )
            )

        summaries.sort(key=lambda summary: (summary.stage is not None, summary.stage or ""))
        return summaries

    async def cleanup_events(
        self,
        before: "datetime",
        *,
        limit: "int | None" = None,
        match: "QueueEventQuery | None" = None,
        exclude: "tuple[QueueEventQuery, ...] | None" = None,
    ) -> "int":
        """Delete event-history records older than ``before``.

        ``limit`` bounds one batch, deleting the oldest matching rows first
        (oldest ``occurred_at``, then id).

        Returns:
            Number of deleted event-history rows.
        """
        if limit is not None and limit <= 0:
            return 0
        model_type = self.model_type
        criteria = [model_type.occurred_at < _ensure_utc_datetime(before)]

        if match:
            criteria.extend(self._criteria(match))

        if exclude:
            for ex in exclude:
                ex_criteria = self._criteria(ex)
                if not ex_criteria:
                    return 0
                criteria.append(case((and_(*ex_criteria), 1), else_=0) == 0)

        if limit is not None:
            bounded_query = (
                select(model_type.event_id)
                .where(*criteria)
                .order_by(model_type.occurred_at, func.coalesce(model_type.sequence, 0), model_type.event_id)
                .limit(limit)
            )
            raw_result = await self.repository.session.execute(bounded_query)
            target_ids = list(raw_result.scalars().all())
            if not target_ids:
                return 0
            deleted = 0
            for start in range(0, len(target_ids), _QUERY_CHUNK_SIZE):
                chunk = target_ids[start : start + _QUERY_CHUNK_SIZE]
                result = await self.repository.session.execute(delete(model_type).where(model_type.event_id.in_(chunk)))
                deleted += max(0, int(result.rowcount or 0))
            return deleted
        statement = delete(model_type).where(*criteria)
        result = await self.repository.session.execute(statement)
        return max(0, int(result.rowcount or 0))

    def model_from_record(self, record: "QueueEventLogRecord") -> "Any":
        """Convert a backend-neutral event-history record into an ORM model.

        Returns:
            Advanced Alchemy event-history model.
        """
        detail = dict(record.detail)
        if record.extra:
            detail["__extra__"] = record.extra
        return self.model_type(
            event_id=record.event_id,
            event_type=record.event_type,
            task_id=record.task_id,
            task_name=record.task_name,
            queue=record.queue,
            worker_id=record.worker_id,
            execution_backend=record.execution_backend,
            execution_profile=record.execution_profile,
            actor_type=record.actor_type,
            actor_id=record.actor_id,
            stage=record.stage,
            scope=record.scope,
            scope_key=record.scope_key,
            actor=record.actor,
            entity=record.entity,
            level=record.level,
            message=record.message,
            detail_json=_serialize_json(detail),
            progress_current=record.progress_current,
            progress_total=record.progress_total,
            progress_percent=record.progress_percent,
            duration_ms=record.duration_ms,
            sequence=record.sequence,
            occurred_at=record.occurred_at,
            created_at=record.created_at,
        )

    @staticmethod
    def record_from_model(model: "Any") -> "QueueEventLogRecord":
        """Convert an ORM model into a backend-neutral event-history record.

        Returns:
            Backend-neutral event-history record.
        """
        raw_detail = _deserialize_json(model.detail_json)
        detail = dict(raw_detail) if isinstance(raw_detail, dict) else {}
        raw_extra = detail.pop("__extra__", None)
        extra = {str(key): str(value) for key, value in raw_extra.items()} if isinstance(raw_extra, Mapping) else {}
        return QueueEventLogRecord(
            event_id=str(model.event_id),
            event_type=str(model.event_type),
            task_id=model.task_id,
            task_name=model.task_name,
            queue=model.queue,
            worker_id=model.worker_id,
            execution_backend=model.execution_backend,
            execution_profile=model.execution_profile,
            actor_type=model.actor_type,
            actor_id=model.actor_id,
            stage=model.stage,
            scope=model.scope,
            scope_key=model.scope_key,
            actor=model.actor,
            entity=model.entity,
            level=model.level,
            message=model.message,
            detail=detail,
            progress_current=optional_float(model.progress_current),
            progress_total=optional_float(model.progress_total),
            progress_percent=optional_float(model.progress_percent),
            duration_ms=optional_float(model.duration_ms),
            sequence=int(model.sequence) if model.sequence is not None else None,
            occurred_at=cast("datetime", _coerce_datetime(model.occurred_at)),
            created_at=cast("datetime", _coerce_datetime(model.created_at)),
            extra=extra,
        )


class QueueTaskReservationService(SQLAlchemyAsyncRepositoryService[Any]):
    """Persistence operations for forever-uniqueness reservations."""

    @classmethod
    def for_model(cls, model_class: "type[QueueTaskReservationModelMixin]") -> 'type["QueueTaskReservationService"]':
        """Return a service subclass bound to ``model_class``."""
        return _cached_model_subclass(
            cls, model_class, {"repository_type": QueueTaskReservationRepository.for_model(model_class)}
        )

    async def reserve(self, key: "str", *, task_id: "UUID", task_name: "str") -> "Any | None":
        """Reserve ``key`` by select-then-insert within the caller's transaction.

        Returns:
            ``None`` when the reservation was inserted; otherwise the existing
            owner model.
        """
        existing = await self.repository.get_one_or_none(identity_key=key)
        if existing is not None:
            return existing
        model = self.repository.model_type(identity_key=key, task_id=str(task_id), task_name=task_name)
        await self.repository.add(model, auto_commit=False, auto_refresh=False)
        return None

    async def get_owner(self, key: "str") -> "Any | None":
        """Return the reservation model owning ``key``, if any."""
        return await self.repository.get_one_or_none(identity_key=key)

    async def delete_by_key(self, key: "str", *, expected_task_id: "UUID | None" = None) -> "bool":
        """Delete the reservation for ``key`` with optional owner fencing.

        Args:
            key: The exact effective identity key.
            expected_task_id: Optional task owner required for deletion.

        Returns:
            ``True`` when a reservation row was removed.
        """
        model_type = self.repository.model_type
        predicates = [model_type.identity_key == key]
        if expected_task_id is not None:
            predicates.append(model_type.task_id == str(expected_task_id))
        result = await self.repository.session.execute(delete(model_type).where(*predicates))
        return int(result.rowcount or 0) > 0


class QueueTaskService(SQLAlchemyAsyncRepositoryService[Any]):
    """Persistence operations for Advanced Alchemy queue records."""

    @classmethod
    def for_model(cls, model_class: "type[QueueTaskModelMixin]") -> 'type["QueueTaskService"]':
        """Return a service subclass bound to ``model_class``."""
        return _cached_model_subclass(cls, model_class, {"repository_type": QueueTaskRepository.for_model(model_class)})

    async def enqueue(
        self,
        task_name: "str",
        *,
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        queue: "str",
        priority: "int",
        max_retries: "int",
        scheduled_at: "datetime | None",
        expires_at: "datetime | None" = None,
        key: "str | None",
        execution_backend: "str",
        execution_profile: "str | None",
        metadata: "dict[str, Any]",
        id: "UUID | None" = None,  # noqa: A002
    ) -> "QueuedTaskRecord":
        """Persist a queued task in the current repository session."""
        record, _ = await self.enqueue_with_created(
            task_name,
            args=args,
            kwargs=kwargs,
            queue=queue,
            priority=priority,
            max_retries=max_retries,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key=key,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            metadata=metadata,
            id=id,
        )
        return record

    async def enqueue_with_created(
        self,
        task_name: "str",
        *,
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        queue: "str",
        priority: "int",
        max_retries: "int",
        scheduled_at: "datetime | None",
        expires_at: "datetime | None" = None,
        key: "str | None",
        execution_backend: "str",
        execution_profile: "str | None",
        metadata: "dict[str, Any]",
        id: "UUID | None" = None,  # noqa: A002
    ) -> "tuple[QueuedTaskRecord, bool]":
        """Persist a queued task and return ``(record, created)``."""
        if key is not None:
            existing = await self._select_task_by_key(key)
            if existing is not None:
                existing_record = self.record_from_model(existing)
                if not existing_record.is_terminal:
                    return existing_record, False
                existing.task_key = None
                await self.repository.session.flush()

        record = build_new_record(
            task_name,
            args=args,
            kwargs=kwargs,
            queue=queue,
            priority=priority,
            max_retries=max_retries,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key=key,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            metadata=metadata,
            task_id=id,
            now=_utc_now(),
        )
        return await self._insert_task_record(record, key=key)

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist many task requests in the current repository transaction.

        Returns:
            Queue task records in input order.
        """
        records, _ = await self.enqueue_many_with_created(requests)
        return records

    async def enqueue_many_with_created(
        self, requests: "Sequence[TaskRequest]"
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Persist many task requests and return ``(all_records, newly_created_records)``."""
        records: "list[QueuedTaskRecord]" = []
        created: "list[QueuedTaskRecord]" = []
        unkeyed_models: "list[Any]" = []
        for request in requests:
            if request.key is not None:
                record, was_created = await self.enqueue_with_created(
                    request.task_name,
                    args=request.args,
                    kwargs=dict(request.kwargs or {}),
                    queue=request.queue,
                    priority=request.priority,
                    max_retries=request.max_retries,
                    scheduled_at=request.scheduled_at,
                    expires_at=request.expires_at,
                    key=request.key,
                    execution_backend=request.execution_backend,
                    execution_profile=request.execution_profile,
                    metadata=dict(request.metadata or {}),
                )
                records.append(record)
                if was_created:
                    created.append(record)
                continue
            record = build_record_from_request(request, now=_utc_now())
            records.append(record)
            created.append(record)
            unkeyed_models.append(self.model_from_record(record))
        if unkeyed_models:
            self.repository.session.add_all(unkeyed_models)
            await self.repository.session.flush()
        return records, created

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task record by ID."""
        model = await self._select_task(task_id)
        return self.record_from_model(model) if model is not None else None

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> "list[QueuedTaskRecord]":
        """Return existing queued task records matching ``task_ids`` in input order."""
        if not task_ids:
            return []
        unique_ids = list(dict.fromkeys(task_ids))
        model_type = self.model_type
        by_id: dict[UUID, QueuedTaskRecord] = {}
        for start in range(0, len(unique_ids), _QUERY_CHUNK_SIZE):
            chunk = unique_ids[start : start + _QUERY_CHUNK_SIZE]
            models = (
                (await self.repository.session.execute(select(model_type).where(model_type.id.in_(chunk))))
                .scalars()
                .all()
            )
            for model in models:
                record = self.record_from_model(model)
                by_id[record.id] = record
        return [by_id[task_id] for task_id in task_ids if task_id in by_id]

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task record by deduplication key."""
        model = await self._select_task_by_key(key)
        return self.record_from_model(model) if model is not None else None

    async def list_tasks(
        self,
        *,
        status: "TaskStatus | Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
        limit: "int" = 50,
        offset: "int" = 0,
    ) -> "TaskListPage":
        """Return a paginated slice of queued tasks ordered newest first.

        Raises:
            QueueConfigurationError: If ``status``, ``limit``, or ``offset`` is invalid.

        Returns:
            A ``TaskListPage`` slice and total match count.
        """
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        model_type = self.model_type
        criteria: "list[Any]" = []
        if statuses is not None:
            if len(statuses) == 1:
                criteria.append(model_type.status == statuses[0])
            else:
                criteria.append(model_type.status.in_(statuses))
        if queue is not None:
            criteria.append(model_type.queue == queue)
        if task_name is not None:
            criteria.append(model_type.task_name == task_name)
        if key is not None:
            criteria.append(model_type.task_key == key)
        total = int(await self.count(*criteria))
        if total == 0 or resolved_offset >= total:
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=total)
        statement = (
            select(model_type)
            .where(*criteria)
            .order_by(desc(model_type.created_at), desc(model_type.id))
            .offset(resolved_offset)
            .limit(resolved_limit)
        )
        models = await self.get_many(statement=statement)
        return TaskListPage(
            items=[self.record_from_model(model) for model in models],
            limit=resolved_limit,
            offset=resolved_offset,
            total=total,
        )

    async def list_pending(
        self, *, limit: "int", queue: "str | None", execution_backend: "str | None"
    ) -> "list[QueuedTaskRecord]":
        """Return due pending or scheduled tasks ordered for execution."""
        statement = self._pending_statement(queue=queue, execution_backend=execution_backend).limit(limit)
        models = await self.get_many(statement=statement)
        return [self.record_from_model(model) for model in models]

    async def next_scheduled_at(self, *, queues: "Sequence[str]" = ()) -> "datetime | None":
        """Return the earliest not-yet-due ``scheduled_at`` among pending/scheduled records.

        Used to bound the worker's adaptive polling wait so a scheduled or
        retried task is never discovered later than its own due time.

        Returns:
            The earliest future ``scheduled_at``, or ``None`` when there is
            no upcoming scheduled work.
        """
        model_type = self.model_type
        now = _utc_now()
        lookback = now - timedelta(seconds=NEXT_DUE_LOOKBACK_SECONDS)
        criteria = [
            model_type.status.in_(_DUE_STATUSES),
            model_type.scheduled_at > lookback,
            or_(model_type.expires_at.is_(None), model_type.expires_at > now),
        ]
        if queues:
            criteria.append(model_type.queue.in_(list(queues)))
        statement = select(func.min(model_type.scheduled_at)).where(*criteria)
        result = await self.repository.session.execute(statement)
        return _coerce_datetime(result.scalar())

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim a due pending or scheduled task for execution."""
        claimed, _ = await self.claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        return claimed

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Claim one task and identify a claim-time expiry owned by this call."""
        now = _utc_now()
        model_type = self.model_type
        criteria = [
            model_type.id == task_id,
            model_type.status.in_(_DUE_STATUSES),
            or_(model_type.scheduled_at.is_(None), model_type.scheduled_at <= now),
            or_(model_type.expires_at.is_(None), model_type.expires_at > now, model_type.execution_ref.is_not(None)),
            or_(
                model_type.execution_ref.is_(None),
                model_type.execution_ref.not_like(_RESERVATION_LIKE_PATTERN, escape="!"),
            ),
        ]
        if expected_retry_count is not None:
            criteria.append(model_type.retry_count == expected_retry_count)
        if expected_execution_ref is not None:
            criteria.append(model_type.execution_ref == expected_execution_ref)
        result = await self.repository.session.execute(
            update(model_type)
            .where(*criteria)
            .values(_update_values(model_type, {"status": "running", "started_at": now, "heartbeat_at": now}, now=now))
        )
        if result.rowcount != 1:
            if expected_execution_ref is not None:
                return None, None
            expire_criteria: "list[Any]" = [
                model_type.id == task_id,
                model_type.status.in_(_DUE_STATUSES),
                model_type.execution_ref.is_(None),
                model_type.expires_at.is_not(None),
                model_type.expires_at <= now,
            ]
            if expected_retry_count is not None:
                expire_criteria.append(model_type.retry_count == expected_retry_count)
            expired_models = await self._expire_owned_models(
                task_ids=(task_id,),
                update_criteria=expire_criteria,
                now=now,
                ownership_token=f"__litestar_queues_expiry__:{uuid4()}",
            )
            if not expired_models:
                return None, None
            expired = self.record_from_model(expired_models[0])
            expired.execution_ref = None
            return None, expired
        model = await self._select_task(task_id)
        return (self.record_from_model(model) if model is not None else None), None

    async def claim_next(self, *, queue: "str | None", execution_backend: "str | None") -> "QueuedTaskRecord | None":
        """Claim the next due pending or scheduled task for ``queue``."""
        if _supports_skip_locked_claim(self._dialect_name()):
            return await self._claim_next_skip_locked(queue=queue, execution_backend=execution_backend)

        skipped_ids: "set[UUID]" = set()
        pending_limit = _CAS_CLAIM_BATCH_SIZE
        while True:
            pending = await self.list_pending(limit=pending_limit, queue=queue, execution_backend=execution_backend)
            candidates = [record for record in pending if record.id not in skipped_ids]
            if not candidates:
                return None
            for record in candidates:
                claimed = await self.claim_task(record.id)
                if claimed is not None:
                    return claimed
                skipped_ids.add(record.id)
            if len(pending) < pending_limit:
                return None
            pending_limit += _CAS_CLAIM_BATCH_SIZE

    async def claim_many(
        self, *, limit: "int", queue: "str | None", execution_backend: "str | None"
    ) -> "list[QueuedTaskRecord]":
        """Claim up to ``limit`` records in the current repository transaction.

        Returns:
            Claimed task records.
        """
        if limit <= 0:
            return []
        if _supports_batch_claim(self._dialect_name()):
            return await self._claim_many_skip_locked(limit=limit, queue=queue, execution_backend=execution_backend)

        records: "list[QueuedTaskRecord]" = []
        for _ in range(limit):
            claimed = await self.claim_next(queue=queue, execution_backend=execution_backend)
            if claimed is None:
                break
            records.append(claimed)
        return records

    async def claim_many_with_expired(
        self, *, limit: "int", queue: "str | None", execution_backend: "str | None"
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Claim records and report all expiry transitions owned by this transaction."""
        if limit <= 0:
            return [], []
        expired = await self.expire_overdue()
        if _supports_batch_claim(self._dialect_name()):
            claimed = await self._claim_many_skip_locked(limit=limit, queue=queue, execution_backend=execution_backend)
            return claimed, expired
        claimed = []
        seen: "set[UUID]" = set()
        while len(claimed) < limit:
            pending_limit = max(_CAS_CLAIM_BATCH_SIZE, limit - len(claimed))
            pending = await self.list_pending(limit=pending_limit, queue=queue, execution_backend=execution_backend)
            candidates = [record for record in pending if record.id not in seen]
            if not candidates:
                break
            for candidate in candidates:
                seen.add(candidate.id)
                claimed_record, expired_record = await self.claim_task_with_expired(candidate.id)
                if expired_record is not None:
                    expired.append(expired_record)
                if claimed_record is not None:
                    claimed.append(claimed_record)
                    if len(claimed) >= limit:
                        break
            if len(pending) < pending_limit:
                break
        unique_expired = {record.id: record for record in expired}
        return claimed, list(unique_expired.values())

    async def _claim_next_skip_locked(
        self, *, queue: "str | None", execution_backend: "str | None"
    ) -> "QueuedTaskRecord | None":
        now = _utc_now()
        dialect_name = self._dialect_name()
        if dialect_name == "oracle":
            statement = _build_claim_candidate_statement(
                self.model_type,
                queue=queue,
                execution_backend=execution_backend,
                now=now,
                limit=_ORACLE_CLAIM_CANDIDATE_LIMIT,
                skip_locked=False,
            )
            candidates = (await self.repository.session.execute(statement)).scalars().all()
            for candidate in candidates:
                lock_statement = _build_claim_lock_statement(self.model_type, UUID(str(candidate.id)))
                locked = (await self.repository.session.execute(lock_statement)).scalars().first()
                if locked is None:
                    continue
                claimed = await self.claim_task(UUID(str(locked.id)))
                if claimed is not None:
                    return claimed
            return None

        statement = _build_claim_candidate_statement(
            self.model_type, queue=queue, execution_backend=execution_backend, now=now, limit=1, skip_locked=True
        )
        row = (await self.repository.session.execute(statement)).scalars().first()
        if row is None:
            return None
        return await self.claim_task(UUID(str(row.id)))

    async def _claim_many_skip_locked(
        self, *, limit: "int", queue: "str | None", execution_backend: "str | None"
    ) -> "list[QueuedTaskRecord]":
        now = _utc_now()
        model_type = self.model_type
        statement = _build_claim_candidate_statement(
            model_type, queue=queue, execution_backend=execution_backend, now=now, limit=limit, skip_locked=True
        )
        candidates = (await self.repository.session.execute(statement)).scalars().all()
        task_ids = [UUID(str(candidate.id)) for candidate in candidates]
        if not task_ids:
            return []

        claim_values = _update_values(
            model_type, {"status": "running", "started_at": now, "heartbeat_at": now}, now=now
        )
        by_id: "dict[UUID, QueuedTaskRecord]" = {}
        for start in range(0, len(task_ids), _QUERY_CHUNK_SIZE):
            chunk = task_ids[start : start + _QUERY_CHUNK_SIZE]
            await self.repository.session.execute(
                update(model_type)
                .where(
                    model_type.id.in_(chunk),
                    model_type.status.in_(_DUE_STATUSES),
                    or_(model_type.scheduled_at.is_(None), model_type.scheduled_at <= now),
                    or_(model_type.expires_at.is_(None), model_type.expires_at > now),
                    or_(
                        model_type.execution_ref.is_(None),
                        model_type.execution_ref.not_like(_RESERVATION_LIKE_PATTERN, escape="!"),
                    ),
                )
                .values(claim_values)
                .execution_options(synchronize_session=False)
            )
            models = (
                (
                    await self.repository.session.execute(
                        select(model_type).where(model_type.id.in_(chunk)).execution_options(populate_existing=True)
                    )
                )
                .scalars()
                .all()
            )
            for model in models:
                by_id[UUID(str(model.id))] = self.record_from_model(model)
        return [by_id[task_id] for task_id in task_ids if task_id in by_id and by_id[task_id].status == "running"]

    async def expire_overdue(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Transition overdue pending or scheduled records to ``expired``."""
        now = _utc_now()
        model_type = self.model_type
        statement = (
            select(model_type.id)
            .where(
                model_type.status.in_(_DUE_STATUSES),
                model_type.execution_ref.is_(None),
                model_type.expires_at.is_not(None),
                model_type.expires_at <= now,
            )
            .order_by(model_type.expires_at, model_type.created_at, model_type.id)
        )
        if limit is not None:
            statement = statement.limit(limit)
        task_ids = list((await self.repository.session.execute(statement)).scalars().all())
        if not task_ids:
            return []
        ownership_token = f"__litestar_queues_expiry__:{uuid4()}"
        models: "list[Any]" = []
        for start in range(0, len(task_ids), _QUERY_CHUNK_SIZE):
            chunk = task_ids[start : start + _QUERY_CHUNK_SIZE]
            models.extend(
                await self._expire_owned_models(
                    task_ids=chunk,
                    update_criteria=(
                        model_type.id.in_(chunk),
                        model_type.status.in_(_DUE_STATUSES),
                        model_type.execution_ref.is_(None),
                        model_type.expires_at <= now,
                    ),
                    now=now,
                    ownership_token=ownership_token,
                )
            )
        by_id = {model.id: self.record_from_model(model) for model in models}
        expired = [by_id[task_id] for task_id in task_ids if task_id in by_id]
        for record in expired:
            record.execution_ref = None
        return expired

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Transition a task attempt to ``completed``."""
        now = _utc_now()
        model_type = self.model_type
        criteria = [model_type.id == task_id]
        if expected_retry_count is not None or expected_execution_ref is not None:
            criteria.append(model_type.status == "running")
        else:
            criteria.append(model_type.status.in_(("pending", "scheduled", "running")))
        if expected_retry_count is not None:
            criteria.append(model_type.retry_count == expected_retry_count)
        if expected_execution_ref is not None:
            criteria.append(model_type.execution_ref == expected_execution_ref)
        return await self._update_and_fetch(
            task_id,
            criteria=criteria,
            values={
                "status": "completed",
                "completed_at": now,
                "heartbeat_at": None,
                "result_json": _serialize_json(result),
                "error": None,
            },
            now=now,
        )

    async def fail_task(
        self,
        task_id: "UUID",
        error: "str",
        *,
        retry: "bool",
        expected_retry_count: "int | None" = None,
        retry_at: "datetime | None" = None,
        queued_at: "datetime | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "QueuedTaskRecord | None":
        """Record a task failure and either schedule a retry or mark it ``failed``."""
        model = await self._select_task(task_id)
        if model is None:
            return None
        allowed_statuses = _DUE_STATUSES if expected_status == "unclaimed" else ("running",)
        if str(model.status) not in allowed_statuses:
            return None
        if expected_retry_count is not None and int(model.retry_count) != expected_retry_count:
            return None
        if expected_execution_ref is not None and model.execution_ref != expected_execution_ref:
            return None
        model_type = self.model_type
        retry_fence = expected_retry_count if expected_retry_count is not None else int(model.retry_count)
        criteria = [
            model_type.id == task_id,
            model_type.status.in_(allowed_statuses),
            model_type.retry_count == retry_fence,
        ]
        if expected_execution_ref is not None:
            criteria.append(model_type.execution_ref == expected_execution_ref)
        if retry and attempts_consumed(self.record_from_model(model)) < int(model.max_retries):
            now = queued_at or _utc_now()
            values: "dict[str, Any]" = {
                "status": "scheduled" if retry_at is not None and retry_at > now else "pending",
                "queued_at": now,
                "scheduled_at": retry_at,
                "started_at": None,
                "heartbeat_at": None,
                "retry_count": retry_fence + 1,
                "error": error,
            }
            if clear_execution_ref:
                values["execution_ref"] = None
            update_now: "datetime | None" = None
        else:
            now = _utc_now()
            values = {"status": "failed", "completed_at": now, "heartbeat_at": None, "error": error}
            update_now = now
        return await self._update_and_fetch(task_id, criteria=criteria, values=values, now=update_now)

    async def assign_worker(
        self, task_id: "UUID", *, worker_id: "str", expected_retry_count: "int"
    ) -> "QueuedTaskRecord | None":
        """Persist running-record ownership behind a status/generation fence.

        Returns:
            The owned record, or ``None`` when the fence was lost.
        """
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(
                model_type.id == task_id,
                model_type.status == "running",
                model_type.retry_count == expected_retry_count,
            ),
            values={"worker_id": worker_id},
            synchronize_session=False,
            expire_all=True,
        )

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        """Return an owned running attempt to pending behind an owner/generation fence.

        Returns:
            The requeued record, or ``None`` when the fence was lost.
        """
        model_type = self.model_type
        current = await self._select_task(task_id)
        if current is None:
            return None
        raw_metadata = _deserialize_json(current.metadata_json)
        metadata = dict(raw_metadata) if isinstance(raw_metadata, dict) else {}
        record = self.record_from_model(current)
        metadata["interruptions"] = interruption_count(record) + 1
        return await self._update_and_fetch(
            task_id,
            criteria=(
                model_type.id == task_id,
                model_type.status == "running",
                model_type.retry_count == expected_retry_count,
                model_type.worker_id == worker_id,
            ),
            values={
                "status": "pending",
                "queued_at": queued_at,
                "scheduled_at": None,
                "started_at": None,
                "heartbeat_at": None,
                "completed_at": None,
                "execution_ref": None,
                "worker_id": None,
                "retry_count": expected_retry_count + 1,
                "metadata_json": _serialize_json(metadata),
            },
            synchronize_session=False,
            expire_all=True,
        )

    async def cancel_task(
        self,
        task_id: "UUID",
        *,
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        """Cancel a pending, scheduled, or optionally running task."""
        model_type = self.model_type
        now = _utc_now()
        cancellable_statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES

        stmt = update(model_type).where(model_type.id == task_id, model_type.status.in_(cancellable_statuses))
        if expected_retry_count is not None:
            stmt = stmt.where(model_type.retry_count == expected_retry_count)
        if expected_execution_ref is not None:
            stmt = stmt.where(model_type.execution_ref == expected_execution_ref)

        result = await self.repository.session.execute(
            stmt.values(
                _update_values(model_type, {"status": "cancelled", "completed_at": now, "heartbeat_at": None}, now=now)
            )
        )
        return int(result.rowcount or 0) == 1

    async def cancel_tasks(
        self,
        *,
        task_name: "str | None" = None,
        queue: "str | None" = None,
        kwargs: "Mapping[str, Any] | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        include_running: "bool" = False,
    ) -> "int":
        """Cancel all tasks matching the provided filter predicates."""
        model_type = self.model_type
        cancellable_statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES
        criteria = [model_type.status.in_(cancellable_statuses)]
        if task_name is not None:
            criteria.append(model_type.task_name == task_name)
        if queue is not None:
            criteria.append(model_type.queue == queue)
        if kwargs is None and metadata is None:
            now = _utc_now()
            result = await self.repository.session.execute(
                update(model_type)
                .where(*criteria)
                .values(
                    _update_values(
                        model_type, {"status": "cancelled", "completed_at": now, "heartbeat_at": None}, now=now
                    )
                )
            )
            return int(result.rowcount or 0)
        models = (await self.repository.session.execute(select(model_type).where(*criteria))).scalars().all()
        cancelled = 0
        for model in models:
            record = self.record_from_model(model)
            if not record_matches_filters(record, task_name=task_name, queue=queue, kwargs=kwargs, metadata=metadata):
                continue
            if await self.cancel_task(record.id, include_running=include_running):
                cancelled += 1
        return cancelled

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Refresh ``heartbeat_at`` for active fenced running task attempts."""
        result = HeartbeatTouchResult()
        if not touches:
            return result

        model_type = self.model_type
        now = _utc_now()
        groups: "dict[int | None, dict[UUID, HeartbeatTouch]]" = {}
        for touch in touches:
            groups.setdefault(touch.expected_retry_count, {})[touch.task_id] = touch

        dialect_name = self._dialect_name()
        for expected_retry_count, grouped_touches in groups.items():
            task_ids = set(grouped_touches)
            has_metadata_patch = any(touch.metadata_patch for touch in grouped_touches.values())
            if not has_metadata_patch:
                await self._touch_heartbeat_rows(
                    task_ids,
                    values={"heartbeat_at": now},
                    expected_retry_count=expected_retry_count,
                    now=now,
                    result=result,
                )
                continue

            ordered_ids = list(task_ids)
            models_by_id: "dict[UUID, Any]" = {}
            for start in range(0, len(ordered_ids), _QUERY_CHUNK_SIZE):
                chunk = ordered_ids[start : start + _QUERY_CHUNK_SIZE]
                criteria = [model_type.id.in_(chunk), model_type.status == "running"]
                if expected_retry_count is not None:
                    criteria.append(model_type.retry_count == expected_retry_count)
                chunk_models = (
                    (await self.repository.session.execute(select(model_type).where(*criteria))).scalars().all()
                )
                for model in chunk_models:
                    models_by_id[UUID(str(model.id))] = model
            touched_task_ids = set(models_by_id)
            result.missed_task_ids.update(task_ids - touched_task_ids)
            if not touched_task_ids:
                continue

            if dialect_name == "oracle":
                await self._touch_oracle_heartbeats(
                    grouped_touches=grouped_touches,
                    models_by_id=models_by_id,
                    expected_retry_count=expected_retry_count,
                    now=now,
                    result=result,
                )
                continue

            await self._touch_patched_heartbeats(
                grouped_touches=grouped_touches,
                models_by_id=models_by_id,
                expected_retry_count=expected_retry_count,
                now=now,
                result=result,
            )
        return result

    async def _touch_patched_heartbeats(
        self,
        *,
        grouped_touches: "dict[UUID, HeartbeatTouch]",
        models_by_id: "dict[UUID, Any]",
        expected_retry_count: "int | None",
        now: "datetime",
        result: "HeartbeatTouchResult",
    ) -> "None":
        model_type = self.model_type
        metadata_column = _mapped_column(model_type, "metadata_json")
        matched_ids = list(models_by_id)
        for start in range(0, len(matched_ids), _QUERY_CHUNK_SIZE):
            chunk_ids = set(matched_ids[start : start + _QUERY_CHUNK_SIZE])
            values: "dict[str, Any]" = {"heartbeat_at": now}
            metadata_cases: "list[tuple[Any, Any]]" = []
            for task_id in chunk_ids:
                metadata_patch = grouped_touches[task_id].metadata_patch
                if not metadata_patch:
                    continue
                metadata = dict(_deserialize_json(models_by_id[task_id].metadata_json) or {})
                metadata.update(metadata_patch)
                metadata_cases.append((
                    model_type.id == task_id,
                    literal(_serialize_json(metadata), type_=metadata_column.type),
                ))
            if metadata_cases:
                values["metadata_json"] = case(*metadata_cases, else_=metadata_column)
            await self._touch_heartbeat_rows(
                chunk_ids, values=values, expected_retry_count=expected_retry_count, now=now, result=result
            )

    async def _touch_oracle_heartbeats(
        self,
        *,
        grouped_touches: "dict[UUID, HeartbeatTouch]",
        models_by_id: "dict[UUID, Any]",
        expected_retry_count: "int | None",
        now: "datetime",
        result: "HeartbeatTouchResult",
    ) -> "None":
        """Touch Oracle JsonB metadata without CASE expressions over BLOB JSON."""
        patched_task_ids = {task_id for task_id in models_by_id if grouped_touches[task_id].metadata_patch}
        heartbeat_only_task_ids = set(models_by_id) - patched_task_ids
        if heartbeat_only_task_ids:
            await self._touch_heartbeat_rows(
                heartbeat_only_task_ids,
                values={"heartbeat_at": now},
                expected_retry_count=expected_retry_count,
                now=now,
                result=result,
            )

        for task_id in patched_task_ids:
            model = models_by_id[task_id]
            metadata = dict(_deserialize_json(model.metadata_json) or {})
            metadata_patch = grouped_touches[task_id].metadata_patch
            if metadata_patch:
                metadata.update(metadata_patch)
            await self._touch_heartbeat_rows(
                {task_id},
                values={"heartbeat_at": now, "metadata_json": _serialize_json(metadata)},
                expected_retry_count=expected_retry_count,
                now=now,
                result=result,
            )

    async def _touch_heartbeat_rows(
        self,
        task_ids: "set[UUID]",
        *,
        values: "dict[str, Any]",
        expected_retry_count: "int | None",
        now: "datetime",
        result: "HeartbeatTouchResult",
    ) -> "None":
        if not task_ids:
            return
        model_type = self.model_type
        dialect = self.repository.session.get_bind().dialect
        supports_returning = bool(getattr(dialect, "update_returning", False))
        ordered_ids = list(task_ids)
        for start in range(0, len(ordered_ids), _QUERY_CHUNK_SIZE):
            chunk = set(ordered_ids[start : start + _QUERY_CHUNK_SIZE])
            update_criteria = [model_type.id.in_(chunk), model_type.status == "running"]
            if expected_retry_count is not None:
                update_criteria.append(model_type.retry_count == expected_retry_count)
            if supports_returning:
                execution_result = await self.repository.session.execute(
                    update(model_type)
                    .where(*update_criteria)
                    .values(_update_values(model_type, values, now=now))
                    .returning(model_type.id)
                    .execution_options(synchronize_session=False)
                )
                returned_ids = {UUID(str(row_id)) for row_id in execution_result.scalars().all()}
                result.touched_task_ids.update(returned_ids)
                result.missed_task_ids.update(chunk - returned_ids)
                continue
            execution_result = await self.repository.session.execute(
                update(model_type)
                .where(*update_criteria)
                .values(_update_values(model_type, values, now=now))
                .execution_options(synchronize_session=False)
            )
            rowcount = int(execution_result.rowcount or 0)
            if rowcount == len(chunk):
                result.touched_task_ids.update(chunk)
            elif rowcount == 0:
                result.missed_task_ids.update(chunk)
            else:
                surviving_stmt = select(model_type.id).where(*update_criteria).execution_options(populate_existing=True)
                if self._dialect_name() in {"mysql", "mariadb"}:
                    surviving_stmt = surviving_stmt.with_for_update(read=True)
                surviving = (await self.repository.session.execute(surviving_stmt)).scalars().all()
                surviving_ids = {UUID(str(row_id)) for row_id in surviving}
                result.touched_task_ids.update(surviving_ids)
                result.missed_task_ids.update(chunk - surviving_ids)

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        """Clear ``heartbeat_at`` for the given task IDs."""
        if not task_ids:
            return
        model_type = self.model_type
        unique_ids = list(dict.fromkeys(task_ids))
        for start in range(0, len(unique_ids), _QUERY_CHUNK_SIZE):
            criteria = [model_type.id.in_(unique_ids[start : start + _QUERY_CHUNK_SIZE])]
            if expected_retry_count is not None:
                criteria.append(model_type.retry_count == expected_retry_count)
            await self.repository.session.execute(
                update(model_type).where(*criteria).values(_update_values(model_type, {"heartbeat_at": None}))
            )

    async def requeue_stale_running(
        self,
        *,
        stale_after: "timedelta",
        limit: "int | None" = None,
        priority_policy: "StaleRequeuePriority" = STALE_REQUEUE_PRIORITY,
    ) -> "StaleTaskRecoveryResult":
        """Recover running tasks whose heartbeats are older than ``stale_after``."""
        if limit is not None and limit <= 0:
            return StaleTaskRecoveryResult()
        cutoff = _utc_now() - stale_after
        model_type = self.model_type
        stale_heartbeat = or_(model_type.heartbeat_at.is_(None), model_type.heartbeat_at <= cutoff)
        use_heartbeat_cutoff = stale_after.total_seconds() > 0
        select_criteria = [model_type.status == "running"]
        if use_heartbeat_cutoff:
            select_criteria.append(stale_heartbeat)
        statement = (
            select(model_type)
            .where(*select_criteria)
            .order_by(func.coalesce(model_type.heartbeat_at, model_type.created_at), model_type.id)
        )
        if limit is not None:
            statement = statement.limit(limit)
        models = (await self.repository.session.execute(statement)).scalars().all()
        result = StaleTaskRecoveryResult()
        for model in models:
            record = self.record_from_model(model)
            requeue_on_stale = record.metadata.get("requeue_on_stale", True) is not False
            update_criteria = [
                model_type.id == model.id,
                model_type.status == "running",
                model_type.retry_count == int(model.retry_count),
            ]
            if use_heartbeat_cutoff:
                update_criteria.append(stale_heartbeat)
            if requeue_on_stale and attempts_consumed(record) < int(model.max_retries):
                queued_at, retry_at = retry_schedule(record)
                update_result = await self.repository.session.execute(
                    update(model_type)
                    .where(*update_criteria)
                    .values(
                        _update_values(
                            model_type,
                            {
                                "status": "scheduled" if retry_at is not None else "pending",
                                "queued_at": queued_at,
                                "scheduled_at": retry_at,
                                "started_at": None,
                                "heartbeat_at": None,
                                "execution_ref": None,
                                "retry_count": int(model.retry_count) + 1,
                                "priority": stale_requeue_priority(int(model.priority), priority_policy),
                                "error": stale_requeue_error(model.error),
                            },
                        )
                    )
                    .execution_options(synchronize_session=False)
                )
                if update_result.rowcount == 1:
                    result.requeued += 1
                    result.requeued_task_ids.append(record.id)
                else:
                    result.skipped += 1
            else:
                now = _utc_now()
                update_result = await self.repository.session.execute(
                    update(model_type)
                    .where(*update_criteria)
                    .values(
                        _update_values(
                            model_type,
                            {
                                "status": "failed",
                                "completed_at": now,
                                "heartbeat_at": None,
                                "error": STALE_HEARTBEAT_ERROR,
                            },
                            now=now,
                        )
                    )
                    .execution_options(synchronize_session=False)
                )
                if update_result.rowcount == 1:
                    result.failed += 1
                    result.failed_task_ids.append(record.id)
                    if not requeue_on_stale:
                        result.handler_needed += 1
                        result.handler_needed_task_ids.append(record.id)
                else:
                    result.skipped += 1
        return result

    async def set_execution_ref(
        self, task_id: "UUID", execution_backend: "str", execution_ref: "str", *, execution_profile: "str | None"
    ) -> "QueuedTaskRecord | None":
        """Record an external execution reference on a queued task."""
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(model_type.id == task_id,),
            values={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile,
                "execution_ref": execution_ref,
            },
        )

    async def list_dispatch_repair_candidates(
        self, execution_backend: "str", *, limit: "int"
    ) -> "DispatchRepairCandidates":
        """Mark a bounded selection while preserving progress from newer scans.

        Raises:
            QueueConfigurationError: If the limit is negative.
        """
        if limit < 0:
            message = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(message)
        if limit == 0:
            return DispatchRepairCandidates()
        now = _utc_now()
        model_type = self.model_type
        criteria = (
            model_type.execution_backend == execution_backend,
            model_type.status.in_(_DUE_STATUSES),
            or_(model_type.expires_at.is_(None), model_type.expires_at > now),
        )
        selected = await self.repository.session.execute(
            select(model_type.id)
            .where(*criteria)
            .order_by(func.coalesce(model_type.dispatch_checked_at, model_type.created_at), model_type.id)
            .limit(limit)
        )
        task_ids = list(selected.scalars().all())
        if not task_ids:
            return DispatchRepairCandidates()
        checked_now = literal(now, type_=model_type.dispatch_checked_at.type)
        checked_at = case(
            (or_(model_type.dispatch_checked_at.is_(None), model_type.dispatch_checked_at < checked_now), checked_now),
            else_=model_type.dispatch_checked_at,
        )
        by_id: "dict[Any, QueuedTaskRecord]" = {}
        for start in range(0, len(task_ids), _QUERY_CHUNK_SIZE):
            chunk = task_ids[start : start + _QUERY_CHUNK_SIZE]
            await self.repository.session.execute(
                update(model_type)
                .where(model_type.id.in_(chunk), *criteria)
                .values(_update_values(model_type, {"dispatch_checked_at": checked_at}, now=now))
                .execution_options(synchronize_session=False)
            )
            models = (
                (
                    await self.repository.session.execute(
                        select(model_type)
                        .where(model_type.id.in_(chunk), *criteria)
                        .order_by(model_type.id)
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                )
                .scalars()
                .all()
            )
            for model in models:
                by_id[model.id] = self.record_from_model(model)
        return DispatchRepairCandidates(
            tuple(by_id[task_id] for task_id in task_ids if task_id in by_id), len(task_ids), len(task_ids) == limit
        )

    async def reserve_scheduled_execution_ref(
        self,
        task_id: "UUID",
        execution_backend: "str",
        execution_ref: "str",
        *,
        expected_retry_count: "int",
        expected_execution_ref: "str | None",
    ) -> "QueuedTaskRecord | None":
        """Fence reference creation against the exact active scheduled attempt."""
        now = _utc_now()
        model_type = self.model_type
        reference_matches = (
            model_type.execution_ref.is_(None)
            if expected_execution_ref is None
            else model_type.execution_ref == expected_execution_ref
        )
        return await self._update_and_fetch(
            task_id,
            criteria=(
                model_type.id == task_id,
                model_type.execution_backend == execution_backend,
                model_type.retry_count == expected_retry_count,
                reference_matches,
                model_type.status.in_(_DUE_STATUSES),
                or_(model_type.expires_at.is_(None), model_type.expires_at > now),
            ),
            values={"execution_ref": execution_ref},
            now=now,
            synchronize_session=False,
        )

    async def reserve_external_dispatch(
        self,
        task_id: "UUID",
        execution_backend: "str",
        reservation_ref: "str",
        *,
        execution_profile: "str | None",
        expected_retry_count: "int | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Reserve a due pending or scheduled task for external execution dispatch."""
        now = _utc_now()
        model_type = self.model_type
        criteria = [
            model_type.id == task_id,
            model_type.status.in_(_DUE_STATUSES),
            or_(model_type.scheduled_at.is_(None), model_type.scheduled_at <= now),
            or_(model_type.expires_at.is_(None), model_type.expires_at > now),
            model_type.execution_ref.is_(None),
        ]
        if expected_retry_count is not None:
            criteria.append(model_type.retry_count == expected_retry_count)
        return await self._update_and_fetch(
            task_id,
            criteria=criteria,
            values={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile,
                "execution_ref": reservation_ref,
            },
            now=now,
            synchronize_session=False,
        )

    async def clear_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Clear a fenced ``execution_ref`` on a pending or scheduled task."""
        return await self._swap_execution_ref(
            task_id,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
            new_execution_ref=None,
        )

    async def replace_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Replace a fenced ``execution_ref`` on a pending or scheduled task."""
        return await self._swap_execution_ref(
            task_id,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
            new_execution_ref=execution_ref,
        )

    async def release_external_dispatch(
        self, task_id: "UUID", reservation_ref: "str", execution_backend: "str", *, execution_profile: "str | None"
    ) -> "QueuedTaskRecord | None":
        """Release a provisional external-dispatch reservation back to the queue."""
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(model_type.id == task_id, model_type.execution_ref == reservation_ref),
            values={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile,
                "execution_ref": None,
            },
            synchronize_session=False,
        )

    async def finalize_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        execution_ref: "str",
        *,
        execution_profile: "str | None",
    ) -> "QueuedTaskRecord | None":
        """Commit the concrete provider ``execution_ref`` for a dispatch reservation."""
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(
                model_type.id == task_id,
                model_type.execution_ref == reservation_ref,
                model_type.status.in_(_DUE_STATUSES),
            ),
            values={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile,
                "execution_ref": execution_ref,
            },
            synchronize_session=False,
        )

    async def set_execution_backend(
        self, task_id: "UUID", execution_backend: "str", *, execution_profile: "str | None"
    ) -> "QueuedTaskRecord | None":
        """Update a task's execution backend and clear its ``execution_ref``."""
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(model_type.id == task_id,),
            values={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile,
                "execution_ref": None,
            },
        )

    async def list_running_external(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Return non-terminal tasks carrying an external ``execution_ref``."""
        if limit is not None and limit <= 0:
            return []
        model_type = self.model_type
        statement = (
            select(model_type)
            .where(model_type.status.in_(("pending", "scheduled", "running")), model_type.execution_ref.is_not(None))
            .order_by(func.coalesce(model_type.started_at, model_type.created_at), model_type.id)
        )
        if limit is not None:
            statement = statement.limit(limit)
        models = await self.get_many(statement=statement)
        return [self.record_from_model(model) for model in models]

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return aggregate task counts grouped by status."""
        model_type = self.model_type
        statement = select(model_type.status, func.count()).group_by(model_type.status)
        if queue is not None:
            statement = statement.where(model_type.queue == queue)
        result = await self.repository.session.execute(statement)
        statistics = QueueStatistics()
        for status, count in result.all():
            coerced = _coerce_status(status)
            setattr(statistics, coerced, int(count))
        return statistics

    async def list_completed_by_task(
        self, task_name: "str", *, since: "datetime | None", limit: "int"
    ) -> "list[QueuedTaskRecord]":
        """Return recent completed records for ``task_name`` ordered newest first."""
        if limit <= 0:
            return []
        model_type = self.model_type
        criteria = [
            model_type.task_name == task_name,
            model_type.status == "completed",
            model_type.completed_at.is_not(None),
        ]
        if since is not None:
            criteria.append(model_type.completed_at >= _ensure_utc_datetime(since))
        statement = select(model_type).where(and_(*criteria)).order_by(desc(model_type.completed_at)).limit(limit)
        models = await self.get_many(statement=statement)
        return [self.record_from_model(model) for model in models]

    async def cleanup_terminal(self, before: "datetime", *, limit: "int | None" = None) -> "int":
        """Delete terminal task records completed before ``before``."""
        if limit is not None and limit <= 0:
            return 0
        model_type = self.model_type
        terminal_criteria = (
            model_type.status.in_(_TERMINAL_STATUSES),
            model_type.completed_at.is_not(None),
            model_type.completed_at < _ensure_utc_datetime(before),
        )
        if limit is None:
            result = await self.repository.session.execute(delete(model_type).where(*terminal_criteria))
            return max(0, int(result.rowcount or 0))
        id_statement = (
            select(model_type.id)
            .where(*terminal_criteria)
            .order_by(model_type.completed_at, model_type.id)
            .limit(limit)
        )
        ids = list((await self.repository.session.execute(id_statement)).scalars().all())
        if not ids:
            return 0
        deleted = 0
        for start in range(0, len(ids), _QUERY_CHUNK_SIZE):
            chunk = ids[start : start + _QUERY_CHUNK_SIZE]
            result = await self.repository.session.execute(
                delete(model_type).where(model_type.id.in_(chunk)).execution_options(synchronize_session=False)
            )
            deleted += max(0, int(result.rowcount or 0))
        return deleted

    def model_from_record(self, record: "QueuedTaskRecord") -> "Any":
        """Convert a backend-neutral record into an Advanced Alchemy model.

        Returns:
            The Advanced Alchemy queue task model.
        """
        return self.model_type(
            id=record.id,
            task_name=record.task_name,
            args_json=_serialize_json(list(record.args)),
            kwargs_json=_serialize_json(record.kwargs),
            queue=record.queue,
            execution_backend=record.execution_backend,
            execution_profile=record.execution_profile,
            execution_ref=record.execution_ref,
            worker_id=record.worker_id,
            status=record.status,
            priority=record.priority,
            max_retries=record.max_retries,
            retry_count=record.retry_count,
            scheduled_at=record.scheduled_at,
            expires_at=record.expires_at,
            created_at=record.created_at,
            queued_at=record.queued_at,
            started_at=record.started_at,
            completed_at=record.completed_at,
            heartbeat_at=record.heartbeat_at,
            dispatch_checked_at=record.dispatch_checked_at,
            result_json=_serialize_json(record.result),
            error=record.error,
            task_key=record.key,
            metadata_json=_serialize_json(record.metadata),
        )

    @staticmethod
    def record_from_model(model: "Any") -> "QueuedTaskRecord":
        """Convert an Advanced Alchemy model into a backend-neutral record.

        Returns:
            The backend-neutral queued task record.
        """
        args = _deserialize_json(model.args_json)
        kwargs = _deserialize_json(model.kwargs_json)
        metadata = _deserialize_json(model.metadata_json)
        return QueuedTaskRecord(
            id=UUID(str(model.id)),
            task_name=model.task_name,
            args=tuple(args),
            kwargs=kwargs,
            queue=model.queue,
            execution_backend=model.execution_backend,
            execution_profile=model.execution_profile,
            execution_ref=model.execution_ref,
            worker_id=model.worker_id,
            status=_coerce_status(model.status),
            priority=int(model.priority),
            max_retries=int(model.max_retries),
            retry_count=int(model.retry_count),
            scheduled_at=_coerce_datetime(model.scheduled_at),
            expires_at=_coerce_datetime(model.expires_at),
            created_at=cast("datetime", _coerce_datetime(model.created_at)),
            queued_at=cast("datetime", _coerce_datetime(model.queued_at)),
            started_at=_coerce_datetime(model.started_at),
            completed_at=_coerce_datetime(model.completed_at),
            heartbeat_at=_coerce_datetime(model.heartbeat_at),
            dispatch_checked_at=_coerce_datetime(model.dispatch_checked_at),
            result=_deserialize_json(model.result_json),
            error=model.error,
            key=model.task_key,
            metadata=metadata,
        )

    async def _expire_owned_models(
        self, *, task_ids: "Sequence[UUID]", update_criteria: "Sequence[Any]", now: "datetime", ownership_token: "str"
    ) -> "list[Any]":
        model_type = self.model_type
        expire_values = _update_values(
            model_type,
            {"status": "expired", "completed_at": now, "heartbeat_at": None, "execution_ref": ownership_token},
            now=now,
        )
        update_result = await self.repository.session.execute(
            update(model_type)
            .where(*update_criteria)
            .values(expire_values)
            .execution_options(synchronize_session=False)
        )
        if getattr(update_result, "rowcount", None) == 0:
            return []
        models = list(
            (
                await self.repository.session.execute(
                    select(model_type)
                    .where(
                        model_type.id.in_(task_ids),
                        model_type.status == "expired",
                        model_type.execution_ref == ownership_token,
                    )
                    .execution_options(populate_existing=True)
                )
            )
            .scalars()
            .all()
        )
        if models:
            await self.repository.session.execute(
                update(model_type)
                .where(model_type.id.in_([model.id for model in models]), model_type.execution_ref == ownership_token)
                .values(execution_ref=None)
                .execution_options(synchronize_session=False)
            )
        return models

    async def _swap_execution_ref(
        self,
        task_id: "UUID",
        *,
        expected_retry_count: "int",
        expected_execution_ref: "str",
        new_execution_ref: "str | None",
    ) -> "QueuedTaskRecord | None":
        model_type = self.model_type
        return await self._update_and_fetch(
            task_id,
            criteria=(
                model_type.id == task_id,
                model_type.status.in_(_DUE_STATUSES),
                model_type.retry_count == expected_retry_count,
                model_type.execution_ref == expected_execution_ref,
            ),
            values={"execution_ref": new_execution_ref},
            synchronize_session=False,
        )

    async def _update_and_fetch(
        self,
        task_id: "UUID",
        *,
        criteria: "Sequence[Any]",
        values: "dict[str, Any]",
        now: "datetime | None" = None,
        synchronize_session: "bool | None" = None,
        expire_all: "bool" = False,
    ) -> "QueuedTaskRecord | None":
        statement = update(self.model_type).where(*criteria).values(_update_values(self.model_type, values, now=now))
        if synchronize_session is not None:
            statement = statement.execution_options(synchronize_session=synchronize_session)
        update_result = await self.repository.session.execute(statement)
        if int(update_result.rowcount or 0) != 1:
            return None
        if expire_all:
            self.repository.session.expire_all()
        model = await self._select_task(task_id)
        return self.record_from_model(model) if model is not None else None

    async def _select_task(self, task_id: "UUID") -> "Any | None":
        return await self.repository.get_one_or_none(id=task_id)

    async def _select_task_by_key(self, key: "str", *, with_for_update: "bool" = False) -> "Any | None":
        if not with_for_update:
            return await self.repository.get_one_or_none(task_key=key)
        statement = select(self.model_type).where(self.model_type.task_key == key).with_for_update()
        return (await self.repository.session.execute(statement)).scalar_one_or_none()

    async def _insert_task_record(
        self, record: "QueuedTaskRecord", *, key: "str | None"
    ) -> "tuple[QueuedTaskRecord, bool]":
        model = self.model_from_record(record)
        dialect_name = self._dialect_name()
        if key is not None and dialect_name is not None and _supports_native_keyed_enqueue(dialect_name):
            values = _model_insert_values(model, self.model_type)
            statement, params = _build_keyed_enqueue_upsert(
                self.model_type.__table__,
                values,
                dialect_name=dialect_name,
                key_column=_mapped_column(self.model_type, "task_key").name,
            )
            for _attempt in range(_KEYED_ENQUEUE_MAX_ATTEMPTS):
                if params:
                    await self.repository.session.execute(statement, params)
                else:
                    await self.repository.session.execute(statement)
                inserted = await self._select_task(record.id)
                if inserted is not None:
                    return self.record_from_model(inserted), True
                existing = await self._select_task_by_key(key, with_for_update=dialect_name in {"mysql", "mariadb"})
                if existing is not None:
                    existing_record = self.record_from_model(existing)
                    if not existing_record.is_terminal:
                        return existing_record, False
                    existing.task_key = None
                    await self.repository.session.flush()
            msg = f"Keyed task enqueue for {key!r} did not persist or resolve an existing record."
            raise RuntimeError(msg)

        await self.repository.add(model, auto_commit=False, auto_refresh=False)
        return record, True

    def _dialect_name(self) -> "str | None":
        bind = self.repository.session.get_bind()
        return bind.dialect.name if bind is not None else None

    def _pending_statement(self, *, queue: "str | None", execution_backend: "str | None") -> "Any":
        return _build_claim_candidate_statement(
            self.model_type,
            queue=queue,
            execution_backend=execution_backend,
            now=_utc_now(),
            limit=None,
            skip_locked=False,
        )


def _supports_skip_locked_claim(dialect_name: "str | None") -> "bool":
    return dialect_name in _SKIP_LOCKED_CLAIM_DIALECTS


def _supports_native_keyed_enqueue(dialect_name: "str | None") -> "bool":
    return dialect_name in _NATIVE_KEYED_ENQUEUE_DIALECTS


def _supports_batch_claim(dialect_name: "str | None") -> "bool":
    return dialect_name == "postgresql"


def _build_claim_candidate_statement(
    model_type: "type[Any]",
    *,
    queue: "str | None",
    execution_backend: "str | None",
    now: "datetime",
    limit: "int | None",
    skip_locked: "bool",
) -> "Any":
    criteria = [
        model_type.status.in_(_DUE_STATUSES),
        or_(model_type.scheduled_at.is_(None), model_type.scheduled_at <= now),
        or_(model_type.expires_at.is_(None), model_type.expires_at > now),
        or_(
            model_type.execution_ref.is_(None), model_type.execution_ref.not_like(_RESERVATION_LIKE_PATTERN, escape="!")
        ),
    ]
    if queue is not None:
        criteria.append(model_type.queue == queue)
    if execution_backend is not None:
        criteria.append(model_type.execution_backend == execution_backend)
    statement = (
        select(model_type)
        .where(and_(*criteria))
        .order_by(desc(model_type.priority), model_type.queued_at, model_type.created_at, model_type.id)
    )
    if limit is not None:
        statement = statement.limit(limit)
    if skip_locked:
        statement = statement.with_for_update(skip_locked=True)
    return statement


def _build_claim_lock_statement(model_type: "type[Any]", task_id: "UUID") -> "Any":
    return (
        select(model_type)
        .where(model_type.id == task_id, model_type.status.in_(_DUE_STATUSES))
        .with_for_update(skip_locked=True)
    )


def _build_keyed_enqueue_upsert(
    table: "Any", values: "dict[str, Any]", *, dialect_name: "str", key_column: "str | None" = None
) -> "tuple[Any, dict[str, Any]]":
    key_column = key_column or ("task_key" if "task_key" in table.c else "key")
    if dialect_name == "oracle":
        return OnConflictUpsert.create_merge_upsert(
            table=table,
            values=values,
            conflict_columns=[key_column],
            update_columns=[],
            dialect_name=dialect_name,
            validate_identifiers=True,
        )
    update_columns = [key_column]
    return (
        OnConflictUpsert.create_upsert(
            table=table,
            values=values,
            conflict_columns=[key_column],
            update_columns=update_columns,
            dialect_name=dialect_name,
            validate_identifiers=True,
        ),
        {},
    )


def _mapped_column(model_type: "type[Any]", attribute_name: "str") -> "Any":
    return sqlalchemy_inspect(model_type).column_attrs[attribute_name].columns[0]


def _update_values(
    model_type: "type[Any]", values: "dict[str, Any]", *, now: "datetime | None" = None
) -> "dict[str, Any]":
    if hasattr(model_type, "updated_at") and "updated_at" not in values:
        values = {**values, "updated_at": now or _utc_now()}
    return values


def _model_insert_values(model: "Any", model_type: "type[Any]") -> "dict[str, Any]":
    values: "dict[str, Any]" = {}
    mapper = sqlalchemy_inspect(model_type)
    table = model_type.__table__
    for column in table.columns:
        try:
            attribute_name = mapper.get_property_by_column(column).key
        except UnmappedColumnError:
            attribute_name = column.key or column.name
        if not hasattr(model, attribute_name):
            continue
        value = getattr(model, attribute_name)
        if value is None and attribute_name == "updated_at":
            value = _utc_now()
        if value is None and (column.default is not None or column.server_default is not None):
            continue
        values[column.name] = value
    return values


def _utc_now() -> "datetime":
    return datetime.now(UTC)


def _serialize_json(value: "Any") -> "Any":
    if value is None:
        return value
    value_type = type(value)
    if value_type is float:
        return value if math.isfinite(value) else _decode_json(_encode_json(value))
    if value_type in _JSON_SCALAR_TYPES:
        return value
    if value_type is list and not value:
        return []
    if value_type is dict and not value:
        return {}
    return _decode_json(_encode_json(value))


def _deserialize_json(value: "Any") -> "Any":
    if value is None:
        return None
    if isinstance(value, bytes | bytearray | memoryview):
        return _decode_json(bytes(value))
    return value


def _coerce_datetime(value: "Any") -> "datetime | None":
    if value is None:
        return None
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return _ensure_utc_datetime(parsed)


def _coerce_status(value: "Any") -> "TaskStatus":
    return coerce_task_status(value, source="Advanced Alchemy queue backend")
