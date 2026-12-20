"""Internal helpers for backend-managed queue event history records."""

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import fields
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from litestar_queues.events.history import QueueEventLogRecord, extract_event_extras
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import _ensure_utc_datetime

if TYPE_CHECKING:
    from collections.abc import Sequence

    from litestar_queues.events.history import EventHistoryExtraColumn
    from litestar_queues.events.models import QueueEvent, QueueEventActor, QueueEventEntityRef

__all__ = (
    "event_actor_key",
    "event_entity_key",
    "event_log_record_from_event",
    "event_log_record_sort_key",
    "optional_float",
    "optional_int",
    "optional_str",
    "parse_datetime",
    "require_identical_event",
    "utc_now",
)


def event_log_record_from_event(
    event: "QueueEvent",
    *,
    extra_columns: "Sequence[EventHistoryExtraColumn]" = (),
    created_at: "datetime | None" = None,
) -> "QueueEventLogRecord":
    """Convert a queue event envelope into a backend-neutral history record.

    Returns:
        Backend-neutral event-history record.
    """
    detail = deepcopy(dict(event.payload))
    extra = extract_event_extras(detail, extra_columns)
    return QueueEventLogRecord(
        event_id=event.id,
        event_type=event.type,
        task_id=event.task_id,
        task_name=event.task_name,
        queue=event.queue,
        worker_id=event.worker_id,
        execution_backend=event.execution_backend,
        execution_profile=event.execution_profile,
        actor_type=event.actor.type if event.actor is not None else None,
        actor_id=event.actor.id if event.actor is not None else None,
        stage=optional_str(detail.get("stage")),
        level=event.level,
        message=event.message,
        detail=detail,
        progress_current=optional_float(event.progress_current),
        progress_total=optional_float(event.progress_total),
        progress_percent=optional_float(event.progress_percent),
        duration_ms=optional_float(detail.get("duration_ms")),
        sequence=event.sequence,
        occurred_at=parse_datetime(event.occurred_at),
        created_at=created_at or utc_now(),
        scope=event.scope,
        scope_key=event.scope_key,
        actor=event_actor_key(event.actor),
        entity=event_entity_key(event.entity),
        extra=extra,
    )


def event_log_record_sort_key(record: "QueueEventLogRecord") -> "tuple[datetime, int, str]":
    """Return SQLSpec-compatible ascending event-history sort key."""
    return (record.occurred_at, record.sequence if record.sequence is not None else 0, record.event_id)


def parse_datetime(value: "Any") -> "datetime":
    """Return a timezone-aware UTC datetime."""
    if isinstance(value, datetime):
        parsed = value
    else:
        if isinstance(value, bytes | bytearray):
            value = bytes(value).decode()
        parsed = datetime.fromisoformat(str(value))
    return _ensure_utc_datetime(parsed)


def utc_now() -> "datetime":
    """Return the current UTC timestamp."""
    return datetime.now(UTC)


def optional_str(value: "Any") -> "str | None":
    """Return string values only."""
    return value if isinstance(value, str) else None


def optional_float(value: "Any") -> "float | None":
    """Return numeric values as floats, excluding booleans."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    return None


def optional_int(value: "Any") -> "int | None":
    """Return optional integer values."""
    if value is None:
        return None
    return int(cast("int", value))


def event_entity_key(entity: "QueueEventEntityRef | Mapping[str, str] | None") -> "str | None":
    """Return the canonical indexable key for an entity reference.

    Returns:
        ``"{type}:{id}"``, or ``None`` when no entity is set.
    """
    if entity is None:
        return None
    if isinstance(entity, Mapping):
        return f"{entity['type']}:{entity['id']}"
    return f"{entity.type}:{entity.id}"


def event_actor_key(actor: "QueueEventActor | Mapping[str, str | None] | None") -> "str | None":
    """Return the canonical indexable key for an actor reference.

    Returns:
        ``"{type}:{id}"``, or ``None`` when no actor or missing components are set.
    """
    if actor is None:
        return None
    if isinstance(actor, Mapping):
        actor_type = actor.get("type")
        actor_id = actor.get("id")
    else:
        actor_type = actor.type
        actor_id = actor.id
    if not actor_type or not actor_id:
        return None
    return f"{actor_type}:{actor_id}"


def require_identical_event(
    stored: "QueueEventLogRecord", incoming: "QueueEventLogRecord", *, include_fields: "bool" = False
) -> "None":
    """Raise when a duplicate event-history record differs from the stored record.

    Raises:
        QueueConfigurationError: If any field other than ``created_at`` differs.
    """
    conflicts = [
        field.name
        for field in fields(stored)
        if field.name != "created_at" and getattr(stored, field.name) != getattr(incoming, field.name)
    ]
    if not conflicts:
        return
    suffix = f": {', '.join(conflicts)}" if include_fields else ""
    message = f"Conflicting immutable queue event history record for event ID {incoming.event_id!r}{suffix}."
    raise QueueConfigurationError(message)
