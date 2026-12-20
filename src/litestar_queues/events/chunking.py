"""Live queue-event transport sizing helpers."""

from collections.abc import Callable, Sequence
from typing import Any, cast

import msgspec

from litestar_queues.events.models import QueueEvent

__all__ = ("QueueEventSizeEstimator", "estimate_event_payload_bytes", "split_event_batch_by_size")

QueueEventSizeEstimator = Callable[["QueueEvent"], int]


def estimate_event_payload_bytes(event: "QueueEvent") -> int:
    """Return the direct JSON payload size for one queue event."""
    return len(event.to_json())


def split_event_batch_by_size(
    event: "QueueEvent", *, max_bytes: int, size_estimator: QueueEventSizeEstimator = estimate_event_payload_bytes
) -> "tuple[QueueEvent, ...]":
    """Split package-owned batch events into complete QueueEvent payloads.

    Returns:
        The original event when no split is needed, otherwise complete event
        payloads that each fit inside the configured limit.
    """
    if max_bytes < 1:
        msg = "max_bytes must be greater than zero."
        raise ValueError(msg)

    payload = event.payload
    raw_items = payload.get("items")
    if (
        payload.get("batch") is not True
        or not isinstance(raw_items, list)
        or not all(isinstance(item, dict) for item in raw_items)
    ):
        return (event,)
    items = cast("list[dict[str, Any]]", raw_items)
    if not items or size_estimator(event) <= max_bytes:
        return (event,)

    base_data = cast("dict[str, Any]", msgspec.to_builtins(event))
    base_payload = dict(cast("dict[str, Any]", base_data.get("payload") or {}))
    if size_estimator is estimate_event_payload_bytes:
        return _split_event_batch_by_encoded_size(base_data, base_payload, items, max_bytes=max_bytes)

    chunks: list[QueueEvent] = []
    current: list[dict[str, Any]] = []
    for item in items:
        candidate = [*current, item]
        if size_estimator(_build_batch_chunk(base_data, base_payload, candidate)) <= max_bytes:
            current = candidate
            continue
        if current:
            chunks.append(_build_batch_chunk(base_data, base_payload, current))
            current = []
        single = _build_batch_chunk(base_data, base_payload, [item])
        if size_estimator(single) > max_bytes:
            msg = "A single queue event batch item exceeds the transport payload limit."
            raise ValueError(msg)
        current = [item]

    if current:
        chunks.append(_build_batch_chunk(base_data, base_payload, current))
    return tuple(chunks) or (event,)


def _split_event_batch_by_encoded_size(
    base_data: "dict[str, Any]", base_payload: "dict[str, Any]", items: "Sequence[dict[str, Any]]", *, max_bytes: int
) -> "tuple[QueueEvent, ...]":
    empty_payload = dict(base_payload)
    empty_payload["items"] = []
    empty_payload["count"] = 0
    empty_event = dict(base_data)
    empty_event["payload"] = empty_payload
    base_bytes = len(msgspec.json.encode(empty_event))

    chunks: list[QueueEvent] = []
    current: list[dict[str, Any]] = []
    current_items_bytes = 0
    for item in items:
        item_bytes = len(msgspec.json.encode(item))
        next_count = len(current) + 1
        next_items_bytes = current_items_bytes + item_bytes
        candidate_bytes = base_bytes + (len(str(next_count)) - 1) + next_items_bytes + (next_count - 1)
        if candidate_bytes <= max_bytes:
            current.append(item)
            current_items_bytes = next_items_bytes
            continue
        if current:
            chunks.append(_build_batch_chunk(base_data, base_payload, current))
            current = []
            current_items_bytes = 0
        if base_bytes + item_bytes > max_bytes:
            msg = "A single queue event batch item exceeds the transport payload limit."
            raise ValueError(msg)
        current = [item]
        current_items_bytes = item_bytes

    if current:
        chunks.append(_build_batch_chunk(base_data, base_payload, current))
    return tuple(chunks)


def _build_batch_chunk(
    base_data: "dict[str, Any]", base_payload: "dict[str, Any]", items: "Sequence[dict[str, Any]]"
) -> "QueueEvent":
    data = dict(base_data)
    payload = dict(base_payload)
    payload["items"] = list(items)
    payload["count"] = len(items)
    data["payload"] = payload
    return QueueEvent.from_dict(data)
