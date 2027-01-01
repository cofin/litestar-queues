"""Explicit SQLSpec event-channel sink for queue event delivery."""

import asyncio
import inspect
from typing import TYPE_CHECKING, Any, cast

from litestar_queues.events.chunking import estimate_event_payload_bytes, split_event_batch_by_size
from litestar_queues.events.sinks import _select_lifecycle_error
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from litestar_queues.events.chunking import QueueEventSizeEstimator
    from litestar_queues.events.models import QueueEvent

__all__ = ("SQLSpecQueueEventSink",)

_EVENT_EXTENSION_NAME = "events"


class SQLSpecQueueEventSink:
    """Publish queue events through a SQLSpec sync or async event channel."""

    __slots__ = (
        "_channel",
        "_max_payload_bytes",
        "_owns_channel",
        "_owns_sqlspec",
        "_payload_size_estimator",
        "_settings",
        "_sqlspec",
        "_sqlspec_config",
    )

    def __init__(
        self,
        channel: "object | None" = None,
        *,
        sqlspec: "object | None" = None,
        sqlspec_config: "object | None" = None,
        settings: "dict[str, Any] | None" = None,
        max_payload_bytes: "int | None" = None,
        payload_size_estimator: "QueueEventSizeEstimator | None" = None,
    ) -> "None":
        self._channel: "Any | None" = channel
        self._owns_channel = channel is None
        self._sqlspec: "Any | None" = sqlspec
        self._owns_sqlspec = sqlspec is None
        self._sqlspec_config = sqlspec_config
        self._settings = dict(settings or {})
        self._max_payload_bytes = max_payload_bytes
        self._payload_size_estimator = payload_size_estimator

    async def open(self) -> "None":
        """Lifecycle hook kept for external producer symmetry."""

    async def close(self) -> "None":
        """Close only SQLSpec resources owned by this sink."""
        errors: "list[BaseException]" = []
        if self._owns_channel and self._channel is not None:
            channel = self._channel
            self._channel = None
            try:
                await _invoke_channel_method(channel, "shutdown")
            except BaseException as exc:  # noqa: BLE001 - re-raised via _select_lifecycle_error after pool close.
                errors.append(exc)
        if self._owns_sqlspec and self._sqlspec is not None:
            manager = self._sqlspec
            self._sqlspec = None
            try:
                result = manager.close_all_pools()
                if inspect.isawaitable(result):
                    await result
            except BaseException as exc:  # noqa: BLE001 - re-raised via _select_lifecycle_error after cleanup.
                errors.append(exc)
        error = _select_lifecycle_error(errors)
        if error is not None:
            raise error

    async def publish(self, event: "QueueEvent", *, channels: "Sequence[str]") -> "None":
        """Publish one event to each requested SQLSpec channel."""
        for event_chunk in self._event_chunks(event):
            for channel in channels:
                await self._publish_one(event_chunk, channel=channel)

    async def publish_many(self, batch: "Sequence[tuple[QueueEvent, Sequence[str]]]") -> "None":
        """Publish an ordered producer batch through one SQLSpec operation."""
        events: "list[tuple[str, dict[str, Any], dict[str, object]]]" = []
        for event, channels in batch:
            for event_chunk in self._event_chunks(event):
                payload = event_chunk.to_dict()
                metadata = _metadata_for(event_chunk)
                events.extend((channel, payload, metadata) for channel in channels)
        if events:
            await _invoke_channel_method(self._get_event_channel(), "publish_many", events)

    def _event_chunks(self, event: "QueueEvent") -> "Sequence[QueueEvent]":
        if self._max_payload_bytes is None:
            return (event,)
        estimator = self._payload_size_estimator or estimate_event_payload_bytes
        return split_event_batch_by_size(event, max_bytes=self._max_payload_bytes, size_estimator=estimator)

    async def _publish_one(self, event: "QueueEvent", *, channel: "str") -> "None":
        event_channel = self._get_event_channel()
        await _invoke_channel_method(event_channel, "publish", channel, event.to_dict(), _metadata_for(event))

    def _get_event_channel(self) -> "Any":
        if self._channel is None:
            sqlspec_config = self._get_sqlspec_config()
            self._apply_event_settings(sqlspec_config)
            self._channel = self._get_or_create_sqlspec().event_channel(sqlspec_config)
            self._owns_channel = True
        return self._channel

    def _get_or_create_sqlspec(self) -> "Any":
        if self._sqlspec is None:
            try:
                from sqlspec import SQLSpec
            except ModuleNotFoundError as exc:
                if (exc.name or "").split(".", 1)[0] == "sqlspec":
                    package = "sqlspec"
                    raise MissingDependencyError(package, package) from exc
                raise

            self._sqlspec = SQLSpec()
        return self._sqlspec

    def _get_sqlspec_config(self) -> "Any":
        if self._sqlspec_config is not None:
            return self._sqlspec_config
        registered_configs = tuple(cast("dict[int, Any]", self._get_or_create_sqlspec().configs).values())
        if len(registered_configs) == 1:
            self._sqlspec_config = registered_configs[0]
            return self._sqlspec_config
        if len(registered_configs) > 1:
            msg = (
                "SQLSpec event producer received a SQLSpec manager with multiple configs; "
                "pass sqlspec_config to select the event database."
            )
            raise QueueConfigurationError(msg)
        self._sqlspec_config = _default_event_config()
        return self._sqlspec_config

    def _apply_event_settings(self, sqlspec_config: "Any") -> "None":
        extension_config = dict(getattr(sqlspec_config, "extension_config", None) or {})
        event_settings = dict(extension_config.get(_EVENT_EXTENSION_NAME, {}))
        event_settings.update(self._settings)
        extension_config[_EVENT_EXTENSION_NAME] = event_settings
        sqlspec_config.extension_config = extension_config
        migration_config = dict(getattr(sqlspec_config, "migration_config", None) or {})
        set_migration_config = getattr(sqlspec_config, "set_migration_config", None)
        if set_migration_config is not None:
            set_migration_config(migration_config)
        else:
            sqlspec_config.migration_config = migration_config


def _default_event_config() -> "Any":
    """Build the zero-configuration aiosqlite event config.

    Kept in its own function so the adapter import stays lazy: selecting any other
    SQLSpec adapter must never require the aiosqlite extra.

    Returns:
        A new ``AiosqliteConfig``.
    """
    try:
        from sqlspec.adapters.aiosqlite import AiosqliteConfig
    except ModuleNotFoundError as exc:
        package = exc.name or "aiosqlite"
        raise MissingDependencyError(package) from exc

    return AiosqliteConfig()


def _metadata_for(event: "QueueEvent") -> "dict[str, object]":
    return {"event_type": event.type, "queue_event_id": event.id, "queue_event_scope": event.scope}


async def _invoke_channel_method(channel: "Any", method_name: "str", *args: "Any") -> "Any":
    """Invoke a sync or async SQLSpec channel method without blocking the event loop.

    Returns:
        The event-channel method result.
    """
    method = getattr(channel, method_name)
    if inspect.iscoroutinefunction(method):
        return await method(*args)
    result = await asyncio.to_thread(method, *args)
    if inspect.isawaitable(result):
        return await result
    return result
