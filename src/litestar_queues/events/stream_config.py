"""Configuration for plugin-owned queue event streaming endpoints."""

import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Literal, cast

from litestar_queues.events.models import QueueEventScope
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from litestar.connection import ASGIConnection
    from litestar.handlers.base import BaseRouteHandler
    from litestar.types import SyncOrAsyncUnion

    Guard = Callable[["ASGIConnection", "BaseRouteHandler"], "SyncOrAsyncUnion[None]"]
    ChannelAuthorizer = Callable[["ASGIConnection", QueueEventScope, str | None], bool | Awaitable[bool]]
else:
    Guard = Callable[[Any, Any], Any]
    ChannelAuthorizer = Callable[[Any, QueueEventScope, str | None], bool | Awaitable[bool]]

__all__ = ("ChannelAuthorizer", "EventStreamConfig", "EventStreamTransport", "Guard", "UnauthenticatedAccess")

EventStreamTransport = Literal["sse", "websocket"]
UnauthenticatedAccess = Literal["warn", "allow", "error"]

_DEFAULT_STREAM_SCOPES: "tuple[QueueEventScope, ...]" = ("task", "queue", "worker", "global", "custom")
_DEFAULT_STREAM_PATH = cast("str", object())
_VALID_UNAUTHENTICATED_ACCESS = frozenset({"warn", "allow", "error"})


@dataclass(slots=True)
class EventStreamConfig:
    """Configuration for plugin-registered SSE and WebSocket queue-event streaming."""

    transports: "set[EventStreamTransport]" = field(default_factory=lambda: {"sse", "websocket"})
    """Enabled browser stream transports."""

    path: "str" = _DEFAULT_STREAM_PATH
    """Leading-slash route path shared by configured stream transports."""

    _path_derived: "bool" = field(init=False, repr=False)

    guards: list[Guard] | None = None
    """Litestar route guards applied to stream endpoints; ``None`` adds none."""

    channel_authorizer: ChannelAuthorizer | None = None
    """Per-subscription authorizer; ``None`` leaves channel selection unrestricted."""

    unauthenticated_access: "UnauthenticatedAccess" = "warn"
    """Policy used when stream endpoints have neither guards nor an authorizer."""

    scopes: set[QueueEventScope] = field(default_factory=lambda: set(_DEFAULT_STREAM_SCOPES))
    """Task-event scopes clients may subscribe to."""

    heartbeat_interval: "float" = 25.0
    """SSE keepalive interval in seconds; zero disables keepalives."""

    replay_limit: "int" = 0
    """Maximum retained Channels messages replayed on subscription; zero disables replay."""

    max_stream_duration: "float | None" = None
    """Maximum connection duration in seconds before cleanly closing the stream; ``None`` disables rollover."""

    retry_ms: "int | None" = None
    """SSE client reconnection delay hint in milliseconds; ``None`` omits the ``retry:`` field."""

    include_in_schema: "bool" = False
    """Whether generated stream routes appear in OpenAPI schema output."""

    opt: dict[str, Any] | None = None
    """Litestar route-handler metadata; ``None`` supplies no metadata."""

    def __post_init__(self) -> "None":
        """Validate stream routing, authorization, and replay bounds."""
        self._path_derived = self.path is _DEFAULT_STREAM_PATH
        if self._path_derived:
            self.path = "/queues/events"
        if not self.transports or not self.transports <= {"sse", "websocket"}:
            msg = "EventStreamConfig.transports must contain sse and/or websocket."
            raise QueueConfigurationError(msg)
        if not self.path.startswith("/"):
            msg = "EventStreamConfig.path must start with '/'."
            raise QueueConfigurationError(msg)
        if not self.scopes or not self.scopes <= set(_DEFAULT_STREAM_SCOPES):
            msg = "EventStreamConfig.scopes must contain supported queue event scopes."
            raise QueueConfigurationError(msg)
        if self.unauthenticated_access not in _VALID_UNAUTHENTICATED_ACCESS:
            msg = "EventStreamConfig.unauthenticated_access must be one of 'warn', 'allow', or 'error'."
            raise QueueConfigurationError(msg)
        if (
            isinstance(self.heartbeat_interval, bool)
            or not isinstance(self.heartbeat_interval, (int, float))
            or not math.isfinite(self.heartbeat_interval)
            or self.heartbeat_interval < 0
        ):
            msg = "EventStreamConfig.heartbeat_interval must be a finite number greater than or equal to 0."
            raise QueueConfigurationError(msg)
        if isinstance(self.replay_limit, bool) or not isinstance(self.replay_limit, int) or self.replay_limit < 0:
            msg = "EventStreamConfig.replay_limit must be an integer greater than or equal to 0."
            raise QueueConfigurationError(msg)
        if self.max_stream_duration is not None and (
            isinstance(self.max_stream_duration, bool)
            or not isinstance(self.max_stream_duration, (int, float))
            or not math.isfinite(self.max_stream_duration)
            or self.max_stream_duration <= 0
        ):
            msg = "EventStreamConfig.max_stream_duration must be a finite number greater than 0."
            raise QueueConfigurationError(msg)
        if self.retry_ms is not None and (
            isinstance(self.retry_ms, bool) or not isinstance(self.retry_ms, int) or self.retry_ms <= 0
        ):
            msg = "EventStreamConfig.retry_ms must be a positive integer."
            raise QueueConfigurationError(msg)

    def resolve(self, namespace: "QueueNamespace | None" = None) -> "EventStreamConfig":
        """Resolve the namespace-owned default path without mutating this reusable config."""
        if not self._path_derived:
            return self
        names = namespace or QueueNamespace()
        if names.is_default:
            return self
        return replace(self, path=f"/{names.resource()}/events")
