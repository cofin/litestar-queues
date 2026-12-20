"""Public typing helpers for optional observability support.

The supported import location for `litestar_queues._typing`. Each package
publishes its own facade over its own private module -- this one does not
re-export a nested package's types, so event backend protocols live in
`litestar_queues.events.typing` and adapter protocols beside their
adapter.
"""

from typing import TYPE_CHECKING, Any

from litestar_queues import _typing
from litestar_queues._correlation import SQLSPEC_INSTALLED, sqlspec_correlation_context
from litestar_queues._typing import (
    _OTEL_EXPORTS,
    _PROMETHEUS_EXPORTS,
    ASYNCAPI_INSTALLED,
    PROMETHEUS_INSTALLED,
    asyncapi_message,
)
from litestar_queues.config import StaleRequeuePriority
from litestar_queues.task import TaskUniqueBy, TaskUniqueUntil

if TYPE_CHECKING:
    from litestar_queues._typing import (
        OPENTELEMETRY_INSTALLED,
        OtelMeter,
        OtelSpan,
        OtelSpanKind,
        OtelStatus,
        OtelStatusCode,
        OtelTracer,
        PrometheusCounter,
        PrometheusGauge,
        PrometheusHistogram,
        otel_context,
        otel_metrics,
        otel_propagate,
        otel_trace,
        prometheus_default_registry,
    )

__all__ = (
    "ASYNCAPI_INSTALLED",
    "OPENTELEMETRY_INSTALLED",
    "PROMETHEUS_INSTALLED",
    "SQLSPEC_INSTALLED",
    "OtelMeter",
    "OtelSpan",
    "OtelSpanKind",
    "OtelStatus",
    "OtelStatusCode",
    "OtelTracer",
    "PrometheusCounter",
    "PrometheusGauge",
    "PrometheusHistogram",
    "StaleRequeuePriority",
    "TaskUniqueBy",
    "TaskUniqueUntil",
    "asyncapi_message",
    "otel_context",
    "otel_metrics",
    "otel_propagate",
    "otel_trace",
    "prometheus_default_registry",
    "sqlspec_correlation_context",
)

_LAZY_TYPING_EXPORTS = _OTEL_EXPORTS | _PROMETHEUS_EXPORTS | {"OPENTELEMETRY_INSTALLED"}


def __getattr__(name: "str") -> "Any":
    if name in _LAZY_TYPING_EXPORTS:
        value = getattr(_typing, name)
        globals()[name] = value
        return value
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> "list[str]":
    """Include lazily resolved exports in ``dir()``."""
    return sorted({*globals(), *__all__})
