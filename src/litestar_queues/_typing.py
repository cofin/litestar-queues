"""Private optional dependency typing shims.

Application and public helper code should import these names from
``litestar_queues.typing`` instead of this private module.
"""

import sys
from importlib import import_module
from importlib.machinery import PathFinder
from importlib.util import find_spec
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, TypeVar, cast

if TYPE_CHECKING:
    from collections.abc import Callable

    OPENTELEMETRY_INSTALLED: bool
    OtelMeter: Any
    OtelSpan: Any
    OtelSpanKind: Any
    OtelStatus: Any
    OtelStatusCode: Any
    OtelTracer: Any
    PrometheusCounter: Any
    PrometheusGauge: Any
    PrometheusHistogram: Any
    otel_context: Any
    otel_metrics: Any
    otel_propagate: Any
    otel_trace: Any

    def prometheus_default_registry() -> Any: ...


__all__ = (
    "ASYNCAPI_INSTALLED",
    "OPENTELEMETRY_INSTALLED",
    "PROMETHEUS_INSTALLED",
    "OtelMeter",
    "OtelSpan",
    "OtelSpanKind",
    "OtelStatus",
    "OtelStatusCode",
    "OtelTracer",
    "PrometheusCounter",
    "PrometheusGauge",
    "PrometheusHistogram",
    "asyncapi_message",
    "otel_context",
    "otel_metrics",
    "otel_propagate",
    "otel_trace",
    "prometheus_default_registry",
)

ASYNCAPI_INSTALLED = find_spec("litestar_asyncapi") is not None
PROMETHEUS_INSTALLED = find_spec("prometheus_client") is not None

_AsyncAPITargetT = TypeVar("_AsyncAPITargetT")
_OTEL_EXPORTS = frozenset({
    "OtelMeter",
    "OtelSpan",
    "OtelSpanKind",
    "OtelStatus",
    "OtelStatusCode",
    "OtelTracer",
    "otel_context",
    "otel_metrics",
    "otel_propagate",
    "otel_trace",
})
_PROMETHEUS_EXPORTS = frozenset({
    "PrometheusCounter",
    "PrometheusGauge",
    "PrometheusHistogram",
    "prometheus_default_registry",
})


def _identity_decorator(obj: "_AsyncAPITargetT") -> "_AsyncAPITargetT":
    return obj


def asyncapi_message(*args: "Any", **kwargs: "Any") -> "Callable[[_AsyncAPITargetT], _AsyncAPITargetT]":
    """Attach optional ``litestar-asyncapi`` message metadata to a route handler.

    Returns a no-op identity decorator when ``litestar_asyncapi`` is not
    installed, and delegates lazily to ``litestar_asyncapi.asyncapi_message``
    when available.
    """
    try:
        module = import_module("litestar_asyncapi")
    except ImportError:
        return _identity_decorator
    decorator_factory = getattr(module, "asyncapi_message", None)
    if not callable(decorator_factory):
        return _identity_decorator
    return cast("Callable[[_AsyncAPITargetT], _AsyncAPITargetT]", decorator_factory(*args, **kwargs))


def _noop(self: "object", *_args: "Any", **_kwargs: "Any") -> "None":
    return None


class _FallbackSpan:
    """Fallback OpenTelemetry span shim."""

    __slots__ = ()

    set_attribute = _noop
    set_attributes = _noop
    record_exception = _noop
    set_status = _noop
    end = _noop

    def is_recording(self) -> "bool":
        return False

    def __enter__(self) -> "Self":
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        return None


class _OtelMetric:
    __slots__ = ()

    add = _noop
    record = _noop


class _FallbackTracer:
    """Fallback OpenTelemetry tracer shim."""

    __slots__ = ()

    def start_span(self, *_args: "Any", **_kwargs: "Any") -> "_FallbackSpan":
        return _FallbackSpan()


class _FallbackMeter:
    """Fallback OpenTelemetry meter shim."""

    __slots__ = ()

    def _metric(self, *_args: "Any", **_kwargs: "Any") -> "_OtelMetric":
        return _OtelMetric()

    create_counter = _metric
    create_up_down_counter = _metric
    create_histogram = _metric


class _FallbackSpanKind:
    """Fallback OpenTelemetry SpanKind shim."""

    __slots__ = ()

    INTERNAL = "internal"
    SERVER = "server"
    CLIENT = "client"
    PRODUCER = "producer"
    CONSUMER = "consumer"


class _FallbackStatusCode:
    """Fallback OpenTelemetry StatusCode shim."""

    __slots__ = ()

    UNSET = "unset"
    OK = "ok"
    ERROR = "error"


class _FallbackStatus:
    """Fallback OpenTelemetry Status shim."""

    __slots__ = ("description", "status_code")

    def __init__(self, status_code: "Any" = None, description: "str | None" = None) -> "None":
        self.status_code = status_code
        self.description = description


class _TraceModule:
    __slots__ = ()

    set_span_in_context = _noop

    def get_tracer(self, *_args: "Any", **_kwargs: "Any") -> "_FallbackTracer":
        return _FallbackTracer()


class _ContextModule:
    __slots__ = ()

    attach = _noop
    detach = _noop


class _MetricsModule:
    __slots__ = ()

    def get_meter(self, *_args: "Any", **_kwargs: "Any") -> "_FallbackMeter":
        return _FallbackMeter()


class _PropagateModule:
    __slots__ = ()

    inject = _noop
    extract = _noop


class _PrometheusMetric:
    __slots__ = ()

    def __init__(self, *_args: "Any", **_kwargs: "Any") -> "None":
        return None

    def labels(self, *_labelvalues: "str", **_labelkwargs: "str") -> "_PrometheusMetric":
        return self

    inc = _noop
    dec = _noop
    set = _noop
    observe = _noop


class _FallbackCounter(_PrometheusMetric):
    """Fallback Prometheus counter shim."""

    __slots__ = ()


class _FallbackGauge(_PrometheusMetric):
    """Fallback Prometheus gauge shim."""

    __slots__ = ()


class _FallbackHistogram(_PrometheusMetric):
    """Fallback Prometheus histogram shim."""

    __slots__ = ()


def _is_opentelemetry_installed() -> "bool":
    if "opentelemetry.trace" in sys.modules:
        return sys.modules["opentelemetry.trace"] is not None
    try:
        parent_spec = find_spec("opentelemetry")
    except (ModuleNotFoundError, ValueError):
        return False
    if parent_spec is None or not parent_spec.submodule_search_locations:
        return False
    return PathFinder.find_spec("trace", list(parent_spec.submodule_search_locations)) is not None


def _load_otel_exports() -> "dict[str, Any]":
    try:
        context_module = import_module("opentelemetry.context")
        metrics_module = import_module("opentelemetry.metrics")
        propagate_module = import_module("opentelemetry.propagate")
        trace_module = import_module("opentelemetry.trace")
    except ImportError:
        return {
            "OtelMeter": _FallbackMeter,
            "OtelSpan": _FallbackSpan,
            "OtelSpanKind": _FallbackSpanKind,
            "OtelStatus": _FallbackStatus,
            "OtelStatusCode": _FallbackStatusCode,
            "OtelTracer": _FallbackTracer,
            "otel_context": _ContextModule(),
            "otel_metrics": _MetricsModule(),
            "otel_propagate": _PropagateModule(),
            "otel_trace": _TraceModule(),
        }
    return {
        "OtelMeter": metrics_module.Meter,
        "OtelSpan": trace_module.Span,
        "OtelSpanKind": trace_module.SpanKind,
        "OtelStatus": trace_module.Status,
        "OtelStatusCode": trace_module.StatusCode,
        "OtelTracer": trace_module.Tracer,
        "otel_context": context_module,
        "otel_metrics": metrics_module,
        "otel_propagate": propagate_module,
        "otel_trace": trace_module,
    }


def _fallback_prometheus_default_registry() -> "Any":
    """Return the default Prometheus registry.

    Returns:
        ``None`` when ``prometheus_client`` is not installed.
    """
    return None


def _load_prometheus_exports() -> "dict[str, Any]":
    try:
        prometheus_module = import_module("prometheus_client")
    except ImportError:
        return {
            "PrometheusCounter": _FallbackCounter,
            "PrometheusGauge": _FallbackGauge,
            "PrometheusHistogram": _FallbackHistogram,
            "prometheus_default_registry": _fallback_prometheus_default_registry,
        }

    def prometheus_default_registry() -> "Any":
        """Return the default Prometheus registry."""
        return prometheus_module.REGISTRY

    return {
        "PrometheusCounter": prometheus_module.Counter,
        "PrometheusGauge": prometheus_module.Gauge,
        "PrometheusHistogram": prometheus_module.Histogram,
        "prometheus_default_registry": prometheus_default_registry,
    }


def __getattr__(name: "str") -> "Any":
    if name == "OPENTELEMETRY_INSTALLED":
        value = _is_opentelemetry_installed()
        globals()[name] = value
        return value
    if name in _OTEL_EXPORTS:
        exports = _load_otel_exports()
        globals().update(exports)
        return exports[name]
    if name in _PROMETHEUS_EXPORTS:
        exports = _load_prometheus_exports()
        globals().update(exports)
        return exports[name]
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> "list[str]":
    """Include lazily resolved exports in ``dir()``."""
    return sorted({*globals(), *__all__})
