"""Compatibility helpers for Litestar 2, Litestar 3, and private Litestar seams.

All version feature checks and private-attribute fallbacks live in this single
module. Public Litestar import paths and attributes are tried first; private
fallbacks remain isolated here until upstream public exports ship.
"""

from typing import TYPE_CHECKING, Any, cast

from litestar_queues.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from litestar.config.app import AppConfig
    from litestar.datastructures import State

__all__ = (
    "channels_plugin_allows_arbitrary",
    "channels_plugin_is_started",
    "get_channels_history_source",
    "get_channels_plugin_backend",
    "get_litestar_di_symbols",
    "get_litestar_state_type",
    "load_litestar_cli_helpers",
    "resolve_app_dependency_scope",
    "unwrap_channels_backend",
)

_UNKNOWN = object()


def get_litestar_di_symbols() -> "tuple[Any, Any, Any, Any, Any]":
    """Return ``(Provider, Provide, Dependency, NamedDependency, TypeDependency)`` from ``litestar.di``.

    Returns:
        A 5-tuple of Litestar DI symbols, with ``None`` for symbols unavailable
        in the installed Litestar version.
    """
    import litestar.di as litestar_di

    return (
        getattr(litestar_di, "Provider", None),
        getattr(litestar_di, "Provide", None),
        getattr(litestar_di, "Dependency", None),
        getattr(litestar_di, "NamedDependency", None),
        getattr(litestar_di, "TypeDependency", None),
    )


def get_litestar_state_type() -> "type[State]":
    """Lazily import and return ``litestar.datastructures.State``.

    Keeping this import lazy avoids pulling ``litestar`` and optional
    integrations during bare package imports.

    Returns:
        The Litestar ``State`` class.
    """
    from litestar.datastructures import State

    return State


def resolve_app_dependency_scope(app_config: "AppConfig") -> "str":
    """Return the outermost app-lifetime DI scope name for ``app_config``.

    Returns:
        ``app_config.dependency_scopes[0]`` when configured and non-empty,
        otherwise ``"app"``.
    """
    configured_scopes = getattr(app_config, "dependency_scopes", None)
    if configured_scopes:
        return str(configured_scopes[0])
    return "app"


def load_litestar_cli_helpers() -> "tuple[Any, Any]":
    """Load ``LitestarEnv`` and ``LitestarCLIException`` from Litestar.

    Probes public ``litestar.cli`` exports first (planned upstream) and falls
    back to ``litestar.cli._utils`` on older Litestar releases.

    Returns:
        A tuple ``(LitestarEnv, LitestarCLIException)``.

    Raises:
        MissingDependencyError: If ``click`` is not installed.
    """
    try:
        import litestar.cli as litestar_cli
    except ImportError as exc:
        if exc.name == "click":
            package = "click"
            extra = "cli"
            raise MissingDependencyError(package, extra) from exc
        raise

    litestar_env = getattr(litestar_cli, "LitestarEnv", None)
    litestar_cli_exc = getattr(litestar_cli, "LitestarCLIException", None)
    if litestar_env is not None and litestar_cli_exc is not None:
        return litestar_env, litestar_cli_exc

    from litestar.cli._utils import LitestarCLIException, LitestarEnv

    return LitestarEnv, LitestarCLIException


def get_channels_plugin_backend(plugin: "object") -> "Any | None":
    """Return the underlying backend held by a ``ChannelsPlugin`` instance.

    Probes public ``backend`` first before falling back to ``_backend``.

    Returns:
        The wrapped backend object, or ``None`` when none is attached.
    """
    backend = getattr(plugin, "backend", None)
    if backend is not None:
        return backend
    return getattr(plugin, "_backend", None)


def unwrap_channels_backend(channels: "object | None") -> "Any | None":
    """Return the underlying backend for a ``ChannelsPlugin`` or pass through a backend.

    Returns:
        The inner backend when ``channels`` wraps one, otherwise ``channels``
        itself (or ``None``).
    """
    if channels is None:
        return None
    inner = get_channels_plugin_backend(channels)
    return channels if inner is None else inner


def channels_plugin_is_started(plugin: "object") -> "bool":
    """Return whether a ``ChannelsPlugin`` has already entered its lifespan.

    Probes public ``is_running`` first before falling back to ``_pub_queue``.

    Returns:
        ``True`` when the plugin is running or does not expose lifespan state,
        ``False`` when it is known to be unstarted.
    """
    is_running = getattr(plugin, "is_running", _UNKNOWN)
    if is_running is not _UNKNOWN:
        return bool(is_running() if callable(is_running) else is_running)
    return getattr(plugin, "_pub_queue", _UNKNOWN) is not None


def channels_plugin_allows_arbitrary(plugin: "object") -> "bool":
    """Return whether ``ChannelsPlugin`` permits dynamic arbitrary channel names.

    Probes public ``arbitrary_channels_allowed`` before ``_arbitrary_channels_allowed``.

    Returns:
        ``True`` when arbitrary channels are allowed.
    """
    allowed = getattr(plugin, "arbitrary_channels_allowed", _UNKNOWN)
    if allowed is not _UNKNOWN:
        return bool(allowed)
    return bool(getattr(plugin, "_arbitrary_channels_allowed", False))


def get_channels_history_source(backend: "object") -> "Any | None":
    """Return the object exposing ``get_history`` for a channels plugin or backend.

    Returns:
        An object with a callable ``get_history`` method, or ``None``.
    """
    if callable(getattr(backend, "get_history", None)):
        return backend
    inner = get_channels_plugin_backend(backend)
    if inner is not None and callable(getattr(inner, "get_history", None)):
        return cast("Any", inner)
    return None
