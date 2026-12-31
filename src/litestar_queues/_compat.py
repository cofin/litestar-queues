"""Compatibility helpers for Litestar 2, Litestar 3, and private Litestar seams.

All version feature checks and private-attribute fallbacks live in this single
module. Public Litestar import paths and attributes are tried first; private
fallbacks remain isolated here until upstream public exports ship.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from litestar_queues.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from litestar.config.app import AppConfig

__all__ = (
    "LitestarDISymbols",
    "channels_plugin_allows_arbitrary",
    "channels_plugin_is_started",
    "get_channels_history_source",
    "get_channels_plugin_backend",
    "get_litestar_di_symbols",
    "load_litestar_cli_helpers",
    "resolve_app_dependency_scope",
)

_UNKNOWN = object()


@dataclass(frozen=True, slots=True)
class LitestarDISymbols:
    """Resolved Litestar DI exports available in the installed Litestar version."""

    provider: "Any | None"
    provide: "Any | None"
    dependency: "Any | None"
    named_dependency: "Any | None"
    type_dependency: "Any | None"


def get_litestar_di_symbols() -> "LitestarDISymbols":
    """Return resolved Litestar DI exports from ``litestar.di``.

    Returns:
        A ``LitestarDISymbols`` snapshot with ``None`` for symbols unavailable
        in the installed Litestar version.
    """
    import litestar.di as litestar_di

    return LitestarDISymbols(
        provider=getattr(litestar_di, "Provider", None),
        provide=getattr(litestar_di, "Provide", None),
        dependency=getattr(litestar_di, "Dependency", None),
        named_dependency=getattr(litestar_di, "NamedDependency", None),
        type_dependency=getattr(litestar_di, "TypeDependency", None),
    )


def resolve_app_dependency_scope(app_config: "AppConfig") -> "str":
    """Return the app-lifetime DI scope name for ``app_config``.

    Prefers ``"app"`` whenever it is present in ``app_config.dependency_scopes``
    because Litestar's built-in ``State`` provider is bound to scope ``"app"``
    and providers in an outer scope cannot depend on ``State``. Falls back to
    ``app_config.dependency_scopes[0]`` when ``"app"`` is not declared.

    Returns:
        ``"app"`` when configured or unset, otherwise ``app_config.dependency_scopes[0]``.
    """
    configured_scopes = getattr(app_config, "dependency_scopes", None)
    if not configured_scopes:
        return "app"
    if "app" in configured_scopes:
        return "app"
    return str(configured_scopes[0])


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
    except ModuleNotFoundError as exc:
        if exc.name == "click" or (exc.name is not None and exc.name.startswith("click.")):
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
