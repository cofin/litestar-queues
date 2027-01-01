"""Shared backend class registry and constructor dispatch."""

from importlib import import_module
from inspect import signature
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

from litestar_queues.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

__all__ = ()

_BackendT = TypeVar("_BackendT")


class _BackendRegistry(Generic[_BackendT]):
    """Lazy registry and factory for queue and execution backends."""

    __slots__ = ("_builtins", "_config_kwarg", "_config_label", "_extras", "_kind", "entries")

    def __init__(
        self,
        *,
        kind: "str",
        config_kwarg: "str",
        builtins: "Mapping[str, str]",
        extras: "Mapping[str, tuple[tuple[str, ...], str]] | None" = None,
        config_label: "str | None" = None,
    ) -> "None":
        self._kind = kind
        self._config_kwarg = config_kwarg
        self._config_label = config_label or kind
        self._builtins = builtins
        self._extras = extras or {}
        self.entries: "dict[str, type[_BackendT]]" = {}

    def register_decorator(self, name: "str") -> "Callable[[type[_BackendT]], type[_BackendT]]":
        """Return a class decorator that registers ``cls`` under ``name``."""

        def decorator(cls: "type[_BackendT]") -> "type[_BackendT]":
            self.entries[name] = cls
            return cls

        return decorator

    def get_class(self, backend_path: "str") -> "type[_BackendT]":
        """Resolve a backend class by registered name, built-in name, or dotted path.

        Raises:
            MissingDependencyError: If a built-in backend's optional dependency is missing.
            ValueError: If a short backend name is unknown.
        """
        if backend_path in self.entries:
            return self.entries[backend_path]

        if backend_path in self._builtins:
            module_path, class_name = self._builtins[backend_path].split(":", 1)
            try:
                module = import_module(module_path)
            except ModuleNotFoundError as exc:
                extra_info = self._extras.get(backend_path)
                root_name = (exc.name or "").split(".", 1)[0]
                if extra_info is not None and root_name in extra_info[0]:
                    raise MissingDependencyError(root_name, extra_info[1]) from exc
                raise
            backend_class = cast("type[_BackendT]", getattr(module, class_name))
            self.entries[backend_path] = backend_class
            return backend_class

        if "." not in backend_path:
            available = sorted({*self.entries, *self._builtins})
            msg = f"Unknown {self._kind} backend: {backend_path!r}. Available: {available}"
            raise ValueError(msg)

        module_path, class_name = backend_path.rsplit(".", 1)
        module = import_module(module_path)
        return cast("type[_BackendT]", getattr(module, class_name))

    def instantiate(
        self, *, backend_name: "str", typed_config: "object | None", config: "object | None"
    ) -> "_BackendT":
        """Instantiate a backend class with filtered constructor arguments.

        Raises:
            TypeError: If a typed config selects a class that does not accept it.
        """
        backend_class = self.get_class(backend_name)
        backend_cls: "type[Any]" = backend_class
        kwargs: "dict[str, Any]" = {"config": config}
        if typed_config is not None:
            kwargs[self._config_kwarg] = typed_config

        init_signature = signature(backend_cls.__init__)
        accepts_kwargs = any(param.kind == param.VAR_KEYWORD for param in init_signature.parameters.values())
        if typed_config is not None and not accepts_kwargs and self._config_kwarg not in init_signature.parameters:
            msg = (
                f"{backend_cls.__name__} must accept {self._config_kwarg} "
                f"when selected by a typed {self._config_label} config."
            )
            raise TypeError(msg)
        if not accepts_kwargs:
            kwargs = {key: value for key, value in kwargs.items() if key in init_signature.parameters}
        return backend_class(**kwargs)

    def list_names(self) -> "list[str]":
        """Return sorted registered and built-in backend names."""
        return sorted({*self.entries, *self._builtins})
