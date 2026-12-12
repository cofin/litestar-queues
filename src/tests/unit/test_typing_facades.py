"""Every ``_typing`` module is reached through the facade beside it.

The rule is one facade per level: ``<package>/typing.py`` re-exports
``<package>/_typing.py`` and nothing else. A parent never re-exports a child's
types, so there is exactly one supported import path for each name and the
private modules stay free to move.
"""

import ast
import sys
import types
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

PACKAGE_ROOT = Path("src/litestar_queues")
TESTS_ROOT = Path("src/tests")


def _private_typing_modules() -> "list[Path]":
    return sorted(PACKAGE_ROOT.rglob("_typing.py"))


def _imported_modules(tree: "ast.AST") -> "list[tuple[int, str]]":
    found: "list[tuple[int, str]]" = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module is not None and node.level == 0:
            found.append((node.lineno, node.module))
        elif isinstance(node, ast.Import):
            found.extend((node.lineno, alias.name) for alias in node.names)
    return found


def test_every_private_typing_module_has_a_facade_beside_it() -> "None":
    missing = [str(path) for path in _private_typing_modules() if not (path.parent / "typing.py").is_file()]

    assert missing == []


def test_each_facade_re_exports_only_its_own_private_module() -> "None":
    """A facade that reaches into another package gives a name two import paths."""
    offenders: "list[str]" = []
    for facade in sorted(PACKAGE_ROOT.rglob("typing.py")):
        own = f"{'.'.join(('litestar_queues', *facade.parent.relative_to(PACKAGE_ROOT).parts))}._typing"
        tree = ast.parse(facade.read_text(encoding="utf-8"))
        offenders.extend(
            f"{facade}:{lineno}:{module}"
            for lineno, module in _imported_modules(tree)
            if module.endswith("._typing") and module != own
        )

    assert offenders == []


def test_no_facade_re_exports_a_nested_facade() -> "None":
    offenders: "list[str]" = []
    for facade in sorted(PACKAGE_ROOT.rglob("typing.py")):
        tree = ast.parse(facade.read_text(encoding="utf-8"))
        offenders.extend(
            f"{facade}:{lineno}:{module}"
            for lineno, module in _imported_modules(tree)
            if module.startswith("litestar_queues.") and module.endswith(".typing")
        )

    assert offenders == []


def test_nothing_outside_the_package_imports_a_private_typing_module() -> "None":
    """Tests and downstream code use the facade, never the private sibling."""
    offenders: "list[str]" = []
    for path in sorted(TESTS_ROOT.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders.extend(
            f"{path}:{lineno}:{module}"
            for lineno, module in _imported_modules(tree)
            if module.startswith("litestar_queues.") and (module.endswith("._typing") or "._typing." in module)
        )

    assert offenders == []


def test_importing_a_facade_never_loads_an_optional_adapter() -> "None":
    """The top-level facade is stdlib-only, so it cannot pull in an extra."""
    import subprocess

    code = (
        "import sys\n"
        "import litestar_queues.typing\n"
        "loaded = sorted(m for m in sys.modules if m.split('.')[0] in "
        "{'sqlspec', 'google', 'redis', 'valkey', 'advanced_alchemy', 'litestar_asyncapi'})\n"
        "assert not loaded, loaded\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, timeout=20)

    assert result.returncode == 0, result.stderr.decode()


def test_asyncapi_message_is_identity_when_optional_package_missing(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """When litestar_asyncapi is absent, asyncapi_message returns the target untouched."""
    from litestar_queues.typing import ASYNCAPI_INSTALLED, asyncapi_message

    assert isinstance(ASYNCAPI_INSTALLED, bool)
    monkeypatch.setitem(sys.modules, "litestar_asyncapi", None)

    def _target() -> str:
        return "ok"

    decorated = asyncapi_message(action="send", name="QueueEvent", content_type="application/json")(_target)
    assert decorated is _target
    assert decorated() == "ok"


def test_asyncapi_message_falls_back_to_identity_when_attribute_missing(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A stub module without a callable asyncapi_message attribute falls back to identity."""
    from litestar_queues.typing import asyncapi_message

    stub = types.ModuleType("litestar_asyncapi")
    monkeypatch.setitem(sys.modules, "litestar_asyncapi", stub)

    def _target() -> str:
        return "ok"

    decorated = asyncapi_message(action="send")(_target)
    assert decorated is _target


def test_asyncapi_message_delegates_lazily_when_installed(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """When litestar_asyncapi is importable, arguments and target are forwarded."""
    from litestar_queues.typing import asyncapi_message

    recorded: "list[tuple[tuple[Any, ...], dict[str, Any], Any]]" = []
    stub = types.ModuleType("litestar_asyncapi")

    def _fake_asyncapi_message(*args: Any, **kwargs: Any) -> "Callable[[Any], Any]":
        def _decorator(target: Any) -> Any:
            recorded.append((args, kwargs, target))
            target.asyncapi_meta = kwargs
            return target

        return _decorator

    setattr(stub, "asyncapi_message", _fake_asyncapi_message)
    monkeypatch.setitem(sys.modules, "litestar_asyncapi", stub)

    def _target() -> str:
        return "ok"

    decorated = asyncapi_message(
        "positional", action="send", payload=dict, name="QueueEvent", content_type="text/event-stream"
    )(_target)
    assert decorated is _target
    assert getattr(_target, "asyncapi_meta", None) == {
        "action": "send",
        "payload": dict,
        "name": "QueueEvent",
        "content_type": "text/event-stream",
    }
    assert recorded == [
        (
            ("positional",),
            {"action": "send", "payload": dict, "name": "QueueEvent", "content_type": "text/event-stream"},
            _target,
        )
    ]
