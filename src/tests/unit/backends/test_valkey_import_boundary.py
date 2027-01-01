import subprocess
import sys

import pytest


def test_valkey_backend_import_does_not_require_redis() -> "None":
    """Importing ``ValkeyQueueBackend`` must not require the redis client package."""
    code = """
import builtins
import sys
import types

valkey = types.ModuleType("valkey")
valkey.__path__ = []
valkey_asyncio = types.ModuleType("valkey.asyncio")

def from_url(url, decode_responses=True):
    return object()

valkey_asyncio.from_url = from_url
valkey.asyncio = valkey_asyncio
sys.modules["valkey"] = valkey
sys.modules["valkey.asyncio"] = valkey_asyncio

original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name == "redis" or name.startswith("redis."):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import

from litestar_queues.backends.valkey import ValkeyBackendConfig, ValkeyQueueBackend

assert "redis" not in sys.modules
assert ValkeyBackendConfig(url="redis://example").url == "redis://example"
assert ValkeyQueueBackend.__name__ == "ValkeyQueueBackend"
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, text=True)

    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("backend_module", "backend_class", "package"),
    [
        ("litestar_queues.backends.redis.backend", "RedisQueueBackend", "redis"),
        ("litestar_queues.backends.valkey.backend", "ValkeyQueueBackend", "valkey"),
    ],
)
@pytest.mark.parametrize("missing_other", [False, True])
def test_resp_backend_narrows_missing_dependency_error(
    backend_module: "str", backend_class: "str", package: "str", missing_other: "bool"
) -> "None":
    missing_name = "unrelated_transitive_dep" if missing_other else package
    code = f"""
import builtins
import sys
from importlib import import_module
from litestar_queues.exceptions import MissingDependencyError

mod = import_module({backend_module!r})
cls = getattr(mod, {backend_class!r})
backend = cls()

original_import = builtins.__import__

def blocked_import(name, *args, **kwargs):
    if name == {package!r} or name.startswith("{package}."):
        raise ModuleNotFoundError("No module named {missing_name!r}", name={missing_name!r})
    return original_import(name, *args, **kwargs)

builtins.__import__ = blocked_import
for key in list(sys.modules):
    if key == {package!r} or key.startswith("{package}."):
        sys.modules.pop(key, None)

try:
    backend._create_client("{package}://localhost")
except MissingDependencyError as exc:
    assert not {missing_other!r}, f"Unexpected MissingDependencyError: {{exc}}"
    assert {package!r} in str(exc)
except ModuleNotFoundError as exc:
    assert {missing_other!r}, f"Expected MissingDependencyError, got {{exc}}"
    assert exc.name == {missing_name!r}
else:
    raise SystemExit("Expected import error")
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, text=True)

    assert result.returncode == 0, result.stderr or result.stdout
