"""Shared encoding, decoding, and script execution helpers for Redis and Valkey."""

import hashlib
import inspect
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import msgspec
from litestar.serialization import default_serializer

if TYPE_CHECKING:
    from collections.abc import Sequence

    from litestar_queues.backends._protocol import ClientLike, PipelineLike

__all__ = (
    "await_if_needed",
    "decode",
    "decode_flat_mapping",
    "decode_json",
    "decode_mapping",
    "encode_json",
    "eval_script",
    "eval_script_pipeline",
    "eval_script_raw",
    "execute_pipeline",
    "load_script",
    "script_sha",
    "serialize_datetime",
)


_JSON_ENCODER = msgspec.json.Encoder(order="sorted", enc_hook=default_serializer)
_JSON_DECODER = msgspec.json.Decoder()
_SCRIPT_SHA_CACHE: "dict[str, str]" = {}


async def await_if_needed(value: "Any") -> "Any":
    """Await ``value`` when it is awaitable, otherwise return it directly.

    Returns:
        The resolved value.
    """
    if inspect.isawaitable(value):
        return await value
    return value


def decode(value: "Any") -> "Any":
    """Decode RESP byte strings into UTF-8 text.

    Returns:
        Decoded string for bytes inputs, or the original value.
    """
    if isinstance(value, bytes):
        return value.decode()
    return value


def decode_mapping(mapping: "dict[Any, Any]") -> "dict[str, Any]":
    """Decode hash mapping keys and values returned by ``HGETALL``.

    Returns:
        Dictionary with string keys and decoded values.
    """
    return {str(decode(key)): decode(value) for key, value in mapping.items()}


def decode_flat_mapping(values: "Sequence[Any]") -> "dict[str, Any]":
    """Decode alternating key/value lists returned by Lua ``HGETALL`` calls.

    Returns:
        Dictionary with string keys and decoded values.
    """
    return {str(decode(values[index])): decode(values[index + 1]) for index in range(0, len(values), 2)}


def serialize_datetime(value: "datetime | None") -> "str":
    """Format a datetime as UTC ISO-8601 text, or empty text for ``None``.

    Returns:
        UTC ISO-8601 string, or ``""`` when ``value`` is ``None``.
    """
    if value is None:
        return ""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat()


def encode_json(value: "Any") -> "str":
    """Encode ``value`` as deterministic sorted-key JSON text.

    Returns:
        UTF-8 JSON string.
    """
    return _JSON_ENCODER.encode(value).decode("utf-8")


def decode_json(value: "Any", default: "Any") -> "Any":
    """Decode JSON text or bytes, returning ``default`` for missing or empty values.

    Returns:
        Decoded JSON object, or ``default`` when empty.
    """
    value = decode(value)
    if value in {None, ""}:
        return default
    return _JSON_DECODER.decode(value)


def script_sha(script: "str") -> "str":
    """Return the cached SHA-1 hex digest for a Lua script source string."""
    digest = _SCRIPT_SHA_CACHE.get(script)
    if digest is None:
        digest = hashlib.sha1(script.encode("utf-8"), usedforsecurity=False).hexdigest()
        _SCRIPT_SHA_CACHE[script] = digest
    return digest


async def load_script(client: "ClientLike", script: "str") -> "str":
    """Ensure ``script`` is loaded on the server and return its SHA-1 digest."""
    loaded = await await_if_needed(client.script_load(script))
    digest = str(decode(loaded))
    _SCRIPT_SHA_CACHE[script] = digest
    return digest


async def execute_pipeline(pipeline: "PipelineLike") -> "list[Any]":
    """Execute a Redis-protocol pipeline and raise any element-level exceptions.

    Returns:
        List of pipeline command responses.
    """
    results = list(cast("list[Any]", await await_if_needed(pipeline.execute())))
    for item in results:
        if isinstance(item, BaseException):
            raise item
    return results


async def eval_script_raw(client: "ClientLike", script: "str", keys: "Sequence[str]", args: "Sequence[str]") -> "Any":
    """Execute a Lua script via ``EVALSHA``, falling back to ``EVAL`` on ``NOSCRIPT``.

    Returns:
        Raw server reply for the script.
    """
    digest = script_sha(script)
    try:
        return await await_if_needed(client.evalsha(digest, len(keys), *keys, *args))
    except Exception as exc:
        if not _is_noscript_error(exc):
            raise
        return await await_if_needed(client.eval(script, len(keys), *keys, *args))


async def eval_script(client: "ClientLike", script: "str", keys: "Sequence[str]", args: "Sequence[str]") -> "list[Any]":
    """Execute a Lua script expecting a list reply.

    Returns:
        Reply coerced to a list, or an empty list for ``None``.
    """
    result = await eval_script_raw(client, script, keys, args)
    if result is None:
        return []
    return list(cast("list[Any]", result))


async def eval_script_pipeline(
    client: "ClientLike", calls: "Sequence[tuple[str, Sequence[str], Sequence[str]]]"
) -> "list[Any]":
    """Execute a batch of Lua script calls in one pipeline using ``EVALSHA``.

    Runs with ``raise_on_error=False`` so only call indices that returned
    ``NOSCRIPT`` are loaded and retried; already-succeeded commands are never
    replayed, and non-``NOSCRIPT`` errors are re-raised.

    Returns:
        List of script replies in call order.
    """
    if not calls:
        return []
    results: "list[Any]" = [None] * len(calls)
    pending_indices = list(range(len(calls)))
    for attempt in range(2):
        pipeline = client.pipeline(transaction=False)
        for index in pending_indices:
            script, keys, args = calls[index]
            pipeline.evalsha(script_sha(script), len(keys), *keys, *args)
        batch_results = list(cast("list[Any]", await await_if_needed(pipeline.execute(raise_on_error=False))))
        retry_indices: "list[int]" = []
        scripts_to_load: "dict[str, None]" = {}
        for index, item in zip(pending_indices, batch_results, strict=True):
            if isinstance(item, BaseException):
                if attempt == 0 and _is_noscript_error(item):
                    retry_indices.append(index)
                    scripts_to_load[calls[index][0]] = None
                else:
                    raise item
            else:
                results[index] = item
        if not retry_indices:
            return results
        for script in scripts_to_load:
            await load_script(client, script)
        pending_indices = retry_indices
    return results


def _is_noscript_error(exc: "BaseException") -> "bool":
    return type(exc).__name__ == "NoScriptError" or "NOSCRIPT" in str(exc).upper()
