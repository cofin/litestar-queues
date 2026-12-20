"""OIDC Bearer token verification guard for Google Cloud Tasks delivery routes."""

import asyncio
import logging
import re
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from litestar.exceptions import NotAuthorizedException

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from litestar.connection import ASGIConnection
    from litestar.handlers.base import BaseRouteHandler
    from litestar.types import Guard

__all__ = ("CloudTasksOIDCGuard",)

_BEARER_SCHEME = "bearer"
_QUEUE_NAME_HEADER = "x-cloudtasks-queuename"
_CACHE_CONTROL_MAX_AGE_RE = re.compile(r"(?:^|,)\s*max-age\s*=\s*(\d+)\s*(?:,|$)", re.IGNORECASE)
_DEFAULT_CERT_CACHE_TTL_SECONDS = 300.0
_MAX_CERT_CACHE_TTL_SECONDS = 3600.0
_HTTP_OK = 200
logger = logging.getLogger(__name__)


def _parse_cert_cache_ttl(headers: "Mapping[str, Any] | None") -> "float":
    """Extract a bounded TTL in seconds from HTTP Cache-Control headers.

    Returns:
        Cache lifetime in seconds, or ``0.0`` when caching is disabled.
    """
    if not headers:
        return _DEFAULT_CERT_CACHE_TTL_SECONDS
    cache_control = ""
    for key, value in headers.items():
        if isinstance(key, str) and key.lower() == "cache-control":
            cache_control = str(value)
            break
    if not cache_control:
        return _DEFAULT_CERT_CACHE_TTL_SECONDS
    lowered = cache_control.lower()
    if "no-store" in lowered or "no-cache" in lowered:
        return 0.0
    match = _CACHE_CONTROL_MAX_AGE_RE.search(cache_control)
    if match is None:
        return _DEFAULT_CERT_CACHE_TTL_SECONDS
    max_age = float(match.group(1))
    if max_age <= 0.0:
        return 0.0
    return min(max_age, _MAX_CERT_CACHE_TTL_SECONDS)


class _CertificateCache:
    """Thread-safe cache reusing one HTTP request object for Google OIDC certs."""

    __slots__ = ("_entries", "_generation", "_lock", "_request")

    def __init__(self) -> "None":
        self._lock = threading.Lock()
        self._request: "Any | None" = None
        self._entries: "dict[str, tuple[float, Any]]" = {}
        self._generation = 0

    def fetch(
        self,
        request_factory: "Callable[[], Any]",
        url: "str",
        *,
        method: "str" = "GET",
        body: "Any" = None,
        headers: "Any" = None,
        timeout: "float | None" = 120,
        kwargs: "dict[str, Any]",
    ) -> "tuple[Any, bool, int]":
        """Fetch a URL using a shared transport and bounded GET certificate caching.

        Returns:
            A tuple of ``(response, served_from_cache, generation)``.
        """
        is_get = method.upper() == "GET" and body is None and not headers and not kwargs
        with self._lock:
            now = time.monotonic()
            if is_get:
                cached = self._entries.get(url)
                if cached is not None:
                    expires_at, response = cached
                    if now < expires_at:
                        return response, True, self._generation
            request = self._request
            if request is None:
                request = request_factory()
                self._request = request
            response = request(url, method=method, body=body, headers=headers, timeout=timeout, **kwargs)
            if is_get and getattr(response, "status", None) == _HTTP_OK:
                ttl = _parse_cert_cache_ttl(getattr(response, "headers", None))
                if ttl > 0.0:
                    self._entries[url] = (time.monotonic() + ttl, response)
                    self._generation += 1
                elif self._entries.pop(url, None) is not None:
                    self._generation += 1
            return response, False, self._generation

    def invalidate(self, generation: "int | None" = None) -> "None":
        """Drop cached certificate responses when the caller's generation is still current."""
        with self._lock:
            if generation is not None and generation != self._generation:
                return
            self._entries.clear()
            self._generation += 1


class _CachedCertificateRequest:
    """Per-verification wrapper around ``_CertificateCache`` tracking cache hits."""

    __slots__ = ("_cache", "_request_factory", "generation", "used_cache")

    def __init__(self, cache: "_CertificateCache", request_factory: "Callable[[], Any]") -> "None":
        self._cache = cache
        self._request_factory = request_factory
        self.used_cache = False
        self.generation = 0

    def __call__(
        self,
        url: "str",
        method: "str" = "GET",
        body: "Any" = None,
        headers: "Any" = None,
        timeout: "float | None" = 120,
        **kwargs: "Any",
    ) -> "Any":
        """Execute an HTTP request through the shared certificate cache.

        Returns:
            The cached or freshly fetched transport response.
        """
        response, served_from_cache, generation = self._cache.fetch(
            self._request_factory, url, method=method, body=body, headers=headers, timeout=timeout, kwargs=kwargs
        )
        if served_from_cache:
            self.used_cache = True
            self.generation = generation
        return response


_CERTIFICATE_CACHE = _CertificateCache()


@dataclass(frozen=True, slots=True)
class CloudTasksOIDCGuard:
    """Litestar route guard that verifies Google-signed OIDC Bearer tokens."""

    audience: "str | None" = None
    """Expected OIDC `aud` claim (typically the consumer service origin)."""

    service_account_email: "str | None" = None
    """Expected verified `email` claim matching the Cloud Tasks OIDC service account."""

    queue_id: "str | None" = None
    """Optional expected `X-CloudTasks-QueueName` request header value."""

    token_verifier: "Callable[[str, str | None], Mapping[str, Any]] | None" = None
    """Optional custom token verification callable used in place of `google-auth`."""

    async def __call__(self, connection: "ASGIConnection[Any, Any, Any, Any]", _: "BaseRouteHandler") -> "None":
        """Verify the Cloud Tasks OIDC Bearer token on incoming deliveries.

        Raises:
            NotAuthorizedException: If the Authorization header is missing, the
                OIDC token is invalid, the service account email does not match,
                or the queue name header mismatches.
        """
        auth_header = connection.headers.get("authorization", "")
        scheme, sep, raw_token = auth_header.partition(" ")
        if not sep or scheme.lower() != _BEARER_SCHEME:
            msg = "Missing or invalid Cloud Tasks Authorization Bearer header."
            raise NotAuthorizedException(msg)
        token = raw_token.strip()
        if not token:
            msg = "Empty Cloud Tasks Bearer token."
            raise NotAuthorizedException(msg)

        verifier = self.token_verifier
        try:
            if verifier is not None:
                claims = verifier(token, self.audience)
            else:
                claims = await asyncio.to_thread(_verify_google_id_token, token, self.audience)
        except ImportError as exc:
            logger.exception(
                "Cloud Tasks OIDC verification requires the 'google-auth' dependency (install the 'cloud-tasks' extra)."
            )
            msg = "Invalid Cloud Tasks OIDC token."
            raise NotAuthorizedException(msg) from exc
        except Exception as exc:
            msg = "Invalid Cloud Tasks OIDC token."
            raise NotAuthorizedException(msg) from exc

        if self.service_account_email is not None:
            email = claims.get("email")
            email_verified = claims.get("email_verified")
            if email != self.service_account_email or email_verified is not True:
                msg = "Cloud Tasks OIDC token principal does not match configured service_account_email."
                raise NotAuthorizedException(msg)

        if self.queue_id is not None:
            header_queue = connection.headers.get(_QUEUE_NAME_HEADER)
            if header_queue is not None and header_queue != self.queue_id:
                msg = "Cloud Tasks queue header does not match configured queue_id."
                raise NotAuthorizedException(msg)


def _build_oidc_route_options(
    guards: "Sequence[Guard]",
    opt: "dict[str, Any] | None",
    *,
    verify_oidc: "bool",
    audience: "str | None",
    service_account_email: "str | None",
    queue_id: "str | None" = None,
) -> "tuple[list[Guard], dict[str, Any]]":
    """Build route guards and metadata with optional default OIDC verification.

    Returns:
        A pair of ``(guards, route_opt)`` ready for a Litestar route decorator.
    """
    route_guards: "list[Guard]" = []
    if verify_oidc and not any(isinstance(guard, CloudTasksOIDCGuard) for guard in guards):
        route_guards.append(
            CloudTasksOIDCGuard(audience=audience, service_account_email=service_account_email, queue_id=queue_id)
        )
    route_guards.extend(guards)
    route_opt: "dict[str, Any]" = {"exclude_from_csrf": True, "exclude_from_auth": True}
    if opt is not None:
        route_opt.update(opt)
    return route_guards, route_opt


def _verify_google_id_token(token: "str", audience: "str | None") -> "Mapping[str, Any]":
    """Verify a Google OIDC token using google-auth with cached certificates.

    Returns:
        The decoded and verified token claims mapping.
    """
    import google.auth.transport.requests
    import google.oauth2.id_token

    request = _CachedCertificateRequest(_CERTIFICATE_CACHE, google.auth.transport.requests.Request)
    try:
        verified = google.oauth2.id_token.verify_oauth2_token(  # type: ignore[no-untyped-call]
            token, request, audience=audience
        )
    except Exception:
        if not request.used_cache:
            raise
        _CERTIFICATE_CACHE.invalidate(request.generation)
        fresh_request = _CachedCertificateRequest(_CERTIFICATE_CACHE, google.auth.transport.requests.Request)
        verified = google.oauth2.id_token.verify_oauth2_token(  # type: ignore[no-untyped-call]
            token, fresh_request, audience=audience
        )
    return cast("Mapping[str, Any]", verified)
