"""Configuration for Google Cloud Tasks managed HTTP execution dispatch."""

import math
import time
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast
from urllib.parse import urlsplit

from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import _ensure_utc_datetime
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from litestar.types import Guard

    from litestar_queues.config import QueueConfig

__all__ = (
    "CLOUD_TASKS_BACKEND_NAME",
    "CLOUD_TASKS_MAX_SCHEDULE_HORIZON",
    "CLOUD_TASKS_PROTOCOL_VERSION",
    "CloudTasksExecutionConfig",
)

CLOUD_TASKS_BACKEND_NAME = "cloudtasks"
"""Registry name of this execution backend, and its value on every metric label."""

CLOUD_TASKS_MAX_SCHEDULE_HORIZON = timedelta(days=30)
"""Google's fixed ceiling on how far ahead a Cloud Tasks task may be scheduled."""

CLOUD_TASKS_PROTOCOL_VERSION = 1
"""Version stamped on every delivery body and required by the consumer route.

Lives here rather than beside either side of the wire so the producer and the
route cannot drift apart while both still look correct on their own.
"""

_MIN_DISPATCH_DEADLINE = 15
_MAX_DISPATCH_DEADLINE = 1800
_DEFAULT_ROUTE_PATH = cast("str", object())


def _require_finite_positive(name: "str", value: "Any") -> "None":
    """Reject a duration that is not a finite positive number.

    Raises:
        QueueConfigurationError: If the value is not a finite positive number.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        msg = f"{name} must be a finite positive number of seconds."
        raise QueueConfigurationError(msg)


def _validate_route_path(route_path: "str", *, field_name: "str", example: "str") -> "None":
    """Reject a route path that is not a relative non-root absolute path.

    Raises:
        QueueConfigurationError: If the path is root, relative, or contains a
            scheme, host, query string, or fragment.
    """
    route = urlsplit(route_path if isinstance(route_path, str) else "")
    if (
        not route.path.startswith("/")
        or route.path == "/"
        or route.scheme
        or route.netloc
        or route.query
        or route.fragment
    ):
        msg = f"{field_name} must be an absolute path below the root, such as {example!r}."
        raise QueueConfigurationError(msg)


def _validate_route_opt(opt: "object", *, field_name: "str") -> "dict[str, Any] | None":
    """Validate and copy Litestar route-handler ``opt`` metadata.

    Returns:
        A shallow copy of ``opt``, or ``None`` when unset.

    Raises:
        QueueConfigurationError: If ``opt`` is not a string-keyed mapping.
    """
    if opt is None:
        return None
    if not isinstance(opt, Mapping) or not all(isinstance(key, str) for key in opt):
        msg = f"{field_name} must be a mapping with string keys when provided."
        raise QueueConfigurationError(msg)
    return dict(opt)


def _is_cloudtasks_wakeup_ref(execution_ref: "str") -> "bool":
    """Whether ``execution_ref`` names a Cloud Tasks wakeup task."""
    return "/queues/" in execution_ref and "/tasks/" in execution_ref


def _normalize_utc(value: "datetime | None") -> "datetime | None":
    """Normalize a datetime value to UTC, preserving ``None``."""
    if value is None:
        return None
    return _ensure_utc_datetime(value)


def _dispatch_reservation_is_stale(execution_ref: "str", *, prefix: "str") -> "bool":
    """Return whether a dispatch reservation lease has elapsed."""
    payload = execution_ref.removeprefix(prefix)
    deadline, separator, _ = payload.partition(":")
    if not separator:
        return True
    try:
        return float(deadline) <= time.time()
    except ValueError:
        return True


@dataclass(slots=True)
class CloudTasksExecutionConfig:
    """Configuration for Google Cloud Tasks managed dispatch.

    Cloud Tasks delivers each persisted record over HTTP to a private consumer
    service, so this carries both the queue coordinates and the delivery target.
    """

    backend_name: "ClassVar[str]" = "cloudtasks"
    """Registered execution backend identifier (`"cloudtasks"`)."""

    project_id: "str"
    """Google Cloud project owning the Cloud Tasks queue."""

    location: "str"
    """Cloud Tasks queue location, such as ``us-central1``."""

    queue_id: "str"
    """Cloud Tasks queue that receives every dispatched record."""

    service_url: "str"
    """HTTPS origin of the private consumer service."""

    service_account_email: "str"
    """Service account Cloud Tasks mints the OIDC delivery token for."""

    audience: "str | None" = None
    """OIDC audience; `None` resolves to the `service_url` origin."""

    route_path: "str" = _DEFAULT_ROUTE_PATH
    """Path the consumer route is mounted on."""

    _route_path_derived: "bool" = field(init=False, repr=False)

    delivery_name_prefix: "str | None" = None
    """Cloud Tasks task-name prefix; ``None`` derives it from ``QueueConfig.namespace``."""

    dispatch_deadline: "int" = 1800
    """Seconds Cloud Tasks waits for a delivery response before abandoning it."""

    response_margin: "float" = 30.0
    """Seconds reserved for the consumer to answer inside the dispatch deadline."""

    default_task_timeout: "float" = 1740.0
    """Timeout applied to records that declare none of their own."""

    api_timeout: "float" = 10.0
    """Timeout for a single Cloud Tasks API call."""

    mount_route: "bool" = True
    """Whether ``QueuePlugin`` mounts the Cloud Tasks HTTP delivery route on the app."""

    verify_oidc: "bool" = False
    """Whether the delivery route verifies Google OIDC Bearer tokens in-process."""

    trust_platform_auth: "bool" = False
    """Whether Cloud Run IAM alone is accepted as protection for the route."""

    guards: "tuple[Guard, ...]" = ()
    """Application guards applied to the consumer route."""

    opt: "dict[str, Any] | None" = None
    """Litestar route-handler metadata merged over default CSRF and auth exclusions; ``None`` adds no extra metadata."""

    overflow_execution_backend: "str | None" = None
    """Registered execution backend name that receives tasks exceeding Cloud Tasks limits."""

    overflow_profiles: "tuple[str, ...]" = ()
    """Execution profile names always routed to ``overflow_execution_backend``."""

    def __post_init__(self) -> "None":
        """Validate the delivery target, budgets, and route protection.

        Nothing here is recoverable once a task exists: Cloud Tasks has already
        accepted it and will keep retrying a request that can never succeed. So
        every rule runs before the first record is persisted.
        """
        self._route_path_derived = self.route_path is _DEFAULT_ROUTE_PATH
        if self._route_path_derived:
            self.route_path = "/_litestar-queues/cloud-tasks"
        self._validate_identifiers()
        self._validate_delivery_target()
        self._validate_budgets()
        self._validate_route_protection()
        self._validate_overflow()
        if self.audience is not None and (not isinstance(self.audience, str) or not self.audience.strip()):
            msg = "CloudTasksExecutionConfig.audience must be a non-empty value when set."
            raise QueueConfigurationError(msg)
        if self.audience is None:
            self.audience = self.service_url.rstrip("/")

    def _validate_identifiers(self) -> "None":
        """Reject blank Cloud Tasks coordinates.

        Raises:
            QueueConfigurationError: If an identifier is empty after stripping.
        """
        fields = {
            "project_id": self.project_id,
            "location": self.location,
            "queue_id": self.queue_id,
            "service_account_email": self.service_account_email,
        }
        for name, value in fields.items():
            if not isinstance(value, str) or not value.strip():
                msg = f"CloudTasksExecutionConfig.{name} must be a non-empty value."
                raise QueueConfigurationError(msg)
        if self.delivery_name_prefix is not None and (
            not self.delivery_name_prefix
            or not all(character.isalnum() or character in {"-", "_"} for character in self.delivery_name_prefix)
        ):
            msg = "CloudTasksExecutionConfig.delivery_name_prefix must contain only letters, digits, '-' and '_'."
            raise QueueConfigurationError(msg)

    def _validate_delivery_target(self) -> "None":
        """Reject a service origin or route path Cloud Tasks cannot deliver to.

        Raises:
            QueueConfigurationError: If the origin is not a bare HTTPS origin or
                the route path is not a non-root absolute path.
        """
        origin = urlsplit(self.service_url if isinstance(self.service_url, str) else "")
        if (
            origin.scheme != "https"
            or not origin.hostname
            or origin.username is not None
            or origin.password is not None
            or origin.query
            or origin.fragment
            or origin.path not in {"", "/"}
        ):
            msg = (
                "CloudTasksExecutionConfig.service_url must be a bare HTTPS origin such as "
                "'https://consumer.example.run.app'; a base path would silently prefix every "
                "delivery target."
            )
            raise QueueConfigurationError(msg)

        _validate_route_path(
            self.route_path, field_name="CloudTasksExecutionConfig.route_path", example="/_litestar-queues/cloud-tasks"
        )

    def _validate_budgets(self) -> "None":
        """Reject deadlines and timeouts Cloud Tasks would not honour.

        Raises:
            QueueConfigurationError: If the deadline is outside Google's range or
                the task budget does not fit inside it.
        """
        deadline = self.dispatch_deadline
        if isinstance(deadline, bool) or not isinstance(deadline, int):
            msg = "CloudTasksExecutionConfig.dispatch_deadline must be an integer number of seconds."
            raise QueueConfigurationError(msg)
        if not _MIN_DISPATCH_DEADLINE <= deadline <= _MAX_DISPATCH_DEADLINE:
            msg = (
                f"CloudTasksExecutionConfig.dispatch_deadline must be between "
                f"{_MIN_DISPATCH_DEADLINE} and {_MAX_DISPATCH_DEADLINE} seconds, which is the "
                f"range Cloud Tasks accepts for an HTTP target."
            )
            raise QueueConfigurationError(msg)

        for name, value in (
            ("response_margin", self.response_margin),
            ("default_task_timeout", self.default_task_timeout),
            ("api_timeout", self.api_timeout),
        ):
            _require_finite_positive(f"CloudTasksExecutionConfig.{name}", value)

        if self.default_task_timeout + self.response_margin > deadline:
            msg = (
                "CloudTasksExecutionConfig.default_task_timeout plus response_margin must fit "
                "inside dispatch_deadline; the response has to leave the consumer before Cloud "
                "Tasks abandons the request."
            )
            raise QueueConfigurationError(msg)

    def _validate_route_protection(self) -> "None":
        """Reject invalid route metadata or a delivery route with no protection at all.

        Raises:
            QueueConfigurationError: If ``opt`` is not a string-keyed mapping, or
                if neither platform auth, OIDC verification, nor guards apply
                when the route is mounted.
        """
        self.opt = _validate_route_opt(self.opt, field_name="CloudTasksExecutionConfig.opt")
        if not self.mount_route:
            return
        if not self.trust_platform_auth and not self.verify_oidc and not self.guards:
            msg = (
                "Cloud Tasks delivers over public HTTP, so the consumer route needs protection. "
                "Set verify_oidc=True, trust_platform_auth=True when Cloud Run IAM already requires an "
                "authenticated caller, pass guards, or set mount_route=False on producer-only services."
            )
            raise QueueConfigurationError(msg)

    def _validate_overflow(self) -> "None":
        """Reject invalid overflow routing target or profile selectors.

        Raises:
            QueueConfigurationError: If ``overflow_execution_backend`` is blank or
                points to ``'cloudtasks'``, or if ``overflow_profiles`` contains
                invalid or blank entries.
        """
        if self.overflow_execution_backend is not None:
            if not isinstance(self.overflow_execution_backend, str) or not self.overflow_execution_backend.strip():
                msg = "CloudTasksExecutionConfig.overflow_execution_backend must be a non-empty backend name."
                raise QueueConfigurationError(msg)
            if self.overflow_execution_backend == CLOUD_TASKS_BACKEND_NAME:
                msg = "CloudTasksExecutionConfig.overflow_execution_backend cannot reference 'cloudtasks' itself."
                raise QueueConfigurationError(msg)

        overflow_profiles: "object" = self.overflow_profiles
        if isinstance(overflow_profiles, (str, bytes)) or not isinstance(overflow_profiles, (tuple, list)):
            msg = "CloudTasksExecutionConfig.overflow_profiles must be a tuple of non-empty profile names."
            raise QueueConfigurationError(msg)
        normalized_profiles: list[str] = []
        for profile in overflow_profiles:
            if not isinstance(profile, str) or not profile.strip():
                msg = "CloudTasksExecutionConfig.overflow_profiles entries must be non-empty strings."
                raise QueueConfigurationError(msg)
            normalized_profiles.append(profile)
        self.overflow_profiles = tuple(normalized_profiles)

    @property
    def target_url(self) -> "str":
        """Absolute URL Cloud Tasks posts each record to."""
        return f"{self.service_url.rstrip('/')}{self.route_path}"

    def resolve(self, namespace: "QueueNamespace | None" = None) -> "CloudTasksExecutionConfig":
        """Resolve namespace-owned defaults without mutating this reusable config."""
        if not self._route_path_derived and self.delivery_name_prefix is not None:
            return self
        names = namespace or QueueNamespace()
        route_path = self.route_path if not self._route_path_derived else f"/_{names.resource()}/cloud-tasks"
        delivery_name_prefix = self.delivery_name_prefix
        if delivery_name_prefix is None:
            delivery_name_prefix = "lq-" if names.is_default else f"{names.resource()}-"
        return replace(self, route_path=route_path, delivery_name_prefix=delivery_name_prefix)

    @property
    def queue_path(self) -> "str":
        """Fully qualified Cloud Tasks queue resource name."""
        return f"projects/{self.project_id}/locations/{self.location}/queues/{self.queue_id}"


def _execution_config_from_queue_config(config: "QueueConfig | None") -> "CloudTasksExecutionConfig":
    """Resolve the typed Cloud Tasks config from a QueueConfig.

    Returns:
        The resolved Cloud Tasks execution config.

    Raises:
        QueueConfigurationError: If no typed Cloud Tasks config is available.
    """
    if config is not None:
        if isinstance(config.execution_backend, CloudTasksExecutionConfig):
            return config.execution_backend.resolve(config.names)
        resolved = config.resolved_execution_backends().get(CLOUD_TASKS_BACKEND_NAME)
        if isinstance(resolved, CloudTasksExecutionConfig):
            return resolved.resolve(config.names)

    msg = (
        "Cloud Tasks execution requires QueueConfig.execution_backend with a "
        "CloudTasksExecutionConfig value; the project, queue, delivery target, and "
        "audience have no defaults."
    )
    raise QueueConfigurationError(msg)
