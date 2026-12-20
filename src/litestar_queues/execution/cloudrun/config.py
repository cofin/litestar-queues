"""Configuration for the Google Cloud Run Jobs execution backend."""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, Literal

from litestar_queues._environment import TASK_ID_ENV
from litestar_queues.exceptions import QueueConfigurationError

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig
    from litestar_queues.namespace import QueueNamespace

__all__ = ("CloudRunExecutionConfig",)


@dataclass(slots=True)
class CloudRunExecutionConfig:
    """Configuration for Cloud Run Jobs execution."""

    backend_name: "ClassVar[str]" = "cloudrun"
    """Registered execution backend identifier (`"cloudrun"`)."""

    project_id: "str"
    """Google Cloud project containing the target jobs."""

    region: "str" = "us-central1"
    """Google Cloud region containing the target jobs."""

    job_name: "str | None" = None
    """Default Cloud Run Job name; ``None`` requires a matching profile."""

    profiles: "dict[str, str]" = field(default_factory=dict)
    """Execution-profile names mapped to Cloud Run Job names."""

    timeout: "int" = 300
    """Container execution timeout override in seconds."""

    env_prefix: "str | None" = None
    """Explicit environment prefix; ``None`` derives it from ``QueueConfig.namespace`` (``QUEUES_TASK_ID`` is intentionally unprefixed)."""

    extra_env: "dict[str, str]" = field(default_factory=dict)
    """Additional environment variables passed to every Cloud Run execution."""

    fallback_execution_backend: "str | None" = None
    """Backend used after dispatch failure; ``None`` propagates the failure."""

    schedules_on_enqueue: "bool" = True
    """Whether QueueService.enqueue() dispatches due records without a polling worker."""

    deferred_scheduler: 'Literal["cloudtasks"] | None' = None
    """Optional external backend used to schedule delayed Cloud Run wakeups; ``'cloudtasks'`` or ``None``."""

    def __post_init__(self) -> "None":
        """Validate Cloud Run coordinates, timeout, environment overrides, and deferred scheduler.

        Raises:
            QueueConfigurationError: If ``project_id`` or ``region`` is blank,
                ``timeout`` is invalid, ``extra_env`` overrides
                ``QUEUES_TASK_ID``, or ``deferred_scheduler`` is neither
                ``None`` nor ``'cloudtasks'``.
        """
        for name, value in (("project_id", self.project_id), ("region", self.region)):
            if not isinstance(value, str) or not value.strip():
                msg = f"CloudRunExecutionConfig.{name} must be a non-empty value."
                raise QueueConfigurationError(msg)
        if isinstance(self.timeout, bool) or not isinstance(self.timeout, int) or self.timeout <= 0:
            msg = "CloudRunExecutionConfig.timeout must be a positive integer number of seconds."
            raise QueueConfigurationError(msg)
        if TASK_ID_ENV in self.extra_env:
            msg = f"CloudRunExecutionConfig.extra_env cannot override reserved variable {TASK_ID_ENV!r}."
            raise QueueConfigurationError(msg)
        deferred_scheduler: "object" = self.deferred_scheduler
        if deferred_scheduler is not None and deferred_scheduler != "cloudtasks":
            msg = "CloudRunExecutionConfig.deferred_scheduler must be 'cloudtasks' or None."
            raise QueueConfigurationError(msg)

    def resolve_job_name(self, profile: "str | None" = None) -> "str":
        """Return the Cloud Run Job name for a profile.

        Returns:
            The resolved Cloud Run Job name.

        Raises:
            QueueConfigurationError: If no job name can be resolved.
        """
        if profile is not None and profile in self.profiles:
            return self.profiles[profile]
        if self.job_name is not None:
            return self.job_name
        if "default" in self.profiles:
            return self.profiles["default"]
        msg = "CloudRunExecutionConfig requires job_name or profiles['default']."
        raise QueueConfigurationError(msg)

    def env_name(self, suffix: "str", *, namespace: "QueueNamespace | None" = None) -> "str":
        """Return an environment variable name using the configured prefix."""
        if suffix.upper() == "TASK_ID":
            return TASK_ID_ENV
        prefix = self.env_prefix or (namespace.root.upper() if namespace is not None else "LITESTAR_QUEUES")
        normalized = suffix.upper().removeprefix(f"{prefix}_")
        return f"{prefix}_{normalized}"


def _execution_config_from_queue_config(config: "QueueConfig | None") -> "CloudRunExecutionConfig":
    """Resolve Cloud Run execution config from a QueueConfig.

    Returns:
        The resolved Cloud Run execution config.

    Raises:
        QueueConfigurationError: If no Cloud Run execution config is available.
    """
    if config is not None:
        if isinstance(config.execution_backend, CloudRunExecutionConfig):
            return config.execution_backend
        resolved = config.resolved_execution_backends().get("cloudrun")
        if isinstance(resolved, CloudRunExecutionConfig):
            return resolved

    msg = "Cloud Run execution requires QueueConfig.execution_backend with a CloudRunExecutionConfig value."
    raise QueueConfigurationError(msg)
