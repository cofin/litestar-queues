"""Exceptions, warnings, and failure control-flow helpers for litestar-queues."""

from typing import TYPE_CHECKING, NoReturn

if TYPE_CHECKING:
    from uuid import UUID

    from litestar_queues.execution.base import ExternalReconciliationResult

__all__ = (
    "JobCancelledError",
    "MissingDependencyError",
    "NonRetryableError",
    "QueueConfigurationError",
    "QueueDispatchError",
    "QueueDispatchRepairError",
    "QueueError",
    "QueueEventBufferFull",
    "QueueWarning",
    "TaskIdentityError",
    "TaskIdentityTooLargeError",
    "job_cancelled",
    "non_retryable",
)


class QueueError(Exception):
    """Base exception for litestar-queues errors."""


class QueueWarning(UserWarning):
    """Base class for litestar-queues warnings."""


class QueueConfigurationError(QueueError):
    """Raised when queue backend configuration is invalid."""


class QueueDispatchError(QueueError):
    """Raised when a persisted record could not be handed to its transport.

    ``committed`` is the part callers act on. A committed record is durable and
    a repair sweep can retry its dispatch; an uncommitted one never reached
    storage, so the caller owns retrying the whole enqueue.
    """

    def __init__(self, message: "str", *, task_id: "UUID", committed: "bool") -> "None":
        """Initialize dispatch error.

        Args:
            message: Human-readable description of the dispatch failure.
            task_id: Identifier of the record that failed to dispatch.
            committed: Whether the record is durably persisted.
        """
        super().__init__(message)
        self.task_id = task_id
        self.committed = committed


class QueueDispatchRepairError(QueueError):
    """Raised when a bounded reconciliation contains delivery repair failures."""

    def __init__(self, result: "ExternalReconciliationResult") -> "None":
        """Retain structured evidence without provider messages or task arguments."""
        super().__init__("Queue delivery repair failed.")
        self.result = result


class TaskIdentityError(QueueError):
    """Raised when task uniqueness identity cannot be derived.

    Signals that ``unique_by="arguments"`` was requested for a call whose bound
    arguments cannot be represented by the package's canonical JSON identity
    contract (for example non-finite floats or non-JSON objects). Uniqueness
    identity never falls back to pickle or ``repr()``; the caller must supply an
    explicit key or pass identity-friendly arguments instead.
    """


class TaskIdentityTooLargeError(QueueError):
    """Raised when a canonical argument-identity payload exceeds the configured limit."""

    def __init__(self, *, actual_bytes: "int", max_bytes: "int") -> "None":
        """Initialize the payload-size error.

        Args:
            actual_bytes: Measured size of the canonical identity payload.
            max_bytes: Configured ``QueueConfig.max_argument_identity_bytes`` limit.
        """
        self.actual_bytes = actual_bytes
        self.max_bytes = max_bytes
        super().__init__(
            f"Task argument-identity payload is {actual_bytes} bytes, which exceeds the configured "
            f"max_argument_identity_bytes of {max_bytes} bytes. Externalize large payloads to object or "
            "database storage and pass a stable identifier, or raise max_argument_identity_bytes."
        )


class QueueEventBufferFull(QueueError):  # noqa: N818
    """Raised when queue event buffering cannot accept another event."""


class NonRetryableError(QueueError):
    """Raised by a task to mark the current failure as permanent."""


class JobCancelledError(QueueError):
    """Raised by a task to cooperatively mark itself cancelled."""


def non_retryable(message: "str") -> "NoReturn":
    """Raise a non-retryable task failure.

    Raises:
        NonRetryableError: Always raised with the provided message.
    """
    raise NonRetryableError(message)


def job_cancelled(message: "str" = "Task cancelled") -> "NoReturn":
    """Raise a cooperative task cancellation.

    Raises:
        JobCancelledError: Always raised with the provided message.
    """
    raise JobCancelledError(message)


class MissingDependencyError(QueueError, ImportError):
    """Raised when a required optional dependency is not installed."""

    def __init__(self, package: "str", install_package: "str | None" = None) -> "None":
        """Initialize missing dependency error.

        Args:
            package: The missing import package.
            install_package: Optional package or extra to install.
        """
        if install_package is not None:
            message = (
                f"Package {package!r} is not installed but required. Install it with "
                f"'pip install litestar-queues[{install_package}]' or install {install_package!r} separately."
            )
        else:
            message = f"Package {package!r} is not installed but required. Install it with 'pip install {package}'."
        super().__init__(message)
