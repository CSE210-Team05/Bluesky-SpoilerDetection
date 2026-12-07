"""Failure classes a label client raises so the publisher can preserve work.

The publisher maps each class to a label-queue operation:

* ``TransientPublicationError``: retry with backoff, spending one attempt.
* ``RateLimitedPublicationError``: retry after the server's delay without
  spending an attempt.
* ``PermanentPublicationError``: dead-letter the job immediately.
* ``PublisherHalt``: release the job without spending an attempt and stop the
  publisher process; the coordinator does not restart it.

Any other exception keeps the original fixed-delay retry behaviour.
"""

from __future__ import annotations


EXIT_LABELER_REJECTED = 78
EXIT_LOGIN_RATE_LIMITED = 79

PUBLISHER_HALT_EXIT_CODES = {
    EXIT_LABELER_REJECTED: "labeler rejected the publisher's credentials, permissions, or endpoint",
    EXIT_LOGIN_RATE_LIMITED: "labeler account login was rate limited",
}


class PublicationError(Exception):
    """Base class for classified publication failures."""


class TransientPublicationError(PublicationError):
    """The request may succeed later: timeouts, connection errors, 5xx."""

    def __init__(self, message: str, *, retry_after_seconds: float | None = None):
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class RateLimitedPublicationError(TransientPublicationError):
    """The service asked the client to back off (HTTP 429)."""


class PermanentPublicationError(PublicationError):
    """Retrying the same request cannot succeed: validation or rejected subject."""


class PublisherHalt(Exception):
    """A publisher-wide configuration or authentication failure.

    It is not attributable to any single job, so queued work is preserved and
    the process stops with a dedicated exit code instead of dead-lettering the
    backlog or repeatedly logging in.
    """

    def __init__(self, exit_code: int, reason: str):
        if exit_code not in PUBLISHER_HALT_EXIT_CODES:
            raise ValueError(f"unsupported publisher halt exit code: {exit_code}")
        super().__init__(reason)
        self.exit_code = exit_code
        self.reason = reason
