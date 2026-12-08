"""Upstream failures and the stable error codes the stream reports for them.

Provider adapters raise these exceptions. The guard turns each one into an
``error`` event with a ``code`` that clients can switch on. The codes are part
of the wire contract; the messages are for people and may change.
"""

from __future__ import annotations

# Codes sent in ``error`` events. Keep these stable.
RATE_LIMITED = "rate_limited"
UPSTREAM_OVERLOADED = "upstream_overloaded"
UPSTREAM_ERROR = "upstream_error"
UPSTREAM_REJECTED = "upstream_rejected"
UPSTREAM_UNREACHABLE = "upstream_unreachable"
CONNECTION_RESET = "connection_reset"
UPSTREAM_TIMEOUT = "upstream_timeout"
UPSTREAM_TRUNCATED = "upstream_truncated"
UPSTREAM_MALFORMED = "upstream_malformed"
INTERNAL_ERROR = "internal_error"

# Failures of the connection itself, as opposed to an answer from the provider.
# Only these are retried by default, and only before any text was forwarded.
CONNECTION_LEVEL_CODES = frozenset({UPSTREAM_UNREACHABLE, CONNECTION_RESET, UPSTREAM_TIMEOUT})


class UpstreamError(Exception):
    """Base class for anything that went wrong talking to the LLM provider."""

    code: str = UPSTREAM_ERROR
    retryable: bool = True

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class UpstreamStatusError(UpstreamError):
    """The provider answered with a non-2xx status, before or during the stream."""

    def __init__(self, status: int, message: str = ""):
        self.status = status
        if status == 429:
            self.code, self.retryable = RATE_LIMITED, True
        elif status in (503, 529):
            self.code, self.retryable = UPSTREAM_OVERLOADED, True
        elif status >= 500:
            self.code, self.retryable = UPSTREAM_ERROR, True
        else:
            self.code, self.retryable = UPSTREAM_REJECTED, False
        super().__init__(message or f"upstream returned {status}")


class UpstreamUnreachable(UpstreamError):
    """The connection to the provider could not be opened (DNS, refused, connect timeout)."""

    code = UPSTREAM_UNREACHABLE


class UpstreamConnectionReset(UpstreamError):
    """An open connection broke: reset by peer, a TLS error such as bad record MAC, EOF."""

    code = CONNECTION_RESET


class UpstreamTimeout(UpstreamError):
    """No data from the provider for longer than the idle timeout."""

    code = UPSTREAM_TIMEOUT


class UpstreamTruncated(UpstreamError):
    """The provider's stream ended without its own end marker and without an error."""

    code = UPSTREAM_TRUNCATED


class UpstreamMalformed(UpstreamError):
    """The provider sent a chunk that could not be parsed."""

    code = UPSTREAM_MALFORMED
    retryable = False
