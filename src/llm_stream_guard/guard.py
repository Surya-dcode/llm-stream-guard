"""Turn a provider's token stream into a framed event stream that always says how it ended.

``guarded_stream`` yields the bytes of an SSE response body. It sends ``start``
first, so the HTTP 200 and the first bytes go out right away, then one
``delta`` per piece of text, heartbeat comments while the upstream is quiet,
and finally exactly one ``done`` or ``error``.

Retry rule: a failed upstream call is retried only if no text has been
forwarded yet and the error is in ``GuardConfig.retry_on`` (connection-level
failures by default). Once text has reached the client a retry would produce a
second, different answer glued onto the first, so the stream ends with an
``error`` that has ``partial: true`` instead.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

from .errors import (
    CONNECTION_LEVEL_CODES,
    INTERNAL_ERROR,
    UpstreamError,
    UpstreamTimeout,
    UpstreamTruncated,
)
from .protocol import HEARTBEAT, TextTally, sse
from .provider import CompletionRequest, Finish, Provider, TextDelta

log = logging.getLogger("llm_stream_guard")


@dataclass(frozen=True)
class GuardConfig:
    max_retries: int = 1
    """Extra upstream attempts allowed before the first token. 0 turns retries off."""
    retry_on: frozenset[str] = CONNECTION_LEVEL_CODES
    """Error codes that may be retried (still only before the first token)."""
    retry_delay: float = 0.25
    """Seconds to wait before a retry."""
    heartbeat_interval: float = 15.0
    """Send a ``: ping`` comment after this many quiet seconds."""
    idle_timeout: float = 30.0
    """Give up when the upstream sends nothing for this long, before or between tokens."""


class _InternalError(UpstreamError):
    code = INTERNAL_ERROR
    retryable = False


_PING = object()


async def _with_timeouts(upstream: AsyncIterator, config: GuardConfig) -> AsyncIterator:
    """Yield the upstream's items, plus ``_PING`` markers while it is quiet.

    Raises ``UpstreamTimeout`` when nothing arrives for ``config.idle_timeout``.
    """
    loop = asyncio.get_running_loop()
    while True:
        pending = asyncio.ensure_future(anext(upstream))
        started = loop.time()
        try:
            while True:
                waited = loop.time() - started
                if waited >= config.idle_timeout:
                    raise UpstreamTimeout(f"no data from upstream for {config.idle_timeout:g} s")
                wait_for = min(config.heartbeat_interval, config.idle_timeout - waited)
                done, _ = await asyncio.wait({pending}, timeout=wait_for)
                if done:
                    break
                if loop.time() - started < config.idle_timeout:
                    yield _PING
        except BaseException:
            pending.cancel()
            await asyncio.wait({pending})
            if not pending.cancelled():
                pending.exception()  # mark it retrieved
            raise
        try:
            item = pending.result()
        except StopAsyncIteration:
            return
        yield item


async def _close(upstream: AsyncIterator) -> None:
    aclose = getattr(upstream, "aclose", None)
    if aclose is None:
        return
    try:
        await aclose()
    except Exception:  # closing a broken connection can fail too; nothing to do about it
        log.debug("error while closing upstream", exc_info=True)


async def guarded_stream(
    provider: Provider,
    request: CompletionRequest,
    config: GuardConfig | None = None,
    request_id: str | None = None,
) -> AsyncIterator[bytes]:
    config = config or GuardConfig()
    request_id = request_id or uuid.uuid4().hex
    yield sse("start", {"request_id": request_id})

    sent = TextTally()
    attempt = 0
    while True:
        attempt += 1
        upstream = provider.stream(request)
        items = _with_timeouts(upstream, config)
        finish: Finish | None = None
        error: UpstreamError | None = None
        try:
            async for item in items:
                if item is _PING:
                    yield HEARTBEAT
                elif isinstance(item, TextDelta):
                    if item.text:
                        sent.add(item.text)
                        yield sse("delta", {"text": item.text})
                elif isinstance(item, Finish):
                    finish = item
                    break
            if finish is None:
                raise UpstreamTruncated("upstream stream ended without an end marker")
        except UpstreamError as exc:
            error = exc
        except Exception:
            log.exception("request %s: unexpected error from the provider", request_id)
            error = _InternalError("internal error while reading the upstream stream")
        finally:
            await items.aclose()
            await _close(upstream)

        if error is None:
            assert finish is not None
            yield sse(
                "done",
                {
                    "finish_reason": finish.reason,
                    "usage": {
                        "input_tokens": finish.input_tokens,
                        "output_tokens": finish.output_tokens,
                    },
                    "text_bytes": sent.bytes,
                    "text_fnv1a": sent.hex,
                    "attempts": attempt,
                },
            )
            return

        partial = sent.bytes > 0
        if not partial and error.code in config.retry_on and attempt <= config.max_retries:
            log.warning(
                "request %s: attempt %d failed before the first token (%s: %s), retrying",
                request_id,
                attempt,
                error.code,
                error.message,
            )
            await asyncio.sleep(config.retry_delay)
            continue

        log.warning(
            "request %s: stream failed on attempt %d (%s: %s), partial=%s",
            request_id,
            attempt,
            error.code,
            error.message,
            partial,
        )
        yield sse(
            "error",
            {
                "code": error.code,
                "message": error.message,
                "retryable": error.retryable,
                "partial": partial,
                "attempts": attempt,
            },
        )
        return
