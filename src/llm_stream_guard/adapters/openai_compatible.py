"""Optional adapter for any server that speaks the OpenAI-compatible chat completions API.

Many hosted and self-hosted model servers accept ``POST {base_url}/chat/completions``
with ``"stream": true`` and answer with SSE lines of the form
``data: {"choices": [{"delta": {"content": "..."}}]}`` ending in ``data: [DONE]``.
This adapter maps that stream, and the ways it breaks, onto the guard's
provider interface. Requires ``pip install -e ".[http]"``.
"""

from __future__ import annotations

import json
import ssl
from collections.abc import AsyncIterator

import httpx

from ..errors import (
    UpstreamConnectionReset,
    UpstreamError,
    UpstreamMalformed,
    UpstreamStatusError,
    UpstreamTimeout,
    UpstreamUnreachable,
)
from ..provider import CompletionRequest, Finish, StreamItem, TextDelta


def _in_stream_error(err: object) -> UpstreamError:
    """Some servers report failures as a JSON error object inside a 200 stream."""
    if isinstance(err, dict):
        kind = f"{err.get('type', '')} {err.get('code', '')}".lower()
        message = str(err.get("message") or kind.strip() or "error")
    else:
        kind, message = str(err).lower(), str(err)
    message = f"error inside the upstream stream: {message}"
    if "rate" in kind:
        return UpstreamStatusError(429, message)
    if "overload" in kind:
        return UpstreamStatusError(529, message)
    return UpstreamError(message)


class OpenAICompatibleProvider:
    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str | None = None,
        client: httpx.AsyncClient | None = None,
        connect_timeout: float = 10.0,
    ):
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.model = model
        self.api_key = api_key
        self._client = client
        # No read timeout here: the guard enforces its own idle timeout between chunks.
        self._timeout = httpx.Timeout(connect=connect_timeout, read=None, write=30.0, pool=30.0)

    async def stream(self, request: CompletionRequest) -> AsyncIterator[StreamItem]:
        body = {
            "model": self.model,
            "stream": True,
            "stream_options": {"include_usage": True},
            "max_tokens": request.max_tokens,
            "messages": [
                {"role": "system", "content": request.system},
                {"role": "user", "content": request.user},
            ],
        }
        headers = {"Accept": "text/event-stream"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        client = self._client or httpx.AsyncClient(timeout=self._timeout)
        try:
            async with client.stream("POST", self.url, json=body, headers=headers) as resp:
                if resp.status_code >= 400:
                    detail = (await resp.aread())[:300].decode("utf-8", "replace").strip()
                    raise UpstreamStatusError(
                        resp.status_code, f"upstream returned {resp.status_code}: {detail}"
                    )
                finish_reason = None
                usage: dict = {}
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        yield Finish(
                            finish_reason or "stop",
                            usage.get("prompt_tokens"),
                            usage.get("completion_tokens"),
                        )
                        return
                    try:
                        chunk = json.loads(data)
                    except ValueError as exc:
                        raise UpstreamMalformed(
                            f"could not parse upstream chunk {data[:40]!r}"
                        ) from exc
                    if not isinstance(chunk, dict):
                        raise UpstreamMalformed(f"unexpected upstream chunk {data[:40]!r}")
                    if chunk.get("error"):
                        raise _in_stream_error(chunk["error"])
                    usage = chunk.get("usage") or usage
                    for choice in chunk.get("choices") or []:
                        content = (choice.get("delta") or {}).get("content")
                        if content:
                            yield TextDelta(content)
                        finish_reason = choice.get("finish_reason") or finish_reason
                # The body ended without [DONE]: stop here and the guard reports truncation.
        except httpx.ConnectTimeout as exc:
            raise UpstreamUnreachable(f"connect timeout: {exc}") from exc
        except httpx.ConnectError as exc:
            raise UpstreamUnreachable(f"could not connect: {exc}") from exc
        except httpx.TimeoutException as exc:
            raise UpstreamTimeout(f"upstream timed out: {exc}") from exc
        except (httpx.ReadError, httpx.RemoteProtocolError, httpx.WriteError) as exc:
            raise UpstreamConnectionReset(f"connection lost: {exc}") from exc
        except ssl.SSLError as exc:
            raise UpstreamConnectionReset(f"TLS error: {exc}") from exc
        finally:
            if self._client is None:
                await client.aclose()
