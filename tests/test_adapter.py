"""The optional OpenAI-compatible adapter, against a mocked HTTP transport."""

import json
import ssl

import httpx
import pytest

from llm_stream_guard import CompletionRequest, Finish, TextDelta
from llm_stream_guard.adapters.openai_compatible import OpenAICompatibleProvider
from llm_stream_guard.errors import UpstreamError
from sse_util import FAST, run_guard, text_of, types


def chunk(content=None, finish=None, usage=None):
    body = {
        "choices": [{"delta": {"content": content} if content else {}, "finish_reason": finish}]
    }
    if usage:
        body = {"choices": [], "usage": usage}
    return f"data: {json.dumps(body)}\n\n".encode()


GOOD = [
    chunk("Hello"),
    chunk(", wörld"),
    chunk(finish="stop"),
    chunk(usage={"prompt_tokens": 12, "completion_tokens": 3}),
    b"data: [DONE]\n\n",
]


class Body(httpx.AsyncByteStream):
    """Response body that sends ``parts`` and then raises ``error`` (if any)."""

    def __init__(self, parts, error=None):
        self.parts = parts
        self.error = error

    async def __aiter__(self):
        for part in self.parts:
            yield part
        if self.error is not None:
            raise self.error


def provider_with(handler) -> tuple[OpenAICompatibleProvider, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def wrapped(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(wrapped))
    provider = OpenAICompatibleProvider(
        "http://llm.test/v1/", "test-model", api_key="k-123", client=client
    )
    return provider, seen


def streaming(parts, error=None, status=200):
    return lambda request: httpx.Response(
        status, headers={"content-type": "text/event-stream"}, stream=Body(parts, error)
    )


async def collect(provider):
    return [item async for item in provider.stream(CompletionRequest("sys", "user text", 50))]


async def test_maps_a_normal_stream_and_sends_the_right_request():
    provider, seen = provider_with(streaming(GOOD))
    items = await collect(provider)
    assert items == [TextDelta("Hello"), TextDelta(", wörld"), Finish("stop", 12, 3)]
    req = seen[0]
    assert str(req.url) == "http://llm.test/v1/chat/completions"
    assert req.headers["authorization"] == "Bearer k-123"
    body = json.loads(req.content)
    assert body["stream"] is True and body["model"] == "test-model" and body["max_tokens"] == 50
    assert [m["role"] for m in body["messages"]] == ["system", "user"]


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (429, "rate_limited"),
        (529, "upstream_overloaded"),
        (502, "upstream_error"),
        (401, "upstream_rejected"),
    ],
)
async def test_http_status_before_the_stream(status, code):
    provider, _ = provider_with(
        lambda r: httpx.Response(status, json={"error": {"message": "nope"}})
    )
    with pytest.raises(UpstreamError) as info:
        await collect(provider)
    assert info.value.code == code
    assert "nope" in info.value.message


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (httpx.ReadError("connection reset by peer"), "connection_reset"),
        (httpx.RemoteProtocolError("peer closed connection"), "connection_reset"),
        (
            ssl.SSLError(1, "[SSL: DECRYPTION_FAILED_OR_BAD_RECORD_MAC] bad record mac"),
            "connection_reset",
        ),
        (httpx.ReadTimeout("timed out"), "upstream_timeout"),
    ],
)
async def test_mid_stream_transport_errors_through_the_guard(error, code):
    provider, seen = provider_with(streaming(GOOD[:2], error=error))
    events = await run_guard(provider)
    assert types(events) == ["start", "delta", "delta", "error"]
    assert events[-1].data["code"] == code
    assert events[-1].data["partial"] is True
    assert text_of(events) == "Hello, wörld"
    assert len(seen) == 1


async def test_a_body_without_done_marker_is_reported_as_truncated():
    provider, _ = provider_with(streaming(GOOD[:3]))
    events = await run_guard(provider)
    assert events[-1].type == "error"
    assert events[-1].data["code"] == "upstream_truncated"


async def test_an_error_object_inside_a_200_stream():
    parts = [chunk("Hi"), b'data: {"error": {"type": "overloaded_error", "message": "busy"}}\n\n']
    provider, _ = provider_with(streaming(parts))
    events = await run_guard(provider)
    assert events[-1].data["code"] == "upstream_overloaded"
    assert "busy" in events[-1].data["message"]


async def test_a_malformed_chunk():
    provider, _ = provider_with(streaming([chunk("Hi"), b'data: {"choices": [\n\n']))
    events = await run_guard(provider)
    assert events[-1].data["code"] == "upstream_malformed"


async def test_connect_errors_are_retried_by_the_guard():
    attempts = []

    def handler(request):
        attempts.append(request)
        if len(attempts) == 1:
            raise httpx.ConnectError("connection refused")
        return streaming(GOOD)(request)

    provider, _ = provider_with(handler)
    events = await run_guard(provider, FAST)
    assert types(events)[-1] == "done"
    assert events[-1].data["attempts"] == 2
    assert text_of(events) == "Hello, wörld"
