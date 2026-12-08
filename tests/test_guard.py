import asyncio
from dataclasses import replace

import pytest

from llm_stream_guard import CompletionRequest, FailurePlan, FakeProvider, Finish, TextDelta
from llm_stream_guard.errors import RATE_LIMITED, UpstreamError
from llm_stream_guard.fake import rewrite
from llm_stream_guard.guard import guarded_stream
from llm_stream_guard.protocol import fnv1a_hex
from sse_util import FAST, PARAGRAPH, run_guard, text_of, types

EXPECTED = rewrite(PARAGRAPH)


async def test_clean_stream_is_start_deltas_done():
    provider = FakeProvider()
    events = await run_guard(provider)
    assert events[0].type == "start" and events[0].data["request_id"]
    assert events[-1].type == "done"
    assert set(types(events[1:-1])) == {"delta"}
    assert text_of(events) == EXPECTED
    assert provider.calls == 1 and provider.closed == 1


async def test_done_carries_the_byte_length_and_checksum_of_what_was_sent():
    events = await run_guard(FakeProvider())
    done = events[-1].data
    assert "🥞" in EXPECTED and "é" in EXPECTED  # multi-byte characters are counted as bytes
    assert done["text_bytes"] == len(EXPECTED.encode("utf-8"))
    assert done["text_bytes"] > len(EXPECTED)
    assert done["text_fnv1a"] == fnv1a_hex(EXPECTED)
    assert done["finish_reason"] == "stop"
    assert done["usage"]["output_tokens"] == len(types(events)) - 2
    assert done["attempts"] == 1


@pytest.mark.parametrize(
    ("plan", "code", "partial", "retryable", "deltas"),
    [
        (FailurePlan("status", 0, status=529), "upstream_overloaded", False, True, 0),
        (FailurePlan("status", 0, status=400), "upstream_rejected", False, False, 0),
        (FailurePlan("status", 5, status=429), "rate_limited", True, True, 5),
        (FailurePlan("status", 5, status=500), "upstream_error", True, True, 5),
        (FailurePlan("reset", 5), "connection_reset", True, True, 5),
        (FailurePlan("timeout", 5), "upstream_timeout", True, True, 5),
        (FailurePlan("truncate", 5), "upstream_truncated", True, True, 5),
        (FailurePlan("truncate", 0), "upstream_truncated", False, True, 0),
        (FailurePlan("malformed", 5), "upstream_malformed", True, False, 5),
    ],
)
async def test_each_failure_ends_with_one_error_event(plan, code, partial, retryable, deltas):
    provider = FakeProvider(plan)
    config = replace(FAST, idle_timeout=0.3)
    events = await run_guard(provider, config)
    assert types(events) == ["start"] + ["delta"] * deltas + ["error"]
    err = events[-1].data
    assert err["code"] == code
    assert err["partial"] is partial
    assert err["retryable"] is retryable
    assert err["message"]
    assert provider.calls == 1, "status, truncation and partial failures are never retried"
    assert provider.closed == 1


async def test_tls_reset_before_first_token_is_retried_and_succeeds():
    provider = FakeProvider(FailurePlan("reset", 0, attempts=1))
    events = await run_guard(provider)
    assert types(events)[-1] == "done"
    assert "error" not in types(events)
    assert text_of(events) == EXPECTED  # nothing duplicated
    assert events[-1].data["attempts"] == 2
    assert provider.calls == 2 and provider.closed == 2


async def test_timeout_before_first_token_is_retried():
    provider = FakeProvider(FailurePlan("timeout", 0, attempts=1))
    events = await run_guard(provider, replace(FAST, idle_timeout=0.2))
    assert types(events)[-1] == "done"
    assert events[-1].data["attempts"] == 2


async def test_retries_stop_after_max_retries():
    provider = FakeProvider(FailurePlan("reset", 0))  # fails every time
    events = await run_guard(provider, replace(FAST, max_retries=3))
    assert types(events) == ["start", "error"]
    assert events[-1].data["code"] == "connection_reset"
    assert events[-1].data["partial"] is False
    assert events[-1].data["attempts"] == 4
    assert provider.calls == 4


async def test_max_retries_zero_turns_retries_off():
    provider = FakeProvider(FailurePlan("reset", 0, attempts=1))
    events = await run_guard(provider, replace(FAST, max_retries=0))
    assert types(events) == ["start", "error"]
    assert provider.calls == 1


async def test_never_retries_once_text_was_sent():
    provider = FakeProvider(FailurePlan("reset", 3))
    events = await run_guard(provider, replace(FAST, max_retries=5))
    assert types(events) == ["start", "delta", "delta", "delta", "error"]
    assert events[-1].data["partial"] is True
    assert provider.calls == 1


async def test_status_errors_are_not_retried_by_default_but_can_be():
    plan = FailurePlan("status", 0, status=429, attempts=1)
    provider = FakeProvider(plan)
    events = await run_guard(provider)
    assert events[-1].data["code"] == RATE_LIMITED and provider.calls == 1

    provider = FakeProvider(plan)
    config = replace(FAST, retry_on=FAST.retry_on | {RATE_LIMITED})
    events = await run_guard(provider, config)
    assert events[-1].type == "done" and provider.calls == 2


async def test_heartbeats_fill_a_pause_and_the_stream_still_finishes():
    provider = FakeProvider(FailurePlan("slow", 3, stall=0.45))
    config = replace(FAST, heartbeat_interval=0.1, idle_timeout=2.0)
    events = await run_guard(provider, config)
    seq = types(events)
    assert seq[:4] == ["start", "delta", "delta", "delta"]
    beats = seq.count("heartbeat")
    assert 2 <= beats <= 4  # at most stall / interval
    assert seq[4 : 4 + beats] == ["heartbeat"] * beats  # all of them during the pause
    assert seq[-1] == "done"
    assert text_of(events) == EXPECTED


async def test_no_heartbeats_when_tokens_keep_coming():
    events = await run_guard(FakeProvider(token_delay=0.01), replace(FAST, heartbeat_interval=0.5))
    assert "heartbeat" not in types(events)


async def test_heartbeats_continue_until_the_idle_timeout():
    provider = FakeProvider(FailurePlan("timeout", 2))
    config = replace(FAST, heartbeat_interval=0.05, idle_timeout=0.3)
    events = await run_guard(provider, config)
    seq = types(events)
    assert seq[:3] == ["start", "delta", "delta"]
    assert seq[-1] == "error" and events[-1].data["code"] == "upstream_timeout"
    assert 2 <= seq.count("heartbeat") <= 5


async def test_client_disconnect_closes_the_upstream():
    provider = FakeProvider(token_delay=0.01)
    stream = guarded_stream(provider, CompletionRequest("s", PARAGRAPH), FAST)
    seen = []
    async for chunk in stream:
        seen.append(chunk)
        if b"event: delta" in chunk:
            break
    await stream.aclose()
    assert provider.calls == 1 and provider.closed == 1


class BuggyProvider:
    async def stream(self, request):
        yield TextDelta("Hello")
        raise ValueError("secret internal detail")


async def test_unexpected_exceptions_become_internal_error_without_details():
    events = await run_guard(BuggyProvider())
    err = events[-1].data
    assert err["code"] == "internal_error"
    assert err["partial"] is True and err["retryable"] is False
    assert "secret" not in err["message"]


class EmptyDeltaProvider:
    async def stream(self, request):
        yield TextDelta("")
        yield TextDelta("a")
        yield TextDelta("")
        yield Finish()


async def test_empty_deltas_are_not_forwarded():
    events = await run_guard(EmptyDeltaProvider())
    assert types(events) == ["start", "delta", "done"]


class CustomError(UpstreamError):
    code = "quota_exhausted"
    retryable = False


class CustomErrorProvider:
    async def stream(self, request):
        raise CustomError("monthly quota used up")
        yield  # pragma: no cover


async def test_adapters_can_define_their_own_codes():
    events = await run_guard(CustomErrorProvider())
    assert events[-1].data["code"] == "quota_exhausted"


async def test_many_streams_at_once_do_not_interfere():
    plans = [FailurePlan(), FailurePlan("reset", 4), FailurePlan("reset", 0, attempts=1)] * 10
    results = await asyncio.gather(*(run_guard(FakeProvider(p)) for p in plans))
    for plan, events in zip(plans, results, strict=True):
        if plan.kind == "reset" and plan.after_tokens == 4:
            assert types(events)[-1] == "error"
        else:
            assert types(events)[-1] == "done" and text_of(events) == EXPECTED
