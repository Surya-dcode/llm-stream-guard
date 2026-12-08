import asyncio

import httpx

from llm_stream_guard import SCENARIOS, FakeProvider, GuardConfig
from llm_stream_guard.app import create_app
from llm_stream_guard.fake import rewrite
from sse_util import PARAGRAPH, parse_sse, text_of, types

EXPECTED = rewrite(PARAGRAPH)


def client_for(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def post(client, simulate=None, text=PARAGRAPH):
    resp = await client.post("/v1/rewrite/stream", json={"text": text, "simulate": simulate})
    return resp


async def test_stream_endpoint_sends_an_event_stream():
    async with client_for(create_app(fake_token_delay=0)) as client:
        resp = await post(client)
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    assert resp.headers["cache-control"] == "no-cache"
    assert resp.headers["x-accel-buffering"] == "no"
    events = parse_sse(resp.text)
    assert types(events)[0] == "start" and types(events)[-1] == "done"
    assert text_of(events) == EXPECTED


async def test_a_mid_stream_failure_still_has_status_200_but_ends_in_error():
    async with client_for(create_app(fake_token_delay=0)) as client:
        resp = await post(client, "rate_limit_mid_stream")
    assert resp.status_code == 200  # the status was sent before the failure happened
    events = parse_sse(resp.text)
    assert types(events)[-1] == "error"
    assert events[-1].data["code"] == "rate_limited"
    assert events[-1].data["partial"] is True


EXPECTED_OUTCOME = {
    "none": ("done", None),
    "error_before_first_token": ("error", "upstream_overloaded"),
    "rate_limit_mid_stream": ("error", "rate_limited"),
    "overloaded_mid_stream": ("error", "upstream_overloaded"),
    "reset_before_first_token": ("done", None),
    "reset_mid_stream": ("error", "connection_reset"),
    "slow_tokens": ("done", None),
    "timeout_mid_stream": ("error", "upstream_timeout"),
    "truncated": ("error", "upstream_truncated"),
    "malformed_chunk": ("error", "upstream_malformed"),
}


async def test_every_demo_scenario_does_what_its_label_says():
    assert set(EXPECTED_OUTCOME) == set(SCENARIOS)
    config = GuardConfig(retry_delay=0, heartbeat_interval=0.5, idle_timeout=3.0)
    async with client_for(create_app(config=config, fake_token_delay=0)) as client:
        responses = await asyncio.gather(*(post(client, name) for name in SCENARIOS))
    for name, resp in zip(SCENARIOS, responses, strict=True):
        events = parse_sse(resp.text)
        last, code = EXPECTED_OUTCOME[name]
        assert resp.status_code == 200, name
        assert types(events)[-1] == last, name
        assert types(events).count("done") + types(events).count("error") == 1, name
        if code:
            assert events[-1].data["code"] == code, name
        else:
            assert text_of(events) == EXPECTED, name
        if name == "slow_tokens":
            assert types(events).count("heartbeat") >= 3, name


async def test_unknown_scenario_is_a_422_before_streaming():
    async with client_for(create_app()) as client:
        resp = await post(client, "no_such_thing")
    assert resp.status_code == 422
    assert "unknown scenario" in resp.json()["detail"]


async def test_empty_text_is_rejected():
    async with client_for(create_app()) as client:
        resp = await post(client, text="")
    assert resp.status_code == 422


async def test_simulate_is_refused_with_a_real_provider():
    app = create_app(provider=FakeProvider())
    async with client_for(app) as client:
        refused = await post(client, "rate_limit_mid_stream")
        allowed = await post(client)
        config = (await client.get("/api/demo-config")).json()
    assert refused.status_code == 400
    assert allowed.status_code == 200
    assert config["simulate"] is False


async def test_demo_page_and_client_module_are_served():
    async with client_for(create_app()) as client:
        page = await client.get("/")
        js = await client.get("/static/js/stream-guard.js")
        config = (await client.get("/api/demo-config")).json()
        health = (await client.get("/health")).json()
    assert page.status_code == 200 and "Rewrite this paragraph" in page.text
    assert js.status_code == 200 and "export async function commitOnDone" in js.text
    assert [s["id"] for s in config["scenarios"]] == list(SCENARIOS)
    assert config["naive"] is False
    assert health == {"status": "ok"}
