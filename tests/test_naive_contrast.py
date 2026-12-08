"""The naive endpoint and client save error text; the guarded ones do not.

The first tests run in-process. The last one starts the example server with
uvicorn and runs the real JS clients against it with Node (skipped without Node).
"""

import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from sse_util import PARAGRAPH, parse_sse, text_of, types

ROOT = Path(__file__).resolve().parent.parent
EXAMPLES = ROOT / "examples"
FAILURES = [
    "error_before_first_token",
    "rate_limit_mid_stream",
    "overloaded_mid_stream",
    "reset_mid_stream",
    "timeout_mid_stream",
    "malformed_chunk",
]


@pytest.fixture
def naive_app(monkeypatch):
    monkeypatch.setenv("LLM_STREAM_GUARD_TOKEN_DELAY", "0")
    monkeypatch.setenv("LLM_STREAM_GUARD_IDLE_TIMEOUT", "0.5")
    spec = importlib.util.spec_from_file_location("naive_server", EXAMPLES / "naive_server.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.app


async def naive_save(client, simulate):
    """What a plain-text client does: if the status is OK, the body is the answer."""
    resp = await client.post("/naive/rewrite", json={"text": PARAGRAPH, "simulate": simulate})
    return resp.text if resp.is_success else PARAGRAPH


async def guarded_save(client, simulate):
    """Save only on a done event; otherwise keep the old value."""
    resp = await client.post("/v1/rewrite/stream", json={"text": PARAGRAPH, "simulate": simulate})
    events = parse_sse(resp.text)
    return text_of(events) if types(events)[-1] == "done" else PARAGRAPH


@pytest.mark.parametrize("simulate", FAILURES)
async def test_naive_client_saves_the_error_and_guarded_client_does_not(naive_app, simulate):
    transport = httpx.ASGITransport(app=naive_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        naive = await naive_save(client, simulate)
        guarded = await guarded_save(client, simulate)
    assert "ERROR:" in naive
    assert guarded == PARAGRAPH


async def test_naive_client_saves_a_truncated_answer_as_if_complete(naive_app):
    transport = httpx.ASGITransport(app=naive_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        full = await naive_save(client, "none")
        cut = await naive_save(client, "truncated")
        guarded = await guarded_save(client, "truncated")
    assert full.startswith(cut) and len(cut) < len(full)
    assert "ERROR" not in cut  # nothing at all tells the naive client it is incomplete
    assert guarded == PARAGRAPH


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_end_to_end_js_clients_against_uvicorn():
    port = _free_port()
    env = {
        **os.environ,
        "LLM_STREAM_GUARD_TOKEN_DELAY": "0.005",
        "LLM_STREAM_GUARD_IDLE_TIMEOUT": "3",
        "LLM_STREAM_GUARD_HEARTBEAT_INTERVAL": "0.5",
    }
    server = subprocess.Popen(
        [sys.executable, str(EXAMPLES / "naive_server.py"), "--port", str(port)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 20
        while True:
            try:
                if httpx.get(f"{base}/health").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            assert time.monotonic() < deadline, "server did not start"
            time.sleep(0.1)

        out = subprocess.run(
            ["node", str(EXAMPLES / "compare_clients.mjs"), base, "--json"],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
    finally:
        server.terminate()
        server.wait(timeout=10)

    result = json.loads(out.stdout)
    runs = {r["scenario"]: r for r in result["runs"]}
    original, reference = result["paragraph"], result["reference"]
    assert reference != original

    for name, r in runs.items():
        # The guarded client only ever holds the old paragraph or the complete rewrite.
        assert r["guarded"]["saved"] in (original, reference), name
        assert "ERROR" not in r["guarded"]["saved"], name

    for name in FAILURES:
        assert "ERROR:" in runs[name]["naive"]["saved"], name
        assert runs[name]["guarded"]["saved"] == original, name
        assert runs[name]["guarded"]["code"], name

    cut = runs["truncated"]["naive"]["saved"]
    assert reference.startswith(cut) and len(cut) < len(reference)
    assert runs["truncated"]["guarded"]["code"] == "upstream_truncated"

    for name in ("none", "reset_before_first_token", "slow_tokens"):
        assert runs[name]["guarded"]["saved"] == reference, name
    assert runs["slow_tokens"]["guarded"]["heartbeats"] >= 3
