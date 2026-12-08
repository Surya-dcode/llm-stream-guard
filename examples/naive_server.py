"""The guarded app plus a naive plain-text endpoint, to compare the two.

``POST /naive/rewrite`` does what many streaming endpoints do: it sends the
model's text as ``text/plain`` and, when the upstream fails part way, writes the
error message into the same body. The HTTP status is already 200 by then, so
the client cannot tell the error text from the answer.

Run it with ``python examples/naive_server.py`` and open http://127.0.0.1:8000.
The demo page then offers a "naive client" option next to the guarded one.
"""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path

from fastapi.responses import FileResponse, StreamingResponse

from llm_stream_guard.app import SYSTEM_PROMPT, RewriteBody, create_app
from llm_stream_guard.guard import GuardConfig
from llm_stream_guard.provider import CompletionRequest, TextDelta

HERE = Path(__file__).parent


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


IDLE_TIMEOUT = _env_float("LLM_STREAM_GUARD_IDLE_TIMEOUT", 30.0)

app = create_app(
    config=GuardConfig(
        heartbeat_interval=_env_float("LLM_STREAM_GUARD_HEARTBEAT_INTERVAL", 15.0),
        idle_timeout=IDLE_TIMEOUT,
    ),
    fake_token_delay=_env_float("LLM_STREAM_GUARD_TOKEN_DELAY", 0.03),
)
app.state.naive_enabled = True


@app.post("/naive/rewrite")
async def naive_rewrite(body: RewriteBody) -> StreamingResponse:
    provider = app.state.provider_for(body)
    request = CompletionRequest(system=SYSTEM_PROMPT, user=body.text)

    async def text_chunks():
        upstream = provider.stream(request)
        try:
            while True:
                # The usual read timeout from an HTTP client library.
                item = await asyncio.wait_for(anext(upstream), timeout=IDLE_TIMEOUT)
                if isinstance(item, TextDelta):
                    yield item.text.encode()
        except StopAsyncIteration:
            pass
        except TimeoutError:
            yield b"\n\nERROR: upstream timed out"
        except Exception as exc:
            yield f"\n\nERROR: {exc}".encode()
        finally:
            await upstream.aclose()

    return StreamingResponse(text_chunks(), media_type="text/plain; charset=utf-8")


@app.get("/examples/naive_client.js", include_in_schema=False)
async def naive_client_js() -> FileResponse:
    return FileResponse(HERE / "naive_client.js", media_type="text/javascript")


if __name__ == "__main__":
    import uvicorn

    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    uvicorn.run(app, host=args.host, port=args.port)
