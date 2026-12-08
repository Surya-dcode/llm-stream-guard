"""FastAPI app: the guarded streaming endpoint and the demo page."""

from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .fake import SCENARIOS, FakeProvider
from .guard import GuardConfig, guarded_stream
from .provider import CompletionRequest, Provider

STATIC_DIR = Path(__file__).parent / "static"

SYSTEM_PROMPT = (
    "Rewrite the user's paragraph so it is clearer and shorter. Keep the meaning. "
    "Reply with the rewritten paragraph only."
)

# Ask proxies not to buffer or cache the stream (X-Accel-Buffering is read by nginx).
SSE_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}


class RewriteBody(BaseModel):
    text: str = Field(min_length=1, max_length=20_000)
    simulate: str | None = Field(
        default=None, description="Name of a fake-provider failure scenario (fake provider only)."
    )


def create_app(
    provider: Provider | None = None,
    config: GuardConfig | None = None,
    fake_token_delay: float = 0.03,
) -> FastAPI:
    """Build the app.

    With ``provider=None`` every request gets its own ``FakeProvider`` and may pick
    a failure scenario with ``simulate``. With a real provider, ``simulate`` is
    refused.
    """
    config = config or GuardConfig()
    app = FastAPI(title="llm-stream-guard")
    app.state.guard_config = config
    app.state.naive_enabled = False

    def provider_for(body: RewriteBody) -> Provider:
        if provider is not None:
            if body.simulate not in (None, "none"):
                raise HTTPException(400, "simulate only works with the fake provider")
            return provider
        name = body.simulate or "none"
        if name not in SCENARIOS:
            raise HTTPException(422, f"unknown scenario {name!r}")
        return FakeProvider(SCENARIOS[name].plan, token_delay=fake_token_delay)

    app.state.provider_for = provider_for

    @app.post("/v1/rewrite/stream")
    async def rewrite_stream(body: RewriteBody) -> StreamingResponse:
        upstream = provider_for(body)
        request = CompletionRequest(system=SYSTEM_PROMPT, user=body.text)
        return StreamingResponse(
            guarded_stream(upstream, request, config),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    @app.get("/api/demo-config")
    async def demo_config() -> dict:
        return {
            "simulate": provider is None,
            "scenarios": [{"id": key, "label": s.label} for key, s in SCENARIOS.items()],
            "naive": app.state.naive_enabled,
        }

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    return app
