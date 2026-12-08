"""Command line entry point: ``llm-stream-guard serve``."""

from __future__ import annotations

import argparse
import logging
import os

from .guard import GuardConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="llm-stream-guard")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve", help="run the guarded endpoint and the demo page")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--heartbeat-interval", type=float, default=15.0, metavar="SECONDS")
    serve.add_argument("--idle-timeout", type=float, default=30.0, metavar="SECONDS")
    serve.add_argument("--max-retries", type=int, default=1)
    serve.add_argument(
        "--token-delay",
        type=float,
        default=0.03,
        metavar="SECONDS",
        help="fake provider only: pause before each token",
    )
    serve.add_argument(
        "--base-url",
        default=os.environ.get("LLM_STREAM_GUARD_BASE_URL"),
        help="use an OpenAI-compatible server instead of the fake provider",
    )
    serve.add_argument("--model", default=os.environ.get("LLM_STREAM_GUARD_MODEL"))
    serve.add_argument(
        "--api-key-env",
        default="LLM_STREAM_GUARD_API_KEY",
        help="name of the environment variable that holds the API key",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    import uvicorn

    from .app import create_app

    provider = None
    if args.base_url:
        if not args.model:
            raise SystemExit("--model (or LLM_STREAM_GUARD_MODEL) is required with --base-url")
        from .adapters.openai_compatible import OpenAICompatibleProvider

        provider = OpenAICompatibleProvider(
            args.base_url, args.model, api_key=os.environ.get(args.api_key_env)
        )

    config = GuardConfig(
        max_retries=args.max_retries,
        heartbeat_interval=args.heartbeat_interval,
        idle_timeout=args.idle_timeout,
    )
    app = create_app(provider=provider, config=config, fake_token_delay=args.token_delay)
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
