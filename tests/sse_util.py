"""Test helpers: run the guard and parse what it sends."""

from __future__ import annotations

import json
from dataclasses import dataclass

from llm_stream_guard import CompletionRequest, GuardConfig, guarded_stream

PARAGRAPH = (
    "In order to make a decision about the new delivery schedule, the team basically needs "
    "to look at a large number of customer complaints. At this point in time the warehouse "
    "is able to ship about 400 orders a day, which is really not enough due to the fact that "
    "the holiday rush starts next week. The café orders 🥞 go out first."
)

FAST = GuardConfig(retry_delay=0, heartbeat_interval=5.0, idle_timeout=5.0)


@dataclass
class Event:
    type: str
    data: dict


def parse_sse(body: str) -> list[Event]:
    """Parse the server's own output (LF line endings, one data line per event)."""
    events = []
    for block in body.split("\n\n"):
        if not block:
            continue
        if block.startswith(":"):
            events.append(Event("heartbeat", {}))
            continue
        fields = dict(line.split(": ", 1) for line in block.split("\n"))
        events.append(Event(fields["event"], json.loads(fields["data"])))
    return events


async def run_guard(provider, config: GuardConfig = FAST, text: str = PARAGRAPH) -> list[Event]:
    body = b""
    async for chunk in guarded_stream(provider, CompletionRequest("system", text), config):
        body += chunk
    return parse_sse(body.decode("utf-8"))


def types(events: list[Event]) -> list[str]:
    return [e.type for e in events]


def text_of(events: list[Event]) -> str:
    return "".join(e.data["text"] for e in events if e.type == "delta")
