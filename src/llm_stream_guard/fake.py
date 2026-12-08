"""A fake LLM provider with failures you can switch on.

It "rewrites" the user text with a few fixed edits (collapse whitespace, drop
filler words, shorten wordy phrases) and streams the result one word at a time.
The output is deterministic, so tests can compare it exactly.

Each token goes through a JSON encode and decode step, the way a real adapter
parses provider chunks, so the malformed-chunk failure fails for a real reason.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass

from .errors import UpstreamConnectionReset, UpstreamMalformed, UpstreamStatusError
from .provider import CompletionRequest, Finish, StreamItem, TextDelta

_EDITS = [
    (r"\bin order to\b", "to"),
    (r"\bat this point in time\b", "now"),
    (r"\bdue to the fact that\b", "because"),
    (r"\ba large number of\b", "many"),
    (r"\bis able to\b", "can"),
    (r"\bmake a decision\b", "decide"),
    (r"\b(very|really|basically|actually) ", ""),
]

TLS_RESET_MESSAGE = "[SSL: DECRYPTION_FAILED_OR_BAD_RECORD_MAC] decryption failed or bad record mac"


def rewrite(text: str) -> str:
    out = " ".join(text.split())
    for pattern, replacement in _EDITS:
        out = re.sub(pattern, replacement, out, flags=re.IGNORECASE)
    return out or "(nothing to rewrite)"


def tokenize(text: str) -> list[str]:
    """Split into word tokens that keep their leading whitespace, so they join back exactly."""
    return re.findall(r"\s*\S+", text)


@dataclass(frozen=True)
class FailurePlan:
    """What should go wrong, and when.

    ``kind`` is one of ``none``, ``status``, ``reset``, ``timeout``, ``truncate``,
    ``malformed`` or ``slow``. The failure fires just before token number
    ``after_tokens`` would be sent (0 means before the first token). ``attempts``
    is how many calls fail before the provider starts behaving; ``None`` means
    every call fails.
    """

    kind: str = "none"
    after_tokens: int = 0
    status: int = 529
    attempts: int | None = None
    stall: float = 0.0


@dataclass(frozen=True)
class Scenario:
    plan: FailurePlan
    label: str


SCENARIOS: dict[str, Scenario] = {
    "none": Scenario(FailurePlan(), "No failure"),
    "error_before_first_token": Scenario(
        FailurePlan("status", 0, 529), "Provider overloaded (529) before any text"
    ),
    "rate_limit_mid_stream": Scenario(
        FailurePlan("status", 12, 429), "Rate limited (429) after 12 tokens"
    ),
    "overloaded_mid_stream": Scenario(
        FailurePlan("status", 12, 529), "Provider overloaded (529) after 12 tokens"
    ),
    "reset_before_first_token": Scenario(
        FailurePlan("reset", 0, attempts=1),
        "TLS reset before any text, once (the server retries)",
    ),
    "reset_mid_stream": Scenario(
        FailurePlan("reset", 12), "TLS reset (bad record MAC) after 12 tokens"
    ),
    "slow_tokens": Scenario(
        FailurePlan("slow", 6, stall=2.5), "Slow: a 2.5 s pause after 6 tokens, then finishes"
    ),
    "timeout_mid_stream": Scenario(
        FailurePlan("timeout", 8), "Provider stops sending after 8 tokens"
    ),
    "truncated": Scenario(
        FailurePlan("truncate", 10), "Stream ends after 10 tokens with no error and no end marker"
    ),
    "malformed_chunk": Scenario(FailurePlan("malformed", 8), "Unparseable chunk after 8 tokens"),
}


def _decode_chunk(raw: str) -> str:
    try:
        return json.loads(raw)["text"]
    except (ValueError, KeyError, TypeError) as exc:
        raise UpstreamMalformed(f"could not parse upstream chunk {raw[:40]!r}: {exc}") from exc


class FakeProvider:
    def __init__(self, plan: FailurePlan | None = None, token_delay: float = 0.0):
        self.plan = plan or FailurePlan()
        self.token_delay = token_delay
        self.calls = 0
        self.closed = 0

    async def stream(self, request: CompletionRequest) -> AsyncIterator[StreamItem]:
        self.calls += 1
        attempt = self.calls
        plan = self.plan
        failing = plan.kind != "none" and (plan.attempts is None or attempt <= plan.attempts)
        tokens = tokenize(rewrite(request.user))
        fire_at = min(plan.after_tokens, len(tokens))
        try:
            for i in range(len(tokens) + 1):
                if failing and i == fire_at:
                    if plan.kind == "status":
                        reason = "rate limit exceeded" if plan.status == 429 else "overloaded"
                        raise UpstreamStatusError(
                            plan.status, f"upstream returned {plan.status} ({reason})"
                        )
                    if plan.kind == "reset":
                        raise UpstreamConnectionReset(TLS_RESET_MESSAGE)
                    if plan.kind == "timeout":
                        await asyncio.sleep(3600)
                    if plan.kind == "truncate":
                        return
                    if plan.kind == "malformed":
                        _decode_chunk('{"text": "' + tokens[min(i, len(tokens) - 1)][:3])
                    if plan.kind == "slow":
                        await asyncio.sleep(plan.stall)
                if i == len(tokens):
                    break
                await asyncio.sleep(self.token_delay)
                yield TextDelta(_decode_chunk(json.dumps({"text": tokens[i]})))
            yield Finish(
                "stop",
                input_tokens=len(tokenize(request.system + " " + request.user)),
                output_tokens=len(tokens),
            )
        finally:
            self.closed += 1
