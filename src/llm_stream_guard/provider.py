"""The interface every LLM provider adapter implements.

An adapter turns one completion request into an async iterator of
``TextDelta`` items followed by exactly one ``Finish``. If the upstream ends
without its own end marker, the adapter just stops iterating and the guard
reports the stream as truncated. Anything else that goes wrong is raised as an
``UpstreamError`` subclass from ``llm_stream_guard.errors``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class CompletionRequest:
    system: str
    user: str
    max_tokens: int = 1024


@dataclass(frozen=True)
class TextDelta:
    text: str


@dataclass(frozen=True)
class Finish:
    reason: str = "stop"
    input_tokens: int | None = None
    output_tokens: int | None = None


StreamItem = TextDelta | Finish


class Provider(Protocol):
    def stream(self, request: CompletionRequest) -> AsyncIterator[StreamItem]:
        """Start one upstream call. Called again for each retry."""
        ...
