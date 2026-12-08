"""The wire format: Server-Sent Events with typed, JSON-encoded payloads.

A stream is::

    event: start   data: {"request_id": "..."}
    event: delta   data: {"text": "..."}          (zero or more)
    : ping                                         (heartbeat comments, any time)
    event: done    data: {"finish_reason": ..., "usage": ..., "text_bytes": N, "text_fnv1a": "..."}
      or
    event: error   data: {"code": ..., "message": ..., "retryable": ..., "partial": ...}

Exactly one of ``done`` or ``error`` ends a stream. A stream that ends without
either is incomplete, whatever the transport said.
"""

from __future__ import annotations

import json
from typing import Any

FNV_OFFSET = 0x811C9DC5
FNV_PRIME = 0x01000193

HEARTBEAT = b": ping\n\n"


def fnv1a_update(state: int, data: bytes) -> int:
    """Feed ``data`` into a running 32-bit FNV-1a hash."""
    for byte in data:
        state = ((state ^ byte) * FNV_PRIME) & 0xFFFFFFFF
    return state


def fnv1a_hex(text: str) -> str:
    """FNV-1a of the UTF-8 bytes of ``text``, as 8 lowercase hex digits."""
    return f"{fnv1a_update(FNV_OFFSET, text.encode('utf-8')):08x}"


class TextTally:
    """Running byte count and checksum of the text that was actually sent."""

    def __init__(self) -> None:
        self.bytes = 0
        self._hash = FNV_OFFSET

    def add(self, text: str) -> None:
        data = text.encode("utf-8")
        self.bytes += len(data)
        self._hash = fnv1a_update(self._hash, data)

    @property
    def hex(self) -> str:
        return f"{self._hash:08x}"


def sse(event: str, data: dict[str, Any]) -> bytes:
    """Encode one event. ``json.dumps`` escapes newlines, so the data is always one line."""
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return f"event: {event}\ndata: {payload}\n\n".encode()
