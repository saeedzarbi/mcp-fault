"""Transport abstractions for MCP framing (stdio today; HTTP later)."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Any


class FrameCodec(ABC):
    """Encode/decode MCP JSON-RPC frames on a byte stream."""

    @abstractmethod
    def encode(self, message: dict[str, Any]) -> bytes:
        ...

    @abstractmethod
    def decode_line(self, line: bytes) -> dict[str, Any]:
        ...


class NdjsonFrameCodec(FrameCodec):
    """Newline-delimited JSON (stdio MCP default)."""

    def encode(self, message: dict[str, Any]) -> bytes:
        return (json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8")

    def decode_line(self, line: bytes) -> dict[str, Any]:
        return json.loads(line.decode("utf-8"))


DEFAULT_CODEC = NdjsonFrameCodec()