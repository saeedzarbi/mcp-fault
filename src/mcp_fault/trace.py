"""Trace schema and JSONL writer."""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, TextIO


@dataclass
class TraceEvent:
    timestamp: float
    direction: str
    jsonrpc_id: Any = None
    method: str | None = None
    tool_name: str | None = None
    args_hash: str | None = None
    upstream_latency_ms: float | None = None
    injected_fault: str | None = None
    fault_rule: str | None = None
    upstream_executed: bool = False
    event: str = "frame"
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return {k: v for k, v in d.items() if v is not None and v != {} and v is not False}

    @classmethod
    def now(
        cls,
        direction: str,
        **kwargs: Any,
    ) -> TraceEvent:
        return cls(timestamp=time.time(), direction=direction, **kwargs)


class TraceWriter:
    def __init__(self, path: str | Path | None) -> None:
        self._path = Path(path) if path else None
        self._file: TextIO | None = None

    def open(self) -> None:
        if self._path:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._file = self._path.open("a", encoding="utf-8")

    def close(self) -> None:
        if self._file:
            self._file.close()
            self._file = None

    def write(self, event: TraceEvent) -> None:
        if not self._file:
            return
        line = json.dumps(event.to_dict(), default=str)
        self._file.write(line + "\n")
        self._file.flush()

    def __enter__(self) -> TraceWriter:
        self.open()
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
