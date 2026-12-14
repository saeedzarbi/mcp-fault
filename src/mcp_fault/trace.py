"""Trace schema and JSONL writer."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, TextIO, cast

from mcp_fault import __version__


@dataclass
class TraceEvent:
    timestamp: float
    direction: str
    session_id: str | None = None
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
        out: dict[str, Any] = {}
        for k, v in d.items():
            if v is None or v == {}:
                continue
            # Always keep upstream_executed so timeout traces can assert false.
            if v is False and k != "upstream_executed":
                continue
            out[k] = v
        return out

    @classmethod
    def now(
        cls,
        direction: str,
        **kwargs: Any,
    ) -> TraceEvent:
        return cls(timestamp=time.time(), direction=direction, **kwargs)


class TraceWriter:
    def __init__(
        self,
        path: str | Path | None,
        *,
        append: bool = False,
        session_id: str | None = None,
    ) -> None:
        self._path = Path(path) if path else None
        self._file: TextIO | None = None
        self._append = append
        self.session_id = session_id or uuid.uuid4().hex

    def open(
        self,
        *,
        seed: int | None = None,
        policy_sha256: str | None = None,
        argv: list[str] | None = None,
        side_effect_tools: list[str] | None = None,
    ) -> None:
        if not self._path:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        mode = "a" if self._append else "w"
        fh = cast(TextIO, self._path.open(mode, encoding="utf-8"))
        self._file = fh
        start = {
            "event": "session_start",
            "session_id": self.session_id,
            "seed": seed,
            "policy_sha256": policy_sha256,
            "version": __version__,
            "argv": argv or [],
            "side_effect_tools": list(side_effect_tools or []),
            "ts": time.time(),
        }
        fh.write(json.dumps(start, default=str) + "\n")
        fh.flush()

    def close(self) -> None:
        if self._file:
            self._file.close()
            self._file = None

    def write(self, event: TraceEvent) -> None:
        if not self._file:
            return
        if event.session_id is None:
            event.session_id = self.session_id
        line = json.dumps(event.to_dict(), default=str)
        self._file.write(line + "\n")
        self._file.flush()

    def __enter__(self) -> TraceWriter:
        self.open()
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
