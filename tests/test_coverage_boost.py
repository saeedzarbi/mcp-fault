"""Small unit tests targeting previously uncovered branches."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from mcp_fault.cli import main
from mcp_fault.config import ConfigError, FaultConfig, FaultType, emit_deprecation_warnings
from mcp_fault.faults import FaultEngine, RpcContext
from mcp_fault.proxy_stdio import (
    classify_message,
    open_client_stdin,
    stdin_is_pipe_or_socket,
)
from mcp_fault.report import analyze_trace
from mcp_fault.trace import TraceWriter
from mcp_fault.transport import NdjsonFrameCodec


def test_rule_validation_edges():
    with pytest.raises(ConfigError, match="at least one"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bare
    fault: latency
    delay_ms: 1
    match: { method: tools/list }
"""
        )
    with pytest.raises(ConfigError, match="on_call"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: latency
    delay_ms: 1
    match: { method: tools/list }
    on_call: 0
"""
        )
    with pytest.raises(ConfigError, match="every_n"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: latency
    delay_ms: 1
    match: { method: tools/list }
    every_n: 0
"""
        )
    with pytest.raises(ConfigError, match="probability"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: latency
    delay_ms: 1
    match: { method: tools/list }
    probability: 1.5
"""
        )


def test_fault_param_validation():
    with pytest.raises(ConfigError, match="delay_ms"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: latency
    match: { method: tools/list }
    on_call: 1
"""
        )
    with pytest.raises(ConfigError, match="size_kb"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: oversized_output
    match: { method: tools/list }
    on_call: 1
"""
        )
    with pytest.raises(ConfigError, match="drift_mode"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: schema_drift
    match: { method: tools/list }
    on_call: 1
"""
        )
    with pytest.raises(ConfigError, match="phase=request"):
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: bad
    fault: timeout
    phase: response
    match: { method: tools/list }
    on_call: 1
"""
        )


def test_emit_deprecation_and_cli_errors(tmp_path: Path, capsys):
    cfg = FaultConfig.from_yaml(
        """
version: "0.1"
seed: 0
rules:
  - name: t
    fault: timeout
    match: { method: tools/list }
    on_call: 1
"""
    )
    # 0.1 may or may not emit; call for coverage either way
    emit_deprecation_warnings(cfg)

    assert main(["report", str(tmp_path / "missing.jsonl")]) == 2
    bad = tmp_path / "bad.yaml"
    bad.write_text("not: [valid\n", encoding="utf-8")
    assert main(["validate", str(bad)]) == 2
    assert main(["proxy", "--config", str(bad)]) == 2

    policy = tmp_path / "ok.yaml"
    policy.write_text(
        'version: "0.2"\nseed: 1\nrules:\n'
        "  - name: t\n    fault: timeout\n    match: { method: tools/list }\n    on_call: 1\n",
        encoding="utf-8",
    )
    assert main(["proxy", "--config", str(policy)]) == 2  # missing upstream
    assert main(["proxy", "--config", str(policy), "--max-frame-bytes", "0", "--", "true"]) == 2


def test_retry_window_and_trace_context(tmp_path: Path):
    trace = tmp_path / "t.jsonl"
    rows = []
    for i in range(5):
        rows.append(
            json.dumps(
                {
                    "direction": "client_to_upstream",
                    "event": "request",
                    "method": "tools/call",
                    "tool_name": "x",
                    "args_hash": "h",
                    "timestamp": float(i) * 0.1,
                }
            )
        )
    trace.write_text("\n".join(rows) + "\n", encoding="utf-8")
    analysis = analyze_trace(trace, max_retries=2, retry_window_s=1.0)
    assert analysis.retry_loops

    out = tmp_path / "tw.jsonl"
    with TraceWriter(out) as tw:
        assert tw.session_id
    assert out.is_file()


def test_classify_and_codec_and_engine_defaults():
    assert classify_message({"method": "ping", "id": 1}) == "request"
    assert classify_message({"method": "n"}) == "notification"
    assert classify_message({"id": 1, "result": {}}) == "response"
    assert classify_message({}) == "unknown"

    codec = NdjsonFrameCodec()
    assert codec.encode({"a": 1}).endswith(b"\n")

    assert FaultEngine.default_phase(FaultType.TIMEOUT).value == "request"
    engine = FaultEngine(
        FaultConfig.from_yaml(
            """
version: "0.2"
seed: 0
rules:
  - name: p
    fault: jsonrpc_error
    code: -1
    message: m
    match: { method: tools/call, tool_name: t }
    probability: 0.0
"""
        )
    )
    d = engine.evaluate(
        RpcContext(
            method="tools/call",
            tool_name="t",
            arguments={},
            request_id=1,
            direction="client_to_upstream",
        )
    )
    assert d.inject is False


@pytest.mark.asyncio
async def test_open_client_stdin_uses_threaded_when_not_pipe(monkeypatch):
    monkeypatch.setattr("mcp_fault.proxy_stdio.stdin_is_pipe_or_socket", lambda fd=None: False)

    class FakeThread:
        def __init__(self, *a, **k):
            pass

        def start(self):
            return None

    monkeypatch.setattr("mcp_fault.proxy_stdio.threading.Thread", FakeThread)
    monkeypatch.setattr("mcp_fault.proxy_stdio.sys.stdin.fileno", lambda: 0)
    reader = await open_client_stdin()
    assert hasattr(reader, "readline")
    reader.close()


def test_stdin_probe_invalid_fd():
    assert stdin_is_pipe_or_socket(-99999) is False
