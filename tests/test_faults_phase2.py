"""Phase 2 fault semantics tests."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from mcp_fault.config import FaultConfig, FaultPhase, FaultType
from mcp_fault.fault_apply import malformed_json_bytes
from mcp_fault.faults import FaultEngine, RpcContext

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "tests" / "fixtures" / "fake_mcp_server.py"
SRC = ROOT / "src"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC) + os.pathsep + env.get("PYTHONPATH", "")
    env["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")
    return env


def test_timeout_never_executes_upstream(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 1
rules:
  - name: to
    fault: timeout
    timeout_ms: 50
    match: { method: tools/call, tool_name: echo }
    on_call: 1
""",
        encoding="utf-8",
    )
    trace = tmp_path / "t.jsonl"
    payload = (
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "echo", "arguments": {"text": "x"}},
            }
        )
        + "\n"
    )
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "proxy",
        "--config",
        str(policy),
        "--trace",
        str(trace),
        "--",
        sys.executable,
        str(FAKE),
    ]
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    stdout, _ = proc.communicate(input=payload.encode(), timeout=10)
    assert b"result" not in stdout  # no response by default
    text = trace.read_text(encoding="utf-8")
    assert "response_timeout" in text
    assert '"upstream_executed": false' in text or '"upstream_executed":false' in text


def test_malformed_json_keeps_id():
    msg = {"jsonrpc": "2.0", "id": 42, "result": {"content": [{"type": "text", "text": "hi"}]}}
    broken = malformed_json_bytes(msg, truncate_at=40)
    assert b'"id":42' in broken
    assert not broken.endswith(b"}")


def test_same_seed_identical_decisions():
    yaml = """
version: "0.2"
seed: 99
rules:
  - name: maybe
    fault: jsonrpc_error
    code: -1
    message: boom
    match: { method: tools/call, tool_name: fetch_user }
    probability: 0.5
"""
    cfg = FaultConfig.from_yaml(yaml)
    ctx = RpcContext(
        method="tools/call",
        tool_name="fetch_user",
        arguments={"user_id": "1"},
        request_id=1,
        direction="client_to_upstream",
    )

    def seq() -> list[bool]:
        engine = FaultEngine(cfg)
        return [engine.evaluate(ctx).inject for _ in range(20)]

    assert seq() == seq()


def test_default_phases():
    assert FaultEngine.default_phase(FaultType.TIMEOUT) == FaultPhase.REQUEST
    assert FaultEngine.default_phase(FaultType.LATENCY) == FaultPhase.RESPONSE
    assert FaultEngine.default_phase(FaultType.DROP_AFTER_EXEC) == FaultPhase.RESPONSE


def test_counters_advance_for_all_matching_rules():
    cfg = FaultConfig.from_yaml(
        """
version: "0.2"
seed: 0
rules:
  - name: first
    fault: jsonrpc_error
    code: -1
    message: a
    match: { method: tools/call, tool_name: echo }
    on_call: 99
  - name: second
    fault: jsonrpc_error
    code: -2
    message: b
    match: { method: tools/call, tool_name: echo }
    on_call: 1
"""
    )
    engine = FaultEngine(cfg)
    ctx = RpcContext(
        method="tools/call",
        tool_name="echo",
        arguments={},
        request_id=1,
        direction="client_to_upstream",
    )
    d = engine.evaluate(ctx)
    assert d.inject and d.rule and d.rule.name == "second"
    assert engine._match_counts["first"] == 1
    assert engine._match_counts["second"] == 1
