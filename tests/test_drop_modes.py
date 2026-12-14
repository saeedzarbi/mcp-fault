"""drop_after_exec mode coverage and golden seed trace."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "tests" / "fixtures" / "fake_mcp_server.py"
SRC = ROOT / "src"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC) + os.pathsep + env.get("PYTHONPATH", "")
    env["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")
    return env


def _run(policy: Path, payload: bytes, trace: Path) -> tuple[bytes, str, int]:
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "proxy",
        "--config",
        str(policy),
        "--trace",
        str(trace),
        "--seed",
        "7",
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
    out, _err = proc.communicate(input=payload, timeout=15)
    return out, trace.read_text(encoding="utf-8"), int(proc.returncode or 0)


def test_drop_after_exec_error_mode(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 1
rules:
  - name: drop-err
    fault: drop_after_exec
    mode: error
    code: -32099
    message: dropped
    match: { method: tools/call, tool_name: echo }
    on_call: 1
""",
        encoding="utf-8",
    )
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
    ).encode()
    out, text, _rc = _run(policy, payload, tmp_path / "t.jsonl")
    assert b"-32099" in out or b"dropped" in out
    assert "response_dropped" in text
    assert "drop_after_exec" in text


def test_timeout_respond_error(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 1
rules:
  - name: to
    fault: timeout
    timeout_ms: 30
    respond_error: true
    message: timed out
    match: { method: tools/call, tool_name: echo }
    on_call: 1
""",
        encoding="utf-8",
    )
    payload = (
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {"name": "echo", "arguments": {"text": "x"}},
            }
        )
        + "\n"
    ).encode()
    out, text, _rc = _run(policy, payload, tmp_path / "t.jsonl")
    assert b"timed out" in out
    assert "response_timeout" in text
    assert '"upstream_executed": false' in text


def test_same_seed_identical_golden_trace(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 42
rules:
  - name: err
    fault: jsonrpc_error
    code: -1
    message: boom
    match: { method: tools/call, tool_name: echo }
    on_call: 1
""",
        encoding="utf-8",
    )
    payload = (
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "echo", "arguments": {"text": "same"}},
            }
        )
        + "\n"
    ).encode()

    def normalize(text: str) -> list[dict]:
        rows = []
        for line in text.splitlines():
            ev = json.loads(line)
            ev.pop("timestamp", None)
            ev.pop("ts", None)
            ev.pop("session_id", None)
            ev.pop("argv", None)
            rows.append(ev)
        return rows

    _, t1, _ = _run(policy, payload, tmp_path / "a.jsonl")
    _, t2, _ = _run(policy, payload, tmp_path / "b.jsonl")
    assert normalize(t1) == normalize(t2)
