"""Policy SHA covers full config; auto-side-effect warning + annotations."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from mcp_fault.config import FaultConfig
from mcp_fault.proxy_stdio import StdioFaultProxy
from mcp_fault.trace import TraceWriter

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "tests" / "fixtures" / "fake_mcp_server.py"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")
    return env


def test_policy_sha256_includes_rule_params():
    a = FaultConfig.from_yaml(
        """
version: "0.2"
seed: 1
rules:
  - name: slow
    fault: latency
    delay_ms: 100
    match: { method: tools/list }
    on_call: 1
"""
    )
    b = FaultConfig.from_yaml(
        """
version: "0.2"
seed: 1
rules:
  - name: slow
    fault: latency
    delay_ms: 999
    match: { method: tools/list }
    on_call: 1
"""
    )
    assert a.sha256() != b.sha256()
    assert a.to_canonical()["rules"][0]["delay_ms"] == 100
    assert b.to_canonical()["rules"][0]["delay_ms"] == 999


def test_policy_sha256_stable():
    cfg = FaultConfig.from_yaml(
        """
version: "0.2"
seed: 7
side_effect_tools: [create_ticket]
rules:
  - name: drop
    fault: drop_after_exec
    mode: drop
    match: { method: tools/call, tool_name: create_ticket }
    on_call: 1
"""
    )
    assert cfg.sha256() == cfg.sha256()
    assert len(cfg.sha256()) == 64


def test_auto_side_effect_warns_when_no_annotations(tmp_path: Path, capsys):
    # echo/slow/large have no side-effect annotations; create_ticket does in fake server.
    # Use a server tools/list that returns only echo — strip via empty policy + custom ingest.
    cfg = FaultConfig.from_yaml(
        """
version: "0.2"
seed: 1
rules:
  - name: never
    fault: jsonrpc_error
    code: -1
    message: unused
    match: { method: tools/call, tool_name: __never__ }
    on_call: 1
"""
    )
    proxy = StdioFaultProxy(
        config=cfg,
        upstream_cmd=[sys.executable, "-c", "pass"],
        auto_side_effect_tools=True,
        trace_path=str(tmp_path / "t.jsonl"),
    )
    proxy.trace = TraceWriter(None)
    proxy._ingest_tools_list_side_effects(
        {
            "tools": [
                {
                    "name": "echo",
                    "annotations": {"readOnlyHint": True, "idempotentHint": True},
                }
            ]
        }
    )
    err = capsys.readouterr().err
    assert "no tools matched" in err
    # Second call should not warn again
    proxy._ingest_tools_list_side_effects(
        {
            "tools": [
                {
                    "name": "echo",
                    "annotations": {"readOnlyHint": True, "idempotentHint": True},
                }
            ]
        }
    )
    assert "no tools matched" not in capsys.readouterr().err


def test_session_start_records_full_policy_sha(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 3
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
    cfg = FaultConfig.from_yaml_path(policy)
    expected = cfg.sha256()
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
    ).encode()
    proc = subprocess.Popen(
        [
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
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    proc.communicate(input=payload, timeout=15)
    start = json.loads(trace.read_text(encoding="utf-8").splitlines()[0])
    assert start["policy_sha256"] == expected
