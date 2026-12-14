"""Phase 2/3 review: N5–N7, side-effect fail-open, CLI gates, stdin DEVNULL."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from mcp_fault.cli import main
from mcp_fault.proxy_stdio import stdin_is_pipe_or_socket
from mcp_fault.report import ToolCallStats, TraceAnalysis, analysis_to_jsonable, analyze_trace

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "tests" / "fixtures" / "fake_mcp_server.py"
SRC = ROOT / "src"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC) + os.pathsep + env.get("PYTHONPATH", "")
    env["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")
    return env


def _proxy(
    policy: Path,
    *server_args: str,
    trace: Path | None = None,
    extra: list[str] | None = None,
) -> list[str]:
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "proxy",
        "--config",
        str(policy),
    ]
    if trace is not None:
        cmd.extend(["--trace", str(trace)])
    if extra:
        cmd.extend(extra)
    cmd.append("--")
    cmd.extend([sys.executable, str(FAKE), *server_args])
    return cmd


def _init_and_call_ticket(title: str = "t1", mid: int = 2) -> bytes:
    lines = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "t", "version": "1"},
            },
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
        {
            "jsonrpc": "2.0",
            "id": mid,
            "method": "tools/call",
            "params": {"name": "create_ticket", "arguments": {"title": title}},
        },
    ]
    return ("\n".join(json.dumps(x) for x in lines) + "\n").encode()


def _drop_policy(tmp_path: Path, *, with_side_effects: bool = True) -> Path:
    path = tmp_path / "drop.yaml"
    side = "side_effect_tools:\n  - create_ticket\n" if with_side_effects else ""
    path.write_text(
        f'version: "0.2"\nseed: 1\n{side}rules:\n'
        "  - name: drop-ticket\n"
        "    fault: drop_after_exec\n"
        "    mode: drop\n"
        "    match: { method: tools/call, tool_name: create_ticket }\n"
        "    on_call: 1\n",
        encoding="utf-8",
    )
    return path


def test_report_uses_policy_side_effect_tools_no_cli_flags(tmp_path: Path, capsys):
    """N6: policy side_effect_tools in session_start → report gate without flags."""
    policy = _drop_policy(tmp_path, with_side_effects=True)
    trace = tmp_path / "trace.jsonl"
    # First call dropped; client retries with same args → second execution succeeds.
    payload = (
        _init_and_call_ticket("dup")
        + (
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "create_ticket", "arguments": {"title": "dup"}},
                }
            )
            + "\n"
        ).encode()
    )
    proc = subprocess.Popen(
        _proxy(policy, trace=trace),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    _out, _err = proc.communicate(input=payload, timeout=15)
    assert proc.returncode == 0

    start = json.loads(trace.read_text(encoding="utf-8").splitlines()[0])
    assert start["event"] == "session_start"
    assert "create_ticket" in start["side_effect_tools"]

    rc = main(["report", str(trace), "--fail-on-duplicate-side-effect"])
    captured = capsys.readouterr()
    assert rc == 1
    assert "N=2" in captured.out
    assert "M=1" in captured.out
    assert "create_ticket" in captured.out


def test_report_auto_detected_side_effect_tools(tmp_path: Path, capsys):
    """N6: --auto-side-effect-tools from tools/list annotations feeds the report."""
    policy = _drop_policy(tmp_path, with_side_effects=False)
    trace = tmp_path / "trace.jsonl"
    payload = (
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "t", "version": "1"},
                },
            }
        )
        + "\n"
        + json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})
        + "\n"
        + json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        + "\n"
        + json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "create_ticket", "arguments": {"title": "auto"}},
            }
        )
        + "\n"
        + json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "create_ticket", "arguments": {"title": "auto"}},
            }
        )
        + "\n"
    ).encode()
    proc = subprocess.Popen(
        _proxy(policy, trace=trace, extra=["--auto-side-effect-tools"]),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    proc.communicate(input=payload, timeout=15)

    text = trace.read_text(encoding="utf-8")
    assert "auto_side_effect_tools" in text
    assert "create_ticket" in text

    rc = main(["report", str(trace), "--fail-on-duplicate-side-effect"])
    out = capsys.readouterr().out
    assert rc == 1
    assert "N=2" in out
    assert "M=1" in out


def test_fail_on_duplicate_with_no_side_effect_tools_exits_2(tmp_path: Path, capsys):
    """N6 fail-open: gate with no known tools → exit 2, not silent 0."""
    trace = tmp_path / "t.jsonl"
    trace.write_text(
        json.dumps({"event": "session_start", "session_id": "s1", "side_effect_tools": []})
        + "\n"
        + json.dumps(
            {
                "direction": "client_to_upstream",
                "event": "request",
                "method": "tools/call",
                "tool_name": "x",
                "args_hash": "h",
                "timestamp": 1.0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    rc = main(["report", str(trace), "--fail-on-duplicate-side-effect"])
    err = capsys.readouterr().err
    assert rc == 2
    assert "no side-effect tools" in err.lower() or "side-effect" in err.lower()


def test_stdin_devnull_does_not_hang(tmp_path: Path):
    """N5: stdin=/dev/null (DEVNULL) must EOF cleanly, not hang on connect_read_pipe."""
    policy = tmp_path / "empty.yaml"
    policy.write_text(
        'version: "0.1"\nseed: 1\nrules:\n'
        "  - name: never\n"
        "    fault: jsonrpc_error\n"
        "    code: -1\n"
        '    message: "unused"\n'
        "    match: { method: tools/call, tool_name: __never__ }\n"
        "    on_call: 1\n",
        encoding="utf-8",
    )
    proc = subprocess.Popen(
        _proxy(policy, "--exit-code", "0"),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    rc = proc.wait(timeout=10)
    assert rc == 0


def test_stdin_is_pipe_or_socket_helper(tmp_path: Path):
    """Unit coverage for FIFO/SOCK probe used before connect_read_pipe."""
    # Regular file → False
    f = tmp_path / "f.txt"
    f.write_text("x", encoding="utf-8")
    with f.open("rb") as fh:
        assert stdin_is_pipe_or_socket(fh.fileno()) is False

    # Pipe → True (when OS reports FIFO)
    r, w = os.pipe()
    try:
        mode = os.fstat(r).st_mode
        assert stdin_is_pipe_or_socket(r) is bool(stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode))
    finally:
        os.close(r)
        os.close(w)

    assert stdin_is_pipe_or_socket(-1) is False


def test_report_format_json_and_markdown(tmp_path: Path, capsys):
    """N7: --format json must not crash on tuple keys; markdown works too."""
    trace = tmp_path / "t.jsonl"
    events = [
        {
            "event": "session_start",
            "session_id": "s",
            "side_effect_tools": ["create_ticket"],
        },
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc123",
            "timestamp": 1.0,
            "session_id": "s",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_sent",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc123",
            "upstream_executed": True,
            "upstream_latency_ms": 12.5,
            "timestamp": 1.1,
            "session_id": "s",
        },
    ]
    trace.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

    rc = main(["report", str(trace), "--format", "json"])
    out = capsys.readouterr().out
    assert rc == 0
    data = json.loads(out)
    assert "by_tool_args" in data
    assert "create_ticket|abc123" in data["by_tool_args"]

    rc = main(["report", str(trace), "--format", "markdown"])
    md = capsys.readouterr().out
    assert rc == 0
    assert "| Total requests |" in md


def test_analysis_to_jsonable_serializes_tuple_keys():
    a = TraceAnalysis(
        by_tool_args={("t", "h"): ToolCallStats(tool_name="t", args_hash="h", call_count=1)}
    )
    data = analysis_to_jsonable(a)
    assert "t|h" in data["by_tool_args"]
    json.dumps(data)  # must not raise


def test_tainted_cleared_after_successful_response(tmp_path: Path):
    """After a successful client-visible response, a later legitimate repeat is not flagged."""
    trace = tmp_path / "t.jsonl"
    events = [
        {"event": "session_start", "session_id": "s", "side_effect_tools": ["create_ticket"]},
        # Drop after first exec
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "timestamp": 1.0,
            "session_id": "s",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_dropped",
            "injected_fault": "drop_after_exec",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "upstream_executed": True,
            "timestamp": 1.1,
            "session_id": "s",
        },
        # Retry succeeds (duplicate flagged here)
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "timestamp": 2.0,
            "session_id": "s",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_sent",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "upstream_executed": True,
            "timestamp": 2.1,
            "session_id": "s",
        },
        # Later legitimate repeat should NOT be flagged
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "timestamp": 10.0,
            "session_id": "s",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_sent",
            "tool_name": "create_ticket",
            "args_hash": "h",
            "upstream_executed": True,
            "timestamp": 10.1,
            "session_id": "s",
        },
    ]
    trace.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
    analysis = analyze_trace(trace)
    assert len(analysis.duplicate_side_effects) == 1
    assert analysis.duplicate_side_effects[0]["executions"] == 2


def test_disconnect_mode_exits_3(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 1
rules:
  - name: drop-disc
    fault: drop_after_exec
    mode: disconnect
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
    proc = subprocess.Popen(
        _proxy(policy, trace=tmp_path / "t.jsonl"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    proc.communicate(input=payload, timeout=15)
    assert proc.returncode == 3


def test_seed_reproducibility_ignoring_timestamps(tmp_path: Path):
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

    def run_once(name: str) -> list[dict]:
        trace = tmp_path / name
        proc = subprocess.Popen(
            _proxy(policy, trace=trace, extra=["--seed", "42"]),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(ROOT),
            env=_env(),
        )
        proc.communicate(input=payload, timeout=15)
        rows = []
        for line in trace.read_text(encoding="utf-8").splitlines():
            ev = json.loads(line)
            ev.pop("timestamp", None)
            ev.pop("ts", None)
            ev.pop("session_id", None)
            ev.pop("argv", None)
            rows.append(ev)
        return rows

    assert run_once("a.jsonl") == run_once("b.jsonl")


def test_timeout_never_executed_cli(tmp_path: Path):
    policy = tmp_path / "p.yaml"
    policy.write_text(
        """
version: "0.2"
seed: 1
rules:
  - name: to
    fault: timeout
    timeout_ms: 40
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
    ).encode()
    proc = subprocess.Popen(
        _proxy(policy, trace=trace),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    stdout, _ = proc.communicate(input=payload, timeout=15)
    assert b"result" not in stdout
    text = trace.read_text(encoding="utf-8")
    assert "response_timeout" in text
    assert '"upstream_executed": false' in text or '"upstream_executed":false' in text


def test_drop_error_mode_cli(tmp_path: Path):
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
    trace = tmp_path / "t.jsonl"
    proc = subprocess.Popen(
        _proxy(policy, trace=trace),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    out, _ = proc.communicate(input=payload, timeout=15)
    assert b"-32099" in out or b"dropped" in out
    assert "response_dropped" in trace.read_text(encoding="utf-8")


@pytest.mark.skipif(sys.platform == "win32", reason="os._exit path on Windows")
def test_corrupt_line_warns_once(tmp_path: Path, capsys):
    trace = tmp_path / "t.jsonl"
    trace.write_text("NOT_JSON\n", encoding="utf-8")
    analyze_trace(trace)
    err = capsys.readouterr().err
    assert err.count("corrupt") == 1 or err.count("skipping") == 1
