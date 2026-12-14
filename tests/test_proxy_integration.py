"""Integration tests: real mcp-fault proxy CLI against a fake MCP server."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "tests" / "fixtures" / "fake_mcp_server.py"


def _env() -> dict[str, str]:
    env = dict(os.environ)
    # Prefer the editable install; avoid PYTHONPATH=src so coverage paths match
    # and we do not trigger "module previously imported, but not measured".
    env.pop("PYTHONPATH", None)
    # Ensure proxy CLI subprocesses record coverage (see coverage.process_startup).
    env["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")
    return env


def _empty_policy(tmp_path: Path) -> Path:
    path = tmp_path / "empty.yaml"
    path.write_text(
        'version: "0.1"\nseed: 1\nrules:\n'
        "  - name: never\n"
        "    fault: jsonrpc_error\n"
        "    code: -1\n"
        '    message: "unused"\n'
        "    match: { method: tools/call, tool_name: __never__ }\n"
        "    on_call: 1\n",
        encoding="utf-8",
    )
    return path


def _latency_policy(tmp_path: Path, tool: str, delay_ms: int) -> Path:
    path = tmp_path / "latency.yaml"
    path.write_text(
        f'version: "0.1"\nseed: 1\nrules:\n'
        f"  - name: slow-{tool}\n"
        f"    fault: latency\n"
        f"    delay_ms: {delay_ms}\n"
        f"    match: {{ method: tools/call, tool_name: {tool} }}\n"
        f"    on_call: 1\n",
        encoding="utf-8",
    )
    return path


def _proxy_cmd(policy: Path, *server_args: str, trace: Path | None = None) -> list[str]:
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
    cmd.append("--")
    cmd.extend([sys.executable, str(FAKE), *server_args])
    return cmd


def _readline(proc: subprocess.Popen[bytes], timeout: float = 5.0) -> bytes:
    assert proc.stdout is not None
    deadline = time.time() + timeout
    # stdout is a buffered pipe; use a small polling loop via peek is unavailable —
    # rely on blocking read with process liveness check.
    while time.time() < deadline:
        if proc.poll() is not None and not proc.stdout.readable():
            break
        line = proc.stdout.readline()
        if line:
            return line
        time.sleep(0.01)
    raise TimeoutError("no line from proxy")


def _request(
    proc: subprocess.Popen[bytes], mid: int, method: str, params: dict | None = None
) -> None:
    assert proc.stdin is not None
    msg = {"jsonrpc": "2.0", "id": mid, "method": method, "params": params or {}}
    proc.stdin.write((json.dumps(msg) + "\n").encode())
    proc.stdin.flush()


def test_client_eof_exits_with_child_exit_code(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    proc = subprocess.Popen(
        _proxy_cmd(policy, "--exit-code", "0"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin and proc.stdout
    _request(
        proc,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    line = _readline(proc)
    assert b"fake-mcp-server" in line
    proc.stdin.close()
    rc = proc.wait(timeout=10)
    assert rc == 0


def test_server_crash_ends_proxy(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    proc = subprocess.Popen(
        _proxy_cmd(policy, "--crash-on-init", "--exit-code", "7"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin
    _request(
        proc,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    rc = proc.wait(timeout=10)
    assert rc == 7


def test_one_megabyte_tool_result_passes(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    proc = subprocess.Popen(
        _proxy_cmd(policy),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin and proc.stdout
    _request(
        proc,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    _readline(proc)
    _request(proc, 2, "tools/call", {"name": "large", "arguments": {"size_kb": 1024}})
    # Large frame: read until we get id=2
    deadline = time.time() + 30
    got = b""
    while time.time() < deadline:
        chunk = proc.stdout.readline()
        if not chunk:
            break
        got = chunk
        try:
            msg = json.loads(chunk)
        except json.JSONDecodeError:
            continue
        if msg.get("id") == 2:
            text = msg["result"]["content"][0]["text"]
            assert len(text) == 1024 * 1024
            proc.stdin.close()
            proc.wait(timeout=10)
            return
    proc.kill()
    raise AssertionError(f"did not receive 1MB result, last={got[:80]!r}")


def test_server_sampling_while_pending_same_id(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    trace = tmp_path / "trace.jsonl"
    proc = subprocess.Popen(
        _proxy_cmd(policy, "--sampling-on-call", trace=trace),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin and proc.stdout
    _request(
        proc,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    _readline(proc)
    # Client request id=42; server will emit sampling with the same id, then the result.
    _request(proc, 42, "tools/call", {"name": "echo", "arguments": {"text": "hi"}})

    messages: list[dict] = []
    deadline = time.time() + 10
    while time.time() < deadline and len(messages) < 2:
        line = proc.stdout.readline()
        if not line:
            break
        messages.append(json.loads(line))

    assert any(m.get("method") == "sampling/createMessage" and m.get("id") == 42 for m in messages)
    assert any("result" in m and m.get("id") == 42 for m in messages)

    # Sampling must be traced as server_request and must not prevent the real response.
    text = trace.read_text(encoding="utf-8")
    assert "server_request" in text
    assert "sampling/createMessage" in text

    proc.stdin.close()
    proc.wait(timeout=10)


def test_latency_on_a_does_not_delay_b(tmp_path: Path):
    policy = _latency_policy(tmp_path, "slow", delay_ms=1500)
    proc = subprocess.Popen(
        _proxy_cmd(policy),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin and proc.stdout
    _request(
        proc,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    _readline(proc)

    # Fire slow (latency-faulted) then echo quickly.
    _request(proc, 10, "tools/call", {"name": "slow", "arguments": {"delay_ms": 0}})
    time.sleep(0.05)
    t0 = time.perf_counter()
    _request(proc, 11, "tools/call", {"name": "echo", "arguments": {"text": "fast"}})

    # Echo (id=11) should arrive well before the 1.5s latency on id=10 completes.
    deadline = time.time() + 5
    echo_latency = None
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        msg = json.loads(line)
        if msg.get("id") == 11:
            echo_latency = time.perf_counter() - t0
            break

    proc.stdin.close()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()

    assert echo_latency is not None, "echo response never arrived"
    assert echo_latency < 1.0, f"echo blocked by latency fault: {echo_latency:.3f}s"


def test_server_stderr_visible(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    marker = "UPSTREAM_STDERR_MARKER_42"
    init = (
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
    )
    proc = subprocess.Popen(
        _proxy_cmd(policy, "--stderr-message", marker),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    _stdout, stderr = proc.communicate(input=init.encode(), timeout=10)
    assert marker.encode() in stderr


def test_immediate_client_eof_delivers_response(tmp_path: Path):
    """printf-style: one request then stdin EOF with no sleep — response must arrive."""
    policy = _empty_policy(tmp_path)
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
    )
    proc = subprocess.Popen(
        _proxy_cmd(policy, "--exit-code", "0"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    stdout, _stderr = proc.communicate(input=payload.encode(), timeout=10)
    assert b"fake-mcp-server" in stdout
    assert proc.returncode == 0


def test_stdin_from_regular_file(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    req = tmp_path / "req.txt"
    req.write_text(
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
        + "\n",
        encoding="utf-8",
    )
    with req.open("rb") as stdin_file:
        proc = subprocess.Popen(
            _proxy_cmd(policy, "--exit-code", "0"),
            stdin=stdin_file,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(ROOT),
            env=_env(),
        )
        stdout, stderr = proc.communicate(timeout=10)
    assert b"Pipe transport is for pipes/sockets only" not in stderr
    assert b"fake-mcp-server" in stdout
    assert proc.returncode == 0


def test_batch_array_input_does_not_crash(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    trace = tmp_path / "trace.jsonl"
    proc = subprocess.Popen(
        _proxy_cmd(policy, trace=trace),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    assert proc.stdin and proc.stdout
    # Non-object JSON-RPC batch
    proc.stdin.write(
        b'[{"jsonrpc":"2.0","id":1,"method":"ping"},{"jsonrpc":"2.0","id":2,"method":"pong"}]\n'
    )
    proc.stdin.flush()
    time.sleep(0.2)
    _request(
        proc,
        3,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "t", "version": "1"},
        },
    )
    line = _readline(proc, timeout=10)
    assert b"fake-mcp-server" in line
    proc.stdin.close()
    rc = proc.wait(timeout=10)
    assert rc == 0
    text = trace.read_text(encoding="utf-8")
    assert "non_object_message" in text


def test_quiet_server_stderr_drops_output(tmp_path: Path):
    policy = _empty_policy(tmp_path)
    marker = "SHOULD_BE_QUIET"
    init = (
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
    )
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "proxy",
        "--config",
        str(policy),
        "--quiet-server-stderr",
        "--",
        sys.executable,
        str(FAKE),
        "--stderr-message",
        marker,
    ]
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env=_env(),
    )
    _stdout, stderr = proc.communicate(input=init.encode(), timeout=10)
    assert marker.encode() not in stderr
