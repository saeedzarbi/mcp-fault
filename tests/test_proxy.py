import asyncio
import json
import sys
from pathlib import Path

import pytest

from mcp_fault.config import FaultConfig
from mcp_fault.proxy_stdio import MemoryWriter, StdioFaultProxy

ROOT = Path(__file__).resolve().parents[1]
SERVER = [sys.executable, str(ROOT / "examples" / "demo_mcp_server.py")]


async def run_proxy_session(
    config_yaml: str,
    script: list[bytes],
    trace_path: Path,
) -> tuple[bytes, Path]:
    trace_path.unlink(missing_ok=True)
    cfg = FaultConfig.from_yaml(config_yaml)
    proxy = StdioFaultProxy(config=cfg, upstream_cmd=SERVER, trace_path=str(trace_path))
    proxy.trace.open()
    out = MemoryWriter()

    upstream = await asyncio.create_subprocess_exec(
        *SERVER,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    assert upstream.stdin and upstream.stdout

    async def feed_client() -> None:
        for line in script:
            await proxy._handle_client_line(line.rstrip(b"\r\n"), upstream.stdin, out)
        upstream.stdin.close()

    async def read_upstream() -> None:
        while True:
            line = await upstream.stdout.readline()
            if not line:
                break
            await proxy._handle_upstream_line(line.rstrip(b"\r\n"), out)

    await asyncio.gather(feed_client(), read_upstream())
    await upstream.wait()
    proxy.trace.close()
    return bytes(out.buf), trace_path


@pytest.mark.asyncio
async def test_jsonrpc_error_fault(tmp_path: Path):
    cfg = """
    version: "0.1"
    seed: 1
    rules:
      - name: e
        fault: jsonrpc_error
        code: -32000
        message: injected
        match: { method: tools/list }
        on_call: 1
    """
    script = [
        b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}',
        b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}',
    ]
    out, _ = await run_proxy_session(cfg, script, tmp_path / "trace.jsonl")
    assert b"injected" in out


@pytest.mark.asyncio
async def test_drop_after_exec_trace(tmp_path: Path):
    cfg = """
    version: "0.1"
    seed: 1
    rules:
      - name: drop
        fault: drop_after_exec
        match: { method: tools/call, tool_name: create_ticket }
        on_call: 1
    """
    script = [
        b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}',
        b'{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_ticket","arguments":{"title":"a"}}}',
    ]
    _, trace = await run_proxy_session(cfg, script, tmp_path / "trace.jsonl")
    text = trace.read_text()
    assert "response_dropped" in text
    assert '"upstream_executed": true' in text


@pytest.mark.asyncio
async def test_schema_drift_on_list(tmp_path: Path):
    cfg = """
    version: "0.1"
    seed: 1
    rules:
      - name: drift
        fault: schema_drift
        drift_mode: add_field
        match: { method: tools/list }
        on_call: 1
    """
    script = [
        b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}',
        b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}',
    ]
    out, _ = await run_proxy_session(cfg, script, tmp_path / "trace.jsonl")
    assert b"unexpectedFaultField" in out


@pytest.mark.asyncio
async def test_malformed_json_fault(tmp_path: Path):
    cfg = """
    version: "0.1"
    seed: 1
    rules:
      - name: bad
        fault: malformed_json
        match: { method: tools/list }
        on_call: 1
    """
    script = [
        b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}',
    ]
    out, _ = await run_proxy_session(cfg, script, tmp_path / "trace.jsonl")
    with pytest.raises(json.JSONDecodeError):
        json.loads(out.decode().strip().split("\n")[-1])


@pytest.mark.asyncio
async def test_oversized_output(tmp_path: Path):
    cfg = """
    version: "0.1"
    seed: 1
    rules:
      - name: big
        fault: oversized_output
        size_kb: 8
        match: { method: tools/call, tool_name: fetch_user }
        on_call: 1
    """
    script = [
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fetch_user","arguments":{"user_id":"u1"}}}',
    ]
    out, _ = await run_proxy_session(cfg, script, tmp_path / "trace.jsonl")
    assert len(out) > 8 * 1024
