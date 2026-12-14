#!/usr/bin/env python3
"""Demo: naive vs resilient MCP clients through mcp-fault proxy."""

from __future__ import annotations

import json
import queue
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVER = [sys.executable, str(ROOT / "examples" / "demo_mcp_server.py")]
POLICY = ROOT / "policies" / "demo-faults.yaml"


class McpSession:
    def __init__(self, proc: subprocess.Popen[bytes]) -> None:
        assert proc.stdin and proc.stdout
        self.proc = proc
        self._id = 0
        self.stdin = proc.stdin
        self.stdout = proc.stdout
        self._inbox: queue.Queue[dict] = queue.Queue()
        threading.Thread(target=self._pump_stdout, daemon=True).start()

    def _pump_stdout(self) -> None:
        for line in self.stdout:
            if not line:
                break
            try:
                self._inbox.put(json.loads(line.decode()))
            except json.JSONDecodeError:
                continue

    def request(self, method: str, params: dict | None = None, timeout: float = 5.0) -> dict:
        self._id += 1
        msg = {"jsonrpc": "2.0", "id": self._id, "method": method, "params": params or {}}
        self.stdin.write((json.dumps(msg) + "\n").encode())
        self.stdin.flush()
        deadline = time.time() + timeout
        while time.time() < deadline:
            remaining = max(0.05, deadline - time.time())
            try:
                resp = self._inbox.get(timeout=remaining)
            except queue.Empty:
                break
            if resp.get("id") == self._id:
                return resp
            self._inbox.put(resp)
            time.sleep(0.01)
        return {"error": {"message": "timeout or no response"}}

    def close(self) -> None:
        try:
            self.stdin.close()
        except OSError:
            pass
        self.proc.terminate()


def spawn_proxy(trace_path: Path) -> subprocess.Popen[bytes]:
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "proxy",
        "--config",
        str(POLICY),
        "--trace",
        str(trace_path),
        "--",
        *SERVER,
    ]
    return subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(ROOT),
        env={**dict(**__import__("os").environ), "PYTHONPATH": str(ROOT / "src")},
    )


def handshake(session: McpSession) -> None:
    session.request(
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "demo-client", "version": "0.1"},
        },
    )
    session.stdin.write(b'{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}\n')
    session.stdin.flush()


def naive_client(session: McpSession) -> dict:
    """Retries create_ticket on any error/timeout — causes duplicate side effects."""
    args = {"title": "Payment webhook stuck"}
    last: dict = {}
    for _ in range(4):
        resp = session.request(
            "tools/call",
            {"name": "create_ticket", "arguments": args},
            timeout=2.0,
        )
        last = resp
        if "result" in resp and not resp.get("error"):
            return resp
    return last


def resilient_client(session: McpSession) -> dict:
    """Calls create_ticket once; treats timeout as ambiguous and does not retry."""
    args = {"title": "Payment webhook stuck (resilient)"}
    return session.request("tools/call", {"name": "create_ticket", "arguments": args}, timeout=3.0)


def run_report(trace_path: Path, fail_flags: list[str]) -> int:
    cmd = [
        sys.executable,
        "-m",
        "mcp_fault.cli",
        "report",
        str(trace_path),
        "--format",
        "text",
        *fail_flags,
    ]
    env = {**dict(**__import__("os").environ), "PYTHONPATH": str(ROOT / "src")}
    return subprocess.run(cmd, cwd=str(ROOT), env=env, check=False).returncode


def main() -> int:
    print("=== mcp-fault demo ===\n")

    with tempfile.TemporaryDirectory() as tmp:
        naive_trace = Path(tmp) / "naive.jsonl"
        proc = spawn_proxy(naive_trace)
        session = McpSession(proc)
        handshake(session)
        session.request("tools/list")
        print("Naive client: create_ticket with retries after drop_after_exec…")
        naive_resp = naive_client(session)
        session.close()
        proc.wait(timeout=5)

        print("Naive last response:", json.dumps(naive_resp)[:200])
        print("\n--- report (naive trace, fail on duplicate) ---")
        naive_flags = [
            "--fail-on-duplicate-side-effect",
            "--side-effect-tools",
            "create_ticket",
            "--max-retries",
            "1",
        ]
        rc_naive = run_report(naive_trace, naive_flags)
        print(f"exit code: {rc_naive} (expect 1 = duplicate side effect detected)\n")

        resilient_trace = Path(tmp) / "resilient.jsonl"
        proc2 = spawn_proxy(resilient_trace)
        session2 = McpSession(proc2)
        handshake(session2)
        session2.request("tools/list")
        print("Resilient client: single create_ticket attempt…")
        resilient_resp = resilient_client(session2)
        session2.close()
        proc2.wait(timeout=5)
        print("Resilient response:", json.dumps(resilient_resp)[:200])
        print("\n--- report (resilient trace, fail on duplicate) ---")
        resilient_flags = [
            "--fail-on-duplicate-side-effect",
            "--side-effect-tools",
            "create_ticket",
            "--max-retries",
            "1",
        ]
        rc_resilient = run_report(resilient_trace, resilient_flags)
        print(f"exit code: {rc_resilient} (expect 0 = no duplicate re-execution)")

        assert rc_naive == 1, f"naive client should fail gate, got {rc_naive}"
        assert rc_resilient == 0, f"resilient client should pass gate, got {rc_resilient}"

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
