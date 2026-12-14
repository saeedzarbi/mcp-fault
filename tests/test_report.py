import json
from pathlib import Path

from mcp_fault.report import analyze_trace, ci_failures


def test_duplicate_side_effect_detection(tmp_path: Path):
    trace = tmp_path / "t.jsonl"
    events = [
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_dropped",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
            "injected_fault": "drop_after_exec",
            "upstream_executed": True,
        },
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
        },
        {
            "direction": "upstream_to_client",
            "event": "response_sent",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
            "upstream_executed": True,
        },
    ]
    trace.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    analysis = analyze_trace(trace, max_retries=1)
    assert analysis.duplicate_side_effects
    reasons = ci_failures(
        analysis,
        fail_on_loop=False,
        fail_on_duplicate_side_effect=True,
        max_retries=1,
    )
    assert reasons


def test_retry_loop_ci_gate(tmp_path: Path):
    trace = tmp_path / "t.jsonl"
    rows = []
    for _ in range(6):
        rows.append(
            json.dumps(
                {
                    "direction": "client_to_upstream",
                    "event": "request",
                    "method": "tools/call",
                    "tool_name": "x",
                    "args_hash": "h1",
                }
            )
        )
    trace.write_text("\n".join(rows) + "\n")
    analysis = analyze_trace(trace, max_retries=2)
    assert analysis.retry_loops
    assert ci_failures(
        analysis,
        fail_on_loop=True,
        fail_on_duplicate_side_effect=False,
        max_retries=2,
    )
