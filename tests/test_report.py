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
            "timestamp": 1.0,
        },
        {
            "direction": "upstream_to_client",
            "event": "response_dropped",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
            "injected_fault": "drop_after_exec",
            "upstream_executed": True,
            "timestamp": 1.1,
        },
        {
            "direction": "client_to_upstream",
            "event": "request",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
            "timestamp": 2.0,
        },
        {
            "direction": "upstream_to_client",
            "event": "response_sent",
            "method": "tools/call",
            "tool_name": "create_ticket",
            "args_hash": "abc",
            "upstream_executed": True,
            "timestamp": 2.1,
        },
    ]
    trace.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    analysis = analyze_trace(trace, max_retries=1, side_effect_tools={"create_ticket"})
    assert analysis.duplicate_side_effects
    dup = analysis.duplicate_side_effects[0]
    assert dup["executions"] == 2
    assert dup["responses_seen"] == 1
    reasons = ci_failures(
        analysis,
        fail_on_loop=False,
        fail_on_duplicate_side_effect=True,
        max_retries=1,
    )
    assert reasons


def test_read_only_repeats_not_duplicate(tmp_path: Path):
    trace = tmp_path / "t.jsonl"
    events = []
    for i in range(2):
        events.append(
            {
                "direction": "client_to_upstream",
                "event": "request",
                "method": "tools/call",
                "tool_name": "fetch_user",
                "args_hash": "h1",
                "timestamp": float(i),
            }
        )
        events.append(
            {
                "direction": "upstream_to_client",
                "event": "response_sent",
                "method": "tools/call",
                "tool_name": "fetch_user",
                "args_hash": "h1",
                "upstream_executed": True,
                "timestamp": float(i) + 0.1,
            }
        )
    trace.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    analysis = analyze_trace(trace, side_effect_tools={"create_ticket"})
    assert not analysis.duplicate_side_effects
    assert (
        ci_failures(
            analysis,
            fail_on_loop=False,
            fail_on_duplicate_side_effect=True,
            max_retries=3,
        )
        == []
    )


def test_retry_loop_ci_gate(tmp_path: Path):
    trace = tmp_path / "t.jsonl"
    rows = []
    for i in range(6):
        rows.append(
            json.dumps(
                {
                    "direction": "client_to_upstream",
                    "event": "request",
                    "method": "tools/call",
                    "tool_name": "x",
                    "args_hash": "h1",
                    "timestamp": float(i),
                }
            )
        )
    trace.write_text("\n".join(rows) + "\n")
    analysis = analyze_trace(trace, max_retries=2, retry_window_s=60.0)
    assert analysis.retry_loops
    assert ci_failures(
        analysis,
        fail_on_loop=True,
        fail_on_duplicate_side_effect=False,
        max_retries=2,
    )


def test_corrupt_line_warns_no_crash(tmp_path: Path, capsys):
    trace = tmp_path / "t.jsonl"
    trace.write_text(
        '{"direction":"client_to_upstream","event":"request","method":"tools/list"}\n'
        "NOT_JSON\n"
        '{"direction":"client_to_upstream","event":"request","method":"tools/list"}\n',
        encoding="utf-8",
    )
    analysis = analyze_trace(trace)
    assert analysis.total_requests == 2
    err = capsys.readouterr().err
    assert "corrupt" in err.lower() or "skipping" in err.lower()
