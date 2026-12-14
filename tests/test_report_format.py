from mcp_fault.report import TraceAnalysis, ci_failures, format_markdown, format_text, percentile


def test_percentile_and_formats():
    assert percentile([], 0.5) is None
    assert percentile([1.0, 2.0, 3.0], 0.5) == 2.0
    analysis = TraceAnalysis(
        total_requests=2,
        fault_injections=1,
        tools_call_requests=1,
        drop_after_exec_events=1,
        error_responses=1,
        latencies_ms=[10.0, 20.0],
        retry_loops=[{"tool_name": "t", "args_hash": "abcdef123456", "call_count": 5}],
        duplicate_side_effects=[
            {
                "tool_name": "create_ticket",
                "args_hash": "abcdef123456",
                "executions": 2,
                "responses_seen": 1,
                "time_gap_s": 0.5,
            }
        ],
    )
    text = format_text(analysis, 3)
    assert "Retry loops" in text
    assert "Duplicate side effects" in text
    md = format_markdown(analysis, 3)
    assert "| Total requests | 2 |" in md
    assert "Retry loops" in md
    assert ci_failures(
        analysis,
        fail_on_loop=True,
        fail_on_duplicate_side_effect=True,
        max_retries=3,
    )
