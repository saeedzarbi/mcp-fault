"""Resilience analyzer and CI gate from trace.jsonl."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class ToolCallStats:
    tool_name: str
    args_hash: str
    call_count: int = 0
    errors: int = 0
    upstream_executed_count: int = 0
    latencies_ms: list[float] = field(default_factory=list)


@dataclass
class TraceAnalysis:
    total_requests: int = 0
    fault_injections: int = 0
    tools_call_requests: int = 0
    error_responses: int = 0
    drop_after_exec_events: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    by_tool_args: dict[tuple[str, str], ToolCallStats] = field(default_factory=dict)
    retry_loops: list[dict[str, Any]] = field(default_factory=list)
    duplicate_side_effects: list[dict[str, Any]] = field(default_factory=list)
    max_retries_exceeded: list[dict[str, Any]] = field(default_factory=list)


def load_trace_events(path: str | Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            events.append(json.loads(line))
    return events


def analyze_trace(path: str | Path, max_retries: int = 3) -> TraceAnalysis:
    events = load_trace_events(path)
    analysis = TraceAnalysis()

    seen_drop_hashes: set[tuple[str, str]] = set()

    for ev in events:
        direction = ev.get("direction")
        event_type = ev.get("event", "frame")

        if direction == "client_to_upstream" and event_type == "request":
            analysis.total_requests += 1
            if ev.get("injected_fault"):
                analysis.fault_injections += 1
            if ev.get("method") == "tools/call":
                analysis.tools_call_requests += 1
                tool = ev.get("tool_name") or ""
                ah = ev.get("args_hash") or ""
                key = (tool, ah)
                stats = analysis.by_tool_args.setdefault(
                    key, ToolCallStats(tool_name=tool, args_hash=ah)
                )
                stats.call_count += 1

        if direction == "upstream_to_client":
            if ev.get("upstream_latency_ms") is not None:
                analysis.latencies_ms.append(float(ev["upstream_latency_ms"]))
                tool = ev.get("tool_name")
                ah = ev.get("args_hash")
                if tool and ah:
                    key = (tool, ah)
                    stats = analysis.by_tool_args.setdefault(
                        key, ToolCallStats(tool_name=tool, args_hash=ah)
                    )
                    stats.latencies_ms.append(float(ev["upstream_latency_ms"]))

            if ev.get("upstream_executed"):
                tool = ev.get("tool_name") or ""
                ah = ev.get("args_hash") or ""
                key = (tool, ah)
                stats = analysis.by_tool_args.setdefault(
                    key, ToolCallStats(tool_name=tool, args_hash=ah)
                )
                stats.upstream_executed_count += 1

            dropped = ev.get("event") == "response_dropped"
            if ev.get("injected_fault") == "drop_after_exec" and dropped:
                analysis.drop_after_exec_events += 1
                tool = ev.get("tool_name") or ""
                ah = ev.get("args_hash") or ""
                if tool and ah:
                    key = (tool, ah)
                    if key in seen_drop_hashes:
                        analysis.duplicate_side_effects.append(
                            {
                                "tool_name": tool,
                                "args_hash": ah,
                                "reason": "re-execution after drop_after_exec with same args_hash",
                            }
                        )
                    seen_drop_hashes.add(key)

            if event_type == "response_sent" and ev.get("detail", {}).get("error"):
                analysis.error_responses += 1

    for (tool, ah), stats in analysis.by_tool_args.items():
        if stats.call_count > max_retries + 1:
            analysis.max_retries_exceeded.append(
                {
                    "tool_name": tool,
                    "args_hash": ah,
                    "call_count": stats.call_count,
                    "max_retries": max_retries,
                }
            )
        if stats.call_count > 1 and stats.upstream_executed_count > 1:
            dup = {
                "tool_name": tool,
                "args_hash": ah,
                "upstream_executed_count": stats.upstream_executed_count,
                "call_count": stats.call_count,
            }
            if dup not in analysis.duplicate_side_effects:
                analysis.duplicate_side_effects.append(dup)

        if stats.call_count >= max_retries + 2:
            analysis.retry_loops.append(
                {
                    "tool_name": tool,
                    "args_hash": ah,
                    "call_count": stats.call_count,
                }
            )

    return analysis


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    k = (len(ordered) - 1) * p
    f = int(k)
    c = min(f + 1, len(ordered) - 1)
    if f == c:
        return ordered[f]
    return ordered[f] + (ordered[c] - ordered[f]) * (k - f)


def format_text(analysis: TraceAnalysis, max_retries: int) -> str:
    lines = [
        "mcp-fault trace report",
        "========================",
        f"Total requests:        {analysis.total_requests}",
        f"Fault injections:      {analysis.fault_injections}",
        f"tools/call requests:   {analysis.tools_call_requests}",
        f"drop_after_exec drops: {analysis.drop_after_exec_events}",
    ]
    p50 = percentile(analysis.latencies_ms, 0.5)
    p95 = percentile(analysis.latencies_ms, 0.95)
    if p50 is not None:
        lines.append(f"Upstream latency p50:  {p50:.2f} ms")
    if p95 is not None:
        lines.append(f"Upstream latency p95:  {p95:.2f} ms")

    if analysis.retry_loops:
        lines.append("")
        lines.append("Retry loops detected:")
        for r in analysis.retry_loops:
            lines.append(f"  - {r['tool_name']} ({r['args_hash'][:12]}…): {r['call_count']} calls")

    if analysis.duplicate_side_effects:
        lines.append("")
        lines.append("Duplicate side effects:")
        for d in analysis.duplicate_side_effects:
            lines.append(
                f"  - {d['tool_name']} ({d.get('args_hash', '')[:12]}…): "
                f"{d.get('upstream_executed_count', d.get('reason', 'duplicate'))}"
            )

    if analysis.max_retries_exceeded:
        lines.append("")
        lines.append(f"Calls exceeding max_retries ({max_retries}):")
        for m in analysis.max_retries_exceeded:
            lines.append(f"  - {m['tool_name']}: {m['call_count']} calls")

    return "\n".join(lines) + "\n"


def format_markdown(analysis: TraceAnalysis, max_retries: int) -> str:
    p50 = percentile(analysis.latencies_ms, 0.5)
    p95 = percentile(analysis.latencies_ms, 0.95)
    md = [
        "# mcp-fault trace report",
        "",
        "| Metric | Value |",
        "|--------|-------|",
        f"| Total requests | {analysis.total_requests} |",
        f"| Fault injections | {analysis.fault_injections} |",
        f"| tools/call requests | {analysis.tools_call_requests} |",
        f"| drop_after_exec | {analysis.drop_after_exec_events} |",
    ]
    if p50 is not None:
        md.append(f"| Latency p50 (ms) | {p50:.2f} |")
    if p95 is not None:
        md.append(f"| Latency p95 (ms) | {p95:.2f} |")
    md.append("")
    if analysis.retry_loops:
        md.append("## Retry loops")
        for r in analysis.retry_loops:
            md.append(f"- `{r['tool_name']}` — {r['call_count']} calls")
        md.append("")
    if analysis.duplicate_side_effects:
        md.append("## Duplicate side effects")
        for d in analysis.duplicate_side_effects:
            md.append(f"- `{d['tool_name']}` — {d}")
        md.append("")
    return "\n".join(md) + "\n"


def ci_failures(
    analysis: TraceAnalysis,
    *,
    fail_on_loop: bool,
    fail_on_duplicate_side_effect: bool,
    max_retries: int,
) -> list[str]:
    reasons: list[str] = []
    if fail_on_loop and analysis.retry_loops:
        reasons.append(f"retry loops detected ({len(analysis.retry_loops)})")
    if fail_on_duplicate_side_effect and analysis.duplicate_side_effects:
        reasons.append(f"duplicate side effects ({len(analysis.duplicate_side_effects)})")
    if analysis.max_retries_exceeded:
        reasons.append(f"calls exceeded max_retries={max_retries}")
    return reasons
