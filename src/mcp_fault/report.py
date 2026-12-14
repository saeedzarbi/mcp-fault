"""Resilience analyzer and CI gate from trace.jsonl."""

from __future__ import annotations

import json
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class ToolCallStats:
    tool_name: str
    args_hash: str
    call_count: int = 0
    errors: int = 0
    upstream_executed_count: int = 0
    client_responses: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    timestamps: list[float] = field(default_factory=list)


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
    session_ids: list[str] = field(default_factory=list)
    side_effect_tools: list[str] = field(default_factory=list)


def load_trace_events(path: str | Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as e:
        raise OSError(f"cannot read trace file: {e}") from e
    for lineno, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError as e:
            print(f"warning: skipping corrupt trace line {lineno}: {e}", file=sys.stderr)
    return events


def _add_side_effect_names(target: set[str], names: Any) -> None:
    if not isinstance(names, list):
        return
    for name in names:
        if isinstance(name, str) and name:
            target.add(name)


def analyze_trace(
    path: str | Path,
    max_retries: int = 3,
    *,
    side_effect_tools: set[str] | list[str] | None = None,
    retry_window_s: float = 60.0,
) -> TraceAnalysis:
    events = load_trace_events(path)
    analysis = TraceAnalysis()
    # CLI flags merge with per-session tools discovered from the trace.
    cli_side = set(side_effect_tools or [])
    session_side: dict[str, set[str]] = {}
    current_session: str | None = None
    # Fallback bucket for events/traces without session_start.
    default_side = set(cli_side)

    # Per (session, tool, args_hash): earlier upstream execution lost/faulted its response.
    tainted: dict[tuple[str, str, str], dict[str, Any]] = {}

    def side_effects_for(session_id: str | None) -> set[str]:
        if session_id and session_id in session_side:
            return session_side[session_id]
        return default_side

    for ev in events:
        if ev.get("event") == "session_start":
            sid = ev.get("session_id")
            if isinstance(sid, str):
                current_session = sid
                if sid not in analysis.session_ids:
                    analysis.session_ids.append(sid)
                bucket = set(cli_side)
                _add_side_effect_names(bucket, ev.get("side_effect_tools") or [])
                session_side[sid] = bucket
                default_side |= bucket
            continue

        if ev.get("event") == "auto_side_effect_tools":
            sid = ev.get("session_id")
            if isinstance(sid, str):
                current_session = sid
            detail = ev.get("detail") or {}
            if current_session:
                bucket = session_side.setdefault(current_session, set(cli_side))
            else:
                bucket = default_side
            _add_side_effect_names(bucket, detail.get("tools") or ev.get("side_effect_tools"))
            _add_side_effect_names(bucket, detail.get("side_effect_tools"))
            default_side |= bucket
            continue

        direction = ev.get("direction")
        event_type = ev.get("event", "frame")
        ts = float(ev.get("timestamp") or ev.get("ts") or 0.0)
        sid = ev.get("session_id")
        if isinstance(sid, str):
            current_session = sid
        else:
            sid = current_session
        side_effects = side_effects_for(sid if isinstance(sid, str) else None)
        session_key = sid if isinstance(sid, str) else ""

        if direction == "client_to_upstream" and event_type in ("request", "notification"):
            if event_type == "request":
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
                stats.timestamps.append(ts)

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

            tool = ev.get("tool_name") or ""
            ah = ev.get("args_hash") or ""
            key = (tool, ah)
            taint_key = (session_key, tool, ah)
            injected = ev.get("injected_fault")
            detail = ev.get("detail") or {}

            if event_type == "response_dropped" and injected == "drop_after_exec":
                analysis.drop_after_exec_events += 1

            lost_after_exec = event_type in (
                "response_dropped",
                "client_disconnected",
            ) or (event_type == "response_timeout" and bool(ev.get("upstream_executed")))

            tool_stats: ToolCallStats | None = None
            if tool or ah:
                tool_stats = analysis.by_tool_args.setdefault(
                    key, ToolCallStats(tool_name=tool, args_hash=ah)
                )

            # Count client-visible responses before duplicate detection on the same event.
            is_errorish = False
            if event_type == "response_sent" and tool_stats is not None:
                tool_stats.client_responses += 1
                is_errorish = bool(
                    detail.get("error")
                    or detail.get("jsonrpc_error")
                    or detail.get("upstream_result") == "error"
                    or injected == "jsonrpc_error"
                )
                if is_errorish:
                    analysis.error_responses += 1

            if ev.get("upstream_executed") and tool_stats is not None:
                tool_stats.upstream_executed_count += 1
                if tool in side_effects and taint_key in tainted:
                    prev = tainted[taint_key]
                    gap = ts - float(prev.get("ts") or ts)
                    analysis.duplicate_side_effects.append(
                        {
                            "tool_name": tool,
                            "args_hash": ah,
                            "executions": tool_stats.upstream_executed_count,
                            "responses_seen": tool_stats.client_responses,
                            "time_gap_s": gap,
                            "reason": "re-execution after injected drop/timeout/error",
                        }
                    )
                if tool in side_effects and lost_after_exec:
                    tainted[taint_key] = {"ts": ts, "event": event_type}
                elif (
                    tool in side_effects
                    and event_type == "response_sent"
                    and not is_errorish
                    and taint_key in tainted
                ):
                    # Successful client-visible response clears the taint so a later
                    # legitimate repeat is not flagged as a duplicate side effect.
                    del tainted[taint_key]
                elif (
                    tool in side_effects
                    and event_type == "response_sent"
                    and is_errorish
                    and ev.get("upstream_executed")
                ):
                    tainted[taint_key] = {"ts": ts, "event": event_type}

    # retry_loop: same (tool, args_hash) repeated > max_retries within window after fault/error
    for (tool, ah), stats in analysis.by_tool_args.items():
        if stats.call_count <= max_retries:
            continue
        stamps = sorted(t for t in stats.timestamps if t)
        if len(stamps) <= max_retries:
            if stats.call_count > max_retries:
                analysis.retry_loops.append(
                    {
                        "tool_name": tool,
                        "args_hash": ah,
                        "call_count": stats.call_count,
                        "max_retries": max_retries,
                    }
                )
            continue
        left = 0
        for right, t in enumerate(stamps):
            while t - stamps[left] > retry_window_s and left < right:
                left += 1
            window_count = right - left + 1
            if window_count > max_retries:
                analysis.retry_loops.append(
                    {
                        "tool_name": tool,
                        "args_hash": ah,
                        "call_count": window_count,
                        "max_retries": max_retries,
                        "retry_window_s": retry_window_s,
                    }
                )
                break

    merged: set[str] = set(cli_side)
    for tools in session_side.values():
        merged |= tools
    merged |= default_side
    analysis.side_effect_tools = sorted(merged)
    return analysis


def analysis_to_jsonable(analysis: TraceAnalysis) -> dict[str, Any]:
    """Convert TraceAnalysis to a JSON-serializable dict (tuple keys → strings)."""
    raw = asdict(analysis)
    by_tool = raw.pop("by_tool_args", {})
    serialized: dict[str, Any] = {}
    for key, stats in by_tool.items():
        if isinstance(key, tuple) and len(key) == 2:
            serialized[f"{key[0]}|{key[1]}"] = stats
        else:
            serialized[str(key)] = stats
    raw["by_tool_args"] = serialized
    return raw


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
    del max_retries
    lines = [
        "mcp-fault trace report",
        "========================",
        f"Total requests:        {analysis.total_requests}",
        f"Fault injections:      {analysis.fault_injections}",
        f"tools/call requests:   {analysis.tools_call_requests}",
        f"drop_after_exec drops: {analysis.drop_after_exec_events}",
        f"error responses:       {analysis.error_responses}",
    ]
    if analysis.side_effect_tools:
        lines.append(f"Side-effect tools:     {', '.join(analysis.side_effect_tools)}")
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
            lines.append(
                f"  - {r['tool_name']} ({str(r['args_hash'])[:12]}…): {r['call_count']} calls"
            )

    if analysis.duplicate_side_effects:
        lines.append("")
        lines.append("Duplicate side effects:")
        for d in analysis.duplicate_side_effects:
            lines.append(
                f"  - {d['tool_name']} ({str(d.get('args_hash', ''))[:12]}…): "
                f"N={d.get('executions', '?')} executions, "
                f"M={d.get('responses_seen', '?')} responses seen"
                + (
                    f", gap={d['time_gap_s']:.3f}s"
                    if isinstance(d.get("time_gap_s"), int | float)
                    else ""
                )
            )

    return "\n".join(lines) + "\n"


def format_markdown(analysis: TraceAnalysis, max_retries: int) -> str:
    del max_retries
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
        f"| error responses | {analysis.error_responses} |",
    ]
    if analysis.side_effect_tools:
        md.append(f"| Side-effect tools | {', '.join(analysis.side_effect_tools)} |")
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
            md.append(f"- `{d['tool_name']}` — N={d.get('executions')} M={d.get('responses_seen')}")
        md.append("")
    return "\n".join(md) + "\n"


def ci_failures(
    analysis: TraceAnalysis,
    *,
    fail_on_loop: bool,
    fail_on_duplicate_side_effect: bool,
    max_retries: int = 3,
) -> list[str]:
    """Return failure reasons only for explicitly enabled gates."""
    del max_retries
    reasons: list[str] = []
    if fail_on_loop and analysis.retry_loops:
        reasons.append(f"retry loops detected ({len(analysis.retry_loops)})")
    if fail_on_duplicate_side_effect and analysis.duplicate_side_effects:
        reasons.append(f"duplicate side effects ({len(analysis.duplicate_side_effects)})")
    return reasons
