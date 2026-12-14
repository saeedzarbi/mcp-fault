"""mcp-fault CLI."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import sys
from pathlib import Path

from mcp_fault.config import ConfigError, emit_deprecation_warnings, validate_yaml_path
from mcp_fault.proxy_stdio import DEFAULT_MAX_FRAME_BYTES, StdioFaultProxy
from mcp_fault.report import (
    analysis_to_jsonable,
    analyze_trace,
    ci_failures,
    format_markdown,
    format_text,
)


def _split_upstream_argv(argv: list[str]) -> tuple[list[str], list[str] | None]:
    """Strip `proxy ... -- upstream...` tail before argparse runs."""
    if not argv or argv[0] != "proxy" or "--" not in argv:
        return argv, None
    idx = argv.index("--")
    return argv[:idx], argv[idx + 1 :]


def _save_coverage_for_hard_exit() -> None:
    """Persist coverage before os._exit (which skips atexit handlers)."""
    try:
        import coverage

        cov = coverage.Coverage.current()
        if cov is not None:
            cov.stop()
            cov.save()
    except Exception:
        pass


def _resolve_upstream_cmd(cmd: list[str]) -> list[str]:
    """Resolve the server executable (helps Windows .cmd shims)."""
    if not cmd:
        return cmd
    resolved = shutil.which(cmd[0])
    if resolved:
        return [resolved, *cmd[1:]]
    return cmd


def main(argv: list[str] | None = None) -> int:
    argv_full = list(argv) if argv is not None else sys.argv[1:]
    parse_argv, upstream_cmd = _split_upstream_argv(argv_full)

    parser = argparse.ArgumentParser(prog="mcp-fault", description="MCP fault-injection proxy")
    sub = parser.add_subparsers(dest="command", required=True)

    proxy_p = sub.add_parser(
        "proxy",
        help="Run stdio fault proxy in front of an upstream MCP server",
    )
    proxy_p.add_argument("--config", "-c", required=True, help="Fault policy YAML path")
    proxy_p.add_argument(
        "--trace",
        "-t",
        default=None,
        help="Write trace events to JSONL (overwrite by default)",
    )
    proxy_p.add_argument(
        "--append",
        action="store_true",
        help="Append to the trace file instead of overwriting",
    )
    proxy_p.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Override the policy seed (same seed + request order => same faults)",
    )
    proxy_p.add_argument(
        "--side-effect-tools",
        default="",
        help="Comma-separated tool names treated as side-effecting for reports",
    )
    proxy_p.add_argument(
        "--auto-side-effect-tools",
        action="store_true",
        help="Merge tools from tools/list where readOnlyHint is false "
        "and idempotentHint is not true (declared list always wins)",
    )
    proxy_p.add_argument(
        "--max-frame-bytes",
        type=int,
        default=DEFAULT_MAX_FRAME_BYTES,
        help="Max NDJSON frame size for subprocess streams (default: 64 MiB)",
    )
    proxy_p.add_argument(
        "--quiet-server-stderr",
        action="store_true",
        help="Drop upstream server stderr instead of passing it through",
    )

    report_p = sub.add_parser("report", help="Analyze a trace.jsonl for resilience signals")
    report_p.add_argument("trace", help="Trace JSONL path")
    report_p.add_argument("--format", choices=["text", "json", "markdown"], default="text")
    report_p.add_argument("--max-retries", type=int, default=3)
    report_p.add_argument(
        "--retry-window-s",
        type=float,
        default=60.0,
        help="Time window for retry_loop detection (seconds)",
    )
    report_p.add_argument(
        "--side-effect-tools",
        default="",
        help="Comma-separated side-effecting tool names",
    )
    report_p.add_argument("--fail-on-loop", action="store_true")
    report_p.add_argument("--fail-on-duplicate-side-effect", action="store_true")

    validate_p = sub.add_parser("validate", help="Validate a fault policy YAML file")
    validate_p.add_argument("config", help="Fault policy YAML path")

    args = parser.parse_args(parse_argv)

    if args.command == "validate":
        try:
            cfg = validate_yaml_path(args.config)
        except ConfigError as e:
            print(f"invalid config: {e}", file=sys.stderr)
            return 2
        emit_deprecation_warnings(cfg)
        print(f"OK: {len(cfg.rules)} rule(s), seed={cfg.seed}")
        return 0

    if args.command == "report":
        trace_path = Path(args.trace)
        if not trace_path.is_file():
            print(f"trace file not found: {args.trace}", file=sys.stderr)
            return 2
        side = [s.strip() for s in args.side_effect_tools.split(",") if s.strip()]
        try:
            analysis = analyze_trace(
                args.trace,
                max_retries=args.max_retries,
                side_effect_tools=side,
                retry_window_s=args.retry_window_s,
            )
        except OSError as e:
            print(f"error reading trace: {e}", file=sys.stderr)
            return 2
        if args.format == "text":
            sys.stdout.write(format_text(analysis, args.max_retries))
        elif args.format == "markdown":
            sys.stdout.write(format_markdown(analysis, args.max_retries))
        else:
            json.dump(analysis_to_jsonable(analysis), sys.stdout, indent=2)
            sys.stdout.write("\n")

        if args.fail_on_duplicate_side_effect and not analysis.side_effect_tools:
            print(
                "error: --fail-on-duplicate-side-effect set but no side-effect tools "
                "are known for this trace (declare side_effect_tools in the policy, "
                "run the proxy with --auto-side-effect-tools, or pass "
                "--side-effect-tools to report)",
                file=sys.stderr,
            )
            return 2

        reasons = ci_failures(
            analysis,
            fail_on_loop=args.fail_on_loop,
            fail_on_duplicate_side_effect=args.fail_on_duplicate_side_effect,
            max_retries=args.max_retries,
        )
        return 1 if reasons else 0

    if args.command == "proxy":
        try:
            config = validate_yaml_path(args.config)
        except ConfigError as e:
            print(f"invalid config: {e}", file=sys.stderr)
            return 2
        emit_deprecation_warnings(config)
        rest = _resolve_upstream_cmd(upstream_cmd or [])
        if not rest:
            print("proxy requires upstream command after --", file=sys.stderr)
            return 2
        if args.max_frame_bytes < 1:
            print("--max-frame-bytes must be >= 1", file=sys.stderr)
            return 2
        side = [s.strip() for s in args.side_effect_tools.split(",") if s.strip()]

        async def _run_proxy() -> int:
            proxy = StdioFaultProxy(
                config=config,
                upstream_cmd=rest,
                trace_path=args.trace,
                max_frame_bytes=args.max_frame_bytes,
                quiet_server_stderr=args.quiet_server_stderr,
                append_trace=args.append,
                seed_override=args.seed,
                side_effect_tools=side,
                auto_side_effect_tools=args.auto_side_effect_tools,
                argv=argv_full,
            )
            return await proxy.run()

        try:
            code = asyncio.run(_run_proxy())
        except KeyboardInterrupt:
            return 130
        # On Windows the stdin reader daemon may still be blocked in os.read; exit
        # hard so interpreter finalization does not deadlock or clobber the code.
        # os._exit skips atexit, so flush coverage data first when measuring.
        if sys.platform == "win32":  # pragma: no cover
            _save_coverage_for_hard_exit()
            os._exit(code)
        return code

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
