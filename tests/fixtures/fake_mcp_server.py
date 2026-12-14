#!/usr/bin/env python3
"""Tiny controllable stdio MCP server for proxy integration tests."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any


def write(msg: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(msg, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def tools_list() -> dict[str, Any]:
    return {
        "tools": [
            {
                "name": "echo",
                "description": "Echo arguments",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
            },
            {
                "name": "slow",
                "description": "Sleep then return",
                "inputSchema": {
                    "type": "object",
                    "properties": {"delay_ms": {"type": "number"}},
                },
            },
            {
                "name": "large",
                "description": "Return a large text payload",
                "inputSchema": {
                    "type": "object",
                    "properties": {"size_kb": {"type": "number"}},
                },
            },
            {
                "name": "create_ticket",
                "description": "Side-effecting ticket create",
                "inputSchema": {
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                    "required": ["title"],
                },
                "annotations": {
                    "readOnlyHint": False,
                    "idempotentHint": False,
                },
            },
        ]
    }


def tools_call(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    if name == "echo":
        text = str(arguments.get("text", ""))
        return {"content": [{"type": "text", "text": text}], "isError": False}
    if name == "slow":
        delay_ms = float(arguments.get("delay_ms", 0))
        time.sleep(delay_ms / 1000.0)
        return {"content": [{"type": "text", "text": "done"}], "isError": False}
    if name == "large":
        size_kb = int(arguments.get("size_kb", 1024))
        payload = "x" * (size_kb * 1024)
        return {"content": [{"type": "text", "text": payload}], "isError": False}
    if name == "create_ticket":
        title = str(arguments.get("title", ""))
        return {
            "content": [{"type": "text", "text": json.dumps({"ticket_id": "T1", "title": title})}],
            "isError": False,
        }
    return {"content": [{"type": "text", "text": f"unknown {name}"}], "isError": True}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--crash-on-init", action="store_true")
    parser.add_argument("--exit-code", type=int, default=0)
    parser.add_argument("--stderr-message", default="")
    parser.add_argument(
        "--sampling-on-call",
        action="store_true",
        help="Before answering tools/call, send a sampling request with the same id",
    )
    args = parser.parse_args()

    if args.stderr_message:
        sys.stderr.write(args.stderr_message + "\n")
        sys.stderr.flush()

    exit_code = args.exit_code
    # Allow env override for CI scripts
    if os.environ.get("FAKE_MCP_EXIT_CODE"):
        exit_code = int(os.environ["FAKE_MCP_EXIT_CODE"])

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(req, dict):
            continue

        mid = req.get("id")
        method = req.get("method")

        if method == "initialize":
            if args.crash_on_init:
                sys.stderr.write("crashing on init\n")
                sys.stderr.flush()
                return exit_code or 1
            write(
                {
                    "jsonrpc": "2.0",
                    "id": mid,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "fake-mcp-server", "version": "0.0.1"},
                    },
                }
            )
            continue

        if method == "notifications/initialized":
            continue

        if method == "tools/list":
            write({"jsonrpc": "2.0", "id": mid, "result": tools_list()})
            continue

        if method == "tools/call":
            params = req.get("params") or {}
            name = params.get("name", "")
            arguments = params.get("arguments") or {}
            if args.sampling_on_call and mid is not None:
                write(
                    {
                        "jsonrpc": "2.0",
                        "id": mid,
                        "method": "sampling/createMessage",
                        "params": {
                            "messages": [
                                {"role": "user", "content": {"type": "text", "text": "q"}}
                            ],
                            "maxTokens": 16,
                        },
                    }
                )
            write({"jsonrpc": "2.0", "id": mid, "result": tools_call(name, arguments)})
            continue

        if mid is not None:
            write(
                {
                    "jsonrpc": "2.0",
                    "id": mid,
                    "error": {"code": -32601, "message": f"Method not found: {method}"},
                }
            )

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
