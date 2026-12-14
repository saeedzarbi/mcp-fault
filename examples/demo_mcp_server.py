#!/usr/bin/env python3
"""Tiny stdio MCP server for mcp-fault demos (stdlib only)."""

from __future__ import annotations

import json
import sys
from typing import Any

PROTOCOL_VERSION = "2024-11-05"

TICKETS: dict[str, int] = {}
TICKET_COUNTER = 0


def write(msg: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(msg, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def tools_list() -> dict[str, Any]:
    return {
        "tools": [
            {
                "name": "create_ticket",
                "description": "Create a support ticket (side-effecting)",
                "inputSchema": {
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                    "required": ["title"],
                },
                "annotations": {
                    "readOnlyHint": False,
                    "idempotentHint": False,
                    "destructiveHint": True,
                },
            },
            {
                "name": "fetch_user",
                "description": "Fetch a user record (read-only)",
                "inputSchema": {
                    "type": "object",
                    "properties": {"user_id": {"type": "string"}},
                    "required": ["user_id"],
                },
                "annotations": {
                    "readOnlyHint": True,
                    "idempotentHint": True,
                },
            },
            {
                "name": "search_docs",
                "description": "Search documentation (read-only)",
                "inputSchema": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"],
                },
                "annotations": {
                    "readOnlyHint": True,
                    "idempotentHint": True,
                },
            },
        ]
    }


def tools_call(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    global TICKET_COUNTER
    if name == "create_ticket":
        title = str(arguments.get("title", ""))
        TICKET_COUNTER += 1
        ticket_id = f"T{TICKET_COUNTER}"
        TICKETS[ticket_id] = TICKET_COUNTER
        text = json.dumps({"ticket_id": ticket_id, "title": title, "ordinal": TICKET_COUNTER})
        return {"content": [{"type": "text", "text": text}], "isError": False}
    if name == "fetch_user":
        uid = str(arguments.get("user_id", ""))
        text = json.dumps({"user_id": uid, "name": f"User {uid}"})
        return {"content": [{"type": "text", "text": text}], "isError": False}
    if name == "search_docs":
        q = str(arguments.get("query", ""))
        text = json.dumps({"results": [f"doc about {q}"], "count": 1})
        return {"content": [{"type": "text", "text": text}], "isError": False}
    return {"content": [{"type": "text", "text": f"unknown tool {name}"}], "isError": True}


def handle(req: dict[str, Any]) -> None:
    mid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        write(
            {
                "jsonrpc": "2.0",
                "id": mid,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "demo-mcp-server", "version": "0.1.0"},
                },
            }
        )
        return
    if method == "notifications/initialized":
        return
    if method == "tools/list":
        write({"jsonrpc": "2.0", "id": mid, "result": tools_list()})
        return
    if method == "tools/call":
        params = req.get("params") or {}
        name = params.get("name", "")
        args = params.get("arguments") or {}
        write({"jsonrpc": "2.0", "id": mid, "result": tools_call(name, args)})
        return
    if mid is not None:
        write(
            {
                "jsonrpc": "2.0",
                "id": mid,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            }
        )


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue
        handle(req)


if __name__ == "__main__":
    main()
