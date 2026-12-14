"""Apply fault mutations to JSON-RPC responses."""

from __future__ import annotations

import copy
import json
from typing import Any

from mcp_fault.config import FaultRule, FaultType


def malformed_json_bytes(
    response: dict[str, Any] | None = None,
    *,
    truncate_at: int | None = None,
) -> bytes:
    """Build a truncated JSON frame, preferring a real response (keeps id)."""
    if response is None:
        raw = b'{"jsonrpc":"2.0","id":1,"resul'
        if truncate_at is not None:
            return raw[: max(1, truncate_at)]
        return raw
    encoded = json.dumps(response, separators=(",", ":")).encode("utf-8")
    if truncate_at is None:
        truncate_at = max(1, len(encoded) // 2)
    truncate_at = max(1, min(truncate_at, len(encoded) - 1 if len(encoded) > 1 else 1))
    return encoded[:truncate_at]


def apply_response_fault(
    rule: FaultRule,
    response: dict[str, Any],
    method: str | None,
) -> dict[str, Any] | None:
    """Mutate response or return None if response should be dropped."""
    ft = rule.fault
    if ft == FaultType.SCHEMA_DRIFT:
        return _schema_drift(rule, response, method)
    if ft == FaultType.OVERSIZED_OUTPUT:
        return _oversized_output(rule, response)
    return response


def classify_upstream_result(msg: dict[str, Any]) -> str:
    """Return success | isError | error for a tools/call-style response."""
    if "error" in msg:
        return "error"
    result = msg.get("result")
    if isinstance(result, dict) and result.get("isError") is True:
        return "isError"
    return "success"


def _oversized_output(rule: FaultRule, response: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(response)
    pad = "x" * ((rule.size_kb or 1) * 1024)
    if "result" not in out:
        out["result"] = {}
    result = out["result"]
    if isinstance(result, dict):
        content = result.get("content")
        if isinstance(content, list) and content:
            first = content[0]
            block = dict(first) if isinstance(first, dict) else {"type": "text", "text": ""}
            block["text"] = (block.get("text") or "") + pad
            result["content"] = [block]
        else:
            result["padding"] = pad
    else:
        out["result"] = {"value": result, "padding": pad}
    return out


def _schema_drift(
    rule: FaultRule,
    response: dict[str, Any],
    method: str | None,
) -> dict[str, Any]:
    out = copy.deepcopy(response)
    result = out.get("result")
    if not isinstance(result, dict):
        return out
    mode = rule.drift_mode
    if method == "tools/list" and mode == "add_field":
        tools = result.get("tools")
        if isinstance(tools, list):
            for t in tools:
                if isinstance(t, dict):
                    t["unexpectedFaultField"] = True
    elif method == "tools/list" and mode == "remove_required":
        tools = result.get("tools")
        if isinstance(tools, list) and tools:
            t0 = tools[0]
            if isinstance(t0, dict):
                schema = t0.get("inputSchema")
                if isinstance(schema, dict):
                    req = schema.get("required")
                    if isinstance(req, list) and req:
                        schema["required"] = req[1:]
    elif method == "tools/list" and mode == "rename_tool":
        tools = result.get("tools")
        if isinstance(tools, list) and tools:
            t0 = tools[0]
            if isinstance(t0, dict) and "name" in t0:
                t0["name"] = t0["name"] + "_fault_renamed"
    elif method == "tools/call" and mode == "mutate_result":
        content = result.get("content")
        if isinstance(content, list) and content and isinstance(content[0], dict):
            content[0]["unexpectedType"] = 12345
        else:
            result["structureDrift"] = {"nested": [1, {"x": None}]}
    return out


def build_jsonrpc_error(
    request_id: Any,
    code: int,
    message: str,
    data: Any = None,
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": request_id, "error": err}
