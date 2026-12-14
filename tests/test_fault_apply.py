from mcp_fault.config import FaultConfig
from mcp_fault.fault_apply import (
    apply_response_fault,
    build_jsonrpc_error,
    classify_upstream_result,
    malformed_json_bytes,
)


def _rule(yaml: str):
    return FaultConfig.from_yaml(yaml).rules[0]


def test_classify_upstream_result():
    assert classify_upstream_result({"error": {"code": 1}}) == "error"
    assert classify_upstream_result({"result": {"isError": True}}) == "isError"
    assert classify_upstream_result({"result": {"isError": False}}) == "success"


def test_build_jsonrpc_error_with_data():
    msg = build_jsonrpc_error(3, -1, "x", {"a": 1})
    assert msg["id"] == 3
    assert msg["error"]["data"] == {"a": 1}


def test_malformed_fallback_and_truncate():
    assert malformed_json_bytes()
    assert len(malformed_json_bytes({"jsonrpc": "2.0", "id": 1, "result": {}}, truncate_at=5)) == 5
    assert len(malformed_json_bytes({"a": 1}, truncate_at=None)) >= 1


def test_schema_drift_modes():
    base = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "tools": [
                {
                    "name": "t",
                    "inputSchema": {"type": "object", "required": ["a", "b"]},
                }
            ]
        },
    }
    add = _rule(
        """
version: "0.2"
seed: 0
rules:
  - name: a
    fault: schema_drift
    drift_mode: add_field
    match: { method: tools/list }
    on_call: 1
"""
    )
    out = apply_response_fault(add, base, "tools/list")
    assert out and out["result"]["tools"][0]["unexpectedFaultField"] is True

    rem = _rule(
        """
version: "0.2"
seed: 0
rules:
  - name: r
    fault: schema_drift
    drift_mode: remove_required
    match: { method: tools/list }
    on_call: 1
"""
    )
    out2 = apply_response_fault(rem, base, "tools/list")
    assert out2 and out2["result"]["tools"][0]["inputSchema"]["required"] == ["b"]

    ren = _rule(
        """
version: "0.2"
seed: 0
rules:
  - name: n
    fault: schema_drift
    drift_mode: rename_tool
    match: { method: tools/list }
    on_call: 1
"""
    )
    out3 = apply_response_fault(ren, base, "tools/list")
    assert out3 and out3["result"]["tools"][0]["name"].endswith("_fault_renamed")

    mut = _rule(
        """
version: "0.2"
seed: 0
rules:
  - name: m
    fault: schema_drift
    drift_mode: mutate_result
    match: { method: tools/call }
    on_call: 1
"""
    )
    call_resp = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"content": [{"type": "text", "text": "x"}]},
    }
    out4 = apply_response_fault(mut, call_resp, "tools/call")
    assert out4 and out4["result"]["content"][0]["unexpectedType"] == 12345


def test_oversized_output_paths():
    rule = _rule(
        """
version: "0.2"
seed: 0
rules:
  - name: big
    fault: oversized_output
    size_kb: 1
    match: { method: tools/call }
    on_call: 1
"""
    )
    with_content = {
        "jsonrpc": "2.0",
        "id": 1,
        "result": {"content": [{"type": "text", "text": "hi"}]},
    }
    out = apply_response_fault(rule, with_content, "tools/call")
    assert out and len(out["result"]["content"][0]["text"]) > 1000

    no_content = {"jsonrpc": "2.0", "id": 1, "result": {}}
    out2 = apply_response_fault(rule, no_content, "tools/call")
    assert out2 and "padding" in out2["result"]

    non_dict = {"jsonrpc": "2.0", "id": 1, "result": "x"}
    out3 = apply_response_fault(rule, non_dict, "tools/call")
    assert out3 and "padding" in out3["result"]
