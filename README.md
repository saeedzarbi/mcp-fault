# mcp-fault

Lightweight, deterministic, protocol-aware fault-injection proxy for testing MCP (Model Context Protocol) client and agent resilience in local dev and CI.

`mcp-fault` sits between your MCP client and a real upstream MCP server on **stdio** (newline-delimited JSON-RPC 2.0). It forwards traffic transparently, injects configurable faults, and writes a structured `trace.jsonl` for analysis.

## Quick start

```bash
pip install -e ".[dev]"

# Proxy demo server with demo faults + trace
mcp-fault proxy --config policies/demo-faults.yaml --trace trace.jsonl -- \
  python examples/demo_mcp_server.py

# Validate policy
mcp-fault validate policies/demo-faults.yaml

# Analyze trace (CI gates)
mcp-fault report trace.jsonl --fail-on-duplicate-side-effect --max-retries 3
```

Run the end-to-end demo (naive vs resilient client):

```bash
python examples/demo_client.py
```

## Fault catalog

| Fault | When it applies | Effect |
|--------|-----------------|--------|
| `latency` | Request or response | Adds `delay_ms` (+ optional `jitter_ms`) |
| `timeout` | Request or response | Hangs / drops reply |
| `jsonrpc_error` | Request | Returns JSON-RPC error without calling upstream |
| `malformed_json` | Request or response | Emits truncated/invalid JSON frame |
| `drop_after_exec` | `tools/call` response | Forwards call, upstream runs, response dropped |
| `schema_drift` | `tools/list` / `tools/call` result | Mutates schema or result shape |
| `oversized_output` | Response | Inflates payload to `size_kb` |

## Policy example (`policies/demo-faults.yaml`)

```yaml
version: "0.1"
seed: 42
rules:
  - name: ticket-drop-after-exec
    fault: drop_after_exec
    match:
      method: tools/call
      tool_name: create_ticket
    on_call: 1
```

### Triggers (deterministic)

- `on_call: N` — fire on the Nth matching call
- `every_n: N` — fire every Nth match
- `probability: 0.0–1.0` — seeded pseudo-random (`seed` per rule or global)

## CI usage

```bash
mcp-fault report trace.jsonl \
  --format text \
  --max-retries 3 \
  --fail-on-loop \
  --fail-on-duplicate-side-effect
```

Exit code `1` when assertions fail (retry storms, duplicate side effects after `drop_after_exec`, or calls exceeding `--max-retries`).

## Development

```bash
ruff check .
pytest -q
```

## License

MIT — see [LICENSE](LICENSE).