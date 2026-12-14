# mcp-fault

**Your agent retried a call whose response was lost, and the side effect happened twice.**

`mcp-fault` is a stdio JSON-RPC fault-injection proxy for MCP servers. It sits between your client and a real upstream server, injects deterministic faults (dropped replies, timeouts, latency, schema drift), and writes a `trace.jsonl` you can gate in CI — so you catch duplicate side effects before production does.

![mcp-fault flow: client → proxy faults → upstream → report gate](mcp-fault-flow-v2.gif)

## Quick start

```bash
pip install -e ".[dev]"
python examples/demo_client.py
```

That script wraps `examples/demo_mcp_server.py` with `policies/demo-faults.yaml`, runs a naive retrier and a resilient single-shot client, then asserts report exit codes `1` and `0`. It drives the proxy itself — you do not need a second terminal and it will not sit waiting on stdin.

Sample report output from the naive (retrying) run:

```text
mcp-fault trace report
========================
Total requests:        4
Fault injections:      2
tools/call requests:   2
drop_after_exec drops: 1
error responses:       0
Side-effect tools:     create_ticket
Upstream latency p50:  0.52 ms
Upstream latency p95:  403.86 ms

Retry loops detected:
  - create_ticket (6b0005d1d7ba…): 2 calls

Duplicate side effects:
  - create_ticket (6b0005d1d7ba…): N=2 executions, M=1 responses seen, gap=2.010s
```

Exit codes: `0` pass, `1` gate violation (only when `--fail-*` flags are set), `2` usage/IO error or `--fail-on-duplicate-side-effect` with no known side-effect tools.

### Side-effect tools

Names are resolved from (in combination):

1. `side_effect_tools:` in the policy YAML (written into `session_start`)
2. Proxy `--auto-side-effect-tools` (tools/list annotations: `readOnlyHint: false` and not idempotent)
3. Report `--side-effect-tools` (CLI override / merge)

With a policy that already lists `create_ticket`, the report gate needs no extra flags. The demo server annotates `create_ticket` so `--auto-side-effect-tools` works too; if auto-detection finds nothing, the proxy prints a warning.

## Wrap a real server (Cursor / Claude Desktop)

```json
{
  "mcpServers": {
    "tickets-under-fault": {
      "command": "mcp-fault",
      "args": [
        "proxy",
        "--config",
        "/absolute/path/to/policies/demo-faults.yaml",
        "--trace",
        "/absolute/path/to/trace.jsonl",
        "--",
        "npx",
        "-y",
        "@modelcontextprotocol/server-everything"
      ]
    }
  }
}
```

Replace the command after `--` with your real MCP server. Determinism: **same `--seed` / policy seed + same request order ⇒ same faults.**

To analyze a saved trace later:

```bash
mcp-fault report /absolute/path/to/trace.jsonl --fail-on-duplicate-side-effect
```

## Fault catalog

| Fault | Default phase | Effect |
|--------|---------------|--------|
| `latency` | response | Adds `delay_ms` (+ optional `jitter_ms`) |
| `timeout` | request | Never forwards; waits `timeout_ms` (default 30000); optional `respond_error` |
| `jsonrpc_error` | request | Returns JSON-RPC error without calling upstream |
| `malformed_json` | response | Truncates the real response frame (keeps id) |
| `drop_after_exec` | response | Upstream runs; then `mode: drop\|error\|disconnect` |
| `schema_drift` | response | Mutates schema or result shape |
| `oversized_output` | response | Inflates payload to `size_kb` |

Policy version `"0.1"` or `"0.2"`; see `policies/demo-faults.yaml`.

## GitHub Actions gate (copy-paste)

```yaml
- name: mcp-fault duplicate side-effect gate
  run: |
    pip install mcp-fault
    # After your agent/integration run produced trace.jsonl:
    mcp-fault report trace.jsonl \
      --fail-on-duplicate-side-effect \
      --fail-on-loop \
      --max-retries 3
    # Optional if the policy/proxy did not declare tools:
    #   --side-effect-tools create_ticket,send_email
```

## Development

```bash
pip install -e ".[dev]"
ruff check .
ruff format --check .
mypy src
pytest -q
python examples/demo_client.py
```

## License

MIT — see [LICENSE](LICENSE).
