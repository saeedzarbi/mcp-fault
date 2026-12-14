# Changelog

## 0.2.0 — 2026-12-14

### Safer proxy lifecycle
- Supervise client↔server pumps with `asyncio.wait(FIRST_COMPLETED)` and clean child shutdown (grace → terminate → kill; POSIX process groups).
- Cancellable stdin (POSIX pipe transport, threaded fallback for Windows and regular files).
- 64 MiB configurable frame limit; oversized / invalid / non-object frames forwarded with traces.
- Correct JSON-RPC classification (server-initiated requests/notifications, client responses).
- Concurrent per-message handling (no head-of-line blocking) with serialized writes.
- Server stderr passthrough (`--quiet-server-stderr` to drop); accurate `upstream_latency_ms`.

### Fault semantics & CI gate
- Rule `phase: request|response` with per-type defaults; request-phase `timeout` never executes upstream.
- `drop_after_exec` modes: `drop` | `error` | `disconnect` (exit 3).
- `malformed_json` truncates the real response (keeps id); deterministic per-rule counters; `--seed` override.
- Trace overwrite by default (`--append` opt-in); `session_start` + `session_id` on every event.
- `side_effect_tools` / `--side-effect-tools` / `--auto-side-effect-tools`.
- Report: merge side-effect tools from `session_start` / auto-detect / CLI; clear taint after success; JSON keys as `tool|args_hash`; exit 2 if `--fail-on-duplicate-side-effect` with no known tools.
- Stricter validation (unknown keys, duplicate names, regex errors); `validate` exits 2 on error.

### Packaging
- Python 3.11–3.13 × ubuntu/macOS/Windows CI; ruff, mypy, pytest-cov (fail-under 85); `py.typed`.
- PyPI trusted-publishing workflow on `v*` tags.

### Fixes (pre-tag)
- Full-policy `policy_sha256` (all rule params); demo tool annotations + auto-detect empty warning.
- README quickstart via `demo_client.py` (no hanging stdin proxy).
