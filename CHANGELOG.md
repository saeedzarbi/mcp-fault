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
- Report: duplicate side effects only for side-effecting tools after lost responses; retry loops; exit 0/1/2.
- Stricter validation (unknown keys, duplicate names, regex errors); `validate` exits 2 on error.

### Packaging
- Python 3.11–3.13 × ubuntu/macOS/Windows CI; ruff, mypy, pytest-cov (fail-under 80); `py.typed`.
