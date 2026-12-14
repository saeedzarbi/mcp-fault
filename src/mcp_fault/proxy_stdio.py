"""Async stdio transparent MCP proxy with fault injection."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from mcp_fault.config import FaultConfig, FaultRule, FaultType
from mcp_fault.fault_apply import (
    apply_response_fault,
    build_jsonrpc_error,
    malformed_json_bytes,
)
from mcp_fault.faults import FaultEngine, RpcContext, canonical_args_hash
from mcp_fault.trace import TraceEvent, TraceWriter
from mcp_fault.transport import DEFAULT_CODEC, NdjsonFrameCodec

DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024
CHILD_EXIT_GRACE_S = 5.0
CHILD_TERMINATE_GRACE_S = 2.0

RESPONSE_FAULTS = {
    FaultType.LATENCY,
    FaultType.TIMEOUT,
    FaultType.MALFORMED_JSON,
    FaultType.DROP_AFTER_EXEC,
    FaultType.SCHEMA_DRIFT,
    FaultType.OVERSIZED_OUTPUT,
}


class ByteReader(Protocol):
    async def readline(self) -> bytes: ...


class ByteWriter(Protocol):
    async def write(self, data: bytes) -> None: ...

    async def drain(self) -> None: ...


@dataclass
class PendingRequest:
    ctx: RpcContext
    args_hash: str | None
    deferred_rule: FaultRule | None = None
    deferred_match_count: int = 0
    sent_at: float = 0.0


@dataclass
class StdioFaultProxy:
    config: FaultConfig
    upstream_cmd: list[str]
    trace_path: str | None = None
    codec: NdjsonFrameCodec = field(default_factory=lambda: DEFAULT_CODEC)
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES
    quiet_server_stderr: bool = False

    def __post_init__(self) -> None:
        self.engine = FaultEngine(config=self.config)
        self.pending: dict[Any, PendingRequest] = {}
        self.trace = TraceWriter(self.trace_path)
        self._client_write_lock: asyncio.Lock | None = None
        self._upstream_write_lock: asyncio.Lock | None = None
        self._stop: asyncio.Event | None = None
        self._exit_code = 0

    def _ensure_async_primitives(self) -> None:
        """Create loop-bound primitives once a running event loop exists."""
        if self._client_write_lock is None:
            self._client_write_lock = asyncio.Lock()
        if self._upstream_write_lock is None:
            self._upstream_write_lock = asyncio.Lock()
        if self._stop is None:
            self._stop = asyncio.Event()

    async def run(self) -> int:
        self._ensure_async_primitives()
        client_reader = await open_client_stdin(self.max_frame_bytes)
        client_writer = _StdoutWriter()
        try:
            return await self.run_streams(client_reader, client_writer)
        finally:
            close = getattr(client_reader, "close", None)
            if callable(close):
                close()

    async def run_streams(
        self,
        client_reader: ByteReader | asyncio.StreamReader,
        client_writer: ByteWriter,
    ) -> int:
        self._ensure_async_primitives()
        assert self._stop is not None
        self.trace.open()
        proc: asyncio.subprocess.Process | None = None
        signaled = False
        try:
            self._install_signal_handlers()
            stderr_dest = (
                asyncio.subprocess.DEVNULL if self.quiet_server_stderr else asyncio.subprocess.PIPE
            )
            proc = await asyncio.create_subprocess_exec(
                *self.upstream_cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=stderr_dest,
                limit=self.max_frame_bytes,
            )
            assert proc.stdin and proc.stdout

            stderr_task: asyncio.Task[None] | None = None
            if proc.stderr is not None and not self.quiet_server_stderr:
                stderr_task = asyncio.create_task(
                    self._stderr_pump(proc.stderr),
                    name="upstream_stderr",
                )

            client_task = asyncio.create_task(
                self._client_pump(client_reader, proc.stdin, client_writer),
                name="client_to_upstream",
            )
            upstream_task = asyncio.create_task(
                self._upstream_pump(proc.stdout, client_writer),
                name="upstream_to_client",
            )
            stop_waiter = asyncio.create_task(self._stop.wait(), name="stop_signal")
            done, _ = await asyncio.wait(
                {client_task, upstream_task, stop_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )

            # Prefer child exit over client EOF when both finish together.
            if stop_waiter in done:
                signaled = True
                self._exit_code = 130
            elif upstream_task in done:
                # Child stdout EOF / child exit: stop reading client, flush, exit.
                self._exit_code = await self._wait_child(proc, already_exiting=True)
            elif client_task in done:
                # Client EOF: close upstream stdin, wait for child.
                if client_task.cancelled():
                    pass
                elif (exc := client_task.exception()) is not None:
                    self.trace.write(
                        TraceEvent.now(
                            "client_to_upstream",
                            event="pump_error",
                            detail={"error": repr(exc)},
                        )
                    )
                await self._close_upstream_stdin(proc)
                self._exit_code = await self._wait_child(proc)
            else:
                self._exit_code = await self._wait_child(proc, already_exiting=True)

            to_cancel: list[asyncio.Task[Any]] = [client_task, upstream_task, stop_waiter]
            if stderr_task is not None:
                to_cancel.append(stderr_task)
            for task in to_cancel:
                task.cancel()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    asyncio.gather(*to_cancel, return_exceptions=True),
                    timeout=2.0,
                )
        finally:
            if proc is not None:
                code = await self._ensure_child_gone(proc)
                if not signaled:
                    self._exit_code = int(code)
            self.trace.close()
        return self._exit_code

    def _install_signal_handlers(self) -> None:
        assert self._stop is not None
        loop = asyncio.get_running_loop()
        stop = self._stop

        def _on_signal() -> None:
            stop.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _on_signal)
            except (NotImplementedError, RuntimeError, ValueError):
                # Windows / unsupported environments
                pass

    async def _close_upstream_stdin(self, proc: asyncio.subprocess.Process) -> None:
        if proc.stdin is None or proc.stdin.is_closing():
            return
        try:
            proc.stdin.close()
            # wait_closed can hang on Windows if the child already exited.
            await asyncio.wait_for(proc.stdin.wait_closed(), timeout=1.0)
        except (TimeoutError, BrokenPipeError, ConnectionResetError, OSError):
            pass

    async def _wait_child(
        self,
        proc: asyncio.subprocess.Process,
        *,
        already_exiting: bool = False,
    ) -> int:
        if proc.returncode is not None:
            return int(proc.returncode)
        # Closing pipes helps the Windows Proactor process watcher observe exit.
        await self._close_upstream_stdin(proc)
        self._close_pipe_reader(proc.stdout)
        self._close_pipe_reader(proc.stderr)
        timeout = 1.0 if already_exiting else CHILD_EXIT_GRACE_S
        try:
            return int(await asyncio.wait_for(proc.wait(), timeout=timeout))
        except TimeoutError:
            return await self._ensure_child_gone(proc)

    def _close_pipe_reader(self, stream: asyncio.StreamReader | None) -> None:
        if stream is None:
            return
        transport = getattr(stream, "_transport", None)
        if transport is not None:
            with contextlib.suppress(Exception):
                transport.close()

    async def _ensure_child_gone(self, proc: asyncio.subprocess.Process) -> int:
        if proc.returncode is not None:
            return int(proc.returncode)
        await self._close_upstream_stdin(proc)
        self._close_pipe_reader(proc.stdout)
        self._close_pipe_reader(proc.stderr)
        try:
            proc.terminate()
        except ProcessLookupError:
            return int(proc.returncode or 0)
        try:
            return int(await asyncio.wait_for(proc.wait(), timeout=CHILD_TERMINATE_GRACE_S))
        except TimeoutError:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=1.0)
            return int(proc.returncode if proc.returncode is not None else 1)

    async def _stderr_pump(self, stderr: asyncio.StreamReader) -> None:
        """Forward upstream stderr bytes to the proxy process stderr."""
        try:
            while True:
                chunk = await stderr.read(65536)
                if not chunk:
                    break
                try:
                    sys.stderr.buffer.write(chunk)
                    sys.stderr.buffer.flush()
                except (BrokenPipeError, OSError):
                    break
        except asyncio.CancelledError:
            raise

    async def _client_pump(
        self,
        client_reader: ByteReader | asyncio.StreamReader,
        upstream_stdin: asyncio.StreamWriter,
        client_writer: ByteWriter,
    ) -> None:
        assert self._stop is not None
        inflight: set[asyncio.Task[Any]] = set()
        try:
            while not self._stop.is_set():
                line, too_large = await read_framed_line(client_reader, self.max_frame_bytes)
                if line is None:
                    break
                stripped = line.rstrip(b"\r\n")
                if not stripped:
                    continue
                task = asyncio.create_task(
                    self._handle_client_line(
                        stripped,
                        upstream_stdin,
                        client_writer,
                        frame_too_large=too_large,
                    )
                )
                inflight.add(task)
                task.add_done_callback(inflight.discard)
        finally:
            if inflight:
                await asyncio.gather(*inflight, return_exceptions=True)

    async def _upstream_pump(
        self,
        upstream_stdout: asyncio.StreamReader,
        client_writer: ByteWriter,
    ) -> None:
        assert self._stop is not None
        inflight: set[asyncio.Task[Any]] = set()
        try:
            while not self._stop.is_set():
                line, too_large = await read_framed_line(upstream_stdout, self.max_frame_bytes)
                if line is None:
                    break
                stripped = line.rstrip(b"\r\n")
                if not stripped:
                    continue
                task = asyncio.create_task(
                    self._handle_upstream_line(
                        stripped,
                        client_writer,
                        frame_too_large=too_large,
                    )
                )
                inflight.add(task)
                task.add_done_callback(inflight.discard)
        finally:
            if inflight:
                await asyncio.gather(*inflight, return_exceptions=True)

    async def _write_upstream(self, upstream_stdin: asyncio.StreamWriter, data: bytes) -> None:
        self._ensure_async_primitives()
        assert self._upstream_write_lock is not None
        async with self._upstream_write_lock:
            try:
                upstream_stdin.write(data)
                await asyncio.wait_for(upstream_stdin.drain(), timeout=5.0)
            except (TimeoutError, BrokenPipeError, ConnectionResetError, OSError):
                return

    async def _write_client(self, client_writer: ByteWriter, data: bytes) -> None:
        self._ensure_async_primitives()
        assert self._client_write_lock is not None
        async with self._client_write_lock:
            try:
                await client_writer.write(data)
                await asyncio.wait_for(client_writer.drain(), timeout=5.0)
            except (TimeoutError, BrokenPipeError, ConnectionResetError, OSError):
                return

    async def _handle_client_line(
        self,
        line: bytes,
        upstream_stdin: asyncio.StreamWriter,
        client_writer: ByteWriter,
        *,
        frame_too_large: bool = False,
    ) -> None:
        if frame_too_large:
            self.trace.write(
                TraceEvent.now(
                    "client_to_upstream",
                    event="frame_too_large",
                    detail={"raw_len": len(line)},
                )
            )
            try:
                await self._write_upstream(upstream_stdin, line + b"\n")
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return

        try:
            raw = json.loads(line.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.trace.write(
                TraceEvent.now(
                    "client_to_upstream",
                    event="invalid_json",
                    detail={"raw_len": len(line)},
                )
            )
            await self._write_upstream(upstream_stdin, line + b"\n")
            return

        if not isinstance(raw, dict):
            self.trace.write(
                TraceEvent.now(
                    "client_to_upstream",
                    event="non_object_message",
                    detail={"json_type": type(raw).__name__},
                )
            )
            await self._write_upstream(upstream_stdin, line + b"\n")
            return

        msg: dict[str, Any] = raw
        kind = classify_message(msg)

        # Client responses to server-initiated requests: pass through.
        if kind == "response":
            self.trace.write(
                TraceEvent.now(
                    "client_to_upstream",
                    jsonrpc_id=msg.get("id"),
                    event="client_response",
                )
            )
            await self._write_upstream(upstream_stdin, line + b"\n")
            return

        if kind not in ("request", "notification"):
            await self._write_upstream(upstream_stdin, line + b"\n")
            return

        ctx = FaultEngine.parse_client_request(msg)
        args_hash = canonical_args_hash(ctx.arguments) if ctx.method == "tools/call" else None
        decision = self.engine.evaluate(ctx)

        self.trace.write(
            TraceEvent.now(
                "client_to_upstream",
                jsonrpc_id=ctx.request_id,
                method=ctx.method,
                tool_name=ctx.tool_name,
                args_hash=args_hash,
                event="request" if kind == "request" else "notification",
                injected_fault=(
                    decision.rule.fault.value if decision.inject and decision.rule else None
                ),
                fault_rule=decision.rule.name if decision.inject and decision.rule else None,
            )
        )

        deferred: FaultRule | None = None
        deferred_mc = 0

        if decision.inject and decision.rule:
            rule = decision.rule
            ft = rule.fault

            if ft == FaultType.JSONRPC_ERROR:
                await self._write_client(
                    client_writer,
                    self.codec.encode(
                        build_jsonrpc_error(
                            ctx.request_id,
                            rule.code or -32000,
                            rule.message or "fault",
                            rule.data,
                        )
                    ),
                )
                return

            if ft in RESPONSE_FAULTS:
                deferred = rule
                deferred_mc = decision.match_count
            elif ft == FaultType.MALFORMED_JSON:
                await self._write_client(client_writer, malformed_json_bytes() + b"\n")
                return
            elif ft == FaultType.TIMEOUT:
                return
            elif ft == FaultType.LATENCY:
                delay = self.engine.latency_delay_ms(rule, decision.match_count) / 1000.0
                await asyncio.sleep(delay)

        if kind == "request" and ctx.request_id is not None:
            self.pending[ctx.request_id] = PendingRequest(
                ctx=ctx,
                args_hash=args_hash,
                deferred_rule=deferred,
                deferred_match_count=deferred_mc,
                sent_at=0.0,
            )

        await self._write_upstream(upstream_stdin, self.codec.encode(msg))
        if kind == "request" and ctx.request_id is not None and ctx.request_id in self.pending:
            self.pending[ctx.request_id].sent_at = time.perf_counter()

    async def _handle_upstream_line(
        self,
        line: bytes,
        client_writer: ByteWriter,
        *,
        frame_too_large: bool = False,
    ) -> None:
        if frame_too_large:
            self.trace.write(
                TraceEvent.now(
                    "upstream_to_client",
                    event="frame_too_large",
                    detail={"raw_len": len(line)},
                )
            )
            try:
                await self._write_client(client_writer, line + b"\n")
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            return

        try:
            raw = json.loads(line.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.trace.write(
                TraceEvent.now(
                    "upstream_to_client",
                    event="invalid_json",
                    detail={"raw_len": len(line)},
                )
            )
            await self._write_client(client_writer, line + b"\n")
            return

        if not isinstance(raw, dict):
            self.trace.write(
                TraceEvent.now(
                    "upstream_to_client",
                    event="non_object_message",
                    detail={"json_type": type(raw).__name__},
                )
            )
            await self._write_client(client_writer, line + b"\n")
            return

        msg: dict[str, Any] = raw
        kind = classify_message(msg)

        if kind in ("request", "notification"):
            event = "server_request" if kind == "request" else "server_notification"
            self.trace.write(
                TraceEvent.now(
                    "upstream_to_client",
                    jsonrpc_id=msg.get("id"),
                    method=msg.get("method"),
                    event=event,
                )
            )
            await self._write_client(client_writer, line + b"\n")
            return

        if kind != "response":
            await self._write_client(client_writer, line + b"\n")
            return

        req_id = msg.get("id")
        pending = self.pending.pop(req_id, None) if req_id is not None else None
        if pending and pending.sent_at:
            upstream_ms = (time.perf_counter() - pending.sent_at) * 1000.0
        else:
            upstream_ms = 0.0

        ctx = (
            pending.ctx
            if pending
            else RpcContext(
                method=None,
                tool_name=None,
                arguments=None,
                request_id=req_id,
                direction="upstream_to_client",
                is_response=True,
            )
        )

        if pending and pending.deferred_rule:
            rule = pending.deferred_rule
            ft = rule.fault
            executed = ctx.method == "tools/call"

            if ft == FaultType.DROP_AFTER_EXEC:
                self.trace.write(
                    TraceEvent.now(
                        "upstream_to_client",
                        jsonrpc_id=req_id,
                        method=ctx.method,
                        tool_name=ctx.tool_name,
                        args_hash=pending.args_hash,
                        upstream_latency_ms=upstream_ms,
                        injected_fault=ft.value,
                        fault_rule=rule.name,
                        upstream_executed=executed,
                        event="response_dropped",
                    )
                )
                return

            if ft == FaultType.TIMEOUT:
                self.trace.write(
                    TraceEvent.now(
                        "upstream_to_client",
                        jsonrpc_id=req_id,
                        method=ctx.method,
                        tool_name=ctx.tool_name,
                        args_hash=pending.args_hash,
                        upstream_latency_ms=upstream_ms,
                        injected_fault=ft.value,
                        fault_rule=rule.name,
                        upstream_executed=executed,
                        event="response_timeout",
                    )
                )
                return

            if ft == FaultType.LATENCY:
                delay = self.engine.latency_delay_ms(rule, pending.deferred_match_count) / 1000.0
                await asyncio.sleep(delay)

            if ft == FaultType.MALFORMED_JSON:
                self.trace.write(
                    TraceEvent.now(
                        "upstream_to_client",
                        jsonrpc_id=req_id,
                        method=ctx.method,
                        tool_name=ctx.tool_name,
                        args_hash=pending.args_hash,
                        upstream_latency_ms=upstream_ms,
                        injected_fault=ft.value,
                        fault_rule=rule.name,
                        upstream_executed=executed,
                        event="response_sent",
                    )
                )
                await self._write_client(client_writer, malformed_json_bytes() + b"\n")
                return

            if ft in (FaultType.SCHEMA_DRIFT, FaultType.OVERSIZED_OUTPUT):
                msg = apply_response_fault(rule, msg, ctx.method) or msg

            self.trace.write(
                TraceEvent.now(
                    "upstream_to_client",
                    jsonrpc_id=req_id,
                    method=ctx.method,
                    tool_name=ctx.tool_name,
                    args_hash=pending.args_hash,
                    upstream_latency_ms=upstream_ms,
                    injected_fault=ft.value,
                    fault_rule=rule.name,
                    upstream_executed=executed,
                    event="response_sent",
                )
            )
            await self._write_client(client_writer, self.codec.encode(msg))
            return

        self.trace.write(
            TraceEvent.now(
                "upstream_to_client",
                jsonrpc_id=req_id,
                method=ctx.method if pending else None,
                tool_name=ctx.tool_name if pending else None,
                args_hash=pending.args_hash if pending else None,
                upstream_latency_ms=upstream_ms,
                upstream_executed=bool(pending and ctx.method == "tools/call"),
                event="response_sent",
            )
        )
        await self._write_client(client_writer, self.codec.encode(msg))


def classify_message(msg: dict[str, Any]) -> str:
    """Classify a JSON-RPC object: request | notification | response | unknown."""
    if "method" in msg:
        if "id" in msg:
            return "request"
        return "notification"
    if "result" in msg or "error" in msg:
        return "response"
    return "unknown"


async def read_framed_line(
    reader: ByteReader | asyncio.StreamReader,
    max_frame_bytes: int,
) -> tuple[bytes | None, bool]:
    """Read one NDJSON line. Returns (line_or_None_on_EOF, frame_too_large)."""
    if isinstance(reader, asyncio.StreamReader):
        try:
            line = await reader.readline()
        except asyncio.LimitOverrunError as exc:
            line = await _recover_oversize_line(reader, exc)
            if not line:
                return None, True
            return line, True
        if not line:
            return None, False
        if len(line) > max_frame_bytes:
            return line, True
        return line, False

    line = await reader.readline()
    if not line:
        return None, False
    if len(line) > max_frame_bytes:
        return line, True
    return line, False


async def _recover_oversize_line(
    reader: asyncio.StreamReader,
    exc: asyncio.LimitOverrunError,
) -> bytes:
    """Consume an oversized frame after LimitOverrunError without crashing."""
    # When the separator was found, `consumed` is the full line length including \\n.
    if "Separator is found" in str(exc) and getattr(exc, "consumed", 0) > 0:
        return await reader.read(exc.consumed)

    buf = bytearray()
    consumed = getattr(exc, "consumed", 0)
    if consumed > 0:
        buf.extend(await reader.read(consumed))
    # Byte-at-a-time so we never pull past the frame boundary into the next message.
    while True:
        b = await reader.read(1)
        if not b:
            return bytes(buf)
        buf.extend(b)
        if b == b"\n":
            return bytes(buf)


async def open_client_stdin(max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES) -> ByteReader:
    """Cancellable stdin reader: POSIX pipe transport; Windows daemon thread + queue."""
    if sys.platform == "win32":
        return _WinStdinReader()
    return await _posix_stdin_reader(max_frame_bytes)


async def _posix_stdin_reader(max_frame_bytes: int) -> asyncio.StreamReader:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=max_frame_bytes)
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)
    return reader


class _WinStdinReader:
    """Background thread reads stdin lines into an asyncio.Queue (cancellable via close()).

    Uses ``os.read`` on the stdin fd to avoid deadlocking with ``BufferedReader`` locks
    if another thread tries to close stdin during shutdown.
    """

    def __init__(self) -> None:
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._fd = sys.stdin.fileno()
        self._thread = threading.Thread(target=self._thread_main, name="stdin-reader", daemon=True)
        self._thread.start()

    def _thread_main(self) -> None:
        buf = bytearray()
        try:
            while not self._closed:
                try:
                    chunk = os.read(self._fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                buf.extend(chunk)
                while True:
                    nl = buf.find(b"\n")
                    if nl < 0:
                        break
                    line = bytes(buf[: nl + 1])
                    del buf[: nl + 1]
                    self._loop.call_soon_threadsafe(self._queue.put_nowait, line)
        except Exception:
            pass
        finally:
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._queue.put_nowait, None)

    def close(self) -> None:
        """Unblock waiting readline(); leave the daemon reader to exit on process end."""
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._queue.put_nowait, None)

    async def readline(self) -> bytes:
        item = await self._queue.get()
        return item if item is not None else b""


class _StdoutWriter:
    """Minimal writer for process stdout in CLI mode."""

    async def write(self, data: bytes) -> None:
        loop = asyncio.get_running_loop()

        def _write() -> None:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()

        await loop.run_in_executor(None, _write)

    async def drain(self) -> None:
        return None


class MemoryWriter:
    """Collects output bytes for tests."""

    def __init__(self) -> None:
        self.buf = bytearray()

    async def write(self, data: bytes) -> None:
        self.buf.extend(data)

    async def drain(self) -> None:
        return None

    def lines(self) -> list[bytes]:
        return [ln for ln in bytes(self.buf).split(b"\n") if ln]
