"""Async stdio transparent MCP proxy with fault injection."""

from __future__ import annotations

import asyncio
import json
import sys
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


@dataclass
class StdioFaultProxy:
    config: FaultConfig
    upstream_cmd: list[str]
    trace_path: str | None = None
    codec: NdjsonFrameCodec = field(default_factory=lambda: DEFAULT_CODEC)

    def __post_init__(self) -> None:
        self.engine = FaultEngine(config=self.config)
        self.pending: dict[Any, PendingRequest] = {}
        self.trace = TraceWriter(self.trace_path)

    async def run(self) -> None:
        await self.run_streams(_StdinReader(), _StdoutWriter())

    async def run_streams(
        self,
        client_reader: ByteReader | asyncio.StreamReader,
        client_writer: ByteWriter,
    ) -> None:
        self.trace.open()
        try:
            proc = await asyncio.create_subprocess_exec(
                *self.upstream_cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            assert proc.stdin and proc.stdout
            await asyncio.gather(
                self._client_loop(client_reader, proc.stdin, client_writer),
                self._upstream_loop(proc.stdout, client_writer),
            )
        finally:
            self.trace.close()

    async def _client_loop(
        self,
        client_reader: ByteReader | asyncio.StreamReader,
        upstream_stdin: asyncio.StreamWriter,
        client_writer: ByteWriter,
    ) -> None:
        while True:
            line = await client_reader.readline()
            if not line:
                break
            stripped = line.rstrip(b"\r\n")
            if not stripped:
                continue
            await self._handle_client_line(stripped, upstream_stdin, client_writer)

    async def _handle_client_line(
        self,
        line: bytes,
        upstream_stdin: asyncio.StreamWriter,
        client_writer: ByteWriter,
    ) -> None:
        try:
            msg = self.codec.decode_line(line)
        except json.JSONDecodeError:
            self.trace.write(
                TraceEvent.now(
                    "client_to_upstream",
                    event="parse_error",
                    detail={"raw_len": len(line)},
                )
            )
            upstream_stdin.write(line + b"\n")
            await upstream_stdin.drain()
            return

        if "method" not in msg:
            upstream_stdin.write(line + b"\n")
            await upstream_stdin.drain()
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
                event="request",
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
                await client_writer.write(
                    self.codec.encode(
                        build_jsonrpc_error(
                            ctx.request_id,
                            rule.code or -32000,
                            rule.message or "fault",
                            rule.data,
                        )
                    )
                )
                await client_writer.drain()
                return

            if ft in RESPONSE_FAULTS:
                deferred = rule
                deferred_mc = decision.match_count
            elif ft == FaultType.MALFORMED_JSON:
                await client_writer.write(malformed_json_bytes() + b"\n")
                await client_writer.drain()
                return
            elif ft == FaultType.TIMEOUT:
                return
            elif ft == FaultType.LATENCY:
                delay = self.engine.latency_delay_ms(rule, decision.match_count) / 1000.0
                await asyncio.sleep(delay)

        if ctx.request_id is not None:
            self.pending[ctx.request_id] = PendingRequest(
                ctx=ctx,
                args_hash=args_hash,
                deferred_rule=deferred,
                deferred_match_count=deferred_mc,
            )

        upstream_stdin.write(self.codec.encode(msg))
        await upstream_stdin.drain()

    async def _upstream_loop(
        self,
        upstream_stdout: asyncio.StreamReader,
        client_writer: ByteWriter,
    ) -> None:
        while True:
            line = await upstream_stdout.readline()
            if not line:
                break
            stripped = line.rstrip(b"\r\n")
            if not stripped:
                continue
            await self._handle_upstream_line(stripped, client_writer)

    async def _handle_upstream_line(self, line: bytes, client_writer: ByteWriter) -> None:
        t0 = time.perf_counter()
        try:
            msg = self.codec.decode_line(line)
        except json.JSONDecodeError:
            self.trace.write(TraceEvent.now("upstream_to_client", event="upstream_parse_error"))
            await client_writer.write(line + b"\n")
            await client_writer.drain()
            return

        req_id = msg.get("id")
        pending = self.pending.pop(req_id, None) if req_id is not None else None
        upstream_ms = (time.perf_counter() - t0) * 1000.0

        ctx = pending.ctx if pending else RpcContext(
            method=None,
            tool_name=None,
            arguments=None,
            request_id=req_id,
            direction="upstream_to_client",
            is_response=True,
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
                await client_writer.write(malformed_json_bytes() + b"\n")
                await client_writer.drain()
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
            await client_writer.write(self.codec.encode(msg))
            await client_writer.drain()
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
        await client_writer.write(self.codec.encode(msg))
        await client_writer.drain()


class _StdinReader:
    """Blocking stdin read off the event loop (reliable on Windows pipes)."""

    async def readline(self) -> bytes:
        return await asyncio.to_thread(sys.stdin.buffer.readline)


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