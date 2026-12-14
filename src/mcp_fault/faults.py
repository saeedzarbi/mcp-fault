"""Deterministic fault decision engine."""

from __future__ import annotations

import hashlib
import json
import random
from dataclasses import dataclass, field
from typing import Any

from mcp_fault.config import FaultConfig, FaultRule, FaultType, MatchSpec


@dataclass
class RpcContext:
    """Parsed JSON-RPC request context for matching."""

    method: str | None
    tool_name: str | None
    arguments: dict[str, Any] | None
    request_id: Any
    direction: str  # "client_to_upstream" | "upstream_to_client"
    is_response: bool = False


def canonical_args_hash(arguments: dict[str, Any] | None) -> str:
    if arguments is None:
        payload = ""
    else:
        payload = json.dumps(arguments, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass
class FaultDecision:
    inject: bool
    rule: FaultRule | None = None
    match_count: int = 0


@dataclass
class FaultEngine:
    config: FaultConfig
    _match_counts: dict[str, int] = field(default_factory=dict)
    _global_call_index: int = 0

    def record_global_call(self) -> int:
        self._global_call_index += 1
        return self._global_call_index

    def _matches(self, rule: FaultRule, ctx: RpcContext) -> bool:
        m: MatchSpec = rule.match
        if m.method is not None and ctx.method != m.method:
            return False
        if m.tool_name is not None and ctx.tool_name != m.tool_name:
            return False
        if m.args_pattern is not None:
            args_json = json.dumps(ctx.arguments or {}, sort_keys=True)
            if not m.args_pattern.search(args_json):
                return False
        return True

    def _should_fire(self, rule: FaultRule, match_count: int) -> bool:
        if rule.on_call is not None:
            if match_count != rule.on_call:
                return False
        if rule.every_n is not None:
            if match_count % rule.every_n != 0:
                return False
        if rule.probability is not None:
            seed = rule.seed if rule.seed is not None else self.config.seed
            rng = random.Random(f"{seed}:{rule.name}:{match_count}")
            if rng.random() > rule.probability:
                return False
        return True

    def evaluate(self, ctx: RpcContext) -> FaultDecision:
        """Return whether to inject a fault for this message (first matching rule wins)."""
        if ctx.is_response and ctx.direction == "upstream_to_client":
            # Response faults evaluated separately in proxy with response context
            pass

        for rule in self.config.rules:
            if not self._matches(rule, ctx):
                continue
            key = rule.name
            self._match_counts[key] = self._match_counts.get(key, 0) + 1
            match_count = self._match_counts[key]
            if self._should_fire(rule, match_count):
                return FaultDecision(inject=True, rule=rule, match_count=match_count)
        return FaultDecision(inject=False)

    def latency_delay_ms(self, rule: FaultRule, match_count: int) -> float:
        base = float(rule.delay_ms or 0)
        jitter = rule.jitter_ms or 0
        if jitter <= 0:
            return base
        seed = rule.seed if rule.seed is not None else self.config.seed
        rng = random.Random(f"{seed}:jitter:{rule.name}:{match_count}")
        return base + rng.uniform(0, jitter)

    @staticmethod
    def parse_client_request(msg: dict[str, Any]) -> RpcContext:
        method = msg.get("method")
        params = msg.get("params") or {}
        tool_name = None
        arguments = None
        if method == "tools/call" and isinstance(params, dict):
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if arguments is None:
                arguments = {}
        return RpcContext(
            method=method,
            tool_name=tool_name,
            arguments=arguments if isinstance(arguments, dict) else None,
            request_id=msg.get("id"),
            direction="client_to_upstream",
            is_response=False,
        )

    @staticmethod
    def response_fault_types() -> set[FaultType]:
        return {
            FaultType.LATENCY,
            FaultType.TIMEOUT,
            FaultType.MALFORMED_JSON,
            FaultType.DROP_AFTER_EXEC,
            FaultType.SCHEMA_DRIFT,
            FaultType.OVERSIZED_OUTPUT,
        }

    @staticmethod
    def request_fault_types() -> set[FaultType]:
        return {
            FaultType.LATENCY,
            FaultType.TIMEOUT,
            FaultType.JSONRPC_ERROR,
            FaultType.MALFORMED_JSON,
        }
