"""Declarative YAML fault policy parser and validation."""

from __future__ import annotations

import hashlib
import json
import re
import warnings
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

import yaml

SUPPORTED_VERSIONS = frozenset({"0.1", "0.1.0", "0.2", "0.2.0"})
DEFAULT_TIMEOUT_MS = 30_000

ROOT_KNOWN_KEYS = frozenset({"version", "seed", "rules", "side_effect_tools"})
RULE_KNOWN_KEYS = frozenset(
    {
        "name",
        "fault",
        "match",
        "phase",
        "on_call",
        "every_n",
        "probability",
        "seed",
        "delay_ms",
        "jitter_ms",
        "timeout_ms",
        "respond_error",
        "mode",
        "code",
        "message",
        "data",
        "size_kb",
        "drift_mode",
    }
)
MATCH_KNOWN_KEYS = frozenset({"method", "tool_name", "args_pattern"})


class ConfigError(Exception):
    """Invalid fault policy configuration."""


class FaultType(StrEnum):
    LATENCY = "latency"
    TIMEOUT = "timeout"
    JSONRPC_ERROR = "jsonrpc_error"
    MALFORMED_JSON = "malformed_json"
    DROP_AFTER_EXEC = "drop_after_exec"
    SCHEMA_DRIFT = "schema_drift"
    OVERSIZED_OUTPUT = "oversized_output"


class FaultPhase(StrEnum):
    REQUEST = "request"
    RESPONSE = "response"


class DropMode(StrEnum):
    DROP = "drop"
    ERROR = "error"
    DISCONNECT = "disconnect"


DEFAULT_PHASE: dict[FaultType, FaultPhase] = {
    FaultType.LATENCY: FaultPhase.RESPONSE,
    FaultType.TIMEOUT: FaultPhase.REQUEST,
    FaultType.JSONRPC_ERROR: FaultPhase.REQUEST,
    FaultType.MALFORMED_JSON: FaultPhase.RESPONSE,
    FaultType.DROP_AFTER_EXEC: FaultPhase.RESPONSE,
    FaultType.SCHEMA_DRIFT: FaultPhase.RESPONSE,
    FaultType.OVERSIZED_OUTPUT: FaultPhase.RESPONSE,
}


@dataclass(frozen=True)
class MatchSpec:
    method: str | None = None
    tool_name: str | None = None
    args_pattern: re.Pattern[str] | None = None


@dataclass
class FaultRule:
    name: str
    fault: FaultType
    match: MatchSpec = field(default_factory=MatchSpec)
    phase: FaultPhase = FaultPhase.RESPONSE
    on_call: int | None = None
    every_n: int | None = None
    probability: float | None = None
    seed: int | None = None
    # fault-specific
    delay_ms: int | None = None
    jitter_ms: int | None = None
    timeout_ms: int | None = None
    respond_error: bool = False
    mode: DropMode | None = None
    code: int | None = None
    message: str | None = None
    data: Any | None = None
    size_kb: int | None = None
    drift_mode: str | None = None

    def __post_init__(self) -> None:
        triggers = [t for t in (self.on_call, self.every_n, self.probability) if t is not None]
        if not triggers:
            raise ConfigError(
                f"rule '{self.name}': need at least one of on_call, every_n, probability"
            )
        if self.on_call is not None and self.on_call < 1:
            raise ConfigError(f"rule '{self.name}': on_call must be >= 1")
        if self.every_n is not None and self.every_n < 1:
            raise ConfigError(f"rule '{self.name}': every_n must be >= 1")
        if self.probability is not None and not (0.0 <= self.probability <= 1.0):
            raise ConfigError(f"rule '{self.name}': probability must be in [0, 1]")
        self._validate_fault_params()

    def effective_timeout_ms(self) -> int:
        if self.timeout_ms is not None:
            return self.timeout_ms
        if self.delay_ms is not None:
            return self.delay_ms
        return DEFAULT_TIMEOUT_MS

    def _validate_fault_params(self) -> None:
        ft = self.fault
        if ft == FaultType.LATENCY:
            if self.delay_ms is None or self.delay_ms < 0:
                raise ConfigError(f"rule '{self.name}': latency requires delay_ms >= 0")
            if self.jitter_ms is not None and self.jitter_ms < 0:
                raise ConfigError(f"rule '{self.name}': jitter_ms must be >= 0")
        elif ft == FaultType.TIMEOUT:
            if self.timeout_ms is not None and self.timeout_ms < 0:
                raise ConfigError(f"rule '{self.name}': timeout_ms must be >= 0")
            if self.delay_ms is not None and self.delay_ms < 0:
                raise ConfigError(f"rule '{self.name}': delay_ms must be >= 0")
            if self.phase != FaultPhase.REQUEST:
                raise ConfigError(
                    f"rule '{self.name}': timeout only supports phase=request "
                    f"(got {self.phase.value})"
                )
        elif ft == FaultType.JSONRPC_ERROR:
            if self.code is None or self.message is None:
                raise ConfigError(f"rule '{self.name}': jsonrpc_error requires code and message")
            if self.phase != FaultPhase.REQUEST:
                raise ConfigError(f"rule '{self.name}': jsonrpc_error only supports phase=request")
        elif ft == FaultType.DROP_AFTER_EXEC:
            if self.mode is None:
                self.mode = DropMode.DROP
            if self.phase != FaultPhase.RESPONSE:
                raise ConfigError(
                    f"rule '{self.name}': drop_after_exec only supports phase=response"
                )
        elif ft == FaultType.OVERSIZED_OUTPUT:
            if self.size_kb is None or self.size_kb < 1:
                raise ConfigError(f"rule '{self.name}': oversized_output requires size_kb >= 1")
        elif ft == FaultType.SCHEMA_DRIFT:
            allowed = ("add_field", "remove_required", "rename_tool", "mutate_result")
            if self.drift_mode not in allowed:
                raise ConfigError(
                    f"rule '{self.name}': schema_drift requires drift_mode "
                    "(add_field|remove_required|rename_tool|mutate_result)"
                )


@dataclass
class FaultConfig:
    version: str
    seed: int
    rules: list[FaultRule]
    side_effect_tools: list[str] = field(default_factory=list)
    deprecation_warnings: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FaultConfig:
        _reject_unknown(data, ROOT_KNOWN_KEYS, where="config root")
        version = data.get("version")
        if version not in SUPPORTED_VERSIONS:
            raise ConfigError(f"unsupported config version: {version!r}")
        seed = data.get("seed", 0)
        if not isinstance(seed, int):
            raise ConfigError("seed must be an integer")
        raw_rules = data.get("rules")
        if not raw_rules or not isinstance(raw_rules, list):
            raise ConfigError("rules must be a non-empty list")

        side_raw = data.get("side_effect_tools") or []
        if not isinstance(side_raw, list) or not all(isinstance(x, str) for x in side_raw):
            raise ConfigError("side_effect_tools must be a list of strings")

        rules: list[FaultRule] = []
        warnings_out: list[str] = []
        seen_names: set[str] = set()
        for r in raw_rules:
            rule, warn = _parse_rule(r)
            if rule.name in seen_names:
                raise ConfigError(f"duplicate rule name: {rule.name!r}")
            seen_names.add(rule.name)
            rules.append(rule)
            if warn:
                warnings_out.append(warn)

        return cls(
            version=str(version),
            seed=seed,
            rules=rules,
            side_effect_tools=list(side_raw),
            deprecation_warnings=warnings_out,
        )

    @classmethod
    def from_yaml_path(cls, path: str | Path) -> FaultConfig:
        text = Path(path).read_text(encoding="utf-8")
        return cls.from_yaml(text)

    @classmethod
    def from_yaml(cls, text: str) -> FaultConfig:
        try:
            data = yaml.safe_load(text)
        except yaml.YAMLError as e:
            raise ConfigError(f"invalid YAML: {e}") from e
        if not isinstance(data, dict):
            raise ConfigError("config root must be a mapping")
        return cls.from_dict(data)

    def to_canonical(self) -> dict[str, Any]:
        """Full structural form used for policy_sha256 (all rule params included)."""
        rules: list[dict[str, Any]] = []
        for r in self.rules:
            match: dict[str, Any] = {}
            if r.match.method is not None:
                match["method"] = r.match.method
            if r.match.tool_name is not None:
                match["tool_name"] = r.match.tool_name
            if r.match.args_pattern is not None:
                match["args_pattern"] = r.match.args_pattern.pattern
            entry: dict[str, Any] = {
                "name": r.name,
                "fault": r.fault.value,
                "match": match,
                "phase": r.phase.value,
                "on_call": r.on_call,
                "every_n": r.every_n,
                "probability": r.probability,
                "seed": r.seed,
                "delay_ms": r.delay_ms,
                "jitter_ms": r.jitter_ms,
                "timeout_ms": r.timeout_ms,
                "respond_error": r.respond_error,
                "mode": r.mode.value if r.mode is not None else None,
                "code": r.code,
                "message": r.message,
                "data": r.data,
                "size_kb": r.size_kb,
                "drift_mode": r.drift_mode,
            }
            rules.append(entry)
        return {
            "version": self.version,
            "seed": self.seed,
            "side_effect_tools": list(self.side_effect_tools),
            "rules": rules,
        }

    def sha256(self) -> str:
        """SHA-256 of the full canonical policy (not just names/version/seed)."""
        raw = json.dumps(self.to_canonical(), sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _reject_unknown(raw: dict[str, Any], known: frozenset[str], *, where: str) -> None:
    unknown = sorted(set(raw) - known)
    if unknown:
        raise ConfigError(f"{where}: unknown key(s): {', '.join(unknown)}")


def _parse_rule(raw: Any) -> tuple[FaultRule, str | None]:
    if not isinstance(raw, dict):
        raise ConfigError("each rule must be a mapping")
    name = raw.get("name")
    if not name or not isinstance(name, str):
        raise ConfigError("rule requires non-empty name")
    _reject_unknown(raw, RULE_KNOWN_KEYS, where=f"rule '{name}'")

    fault_str = raw.get("fault")
    if not isinstance(fault_str, str):
        raise ConfigError(f"rule '{name}': unknown fault type {fault_str!r}")
    try:
        fault = FaultType(fault_str)
    except ValueError as e:
        raise ConfigError(f"rule '{name}': unknown fault type {fault_str!r}") from e

    match_raw = raw.get("match") or {}
    if not isinstance(match_raw, dict):
        raise ConfigError(f"rule '{name}': match must be a mapping")
    _reject_unknown(match_raw, MATCH_KNOWN_KEYS, where=f"rule '{name}' match")

    args_pat = match_raw.get("args_pattern")
    compiled: re.Pattern[str] | None = None
    if args_pat is not None:
        if not isinstance(args_pat, str):
            raise ConfigError(f"rule '{name}': args_pattern must be a string")
        try:
            compiled = re.compile(args_pat)
        except re.error as e:
            raise ConfigError(f"rule '{name}': invalid args_pattern regex {args_pat!r}: {e}") from e

    match = MatchSpec(
        method=match_raw.get("method"),
        tool_name=match_raw.get("tool_name"),
        args_pattern=compiled,
    )

    phase_raw = raw.get("phase")
    if phase_raw is None:
        phase = DEFAULT_PHASE[fault]
    else:
        try:
            phase = FaultPhase(phase_raw)
        except ValueError as e:
            raise ConfigError(
                f"rule '{name}': invalid phase {phase_raw!r} (expected request|response)"
            ) from e

    mode: DropMode | None = None
    mode_raw = raw.get("mode")
    if mode_raw is not None:
        try:
            mode = DropMode(mode_raw)
        except ValueError as e:
            raise ConfigError(
                f"rule '{name}': invalid mode {mode_raw!r} (expected drop|error|disconnect)"
            ) from e

    deprecation: str | None = None
    timeout_ms = raw.get("timeout_ms")
    delay_ms = raw.get("delay_ms")
    if fault == FaultType.TIMEOUT and timeout_ms is None and delay_ms is not None:
        deprecation = f"rule '{name}': delay_ms is deprecated for timeout; use timeout_ms instead"

    try:
        rule = FaultRule(
            name=name,
            fault=fault,
            match=match,
            phase=phase,
            on_call=raw.get("on_call"),
            every_n=raw.get("every_n"),
            probability=raw.get("probability"),
            seed=raw.get("seed"),
            delay_ms=delay_ms,
            jitter_ms=raw.get("jitter_ms"),
            timeout_ms=timeout_ms,
            respond_error=bool(raw.get("respond_error", False)),
            mode=mode,
            code=raw.get("code"),
            message=raw.get("message"),
            data=raw.get("data"),
            size_kb=raw.get("size_kb"),
            drift_mode=raw.get("drift_mode"),
        )
    except ConfigError:
        raise
    except Exception as e:
        raise ConfigError(f"rule '{name}': {e}") from e

    return rule, deprecation


def validate_yaml_path(path: str | Path) -> FaultConfig:
    """Load and validate; raises ConfigError on failure."""
    return FaultConfig.from_yaml_path(path)


def emit_deprecation_warnings(cfg: FaultConfig) -> None:
    for msg in cfg.deprecation_warnings:
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        print(f"warning: {msg}", file=__import__("sys").stderr)
