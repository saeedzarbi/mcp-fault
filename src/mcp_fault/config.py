"""Declarative YAML fault policy parser and validation."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

import yaml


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
    on_call: int | None = None
    every_n: int | None = None
    probability: float | None = None
    seed: int | None = None
    # fault-specific
    delay_ms: int | None = None
    jitter_ms: int | None = None
    code: int | None = None
    message: str | None = None
    data: Any | None = None
    size_kb: int | None = None
    drift_mode: str | None = None  # schema_drift: add_field | remove_required | rename_tool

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

    def _validate_fault_params(self) -> None:
        ft = self.fault
        if ft == FaultType.LATENCY:
            if self.delay_ms is None or self.delay_ms < 0:
                raise ConfigError(f"rule '{self.name}': latency requires delay_ms >= 0")
            if self.jitter_ms is not None and self.jitter_ms < 0:
                raise ConfigError(f"rule '{self.name}': jitter_ms must be >= 0")
        elif ft == FaultType.JSONRPC_ERROR:
            if self.code is None or self.message is None:
                raise ConfigError(f"rule '{self.name}': jsonrpc_error requires code and message")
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

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FaultConfig:
        version = data.get("version")
        if version not in ("0.1", "0.1.0"):
            raise ConfigError(f"unsupported config version: {version!r}")
        seed = data.get("seed", 0)
        if not isinstance(seed, int):
            raise ConfigError("seed must be an integer")
        raw_rules = data.get("rules")
        if not raw_rules or not isinstance(raw_rules, list):
            raise ConfigError("rules must be a non-empty list")
        rules = [_parse_rule(r) for r in raw_rules]
        return cls(version=str(version), seed=seed, rules=rules)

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


def _parse_rule(raw: Any) -> FaultRule:
    if not isinstance(raw, dict):
        raise ConfigError("each rule must be a mapping")
    name = raw.get("name")
    if not name or not isinstance(name, str):
        raise ConfigError("rule requires non-empty name")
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
    args_pat = match_raw.get("args_pattern")
    compiled = re.compile(args_pat) if args_pat else None
    match = MatchSpec(
        method=match_raw.get("method"),
        tool_name=match_raw.get("tool_name"),
        args_pattern=compiled,
    )

    try:
        return FaultRule(
            name=name,
            fault=fault,
            match=match,
            on_call=raw.get("on_call"),
            every_n=raw.get("every_n"),
            probability=raw.get("probability"),
            seed=raw.get("seed"),
            delay_ms=raw.get("delay_ms"),
            jitter_ms=raw.get("jitter_ms"),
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


def validate_yaml_path(path: str | Path) -> FaultConfig:
    """Load and validate; raises ConfigError on failure."""
    return FaultConfig.from_yaml_path(path)
