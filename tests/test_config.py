import pytest

from mcp_fault.config import ConfigError, FaultConfig, FaultPhase


def test_valid_minimal_policy():
    cfg = FaultConfig.from_yaml(
        """
        version: "0.2"
        seed: 1
        rules:
          - name: err
            fault: jsonrpc_error
            code: -1
            message: x
            match: { method: tools/list }
            on_call: 1
        """
    )
    assert len(cfg.rules) == 1
    assert cfg.seed == 1
    assert cfg.rules[0].phase == FaultPhase.REQUEST


def test_accepts_0_1_and_0_2():
    for ver in ("0.1", "0.2"):
        cfg = FaultConfig.from_yaml(
            f"""
            version: "{ver}"
            seed: 0
            rules:
              - name: t
                fault: timeout
                timeout_ms: 10
                match: {{ method: tools/list }}
                on_call: 1
            """
        )
        assert cfg.version == ver


def test_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        FaultConfig.from_yaml(
            """
            version: "0.2"
            seed: 0
            tool_nmae: oops
            rules:
              - name: t
                fault: timeout
                match: { method: tools/list }
                on_call: 1
            """
        )


def test_duplicate_rule_names_rejected():
    with pytest.raises(ConfigError, match="duplicate rule name"):
        FaultConfig.from_yaml(
            """
            version: "0.2"
            seed: 0
            rules:
              - name: same
                fault: timeout
                match: { method: tools/list }
                on_call: 1
              - name: same
                fault: latency
                delay_ms: 1
                match: { method: tools/list }
                on_call: 2
            """
        )


def test_bad_regex_mentions_rule_name():
    with pytest.raises(ConfigError, match="rule 'badpat'"):
        FaultConfig.from_yaml(
            """
            version: "0.2"
            seed: 0
            rules:
              - name: badpat
                fault: timeout
                match: { method: tools/call, args_pattern: "(unclosed" }
                on_call: 1
            """
        )


def test_malformed_yaml():
    with pytest.raises(ConfigError, match="invalid YAML"):
        FaultConfig.from_yaml("{{{not yaml")


def test_missing_rules():
    with pytest.raises(ConfigError, match="rules"):
        FaultConfig.from_yaml('version: "0.1"\nseed: 0\n')
