import pytest

from mcp_fault.config import ConfigError, FaultConfig


def test_valid_minimal_policy():
    cfg = FaultConfig.from_yaml(
        """
        version: "0.1"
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


def test_malformed_yaml():
    with pytest.raises(ConfigError, match="invalid YAML"):
        FaultConfig.from_yaml("{{{not yaml")


def test_missing_rules():
    with pytest.raises(ConfigError, match="rules"):
        FaultConfig.from_yaml('version: "0.1"\nseed: 0\n')
