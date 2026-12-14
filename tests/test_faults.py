from mcp_fault.config import FaultConfig
from mcp_fault.faults import FaultEngine, RpcContext


def test_deterministic_probability_sequence():
    yaml = """
    version: "0.1"
    seed: 99
    rules:
      - name: maybe
        fault: jsonrpc_error
        code: -1
        message: boom
        match: { method: tools/call, tool_name: fetch_user }
        probability: 0.5
    """
    cfg = FaultConfig.from_yaml(yaml)
    ctx = RpcContext(
        method="tools/call",
        tool_name="fetch_user",
        arguments={"user_id": "1"},
        request_id=1,
        direction="client_to_upstream",
    )

    def seq() -> list[bool]:
        engine = FaultEngine(cfg)
        return [engine.evaluate(ctx).inject for _ in range(10)]

    assert seq() == seq()


def test_every_n_tools_list():
    cfg = FaultConfig.from_yaml(
        """
        version: "0.1"
        seed: 0
        rules:
          - name: every
            fault: timeout
            match: { method: tools/list }
            every_n: 2
        """
    )
    engine = FaultEngine(cfg)
    ctx = RpcContext(
        method="tools/list",
        tool_name=None,
        arguments=None,
        request_id=1,
        direction="client_to_upstream",
    )
    assert not engine.evaluate(ctx).inject
    assert engine.evaluate(ctx).inject
