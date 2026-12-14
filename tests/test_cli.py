from pathlib import Path

from mcp_fault.cli import main

ROOT = Path(__file__).resolve().parents[1]


def test_validate_demo_policy():
    rc = main(["validate", str(ROOT / "policies" / "demo-faults.yaml")])
    assert rc == 0


def test_validate_bad_file():
    rc = main(["validate", str(ROOT / "README.md")])
    assert rc == 2


def test_report_text(tmp_path, capsys):
    trace = tmp_path / "t.jsonl"
    trace.write_text(
        '{"direction":"client_to_upstream","event":"request","method":"tools/list"}\n',
        encoding="utf-8",
    )
    rc = main(["report", str(trace), "--format", "text"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "Total requests" in out
