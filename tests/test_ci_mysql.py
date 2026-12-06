"""The mysql CI job's report check (scripts/ci_mysql.py) fails closed."""

import importlib.util
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "ci_mysql.py"
spec = importlib.util.spec_from_file_location("ci_mysql", SCRIPT)
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


def report(tmp_path, *cases):
    body = "".join(
        f'<testcase file="tests/test_mysql_lane.py" name="{name}">{inner}</testcase>'
        for name, inner in cases
    )
    path = tmp_path / "mysql.xml"
    path.write_text(f'<testsuites><testsuite name="pytest">{body}</testsuite></testsuites>')
    return path


def test_passes_are_accepted(tmp_path, capsys):
    ci.verify_report(report(tmp_path, ("test_a", ""), ("test_b", "")))
    assert "2 passed" in capsys.readouterr().out


@pytest.mark.parametrize(
    "cases,message",
    [
        ((), "zero tests"),
        ((("test_a", ""), ("test_b", '<skipped message="no server"/>')), "Unexpected MySQL skip"),
        ((("test_a", '<failure message="boom"/>'),), "case failed"),
        ((("test_a", '<error message="setup"/>'),), "case failed"),
    ],
)
def test_an_empty_skipped_or_failed_lane_fails(tmp_path, cases, message):
    with pytest.raises(SystemExit, match=message):
        ci.verify_report(report(tmp_path, *cases))


def test_only_an_exactly_listed_skip_is_allowed(tmp_path, monkeypatch):
    node = "tests/test_mysql_lane.py::test_b"
    monkeypatch.setattr(ci, "EXPECTED_SKIPS", {node: "8.0 lacks it"})
    ci.verify_report(
        report(tmp_path, ("test_a", ""), ("test_b", '<skipped message="8.0 lacks it"/>'))
    )
    with pytest.raises(SystemExit, match="Unexpected MySQL skip"):
        ci.verify_report(report(tmp_path, ("test_a", ""), ("test_b", '<skipped message="other"/>')))


def test_the_mysql_job_verifies_its_report_and_ignores_the_ssh_modules():
    steps = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]["mysql"][
        "steps"
    ]
    run = "\n".join(step.get("run", "") for step in steps)
    assert "--junitxml=" in run and "scripts/ci_mysql.py verify" in run
    assert "--ignore=tests/test_mysql_ssh.py" in run and "--ignore=tests/test_ssh_sshd.py" in run
