import importlib.util
import os
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "ci_nightly.py"
spec = importlib.util.spec_from_file_location("ci_nightly", SCRIPT)
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


def test_nightly_gate_rejects_empty_or_skipped_runs(tmp_path):
    report = tmp_path / "report.xml"
    report.write_text("<testsuites/>")
    with pytest.raises(SystemExit, match="zero tests"):
        ci.verify_report(report)

    report.write_text(
        '<testsuite><testcase file="tests/test_gate_epoch.py" name="test_epoch">'
        '<skipped message="missing fixture"/></testcase></testsuite>'
    )
    with pytest.raises(SystemExit, match="Unexpected nightly skip"):
        ci.verify_report(report)

    suite = ElementTree.Element("testsuite")
    for node in ci.EXPECTED_NODES:
        file, name = node.split("::", 1)
        ElementTree.SubElement(suite, "testcase", file=file, name=name)
    ElementTree.ElementTree(suite).write(report)
    ci.verify_report(report)

    suite.remove(suite[-1])
    ElementTree.ElementTree(suite).write(report)
    with pytest.raises(SystemExit, match="Nightly node list mismatch"):
        ci.verify_report(report)


def test_missing_skip_message_still_fails(tmp_path):
    report = tmp_path / "report.xml"
    report.write_text(
        '<testsuite><testcase file="tests/test_gate_epoch.py" name="test_epoch">'
        "<skipped/></testcase></testsuite>"
    )
    with pytest.raises(SystemExit, match="Unexpected nightly skip"):
        ci.verify_report(report)


@pytest.mark.parametrize(
    "changed,expected",
    [
        (b"docs/flights.md\0dive/src/App.tsx\0", False),
        (b"docs/flights.md\0tests/test_perf_harness.py\0", True),
        (b"scripts/ci_nightly.py\0", True),
        (b"docs/flights.md", True),
        (b"", False),
    ],
)
def test_targeted_nightly_paths(monkeypatch, changed, expected):
    monkeypatch.setattr(
        ci.subprocess,
        "check_output",
        lambda command: b"base-sha\n" if command[1] == "merge-base" else changed,
    )
    assert ci.targeted_pr("base", "head") is expected


def test_nightly_node_list_exactly_matches_collection():
    env = os.environ.copy()
    for name in ("CDC_TEST_SHARD", "CDC_TEST_MD", "PYTEST_ADDOPTS"):
        env.pop(name, None)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "--ignore=tests/test_ssh_sshd.py",
            "-m",
            "nightly",
        ],
        cwd=SCRIPT.parents[1],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    collected = sorted(line for line in result.stdout.splitlines() if line.startswith("tests/"))
    assert collected == sorted(ci.EXPECTED_NODES)
