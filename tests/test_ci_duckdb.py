"""A duckdb CI leg: the suite on another duckdb than the lock's, through the reusable workflows'
`duckdb` input. No job uses one now (pyproject pins 2.0.1, which the 2.0.1 leg tested before the
pin moved); the input stays for the next version.

`uv run` re-syncs a venv to the lock, so a leg that installed another duckdb and then ran
`uv run pytest` would test the lock's and pass. Each leg job therefore sets UV_NO_SYNC, installs the leg's duckdb right
after `uv sync`, fails unless that's what's installed, and never syncs again; conftest also
refuses a session whose CDC_TEST_DUCKDB isn't the installed duckdb.
"""

import ast
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import yaml
from conftest import check_duckdb_leg, pinned_duckdb, pytest_itemcollected
from duckdb_exemptions import VERSION_BOUND

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
LEG = "9.9.9"  # any version: the planner and the checks only read it
INSTALL = "Install the leg's duckdb"


def workflow(name):
    return yaml.safe_load((WORKFLOWS / name).read_text())


def test_ci_runs_the_locks_duckdb_only():
    """Every job in every workflow runs the lock's duckdb: none passes the `duckdb` input, sets
    CDC_TEST_DUCKDB or has a duckdb matrix; a workflow sets CDC_TEST_DUCKDB only from its input."""
    flows = sorted(WORKFLOWS.glob("*.yml"))
    assert {"ci.yml", "nightly.yml", "release.yml"} <= {f.name for f in flows}
    for path in flows:
        flow = yaml.safe_load(path.read_text())
        env = flow.get("env", {})
        assert env.get("CDC_TEST_DUCKDB", "${{ inputs.duckdb }}") == "${{ inputs.duckdb }}", (
            path.name
        )
        for job_id, job in flow["jobs"].items():
            where = f"{path.name}:{job_id}"
            assert "duckdb" not in job.get("with", {}), where
            assert "CDC_TEST_DUCKDB" not in job.get("env", {}), where
            matrix = job.get("strategy", {}).get("matrix", {})
            rows = matrix.get("include", []) if isinstance(matrix, dict) else []
            assert isinstance(matrix, str) or "duckdb" not in matrix, where
            assert not any("duckdb" in row for row in rows), where


def leg_jobs():
    """Every job with the install step, with its workflow's env merged under its own."""
    for name in ("ci.yml", "postgres.yml", "nightly-postgres.yml"):
        flow = workflow(name)
        for job_id, job in flow["jobs"].items():
            steps = job.get("steps", [])
            if any(step.get("name") == INSTALL for step in steps):
                yield name, job_id, {**flow.get("env", {}), **job.get("env", {})}, steps


def test_every_leg_job_never_resyncs_and_checks_the_version():
    found = list(leg_jobs())
    names = {(name, job) for name, job, _, _ in found}
    assert names == {
        ("postgres.yml", "tests"),
        ("postgres.yml", "replica"),
        ("nightly-postgres.yml", "nightly"),
    }
    for name, job, env, steps in found:
        where = f"{name}:{job}"
        assert "'1'" in str(env.get("UV_NO_SYNC")), where  # every `uv run` in the job
        assert "duckdb" in str(env.get("CDC_TEST_DUCKDB")), where  # conftest's session check
        index = next(i for i, step in enumerate(steps) if step.get("name") == INSTALL)
        assert steps[index - 1].get("run") == "uv sync --dev --locked", where
        install = steps[index]["run"]
        assert 'uv pip install "duckdb==$CDC_TEST_DUCKDB"' in install, where
        assert '= "$CDC_TEST_DUCKDB"' in install, where  # fails the job unless installed
        later = [step.get("run", "") for step in steps[index + 1 :]]
        assert not any("uv sync" in run for run in later), where
        assert not any("UV_NO_SYNC" in str(step.get("env", {})) for step in steps), where


def test_the_postgres_leg_runs_every_pg16_shard_and_its_replica(tmp_path):
    import json
    import subprocess

    step = next(
        s for s in workflow("postgres.yml")["jobs"]["plan"]["steps"] if s.get("id") == "plan"
    )
    output = tmp_path / "out"
    subprocess.run(
        ["bash", "-e", "-c", step["run"]],
        cwd=tmp_path,
        env={"PATH": "/usr/bin:/bin", "CDC_TEST_DUCKDB": LEG, "GITHUB_OUTPUT": str(output)},
        check=True,
        capture_output=True,
    )
    result = dict(line.split("=", 1) for line in output.read_text().splitlines())
    tests = json.loads(result["tests"])["include"]
    assert [t["name"] for t in tests] == [
        f"duckdb {LEG} tests (PG16, shard {i}/6)" for i in range(1, 7)
    ]
    assert {t["major"] for t in tests} == {16}
    replicas = json.loads(result["replicas"])["include"]
    assert [r["name"] for r in replicas] == [f"duckdb {LEG} replica (PG16 primary + standby)"]


def test_a_session_on_the_wrong_duckdb_is_refused(monkeypatch):
    monkeypatch.setenv("CDC_TEST_DUCKDB", "0.0.0")
    with pytest.raises(pytest.UsageError, match="CDC_TEST_DUCKDB=0.0.0"):
        check_duckdb_leg()
    monkeypatch.setenv("CDC_TEST_DUCKDB", duckdb.__version__)
    check_duckdb_leg()
    monkeypatch.delenv("CDC_TEST_DUCKDB")
    check_duckdb_leg()


# --- exemptions: exact node ids, with reasons, only off the pin -----------------------------------


def test_each_exemption_names_a_real_test():
    for node, reason in VERSION_BOUND.items():
        path, _, function = node.partition("::")
        tree = ast.parse((ROOT / path).read_text())
        names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
        assert function in names, node
        assert reason.strip(), node


@pytest.mark.parametrize("installed_is_pin", [True, False])
def test_an_exemption_applies_only_off_the_pin(monkeypatch, installed_is_pin):
    node = "tests/test_ci_duckdb.py::test_the_pin_is_read_from_pyproject"
    monkeypatch.setattr("duckdb_exemptions.VERSION_BOUND", {node: "a reason"})
    pin = duckdb.__version__ if installed_is_pin else "0.0.0"
    monkeypatch.setattr("conftest.pinned_duckdb", lambda: pin)
    markers = []
    item = SimpleNamespace(nodeid=node, add_marker=markers.append)
    pytest_itemcollected(item)
    if installed_is_pin:
        assert markers == []
    else:
        [mark] = markers
        assert mark.name == "xfail" and mark.kwargs["strict"] is True
        assert mark.kwargs["reason"] == "a reason"


def test_the_pin_is_read_from_pyproject():
    assert pinned_duckdb().count(".") == 2
