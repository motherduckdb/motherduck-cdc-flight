import importlib.util
import subprocess
from pathlib import Path

import pytest
from pg_compat import COMPAT_FAMILIES, Gate

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "ci_postgres.py"
spec = importlib.util.spec_from_file_location("ci_postgres", SCRIPT)
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


def test_pr_paths_include_both_sides_of_renames_and_deletions(monkeypatch):
    pr = {"base": {"sha": "base"}, "head": {"sha": "head"}, "labels": []}
    changed = b"docs/setup.md\0"

    def git(command):
        if command == ["git", "merge-base", "base", "head"]:
            return b"ancestor\n"
        assert command == [
            "git",
            "diff",
            "--name-only",
            "-z",
            "--no-renames",
            b"ancestor",
            "head",
            "--",
        ]
        return changed

    monkeypatch.setattr(subprocess, "check_output", git)
    assert ci.narrow_pull_request(pr)
    changed = b"src/old.py\0docs/new.md\0"
    assert not ci.narrow_pull_request(pr)
    changed = b""
    assert not ci.narrow_pull_request(pr)
    changed = b"docs/setup.md\0"
    pr["labels"] = [{"name": "full-matrix"}]
    assert not ci.narrow_pull_request(pr)


def test_all_pr_modes_keep_six_pg16_shards_and_replicas():
    narrow, replicas = ci.plan(True, narrow=True)
    full, full_replicas = ci.plan(True)
    main, main_replicas = ci.plan()
    pg16 = [job["shard"] for job in full if job["major"] == 16]
    assert pg16 == [f"{i}/6" for i in range(1, 7)]
    assert [job["shard"] for job in narrow if job["major"] == 16] == pg16
    assert [job["major"] for job in narrow if not job["shard"]] == [13, 18]
    assert len(full) == 14 and len(main) == 12
    assert replicas == full_replicas == main_replicas
    assert [job["major"] for job in replicas] == [16, 18]


@pytest.mark.parametrize("conclusion", ["skipped", "failure", None])
def test_aggregate_gate_rejects_an_incomplete_matrix(conclusion):
    name = "tests (PG16, shard 1/6)"
    job = {"name": f"PostgreSQL / {name}", "conclusion": conclusion}
    with pytest.raises(SystemExit, match="PostgreSQL jobs differ from plan"):
        ci.verify([name], [{"jobs": [job]}])


def test_aggregate_gate_rejects_extra_or_duplicate_jobs():
    name = "tests (PG16, shard 1/6)"
    job = {"name": f"PostgreSQL / {name}", "conclusion": "success"}
    ci.verify([name], [{"jobs": [job]}])
    with pytest.raises(SystemExit, match="unexpected"):
        ci.verify([name], [{"jobs": [job, job]}])


@pytest.mark.parametrize("missing", sorted(COMPAT_FAMILIES))
def test_a_missing_compatibility_family_fails_collection(missing):
    with pytest.raises(pytest.UsageError, match=missing):
        Gate(COMPAT_FAMILIES, {}).require_families(COMPAT_FAMILIES - {missing}, "collected")
