"""The distribution's name lives in one place in src/ (cdc_flight/core/runtime/distribution.py), and every
other spelling of it (pyproject, the Dive, the workflow) equals it, so a rename is one edit plus
these literals, and a release never mixes names."""

import re
import tomllib
from pathlib import Path

from cdc_flight.core.runtime import distribution
from cdc_flight.deploy import build_flight, origin

ROOT = Path(__file__).resolve().parents[1]
OLD = "motherduck-pg-cdc-flight"
GITHUB = "https://github.com/motherduckdb/" + distribution.NAME


def test_src_spells_the_name_only_in_distribution_py():
    spelled = [
        str(p.relative_to(ROOT))
        for p in (ROOT / "src").rglob("*.py")
        if p.name != "distribution.py"
        and (distribution.NAME in p.read_text() or OLD in p.read_text())
    ]
    assert spelled == []
    assert distribution.FORMER_NAME == OLD


def test_the_deploy_tools_take_the_name_from_it():
    assert build_flight.PACKAGE == origin.PACKAGE == distribution.NAME
    assert build_flight.REPOSITORY == distribution.REPOSITORY
    stub = build_flight.stub("ingest", "0.3.1", "0.3.1")
    assert f"importlib.metadata.distribution({distribution.NAME!r})" in stub
    assert build_flight.requirements("0.3.1") == f"{distribution.NAME}==0.3.1\n"


def test_pyproject_and_the_workflow_name_the_same_distribution():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert project["project"]["name"] == distribution.NAME
    assert all(u.startswith(GITHUB) for u in project["project"]["urls"].values())
    assert f"{distribution.NAME}[ssh]" in project["dependency-groups"]["dev"]
    release = (ROOT / ".github/workflows/release.yml").read_text()
    assert f"pypi.org/project/{distribution.NAME}/" in release


def test_the_dive_reads_the_same_project_and_repository():
    release = (ROOT / "dive/src/release.ts").read_text()
    assert f"https://pypi.org/pypi/{distribution.NAME}/json" in release
    assert f"https://pypi.org/project/{distribution.NAME}/" in release
    assert GITHUB + "/blob/main/docs/upgrading.md" in release
    assert GITHUB + "/blob/" in (ROOT / "dive/src/docs.ts").read_text()


def test_the_old_name_is_left_only_in_history():
    """The old name stays where history and the move are described, nowhere else tracked."""
    import subprocess

    tracked = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files"], capture_output=True, text=True, check=True
    ).stdout.split()
    allowed = {
        "CHANGELOG.md",
        "docs/upgrading.md",
        "README.md",
        "src/cdc_flight/core/runtime/distribution.py",  # FORMER_NAME: releases up to 0.3.0
        "tests/test_distribution_name.py",
        "tests/test_deploy_installed.py",  # refusals naming a former-name release
    }
    found = [
        f
        for f in tracked
        if f not in allowed and f != "uv.lock" and OLD in (ROOT / f).read_text(errors="ignore")
    ]
    assert found == []
    assert re.search(r"^## 0\.2\.0", (ROOT / "CHANGELOG.md").read_text(), re.M)
