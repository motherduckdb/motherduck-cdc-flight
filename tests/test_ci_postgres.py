import ast
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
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
    changed = b"src/old.py\0docs/new.txt\0"
    assert not ci.narrow_pull_request(pr)
    changed = b"src/cdc_flight/sources/postgres/new.py\0src/cdc_flight/core/new.py\0"
    monkeypatch.setattr(Path, "is_file", lambda path: True)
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


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("docs/layout.svg", "safe"),
        ("dive/src/screens/source.tsx", "safe"),
        ("dive/runtime/main.tsx", "safe"),
        ("dive/gallery.html", "safe"),
        ("dive/package-lock.json", "full"),
        ("src/cdc_flight/core/ops/hold_codes.py", "safe"),
        ("src/cdc_flight/core/log/format2.py", "full"),
        ("src/cdc_flight/core/runtime/runtime.py", "full"),
        ("src/cdc_flight/core/apply/stored.sql", "full"),
        ("src/cdc_flight/sources/postgres/catalog.py", "full"),
        # The MySQL lane: its source modules and server config go full until a proven narrow rule.
        ("src/cdc_flight/sources/mysql/adapter.py", "full"),
        ("compose.yaml", "full"),
        ("tests/mysql/mysqld.sh", "full"),
        ("src/cdc_flight/core/log/ingest.py", "full"),
        ("tests/test_example.py", "test"),
        ("tests/pgstream.py", "full"),
        ("tests/conftest.py", "full"),
        ("tests/test_md_policy.py", "full"),
        ("tests/test_perf_harness.py", "full"),
        ("tests/test_layout.py", "full"),
        ("tests/fixtures/settings.json", "full"),
        ("flights/authority.json", "full"),
        ("scripts/ci_postgres.py", "full"),
        (".github/workflows/ci.yml", "full"),
        ("pyproject.toml", "full"),
        ("uv.lock", "full"),
        ("unknown.txt", "full"),
    ],
)
def test_reviewed_zones(filename, expected):
    assert ci.path_kind(Path(filename), has_zones=True) == expected


@pytest.mark.parametrize("path", sorted(ci.CORE_PG_FILES), ids=lambda path: path.as_posix())
def test_pg_shaped_core_paths_exist_and_require_full(path):
    assert (SCRIPT.parents[1] / path).is_file()
    assert ci.path_kind(path, has_zones=True) == "full"


def test_core_without_zone_enforcement_requires_full():
    assert ci.path_kind(Path("src/cdc_flight/core/errors.py"), has_zones=False) == "full"


def test_test_imports_and_consumers_are_followed_transitively(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    tests = Path("tests")
    tests.mkdir()
    good = tests / "test_safe.py"
    good.write_text("import pytest\n")
    assert ci.collectable_tests([good]) == [good]

    (tests / "test_consumer.py").write_text("import test_safe\nimport test_bridge\n")
    (tests / "test_bridge.py").write_text("from cdc_flight.sources.postgres import capture\n")
    assert not ci.collectable_tests([good])
    assert not ci.collectable_tests([tests / "test_consumer.py"])

    (tests / "test_consumer.py").unlink()
    core = Path("src/cdc_flight/core")
    core.mkdir(parents=True)
    (core / "helper.py").write_text("from .deeper import unused\n")
    (core / "deeper.py").write_text("from cdc_flight.sources.postgres import types\n")
    good.write_text("from cdc_flight.core import helper\n")
    assert not ci.collectable_tests([good])


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("def test_plain(tmp_path): pass\n", 0),
        ("import pytest\n@pytest.mark.postgres\ndef test_marked(): pass\n", 1),
        ("def test_fixture(simple): pass\n", 1),
        ("# no collected tests\n", 1),
    ],
)
def test_real_collection_checks_markers_and_fixture_closure(tmp_path, source, expected):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests/conftest.py").write_text(
        "import pytest\n@pytest.fixture\ndef pg_dsn(): pass\n"
        "@pytest.fixture\ndef simple(pg_dsn): pass\n"
    )
    (tmp_path / "tests/test_example.py").write_text(source)
    record_path = tmp_path / "collection.json"
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            str(SCRIPT),
            "inspect-collection",
            str(record_path),
            "tests/test_example.py",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode == expected, result.stdout + result.stderr
    if expected == 0:
        assert json.loads(record_path.read_text()) == {"accepted": True, "items": 1}
    else:
        assert not record_path.exists()


@pytest.mark.parametrize(
    ("record", "accepted"),
    [
        (None, False),
        ("{", False),
        ("null", False),
        ('{"accepted":true}', False),
        ('{"accepted":false,"items":2}', False),
        ('{"accepted":true,"items":true}', False),
        ('{"accepted":true,"items":0}', False),
        ('{"accepted":true,"items":1}', False),
        ('{"accepted":true,"items":2}', True),
    ],
)
def test_parent_requires_a_complete_positive_record(monkeypatch, record, accepted):
    def run(command, **kwargs):
        path = Path(command[4])
        assert not path.exists()
        if record is not None:
            path.write_text(record)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(subprocess, "run", run)
    assert ci.collect_independently(["tests/test_first.py", "tests/test_second.py"]) is accepted


def test_clean_process_exit_during_collection_still_requires_full(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("tests").mkdir()
    probe = Path("tests/test_truncated.py")
    probe.write_text(
        "import os\nimport pytest\n@pytest.mark.postgres\ndef test_pg(): pass\nos._exit(0)\n"
    )
    assert not ci.collectable_tests([probe])
    # Exercise the independent parent guard even if an opaque call evades the
    # static classification. The child really exits zero without finishing.
    assert not ci.collect_independently([probe])


@pytest.mark.parametrize(
    "source",
    [
        "import atexit",
        "from os import _exit",
        "import sys as system\nsystem.exit(0)",
        "import sys\nsys.modules.clear()",
        "if __name__ == '__main__': pass",
    ],
)
def test_process_and_module_mutations_require_full(tmp_path, monkeypatch, source):
    monkeypatch.chdir(tmp_path)
    Path("tests").mkdir()
    path = Path("tests/test_opaque.py")
    path.write_text(source)
    assert not ci.collectable_tests([path])


def workflow_jobs(name):
    path = SCRIPT.parents[1] / ".github" / "workflows" / name
    return yaml.safe_load(path.read_text())["jobs"]


@pytest.mark.parametrize("workflow,gate", [("ci.yml", "gate"), ("postgres.yml", "verify")])
def test_gate_depends_on_every_other_workflow_job(workflow, gate):
    jobs = workflow_jobs(workflow)
    assert set(jobs[gate]["needs"]) == jobs.keys() - {gate}


def test_missing_trusted_planner_never_uses_the_pr_head(tmp_path):
    step = next(
        step for step in workflow_jobs("postgres.yml")["plan"]["steps"] if step.get("id") == "plan"
    )
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts/ci_postgres.py").write_text("raise AssertionError('head planner ran')\n")
    output = tmp_path / "outputs"
    subprocess.run(
        ["bash", "-e", "-c", step["run"]],
        cwd=tmp_path,
        # The lock's leg: the duckdb leg's CDC_TEST_DUCKDB (set on that CI leg) plans its own matrix.
        env={k: v for k, v in os.environ.items() if k != "CDC_TEST_DUCKDB"}
        | {
            "GITHUB_EVENT_NAME": "pull_request",
            "PR_BASE": "missing",
            "PR_HEAD": "missing",
            "RUNNER_TEMP": str(tmp_path),
            "GITHUB_OUTPUT": str(output),
        },
        capture_output=True,
        check=True,
    )
    result = dict(line.split("=", 1) for line in output.read_text().splitlines())
    tests, replicas = ci.plan(True)
    assert json.loads(result["tests"]) == {"include": tests}
    assert json.loads(result["replicas"]) == {"include": replicas}
    assert json.loads(result["expected"]) == [row["name"] for row in tests + replicas]


def test_partial_paths_require_only_approved_regular_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    docs = Path("docs/setup.md")
    ui = Path("dive/src/screens/source.tsx")
    excluded = [
        Path(name)
        for name in (
            "docs/example.py",
            "docs/unlisted.toml",
            "dive/src/queries.ts",
            "dive/src/screens/new.tsx",
            "dive/runtime/main.tsx",
            "dive/package-lock.json",
            "pyproject.toml",
            "src/cdc_flight/core/new.py",
            ".github/workflows/ci.yml",
        )
    ]
    for path in [docs, ui, *excluded]:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    assert ci.partial_paths([docs])
    assert ci.partial_paths([docs, ui])
    assert not ci.partial_paths([])
    for path in excluded:
        assert not ci.partial_paths([docs, path])
    assert not ci.partial_paths([docs, Path("docs", "deleted").with_suffix(".md")])
    ui.unlink()
    ui.symlink_to(tmp_path / docs)
    assert not ci.partial_paths([ui])


def test_partial_matrix_preserves_all_specialist_postgres_jobs():
    tests, replicas = ci.plan(True, narrow=True, partial=True)
    ordinary, ordinary_replicas = ci.plan(True, narrow=True)
    pg16 = [row for row in tests if row["major"] == 16]
    assert len(pg16) == 6
    for row in pg16:
        assert row["name"].startswith("partial tests (PG16")
        assert set(row["selected_files"]) == set(ci.PARTIAL_PG16_FILES)
    assert [row for row in tests if row["major"] != 16] == [
        row for row in ordinary if row["major"] != 16
    ]
    assert replicas == ordinary_replicas


@pytest.mark.parametrize("file", ci.PARTIAL_PG16_FILES)
def test_partial_corpus_paths_exist(file):
    assert (SCRIPT.parents[1] / file).is_file()


@pytest.mark.parametrize(
    ("paths", "labels", "expected_name"),
    [
        ([Path("docs/setup.md")], [], "partial tests (PG16, shard 1/6)"),
        ([Path("docs/setup.md")], [{"name": "full-matrix"}], "tests (PG13, shard 1/4)"),
        ([Path("dive/src/queries.ts")], [], "tests (PG16, shard 1/6)"),
        ([Path("docs", "no-such-file").with_suffix(".md")], [], "tests (PG16, shard 1/6)"),
        (None, [], "tests (PG13, shard 1/4)"),
    ],
)
def test_partial_gate_plans_known_docs_only(tmp_path, monkeypatch, paths, labels, expected_name):
    monkeypatch.chdir(SCRIPT.parents[1])
    event = tmp_path / "event.json"
    event.write_text(json.dumps({"pull_request": {"labels": labels}}))
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_EVENT_NAME", "pull_request")
    monkeypatch.setenv("GITHUB_EVENT_PATH", str(event))
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(sys, "argv", [str(SCRIPT), "plan"])

    def changed_paths(request):
        if paths is None:
            raise subprocess.CalledProcessError(1, "git diff")
        return paths

    monkeypatch.setattr(ci, "changed_pr_paths", changed_paths)
    ci.main()
    result = dict(line.split("=", 1) for line in output.read_text().splitlines())
    jobs = json.loads(result["expected"])
    assert expected_name in jobs
    assert any(name.startswith("partial tests") for name in jobs) == expected_name.startswith(
        "partial tests"
    )


def literal_path(node):
    """Find literal path suffixes in direct strings, Path(...), and / joins."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        parts = (literal_path(node.left), literal_path(node.right))
        return "/".join(part for part in parts if part)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "Path":
        return "/".join(part for arg in node.args if (part := literal_path(arg)))
    return ""


def test_partial_corpus_contains_the_static_docs_and_presentation_readers():
    root = SCRIPT.parents[1]
    presentation = {path.as_posix() for path in ci.PARTIAL_UI_FILES}
    readers = set()
    for file in (root / "tests").glob("test_*.py"):
        # Count path-shaped literals conservatively, even if a particular use
        # only checks existence. Ignore prose and SQL that happen to cite a doc.
        for node in ast.walk(ast.parse(file.read_text(), filename=str(file))):
            path = literal_path(node)
            if path in presentation or (
                not any(char.isspace() for char in path)
                and (path == "docs" or path.startswith("docs/"))
            ):
                readers.add(file.relative_to(root).as_posix())
                break
    assert readers
    assert readers <= set(ci.PARTIAL_PG16_FILES), sorted(readers - set(ci.PARTIAL_PG16_FILES))


# --- the core zones: explicit, and checked against the content ---------------------------------

CORE_FILES = sorted(
    path.relative_to(SCRIPT.parents[1])
    for path in (SCRIPT.parents[1] / ci.CORE).rglob("*.py")
    if "__pycache__" not in path.parts
)
# PostgreSQL catalog and SQL markers: a core module containing one has a PostgreSQL contract.
PG_MARKERS = re.compile(
    r"pg_class|pg_catalog|regclass|pg_replication|pg_publication|current_setting|"
    r"server_version|pg_attribute|pg_namespace|pg_current_wal|pg_stat_|pg_extension|"
    r"pg_database|pg_roles|pg_logical_|pg_index|pg_constraint|pg_type\b|pg_get_|pg_proc|"
    r"txid_|relreplident|pg_lsn\b"
)


def test_every_core_file_is_in_exactly_one_zone():
    """A core module is either PostgreSQL-shaped (the PostgreSQL tier runs) or neutral (it
    doesn't), never neither: a new or moved core file must be classified, not defaulted."""
    assert CORE_FILES
    pg, neutral = set(ci.CORE_PG_FILES), set(ci.CORE_NEUTRAL_FILES)
    assert not pg & neutral, sorted(pg & neutral)
    assert set(CORE_FILES) == pg | neutral, {
        "unclassified": sorted(p.as_posix() for p in set(CORE_FILES) - pg - neutral),
        "missing": sorted(p.as_posix() for p in (pg | neutral) - set(CORE_FILES)),
    }


def test_a_core_file_with_postgresql_sql_is_pg_shaped():
    found = {
        path.as_posix(): sorted(set(PG_MARKERS.findall((SCRIPT.parents[1] / path).read_text())))
        for path in CORE_FILES
    }
    wrong = {
        name: hits for name, hits in found.items() if hits and Path(name) not in ci.CORE_PG_FILES
    }
    assert wrong == {}


def test_an_unclassified_core_file_fails_closed():
    assert ci.path_kind(ci.CORE / "log" / "new_module.py", has_zones=True) == "full"
    assert ci.path_kind(ci.CORE / "runtime" / "explain.py", has_zones=True) == "full"
    # A rename is a deletion plus an addition (changed_pr_paths, --no-renames): a neutral file's
    # new name is in neither set until it's listed, so the PR runs the full tier.
    assert ci.path_kind(ci.CORE / "ops" / "label_cli.py", has_zones=True) == "safe"
    assert ci.path_kind(ci.CORE / "ops" / "label_tool.py", has_zones=True) == "full"
