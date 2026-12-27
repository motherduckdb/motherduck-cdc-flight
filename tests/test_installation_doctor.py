"""`cdc-flight-doctor --installation` (dev-docs/installation.md): the report over a local status
database and change log, on a connection that runs only reads."""

import json
import re
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
from readonly_connection import ReadOnlyQueries
from test_doctor import _clock, db, healthy  # noqa: F401 (fixtures)

from cdc_flight.core.ops import doctor, doctor_cli
from cdc_flight.deploy import installation_doctor as report
from cdc_flight.deploy import installation_file

DESCRIPTOR = """
[installation]
org = "private-org-name"
owner = "owner"
sources = ["s"]

[source.s]
file = "private-dir/s.toml"

[dive]
mode = "managed"
title = "private-title"
share = "private-share-ref"
"""
PRIVATE = ("private-dir", "private-title", "private-share-ref")


def installation(text=DESCRIPTOR):
    return installation_file.load_text(text, "/base")


@pytest.fixture
def seen(db):  # noqa: F811
    healthy(db)
    db.con.execute(
        "CREATE OR REPLACE MACRO md_user_info() AS TABLE SELECT 'owner' AS username, "
        "'org-1' AS org_id, 'private-org-name' AS org_name, 'us-east-1' AS region"
    )
    db.con.execute("CREATE TABLE databases (alias VARCHAR, type VARCHAR)")
    db.con.execute(
        "INSERT INTO databases VALUES ('cdc_internal', 'motherduck'), ('cdc_ops', 'motherduck')"
    )
    db.con.execute("CREATE MACRO MD_ALL_DATABASES() AS TABLE SELECT * FROM databases")
    guarded = ReadOnlyQueries(db.con)
    yield guarded
    assert guarded.refused == []


def test_the_envelope(seen):
    out = report.report(seen, installation())
    assert list(out) == [
        "installation", "observed", "checks", "sources", "shared", "upgrades", "unchecked"
    ]  # fmt: skip
    assert out["installation"] == 1
    assert out["observed"] == dict(
        org="private-org-name", org_id="org-1", region="us-east-1", user="owner"
    )
    (source,) = out["sources"]
    assert (source["source"], source["state"]) == ("s", "present")
    assert {tuple(c) for c in source["checks"]} == {("id", "state", "summary", "next_step", "kind")}
    assert {c["kind"] for c in source["checks"] if c["state"] in ("ok", "note")} == {None}
    assert [(p["component"], p["mode"], len(p["checks"])) for p in out["shared"]] == [
        ("setup", "unspecified", 0),
        ("notifier", "unspecified", 0),
        ("dive", "managed", 1),
    ]
    assert any("by name" in line for line in out["unchecked"])


def test_a_component_nobody_inspected_is_not_healthy(seen):
    out = report.report(seen, installation())
    assert report.exit_code(out) == 3
    without = installation(DESCRIPTOR.split("[dive]")[0])
    assert report.exit_code(report.report(seen, without)) == 0


def test_source_states(seen, db):  # noqa: F811
    listed = installation(DESCRIPTOR.replace('["s"]', '["s", "gone", "nowhere"]'))
    db.add("deleted_sources", source_id="gone", deleted_at="2026-01-01", run_id="d")
    out = report.report(seen, listed)
    assert [(s["source"], s["state"]) for s in out["sources"]] == [
        ("s", "present"),
        ("gone", "deleted"),
        ("nowhere", "absent"),
    ]
    assert report.exit_code(out) == 2
    missing = out["sources"][2]["checks"]
    assert [(c["state"], c["kind"]) for c in missing] == [("problem", "verification")]


def test_a_failed_read_is_unknown_never_absent(seen, monkeypatch):
    def broken(src):
        raise duckdb.IOException("private-share-ref")

    monkeypatch.setattr(doctor, "known_source", broken)
    out = report.report(seen, installation())
    (source,) = out["sources"]
    assert source["state"] == "unknown"
    assert source["checks"][0]["kind"] == "retry" and source["checks"][0]["next_step"]
    assert report.exit_code(out) == 3


def test_every_problem_says_what_to_do(seen, db):  # noqa: F811
    db.con.execute("DELETE FROM fake_flights")
    out = report.report(seen, installation())
    bad = [c for c in report._every_check(out) if c["state"] in ("problem", "unchecked")]
    assert bad and all(c["next_step"] and c["kind"] for c in bad)


def test_every_doctor_check_id_has_a_kind():
    source = Path(doctor.__file__).read_text()
    written = set(re.findall(r'Check\(\s*f?"([a-z_-]+)', source))
    written |= {name for name in doctor.NAMES} | {run[0] for run in doctor.RUNS}
    written |= {"flight_change-log_database", "flight_status_database"}
    written -= {"flight_"}  # the two database lines, built from a name
    assert written - set(report.KINDS) - {"alert"} == set()


def test_text_and_json_carry_nothing_private(seen):
    out = report.report(seen, installation())
    for shown in (report.as_text(out), json.dumps(out)):
        assert not [value for value in PRIVATE if value in shown]


def test_the_guard_refuses_a_flight_start(seen):
    with pytest.raises(AssertionError):
        seen.execute("SELECT * FROM MD_RUN_FLIGHT(flight_id := NULL)")
    with pytest.raises(AssertionError):
        seen.execute("SELECT * FROM query('SELECT 1')")
    assert len(seen.refused) == 2
    seen.refused.clear()


def test_the_command(tmp_path, monkeypatch, capsys, seen, db):  # noqa: F811
    path = tmp_path / "production.toml"
    path.write_text(DESCRIPTOR)
    attached = []
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x" * 20)
    monkeypatch.setattr(doctor_cli, "connect", lambda *names: attached.append(names) or Kept())

    class Kept:
        def execute(self, sql, params=()):
            return seen.execute(sql, params)

        def close(self):
            pass

    with pytest.raises(SystemExit) as done:
        report.main(["--installation", str(path), "--json"])
    assert done.value.code == 3
    assert json.loads(capsys.readouterr().out)["installation"] == 1
    assert attached == [("cdc_internal", "cdc_ops", "s_mirror")]


@pytest.mark.parametrize("extra", [["--source", "s"], ["--ops-database", "x"]])
def test_the_command_refuses_a_mix(extra, tmp_path):
    with pytest.raises(SystemExit, match="takes no"):
        report.main(["--installation", str(tmp_path / "x.toml"), *extra])


def test_the_command_stops_on_a_wrong_identity(tmp_path, monkeypatch, seen):
    path = tmp_path / "production.toml"
    path.write_text(DESCRIPTOR.replace('owner = "owner"', 'owner = "private-someone"'))
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x" * 20)

    class Kept:
        def execute(self, sql, params=()):
            return seen.execute(sql, params)

        def close(self):
            pass

    monkeypatch.setattr(doctor_cli, "connect", lambda *names: Kept())
    with pytest.raises(SystemExit, match="owner") as done:
        report.main(["--installation", str(path)])
    assert "private-someone" not in str(done.value)
    assert not [sql for sql in seen.ran if "ingest" in sql]


@pytest.mark.parametrize(
    "extra, said",
    [
        ("", "not in the installation file"),
        ('[dive]\nmode = "absent"\n', "marked absent in the installation file"),
        ('[dive]\nmode = "inspect-only"\n', "inspect-only"),
    ],
)
def test_text_says_what_the_file_says_of_a_component(seen, extra, said):
    out = report.report(seen, installation(DESCRIPTOR.split("[dive]")[0] + extra))
    assert f"\nThe operations Dive: {said}\n" in report.as_text(out)


def test_the_doctor_alone_imports_no_deploy_code():
    """`--source` needs nothing of the deploy tools: core's doctor modules don't import them."""
    loaded = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, cdc_flight.core.ops.doctor_cli\n"
            "print([m for m in sys.modules if m.startswith('cdc_flight.deploy')])",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert loaded.stdout.strip() == "[]"


@pytest.mark.parametrize("table", ["deleted_sources", "ingest_status"])
def test_an_unread_deletion_record_is_never_present(seen, monkeypatch, table):
    real = doctor.Source.rows

    def rows(self, name, *args, **kwargs):
        if name == table:
            raise duckdb.IOException("x")
        return real(self, name, *args, **kwargs)

    monkeypatch.setattr(doctor.Source, "rows", rows)
    (source,) = report.report(seen, installation())["sources"]
    assert source["state"] == "unknown"


def run_command(tmp_path, monkeypatch, execute, text=DESCRIPTOR):
    path = tmp_path / "production.toml"
    path.write_text(text)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x" * 20)

    class Kept:
        def close(self):
            pass

    Kept.execute = staticmethod(execute)
    monkeypatch.setattr(doctor_cli, "connect", lambda *names: Kept())
    with pytest.raises(SystemExit) as done:
        report.main(["--installation", str(path)])
    return done.value


def test_each_source_has_its_mirror_attached(tmp_path, monkeypatch, seen):
    attached = []

    def execute(sql, params=()):
        if sql.startswith("ATTACH "):
            attached.append(sql)
            return None
        return seen.execute(sql, params)

    two = DESCRIPTOR.replace('["s"]', '["s", "other"]')
    run_command(tmp_path, monkeypatch, execute, two)
    # the first source's mirror is connect()'s; the rest are attached here
    assert attached == ["ATTACH IF NOT EXISTS 'md:other_mirror' AS \"other_mirror\""]


def test_a_failed_identity_read_names_only_its_type(tmp_path, monkeypatch):
    def execute(sql, params=()):
        raise duckdb.IOException("private-share-ref")

    stopped = run_command(tmp_path, monkeypatch, execute)
    assert "IOException" in str(stopped) and "private-share-ref" not in str(stopped)
