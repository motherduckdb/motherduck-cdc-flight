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
from test_deploy_notifier import FILE, write
from test_doctor import _clock, db, healthy  # noqa: F401 (fixtures)
from test_inspection import ReadOnly, deployed_notifier, registered
from test_source_inventory import Guard, World

from cdc_flight.core.ops import doctor, doctor_cli
from cdc_flight.deploy import (
    deploy_dive,
    deploy_notifier,
    inspection,
    installation_file,
    origin,
    source_inventory,
    support,
)
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import installation_doctor as report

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


REAL_INVENTORY = source_inventory.inventory


@pytest.fixture(autouse=True)
def clean_inventory(monkeypatch):
    """The stand-in database holds no Flights or saved files: each source compares clean.
    The wiring to the real inventory has its own tests (REAL_INVENTORY)."""

    def inventory(md, store, sources, **kwargs):
        found = [source_inventory.SourceInventory(s, "present", False) for s in sources]
        return source_inventory.Inventory(tuple(found))

    monkeypatch.setattr(source_inventory, "inventory", inventory)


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
    if not db.con.execute(
        "SELECT 1 FROM duckdb_databases() WHERE database_name = 'cdc_internal'"
    ).fetchone():  # the command's connect() attaches it
        db.con.execute("ATTACH ':memory:' AS cdc_internal")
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
    assert [(p["component"], p["mode"], bool(p["checks"])) for p in out["shared"]] == [
        ("setup", "unspecified", False),
        ("notifier", "unspecified", False),
        ("dive", "managed", True),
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
    assert [(c["state"], c["kind"]) for c in missing if not c["id"].startswith("inventory:")] == [
        ("problem", "verification")
    ]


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
    assert [sql for sql in attached if "_mirror" in sql] == [
        "ATTACH IF NOT EXISTS 'md:other_mirror' AS \"other_mirror\""
    ]


def test_a_failed_identity_read_names_only_its_type(tmp_path, monkeypatch):
    def execute(sql, params=()):
        raise duckdb.IOException("private-share-ref")

    stopped = run_command(tmp_path, monkeypatch, execute)
    assert "IOException" in str(stopped) and "private-share-ref" not in str(stopped)


def with_components(tmp_path, mode="managed", org="private-org-name"):
    write(tmp_path, FILE.replace('org = "my-org"', f'org = "{org}"'))
    return installation_file.load_text(
        DESCRIPTOR.split("[dive]")[0]
        + f'[setup]\nmode = "{mode}"\n[notifier]\nmode = "{mode}"\nfile = "notifier.toml"\n',
        str(tmp_path),
    )


def shared(out, name):
    return next(p for p in out["shared"] if p["component"] == name)


@pytest.mark.parametrize("mode", ["managed", "inspect-only"])
def test_a_listed_flight_that_is_not_there_is_a_problem(seen, tmp_path, mode):
    out = report.report(seen, with_components(tmp_path, mode), md=ReadOnly().freeze())
    for name in ("setup", "notifier"):
        part = shared(out, name)
        assert part["state"] == "absent"
        missing = next(c for c in part["checks"] if c["id"] == f"{name}:missing")
        assert missing["state"] == "problem" and missing["kind"] == "decision"
        assert not any(c["id"] == f"{name}:absent" for c in part["checks"])
    assert report.exit_code(out) == 2
    assert "The notifier Flight: " + mode + ", absent" in report.as_text(out)


def test_a_deployed_notifier_is_inspected(seen, tmp_path):
    md, installed = ReadOnly(), with_components(tmp_path)
    fid = deployed_notifier(md, deploy_notifier.load(installed.notifier.file))
    md.rows = [registered("*", "notify", fid)]
    out = report.report(seen, installed, md=md.freeze())
    part = shared(out, "notifier")
    assert part["state"] == "present" and part["checks"]
    assert all(c["id"].startswith("notifier:") for c in part["checks"])
    for text in (report.as_text(out), json.dumps(out)):
        assert fid not in text and "cdc_alerts" not in text


def test_an_unreadable_listing_is_unknown(seen, tmp_path):
    md = ReadOnly()
    md.broken.add("flights")
    out = report.report(seen, with_components(tmp_path), md=md.freeze())
    for name in ("setup", "notifier"):
        part = shared(out, name)
        assert part["state"] == "unknown"
        assert any(c["state"] == "unchecked" and c["next_step"] for c in part["checks"])
    assert "secret_host" not in json.dumps(out)


def test_a_bad_or_foreign_notifier_file_is_said_without_its_text(seen, tmp_path):
    foreign = with_components(tmp_path, org="other-private-org")
    out = report.report(seen, foreign, md=ReadOnly().freeze())
    assert any(c["id"] == "notifier:org" for c in shared(out, "notifier")["checks"])
    foreign.notifier.file.write_text("private-broken =")
    out = report.report(seen, foreign, md=ReadOnly().freeze())
    assert any(c["id"] == "notifier:file" for c in shared(out, "notifier")["checks"])
    for text in (report.as_text(out), json.dumps(out)):
        assert "other-private-org" not in text and "private-broken" not in text


def test_the_real_md_reads_of_the_inspection_are_read_only(seen, db, tmp_path):  # noqa: F811
    db.con.execute(
        'CREATE MACRO MD_LIST_FLIGHTS("LIMIT" := 1, "OFFSET" := 0, owner_only := true) AS '
        "TABLE SELECT NULL::UUID AS flight_id, NULL AS flight_name, NULL AS owner_name "
        "WHERE false"
    )
    out = report.report(seen, with_components(tmp_path))
    # cdc_ops records a notifier the empty listing doesn't show: unknown, never absent.
    assert [shared(out, n)["state"] for n in ("setup", "notifier")] == ["absent", "unknown"]
    assert any("MD_LIST_FLIGHTS" in sql for sql in seen.ran)


@pytest.fixture
def world(tmp_path, monkeypatch):
    for version in ("0.0.1", "0.0.2"):
        monkeypatch.setitem(support.TIERS, version, support.DEPLOY)
    monkeypatch.setattr(origin, "version", lambda: "0.0.2")
    monkeypatch.setattr(source_inventory, "inventory", REAL_INVENTORY)
    built = World(tmp_path)
    yield built
    built.con.close()


def compared(world):
    guard = Guard(world.con)
    installed = installation(
        '[installation]\norg = "my-org"\nowner = "owner"\nsources = ["shop"]\n'
    )
    return report._inventory(guard, installed, df.MD(guard))


def test_each_source_gets_its_inventory_lines(world):
    world.deploy("shop")
    sources, shared_lines = compared(world)
    assert [(c["id"], c["state"]) for c in sources["shop"]] == [("inventory:ok", "ok")]
    assert shared_lines == []
    fid = world.id("shop", "apply")
    world.fake.flights_[fid]["summary"]["schedule_cron"] = "0 0 * * *"
    world.sync()
    lines = compared(world)[0]["shop"]
    assert {c["state"] for c in lines} == {"problem"}
    assert all(c["id"].startswith("inventory:") and c["next_step"] and c["kind"] for c in lines)
    assert str(fid) not in json.dumps(lines)


def test_an_inventory_that_fails_is_unchecked_for_every_source(world, monkeypatch):
    def broken(*args, **kwargs):
        raise duckdb.IOException("private-share-ref")

    monkeypatch.setattr(source_inventory, "inventory", broken)
    sources, _ = compared(world)
    (line,) = sources["shop"]
    assert line["state"] == "unchecked" and "IOException" in line["summary"]
    assert "private-share-ref" not in line["summary"]


def test_a_dive_without_a_title_and_share_is_unchecked(seen):
    out = report.report(
        seen, installation(DESCRIPTOR.split("[dive]")[0] + '[dive]\nmode = "inspect-only"\n')
    )
    (check,) = shared(out, "dive")["checks"]
    assert check["state"] == "unchecked" and "title and share" in check["summary"]


def test_the_report_places_the_inventory_lines(seen, monkeypatch):
    """A source nothing records says so once; the lines about no one source are the report's."""

    def inventory(md, store, sources, **kwargs):
        found = [source_inventory.SourceInventory(s, "absent", False) for s in sources]
        return source_inventory.Inventory(tuple(found), unselected=("elsewhere",))

    monkeypatch.setattr(source_inventory, "inventory", inventory)
    monkeypatch.setattr(
        source_inventory,
        "problems",
        lambda found: (inspection.Problem("inventory:absent", "problem", "x", "y", "decision"),),
    )
    out = report.report(
        seen,
        installation(
            DESCRIPTOR.replace('["s"]', '["nowhere"]').replace("[source.s]", "[source.nowhere]")
        ),
    )
    assert [c["id"] for c in out["sources"][0]["checks"]] == ["source"]
    assert [c["id"] for c in out["checks"]] == ["inventory:unselected"]


@pytest.mark.parametrize("state, code", [("present", "dive:ok"), ("absent", "dive:missing")])
def test_the_dive_found_or_not(seen, monkeypatch, state, code):
    def inspect(con, **kwargs):
        assert kwargs["title"] == "private-title" and kwargs["expect_user"] == "owner"
        return deploy_dive.DiveInspection(state, "owner")

    line = inspection.Problem("dive:ok" if state == "present" else "dive:absent", "ok", "x")
    monkeypatch.setattr(deploy_dive, "inspect", inspect)
    monkeypatch.setattr(deploy_dive, "problems", lambda found: (line,))
    part = shared(report.report(seen, installation()), "dive")
    assert part["state"] == state and [c["id"] for c in part["checks"]] == [code]
