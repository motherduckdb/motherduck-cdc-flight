"""The installation upgrade plan and its digest (deploy/installation_plan.py)."""

import dataclasses
import json

import pytest
from readonly_connection import ReadOnlyQueries
from test_deploy_notifier import FILE, write
from test_inspection import ReadOnly, deployed_notifier, registered, setup_deployed
from test_setup_adapter import NEW, Live
from test_source_inventory import PIN, TARGET, World, t

from cdc_flight.core.ops import releases
from cdc_flight.deploy import (
    build_notifier,
    deploy_dive,
    deploy_notifier,
    inspection,
    installation_doctor,
    installation_file,
    installation_identity,
    manifest,
    notifier_adapter,
    setup_adapter,
    setup_flight,
    support,
    transitions,
    upgrade_cli,
)
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import installation_plan as plans

IDENTITY = installation_identity.Identity("owner", "org-1", "my-org", "us-east-1")
STEP = inspection.PlannedStep(
    "update",
    content="c" * 64,
    before={"current_version": "3", "fingerprint": "f" * 64},
    changes=("apply: update source_code",),
    dependents=(),
)
FILE_TEXT = '[installation]\norg = "my-org"\nowner = "owner"\nsources = ["s"]\n'
FILE_TEXT += '[source.s]\nfile = "s.toml"\n'


class Fake(ReadOnly):
    con = None  # only the stubbed catalog reads would use it

    def database_exists(self, name):
        return True

    def alert_settings(self, source, database="cdc_ops"):
        return []


@pytest.fixture
def real_catalog():
    """A test that reads a real catalog: nothing of the Setup adapter's reads is stubbed."""


@pytest.fixture(autouse=True)
def setup_reads(monkeypatch, request):
    """FakeMD has no catalog or listings: the Setup adapter finds everything there."""
    if not {"world", "real_catalog"} & set(request.fixturenames):
        monkeypatch.setattr(setup_adapter, "missing_effects", lambda md, dive: ((), ()))
        monkeypatch.setattr(setup_adapter, "missing_schema", lambda md, only=None: ())
        monkeypatch.setattr(setup_flight, "setup_rows", lambda con: {})


def installation(tmp_path, extra=""):
    return installation_file.load_text(FILE_TEXT + extra, str(tmp_path))


def managed_notifier(tmp_path, md=None):
    write(tmp_path, FILE)
    found = installation(tmp_path, '[notifier]\nmode = "managed"\nfile = "notifier.toml"\n')
    md = md or Fake()
    fid = deployed_notifier(md, deploy_notifier.load(found.notifier.file))
    md.rows = [registered("*", "notify", fid)]
    return found, md, fid


def plan(tmp_path, step=STEP, installed=None, md=None, identity=IDENTITY, version="1.2.3"):
    installed = installed or installation(tmp_path)
    shared = plans.shared_steps(md or Fake().freeze(), installed, version, version)
    return plans.assemble(identity, installed, version, [("s", step, {})], shared)


def test_the_encoding_is_pinned():
    document = {"schema": 1, "b": [1, None], "a": {"é": "x"}}
    assert plans.encoded(document) == b'{"a":{"\\u00e9":"x"},"b":[1,null],"schema":1}'
    assert plans.digest(document) == "u2:d63b8a509cb25da95fc524e8232910ac"


def test_a_complete_plan_has_a_digest_that_is_stable(tmp_path):
    first = plan(tmp_path)
    assert plans.exit_code(first) == 0 and first["digest"].startswith("u2:")
    assert plan(tmp_path)["digest"] == first["digest"]
    assert f"installation digest: {first['digest']}" in plans.as_text(first)


@pytest.mark.parametrize(
    "field, value",
    [
        ("content", "d" * 64),
        ("before", {"current_version": "4", "fingerprint": "f" * 64}),
        ("before", {"current_version": "3", "fingerprint": "e" * 64}),
        ("action", "unchanged"),
        ("id", "another"),
        ("dependents", ("t",)),
        ("changes", ("apply: update schedule",)),
    ],
)
def test_every_part_of_a_step_moves_the_digest(tmp_path, field, value):
    changed = dataclasses.replace(STEP, **{field: value})
    assert plan(tmp_path, changed)["digest"] != plan(tmp_path)["digest"]


def test_identity_target_and_modes_move_the_digest(tmp_path):
    usual = plan(tmp_path)["digest"]
    moved = dataclasses.replace(IDENTITY, region="eu-central-1")
    assert plan(tmp_path, identity=moved)["digest"] != usual
    assert plan(tmp_path, version="1.2.4")["digest"] != usual
    deferred = installation(tmp_path, '[dive]\nmode = "inspect-only"\n')
    assert plan(tmp_path, installed=deferred)["digest"] != usual


@pytest.mark.parametrize("action, code", [("blocked", 2), ("unknown", 3)])
def test_a_blocked_or_unknown_step_leaves_nothing_to_approve(tmp_path, action, code):
    out = plan(tmp_path, inspection.PlannedStep(action, "why"))
    assert plans.exit_code(out) == code and out["digest"] is None
    assert "nothing to approve" in plans.as_text(out) and "inspect-only" in plans.as_text(out)


def test_a_managed_dive_is_never_covered_yet(tmp_path):
    dive = '[dive]\nmode = "managed"\ntitle = "t"\nshare = "md:_share/x/y"\n'
    out = plan(tmp_path, installed=installation(tmp_path, dive))
    assert plans.exit_code(out) == 3 and out["digest"] is None


def test_a_managed_notifier_is_planned_and_its_file_is_bound(tmp_path, monkeypatch):
    installed, md, fid = managed_notifier(tmp_path)
    md.freeze()
    out = plan(tmp_path, installed=installed, md=md)
    (part,) = [p for p in out["shared"] if p["component"] == "notifier"]
    assert part["action"] == "update"  # its row isn't as this release records it
    assert any("default alert settings" in c for c in part["changes"])
    assert any(n.startswith("alerts: ") for n in part["notes"])
    monkeypatch.setattr(notifier_adapter, "_recorded", lambda md, nf, flight: True)
    out = plan(tmp_path, installed=installed, md=md)
    (part,) = [p for p in out["shared"] if p["component"] == "notifier"]
    assert part["action"] == "unchanged" and out["digest"]
    installed.notifier.file.write_text(installed.notifier.file.read_text() + "# edited\n")
    assert plan(tmp_path, installed=installed, md=md)["digest"] != out["digest"]
    for text in (plans.as_text(out), json.dumps(out)):
        assert not [v for v in (fid, "cdc_alerts", "notifier.toml", "md:_share") if v in text]


def test_a_bad_notifier_file_is_unknown_without_its_text(tmp_path):
    installed, md, _ = managed_notifier(tmp_path)
    installed.notifier.file.write_text("private-broken =")
    out = plan(tmp_path, installed=installed, md=md.freeze())
    assert plans.exit_code(out) == 3
    assert "private-broken" not in json.dumps(out)


def test_an_absent_managed_setup_flight_blocks(tmp_path):
    out = plan(tmp_path, installed=installation(tmp_path, '[setup]\nmode = "managed"\n'))
    assert plans.exit_code(out) == 2 and out["digest"] is None


def test_the_digest_of_a_known_plan_is_pinned(tmp_path):
    """The whole input document, so a renamed or added key is noticed: a new PREFIX."""
    assert plan(tmp_path)["digest"] == "u2:75a3a9934de74a64d534345f415b7647"


def test_the_text_says_what_the_file_says_of_a_component(tmp_path):
    text = plans.as_text(
        plan(tmp_path, installed=installation(tmp_path, '[dive]\nmode = "absent"\n'))
    )
    assert text.startswith("Plan to upgrade owner's installation in my-org to 1.2.3 ")
    assert "The notifier Flight: left as it is (not in the installation file)" in text
    assert "The operations Dive: left as it is (marked absent in the installation file)" in text


def test_a_source_of_the_file_without_a_step_leaves_nothing_to_approve(tmp_path):
    installed = installation(tmp_path)
    out = plans.assemble(IDENTITY, installed, "1.2.3", [], [])
    assert [(s["source"], s["action"]) for s in out["sources"]] == [("s", "unknown")]
    assert plans.exit_code(out) == 3 and out["digest"] is None


class Guarded(ReadOnlyQueries):
    def execute(self, sql, params=()):
        # DuckDB has no Flights secret type to create one in (World's fake_secrets).
        return super().execute(sql.replace("duckdb_secrets()", "fake_secrets"), params)


@pytest.fixture
def world(tmp_path, monkeypatch):
    for version in (PIN, TARGET):
        monkeypatch.setitem(support.TIERS, version, support.DEPLOY)
    monkeypatch.setattr(transitions, "ORIGINS", (PIN,))
    built = World(tmp_path)
    built.deploy("shop")
    built.con.execute(
        "CREATE OR REPLACE MACRO md_user_info() AS TABLE SELECT 'owner' AS username, "
        "'org-1' AS org_id, 'my-org' AS org_name, 'us-east-1' AS region"
    )
    built.con.execute(
        "CREATE OR REPLACE MACRO md_all_databases() AS TABLE "
        "SELECT database_name AS alias, 'motherduck' AS type FROM duckdb_databases()"
    )
    yield built
    built.con.close()


def planned(world, tmp_path, extra=""):
    """The whole plan, on a connection that refuses anything but a read."""
    text = FILE_TEXT.replace('["s"]', '["shop"]').split("[source.s]")[
        0
    ]  # no override: a saved file
    guarded = Guarded(world.con)
    out = plans.plan(guarded, installation_file.load_text(text + extra, str(tmp_path)), TARGET)
    assert guarded.refused == []
    return out


def test_a_deployed_source_is_planned_reading_only(world, tmp_path):
    out = planned(world, tmp_path)
    (source,) = out["sources"]
    assert (source["source"], source["action"]) == ("shop", "update")
    assert plans.exit_code(out) == 0 and out["digest"] == planned(world, tmp_path)["digest"]
    assert str(world.id("shop", "apply")) not in json.dumps(out) + plans.as_text(out)


def test_a_live_change_moves_the_digest_and_names_the_source(world, tmp_path):
    first = planned(world, tmp_path)
    fid = world.id("shop", "preflight")
    world.fake.flights_[fid]["versions"][-1]["max_runtime_sec"] = 1234
    world.sync()
    second = planned(world, tmp_path)
    assert second["digest"] != first["digest"]
    assert second["fingerprints"] != first["fingerprints"]
    assert list(second["fingerprints"]) == ["installation", "source shop"]
    assert second["fingerprints"]["installation"] == first["fingerprints"]["installation"]
    assert f"source shop: {second['fingerprints']['source shop']}" in plans.as_text(second)


@pytest.mark.parametrize("field", ["source_code", "chart"])
def test_other_tool_content_moves_the_digest_and_names_the_source(
    world, tmp_path, monkeypatch, field
):
    first = planned(world, tmp_path)
    real = df.desired

    def other(src, command, ids, version):
        built = real(src, command, ids, version)
        return dataclasses.replace(built, **{field: getattr(built, field) + "\n# other"})

    monkeypatch.setattr(df, "desired", other)
    assert planned(world, tmp_path)["fingerprints"] != first["fingerprints"]


@pytest.mark.parametrize("component", ["notifier", "setup"])
def test_other_tool_content_of_a_shared_component_names_it(tmp_path, monkeypatch, component):
    md = Fake()
    installed, md, _ = managed_notifier(tmp_path, md)
    setup_deployed(md, version="1.2.3")
    extra = '[setup]\nmode = "managed"\n[notifier]\nmode = "managed"\nfile = "notifier.toml"\n'
    installed = installation(tmp_path, extra)
    md.freeze()

    def prints():
        shared = plans.shared_steps(md, installed, "1.2.3", "1.2.3")
        return plans.assemble(IDENTITY, installed, "1.2.3", [("s", STEP, {})], shared)

    first = prints()
    if component == "notifier":
        monkeypatch.setattr(build_notifier, "source", lambda: "other")
    else:
        real = setup_flight.definition
        monkeypatch.setattr(
            setup_flight,
            "definition",
            lambda *a: dataclasses.replace(real(*a), source_code="other"),
        )
    second = prints()
    moved = {n for n, v in second["fingerprints"].items() if first["fingerprints"].get(n) != v}
    assert moved == {component}


def test_a_checkout_and_a_bad_file_are_refused(tmp_path, monkeypatch):
    path = tmp_path / "installation.toml"
    path.write_text("private-broken =")
    with pytest.raises(SystemExit, match="installed release"):
        upgrade_cli.main([str(path)])
    monkeypatch.setattr(upgrade_cli.origin, "checkout_root", lambda: None)
    with pytest.raises(SystemExit) as stopped:
        upgrade_cli.main([str(path)])
    assert "private-broken" not in str(stopped.value)


def test_the_dive_is_planned_with_what_the_plan_moves_first(world, tmp_path, monkeypatch):
    seen = {}

    def planned_dive(con, **kwargs):
        seen.update(kwargs)
        return inspection.PlannedStep("unchanged", content="c", before={}, dependents=())

    monkeypatch.setattr(deploy_dive, "planned", planned_dive)
    # World's status database holds only the tables a source's inventory reads.
    monkeypatch.setattr(setup_adapter, "missing_schema", lambda md, only=None: ())
    dive = '[dive]\nmode = "managed"\ntitle = "t"\nshare = "md:_share/x/y"\n'
    out = planned(world, tmp_path, dive + 'remove_buttons = ["shop:delete-source"]\n')
    assert plans.exit_code(out) == 0
    assert seen["remove_buttons"] == ("shop:delete-source",)
    assert set(seen["upgrading"]) == {"shop"} and "apply" in seen["upgrading"]["shop"]


def test_the_installation_part_names_identity_and_modes(tmp_path):
    usual = plan(tmp_path)
    moved = plan(tmp_path, identity=dataclasses.replace(IDENTITY, region="eu-central-1"))
    assert moved["fingerprints"]["installation"] != usual["fingerprints"]["installation"]
    assert moved["fingerprints"]["source s"] == usual["fingerprints"]["source s"]


def test_an_override_file_is_bound_whole(world, tmp_path):
    """An apply saves the file's text, so a comment moves the digest too."""
    path = world.path("shop")
    world.con.execute("DELETE FROM cdc_deploy.main.deploy_files")
    extra = f'[source.shop]\nfile = "{path}"\n'
    first = planned(world, tmp_path, extra)
    path.write_text(path.read_text() + "# a note\n")
    second = planned(world, tmp_path, extra)
    assert first["digest"] and second["digest"] != first["digest"]


def test_a_usage_error_is_not_the_blocked_exit_code():
    with pytest.raises(SystemExit) as stopped:
        upgrade_cli.main(["--bogus"])
    assert isinstance(stopped.value.code, str)  # a SystemExit message exits 1


def test_a_source_registered_after_the_review_is_named_and_moves_the_digest(world, tmp_path):
    first = planned(world, tmp_path)
    assert first["unselected"] == [] and "doesn't list" not in plans.as_text(first)
    world.deploy("billing")
    second = planned(world, tmp_path)
    assert second["unselected"] == ["billing"] and second["digest"] != first["digest"]
    assert second["fingerprints"]["installation"] != first["fingerprints"]["installation"]
    assert "doesn't list (not planned): billing" in plans.as_text(second)


def test_a_shared_change_names_the_unlisted_sources_it_reaches(tmp_path):
    step = dataclasses.replace(STEP, dependents=("s", "other"))
    shared = [("notifier", "managed", step, {}), ("setup", "unspecified", None, {})]
    out = plans.assemble(IDENTITY, installation(tmp_path), "1.2.3", [("s", STEP, {})], shared)
    notifier, setup = out["shared"]
    assert notifier["unlisted_dependents"] == ["other"] and setup["unlisted_dependents"] == []
    assert "reaches sources the installation file doesn't list: other" in plans.as_text(out)
    same = [("notifier", "managed", dataclasses.replace(step, action="unchanged"), {})]
    out = plans.assemble(IDENTITY, installation(tmp_path), "1.2.3", [("s", STEP, {})], same)
    assert "reaches sources" not in plans.as_text(out)


def test_another_operations_database_is_said_to_be_the_reason(world, tmp_path):
    """0.7.0 read the other database and called a deployed source unrecorded, advising a
    deploy, which writes cdc_ops."""
    world.con.execute("ATTACH ':memory:' AS other_ops")
    extra = 'ops_database = "other_ops"\n'
    out = planned(world, tmp_path, extra)
    (source,) = out["sources"]
    assert source["action"] == "blocked" and plans.exit_code(out) == 2 and out["digest"] is None
    assert "record in cdc_ops only" in source["reason"]
    assert "registry doesn't name" not in plans.as_text(out)
    text = FILE_TEXT.replace('["s"]', '["shop"]').split("[source.s]")[0]
    found = installation_file.load_text(text + extra, str(tmp_path))
    report = installation_doctor.report(Guarded(world.con), found, TARGET)
    (checked,) = report["sources"]
    (line,) = checked["checks"]
    assert (line["id"], line["state"]) == ("source:ops_database", "problem")
    assert line["next_step"] == "remove ops_database from [installation]"
    said = installation_doctor.as_text(report)
    assert "record in cdc_ops only" in said and "deploy it" not in said
    assert installation_doctor.exit_code(report) == 2


def test_a_missing_operations_column_is_a_setup_step_the_digest_binds(tmp_path, real_catalog):
    """The real missing_schema(), on a database an older release left a column short."""
    md = Live(tmp_path)
    installed = installation_file.load_text(
        FILE_TEXT + '[setup]\nmode = "managed"\n', str(tmp_path)
    )

    def shown():
        shared = plans.shared_steps(md, installed, NEW, NEW)
        return plans.assemble(IDENTITY, installed, NEW, [("s", STEP, {})], shared)

    complete = shown()
    md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")
    older = shown()
    (part,) = [p for p in older["shared"] if p["component"] == "setup"]
    assert part["action"] == "update" and "adds cdc_ops.flights.logs_days" in part["changes"]
    assert older["digest"] != complete["digest"]
    assert "adds cdc_ops.flights.logs_days" in plans.as_text(older)
    # Without a managed Setup nothing adds it, so the Dive can't be approved.
    step = inspection.PlannedStep("update", before={}, dependents=())
    blocked = plans._readable(md, step)
    assert blocked.action == "blocked" and "cdc_ops.flights.logs_days" in blocked.reason


def test_an_unsupported_upgrade_blocks_the_source(world, tmp_path, monkeypatch):
    monkeypatch.setattr(transitions, "ORIGINS", ())
    out = planned(world, tmp_path)
    (source,) = out["sources"]
    assert source["action"] == "blocked" and out["digest"] is None
    assert f"upgrading from {PIN} to {TARGET} isn't supported" in source["reason"]
    assert "(docs/upgrading.md)" in source["reason"]


@pytest.mark.parametrize(
    "level, said", [(releases.QUEUE, True), (releases.FIRST_COPY_INTENT, False)]
)
def test_a_source_says_what_its_upgrade_switches_on(world, tmp_path, monkeypatch, level, said):
    recorded = {command: (level, False) for command in releases.STAMP}
    monkeypatch.setattr(df.MD, "release_levels", lambda self, source, database=None: recorded)
    (source,) = planned(world, tmp_path)["sources"]
    line = "this switches on retrying a new table's first copy"
    assert source["action"] == "update" and (line in source["changes"]) is said


@pytest.mark.parametrize(
    "release, action, note",
    [
        ("0.5.3", "update", "follow the 0.6.0 steps in docs/upgrading.md"),
        ("0.6.1", "update", None),
        ("0.7.0", "update", None),
        ("0.5.2", "blocked", None),  # a release this tool doesn't know
    ],
)
def test_what_the_preview_shows_of_each_releases_source(
    world, tmp_path, monkeypatch, release, action, note
):
    monkeypatch.setattr(transitions, "ORIGINS", ("0.6.0", "0.6.1", "0.7.0"))
    world.con.execute("DELETE FROM cdc_ops.main.flights")  # deploy() adds the rows again
    world.deploy("shop", **{f'package = "{t.SHA}"': f'package = "{release}"'})
    if release != "0.5.2":
        levels = manifest.load(release)["levels"]
        recorded = {command: (level, False) for command, level in levels.items()}
        monkeypatch.setattr(df.MD, "release_levels", lambda self, source, database=None: recorded)
    out = planned(world, tmp_path)
    (source,) = out["sources"]
    assert source["action"] == action
    assert note in source["notes"][0] if note else source["notes"] == [], source["notes"]
    text = plans.as_text(out)
    if action == "blocked":
        assert release in source["reason"] and out["digest"] is None
        return
    assert out["digest"] and ("by hand" in text) is bool(note)
    assert source["by_hand"] == (release if note else None)
    switched = [c for c in source["changes"] if c.startswith("this switches on")]
    assert "this switches on retrying a new table's first copy" in switched
    assert ("this switches on the rebuild queue" in switched) is (release == "0.5.3")
    if note:
        assert "settings not compared" in source["changes"][0]


@pytest.mark.parametrize("managed", [True, False])
def test_the_dive_waits_for_a_column_only_when_nothing_here_adds_it(
    tmp_path, monkeypatch, real_catalog, managed
):
    """Without cdc_deploy too: the installation whose Setup was never managed."""
    md = Live(tmp_path)
    md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")
    if not managed:
        md.con.real.execute("DETACH cdc_deploy")
    step = inspection.PlannedStep("update", before={}, dependents=())
    monkeypatch.setattr(plans, "_dive", lambda *args: step)
    extra = '[dive]\nmode = "managed"\ntitle = "CDC operations"\nshare = "md:_share/x/y"\n'
    if managed:
        extra = '[setup]\nmode = "managed"\n' + extra
    installed = installation_file.load_text(FILE_TEXT + extra, str(tmp_path))
    shared = {name: s for name, _, s, _ in plans.shared_steps(md, installed, NEW, NEW)}
    assert shared["dive"].action == ("update" if managed else "blocked")
    if not managed:
        assert "cdc_ops.flights.logs_days" in shared["dive"].reason


def test_notes_are_printed_and_not_digested(tmp_path):
    installed = installation_file.load_text(FILE_TEXT, str(tmp_path))

    def shown(note):
        sources = [("s", STEP, {"notes": [note]})]
        return plans.assemble(IDENTITY, installed, NEW, sources, [])

    assert shown("a")["digest"] == shown("b")["digest"]
