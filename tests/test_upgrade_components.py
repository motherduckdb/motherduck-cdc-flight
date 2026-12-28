"""The upgrade's components (deploy/upgrade_components.py): one pass from the plan to the four
approvals, the executor carrying them out, and the wait for runs of the old code. The adapters'
own rules are in their tests."""

import collections
import dataclasses
import types

import duckdb
import pytest
import test_source_inventory as ts
from test_dive_adapter import Md as DiveMd
from test_dive_inspect import BUNDLE, OWNER, SHARE
from test_setup_adapter import NEW, TITLE, Con, Live
from test_source_adapter import Live as SourceLive
from test_source_adapter import approve, deployed

from cdc_flight.core.ops import releases
from cdc_flight.deploy import deploy_dive, installation_file, installation_identity, transitions
from cdc_flight.deploy import installation_plan as plans
from cdc_flight.deploy import journal as jn
from cdc_flight.deploy import upgrade_apply as ua
from cdc_flight.deploy import upgrade_components as uc

FILE = f"""
[installation]
org = "my-org"
owner = "{OWNER}"
sources = ["shop"]
[source.shop]
file = "shop.toml"
[setup]
mode = "managed"
[dive]
mode = "managed"
title = "{TITLE}"
share = "{SHARE}"
"""
world = ts.world
deployable = ts.deployable

DATABASES = dict(database="cdc_internal", ops_database="cdc_ops")
IDENTITY = installation_identity.Identity(
    username=OWNER, org_id="org-1", org_name="my-org", region="r1"
)


class Both(Con):
    """One catalog answering Setup's two listing counts and everything the Dive step reads."""

    def __init__(self, tmp_path):
        super().__init__(tmp_path)
        self.dive = DiveMd(self.real)
        self.dive.flights = {}

    def execute(self, sql, params=()):
        if "MD_" not in sql or "count(*) FROM MD_LIST_D" in sql:
            return super().execute(sql, params)
        self.ran.append(sql)
        return self.dive.execute(sql, list(params or ()))


@pytest.fixture
def md(tmp_path, monkeypatch):
    bundle = tmp_path / "index.tsx"
    bundle.write_text(BUNDLE)
    monkeypatch.setattr(deploy_dive, "BUNDLE", bundle)
    built = Live(tmp_path)
    built.con.real.close()
    built.con = Both(tmp_path)
    deploy_dive.create_schema(built.con.real, "cdc_ops")
    monkeypatch.setattr(installation_identity, "check", lambda con, installation: IDENTITY)
    monkeypatch.setattr(uc.deploy_flights, "MD", lambda con: built)
    monkeypatch.setattr(plans, "source_steps", lambda *args: ([], {}, ()))
    return built


def journal():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_deploy")
    return jn.Journal(con)


def test_a_missing_column_is_shown_bound_added_and_then_read_by_the_dive(md, tmp_path):
    # No sources: their adapter's own tests and test_upgrade_source.py hold that half.
    installed = dataclasses.replace(installation_file.load_text(FILE, str(tmp_path)), sources=())
    md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")

    plan, components = uc.build(md.con, installed, NEW)
    assert plan["digest"], (plan["blocked"], plan["unknown"])
    assert "adds cdc_ops.flights.logs_days" in plans.as_text(plan)
    assert [c.name for c in components] == ["setup", "dive:cdc_ops"]
    assert components[0].approval["approval"]["schema"] == ("cdc_ops.flights.logs_days",)

    mine = journal()
    upgrade_id = ua.apply(
        mine, plan, components, expect=plan["digest"], databases=DATABASES, say=lambda line: None,
    )  # fmt: skip
    assert upgrade_id and mine.upgrade(upgrade_id)["state"] == "finished"
    assert md.con.real.execute("SELECT count(logs_days) FROM cdc_ops.main.flights").fetchone()
    assert md.con.dive.writes == ["content", "metadata"] and md.updates == 1

    # What the journal keeps makes the same components again.
    kept = mine.upgrade(upgrade_id)["approvals"]
    env = uc.Env(md, None, installed)
    assert sorted(c.name for c in uc.rebuild(env, kept)) == ["dive:cdc_ops", "setup"]
    after, nothing = uc.build(md.con, installed, NEW)
    assert after["digest"] and nothing == []


class Runs:
    """md.state and md.runs of the Flights of one source."""

    def __init__(self, versions, runs):
        self.versions, self.listed = versions, runs
        self.asked = collections.Counter()

    def state(self, flight_id):
        return dict(current_version=self.versions[flight_id]), {}

    def runs(self, flight_id):
        self.asked[flight_id] += 1
        return self.listed.get(flight_id, [])


class Beats:
    def __init__(self):
        self.count = 0

    def beat(self):
        self.count += 1


def source(md, steps, clock):
    approved = uc.source_adapter.Approval(
        source="shop", version=NEW, digest="d", content="c", package="0.0.1", steps=steps,
        file={}, registry=None, releases=None, levels={}, target_levels={},
    )  # fmt: skip
    env = uc.Env(
        md, None, None, clock=lambda: clock[0],
        sleep=lambda s: clock.__setitem__(0, clock[0] + s), say=lambda line: None,
    )  # fmt: skip
    return uc.Source(env, "source:shop", {}, approved, None)


def step(flight_id, action="update", version=1):
    return dict(flight_id=flight_id, action=action, version=str(version))  # as approve() holds it


@pytest.mark.parametrize(
    "current, run_version, waits",
    [
        (1, 1, True),  # not updated yet: every unfinished run is old
        (2, 1, True),  # updated: a run of the old version is still going
        (2, 2, False),  # a run of the new code
    ],
)
def test_only_runs_of_the_old_code_are_waited_for(current, run_version, waits):
    run = dict(run_number=7, status="RUN_STATUS_RUNNING", flight_version=run_version)
    md = Runs({"f": current}, {"f": [run]})
    component, beats = source(md, {"apply": step("f")}, [0]), Beats()
    if not waits:
        component._wait(beats, ("apply",))
        assert beats.count == 0
        return
    with pytest.raises(ua.ComponentStopped) as stopped:
        component._wait(beats, ("apply",))
    assert (
        stopped.value.state == ua.CONFLICT
        # The executor puts the source's name in front: the reason doesn't say it again.
        and stopped.value.reason == "old code is still running: run 7 of its apply Flight"
    )
    assert beats.count == transitions.RUN_WAIT_S // transitions.POLL_S


def test_an_unchanged_flights_current_runs_are_not_old(md):
    run = dict(run_number=1, status="RUNNING", flight_version=3)
    runs = Runs({"f": 3}, {"f": [run]})
    source(runs, {"apply": step("f", "unchanged", 3)}, [0])._wait(Beats(), ("apply",))
    assert runs.asked["f"] == 1


def test_the_releases_records_wait_and_other_phases_do_not():
    waited, told = [], []
    journal = type("J", (), dict(intent=told.append, done=None))()
    wrapped = uc._BeforeReleases(journal, lambda: waited.append(True))
    for name in ("flight", "file", "registry", "releases"):
        wrapped.intent(type("P", (), dict(name=name))())
    assert waited == [True] and len(told) == 4


def test_every_run_is_listed_over_pages(monkeypatch):
    md = uc.deploy_flights.MD(None)
    pages = [[dict(run_number=n) for n in range(500, 0, -1)], [dict(run_number=1)], []]
    offsets = []
    monkeypatch.setattr(md, "_rows", lambda sql, params: offsets.append(params[1]) or pages.pop(0))
    assert len(md.runs("f")) == 500 and offsets == [0, 500, 501]


def test_a_flight_of_a_real_approval_counts_as_not_updated(deployable, world):
    """The approval's version is text and the live one a number."""
    deployed(world)
    approved = approve(world)
    reads = uc.deploy_flights.MD(ts.Guard(world.con))
    env = uc.Env(reads, None, None)
    component = uc.Source(env, "source:shop", {}, approved, None)
    updating = {s["flight_id"] for s in approved.steps.values() if s["action"] == "update"}
    new = component._new_code(tuple(approved.steps))
    assert updating and {new[flight] for flight in updating} == {None}


def test_an_edit_made_while_approving_stops_the_build(md, tmp_path, monkeypatch):
    installed = dataclasses.replace(installation_file.load_text(FILE, str(tmp_path)), sources=())
    md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")
    real = uc.setup_adapter.approve

    def edited(*args):
        approved = real(*args)  # as shown: only the second plan sees what follows
        md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN package")
        return approved

    monkeypatch.setattr(uc.setup_adapter, "approve", edited)
    with pytest.raises(ua.Stop) as stopped:
        uc.build(md.con, installed, NEW)
    assert "changed while it was being approved" in str(stopped.value)


@pytest.mark.parametrize(
    "changed",
    [dict(content="other"), dict(before={"current_version": "9"}), dict(schema=("cdc_ops.x.y",))],
    ids=["content", "before", "schema"],
)
def test_an_approval_that_holds_other_than_the_plan_showed_stops_the_build(
    md, tmp_path, monkeypatch, changed
):
    installed = dataclasses.replace(installation_file.load_text(FILE, str(tmp_path)), sources=())
    md.con.real.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")
    real = uc.setup_adapter.approve

    def other(*args):
        return dataclasses.replace(real(*args), **changed)

    monkeypatch.setattr(uc.setup_adapter, "approve", other)
    with pytest.raises(ua.Stop) as stopped:
        uc.build(md.con, installed, NEW)
    assert 'the "Setup" Flight changed while it was being approved' in str(stopped.value)


class Told:
    def intent(self, phase):
        pass

    def done(self, phase, evidence):
        pass

    def beat(self):
        pass


def test_a_sources_upgrade_waits_before_its_first_write_and_before_the_releases_records(
    deployable, world, monkeypatch
):
    """The queue gate, with a backfill Flight: its runs end before anything is written, the
    apply Flight's before the release records."""
    world.deploy("shop", **ts.ENABLED)
    ts.releases_table(world, **{command.replace("-", "_"): 0 for command in releases.STAMP})
    approved = approve(world)
    writes = SourceLive(world)
    writes.runs = lambda flight_id: []
    waited = []

    def wait(runs, flights, **kwargs):
        waited.append((set(flights), list(writes.writes)))

    monkeypatch.setattr(transitions, "wait_for_old_runs", wait)
    env = uc.Env(writes, uc.deploy_store.Store(writes.con), types.SimpleNamespace(org=ts.ORG))
    uc.Source(env, "source:shop", {}, approved, None).apply(Told(), lambda target: target)

    ids = {command: step["flight_id"] for command, step in approved.steps.items()}
    (first, before_any), (later, before_releases) = waited
    assert first == {ids["backfill"]} and before_any == []
    assert {ids["apply"], ids["backfill"]} <= later
    assert "update" in before_releases and "releases" not in before_releases
    assert "releases" in writes.writes


def test_an_adapters_stop_names_what_it_stopped_on():
    phases = [
        uc.source_adapter.Phase("flight", "apply", ua.CONFLICT, "it differs"),
        uc.source_adapter.Phase("inventory", None, ua.UNKNOWN, "a read failed"),
    ]

    class Stops(uc.Component):
        def _apply(self, journal, guard):
            raise uc.source_adapter.Stopped(phases)

    with pytest.raises(ua.ComponentStopped) as stopped:
        Stops(None, "source:shop", {}, None).apply(None, None)
    assert stopped.value.reason == "its apply Flight: it differs; a read failed"
    assert stopped.value.state == ua.CONFLICT


@pytest.mark.parametrize(
    "version, fingerprint, shown", [("1", "f", True), ("2", "f", False), ("1", "g", False)]
)
def test_a_source_approval_holds_the_state_the_plan_showed(version, fingerprint, shown):
    steps = {"apply": dict(version=version, fingerprint=fingerprint)}
    approved = types.SimpleNamespace(steps=steps)
    step = types.SimpleNamespace(before={"apply:version": "1", "apply:live": "f"})
    assert uc._as_shown(approved, step, {}) is shown
