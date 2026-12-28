"""deploy/source_adapter.py: an approval, and each phase's state against it, over the source
inventory tests' World (real deploy code into a FakeMD, read through a refusing connection).
The "apply" here is the deploy's own parts, run one at a time."""

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_source_inventory as ts  # noqa: E402
from test_source_inventory import ORG, PIN, TARGET  # noqa: E402

from cdc_flight.core.ops import releases  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402
from cdc_flight.deploy import deploy_store  # noqa: E402
from cdc_flight.deploy import source_adapter as sa  # noqa: E402

world = ts.world
deployable = ts.deployable

# The level this code records, which an apply of its own release writes.
HERE = releases.STAMP["apply"]


def deployed(world, **replace):
    world.deploy("shop", **replace)
    ts.releases_table(world, **{c.replace("-", "_"): HERE - 1 for c in releases.STAMP})


def approve(world):
    guard = ts.Guard(world.con)
    found = world.inventory()[0]["shop"]
    return sa.approve(df.MD(guard), deploy_store.Store(guard), found, TARGET)


def compare(world, approval, **kw):
    guard = ts.Guard(world.con)
    return sa.compare(df.MD(guard), deploy_store.Store(guard), approval, org=ORG, **kw)


def states(phases):
    return {(p.name, p.command): p.state for p in phases}


def others(phases):
    return {name: state for (name, command), state in states(phases).items() if command is None}


class Apply:
    """The deploy's own apply, a part at a time, over what the inventory rebuilds."""

    def __init__(self, world, **kw):
        self.world = world
        found = world.inventory()[0]["shop"]
        self.plan = df.plan_source(world.fake, found.desired, TARGET)
        self.src = self.plan.src

    def flights(self, stop_after=None):
        done = []

        def guard(step, d):
            if stop_after is not None and len(done) == stop_after:
                raise RuntimeError("stopped")
            done.append(step.command)

        try:
            df.execute(self.world.fake, self.src, TARGET, self.plan.steps, guard=guard)
        except RuntimeError:
            pass
        self.world.sync()
        return done

    def file(self):
        src = self.src
        self.world.store.store("shop", src.org, src.text, src.ca_files, "d", src.package, TARGET, "owner")  # fmt: skip

    def registry(self):
        ok, rows = df.read_back(self.world.fake, self.src, TARGET)
        assert ok
        con = self.world.con
        con.execute("DELETE FROM cdc_ops.main.flights WHERE source_id = 'shop'")
        for row in df.registry_rows(self.src, rows):
            con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, "
                "flight_version, package, package_version, written_by, schedule, interval_s, "
                "max_runtime_sec, logs_enabled, logs_days) "
                "VALUES ('shop', ?, ?, ?, ?, ?, ?, 'owner', ?, ?, ?, ?, ?)",
                [row["command"], row["id"], row["name"], row["version"], self.src.package, TARGET,
                 row["schedule"], row["interval_s"], row["max_runtime_sec"], row["logs_enabled"],
                 row["logs_days"]],
            )  # fmt: skip

    def releases(self):
        ts.releases_table(self.world, **{c.replace("-", "_"): HERE for c in releases.STAMP})


def test_before_anything_every_phase_is_to_do(world):
    deployed(world)
    approval = approve(world)
    phases = compare(world, approval)
    assert set(states(phases).values()) == {"todo"}
    assert [p.name for p in phases if p.command is None] == ["file", "registry", "releases"]
    assert set(approval.steps) == {p.command for p in phases if p.command}
    assert json.loads(json.dumps(approval.steps)) == approval.steps
    assert "secret" not in json.dumps(approval.steps) + json.dumps(approval.file)


def test_each_part_of_an_apply_turns_done_and_the_rest_stays_to_do(world):
    deployed(world)
    approval = approve(world)
    apply = Apply(world)
    first = apply.flights(stop_after=2)
    found = states(compare(world, approval))
    assert {c for (n, c), s in found.items() if n == "flight" and s == "done"} == set(first)
    assert not set(found.values()) - {"done", "todo"}
    apply.flights()
    assert others(compare(world, approval)) == dict(file="todo", registry="todo", releases="todo")
    apply.file()
    assert others(compare(world, approval)) == dict(file="done", registry="todo", releases="todo")
    apply.registry()
    assert others(compare(world, approval)) == dict(file="done", registry="done", releases="todo")
    apply.releases()
    assert set(states(compare(world, approval)).values()) == {"done"}


def test_an_owners_edit_between_two_flights_stops_that_flight(world):
    deployed(world)
    approval = approve(world)
    Apply(world).flights(stop_after=1)
    command = list(approval.steps)[2]
    flight = world.fake.flights_[world.id("shop", command)]
    flight["versions"][-1]["max_runtime_sec"] += 1
    flight["summary"]["current_version"] += 1
    world.sync()
    found = states(compare(world, approval))
    assert found[("flight", command)] == "conflict"
    assert [c for (n, c), s in found.items() if s == "conflict" and n == "flight"] == [command]


@pytest.mark.parametrize("edit", ["grant", "inactive", "renamed", "gone"])
def test_what_only_a_hand_does_is_never_to_do(world, edit):
    deployed(world)
    approval = approve(world)
    fid = world.id("shop", "apply")
    if edit == "grant":
        world.fake.grants[fid] = 1
    elif edit == "inactive":
        world.fake.flights_[fid]["summary"]["status"] = "DISABLED"
    elif edit == "renamed":
        world.fake.flights_[fid]["summary"]["flight_name"] = "mine"
    else:
        del world.fake.flights_[fid]
    world.sync()
    phases = compare(world, approval)
    assert {"conflict"} <= set(states(phases).values())
    assert states(phases).get(("flight", "apply")) != "todo"


def test_a_saved_revision_a_row_or_a_level_nobody_approved_stops(world):
    deployed(world)
    approval = approve(world)
    world.con.execute("UPDATE cdc_ops.main.flights SET max_runtime_sec = 7 WHERE command = 'apply'")
    assert others(compare(world, approval))["registry"] == "conflict"
    ts.releases_table(world, apply=HERE + 3)
    assert others(compare(world, approval))["releases"] == "conflict"


def test_an_override_source_resumes_after_its_file_was_saved(world):
    world.deploy("shop", save=False)
    path = world.path("shop")
    guard = ts.Guard(world.con)
    found = world.inventory(overrides={"shop": path})[0]["shop"]
    approval = sa.approve(df.MD(guard), deploy_store.Store(guard), found, TARGET)
    assert approval.file["revision"] is None
    apply = Apply.__new__(Apply)
    apply.world, apply.plan = world, df.plan_source(world.fake, found.desired, TARGET)
    apply.src = apply.plan.src
    apply.flights()
    apply.file()
    phases = others(compare(world, approval, override=path))
    assert phases == dict(file="done", registry="todo", releases="not_applicable")


def test_a_database_that_appears_later_stops(world):
    world.deploy("shop")
    approval = approve(world)
    assert approval.releases is None
    assert others(compare(world, approval))["releases"] == "not_applicable"
    ts.releases_table(world)
    assert others(compare(world, approval))["releases"] == "conflict"


def test_a_failed_read_is_unknown_with_its_type_only(world, monkeypatch):
    deployed(world)
    approval = approve(world)

    def boom(*a, **k):
        raise OSError("postgres://user:pw@host")

    monkeypatch.setattr(df.MD, "grantees", boom)
    phases = compare(world, approval)
    assert "unknown" in states(phases).values()
    assert "pw@host" not in str(phases)


def test_a_blocked_step_has_nothing_to_approve(world):
    deployed(world)
    world.fake.grants[world.id("shop", "apply")] = 1
    world.sync()
    with pytest.raises(sa.Refused):
        approve(world)


def test_another_tools_content_is_a_conflict_even_where_nothing_would_change(world):
    deployed(world)
    approval = approve(world)
    Apply(world).flights()
    approval.steps["apply"]["content"] = "0" * 64
    assert states(compare(world, approval))[("flight", "apply")] == "conflict"
    assert PIN != TARGET


def test_alert_settings_compare_the_same_from_the_file_and_the_table(world):
    alerts = "[alerts]\nmuted_until = 2027-01-01T00:00:00Z\n[logs]"
    deployed(world, **{"[logs]": alerts})
    approval = approve(world)
    apply = Apply(world)
    apply.flights()
    apply.file()
    apply.registry()
    assert others(compare(world, approval))["registry"] == "done"
    world.con.execute("UPDATE cdc_ops.main.alert_settings SET enabled = false")
    assert others(compare(world, approval))["registry"] == "conflict"


def test_an_edited_override_stops_even_with_no_deploy_database(world, monkeypatch):
    world.deploy("shop", save=False)
    monkeypatch.setattr(deploy_store.Store, "attach", lambda self: False)
    path = world.path("shop")
    guard = ts.Guard(world.con)
    found = world.inventory(overrides={"shop": path})[0]["shop"]
    approval = sa.approve(df.MD(guard), deploy_store.Store(guard), found, TARGET)
    assert others(compare(world, approval, override=path))["file"] == "not_applicable"
    world.path("shop", **{"[logs]": "[alerts]\nmuted_until = 2030-01-01T00:00:00Z\n[logs]"})
    assert states(compare(world, approval, override=path)) == {("inventory", None): "conflict"}


@pytest.mark.parametrize(
    "message, state",
    [
        ("refused: couldn't read the source's store (OSError); retry", "unknown"),
        ("refused: missing Flights secret(s) ['cdc_pg']", "conflict"),
    ],
)
def test_a_refusal_on_resume_is_unknown_only_for_a_failed_read(world, monkeypatch, message, state):
    deployed(world)
    approval = approve(world)

    def refuse(*a, **k):
        raise SystemExit(message)

    monkeypatch.setattr(df, "plan_source", refuse)
    [phase] = compare(world, approval)
    assert phase.state == state and "cdc_pg" not in phase.reason


@pytest.mark.parametrize("finding", ["deleted", "foreign"])
def test_a_finding_no_partial_apply_produces_stops_compare(world, finding):
    deployed(world)
    approval = approve(world)
    if finding == "deleted":
        world.con.execute("INSERT INTO cdc_ops.main.deleted_sources (source_id) VALUES ('shop')")
    else:
        flight = world.fake.flights_[world.id("shop", "apply")]
        flight["versions"][-1]["source_code"] = "print('mine')"
        world.sync()
    phases = compare(world, approval)
    assert {p.name for p in phases} == {"inventory"}
    assert {p.state for p in phases} == {"conflict"}
