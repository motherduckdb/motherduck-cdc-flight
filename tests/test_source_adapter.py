"""deploy/source_adapter.py: an approval, and each phase's state against it, over the source
inventory tests' World (real deploy code into a FakeMD, read through a refusing connection).
The "apply" here is the deploy's own parts, run one at a time."""

import copy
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


class Live(df.MD):
    """A df.MD that reads the World through its refusing connection and writes as the deploy
    would: Flights into the FakeMD, the rest into the World's tables. `fail`: (write name, its
    nth call, "before" or "after" the effect) raises there."""

    def __init__(self, world, fail=None):
        self.world, self.fail, self.writes = world, fail, []
        super().__init__(ts.Guard(world.con))

    def _effect(self, name, call):
        nth = sum(1 for w in self.writes if w == name) + 1
        self.writes.append(name)
        if self.fail == (name, nth, "before"):
            raise ConnectionError("postgres://user:pw@host")
        out = call()
        if self.fail == (name, nth, "after"):
            raise ConnectionError("postgres://user:pw@host")
        return out

    def update(self, flight_id, d, fields):
        def call():
            self.world.fake.update(flight_id, d, fields)
            self.world.sync()

        self._effect("update", call)

    def create(self, d):
        raise AssertionError("an upgrade creates no Flight")

    def store_deploy_file(self, src, plan_digest, version, user):
        args = (
            src.source,
            src.org,
            src.text,
            src.ca_files,
            plan_digest,
            src.package,
            version,
            user,
        )
        return self._effect("file", lambda: self.world.store.store(*args))

    def register(self, source, rows, package, version, user, alerts=(), **kw):
        def call():
            con = self.world.con
            con.execute("DELETE FROM cdc_ops.main.flights WHERE source_id = ?", [source])
            for row in rows:
                con.execute(
                    "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, "
                    "flight_name, flight_version, package, package_version, written_by, "
                    "schedule, interval_s, max_runtime_sec, logs_enabled, logs_days) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [source, row["command"], row["id"], row["name"], row["version"], package,
                     version, user, row["schedule"], row["interval_s"], row["max_runtime_sec"],
                     row["logs_enabled"], row["logs_days"]],
                )  # fmt: skip
            return "written"

        return self._effect("registry", call)

    def record_releases(self, source, rows, release, absent=()):
        def call():
            levels = {r["command"]: release["levels"][r["command"]] for r in rows
                      if r["command"] in release["log_readers"]}  # fmt: skip
            ts.releases_table(self.world, **{c.replace("-", "_"): v for c, v in levels.items()})
            return "written"

        return self._effect("releases", call)

    def install_alerts_view(self, database="cdc_ops"):
        return self._effect("view", lambda: "created")


class Journal:
    def __init__(self, fail=None):
        self.entries, self.fail = [], fail

    def intent(self, phase):
        if self.fail == (phase.name, phase.command):
            raise RuntimeError("the journal is gone")
        self.entries.append(("intent", phase.name, phase.command))

    def done(self, phase, evidence):
        json.dumps(evidence)
        self.entries.append(("done", phase.name, phase.command))


def upgrade(world, approval, fail=None, journal=None, **kw):
    md, journal = Live(world, fail), journal or Journal()
    result = sa.apply(md, deploy_store.Store(md.con), approval, journal, org=ORG, **kw)
    return md, journal, result


def final(world):
    """What an apply leaves, but for version counters and times."""
    flights = {
        f["summary"]["flight_name"]: (f["versions"][-1], f["summary"]["schedule_cron"])
        for f in world.fake.flights_.values()
    }
    rows = world.con.execute(
        "SELECT command, flight_id, package, package_version, schedule FROM cdc_ops.main.flights "
        "ORDER BY command"
    ).fetchall()
    records = world.con.execute(
        "SELECT command, keyless_guard FROM cdc_internal.shop.releases ORDER BY command"
    ).fetchall()
    return flights, rows, records, world.store.latest("shop").toml


def test_an_apply_does_each_write_once_and_ends_where_the_deploy_would(world):
    deployed(world)
    approval = approve(world)
    md, journal, result = upgrade(world, approval)
    assert {p.state for p in result.phases} == {"done"} and result.alerts_view == "created"
    assert md.writes.count("update") == len(approval.steps)
    assert [w for w in md.writes if w != "update"] == ["file", "registry", "releases", "view"]
    intents = [e[1:] for e in journal.entries if e[0] == "intent"]
    dones = [e[1:] for e in journal.entries if e[0] == "done"]
    assert set(intents) <= set(dones) and len(dones) == len(set(dones))
    assert [n for n, c in intents if c is None] == ["file", "registry", "releases"]
    mine = final(world)
    again, told, _ = upgrade(world, approval)
    assert again.writes == ["view"] and final(world) == mine
    assert [e[1:] for e in told.entries] == dones and {e[0] for e in told.entries} == {"done"}


FAILURES = [(n, i, when) for when in ("before", "after") for n, i in (
    ("update", 1), ("update", 3), ("file", 1), ("registry", 1), ("releases", 1))]  # fmt: skip


@pytest.mark.parametrize("fail", FAILURES, ids=["-".join(map(str, f)) for f in FAILURES])
def test_a_failure_around_every_write_resumes_with_each_effect_once(world, fail):
    deployed(world)
    approval = approve(world)
    md, journal = Live(world, fail), Journal()
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, deploy_store.Store(md.con), approval, journal, org=ORG)
    assert stopped.value.phases[0].state == "unknown" and "pw@host" not in str(stopped.value)
    assert journal.entries[-1][0] == "intent"
    second, told, result = upgrade(world, approval)
    # No intent stays open: the resume reports every phase of the first run's intents done.
    opened = {e[1:] for e in journal.entries if e[0] == "intent"}
    assert opened <= {e[1:] for e in told.entries if e[0] == "done"}
    assert {p.state for p in result.phases} == {"done"}
    name, _, when = fail
    total = md.writes.count(name) + second.writes.count(name)
    wanted = len(approval.steps) if name == "update" else 1
    assert total == wanted + (when == "before")


def test_an_owners_edit_between_two_flights_stops_the_apply_there(world):
    deployed(world)
    approval = approve(world)
    third = list(approval.steps)[2]

    class Edits(Journal):
        def done(self, phase, evidence):
            super().done(phase, evidence)
            if len([e for e in self.entries if e[0] == "done"]) == 1:
                flight = world.fake.flights_[world.id("shop", third)]
                flight["versions"][-1]["max_runtime_sec"] += 1
                flight["summary"]["current_version"] += 1
                world.sync()

    with pytest.raises(sa.Stopped) as stopped:
        upgrade(world, approval, journal=Edits())
    assert [(p.command, p.state) for p in stopped.value.phases] == [(third, "conflict")]
    with pytest.raises(sa.Stopped):
        upgrade(world, approval)


def test_a_journal_that_fails_stops_before_the_write(world):
    deployed(world)
    approval = approve(world)
    command = list(approval.steps)[1]
    md = Live(world)
    with pytest.raises(RuntimeError, match="the journal is gone"):
        sa.apply(md, deploy_store.Store(md.con), approval, Journal(("flight", command)), org=ORG)
    assert md.writes == ["update"]


def test_a_conflict_writes_nothing(world):
    deployed(world)
    approval = approve(world)
    world.fake.grants[world.id("shop", "apply")] = 1
    world.sync()
    md = Live(world)
    with pytest.raises(sa.Stopped):
        sa.apply(md, deploy_store.Store(md.con), approval, Journal(), org=ORG)
    assert md.writes == []


def test_an_apply_ends_where_the_clis_own_apply_would(world, tmp_path):
    other = ts.World(tmp_path / "cli")
    for w in (world, other):
        deployed(w)
    found = other.inventory()[0]["shop"]
    plan = df.run(other.fake, found.desired, TARGET)
    df.run(other.fake, found.desired, TARGET, apply=True, expect=plan.summary["digest"])
    upgrade(world, approve(world))

    def flights(w):
        text = json.dumps(
            {
                f["summary"]["flight_name"]: (f["versions"][-1], f["summary"]["schedule_cron"])
                for f in w.fake.flights_.values()
            },
            sort_keys=True,
            default=str,
        )
        # Each world's Flights have their own ids: compare them by name.
        for fid, f in w.fake.flights_.items():
            text = text.replace(fid, f["summary"]["flight_name"])
        return json.loads(text)

    ours, theirs = flights(world), flights(other)
    other.con.close()
    assert ours == theirs


def test_an_override_source_applies_and_resumes(world):
    world.deploy("shop", save=False)
    path = world.path("shop")
    guard = ts.Guard(world.con)
    found = world.inventory(overrides={"shop": path})[0]["shop"]
    approval = sa.approve(df.MD(guard), deploy_store.Store(guard), found, TARGET)
    with pytest.raises(sa.Stopped):
        upgrade(world, approval, ("registry", 1, "before"), override=path)
    md, _, result = upgrade(world, approval, override=path)
    assert md.writes == ["registry", "view"]
    assert {p.name: p.state for p in result.phases if p.command is None} == dict(
        file="done", registry="done", releases="not_applicable"
    )


@pytest.mark.parametrize(
    "after, edit, written",
    [
        ("file", "UPDATE cdc_ops.main.flights SET max_runtime_sec = 7", ["file"]),
        ("file", "UPDATE cdc_ops.main.alert_settings SET enabled = false", ["file"]),
        ("flight", "DELETE FROM cdc_deploy.deploy_files", []),
        (
            "registry",
            "UPDATE cdc_internal.shop.releases SET keyless_guard = 99",
            ["file", "registry"],
        ),
    ],
    ids=["rows", "alerts", "file", "releases"],
)
def test_a_conflict_between_two_records_stops_every_later_write(world, after, edit, written):
    deployed(world, **{"[logs]": "[alerts]\nmuted_until = 2027-01-01T00:00:00Z\n[logs]"})
    approval = approve(world)
    last = list(approval.steps)[-1]

    class Races(Journal):
        def done(self, phase, evidence):
            super().done(phase, evidence)
            if phase.name == after and phase.command in (None, last):
                if "deploy_files" in edit:  # another deploy saved a newer revision
                    world.store.store("shop", ORG, "other = 1", {}, "d", PIN, PIN, "owner")
                else:
                    world.con.execute(edit)

    md = Live(world)
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, deploy_store.Store(md.con), approval, Races(), org=ORG)
    assert stopped.value.phases[0].state == "conflict"
    assert [w for w in md.writes if w != "update"] == written


def test_a_read_that_fails_while_applying_stops_without_its_message(world, monkeypatch):
    deployed(world)
    approval = approve(world)

    class Breaks(Journal):
        def done(self, phase, evidence):
            super().done(phase, evidence)

            def boom(*a, **k):
                raise OSError("postgres://user:pw@host")

            monkeypatch.setattr(df.MD, "grantees", boom)

    md = Live(world)
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, deploy_store.Store(md.con), approval, Breaks(), org=ORG)
    assert stopped.value.phases[0].state == "unknown" and "pw@host" not in str(stopped.value)
    assert md.writes == ["update"]


def test_a_done_the_journal_loses_is_told_again_and_not_rewritten(world):
    deployed(world)
    approval = approve(world)

    class Loses(Journal):
        def done(self, phase, evidence):
            raise RuntimeError("the journal is gone")

    md = Live(world)
    with pytest.raises(RuntimeError, match="the journal is gone"):
        sa.apply(md, deploy_store.Store(md.con), approval, Loses(), org=ORG)
    assert md.writes == ["update"]
    second, journal, _ = upgrade(world, approval)
    assert second.writes.count("update") == len(approval.steps) - 1
    assert ("done", "flight", list(approval.steps)[0]) in journal.entries


@pytest.mark.parametrize("phase", ["flight", "registry", "releases"])
def test_what_changes_while_intent_blocks_is_seen_before_the_write(world, phase):
    deployed(world, **{"[logs]": "[alerts]\nmuted_until = 2027-01-01T00:00:00Z\n[logs]"})
    approval = approve(world)
    first = list(approval.steps)[0]

    class Waits(Journal):
        def intent(self, wanted):
            super().intent(wanted)
            if wanted.name != phase:
                return
            if phase == "flight":
                world.fake.grants[world.id("shop", first)] = 1
                world.sync()
            elif phase == "registry":
                world.con.execute("UPDATE cdc_ops.main.alert_settings SET enabled = false")
            else:
                world.con.execute("UPDATE cdc_internal.shop.releases SET keyless_guard = 99")

    md = Live(world)
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, deploy_store.Store(md.con), approval, Waits(), org=ORG)
    assert stopped.value.phases[0].state == "conflict"
    written = dict(flight=[], registry=["file"], releases=["file", "registry"])[phase]
    assert [w for w in md.writes if w != "update"] == written
    assert phase != "flight" or md.writes == []


def test_a_journal_that_refuses_the_releases_intent_leaves_them_unwritten(world):
    deployed(world)
    approval = approve(world)
    md = Live(world)
    with pytest.raises(RuntimeError, match="the journal is gone"):
        sa.apply(md, deploy_store.Store(md.con), approval, Journal(("releases", None)), org=ORG)
    assert "releases" not in md.writes
    second, _, _ = upgrade(world, approval)
    assert second.writes == ["releases", "view"]


@pytest.mark.parametrize("phase", ["file", "registry", "releases"])
def test_a_flight_rolled_back_while_intent_blocks_has_nothing_recorded(world, phase):
    deployed(world)
    approval = approve(world)
    fid = world.id("shop", "apply")
    old = copy.deepcopy(world.fake.flights_[fid]["versions"][-1])

    class RollsBack(Journal):
        def intent(self, wanted):
            super().intent(wanted)
            if wanted.name == phase:
                flight = world.fake.flights_[fid]
                flight["versions"].append(copy.deepcopy(old))
                flight["summary"]["current_version"] += 1
                world.sync()

    md = Live(world)
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, deploy_store.Store(md.con), approval, RollsBack(), org=ORG)
    assert stopped.value.phases[0].state == "conflict"
    written = dict(file=[], registry=["file"], releases=["file", "registry"])[phase]
    assert [w for w in md.writes if w != "update"] == written


def test_an_alerts_view_that_fails_is_reported_and_does_not_stop(world):
    deployed(world)
    approval = approve(world)

    class NoView(Live):
        def install_alerts_view(self, database="cdc_ops"):
            raise OSError("postgres://user:pw@host")

    md = NoView(world)
    result = sa.apply(md, deploy_store.Store(md.con), approval, Journal(), org=ORG)
    assert result.alerts_view == "failed:OSError"
    assert {p.state for p in result.phases} <= {"done", "not_applicable"}


@pytest.mark.parametrize(
    "name, table",
    [("registry", "cdc_ops.main.flights"), ("releases", "cdc_internal.shop.releases")],
)
def test_a_record_put_back_after_it_was_written_is_written_again(world, name, table):
    deployed(world)
    approval = approve(world)
    before = world.con.execute(f"SELECT * FROM {table}").fetchall()
    upgrade(world, approval)
    world.con.execute(f"DELETE FROM {table}")
    for row in before:
        world.con.execute(f"INSERT INTO {table} VALUES ({', '.join('?' * len(row))})", list(row))
    md, _, result = upgrade(world, approval)
    assert md.writes == [name, "view"]
    assert {p.state for p in result.phases} <= {"done", "not_applicable"}
