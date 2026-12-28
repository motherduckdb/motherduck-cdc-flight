"""The upgrade executor (deploy/upgrade_apply.py) over the real source adapter and journal:
a failure around every kind of write a source's upgrade makes, then a resume. The executor's
own rules are in test_upgrade_apply.py, the adapter's in test_source_adapter.py."""

import collections
import dataclasses
import re

import pytest

pytest.importorskip("psycopg")

import test_source_inventory as ts  # noqa: E402
from test_journal import Clock, journal  # noqa: E402
from test_source_adapter import Live, approve, deployed, final  # noqa: E402

from cdc_flight.deploy import deploy_store, source_inventory  # noqa: E402
from cdc_flight.deploy import journal as jn  # noqa: E402
from cdc_flight.deploy import source_adapter as sa  # noqa: E402
from cdc_flight.deploy import upgrade_apply as ua  # noqa: E402

world = ts.world
deployable = ts.deployable

ORG = ts.ORG
NAME = "source:shop"
DATABASES = dict(database="cdc_internal", ops_database="cdc_ops")
DIGEST = "u1:approved"
PLAN = dict(
    blocked=[], unknown=[], digest=DIGEST, target=ts.TARGET,
    observed=dict(org_id=ORG, region="r1", user="owner"),
    sources=[dict(source="shop", action="update")], shared=[],
)  # fmt: skip
IDENTITY = type("Identity", (), dict(org_id=ORG, region="r1", username="owner"))


class Died(BaseException):
    """The process is gone: no release, no further journal write."""


class Source(Live):
    """Live, with one fault at the nth write of a kind, over all the processes of a test:
    `effects` counts the writes that took effect."""

    def __init__(self, world, run):
        self.run = run
        super().__init__(world)

    def _effect(self, name, call):
        run = self.run
        run.sent[name] += 1
        how = None
        if run.fault and run.fault[:2] == (name, run.sent[name]):
            how, run.fault = run.fault[2], None
        if how == "raises before the call":
            raise ConnectionError("postgres://user:pw@host")
        out = call()
        run.effects[name] += 1
        if how == "lands, then raises":
            raise ConnectionError("postgres://user:pw@host")
        if how == "lands, then the process dies":
            run.dead = True
            raise Died
        return out


class Run:
    def __init__(self, world, live=Source):
        """`world`: what `live(world, run)`, a Source, reads and writes."""
        self.world, self.live = world, live
        self.fault, self.dead = None, False
        self.sent, self.effects = collections.Counter(), collections.Counter()
        self.after_intent = None

    def component(self, approval):
        return Component(self, approval)


class Component:
    name = NAME

    def __init__(self, run, approval):
        self.run, self.approved = run, approval
        self.approval = dataclasses.asdict(approval)  # what the journal keeps

    def apply(self, component_journal, guard):
        run = self.run

        class Told:
            def intent(self, phase):
                component_journal.intent(phase)
                if run.after_intent:
                    run.after_intent(phase)

            done = staticmethod(component_journal.done)

        live = run.live(run.world, run)
        md = guard(live)
        try:
            sa.apply(md, deploy_store.Store(live.con), self.approved, Told(), org=ORG)
        except sa.Stopped as exc:
            phase = exc.phases[0]
            raise ua.ComponentStopped(phase.state, phase.reason) from None


@pytest.fixture
def clients(stores):
    first, second = stores
    clock = Clock()
    return journal(first, clock), journal(second, clock)


def start(mine, run, approval):
    ua.apply(
        mine, PLAN, [run.component(approval)], expect=DIGEST, databases=DATABASES, say=lambda line: None,
    )  # fmt: skip


def finish(mine, run):
    """Resume from what the journal holds, as another process would."""
    ua.resume(
        mine, only(mine), lambda kept: [run.component(sa.Approval(**kept[NAME]))],
        expect=DIGEST, identity=IDENTITY, databases=DATABASES, target=ts.TARGET,
        say=lambda line: None,
    )  # fmt: skip


def only(mine):
    ((upgrade_id,),) = mine.rows(f"SELECT id FROM {mine.table(jn.UPGRADES)}")
    return upgrade_id


def wanted(approval):
    return dict(update=len(approval.steps), file=1, registry=1, releases=1)


def stopped(call):
    with pytest.raises(ua.Stop) as raised:
        call()
    assert "pw@host" not in str(raised.value)
    return raised.value


@pytest.fixture
def uninterrupted(tmp_path, clients):
    """What an apply nobody interrupts leaves."""
    other = ts.World(tmp_path / "clean")
    deployed(other)
    approval = approve(other)
    md = Source(other, Run(other))
    sa.apply(md, deploy_store.Store(md.con), approval, Quiet(), org=ORG)
    yield comparable(other)
    other.con.close()


class Quiet:
    def intent(self, phase):
        pass

    def done(self, phase, evidence):
        pass


def comparable(world):
    flights, rows, records, toml = final(world)
    # Flight ids differ between two worlds, and a Flight's source names its siblings' ids.
    ids = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
    return (
        {name: ids.sub("<id>", repr(sorted(v.items()))) for name, (v, _) in flights.items()},
        {name: cron for name, (_, cron) in flights.items()},
        [(command, *rest) for command, _, *rest in rows],
        records,
        toml,
    )


WRITES = [("update", 1), ("update", 3), ("file", 1), ("registry", 1), ("releases", 1)]
HOW = [
    "raises before the call",
    "lands, then raises",
    "lands, then the process dies",
    "the claim is lost just before the call",
]


@pytest.mark.parametrize("how", HOW)
@pytest.mark.parametrize("write", WRITES, ids=lambda w: f"{w[0]}-{w[1]}")
def test_resume_converges_after_a_failure_at_every_write(
    world, clients, uninterrupted, monkeypatch, write, how
):
    mine, other = clients
    deployed(world)
    approval, run, taken = approve(world), Run(world), []
    for method in ("record", "release"):
        real = getattr(jn.Claim, method)

        def alive(self, *args, real=real, **kwargs):
            if run.dead:
                self.stop()  # a dead process beats no more
            else:
                real(self, *args, **kwargs)

        monkeypatch.setattr(jn.Claim, method, alive)

    if how.startswith("the claim"):
        intents = collections.Counter()

        def lose(phase):
            kind = "update" if phase.name == "flight" else phase.name
            intents[kind] += 1
            if (kind, intents[kind]) == write and not taken:
                taken.append(other.take(only(other)))  # watches a full TTL first
                taken[0].release()

        run.after_intent = lose
    else:
        run.fault = (*write, how)

    if how == "lands, then the process dies":
        with pytest.raises(Died):
            start(mine, run, approval)
        run.dead = False
    else:
        assert stopped(lambda: start(mine, run, approval)).state == "unknown"
    name, nth = write
    assert run.effects[name] == nth - (0 if how.startswith("lands") else 1)
    run.after_intent, resumed = None, mine.clock()

    finish(mine, run)

    assert comparable(world) == uninterrupted
    assert run.effects == wanted(approval) | dict(view=run.effects["view"])
    assert mine.upgrade(only(mine))["state"] == "finished"
    assert mine.open_intents([NAME]) == []
    if how != "the claim is lost just before the call":  # its intent was left open too
        assert mine.clock() - resumed >= ua.SETTLE_S


def test_a_flight_put_back_by_hand_after_done_is_a_conflict(world, clients):
    mine, _ = clients
    deployed(world)
    approval, run = approve(world), Run(world)
    first = world.id("shop", list(approval.steps)[0])
    flight = world.fake.flights_[first]
    before = dict(flight["versions"][-1])
    run.fault = ("file", 1, "raises before the call")
    stopped(lambda: start(mine, run, approval))
    # The journal says done; live has the old content under a new version number, which is
    # neither as approved nor as before. Live wins over the journal.
    flight["versions"].append(before)
    flight["summary"]["current_version"] += 1
    world.sync()
    conflict = stopped(lambda: finish(mine, run))
    assert conflict.state == "conflict" and run.effects["update"] == len(approval.steps)
    assert mine.upgrade(only(mine))["state"] == "open"


def test_an_owners_edit_after_a_stop_is_a_conflict_and_stays_open(world, clients):
    mine, _ = clients
    deployed(world)
    approval, run = approve(world), Run(world)
    third = list(approval.steps)[2]
    run.fault = ("update", 2, "lands, then raises")
    stopped(lambda: start(mine, run, approval))
    flight = world.fake.flights_[world.id("shop", third)]
    flight["versions"][-1]["max_runtime_sec"] += 1
    flight["summary"]["current_version"] += 1
    world.sync()
    conflict = stopped(lambda: finish(mine, run))
    assert conflict.state == "conflict"
    assert run.effects == dict(update=2)
    assert mine.upgrade(only(mine))["state"] == "open"


@pytest.mark.parametrize("done", [False, True], ids=["before its update", "after it"])
def test_a_schedule_the_owner_disables_while_stopped_stays_disabled(world, clients, done):
    mine, _ = clients
    deployed(world)
    approval, run = approve(world), Run(world)
    run.fault = ("registry", 1, "raises before the call") if done else (
        "update", 1, "raises before the call"
    )  # fmt: skip
    stopped(lambda: start(mine, run, approval))
    updates = run.effects["update"]
    summary = world.fake.flights_[world.id("shop", "compact")]["summary"]
    assert summary["schedule_status"] == "ACTIVE"
    summary["schedule_status"] = "DISABLED"
    world.sync()
    conflict = stopped(lambda: finish(mine, run))
    assert (conflict.state, conflict.code) == ("conflict", 2)
    assert run.effects["update"] == updates and summary["schedule_status"] == "DISABLED"
    assert mine.upgrade(only(mine))["state"] == "open"
    # The next preview names it.
    found = source_inventory.inventory(
        run.live(world, run),
        deploy_store.Store(world.con), ["shop"], org=ORG, target=ts.TARGET,
    ).sources[0]  # fmt: skip
    assert any(p.command == "compact" for p in found.problems)
