"""A source's upgrade with the journal and the deploy's database writes on MotherDuck and its
Flights faked (tests/upgrade_md.py): a process lost after each kind of write, and a second one
arriving. The same failures run locally, case by case, in test_upgrade_source.py."""

import dataclasses
import os
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_source_inventory as ts  # noqa: E402
import test_upgrade_source as us  # noqa: E402
import upgrade_md as um  # noqa: E402
from conftest import admin_ddl, drop_md_databases, ident, md_token  # noqa: E402
from test_journal import Clock  # noqa: E402

from cdc_flight.core.ops import releases  # noqa: E402
from cdc_flight.deploy import deploy_store  # noqa: E402
from cdc_flight.deploy import journal as jn  # noqa: E402
from cdc_flight.deploy import source_adapter as sa  # noqa: E402
from cdc_flight.deploy import source_inventory as si  # noqa: E402
from cdc_flight.deploy import upgrade_components as uc  # noqa: E402

world = ts.world
deployable = ts.deployable


class OnMotherDuck(um.MD):
    """us.Source's faults around the real database writes."""

    def __init__(self, installation, run):
        super().__init__(installation.connection(run), installation.fake)
        self.run = run

    def _effect(self, name, call):
        return us.Source._effect(self, name, call)


class Source(uc.Source):
    """The product's source component, telling the test of each intent it records."""

    def __init__(self, run, approval):
        live = OnMotherDuck(run.world, run)
        env = uc.Env(live, deploy_store.Store(live.con), SimpleNamespace(org=us.ORG), say=str)
        record = dataclasses.asdict(approval)  # what us.finish rebuilds from
        super().__init__(env, us.NAME, record, approval, None)
        self.run = run

    def apply(self, journal, guard):
        run = self.run

        class Told:
            def intent(self, phase):
                journal.intent(phase)
                if run.after_intent:
                    run.after_intent(phase)

            done = staticmethod(journal.done)
            beat = staticmethod(journal.beat)

        super().apply(Told(), guard)


class Run(us.Run):
    def component(self, approval):
        return Source(self, approval)


@dataclasses.dataclass
class Installation:
    con: object
    names: dict
    fake: object

    def connection(self, run):
        """A cursor of its own for one process of `run`, dead when the process is."""
        return um.Renamed(self.con.cursor(), self.names, lambda: run.dead)

    def run(self):
        return Run(self, OnMotherDuck)

    def journal(self, run, clock):
        return jn.Journal(self.connection(run), clock=clock, sleep=clock.sleep)

    def approve(self):
        md = um.MD(um.Renamed(self.con, self.names), self.fake)
        store = deploy_store.Store(md.con)
        found = si.inventory(md, store, ["shop"], org=us.ORG, target=ts.TARGET).sources[0]
        return sa.approve(md, store, found, ts.TARGET)

    def states(self, approval):
        md = um.MD(um.Renamed(self.con, self.names), self.fake)
        phases = sa.compare(md, deploy_store.Store(md.con), approval, org=us.ORG)
        return {p.state for p in phases}


@pytest.fixture
def installation(world):
    """Scratch databases holding what a deploy of `shop` at ts.PIN left, and its Flights."""
    if os.getenv("CDC_TEST_MD") != "1":
        pytest.skip("set CDC_TEST_MD=1 to run real MotherDuck probes")
    md_token()
    suffix = uuid.uuid4().hex[:12]
    names = {real: f"cdc_p0_{suffix}_{real[4:]}" for real in um.REAL}
    created, con = [], None
    um.REFUSED.clear()
    try:
        for name in names.values():
            created.append(name)  # a timed-out create may exist and must be dropped
            admin_ddl(f"CREATE DATABASE IF NOT EXISTS {ident(name)}")
        con = duckdb.connect(f"md:{names['cdc_ops']}?attach_mode=single")
        for name in names.values():
            con.execute(f"ATTACH IF NOT EXISTS 'md:{name}' AS {ident(name)}")
        src = world.deploy("shop")  # the Flights, in the FakeMD
        level = releases.STAMP["apply"] - 1
        um.seed(um.Renamed(con, names), world.fake, src, ts.PIN, level)
        yield Installation(con, names, world.fake)
        assert um.REFUSED == []
    finally:
        if con is not None:
            con.close()
        drop_md_databases(created)


def test_no_real_database_name_gets_past_the_renaming():
    with duckdb.connect() as con:
        renamed = um.Renamed(con, {real: f"scratch_{real[4:]}" for real in um.REAL})
        um.REFUSED.clear()
        found = renamed.execute(
            "SELECT 'CDC_Ops', ?, ?, ?", [["md:cdc_deploy"], "cdc_internal", '{"a": "cdc_ops"}']
        ).fetchone()
        assert found == (
            "scratch_ops",
            ["md:scratch_deploy"],
            "scratch_internal",
            '{"a": "cdc_ops"}',
        )
        assert um.REFUSED == []
        for params in (["CDC_Internal"], [["cdc_ops.main.flights"]], [{"at": "md:cdc_ops?x=1"}]):
            with pytest.raises(AssertionError, match="real database"):
                renamed.execute("SELECT ?", params)
        assert len(um.REFUSED) == 3
        um.REFUSED.clear()


@pytest.mark.parametrize("stores", ["motherduck"])
def test_a_source_upgrade_survives_a_lost_process_after_each_write(installation, stores):
    approval = installation.approve()
    run, clock = installation.run(), Clock()
    dies = "lands, then the process dies"
    for nth, write in enumerate(("update", "file", "registry", "releases")):
        run.fault, run.dead = (write, 1, dies), False
        mine = installation.journal(run, clock)
        with pytest.raises(us.Died):
            us.finish(mine, run) if nth else us.start(mine, run, approval)
    run.dead = False
    mine = installation.journal(run, clock)
    [(upgrade_id, _, released)] = mine.unfinished()
    assert not released  # a lost process releases nothing
    us.finish(mine, run)

    assert run.effects == us.wanted(approval) | dict(view=run.effects["view"])
    assert mine.upgrade(upgrade_id)["state"] == "finished"
    assert mine.open_intents([us.NAME]) == []  # done, or waited out and settled
    events = mine.events(upgrade_id)
    done = {(e["phase"], e["command"]) for e in events if e["kind"] == "done"}
    assert {(e["phase"], e["command"]) for e in events if e["kind"] == "intent"} <= done
    assert installation.states(approval) == {"done"}


@pytest.mark.parametrize("stores", ["motherduck"])
def test_a_second_process_never_writes_beside_the_first(installation, stores):
    approval = installation.approve()
    first, other = installation.run(), installation.run()
    clock = Clock()
    mine = installation.journal(first, clock)
    claims, refusals = [], []
    opened = mine.open

    def keep(*args):
        claims.append(opened(*args))
        return claims[-1]

    mine.open = keep

    def arrives(phase):
        """A second process comes while the first is at its first write, still beating."""
        first.after_intent = None
        theirs = installation.journal(other, Clock(1_000_000))
        refusals.append(us.stopped(lambda: us.start(theirs, other, approval)))
        theirs.clock.during = lambda _: claims[0].renew()
        refusals.append(us.stopped(lambda: us.finish(theirs, other)))

    first.after_intent, first.fault = arrives, ("file", 1, "raises before the call")
    assert us.stopped(lambda: us.start(mine, first, approval)).state == "unknown"
    assert [(r.state, r.reason) for r in refusals] == [
        (
            "conflict",
            "an unfinished upgrade has one of these components: resume or abandon it first",
        ),
        ("unknown", "another process is working on it: run again when it has ended"),
    ]
    assert not other.sent

    # The first gave its claims up. Of two that take them at once, one does.
    taker = installation.journal(first, clock)
    theirs = installation.journal(other, Clock(1_000_000))
    late = []
    taker.con.before = (
        "COMMIT",
        lambda: late.append(us.stopped(lambda: us.finish(theirs, other))),
    )
    us.finish(taker, first)

    assert [r.state for r in late] == ["unknown"] and not other.sent
    assert first.effects == us.wanted(approval) | dict(view=first.effects["view"])
    assert installation.states(approval) == {"done"}
