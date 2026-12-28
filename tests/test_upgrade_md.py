"""A source's upgrade with the journal and the deploy's database writes on MotherDuck and its
Flights faked (tests/upgrade_md.py): a process lost after each kind of write, and a second one
arriving. The same failures run locally, case by case, in test_upgrade_source.py."""

import contextlib
import dataclasses
import io
import json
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

from cdc_flight.core.ops import doctor_cli, releases  # noqa: E402
from cdc_flight.deploy import (  # noqa: E402
    deploy_flights,
    deploy_store,
    installation_identity,
    transitions,
    upgrade_cli,
)
from cdc_flight.deploy import journal as jn  # noqa: E402
from cdc_flight.deploy import source_adapter as sa  # noqa: E402
from cdc_flight.deploy import source_inventory as si  # noqa: E402

world = ts.world
JOURNAL = jn.Journal  # the command's is replaced with one that uses its process's clock
deployable = ts.deployable
IDENTITY = installation_identity.Identity("owner", us.ORG, us.ORG, "r1")
FILE = f'''
[installation]
org = "{us.ORG}"
owner = "owner"
sources = ["shop"]
'''


class OnMotherDuck(um.MD):
    """us.Source's faults around the real database writes."""

    def __init__(self, con, fake, run):
        super().__init__(con, fake)
        self.run = run

    def _effect(self, name, call):
        arrives, self.run.after_intent = self.run.after_intent, None
        if arrives:  # once, before this process's first write, after its intent
            arrives()
        return us.Source._effect(self, name, call)


class Run(us.Run):
    pass


@dataclasses.dataclass
class Installation:
    con: object
    names: dict
    fake: object

    def connection(self, run):
        """A cursor of its own for one process of `run`, dead when the process is."""
        return um.Renamed(self.con.cursor(), self.names, lambda: run.dead)

    def run(self):
        return Run(self)

    def journal(self, run, clock):
        return JOURNAL(self.connection(run), clock=clock, sleep=clock.sleep)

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


class Command:
    """`cdc-flight-deploy upgrade` as processes of this installation, each with its own run
    and clock."""

    def __init__(self, installation, tmp_path, monkeypatch):
        self.installation, self.monkeypatch = installation, monkeypatch
        self.path = tmp_path / "installation.toml"
        self.path.write_text(FILE)
        self.processes, self.claims, self.before_commit = [], [], None
        opened = JOURNAL.open

        def of_this_process(con):
            clock = self.processes[-1][1]
            made = JOURNAL(con, clock=clock, sleep=clock.sleep)
            made.con.before, self.before_commit = self.before_commit, None
            return made

        def keep(*args):
            self.claims.append(opened(*args))
            return self.claims[-1]

        def connect(*args):
            con = installation.connection(self.processes[-1][0])
            return SimpleNamespace(execute=con.execute, cursor=con.cursor, close=lambda: None)

        installed = SimpleNamespace(checkout_root=lambda: None, version=lambda: ts.TARGET)
        monkeypatch.setattr(upgrade_cli, "origin", installed)
        monkeypatch.setattr(jn, "Journal", of_this_process)
        monkeypatch.setattr(JOURNAL, "open", keep)
        monkeypatch.setattr(doctor_cli, "require_token", lambda: None)
        monkeypatch.setattr(doctor_cli, "connect", connect)
        monkeypatch.setattr(installation_identity, "check", lambda con, described: IDENTITY)
        monkeypatch.setattr(transitions, "ORIGINS", (ts.PIN,))
        monkeypatch.setattr(
            deploy_flights,
            "MD",
            lambda con: OnMotherDuck(con, installation.fake, self.processes[-1][0]),
        )

    def __call__(self, run, clock, *args):
        """(exit code, what it printed) of one process."""
        self.processes.append((run, clock))
        try:
            with contextlib.redirect_stdout(io.StringIO()) as out:
                code = upgrade_cli.main([str(self.path), *args])
            assert "pw@host" not in out.getvalue()
            return code, out.getvalue()
        finally:
            self.processes.pop()

    def digest(self):
        code, out = self(self.installation.run(), Clock(), "--json")
        assert code == 0, out
        return json.loads(out)["digest"]


@pytest.fixture
def command(installation, tmp_path, monkeypatch):
    return Command(installation, tmp_path, monkeypatch)


@pytest.mark.parametrize("stores", ["motherduck"])
def test_a_source_upgrade_survives_a_lost_process_after_each_write(installation, command, stores):
    approval = installation.approve()  # what the command approves too, for the checks below
    digest = command.digest()
    run, clock = installation.run(), Clock()
    dies = "lands, then the process dies"
    upgrade_id = None
    for write in ("update", "file", "registry", "releases"):
        run.fault, run.dead = (write, 1, dies), False
        with pytest.raises(us.Died):
            if upgrade_id:
                command(run, clock, "--resume", upgrade_id, "--expect", digest)
            else:
                command(run, clock, "--apply", "--expect", digest)
        run.dead = False
        code, out = command(installation.run(), clock, "--json")
        [found] = json.loads(out)["upgrades"]
        assert not found["released"]  # a lost process releases nothing
        upgrade_id = found["id"]
    run.fault = None
    code, out = command(run, clock, "--resume", upgrade_id, "--expect", digest)
    assert code == 0 and f"upgrade {upgrade_id}: finished" in out, out

    assert run.effects == us.wanted(approval) | dict(view=run.effects["view"])
    mine = installation.journal(run, clock)
    assert mine.upgrade(upgrade_id)["state"] == "finished"
    assert mine.open_intents([us.NAME]) == []  # done, or waited out and settled
    events = mine.events(upgrade_id)
    done = {(e["phase"], e["command"]) for e in events if e["kind"] == "done"}
    assert {(e["phase"], e["command"]) for e in events if e["kind"] == "intent"} <= done
    assert installation.states(approval) == {"done"}


@pytest.mark.parametrize("stores", ["motherduck"])
def test_a_second_process_never_writes_beside_the_first(installation, command, stores):
    approval = installation.approve()
    digest = command.digest()
    first, other = installation.run(), installation.run()
    clock = Clock()
    refusals = []

    def arrives():
        """A second process comes while the first is at its first write, still beating."""
        refusals.append(command(other, Clock(1_000_000), "--apply", "--expect", digest))
        theirs = Clock(1_000_000)
        theirs.during = lambda _: command.claims[0].renew()
        upgrade_id = command.claims[0].upgrade_id
        refusals.append(command(other, theirs, "--resume", upgrade_id, "--expect", digest))

    first.after_intent, first.fault = arrives, ("file", 1, "raises before the call")
    code, out = command(first, clock, "--apply", "--expect", digest)
    assert code == 3, out
    said = ["an unfinished upgrade has one of these components", "another process is working on it"]
    assert [code for code, _ in refusals] == [2, 3], refusals
    assert all(want in printed for want, (_, printed) in zip(said, refusals)), refusals
    assert not other.sent

    # The first gave its claims up. Of two that take them at once, one does.
    upgrade_id = command.claims[0].upgrade_id
    resume = ("--resume", upgrade_id, "--expect", digest)
    late = []
    command.before_commit = (
        "COMMIT",
        lambda: late.append(command(other, Clock(1_000_000), *resume)),
    )
    code, out = command(first, clock, *resume)

    assert code == 0, out
    assert [code for code, _ in late] == [3] and not other.sent, late
    assert first.effects == us.wanted(approval) | dict(view=first.effects["view"])
    assert installation.states(approval) == {"done"}
