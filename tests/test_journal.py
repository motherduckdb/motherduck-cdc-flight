"""The upgrade journal (deploy/journal.py): claims with no shared clock, the events, and
the write conflicts it rests on. On MotherDuck (the [motherduck] variants run when their
node is named) the second client is another process."""

import json
import os
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest

from cdc_flight.deploy import journal as jn

RECORD = dict(
    org_id="org", region="r", actor="owner", target="1.2.3", digest="u1:abc",
    plan={"sources": []}, approvals={},
)  # fmt: skip
RESOURCES = ["source:a", "setup"]


class Clock:
    """A client's own clock: only its sleeps move it."""

    def __init__(self, start=0.0):
        self.now, self.sleeps, self.during = float(start), 0, None

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        self.sleeps += 1
        if self.during:
            self.during(self)


def journal(store, clock=None, cls=jn.Journal):
    clock = clock or Clock()
    return cls(store.con, store.database.strip('"'), clock=clock, sleep=clock.sleep)


@pytest.fixture
def pair(stores):
    first, second = stores
    return journal(first), journal(second, Clock(1_000_000))  # clocks that disagree


def refused(call):
    with pytest.raises(jn.Refused) as stopped:
        call()
    return stopped.value.code


def tables(store):
    return {
        row[0]
        for row in store.con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = ?",
            [store.database.strip('"')],
        ).fetchall()
    }


def test_without_the_database_nothing_is_created(stores):
    store = stores[0]
    before = tables(store)
    absent = jn.Journal(store.con, "no_such_cdc_deploy")
    assert absent.exists() is False
    assert refused(lambda: absent.open("u1", RECORD, RESOURCES)) == "no_database"
    assert refused(lambda: absent.take("u1")) == "unknown_upgrade"
    assert tables(store) == before


def test_reading_an_absent_journal_creates_no_table(stores):
    store = stores[0]
    before = tables(store)
    assert journal(store).exists() is False
    assert refused(lambda: journal(store).take("u1")) == "unknown_upgrade"
    assert tables(store) == before


def test_another_schema_is_refused_before_anything_is_created_or_changed(stores):
    store = stores[0]
    mine = journal(store)
    mine.open("u1", RECORD, RESOURCES)
    mine.con.execute(f"UPDATE {mine.table(jn.UPGRADES)} SET schema_version = 2")
    mine.con.execute(f"DROP TABLE {mine.table(jn.EVENTS)}")
    before = tables(store)
    for call in (mine.exists, lambda: mine.take("u1"), lambda: mine.open("u2", RECORD, ["x"])):
        assert refused(call) == "unknown_schema"
    assert tables(store) == before


def test_a_resource_of_an_open_upgrade_is_never_free(pair):
    first, second = pair
    claim = first.open("u1", RECORD, RESOURCES)
    second.clock.now += 10 * jn.TTL_S
    for _ in range(2):
        with pytest.raises(jn.Refused) as stopped:
            second.open("u2", RECORD, ["source:b", "setup"])
        assert (stopped.value.code, stopped.value.upgrade_id) == ("claimed", "u1")
        claim.release()  # released, expired: still the open upgrade's
        claim = first.take("u1")
    assert second.upgrade("u2") is None and second._claims("u2") == []
    claim.close("finished")
    second.open("u2", RECORD, ["source:b", "setup"])
    assert first.upgrade("u1")["state"] == "finished"
    assert [u[0] for u in first.unfinished()] == ["u2"]


def test_a_released_upgrade_is_taken_at_once(pair):
    first, second = pair
    first.open("u1", RECORD, RESOURCES).release()
    assert first.unfinished() == [("u1", "1.2.3", True)]
    second.take("u1")
    assert second.clock.sleeps == 0 and second.unfinished() == [("u1", "1.2.3", False)]


def test_a_lost_holder_is_taken_over_after_a_full_watch_and_then_writes_nothing(pair):
    first, second = pair
    old = first.open("u1", RECORD, RESOURCES)
    started = second.clock.now
    new = second.take("u1")
    assert second.clock.now - started == jn.TTL_S and new.token == old.token + 1
    old.check()  # its own clock hasn't moved, and it hasn't renewed since
    for write in (
        lambda: old.renew(),
        lambda: old.record("intent", "setup", "flight"),
        lambda: old.close("finished"),
        old.release,
        old.check,
    ):
        with pytest.raises(jn.Lost):
            write()
    assert second.upgrade("u1")["state"] == "open" and second.events("u1") == []
    new.check()


def test_a_taker_never_takes_from_a_holder_that_beats(pair):
    first, second = pair
    claim = first.open("u1", RECORD, RESOURCES)

    def alive(clock):
        if clock.sleeps % (jn.BEAT_S // jn.POLL_S) == 0:
            claim.renew()

    second.clock.during = alive
    assert refused(lambda: second.take("u1")) == "held"
    assert second.clock.now - 1_000_000 <= jn.BEAT_S
    claim.check()
    claim.record("done", "setup", "flight")


def test_a_holder_stops_by_itself_before_a_taker_can_take(stores):
    mine = journal(stores[0])
    claim = mine.open("u1", RECORD, RESOURCES)
    mine.clock.now += jn.TTL_S - 1
    claim.check()
    mine.clock.now += 1
    with pytest.raises(jn.Lost):
        claim.check()


def test_a_heartbeat_runs_while_the_callers_connection_is_busy(stores):
    store = stores[0]
    mine = jn.Journal(store.con, store.database.strip('"'))
    claim = mine.open("u1", RECORD, RESOURCES)
    claim.start(every=0.05)

    def beat():
        return min(row[3] for row in mine._claims("u1"))

    def busy():  # slow on the caller's own connection for about a second or more
        until = time.monotonic() + 1
        while time.monotonic() < until:
            store.con.execute(
                "SELECT max(hash(a.range * b.range)) FROM range(100000) a, range(3000) b"
            ).fetchall()

    try:
        running = threading.Thread(target=busy)
        running.start()
        during = []
        while running.is_alive():
            mine.exists()  # a read beside the heartbeat shares its cursor
            seen = beat()
            if running.is_alive():
                during.append(seen)
            time.sleep(0.05)
        running.join()
        assert max(during) - min(during) >= 2, during
        claim.check()
    finally:
        claim.close("abandoned")


def test_events_and_open_intents(pair):
    first, second = pair
    one = first.open("u1", RECORD, RESOURCES)
    one.record("intent", "setup", "flight", "setup")
    one.record("intent", "source:a", "registry")
    one.record("done", "source:a", "registry", evidence={"rows": 3})
    one.record("intent", "source:a", "flight", "apply")
    one.close("abandoned")
    two = second.open("u2", RECORD, RESOURCES)
    left = second.open_intents(RESOURCES)
    assert [(e["upgrade_id"], e["component"], e["phase"]) for e in left] == [
        ("u1", "setup", "flight"),
        ("u1", "source:a", "flight"),
    ]
    assert second.open_intents(["source:b"]) == []
    two.record("settled", "setup", "flight", "setup", dict(upgrade_id="u1", seq=left[0]["seq"]))
    assert [e["component"] for e in second.open_intents(RESOURCES)] == ["source:a"]
    assert [e["seq"] for e in second.events("u1")] == [1, 2, 3, 4]
    for kind in ("returned", "settled"):  # unknown; settled without the intent it names
        with pytest.raises(ValueError):
            two.record(kind, "setup", "flight")


# The write conflicts, between two clients.


class Held(jn.Journal):
    """A journal that runs `before_commit` while its next transaction is still open."""

    before_commit = None

    @contextmanager
    def transaction(self):
        hook, self.before_commit = self.before_commit, None
        with super().transaction():
            yield
            if hook:
                hook()


def operate(mine, op):
    """One operation as the second client: "ok", or how it was stopped."""
    name, record = op["name"], RECORD
    try:
        if name == "open":
            mine.open(op["id"], record, RESOURCES)
        elif name == "take":
            mine.take("u1")
        else:  # the holder of u1, as `op` describes it
            claim = jn.Claim(mine, "u1", op["holder"], op["token"], len(RESOURCES), mine.clock())
            claim.renew() if name == "renew" else claim.close("abandoned")
    except jn.Refused as exc:
        return exc.code
    except jn.Lost:
        return "lost"
    except duckdb.TransactionException:
        return "conflict"
    return "ok"


def actor():
    """The second process: one operation from stdin, its outcome on the last line."""
    args = json.load(sys.stdin)
    if not os.environ.get("MOTHERDUCK_TOKEN"):
        raise SystemExit("no MotherDuck token; browser login is disabled")
    with duckdb.connect(args["address"]) as con:
        clock = Clock()
        mine = jn.Journal(con, args["database"], clock=clock, sleep=clock.sleep)
        print(json.dumps(operate(mine, args["op"])))


@pytest.fixture
def race(stores):
    """(the first journal, a function running one operation as the second client)."""
    first, other = stores
    mine = journal(first, cls=Held)
    mine.ensure()

    def peer(op):
        if not first.remote:
            return operate(journal(other, Clock()), op)
        result = subprocess.run(
            [sys.executable, "-c", "import test_journal as t; t.actor()"],
            input=json.dumps(dict(address=first.address, database=mine.database, op=op)),
            text=True,
            capture_output=True,
            timeout=90,
            cwd=Path(__file__).parent,
        )
        assert result.returncode == 0, result.stderr[-2000:]
        return json.loads(result.stdout.strip().splitlines()[-1])

    return mine, peer


def during(mine, peer, op, work):
    seen = []
    mine.before_commit = lambda: seen.append(peer(op))
    result = work()
    assert len(seen) == 1
    return result, seen[0]


def test_two_clients_cannot_both_make_the_first_claim(race):
    mine, peer = race
    outcome = []

    def open_first():
        try:
            mine.open("u1", RECORD, RESOURCES)
            outcome.append("ok")
        except jn.Refused as exc:
            outcome.append(exc.code)

    _, theirs = during(mine, peer, {"name": "open", "id": "u2"}, open_first)
    assert sorted([*outcome, theirs]) == ["held", "ok"]  # which one wins depends on the server
    winner = "u1" if outcome == ["ok"] else "u2"
    assert [row[0] for row in mine.unfinished()] == [winner]
    assert {row[0] for row in mine.rows(f"SELECT upgrade_id FROM {mine.table(jn.CLAIMS)}")} == {
        winner
    }
    assert peer({"name": "open", "id": "u3"}) == "claimed"


def test_two_takers_cannot_both_take_a_released_upgrade(race):
    mine, peer = race
    mine.open("u1", RECORD, RESOURCES).release()
    claim, theirs = during(mine, peer, {"name": "take"}, lambda: mine.take("u1"))
    assert theirs == "held"
    claim.renew()


@pytest.mark.parametrize("winner", ["taker", "renewal"])
def test_a_takeover_against_the_old_holders_renewal(race, winner):
    mine, peer = race
    old = mine.open("u1", RECORD, RESOURCES)
    renewal = {"name": "renew", "holder": old.holder, "token": old.token}
    if winner == "renewal":
        _, theirs = during(mine, peer, {"name": "take"}, old.renew)
        assert theirs == "held"
        old.renew()
    else:
        claim, theirs = during(mine, peer, renewal, lambda: mine.take("u1"))
        assert theirs == "lost"
        claim.renew()


@pytest.mark.parametrize("winner", ["abandon", "renewal"])
def test_closing_against_the_holders_renewal(race, winner):
    """Abandon deletes the rows a renewal updates."""
    mine, peer = race
    old = mine.open("u1", RECORD, RESOURCES)
    ops = {
        name: {"name": name, "holder": old.holder, "token": old.token}
        for name in ("renew", "close")
    }
    if winner == "abandon":
        _, theirs = during(mine, peer, ops["renew"], lambda: old.close("abandoned"))
        assert theirs == "lost" and mine.upgrade("u1")["state"] == "abandoned"
    else:
        _, theirs = during(mine, peer, ops["close"], old.renew)
        assert theirs == "lost" and mine.upgrade("u1")["state"] == "open"
        old.renew()


@pytest.mark.parametrize("given_up", ["release", "close"])
def test_a_claim_given_up_passes_no_check(stores, given_up):
    claim = journal(stores[0]).open("u1", RECORD, RESOURCES)
    claim.release() if given_up == "release" else claim.close("finished")
    with pytest.raises(jn.Lost):
        claim.check()


def test_a_half_created_journal_reads_as_none(stores):
    """Every table but the last: what a crash in ensure() leaves."""
    mine = journal(stores[0])
    mine.ensure()
    mine.con.execute(f"DROP TABLE {mine.table(jn.UPGRADES)}")
    assert mine.exists() is False and list(jn.TABLES)[0] == jn.UPGRADES
    mine.open("u1", RECORD, RESOURCES)
    assert [row[0] for row in mine.unfinished()] == ["u1"]
