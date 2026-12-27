"""The queue's write conflicts between two writers, with the real functions: locally two
connections, on MotherDuck two processes (the [motherduck] variant runs when its node is named).
The first writer's transaction is held open while the second tries its own."""

import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path

import duckdb
import pytest
from test_backfill_queue import MIRROR_DDL, Store

from cdc_flight.core.backfill import queue
from cdc_flight.core.backfill.queue import Ask


class Held(Store):
    """A store that runs `before_commit` while its next transaction is still open."""

    before_commit = None

    @contextmanager
    def transaction(self):
        hook, self.before_commit = self.before_commit, None
        with super().transaction():
            yield
            if hook:
                hook()


def operate(store, op):
    """One queue operation as JSON, or the name of what it raised. No retry: a deadline now."""
    now = time.monotonic()
    try:
        if op["name"] == "enqueue":
            found = queue.enqueue(
                store,
                [Ask("public.a"), Ask("public.b")],
                batch_id="approval",
                action="test",
                actor="owner",
                deadline=now,
            )
            return {"ok": [asdict(e) for e in found]}
        if op["name"] == "claim":
            taken = queue.claim(
                store,
                run_id="peer",
                limit=op["limit"],
                compatible=lambda gen: True,
                end=queue.ender(store, "peer"),
                deadline=now,
            )
            return {"ok": taken and asdict(taken)}
        if op["name"] == "renew":
            claim = queue.Claim(**op["claim"])
            return {"ok": queue.renew(store, claim, limit=2, deadline=now)}
        if op["name"] == "wake":  # apply's, after its run
            read = queue.read_for_wake(store)
            return {"ok": read.due and queue.record_wake(store, read)}
        if op["name"] == "close":  # apply's, after its run
            queue.close_over(store, deadline=now)
            return {"ok": True}
        if op["name"] == "advance":
            with store.transaction():
                advance(store)
            return {"ok": True}
        if op["name"] == "cancel":
            found = queue.cancel(store, end=queue.ender(store, "peer"), deadline=now)
            return {"ok": [asdict(c) for c in found]}
        raise ValueError(op["name"])
    except duckdb.TransactionException:
        return {"error": "TransactionException"}


def advance(store):
    """What a worker's chunk writes to its generation row."""
    store.execute(
        "UPDATE {m}generations SET chunks=chunks+1,rows=rows+10,guard=uuid()::VARCHAR,"
        "expires_at=current_timestamp+INTERVAL 900 SECOND,updated_at=current_timestamp "
        "WHERE generation_id='g1' AND token=1"
    )


def actor():
    """The second process: one operation from stdin, its outcome on the last line."""
    args = json.load(sys.stdin)
    if not os.environ.get("MOTHERDUCK_TOKEN"):
        raise SystemExit("no MotherDuck token; browser login is disabled")
    with duckdb.connect(args["address"]) as con:
        con.execute(f"ATTACH IF NOT EXISTS '{args['attachment']}' AS \"{args['mirror']}\"")
        store = Store(con)
        store.__dict__.update(queue.QueueStore(con, *args["names"]).__dict__)
        print(json.dumps(operate(store, args["op"]), default=str))


@pytest.fixture
def pair(stores):
    """(the first writer, a function running one operation as the second)."""
    s, other = stores
    database, mirror = s.database.strip('"'), s.mirror_database.strip('"')
    names = (database, "queue_src", mirror)
    for statement in (
        f'CREATE SCHEMA "{database}".queue_src',
        f'CREATE TABLE "{database}".queue_src.source (id INTEGER, epoch INTEGER)',
        f'INSERT INTO "{database}".queue_src.source VALUES (1,1)',
        f'CREATE TABLE "{database}".queue_src.tables (relation_id UINTEGER, '
        "schema_name VARCHAR, table_name VARCHAR, capture_mode VARCHAR, held_reason VARCHAR)",
        f"INSERT INTO \"{database}\".queue_src.tables VALUES (1,'public','a',NULL,NULL),"
        "(2,'public','b',NULL,NULL)",
    ):
        s.con.execute(statement)

    def build(cls, con):
        store = cls(con)
        store.__dict__.update(queue.QueueStore(con, *names).__dict__)
        return store

    first = build(Held, s.con)
    for statement in MIRROR_DDL:
        first.execute(statement.format(m=f'"{mirror}"._cdc'))
    queue.initialize(first)

    def peer(op):
        if not s.remote:
            return operate(build(Store, other.con), op)
        result = subprocess.run(
            [sys.executable, "-c", "import test_backfill_queue_md as t; t.actor()"],
            input=json.dumps(
                dict(
                    address=s.address,
                    attachment=s.attachment,
                    mirror=mirror,
                    names=names,
                    op=op,
                )
            ),
            text=True,
            capture_output=True,
            timeout=90,
            cwd=Path(__file__).parent,
        )
        assert result.returncode == 0, result.stderr[-2000:]
        return json.loads(result.stdout.strip().splitlines()[-1])

    return first, peer


def during(first, peer, op, work):
    """Run `work` on the first writer, with the peer's `op` inside its open transaction."""
    seen = []
    first.before_commit = lambda: seen.append(peer(op))
    result = work()
    assert len(seen) == 1
    return result, seen[0]


CONFLICT = {"error": "TransactionException"}


def test_two_writers_enqueue_one_batch(pair):
    first, peer = pair
    op = {"name": "enqueue"}
    mine, theirs = during(first, peer, op, lambda: operate(first, op))
    assert theirs == CONFLICT
    assert peer(op) == mine
    assert first.one("SELECT count(*) FROM {m}backfill_requests") == (2,)
    assert first.one("SELECT count(*) FROM {m}backfill_batches") == (1,)


def test_two_claims_cannot_both_take_the_last_slot(pair):
    first, peer = pair
    operate(first, {"name": "enqueue"})
    op = {"name": "claim", "limit": 1}
    mine, theirs = during(first, peer, op, lambda: operate(first, op))
    assert mine["ok"] and theirs == CONFLICT
    assert peer(op) == {"ok": None}


@pytest.mark.parametrize("winner", ["resume", "renewal"])
def test_a_resume_claim_against_the_old_runs_late_renewal(pair, winner):
    first, peer = pair
    operate(first, {"name": "enqueue"})
    old = operate(first, {"name": "claim", "limit": 1})["ok"]
    first.expire_claim(old["relation_id"])
    resume = {"name": "claim", "limit": 1}
    renew = {"name": "renew", "claim": old}
    mine, theirs = (resume, renew) if winner == "resume" else (renew, resume)
    result, lost = during(first, peer, theirs, lambda: operate(first, mine))
    assert result["ok"] and lost == CONFLICT
    # Seeing the winner's commit, the loser does nothing.
    assert peer(theirs) == {"ok": False if winner == "resume" else None}


@pytest.mark.parametrize("opened", ["worker", "cancel"])
def test_a_cancel_and_a_workers_advance_of_one_generation_both_land(pair, opened):
    first, peer = pair
    operate(first, {"name": "enqueue"})
    taken = operate(first, {"name": "claim", "limit": 1})["ok"]
    first.generation(taken["relation_id"], "g1", lease=True, guard="g")
    ops = {"worker": {"name": "advance"}, "cancel": {"name": "cancel"}}
    mine = ops.pop(opened)
    (theirs,) = ops.values()
    result, second = during(first, peer, theirs, lambda: operate(first, mine))
    # Whichever lost retries, as the product does.
    retried = [op for op, got in ((mine, result), (theirs, second)) if got == CONFLICT]
    for op in retried:
        assert "ok" in peer(op)
    print(f"opened={opened} first={result} second={second}")
    assert first.one("SELECT cancel_requested,chunks FROM {m}generations") == (True, 2)


def test_applys_wake_against_a_workers_reset_in_flight(pair):
    """A renewal that saw rows land resets the wake row under the guard, apply writes it
    without: the later writer loses (apply drops the error), never the worker."""
    first, peer = pair
    operate(first, {"name": "enqueue"})
    wake = {"name": "wake"}
    assert peer(wake) == {"ok": True}
    assert peer(wake) == {"ok": False}  # too soon
    taken = operate(first, {"name": "claim", "limit": 1})["ok"]
    assert first.one("SELECT unclaimed_wakes FROM {m}backfill_wake") == (1,)
    first.generation(taken["relation_id"], "g1", guard="g")
    first.expire_claim(taken["relation_id"])
    first.execute("UPDATE {m}backfill_wake SET woke_at=current_timestamp-INTERVAL 1 HOUR")
    renew = {"name": "renew", "claim": taken}
    mine, theirs = during(first, peer, wake, lambda: operate(first, renew))
    assert mine == {"ok": True} and theirs == CONFLICT
    assert first.one("SELECT unclaimed_wakes FROM {m}backfill_wake") == (0,)
    assert peer(wake) == {"ok": False}  # the worker holds its slot


@pytest.mark.parametrize("opened", ["apply", "worker"])
def test_applys_close_and_a_claim_of_one_blocked_request(pair, opened):
    """The row is closed once: the loser conflicts, then finds nothing to do."""
    first, peer = pair
    operate(first, {"name": "enqueue"})
    taken = operate(first, {"name": "claim", "limit": 1})["ok"]
    queue.block(first, queue.Claim(**taken), reason_code="copy_too_long", reason="too long")
    first.mirrored(taken["relation_id"], "other")
    ops = {"apply": {"name": "close"}, "worker": {"name": "claim", "limit": 1}}
    mine = ops.pop(opened)
    (theirs,) = ops.values()
    result, lost = during(first, peer, theirs, lambda: operate(first, mine))
    assert "ok" in result and lost == CONFLICT
    assert "ok" in peer(theirs)
    states = first.execute(
        "SELECT state,count(*) FROM {m}backfill_requests WHERE relation_id=? GROUP BY ALL",
        [taken["relation_id"]],
    ).fetchall()
    assert states == [("complete", 1)]
