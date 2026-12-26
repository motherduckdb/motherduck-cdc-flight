"""The fence rules a queue claim relies on, between two clients, on tables of the test's own.

A claim is one transaction in the mirror database: UPDATE the source's guard row to a new
value, count the live claims, then a compare-and-set UPDATE of one request row. Locally the
second client is a second connection to the same file; on MotherDuck it is a second process
(scripts/fence_actor.py). Each case pins what DuckDB does today, so a change in DuckDB or
MotherDuck fails here."""

import json
import select
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest

GUARD = "UPDATE {m}claim_guard SET token=uuid()::VARCHAR WHERE id=1"
LIVE = "SELECT count(*) FROM {m}claim_requests WHERE state='claimed'"
TAKE = (
    "UPDATE {{m}}claim_requests SET state='claimed', holder='{holder}' "
    "WHERE id='{request}' AND state='queued'"
)
ACTOR = Path(__file__).resolve().parents[1] / "scripts/fence_actor.py"


class Client:
    """One client in this process: statements answer as the actor's do."""

    def __init__(self, store):
        self.store = store

    def run(self, sql):
        try:
            return {"rows": [list(r) for r in self.store.sql(sql).fetchall()]}
        except duckdb.Error as exc:
            return {"error": type(exc).__name__, "message": str(exc)}


class Process:
    """One client in a process of its own, driven a statement at a time."""

    def __init__(self, store):
        self.proc = subprocess.Popen(
            [sys.executable, str(ACTOR)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        self.send(
            dict(
                address=store.address,
                database=store.database.strip('"'),
                mirror=store.mirror_database.strip('"'),
                action="session",
            )
        )

    def send(self, value):
        self.proc.stdin.write(json.dumps(value) + "\n")
        self.proc.stdin.flush()
        if not select.select([self.proc.stdout], [], [], 45)[0]:
            pytest.fail("the second client didn't answer")
        line = self.proc.stdout.readline()
        if not line:
            pytest.fail(f"the second client exited with status {self.proc.wait(timeout=10)}")
        return json.loads(line)

    def run(self, sql):
        return self.send({"sql": sql})

    def close(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=45)
        finally:
            self.proc.kill()


@contextmanager
def clients(stores):
    first, second = stores
    if not first.remote:
        yield Client(first), Client(second)
        return
    other = Process(second)
    try:
        yield Client(first), other
    finally:
        other.close()


def ok(client, sql):
    answer = client.run(sql)
    assert "error" not in answer, answer
    return answer["rows"]


def outcome(answer):
    """ "ok:<affected or first value>" or "conflict"; any other error fails the test."""
    if "error" not in answer:
        return f"ok:{answer['rows'][0][0]}" if answer["rows"] else "ok"
    assert answer["error"] == "TransactionException", answer
    assert "conflict" in answer["message"].lower(), answer
    return "conflict"


def reset(client, *requests):
    ok(client, "CREATE OR REPLACE TABLE {m}claim_guard (id INTEGER PRIMARY KEY, token VARCHAR)")
    ok(client, "INSERT INTO {m}claim_guard VALUES (1,'start')")
    ok(
        client,
        "CREATE OR REPLACE TABLE {m}claim_requests "
        "(id VARCHAR PRIMARY KEY, state VARCHAR, holder VARCHAR, note VARCHAR)",
    )
    for request in requests:
        ok(client, f"INSERT INTO {{m}}claim_requests VALUES ('{request}','queued',NULL,NULL)")


def claim(client, holder, request, limit, *, begun=False, guard=True):
    """The claim transaction: "claimed", "full", "taken", or "conflict at <step>"."""
    if not begun:
        ok(client, "BEGIN")
    if guard:
        got = outcome(client.run(GUARD))
        if got == "conflict":
            ok(client, "ROLLBACK")
            return "conflict at guard"
        assert got == "ok:1"
    if ok(client, LIVE)[0][0] >= limit:
        ok(client, "ROLLBACK")
        return "full"
    got = outcome(client.run(TAKE.format(holder=holder, request=request)))
    if got != "ok:1":
        ok(client, "ROLLBACK")
        return "conflict at request" if got == "conflict" else "taken"
    ok(client, "COMMIT")
    return "claimed"


def holders(client):
    return ok(client, "SELECT id,holder FROM {m}claim_requests WHERE state='claimed' ORDER BY id")


@pytest.mark.parametrize("stores", ["local", "motherduck"], indirect=True)
def test_one_guard_row_holds_the_slot_limit_and_one_claim_per_request(stores):
    with clients(stores) as (a, b):
        # B claims while A's guard update is uncommitted: refused at the guard.
        reset(a, "one", "two")
        ok(a, "BEGIN")
        ok(a, GUARD)
        assert claim(b, "b", "two", 1) == "conflict at guard"
        assert claim(a, "a", "one", 1, begun=True) == "claimed"
        assert holders(b) == [["one", "a"]]

        # B's snapshot predates A's commit: it still counts no live claim, so only the
        # guard's conflict keeps the limit of 1.
        reset(a, "one", "two")
        ok(b, "BEGIN")
        assert ok(b, LIVE)[0][0] == 0
        assert claim(a, "a", "one", 1) == "claimed"
        assert ok(b, LIVE)[0][0] == 0
        assert claim(b, "b", "two", 1, begun=True) == "conflict at guard"
        assert holders(b) == [["one", "a"]]

        # B begins after A's commit: it sees the claim.
        reset(a, "one", "two")
        assert claim(a, "a", "one", 1) == "claimed"
        assert claim(b, "b", "two", 1) == "full"
        assert claim(b, "b", "one", 2) == "taken"
        assert claim(b, "b", "two", 2) == "claimed"
        assert holders(a) == [["one", "a"], ["two", "b"]]

        # Without the guard, two claims of different requests both commit: the request
        # row's compare-and-set alone doesn't hold a limit.
        reset(a, "one", "two")
        ok(b, "BEGIN")
        assert ok(b, LIVE)[0][0] == 0
        assert claim(a, "a", "one", 1, guard=False) == "claimed"
        assert claim(b, "b", "two", 1, begun=True, guard=False) == "claimed"
        assert holders(a) == [["one", "a"], ["two", "b"]]

        # A stale snapshot's claim of the same request conflicts on its row.
        reset(a, "one")
        ok(b, "BEGIN")
        assert ok(b, LIVE)[0][0] == 0
        assert claim(a, "a", "one", 1, guard=False) == "claimed"
        assert claim(b, "b", "one", 1, begun=True, guard=False) == "conflict at request"
        assert holders(a) == [["one", "a"]]

        # A COMMIT after a caught conflict returns without an error and writes nothing.
        reset(a, "one", "two")
        ok(a, "BEGIN")
        ok(a, GUARD)
        ok(b, "BEGIN")
        ok(b, "UPDATE {m}claim_requests SET note='b' WHERE id='two'")
        assert outcome(b.run(GUARD)) == "conflict"
        assert "error" not in b.run("COMMIT")
        ok(a, "ROLLBACK")
        assert ok(a, "SELECT note FROM {m}claim_requests WHERE id='two'") == [[None]]


A = "UPDATE {m}claim_requests SET holder='a' WHERE id='one'"
B = "UPDATE {m}claim_requests SET holder='b' WHERE id='one'"
DELETE = "DELETE FROM {m}claim_requests WHERE id='one'"
# name: A's statement, B's statement while A's is uncommitted, B's outcome, and the row
# (state, note, holder) once both have ended. Where B isn't refused, one write can be lost.
SKIPS = {
    # Controls: detection is per column.
    "same column": (A, B, "conflict", [["queued", None, "a"]]),
    "another column": (
        A,
        "UPDATE {m}claim_requests SET note='b' WHERE id='one'",
        "ok:1",
        [["queued", "b", "a"]],
    ),
    # RETURNING: the conflict is skipped when one side has it and the other doesn't, and the
    # plain writer's update is lost, though both commits succeed.
    "returning first": (A + " RETURNING id", B, "ok:1", [["queued", None, "a"]]),
    "returning second": (A, B + " RETURNING id", "ok:one", [["queued", None, "b"]]),
    "returning both": (
        A + " RETURNING id",
        B + " RETURNING id",
        "conflict",
        [["queued", None, "a"]],
    ),
    "delete after update": (A, DELETE, "ok:1", []),
    "update after delete": (DELETE, B, "ok:1", []),
    "unchanged value": (
        "UPDATE {m}claim_requests SET state=state WHERE id='one'",
        "UPDATE {m}claim_requests SET state='claimed' WHERE id='one'",
        "ok:1",
        [["claimed", None, None]],
    ),
}


@pytest.mark.parametrize("stores", ["local", "motherduck"], indirect=True)
def test_writes_a_fence_must_not_use(stores):
    seen = {}
    with clients(stores) as (a, b):
        for name, (first, second, _, _) in SKIPS.items():
            reset(a, "one")
            ok(a, "BEGIN")
            ok(a, first)
            ok(b, "BEGIN")
            at_statement = outcome(b.run(second))
            commits = [outcome(a.run("COMMIT"))]
            commits.append(outcome(b.run("ROLLBACK" if at_statement == "conflict" else "COMMIT")))
            after = ok(a, "SELECT state,note,holder FROM {m}claim_requests")
            seen[name] = (at_statement, commits, after)
    print(seen)
    # Every commit succeeds: where B wasn't refused, both clients' writes are committed.
    assert [commits for _, commits, _ in seen.values()] == [["ok", "ok"]] * len(SKIPS), seen
    assert {name: (got[0], got[2]) for name, got in seen.items()} == {
        name: (want, row) for name, (_, _, want, row) in SKIPS.items()
    }, seen
