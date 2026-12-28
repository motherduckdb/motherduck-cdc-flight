"""Two connections, the product's own lease functions: a takeover never commits beside the
holder it displaces.

DuckDB (and MotherDuck) report a write-write conflict per column, only when both transactions
change that column to a new value; a `WHERE token=?` alone excludes nothing between two open
transactions. So each case here runs one side inside the other's open transaction and
requires that exactly one of them gets through (dev-docs/design.md, the lease paragraph).

The holder's clock is an hour behind (a client's `current_timestamp` is folded into its SQL),
so a lease that expired a minute ago is expired to the taker and still live to the holder.
"""

from contextlib import contextmanager
from types import SimpleNamespace

import duckdb
import pytest
from test_phase1 import config, log  # noqa: F401  (fixtures)

from cdc_flight.core.apply.apply import Apply, FenceLost, LeaseBusy
from cdc_flight.core.backfill import generations, queue
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log import ingest_common
from cdc_flight.core.log.retention_common import CompactionBusy
from cdc_flight.core.runtime.config import ApplyConfig, BackfillConfig
from cdc_flight.sources.postgres.adapter import PostgresAdapter

REFUSED = (
    duckdb.TransactionException,
    LeaseBusy,
    FenceLost,
    CompactionBusy,
    ingest_common.LeaseBusy,
    ingest_common.FenceLost,
)


class Connection:
    """A connection with its own clock, which can run the other side just before one of its
    statements (`before`: the statement's first words, and what to run)."""

    def __init__(self, con):
        self.con, self.clock, self.hook = con, None, None

    def before(self, words, run):
        self.hook = (words, run)

    def execute(self, sql, parameters=None):
        if self.hook and sql.lstrip().startswith(self.hook[0]):
            run, self.hook = self.hook[1], None
            run()
        if self.clock:
            sql = sql.replace("current_timestamp", self.clock)
        return self.con.execute(sql, parameters or [])

    def __getattr__(self, name):
        return getattr(self.con, name)


def attempt(run):
    """Whether `run` got through; a refusal is a lease error or a write-write conflict."""
    try:
        run()
    except REFUSED:
        return False
    return True


PAST = "current_timestamp-INTERVAL 60 SECOND"
BEHIND = "(current_timestamp-INTERVAL 3600 SECOND)"


class Lease:
    """One lease over two connections. Subclasses give the product calls; `row` reads
    (token, holder) on the second connection."""

    # The statement a paused take stops before: its commit, or its only write.
    pause = "COMMIT"

    def __init__(self, world):
        self.world = world
        self.holder, self.taker = world.sides

    def expired(self):
        """The lease held under token 5 by "old", a minute past its expiry."""
        raise NotImplementedError

    def row(self):
        return self.world.read(self.ROW)


class Ingest(Lease):
    pause = "UPDATE"
    ROW = "SELECT token,holder FROM {s}source"

    def expired(self):
        self.world.write(
            f"UPDATE {{s}}source SET token=5,holder='old',expires_at={PAST},guard=uuid()::VARCHAR"
        )
        holder = self.holder.log
        (holder.token, holder.epoch, holder.slot_name) = (5, 1, "phase1_slot")

    def take(self):
        self.taker.log.acquire("new")

    @contextmanager
    def held(self):
        with self.holder.log.transaction():
            yield self.holder.log.guard

    def release(self):
        self.holder.log.release(sleep=lambda seconds: None)


class Mirror(Lease):
    """The apply lease, on the table's apply_state row."""

    ROW = "SELECT token,holder FROM {m}apply_state"

    def expired(self):
        self.world.write("DELETE FROM {m}apply_state")
        self.world.write(
            "INSERT INTO {m}apply_state (relation_id,token,holder,expires_at,guard) "
            f"VALUES (1,5,'old',{PAST},'start')"
        )

    def take(self):
        self.taker.apply.acquire(1, "new")

    @contextmanager
    def held(self):
        with self.holder.apply.transaction():
            yield lambda: self.holder.apply.guard(1, 5)

    def release(self):
        self.holder.apply.release(1, 5)


class Generation(Lease):
    ROW = "SELECT token,holder FROM {m}generations"

    def expired(self):
        self.world.write("DELETE FROM {m}generations")
        self.world.write(
            "INSERT INTO {m}generations (generation_id,relation_id,state,token,holder,"
            f"expires_at,guard) VALUES ('g',1,'snapshotting',5,'old',{PAST},'start')"
        )

    def take(self):
        generations.acquire_generation(self.taker.backfill, "g", "new")

    @contextmanager
    def held(self):
        with self.holder.backfill.transaction():
            yield lambda: generations.guard_generation(self.holder.backfill, "g", 5, FenceLost)

    def release(self):
        generations.release_generation(self.holder.backfill, "g", 5)


class Compaction(Lease):
    ROW = "SELECT token,holder FROM {s}retention"

    def expired(self):
        self.world.write(
            f"UPDATE {{s}}retention SET token=5,holder='old',expires_at={PAST},guard='start'"
        )

    def take(self):
        self.taker.apply.retention.acquire_compaction("new")

    @contextmanager
    def held(self):
        retention = self.holder.apply.retention
        with retention.transaction():
            # The renewal every pruning and expiry transaction starts with.
            yield lambda: retention._lease(5)

    def release(self):
        self.holder.apply.retention.release_compaction(5)


class World:
    def __init__(self, stores, config, log):  # noqa: F811
        first, second = stores
        database, mirror = first.database.strip('"'), first.mirror_database.strip('"')
        self.names = {
            "{s}": f'"{database}"."{config.source_id}".',
            "{m}": f'"{mirror}"._cdc.',
        }
        apply_config = ApplyConfig(
            config.source_id, config.tables, database=database, mirror_database=mirror
        )
        backfill_config = BackfillConfig(
            config.source_id, config.tables, database=database, mirror_database=mirror
        )
        log.release()
        self.sides = []
        for store in stores:
            con = Connection(store.con)
            apply = Apply(con, apply_config)
            backfill = Backfill(con, backfill_config, adapter=PostgresAdapter())
            own_log = type(log)(con, config)
            queued = queue.QueueStore(con, database, config.source_id, mirror)
            self.sides.append(
                SimpleNamespace(con=con, apply=apply, backfill=backfill, log=own_log, queue=queued)
            )
        self.sides[0].backfill.initialize()
        queue.initialize(self.sides[0].queue)
        self.reader = second.con

    def named(self, statement):
        for placeholder, name in self.names.items():
            statement = statement.replace(placeholder, name)
        return statement

    def write(self, statement):
        self.sides[0].con.con.execute(self.named(statement))

    def read(self, statement):
        return self.reader.execute(self.named(statement)).fetchall()


LEASES = {"ingest": Ingest, "apply": Mirror, "generation": Generation, "compaction": Compaction}


def guarded_write_against_take(lease):
    """Both orders of a holder's guarded transaction and a takeover."""
    lease.holder.con.clock = BEHIND

    # The holder guards first: the take is refused while that transaction is open.
    lease.expired()
    with lease.held() as guard:
        guard()
        assert not attempt(lease.take)
    assert lease.row() == [(5, "old")]

    # The take commits inside the holder's open transaction, before its guard.
    lease.expired()
    took = []

    def guarded_after_the_take():
        with lease.held() as guard:
            lease.holder.con.execute(lease.world.named(lease.ROW)).fetchall()  # the snapshot
            took.append(attempt(lease.take))
            guard()

    assert not attempt(guarded_after_the_take)
    assert took == [True]
    assert lease.row() == [(6, "new")]


@pytest.mark.parametrize("name", LEASES)
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_takeover_and_the_holders_guarded_write_never_both_commit(name, stores, config, log):  # noqa: F811
    guarded_write_against_take(LEASES[name](World(stores, config, log)))


@pytest.mark.parametrize("stores", ["motherduck"], indirect=True)
def test_motherduck_refuses_a_takeover_beside_a_guarded_write(stores, config, log):  # noqa: F811
    world = World(stores, config, log)
    for name, lease in LEASES.items():
        try:
            guarded_write_against_take(lease(world))
        except AssertionError as exc:
            raise AssertionError(f"the {name} lease") from exc


@pytest.mark.parametrize("name", LEASES)
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_two_takers_of_one_expired_lease_get_one_holder(name, stores, config, log):  # noqa: F811
    lease = LEASES[name](World(stores, config, log))
    lease.expired()
    second = SimpleNamespace(holder=None, took=None)
    other = LEASES[name](lease.world)
    other.taker = lease.holder

    def second_taker():
        second.took = attempt(other.take)

    lease.taker.con.before(lease.pause, second_taker)
    first = attempt(lease.take)
    assert [first, second.took].count(True) == 1
    ((token, holder),) = lease.row()
    assert (token, holder) == (6, "new")


@pytest.mark.parametrize("name", LEASES)
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_release_and_a_takeover_never_leave_a_released_lease_taken(name, stores, config, log):  # noqa: F811
    lease = LEASES[name](World(stores, config, log))
    lease.holder.con.clock = BEHIND

    # The old holder releases while the take is under way.
    lease.expired()
    released = []
    lease.taker.con.before(lease.pause, lambda: released.append(attempt(lease.release)))
    took = attempt(lease.take)
    assert released, "the release never ran"
    ((token, holder),) = lease.row()
    if took:
        assert (token, holder) == (6, "new")
    else:
        assert (token, holder) == (5, None)

    # A release that arrives after the take matches nothing.
    lease.expired()
    lease.take()
    attempt(lease.release)
    assert lease.row() == [(6, "new")]


# The queue's claim: its fence is the queue's guard row, which every claim and every
# writer of a request updates first.


class Claims:
    def __init__(self, world):
        self.world = world
        self.holder, self.taker = world.sides
        world.write(
            "INSERT INTO {s}tables (relation_id,schema_name,table_name) "
            "SELECT 7,'public','other' WHERE NOT EXISTS "
            "(SELECT 1 FROM {s}tables WHERE relation_id=7)"
        )
        queue.enqueue(
            self.holder.queue,
            [queue.Ask("public.other")],
            batch_id="batch",
            action="test",
            actor="owner",
        )

    def claim(self, side, run_id, limit=2, request_id=None):
        # deadline 0: report a conflict instead of retrying until the other side ends.
        got = queue.claim(
            side.queue,
            run_id=run_id,
            limit=limit,
            request_id=request_id,
            compatible=lambda gen: True,
            end=queue.ender(side.queue, run_id),
            deadline=0.0,
        )
        if got is None:
            raise LeaseBusy("nothing to claim")
        return got

    def expired(self):
        self.held = self.claim(self.holder, "old")
        self.world.write(f"UPDATE {{m}}backfill_requests SET claim_expires_at={PAST}")

    def row(self):
        return self.world.read("SELECT claim_token,run_id FROM {m}backfill_requests")

    def renew(self):
        if not queue.renew(self.holder.queue, self.held, limit=2, deadline=0.0):
            raise LeaseBusy("renewal refused")


def queue_renewal_against_claim(claims):
    token = 1
    claims.expired()
    # The holder's renewal is open: the claim is refused.
    took = []
    claims.holder.con.before(
        "COMMIT", lambda: took.append(attempt(lambda: claims.claim(claims.taker, "new")))
    )
    claims.renew()
    assert took == [False]
    assert claims.row() == [(token, "old")]

    # The claim commits inside the renewal's open transaction, before its guard.
    claims.world.write(f"UPDATE {{m}}backfill_requests SET claim_expires_at={PAST}")
    claims.holder.con.before(
        "UPDATE", lambda: took.append(attempt(lambda: claims.claim(claims.taker, "new")))
    )
    assert not attempt(claims.renew)
    assert took == [False, True]
    assert claims.row() == [(token + 1, "new")]


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_queue_claim_and_the_holders_renewal_never_both_commit(stores, config, log):  # noqa: F811
    queue_renewal_against_claim(Claims(World(stores, config, log)))


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_two_claimers_of_one_expired_claim_get_one_holder(stores, config, log):  # noqa: F811
    claims = Claims(World(stores, config, log))
    claims.expired()
    took = []
    claims.holder.con.before(
        "COMMIT", lambda: took.append(attempt(lambda: claims.claim(claims.taker, "second")))
    )
    first = attempt(lambda: claims.claim(claims.holder, "first"))
    assert [first, *took].count(True) == 1
    assert claims.row() == [(2, "first")]


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_holder_ending_its_claim_and_a_claimer_never_both_commit(stores, config, log):  # noqa: F811
    claims = Claims(World(stores, config, log))
    claims.expired()
    took = []
    claims.holder.con.before(
        "COMMIT", lambda: took.append(attempt(lambda: claims.claim(claims.taker, "new")))
    )
    queue.block(claims.holder.queue, claims.held, reason_code="copy_too_long", reason="x")
    assert took == [False]
    assert claims.world.read("SELECT state FROM {m}backfill_requests") == [("blocked",)]


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_two_claims_of_different_requests_never_both_take_the_last_slot(stores, config, log):  # noqa: F811
    """Two request rows: nothing but the queue's guard row is common to both claims."""
    claims = Claims(World(stores, config, log))
    queue.enqueue(
        claims.holder.queue,
        [queue.Ask("public.items")],
        batch_id="batch2",
        action="test",
        actor="owner",
    )
    one, two = (
        request
        for (request,) in claims.world.read(
            "SELECT request_id FROM {m}backfill_requests ORDER BY 1"
        )
    )
    took = []
    claims.holder.con.before(
        "COMMIT",
        lambda: took.append(
            attempt(lambda: claims.claim(claims.taker, "second", limit=1, request_id=two))
        ),
    )
    claims.claim(claims.holder, "first", limit=1, request_id=one)
    assert took == [False]
    assert claims.world.read("SELECT count(*) FROM {m}backfill_requests WHERE state='running'") == [
        (1,)
    ]
