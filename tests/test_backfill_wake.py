"""Apply's wakeup of the backfill queue (core.backfill.wake) on a local store: when a worker is
wanted, the back-off while none claims, and what a deploy gives apply to start it with."""
# ruff: noqa: F811 (the store fixture)

import duckdb
import pytest
from test_backfill_queue import ask, claim, store  # noqa: F401  (a fixture)

from cdc_flight import cli
from cdc_flight.core.backfill import queue, queue_spec, wake
from cdc_flight.core.ops import ops, ops_queue
from cdc_flight.core.ops.releases import QUEUE
from cdc_flight.core.runtime.chain import NOT_DEPLOYED, if_deployed
from cdc_flight.core.setup import read_actions
from cdc_flight.deploy import deploy_flights

FLIGHT = "11111111-2222-3333-4444-555555555555"


@pytest.fixture
def woken(store, monkeypatch):
    """woken() -> the Flights one apply run's wake started on the store."""
    for command in ("backfill", "apply"):
        store.execute("INSERT INTO {s}releases VALUES (?,?)", [command, QUEUE])
    monkeypatch.setattr(queue, "QueueStore", lambda *a: store)
    config = type("C", (), dict(database="log", source_id="src", mirror_database="mirror"))

    def run(flight=FLIGHT, start=None):
        started = []

        def run_flight(con, target, overrides):
            started.append((target, overrides))
            if start:
                raise start
            return "r", 1

        wake.after_apply(store.con, config, "ops", flight, run_flight)
        return started

    return run


def wake_row(store):
    return store.one("SELECT unclaimed_wakes FROM {m}backfill_wake WHERE id=1")


def age_wake(store, seconds):
    store.execute(
        "UPDATE {m}backfill_wake SET woke_at=current_timestamp-?*INTERVAL '1 second'", [seconds]
    )


def test_an_idle_queue_starts_nothing_and_writes_nothing(store, woken):
    assert woken() == [] and wake_row(store) is None


def test_waiting_work_starts_one_worker_with_the_worker_config(store, woken):
    ask(store, "public.a", "public.b")
    assert woken() == [(FLIGHT, dict(queue_spec.WORKER_CONFIG))]
    assert wake_row(store) == (1,)


def test_a_source_not_on_the_queue_yet_is_left_alone(store, woken):
    ask(store, "public.a")
    store.execute("UPDATE {s}releases SET keyless_guard=? WHERE command='apply'", [QUEUE - 1])
    assert woken() == [] and wake_row(store) is None


def test_a_slot_in_use_means_no_wake(store, woken):
    ask(store, "public.a", "public.b")
    taken = claim(store)
    assert woken() == []
    store.expire_claim(taken.relation_id)  # the worker is gone
    assert len(woken()) == 1


def test_a_retry_wait_that_is_not_due_means_no_wake(store, woken):
    ask(store, "public.a")
    taken = claim(store)
    queue.retry(store, taken, reason_code="stalled")
    assert store.state(1) == "retry_wait" and woken() == []
    store.due(1)
    assert len(woken()) == 1


def test_a_cancel_whose_worker_died_is_woken_for(store, woken):
    ask(store, "public.a")
    claim(store)
    store.execute("UPDATE {m}backfill_requests SET state='cancelling'")
    assert woken() == []  # its worker still holds it
    store.expire_claim(1)
    assert len(woken()) == 1


def test_an_orphaned_generation_is_woken_for_once_it_is_old(store, woken):
    store.generation(1, "g1", age=0)
    assert woken() == []
    store.execute(
        "UPDATE {m}generations SET updated_at=current_timestamp-?*INTERVAL '1 second'",
        [queue_spec.ORPHAN_SECONDS + 1],
    )
    assert len(woken()) == 1


def test_the_wait_doubles_from_three_minutes_to_an_hour_while_nothing_claims(store, woken):
    ask(store, "public.a")
    assert len(woken()) == 1
    for count, wait in enumerate((180, 360, 720, 1440, 2880, 3600, 3600), start=1):
        age_wake(store, wait - 5)
        assert woken() == [], (count, wait)
        age_wake(store, wait + 5)
        assert len(woken()) == 1, (count, wait)
        assert wake_row(store) == (count + 1,)


def test_workers_that_claim_and_fail_before_any_rows_keep_the_wait(store, woken):
    """A source no run can reach: the claims succeed (they read only the mirror)."""
    ask(store, "public.a", "public.b")
    assert len(woken()) == 1
    queue.retry(store, claim(store), reason_code="OperationalError")
    assert wake_row(store) == (1,) and woken() == []  # the second table waits too
    age_wake(store, 185)
    assert len(woken()) == 1
    taken = claim(store)
    store.generation(taken.relation_id, "empty", lease=True, chunks=0, rows=0)
    assert queue.link(store, taken, "empty")
    queue.retry(store, taken, reason_code="OperationalError")  # a generation, but no rows
    assert wake_row(store) == (2,) and woken() == []


def test_a_half_copied_table_that_keeps_failing_keeps_the_wait(store, woken):
    """Rows from an earlier run aren't movement: only what changed since the claim is."""
    ask(store, "public.a")
    woken()
    taken = claim(store)
    store.generation(taken.relation_id, "g1", lease=True, chunks=3)
    assert queue.link(store, taken, "g1")
    queue.retry(store, taken, reason_code="stalled")  # these rows did land
    assert wake_row(store) == (0,)
    for count in (1, 2):
        store.execute("UPDATE {m}generations SET expires_at=NULL")
        store.due(1)
        age_wake(store, 3600)
        assert len(woken()) == 1
        again = claim(store)
        assert again.generation_id == "g1"
        assert queue.renew(store, again, limit=2)
        queue.retry(store, again, reason_code="OperationalError")
        assert wake_row(store) == (count,), count


@pytest.mark.parametrize("step", ["renew", "retry", "complete"])
def test_a_backfill_that_moves_resets_the_wait(store, woken, step):
    ask(store, "public.a")
    woken()
    taken = claim(store)
    assert wake_row(store) == (1,)  # the claim alone
    store.generation(taken.relation_id, "g1", lease=True)
    assert queue.link(store, taken, "g1")
    if step == "renew":
        assert queue.renew(store, taken, limit=2)
    elif step == "retry":
        queue.retry(store, taken, reason_code="stalled")
    else:
        store.end_generation("g1", "published")
        assert queue.settle(store, taken) == "complete"
    assert wake_row(store) == (0,)


def test_a_mirror_from_before_the_wake_table_gets_it(store, woken):
    ask(store, "public.a")
    store.execute("DROP TABLE {m}backfill_wake")
    assert len(woken()) == 1 and wake_row(store) == (1,)


@pytest.mark.parametrize("flight", ["", if_deployed(NOT_DEPLOYED)])
def test_no_backfill_flight_records_no_wake(store, woken, flight):
    ask(store, "public.a")
    assert woken(flight) == [] and wake_row(store) is None


def test_a_failed_start_costs_one_wait_and_never_raises(store, woken):
    ask(store, "public.a")
    assert len(woken(start=RuntimeError("no"))) == 1
    assert woken() == []  # recorded before the start


def test_the_projection_gets_the_one_read_even_when_idle_and_cannot_stop_the_wake(
    store,
    woken,
    monkeypatch,
):
    seen = []

    def refresh(con, config, database, read):
        seen.append((database, config.source_id, config.mirror_database, len(read.requests)))
        raise RuntimeError("projection")

    monkeypatch.setattr(wake, "refresh_projection", refresh)
    assert woken() == []
    ask(store, "public.a")
    assert len(woken()) == 1
    assert seen == [("ops", "src", "mirror", 0), ("ops", "src", "mirror", 1)]


def test_the_read_carries_what_the_projection_compares(store):
    ask(store, "public.a")
    (row,) = queue.read_for_wake(store).requests
    assert {"request_id", "state", "not_before", "updated_at"} <= row.keys()


@pytest.mark.parametrize(
    "waiting, statements",
    [(False, 6), (True, 8)],
    ids=["idle", "waiting"],
)
def test_the_wake_costs_this_many_statements_a_run(store, woken, monkeypatch, waiting, statements):
    """Every apply run on the queue pays the idle count; two more when it starts a worker."""
    if waiting:
        ask(store, "public.a")
    seen, execute = [], store.execute

    def counting(statement, parameters=None):
        seen.append(statement)
        return execute(statement, parameters)

    monkeypatch.setattr(store, "execute", counting)
    woken()
    assert len(seen) == statements, seen


# The copy in cdc_ops ---------------------------------------------------------------------------


@pytest.fixture
def shown(store, tmp_path, monkeypatch):
    """shown() -> [(table, state)] in cdc_ops, the store's operations database."""
    monkeypatch.setattr(ops, "attach_motherduck", lambda *a: True)
    store.con.execute("SET TimeZone='UTC'")
    store.con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS ops")

    def rows():
        return store.con.execute(
            "SELECT table_name,state FROM ops.main.backfill_requests ORDER BY table_name"
        ).fetchall()

    return rows


CONFIG = type("C", (), dict(database="log", source_id="src", mirror_database="mirror"))


def test_applys_run_repairs_the_copy_and_writes_it_only_when_it_differs(
    store, woken, shown, monkeypatch
):
    writes, project = [], ops_queue.project
    monkeypatch.setattr(ops_queue, "project", lambda *a: writes.append(a) or project(*a))
    with pytest.raises(duckdb.CatalogException):
        shown()
    woken()
    assert writes == []  # an idle queue and no copy: nothing to say
    ask(store, "public.a")
    woken()
    assert shown() == [("public.a", "queued")] and len(writes) == 1
    woken()
    assert len(writes) == 1
    queue.cancel(store, end=queue.ender(store, "owner"))  # its writer's projection was lost
    woken()
    assert shown() == [("public.a", "cancelled")] and len(writes) == 2
    woken()
    assert len(writes) == 2


def test_a_writer_shows_its_change_only_on_the_queue(store, woken, shown):
    ask(store, "public.a")
    assert wake.project_now(store.con, store, CONFIG, "ops") is True  # woken() wrote the levels
    assert shown() == [("public.a", "queued")]
    store.execute("UPDATE {s}releases SET keyless_guard=?", [QUEUE - 1])
    ask(store, "public.b")
    assert wake.project_now(store.con, store, CONFIG, "ops") is False
    assert shown() == [("public.a", "queued")]


def test_a_request_blocked_in_the_run_is_told_apart_from_an_old_one(store):
    ask(store, "public.a", "public.b")
    store.execute("UPDATE {m}backfill_requests SET state='blocked' WHERE table_name='a'")
    before = wake.blocked(store)
    assert len(before) == 1 and wake.blocked(store) - before == set()
    store.execute("UPDATE {m}backfill_requests SET state='blocked' WHERE table_name='b'")
    assert len(wake.blocked(store) - before) == 1


# The deploy ------------------------------------------------------------------------------------


def test_apply_is_deployed_after_the_flights_it_starts():
    order = deploy_flights.ORDER
    for command in order:
        for needed in deploy_flights.depends(command):
            assert order.index(needed) < order.index(command), (command, needed)
    assert set(deploy_flights.depends("apply")) == {"backfill", "table-membership"}
    assert read_actions.COMMAND_ORDER == order


def test_apply_takes_its_flight_ids_as_the_deploy_bakes_them():
    assert deploy_flights.PLACEHOLDER == NOT_DEPLOYED
    assert if_deployed(FLIGHT) == FLIGHT and if_deployed("") == ""
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    assert {"CDC_BACKFILL_FLIGHT_ID", "CDC_MEMBERSHIP_FLIGHT_ID"} <= set(FLIGHT_CONFIG["apply"])
    assert cli.follow_renames(None, type("A", (), {"follow_renames": [(1, "d")]}), "", "r", 99) == 0


@pytest.mark.parametrize("gone", ["mirror", "removed", "retired"])
def test_applys_run_closes_a_blocked_request_with_no_other_work(store, woken, shown, gone):
    ask(store, "public.a")
    queue.block(store, claim(store), reason_code="copy_too_long", reason="too long")
    woken()
    assert shown() == [("public.a", "blocked")]
    if gone == "mirror":
        store.mirrored(1, "other")
    else:
        store.execute("UPDATE {s}tables SET held_reason='removed' WHERE relation_id=1")
        if gone == "retired":
            store.execute("INSERT INTO {s}tables VALUES (9,'public','a',NULL,NULL)")
    assert woken() == []  # closed by apply itself: no worker
    state = "complete" if gone == "mirror" else "cancelled"
    assert store.state(1) == state and shown() == [("public.a", state)]


def test_a_removed_tables_generation_is_left_to_a_worker(store, woken):
    ask(store, "public.a")
    queue.block(store, claim(store), reason_code="copy_too_long", reason="too long")
    store.generation(1, "g1", age=0)
    store.execute("UPDATE {s}tables SET held_reason='removed' WHERE relation_id=1")
    assert len(woken()) == 1 and store.state(1) == "blocked"
    assert claim(store) is None and store.state(1) == "cancelled"


def test_a_generation_that_cant_be_ended_leaves_the_other_tables_their_turn(store, monkeypatch):
    ask(store, "public.a", "public.b")
    # Replaced before public.a is claimed.
    store.generation(1, "g1", epoch=0, staging="a__gen_g1")
    store.execute("UPDATE {m}backfill_requests SET size_estimate=1 WHERE relation_id=2")

    execute = store.execute

    def failing(statement, parameters=()):
        if statement.startswith("DROP TABLE"):
            raise duckdb.CatalogException("DROP failed")
        return execute(statement, parameters)

    monkeypatch.setattr(store, "execute", failing)
    end = queue.ender(store, "r")

    def claimed():
        return queue.claim(store, run_id="r", limit=2, compatible=lambda g: True, end=end)

    assert claimed().table == "public.b"
    assert "DROP failed" in store.request(1)["reason"]
    store.execute("UPDATE {m}backfill_requests SET state='complete' WHERE relation_id=2")
    with pytest.raises(duckdb.CatalogException):
        claimed()


@pytest.mark.parametrize("blocked, statements", [(False, 6), (True, 6)], ids=["queued", "blocked"])
def test_a_blocked_row_that_is_not_over_costs_apply_nothing_more(
    store, woken, monkeypatch, blocked, statements
):
    ask(store, "public.a")
    taken = claim(store)
    if blocked:
        queue.block(store, taken, reason_code="copy_too_long", reason="too long")
    seen, execute = [], store.execute

    def counting(statement, parameters=()):
        seen.append(statement)
        return execute(statement, parameters)

    monkeypatch.setattr(store, "execute", counting)
    woken()
    assert len(seen) == statements, seen
