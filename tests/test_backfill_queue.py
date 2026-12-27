"""The durable backfill queue (core.backfill.queue) on a local store: each transition of
queue_spec, the slot limit, and the ways a request could be lost, doubled or stuck. The log
database holds only what the queue reads from it; the mirror the columns it reads and writes."""

import ast
import re
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from cdc_flight.core.apply.apply import Apply
from cdc_flight.core.backfill import queue, queue_spec
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.backfill.queue import Ask
from cdc_flight.core.log import retention_common

MIRROR_DDL = (
    "CREATE SCHEMA IF NOT EXISTS {m}",
    "CREATE TABLE {m}.apply_state (relation_id UINTEGER PRIMARY KEY, generation_id VARCHAR, "
    "state VARCHAR, type_mapping INTEGER)",
    "CREATE TABLE {m}.backfills (relation_id UINTEGER PRIMARY KEY, generation_id VARCHAR)",
    "CREATE TABLE {m}.generations (generation_id VARCHAR PRIMARY KEY, relation_id UINTEGER, "
    "state VARCHAR, epoch INTEGER, type_mapping INTEGER, key_version INTEGER, "
    "excluded_columns VARCHAR, deletes VARCHAR, chunks BIGINT, rows BIGINT, "
    "catchup_lsn UBIGINT, staging VARCHAR, token BIGINT, holder VARCHAR, expires_at TIMESTAMPTZ, "
    "guard VARCHAR, detail VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)",
)
TABLES = {1: "public.a", 2: "public.b", 3: "public.c"}


class Store(queue.QueueStore):
    """QueueStore plus what ender needs of an Apply."""

    def __init__(self, con):
        super().__init__(con, "log", "src", "mirror")
        self.config = SimpleNamespace(lease_seconds=900)
        self.released = []
        self.retention = SimpleNamespace(release=lambda owner, gen: self.released.append(gen))

    def one(self, sql, params=()):
        return self.execute(sql, list(params)).fetchone()

    def request(self, relation_id):
        cursor = self.execute(
            "SELECT * FROM {m}backfill_requests WHERE relation_id=? "
            "ORDER BY created_at DESC,state IN ('complete','cancelled') LIMIT 1",
            [relation_id],
        )
        row = cursor.fetchone()
        return row and dict(zip([d[0] for d in cursor.description], row))

    def state(self, relation_id):
        return self.request(relation_id)["state"]

    def generation(self, relation_id, generation_id, state="snapshotting", **values):
        """A generation and, while active, its claim; unheld and old unless said."""
        row = dict(
            generation_id=generation_id, relation_id=relation_id, state=state, epoch=1,
            type_mapping=2, chunks=1, rows=10, catchup_lsn=5, token=1,
        )  # fmt: skip
        lease = values.pop("lease", False)
        age = values.pop("age", 3600)
        row.update(values)
        columns = ",".join(row)
        marks = ",".join("?" for _ in row)
        self.execute(
            f"INSERT INTO {{m}}generations ({columns},expires_at,created_at,updated_at) VALUES "
            f"({marks},current_timestamp+?*INTERVAL '1 second',current_timestamp,"
            "current_timestamp-?*INTERVAL '1 second')",
            [*row.values(), 900 if lease else -1, age],
        )
        if state in ("snapshotting", "catching_up"):
            self.execute("INSERT INTO {m}backfills VALUES (?,?)", [relation_id, generation_id])

    def end_generation(self, generation_id, state, code=None):
        """What a run does when it ends its generation."""
        self.execute(
            "UPDATE {m}generations SET state=?,failure_code=?,expires_at=NULL "
            "WHERE generation_id=?",
            [state, code, generation_id],
        )
        self.execute("DELETE FROM {m}backfills WHERE generation_id=?", [generation_id])

    def mirrored(self, relation_id, generation_id, state="live", type_mapping=2):
        self.execute("DELETE FROM {m}apply_state WHERE relation_id=?", [relation_id])
        self.execute(
            "INSERT INTO {m}apply_state VALUES (?,?,?,?)",
            [relation_id, generation_id, state, type_mapping],
        )

    def expire_claim(self, relation_id):
        self.execute(
            "UPDATE {m}backfill_requests SET claim_expires_at=current_timestamp-INTERVAL 1 SECOND "
            "WHERE relation_id=?",
            [relation_id],
        )

    def due(self, relation_id):
        self.execute(
            "UPDATE {m}backfill_requests SET not_before=NULL WHERE relation_id=?", [relation_id]
        )


@pytest.fixture
def store(tmp_path):
    con = duckdb.connect(str(tmp_path / "log.duckdb"))
    con.execute(f"ATTACH '{tmp_path / 'mirror.duckdb'}' AS mirror")
    con.execute("CREATE SCHEMA log.src")
    con.execute("CREATE TABLE log.src.source (id INTEGER, epoch INTEGER)")
    con.execute("INSERT INTO log.src.source VALUES (1,1)")
    con.execute(
        "CREATE TABLE log.src.tables (relation_id UINTEGER, schema_name VARCHAR, "
        "table_name VARCHAR, capture_mode VARCHAR, held_reason VARCHAR)"
    )
    for relation_id, table in TABLES.items():
        schema, name = table.split(".")
        con.execute(
            "INSERT INTO log.src.tables VALUES (?,?,?,NULL,NULL)", [relation_id, schema, name]
        )
    con.execute("CREATE TABLE log.src.releases (command VARCHAR, keyless_guard INTEGER)")
    for statement in MIRROR_DDL:
        con.execute(statement.format(m="mirror._cdc"))
    store = Store(con)
    queue.initialize(store)
    yield store
    con.close()


def ask(store, *tables, types=None, batch=None, priority=queue.BATCH):
    batch = batch or f"batch-{store.one('SELECT count(*) FROM {m}backfill_batches')[0]}"
    return queue.enqueue(
        store,
        [Ask(t, types) for t in tables],
        batch_id=batch,
        action="test",
        actor="owner",
        priority=priority,
    )


def claim(store, *, limit=2, compatible=lambda gen: True, run_id="run", **kwargs):
    return queue.claim(
        store,
        run_id=run_id,
        limit=limit,
        compatible=compatible,
        end=queue.ender(store, run_id),
        **kwargs,
    )


def outcomes(results):
    return [e.outcome for e in results]


# The table -----------------------------------------------------------------------------------


@pytest.mark.parametrize("event", sorted(queue_spec.TRANSITIONS))
def test_each_event_moves_only_from_its_states(event):
    transition = queue_spec.TRANSITIONS[event]
    for state in queue_spec.STATES:
        if state in transition.from_states:
            assert queue_spec.check(event, state) == transition.to_state
        else:
            with pytest.raises(queue_spec.IllegalRequestTransition):
                queue_spec.check(event, state)


def test_no_closed_state_is_ever_left():
    for transition in queue_spec.TRANSITIONS.values():
        assert not set(transition.from_states) & set(queue_spec.CLOSED)


@pytest.mark.parametrize(
    "code,failures,event",
    [
        ("epoch_changed", 0, "cancelled"),
        ("table_removed", 0, "cancelled"),
        ("connection_lost", 0, "requeue"),
        ("copy_interrupted", 0, "requeue"),
        ("connection_lost", 1, "block"),
        ("data_error", 0, "block"),
        ("retention_expired", 0, "block"),
        (None, 0, "block"),
    ],
)
def test_what_a_failed_generation_does(code, failures, event):
    assert queue_spec.after_failure(code, failures) == (event, failures + 1)


def test_the_back_off_escalates_to_an_hour():
    assert [queue_spec.backoff(n) for n in range(6)] == [60, 300, 900, 3600, 3600, 3600]


def test_enabled_needs_both_flights_at_the_queue_level(store):
    assert not queue.enabled(store)
    store.execute("INSERT INTO {s}releases VALUES ('backfill',10)")
    store.execute("INSERT INTO {s}releases VALUES ('apply',9)")
    assert not queue.enabled(store)
    store.execute("UPDATE {s}releases SET keyless_guard=10")
    assert queue.enabled(store)


def test_initialize_writes_nothing_the_second_time(store):
    guard = store.one("SELECT guard FROM {m}backfill_queue")
    queue.initialize(store)
    assert store.one("SELECT guard FROM {m}backfill_queue") == guard
    assert store.one("SELECT count(*) FROM {m}backfill_queue") == (1,)
    store.execute("SELECT request_id,failure_code,cancel_requested FROM {m}generations")


def test_every_failure_code_has_a_writer():
    """As a `code=` argument or its queue_spec name, outside the list itself."""
    root = Path(queue.__file__).parents[2]
    text = "".join(p.read_text() for p in root.rglob("*.py") if p.name != "queue_spec.py")
    unwritten = [
        code
        for code in queue_spec.FAILURE_CODES
        if f'code="{code}"' not in text and f"queue_spec.{code.upper()}" not in text
    ]
    assert unwritten == []


# Enqueue --------------------------------------------------------------------------------------


def test_a_batch_is_stored_whole_and_a_retried_approval_adds_nothing(store):
    first = ask(store, "public.a", "public.b", "public.nope", batch="approval-1")
    assert outcomes(first) == ["queued", "queued", "refused"]
    assert ask(store, "public.a", "public.b", "public.nope", batch="approval-1") == first
    assert store.one("SELECT count(*) FROM {m}backfill_requests") == (2,)


def test_a_retried_approval_whose_tables_were_all_queued_still_finds_its_batch(store):
    ask(store, "public.a")
    again = ask(store, "public.a", batch="approval-2")
    assert outcomes(again) == ["already_queued"]
    store.execute("UPDATE {m}backfill_requests SET state='complete'")
    assert ask(store, "public.a", batch="approval-2") == again
    assert store.one("SELECT count(*) FROM {m}backfill_requests") == (1,)


def test_a_failing_preview_spend_rolls_the_batch_back(store):
    def refuse():
        raise RuntimeError("preview already used")

    with pytest.raises(RuntimeError):
        queue.enqueue(store, [Ask("public.a")], batch_id="b", action="t", actor="o", before=refuse)
    assert store.one("SELECT count(*) FROM {m}backfill_requests") == (0,)


def test_a_held_table_is_refused(store):
    store.execute("UPDATE {s}tables SET held_reason='truncated' WHERE relation_id=1")
    assert outcomes(ask(store, "public.a")) == ["refused"]


def test_a_request_from_an_older_epoch_is_replaced_in_the_same_batch(store):
    ask(store, "public.a")
    old = store.request(1)["request_id"]
    store.execute("UPDATE {s}source SET epoch=2")
    assert outcomes(ask(store, "public.a")) == ["queued"]
    assert store.one(
        "SELECT state,reason_code FROM {m}backfill_requests WHERE request_id=?", [old]
    ) == ("cancelled", "epoch_changed")
    assert claim(store).request_id != old


# Claim ----------------------------------------------------------------------------------------


def test_a_claim_takes_a_slot_and_the_limit_holds(store):
    ask(store, "public.a", "public.b", "public.c")
    first, second = claim(store), claim(store)
    assert {first.table, second.table} < set(TABLES.values()) and first.token == 1
    assert claim(store) is None
    assert store.state(first.relation_id) == "running"


def test_a_single_tables_action_goes_before_a_batch_and_small_before_large(store):
    queue.enqueue(
        store,
        [Ask("public.a", size_estimate=100), Ask("public.b", size_estimate=1)],
        batch_id="x", action="t", actor="o",
    )  # fmt: skip
    ask(store, "public.c", priority=queue.SINGLE)
    assert [claim(store, limit=3).table for _ in range(3)] == ["public.c", "public.b", "public.a"]


def test_only_one_append_copy_holds_a_slot(store):
    store.execute("UPDATE {s}tables SET capture_mode='append' WHERE relation_id IN (1,2)")
    ask(store, "public.a", "public.b", "public.c")
    claimed = [claim(store, limit=3), claim(store, limit=3)]
    assert sorted(c.capture_mode or "keyed" for c in claimed) == ["append", "keyed"]
    assert claim(store, limit=3) is None


def test_a_run_that_outlives_its_claim_keeps_its_slot_through_its_lease(store):
    ask(store, "public.a", "public.b")
    first = claim(store, limit=1)
    store.generation(first.relation_id, "g1", lease=True)
    store.expire_claim(first.relation_id)
    assert claim(store, limit=1) is None


def test_a_dead_runs_generation_is_resumed_under_a_new_token(store):
    ask(store, "public.a")
    first = claim(store)
    store.generation(1, "g1")
    store.expire_claim(1)
    second = claim(store)
    assert (second.generation_id, second.token) == ("g1", first.token + 1)
    assert store.one("SELECT request_id FROM {m}generations") == (first.request_id,)
    assert queue.settle(store, first) is None and not queue.renew(store, first, limit=2)


def test_an_incompatible_generation_is_replaced_not_waited_for(store):
    """A queued request behind a generation it can't use would otherwise wait for ever."""
    store.generation(1, "g1", type_mapping=2)
    ask(store, "public.a", types="text")
    taken = claim(store)
    assert taken.generation_id is None and taken.types == "text"
    assert store.one("SELECT state,failure_code FROM {m}generations") == (
        "abandoned",
        "superseded",
    )
    assert store.released == ["g1"] and store.one("SELECT count(*) FROM {m}backfills") == (0,)


@pytest.mark.parametrize("stale", ["epoch", "config"])
def test_a_generation_from_another_epoch_or_config_is_replaced(store, stale):
    store.generation(1, "g1", epoch=0 if stale == "epoch" else 1)
    ask(store, "public.a")
    assert claim(store, compatible=lambda gen: stale == "epoch").generation_id is None


def test_a_held_generation_is_left_to_its_run(store):
    store.generation(1, "g1", lease=True)
    ask(store, "public.a")
    assert claim(store) is None and store.state(1) == "queued"


def test_an_orphaned_generation_is_adopted_once_it_has_gone_quiet(store):
    store.generation(1, "young", age=60)
    store.generation(2, "old")
    taken = claim(store)
    assert (taken.relation_id, taken.generation_id) == (2, "old")
    assert store.request(1) is None


def test_the_next_run_of_a_chain_takes_over_and_a_duplicate_trigger_doesnt(store):
    ask(store, "public.a")
    first = claim(store)
    second = queue.continue_claim(store, first.request_id, first.token, run_id="two", limit=2)
    assert second.token == first.token + 1
    assert queue.continue_claim(store, first.request_id, first.token, run_id="3", limit=2) is None


def test_reviving_an_expired_claim_needs_a_free_slot(store):
    ask(store, "public.a", "public.b")
    first = claim(store, limit=1, request_id=store.request(1)["request_id"])
    store.expire_claim(1)
    second = claim(store, limit=1, request_id=store.request(2)["request_id"])
    assert second.relation_id == 2
    assert not queue.renew(store, first, limit=1)
    assert store.state(1) == "retry_wait"
    assert queue.continue_claim(store, first.request_id, first.token, run_id="x", limit=1) is None


def test_a_write_conflict_on_the_guard_is_retried(store, monkeypatch):
    ask(store, "public.a")
    other = store.con.cursor()
    other.execute("BEGIN")
    other.execute("UPDATE mirror._cdc.backfill_queue SET guard='other'")
    waits = []

    def commit(seconds):
        waits.append(seconds)
        other.execute("COMMIT")

    monkeypatch.setattr(retention_common, "_init_sleep", commit)
    assert claim(store).table == "public.a" and len(waits) == 1


# Outcomes -------------------------------------------------------------------------------------


def started(store, table="public.a", generation="g1", **kwargs):
    """A claim with the generation it started, linked in the transaction that creates it."""
    ask(store, table, **kwargs)
    taken = claim(store)
    with store.transaction():
        store.generation(taken.relation_id, generation, lease=True)
        assert queue.link(store, taken, generation)
    return taken


def test_a_published_generation_completes_the_request(store):
    taken = started(store)
    store.end_generation("g1", "published")
    assert queue.settle(store, taken) == "complete"


def test_a_failed_generation_blocks_and_asking_again_starts_over(store):
    taken = started(store)
    store.end_generation("g1", "failed", "data_error")
    assert queue.settle(store, taken) == "blocked"
    assert store.request(1)["reason_code"] == "data_error"
    assert claim(store) is None
    assert outcomes(ask(store, "public.a")) == ["requeued"]
    row = store.request(1)
    assert (row["state"], row["generation_id"], row["last_generation_id"]) == ("queued", None, "g1")
    # The old failed generation doesn't block it again.
    assert claim(store).generation_id is None and store.state(1) == "running"


def test_a_lost_copy_is_retried_once(store):
    taken = started(store)
    store.end_generation("g1", "failed", "connection_lost")
    assert queue.settle(store, taken) == "queued"
    second = claim(store)
    with store.transaction():
        store.generation(1, "g2", lease=True)
        queue.link(store, second, "g2")
    store.end_generation("g2", "failed", "connection_lost")
    assert queue.settle(store, second) == "blocked"


def test_a_run_that_died_after_its_generation_failed_is_settled_by_the_next_claim(store):
    started(store)
    store.end_generation("g1", "failed", "retention_expired")
    store.expire_claim(1)
    assert claim(store) is None and store.state(1) == "blocked"


def test_a_retry_backs_off_and_only_unexplained_runs_count_towards_giving_up(store):
    taken = started(store)
    assert queue.retry(store, taken, reason_code="stalled") == "retry_wait"
    assert claim(store) is None
    for n in range(queue_spec.MAX_ATTEMPTS + 2):
        store.due(1)
        store.execute("UPDATE {m}generations SET expires_at=NULL")
        taken = claim(store)
        queue.retry(store, taken, reason_code="infra")
    row = store.request(1)
    assert (row["state"], row["attempts"]) == ("retry_wait", 0)
    assert row["stalls"] > queue_spec.MAX_ATTEMPTS


def test_unexplained_runs_without_progress_end_the_generation_and_block(store):
    taken = started(store)
    # The first retry sees the new generation, which is progress; then five without any.
    for _ in range(queue_spec.MAX_ATTEMPTS + 1):
        queue.retry(store, taken, reason_code="error", unexplained=True)
        store.due(1)
        store.execute("UPDATE {m}generations SET expires_at=NULL")
        taken = claim(store)
        if taken is None:
            break
    assert store.state(1) == "blocked" and store.request(1)["reason_code"] == "no_progress"
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("failed", "no_progress")


def test_runs_that_die_without_a_word_are_given_up_too(store):
    started(store)
    for _ in range(queue_spec.MAX_ATTEMPTS + 1):
        store.expire_claim(1)
        store.execute("UPDATE {m}generations SET expires_at=NULL")
        claim(store)
    assert store.state(1) == "blocked"


def test_progress_resets_the_count_and_the_back_off(store):
    taken = started(store)
    queue.retry(store, taken, reason_code="error", unexplained=True)
    store.due(1)
    store.execute("UPDATE {m}generations SET expires_at=NULL,chunks=chunks+1")
    claim(store)
    row = store.request(1)
    assert (row["attempts"], row["stalls"]) == (0, 0)


def test_a_refusal_blocks_at_once(store):
    ask(store, "public.a")
    taken = claim(store)
    assert queue.block(store, taken, reason_code="refused", reason="no primary key") == "blocked"


# Need -----------------------------------------------------------------------------------------


def test_a_table_rebuilt_by_something_else_completes_without_starting(store):
    store.mirrored(1, "old", state="needs_resync")
    ask(store, "public.a")
    store.mirrored(1, "new")
    assert claim(store) is None and store.state(1) == "complete"


def test_an_ask_after_that_rebuild_is_not_answered_by_it(store):
    store.mirrored(1, "old")
    ask(store, "public.a")
    store.mirrored(1, "new")
    assert outcomes(ask(store, "public.a")) == ["already_queued"]
    assert claim(store).table == "public.a"


def test_a_native_rebuild_doesnt_answer_a_text_ask(store):
    store.mirrored(1, "old")
    ask(store, "public.a", types="text")
    store.mirrored(1, "new", type_mapping=2)
    assert claim(store).types == "text"


@pytest.mark.parametrize(
    "change,state,code",
    [
        ("DELETE FROM {s}tables WHERE relation_id=1", "cancelled", "table_removed"),
        ("UPDATE {s}tables SET held_reason='removed'", "cancelled", "table_removed"),
        ("UPDATE {s}source SET epoch=2", "cancelled", "epoch_changed"),
        ("UPDATE {s}tables SET held_reason='truncated'", "blocked", "source_held"),
    ],
)
def test_a_request_the_source_no_longer_supports(store, change, state, code):
    ask(store, "public.a")
    store.execute(change)
    assert claim(store) is None
    assert (store.state(1), store.request(1)["reason_code"]) == (state, code)


def test_an_operators_abandon_cancels_the_request_but_the_queues_own_doesnt(store):
    ask(store, "public.a")
    store.generation(1, "g1", state="abandoned", failure_code="superseded")
    assert claim(store).table == "public.a"
    ask(store, "public.b")
    store.generation(2, "g2", state="abandoned")
    claim(store)
    assert store.state(2) == "cancelled"


@pytest.mark.parametrize(
    "change,code",
    [
        ("UPDATE {s}source SET epoch=2", "epoch_changed"),
        ("UPDATE {s}tables SET held_reason='removed'", "table_removed"),
        ("DELETE FROM {s}tables WHERE relation_id=1", "table_removed"),
    ],
)
def test_an_obsolete_orphan_is_ended_once_not_adopted_for_ever(store, change, code):
    store.generation(1, "g1")
    store.execute(change)
    for _ in range(3):
        assert claim(store) is None
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("failed", code)
    assert store.one("SELECT count(*) FROM {m}backfills") == (0,)
    assert store.one("SELECT count(*) FROM {m}backfill_requests") == (0,)


@pytest.mark.parametrize(
    "change,code",
    [
        ("UPDATE {s}source SET epoch=2", "epoch_changed"),
        ("DELETE FROM {s}tables WHERE relation_id=1", "table_removed"),
    ],
)
def test_an_obsolete_requests_generation_is_ended_before_it_closes(store, change, code):
    started(store)
    store.execute("UPDATE {m}generations SET expires_at=NULL")
    store.expire_claim(1)
    store.execute(change)
    assert claim(store) is None
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("failed", code)
    assert (store.state(1), store.request(1)["reason_code"]) == ("cancelled", code)


def test_a_stale_request_leaves_a_current_epochs_generation_alone(store):
    """Started after the epoch changed by a release without the queue: between two of its runs."""
    ask(store, "public.a")
    store.execute("UPDATE {s}source SET epoch=2")
    store.generation(1, "g2", epoch=2, age=10)
    assert claim(store) is None
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("snapshotting", None)
    assert (store.state(1), store.request(1)["reason_code"]) == ("cancelled", "epoch_changed")


@pytest.mark.parametrize(
    "change,code",
    [
        ("UPDATE {s}source SET epoch=2", "epoch_changed"),
        ("UPDATE {s}tables SET held_reason='removed'", "table_removed"),
    ],
)
def test_a_blocked_request_turns_obsolete_too(store, change, code):
    ask(store, "public.a")
    queue.block(store, claim(store), reason_code="refused", reason="x")
    store.generation(1, "g1")
    store.execute(change)
    assert claim(store) is None
    assert (store.state(1), store.request(1)["reason_code"]) == ("cancelled", code)
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("failed", code)


# Cancel ---------------------------------------------------------------------------------------


def cancel(store, *tables, **kwargs):
    return queue.cancel(store, tables or None, end=queue.ender(store, "cancel"), **kwargs)


def test_cancel_with_no_run_ends_the_generation_and_nothing_brings_it_back(store):
    taken = started(store)
    queue.retry(store, taken, reason_code="stalled")
    store.execute("UPDATE {m}generations SET expires_at=NULL,updated_at='2000-01-01'")
    assert [c.outcome for c in cancel(store)] == ["cancelled"]
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("abandoned", "cancelled")
    assert claim(store) is None and store.state(1) == "cancelled"
    assert store.one("SELECT count(*) FROM {m}backfill_requests") == (1,)


def test_cancel_of_a_queued_request_and_of_a_blocked_one(store):
    ask(store, "public.a", "public.b")
    queue.block(store, claim(store, request_id=store.request(2)["request_id"]),
                reason_code="refused", reason="x")  # fmt: skip
    assert [c.outcome for c in cancel(store)] == ["cancelled", "cancelled"]


def test_cancel_of_a_running_request_waits_for_its_worker(store):
    taken = started(store)
    assert [c.outcome for c in cancel(store)] == ["cancelling"]
    assert store.one("SELECT cancel_requested FROM {m}generations") == (True,)
    # Neither the chain nor a new claim revives it.
    assert not queue.renew(store, taken, limit=2)
    assert queue.continue_claim(store, taken.request_id, taken.token, run_id="x", limit=2) is None
    assert outcomes(ask(store, "public.a")) == ["cancelling"]
    store.end_generation("g1", "abandoned", "cancelled")
    assert queue.settle(store, taken) == "cancelled"


def test_a_cancelled_request_whose_worker_died_is_finished_not_restarted(store):
    started(store)
    cancel(store)
    store.expire_claim(1)
    store.execute("UPDATE {m}generations SET expires_at=NULL")
    assert claim(store) is None and store.state(1) == "cancelled"
    assert store.one("SELECT state FROM {m}generations") == ("abandoned",)


def test_two_claimers_on_one_cancelling_request(store):
    """The second finds the generation's lease taken: it leaves the request to the first."""
    started(store)
    cancel(store)
    store.expire_claim(1)
    store.execute("UPDATE {m}generations SET expires_at=NULL")
    end = queue.ender(store, "first")
    second = []

    def racing(*args):
        store.execute("UPDATE {m}generations SET expires_at=current_timestamp+INTERVAL 900 SECOND")
        second.append(queue.ender(store, "second")(*args))
        store.execute("UPDATE {m}generations SET expires_at=NULL")
        return end(*args)

    assert queue.claim(
        store, run_id="first", limit=2, compatible=lambda g: True, end=racing
    ) is None  # fmt: skip
    assert second == [False] and store.state(1) == "cancelled"


def test_a_cancel_before_the_generation_exists_stops_the_start(store):
    ask(store, "public.a")
    taken = claim(store)
    assert [c.outcome for c in cancel(store)] == ["cancelling"]
    with store.transaction():
        assert not queue.link(store, taken, "g1")
    assert queue.settle(store, taken) == "cancelled"


def test_cancel_keeps_to_its_tables_and_its_previews_scope(store):
    ask(store, "public.a")
    through = queue.live(store)[1].asked
    ask(store, "public.b")
    assert [c.table for c in cancel(store, asked_through=through)] == ["public.a"]
    ask(store, "public.c")
    assert [c.table for c in cancel(store, "public.c")] == ["public.c"]
    assert store.state(2) == "queued"


def test_live_says_what_a_check_needs(store):
    taken = started(store)
    ((relation_id, found),) = queue.live(store).items()
    assert (relation_id, found.table, found.state, found.lease_live) == (
        1,
        taken.table,
        "running",
        True,
    )


def test_cancelling_a_blocked_request_over_a_generation_ends_it(store):
    """A release without the queue can start a generation over a blocked request."""
    ask(store, "public.a")
    queue.block(store, claim(store), reason_code="refused", reason="x")
    store.generation(1, "g1")
    assert [c.outcome for c in cancel(store)] == ["cancelled"]
    assert store.one("SELECT state,failure_code FROM {m}generations") == ("abandoned", "cancelled")
    assert claim(store) is None and store.state(1) == "cancelled"


def test_asking_again_clears_the_last_reason(store):
    taken = started(store)
    queue.retry(store, taken, reason_code="stalled", reason="x")
    ask(store, "public.a")
    row = store.request(1)
    assert (row["state"], row["reason_code"], row["reason"]) == ("queued", None, None)


@pytest.mark.parametrize("caller", ["renew", "continue_claim"])
def test_reviving_an_expired_append_claim_never_runs_two_appends(store, caller):
    store.execute("UPDATE {s}tables SET capture_mode='append' WHERE relation_id IN (1,2)")
    ask(store, "public.a", "public.b")
    first = claim(store, request_id=store.request(1)["request_id"])
    store.expire_claim(1)
    assert claim(store, request_id=store.request(2)["request_id"]).table == "public.b"
    if caller == "renew":
        assert not queue.renew(store, first, limit=2)
    else:
        found = queue.continue_claim(store, first.request_id, first.token, run_id="x", limit=2)
        assert found is None
    assert store.state(1) == "retry_wait" and queue._slots(queue._view(store)) == (1, True)


def test_cancelling_a_waiting_request_takes_no_slot_if_its_end_is_refused(store):
    taken = started(store)
    queue.retry(store, taken, reason_code="stalled")
    store.execute("UPDATE {m}generations SET expires_at=NULL")
    assert [c.outcome for c in queue.cancel(store, end=lambda *a: False)] == ["cancelling"]
    ask(store, "public.b")
    assert claim(store, limit=1).table == "public.b"


def test_losing_the_first_initialize_to_another_run_is_retried(store, monkeypatch):
    """DuckDB reports the loser's commit as a duplicate key, not as a conflict."""
    store.execute("DELETE FROM {m}backfill_queue")
    execute, lost = store.execute, []

    def losing(statement, parameters=None):
        if statement.startswith("INSERT INTO {m}backfill_queue") and not lost:
            lost.append(statement)
            raise duckdb.TransactionException(
                'Failed to commit: PRIMARY KEY or UNIQUE constraint violation: duplicate key "1"'
            )
        return execute(statement, parameters)

    monkeypatch.setattr(store, "execute", losing)
    monkeypatch.setattr(retention_common, "_init_sleep", lambda seconds: None)
    queue.initialize(store)
    assert lost and store.one("SELECT count(*) FROM {m}backfill_queue") == (1,)


# A mirror no backfill has initialized ----------------------------------------------------------


def bare_mirror(store, shape, made):
    """A mirror with no backfill tables: none at all (`fresh`: Setup), or only what apply makes
    (`apply`: apply_state and its own narrow generations, before or after queue.initialize)."""
    for table in ("generations", "backfills", "apply_state", "backfill_requests"):
        store.execute(f"DROP TABLE {{m}}{table}")

    def apply_tables():
        for table in ("apply_state", "generations") if shape == "apply" else ():
            store.execute(Apply.MIRROR_TABLES[table])
            for column, dtype in Apply.ADDED_COLUMNS.get(table, ()):
                store.execute(f"ALTER TABLE {{m}}{table} ADD COLUMN IF NOT EXISTS {column} {dtype}")

    if made == "before":
        apply_tables()
    queue.initialize(store)
    if made == "after":
        apply_tables()


@pytest.fixture(params=[("fresh", "before"), ("apply", "before"), ("apply", "after")])
def bare(store, request):
    bare_mirror(store, *request.param)
    ask(store, "public.a")
    return store


def test_enqueue_and_live_on_a_bare_mirror(bare):
    assert outcomes(ask(bare, "public.a", "public.b")) == ["already_queued", "queued"]
    assert [found.table for found in queue.live(bare).values()] == ["public.a", "public.b"]


def test_cancel_on_a_bare_mirror(bare):
    claim(bare)
    ask(bare, "public.b")
    assert sorted(c.outcome for c in cancel(bare)) == ["cancelled", "cancelling"]


def test_claim_and_reconcile_on_a_bare_mirror(bare):
    assert claim(bare).table == "public.a"
    bare.expire_claim(1)
    assert claim(bare).token == 2


def test_the_owners_calls_on_a_bare_mirror(bare):
    taken = claim(bare)
    taken = queue.continue_claim(bare, taken.request_id, taken.token, run_id="x", limit=2)
    assert queue.renew(bare, taken, limit=2)
    assert queue.settle(bare, taken) == "running"
    assert queue.retry(bare, taken, reason_code="infra") == "retry_wait"
    bare.due(1)
    assert queue.block(bare, claim(bare), reason_code="refused", reason="x") == "blocked"


def test_a_generations_table_backfill_makes_later_has_the_queues_columns():
    added = {column for column, _ in Backfill.ADDED_COLUMNS["generations"]}
    assert {column for column, _ in queue_spec.GENERATION_ADDED} <= added


# No RETURNING --------------------------------------------------------------------------------
# On MotherDuck and DuckDB, when exactly one of two concurrent updates of a row uses RETURNING,
# both commit and the plain writer's update is lost. So no writer of a row a fence rests on may
# use it, not only the queue.

# Every table a guard, a lease or a compare-and-set rests on: the mirror's and the log store's.
FENCED_TABLES = (
    "backfill_requests",
    "backfill_queue",
    "backfill_batches",
    "generations",
    "backfills",
    "apply_state",
    "previews",
    "source",
    "tables",
    "retention",
    "pins",
    "consumers",
    "partitions",
    "leases",
)
# A name as SQL writes it: bare, or after the {m}/{s}/schema prefix.
FENCED = re.compile(
    r"\b(?:UPDATE|INSERT\s+(?:OR\s+\w+\s+)?INTO|DELETE\s+FROM|MERGE\s+INTO)\s+"
    r"(?:[^\s(]*?[.}])?\"?(" + "|".join(FENCED_TABLES) + r")\b",
    re.I,
)
RETURNS = re.compile(r"\bRETURNING\b", re.I)


def texts(source):
    """Every string in a module except docstrings: an f-string's parts and `+` pieces joined."""
    tree = ast.parse(source)
    used = set()

    def text_of(node):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.JoinedStr):
            return "".join(
                text_of(p) if isinstance(p, ast.Constant) else "{x}" for p in node.values
            )
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            left, right = text_of(node.left), text_of(node.right)
            if left is None and right is None:
                return None
            return ("{x}" if left is None else left) + ("{x}" if right is None else right)
        return None

    for node in ast.walk(tree):
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            used.add(id(node.value))
    for node in ast.walk(tree):  # parents first
        if id(node) in used:
            continue
        found = text_of(node)
        if found is not None:
            used.update(id(child) for child in ast.walk(node))
            yield found


def returning(sources):
    """(module, text) for each statement that may not use RETURNING: any in the queue's own
    modules, elsewhere a write of a fenced table."""
    return [
        (name, text)
        for name, source in sources.items()
        for text in texts(source)
        if RETURNS.search(text) and ("queue" in name or FENCED.search(text))
    ]


def test_no_writer_of_a_fenced_row_uses_returning():
    root = Path(queue.__file__).parents[2]
    sources = {p.relative_to(root).as_posix(): p.read_text() for p in root.rglob("*.py")}
    assert "core/backfill/queue.py" in sources
    assert returning(sources) == []


@pytest.mark.parametrize("table", FENCED_TABLES)
def test_canary_returning_is_caught_per_table(table):
    for line in (
        f'x = "UPDATE {{m}}{table} SET a=1 RETURNING a"',
        f'x = "delete from {table} where a=1 returning *"',
        f'x = "INSERT INTO _cdc.{table} VALUES (1) " + "Returning a"',
    ):
        assert returning({"x.py": line}), line


@pytest.mark.parametrize(
    "name,line",
    [
        ("x.py", 'x = f"MERGE INTO {m}generations USING s ON 1 " f"RETURNING {a}"'),
        ("core/backfill/queue.py", 'x = "UPDATE {t} SET a=1 RETURNING a"'),
    ],
)
def test_canary_returning_is_caught(name, line):
    assert returning({name: line})


# The queue's claim at a generation's start, and the worker's cancel ----------------------------


# A blocked request the owner has moved past -----------------------------------------------------


def test_no_free_slot_waits_once_then_blocks(store):
    ask(store, "public.a")
    for expected in ("retry_wait", "blocked"):
        taken = claim(store)
        queue.block(store, taken, reason_code=queue_spec.NO_FREE_SLOT, reason="full")
        assert store.state(1) == expected
        assert claim(store) is None  # the wait isn't over
        store.due(1)


def test_a_copy_that_found_no_slot_waits_once_then_blocks(store):
    ask(store, "public.a")
    for generation, expected in (("g1", "retry_wait"), ("g2", "blocked")):
        taken = claim(store)
        with store.transaction():
            store.generation(taken.relation_id, generation, lease=True)
            assert queue.link(store, taken, generation)
        store.end_generation(generation, "failed", queue_spec.NO_FREE_SLOT)
        assert queue.settle(store, taken) == expected
        row = store.request(1)
        assert row["reason_code"] == "no_free_slot"
        assert claim(store) is None and store.state(1) == expected  # counted once
        store.due(1)


def _blocked(store, relation_id=1, types=None):
    ask(store, TABLES[relation_id], types=types)
    queue.block(store, claim(store), reason_code="copy_too_long", reason="too long")


@pytest.mark.parametrize(
    "gone, expected",
    [
        ("mirror", ("complete", None)),
        ("mirror_native", ("cancelled", "superseded")),
        ("removed", ("cancelled", "table_removed")),
        ("retired", ("cancelled", "table_removed")),
        ("epoch", ("cancelled", "epoch_changed")),
    ],
)
def test_a_claim_closes_a_blocked_request_that_is_over(store, gone, expected):
    _blocked(store, types="text" if gone == "mirror_native" else None)
    if gone.startswith("mirror"):
        store.mirrored(1, "other", type_mapping=3 if gone == "mirror_native" else 2)
    elif gone == "epoch":
        store.execute("UPDATE {s}source SET epoch=2")
    else:
        store.execute("UPDATE {s}tables SET held_reason='removed' WHERE relation_id=1")
        if gone == "retired":  # the same name, added again as a new relation
            store.execute("INSERT INTO {s}tables VALUES (9,'public','a',NULL,NULL)")
    assert claim(store) is None
    row = store.request(1)
    assert (row["state"], row["reason_code"]) == expected
    if gone == "mirror_native":
        assert row["reason"] == queue.REPLACED_REASON


def test_a_held_table_keeps_its_block(store):
    _blocked(store)
    store.mirrored(1, "other")
    store.execute("UPDATE {s}tables SET held_reason='source_missing' WHERE relation_id=1")
    assert claim(store) is None and store.state(1) == "blocked"


@pytest.mark.parametrize("state", ["queued", "running", "retry_wait", "cancelling"])
@pytest.mark.parametrize("code", sorted(queue_spec.FAILURE_CODES))
def test_a_claim_settles_a_failed_generation_from_every_state(store, state, code):
    """A run can stop after its generation's end committed, leaving its request in any
    live state for the next claim."""
    started(store)
    store.end_generation("g1", "failed", code)
    store.execute("UPDATE {m}backfill_requests SET state=?", [state])
    store.expire_claim(1)
    claim(store)
    assert store.state(1) != state or state in ("running", "retry_wait")
    assert store.request(1)["failures"] == (0 if state == "cancelling" else 1)
