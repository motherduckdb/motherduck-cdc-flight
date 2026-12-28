"""The table-action Flight with the durable queue (core.backfill.queue): "Resync" and "Start
first copy" store a request and start one backfill run; "Cancel queued rebuilds". The queue
is on once the source's backfill and apply Flights record releases.QUEUE; below that the
actions behave as test_action_flight shows. A test without @LOCAL also has a [motherduck]
variant, run by naming that one node with CDC_TEST_MD=1."""

import duckdb
import pytest
from flight_stub import BACKFILL_FLIGHT
from test_action_flight import (
    ITEMS_T,
    Trigger,
    dry,
    go,
    mirror_sql,
    needs_resync,
    not_started,
    previews,
    rel,
    start_generation,
)
from test_phase2 import Harness
from test_table_actions import LOCAL, caught_up_items

from cdc_flight.core.actions import action_flight
from cdc_flight.core.backfill import intents, queue
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.ops.releases import QUEUE
from cdc_flight.core.runtime.config import BackfillConfig


def queue_on(h):
    # A backfill run initialized the mirror (generations and claims) before recording its level.
    c = h.apply.config
    config = BackfillConfig(c.source_id, (), database=c.database, mirror_database=c.mirror_database)
    Backfill(h.apply.con, config, adapter=None).initialize()
    queue.initialize(h.apply)
    for command in ("backfill", "apply"):
        h.log.execute("DELETE FROM {s}releases WHERE command=?", [command])
        h.log.execute(
            "INSERT INTO {s}releases (command,keyless_guard,recorded_at) "
            "VALUES (?,?,current_timestamp)",
            [command, QUEUE],
        )


def requests(h):
    return mirror_sql(
        h,
        "SELECT schema_name||'.'||table_name,state,kind,types,priority,batch_id "
        "FROM {m}backfill_requests ORDER BY created_at,table_name",
    ).fetchall()


def resync(h, table=ITEMS_T, trigger=None, **env):
    env = dict(action="resync", table=table, expected_state="needs_resync", **env)
    preview = dry(h, **env)
    return go(h, trigger=trigger, preview_id=preview, **env), preview


def held_rebuild(h, table=ITEMS_T):
    """A queued rebuild of `table`, so it needs a resync."""
    needs_resync(h, table, 1)
    out, preview = resync(h, table)
    assert out["status"] == "done", out
    return preview


@pytest.fixture
def harness(stores, tmp_path):
    h = Harness(stores, tmp_path)
    caught_up_items(h)
    queue_on(h)
    return h


def test_resync_stores_one_request_and_starts_one_backfill_run(harness):
    needs_resync(harness, ITEMS_T, 1)
    trigger = Trigger()
    out, preview = resync(harness, trigger=trigger)
    assert out["status"] == "done" and out["detail"].startswith("queued: resync"), out
    assert trigger.calls == [(BACKFILL_FLIGHT, {"CDC_BACKFILL_WORKER": "1"})]
    assert out["triggered"]["flight"] == "backfill"
    assert requests(harness) == [(ITEMS_T, "queued", "resync", None, queue.SINGLE, preview)]
    assert previews(harness)[-1][2]  # spent


@LOCAL
def test_a_trigger_that_fails_leaves_the_request_stored(harness):
    needs_resync(harness, ITEMS_T, 1)
    out, _ = resync(harness, trigger=Trigger(RuntimeError("no")))
    assert out["status"] == "done" and "until an apply Flight run starts" in out["detail"], out
    assert "triggered" not in out
    assert [r[1] for r in requests(harness)] == ["queued"]


@LOCAL
def test_text_types_and_a_repeat_ask(harness):
    needs_resync(harness, ITEMS_T, 1)
    out, _ = resync(harness, types="text")
    assert out["status"] == "done", out
    again, _ = resync(harness)
    assert again["status"] == "done" and again["detail"].startswith("already queued"), again
    assert [(r[1], r[3]) for r in requests(harness)] == [("queued", "text")]


@LOCAL
def test_a_generation_no_run_holds_is_allowed_and_a_live_lease_is_not(harness):
    needs_resync(harness, ITEMS_T, 1)
    env = dict(action="resync", table=ITEMS_T, expected_state="needs_resync")
    start_generation(harness, ITEMS_T)  # a claim with no live lease
    preview = dry(harness, **env)
    mirror_sql(
        harness,
        "INSERT INTO {m}generations (generation_id,relation_id,state,expires_at) VALUES "
        "('g-active',?,'snapshotting',current_timestamp+INTERVAL 1 HOUR)",
        [rel(harness, ITEMS_T)],
    )
    held = go(harness, trigger=Trigger(), preview_id=preview, **env)
    assert held["status"] == "refused" and "already running" in held["detail"], held
    assert requests(harness) == []


@LOCAL
def test_a_running_request_refuses_and_a_cancelling_one_says_to_ask_again(harness):
    preview = held_rebuild(harness)
    env = dict(action="resync", table=ITEMS_T, expected_state="needs_resync")
    mirror_sql(harness, "UPDATE {m}backfill_requests SET state='running'")
    running = go(harness, dry_run="1", **env)
    assert running["status"] == "refused" and "already running" in running["detail"]
    mirror_sql(harness, "UPDATE {m}backfill_requests SET state='cancelling'")
    stopping = go(harness, dry_run="1", **env)
    assert stopping["status"] == "refused" and "run the action again" in stopping["detail"]
    assert preview


@LOCAL
def test_start_snapshot_queues_a_first_copy(harness):
    not_started(harness)
    env = dict(action="start-snapshot", table="public.fourth")
    preview = dry(harness, **env)
    trigger = Trigger()
    out = go(harness, trigger=trigger, preview_id=preview, **env)
    assert out["status"] == "done", out
    assert trigger.calls == [(BACKFILL_FLIGHT, {"CDC_BACKFILL_WORKER": "1"})]
    assert requests(harness)[0][:3] == ("public.fourth", "queued", "first_copy")


@LOCAL
def test_cancel_drops_every_queued_request_and_a_second_click_has_nothing(harness):
    held_rebuild(harness)
    held_rebuild(harness, "public.other")
    env = dict(action="cancel-rebuilds")
    would = go(harness, dry_run="1", **env)
    assert would["status"] == "would" and "cancels 2 table rebuilds (2 queued)" in would["detail"]
    out = go(harness, preview_id=would["preview_id"], **env)
    assert out["status"] == "done" and out["detail"] == "cancelled 2 table rebuilds", out
    assert sorted(r[1] for r in requests(harness)) == ["cancelled", "cancelled"]
    assert go(harness, dry_run="1", **env)["status"] == "already"


@LOCAL
def test_cancel_one_table_leaves_the_rest(harness):
    held_rebuild(harness)
    held_rebuild(harness, "public.other")
    env = dict(action="cancel-rebuilds", table=ITEMS_T)
    out = go(harness, preview_id=dry(harness, **env), **env)
    assert out["status"] == "done", out
    assert [(r[0], r[1]) for r in requests(harness)] == [
        (ITEMS_T, "cancelled"),
        ("public.other", "queued"),
    ]


@LOCAL
def test_cancel_is_refused_below_the_queue_level(stores, tmp_path):
    h = Harness(stores, tmp_path)
    out = go(h, dry_run="1", action="cancel-rebuilds")
    assert out["status"] == "refused" and "use the rebuild queue yet" in out["detail"], out


def generation(h, table, lease=False):
    """A real unheld (or leased) snapshotting generation with its claim."""
    start_generation(h, table)
    mirror_sql(
        h,
        "INSERT INTO {m}generations (generation_id,relation_id,state,epoch,token,chunks,rows,"
        "catchup_lsn,expires_at,created_at,updated_at) VALUES ('g-active',?,'snapshotting',"
        "1,1,1,10,0,current_timestamp+?*INTERVAL '1 second',current_timestamp,current_timestamp)",
        [rel(h, table), 900 if lease else -1],
    )


@LOCAL
def test_a_completed_request_does_not_refuse_the_cancel_click(harness):
    held_rebuild(harness)
    held_rebuild(harness, "public.other")  # the newest ask
    env = dict(action="cancel-rebuilds")
    preview = dry(harness, **env)
    mirror_sql(
        harness,
        "UPDATE {m}backfill_requests SET state='complete' WHERE table_name='other'",
    )
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "done" and out["detail"] == "cancelled 1 table rebuild", out


def test_a_rebuild_asked_for_after_the_preview_survives_the_cancel(harness):
    held_rebuild(harness)
    env = dict(action="cancel-rebuilds")
    preview = dry(harness, **env)
    needs_resync(harness, "public.other", 1)
    resync(harness, "public.other")
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "done", out
    assert [(r[0], r[1]) for r in requests(harness)] == [
        (ITEMS_T, "cancelled"),
        ("public.other", "queued"),
    ]


@pytest.mark.parametrize("lease,state", [(False, "cancelled"), (True, "cancelling")])
def test_cancel_ends_an_unheld_generation_and_waits_for_a_held_one(harness, lease, state):
    held_rebuild(harness)
    generation(harness, ITEMS_T, lease)
    env = dict(action="cancel-rebuilds")
    out = go(harness, preview_id=dry(harness, **env), **env)
    assert out["status"] == "done", out
    assert [r[1] for r in requests(harness)] == [state]
    assert out["detail"] == (
        "1 table rebuild is being cancelled; a running one stops within a chunk"
        if lease
        else "cancelled 1 table rebuild"
    )
    ended = mirror_sql(
        harness, "SELECT state,failure_code FROM {m}generations WHERE generation_id='g-active'"
    ).fetchall()
    assert ended == ([("abandoned", "cancelled")] if not lease else [("snapshotting", None)])


def conflict(*args, **kwargs):
    raise duckdb.TransactionException("TransactionContext Error: Conflict on tuple update!")


@LOCAL
def test_a_queue_that_stays_busy_leaves_the_preview_unspent(harness, monkeypatch):
    needs_resync(harness, ITEMS_T, 1)
    env = dict(action="resync", table=ITEMS_T, expected_state="needs_resync")
    preview = dry(harness, **env)
    monkeypatch.setattr(action_flight, "initializing", lambda step, **kw: conflict())
    out = go(harness, trigger=Trigger(), preview_id=preview, **env)
    assert out["status"] == "busy" and not previews(harness)[-1][2], out


def test_a_refused_ask_rolls_the_preview_spend_back(harness, monkeypatch):
    needs_resync(harness, ITEMS_T, 1)
    env = dict(action="resync", table=ITEMS_T, expected_state="needs_resync")
    preview = dry(harness, **env)
    refused = queue.Enqueued(ITEMS_T, 1, None, "refused", "the source table is held (x)")
    monkeypatch.setattr(queue, "enqueue_in", lambda *a, **k: [refused])
    trigger = Trigger()
    out = go(harness, trigger=trigger, preview_id=preview, **env)
    assert out["status"] == "refused" and "held (x)" in out["detail"], out
    assert not previews(harness)[-1][2] and trigger.calls == []


@LOCAL
def test_a_cancel_that_stays_busy_changes_nothing(harness, monkeypatch):
    held_rebuild(harness)
    env = dict(action="cancel-rebuilds")
    preview = dry(harness, **env)
    monkeypatch.setattr(queue, "cancel", conflict)
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "busy", out
    assert [r[1] for r in requests(harness)] == ["queued"]


@LOCAL
def test_cancel_on_a_mirror_no_backfill_has_initialized(stores, tmp_path):
    """Apply made its narrower generations table; no backfill has run."""
    h = Harness(stores, tmp_path)
    caught_up_items(h)
    queue.initialize(h.apply)
    for command in ("backfill", "apply"):
        h.log.execute("DELETE FROM {s}releases WHERE command=?", [command])
        h.log.execute(
            "INSERT INTO {s}releases (command,keyless_guard,recorded_at) "
            "VALUES (?,?,current_timestamp)",
            [command, QUEUE],
        )
    held_rebuild(h)
    env = dict(action="cancel-rebuilds")
    out = go(h, preview_id=dry(h, **env), **env)
    assert out["status"] == "done", out


def test_resync_all_stores_every_eligible_table_as_one_batch(harness):
    needs_resync(harness, ITEMS_T, 1)
    needs_resync(harness, "public.other", 2)
    env = dict(action="resync-all")
    would = go(harness, dry_run="1", **env)
    assert would["status"] == "would" and would["table"] is None, would
    assert "queue a resync of 2 tables" in would["detail"], would
    assert "public.other, public.items" in would["detail"], would  # longest held first
    assert requests(harness) == []
    trigger = Trigger()
    out = go(harness, trigger=trigger, preview_id=would["preview_id"], **env)
    assert out["status"] == "done" and out["detail"] == "rebuild queue: queued 2 tables", out
    assert trigger.calls == [(BACKFILL_FLIGHT, {"CDC_BACKFILL_WORKER": "1"})]
    rows = requests(harness)
    assert sorted(r[0] for r in rows) == [ITEMS_T, "public.other"]
    assert {r[4:] for r in rows} == {(queue.BATCH, would["preview_id"])}
    audit = mirror_sql(harness, "SELECT count(*) FROM {m}runs WHERE status='resync-all'")
    assert audit.fetchone()[0] == 2


@LOCAL
def test_resync_all_counts_the_queued_and_asks_again_for_the_blocked(harness):
    held_rebuild(harness)
    held_rebuild(harness, "public.other")
    mirror_sql(
        harness,
        "UPDATE {m}backfill_requests SET state='blocked' WHERE table_name='other'",
    )
    env = dict(action="resync-all")
    out = go(harness, preview_id=dry(harness, **env), **env)
    assert out["status"] == "done", out
    assert out["detail"] == "rebuild queue: queued 1 table again, 1 table already queued", out
    assert [r[1] for r in requests(harness)] == ["queued", "queued"]


@LOCAL
def test_resync_all_passes_over_running_cancelling_and_held_tables(harness):
    held_rebuild(harness)
    for state in ("running", "cancelling"):
        mirror_sql(harness, f"UPDATE {{m}}backfill_requests SET state='{state}'")
        out = go(harness, action="resync-all", dry_run="1")
        assert out["status"] == "already" and out["detail"] == action_flight.ALL_QUEUED, out
    needs_resync(harness, "public.other", 2)
    harness.log.execute(
        "UPDATE {s}tables SET held_reason='dropped' WHERE relation_id=?",
        [rel(harness, "public.other")],
    )
    out = go(harness, action="resync-all", dry_run="1")
    assert out["status"] == "already" and out["detail"] == action_flight.ALL_QUEUED, out


@LOCAL
def test_resync_all_leaves_insert_only_tables_out(harness):
    needs_resync(harness, "public.other", 2)
    mirror_sql(
        harness,
        "UPDATE {m}apply_state SET capture_mode='append' WHERE relation_id=?",
        [rel(harness, "public.other")],
    )
    out = go(harness, action="resync-all", dry_run="1")
    assert out["status"] == "already" and out["detail"] == "no table needs a resync", out


@LOCAL
def test_resync_all_with_a_failed_trigger_keeps_the_batch(harness):
    needs_resync(harness, ITEMS_T, 1)
    env = dict(action="resync-all")
    out = go(harness, trigger=Trigger(RuntimeError("no")), preview_id=dry(harness, **env), **env)
    assert out["status"] == "done" and "until an apply Flight run starts" in out["detail"], out
    assert [r[1] for r in requests(harness)] == ["queued"]


@LOCAL
@pytest.mark.parametrize("state", ["running", "cancelling"])
def test_a_request_from_an_earlier_epoch_is_asked_for_again(harness, state):
    held_rebuild(harness)
    mirror_sql(harness, f"UPDATE {{m}}backfill_requests SET state='{state}', epoch=epoch-1")
    env = dict(action="resync", table=ITEMS_T, expected_state="needs_resync")
    assert go(harness, dry_run="1", **env)["status"] == "would"
    out = go(harness, action="resync-all", dry_run="1")
    assert out["status"] == "would" and ITEMS_T in out["detail"], out


def answered(monkeypatch, outcomes):
    """`enqueue_in` answering each ask with `outcomes` in turn (a refusal or a race)."""

    def enqueue_in(store, asks, **kwargs):
        return [
            queue.Enqueued(a.table, rel, "r", outcome, "it is held")
            for rel, (a, outcome) in enumerate(zip(asks, outcomes, strict=True), 90)
        ]

    monkeypatch.setattr(queue, "enqueue_in", enqueue_in)


@LOCAL
def test_resync_all_that_queues_no_table_leaves_the_preview_unspent(harness, monkeypatch):
    needs_resync(harness, ITEMS_T, 1)
    env = dict(action="resync-all")
    preview = dry(harness, **env)
    answered(monkeypatch, ["refused"])
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "refused", out
    assert out["detail"] == f"no table was queued: {ITEMS_T}: it is held", out
    assert not previews(harness)[-1][2]


@LOCAL
def test_resync_all_names_the_tables_it_could_not_queue(harness, monkeypatch):
    needs_resync(harness, ITEMS_T, 1)
    needs_resync(harness, "public.other", 2)
    env = dict(action="resync-all")
    preview = dry(harness, **env)
    answered(monkeypatch, ["queued", "cancelling"])
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "done", out
    assert out["detail"] == (
        f"rebuild queue: queued 1 table, not queued: {ITEMS_T}: {action_flight.CANCELLING}"
    ), out
    audit = mirror_sql(harness, "SELECT relation_id FROM {m}runs WHERE status='resync-all'")
    assert audit.fetchall() == [(90,)]


def approve(h, operation, table=ITEMS_T):
    """An approved first copy that was never queued."""
    intents.ensure(h.log.execute)
    intents.record(h.log.execute, operation, rel(h, table), "owner")


@LOCAL
def test_cancel_covers_an_approved_copy_that_was_not_queued(harness):
    approve(harness, "op-1")
    env = dict(action="cancel-rebuilds", table=ITEMS_T)
    preview = dry(harness, **env)
    out = go(harness, preview_id=preview, **env)
    assert (out["status"], out["detail"]) == ("done", action_flight.CANCEL_DONE_ONE), out
    database, source_id = harness.log.config.database, harness.log.config.source_id
    assert intents.state(harness.log.execute, database, source_id, "op-1") == "cancelled"
    assert requests(harness) == []


@LOCAL
def test_cancel_of_an_unqueued_copy_leaves_a_rebuild_asked_for_after_the_dry_run(harness):
    """Apply queues the listed copy between the dry run and the real run, and another table
    is asked for."""
    approve(harness, "op-1")
    env = dict(action="cancel-rebuilds")
    preview = dry(harness, **env)
    queue.enqueue(
        harness.apply,
        [queue.Ask(ITEMS_T)],
        batch_id="op-1",
        action="add",
        actor="owner",
        keep_refused=False,
    )
    other = sorted(
        f"{r[0]}.{r[1]}"
        for r in harness.log.execute("SELECT schema_name,table_name FROM {s}tables").fetchall()
        if f"{r[0]}.{r[1]}" != ITEMS_T
    )[0]
    queue.enqueue(harness.apply, [queue.Ask(other)], batch_id="later", action="add", actor="o")
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "done", out
    assert {r[0]: r[1] for r in requests(harness)} == {ITEMS_T: "cancelled", other: "queued"}


def intent_state(h, operation):
    c = h.log.config
    return intents.state(h.log.execute, c.database, c.source_id, operation)


def queue_intent(h, operation, state=intents.QUEUED):
    queue.enqueue(
        h.apply,
        [queue.Ask(ITEMS_T)],
        batch_id=operation,
        action="add",
        actor="owner",
        keep_refused=False,
    )
    if state != intents.PENDING:
        intents.settle(h.log.execute, operation, state, "", "apply")


def complete(h):
    mirror_sql(h, "UPDATE {m}backfill_requests SET state='complete'")


@LOCAL
@pytest.mark.parametrize("state", [intents.QUEUED, intents.PENDING])
def test_cancel_leaves_a_copy_that_finished_after_the_dry_run(harness, state):
    approve(harness, "op-1")
    queue_intent(harness, "op-1", state)
    env = dict(action="cancel-rebuilds", table=ITEMS_T)
    preview = dry(harness, **env)
    complete(harness)
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "already", out
    assert out["detail"] == "none of the table rebuilds the dry run listed is still queued"
    assert intent_state(harness, "op-1") == state
    assert [r[1] for r in requests(harness)] == ["complete"]


@LOCAL
def test_cancel_takes_a_queued_copy_asked_for_again_after_the_dry_run(harness):
    approve(harness, "op-1")
    queue_intent(harness, "op-1")
    env = dict(action="cancel-rebuilds", table=ITEMS_T)
    preview = dry(harness, **env)
    mirror_sql(harness, "UPDATE {m}backfill_requests SET asked_at=asked_at+INTERVAL 1 HOUR")
    out = go(harness, preview_id=preview, **env)
    assert (out["status"], out["detail"]) == ("done", action_flight.CANCEL_DONE_ONE), out
    assert intent_state(harness, "op-1") == "cancelled"
