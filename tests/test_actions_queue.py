"""The table-action Flight with the durable queue (core.backfill.queue): "Resync" and "Start
first copy" store a request and start one backfill run; "Cancel queued rebuilds". The queue
is on once the source's backfill and apply Flights record releases.QUEUE; below that the
actions behave as test_action_flight shows."""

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

from cdc_flight.core.backfill import queue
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


@LOCAL
def test_resync_stores_one_request_and_starts_one_backfill_run(harness):
    needs_resync(harness, ITEMS_T, 1)
    trigger = Trigger()
    out, preview = resync(harness, trigger=trigger)
    assert out["status"] == "done" and out["detail"].startswith("queued: resync"), out
    assert trigger.calls == [(BACKFILL_FLIGHT, {})]
    assert out["triggered"]["flight"] == "backfill"
    assert requests(harness) == [(ITEMS_T, "queued", "resync", None, queue.SINGLE, preview)]
    assert previews(harness)[-1][2]  # spent


@LOCAL
def test_a_trigger_that_fails_leaves_the_request_stored(harness):
    needs_resync(harness, ITEMS_T, 1)
    out, _ = resync(harness, trigger=Trigger(RuntimeError("no")))
    assert out["status"] == "done" and "apply Flight starts it" in out["detail"], out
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
    assert stopping["status"] == "refused" and "ask again" in stopping["detail"]
    assert preview


@LOCAL
def test_start_snapshot_queues_a_first_copy(harness):
    not_started(harness)
    env = dict(action="start-snapshot", table="public.fourth")
    preview = dry(harness, **env)
    trigger = Trigger()
    out = go(harness, trigger=trigger, preview_id=preview, **env)
    assert out["status"] == "done", out
    assert trigger.calls == [(BACKFILL_FLIGHT, {})]
    assert requests(harness)[0][:3] == ("public.fourth", "queued", "first_copy")


@LOCAL
def test_cancel_drops_the_queued_requests_in_the_preview_and_no_later_ones(harness):
    held_rebuild(harness)
    needs_resync(harness, "public.other", 1)
    env = dict(action="cancel-rebuilds")
    would = go(harness, dry_run="1", **env)
    assert would["status"] == "would" and "cancels 1 queued rebuilds (1 queued)" in would["detail"]
    resync(harness, "public.other")  # asked after the preview: it refuses the stale click
    stale = go(harness, preview_id=would["preview_id"], **env)
    assert stale["status"] == "refused", stale
    preview = dry(harness, **env)
    out = go(harness, preview_id=preview, **env)
    assert out["status"] == "done" and out["detail"].startswith("cancelled 2;"), out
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
    assert out["status"] == "refused" and "no rebuild queue" in out["detail"], out
