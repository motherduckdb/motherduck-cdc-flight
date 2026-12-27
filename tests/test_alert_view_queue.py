# ruff: noqa: F811 (the imported `db` fixture is each helper's and test's parameter)
"""The alerts view's backfill queue rules (cdc_ops.backfill_requests)."""

import pytest
from test_alert_view import _clock, ago, db, ingest  # noqa: F401 (fixtures)

from cdc_flight import alert_rules
from cdc_flight.core.backfill import queue_spec


@pytest.fixture(autouse=True)
def known(db):  # noqa: F811
    ingest(db, ok=ago(seconds=0))  # the view knows a source from its status rows


def request(db, state, table="public.t", request_id=None, kind="resync", **extra):
    when = extra.pop("asked_at", ago(hours=5))
    db.add(
        "backfill_requests",
        source_id="s",
        request_id=request_id or table,
        table_name=table,
        kind=kind,
        state=state,
        asked_at=when,
        queued_at=when,
        updated_at=extra.pop("updated_at", ago(minutes=1)),
        **extra,
    )


def needs_resync(db, table="public.t"):
    db.add("apply_status", source_id="s", relation_id=hash(table) % 100000, as_of=1,
           table_name=table, state="needs_resync", held_since=ago(hours=2), epoch=1)  # fmt: skip


def failed_generation(db, table="public.t", state="failed"):
    db.add("backfill_status", source_id="s", generation_id="g", table_name=table, state=state,
           created_at=ago(hours=1), updated_at=ago(minutes=5))  # fmt: skip
    db.add("backfill_runs", source_id="s", run_id="r", table_name=table, generation_id="g",
           status="failed", written_at=ago(minutes=5))  # fmt: skip


def test_the_reasons_are_the_codes_that_block():
    blocking = queue_spec.FAILURE_CODES - queue_spec.OBSOLETE
    blocking -= {queue_spec.SUPERSEDED, queue_spec.CANCELLED}
    assert set(alert_rules.QUEUE_REASONS) == blocking | {"refused", queue_spec.NO_KEY}


def test_a_blocked_rebuild_alerts_from_its_code_never_its_free_text(db):
    request(db, "blocked", reason_code="needs_full_image", reason="secret text from an error")
    a = db.one("backfill_blocked")
    assert a["message"].startswith(
        "The rebuild of public.t is blocked: an update needs the full old row"
    )
    assert a["action"] == (
        'set REPLICA IDENTITY FULL on the source table; then use the table\'s "Resync" action'
    )
    assert "secret" not in str(a)


@pytest.mark.parametrize(
    "code, kind, action",
    [
        ("schema_changed", "resync", 'use the table\'s "Resync" action'),
        ("schema_changed", "first_copy", 'ask the agent to run "Start first copy"'),
        (
            "a code from a later release",
            "resync",
            "open the backfill Flight's run log; then use the table's \"Resync\" action",
        ),
    ],
)
def test_a_blocked_rebuilds_next_step(db, code, kind, action):
    request(db, "blocked", reason_code=code, kind=kind)
    assert db.one("backfill_blocked")["action"] == action


@pytest.mark.parametrize("state", ["queued", "running", "retry_wait", "cancelling"])
def test_a_table_waiting_its_turn_is_not_held(db, state):
    needs_resync(db)
    assert "table_held" in db.rules()
    request(db, state, progressed_at=ago(minutes=1))
    assert "table_held" not in db.rules()
    # cancelled: nobody is going to rebuild it, so it shows again
    db.con.execute("UPDATE backfill_requests SET state = 'cancelled'")
    assert "table_held" in db.rules()


def test_blocked_stands_in_for_the_table_alerts_only_while_it_shows(db):
    needs_resync(db)
    failed_generation(db)
    assert {"table_held", "backfill_failed"} <= set(db.rules())
    request(db, "blocked", reason_code="data_error")
    assert db.rules() == ["backfill_blocked"]
    db.add("alert_settings", source_id="s", rule="backfill_blocked", enabled=False)
    assert db.rules() == ["backfill_failed", "table_held"]


def test_a_failed_first_copy_says_start_first_copy(db):
    failed_generation(db)  # no replica: never published, never applied
    assert db.one("backfill_failed")["action"] == (
        'open the backfill Flight\'s run log; then ask the agent to run "Start first copy"'
    )
    db.add("apply_status", source_id="s", relation_id=1, as_of=1, table_name="public.t",
           state="live")  # fmt: skip
    assert '"Resync" action starts it again' in db.one("backfill_failed")["action"]
    request(db, "queued")
    assert db.one("backfill_failed")["action"].startswith("it is queued to run again")


@pytest.mark.parametrize("state", ["running", "retry_wait", "cancelling"])
def test_not_progressing(db, state):
    request(db, state, progressed_at=ago(minutes=170))
    assert "backfill_not_progressing" not in db.rules()
    db.con.execute("UPDATE backfill_requests SET progressed_at = ?", [ago(minutes=190)])
    a = db.one("backfill_not_progressing")
    assert "made no progress for 3 h 10 min" in a["message"]


def test_a_table_waiting_to_retry_is_not_also_stalled(db):
    db.add("backfill_status", source_id="s", generation_id="g", table_name="public.t",
           state="catching_up", created_at=ago(days=1), updated_at=ago(hours=4))  # fmt: skip
    assert "backfill_stalled" in db.rules()
    request(db, "retry_wait", progressed_at=ago(hours=4))
    assert "backfill_stalled" not in db.rules()
    assert "backfill_not_progressing" in db.rules()


def test_the_queue_is_stuck_only_for_work_that_was_eligible_for_the_threshold(db):
    # asked long ago, backing off: not due yet, then due for a minute
    request(db, "retry_wait", not_before=ago(minutes=-20), progressed_at=ago(hours=2))
    assert "backfill_queue_stuck" not in db.rules()
    db.con.execute("UPDATE backfill_requests SET not_before = ?", [ago(minutes=1)])
    assert "backfill_queue_stuck" not in db.rules()
    db.con.execute("UPDATE backfill_requests SET not_before = ?", [ago(minutes=70)])
    a = db.one("backfill_queue_stuck")
    assert (
        a["message"] == "1 rebuild(s) due for a try have waited for 1 h 10 min and none has moved"
    )
    # a long run holds the others up: not stuck, whenever it last renewed its claim
    request(db, "running", "public.u", progressed_at=ago(minutes=70))
    assert "backfill_queue_stuck" not in db.rules()
    db.con.execute("DELETE FROM backfill_requests WHERE request_id = 'public.u'")
    # another table of the source moved
    request(db, "retry_wait", "public.u", not_before=ago(minutes=-20), progressed_at=ago(minutes=5))
    assert "backfill_queue_stuck" not in db.rules()
    db.con.execute("DELETE FROM backfill_requests WHERE request_id = 'public.u'")
    request(db, "complete", "public.u", updated_at=ago(minutes=5))
    assert "backfill_queue_stuck" not in db.rules()


def test_closed_requests_raise_nothing(db):
    request(db, "complete", progressed_at=ago(days=2))
    request(db, "cancelled", "public.u")
    assert db.rules() == []


@pytest.mark.parametrize("state, reason_code", [("queued", None), ("blocked", "out_of_memory")])
def test_a_hold_by_the_source_keeps_its_alert_and_next_step(db, state, reason_code):
    db.con.execute(
        "UPDATE ingest_status SET holds = ?",
        [
            '[{"table": "public.t", "reason": "no_select", "detail": "", "held_since": "2000-01-01T00:00:00Z"}]'
        ],
    )
    request(db, state, reason_code=reason_code)
    assert "table_held" in db.rules()


@pytest.mark.parametrize("state", ["running", "cancelling"])
def test_a_failed_backfill_is_queued_to_run_again_only_while_it_waits(db, state):
    failed_generation(db)
    request(db, state, progressed_at=ago(minutes=1))
    assert not db.one("backfill_failed")["action"].startswith("it is queued")


def test_a_cancelling_rebuild_is_already_stopping(db):
    request(db, "cancelling", progressed_at=ago(hours=4))
    assert db.one("backfill_not_progressing")["action"] == "open the backfill Flight's run log"


@pytest.mark.parametrize(
    "runs, alerts",
    [
        ([], 1),  # no apply run row says anything
        ([(True, "done")], 1),
        ([(False, "done")], 0),
        ([(True, "done"), (None, "done")], 0),  # rolled back: the earlier release records nothing
        ([(True, "done"), (None, "failed")], 1),  # a run that never opened the store
        ([(None, "done"), (True, "done")], 1),  # upgraded again
    ],
)
def test_a_source_that_doesnt_use_the_queue_has_its_rows_ignored(db, runs, alerts):
    for i, (on_queue, status) in enumerate(runs):
        db.add("apply_runs", source_id="s", run_id=f"a{i}", status=status,
               written_at=ago(minutes=len(runs) - i), rebuild_queue=on_queue)  # fmt: skip
    request(db, "blocked", reason_code="other")
    assert [a["rule"] for a in db.alerts()].count("backfill_blocked") == alerts


def test_a_keyless_table_names_the_missing_key_and_the_wait(db):
    request(db, "blocked", reason_code="no_key")
    a = db.one("backfill_blocked")
    assert a["message"] == (
        "The rebuild of public.t is blocked: the table has no primary key or replica identity index"
    )
    assert a["action"] == (
        "add one on the source table, and wait for the next ingest run to see it; "
        'then use the table\'s "Resync" action'
    )


@pytest.mark.parametrize("unreachable", [False, True])
def test_a_stuck_queue_points_at_a_source_ingest_cant_reach(db, unreachable):
    request(db, "queued", asked_at=ago(hours=5))
    if unreachable:
        db.con.execute(
            "UPDATE ingest_status SET last_failure_error = 'OperationalError' WHERE source_id = 's'"
        )
        db.add(
            "ingest_runs", source_id="s", run_id="down", status="failed", written_at=ago(seconds=0)
        )
    a = db.one("backfill_queue_stuck")
    assert a["message"].startswith("1 rebuild(s) due for a try have waited for ")
    assert ("couldn't connect to the source" in a["action"]) is unreachable
