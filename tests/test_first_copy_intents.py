"""First-copy intents (core.backfill.intents): the gate, the record, what ends one, replay,
and the queue's keep_refused and cancel by operation."""

import pytest
from test_backfill_queue import ask, outcomes, store  # noqa: F401 (fixture)

from cdc_flight.core.backfill import intents, queue, wake
from cdc_flight.core.log import retention_common
from cdc_flight.core.ops import releases
from cdc_flight.core.ops.releases import FIRST_COPY_INTENT, STAMP
from cdc_flight.deploy import manifest


@pytest.fixture
def registry(store):  # noqa: F811
    """The queue harness's registry, with what intents read and write of it."""
    store.execute("ALTER TABLE {s}tables ADD COLUMN key_version INTEGER DEFAULT 1")
    store.execute("DROP TABLE {s}releases")
    store.execute(
        "CREATE TABLE {s}releases (command VARCHAR, keyless_guard INTEGER, not_deployed_by VARCHAR)"
    )
    return store


def levels(registry, **given):
    registry.execute("DELETE FROM {s}releases")
    for command, level in given.items():
        registry.execute(
            "INSERT INTO {s}releases VALUES (?,?,?)",
            [command.replace("_", "-"), *((None, "owner") if level == "absent" else (level, None))],
        )


def states(registry):
    return registry.execute(
        "SELECT operation_id,state,state_reason,settled_by FROM {s}first_copy_intents "
        "ORDER BY operation_id"
    ).fetchall()


def test_this_release_records_the_level():
    assert set(STAMP.values()) == {FIRST_COPY_INTENT}


def test_the_gate_needs_all_three_and_only_table_action_may_be_absent(registry):
    on = FIRST_COPY_INTENT
    assert not intents.ready(registry.execute)
    levels(registry, apply=on, table_action=on, table_membership=on)
    assert intents.ready(registry.execute)
    levels(registry, apply=on, table_action="absent", table_membership=on)
    assert intents.ready(registry.execute)
    for behind in ("apply", "table_action", "table_membership"):
        levels(registry, **{**dict(apply=on, table_action=on, table_membership=on), behind: 10})
        assert not intents.ready(registry.execute), behind
    levels(registry, apply="absent", table_action=on, table_membership=on)
    assert not intents.ready(registry.execute)


def test_record_pending_expiry_and_compare_and_set(registry):
    assert not intents.exists(registry.execute, "log", "src")
    intents.ensure(registry.execute)
    intents.ensure(registry.execute)
    assert intents.exists(registry.execute, "log", "src")
    intents.record(registry.execute, "op-1", 1, "owner")
    intents.record(registry.execute, "op-2", 2, "owner")
    registry.execute(
        "UPDATE {s}first_copy_intents SET created_at=current_timestamp-INTERVAL 8 DAY "
        "WHERE operation_id='op-1'"
    )
    found = intents.pending(registry.execute)
    assert [(i["operation_id"], i["expired"]) for i in found] == [("op-1", True), ("op-2", False)]
    assert (found[1]["schema_name"], found[1]["epoch"], found[1]["key_version"]) == ("public", 1, 1)

    assert intents.settle(registry.execute, "op-2", intents.CANCELLED, "cancelled", "action")
    assert not intents.settle(registry.execute, "op-2", intents.QUEUED, "", "apply")
    intents.obsolete(registry.execute, 2, "removed", "membership")  # not pending: untouched
    intents.obsolete(registry.execute, 1, "removed", "membership")
    assert states(registry) == [
        ("op-1", "obsolete", "removed", "membership"),
        ("op-2", "cancelled", "cancelled", "action"),
    ]


def enqueue(registry, table, **kwargs):
    return queue.enqueue(
        registry, [queue.Ask(table)], batch_id="op", action="add", actor="owner", **kwargs
    )


def test_a_refused_ask_keeps_no_batch_when_asked_not_to(registry):
    registry.execute("UPDATE {s}tables SET held_reason='truncated' WHERE relation_id=1")
    assert outcomes(enqueue(registry, "public.a", keep_refused=False)) == ["refused"]
    registry.execute("UPDATE {s}tables SET held_reason=NULL WHERE relation_id=1")
    assert outcomes(enqueue(registry, "public.a", keep_refused=False)) == ["queued"]
    assert outcomes(enqueue(registry, "public.a", keep_refused=False)) == ["queued"]
    assert registry.one("SELECT count(*) FROM {m}backfill_requests") == (1,)


def test_a_refused_ask_is_stored_by_default(registry):
    registry.execute("UPDATE {s}tables SET held_reason='truncated' WHERE relation_id=1")
    assert outcomes(enqueue(registry, "public.a")) == ["refused"]
    registry.execute("UPDATE {s}tables SET held_reason=NULL WHERE relation_id=1")
    assert outcomes(enqueue(registry, "public.a")) == ["refused"]


ON = dict.fromkeys(("apply", "table_action", "table_membership"), FIRST_COPY_INTENT)


@pytest.fixture
def approved(registry):
    """One pending intent for public.a, the gate met."""
    levels(registry, **ON)
    intents.ensure(registry.execute)
    intents.record(registry.execute, "op", 1, "owner")
    return registry


def replay(registry, selected=()):
    wake.replay_intents(registry, "log", "src", selected)
    requests = registry.execute("SELECT batch_id FROM {m}backfill_requests").fetchall()
    return states(registry)[0][1], [r[0] for r in requests]


def test_replay_asks_once(approved):
    assert replay(approved) == ("queued", ["op"])
    assert replay(approved) == ("queued", ["op"])


def test_replay_after_the_ask_was_stored_but_not_settled(approved):
    assert outcomes(enqueue(approved, "public.a", keep_refused=False)) == ["queued"]
    assert replay(approved) == ("satisfied", ["op"])


@pytest.mark.parametrize(
    "change, state",
    [
        ("UPDATE {s}source SET epoch=2", "obsolete"),
        ("UPDATE {s}tables SET held_reason='removed' WHERE relation_id=1", "obsolete"),
        ("UPDATE {s}tables SET capture_mode='append' WHERE relation_id=1", "obsolete"),
        ("UPDATE {s}tables SET key_version=2 WHERE relation_id=1", "obsolete"),
        ("UPDATE {s}tables SET table_name='renamed' WHERE relation_id=1", "obsolete"),
        ("UPDATE {s}tables SET held_reason='truncated' WHERE relation_id=1", "pending"),
        (
            "UPDATE {s}first_copy_intents SET created_at=current_timestamp-INTERVAL 8 DAY",
            "expired",
        ),
    ],
)
def test_replay_never_asks_when_the_approval_no_longer_holds(approved, change, state):
    approved.execute(change)
    assert replay(approved) == (state, [])


def test_replay_waits_for_the_selection_and_the_gate(approved):
    assert replay(approved, ("public.b",)) == ("pending", [])
    levels(approved, **{**ON, "table_action": 10})
    assert replay(approved) == ("pending", [])
    levels(approved, **ON)
    assert replay(approved, ("public.a",)) == ("queued", ["op"])


def test_a_generation_or_a_consumed_id_ends_it(approved):
    approved.generation(1, "g1", state="failed")
    assert replay(approved) == ("satisfied", [])
    intents.record(approved.execute, "op2", 2, "owner")
    approved.execute(
        "INSERT INTO {m}backfill_batches VALUES ('op2','cancelled','[]',current_timestamp,'o')"
    )
    replay(approved)
    assert states(approved)[1][1] == "cancelled"


def test_a_source_without_the_table_is_untouched(registry):
    levels(registry, **ON)
    wake.replay_intents(registry, "log", "src")
    assert not intents.exists(registry.execute, "log", "src")


def cancel(registry, operations, **kwargs):
    return queue.cancel(registry, end=lambda *a: True, operations=operations, **kwargs)


def test_cancel_consumes_an_id_nothing_has_asked_for(approved):
    assert cancel(approved, ["op"], by_time=False) == []
    assert replay(approved) == ("cancelled", [])


def test_cancel_takes_what_the_id_asked_for_whenever_it_was(approved):
    """The dry run listed the intent; apply queued it and someone asked for another table."""
    assert replay(approved) == ("queued", ["op"])
    ask(approved, "public.b", batch="later")
    done = cancel(approved, ["op"], by_time=False)
    assert [(c.table, c.outcome) for c in done] == [("public.a", "cancelled")]
    assert approved.state(2) == "queued"
    assert [i["operation_id"] for i in intents.cancellable(approved.execute, "log", "src")] == [
        "op"
    ]


def test_cancel_takes_a_request_the_id_joined(approved):
    ask(approved, "public.a", batch="earlier")
    assert outcomes(enqueue(approved, "public.a", keep_refused=False)) == ["already_queued"]
    done = cancel(approved, ["op"], by_time=False)
    assert [c.table for c in done] == ["public.a"]


def test_one_failing_intent_does_not_hold_back_the_next(approved, monkeypatch):
    intents.record(approved.execute, "op2", 2, "owner")
    enqueue_as_is = queue.enqueue

    def failing(queue_store, asks, *, batch_id, **kwargs):
        if batch_id == "op":
            raise RuntimeError("boom")
        return enqueue_as_is(queue_store, asks, batch_id=batch_id, **kwargs)

    monkeypatch.setattr(queue, "enqueue", failing)
    wake.replay_intents(approved, "log", "src")
    assert [row[1] for row in states(approved)] == ["pending", "queued"]


def test_a_rollback_to_0_7_0_closes_the_gate_and_keeps_the_intents(approved):
    """A 0.7.0 deploy records 0.7.0's level (its manifest's, whichever tool deploys it) over this
    one: nothing is replayed, the intent stays, and upgrading again replays it."""
    older = manifest.load("0.7.0")["levels"]
    assert set(older.values()) == {FIRST_COPY_INTENT - 1}
    approved.execute("DROP TABLE {s}releases")
    approved.execute(retention_common.TABLES["releases"])
    for command, level in STAMP.items():
        releases.record_deployed(approved.execute, command, "f", level)
    assert intents.ready(approved.execute)

    for command, level in older.items():
        releases.record_deployed(approved.execute, command, "f", level)
    assert not intents.ready(approved.execute)
    replay(approved)
    assert [row[1] for row in states(approved)] == ["pending"]

    for command, level in STAMP.items():
        releases.record_deployed(approved.execute, command, "f", level)
    replay(approved)
    assert [row[1] for row in states(approved)] == ["queued"]
