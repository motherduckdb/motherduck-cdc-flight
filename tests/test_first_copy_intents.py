"""First-copy intents (core.backfill.intents): the gate, the record, what ends one, and the
queue's keep_refused. No release records intents yet: releases.STAMP is below the gate."""

import pytest
from test_backfill_queue import outcomes, store  # noqa: F401 (fixture)

from cdc_flight.core.backfill import intents, queue
from cdc_flight.core.ops.releases import FIRST_COPY_INTENT, STAMP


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


def test_no_release_records_intents_yet():
    assert max(STAMP.values()) < FIRST_COPY_INTENT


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
