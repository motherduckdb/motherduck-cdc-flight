"""Apply's wakeup of the backfill queue: after a run, start one worker when work is waiting and
none is running. A worker that was lost (a lost trigger, a hard kill) is replaced this way."""

from __future__ import annotations

import duckdb

from cdc_flight.core.backfill import intents, queue, queue_spec
from cdc_flight.core.backfill.queue import QueueRead
from cdc_flight.core.ops import ops_queue
from cdc_flight.core.runtime.chain import emit
from cdc_flight.core.runtime.config import quoted


def _drifted(con, database, source_id, requests) -> bool:
    """Whether cdc_ops' live rows differ from the queue's: every change of a request moves its
    updated_at, so these three say it. A row left live there after the queue's finished differs."""
    states = ", ".join(f"'{state}'" for state in sorted(queue_spec.LIVE))
    try:
        rows = con.execute(
            "SELECT request_id,state,updated_at FROM "
            f"{quoted(database)}.main.backfill_requests WHERE source_id = ? AND state IN ({states})",
            [source_id],
        ).fetchall()
    except (duckdb.CatalogException, duckdb.BinderException):  # no projection yet
        rows = []
    return set(rows) != {(r["request_id"], r["state"], r["updated_at"]) for r in requests}


def refresh_projection(con, config, database, read: QueueRead) -> None:
    """Apply's repair of the queue's rows in cdc_ops (`database`): written only when they differ
    from `read`, whoever changed the queue and whatever write was lost."""
    if _drifted(con, database, config.source_id, read.requests):
        ops_queue.project(con, config.database, config.source_id, config.mirror_database, database)


def project_now(con, store, config, ops_database, remaining=None) -> bool:
    """A writer of the queue shows its change in cdc_ops at once, for a source that uses the
    queue. Never raises; True once written (else apply's next run repairs it)."""
    try:
        if not queue.enabled(store):
            return False
        return (
            ops_queue.project(
                con,
                config.database,
                config.source_id,
                config.mirror_database,
                ops_database,
                remaining,
            )
            == "written"
        )
    except Exception as exc:
        emit(event="queue_projection_failed", error=type(exc).__name__)
        return False


def blocked(store) -> set:
    """The blocked requests as (request_id, updated_at): one that appears here during a run
    became blocked in it. Empty when it can't be read."""
    try:
        return set(
            store.execute(
                "SELECT request_id,updated_at FROM {m}backfill_requests WHERE state='blocked'"
            ).fetchall()
        )
    except Exception:  # no queue yet, or the read failed: the notifier's schedule finds it
        return set()


def _asked_since(store, relation_id, since) -> bool:
    """Whether the relation got a generation or a queue request at or after `since`: the
    approved copy was asked for, by whoever. False with no queue tables yet."""
    for table, column in (("generations", "created_at"), ("backfill_requests", "asked_at")):
        try:
            found = store.execute(
                f"SELECT count(*) FROM {{m}}{table} WHERE relation_id=? AND {column}>=?",
                [relation_id, since],
            ).fetchone()[0]
        except (duckdb.CatalogException, duckdb.BinderException):
            continue
        if found:
            return True
    return False


def _decide(store, intent, epoch, deleting, selected):
    """(state to settle, reason), (PENDING, None) to wait, or (None, None) to ask."""
    if deleting:
        return intents.OBSOLETE, "source deleted"
    if intent["expired"]:
        return intents.EXPIRED, "not queued in time"
    if intent["epoch"] != epoch:
        return intents.OBSOLETE, "source epoch changed"
    row = store.execute(
        "SELECT schema_name,table_name,held_reason,capture_mode,key_version FROM {s}tables "
        "WHERE relation_id=?",
        [intent["relation_id"]],
    ).fetchone()
    if (
        row is None
        or row[2] == "removed"
        or (row[0], row[1]) != (intent["schema_name"], intent["table_name"])
        or row[3] is not None
        or row[4] != intent["key_version"]
    ):
        return intents.OBSOLETE, "the registration changed"
    if _asked_since(store, intent["relation_id"], intent["created_at"]):
        return intents.SATISFIED, "asked for"
    if row[2] or (selected and f"{row[0]}.{row[1]}" not in selected):
        return intents.PENDING, None
    return None, None


def replay_intents(store, database, source_id, selected=()) -> None:
    """Turn each pending first-copy intent (backfill.intents) into its request, at most once,
    or end it. Does nothing until the source's Flights know intents. `selected`: CDC_TABLES."""
    if not intents.exists(store.execute, database, source_id):
        return
    found = intents.pending(store.execute)
    if not found or not intents.ready(store.execute):
        return
    cursor = store.execute("SELECT * FROM {s}source WHERE id=1")
    source = dict(zip([d[0] for d in cursor.description], cursor.fetchone()))
    deleting = source.get("lifecycle") is not None
    for intent in found:
        try:  # one intent that keeps failing mustn't hold back the newer ones
            _replay(store, intent, source["epoch"], deleting, selected)
        except Exception as exc:
            emit(
                event="first_copy_replay_failed",
                operation=intent["operation_id"],
                error=type(exc).__name__,
            )


def _replay(store, intent, epoch, deleting, selected) -> None:
    operation = intent["operation_id"]
    state, reason = _decide(store, intent, epoch, deleting, selected)
    table = f"{intent['schema_name']}.{intent['table_name']}"
    if state is None:
        queue.initialize(store)
        items = queue.enqueue(
            store,
            [queue.Ask(table)],
            batch_id=operation,
            action="add",
            actor=intent["actor"],
            priority=queue.SINGLE,
            keep_refused=False,
        )
        if not items:
            state, reason = intents.CANCELLED, "cancelled"
        elif items[0].outcome in ("refused", "cancelling"):
            return
        else:
            state, reason = intents.QUEUED, ""
    if state == intents.PENDING:
        return
    intents.settle(store.execute, operation, state, reason, "apply")
    if state == intents.EXPIRED:
        emit(event="first_copy_expired", table=table, operation=operation)


def after_apply(con, config, database, flight_id, run_flight) -> None:
    """Never raises: the queue is not apply's work. Does nothing until the source uses the
    queue (queue.enabled). `run_flight(con, flight_id, config)` starts a Flight."""
    try:
        store = queue.QueueStore(con, config.database, config.source_id, config.mirror_database)
        if not queue.enabled(store):
            return
    except Exception as exc:
        emit(event="queue_wake_failed", step="read", error=type(exc).__name__)
        return
    try:  # before the read, so this run's wake sees what it asks for
        replay_intents(store, config.database, config.source_id, config.tables)
    except Exception as exc:  # pending intents stay; the next apply tries again
        emit(event="queue_wake_failed", step="intents", error=type(exc).__name__)
    try:
        read = queue.read_for_wake(store)
    except Exception as exc:
        emit(event="queue_wake_failed", step="read", error=type(exc).__name__)
        return
    try:
        if read.over:
            queue.close_over(store)
            read = queue.read_for_wake(store)
    except Exception as exc:  # the wake and the projection still run; the next apply tries again
        emit(event="queue_wake_failed", step="close", error=type(exc).__name__)
    try:
        if read.due and flight_id and queue.record_wake(store, read):
            run = run_flight(con, flight_id, dict(queue_spec.WORKER_CONFIG))
            emit(event="triggered", target="backfill", run=run)
    except Exception as exc:
        emit(event="queue_wake_failed", step="start", error=type(exc).__name__)
    try:
        refresh_projection(con, config, database, read)
    except Exception as exc:
        emit(event="queue_wake_failed", step="projection", error=type(exc).__name__)
