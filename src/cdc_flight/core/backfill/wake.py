"""Apply's wakeup of the backfill queue: after a run, start one worker when work is waiting and
none is running. A worker that was lost (a lost trigger, a hard kill) is replaced this way."""

from __future__ import annotations

from cdc_flight.core.backfill import queue, queue_spec
from cdc_flight.core.backfill.queue import QueueRead
from cdc_flight.core.runtime.chain import emit


def refresh_projection(con, database, source_id, mirror_database, read: QueueRead) -> None:
    """The queue's rows in cdc_ops (`database`). Nothing writes them yet: the projection decides
    here, from `read` and its own rows, whether anything needs writing."""


def after_apply(con, config, database, flight_id, run_flight) -> None:
    """Never raises: the queue is not apply's work. Does nothing until the source uses the
    queue (queue.enabled). `run_flight(con, flight_id, config)` starts a Flight."""
    try:
        store = queue.QueueStore(con, config.database, config.source_id, config.mirror_database)
        if not queue.enabled(store):
            return
        read = queue.read_for_wake(store)
    except Exception as exc:
        emit(event="queue_wake_failed", step="read", error=type(exc).__name__)
        return
    try:
        if read.due and flight_id and queue.record_wake(store, read):
            run = run_flight(con, flight_id, dict(queue_spec.WORKER_CONFIG))
            emit(event="triggered", target="backfill", run=run)
    except Exception as exc:
        emit(event="queue_wake_failed", step="start", error=type(exc).__name__)
    try:
        refresh_projection(con, database, config.source_id, config.mirror_database, read)
    except Exception as exc:
        emit(event="queue_wake_failed", step="projection", error=type(exc).__name__)
