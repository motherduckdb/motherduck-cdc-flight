"""One backfill run of one table, apart from the Flight around it: no re-trigger, handoff,
report or exit code."""

import json
import os
import time
from dataclasses import asdict

from cdc_flight.core.runtime import explain
from cdc_flight.core.runtime.config import table_name
from cdc_flight.core.runtime.flightlog import Run


class BackfillState:
    """What a backfill step knows so far. The step fills it as it goes, so the caller still
    sees it when the step raises."""

    def __init__(self):
        self.backfill = None  # the engine; closed by the step
        self.managed = None  # the source's managed tables (only when asked for, for a lane)
        self.run = None  # the Flight Explainer's lines
        self.result = None
        self.totals = {}  # {generation: chunks estimate}
        self.ingest_lsn = 0
        self.abandoned = False
        self.silent = False  # the queue found nothing to do: no backfill_runs row
        self.table = ""  # the queue's claimed table
        self.chained = False  # the queue handed this run's claim to the next


def backfill_step(state, con, config, *, adapter, table, start, abandon, requested_types,
                  queued, run_id, started, query):  # fmt: skip
    """One run of one table, or its abandon: no re-trigger, handoff, report or exit code.
    `con` has the log database attached. `start` begins a generation when there is none,
    `requested_types` are a new generation's types (None: the default), `queued` reads the
    managed tables for a lane; `query` runs a statement on the source session. The source
    sessions are closed when this returns or raises."""
    from cdc_flight.core.backfill import table_set

    try:
        backfill = open_backfill(
            state, con, config, adapter=adapter, requested_types=requested_types, started=started
        )
        if queued:
            state.managed = {name for name, _ in table_set.registered(backfill)}
        if abandon:
            generation = backfill.abandon(table)
            print(json.dumps(dict(status="abandoned", table=table, generation=generation)))
            state.abandoned = True
            return
        run_table(state, backfill, config, table, start=start, run_id=run_id, query=query)
    finally:
        # run_table released the generation lease; close the snapshot source before the
        # next run can start.
        if state.backfill is not None:
            state.backfill.close()


def open_backfill(state, con, config, *, adapter, requested_types, started):
    """This run's Backfill, initialized and its release recorded. The caller closes it."""
    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.core.ops.releases import record_release

    backfill = state.backfill = Backfill(con, config, adapter=adapter)
    backfill.requested_types = requested_types
    if requested_types not in (None, "native", "text"):
        raise SystemExit("CDC_BACKFILL_TYPES must be native or text")
    backfill.initialize(deadline=started + config.runtime_seconds)
    record_release(backfill.execute, "backfill", os.environ)  # D5: Flight only
    return backfill


def run_table(state, backfill, config, table, *, start, run_id, query, claim=None):
    """One table's run and its report on stdout; `claim`: the queue's (core.backfill.worker)."""
    deadline = time.monotonic() + config.runtime_seconds
    run = state.run = Run()  # see src/cdc_flight/deploy/charts/backfill.mmd
    gen = backfill.active(backfill.registered(table, append_ok=True)[0])
    total = None
    if gen is None and start or gen and explain.resume_point(gen) == "scan":
        total = explain.estimate_chunks(backfill.pg, table, config.chunk_rows, query)
    schema, name = table_name(table)
    queued = {} if claim is None else {"claim": claim}
    result = state.result = explain.backfill(
        run,
        gen,
        total,
        f"{config.mirror_database}.{schema}.{name}",
        lambda fault: backfill.run_table(
            table, run_id=run_id, deadline=deadline, start=start, fault=fault, **queued
        ),
        start=start,
    )
    if total is not None and result.generation:
        state.totals[result.generation] = total
    # `fold`: catch-up batches by path ("sql", "fallback:<reason>").
    print(json.dumps(dict(asdict(result), fold=backfill.fold_stats)))
    if result.status == "busy":
        print(
            json.dumps(
                dict(
                    status="busy",
                    table=table,
                    detail="another run or an unexpired lease holds this generation; "
                    "its chain continues, or rerun with CDC_BACKFILL_START=0 after "
                    "the lease expires"
                    if result.generation
                    # No generation: the retention guard or the mirror stayed busy at
                    # start (the result's detail says which).
                    else (result.detail or "the retention guard stayed busy; nothing started")
                    + ", so rerun with CDC_BACKFILL_START=1",
                )
            )
        )
    # The ingest checkpoint, so waiting on a draining ingest isn't a stall.
    state.ingest_lsn = backfill.source_position()[1]
    return result


STOPPED_CHAIN = {
    "stalled": "neither the generation nor ingest moved; check ingest",
    "waiting": "ingest moved but the generation did not; check apply leases "
    "and this table's key checks",
    "trigger_failed": "the re-trigger failed",
}


def classify_stop(result, table, outcome=None, counts=None):
    """(exit code, line to print) for a run that must end nonzero, else (None, None): a
    failed or refused table (2, `outcome` None: before any re-trigger), or a chain that gave
    up (3)."""
    if result.status in ("failed", "refused"):
        return 2, None
    if outcome not in STOPPED_CHAIN:
        return None, None
    return 3, dict(
        status="retrigger_failed" if outcome == "trigger_failed" else "stalled",
        bound=outcome,
        detail=STOPPED_CHAIN[outcome],
        table=table,
        generation=result.generation,
        last_status=result.status,
        **counts,
    )
