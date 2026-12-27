"""One backfill run on the queue (releases.QUEUE): which request it takes, what its result does
to that request, and when it starts another worker. `cli.backfill_main` calls `work` in place of
its one-table path once the source's backfill and apply run a release with the queue.

The entry modes: a chain's hand-off (CDC_BACKFILL_REQUEST and _CLAIM), a table named by hand or
by an older release, an abandon, and no input at all (take the next request)."""

from __future__ import annotations

import dataclasses
import hashlib
import json

import duckdb

from cdc_flight.core import errors
from cdc_flight.core.apply.apply import ApplyError, FenceLost
from cdc_flight.core.backfill import concurrency, queue, queue_spec
from cdc_flight.core.backfill.step import open_backfill, run_table
from cdc_flight.core.log.ingest_common import FenceLost as IngestFenceLost
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.log.retention_common import SourceDeleted
from cdc_flight.core.runtime import explain
from cdc_flight.core.runtime.chain import CARRIED, CONTINUE, ConfigError, after_backfill, emit
from cdc_flight.core.runtime.config import LeaseBusy

# Carried config that names this run's own work: a new worker takes none of it.
_PER_TABLE = frozenset({"CDC_BACKFILL_TYPES", "CDC_BACKFILL_QUEUE"})
# Stops for the whole source: the request stays as it is and its claim expires.
_LEAVE = (FenceLost, IngestFenceLost, SystemExit, ConfigError, SourceMismatch, SourceDeleted)
# Another run, or the network: a later run may well succeed, and it isn't this table's fault.
_TRANSIENT = (
    LeaseBusy,
    duckdb.TransactionException,
    duckdb.IOException,
    duckdb.ConnectionException,
)


@dataclasses.dataclass(frozen=True)
class Entry:
    """What this run was asked for. `table` "" and no request: take the next one."""

    table: str
    start: bool
    abandon: bool
    request_id: str = ""
    token: int = 0
    types: str | None = None


def asked_types(types):
    """CDC_BACKFILL_TYPES as a request stores it: "native" asks for nothing in particular."""
    return "text" if types == "text" else None


def entry(table, chain, abandon, types, environ):
    request_id = environ.get("CDC_BACKFILL_REQUEST", "")
    token = environ.get("CDC_BACKFILL_CLAIM", "")
    if request_id or token:
        if not (request_id.isalnum() and token.isdigit()):
            raise ConfigError("CDC_BACKFILL_REQUEST and CDC_BACKFILL_CLAIM are malformed")
    return Entry(table, chain.start, abandon, request_id, int(token or 0), types)


class Worker:
    def __init__(self, state, backfill, chain, run_id, trigger, transient=()):
        """`trigger(overrides)` starts a run of this Flight; `transient`: the source driver's
        connection errors."""
        self.state, self.backfill, self.chain = state, backfill, chain
        self.run_id, self.trigger = run_id, trigger
        self.transient = _TRANSIENT + tuple(transient)
        self.limit = concurrency.limit()
        self.end = queue.ender(backfill, run_id)

    # Entry ------------------------------------------------------------------------------

    def import_queue(self, types):
        """An older release's lane (CDC_BACKFILL_QUEUE): store its names as requests, before
        any copy, instead of handing off. A duplicated run makes the same batch."""
        names = queue.unasked(self.backfill, self.chain.queue)
        if not names:
            return
        digest = hashlib.sha256(",".join(sorted(self.chain.queue)).encode()).hexdigest()[:32]
        stored = queue.enqueue(
            self.backfill,
            [queue.Ask(name, asked_types(types)) for name in names],
            batch_id=f"import-{digest}",
            action="import",
            actor=self.run_id,
        )
        emit(event="queue_imported", count=len(stored))

    def claim(self, request_id=None):
        return queue.claim(
            self.backfill,
            run_id=self.run_id,
            limit=self.limit,
            compatible=self.backfill.compatible,
            end=self.end,
            request_id=request_id,
        )

    def take(self, asked):
        """This run's claim, or None with nothing for it to run."""
        if asked.request_id:
            claim = queue.continue_claim(
                self.backfill,
                asked.request_id,
                asked.token,
                run_id=self.run_id,
                limit=self.limit,
            )
            if claim is None:
                self.finish_cancel(asked.request_id, asked.token)
            return claim
        if not asked.table:
            return self.claim()
        return self.take_table(asked)

    def take_table(self, asked):
        """A table named by hand (start), or by a 0.5.x chain's next run (resume only)."""
        table = asked.table
        relation_id = self.backfill.registered(table, append_ok=True)[0]
        found = queue.request_of(self.backfill, relation_id)
        request_id = found and found[0]
        if asked.start:
            stored = queue.enqueue(
                self.backfill,
                [queue.Ask(table, asked_types(asked.types))],
                batch_id=f"run-{self.run_id}",
                action="backfill",
                actor=self.run_id,
                priority=queue.SINGLE,
            )[0]
            self.refused(table, stored)
            request_id = stored.request_id
        elif request_id is None:
            if self.backfill.active(relation_id) is None:
                print(json.dumps(dict(status="idle", table=table)))
                return None
            stored = queue.enqueue(
                self.backfill,
                [queue.Ask(table, asked_types(asked.types))],
                batch_id=f"run-{self.run_id}",
                action="resume",
                actor=self.run_id,
            )[0]
            if stored.outcome == "refused":
                # The claim would have failed it for the same reason.
                active = self.backfill.active(relation_id)
                self.end(active["generation_id"], "failed", queue_spec.SOURCE_HELD, stored.detail)
            self.refused(table, stored)
            request_id = stored.request_id
        claim = self.claim(request_id)
        if claim is None:
            state = queue.request_of(self.backfill, relation_id)
            line = dict(status=state[1] if state else "idle", table=table, request=request_id)
            print(json.dumps(line))
        return claim

    def refused(self, table, stored):
        """A table the queue won't take: the one-table path's refusal and exit code."""
        if stored.outcome == "refused":
            print(json.dumps(dict(status="refused", table=table, detail=stored.detail)))
            raise SystemExit(2)

    def abandon(self, table):
        """An operator's abandon: cancel the request, or without one abandon the generation."""
        relation_id = self.backfill.registered(table, append_ok=True)[0]
        if queue.request_of(self.backfill, relation_id):
            done = queue.cancel(self.backfill, [table], end=self.end)
            status = done[0].outcome if done else "cancelled"
            print(json.dumps(dict(status=status, table=table)))
            self.state.abandoned = status == "cancelled"  # "cancelling": a run still holds it
        else:
            generation = self.backfill.abandon(table)
            print(json.dumps(dict(status="abandoned", table=table, generation=generation)))
            self.state.abandoned = True

    # The run ----------------------------------------------------------------------------

    def run(self, claim, config, query):
        """Run the claimed table and record what happened. Returns (exit code, a line)."""
        self.backfill.requested_types = claim.types
        try:
            result = run_table(
                self.state,
                self.backfill,
                config,
                claim.table,
                start=claim.generation_id is None,
                run_id=self.run_id,
                query=query,
                claim=claim,
            )
        except _LEAVE:
            raise
        except BaseException as exc:
            self.failed(claim, exc)
            raise
        outcome = self.settle(claim, result)
        if not self.state.chained:
            self.finish_cancel(claim.request_id, claim.token)  # asked after the last check
        return outcome

    def reach_source(self, claim):
        """Connect before starting another worker: one that can't would otherwise hand the
        next request to a new run first, and every queued table would get a failing run,
        around apply's wake back-off."""
        try:
            self.backfill.pg
        except _LEAVE:
            raise
        except BaseException as exc:
            self.failed(claim, exc)
            raise

    def failed(self, claim, exc):
        """The request after a run that raised. Never hides the exception."""
        try:
            refusal = isinstance(exc, (ApplyError, errors.PreflightError))
            if refusal and self.backfill.active(claim.relation_id) is None:
                code = queue_spec.failure_code(str(exc), "refused")
                queue.block(self.backfill, claim, reason_code=code, reason=str(exc))
                return
            # A refusal over an active generation counts too, so it can't retry forever.
            transient = isinstance(exc, self.transient)
            queue.retry(
                self.backfill,
                claim,
                reason_code=type(exc).__name__,
                unexplained=not transient,
            )
            self.finish_cancel(claim.request_id, claim.token)
        except Exception as nested:  # the claim expires instead
            emit(event="queue_update_failed", error=type(nested).__name__)

    def settle(self, claim, result):
        own = result.generation and (
            result.generation == claim.generation_id
            or queue.recorded(self.backfill, result.generation) == claim.request_id
        )
        if result.generation and not own:
            gen = self.backfill.generation(result.generation)
            # A generation this run resumed without creating it (another run's, found at the
            # start): the request takes it only if it gives what was asked.
            meets = queue.types_met(claim.types, gen.get("type_mapping")) and (
                self.backfill.compatible(gen)
            )
            if not meets:
                queue.retry(self.backfill, claim, reason_code="incompatible")
                return 0, None
            queue.attach(self.backfill, claim, result.generation)
        status = result.status
        if status == "refused" and self.backfill.active(claim.relation_id) is None:
            self.ran(result, "stopped")
            detail = result.detail or ""
            code = queue_spec.failure_code(detail, "refused")
            queue.block(self.backfill, claim, reason_code=code, reason=detail)
            return 2, None
        if status in ("published", "failed", "cancelled", "abandoned", "idle"):
            self.ran(result, "stopped")
            queue.settle(self.backfill, claim)
            return (2 if status == "failed" else 0), None
        if status in CONTINUE:
            return self.hand_on(claim, result)
        self.ran(result, "stopped")
        queue.retry(self.backfill, claim, reason_code=status, reason=result.detail or "")
        return (2 if status == "refused" else 0), None

    def ran(self, result, outcome, launched=None):
        """The run record's ending (explain.backfill_outcome), as the one-table path writes it."""
        explain.backfill_outcome(self.state.run, result, outcome, launched or {})

    def hand_on(self, claim, result):
        """The chain's next run takes the claim over (REQUEST and CLAIM), within
        chain.after_backfill's bounds. A stopped chain leaves the request to a later worker."""
        if not queue.renew(self.backfill, claim, limit=self.limit):
            self.ran(result, "stopped")  # cancelled, or no slot for an expired claim
            return 0, None
        launched = {}

        def trigger(target, overrides):
            overrides.pop("CDC_BACKFILL_TABLE", None)
            overrides.pop("CDC_BACKFILL_START", None)
            overrides.pop("CDC_BACKFILL_QUEUE", None)  # imported above
            overrides["CDC_BACKFILL_REQUEST"] = claim.request_id
            overrides["CDC_BACKFILL_CLAIM"] = str(claim.token)
            return self.trigger(overrides)

        chain = dataclasses.replace(self.chain, table=claim.table, queue=())
        traced = explain.traced_trigger(self.state.run, "retrigger", "backfill", trigger, launched)
        outcome, _ = after_backfill(result, chain, traced, ingest_lsn=self.state.ingest_lsn)
        self.ran(result, outcome, launched)
        if outcome == "triggered":
            self.state.chained = True
        else:
            queue.retry(self.backfill, claim, reason_code=outcome)
        return 0, None

    # Cancel and ramp-up -----------------------------------------------------------------

    def finish_cancel(self, request_id, token):
        """A cancel waiting on the claim this run holds (or was handed): end it now."""
        claim = queue.cancelling(self.backfill, request_id, token)
        if claim is None:
            return
        if claim.generation_id:
            try:
                lease = self.backfill.acquire_generation(claim.generation_id, self.run_id)
                self.backfill.cancel_generation(claim.generation_id, lease)
            except (LeaseBusy, FenceLost):
                return  # its holder stops itself
        queue.settle(self.backfill, claim)

    def start_another(self):
        """One more worker when a slot is free and a request could take it. Best effort:
        apply wakes the queue when this is lost."""
        if not (self.chain.enabled and self.chain.self_flight_id):
            return
        try:
            if not queue.wanted(self.backfill, self.limit):
                return
            overrides = {
                k: v for k, v in self.chain.carried.items() if k in CARRIED and k not in _PER_TABLE
            }
            overrides.update(queue_spec.WORKER_CONFIG)
            run = self.trigger(overrides)
        except Exception as exc:
            emit(event="trigger_failed", target="backfill", error=type(exc).__name__)
            return
        emit(event="triggered", target="backfill", run=run)


def work(
    state,
    con,
    config,
    *,
    adapter,
    asked,
    chain,
    run_id,
    started,
    query,
    trigger,
    transient=(),
    claimed=lambda: None,
):
    """One run on the queue: (exit code, a line to print). The source sessions are closed when
    this returns or raises."""
    try:
        backfill = open_backfill(
            state, con, config, adapter=adapter, requested_types=asked.types, started=started
        )
        queue.initialize(backfill, deadline=started + config.runtime_seconds)
        worker = Worker(state, backfill, chain, run_id, trigger, transient)
        if chain.queue:
            worker.import_queue(asked.types)
        if asked.abandon:
            worker.abandon(asked.table)
            return 0, None
        claim = worker.take(asked)
        if claim is None:
            if asked.request_id:  # its chain ends here: others may be waiting
                worker.start_another()
            state.silent = True
            return 0, None
        state.table = claim.table
        claimed()
        worker.reach_source(claim)
        worker.start_another()
        try:
            code, line = worker.run(claim, config, query)
        except _LEAVE:
            raise
        except Exception:
            # This table's failure, recorded on its request: the others still get a run.
            if not state.chained:
                worker.start_another()
            raise
        if not state.chained:
            worker.start_another()
        return code, line
    finally:
        if state.backfill is not None:
            state.backfill.close()
