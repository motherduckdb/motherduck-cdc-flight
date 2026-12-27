"""The Setup Flight's write side: `start`. Its dry run is the plan the owner approves; its real run
deploys the source's Flights, runs preflight, turns the ingest Flight's schedule on and starts the
backfills, in that order, rolling forward on a failure (R3-T2).

Pure core, like read_actions: every MotherDuck change (the deploy, a Flight run) is a `Deploy`
step the entry passes in.

The approval (the setup interface, sections 2 and 3):
- The dry run plans the latest draft's deploy file (check's revision), binds the plan digest to
  the draft, the DBA script and the owner (plan_text.wrapper_digest), and returns that digest as
  the confirmation, with the public plan lines.
- The real run recomputes everything from the preview's draft and refuses on any difference, a
  newer draft, or a stale or spent preview.
- Two applies (the setup interface's conditions on start): the first with the ingest Flight's schedule held off; after
  preflight is ready, a second plan of the same draft must be exactly one update, the ingest
  Flight's schedule from none to the file's cron, or start stops before applying it.
"""

from __future__ import annotations

import functools
import logging

from cdc_flight.core.actions.action_types import Refused
from cdc_flight.core.ops.releases import QUEUE, STAMP
from cdc_flight.core.runtime.chain import queue_fits
from cdc_flight.core.setup import plan_text
from cdc_flight.core.setup.read_actions import Outcome, _answer, _draft, lanes_of

log = logging.getLogger(__name__)

# R3-T2 (approved owner text). The full result carries it filled in; the public body carries the
# code and progress, from which the Dive builds the same text.
STOPPED = "Setup stopped at {step}: {reason}."
# Left out when nothing was done (the user's ruling, 2026-12-12).
ALREADY_DONE = " Already done: {done}."
# After a failure between the two applies, the held revision is the latest saved one (the user's
# approved wording, 2026-12-12).
HELD_NOTE = (
    " The deploy file saved as revision {n} is setup's held step, with the ingest Flight off; "
    'running the "Setup" Flight\'s start action again applies your file.'
)
WAL = " The slot holds WAL on your server until the ingest Flight reads it, so don't leave it long."
# Before preflight registered the source, the slot may not exist (the user's approved wording,
# 2026-12-15): only a registered source proves preflight created it.
SLOT_POSSIBLE = "possibly the slot md_cdc_{source}"
# A read replica's (T11, the user's approved wording, 2026-12-15).
SLOT_POSSIBLE_REPLICA = "possibly the slot md_cdc_{source} on the read replica"
WAL_POSSIBLE = (
    " If the slot exists, it holds WAL on your server until the ingest Flight reads it, so don't "
    "leave it long."
)
# A read replica's (T18, the user's approved wording, 2026-12-15).
WAL_POSSIBLE_REPLICA = (
    " If the slot exists, it holds WAL on the read replica until the ingest Flight reads it, so "
    "don't leave it long."
)
FIX_AND_REPLAN = (
    " Fix the cause, then I'll show you the plan again to approve; what's already done shows as "
    "unchanged."
)
# T9 (the user's approved wording, 2026-12-15): a read replica's slot still waited for the
# primary when start's time for preflight ran out.
WAITING_FOR_PRIMARY = "the slot on the read replica waits for the primary to log a standby snapshot"
# The slot still waited, but this run's own time, not the primary, cut the wait short (the slot
# wait was under the default 90 s). The user's approved wording, 2026-12-15.
WAITING_SHORT = "this run had too little time left to wait for the slot on the read replica"
WAITING_SHORT_NEXT = " Run start again."
WAITING_NEXT = (
    " Check that the heartbeat job runs on the primary, or have the DBA run SELECT "
    "pg_log_standby_snapshot(); there once no transaction is open, then run start again."
)
STOP_DELETE = ' To stop instead, use the "Delete source" action.'
STOP_DISCARD = " To stop instead, discard the setup."


# The run's time (the Flight's max_runtime): what preflight's wait leaves for the second apply and
# the triggers, and the least wait worth starting.
RESERVE_S = 120
MIN_PREFLIGHT_WAIT_S = 60
# A read replica's slot waits for the primary's standby snapshot (CDC_SLOT_WAIT_SECONDS). The
# preflight run's slot wait is start's wait for that run less this margin (deploy/setup_flight.py's
# run_preflight), which covers the rest of the run: the Flight's cold start and the checks before
# the slot, then the test decode, the bootstrap marker and the registration after it. So start's
# wait is at least the slot's plus the margin, and start doesn't stop reading a preflight that can
# still register. 60 s until a drill measures it.
SLOT_WAIT_MARGIN_S = 60
# A second preflight, only after waiting_for_primary, when the time left still fits the default
# slot wait (90 s) plus the margin: a read replica's snapshot build restarts with each try, so one
# long try comes first.
RETRY_SLOT_WAIT_S = 90


def _left(ctx):
    """Seconds left in this run (None: no limit, as in tests without one)."""
    return None if ctx.deploy.time_left is None else ctx.deploy.time_left()


def _plan(ctx, source_id, draft, *, disable_ingest):
    """The deploy plan of this draft's file: a dict with digest, steps, refused, deploy_file,
    ingest_cron, slot and tables (deploy/setup_flight.py's `plan` step)."""
    return ctx.deploy.plan(source_id, draft, disable_ingest=disable_ingest)


def _approval(ctx, inputs, draft, planned):
    wrapper = plan_text.wrapper_digest(
        planned["digest"], draft["draft_sha256"], draft["script_sha256"], ctx.user
    )
    return dict(draft_sha256=draft["draft_sha256"], wrapper=wrapper), wrapper


def _lines(draft, planned, check_items):
    rls = [f"{s}.{t}" for s, t in (_answer(draft, "rls_opt_in") or [])]
    return plan_text.plan_lines(
        steps=planned["steps"],
        slot=planned["slot"],
        ingest_cron=planned["ingest_cron"],
        backfills=[(t, None, False) for t in planned["tables"]],
        rls_opt_in=rls,
        check=check_items,
        deploy_file=_held_file_line(planned.get("deploy_file")),
        replica=_answer(draft, "mode") == "replica",
    )


# The plan's deploy-file line says the approval covers both applies: setup's held step, then the
# owner's file (the user's approved wording, 2026-12-12).
HELD_PLAN = (
    "; this approval covers two applies: setup's held step (the ingest Flight off) first, then "
    "your deploy file once preflight passes, each saved as a revision"
)


def _held_file_line(status):
    # The status's own final period gives way to the held clause.
    return None if not status else status.rstrip().removesuffix(".") + HELD_PLAN


# start's dry run refuses a table set its lanes can't carry, before anything is deployed
# (owner-facing; the user's approved wording, 2026-12-13).
TOO_MANY_TABLES = (
    'The "Setup" Flight\'s start action can backfill about {fits} of these tables, and this source '
    "has {count}. Choose fewer tables (run draft again), or set the source up by hand with "
    "docs/setup-manual.md."
)


def _lanes_fit(tables):
    """Refuse when a lane's queue wouldn't fit in CDC_BACKFILL_QUEUE (chain.queue_fits)."""
    tables = list(tables)

    def ok(n):
        return all(queue_fits(lane[1:]) for lane in lanes_of(tables[:n]))

    if ok(len(tables)):
        return
    # How many of these tables (in plan order) would fit, for the text: a binary search.
    low, high = 0, len(tables)
    while low < high:
        mid = (low + high + 1) // 2
        low, high = (mid, high) if ok(mid) else (low, mid - 1)
    raise Refused(TOO_MANY_TABLES.format(fits=low, count=len(tables)))


def start(ctx, inputs, *, decide, body=None):
    """`body`: the source's public cdc_ops.setup row (its check items for the plan lines)."""
    body = body or {}
    if body.get("stop") == "done":
        raise Refused(f"{inputs.source_id} is set up already")
    draft = _draft(ctx, inputs.source_id)
    if inputs.draft_sha256 and inputs.draft_sha256 != draft["draft_sha256"]:
        raise Refused("that draft isn't the current one; run start's dry run again")
    if not draft.get("toml"):
        raise Refused("run check first: the deploy file comes from a passing check")
    planned = _plan(ctx, inputs.source_id, draft, disable_ingest=True)
    if STAMP["backfill"] < QUEUE:  # a release with the queue has no lanes to fit
        _lanes_fit(planned["tables"])
    if planned["refused"]:
        full = dict(status="refused", action="start", detail="; ".join(planned["refused"]))
        return Outcome(full)
    decided, wrapper = _approval(ctx, inputs, draft, planned)
    if inputs.dry_run:
        decide(decided)
        full = dict(
            status="would", action="start", code="plan_ready", confirm=wrapper,
            plan_lines=_lines(draft, planned, body.get("check") or []),
            plan_digest=planned["digest"], draft_sha256=draft["draft_sha256"],
        )  # fmt: skip
        update = dict(stop="c_approval", state="waiting", code="plan_ready", next_actor="owner")
        return Outcome(full, update)
    if inputs.confirm != wrapper:
        raise Refused("the plan changed since its preview; run start's dry run again")
    decide(decided)  # spends the preview, or refuses (a newer draft changes `decided`)
    return _roll(ctx, inputs, draft, planned, wrapper)


def _done_text(progress, source_id, registered, replica=False):
    done = []
    if progress["flights"]:
        done.append("the Flights")
    if progress["slot"]:
        possible = SLOT_POSSIBLE_REPLICA if replica else SLOT_POSSIBLE
        done.append("the slot" if registered else possible.format(source=source_id))
    if progress["ingest_on"]:
        done.append("the ingest Flight on")
    if progress["backfills"]:
        done.append("backfills of " + ", ".join(progress["backfills"]))
    return ", ".join(done)


def _held_revision(applied):
    """The held revision's number from the first apply's summary ("written:revision N"), or None."""
    status = str((applied or {}).get("deploy_file") or "")
    if status.startswith("written:revision "):
        return status.rsplit(" ", 1)[1]
    return None


def _stopped(
    source_id, step, code, reason, progress, registered, extra, held=None, then=None, replica=False
):
    """`then`, when given, follows the reason and replaces FIX_AND_REPLAN."""
    text = STOPPED.format(step=step, reason=reason) + (then or "")
    done = _done_text(progress, source_id, registered, replica)
    if done:
        text += ALREADY_DONE.format(done=done)
    if held and not progress["ingest_on"]:
        text += HELD_NOTE.format(n=held)
    if progress["slot"] and not progress["ingest_on"]:
        text += WAL if registered else (WAL_POSSIBLE_REPLICA if replica else WAL_POSSIBLE)
    text += ("" if then else FIX_AND_REPLAN) + (STOP_DELETE if registered else STOP_DISCARD)
    full = dict(status="failed", action="start", code=code, detail=text, **extra)
    update = dict(
        stop="failed", state="failed", code=code, next_actor="owner",
        registered=registered, progress=progress,
    )  # fmt: skip
    return Outcome(full, update)


def _roll(ctx, inputs, draft, planned, wrapper):
    """The real run, after the approval: roll forward step by step, each wait bounded by the
    run's time left."""
    source = inputs.source_id
    stopped = functools.partial(_stopped, replica=_answer(draft, "mode") == "replica")
    progress = dict(flights=[], slot=False, ingest_on=False, backfills=[])
    extra = dict(plan_digest=planned["digest"], draft_sha256=draft["draft_sha256"])
    ctx.deploy.mark_running(source, dict(progress))

    applied = ctx.deploy.apply(source, draft, expect=planned["digest"], disable_ingest=True)
    if applied.get("result") != "ok":
        reason = f"the deploy ended {applied.get('result')}"
        return stopped(source, "the deploy", "start_failed_deploy", reason, progress,
                        ctx.deploy.registered(source), dict(extra, deploy=applied))  # fmt: skip
    held = _held_revision(applied)
    extra["held_revision"] = held
    progress["flights"] = [s["command"].replace("-", "_") for s in planned["steps"]]
    ctx.deploy.mark_running(source, dict(progress))

    left = _left(ctx)
    wait = None if left is None else left - RESERVE_S
    if wait is not None and wait < MIN_PREFLIGHT_WAIT_S:
        reason = "this run had no time left to wait for preflight"
        return stopped(source, "preflight", "start_failed_preflight", reason, progress,
                        ctx.deploy.registered(source), extra, held)  # fmt: skip
    ready = ctx.deploy.run_preflight(source, wait=wait)
    slot = bool(ready.get("slot_created"))
    if ready.get("status") == "waiting_for_primary":
        left = _left(ctx)
        again = None if left is None else left - RESERVE_S
        if again is None or again >= RETRY_SLOT_WAIT_S + SLOT_WAIT_MARGIN_S:
            ready = ctx.deploy.run_preflight(source, wait=again)
            slot = slot or bool(ready.get("slot_created"))
    registered = ctx.deploy.registered(source)
    progress["slot"] = slot or registered
    if ready.get("status") != "ready":
        status = ready.get("status")
        then, code = None, "start_failed_preflight"
        if status == "waiting_for_primary":
            if ready.get("slot_wait", RETRY_SLOT_WAIT_S) < RETRY_SLOT_WAIT_S:
                code, reason, then = (
                    "start_failed_slot_wait_short",
                    WAITING_SHORT,
                    WAITING_SHORT_NEXT,
                )
            else:
                code, reason, then = (
                    "start_failed_waiting_for_primary",
                    WAITING_FOR_PRIMARY,
                    WAITING_NEXT,
                )
        elif status == "still_running":
            reason = "preflight was still running when this run's wait ended; it may still finish"
        else:
            reason = f"preflight ended {status}"
        return stopped(source, "preflight", code, reason, progress,
                        registered, dict(extra, preflight=ready), held, then)  # fmt: skip
    ctx.deploy.mark_running(source, dict(progress), registered=True)

    second = _plan(ctx, source, draft, disable_ingest=False)
    ingest_only = [s for s in second["steps"] if s["action"] != "unchanged"]
    expected = (
        len(ingest_only) == 1
        and ingest_only[0]["command"] == "ingest"
        and ingest_only[0]["action"] == "update"
        and ingest_only[0].get("fields") == ["schedule"]
        and not second["refused"]
    )
    if not expected:
        reason = "the plan to turn the ingest Flight on was more than that one change"
        return stopped(source, "the ingest Flight", "start_failed_ingest", reason, progress,
                        True, dict(extra, second_plan=second["steps"]), held)  # fmt: skip
    turned = ctx.deploy.apply(source, draft, expect=second["digest"], disable_ingest=False)
    if turned.get("result") != "ok":
        reason = f"turning the ingest Flight on ended {turned.get('result')}"
        return stopped(source, "the ingest Flight", "start_failed_ingest", reason, progress,
                        True, dict(extra, ingest_plan_digest=second["digest"]), held)  # fmt: skip
    progress["ingest_on"] = True
    extra["ingest_plan_digest"] = second["digest"]
    ctx.deploy.mark_running(source, dict(progress), registered=True)

    queue_backfills = ctx.deploy.queue_backfills
    try:
        queued = queue_backfills and queue_backfills(source, planned["tables"], wrapper)
        if queued is None and STAMP["backfill"] >= QUEUE:
            _lanes_fit(planned["tables"])  # the dry run skipped it
    except Exception as exc:
        reason = str(exc) if isinstance(exc, Refused) else (
            f"queuing the backfills failed ({type(exc).__name__})"
        )  # fmt: skip
        return stopped(source, "the backfills", "start_failed_backfill", reason, progress,
                        True, extra)  # fmt: skip
    if queued is not None:
        return _queued_start(ctx, source, planned["tables"], queued, progress, extra)

    lanes = lanes_of(planned["tables"])
    extra["lanes"] = lanes
    triggered = set()
    for lane in lanes:
        try:
            started = ctx.deploy.trigger_backfill(source, lane[0], queue=lane[1:])
            reason = f"the backfill of {lane[0]} didn't start"
        except Refused as exc:
            started, reason = None, str(exc)
        if not started:
            return stopped(source, "the backfills", "start_failed_backfill", reason, progress,
                            True, extra)  # fmt: skip
        triggered.update(lane)
        # In plan order, so status recomputes the same lanes from it (lanes_of).
        progress["backfills"] = [t for t in planned["tables"] if t in triggered]
        ctx.deploy.mark_running(source, dict(progress), registered=True)

    full = dict(status="done", action="start", code="start_ok", progress=progress, **extra)
    update = dict(
        stop="done", state="ok", code="start_ok", next_actor="owner",
        registered=True, progress=progress,
    )  # fmt: skip
    return Outcome(full, update)


# start's backfills with the durable queue: the tables are stored as requests before anything
# runs, so a worker that didn't start loses nothing.
QUEUE_NOT_STARTED = (
    "The backfill Flight didn't start, so the tables wait in the rebuild queue until an apply "
    "Flight run starts the backfill Flight."
)


def _queued_start(ctx, source, tables, queued, progress, extra):
    """`queued`: (the tables now queued, those left alone because they were asked for or
    copied before, {table: why the queue refused it})."""
    asked, skipped, refused = queued
    extra = dict(extra, queued=asked, not_queued=skipped + list(refused), refused_tables=refused)
    if asked:
        try:
            started = ctx.deploy.trigger_worker(source)
        except Exception as exc:
            log.warning("start: the backfill Flight didn't start (%s)", type(exc).__name__)
            started = None
        if not started:
            extra["detail"] = QUEUE_NOT_STARTED
    progress.update(backfills=list(tables), queue=True)
    ctx.deploy.mark_running(source, dict(progress), registered=True)
    full = dict(status="done", action="start", code="start_ok", progress=progress, **extra)
    update = dict(
        stop="done", state="ok", code="start_ok", next_actor="owner",
        registered=True, progress=progress,
    )  # fmt: skip
    return Outcome(full, update)
