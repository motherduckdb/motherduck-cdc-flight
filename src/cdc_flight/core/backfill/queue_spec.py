"""The backfill request queue's states as data: which event may move a request from which state
to which, what a failed generation does to its request, and the back-off. core.backfill.queue
runs its statements from here; tests walk the table row by row.

No project imports but the generation states: the queue's users (actions, Setup) import this."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

State = Literal["queued", "running", "retry_wait", "cancelling", "blocked", "complete", "cancelled"]

# A relation has at most one request in one of these; `blocked` counts, so asking again re-queues it.
LIVE: tuple[State, ...] = ("queued", "running", "retry_wait", "cancelling", "blocked")
CLOSED: tuple[State, ...] = ("complete", "cancelled")
STATES: tuple[State, ...] = LIVE + CLOSED
# The states whose unexpired claim, or live generation lease, holds a slot.
HOLDS_SLOT: tuple[State, ...] = ("running", "cancelling")


class IllegalRequestTransition(Exception):
    """An event asked for from a state the table doesn't allow."""


@dataclass(frozen=True)
class Transition:
    from_states: tuple[State, ...]
    to_state: State


TRANSITIONS: Mapping[str, Transition] = {
    # A worker takes the request (a new owner), or takes over an expired claim.
    "claim": Transition(("queued", "retry_wait", "running"), "running"),
    # The next run of a chain, and the renewal at the end of a run that chains on.
    "renew": Transition(("running",), "running"),
    "wait": Transition(("running", "queued", "retry_wait"), "retry_wait"),
    "block": Transition(("queued", "retry_wait", "running"), "blocked"),
    "complete": Transition(
        ("queued", "retry_wait", "running", "blocked", "cancelling"), "complete"
    ),
    # A cancel that may still have to stop a worker, then its end.
    "cancel": Transition(("queued", "retry_wait", "running", "blocked"), "cancelling"),
    "cancelled": Transition(LIVE, "cancelled"),
    # Ask again, and the one automatic retry of a lost copy.
    "requeue": Transition(("retry_wait", "running", "blocked", "queued"), "queued"),
    # A request from an older source epoch, replaced by a new one.
    "obsolete": Transition(LIVE, "cancelled"),
}


def check(event: str, state: str) -> State:
    """The state `event` leads to from `state`, or IllegalRequestTransition."""
    transition = TRANSITIONS[event]
    if state not in transition.from_states:
        raise IllegalRequestTransition(f"{event} from {state}")
    return transition.to_state


# generations.failure_code -> what it does to the request. Anything else blocks it.
RETRY_ONCE = frozenset({"copy_interrupted", "connection_lost"})
# The source had no free replication slot or walsender for an append copy's temporary slot.
# One may free up (another copy ending), so it waits once, then blocks.
NO_FREE_SLOT = "no_free_slot"
# How every one of the source adapter's texts for it begins.
NO_FREE_SLOT_TEXT = "no free replication slot"


# The table has no key to rebuild it by (Backfill's text, and preflight's).
NO_KEY = "no_key"
NO_KEY_TEXTS = (
    "has no primary key or replica identity index",
    "a primary key or replica identity index is required",
)


def failure_code(refusal: str, default: str) -> str:
    """The code of a source refusal's text."""
    if NO_FREE_SLOT_TEXT in refusal:
        return NO_FREE_SLOT
    return NO_KEY if any(text in refusal for text in NO_KEY_TEXTS) else default


EPOCH_CHANGED = "epoch_changed"
TABLE_REMOVED = "table_removed"
OBSOLETE = frozenset({EPOCH_CHANGED, TABLE_REMOVED})
# The queue abandons an incompatible generation with this code; the request goes on.
SUPERSEDED = "superseded"
# An operator's cancel; a plain abandon (no code) means the same.
CANCELLED = "cancelled"
NO_PROGRESS = "no_progress"
SOURCE_HELD = "source_held"


def after_failure(code: str | None, failures: int) -> tuple[str, int]:
    """(event, failures) for a request whose generation `failed` with `code`; `failures`: the
    failed generations it had before."""
    failures += 1
    if code in OBSOLETE:
        return "cancelled", failures
    if code == NO_FREE_SLOT and failures < 2:
        return "wait", failures
    if code in RETRY_ONCE and failures < 2:
        return "requeue", failures
    return "block", failures


# Why a generation ended (generations.failure_code). Only `OBSOLETE`, `RETRY_ONCE` and
# `SUPERSEDED` change what the request does; the rest block it and name the cause.
FAILURE_CODES = frozenset(
    {
        EPOCH_CHANGED,
        TABLE_REMOVED,
        "copy_interrupted",
        "connection_lost",
        SUPERSEDED,
        CANCELLED,
        "data_error",
        SOURCE_HELD,
        "key_changed",
        "schema_changed",
        "needs_full_image",
        "out_of_memory",
        "row_security",
        "copy_too_long",
        "kept_table_in_way",
        NO_FREE_SLOT,
        "retention_expired",
        NO_PROGRESS,
        "other",
    }
)

# A request that runs this many lost or unexplained runs with no progress is given up.
MAX_ATTEMPTS = 5
# The one wait for a free replication slot.
NO_SLOT_WAIT_SECONDS = 300
# Every retry_wait backs off through these (the last repeats); progress resets the step.
BACKOFF_S: tuple[int, ...] = (60, 300, 900, 3600)


def backoff(stalls: int) -> int:
    """The wait before retry number `stalls` + 1."""
    return BACKOFF_S[min(stalls, len(BACKOFF_S) - 1)]


# A claim is dead this long after its last renewal (the generation lease's length), unless its
# generation lease is still live.
CLAIM_SECONDS = 900
# An active generation with no request is adopted once it has been untouched this long.
ORPHAN_SECONDS = 30 * 60
# Closed requests and batches are deleted after this.
KEEP_DAYS = 30

# The config that starts the backfill Flight as a queue worker, to take the next request:
# what every caller that has just enqueued passes (the Flight refuses a run naming neither a
# table nor this).
WORKER_CONFIG: Mapping[str, str] = MappingProxyType({"CDC_BACKFILL_WORKER": "1"})

# Added to `generations` for the queue: the request that started or adopted it, why it ended
# (queue_spec's failure codes), and a cancel asked of its worker.
GENERATION_ADDED = (
    ("request_id", "VARCHAR"),
    ("failure_code", "VARCHAR"),
    ("cancel_requested", "BOOLEAN"),
)
