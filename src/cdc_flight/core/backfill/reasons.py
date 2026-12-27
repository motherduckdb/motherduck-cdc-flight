"""Why a backfill run failed (`cdc_ops.backfill_runs.reason`), and what each reason says about a
later run. A class describes the run, not whether an operator has to act: `generation_failed`
includes passing causes, such as a connection lost in a snapshot chunk, where that generation is
over and a new one may succeed. A run that ends before it can report (refused config, a hard
kill) leaves no row and so no reason."""

import duckdb

from cdc_flight.core import errors
from cdc_flight.core.apply.apply import ApplyError
from cdc_flight.core.apply.apply import FenceLost as ApplyFenceLost
from cdc_flight.core.log.ingest_common import FenceLost
from cdc_flight.core.log.retention_common import SourceDeleted, is_conflict
from cdc_flight.core.runtime.chain import ConfigError
from cdc_flight.core.runtime.config import LeaseBusy

# A later run may succeed with nothing changed.
STALLED = "stalled"  # neither the generation nor ingest moved
WAITING = "waiting"  # ingest moved, the generation didn't
TRIGGER_FAILED = "trigger_failed"
BUSY = "busy"  # another writer held a lease, or a write conflicted
FENCE_LOST = "fence_lost"  # another run took over
INFRA = "infra"  # the database or the connection to it failed
# A later run meets the same thing.
GENERATION_FAILED = "generation_failed"  # this generation is over; `detail` says why
REFUSED = "refused"  # the table can't be backfilled as it is
CONFIG = "config"
SOURCE_DELETED = "source_deleted"
ERROR = "error"  # anything else, code bugs included

RETRYABLE = frozenset({STALLED, WAITING, TRIGGER_FAILED, BUSY, FENCE_LOST, INFRA})
BLOCKED = frozenset({GENERATION_FAILED, REFUSED, CONFIG, SOURCE_DELETED, ERROR})

# A MotherDuck failure that passes by itself, as its message says (its class varies). Never one
# that says the credentials were refused.
TRANSIENT = (
    "DEADLINE_EXCEEDED",
    "UNAVAILABLE",
    "Could not connect to MotherDuck",
    "the MotherDuck servers took too long to respond",
)
DENIED = ("UNAUTHENTICATED", "PERMISSION_DENIED")


def _infra(exc, source_errors):
    if isinstance(exc, source_errors):
        return True
    if not isinstance(exc, duckdb.Error):
        return False
    text = str(exc)
    if any(marker in text for marker in DENIED):
        return False
    return isinstance(
        exc, (duckdb.ConnectionException, duckdb.HTTPException, duckdb.IOException)
    ) or any(marker in text for marker in TRANSIENT)


def reason_of(result, outcome, exc, *, source_errors=(), source_config_errors=()):
    """The reason for a failed run. What the run concluded comes first (`result.status`, the
    chain's `outcome`: those paths raise SystemExit themselves), then the exception's type.
    `source_errors`: the source driver's connection errors; `source_config_errors`: the
    source's errors for a setting that can't work (some are connection errors too)."""
    if result is not None and result.status == "failed":
        return GENERATION_FAILED
    if result is not None and result.status == "refused":
        return REFUSED
    if outcome in (STALLED, WAITING, TRIGGER_FAILED):
        return outcome
    if isinstance(exc, SourceDeleted):
        return SOURCE_DELETED
    if isinstance(exc, (FenceLost, ApplyFenceLost)):
        return FENCE_LOST
    if isinstance(exc, LeaseBusy) or is_conflict(exc):
        return BUSY
    # A source's config error may also be its connection error: check it before `infra`.
    if isinstance(exc, (ConfigError, errors.SourceMismatch, SystemExit, *source_config_errors)):
        return CONFIG
    if isinstance(exc, (ApplyError, errors.PreflightError)):
        return REFUSED
    if _infra(exc, source_errors):
        return INFRA
    return ERROR
