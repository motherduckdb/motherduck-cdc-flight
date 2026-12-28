"""Release stamps (keyless capture, D5), apart from retention_common."""

import logging

from cdc_flight.core.apply.deletes_mode import SOFT_DELETES  # tests read it here too
from cdc_flight.core.apply.exclusion import EXCLUSION  # noqa: F401 (tests read it here)
from cdc_flight.core.apply.mirror import COLUMN_RETIRE, FORMAT3, NATIVE_TYPES  # noqa: F401 (tests read them here)
from cdc_flight.core.apply.schema_policy import SCHEMA_FOLLOW  # tests read it here too

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.releases")


# Keyless (append) capture, decision D5: append mode may be registered only once every
# Flight that runs a keyed path refuses an append table (ingest_common.append_refusal).
# Each such Flight records the guard its code carries, on every run inside a Flight
# (never from a local CLI, whose code says nothing about the deployed Flights); the
# release that adds append mode requires each of RELEASE_STAMPED at or past it.
KEYLESS_GUARD = 1
APPEND_SNAPSHOT = 2
# Dropped-column handling (dev-docs/apply.md, dropped columns): apply retires a dropped
# column only once apply, backfill and table-action all run a release at COLUMN_RETIRE or
# later (apply.retire_active; the constant lives beside reconcile); below it a lost column
# holds, as before.
RELEASE_STAMPED = ("apply", "backfill", "table-action", "table-membership", "quarantine")
# Each stamped command records the release level its code carries: the levels are
# cumulative, so one number per command says every guard it has.
# Native mirror types (NATIVE_TYPES): a new generation takes type mapping revision 2 only
# once every stamped command runs it (apply.types_for).
# Format 3 (FORMAT3): a source's change log cuts over only once every command that opens
# it reads format 3. That is the stamped set above plus the Flights with no mirror stamp,
# so they record their level too (record_release, record_deployed); RELEASE_STAMPED's own
# uses (the keyless guard, dropped columns, native types) are unchanged.
LOG_READERS = RELEASE_STAMPED + ("ingest", "compact", "epoch", "delete-source")
# Column exclusion (exclusion.EXCLUSION): a configured list activates only once every log
# reader handles EXCLUDED cells (apply folds them and drops the column).
# REPLICA IDENTITY FULL optional (dev-docs/apply.md, replica identity): a TOAST-capable
# table may use the default identity once every Flight that reads the log runs it (the
# preflight, ingest and add-table checks, and backfill catch-up's deferral, wait for it).
IDENTITY_DEFAULT = 7
# Soft deletes (deletes_mode.SOFT_DELETES, 8): a table's soft setting takes effect only once
# every log reader handles a soft table (apply.soft_deletes).
# Schema changes followed (schema_policy.SCHEMA_FOLLOW, 9): a type widening in place and a
# table rename take effect only once every log reader follows them; below it both hold.
# The durable backfill queue (core.backfill.queue, 10): callers use it for a source once its
# backfill and apply Flights record this level.
QUEUE = 10
# Whether a source uses the queue, over its releases table: doctor asks it, and apply records
# the answer on its run row (apply_runs.rebuild_queue) for the readers of cdc_ops.
QUEUE_IN_USE_SQL = (
    "SELECT count(*) = 2 AS on_queue FROM {releases} "
    f"WHERE command IN ('backfill', 'apply') AND keyless_guard >= {QUEUE}"
)
# Durable first-copy intents (core.backfill.intents, 11): recorded and replayed only when the
# Flights that write, replay and cancel them record it.
FIRST_COPY_INTENT = 11
# The levels are cumulative: this build has every guard up to FIRST_COPY_INTENT, so it
# records it.
STAMP = {command: FIRST_COPY_INTENT for command in LOG_READERS}


# The log readers a deploy file's `[destructive] enabled = false` leaves undeployed
# (deploy_flights.DESTRUCTIVE; tests check they agree).
DESTRUCTIVE_READERS = ("epoch", "delete-source")


def deployed_levels(flights, version):
    """What a deploy would have recorded, from this source's cdc_ops.flights rows
    ([(command, flight_id, package_version)]): (deployed {command: flight_id} for the log
    readers deployed at `version`, absent [destructive readers with no Flight], ready).
    A new source's first registration uses it: the deploy ran before its store existed,
    so it recorded nothing (deploy_flights: skipped:no_store)."""
    deployed = {c: f for c, f, v in flights if c in LOG_READERS and v == version}
    listed = {c for c, _, _ in flights}
    absent = [c for c in DESTRUCTIVE_READERS if c not in listed]
    ready = all(c in deployed or c in absent for c in LOG_READERS)
    return deployed, absent, ready


def identity_default_from(execute):
    """identity_default_ready over a store's recorded release levels (`execute`: the log
    store's, with its `{s}` prefix)."""
    rows = execute("SELECT command,keyless_guard,not_deployed_by FROM {s}releases").fetchall()
    return identity_default_ready([dict(zip("cgn", r)) for r in rows])


def identity_default_ready(rows):
    """Whether TOAST-capable tables may use the default replica identity: every command
    that opens the log records IDENTITY_DEFAULT or later, or is declared not deployed
    (rows: {"c": command, "g": level, "n": not_deployed_by}, as exclusion_ready's)."""
    return log_readers_at(rows, IDENTITY_DEFAULT)


def deletes_ready(rows):
    """Whether a soft delete setting takes effect: every log reader records SOFT_DELETES
    or later, or is declared not deployed (rows as identity_default_ready's)."""
    return log_readers_at(rows, SOFT_DELETES)


def schema_follow_ready(rows):
    """Whether a source follows type widenings and table renames: every log reader records
    SCHEMA_FOLLOW or later, or is declared not deployed (rows as identity_default_ready's)."""
    return log_readers_at(rows, SCHEMA_FOLLOW)


def log_readers_at(rows, level):
    """Every LOG_READERS command records `level` or later, or is declared not deployed."""
    by_command = {r["c"]: r for r in rows or ()}
    for command in LOG_READERS:
        row = by_command.get(command)
        if row is None or (row["g"] is None and row["n"] is None):
            return False
        if row["g"] is not None and row["g"] < level:
            return False
    return True


# Every other Flight command needs no stamp; why is RELEASE_UNSTAMPED in
# tests/test_keyless_guard.py (kept out of the Flight code).


class ReleaseError(ValueError):
    pass


def declare_not_deployed(execute, command, actor):
    """The operator's declaration that no Flight runs `command` for this source:
    append mode's add then doesn't wait for its stamp. Refused for an unknown command
    and for a stamped one (its Flight ran: it is deployed). A later run of the command
    in a Flight replaces the declaration (record_release). A Flight created later from
    a pre-guard release isn't detected, as with any rollback to one."""
    if command not in RELEASE_STAMPED:
        raise ReleaseError(f"command must be one of {', '.join(RELEASE_STAMPED)}")
    row = execute("SELECT keyless_guard FROM {s}releases WHERE command=?", [command]).fetchone()
    if row and row[0] is not None:
        raise ReleaseError(f"{command} is stamped by a Flight run: it is deployed")
    execute(
        "INSERT INTO {s}releases (command,keyless_guard,flight_id,recorded_at,not_deployed_by,"
        "not_deployed_at) VALUES (?,NULL,NULL,current_timestamp,?,current_timestamp) "
        "ON CONFLICT (command) DO UPDATE SET not_deployed_by=excluded.not_deployed_by,"
        "not_deployed_at=excluded.not_deployed_at,recorded_at=excluded.recorded_at",
        [command, actor],
    )


def format3_waiting(rows):
    """The LOG_READERS commands the format-3 gate waits for (format3_ready's complement)."""
    by_command = {r["c"]: r for r in rows or ()}
    out = []
    for command in LOG_READERS:
        row = by_command.get(command)
        if row is None or (row["g"] is None and row["n"] is None):
            out.append(command)
        elif row["g"] is not None and row["g"] < FORMAT3:
            out.append(command)
    return out


def format3_ready(rows):
    """The cutover's gate (dev-docs/log-format.md, format 3): every command that opens the
    change log (LOG_READERS) has recorded FORMAT3 or later, or is declared not deployed.
    `rows`: [{'c': command, 'g': level, 'n': not_deployed_by}]. Read only while the store
    is format 2; once it says 3 nothing consults it again."""
    return not format3_waiting(rows)


def declare_absent(execute, command, actor):
    """The deploy's declaration that this source has no Flight for a log reader it opted
    out of (a [destructive] command), so the cutover's gate needn't wait for it. A command
    a Flight already stamped keeps its stamp (that Flight may still exist and run)."""
    if command not in LOG_READERS:
        raise ReleaseError(f"command must be one of {', '.join(LOG_READERS)}")
    execute(
        "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at,"
        "not_deployed_by,not_deployed_at) VALUES (?,NULL,NULL,current_timestamp,?,"
        "current_timestamp) ON CONFLICT (command) DO UPDATE SET "
        "not_deployed_by=excluded.not_deployed_by,not_deployed_at=excluded.not_deployed_at,"
        "recorded_at=excluded.recorded_at WHERE r.keyless_guard IS NULL",
        [command, actor],
    )


def record_deployed(execute, command, flight_id, level):
    """The deploy's record (scripts/deploy_flights.py, after a clean read-back): the
    command's Flight now runs the deployed release, whose level for this command is `level`
    (its manifest; never this code's STAMP, which a newer deploy tool's may exceed), exactly
    as that Flight's first run would record it. A gated feature then activates on the
    deploy instead of waiting for every on-demand Flight to run. An older build's own run
    still records its lower level (a rollback deploy records the lower level too)."""
    if command not in LOG_READERS:
        return
    execute(
        "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
        "VALUES (?,?,?,current_timestamp) ON CONFLICT (command) DO UPDATE SET "
        "keyless_guard=excluded.keyless_guard,flight_id=excluded.flight_id,"
        "recorded_at=excluded.recorded_at,not_deployed_by=NULL,not_deployed_at=NULL",
        [command, level, flight_id],
    )


def release_status(execute):
    """{command: "stamped" | "not deployed" | "missing"} for RELEASE_STAMPED: stamped with
    keyless_guard >= KEYLESS_GUARD, declared not deployed, or neither."""
    rows = {
        command: (guard, by)
        for command, guard, by in execute(
            "SELECT command,keyless_guard,not_deployed_by FROM {s}releases"
        ).fetchall()
    }
    status = {}
    for command in RELEASE_STAMPED:
        guard, by = rows.get(command, (None, None))
        if guard is not None and guard >= KEYLESS_GUARD:
            status[command] = "stamped"
        elif guard is None and by is not None:
            status[command] = "not deployed"
        else:
            status[command] = "missing"
    return status


def release_level(execute, command):
    """`command`'s recorded keyless guard, or None."""
    row = execute("SELECT keyless_guard FROM {s}releases WHERE command=?", [command]).fetchone()
    return row[0] if row else None


def record_release(execute, command, environ):
    """Record this Flight's keyless guard (one autocommit statement), when it differs
    from the recorded one, so a rollback among guard-aware releases is recorded too. A
    rollback to a pre-guard release can't be seen. Best effort: a failure only keeps
    append mode refused longer. Returns whether a row was written."""
    flight = environ.get("MOTHERDUCK_FLIGHT_ID")
    if not flight or command not in LOG_READERS:
        return False
    try:
        row = execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,?,current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard,flight_id=excluded.flight_id,"
            # A Flight that runs the command replaces a not-deployed declaration.
            "recorded_at=excluded.recorded_at,not_deployed_by=NULL,not_deployed_at=NULL "
            "WHERE r.keyless_guard IS DISTINCT FROM excluded.keyless_guard "
            "OR r.flight_id IS DISTINCT FROM excluded.flight_id",
            [command, STAMP.get(command, KEYLESS_GUARD), flight],
        ).fetchone()
        return bool(row and row[0])
    except Exception:
        logger.warning("could not record the release stamp; append mode stays refused")
        return False
