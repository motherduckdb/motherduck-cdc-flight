"""Backfill from a standby source (replica capture, CDC_HEARTBEAT_WRITER=external).

`backfill.standby_backfill()` imports this module lazily, only for an external source,
so a primary source's backfill never loads it. Every function takes the Backfill as its
first argument; no module imports this one at module level.
"""

import logging
import time
from dataclasses import replace

from cdc_flight.core.backfill.backfill import GenerationFailed, rls_failures
from cdc_flight.core.errors import ExportWaiting, ReadFailed, ReplayBehind
from cdc_flight.core.log.ingest_common import SourceMismatch
from cdc_flight.core.log.retention import HistoryDropped, PinMissing

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.standby_backfill")

# A chunk or catalog read ended by a recovery conflict (or a lost connection) is retried
# in the run this many times, on new sessions, each with half the chunk's rows (down to
# the floor).
CONFLICT_RETRIES = 3
CONFLICT_FLOOR_ROWS = 100
CONFLICT_DETAIL = (
    "recovery conflicts or lost connections on the standby ended the snapshot read {n} times "
    "in this run; it resumes at its last chunk (see max_standby_streaming_delay)"
)


# Keyed scan (its chunk reads: sources/postgres/chunks.py) ----------------------------


def finish_scan(backfill, gen, generation_id, token):
    """Scan complete: B is the persisted bound; no marker is written."""
    if gen["replay_bound"] is None:
        raise GenerationFailed("the scan finished without a replay bound")
    with backfill.held(generation_id, token) as lease:
        lease.finish_scan(gen, wal_before_marker=gen["replay_bound"])


# Finality, identity and conflicts (keyed and append) ------------------------------------


def find_past(backfill, gen):
    """Rule U: the end of the first complete unit with end > B
    (strict), in the generation's epoch, through UnitReader, or None."""
    epoch, bound = gen["epoch"], gen["wal_before_marker"]
    after = max(gen["pin_lsn"], backfill._searched.get(gen["generation_id"], 0))
    try:
        high = backfill.reader.head().high
        while after < high:
            page = backfill._page(epoch, after, high)
            for unit in page:
                if unit.end > bound:
                    return unit.end
            after = page[-1].end
            backfill._searched[gen["generation_id"]] = after
    except (SourceMismatch, HistoryDropped, PinMissing) as exc:
        raise GenerationFailed(str(exc)) from exc
    return None


def check_identity(backfill):
    """Once per run: IDENTIFY_SYSTEM's system id and timeline
    must equal the registered source's; else the generation fails."""
    registered = backfill.execute(
        "SELECT system_id,(to_json(src)->>'timeline_id')::BIGINT FROM {s}source src WHERE id=1"
    ).fetchone()
    system_id, timeline = backfill.adapter.standby.identify(backfill.config)
    if registered is None or (str(system_id), int(timeline)) != (
        str(registered[0]),
        registered[1],
    ):
        raise GenerationFailed(
            "the standby's identity or timeline differs from the registered source's: "
            "promotion and failover aren't supported; resync"
        )


def retry_conflict(backfill, exc, con):
    """A recovery conflict (by SQLSTATE or a closed session) ends this attempt: the
    sessions are reopened (a terminated session is gone, and the next chunk recreates its
    cursor at the persisted resume key), the chunk limit halves, and the caller retries
    until CONFLICT_RETRIES. 57P04 (database dropped) fails the generation. False for any
    other error."""
    faults = backfill.adapter.faults
    if faults.database_dropped(exc):  # 57P04, never retryable
        raise GenerationFailed(
            "the source database was dropped (a recovery conflict that can't be retried)"
        ) from exc
    if not faults.recovery_conflict(exc, con):
        return False
    backfill._conflicts += 1
    backfill.close()
    # Never above the configured size: the floor only stops the halving.
    floor = min(CONFLICT_FLOOR_ROWS, backfill.config.chunk_rows)
    backfill._chunk_rows = max(floor, backfill._chunk_rows // 2)
    logger.warning(
        "recovery conflict on the standby (%s); retry %d",
        getattr(exc, "pgcode", None),
        backfill._conflicts,
    )
    if backfill._conflicts <= CONFLICT_RETRIES:
        time.sleep(2 ** (backfill._conflicts - 1))
    return True


def after_error(backfill, exc, con, table, generation_id):
    """A PostgreSQL read's error in run_table: the result to end the run with, None to
    retry, or the error re-raised (a GenerationFailed reaches run_table's handler)."""
    if isinstance(exc, ReplayBehind):
        return backfill.result(table, generation_id, "waiting_for_replay")
    if isinstance(exc, backfill.adapter.faults.DRIVER_ERROR) and retry_conflict(backfill, exc, con):
        if backfill._conflicts > CONFLICT_RETRIES:
            result = backfill.result(
                table, generation_id, backfill.generation(generation_id)["state"]
            )
            return replace(result, detail=CONFLICT_DETAIL.format(n=backfill._conflicts))
        return None
    raise exc


# Append snapshot -----------------------------------------

WAITING_DETAIL = (
    "the snapshot's slot was not created on the standby within {seconds:g} s: it waits for the "
    "primary to log a standby snapshot. Check the heartbeat job runs on the primary, or ask "
    "the DBA to run SELECT pg_log_standby_snapshot(); there (it helps only once no "
    "transaction is open on the primary). The backfill retries; nothing was copied."
)


IMPORT_RETRY_DETAIL = (
    "a recovery conflict or a lost connection on the standby ended the snapshot's import "
    "before any row was copied; the next run takes a new snapshot"
)


def append_copy(backfill, table, gen, token, *, deadline=None, fault=None):
    """External order: the bounded slot and the import come BEFORE
    `copy_started`, so a slot-wait timeout writes nothing (the generation stays
    `snapshotting`, retryable). Then B is read on the import session (≥ C), the exporter
    closes (the import keeps the snapshot), copy_started, the copy, and finish_scan with
    C and B (no marker). Returns None, or the `waiting_for_primary` result."""
    from cdc_flight.core.backfill import append_backfill as ab

    config, generation_id = backfill.config, gen["generation_id"]
    wait = min(config.slot_wait_seconds, ab.SLOT_WAIT_SECONDS, config.lease_seconds - 1)
    if deadline is not None:
        wait = min(wait, deadline - time.monotonic())
    if wait <= 0:
        return backfill.result(table, generation_id, "snapshotting")
    steps, faults = backfill.adapter.standby, backfill.adapter.faults
    snap = None
    copying = False  # copy_started is durable: from here a lost snapshot fails
    try:
        try:
            snap = steps.open(config)  # the export's replication connection
        except ReadFailed as exc:
            raise GenerationFailed(str(exc)) from exc
        try:
            steps.export(snap, label=ab.SLOT_PREFIX + generation_id[:12], wait=wait)
        except ReadFailed as exc:
            raise GenerationFailed(str(exc)) from exc
        except ExportWaiting:
            result = backfill.result(table, generation_id, "waiting_for_primary")
            return replace(result, detail=WAITING_DETAIL.format(seconds=wait))
        snapshot_lsn = snap.position.lsn
        if fault:
            fault("after_slot")
        if snapshot_lsn < gen["pin_lsn"]:
            raise GenerationFailed("the snapshot's consistent point is below the pin")
        # REPEATABLE READ (SERIALIZABLE is refused on a standby), no transaction before it;
        # the export stays held until the replay position is read inside the snapshot.
        snap.import_snapshot()
        standby, bound = steps.replay(snap)
        if not standby:
            raise GenerationFailed("the source is no longer a standby; resync")
        bound = int(bound)
        if bound < snapshot_lsn:
            raise GenerationFailed(f"the standby's replay position {bound} is below C")
        snap.release()  # F2: the export dies with it; the import keeps the snapshot
        if fault:
            fault("after_import")
        with backfill.held(generation_id, token) as lease:
            lease.progress_scan(gen, copy_started=True)
        copying = True
        gen = backfill.generation(generation_id)
        why = snap.refusal(gen["relation_id"], gen["columns"], ab.generation_excluded(gen))
        if why:
            raise GenerationFailed(f"before the snapshot, the source table {why}")
        if deadline is not None:
            size = snap.size(gen["relation_id"])
            if time.monotonic() + size / ab.COPY_RATE > deadline:
                raise GenerationFailed(
                    "the copy can't finish in this run: use start-from-log", code="copy_too_long"
                )
        # Row-level security (row_security.py): the checks run on backfill.pg (the same
        # server, autocommit: current catalogs), not on the import's older snapshot. The
        # post-check runs before finish_scan, so a change mid-copy never sets scan_done
        # (and copy_started makes the interrupted copy fatal).
        relation = (gen["relation_id"], *ab.table_name(table))
        # The checks run on backfill.pg, a connection of its own: with a DSN that reaches
        # more than one standby it must be the server the copy reads, or they'd describe
        # another server's replay.
        if steps.server(snap.session) != steps.server(backfill.pg):
            raise GenerationFailed(
                "the backfill's connections reached different standbys (the DSN resolves to "
                "more than one server); use an endpoint that reaches one standby"
            )
        with rls_failures(), snap.guarded(backfill.pg, relation):
            gen = ab._copy_rows(backfill, snap, table, gen, token, deadline, fault)
        with backfill.held(generation_id, token) as lease:
            lease.finish_scan(
                gen, scan_done=True, snapshot_lsn=snapshot_lsn, wal_before_marker=bound
            )
        snap.commit()
        if fault:
            fault("after_scan_done")
    except faults.DRIVER_ERROR as exc:
        if faults.database_dropped(exc):
            raise GenerationFailed("the source database was dropped") from exc
        session = steps.session_of(snap) if snap is not None else None
        if not copying and faults.recovery_conflict(exc, session):
            # Before copy_started nothing was copied, so it is retryable: the
            # generation stays snapshotting and the next run takes a new slot.
            result = backfill.result(table, generation_id, "snapshotting")
            return replace(result, detail=IMPORT_RETRY_DETAIL)
        if faults.recovery_conflict(exc, snap.session if snap is not None else None):
            raise GenerationFailed(
                "the snapshot copy was cancelled by a recovery conflict or a lost connection "
                "on the standby; resync, or raise max_standby_streaming_delay",
                code="connection_lost",
            ) from exc
        raise GenerationFailed(
            f"snapshot copy failed: {type(exc).__name__}", code="connection_lost"
        ) from exc
    except ab.DATA_ERRORS as exc:
        raise GenerationFailed(
            f"{type(exc).__name__} in the snapshot copy", code="data_error"
        ) from exc
    finally:
        if snap is not None:
            snap.close()  # each of its connections, errors ignored
    return None
