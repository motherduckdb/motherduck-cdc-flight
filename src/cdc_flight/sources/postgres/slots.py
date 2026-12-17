"""PostgreSQL slot and standby observation for the operations Dive and a standby run's B read
(dev-docs/sources.md, capability modules). Best effort and display only, except B. Moved from
ingest in R5d of the 0.4.0 refactor; the statements and the parsing are unchanged.
"""

import re
from datetime import datetime

from psycopg2 import sql

from cdc_flight.sources.postgres.connect import query
from cdc_flight.sources.postgres.positions import (
    PRIMARY,
    STANDBY,
    current_lsn,
    receive_lsn,
    slots_now,
)
from cdc_flight.sources.postgres.preflight import qualified
from cdc_flight.sources.postgres.standby import adopted_slot_warning  # noqa: F401  (bootstrap's warning)

# Replica capture: B (the replay position) and the standby's diagnostics, one read.
# pg_stat_wal_receiver's status and contact columns are NULL without pg_read_all_stats,
# so they're reported "unknown", never "unreachable". The marker and the last replayed
# commit's time are the PRIMARY's clock; now() is the STANDBY's.
STANDBY_READ = (
    f"SELECT {current_lsn(STANDBY)}-'0/0'::pg_lsn,{receive_lsn()}-'0/0'::pg_lsn,"
    "pg_last_xact_replay_timestamp(),"
    "(SELECT status FROM pg_stat_wal_receiver),"
    "(SELECT last_msg_receipt_time FROM pg_stat_wal_receiver),"
    "(SELECT marker FROM {} WHERE id=%s),now(),"
    # The setting the slot needs (docs/read-replica.md); readable with SHOW by the CDC role.
    "current_setting('hot_standby_feedback',true)"
)


def standby_read(session, config):
    """B (the standby's replay position) and the diagnostics' inputs, in one statement."""
    return query(
        session,
        sql.SQL(STANDBY_READ).format(qualified(config.heartbeat)),
        [f"external:{config.source_id}"],
    )[0]


def _iso(value):
    try:
        return value.isoformat() if value is not None else None
    except AttributeError:
        return None


def _marker_time(text):
    """The heartbeat job's marker, parsed best effort (None if not a time): heartbeat_job's UTC
    form (`...Z`), or `clock_timestamp()::text` from a job set up by hand before it."""
    if not isinstance(text, str):
        return None
    candidate = text.strip().replace(" ", "T", 1)
    if candidate.endswith(("+00", "-00")) or (len(candidate) > 3 and candidate[-3] in "+-"):
        candidate += ":00"
    try:
        return datetime.fromisoformat(candidate).isoformat()
    except ValueError:
        return None


def standby_diagnostics(row, interval):
    """The `standby` record of a run's ops status: advisory, display only."""
    replay, receive, replayed_at, status, contact, marker, observed = row[:7]
    feedback = row[7] if len(row) > 7 else None
    replay = None if replay is None else int(replay)
    receive = None if receive is None else int(receive)
    return dict(
        replay_lsn=replay,
        receive_lsn=receive,
        replay_lag_bytes=None if replay is None or receive is None else max(0, receive - replay),
        last_replay_commit_ts=_iso(replayed_at),  # the primary's clock
        receiver_status=status or "unknown",
        upstream_contact_ts=_iso(contact),  # None: unknown (needs pg_read_all_stats)
        heartbeat_marker=marker if isinstance(marker, str) else None,
        heartbeat_ts=_marker_time(marker),  # the primary's clock
        heartbeat_interval_s=interval,
        observed_ts=_iso(observed),  # the standby's clock
        # "on" or "off" as the replica reports it; None when it couldn't be read.
        hot_standby_feedback=feedback if feedback in ("on", "off") else None,
    )


GAP_FOR_XACT_AGE = 1024**3  # read the oldest open transaction's age past this restart gap


def standby_safe_wal_size(raw, restart, now, segment, slot_keep_mb, keep_mb):
    """A standby slot's safe_wal_size, rebased on the replay position `now`.

    PostgreSQL computes safe_wal_size as the LSN at which the slot's WAL would be removed
    minus the server's WAL write position. Recovery never advances that position (it
    reads 0), so a standby reports the absolute LSN instead: tens of GiB more than
    max_slot_wal_keep_size. A standby removes WAL at restartpoints, behind replay, so the
    same limit is rebased on replay, as retained_bytes is. PostgreSQL's own formula:
    (restart's segment + max(max_slot_wal_keep_size, wal_keep_size) in segments + 1)
    segments. `raw` NULL (no cap, or no reservation) stays NULL; so does anything unknown."""
    if raw is None or None in (restart, now, segment, slot_keep_mb) or slot_keep_mb < 0:
        return raw
    segment_mb = segment // (1024 * 1024)
    if segment_mb <= 0:
        return raw
    keep = max(slot_keep_mb // segment_mb, max(keep_mb or 0, 0) // segment_mb)
    return (restart // segment + keep + 1) * segment - now


def observed_slots(regular, base, current, epoch, extra=(), role=PRIMARY):
    """The current slot and any pending `<base>_e<n>` slot (an interrupted recovery),
    for the operations Dive: one query, matched exactly in Python. Best effort.

    `extra`: exact names of slots to report too, with role `leftover`: the previous
    epoch's slot a recover could not drop yet (explicit, exact
    match, default nothing)."""
    if role == STANDBY:
        # F3: a recovery conflict's columns, so the reason a run holds on is
        # in the Dive's slot detail too (16: conflicting only; 17+: the reason).
        rows = query(
            regular,
            "SELECT slot_name,active,wal_status,safe_wal_size,"
            "confirmed_flush_lsn-'0/0'::pg_lsn,restart_lsn-'0/0'::pg_lsn,"
            f"{slots_now(role)},"
            "to_jsonb(s)->>'conflicting',to_jsonb(s)->>'invalidation_reason',"
            # safe_wal_size's inputs (standby_safe_wal_size): bytes, MB, MB.
            + ",".join(
                f"(SELECT setting::bigint FROM pg_settings WHERE name='{name}')"
                for name in ("wal_segment_size", "max_slot_wal_keep_size", "wal_keep_size")
            )
            + " FROM pg_replication_slots s",
        )
    else:
        rows = query(
            regular,
            "SELECT slot_name,active,wal_status,safe_wal_size,"
            "confirmed_flush_lsn-'0/0'::pg_lsn,restart_lsn-'0/0'::pg_lsn,"
            f"{slots_now(role)} "
            "FROM pg_replication_slots",
        )
    pending = re.compile(re.escape(base) + r"_e(\d+)")
    slots = []
    for row in rows:
        name, active, status, safe, confirmed, restart, now = row[:7]
        conflict = row[7:] if len(row) > 7 and row[7] == "true" else None
        match = pending.fullmatch(name)
        leftover = name != current and name in extra
        if name != current and not match and not leftover:
            continue
        if name == current:
            slot_epoch = epoch
        elif match:
            slot_epoch = int(match.group(1))
        else:  # the previous epoch's slot, still present
            slot_epoch = epoch - 1 if epoch else None
        number = lambda v: None if v is None else int(v)  # noqa: E731
        confirmed, restart, now = number(confirmed), number(restart), number(now)
        safe = number(safe)
        if role == STANDBY and len(row) > 9:
            safe = standby_safe_wal_size(safe, restart, now, *row[9:12])
        slots.append(
            dict(
                name=name,
                epoch=slot_epoch,
                is_current=name == current,
                active=active,
                wal_status=status,
                safe_wal_size=safe,
                retained_bytes=None if now is None or restart is None else now - restart,
                lag_bytes=None if now is None or confirmed is None else now - confirmed,
                restart_gap_bytes=None
                if confirmed is None or restart is None
                else confirmed - restart,
                **({"role": "leftover"} if leftover else {}),
                **({"invalidated_by_conflict": conflict[1] or status} if conflict else {}),
            )
        )
    if not any(s["is_current"] for s in slots):
        slots.append(dict(name=current, epoch=epoch, is_current=True, wal_status="missing"))
    for slot in slots:
        if (slot.get("restart_gap_bytes") or 0) > GAP_FOR_XACT_AGE:
            age = query(
                regular,
                "SELECT extract(epoch FROM now()-min(xact_start)) FROM pg_stat_activity "
                "WHERE xact_start IS NOT NULL",
            )[0][0]
            # extract() is NUMERIC: psycopg2 returns a Decimal, which JSON can't encode.
            slot["oldest_xact_age_s"] = None if age is None else float(age)
    return slots


class Replica:
    """adapter.replica (PostgreSQL only, outside the protocol): read-replica mode's run reads,
    ingest's B read with its diagnostics and bootstrap's adopted-slot warning (D2 step 4c).
    External mode only: cli refuses `heartbeat_writer = external` for a kind without the
    `standby` capability, and preflight sets `info.timeline` (the warning's condition) only
    when external. Kept apart from adapter.standby (snapshot.Standby, backfill's copy steps),
    so neither command's reach gains the other's writes: this module imports preflight (DDL and
    slot creation), and the snapshot module holds the exported slots."""

    @staticmethod
    def read(session, config):
        return standby_read(session, config)

    @staticmethod
    def diagnostics(row, interval):
        return standby_diagnostics(row, interval)

    @staticmethod
    def adopted_warning(config):
        return adopted_slot_warning(config)
