"""The append snapshot copy's source side (the backfill seam's B3; dev-docs/sources.md): plain
functions over the connections the core's copy holds, each the statements the copy ran itself
before, in the same order.

- The start's refusal checks after the core's own (the table, its publication, its size, the
  snapshot setting before PostgreSQL 17, the replication-capability probe, free slots).
- The export: a replication connection, then a temporary slot exporting a snapshot, on a primary
  under one cancel timer, on a standby under the cancel then pg_cancel_backend then
  pg_terminate_backend. A refusal raises SnapshotRefused with the text the generation fails with;
  a standby's bound raises ExportWaiting (a retry).
- The import: its own session, REPEATABLE READ, read-only, the snapshot set before anything else
  reads. The copy reads it once, in that one transaction: there is no resume, and an interrupted
  copy fails its generation (the core's copy_started).
- The rows: the copy's cursor and each batch's statement timeout; the core's loop fetches.
"""

import threading
import uuid
from contextlib import contextmanager
from dataclasses import dataclass

import psycopg2
from psycopg2 import errors, sql

from cdc_flight.core.errors import ExportWaiting, SnapshotRefused
from cdc_flight.sources.postgres import row_security
from cdc_flight.sources.postgres.connect import check_formats, connect, query
from cdc_flight.sources.postgres.positions import STANDBY, current_lsn

CAPABILITY = "the backfill's role lacks replication capability (needed for the snapshot's slot)"
# Which server a session reached: its address, port and start time (a restarted or
# another instance at the same address differs).
SERVER = "SELECT host(inet_server_addr()),inet_server_port(),pg_postmaster_start_time()"
# How long each escalation step after the cancel waits for the creation to return
# (spike item 6: the CancelRequest alone returned it at once on 16, 17 and 18).
ESCALATION_GRACE_SECONDS = 5


def connect_refusal(exc):
    """A replication connection's failure, by its message (connect errors carry no
    SQLSTATE): a missing capability, a full server, or anything else."""
    text = str(exc).strip()
    lower = text.lower()
    if "permission" in lower or "replication role" in lower or "superuser" in lower:
        return CAPABILITY
    if "max_wal_senders" in lower or "too many" in lower or "slots are in use" in lower:
        return "no free replication slot or walsender for the snapshot; retry later"
    return "replication connection failed: " + (text.splitlines() or ["unknown"])[0]


def lsn_int(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def source_refusal(pg, config, relation_id, columns=None, excluded=()):
    """Why the source table can't be snapshotted, or None: kind, identity, publication,
    and (inside the snapshot) the generation's columns (`excluded`: its excluded names,
    never generation columns)."""
    found = query(pg, "SELECT relkind,relreplident FROM pg_class WHERE oid=%s", [relation_id])
    if not found or tuple(found[0]) != ("r", "f"):
        return "needs a non-partitioned table with REPLICA IDENTITY FULL"
    if not query(
        pg,
        "SELECT 1 FROM pg_publication_rel r JOIN pg_publication p ON p.oid=r.prpubid "
        "WHERE p.pubname=%s AND r.prrelid=%s",
        [config.publication, relation_id],
    ):
        return f"is not in the publication {config.publication}"
    if columns is not None and [
        tuple(r)
        for r in query(
            pg,
            "SELECT attname,atttypid,atttypmod FROM pg_attribute WHERE attrelid=%s AND attnum>0 "
            "AND NOT attisdropped AND attgenerated='' ORDER BY attnum",
            [relation_id],
        )
        if r[0] not in excluded
    ] != [(c.name, c.type_oid, c.typmod) for c in columns]:
        return "changed its columns"
    return None


def refusal(pg, config, relation_id):
    """The start's source checks, after the core's own: why an append snapshot can't
    start, or None."""
    why = source_refusal(pg, config, relation_id)
    if why:
        return why
    size = query(pg, "SELECT pg_table_size(%s)", [relation_id])[0][0]
    if size > config.append_snapshot_max_bytes:
        return (
            f"is {size} bytes, over the append snapshot limit {config.append_snapshot_max_bytes}"
            " (CDC_APPEND_SNAPSHOT_MAX_BYTES): use start-from-log, or raise the limit"
        )
    if int(query(pg, "SHOW server_version_num")[0][0]) < 170000:
        threshold = query(pg, "SHOW old_snapshot_threshold")[0][0]
        if threshold not in ("-1", "-1min"):
            return f"needs old_snapshot_threshold=-1 (it is {threshold}), or use start-from-log"
    # Capability is probed, never read from pg_roles (managed providers).
    # The probe briefly takes a walsender of its own.
    try:
        connect(config, replication=True, keepalive=True).close()
    except psycopg2.Error as exc:
        return connect_refusal(exc)
    free = query(
        pg,
        "SELECT least(current_setting('max_replication_slots')::int-(SELECT count(*) FROM "
        "pg_replication_slots),current_setting('max_wal_senders')::int-(SELECT count(*) "
        "FROM pg_stat_replication))",
    )[0][0]
    return None if free > 0 else "no free replication slot or walsender; retry later"


# The export -------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Export:
    """An exported snapshot: its consistent point C (an int) and its name."""

    lsn: int
    name: str


def replication(config):
    """The export's replication connection; a failure raises SnapshotRefused with
    connect_refusal's text."""
    try:
        return connect(config, replication=True, keepalive=True)
    except psycopg2.Error as exc:
        raise SnapshotRefused(connect_refusal(exc)) from exc


def export_primary(repl, slot, wait):
    """CREATE_REPLICATION_SLOT under an idempotent cancel timer: Export(C, snapshot)."""
    done = threading.Event()
    timer = threading.Timer(max(wait, 0.1), lambda: done.is_set() or repl.cancel())
    timer.daemon = True
    timer.start()
    try:
        with repl.cursor() as cur:
            cur.execute(
                f"CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
            )
            _, point, snapshot, _ = cur.fetchone()
    except errors.QueryCanceled as exc:
        raise SnapshotRefused(
            f"a long-running source transaction delayed the snapshot past {int(wait)} s "
            "(see pg_stat_activity and pg_prepared_xacts); retry later"
        ) from exc
    except errors.InsufficientPrivilege as exc:
        raise SnapshotRefused(CAPABILITY) from exc
    except (errors.ConfigurationLimitExceeded, errors.ObjectNotInPrerequisiteState) as exc:
        raise SnapshotRefused(
            f"the server refused the snapshot's slot ({type(exc).__name__}): no free "
            "replication slot or walsender, or a setting it needs; retry later"
        ) from exc
    finally:
        done.set()
        timer.cancel()
    return Export(lsn_int(point), snapshot)


def export_standby(config, repl, slot, wait):
    """CREATE_REPLICATION_SLOT … TEMPORARY … EXPORT_SNAPSHOT on the standby, bounded (review
    M1, never a socket close): the CancelRequest at `wait`, then pg_cancel_backend and
    pg_terminate_backend on the walsender's pid, each a grace later. Returns Export(C,
    snapshot) or raises ExportWaiting; a cancelled creation leaves no slot (spike item 6)."""
    pid, done, fired = repl.get_backend_pid(), threading.Event(), []

    def signal(function):
        con = None
        try:
            con = connect(config)
            query(con, f"SELECT {function}(%s)", [pid])
        except psycopg2.Error:
            pass  # best effort: the next step (or the lease) still bounds it
        finally:
            if con is not None:
                con.close()

    steps = (
        (wait, repl.cancel),
        (wait + ESCALATION_GRACE_SECONDS, lambda: signal("pg_cancel_backend")),
        (wait + 2 * ESCALATION_GRACE_SECONDS, lambda: signal("pg_terminate_backend")),
    )

    def run(step):
        if not done.is_set():
            fired.append(step)
            step()

    timers = [threading.Timer(max(at, 0.1), run, [step]) for at, step in steps]
    for timer in timers:
        timer.daemon = True
        timer.start()
    try:
        with repl.cursor() as cur:
            cur.execute(
                f"CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')"
            )
            _, point, snapshot, _ = cur.fetchone()
        if fired:  # a step fired as it succeeded; the exporter may be dying
            raise ExportWaiting()
    except psycopg2.OperationalError as exc:  # QueryCanceled, or terminated (closed)
        if not fired:
            raise  # not our bound: a real failure
        raise ExportWaiting() from exc
    except psycopg2.errors.InsufficientPrivilege as exc:
        raise SnapshotRefused(CAPABILITY) from exc
    finally:
        done.set()
        for timer in timers:
            timer.cancel()
    return Export(lsn_int(point), snapshot)


# The import -------------------------------------------------------------------------------------


def connect_import(config):
    """The import's session (autocommit: no transaction open yet)."""
    return connect(config, keepalive=True)


def import_snapshot(imp, snapshot):
    """Check the session's formats, then one REPEATABLE READ, read-only transaction (an
    explicit BEGIN, nothing open before it; SERIALIZABLE is refused on a standby) that sets
    the exported snapshot first. Returns the transaction's cursor."""
    check_formats(lambda n: query(imp, "SHOW " + n)[0][0])
    imp.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
    cur = imp.cursor()
    cur.execute("SET TRANSACTION SNAPSHOT %s", [snapshot])
    cur.execute("SET LOCAL idle_in_transaction_session_timeout=0")
    return cur


def replay(cur):
    """A standby import's (in recovery, replay position as an int-able) in its transaction."""
    cur.execute(f"SELECT pg_is_in_recovery(),{current_lsn(STANDBY)}-'0/0'::pg_lsn")
    return cur.fetchone()


def table_size(con, relation_id):
    return query(con, "SELECT pg_table_size(%s)", [relation_id])[0][0]


def server(con):
    """Which server `con` reached (SERVER's row)."""
    return query(con, SERVER)[0]


def guarded(imp, check, relation):
    """row_security.guarded_read over the copy: the checks run on `check` (the same server,
    autocommit: current catalogs), not on the import's older snapshot."""
    return row_security.guarded_read(imp, check, *relation)


# The rows ---------------------------------------------------------------------------------------


@contextmanager
def open_rows(imp, columns, schema, name):
    """The copy's server-side cursor over the table's rows (each column's text), executed
    inside its `with`, as before: the caller fetches it in batches."""
    select = sql.SQL(",").join(sql.SQL("{}::text").format(sql.Identifier(c.name)) for c in columns)
    with imp.cursor(name=f"cdc_snap_{uuid.uuid4().hex}") as rows_cur:
        rows_cur.execute(
            sql.SQL("SELECT {} FROM ONLY {}").format(select, sql.Identifier(schema, name))
        )
        yield rows_cur


def batch_timeout(cur, seconds):
    """A batch's FETCHes run under this statement timeout (the import's transaction)."""
    cur.execute(f"SET LOCAL statement_timeout={int(seconds * 1000)}")
