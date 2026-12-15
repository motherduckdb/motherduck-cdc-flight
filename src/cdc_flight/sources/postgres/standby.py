"""Replica capture: preflight's checks and provisioning for a source
that is a physical standby (CDC_HEARTBEAT_WRITER=external).

Imported by preflight.check only in external mode (and by bootstrap and the CLI), so
commands that never run a preflight (table-membership) don't load it.
"""

import re
from datetime import datetime

import psycopg2
import psycopg2.errors

from cdc_flight.core.errors import SlotUnusable
from cdc_flight.sources.postgres import capture
from cdc_flight.sources.postgres.connect import STATEMENT_TIMEOUT, PreflightError, is_aurora, query
from cdc_flight.sources.postgres.positions import STANDBY
from cdc_flight.sources.postgres.preflight import sql_name, sql_table

# Hostname parts of RDS/Aurora endpoints that aren't one instance's (reader, cluster,
# custom cluster, RDS Proxy): only these are refused.
RDS_NOT_AN_INSTANCE = (".cluster-ro-", ".cluster-custom-", ".cluster-", ".proxy-")


def endpoint_refusal(host):
    """Why an external-mode host isn't a single standby's own endpoint, or None."""
    lowered = host.lower()
    if lowered.endswith(".rds.amazonaws.com") and any(
        part in lowered for part in RDS_NOT_AN_INSTANCE
    ):
        return (
            "a standby source needs one replica instance's own endpoint (an RDS read replica, "
            "or a Multi-AZ DB cluster's reader instance), not a cluster, reader or proxy "
            "endpoint, which may move to another instance. For Aurora, "
            "use the cluster (writer) endpoint in primary mode: Aurora readers don't support "
            "logical decoding"
        )
    return None


AURORA_READER = (
    "Aurora readers don't support logical decoding: capture from the cluster (writer) "
    "endpoint in primary mode"
)


def in_recovery(con):
    return bool(query(con, "SELECT pg_is_in_recovery()")[0][0])


# Report mode (the Setup Flight's check) on a read replica: the approved owner texts, verbatim.
# The host answered is a primary (check's `replica` item): a wrong answer, so setup goes back to
# the answers.
PRIMARY_GIVEN = (
    "This host is a primary. In replica mode the host is the read replica's own instance endpoint."
)
# The heartbeat row is missing, or didn't change within the re-read (check's `heartbeat` item).
HEARTBEAT_STALE = (
    "The heartbeat job on the primary hasn't written in the last 3 minutes, or the read replica "
    "isn't replaying. Check `SELECT jobname, active FROM cron.job;` on the primary, as the admin "
    "that ran the setup script, then run check again."
)
# No heartbeat table on the replica, or the role can't read it (approved 2026-12-15): the script's
# to run (again), not the job's.
HEARTBEAT_MISSING = (
    "The read replica has no heartbeat table {heartbeat} that this source's database role can "
    "read. The setup script creates it on the primary and grants the role SELECT on it. Have the "
    "DBA run the setup script on the primary again (it's safe to re-run), then run check again."
)
# The heartbeat changed within the re-read, but its time is still off the replica's clock.
CLOCK_SKEW = (
    "The heartbeat job on the primary is running: its row on the read replica changed within "
    "{wait:g} seconds. But its time differs from the read replica's clock by {seconds} seconds, so "
    "the primary's and the read replica's clocks may differ, or the read replica replays that "
    "far behind. Setup can go on. If the clocks differ, the heartbeat age the operations Dive "
    "shows for this source is off by the same amount."
)

# The heartbeat marker's two forms, matched exactly (never the server's DateStyle-dependent cast):
# the setup script's job writes UTC ISO 8601 with a "Z"; a manual setup's job writes
# clock_timestamp()::text, which under the default ISO DateStyle reads "2026-12-15
# 19:38:21.123456+00". Anything else (another DateStyle) is unknown, never stale or fresh.
_MARKER_UTC = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z")
_MARKER_ISO_TEXT = re.compile(
    r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?[+-]\d{2}(:\d{2}){0,2}"
)


def marker_time(text):
    """The heartbeat marker as an aware datetime, or None when it isn't one of its two forms."""
    if not isinstance(text, str):
        return None
    text = text.strip()
    if _MARKER_UTC.fullmatch(text):
        text = text[:-1] + "+00:00"
    elif _MARKER_ISO_TEXT.fullmatch(text):
        stamp, sign, offset = re.match(r"(.*?)([+-])([\d:]+)$", text).groups()
        hours, _, rest = offset.partition(":")
        text = f"{stamp.replace(' ', 'T')}{sign}{hours}:{rest or '00'}"
    else:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


# A marker up to this far in the future counts as fresh: two synchronized clocks still differ by
# milliseconds, and a just-replayed marker can read a little ahead of the replica's clock.
FUTURE_TOLERANCE_S = 5


def heartbeat_item(con, config, *, sleep):
    """check's `heartbeat` item on a read replica: the row `external:<source>` must be younger
    than 3 heartbeat intervals by the replica's clock. A missing row, or a marker too old, in the
    future or unparseable, is read again one interval plus 15 s later (replay lag can't fail it):
    changed means the job runs, so the item passes (with CLOCK_SKEW when its time is still off);
    unchanged means stale. Returns (item, text or None, warning or None).

    A missing table, or no SELECT on it, is `missing` with HEARTBEAT_MISSING and no wait: the
    script is the fix, not the job.
    `sleep=None` (the host isn't a read replica: setup goes back to the answers) skips the wait
    and re-reads at once."""
    interval = config.heartbeat_interval_seconds
    limit, wait = 3 * interval, interval + 15
    heartbeat = query(con, "SELECT to_regclass(%s)::oid", [config.heartbeat])[0][0]
    if (
        not heartbeat
        or not query(con, "SELECT has_table_privilege(%s,'SELECT')", [heartbeat])[0][0]
    ):
        text = HEARTBEAT_MISSING.format(heartbeat=config.heartbeat)
        return dict(id="heartbeat", ok=False, value="missing"), text, None
    statement = f"SELECT marker,clock_timestamp() FROM {sql_table(config.heartbeat)} WHERE id=%s"
    key = [f"external:{config.source_id}"]

    def read():
        rows = query(con, statement, key)
        return rows[0] if rows else (None, None)

    def age(marker, now):
        at = marker_time(marker)
        return None if at is None else (now - at).total_seconds()

    def fresh(seconds):
        return seconds is not None and -FUTURE_TOLERANCE_S <= seconds < limit

    marker, now = read()
    if marker is not None and fresh(age(marker, now)):
        return dict(id="heartbeat", ok=True, value="fresh"), None, None
    if sleep is not None:
        sleep(wait)
    again, now = read()
    if again is None:
        return dict(id="heartbeat", ok=False, value="missing"), HEARTBEAT_STALE, None
    if again == marker:
        return dict(id="heartbeat", ok=False, value="stale"), HEARTBEAT_STALE, None
    seconds = age(again, now)
    if seconds is None:
        return dict(id="heartbeat", ok=True, value="unknown"), None, None
    if fresh(seconds):
        return dict(id="heartbeat", ok=True, value="fresh"), None, None
    warning = CLOCK_SKEW.format(wait=wait, seconds=round(abs(seconds)))
    return dict(id="heartbeat", ok=True, value="clock_skew"), None, warning


def endpoint_item(con, host, reached):
    """check's `endpoint` item on a read replica: today's endpoint refusals as one item. Returns
    (item, text or None, warning or None): the text says what's wrong with the host answered."""
    why = endpoint_refusal(host)
    if why is None and aurora_reader(con):
        why = AURORA_READER
    warning = None
    if why is None:
        here = tuple(query(con, "SELECT host(inet_server_addr()),inet_server_port()")[0])
        if here[0] is None or reached is None or reached[0] is None:
            warning = "the replication and SQL sessions' server address is unverified"
        elif here != tuple(reached):
            why = (
                "the replication and SQL sessions reached different servers; use the standby "
                "instance's own endpoint"
            )
    return dict(id="endpoint", ok=why is None, value=None), why, warning


def aurora_reader(con):
    """Whether `con` is on an Aurora reader instance: in recovery, on Aurora
    (pg_connect.is_aurora). An instance endpoint reaches one past endpoint_refusal, and
    Aurora turns logical replication off on every reader at each start, so "set
    wal_level=logical" would send the owner the wrong way."""
    return in_recovery(con) and is_aurora(con)


class WaitingForPrimary(PreflightError):
    """Creating a slot on a standby waits for the primary to log a standby snapshot; the
    bounded wait ran out. Retryable: nothing is registered (status waiting_for_primary)."""


def waiting_message(config):
    return (
        f"the replication slot {config.slot} was not created within "
        f"{config.slot_wait_seconds:g} s: a slot on a standby waits for the primary to log a "
        "standby snapshot. Check the heartbeat job is running on the primary, or ask the "
        "DBA to run SELECT pg_log_standby_snapshot(); on the primary, which helps only once "
        "no transaction is open there. Then retry."
    )


def primary_setup_sql(config, tables):
    """The SQL "to run on the primary" (external mode): the heartbeat table, the
    publication and the heartbeat job. The job's row id is `external:<source>`."""
    heartbeat = sql_table(config.heartbeat)
    listed = ", ".join([*(sql_table(t) for t in tables), heartbeat])
    source = config.source_id.replace("'", "''")
    return (
        "on the primary (the standby replicates it), ask the tables' owner (the DBA) to run:\n"
        f"CREATE TABLE {heartbeat} (id text PRIMARY KEY, marker text NOT NULL);\n"
        f"CREATE PUBLICATION {sql_name(config.publication)} FOR TABLE {listed} "
        "WITH (publish_via_partition_root=true);\n"
        "-- any scheduler; pg_cron shown. One minute is the portable default.\n"
        f"SELECT cron.schedule('md_cdc_heartbeat_{source}', '* * * * *', $$ "
        f"INSERT INTO {heartbeat} (id, marker) VALUES ('external:{source}', "
        "clock_timestamp()::text) ON CONFLICT (id) DO UPDATE SET marker = excluded.marker $$);\n"
        "Grant this role SELECT on the captured tables and the heartbeat (no INSERT or UPDATE)."
    )


def standby_checks(con, version, reached):
    """A standby's prerequisites, read on the standby only; returns warnings."""
    if version < 160000:
        raise PreflightError("capturing from a standby needs PostgreSQL 16 or newer")
    if query(con, "SHOW hot_standby_feedback")[0][0] != "on":
        raise PreflightError(
            "set hot_standby_feedback=on on the standby: without it the primary can remove "
            "catalog rows the slot needs and the slot is invalidated"
        )
    warnings = []
    here = tuple(query(con, "SELECT host(inet_server_addr()),inet_server_port()")[0])
    if here[0] is None or reached[0] is None:
        warnings.append("the replication and SQL sessions' server address is unverified")
    elif here != tuple(reached):
        raise PreflightError(
            "the replication and SQL sessions reached different servers; use the standby "
            "instance's own endpoint"
        )
    if not query(con, "SHOW primary_slot_name")[0][0]:
        warnings.append(
            "primary_slot_name is empty on the standby: without a physical slot upstream the "
            "primary may remove WAL the standby still needs"
        )
    return warnings


def standby_slot_check(con, version, slot):
    """A conflict-invalidated or synced (PG17+) slot on a standby is refused, by
    its columns, never by error text."""
    columns = "conflicting," + ("invalidation_reason,synced" if version >= 170000 else "NULL,NULL")
    conflicting, reason, synced = query(
        con, f"SELECT {columns} FROM pg_replication_slots WHERE slot_name=%s", [slot]
    )[0]
    if synced:
        raise PreflightError(
            f"slot {slot} is a synced failover slot; use a slot name of this source's own"
        )
    if conflicting:
        raise PreflightError(
            f"replication slot {slot} was invalidated by a recovery conflict"
            + (f" ({reason})" if reason else "")
            + "; explicit source resync is required"
        )


def create_standby_slot(con, config):
    """The slot on a standby, under the bounded wait (CDC_SLOT_WAIT_SECONDS): a timeout
    raises WaitingForPrimary. A cancelled creation leaves no slot (it is ephemeral until
    it completes)."""
    # On an autocommit connection (pg_connect.connect) a cancelled statement
    # leaves no aborted transaction, so the SET in `finally` can run.
    if not con.autocommit:
        raise RuntimeError("create_standby_slot needs an autocommit connection")
    query(con, f"SET statement_timeout='{int(config.slot_wait_seconds * 1000)}ms'")
    try:
        capture.create_slot(con, config.slot, publication=config.publication, role=STANDBY)
    except SlotUnusable as exc:
        raise PreflightError(str(exc)) from None
    except psycopg2.errors.QueryCanceled as exc:
        raise WaitingForPrimary(waiting_message(config)) from exc
    except psycopg2.errors.DuplicateObject as exc:
        raise PreflightError(
            f"slot {config.slot} was created concurrently by another run; retry"
        ) from exc
    finally:
        query(con, f"SET statement_timeout='{STATEMENT_TIMEOUT}'")


def adopted_slot_warning(config):
    """A slot found at a first registration in external mode was left by an earlier,
    abandoned attempt (or made by someone else): reused, never owned."""
    return (
        f"reusing the existing slot {config.slot} on the standby, not created by this "
        "registration (an earlier attempt that stopped before registering, or someone "
        "else's): delete-source won't drop it. Through hot_standby_feedback it holds back "
        "catalog_xmin on the primary while it exists. If it isn't wanted, drop it on the "
        f"standby: SELECT pg_drop_replication_slot('{config.slot}');"
    )
