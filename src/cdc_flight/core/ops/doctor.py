"""`cdc-flight-doctor`'s checks: one source's state, read from MotherDuck alone, as a list of
results (docs/operations.md). No alert rule is repeated here: the alerts view's rows are the
findings. Changes nothing: it queries through `read`."""

import os
from dataclasses import asdict, dataclass, field

import duckdb

from cdc_flight import alert_rules, alert_view
from cdc_flight.core.backfill import queue_spec
from cdc_flight.core.ops import ops, releases
from cdc_flight.core.runtime.config import DEFAULT_DATABASE, quoted

OK, NOTE, PROBLEM, UNCHECKED = "ok", "note", "problem", "unchecked"
# The order the report prints in.
ORDER = (PROBLEM, NOTE, UNCHECKED, OK)
HEARTBEAT_STALE_S = 15 * 60
# Tables whose rows make a source known: the alerts view's set, plus the label and tombstone rows.
SOURCE_TABLES = (
    "ingest_status",
    "apply_status",
    "flights",
    "compaction_status",
    "sources",
    "deleted_sources",
)
# (check id, label, table, the run's own rows, its STATUS_HEALTH writer)
RUNS = (
    ("last_ingest_run", "ingest", "ingest_runs", "", "ingest"),
    ("last_apply_run", "apply", "apply_runs", " AND table_name IS NULL", "apply"),
    ("last_backfill_run", "backfill", "backfill_runs", "", "backfill"),
    ("last_compaction_run", "compaction", "compaction_status", "", "compaction"),
    ("last_preflight_run", "preflight", "preflight_status", "", None),
)
# Preflight has no STATUS_HEALTH entry (the view raises nothing on it).
PREFLIGHT_HEALTH = {"ready": "ok", "failed": "failed", "waiting_for_primary": "attention"}
# Why a backfill run failed (backfill_runs.reason, core/backfill/reasons.py): what to say, and
# whether a later run may succeed with nothing changed. A test holds the keys.
RUN_REASONS = {
    "stalled": ("neither the copy nor ingest moved", True),
    "waiting": ("ingest moved and the copy didn't", True),
    "trigger_failed": ("it couldn't start the next run", True),
    "busy": ("another run held a lease, or a write conflicted", True),
    "fence_lost": ("another run took over", True),
    "infra": ("MotherDuck or the source database, or the connection to it, failed", True),
    "generation_failed": ("the copy failed", False),
    "refused": ("the table can't be copied as it is", False),
    "config": ("a setting is wrong", False),
    "source_deleted": ("the source has been deleted", False),
    "error": ("an unexpected error", False),
}
# How a queued rebuild's state reads, in the order they are listed.
REQUEST_STATES = {
    "blocked": "blocked",
    "running": "running",
    "retry_wait": "waiting to retry",
    "cancelling": "being cancelled",
    "queued": "queued",
}
# How an unchecked line names its check.
NAMES = {
    "alerts": "open alerts",
    "muted_rules": "muted or disabled alert rules",
    "notifier": "the notifier Flight",
    "flights": "the deployed Flights",
    **{run[0]: f"the newest {run[1]} run" for run in RUNS},
    "tables": "table states",
    "rebuilds": "table rebuilds",
    "queue": "the rebuild queue",
    "release_levels": "release levels",
}
# (who waits, the level every log reader needs)
FEATURES = (
    ("column exclusion", releases.EXCLUSION),
    ("the default replica identity for tables with large values", releases.IDENTITY_DEFAULT),
    ("soft deletes", releases.SOFT_DELETES),
    ("following type widenings and table renames", releases.SCHEMA_FOLLOW),
    ("retrying a newly added table's first copy", releases.FIRST_COPY_INTENT),
)
NOT_CHECKED = (
    "anything on PostgreSQL itself: this report is as old as each Flight's last run",
    "differences from your deploy file (`cdc-flight-deploy` without --apply shows those)",
    "whether your alert channels receive messages, beyond the notifier's own alerts",
)


@dataclass
class Check:
    id: str
    state: str
    summary: str
    next_step: str | None = None
    details: list = field(default_factory=list)


class ReadOnlyError(Exception):
    """A statement that isn't one SELECT."""


def read(con, sql, params=()):
    """How the checks query: exactly one SELECT statement, as DuckDB parses it (so
    `WITH ... DELETE` and `SELECT 1; INSERT ...` are refused). Rows as dicts. It covers
    statement types, not functions with effects. The one query outside it is
    alert_view.installed_version's own fixed SELECT."""
    statements = duckdb.extract_statements(sql)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ReadOnlyError("cdc-flight-doctor runs only single SELECT statements")
    cursor = con.execute(sql, list(params))
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def age(seconds):
    if seconds is None:
        return "at an unknown time"
    seconds = max(0, seconds)
    for size, unit in ((86400, "d"), (3600, "h"), (60, "min")):
        if seconds >= size:
            return f"{int(seconds // size)} {unit} ago"
    return f"{int(seconds)} s ago"


class Source:
    """One source's rows in one database's `main` schema. A table that doesn't exist has no
    rows (its writer never ran); a read that fails raises."""

    def __init__(self, con, source, database, ops_database):
        self.con, self.source, self.database = con, source, database
        self.ops = f"{quoted(ops_database)}.main."
        self.ops_database = ops_database
        self._tables = None

    def has(self, table):
        if self._tables is None:
            self._tables = {
                r["table_name"]
                for r in read(
                    self.con,
                    "SELECT table_name FROM duckdb_tables() WHERE database_name = ? "
                    "AND schema_name = 'main'",
                    [self.ops_database],
                )
            }
        return table in self._tables

    def rows(self, table, select, where="source_id = ?", params=None, tail=""):
        if not self.has(table):
            return []
        return read(
            self.con,
            f"SELECT {select} FROM {self.ops}{table} WHERE {where} {tail}",
            [self.source] if params is None else params,
        )


def seconds_since(column):
    return f"epoch(current_timestamp) - epoch({column})"


def known_source(src):
    """(known, deleted, unreadable table names)."""
    known, deleted, unreadable = False, False, []
    for table in SOURCE_TABLES:
        try:
            if not src.rows(table, "1 AS one", tail="LIMIT 1"):
                continue
            known = True
            if table == "deleted_sources":
                deleted = True
            elif table == "ingest_status":
                deleted |= bool(
                    src.rows(
                        table,
                        "1 AS one",
                        where="source_id = ? AND lifecycle = 'deleting_or_deleted'",
                    )
                )
        except ReadOnlyError:
            raise
        except Exception as exc:
            unreadable.append(f"{table} ({type(exc).__name__})")
    return known, deleted, unreadable


def check_alerts(src):
    have = alert_view.installed_version(src.con, src.ops_database)
    if have is None:
        return [
            Check(
                "alerts",
                UNCHECKED,
                "there is no alerts view in the database " + src.ops_database,
                "deploy the notifier Flight (alerting.md)",
            )
        ]
    out = []
    if have < alert_view.VERSION:
        out.append(
            Check(
                "alerts_view",
                UNCHECKED,
                f"the alerts view is version {have}, older than this package's "
                f"{alert_view.VERSION}: its newer rules were not checked",
                "redeploy the notifier Flight from this release",
            )
        )
    elif have > alert_view.VERSION:
        out.append(
            Check(
                "alerts_view",
                NOTE,
                f"the alerts view is version {have}, newer than this package's "
                f"{alert_view.VERSION}",
                "upgrade this package to match your Flights",
            )
        )
    rows = read(
        src.con,
        "SELECT source_id, rule, severity, table_name, message, action "
        f"FROM {src.ops}{alert_view.VIEW} WHERE source_id IN (?, '*') "
        "ORDER BY rule, table_name",
        [src.source],
    )
    rows.sort(key=lambda row: alert_view.SEVERITY_RANK[row["severity"]])
    for row in rows:
        state = NOTE if row["severity"] == alert_rules.DIGEST else PROBLEM
        out.append(
            Check(
                f"alert:{row['rule']}",
                state,
                f"{row['severity']} alert {row['rule']}: {row['message']}",
                row["action"],
                [dict(table=row["table_name"])] if row["table_name"] else [],
            )
        )
    if not rows:
        out.append(Check("alerts", OK, "the alerts view shows no open alerts"))
    return out


def check_muted(src):
    rows = src.rows(
        "alert_settings",
        "rule, enabled, muted_until > current_timestamp AS muted",
        where="source_id IN (?, '*') AND (NOT coalesce(enabled, true) "
        "OR muted_until > current_timestamp)",
        tail="ORDER BY rule",
    )
    if not rows:
        return []
    names = sorted(
        {("every rule" if r["rule"] == "*" else r["rule"])
         + (" (muted)" if r["muted"] else " (disabled)") for r in rows}
    )  # fmt: skip
    return [
        Check(
            "muted_rules",
            NOTE,
            "alerts that can't show because they are muted or disabled: " + ", ".join(names),
            "change [alerts] in your deploy file to see them",
        )
    ]


def check_notifier(src):
    deployed = src.rows(
        "flights", "interval_s", where="source_id = '*' AND command = 'notify'", params=[]
    )
    if not deployed:
        return [
            Check(
                "notifier",
                NOTE,
                "no notifier Flight is recorded, so nothing sends these alerts",
                "deploy it with `cdc-flight-deploy notifier <file>` (alerting.md)",
            )
        ]
    beat = src.rows(
        "alerts_heartbeat",
        f"{seconds_since('evaluated_at')} AS age_s",
        where="id IS NOT NULL",
        params=[],
        tail="ORDER BY evaluated_at DESC LIMIT 1",
    )
    age_s = beat[0]["age_s"] if beat else None
    interval_s = deployed[0]["interval_s"]  # NULL: an uneven schedule
    stale_s = max(HEARTBEAT_STALE_S, 3 * (interval_s or 0))
    if age_s is None:
        summary, state = "the notifier Flight never evaluated the alerts", PROBLEM
    else:
        summary = f"the notifier Flight last evaluated the alerts {age(age_s)}"
        state = OK if age_s <= stale_s else PROBLEM if interval_s else NOTE
    step = None if state == OK else "open the notifier Flight's runs in MotherDuck"
    return [Check("notifier", state, summary, step)]


def check_flights(src):
    """Each Flight the last deploys recorded for this source (and the notifier), against what
    MotherDuck reports for it now. Reads only the fields it compares; never a Flight's source."""
    rows = src.rows(
        "flights",
        "command, flight_id, flight_version, schedule, written_by",
        where="source_id = ? OR (source_id = '*' AND command = 'notify')",
        tail="ORDER BY command",
    )
    if not rows:
        return [Check("flights", NOTE, "no deployed Flight is recorded for this source")]
    me = read(src.con, "SELECT username FROM md_user_info()")[0]["username"]
    out = []
    for row in rows:
        label = "notifier" if row["command"] == "notify" else row["command"]
        try:
            out += check_flight(src, row, label, me)
        except ReadOnlyError:
            raise
        except Exception as exc:
            out.append(
                Check(
                    f"flight:{label}",
                    UNCHECKED,
                    f"the {label} Flight could not be checked ({type(exc).__name__})",
                )
            )
    if not out:
        out.append(
            Check("flights", OK, f"every deployed Flight matches its last deploy ({len(rows)})")
        )
    return out


def check_flight(src, row, label, me):
    kind = "notifier" if row["command"] == "notify" else "flights"
    step = f"run `cdc-flight-deploy {kind} <file>` to see the differences, then apply that plan"
    flight_id = row["flight_id"]
    try:
        found = read(
            src.con,
            "SELECT current_version, schedule_cron, schedule_status::VARCHAR AS schedule_status, "
            "status::VARCHAR AS status FROM MD_GET_FLIGHT(flight_id := ?::UUID)",
            [flight_id],
        )
    except duckdb.CatalogException:  # MotherDuck's answer for an unknown id
        found = []
    if not found:
        if row["written_by"] != me:
            return [
                Check(
                    f"flight:{label}",
                    UNCHECKED,
                    f"the {label} Flight can't be seen with this token: another user deployed it, "
                    "so it may be theirs or deleted",
                    "run this command with the Flight owner's token",
                )
            ]
        return [
            Check(
                f"flight:{label}",
                PROBLEM,
                f"the {label} Flight is not found: it was deleted after its last deploy",
                step,
            )
        ]
    live = found[0]
    differs = []
    if str(live["status"]) != "ACTIVE":
        differs.append(f"its status is {live['status']}")
    version = int(live["current_version"])
    if row["flight_version"] is not None and version != row["flight_version"]:
        differs.append(f"it was changed (version {version}, deployed {row['flight_version']})")
    # A disabled schedule keeps its cron: only an ACTIVE one runs.
    cron = live["schedule_cron"] if str(live["schedule_status"]) == "ACTIVE" else None
    if row["schedule"] is not None and (cron or "none") != row["schedule"]:
        differs.append(f"its schedule is {cron or 'none'}, deployed {row['schedule']}")
    config = dict(
        read(
            src.con,
            "SELECT config FROM MD_GET_FLIGHT_VERSION(flight_id := ?::UUID, "
            "version_number := ?::UINTEGER)",
            [flight_id, version],
        )[0]["config"]
        or {}
    )
    # A key set to "" means the default; a Flight without the key doesn't use it.
    source = config.get("CDC_SOURCE_ID", src.source)
    if source != src.source:
        differs.append(f"its source is {source}, not {src.source}")
    out = []
    if differs:
        out.append(
            Check(
                f"flight:{label}",
                PROBLEM,
                f"the {label} Flight differs from its last deploy: " + "; ".join(differs),
                step,
            )
        )
    # A database that isn't the one this report read is usually this command's arguments, not a
    # change to the Flight, so it's its own line.
    for key, default, read_from, what, option in (
        ("CDC_DATABASE", DEFAULT_DATABASE, src.database, "change-log", "--database"),
        ("CDC_OPS_DATABASE", ops.DATABASE, src.ops_database, "status", "--ops-database"),
    ):
        value = (config.get(key) or default) if key in config else read_from
        if value != read_from:
            out.append(
                Check(
                    f"flight_{what.replace('-', '_')}_database:{label}",
                    UNCHECKED,
                    f"the {label} Flight uses the {what} database {value}, but this report "
                    f"read {read_from}",
                    f"run this command again with {option} {value}",
                )
            )
    return out


def check_run(src, check_id, label, table, own, writer):
    health = alert_rules.STATUS_HEALTH.get(writer, PREFLIGHT_HEALTH)
    rows = src.rows(
        table,
        f"status, {seconds_since('written_at')} AS age_s",
        where=f"source_id = ? AND coalesce(status, '') <> 'busy'{own}",
        tail="ORDER BY written_at DESC LIMIT 1",
    )
    if not rows:
        return [Check(check_id, NOTE, f"no {label} run is recorded")]
    status, when = rows[0]["status"], age(rows[0]["age_s"])
    state = {"ok": OK, "failed": PROBLEM}.get(health.get(status), NOTE)
    why = run_reason(src, own) if table == "backfill_runs" else None
    # Only a preflight run rewrites preflight_status: a later successful ingest outdates it.
    if writer is None and state == PROBLEM and ingest_succeeded_within(src, rows[0]["age_s"]):
        state = NOTE
    return [
        Check(
            check_id,
            state,
            f"the newest {label} run: {status}, {when}" + (f": {why[0]}" if why else ""),
            run_next_step(label, state, why),
        )
    ]


def run_next_step(label, state, why):
    if state != PROBLEM:
        return None
    step = f"open the {label} Flight's run log"
    return f"a later run may succeed; if it fails again, {step}" if why and why[1] else step


def run_reason(src, own):
    """RUN_REASONS' entry for the newest backfill run that did anything, or None: an ops
    database from before the column, a run that didn't fail, or a reason this release doesn't know."""
    if not read(
        src.con,
        "SELECT 1 AS one FROM duckdb_columns() WHERE database_name = ? AND schema_name = 'main' "
        "AND table_name = 'backfill_runs' AND column_name = 'reason'",
        [src.ops_database],
    ):
        return None
    rows = src.rows(
        "backfill_runs",
        "reason",
        where=f"source_id = ? AND coalesce(status, '') <> 'busy'{own}",
        tail="ORDER BY written_at DESC LIMIT 1",
    )
    return RUN_REASONS.get(rows[0]["reason"]) if rows else None


def queue_in_use(src):
    """queue.enabled's rule, read with a SELECT: the backfill and apply Flights both record a
    release that has the rebuild queue."""
    # Asked first: DuckDB reads a missing table named like a Python object as that object.
    if not read(
        src.con,
        "SELECT 1 AS one FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? "
        "AND table_name = 'releases'",
        [src.database, src.source],
    ):
        return False  # no release has stamped this source
    table = f"{quoted(src.database)}.{quoted(src.source)}.releases"
    return read(src.con, releases.QUEUE_IN_USE_SQL.format(releases=table))[0]["on_queue"]


def mirror_database(source):
    """The source's mirror database, as its Flights name it (BackfillConfig)."""
    return os.getenv("CDC_MIRROR_DATABASE") or f"{source}_mirror"


def worker_heard(src):
    """{table: (last heard from, takeover after)} of the running rebuilds, from the mirror's
    claims and generation leases: a claim takes a request over once both have expired, and
    each is renewed for CLAIM_SECONDS. Empty when the mirror can't be read."""
    cdc = f"{quoted(mirror_database(src.source))}._cdc"
    stamp = "strftime(({}) AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M UTC')"
    last = f"w.until - INTERVAL {queue_spec.CLAIM_SECONDS} SECOND"
    try:
        rows = read(
            src.con,
            f"SELECT w.t, {stamp.format(last)} AS heard, {stamp.format('w.until')} AS takeover "
            "FROM (SELECT r.schema_name || '.' || r.table_name AS t, "
            "greatest(r.claim_expires_at, (SELECT max(g.expires_at) FROM "
            f"{cdc}.generations g WHERE g.relation_id = r.relation_id "
            "AND g.state IN ('snapshotting', 'catching_up'))) AS until "
            f"FROM {cdc}.backfill_requests r WHERE r.state = 'running') w "
            "WHERE w.until IS NOT NULL",
        )
    except Exception:  # not attached, or no queue table yet: the line says only "running"
        return {}
    return {r["t"]: (r["heard"], r["takeover"]) for r in rows}


def check_queue(src):
    if not src.has("backfill_requests") or not queue_in_use(src):
        return [Check("queue", OK, "the rebuild queue is not in use for this source")]
    states = ", ".join("?" for _ in REQUEST_STATES)
    rows = src.rows(
        "backfill_requests",
        "table_name, state, reason_code, "
        "strftime(not_before AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M UTC') AS not_before",
        where=f"source_id = ? AND state IN ({states})",
        params=[src.source, *REQUEST_STATES],
        tail="ORDER BY table_name",
    )
    if not rows:
        return [Check("queue", OK, "no table rebuild is queued")]
    order = list(REQUEST_STATES)
    rows.sort(key=lambda r: order.index(r["state"]))
    heard = worker_heard(src) if any(r["state"] == "running" for r in rows) else {}
    listed = []
    for r in rows:
        text = f"{r['table_name']} {REQUEST_STATES[r['state']]}"
        if r["state"] == "blocked":
            why = alert_rules.QUEUE_REASONS.get(r["reason_code"], alert_rules.QUEUE_REASON_UNKNOWN)
            text += f" ({why[0]})"
        elif r["state"] == "retry_wait" and r["not_before"]:
            text += f" (not before {r['not_before']})"
        elif r["state"] == "running" and r["table_name"] in heard:
            last, after = heard[r["table_name"]]
            text += (
                f" (its backfill run was last heard from {last}; if it stays quiet, another "
                f"backfill run can take it over after {after})"
            )
        listed.append(text)
    blocked = any(r["state"] == "blocked" for r in rows)
    return [
        Check(
            "queue",
            NOTE,
            "rebuild queue: " + ", ".join(listed),
            "the operations Dive shows what to do for a blocked table" if blocked else None,
            rows,
        )
    ]


def ingest_succeeded_within(src, seconds):
    good = [s for s, health in alert_rules.STATUS_HEALTH["ingest"].items() if health == "ok"]
    good.remove("busy")  # a busy run did nothing
    good.remove("conflict")
    marks = ", ".join("?" for _ in good)
    return bool(
        src.rows(
            "ingest_runs",
            "1 AS one",
            where=f"source_id = ? AND status IN ({marks}) AND {seconds_since('written_at')} < ?",
            params=[src.source, *good, seconds],
            tail="LIMIT 1",
        )
    )


def check_tables(src):
    """The current rows of apply_status by the alerts view's rule (its `apply_cur` and
    `counted`): rows the newest apply run wrote or later, without removed and unmanaged ones."""
    if not src.has("apply_status"):
        return [Check("tables", NOTE, "no table has been applied yet")]
    newest = src.rows(
        "apply_runs",
        "arg_max(run_id, written_at) AS run_id",
        where="source_id = ? AND table_name IS NULL",
    )
    run_id = newest[0]["run_id"] if newest else None
    where, params = "source_id = ?", [src.source]
    if run_id is not None:
        where += (
            f" AND as_of >= (SELECT max(b.as_of) FROM {src.ops}apply_status b "
            "WHERE b.source_id = ? AND b.run_id = ?)"
        )
        params += [src.source, run_id]
    where += " AND coalesce(hold_code, '') NOT IN ('removed', 'unmanaged') AND state <> 'removed'"
    rows = src.rows(
        "apply_status", "table_name, state, hold_code", where, params, "ORDER BY table_name"
    )
    waiting = [r for r in rows if r["state"] != "live"]
    if not rows:
        return [Check("tables", NOTE, "no table is recorded in the newest apply run")]
    if not waiting:
        return [Check("tables", OK, f"every table is live ({len(rows)})")]
    listed = ", ".join(
        f"{r['table_name']} {r['state']}" + (f" ({r['hold_code']})" if r["hold_code"] else "")
        for r in waiting
    )
    return [
        Check(
            "tables",
            NOTE,
            f"{len(waiting)} of {len(rows)} tables are not live: {listed}",
            "the operations Dive shows each table's next step",
            waiting,
        )
    ]


def check_rebuilds(src):
    rows = src.rows(
        "backfill_status",
        "table_name, state, chunks, chunks_total",
        where="source_id = ?",
        tail="QUALIFY row_number() OVER (PARTITION BY table_name ORDER BY created_at DESC) = 1 "
        "ORDER BY table_name",
    )
    active = [r for r in rows if r["state"] in alert_view.ACTIVE_GENERATION]
    if not active:
        return [Check("rebuilds", OK, "no table is being rebuilt")]
    listed = ", ".join(
        f"{r['table_name']} {r['state']}"
        + (f" (chunk {r['chunks']} of about {r['chunks_total']})" if r["chunks_total"] else "")
        for r in active
    )
    return [Check("rebuilds", NOTE, f"tables being rebuilt: {listed}", details=active)]


def expected_levels(src, levels_of):
    """{command: (level, release)} a redeploy of the source's own release would record, from
    the pin each Flight was last deployed at. `levels_of(package)` gives a release's levels,
    or None when this tool can't know them (a commit pin, an unknown release): those commands
    get (None, package). Without `levels_of`, and for a command with no recorded pin, this
    package's level."""
    pins = {}
    if levels_of is not None:
        pins = {
            r["command"]: r["package"]
            for r in src.rows("flights", "command, package")
            if r["package"]
        }
    found = {}
    for command in releases.LOG_READERS:
        # One source's Flights deploy from one file: a command with no recorded pin (opted
        # out, or never registered) has its apply's, else its ingest's.
        package = pins.get(command) or pins.get("apply") or pins.get("ingest")
        if package is None:
            found[command] = (releases.STAMP[command], None)
            continue
        levels = levels_of(package)
        found[command] = (None if levels is None else levels.get(command), package)
    return found


def check_releases(src, levels_of=None):
    rows = read(
        src.con,
        "SELECT command AS c, keyless_guard AS g, not_deployed_by AS n "
        f"FROM {quoted(src.database)}.{quoted(src.source)}.releases",
    )
    by_command = {r["c"]: r for r in rows}
    expected = expected_levels(src, levels_of)
    old, unjudged = [], set()
    for command in releases.LOG_READERS:
        row = by_command.get(command)
        level, package = expected[command]
        if row is None or (row["g"] is None and row["n"] is None):
            old.append(f"{command} (no level recorded)")
        elif level is None:
            unjudged |= {package} if package else set()
        elif row["g"] is not None and row["g"] < level:
            old.append(f"{command} (level {row['g']})")
    # The source runs a release other than this package's (only known with `levels_of`).
    other = any(level not in (None, releases.STAMP[c]) for c, (level, _) in expected.items())
    waiting = [name for name, level in FEATURES if not releases.log_readers_at(rows, level)]
    until = "they are upgraded to this package's release" if other else "they run this release"
    not_yet = f". Not available until {until}: " + ", ".join(waiting) if waiting else ""
    whose = "the release they're deployed at" if other else "this package"
    if old:
        summary = (
            "Flights below the level of the release they're deployed at: "
            if other
            else f"Flights below this package's release level {releases.STAMP['apply']}: "
        )
        summary += ", ".join(old) + not_yet
        step = (
            "redeploy this source's Flights (upgrading.md)"
            if other
            else "redeploy this source's Flights from this release (upgrading.md)"
        )
        return [Check("release_levels", NOTE, summary, step, old)]
    if unjudged:
        pins = ", ".join(sorted(p[:12] for p in unjudged))
        summary = f"release levels not judged: this package doesn't know those of {pins}"
        return [Check("release_levels", NOTE, summary + not_yet)]
    if other:
        summary = f"every Flight records the level of {whose}, or a newer one{not_yet}"
        step = "upgrade the source (upgrading.md)" if waiting else None
        return [Check("release_levels", NOTE if waiting else OK, summary, step)]
    return [
        Check(
            "release_levels",
            OK,
            "every Flight records this package's release level or a newer one",
        )
    ]


def diagnose(con, source, database, ops_database, levels_of=None):
    """Every check for `source` on an open connection that has both databases."""
    src = Source(con, source, database, ops_database)
    known, deleted, unreadable = known_source(src)
    if deleted:
        return [Check("source", NOTE, f"the source {source} has been deleted")]
    if not known and not unreadable:
        raise UnknownSource(source_ids(src))
    checks = []
    if unreadable:
        checks.append(
            Check(
                "source",
                UNCHECKED,
                "could not read every table that lists sources: " + ", ".join(unreadable),
            )
        )
    wanted = [
        ("alerts", lambda: check_alerts(src)),
        ("muted_rules", lambda: check_muted(src)),
        ("notifier", lambda: check_notifier(src)),
        ("flights", lambda: check_flights(src)),
        *((run[0], lambda run=run: check_run(src, *run)) for run in RUNS),
        ("tables", lambda: check_tables(src)),
        ("rebuilds", lambda: check_rebuilds(src)),
        ("queue", lambda: check_queue(src)),
        ("release_levels", lambda: check_releases(src, levels_of)),
    ]
    for check_id, check in wanted:
        try:
            checks += check()
        except ReadOnlyError:
            raise
        except Exception as exc:  # the type only: a message can name a connection
            checks.append(
                Check(
                    check_id,
                    UNCHECKED,
                    f"{NAMES[check_id]} could not be checked ({type(exc).__name__})",
                )
            )
    return checks


class UnknownSource(Exception):
    def __init__(self, known):
        super().__init__(known)
        self.known = known


def source_ids(src):
    found = set()
    for table in SOURCE_TABLES:
        found |= {
            r["source_id"]
            for r in src.rows(table, "DISTINCT source_id", where="source_id <> '*'", params=[])
        }
    return sorted(found)


def exit_code(checks):
    states = {c.state for c in checks}
    return 2 if PROBLEM in states else 3 if UNCHECKED in states else 0


def as_json(source, checks):
    return dict(
        v=1, source=source, checks=[asdict(c) for c in checks], not_checked=list(NOT_CHECKED)
    )


def as_text(source, checks):
    lines = [f"Source {source}"]
    for check in sorted(checks, key=lambda c: ORDER.index(c.state)):
        lines.append(f"  {check.state:<9}  {check.summary}")
        if check.next_step:
            lines.append(f"  {'':<9}  next: {check.next_step}")
    lines.append("Not checked by this command:")
    lines += [f"  - {line}" for line in NOT_CHECKED]
    return "\n".join(lines)
