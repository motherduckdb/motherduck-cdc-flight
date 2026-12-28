"""The operations Dive's queries (dive/queries.snapshot.json, rendered from
dive/src/queries.ts) against a real `cdc_ops` filled by the Flights' own writers on local
stores, read through a connection that has only the `ops` alias attached.

Each runbook diagnosis step (docs/runbooks.md) has one assertion on the field it reads.
"""

import importlib.util
import json
import os
import shutil
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from test_compaction import config as compact_config
from test_expiry import lagging, on, vars_of
from test_phase2 import Harness
from test_table_actions import caught_up_items, lsn_of, poisoned, quarantine

from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log.compact import run_compaction
from cdc_flight.core.ops import ops as flight_ops
from cdc_flight.core.ops import ops_apply, ops_compact, ops_ingest
from cdc_flight.core.ops.ops import write_audit
from cdc_flight.core.runtime.config import BackfillConfig
from cdc_flight.sources.postgres.adapter import PostgresAdapter

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = json.loads((ROOT / "dive" / "queries.snapshot.json").read_text())
SOURCE = SNAPSHOT["source"]
EXAMPLE_RUN = "00000000-0000-4000-8000-000000000000"  # dive/src/queries.ts
EXAMPLE_REQUEST = "dive-example-request"  # dive/src/queries.ts
_spec = importlib.util.spec_from_file_location(
    "deploy_dive", ROOT / "src/cdc_flight/deploy/deploy_dive.py"
)
deploy_dive = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(deploy_dive)
_spec = importlib.util.spec_from_file_location("dive_preview", ROOT / "scripts/dive_preview.py")
dive_preview = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dive_preview)

# cdc_ops.setup comes with the Setup Flight's store. Until the writers'
# schema creates it, every test's cdc_ops gets the same DDL, so the Setup view's query runs
# here too. Remove this once TABLES has "setup" (the store's own DDL then applies).
if "setup" not in deploy_dive.TABLES:
    _create_schema = deploy_dive.create_schema

    def _create_schema_with_setup(con, database="cdc_ops"):
        seen = _create_schema(con, database)
        con.execute(dive_preview.SETUP_DDL.format(db=f"{database}.main."))
        return seen

    deploy_dive.create_schema = _create_schema_with_setup

# The same: a table the Dive reads before the writers' schema has it. Remove with the above.
SETUP_PENDING = set() if "setup" in deploy_dive.TABLES else {"setup"}

LOCAL = pytest.mark.parametrize("stores", ["local"], indirect=True)
# N4: the only table functions a query may use (duckdb_columns: the opsColumns probe only)
TABLE_FUNCTIONS = {"unnest", "range", "duckdb_columns"}


def read(path, name, which="all"):
    """Run one snapshot query on a fresh connection with only `ops` attached."""
    with duckdb.connect() as con:
        con.execute("SET TimeZone='Pacific/Auckland'")  # times must still read as UTC
        con.execute(f"ATTACH '{path}' AS ops (READ_ONLY)")
        cursor = con.execute(SNAPSHOT["queries"][name][which])
        names = [d[0] for d in cursor.description]
        rows = [dict(zip(names, r)) for r in cursor.fetchall()]
    return names, rows


def checked_read(path, name, which):
    columns, rows = read(path, name, which)
    assert columns == SNAPSHOT["queries"][name]["columns"], name
    if which == "source" and name != "sources":
        assert all(row.get("source_id", SOURCE) == SOURCE for row in rows), name
    return rows


def every(path):
    """Every query for both filters: columns as declared; returns {name: all rows}."""
    out = {}
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS ops (READ_ONLY)")
        present = {
            r[0]
            for r in con.execute(
                "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ops'"
            ).fetchall()
        }
    for name in SNAPSHOT["queries"]:
        # A schema the writers built alone has no cdc_ops.setup yet. Remove with SETUP_PENDING.
        if name == "setupStatus" and SETUP_PENDING - present:
            continue
        for which in ("all", "source"):
            rows = checked_read(path, name, which)
            if which == "all" or name == "sources":
                out[name] = rows
    return out


class Ops:
    """A local file attached as `cdc_ops` to the store's connection, detached to read."""

    def __init__(self, h, tmp_path):
        self.h, self.path = h, tmp_path / "cdc_ops.duckdb"
        self.attach()

    def attach(self):
        self.h.store.con.execute(f"ATTACH IF NOT EXISTS '{self.path}' AS cdc_ops")
        return self.h.store.con

    @contextmanager
    def detached(self):
        self.h.store.con.execute("DETACH cdc_ops")
        try:
            yield
        finally:
            self.attach()

    def read(self):
        with self.detached():
            return every(self.path)

    def read_query(self, name):
        with self.detached():
            rows = checked_read(self.path, name, "all")
            checked_read(self.path, name, "source")
        return rows


@pytest.fixture
def scenario(stores, tmp_path):
    """The Phase 2 harness's source (`SOURCE`), with the deploy DDL run on its `cdc_ops`."""
    h = Harness(stores, tmp_path)
    assert h.config.source_id == SOURCE, "dive/src/snapshot.ts SNAPSHOT_SOURCE"
    o = Ops(h, tmp_path)
    deploy_dive.create_schema(h.store.con)  # as the deploy does, before any Flight runs
    return SimpleNamespace(h=h, ops=o, con=h.store.con)


def write_ingest(con, h, **fields):
    observed = dict(run_id=uuid.uuid4().hex, status="drained", epoch=1, checkpoint=10)
    observed["as_of"] = con.execute("SELECT epoch_us(current_timestamp)").fetchone()[0]
    observed.update(fields)
    assert ops_ingest.report_ingest(con, h.ingest_config, observed) == "written"


def slot(**fields):
    base = dict(name="slot", epoch=1, is_current=True, active=False, wal_status="reserved")
    base.update(safe_wal_size=1 << 30, retained_bytes=4096, lag_bytes=1024, restart_gap_bytes=64)
    base.update(fields)
    return base


@LOCAL
def test_each_runbook_step_reads_its_screen(scenario):
    """docs/runbooks.md R1-R3: each trigger and diagnosis field, where the redesign shows it."""
    s, h, con = scenario, scenario.h, scenario.con
    # R3 before expiry: `third` stops applying; compaction (report mode) estimates its expiry.
    rel = lagging(h)
    seen = {}
    result = run_compaction(compact_config(h), con, observe=seen)
    ops_compact.report_compaction(con, compact_config(h), result, seen["as_of"], seen["summary"])
    ops_apply.report_apply(con, h.config, "a0", [])
    screens = s.ops.read()
    # R3 diagnosis: Source page -> Change log retention -> Pins: the table's pin and its
    # estimated expiry (already past); the drawer shows the same expiry.
    (pin,) = [p for p in screens["sourcePins"] if p["table_name"] == "public.third"]
    assert pin["kind"] == "table" and pin["rule"] == "lag"
    assert pin["expires_at_s"] is not None and pin["expires_at_s"] < time.time()
    (third,) = [t for t in screens["tableStatus"] if t["table_name"] == "public.third"]
    assert third["expires_at_s"] == pytest.approx(pin["expires_at_s"]) and third["expires_in_s"] < 0
    # R3 diagnosis 2: the drawer -> Change log retention: when the pin last moved.
    assert third["pin_lsn"] and third["pin_moved_at_s"] is not None
    # R3 after: compaction with expiry on releases it; the gap is open, the table needs_resync.
    seen = {}
    result = run_compaction(on(h), con, observe=seen)
    assert result.expired == 1
    ops_compact.report_compaction(con, on(h), result, seen["as_of"], seen["summary"])
    # R2: a poison commit holds `other` needs_action; a quarantine lets it go on, and a
    # second poison commit holds it again.
    caught_up_items(h)
    first = poisoned(h)
    assert quarantine(h, first).status == "done"
    q_run = con.execute(
        f"SELECT run_id FROM {h.apply.mirror}._cdc.quarantine WHERE commit_lsn=?", [first]
    ).fetchone()[0]
    audit(con, h, q_run, "quarantine", {"table": "public.other"}, False, status="done")
    # Table actions as the action Flight records them: a dry run (would), its real run
    # (done, naming the preview), a dry run with nothing to do (already), and a resync
    # that started a backfill.
    preview = EXAMPLE_RUN
    audit(
        con,
        h,
        preview,
        "pause",
        {"table": "public.items"},
        True,
        request_id=EXAMPLE_REQUEST,
        status="would",
        detail="pause: apply skips it until resumed",
    )
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "pause",
        {"table": "public.items", "preview_id": preview},
        False,
        status="done",
        next_steps=["resume public.items before its pin expires"],
    )
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "resume",
        {"table": "public.items"},
        True,
        status="already",
        detail="already live",
    )
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "resync",
        {"table": "public.third"},
        False,
        status="done",
        triggered={"flight": "backfill", "run_id": "r", "run_number": 4},
    )
    w = h.wire
    second = lsn_of(h.ingest(w.txn(w.insert(2, ("4", "maybe", "w"))))[0])
    assert h.run("other").status == "needs_action"
    # Registry holds: a dropped source table (a problem) and a removed one (intentional).
    for name, reason in (("items", "source_missing"), ("fourth", "removed")):
        h.log.execute(
            "UPDATE {s}tables SET held_reason=?,held_detail='detail',held_since=current_timestamp "
            "WHERE table_name=?",
            [reason, name],
        )
    # Apply: a run that stopped on held tables (needs_operator).
    ops_apply.report_apply(con, h.config, "a1", [], status="needs_operator")
    # Backfill: the log-only generations, and a failed run.
    Backfill(con, BackfillConfig(**vars_of(h.config)), adapter=PostgresAdapter()).initialize()
    ops_apply.report_backfill(
        con,
        h.config,
        "b1",
        table="public.third",
        status="failed",
        error="RuntimeError",
        step="scan",
    )
    # R1: the current slot is lost and the ingest run failed reading it.
    # ... with an old open transaction, and a pending slot from an interrupted recovery.
    write_ingest(
        con,
        h,
        slots=[
            slot(wal_status="lost", oldest_xact_age_s=7200.0),
            slot(name="slot_e2", epoch=2, is_current=False),
        ],
    )
    ops_ingest.report_ingest(
        con,
        h.ingest_config,
        dict(run_id="i-fail", status="failed", error="SlotLost", step="stream"),
    )
    ops_ingest.report_preflight(con, h.ingest_config, "p1", "ready", warnings=["a warning"])

    screens = s.ops.read()
    by = lambda name, **match: [  # noqa: E731
        r for r in screens[name] if all(r[k] == v for k, v in match.items())
    ]
    table = lambda name: by("tableStatus", table_name=name)[0]  # noqa: E731
    # R1: Overview -> the source: slot invalidated (wal_status lost), sync failing (SlotLost).
    (src,) = by("sourceStatus", source_id=SOURCE)
    assert src["wal_status"] == "lost" and src["wal_pct"] is None
    assert src["ingest_health"] == "failed" and src["ingest_error"] == "SlotLost"
    assert src["failing_since_at_s"] is not None and src["epoch"] == 1  # Danger zone: epoch
    (ingest,) = by("health", flight="ingest")
    assert ingest["health"] == "failed"
    # R1 diagnosis: Pipeline -> Ingest (the last run) and the slot's retained WAL over 7 days.
    assert src["last_sync_at_s"] is not None and src["slot_name"] == "slot"
    assert by("walHistory", source_id=SOURCE)
    # R1 diagnosis 2 and action 1: WAL limit and slot -> Slots lists the pending slot.
    roles = {r["slot_name"]: r["role"] for r in by("sourceSlots", source_id=SOURCE)}
    assert roles == {"slot": "current", "slot_e2": "pending"}
    # Source disk filling: the oldest open transaction.
    assert src["oldest_xact_age_s"] == 7200.0
    # R2: Overview -> the table: Needs action, "Sync failed: <detail>", blocked since; its
    # drawer's technical details name the blocked batch (Quarantine's literal).
    other = table("public.other")
    assert (other["status"], other["kind"]) == ("needs_action", "blocked")
    assert other["detail"] and other["since_at_s"] is not None and other["held_for_s"] >= 0
    assert other["blocked_unit"] == "..".join(unit_text(h, second))
    assert other["quarantines"] == 1
    # Registry holds: a dropped source table needs action; a removed one is left out.
    assert (table("public.items")["status"], table("public.items")["kind"]) == (
        "needs_action",
        "registry",
    )
    assert "source_missing" in table("public.items")["detail"]
    assert table("public.fourth")["status"] == "removed"
    # N2: a table held by both apply and the registry is listed once.
    names = [r["table_name"] for r in screens["tableStatus"]]
    assert len(names) == len(set(names))
    # R2 diagnosis: the drawer -> Gaps and quarantines: the unit it skipped.
    (gap,) = by("tableGaps", kind="quarantine")
    assert gap["table_name"] == "public.other" and gap["open"] is None  # current generation's
    assert "..".join(unit_text(h, first)) in gap["what"]
    # R3 after: the drawer -> Gaps: the expiration, open while the table needs_resync.
    (expired,) = by("tableGaps", kind="expiration")
    assert expired["table_name"] == "public.third" and expired["open"] is True
    assert table("public.third")["state"] == "needs_resync"
    assert table("public.third")["status"] == "needs_action"
    # D1: apply that stopped on held tables is attention, not failed.
    assert by("health", flight="apply")[0]["health"] == "attention"
    assert by("health", flight="backfill")[0]["health"] == "failed"
    # Setup check: preflight and its warnings.
    assert by("sourceSetup")[0]["warnings"] == ["a warning"]
    # The drawer -> History: the table's actions, dry runs and real runs.
    hist = by("tableHistory", table_name="public.items")
    assert {(r["action"], r["dry_run"], r["status"]) for r in hist} == {
        ("pause", True, "would"),
        ("pause", False, "done"),
        ("resume", True, "already"),
    }
    assert by("tableHistory", action="resync")[0]["table_name"] == "public.third"
    # The action panel finds its dry run by the request id it sent: a would enables Run, and
    # the preview id is the row's run id.
    (dry,) = screens["auditRun"]
    assert (dry["status"], dry["dry_run"], dry["table_name"]) == ("would", True, "public.items")
    assert dry["request_id"] == EXAMPLE_REQUEST and dry["run_id"] == EXAMPLE_RUN
    # Source page -> Change log retention: retained days and size.
    (pipe,) = by("sourcePipeline", source_id=SOURCE)
    assert pipe["log_days"] and pipe["oldest_day"]
    assert rel in {r["relation_id"] for r in by("tableStatus") if r["table_name"] == "public.third"}
    preview = os.environ.get("CDC_DIVE_PREVIEW")  # scripts/dive_preview.py
    if preview:
        s.h.store.con.execute("CHECKPOINT cdc_ops")
        s.h.store.con.execute("DETACH cdc_ops")
        shutil.copyfile(s.ops.path, preview)


def audit(con, h, run_id, action, inputs, dry_run, request_id=None, **fields):
    """An audit row as action_flight.finish writes it: the result is the run's JSON."""
    out = dict(action=action, run_id=run_id, table=inputs.get("table"), detail="")
    out.update(next_steps=[], observed={})
    out.update(fields)
    assert write_audit(
        con,
        h.config.database,
        SOURCE,
        run_id,
        action,
        inputs,
        dry_run,
        json.dumps(out),
        request_id=request_id,
    )


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


@LOCAL
def test_apply_health_reads_the_run_rows_not_the_snapshot(scenario):
    """D1: apply failing after attach every run still refreshes apply_status; the
    Overview flags it from the run rows. Busy never resets staleness."""
    s, h, con = scenario, scenario.h, scenario.con
    ops_apply.report_apply(con, h.config, "ok", [])
    assert one(s, "apply")["health"] == "ok"
    for n in range(3):
        ops_apply.report_apply(
            con, h.config, f"f{n}", [], status="failed", error="BinderException", step="attach"
        )
    status = one(s, "apply")
    assert status["health"] == "failed" and status["error"] == "BinderException"
    ops_apply.report_apply(con, h.config, "held", [], status="needs_operator")
    assert one(s, "apply")["health"] == "attention"
    ops_apply.report_apply(con, h.config, "ok2", [])
    assert one(s, "apply")["health"] == "ok"
    # A done run 2 h ago, then only busy runs: stale (busy is ok but no fresher).
    con.execute("UPDATE cdc_ops.main.apply_runs SET written_at=current_timestamp-INTERVAL 2 HOUR")
    con.execute(
        "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status) "
        "VALUES (?,'busy',NULL,current_timestamp,'busy')",
        [SOURCE],
    )
    status = one(s, "apply")
    assert status["status"] == "done" and status["busy_since"] and status["health"] == "stale"
    assert status["age_s"] >= 7000
    # DV1: a failure followed by busy runs (its leases not yet expired) stays failed.
    ops_apply.report_apply(con, h.config, "crash", [], status="failed", error="RuntimeError")
    con.execute(
        "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status) "
        "VALUES (?,'busy2',NULL,current_timestamp+INTERVAL 1 SECOND,'busy')",
        [SOURCE],
    )
    status = one(s, "apply")
    assert status["health"] == "failed" and status["error"] == "RuntimeError"
    assert status["busy_since"]


@LOCAL
def test_each_writers_statuses_map_to_health_explicitly(scenario):
    """DV2: compaction held (drops stopped) is attention; a status no writer is known to
    report reads unknown, never ok."""
    s, con = scenario, scenario.con
    for status, health in (
        ("held", "attention"),
        ("invariant", "failed"),
        ("done", "ok"),
        ("brand_new", "unknown"),
    ):
        con.execute(
            "INSERT OR REPLACE INTO cdc_ops.main.compaction_status (source_id,run_as_of,status) "
            "VALUES (?,epoch_us(current_timestamp),?)",
            [SOURCE, status],
        )
        assert one(s, "compaction")["health"] == health, status


def one(s, writer, source=SOURCE):
    rows = [
        r for r in s.ops.read_query("health") if r["flight"] == writer and r["source_id"] == source
    ]
    assert len(rows) == 1, rows
    return rows[0]


@LOCAL
def test_staleness_calibrates_to_the_cadence(scenario):
    """D4: stale after max(floor, 2 x the upper-quartile interval of the last 20 runs);
    the floor alone below 5 runs."""
    s, con = scenario, scenario.con
    deploy_dive.create_schema(con)

    def runs(source, every_s, last_ago_s, n):
        con.execute(
            "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,as_of,written_at,status) "
            "SELECT ?,'r'||i,epoch_us(current_timestamp)-(?::BIGINT+i*?)*1000000,current_timestamp,'drained' "
            "FROM range(?) t(i)",
            [source, last_ago_s, every_s, n],
        )
        con.execute(
            "INSERT INTO cdc_ops.main.ingest_status (source_id,status_as_of,status) "
            "VALUES (?,epoch_us(current_timestamp)-?::BIGINT*1000000,'drained')",
            [source, last_ago_s],
        )

    runs("hourly", 3600, 1800, 20)  # 30 min since the last of hourly runs: fine
    runs("late", 3600, 9000, 20)  # 2.5 h since the last hourly run: stale (2 x 1 h)
    runs("fast", 60, 900, 20)  # 15 min since the last of 1-minute runs: stale (floor 10 min)
    runs("few", 3600, 900, 3)  # 3 runs: the floor alone (10 min): stale
    health = {r["source_id"]: r for r in s.ops.read_query("health") if r["flight"] == "ingest"}
    assert health["hourly"]["health"] == "ok" and health["hourly"]["stale_after_s"] == 7200
    assert health["late"]["health"] == "stale" and health["late"]["stale_after_s"] == 7200
    assert health["fast"]["health"] == "stale" and health["fast"]["stale_after_s"] == 600
    assert health["few"]["health"] == "stale" and health["few"]["stale_after_s"] == 600


@LOCAL
def test_repeated_ingest_conflicts_need_attention_unless_stale(scenario):
    """One conflict run is ok (durable progress kept); two in 24 h are attention, with the
    count and the last conflict shown. A stale writer reads stale first."""
    s, con = scenario, scenario.con
    deploy_dive.create_schema(con)

    def conflicts(source, n, ago_s):
        con.executemany(
            "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,as_of,written_at,status) "
            "VALUES (?,?,epoch_us(current_timestamp)-?::BIGINT*1000000,"
            "current_timestamp-?::BIGINT*INTERVAL 1 SECOND,'conflict')",
            [[source, f"c{k}", ago_s, ago_s] for k in range(n)],
        )
        con.execute(
            "UPDATE cdc_ops.main.ingest_status SET last_conflict_at=current_timestamp "
            "WHERE source_id=?",
            [source],
        )

    for source in ("one", "two", "old", "stale"):
        ingest_at(con, source, [300 if source != "stale" else 9000])
    conflicts("one", 1, 60)
    conflicts("two", 2, 60)
    conflicts("old", 2, 25 * 3600)  # outside the 24 h window
    conflicts("stale", 2, 60)
    health = {r["source_id"]: r for r in s.ops.read_query("health") if r["flight"] == "ingest"}
    assert health["one"]["health"] == "ok" and health["one"]["conflicts_24h"] == 1
    assert health["two"]["health"] == "attention" and health["two"]["conflicts_24h"] == 2
    assert health["two"]["last_conflict_at"]
    assert health["old"]["health"] == "ok" and health["old"]["conflicts_24h"] == 0
    assert health["stale"]["health"] == "stale" and health["stale"]["conflicts_24h"] == 2


def ingest_at(con, source, ages_s):
    """Ingest runs `ages_s` seconds ago (newest first), and the status of the newest."""
    con.executemany(
        "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,as_of,written_at,status) "
        "VALUES (?,?,epoch_us(current_timestamp)-?::BIGINT*1000000,current_timestamp,'drained')",
        [[source, f"i{n}", age] for n, age in enumerate(ages_s)],
    )
    con.execute(
        "INSERT INTO cdc_ops.main.ingest_status (source_id,status_as_of,status) "
        "VALUES (?,epoch_us(current_timestamp)-?::BIGINT*1000000,'drained')",
        [source, ages_s[0]],
    )


def apply_at(con, source, ages_s):
    """Apply runs' own rows (table_name NULL) `ages_s` seconds ago."""
    con.executemany(
        "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status) "
        "VALUES (?,?,NULL,current_timestamp-to_seconds(?),'done')",
        [[source, f"a{n}", age] for n, age in enumerate(ages_s)],
    )


def ages(start_s, *gaps_s):
    """Run ages, newest first: the newest `start_s` ago, then each gap further back."""
    out = [start_s]
    for gap in gaps_s:
        out.append(out[-1] + gap)
    return out


@LOCAL
def test_a_burst_of_manual_runs_doesnt_shrink_the_cadence(scenario):
    """The demo after A3/A5: hourly runs plus a burst of manual ones pulled the median
    interval under the floor, so every hourly gap read stale after 30 min. The upper
    quartile ignores the burst while over a quarter of the intervals are hourly."""
    s, con = scenario, scenario.con
    deploy_dive.create_schema(con)
    # Ingest: 9 one-minute gaps (a burst), one 5-minute gap and 7 hourly ones; the newest
    # run 50 min ago. Median 60 s (floor 10 min: stale); upper quartile 1 h (2 h: ok).
    ingest_at(con, "burst", ages(3000, *[3600] * 4, 300, *[60] * 9, *[3600] * 3))
    # Apply: the demo's own 10 run rows (gaps in seconds, newest first), its newest 50 min
    # ago and no ingest rows: upper quartile 3594 s, so 2 x = 7188 s.
    apply_at(con, "demo_apply", ages(3000, 369, 3604, 3600, 3594, 1454, 38, 300, 183, 113))
    health = {(r["source_id"], r["flight"]): r for r in s.ops.read_query("health")}
    burst = health["burst", "ingest"]
    assert burst["health"] == "ok" and burst["stale_after_s"] == 7200, burst
    demo = health["demo_apply", "apply"]
    assert demo["health"] == "ok" and demo["stale_after_s"] == 7188, demo


@LOCAL
def test_no_successful_run_past_six_intervals_needs_action(scenario):
    """A stale ingest or apply whose last
    successful run is older than max(1 h, 6 x its usual interval) is urgent; below MIN_RUNS,
    the 1 h floor; apply never sooner than its ingest; compaction never."""
    s, con = scenario, scenario.con
    deploy_dive.create_schema(con)
    hourly = [3600] * 19
    ingest_at(con, "hourly_3h", ages(3 * 3600, *hourly))  # stale at 2 h, urgent at 6 h
    ingest_at(con, "hourly_7h", ages(7 * 3600, *hourly))
    ingest_at(con, "few_runs", ages(2 * 3600, 180, 180))  # 3 runs: floors 10 min and 1 h
    for source, apply_age in (("chained_2h", int(2.5 * 3600)), ("chained_7h", 7 * 3600)):
        ingest_at(con, source, ages(1800, *hourly))  # healthy hourly ingest
        apply_at(con, source, ages(apply_age, *[600] * 19))  # every 10 min: own limit 1 h
    con.execute(
        "INSERT INTO cdc_ops.main.compaction_status (source_id,run_as_of,status) "
        "VALUES ('hourly_7h', epoch_us(current_timestamp) - 30 * 86400 * 1000000::BIGINT, 'done')"
    )
    health = {(r["source_id"], r["flight"]): r for r in s.ops.read_query("health")}

    def check(key, stale, urgent, after):
        r = health[key]
        assert (r["health"] == "stale", r["urgent"], r["urgent_after_s"]) == (
            stale,
            urgent,
            after,
        ), r

    check(("hourly_3h", "ingest"), True, False, 21600)
    check(("hourly_7h", "ingest"), True, True, 21600)
    check(("few_runs", "ingest"), True, True, 3600)
    check(("chained_2h", "apply"), True, False, 21600)  # its ingest's limit, not its own 1 h
    check(("chained_7h", "apply"), True, True, 21600)
    check(("hourly_7h", "compaction"), True, False, None)
    assert health["hourly_7h", "ingest"]["ok_at_s"] is not None
    rows = {r["source_id"]: r for r in s.ops.read_query("sourceStatus")}
    assert (
        rows["hourly_7h"]["ingest_urgent"] is True and rows["hourly_3h"]["ingest_urgent"] is False
    )
    assert (
        rows["chained_7h"]["apply_urgent"] is True
        and rows["chained_7h"]["apply_ok_at_s"] is not None
    )


@LOCAL
def test_apply_is_never_stale_sooner_than_its_ingest(scenario):
    """Ingest chains apply, so apply's threshold is at least its source's ingest's."""
    s, con = scenario, scenario.con
    deploy_dive.create_schema(con)
    for source, apply_age in (("chained", 3000), ("chained_late", 9000)):
        ingest_at(con, source, ages(600, *[3600] * 19))  # hourly: 2 h
        apply_at(con, source, ages(apply_age, 3600, 3600))  # 3 runs: the floor alone (30 min)
    # Apply's own cadence above ingest's keeps its own (the greater).
    ingest_at(con, "slow_apply", ages(600, *[600] * 19))  # every 10 min: 20 min
    apply_at(con, "slow_apply", ages(3000, *[3600] * 19))  # hourly: 2 h
    health = {(r["source_id"], r["flight"]): r for r in s.ops.read_query("health")}
    chained = health["chained", "apply"]
    assert chained["health"] == "ok" and chained["stale_after_s"] == 7200, chained
    late = health["chained_late", "apply"]
    assert late["health"] == "stale" and late["stale_after_s"] == 7200, late
    assert health["chained", "ingest"]["stale_after_s"] == 7200
    slow = health["slow_apply", "apply"]
    assert slow["health"] == "ok" and slow["stale_after_s"] == 7200, slow
    # Ingest never inherits from apply.
    assert health["slow_apply", "ingest"]["stale_after_s"] == 1200


@LOCAL
def test_expiration_gaps_close_when_the_table_is_rebuilt(scenario):
    """N2: open while the current generation is the expired one or the table isn't live."""
    s, h, con = scenario, scenario.h, scenario.con
    rel = lagging(h)
    seen = {}
    result = run_compaction(on(h), con, observe=seen)
    ops_compact.report_compaction(con, on(h), result, seen["as_of"], seen["summary"])
    mirror = h.apply.mirror

    def gap():
        ops_apply.report_apply(con, h.config, uuid.uuid4().hex, [])
        (row,) = [r for r in s.ops.read_query("tableGaps") if r["kind"] == "expiration"]
        return row["open"]

    assert gap() is True  # needs_resync
    con.execute(f"UPDATE {mirror}._cdc.apply_state SET state='live' WHERE relation_id=?", [rel])
    expired_generation = con.execute(
        f"SELECT generation_id FROM {mirror}._cdc.apply_state WHERE relation_id=?", [rel]
    ).fetchone()[0]
    items = json.loads(
        con.execute("SELECT expirations FROM cdc_ops.main.compaction_status").fetchone()[0]
    )
    if items[0]["generation_id"] == expired_generation:
        assert gap() is True  # live again, but still the expired generation
    con.execute(
        f"UPDATE {mirror}._cdc.apply_state SET generation_id='rebuilt' WHERE relation_id=?", [rel]
    )
    assert gap() is False
    # N1: a table since removed from apply closes its gap, labelled as removed. Removal
    # holds its registry row 'removed' (membership), which keeps it out of R3's
    # not_started rows; without it the table would read as registered, never started.
    con.execute(f"DELETE FROM {mirror}._cdc.apply_state WHERE relation_id=?", [rel])
    con.execute(f"UPDATE {h.log.prefix}tables SET held_reason='removed' WHERE relation_id=?", [rel])
    con.execute("DELETE FROM cdc_ops.main.apply_status")
    ops_apply.report_apply(con, h.config, uuid.uuid4().hex, [])
    (row,) = [r for r in s.ops.read_query("tableGaps") if r["kind"] == "expiration"]
    assert row["open"] is False and row["table_name"].endswith("(table removed)")


def test_the_deploy_ddl_makes_every_query_run_on_an_empty_or_old_cdc_ops(tmp_path):
    """D3: day 1 (no Flight has run) and an old schema (a column added later) both read
    as zero rows, never an error, once the deploy DDL ran."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute(  # apply_status as first created, before the quarantine columns
            "CREATE TABLE cdc_ops.main.apply_status (source_id VARCHAR,relation_id UINTEGER,"
            "as_of BIGINT,PRIMARY KEY(source_id,relation_id))"
        )
        ran = deploy_dive.create_schema(con)
        assert any("ADD COLUMN IF NOT EXISTS quarantines" in r for r in ran)
        again = deploy_dive.create_schema(con)
        assert again == []  # idempotent: nothing on a current schema
    screens = every(path)
    assert screens.pop("statusAsOf") == [{"as_of_at_s": None}]  # an aggregate: no status yet
    assert len(screens.pop("opsColumns")) == 23  # the probe: every optional column exists
    assert all(rows == [] for rows in screens.values())


def test_the_dive_reads_each_sources_flights_from_cdc_ops(tmp_path):
    """actionFlights reads the rows deploy_flights.py --apply writes (one per source and
    command), every source whatever the filter; dive/src/flights.ts maps the commands."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for source, command, flight in [
            ("shop", "table-action", "ta"),
            ("shop", "apply", "ap"),
            ("other", "epoch", "ep"),
        ]:
            con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) "
                "VALUES (?, ?, ?, ?)",
                [source, command, flight, f"cdc-{source}-{command}"],
            )
    for which in ("all", "source"):
        names, rows = read(path, "actionFlights", which)
        assert names == ["source_id", "command", "flight_id"]
        assert [tuple(r.values()) for r in rows] == [
            ("other", "epoch", "ep"),
            ("shop", "apply", "ap"),
            ("shop", "table-action", "ta"),
        ]


def test_deploy_checks_the_flights_the_dive_will_run(tmp_path, capsys):
    """--apply checks what the Dive runs: cdc_ops.flights rows for a source that has them
    (an injected id for that source is never run, so never checked), --flights for the rest.
    A missing table or database reads as no rows."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        assert deploy_dive.registered_flights(con, "cdc_ops") == {}  # no database
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        assert deploy_dive.registered_flights(con, "cdc_ops") == {}  # no table
        deploy_dive.create_schema(con)
        for source, command, flight in [("shop", "table-action", "ta"), ("shop", "apply", "ap")]:
            con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) VALUES (?, ?, ?)",
                [source, command, flight],
            )
        registered = deploy_dive.registered_flights(con, "cdc_ops")
    assert registered == {"shop": {"table_action": "ta"}}
    injected = {"shop": {"table_action": "stale", "epoch": "stale"}, "old": {"quarantine": "q"}}
    assert deploy_dive.effective_flights(injected, registered) == {
        "shop": {"table_action": "ta"},
        "old": {"quarantine": "q"},
    }
    assert deploy_dive.effective_flights(None, {"shop": {}}) == {}  # only non-action rows

    flight = str(uuid.uuid4())

    class Fake:
        def __init__(self):
            self.seen = []

        def execute(self, sql):
            self.seen.append(sql)
            if sql == "SELECT current_user":
                rows = [("alice",)]
            elif ".main.flights" in sql:
                rows = [("shop", "table-action", flight)]
            elif "MD_GET_FLIGHT(" in sql:
                rows = [("alice", 1)]
            elif "MD_GET_FLIGHT_VERSION" in sql:
                rows = [(list(deploy_dive.FLIGHT_CONFIG["table-action"]),)]
            elif "MD_LIST_FLIGHT_GRANTEES" in sql:
                rows = [("ORGANIZATION", None, "RUN")]
            else:
                rows = []
            return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0])

    share = "md:_share/cdc_ops/" + str(uuid.uuid4())
    fake = Fake()
    with pytest.raises(SystemExit, match="shop.table_action: granted RUN to organization"):
        deploy_dive.deploy(
            fake, share=share, title="t", expect_user="alice", database="cdc_ops", content="x"
        )
    assert any(flight in sql for sql in fake.seen)
    assert not any("CREATE" in sql for sql in fake.seen)  # refused before any write


def test_the_dive_description_comes_from_the_dive_source(tmp_path):
    """deploy_dive writes dive/src/meta.ts DESCRIPTION, so the description changes with the
    code it describes; a meta.ts without that one line refuses the deploy."""
    text = deploy_dive.description()
    assert "open the Help tab and read the Agent guide first" in text
    assert "come later" not in text
    statements = deploy_dive.dive_statements(
        SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchall=lambda: [])),
        "t",
        "x",
        "md:_share/cdc_ops/" + str(uuid.uuid4()),
    )
    assert deploy_dive.literal(text) in statements[0]
    bad = tmp_path / "meta.ts"
    bad.write_text("export const DESCRIPTION = 'single quotes';\n")
    with pytest.raises(SystemExit, match="no one-line DESCRIPTION"):
        deploy_dive.description(bad)


def references(node, found, ctes):
    if isinstance(node, dict):
        if node.get("type") == "BASE_TABLE":
            found.append((node.get("catalog_name"), node.get("schema_name"), node["table_name"]))
        if node.get("type") == "TABLE_FUNCTION":
            found.append(("function", None, node["function"]["function_name"]))
        for entry in (node.get("cte_map") or {}).get("map", []):
            ctes.add(entry["key"])
        for value in node.values():
            references(value, found, ctes)
    elif isinstance(node, list):
        for value in node:
            references(value, found, ctes)


def test_every_query_reads_only_the_ops_share():
    """Besides running with only `ops` attached, every table reference in the parsed SQL is
    ops.main.<table>, a CTE, or an allow-listed table function."""
    with duckdb.connect() as con:
        for name, query in SNAPSHOT["queries"].items():
            for which in ("all", "source"):
                tree = json.loads(
                    con.execute("SELECT json_serialize_sql(?)", [query[which]]).fetchone()[0]
                )
                assert not tree.get("error"), (name, tree)
                found, ctes = [], set()
                references(tree, found, ctes)
                assert found, name
                for catalog, schema, table in found:
                    if catalog == "function":
                        assert table in TABLE_FUNCTIONS, (name, table)
                        assert table != "duckdb_columns" or name == "opsColumns", name
                    elif not catalog and not schema:
                        assert table in ctes, (name, table)
                    else:
                        assert (catalog, schema) == ("ops", "main"), (name, catalog, table)
                        assert table in deploy_dive.TABLES or table in SETUP_PENDING, (name, table)


def test_the_one_outside_read_is_pypis_latest_release(tmp_path):
    """latestRelease is the only query outside the ops share (docs/dive.md): one read_json of
    PyPI's public JSON for the package, nothing else. Run here on a saved answer of the same
    shape (no network in tests): it returns the latest release only."""
    (outside,) = SNAPSHOT["outside"].values()
    assert outside["url"] == "https://pypi.org/pypi/motherduck-cdc-flight/json"
    with duckdb.connect() as con:
        tree = json.loads(
            con.execute("SELECT json_serialize_sql(?)", [outside["sql"]]).fetchone()[0]
        )
        assert not tree.get("error"), tree
        found = []
        references(tree, found, set())
        assert found == [("function", None, "read_json")]
        assert outside["sql"].count("'https://") == 1 and f"'{outside['url']}'" in outside["sql"]
        answer = tmp_path / "pypi.json"
        answer.write_text(
            json.dumps(
                {
                    "info": {
                        "name": "motherduck-cdc-flight",
                        "version": "0.2.0",
                        "yanked": False,
                    },
                    "last_serial": 1,
                    "releases": {
                        "0.1.0": [{"filename": "a.whl"}],
                        "0.2.0": [{"filename": "b.whl"}],
                    },
                    "urls": [{"filename": "b.whl"}],
                    "vulnerabilities": [],
                }
            )
        )
        rows = con.execute(outside["sql"].replace(outside["url"], str(answer))).fetchall()
    assert rows == [("0.2.0",)]


def test_the_dive_reads_each_sources_package_from_cdc_ops(tmp_path):
    """sourcePackages: a row per source and command from the rows deploy_flights.py --apply
    writes; a source without rows has none."""
    path = tmp_path / "cdc_ops.duckdb"
    sha = "4d8002f0123456789abcdef0123456789abcdef0"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for source, command, package in [
            ("phase2", "apply", "0.1.0"),
            ("phase2", "ingest", "0.1.0"),
            ("other", "apply", sha),
            # the org-wide rows (the Notifier, the Setup Flight) are never a source
            ("*", "notifier", "0.1.0"),
            ("*", "setup", "0.1.0"),
        ]:
            con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, "
                "package, package_version, written_at) VALUES (?, ?, ?, ?, ?, '0.1.0', now())",
                [source, command, f"{source}-{command}", f"cdc-{source}-{command}", package],
            )
    names, rows = read(path, "sourcePackages")
    assert names == ["source_id", "command", "package", "package_version"]
    assert [tuple(r.values()) for r in rows] == [
        ("other", "apply", sha, "0.1.0"),
        ("phase2", "apply", "0.1.0", "0.1.0"),
        ("phase2", "ingest", "0.1.0", "0.1.0"),
    ]
    _, rows = read(path, "sourcePackages", "source")
    assert [r["source_id"] for r in rows] == [SOURCE] * len(rows)


def _log_run(con, monkeypatch, command, run_id, flight, emit, result):
    """One run's lines, through the real capture and writer (run_logs.flush)."""
    from contextlib import redirect_stdout
    from io import StringIO

    from cdc_flight.core.runtime import run_logs

    monkeypatch.setenv("MOTHERDUCK_FLIGHT_ID", flight)
    monkeypatch.setenv("MOTHERDUCK_FLIGHT_RUN_ID", f"{flight}-run-0001")
    with redirect_stdout(StringIO()):
        emit()
    outcome = run_logs.flush(
        con, command=command, store="cdc_internal", source_id=SOURCE, database="cdc_ops",
        run_id=run_id, result=result,
    )  # fmt: skip
    assert outcome == "written", outcome


@pytest.fixture
def logged(tmp_path, monkeypatch):
    """A cdc_ops with run_logs rows the real writer wrote: an ingest run (event, timing,
    note, warning, result), a failed apply run, an action run, an ingest run two hours old,
    one that dropped lines, and another source's run."""
    import logging

    from cdc_flight.core.runtime import flightlog, run_logs

    path = tmp_path / "cdc_ops.duckdb"
    run_logs._reset()
    assert run_logs.bake(7) is True
    try:
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS cdc_ops")
            deploy_dive.create_schema(con)
            for command, flight in [
                ("ingest", "fl-ingest"),
                ("apply", "fl-apply"),
                ("table-action", "fl-ta"),
            ]:
                con.execute(
                    "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) VALUES (?, ?, ?, ?)",
                    [SOURCE, command, flight, f"cdc-{SOURCE}-{command}"],
                )  # fmt: skip

            # a flush in 00:00-01:00 UTC prunes past retention: keep run-ancient whatever the hour
            monkeypatch.setattr(flight_ops, "prune_window", lambda: False)

            def ingest():
                flightlog.emit("table", "ok", key="public.orders", rows=3)
                flightlog.timing("append", n=1, wall=0.25)
                flightlog.note("append_durable", "append batch 1 is durable", n=1)
                logging.getLogger("cdc_flight.test").warning("retrying %s", "public.orders")

            _log_run(
                con,
                monkeypatch,
                "ingest",
                "run-old",
                "fl-ingest",
                lambda: flightlog.emit("table", "ok", key="public.items"),
                run_logs.result_of({"status": "drained"}),
            )
            con.execute(
                "UPDATE cdc_ops.main.run_logs SET written_at = written_at - INTERVAL 2 HOUR, ts = ts - INTERVAL 2 HOUR"
            )
            _log_run(
                con,
                monkeypatch,
                "ingest",
                "run-ingest",
                "fl-ingest",
                ingest,
                run_logs.result_of({"status": "drained", "transactions": 9}),
            )
            _log_run(
                con,
                monkeypatch,
                "apply",
                "run-apply",
                "fl-apply",
                lambda: flightlog.emit("apply_unit", "ok", key="public.orders"),
                run_logs.result_of({"status": "failed"}, error="OperationalError"),
            )
            _log_run(
                con,
                monkeypatch,
                "table-action",
                "fl-ta-run-0001",
                "fl-ta",
                lambda: flightlog.emit("pause", "ok", table="public.items"),
                run_logs.action_result({"status": "done", "action": "pause"}),
            )
            _log_run(
                con, monkeypatch, "apply", "run-ancient", "fl-apply",
                lambda: flightlog.emit("apply_unit", "ok", key="public.items"),
                run_logs.result_of({"status": "failed"}, error="OperationalError"),
            )  # fmt: skip
            con.execute(
                "UPDATE cdc_ops.main.run_logs SET written_at = written_at - INTERVAL 10 DAY, "
                "ts = ts - INTERVAL 10 DAY WHERE run_id = 'run-ancient'"
            )
            monkeypatch.setattr(run_logs, "MAX_ROWS", 2)

            def many():
                for i in range(4):
                    flightlog.emit("append", "ok", n=i)

            _log_run(con, monkeypatch, "backfill", "run-full", "fl-bf", many, None)
            monkeypatch.setattr(run_logs, "MAX_ROWS", 10_000)
            con.execute(
                "INSERT INTO cdc_ops.main.run_logs (source_id, command, run_id, seq, ts, written_at, kind, fields) "
                "VALUES ('other', 'ingest', 'run-other', 0, now(), now(), 'event', '{}')"
            )  # fmt: skip
    finally:
        run_logs._reset()
    return path


def logs(path, name):
    with duckdb.connect() as con:
        con.execute("SET TimeZone='Pacific/Auckland'")
        con.execute(f"ATTACH '{path}' AS ops (READ_ONLY)")
        cursor = con.execute(SNAPSHOT["log_queries"][name])
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, r)) for r in cursor.fetchall()]


def test_the_logs_screen_reads_the_real_writers_rows(logged):
    """runLogs over rows run_logs.flush wrote: grouped by run (newest first, seq order),
    each run's header from all its lines, the Flight's name from flights, one source."""
    assert SNAPSHOT["queries"]["runLogs"]["columns"] == list(logs(logged, "default")[0])
    rows = logs(logged, "default")
    assert {r["source_id"] for r in rows} == {SOURCE}  # never another source's
    order = [r["run_id"] for r in rows]
    assert "run-old" in order  # two hours old: inside 24 h
    assert order == sorted(order, key=order.index)  # each run's lines together
    by = {}
    for r in rows:
        by.setdefault(r["run_id"], []).append(r)
    runs = list(by)
    assert runs.index("run-full") < runs.index("run-old")  # newest run first
    ingest = by["run-ingest"]
    assert [r["kind"] for r in ingest] == ["event", "note", "warning", "result"]  # timings hidden
    assert [r["seq"] for r in ingest] == sorted(r["seq"] for r in ingest)
    head = ingest[0]
    assert (
        head["flight_name"] == f"cdc-{SOURCE}-ingest"
        and head["flight_run_id"] == "fl-ingest-run-0001"
    )
    assert head["run_status"] == "drained" and head["run_lines"] == 5  # all five, the timing too
    assert ingest[0]["table_name"] == "public.orders" and json.loads(ingest[0]["fields"]) == {
        "key": "public.orders",
        "rows": 3,
    }
    warning = json.loads(ingest[2]["fields"])
    assert warning["template"] == "retrying %s" and ingest[2]["level"] == "WARNING"
    assert by["run-apply"][0]["run_status"] == "failed"
    full = by["run-full"]
    assert [r["kind"] for r in full] == ["event", "event"]  # the meta row is the header's
    assert full[0]["dropped"] == 2 and full[0]["redacted"] == 0 and full[0]["run_lines"] == 2
    assert full[0]["flight_name"] is None  # no flights row: the screen falls back to the command
    assert {r["dropped"] for r in rows if r["run_id"] != "run-full"} == {0}


def test_the_logs_screens_filters(logged):
    runs = lambda name: list(dict.fromkeys(r["run_id"] for r in logs(logged, name)))  # noqa: E731
    assert [r["kind"] for r in logs(logged, "timings") if r["run_id"] == "run-ingest"] == [
        "event",
        "timing",
        "note",
        "warning",
        "result",
    ]
    assert runs("failed") == ["run-apply"]
    table = logs(logged, "table")
    assert {r["table_name"] for r in table} == {"public.orders"}
    assert set(runs("table")) == {"run-ingest", "run-apply"}
    assert table[0]["run_lines"] > 1  # the header still counts the run's every line
    assert runs("run") == ["run-apply"]
    assert runs("apply") == ["run-apply"]
    assert runs("actions") == ["fl-ta-run-0001"]
    by_action = logs(logged, "actions")
    assert (
        by_action[0]["flight_name"] == f"cdc-{SOURCE}-table-action"
        and by_action[0]["run_status"] == "done"
    )
    assert "run-old" not in runs("hour")  # outside the last hour
    assert logs(logged, "older") == []  # one page holds them all
    # a run opened by its id is found whatever its age: older than any window, within retention
    assert "run-ancient" not in runs("default") + runs("failed")
    ancient = logs(logged, "ancient")
    assert {r["run_id"] for r in ancient} == {"run-ancient"} and ancient[0][
        "run_status"
    ] == "failed"


def test_the_logs_setting_reads_flights_with_or_without_its_columns(tmp_path):
    """logsSetting: the deployed values (deploy_flights writes true/N or false/NULL); NULL,
    read as unknown, for a row written before a redeploy, and (logsSettingOld) on an older
    ops db without flights.logs_enabled/logs_days."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for source, enabled, days in [
            (SOURCE, True, 7),
            ("off", False, None),
            ("other", None, None),
        ]:
            con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, logs_enabled, logs_days) "
                "VALUES (?, 'ingest', ?, ?, ?)",
                [source, f"{source}-f", enabled, days],
            )
    want = [("off", False, None), ("other", None, None), (SOURCE, True, 7)]
    _, rows = read(path, "logsSetting")
    assert [tuple(r.values()) for r in rows] == want
    _, rows = read(path, "logsSetting", "source")
    assert [tuple(r.values()) for r in rows] == [(SOURCE, True, 7)]
    with duckdb.connect() as con:  # an older ops db: the columns not there yet
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_enabled")
        con.execute("ALTER TABLE cdc_ops.main.flights DROP COLUMN logs_days")
    _, rows = read(path, "logsSettingOld")
    assert [tuple(r.values()) for r in rows] == [(s, None, None) for s, _, _ in want]


def test_the_last_runs_are_the_newest_ingest_and_apply_runs(tmp_path):
    """lastRuns: each source's newest ingest run and newest finished apply run (not a busy
    one, not a per-table row), with their run ids as run_logs carries them."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for run_id, status, ago in [("i-old", "failed", 20), ("i-new", "drained", 10)]:
            con.execute(
                "INSERT INTO cdc_ops.main.ingest_runs (source_id, run_id, status, written_at) "
                f"VALUES (?, ?, ?, now() - INTERVAL {ago} MINUTE)",
                [SOURCE, run_id, status],
            )
        for run_id, table, status, ago in [
            ("a-done", None, "done", 9),
            ("a-busy", None, "busy", 1),
            ("a-table", "public.orders", "done", 2),
        ]:
            con.execute(
                "INSERT INTO cdc_ops.main.apply_runs (source_id, run_id, table_name, status, written_at) "
                f"VALUES (?, ?, ?, ?, now() - INTERVAL {ago} MINUTE)",
                [SOURCE, run_id, table, status],
            )
    for which in ("all", "source"):
        _, rows = read(path, "lastRuns", which)
        assert [tuple(r.values()) for r in rows] == [(SOURCE, "i-new", "drained", "a-done", "done")]


def test_deploy_dry_run_connects_to_nothing(tmp_path, monkeypatch, capsys):
    bundle = tmp_path / "index.tsx"
    bundle.write_text(
        f"export const REQUIRED_DATABASES = [{{path: '{deploy_dive.PLACEHOLDER}'}}];\n"
        'const INJECTED_OWNER = "__CDC_OWNER__";'
    )
    monkeypatch.setattr(deploy_dive, "BUNDLE", bundle)
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    share = "md:_share/cdc_ops/" + str(uuid.uuid4())

    def refuse(*args, **kwargs):
        raise AssertionError("the dry run connected")

    monkeypatch.setattr(duckdb, "connect", refuse)
    assert deploy_dive.main(["--share", share]) == 0
    out = capsys.readouterr().out
    assert "dry run" in out and "UPDATE AUTOMATIC" in out
    assert "no --expect-user: read-only for every viewer" in out
    assert "action Flights: read from cdc_ops.main.flights at runtime" in out
    assert deploy_dive.main(["--share", share, "--expect-user", "owner"]) == 0
    out = capsys.readouterr().out
    assert "actions: owner only, where a source has action Flights" in out
    assert "action Flights: read from cdc_ops.main.flights at runtime" in out
    with pytest.raises(SystemExit, match="MOTHERDUCK_TOKEN is not set"):
        deploy_dive.main(["--share", share, "--apply", "--expect-user", "owner"])
    with pytest.raises(SystemExit, match="must look like"):
        deploy_dive.main(["--share", "md:cdc_ops"])
    # The DDL goes to --database; the Dive reads the share: they must be one database.
    other = "md:_share/shop_ops/" + str(uuid.uuid4())
    with pytest.raises(SystemExit, match="named 'shop_ops', but --database is 'cdc_ops'"):
        deploy_dive.main(["--share", other])
    capsys.readouterr()
    assert deploy_dive.main(["--share", other, "--database", "shop_ops"]) == 0
    out = capsys.readouterr().out
    assert "add-only DDL" in out and out.count("on shop_ops") == 1
    assert share in deploy_dive.dive_source(share, bundle)


def test_deploy_upserts_by_title_and_checks_the_user(tmp_path):
    class Fake:
        def __init__(self, user, dives):
            self.user, self.dives, self.seen = user, dives, []

        def execute(self, sql, parameters=None):
            self.seen.append(sql)
            rows = [(self.user,)] if sql == "SELECT current_user" else []
            if "MD_LIST_DIVES" in sql:
                rows = self.dives
            if "duckdb_columns" in sql:
                rows = []
            return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0])

    share = "md:_share/cdc_ops/" + str(uuid.uuid4())
    with pytest.raises(SystemExit, match="refusing"):
        deploy_dive.deploy(
            Fake("someone", []),
            share=share,
            title="t",
            expect_user="owner",
            database="cdc_ops",
            content="x",
        )
    fake = Fake("owner", [])
    deploy_dive.deploy(
        fake, share=share, title="t", expect_user="owner", database="cdc_ops", content="x"
    )
    assert "MD_CREATE_DIVE" in fake.seen[-1] and share in fake.seen[-1]
    # DV3: the database is created and attached before any DDL reads the catalog.
    create = fake.seen.index('CREATE DATABASE IF NOT EXISTS "cdc_ops"')
    attach = fake.seen.index("ATTACH IF NOT EXISTS 'md:cdc_ops' AS \"cdc_ops\"")
    first_ddl = next(i for i, sql in enumerate(fake.seen) if "duckdb_columns" in sql)
    assert create < attach < first_ddl
    assert any(s.startswith('CREATE TABLE IF NOT EXISTS "cdc_ops".main.audit') for s in fake.seen)
    fake = Fake("owner", [("00000000-0000-0000-0000-000000000001",)])
    deploy_dive.deploy(
        fake, share=share, title="t", expect_user="owner", database="cdc_ops", content="x"
    )
    assert "MD_UPDATE_DIVE_CONTENT" in fake.seen[-2] and "MD_UPDATE_DIVE_METADATA" in fake.seen[-1]
    # Their result rows carry TIMESTAMPTZ (fetching needs pytz): only counted (demo finding).
    assert all(sql.startswith("SELECT count(*) FROM MD_UPDATE_DIVE_") for sql in fake.seen[-2:])
    with pytest.raises(SystemExit, match="unique"):
        deploy_dive.deploy(
            Fake("owner", [("a",), ("b",)]),
            share=share,
            title="t",
            expect_user="owner",
            database="cdc_ops",
            content="x",
        )


def unit_text(h, commit_lsn):
    """The complete unit holding a commit, as the Dive shows it (X/Y, X/Y)."""
    row = h.store.con.execute(
        f"SELECT unit_start_lsn,end_lsn FROM {h.log.prefix}units_v2 "
        "WHERE complete AND unit_start_lsn<? AND end_lsn>?",
        [commit_lsn, commit_lsn],
    ).fetchone()
    return lsn_text(row[0]), lsn_text(row[1])


@LOCAL
def test_a_pending_key_change_is_not_a_problem(scenario):
    """Format 2 queues a key observed inside an open unit; apply clears it once the unit
    closes, so the table's status ignores it (only ingest_status.holds lists it)."""
    s, h, con = scenario, scenario.h, scenario.con
    relation_id = h.apply.registered("public.items")[0]
    queue = [dict(epoch=1, keys=["id", "v"], cut_lsn=0x1_0000_0010, observed_lsn=0x1_0000_0020)]
    con.execute(
        f"UPDATE {h.log.prefix}tables SET pending_keys_v2=? WHERE relation_id=?",
        [json.dumps(queue), relation_id],
    )
    ops_ingest.report_ingest(con, h.ingest_config, dict(run_id="i-key", status="drained"))
    rows = [r for r in s.ops.read_query("tableStatus") if r["table_name"] == "public.items"]
    assert all(r["kind"] != "registry" for r in rows)
    holds = con.execute("SELECT holds FROM cdc_ops.main.ingest_status").fetchone()[0]
    assert "key_change_pending" in holds


def unit_of(literal):
    """(start, end) from `QUARANTINE <table> UNIT <epoch> <X/Y>..<X/Y>`."""
    from cdc_flight.core.actions.action_types import parse_lsn

    start, end = literal.rsplit(" ", 1)[1].split("..")
    return parse_lsn(start), parse_lsn(end)


def test_every_dive_action_config_is_what_its_flight_accepts():
    """The Dive's action configs (dive/src/actions.ts, rendered into the snapshot) send
    exactly each Flight's declared keys, and the Flight's own parser accepts both the dry
    run and the real run, before any connection. A typed-first action's confirmation is
    exactly its Flight's own confirmation(). The cost text and preview window the
    Dive shows are the Flight's."""
    from cdc_flight import delete_source_flight, epoch_flight, membership_flight
    from cdc_flight.core.actions import action_flight, quarantine_flight
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    names = {
        "table_action": "table-action",
        "table_membership": "table-membership",
        "quarantine": "quarantine",
        "epoch": "epoch",
        "delete_source": "delete-source",
    }
    specs = {
        "table_action": action_flight.TABLE_ACTION,
        "table_membership": membership_flight.MEMBERSHIP,
        "quarantine": quarantine_flight.QUARANTINE,
        "epoch": epoch_flight.EPOCH,
        "delete_source": delete_source_flight.DELETE,
    }
    literal = {
        # The unit isn't an input (the Flight observes it): build the literal from the
        # unit the form names, and require the Flight's exact format for it.
        "quarantine": lambda i: action_flight.unit_literal(
            i.table, i.values["expected_epoch"], *unit_of(i.values["confirm"])
        ),
        "recover-slot": lambda i: epoch_flight.confirmation(
            SOURCE, "recover-slot", i.values["expected_epoch"]
        ),
        "skip-to-lsn": lambda i: epoch_flight.confirmation(
            SOURCE, "skip-to-lsn", i.values["expected_epoch"], i.values["to_lsn"]
        ),
        "delete-source": lambda i: delete_source_flight.confirmation(SOURCE),
    }
    # Every key, CDC_REQUEST_ID included: the Dive sends one with every run. Except
    # CDC_MODE and CDC_IGNORE_DELETES (append-mode add): they reach the Dive with the
    # release that supports append capture. The Dive sends every key it lists, and a
    # table-membership Flight deployed earlier lacks them.
    # CDC_RELATION_ID is follow-rename's, which apply starts: the Dive never sends it, so a
    # Dive works with table-membership Flights from before and after it.
    not_yet_sent = ("CDC_MODE", "CDC_IGNORE_DELETES", "CDC_RELATION_ID")

    def accepted(flight):
        return tuple(k for k in FLIGHT_CONFIG[names[flight]] if k not in not_yet_sent)

    for flight, keys in SNAPSHOT["flight_keys"].items():
        assert tuple(keys) == accepted(flight), flight
    flights_used = set()
    for action, rendered in SNAPSHOT["actions"].items():
        flight = rendered["flight"]
        flights_used.add(flight)
        assert rendered["forms"], action
        for form in rendered["forms"]:
            for run in ("dry", "real"):
                config = form[run]
                declared = set(accepted(flight))
                assert set(config) == declared, (action, run)
                inputs = action_flight.parse(config, specs[flight])
                assert inputs.action == action and inputs.dry_run is (run == "dry"), (action, run)
                assert inputs.request_id == "dive-snapshot-request", (action, run)
                if action in literal:  # sent on every run, and exactly the Flight's
                    assert config["CDC_CONFIRM"] == literal[action](inputs), (action, run)
    assert flights_used == set(names)
    # start-snapshot and accept-types reach the Dive in a follow-up that wires their panel
    # forms; until then they run through MD_RUN_FLIGHT or the CLI. set-schema-policy has no
    # Dive button by design: the agent runs it. follow-rename is started by apply, never
    # by the Dive or the agent.
    not_yet_rendered = {
        "start-snapshot",
        "accept-types",
        "set-schema-policy",
        "follow-rename",
    }
    assert (
        set(SNAPSHOT["actions"])
        == (set(action_flight.USES) | {a for spec in list(specs.values())[1:] for a in spec.uses})
        - not_yet_rendered
    )
    assert SNAPSHOT["resync_cost"] == action_flight.RESYNC_COST
    assert SNAPSHOT["preview_minutes"] == action_flight.PREVIEW_MINUTES


def test_deploy_injects_and_checks_the_action_flights(tmp_path, monkeypatch, capsys):
    """--flights: ids validated, injected as the bundle's FLIGHTS literal, and with --apply
    each Flight must be the owner's, declare exactly its kind's inputs and be runnable by
    no one else (actions are owner-only); --expect-user is injected as the owner."""
    import pytest as _pytest

    action, membership = str(uuid.uuid4()), str(uuid.uuid4())
    path = tmp_path / "flights.json"
    path.write_text(json.dumps({"demo": {"table_action": action, "table_membership": membership}}))
    flights = deploy_dive.load_flights(path)
    # Every kind the Dive's actions use is a kind the deploy accepts.
    kinds = {rendered["flight"] for rendered in SNAPSHOT["actions"].values()}
    assert kinds == set(deploy_dive.FLIGHT_KINDS)
    for bad in ({}, {"Demo": {}}, {"demo": {"other": action}}, {"demo": {"table_action": "x"}}):
        path.write_text(json.dumps(bad))
        with _pytest.raises(SystemExit):
            deploy_dive.load_flights(path)
    bundle = 'const INJECTED = "__CDC_FLIGHTS__";'
    injected = deploy_dive.inject_flights(bundle, flights)
    literal = injected.split("= ", 1)[1].rstrip(";")
    assert json.loads(json.loads(literal)) == flights
    with _pytest.raises(SystemExit, match="exactly once"):
        deploy_dive.inject_flights("no placeholder", flights)
    # The owner: the one viewer who can act (dive/src/owner.ts).
    owned = deploy_dive.inject_owner('const INJECTED_OWNER = "__CDC_OWNER__";', "alice")
    assert owned == 'const INJECTED_OWNER = "alice";'
    for bad in ("", "__CDC_OWNER__"):
        with _pytest.raises(SystemExit, match="not a user name"):
            deploy_dive.inject_owner('"__CDC_OWNER__"', bad)
    with _pytest.raises(SystemExit, match="exactly once"):
        deploy_dive.inject_owner("no placeholder", "alice")

    keys = {
        action: list(deploy_dive.FLIGHT_CONFIG["table-action"]),
        membership: list(deploy_dive.FLIGHT_CONFIG["table-membership"]),
    }

    class Fake:
        def __init__(self, owner="alice", grants=()):
            self.owner, self.grants = owner, grants

        def execute(self, sql, parameters=None):
            flight = sql.split("'")[1]
            if "MD_GET_FLIGHT(" in sql:
                rows = [(self.owner, 3)]
            elif "MD_GET_FLIGHT_VERSION" in sql:
                assert "version_number := 3" in sql
                rows = [(keys[flight],)]
            else:
                rows = list(self.grants)
            return SimpleNamespace(fetchone=lambda: rows[0], fetchall=lambda: rows)

    assert deploy_dive.check_flights(Fake(), flights, "alice") == []
    # Owner-only: the owner's own grant is fine; RUN to anyone else refuses the deploy.
    own = (("USER", "alice", "RUN"), ("USER", "someone", "MODIFY"))
    assert deploy_dive.check_flights(Fake(grants=own), flights, "alice") == []
    for grant in (
        ("ORGANIZATION", None, "RUN"),
        ("ROLE", "ops", "run"),
        ("USER", "someone", "RUN"),
    ):
        with _pytest.raises(SystemExit, match="granted RUN to .*owner-only"):
            deploy_dive.check_flights(Fake(grants=(grant,)), flights, "alice")
    with _pytest.raises(SystemExit, match="owned by"):
        deploy_dive.check_flights(Fake(owner="someone"), flights, "alice")
    keys[action] = keys[action][:-1] + ["CDC_NEW"]
    with _pytest.raises(SystemExit, match="missing .*extra"):
        deploy_dive.check_flights(Fake(), flights, "alice")


def test_the_run_grant_check_guards_only_wired_action_flights(capsys):
    """A read-only deploy (no --flights) wires no action Flight: it skips the RUN grant
    check and says so. One that wires them refuses on any RUN grant but the owner's,
    before it changes anything (no warning mode)."""
    flight = str(uuid.uuid4())

    class Fake:
        def __init__(self):
            self.seen = []

        def execute(self, sql, parameters=None):
            self.seen.append(sql)
            if sql == "SELECT current_user":
                rows = [("alice",)]
            elif "MD_GET_FLIGHT(" in sql:
                rows = [("alice", 1)]
            elif "MD_GET_FLIGHT_VERSION" in sql:
                rows = [(list(deploy_dive.FLIGHT_CONFIG["table-action"]),)]
            elif "MD_LIST_FLIGHT_GRANTEES" in sql:
                rows = [("ORGANIZATION", None, "RUN")]
            else:
                rows = []
            return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0])

    share = "md:_share/cdc_ops/" + str(uuid.uuid4())
    args = dict(share=share, title="t", expect_user="alice", database="cdc_ops", content="x")
    fake = Fake()
    deploy_dive.deploy(fake, **args)
    assert deploy_dive.NO_ACTIONS in capsys.readouterr().out
    assert not any("FLIGHT" in sql for sql in fake.seen)
    assert any("MD_CREATE_DIVE" in sql for sql in fake.seen)
    fake = Fake()
    with pytest.raises(SystemExit, match="granted RUN to organization"):
        deploy_dive.deploy(fake, **args, flights={"demo": {"table_action": flight}})
    assert not any("CREATE" in sql or "MD_" in sql and "FLIGHT" not in sql for sql in fake.seen)


@LOCAL
def test_a_deleting_or_deleted_source_needs_action(scenario):
    """A deleting source's lifecycle (from its delete audit rows, then refusals) reaches
    the source's status; its refused runs read deleted, not failed, and its tables wait."""
    s, h, con = scenario, scenario.h, scenario.con
    caught_up_items(h)
    ops_apply.report_apply(con, h.config, "a-ok", [])
    status = lambda: [r for r in s.ops.read_query("sourceStatus") if r["source_id"] == SOURCE][0]  # noqa: E731
    assert status()["lifecycle"] is None  # active
    # Delete: the newest delete-source audit row decides.
    for state, lifecycle in (("waiting", "deleting"), ("done", "deleted")):
        audit(
            con,
            h,
            str(uuid.uuid4()),
            "delete-source",
            {"expected_epoch": 1},
            False,
            status=state,
            lifecycle=lifecycle,
        )
        assert status()["lifecycle"] == lifecycle
    ops_apply.report_apply(con, h.config, "refused", [], status="failed", error="SourceDeleted")
    assert status()["apply_health"] == "deleted"  # not `failed`
    assert {r["status"] for r in s.ops.read_query("tableStatus") if r["status"] != "removed"} <= {
        "waiting",
        "needs_action",
    }


@LOCAL
def test_a_quarantine_stays_in_gaps_after_the_resync_that_closes_it(scenario):
    """The "Quarantine" action's real run is kept in the audit, so its gap stays listed after a
    rebuild clears apply_status.quarantines: open until a backfill generation created after it
    publishes, then closed. The same unit in both places is listed once; dry runs and refusals
    add nothing; a record with no audit row keeps open unknown (operator drill, 2026-12-03)."""
    s, h, con = scenario, scenario.h, scenario.con
    start, end, commit = (
        (0x8B << 32) | 0xA40005F8,
        (0x8B << 32) | 0xA8000F58,
        (0x8B << 32) | 0xA8000A80,
    )
    observed = dict(unit_start_lsn=start, unit_end_lsn=end, blocked_commit_lsn=commit, epoch=1)
    inputs = {"table": "public.q", "expected_epoch": 1}
    audit(con, h, str(uuid.uuid4()), "quarantine", inputs, True, status="would", observed=observed)
    audit(
        con, h, str(uuid.uuid4()), "quarantine", inputs, False, status="refused", observed=observed
    )
    # the table's own record of the same unit, and another unit with no audit row (a CLI quarantine)
    other = (0x8B << 32) | 0x10
    quarantines = json.dumps(
        [
            {"v": 1, "epoch": 1, "commit_lsn": commit, "unit_start_lsn": start, "unit_end_lsn": end,
             "created_at": "2026-12-03 19:39:13+00"},
            {"v": 1, "epoch": 1, "commit_lsn": other, "unit_start_lsn": other, "unit_end_lsn": other + 8,
             "created_at": "2026-12-03 19:00:00+00"},
        ]
    )  # fmt: skip
    con.execute(
        "INSERT INTO cdc_ops.main.apply_status BY NAME SELECT ? AS source_id, 99 AS relation_id, "
        "'public' AS schema_name, 'q' AS table_name, 'live' AS state, ? AS quarantines",
        [SOURCE, quarantines],
    )

    def gaps():
        return [
            r
            for r in s.ops.read_query("tableGaps")
            if r["kind"] == "quarantine" and r["table_name"] == "public.q"
        ]

    unit = "Batch 8B/A40005F8..8B/A8000F58 quarantined"
    # a dry run and a refusal alone add nothing: the table's own record, open unknown
    assert {r["what"]: r["open"] for r in gaps()}[unit] is None
    audit(con, h, str(uuid.uuid4()), "quarantine", inputs, False, status="done", observed=observed)
    listed = gaps()
    assert sorted(r["what"] for r in listed) == sorted([unit, "Batch 8B/10..8B/18 quarantined"])
    by_what = {r["what"]: r for r in listed}
    assert by_what[unit]["open"] is True  # the audit's row wins: no rebuild yet
    assert by_what["Batch 8B/10..8B/18 quarantined"]["open"] is None  # no audit row: as before
    # an older generation published before the quarantine doesn't close it
    con.execute(
        "INSERT INTO cdc_ops.main.backfill_status (source_id,generation_id,table_name,state,created_at) "
        "VALUES (?,'g-old','public.q','published',current_timestamp - INTERVAL 1 DAY)",
        [SOURCE],
    )
    assert {r["what"]: r["open"] for r in gaps()}[unit] is True
    # the resync: a generation created after the quarantine, still building, then published
    con.execute(
        "INSERT INTO cdc_ops.main.backfill_status (source_id,generation_id,table_name,state,created_at) "
        "VALUES (?,'g-new','public.q','catching_up',current_timestamp + INTERVAL 1 SECOND)",
        [SOURCE],
    )
    assert {r["what"]: r["open"] for r in gaps()}[unit] is True
    con.execute(
        "UPDATE cdc_ops.main.backfill_status SET state = 'published' WHERE generation_id = 'g-new'"
    )
    # the rebuild clears the table's own record; the gap stays, closed
    con.execute("UPDATE cdc_ops.main.apply_status SET quarantines = '[]' WHERE table_name = 'q'")
    (closed,) = gaps()
    assert (closed["what"], closed["open"]) == (unit, False)


@LOCAL
def test_the_panel_reads_a_deletes_drop_list_and_dba_statements(scenario):
    """delete-source puts what it drops itself and the statements left for a DBA at the top
    of its result, not in `observed`: a source set up before the pipeline tracked what it
    created drops nothing and leaves everything to the DBA (as a demo dry run found)."""
    s, h, con = scenario, scenario.h, scenario.con
    dba = ["DROP PUBLICATION cdc_pub;", "SELECT pg_drop_replication_slot('cdc_slot');"]
    audit(
        con,
        h,
        EXAMPLE_RUN,
        "delete-source",
        {"expected_epoch": 1},
        True,
        request_id=EXAMPLE_REQUEST,
        status="would",
        drop=[],
        dba=dba,
        retained_bytes=0,
        would_unschedule=[{"command": "ingest", "name": "cdc-x-ingest", "id": "i"}],
    )
    (row,) = s.ops.read_query("auditRun")
    assert row["action"] == "delete-source" and row["status"] == "would"
    assert json.loads(row["drops"]) == [] and json.loads(row["dba"]) == dba
    # the Flights whose schedules it would turn off; none yet on a real run
    assert json.loads(row["would_unschedule"])[0]["command"] == "ingest" and row["flights"] is None
    # The real run writes what it dropped as `dropped`, and repeats the DBA statements as its
    # next steps (the panel shows them once).
    dropped = [{"kind": "slot", "name": "cdc_slot"}, {"kind": "publication", "name": "cdc_pub"}]
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "delete-source",
        {"expected_epoch": 1, "preview_id": EXAMPLE_RUN},
        False,
        request_id=EXAMPLE_REQUEST,
        status="done",
        lifecycle="deleted",
        dropped=dropped,
        dba=dba[:1],
        next_steps=[f"the DBA runs: {dba[0]}"],
        flights=[{"command": "ingest", "name": "cdc-x-ingest", "id": "i", "status": "unscheduled"}],
    )
    (row,) = s.ops.read_query("auditRun")
    assert row["dry_run"] is False and row["status"] == "done"
    assert json.loads(row["drops"]) == dropped and json.loads(row["dba"]) == dba[:1]
    assert (
        json.loads(row["flights"])[0]["status"] == "unscheduled" and row["would_unschedule"] is None
    )


def test_a_128_membership_flight_takes_the_dives_add_without_its_mode_keys():
    """The Dive's add omits CDC_MODE and CDC_IGNORE_DELETES (they arrived with append
    capture). A membership Flight built since then declares them; its parser reads an absent
    key as blank, and blank means the defaults (keyed, deletes applied), which hash exactly as
    the explicit defaults. So the Dive's dry and real runs are accepted and their preview
    matches, before any deploy. (Whether MotherDuck starts a run whose config omits a declared
    key is checked once live, with an Enable dry run.)"""
    from cdc_flight import membership_flight
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    assert {"CDC_MODE", "CDC_IGNORE_DELETES"} <= set(FLIGHT_CONFIG["table-membership"])
    for run in ("dry", "real"):
        sent = SNAPSHOT["actions"]["add"]["forms"][0][run]
        assert "CDC_MODE" not in sent and "CDC_IGNORE_DELETES" not in sent
        absent = membership_flight.parse(sent, membership_flight.MEMBERSHIP)
        explicit = membership_flight.parse(
            {**sent, "CDC_MODE": "keyed", "CDC_IGNORE_DELETES": "0"}, membership_flight.MEMBERSHIP
        )
        assert absent.action == "add" and absent.values == explicit.values


@LOCAL
def test_finish_recovery_repeats_the_last_transition_exactly(scenario):
    """WAL limit and slot -> a leftover slot's Finish recovery: the newest completed epoch
    transition with its inputs, an LSN above 2^32 as X/Y, so the repeat sends exactly the
    Flight's own confirmation and never begins another epoch."""
    from cdc_flight import epoch_flight

    s, h, con = scenario, scenario.h, scenario.con
    recover = epoch_flight.confirmation(SOURCE, "recover-slot", 1)
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "recover-slot",
        {"expected_epoch": 1, "confirm": recover},
        False,
        status="done",
    )
    (last,) = s.ops.read_query("lastTransition")
    assert (last["action"], last["expected_epoch"], last["confirm"]) == ("recover-slot", 1, recover)
    to_lsn = (5 << 32) + 0xAB
    skip = epoch_flight.confirmation(SOURCE, "skip-to-lsn", 2, to_lsn)
    audit(
        con,
        h,
        str(uuid.uuid4()),
        "skip-to-lsn",
        {"expected_epoch": 2, "to_lsn": to_lsn, "confirm": skip},
        False,
        status="done",
    )
    audit(
        con, h, str(uuid.uuid4()), "recover-slot", {"expected_epoch": 9}, True, status="would"
    )  # a dry run
    (last,) = s.ops.read_query("lastTransition")
    assert (last["action"], last["expected_epoch"], last["to_lsn"]) == ("skip-to-lsn", 2, "5/AB")
    assert (
        last["confirm"] == skip == f"SKIP {SOURCE} TO {last['to_lsn']}"
    )  # actions.ts flightLiteral


def test_without_a_delete_audit_a_sourcedeleted_refusal_still_labels_the_source(tmp_path):
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status,error) "
            "VALUES ('gone','r',NULL,current_timestamp,'failed','SourceDeleted')"
        )
    rows = read(path, "sourceStatus")[1]
    assert [(r["source_id"], r["lifecycle"]) for r in rows] == [("gone", "deleting_or_deleted")]


# PostgreSQL TLS (the run rows' TLS columns): the weakest connecting writer per source.
CA = "rds-us-east-1"
VERIFIED = dict(tls_mode="verify-full", tls_ca=CA, tls_in_use=True)


def tls_row(s):
    """The source's tls row and its setup check's TLS line (None and "unknown" if the
    source has no row)."""
    reads = s.ops.read()
    rows = [r for r in reads["tls"] if r["source_id"] == SOURCE]
    cell = rows[0]["tls"] if rows else "unknown"
    return (rows[0] if rows else None), cell, reads


def ingest_tls(con, h, run_id=None, **tls):
    write_ingest(con, h, run_id=run_id or uuid.uuid4().hex, **tls)


def backfill_tls(con, h, run_id, **tls):
    Backfill(
        con, BackfillConfig(**vars_of(h.config)), adapter=PostgresAdapter()
    ).initialize()  # report_backfill reads it
    ops_apply.report_backfill(con, h.config, run_id, table="public.third", tls=tls or None)


def audit_tls(con, h, run_id, action, **tls):
    assert write_audit(
        con,
        h.config.database,
        SOURCE,
        run_id,
        action,
        {},
        False,
        json.dumps(dict(action=action, run_id=run_id)),
        tls=tls or None,
    )


def age(con, table, run_id, interval):
    con.execute(
        f"UPDATE cdc_ops.main.{table} SET written_at=current_timestamp-INTERVAL {interval} "
        "WHERE run_id=?",
        [run_id],
    )


@LOCAL
@pytest.mark.parametrize(
    "tls, label, warn",
    [
        (dict(), "unknown", False),  # a pre-TLS build: quiet, the column says unknown
        (VERIFIED, f"verify-full ({CA})", False),
        (dict(tls_mode="require", tls_in_use=True), "encrypted, not verified", True),
        (dict(tls_mode="prefer", tls_in_use=False), "PLAINTEXT", True),  # silent fallback
        (dict(tls_mode="require"), "requested only", True),  # T2: short of the target
        (dict(tls_mode="verify-full", tls_ca=CA), "not yet connected", False),  # fails closed
    ],
)
def test_tls_states_from_the_ingest_run_rows(scenario, tls, label, warn):
    ingest_tls(scenario.con, scenario.h, **tls)
    row, cell, _ = tls_row(scenario)
    assert row["tls"] == label and row["warn"] is warn and cell == label
    assert row["breakdown"].startswith(f"ingest {label} (as of ")


@LOCAL
def test_tls_negotiated_survives_a_run_that_opened_no_connection(scenario):
    """N2: the negotiated value is the newest row that has one, and only counts as
    verified if that run itself was verify-full."""
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, run_id="old", **VERIFIED)
    age(con, "ingest_runs", "old", "1 HOUR")
    ingest_tls(con, h, run_id="new", tls_mode="verify-full", tls_ca=CA)  # failed: no connection
    row, cell, _ = tls_row(s)
    assert row["tls"] == cell == f"verify-full ({CA})" and row["warn"] is False


@LOCAL
def test_tls_a_verify_full_request_never_inherits_an_older_unverified_connection(scenario):
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, run_id="old", tls_mode="require", tls_in_use=True)
    age(con, "ingest_runs", "old", "1 HOUR")
    ingest_tls(con, h, run_id="new", tls_mode="verify-full", tls_ca=CA)  # rebuilt, not yet run
    row, _, _ = tls_row(s)
    assert row["tls"] == "not yet connected" and row["warn"] is False


@LOCAL
def test_tls_the_weakest_connecting_writer_shows_with_a_breakdown(scenario):
    """T1: TLS is baked per bundle, so a backfill or a connecting action built without
    --pg-ca weakens the source even when ingest is verify-full."""
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, **VERIFIED)
    backfill_tls(con, h, "b1", tls_mode="require", tls_in_use=True)
    row, cell, _ = tls_row(s)
    assert row["tls"] == cell == "encrypted, not verified" and row["warn"] is True
    assert row["breakdown"].startswith("backfill encrypted, not verified (as of ")
    assert f"; ingest verify-full ({CA}) (as of " in row["breakdown"]
    audit_tls(con, h, "a1", "add", tls_mode="prefer", tls_in_use=False)
    row, cell, _ = tls_row(s)
    assert row["tls"] == cell == "PLAINTEXT" and row["breakdown"].startswith("action add PLAINTEXT")


@LOCAL
def test_tls_actions_that_never_connect_never_count(scenario):
    """A table action's audit row has NULL TLS (it never connects); a connecting action's
    pre-TLS row is NULL too. Neither is a writer, and neither shows up as unknown."""
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, **VERIFIED)
    audit_tls(con, h, "p1", "pause")
    audit_tls(con, h, "a0", "add")  # pre-TLS build of a connecting action
    row, _, reads = tls_row(s)
    assert row["tls"] == f"verify-full ({CA})" and row["warn"] is False
    assert "action" not in row["breakdown"]


@LOCAL
def test_tls_old_runs_age_out_per_writer(scenario):
    """backfill_runs and audit are never pruned: a 40-day-old one-off backfill must not
    mark the source; ingest's own rows age out with its 7-day retention."""
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, **VERIFIED)
    backfill_tls(con, h, "b-old", tls_mode="require", tls_in_use=True)
    age(con, "backfill_runs", "b-old", "40 DAY")
    row, _, _ = tls_row(s)
    assert row["tls"] == f"verify-full ({CA})" and "backfill" not in row["breakdown"]
    backfill_tls(con, h, "b-recent", tls_mode="require", tls_in_use=True)
    age(con, "backfill_runs", "b-recent", "29 DAY")
    assert tls_row(s)[0]["tls"] == "encrypted, not verified"


@LOCAL
def test_tls_is_per_source(scenario):
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, **VERIFIED)
    con.execute(
        "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,written_at,status,tls_mode,"
        "tls_in_use) VALUES ('other','o1',current_timestamp,'drained','disable',false)"
    )
    row, _, reads = tls_row(s)
    assert row["tls"] == f"verify-full ({CA})"
    (other,) = [r for r in reads["tls"] if r["source_id"] == "other"]
    assert other["tls"] == "PLAINTEXT" and other["warn"] is True


@LOCAL
@pytest.mark.parametrize("backfill_first", [True, False])
def test_tls_a_tie_goes_to_the_weaker_evidence_whatever_the_row_order(scenario, backfill_first):
    """L1: verify-full and not yet connected share a rank; the source reads the weaker
    evidence (not yet connected) in either insertion order."""
    s, h, con = scenario, scenario.h, scenario.con
    writes = [
        lambda: backfill_tls(con, h, "b1", tls_mode="verify-full", tls_ca=CA),  # not yet run
        lambda: ingest_tls(con, h, **VERIFIED),
    ]
    for write in writes if backfill_first else reversed(writes):
        write()
    row, cell, _ = tls_row(s)
    assert row["tls"] == cell == "not yet connected" and row["warn"] is False
    assert row["breakdown"].startswith("backfill not yet connected")


@LOCAL
def test_tls_a_pending_request_is_dated_by_its_own_row(scenario):
    """L2: for not yet connected (and requested only) the time shown is the request's row,
    not the older negotiated one."""
    s, h, con = scenario, scenario.h, scenario.con
    ingest_tls(con, h, run_id="old", tls_mode="require", tls_in_use=True)
    age(con, "ingest_runs", "old", "2 DAY")
    ingest_tls(con, h, run_id="new", tls_mode="verify-full", tls_ca=CA)
    (new_at,) = con.execute(
        "SELECT epoch(written_at)::VARCHAR FROM cdc_ops.main.ingest_runs WHERE run_id='new'"
    ).fetchone()
    row, _, _ = tls_row(s)
    assert row["breakdown"] == f"ingest not yet connected (as of @{new_at}@)"


@LOCAL
def test_table_status_from_the_flights_own_rows(scenario):
    """Overview's table rows: paused, rebuilding and unknown per table, its changes over 7
    days, and Waiting for every table once the source's apply stops running."""
    s, con = scenario, scenario.con
    src = "healthy"
    ingest_at(con, src, [60, 180, 300])
    apply_at(con, src, [60, 180, 300])
    for rel, name, state in (
        (1, "a", "live"),
        (2, "b", "paused"),
        (3, "c", "live"),
        (4, "d", "odd"),
    ):
        con.execute(
            "INSERT INTO cdc_ops.main.apply_status (source_id,relation_id,schema_name,table_name,state) "
            "VALUES (?,?,'public',?,?)",
            [src, rel, name, state],
        )
    con.execute(
        "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status,events) "
        "VALUES (?,'x','public.a',current_timestamp-INTERVAL 2 MINUTE,'caught_up',5),"
        "(?,'y','public.a',current_timestamp,'caught_up',0)",
        [src, src],
    )
    con.execute(
        "INSERT INTO cdc_ops.main.backfill_status (source_id,generation_id,table_name,state,created_at) "
        "VALUES (?,'g3','public.c','snapshotting',current_timestamp),"
        "(?,'g0','public.a','published',current_timestamp - INTERVAL 1 DAY)",
        [src, src],
    )

    def read():
        return {
            r["table_name"]: r for r in s.ops.read_query("tableStatus") if r["source_id"] == src
        }

    tables = read()
    assert {t: r["status"] for t, r in tables.items()} == {
        "public.a": "ok",
        "public.b": "paused",
        "public.c": "rebuilding",
        "public.d": "unknown",
    }
    assert tables["public.a"]["changes_7d"] == 5 and tables["public.b"]["changes_7d"] == 0
    # Apply stops: a healthy table waits on its source; held states keep theirs.
    con.execute(
        "UPDATE cdc_ops.main.apply_runs SET written_at=written_at-INTERVAL 3 HOUR "
        "WHERE source_id=? AND table_name IS NULL",
        [src],
    )
    tables = read()
    assert tables["public.a"]["status"] == "waiting"
    assert tables["public.b"]["status"] == "paused"


@LOCAL
def test_sync_marks_per_table(scenario):
    """Overview's sync marks: per table, 28 marks of 6 h, oldest first. ok and held
    statuses count, a failed whole run counts against every table of its source, and a
    mark with neither is none."""
    s, con = scenario, scenario.con
    src = "ticks"
    for rel, name in ((1, "a"), (2, "b")):
        con.execute(
            "INSERT INTO cdc_ops.main.apply_status (source_id,relation_id,schema_name,table_name,state) "
            "VALUES (?,?,'public',?,'live')",
            [src, rel, name],
        )
    (now_k,) = con.execute("SELECT floor(epoch(current_timestamp) / 21600)::BIGINT").fetchone()

    def run(table, status, marks_ago, events=0):
        con.execute(
            "INSERT INTO cdc_ops.main.apply_runs (source_id,run_id,table_name,written_at,status,events) "
            "VALUES (?,'r',?,to_timestamp((? - ?) * 21600 + 60),?,?)",
            [src, table, now_k, marks_ago, status, events],
        )

    run("public.a", "caught_up", 0, 5)
    run("public.a", "caught_up", 1, 3)
    run("public.a", "needs_action", 1)
    run("public.a", "needs_resync", 2)
    run("public.a", "busy", 3)
    run(None, "failed", 4)  # a whole run: every table of the source
    run("public.b", "capped", 4, 7)
    run("public.a", "caught_up", 40)  # outside the window
    marks = {
        r["table_name"]: r["marks"].split(",")
        for r in s.ops.read_query("syncMarks")
        if r["source_id"] == src
    }
    assert sorted(marks) == ["public.a", "public.b"]
    a = marks["public.a"]
    assert len(a) == 28 and a[::-1][:5] == ["ok", "some", "failed", "none", "failed"]
    b = marks["public.b"]
    assert b[-5] == "some" and b[-1] == "none"


_preview_spec = importlib.util.spec_from_file_location(
    "dive_preview", ROOT / "scripts" / "dive_preview.py"
)
dive_preview = importlib.util.module_from_spec(_preview_spec)
_preview_spec.loader.exec_module(dive_preview)


def test_a_recover_queues_live_tables_before_apply_marks_them(tmp_path):
    """Right after a "Recover slot" or "Skip to LSN", every table needs a rebuild, but apply hasn't
    marked it yet: its row still reads live on the old epoch (operator drill, 2026-12-03). The
    epoch the action began comes from its audit row at once, so a live table on an older epoch
    reads Queued (an insert-only one needs its own Resync). A dry run, a refusal, a rebuilt
    table and another source are unaffected."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        for src in ("rec", "calm", "reused"):
            # ingest hasn't reported the new epoch yet: still 1
            con.execute(
                "INSERT INTO ingest_status BY NAME SELECT ? AS source_id, current_timestamp AS written_at,"
                " epoch_us(current_timestamp) AS status_as_of, 'drained' AS status, 1 AS epoch,"
                " 100 AS checkpoint_lsn",
                [src],
            )
        rows = [
            ("rec", 1, "keyed", "live", 1, None),  # not yet marked: queued
            ("rec", 2, "events", "live", 1, "append"),  # insert-only: its own Resync
            ("rec", 3, "done", "live", 2, None),  # already rebuilt on epoch 2
            ("rec", 4, "marked", "needs_resync", 1, None),  # apply marked it: queued too
            ("calm", 5, "keyed", "live", 1, None),  # another source: no recover
            (
                "reused",
                6,
                "keyed",
                "live",
                1,
                None,
            ),  # its id's old source recovered, then was deleted
        ]
        for src, rel, t, state, epoch, mode in rows:
            con.execute(
                "INSERT INTO apply_status BY NAME SELECT ? AS source_id, ? AS relation_id,"
                " 'public' AS schema_name, ? AS table_name, ? AS state, ? AS epoch, 100 AS applied_lsn,"
                " ? AS capture_mode, current_timestamp AS applied_through_commit_ts,"
                " ? AS applied_through_epoch, 100 AS applied_through_lsn",
                [src, rel, t, state, epoch, mode, epoch],
            )

    def audit_row(src, dry_run, status, epoch, action="recover-slot", days_ago=0):
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS cdc_ops")
            con.execute(
                "INSERT INTO cdc_ops.main.audit BY NAME SELECT ? AS source_id, 'r' AS run_id,"
                " current_timestamp - to_days(?::INTEGER) AS written_at, ? AS action,"
                " '{\"expected_epoch\": 1}' AS inputs, ? AS dry_run,"
                " json_object('status', ?, 'epoch', ?)::VARCHAR AS result",
                [src, days_ago, action, dry_run, status, epoch],
            )

    def kinds():
        _, out = read(path, "tableStatus")
        return {(r["source_id"], r["table_name"]): r["kind"] for r in out}

    # a dry run and a refusal begin nothing
    audit_row("rec", True, "would", 2)
    audit_row("rec", False, "refused", 2)
    assert kinds()[("rec", "public.keyed")] != "queued"
    audit_row("rec", False, "done", 2)
    # a reused source id: the old source recovered to epoch 3, then was deleted; the new one is at epoch 1
    audit_row("reused", False, "done", 3, days_ago=10)
    audit_row("reused", False, "done", None, action="delete-source", days_ago=9)
    got = kinds()
    assert got[("rec", "public.keyed")] == "queued"
    assert got[("rec", "public.events")] == "needs_resync"
    assert got[("rec", "public.done")] != "queued"
    assert got[("rec", "public.marked")] == "queued"
    assert got[("calm", "public.keyed")] != "queued"
    assert got[("reused", "public.keyed")] != "queued"


def test_each_table_status_rule(tmp_path):
    """The redesign's table statuses (queries.ts tableStatus), one per rule, on the preview's
    hand-written sources: paused near expiry, stale, rebuilding (with who started it), not
    enabled; a recovery's rebuilt, rebuilding, failed and queued; and Waiting for every
    table of a source whose sync stopped."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        con.execute(dive_preview.DEMO)
        con.execute(dive_preview.STATES)
        # down: its slot was lost; its live, caught-up table waits on the source
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'down' AS source_id, current_timestamp AS written_at,"
            " 1 AS epoch, 10 AS checkpoint_lsn, 'failed' AS status, 'SlotLost' AS error,"
            " current_timestamp AS last_failure_at, 'SlotLost' AS last_failure_error,"
            ' \'[{"v":1,"name":"s","epoch":1,"is_current":true,"wal_status":"lost"}]\' AS slots'
        )
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'down' AS source_id, 1 AS relation_id,"
            " 'public' AS schema_name, 'a' AS table_name, 'live' AS state, 1 AS epoch, 10 AS applied_lsn"
        )
        # stuck: its slot looks healthy but can't decode (ingest marked it unusable). The slot alone
        # stops its tables, as a lost slot does, even before ingest's health reads failed.
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'stuck' AS source_id, current_timestamp AS written_at,"
            " epoch_us(current_timestamp) AS status_as_of, 1 AS epoch, 10 AS checkpoint_lsn, 'drained' AS status,"
            ' \'[{"v":1,"name":"s","epoch":1,"is_current":true,"wal_status":"reserved","unusable":true,'
            '"retained_bytes":4096,"safe_wal_size":1073741824}]\' AS slots'
        )
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'stuck' AS source_id, 1 AS relation_id,"
            " 'public' AS schema_name, 'a' AS table_name, 'live' AS state, 1 AS epoch, 10 AS applied_lsn"
        )
        # S2: the rules a lone row decides.
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'tpcc' AS source_id, rel AS relation_id,"
            " 'public' AS schema_name, t AS table_name, 'live' AS state, 1 AS epoch,"
            " lsn AS applied_lsn, current_timestamp - INTERVAL (m) MINUTE AS applied_through_commit_ts,"
            " 1 AS applied_through_epoch, tlsn AS applied_through_lsn"
            " FROM (VALUES (41, 'unknown_time', 6000, 5000, 600),"  # pair isn't its position
            " (42, 'day_behind', 6000, 6000, 1500)) v(rel, t, lsn, tlsn, m)"
        )
        # nodur: ingest's durable pair isn't its checkpoint, so how far behind is unknown.
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'nodur' AS source_id,"
            " current_timestamp AS written_at, epoch_us(current_timestamp) AS status_as_of,"
            " 'drained' AS status, 1 AS epoch, 9000 AS checkpoint_lsn,"
            " current_timestamp AS durable_through_commit_ts, 1 AS durable_through_epoch,"
            " 8000 AS durable_through_lsn"
        )
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'nodur' AS source_id, 1 AS relation_id,"
            " 'public' AS schema_name, 'b' AS table_name, 'live' AS state, 1 AS epoch,"
            " 5000 AS applied_lsn, current_timestamp - INTERVAL 3 HOUR AS applied_through_commit_ts,"
            " 1 AS applied_through_epoch, 5000 AS applied_through_lsn"
        )
        # farp: paused, its pin three days from expiry.
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'farp' AS source_id, 7 AS relation_id,"
            " 'public' AS schema_name, 'p' AS table_name, 'paused' AS state, 1 AS epoch,"
            " current_timestamp - INTERVAL 1 HOUR AS held_since"
        )
        con.execute(
            "INSERT INTO compaction_status BY NAME SELECT 'farp' AS source_id,"
            ' current_timestamp AS written_at, \'[{"v":1,"kind":"table","relation_id":7,'
            "\"expires_at_us\":' || epoch_us(current_timestamp + INTERVAL 3 DAY) || '}]' AS pins"
        )
    _, rows = read(path, "tableStatus")
    got = {(r["source_id"], r["table_name"]): (r["status"], r["kind"]) for r in rows}
    assert got[("tpcc", "public.orders")] == ("needs_action", "paused")  # 9 h to expiry
    assert got[("tpcc", "public.history")] == ("stale", "stale")  # 52 min behind
    assert got[("tpcc", "public.stock")] == ("rebuilding", "rebuilding")
    assert got[("tpcc", "public.stock_audit")] == ("not_enabled", "not_enabled")
    assert got[("tpcc", "public.district")] == ("ok", "ok")
    assert got[("app", "public.users")] == ("ok", "ok")  # rebuilt: live at epoch 2
    assert got[("app", "public.events")] == ("rebuilding", "rebuilding")
    assert got[("app", "public.sessions")] == ("needs_action", "rebuild_failed")
    assert got[("app", "public.webhooks")] == ("queued", "queued")
    assert got[("down", "public.a")] == ("waiting", "waiting")
    assert got[("stuck", "public.a")] == ("waiting", "waiting")
    assert got[("demo", "public.orders")] == ("ok", "ok")
    assert got[("tpcc", "public.unknown_time")] == ("ok", "ok")  # unknown is never stale
    assert got[("tpcc", "public.day_behind")] == ("needs_action", "stale")  # over 24 h
    assert got[("nodur", "public.b")] == ("ok", "ok")
    assert got[("farp", "public.p")] == ("paused", "paused")  # three days left
    by = {(r["source_id"], r["table_name"]): r for r in rows}
    for key in (("tpcc", "public.unknown_time"), ("nodur", "public.b")):
        assert by[key]["behind_s"] is None
    assert by[("farp", "public.p")]["expires_in_s"] > 2 * 86400
    stale = by[("tpcc", "public.history")]
    assert 52 * 60 - 5 <= stale["behind_s"] <= 52 * 60 + 5
    assert by[("tpcc", "public.stock")]["actor"] == "alice@example.com"
    assert by[("tpcc", "public.stock")]["actor_action"] == "resync"
    assert by[("tpcc", "public.orders")]["actor_action"] == "pause"
    assert by[("app", "public.sessions")]["detail"] == "OperationalError"
    # Last updated only when its (epoch, lsn) is the row's own position
    assert by[("tpcc", "public.district")]["updated_at_s"] is not None
    assert by[("down", "public.a")]["updated_at_s"] is None
    _, srcs = read(path, "sourceStatus")
    s = {r["source_id"]: r for r in srcs}
    assert s["tpcc"]["label"] == "tpcc" and s["tpcc"]["wal_pct"] == pytest.approx(62.0, abs=0.1)
    assert s["down"]["wal_status"] == "lost" and s["down"]["wal_pct"] is None
    assert s["stuck"]["wal_status"] == "reserved" and s["stuck"]["slot_unusable"] is True
    assert s["stuck"]["wal_pct"] is None
    assert s["down"]["slot_unusable"] is False and s["tpcc"]["slot_unusable"] is False
    assert s["demo"]["every_s"] == 120


RETIRED = '[["note","VARCHAR",25,-1,90,"2026-11-30T16:00:00+00:00"]]'
TYPE_DIFF = (
    '{"schema_version": "1", "changed": [{"column": "v", "old": "text",'
    ' "new": "character varying(10000)", "mirror_type": "VARCHAR"}]}'
)


def test_append_and_catalog_hold_states(tmp_path):
    """An insert-only table's states and facts, and the catalog-check and type holds,
    each decided from the writers' own stored texts."""
    from cdc_flight.core.apply import catalog_checks

    path = tmp_path / "cdc_ops.duckdb"
    update = (
        "append_update: an UPDATE on an insert-only table; resync it (an exact re-snapshot, "
        "which holds again if the table keeps changing rows), quarantine its unit, start it "
        "again from the log, or remove the table"
    )
    retyped = (
        "column 'v' changed type (its source type, under the same mirror type: values may "
        "differ); resync, or start-from-log for an append table"
    )
    rows = [
        # (table, state, capture_mode, detail, generation_id)
        ("chg", "needs_action", "append", update, "g0"),
        (
            "del",
            "needs_action",
            "append",
            update.replace("update", "delete").replace("UPDATE", "DELETE"),
            "g0",
        ),
        (
            "part",
            "needs_action",
            "append",
            catalog_checks.APPEND_REASONS["partitions_changed"],
            "g0",
        ),
        ("pk", "needs_resync", None, catalog_checks.REASONS["pk_replaced"], "g0"),
        ("wait", "needs_resync", None, catalog_checks.REASONS["column_rewrite"], "g0"),
        ("waits", "needs_resync", None, catalog_checks.REASONS["column_rewrite"], "g0"),
        ("typ", "needs_action", None, retyped, "g0"),
        ("facts", "live", "append", None, "g2facts0"),
        ("rfail", "live", "append", None, "g0"),
    ]
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'ap' AS source_id, current_timestamp AS written_at,"
            " 'drained' AS status, 1 AS epoch, 100 AS checkpoint_lsn,"
            ' \'[{"v":1,"relation_id":9,"table":"public.ident","reason":"append_identity",'
            '"detail":"public.ident: append mode needs REPLICA IDENTITY FULL",'
            '"held_since":"2026-11-11 10:00:00+00"}]\' AS holds'
        )
        for i, (t, state, mode, detail, gen) in enumerate(rows):
            con.execute(
                "INSERT INTO apply_status BY NAME SELECT 'ap' AS source_id, ? AS relation_id,"
                " 'public' AS schema_name, ? AS table_name, ? AS state, ? AS capture_mode, ? AS detail,"
                " 1 AS epoch, 100 AS applied_lsn, ? AS generation_id, current_timestamp AS held_since",
                [i + 10, t, state, mode, detail, gen],
            )
        con.execute(
            "UPDATE apply_status SET ignore_deletes = true, deletes_ignored = 3, last_truncate_lsn = 4294967336"
            " WHERE table_name = 'facts'"
        )
        con.execute("UPDATE apply_status SET schema_diff = ? WHERE table_name = 'typ'", [TYPE_DIFF])
        con.execute(
            "UPDATE apply_status SET retired_columns = ?, dropped_columns = 'remove',"
            " dropped_columns_source = 'table' WHERE table_name = 'typ'",
            [RETIRED],
        )
        con.execute(
            "UPDATE apply_status SET excluded_columns = '[\"email\",\"phone\"]' WHERE table_name = 'typ'"
        )
        con.execute(
            "UPDATE apply_status SET deletes = 'soft', deletes_source = 'table' WHERE table_name = 'typ'"
        )
        # facts: started from the log at S (its own generation), replacing g1 (kept aside)
        con.execute(
            "INSERT INTO backfill_status BY NAME SELECT 'ap' AS source_id, g AS generation_id,"
            " 'public.facts' AS table_name, m AS mode, st AS state, pin AS pin_lsn,"
            " current_timestamp - INTERVAL (h) HOUR AS created_at, current_timestamp - INTERVAL (h) HOUR AS updated_at"
            " FROM (VALUES ('abcdef0123456789', 'append_snapshot', 'replaced', 50, 3),"
            " ('g2facts0', 'log_incomplete', 'published', 4294967296 + 80, 1)) v(g, m, st, pin, h)"
        )
        # rfail: a newer re-snapshot failed beside its live mirror; first: its first snapshot failed
        for t, g in (("rfail", "gfail"), ("first", "gfirst")):
            con.execute(
                "INSERT INTO backfill_status BY NAME SELECT 'ap' AS source_id, ? AS generation_id,"
                " ? AS table_name, 'append_snapshot' AS mode, 'failed' AS state, current_timestamp AS created_at",
                [g, f"public.{t}"],
            )
            con.execute(
                "INSERT INTO backfill_runs BY NAME SELECT 'ap' AS source_id, 'r' AS run_id, current_timestamp AS written_at,"
                " ? AS table_name, ? AS generation_id, 'failed' AS status,"
                " 'the snapshot copy was interrupted; start over' AS detail",
                [f"public.{t}", g],
            )
        # new: registered, its snapshot refused over the limit; wait: resync waits for ingest
        con.execute(
            "INSERT INTO apply_runs BY NAME SELECT 'ap' AS source_id, 'a1' AS run_id,"
            " 'public.new' AS table_name, current_timestamp AS written_at, 'awaiting_generation' AS status"
        )
        for t, why in (
            (
                "new",
                "is 2000000000 bytes, over the append snapshot limit 1073741824 "
                "(CDC_APPEND_SNAPSHOT_MAX_BYTES): use start-from-log, or raise the limit",
            ),
            ("wait", "ingest has not yet passed the source key change; run ingest, then retry"),
        ):
            con.execute(
                "INSERT INTO backfill_runs BY NAME SELECT 'ap' AS source_id, 'b' AS run_id, current_timestamp AS written_at,"
                " ? AS table_name, NULL AS generation_id, 'refused' AS status, ? AS detail",
                [f"public.{t}", f"public.{t}: {why}"],
            )
        # waits: the same wait as this release reports it, a start with no generation
        con.execute(
            "INSERT INTO backfill_runs BY NAME SELECT 'ap' AS source_id, 'c' AS run_id, current_timestamp AS written_at,"
            " 'public.waits' AS table_name, '' AS generation_id, 'waiting_for_ingest' AS status,"
            ' \'public.waits: waiting for the "Ingest" Flight to pass the source key change; the resync'
            " starts after its next run' AS detail"
        )
        # not_started rows (hold_code): one current, one stale (older than
        # the source's newest full snapshot, the run r2's)
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'ns' AS source_id, rel AS relation_id, 'public' AS schema_name,"
            " t AS table_name, 'not_started' AS state, 'append' AS capture_mode, a AS as_of, r AS run_id"
            " FROM (VALUES (1, 'cur', 200, 'r2'), (2, 'old', 100, 'r1')) v(rel, t, a, r)"
        )
        con.execute(
            "INSERT INTO apply_runs BY NAME SELECT 'ns' AS source_id, r AS run_id, NULL AS table_name,"
            " current_timestamp - INTERVAL (m) MINUTE AS written_at, 'ok' AS status"
            " FROM (VALUES ('r1', 9), ('r2', 1)) v(r, m)"
        )
        # ns2: its newest run wrote no apply_status rows, so nothing reads as stale
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'ns2' AS source_id, 1 AS relation_id, 'public' AS schema_name,"
            " 'only' AS table_name, 'not_started' AS state, 100 AS as_of, 'r1' AS run_id"
        )
        con.execute(
            "INSERT INTO apply_runs BY NAME SELECT 'ns2' AS source_id, 'r9' AS run_id, NULL AS table_name,"
            " current_timestamp AS written_at, 'ok' AS status"
        )
        # fresh: registered by setup's start a minute ago, its backfill not begun: its first
        # copy. long: the same, but its first awaiting run is past FIRST_COPY_S: not started.
        con.execute(
            "INSERT INTO apply_runs BY NAME SELECT 'ap' AS source_id, 'a' || m AS run_id, t AS table_name,"
            " current_timestamp - INTERVAL (m) MINUTE AS written_at, 'awaiting_generation' AS status"
            " FROM (VALUES ('public.fresh', 1), ('public.long', 31), ('public.long', 1)) v(t, m)"
        )
    _, got = read(path, "tableStatus")
    assert [r["kind"] for r in got if r["source_id"] == "ns2"] == ["not_started"]
    assert {r["table_name"]: r["kind"] for r in got if r["source_id"] == "ns"} == {
        "public.cur": "not_started"
    }
    by = {r["table_name"].split(".")[1]: r for r in got if r["source_id"] == "ap"}
    kinds = {t: (r["status"], r["kind"], r["reason"]) for t, r in by.items()}
    assert kinds == {
        "chg": ("needs_action", "append_changed", "append_update"),
        "del": ("needs_action", "append_changed", "append_delete"),
        "part": ("needs_action", "catalog_changed", "partitions_changed"),
        "pk": ("needs_action", "catalog_changed", "pk_replaced"),
        "wait": ("needs_action", "catalog_changed", "column_rewrite"),
        "waits": ("needs_action", "catalog_changed", "column_rewrite"),
        "typ": ("needs_action", "type_changed", "type_changed"),
        "ident": ("needs_action", "append_invalid", None),
        "new": ("needs_action", "not_started", None),
        "fresh": ("rebuilding", "first_copy", None),
        "long": ("needs_action", "not_started", None),
        "first": ("needs_action", "rebuild_failed", None),
        # live: no apply run rows here, so their source reads as stopped
        "facts": ("waiting", "waiting", None),
        "rfail": ("waiting", "waiting", None),
    }
    assert by["ident"]["detail"] == "public.ident: append mode needs REPLICA IDENTITY FULL"
    # the held type change, passed through for the drawer's "(old → new)"; NULL elsewhere
    assert by["typ"]["schema_diff"] == TYPE_DIFF
    assert by["chg"]["schema_diff"] is None
    # the dropped columns and the setting, for the drawer; NULL from an older writer
    t = by["typ"]
    assert (t["retired_columns"], t["dropped_columns"], t["dropped_columns_source"]) == (
        RETIRED,
        "remove",
        "table",
    )
    assert (by["chg"]["retired_columns"], by["chg"]["dropped_columns"]) == (None, None)
    # the excluded columns, for the drawer's row; NULL when none
    assert by["typ"]["excluded_columns"] == '["email","phone"]'
    # the delete handling and where it comes from, for the drawer's row; NULL from an older writer
    assert (by["typ"]["deletes"], by["typ"]["deletes_source"]) == ("soft", "table")
    assert (by["chg"]["deletes"], by["chg"]["deletes_source"]) == (None, None)
    assert by["chg"]["excluded_columns"] is None
    assert "over the append snapshot limit" in by["new"]["detail"]
    assert by["first"]["detail"] == "the snapshot copy was interrupted; start over"
    assert by["rfail"]["rebuild_error"] == "the snapshot copy was interrupted; start over"
    assert (
        by["wait"]["waits_for_ingest"]
        and "ingest has not yet passed" in by["wait"]["refused_detail"]
    )
    assert by["waits"]["waits_for_ingest"]
    assert not by["pk"]["waits_for_ingest"] and by["pk"]["refused_detail"] is None
    f = by["facts"]
    assert (f["capture_mode"], f["ignore_deletes"], f["deletes_ignored"]) == ("append", True, 3)
    assert (f["last_truncate_lsn"], f["log_start_lsn"]) == ("1/28", "1/50")
    assert f["kept_aside"] == "public.facts__gen_abcdef01"


def test_a_held_tables_resync_reads_rebuilding(tmp_path):
    """A Needs action table with a resync running reads Rebuilding, keyed or insert-only
    (a keyed table used to keep its old hold, inviting a second Resync the Flight refuses).
    Without an active generation it stays held; a failed one leaves it held, with the error."""
    path = tmp_path / "cdc_ops.duckdb"
    retyped = (
        "column 'v' changed type (its source type, under the same mirror type: values may "
        "differ); resync, or start-from-log for an append table"
    )
    rows = [
        # (table, capture_mode, detail, newest generation's state or None)
        ("blk", None, "ConversionException: boom", "snapshotting"),
        ("typ", None, retyped, "catching_up"),
        ("chg", "append", "append_update: an UPDATE on an insert-only table", "snapshotting"),
        ("held", None, "ConversionException: boom", None),
        ("bad", None, "ConversionException: boom", "failed"),
    ]
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'k' AS source_id, current_timestamp AS written_at,"
            " 'drained' AS status, 1 AS epoch, 100 AS checkpoint_lsn"
        )
        for i, (t, mode, detail, gen) in enumerate(rows):
            con.execute(
                "INSERT INTO apply_status BY NAME SELECT 'k' AS source_id, ? AS relation_id,"
                " 'public' AS schema_name, ? AS table_name, 'needs_action' AS state, ? AS capture_mode,"
                " ? AS detail, 1 AS epoch, 100 AS applied_lsn, 'g0' AS generation_id,"
                " current_timestamp AS held_since",
                [i + 10, t, mode, detail],
            )
            if gen:
                con.execute(
                    "INSERT INTO backfill_status BY NAME SELECT 'k' AS source_id, ? AS generation_id,"
                    " ? AS table_name, 'snapshot' AS mode, ? AS state, current_timestamp AS created_at,"
                    " current_timestamp AS updated_at",
                    [f"g{t}", f"public.{t}", gen],
                )
        con.execute(
            "INSERT INTO backfill_runs BY NAME SELECT 'k' AS source_id, 'r' AS run_id, current_timestamp AS written_at,"
            " 'public.bad' AS table_name, 'gbad' AS generation_id, 'failed' AS status, 'copy interrupted' AS detail"
        )
    _, got = read(path, "tableStatus")
    by = {r["table_name"].split(".")[1]: r for r in got if r["source_id"] == "k"}
    assert {t: (r["status"], r["kind"]) for t, r in by.items()} == {
        "blk": ("rebuilding", "rebuilding"),
        "typ": ("rebuilding", "rebuilding"),
        "chg": ("rebuilding", "rebuilding"),
        "held": ("needs_action", "blocked"),
        "bad": ("needs_action", "blocked"),
    }
    assert by["bad"]["rebuild_error"] == "copy interrupted"


def test_the_dives_hold_texts_are_the_writers():
    """The stored detail texts the Dive matches (queries.ts) are the writers' own."""
    from cdc_flight.core.apply import catalog_checks

    sql = SNAPSHOT["queries"]["tableStatus"]["all"]
    for text in [*catalog_checks.REASONS.values(), *catalog_checks.APPEND_REASONS.values()]:
        assert text.replace("'", "''") in sql
    src = Path(__file__).parents[1] / "src" / "cdc_flight"
    assert (
        'f"append_{op}: an {op.upper()} on an insert-only table'
        in (src / "core/apply/append_apply.py").read_text()
    )
    assert (
        'f"column {column.name!r} changed type in PostgreSQL'
        in (src / "core/apply/mirror.py").read_text()
    )
    # The waiting start's texts (WAITING_FOR_INGEST), and an earlier release's refusal
    # (WAITS_FOR_INGEST: still matched in stored runs).
    backfill_src = (src / "core/backfill/backfill.py").read_text()
    assert backfill_src.count('waiting for the "Ingest" Flight to') == 2
    for reason in ("append_identity", "append_partitioned"):
        assert f'"{reason}"' in (src / "core/log/ingest_common.py").read_text()


def test_every_hold_code_has_a_dive_state():
    """The Dive maps each apply_status.hold_code to a state (queries.ts HOLD_CODE_KIND)."""
    from cdc_flight.core.ops.hold_codes import HOLD_CODES

    assert set(SNAPSHOT["hold_code_kind"]) == set(HOLD_CODES)


def test_a_hold_code_wins_over_the_stored_text(tmp_path):
    """A non-NULL hold_code decides the state; the stored texts are only the fallback for
    older writers (test_append_and_catalog_hold_states covers those)."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'hc' AS source_id, current_timestamp AS written_at,"
            " 'drained' AS status, 1 AS epoch, 100 AS checkpoint_lsn"
        )
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'hc' AS source_id, rel AS relation_id,"
            " 'public' AS schema_name, t AS table_name, st AS state, code AS hold_code, d AS detail,"
            " 1 AS epoch, 100 AS applied_lsn, current_timestamp AS held_since"
            " FROM (VALUES (1, 'del', 'needs_action', 'append_delete', 'some newer wording'),"
            " (2, 'poi', 'needs_action', 'poison', 'append_update: looks like an append hold'),"
            " (3, 'pk', 'needs_resync', 'pk_replaced', 'reworded'),"
            " (4, 'gone', 'needs_action', 'dropped', 'the source table was dropped'),"
            " (5, 'keyed', 'needs_action', 'append_keyed_frames', 'frames carry a key'),"
            " (6, 'old', 'needs_resync', 'epoch_changed', 'source epoch changed')) v(rel, t, st, code, d)"
        )
    _, rows = read(path, "tableStatus")
    got = {r["table_name"]: (r["kind"], r["reason"]) for r in rows if r["source_id"] == "hc"}
    assert got == {
        "public.del": ("append_changed", "append_delete"),
        "public.poi": ("blocked", "poison"),
        "public.pk": ("catalog_changed", "pk_replaced"),
        "public.gone": ("registry", "dropped"),
        "public.keyed": ("append_invalid", "append_keyed_frames"),
        "public.old": ("needs_resync", "epoch_changed"),
    }


def test_a_queued_rebuild_decides_its_tables_line(tmp_path):
    """A live request's state wins over what apply and the generation say; a queued one counts
    the ones the backfill Flight takes first; the newest batch is marked."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("USE cdc_ops")
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'q' AS source_id, current_timestamp AS written_at,"
            " 'drained' AS status, 1 AS epoch, 100 AS checkpoint_lsn"
        )
        for i, t in enumerate(["run", "wait", "stop", "blk", "q1", "q2", "done", "off"]):
            con.execute(
                "INSERT INTO apply_status BY NAME SELECT 'q' AS source_id, ? AS relation_id,"
                " 'public' AS schema_name, ? AS table_name, 'needs_resync' AS state, 1 AS epoch,"
                " 100 AS applied_lsn, current_timestamp AS held_since",
                [i + 1, t],
            )
        requests = [  # table, state, priority, attempts, minutes ago, batch
            ("run", "running", 1, 0, 9, "b2"),
            ("wait", "retry_wait", 1, 1, 9, "b2"),
            ("stop", "cancelling", 1, 0, 9, "b2"),
            ("blk", "blocked", 1, 0, 9, "b2"),
            ("q2", "queued", 1, 0, 7, "b2"),
            ("q1", "queued", 1, 0, 8, "b2"),
            ("done", "complete", 1, 0, 9, "b2"),
            ("off", "cancelled", 1, 0, 60, "b1"),
            ("fresh", "queued", 1, 1, 30, "b2"),  # tried once: behind the untried ones
        ]
        for t, state, priority, attempts, ago, batch in requests:
            con.execute(
                "INSERT INTO backfill_requests BY NAME SELECT 'q' AS source_id, ? AS request_id,"
                " ? AS batch_id, 'public.' || ? AS table_name, 'resync' AS kind, ? AS state,"
                " ? AS priority, ? AS attempts, 0 AS size_estimate,"
                " current_timestamp - INTERVAL (?) MINUTE AS asked_at,"
                " current_timestamp - INTERVAL (?) MINUTE AS queued_at",
                [t, batch, t, state, priority, attempts, ago, ago],
            )
    _, got = read(path, "tableStatus")
    by = {r["table_name"].split(".")[1]: r for r in got if r["source_id"] == "q"}
    assert {t: (r["status"], r["kind"], r["queue_ahead"]) for t, r in by.items()} == {
        "run": ("rebuilding", "rebuilding", None),
        "wait": ("rebuilding", "retry_wait", None),
        "stop": ("rebuilding", "cancelling", None),
        "blk": ("needs_action", "rebuild_blocked", None),
        "q1": ("queued", "queued", 0),
        "q2": ("queued", "queued", 1),
        "fresh": ("queued", "queued", 2),  # no apply row: the request alone shows the table
        "done": ("needs_action", "needs_resync", None),
        "off": ("needs_action", "needs_resync", None),
    }
    assert {t for t, r in by.items() if r["in_batch"]} == set(by) - {"off"}


def test_the_dives_queue_reasons_are_the_alerts():
    from cdc_flight import alert_rules

    got = SNAPSHOT["queue_reasons"]
    assert {k: tuple(v) for k, v in got["codes"].items()} == alert_rules.QUEUE_REASONS
    assert tuple(got["unknown"]) == alert_rules.QUEUE_REASON_UNKNOWN


def test_the_status_reads_an_ops_db_without_the_newer_columns(tmp_path):
    """An older writer's ops db lacks hold_code and the append columns (OPTIONAL_COLUMNS):
    the probe finds which exist, and the status reads absent ones as NULL, falling back to
    the stored texts, never a binder error that blanks every screen."""
    from cdc_flight.core.apply import catalog_checks

    optional = SNAPSHOT["queries"]["opsColumns"]["all"]
    full, old = tmp_path / "full.duckdb", tmp_path / "old.duckdb"
    for path in (full, old):
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS cdc_ops")
            deploy_dive.create_schema(con)
    _, rows = read(full, "opsColumns")
    names = {r["col"] for r in rows}
    assert len(names) == 23  # every optional column is one the deploy creates
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{old}' AS cdc_ops")
        con.execute("USE cdc_ops")
        for col in sorted(names):
            table, column = col.split(".")
            if table != "backfill_requests":
                con.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
        con.execute("DROP TABLE backfill_requests")  # the whole table is newer
        con.execute(
            "INSERT INTO ingest_status BY NAME SELECT 'od' AS source_id, current_timestamp AS written_at,"
            " 'drained' AS status, 1 AS epoch, 100 AS checkpoint_lsn"
        )
        con.execute(
            "INSERT INTO apply_status BY NAME SELECT 'od' AS source_id, rel AS relation_id,"
            " 'public' AS schema_name, t AS table_name, st AS state, d AS detail,"
            " 1 AS epoch, 100 AS applied_lsn, current_timestamp AS held_since"
            " FROM (VALUES (1, 'chg', 'needs_action', 'append_update: an UPDATE on an insert-only table'),"
            " (2, 'pk', 'needs_resync', ?)) v(rel, t, st, d)",
            [catalog_checks.REASONS["pk_replaced"]],
        )
    assert read(old, "opsColumns")[1] == []
    with pytest.raises(duckdb.BinderException):
        read(old, "tableStatus")
    _, rows = read(old, "tableStatusOld")
    got = {r["table_name"]: (r["kind"], r["reason"], r["capture_mode"]) for r in rows}
    assert got == {
        "public.chg": ("append_changed", "append_update", None),
        "public.pk": ("catalog_changed", "pk_replaced", None),
    }
    assert "duckdb_columns()" in optional


def test_the_enable_previews_exclusion_sentence_is_found_whole():
    """The panel shows the Flight's sentence for columns excluded from the start (panel.ts
    ENABLE_EXCLUSION, carried in the snapshot): every form exclusion.enable_text writes,
    up to membership.add_table's backfill clause, which the pattern stops at."""
    import inspect
    import re

    from cdc_flight.core.actions import membership
    from cdc_flight.core.apply import exclusion

    tail = ", then start its backfill"
    # the boundary the pattern relies on, as add_table writes its dry-run detail
    assert "{also}" + tail + '"' in inspect.getsource(membership.add_table)
    pattern = re.compile(SNAPSHOT["enable_exclusion"])
    for names in (("ssn",), ("email", "phone")):
        for waiting in (False, True):
            sentence = exclusion.enable_text(names, waiting=waiting)
            for also in ("", "; retire the dropped table that has this name"):
                detail = f"register public.users{also}; {sentence}{tail}"
                assert pattern.search(detail).group(0) == sentence, (names, waiting, also)
    assert pattern.search("register public.users" + tail) is None


def test_the_preview_has_an_example_preview_per_action():
    """Each action's simulated dry run reads its own example `would` row (the preview), never
    another action's (user report: a resync preview showed pause's detail)."""
    assert set(SNAPSHOT["actions"]) <= set(dive_preview.WOULD)


@LOCAL
def test_a_read_replica_sources_diagnostics_read_as_advisory(scenario):
    """A read replica (docs/read-replica.md): only a source with `standby` is a read replica; its
    ages are taken at the observation; a heartbeat older than 3 x its interval (or none) is
    stale; no pg_read_all_stats reads "unknown" with no contact age."""
    s, con, h = scenario, scenario.con, scenario.h
    write_ingest(con, h, slots=[slot()])
    assert s.ops.read_query("sourceStandby") == []  # a primary source

    now = datetime.now(timezone.utc)
    iso = lambda ago: None if ago is None else (now - timedelta(seconds=ago)).isoformat()  # noqa: E731
    for beat, status, contact, stale in (
        (30, "streaming", 2, False),
        (900, "streaming", 2, True),
        (40, "unknown", None, False),
        (None, "streaming", 2, True),  # no marker row, or one that isn't a time
    ):
        standby = dict(
            replay_lsn=90000,
            receive_lsn=94096,
            replay_lag_bytes=4096,
            last_replay_commit_ts=iso(5),
            receiver_status=status,
            upstream_contact_ts=iso(contact),
            heartbeat_marker="x",
            heartbeat_ts=iso(beat),
            heartbeat_interval_s=60,
            observed_ts=iso(0),
        )
        write_ingest(con, h, slots=[slot()], standby=standby)
        (r,) = s.ops.read_query("sourceStandby")
        assert r["heartbeat_stale"] is stale, beat
        assert r["receiver_status"] == status
        assert r["contact_age_s"] == contact and r["heartbeat_age_s"] == beat
        assert (
            r["replay_lsn"] == "0/15F90"
            and r["replay_lag_bytes"] == 4096
            and r["replay_age_s"] == 5
        )


@LOCAL
def test_a_read_replica_heartbeat_job_reads_from_its_last_three_runs(scenario):
    """design-early-exit U0 (display only): the last 3 runs all capped with one marker reads
    `not_running` when the receiver streamed and its contact moved forward, `unknown` when
    contact was unknown; anything else (a drain, a new marker, contact standing still, not
    streaming, fewer runs, replay standing still with WAL waiting) reads nothing. Runs are
    ordered and spanned by written_at: a run that failed before its lease has no as_of."""
    s, con, h = scenario, scenario.con, scenario.h
    now = datetime.now(timezone.utc)
    clock = iter(range(0, 10**6, 9 * 60))  # each run 9 min after the last
    t0 = (
        con.execute("SELECT epoch_us(current_timestamp)").fetchone()[0] - 6 * 3600 * 10**6
    )  # inside the 7-day prune

    def run(
        status="capped", marker="m1", receiver="streaming", contact=None, lag=0, lsn=90000, **extra
    ):
        t = next(clock)
        standby = dict(
            replay_lsn=lsn,
            receive_lsn=lsn + lag,
            replay_lag_bytes=lag,
            last_replay_commit_ts=now.isoformat(),
            receiver_status=receiver,
            upstream_contact_ts=None
            if contact is None
            else (now + timedelta(seconds=contact)).isoformat(),
            heartbeat_marker=marker,
            heartbeat_ts=now.isoformat(),
            heartbeat_interval_s=60,
            observed_ts=now.isoformat(),
        )
        run_id = uuid.uuid4().hex
        fields = dict(
            slots=[slot()], status=status, as_of=t0 + t * 10**6, standby=standby, run_id=run_id
        )
        write_ingest(con, h, **(fields | extra))
        con.execute(  # the writer stamps written_at with current_timestamp: space the runs out
            "UPDATE cdc_ops.main.ingest_runs SET written_at = make_timestamptz(?) WHERE run_id = ?",
            [t0 + t * 10**6, run_id],
        )

    def job():
        (r,) = s.ops.read_query("sourceStandby")
        return r["heartbeat_job"], r["heartbeat_job_span_s"]

    run(contact=0)
    run(contact=1)
    assert job() == (None, None)  # 2 runs
    run(contact=2)
    assert job() == ("not_running", 18 * 60)
    run(status="drained", contact=3)
    assert job() == (None, None)  # a drain breaks the streak
    for c in (4, 5, 6):
        run(marker="m2" if c == 5 else "m1", contact=c)
    assert job() == (None, None)  # a new marker in the window
    for _ in range(3):
        run(contact=7)
    assert job() == (None, None)  # contact standing still: upstream, not the job
    for c in (8, 9, 10):
        run(receiver="stopping", contact=c)
    assert job() == (None, None)  # not streaming
    for _ in range(3):
        run(receiver="unknown")
    assert job() == ("unknown", 18 * 60)
    for _ in range(3):
        run(marker=None, contact=11)
    assert job() == (None, None)  # no marker row
    for c in (12, 13, 14):
        run(contact=c, lag=4096)
    assert job() == (None, None)  # replay standing still with WAL waiting: the marker can't move
    for c in (15, 16, 17):
        run(contact=c, lag=4096, lsn=90000 + c)
    assert job() == ("not_running", 18 * 60)  # replay moving, marker not
    run(status="failed", as_of=None, standby=None)
    assert job() == (None, None)  # S1: a run that failed before its lease (no as_of) is the newest


@LOCAL
def test_a_read_replica_slot_conflict_and_backfill_waits(scenario):
    """A slot invalidated by a recovery conflict carries its reason to the banner; the read
    replica's backfill waits map to health explicitly (waiting_for_primary needs the DBA)."""
    s, con, h = scenario, scenario.con, scenario.h
    write_ingest(con, h, slots=[slot(wal_status="lost", invalidated_by_conflict="rows_removed")])
    (src,) = [r for r in s.ops.read_query("sourceStatus") if r["source_id"] == SOURCE]
    assert src["wal_status"] == "lost" and src["slot_conflict"] == "rows_removed"
    for status, health in (
        ("waiting_for_replay", "ok"),
        ("waiting_past_replay", "ok"),
        ("waiting_for_primary", "attention"),
    ):
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_runs BY NAME SELECT ? AS source_id, ? AS run_id,"
            " current_timestamp AS written_at, ? AS status",
            [SOURCE, uuid.uuid4().hex, status],
        )
        assert one(s, "backfill")["health"] == health, status


def test_the_setup_view_reads_each_setup_row(tmp_path):
    """setupStatus: one row per source from cdc_ops.setup's public body,
    at each state the Setup page shows (scripts/dive_preview.py). Never the org-wide
    row; a done setup drops off once its ingest has reported, and a failed one stays."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(dive_preview.setup_sql("cdc_ops.main."))
        con.execute(
            "INSERT INTO cdc_ops.main.setup VALUES ('*', '{}', now(), 'x')"
        )  # never a source, whatever its body
        for source in dive_preview.SETUP_INGESTED:
            con.execute(
                "INSERT INTO cdc_ops.main.ingest_status (source_id, written_at, status) VALUES (?, now(), 'drained')",
                [source],
            )
        for n, (source, schema, table) in enumerate(dive_preview.SETUP_STARTED):
            row = dict(source=source, relation=n, schema=schema, table=table, state="live")
            con.execute(dive_preview.APPLY_ROW.format(db="cdc_ops.main.", **row))
    names, rows = read(path, "setupStatus")
    assert names == SNAPSHOT["queries"]["setupStatus"]["columns"]
    by = {r["source_id"]: r for r in rows}
    assert sorted(by) == sorted(source for source, _ in dive_preview.SETUP_ROWS)
    assert [s for s, r in by.items() if not r["shown"]] == ["setup_done"]
    # done and synced, but a backfill it started hasn't: still shown, with the tables
    assert by["setup_unconfirmed"]["shown"] and by["setup_unconfirmed"]["ingest_seen"]
    assert by["setup_unconfirmed"]["unconfirmed"] == ["public.orders"]
    assert by["setup_done"]["unconfirmed"] == []
    assert by["setup_done"]["ingest_seen"] and not by["setup_failed"]["ingest_seen"]
    assert by["setup_failed_wal"]["shown"] and by["setup_failed"]["shown"]
    assert json.loads(by["setup_failed_wal"]["progress"]) == {
        "flights": True, "slot": True, "ingest_on": False, "backfills": [],
    }  # fmt: skip
    assert by["setup_back_a"]["failing_items"] == ["slots"]
    # registered once preflight registered the source; a missing key reads false
    assert [s for s, r in by.items() if r["registered"]] == [
        "setup_done",
        "setup_failed",
        "setup_unconfirmed",
    ]
    assert {r["ca_label"] for r in by.values()} == {"Amazon RDS"}
    assert by["setup_back_a"]["code"] == "back_to_a" and by["setup_back_a"]["stop"] == "a_server"
    assert (by["setup_a_name"]["reach_tls"], by["setup_a_name"]["reach_name_match"]) == (
        True,
        False,
    )
    assert by["setup_a"]["reach_tcp"] is None and by["setup_a"]["checks"] is None
    assert json.loads(by["setup_c"]["checks"])[0] == {
        "id": "wal_level",
        "ok": True,
        "value": "logical",
    }
    assert (
        by["setup_b_secret"]["secret_present"] is True and by["setup_b"]["secret_present"] is False
    )
    assert by["setup_s0"]["updated_by"] == "alice@example.com" and by["setup_s0"]["at_s"] > 0
    _, rows = read(path, "setupStatus", "source")
    assert rows == []  # the snapshot's source has no setup


def test_the_setup_panels_send_what_the_setup_flight_declares():
    """The Setup Flight's keys and every form the Dive sends it: check and
    start through the panel, reach as one run. Each sends exactly the declared keys."""
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    setup = SNAPSHOT["setup"]
    literal = [
        "CDC_ACTION", "CDC_DRY_RUN", "CDC_PREVIEW_ID", "CDC_REQUEST_ID", "CDC_SOURCE_ID",
        "CDC_CONFIRM", "CDC_ANSWERS", "CDC_VISIBILITY", "CDC_DRAFT_SHA256", "CDC_BACK_TO", "CDC_ITEMS",
    ]  # fmt: skip
    if "setup" in FLIGHT_CONFIG:
        assert setup["flight_keys"] == list(FLIGHT_CONFIG["setup"])
    else:
        # Remove this branch once chain has the setup command: then the Flight's own keys apply.
        assert setup["flight_keys"] == literal
    keys = set(setup["flight_keys"])
    assert set(setup["actions"]) == {"check", "start"}
    for action, rendered in setup["actions"].items():
        assert rendered["flight"] == "setup"
        for form in rendered["forms"]:
            dry, real = form["dry"], form["real"]
            assert set(dry) == keys and set(real) == keys, action
            assert dry["CDC_ACTION"] == real["CDC_ACTION"] == action
            assert (dry["CDC_DRY_RUN"], dry["CDC_PREVIEW_ID"]) == ("1", "")
            assert (real["CDC_DRY_RUN"], real["CDC_PREVIEW_ID"]) == (
                "",
                "00000000-0000-4000-8000-000000000001",
            )
            assert dry["CDC_SOURCE_ID"] == SOURCE and dry["CDC_DRAFT_SHA256"] == ""
            # nothing secret, and nothing the Dive doesn't send, in any form
            assert all(
                dry[k] == "" for k in ("CDC_ANSWERS", "CDC_VISIBILITY", "CDC_BACK_TO", "CDC_ITEMS")
            )
    reach = setup["reach"]
    assert set(reach) == keys
    assert {k: v for k, v in reach.items() if v} == {
        "CDC_ACTION": "reach", "CDC_SOURCE_ID": SOURCE, "CDC_REQUEST_ID": "dive-snapshot-request",
    }  # fmt: skip


def test_the_setup_view_derives_backfills_that_havent_started(tmp_path):
    """No one has to run status: a done setup's started tables (progress.backfills) that apply
    hasn't seen start (cdc_ops.apply_status: no row, or not_started) 30 minutes after start was
    done appear on the card, and drop off as soon as apply sees them start."""
    path = tmp_path / "cdc_ops.duckdb"
    progress = {
        "flights": True,
        "slot": True,
        "ingest_on": True,
        "backfills": ["public.orders", "public.items"],
    }

    def body(code, at):
        return json.dumps(dict(v=1, stop="done", state="ok", code=code, at=at, progress=progress))

    def unconfirmed():
        by = {r["source_id"]: r for r in read(path, "setupStatus")[1]}
        return {s: (r["unconfirmed"], r["shown"]) for s, r in by.items()}

    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        old = "2026-01-01T00:00:00+00:00"
        recent = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        rows = [
            ("old", body("start_ok", old)),  # done long ago, status never ran
            ("recent", body("start_ok", recent)),  # done 5 minutes ago: not yet
            (
                "marked",
                body("backfill_unconfirmed", "2999-01-01T00:00:00+00:00"),
            ),  # status marked it
        ]
        for source, b in rows:
            con.execute("INSERT INTO cdc_ops.main.setup VALUES (?, ?, now(), 'x')", [source, b])
            con.execute(
                "INSERT INTO cdc_ops.main.ingest_status (source_id, written_at, status) VALUES (?, now(), 'drained')",
                [source],
            )
        # a start that queued its backfills: a queued table waits its turn, never flagged
        queued = json.dumps(
            dict(json.loads(body("start_ok", old)), progress=progress | {"queue": True})
        )
        con.execute("INSERT INTO cdc_ops.main.setup VALUES ('queued', ?, now(), 'x')", [queued])
        con.execute(
            "INSERT INTO cdc_ops.main.ingest_status (source_id, written_at, status) "
            "VALUES ('queued', now(), 'drained')"
        )
        # items' backfill row exists but hasn't started: still unconfirmed
        row = dict(source="old", relation=7, schema="public", table="items", state="not_started")
        con.execute(dive_preview.APPLY_ROW.format(db="cdc_ops.main.", **row))
    assert unconfirmed() == {
        "old": (["public.orders", "public.items"], True),
        "recent": ([], False),
        "marked": (["public.orders", "public.items"], True),
        "queued": ([], False),
    }
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute("DELETE FROM cdc_ops.main.apply_status")
        for n, source in enumerate(("old", "marked")):
            for m, table in enumerate(("orders", "items")):
                row = dict(
                    source=source, relation=10 * n + m, schema="public", table=table, state="live"
                )
                con.execute(dive_preview.APPLY_ROW.format(db="cdc_ops.main.", **row))
    # apply saw them start: the card goes, with no status run
    assert unconfirmed() == {
        "old": ([], False), "recent": ([], False), "marked": ([], False), "queued": ([], False),
    }  # fmt: skip
    assert "cdc_deploy" not in SNAPSHOT["queries"]["setupStatus"]["all"]


# The shared fixture for the backfills start triggered that haven't started: each case is one
# source, with start's five tables (lanes t1 t3 t5 and t2 t4) unless it says otherwise.
# apply: table -> apply_status state; gens: tables with a backfill_status generation (None: a
# generation whose table the log no longer names); ran: table -> minutes since its newest
# backfill_runs row (None: a run with no table); then the tables status flags.
T5 = [f"public.t{n}" for n in range(1, 6)]
OLD = "2026-01-01T00:00:00+00:00"
UNCONFIRMED_CASES = {
    # t1's first snapshot is still running after 30 minutes: no apply row, but a generation and
    # a run 2 minutes ago. Its lane is busy, so its queued t3 and t5 wait; t2's lane is idle.
    "long_snapshot": dict(gens=["public.t1"], ran={"public.t1": 2}, flags=["public.t2"]),
    # Every lane idle: only each lane's first table not started. t2 has a generation while
    # apply still says not_started: started.
    "idle_lanes": dict(
        apply={"public.t1": "live", "public.t3": "not_started", "public.t2": "not_started"},
        gens=["public.t2"],
        ran={"public.t1": 120, "public.t2": 90},
        flags=["public.t3", "public.t4"],
    ),
    # In lane order, not plan order: lane 1's current table (t5) comes after lane 2's (t2).
    "lane_order": dict(
        apply={"public.t1": "live", "public.t3": "needs_resync"}, flags=["public.t5", "public.t2"]
    ),
    "nothing_seen": dict(flags=["public.t1", "public.t2"]),
    "all_started": dict(apply={t: "live" for t in T5}, flags=[]),
    # A generation or a run with no table name matches no table, in both.
    "null_table": dict(gens=[None], ran={None: 1}, tables=["public.t1"], flags=["public.t1"]),
    # start finished 5 minutes ago: nothing yet.
    "recent_start": dict(at="recent", flags=[]),
    # A lane start whose source moved to the rebuild queue: a table with a request waits its turn.
    "requests": dict(requests={"public.t1": "queued", "public.t2": "blocked"}, flags=[]),
    # status already marked it: no 30-minute wait, though `at` is in the future.
    "marked": dict(
        code="backfill_unconfirmed",
        at="2999-01-01T00:00:00+00:00",
        flags=["public.t1", "public.t2"],
    ),  # fmt: skip
    "marked_all_started": dict(
        code="backfill_unconfirmed",
        at="2999-01-01T00:00:00+00:00",
        apply={t: "live" for t in T5},
        flags=[],
    ),  # fmt: skip
}


def test_the_setup_view_flags_unstarted_backfills_by_status_rule(tmp_path, monkeypatch):
    """The Dive's setupStatus `unconfirmed` and the Setup Flight's status
    (read_actions._backfills_check over setup_flight.make_backfills_unconfirmed, the real
    BACKFILL_SEEN_SQL and lane_rule) flag the same tables, in the same order, on one cdc_ops."""
    from cdc_flight.core.setup import read_actions
    from cdc_flight.deploy import setup_flight

    path = tmp_path / "cdc_ops.duckdb"
    recent = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    bodies = {}
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for n, (source, case) in enumerate(UNCONFIRMED_CASES.items()):
            at = case.get("at", OLD)
            body = dict(
                v=1, stop="done", state="ok", code=case.get("code", "start_ok"),
                at=recent if at == "recent" else at,
                progress=dict(flights=True, slot=True, ingest_on=True,
                              backfills=case.get("tables", T5)),
            )  # fmt: skip
            bodies[source] = body
            con.execute(
                "INSERT INTO cdc_ops.main.setup VALUES (?, ?, now(), 'x')",
                [source, json.dumps(body)],
            )
            for m, (table, state) in enumerate(case.get("apply", {}).items()):
                schema, name = table.split(".")
                row = dict(
                    source=source, relation=100 * n + m, schema=schema, table=name, state=state
                )
                con.execute(dive_preview.APPLY_ROW.format(db="cdc_ops.main.", **row))
            for m, (table, state) in enumerate(case.get("requests", {}).items()):
                con.execute(
                    "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, "
                    "batch_id, table_name, state, priority, attempts, size_estimate, "
                    "queued_at, asked_at, updated_at) "
                    "VALUES (?, ?, 'b', ?, ?, 1, 0, 0, now(), now(), now())",
                    [source, f"{source}-{m}", table, state],
                )
            for m, table in enumerate(case.get("gens", [])):
                con.execute(
                    "INSERT INTO cdc_ops.main.backfill_status (source_id, generation_id, "
                    "table_name, state, created_at) VALUES (?, ?, ?, 'snapshotting', now())",
                    [source, f"g{n}-{m}", table],
                )
            for m, (table, minutes) in enumerate(case.get("ran", {}).items()):
                con.execute(
                    "INSERT INTO cdc_ops.main.backfill_runs (source_id, run_id, written_at, "
                    "table_name) VALUES (?, ?, current_timestamp - to_minutes(?), ?)",
                    [source, f"r{n}-{m}", minutes, table],
                )

    def status(con, source):
        check = setup_flight.make_backfills_unconfirmed(con)
        requests = {
            t: (state, None, None)
            for t, state in UNCONFIRMED_CASES[source].get("requests", {}).items()
        }
        ctx = SimpleNamespace(
            deploy=SimpleNamespace(
                backfills_unconfirmed=check, queue_requests=lambda _: requests or None
            )
        )
        out = read_actions._backfills_check(ctx, source, bodies[source], {})
        return [] if out is None else out.full.get("unconfirmed", [])

    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS {setup_flight.OPS} (READ_ONLY)")
        monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
        by_status = {source: status(con, source) for source in UNCONFIRMED_CASES}
    rows = read(path, "setupStatus")[1]
    by_dive = {r["source_id"]: r["unconfirmed"] for r in rows}
    assert {r["source_id"]: r["blocked"] for r in rows if r["blocked"]} == {
        "requests": ["public.t2"]
    }
    expected = {source: case["flags"] for source, case in UNCONFIRMED_CASES.items()}
    assert by_status == expected
    assert by_dive == expected


def test_the_dive_runs_as_many_backfill_lanes_as_start():
    """setupStatus's lanes (queries.ts BACKFILLS_IN_FLIGHT) are start's (read_actions)."""
    import re

    from cdc_flight.core.setup.read_actions import BACKFILLS_IN_FLIGHT

    text = (ROOT / "dive/src/queries.ts").read_text()
    found = re.findall(r"^export const BACKFILLS_IN_FLIGHT = (\d+);$", text, re.M)
    assert found == [str(BACKFILLS_IN_FLIGHT)]
    assert "% ${BACKFILLS_IN_FLIGHT} AS lane" in text


def test_the_setup_view_counts_starts_backfills_copied(tmp_path, monkeypatch):
    """setupStatus's backfilled/backfills: of start's own tables (progress.backfills), those
    with a published (or later replaced) generation. Another table's backfill doesn't count,
    nor a generation with no table name; once all are copied, a later resync doesn't lower it.
    backfilling: one not copied still has work ahead (its newest generation running, or none
    yet), so a table that can't be copied (failed, or abandoned when dropped) settles the line.
    Only a done setup has them."""
    path = tmp_path / "cdc_ops.duckdb"
    tables = ["public.t1", "public.t2", "public.t3"]
    gens = []

    def body(stop, backfills=tables):
        progress = dict(flights=True, slot=True, ingest_on=True, backfills=backfills)
        return json.dumps(
            dict(v=1, stop=stop, state="ok", code="start_ok", at=OLD, progress=progress)
        )

    def counts(*new, source="shop"):
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS cdc_ops")
            for table, state in new:
                gens.append(table)
                con.execute(
                    "INSERT INTO cdc_ops.main.backfill_status (source_id, generation_id, "
                    "table_name, state, created_at) "
                    "VALUES (?, ?, ?, ?, TIMESTAMPTZ '2026-12-01 00:00:00+00' + to_seconds(?))",
                    [source, f"g{len(gens)}", table, state, len(gens)],
                )
        by = {r["source_id"]: r for r in read(path, "setupStatus")[1]}
        other = by["other"]
        assert (other["backfilled"], other["backfills"], other["backfilling"]) == (None,) * 3
        r = by[source]
        # the Setup Flight's status (setup_flight.make_backfills_progress, read_actions'
        # backfill_states and backfill_summary) agrees: the same count copied, and its
        # summary line exactly when the Dive shows its progress line
        backfills = json.loads(dict(bodies)[source])["progress"]["backfills"]
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS {setup_flight.OPS} (READ_ONLY)")
            seen = setup_flight.make_backfills_progress(con)(source, backfills)
        states = read_actions.backfill_states(backfills, seen, [])
        assert sum(s["state"] == "copied" for s in states) == r["backfilled"]
        line = read_actions.backfill_summary(states, [])
        shows = r["backfilling"] and r["backfilled"] < r["backfills"]
        assert line == (backfill_line(r["backfilled"], r["backfills"]) if shows else None)
        return r["backfilled"], r["backfills"], r["backfilling"]

    from cdc_flight.core.setup import read_actions
    from cdc_flight.deploy import setup_flight

    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
    bodies = [("shop", body("done")), ("dropped", body("done", ["public.a", "public.b"]))]

    def backfill_line(n, m):
        return read_actions.BACKFILL_PROGRESS.format(n=n, m=m)

    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        for source, text in bodies:
            con.execute("INSERT INTO cdc_ops.main.setup VALUES (?, ?, now(), 'x')", [source, text])
        con.execute(
            "INSERT INTO cdc_ops.main.setup VALUES ('other', ?, now(), 'x')", [body("c_running")]
        )
    assert counts() == (0, 3, True)  # all queued
    # t1 published, t2 still snapshotting; a table start didn't backfill, and a generation
    # with no table name, don't count
    assert counts(
        ("public.t1", "published"), ("public.t2", "snapshotting"),
        ("public.t9", "published"), (None, "published"),
    ) == (1, 3, True)  # fmt: skip
    # t3's first backfill failed and no one resynced it: nothing left to wait for, settled
    assert counts(("public.t2", "published"), ("public.t3", "failed")) == (2, 3, False)
    # a resync of t3 is work ahead again, until it publishes (later replaced)
    assert counts(("public.t3", "snapshotting")) == (2, 3, True)
    assert counts(("public.t3", "replaced")) == (3, 3, False)
    # a later resync of t1 (a new generation, then the old one replaced) keeps it copied
    assert counts(("public.t1", "snapshotting"), ("public.t1", "replaced")) == (3, 3, False)
    # a table dropped after start: its generation abandoned, never copied; settled
    assert counts(("public.a", "published"), source="dropped") == (1, 2, True)
    assert counts(("public.b", "abandoned"), source="dropped") == (1, 2, False)
    assert "cdc_deploy" not in SNAPSHOT["queries"]["setupStatus"]["all"]


def test_the_history_shows_followed_schema_changes_under_the_tables_current_name(tmp_path):
    """The drawer's History unions cdc_ops.schema_changes with the audit rows. A followed rename
    (s.t renamed to s.u, then to s.v) keeps the table's earlier rows under its current name, but a
    new table created later under an old name keeps its own rows, also once it is renamed in turn
    (the new s.t to s.w): each hop takes only a name's next rename, so no row shows twice. A follow-rename run that wrote
    the relabel shows once, as the change; a refused one stays an action row. An ops db without
    the table reads the audit rows only. The source page counts the last 7 days' changes."""
    from cdc_flight.deploy import deploy_dive

    path = tmp_path / "ops.duckdb"
    now = datetime.now(timezone.utc)

    def at(minutes):
        return now - timedelta(minutes=minutes)

    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        audit = [
            # (minutes ago, table, action, status, run_id)
            (60, "s.t", "pause", "done", "a1"),  # before both renames: shows under s.v
            (40, "s.u", "resume", "done", "a2"),  # between them: shows under s.v
            (35, "s.u", "follow-rename", "done", "rel2"),  # wrote the second relabel: shown once
            (34, "s.u", "follow-rename", "refused", "ref1"),  # refused: stays an action row
            (10, "s.t", "pause", "done", "a3"),  # a new s.t, after the rename: stays under s.t
        ]
        for minutes, table, action, status, run_id in audit:
            con.execute(
                "INSERT INTO cdc_ops.main.audit (source_id,run_id,written_at,action,inputs,dry_run,"
                "result,token_user) VALUES ('shop',?,?,?,?,false,?,'owner@example.com')",
                [
                    run_id,
                    at(minutes),
                    action,
                    json.dumps({"table": table}),
                    json.dumps({"status": status, "table": table}),
                ],
            )
        changes = [
            # (minutes ago, table, code, column, old_name, run_id)
            (50, "s.u", "table_relabelled", None, "s.t", "rel1"),
            (45, "s.u", "column_retyped", "amount", None, "w1"),
            (30, "s.v", "table_relabelled", None, "s.u", "rel2"),
            (
                60 * 24 * 8,
                "s.v",
                "column_retyped",
                "old",
                None,
                "w0",
            ),  # 8 days: History, not the count
            (5, "s.w", "table_relabelled", None, "s.t", "rel3"),  # the new s.t, renamed in turn
        ]
        for minutes, table, code, column, old, run_id in changes:
            con.execute(
                "INSERT INTO cdc_ops.main.schema_changes (source_id,table_name,relation_id,"
                "written_at,code,column_name,detail,effect,run_id,old_name) "
                "VALUES ('shop',?,7,?,?,?,'d','e',?,?)",
                [table, at(minutes), code, column, run_id, old],
            )
    _, rows = read(path, "tableHistory")
    by_table = {}
    for row in rows:
        by_table.setdefault(row["table_name"], []).append(
            (row["kind"], row["action"], row["status"])
        )
    assert sorted(by_table["s.v"]) == sorted(
        [
            ("action", "pause", "done"),  # a1, two hops
            ("action", "resume", "done"),  # a2, one hop
            ("action", "follow-rename", "refused"),  # ref1, one hop; rel2's audit row is gone
            ("schema", "table_relabelled", "done"),  # rel1 (under s.u at the time: one hop)
            ("schema", "column_retyped", "done"),  # w1, one hop
            ("schema", "table_relabelled", "done"),  # rel2
            ("schema", "column_retyped", "done"),  # w0, already s.v
        ]
    )
    # The new s.t's own row and its rename, under s.w; none of the first s.t's rows follow it.
    assert sorted(by_table["s.w"]) == [
        ("action", "pause", "done"),
        ("schema", "table_relabelled", "done"),
    ]
    assert set(by_table) == {"s.v", "s.w"}
    assert len(rows) == 9  # every row once
    schema = [r for r in rows if r["kind"] == "schema" and r["action"] == "column_retyped"]
    assert {(r["column_name"], r["detail"], r["effect"], r["actor"]) for r in schema} == {
        ("amount", "d", "e", None),
        ("old", "d", "e", None),
    }
    _, counted = read(path, "schemaChanges")
    assert counted == [{"source_id": "shop", "changes": 4}]  # 7 days: not the 8-day-old one
    # An ops db from before the table: the audit rows only, under the names they were written.
    _, old_rows = read(path, "tableHistoryOld")
    assert {r["kind"] for r in old_rows} == {"action"} and len(old_rows) == 5
    assert read(path, "schemaChangesOld")[1] == []


# --- slot loss (A-4): the WAL peak behind the outage tolerance ---------------


def _ops_db(tmp_path):
    path = tmp_path / "walpeak.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
    return path


def test_the_wal_peak_is_the_highest_hour_of_runs_within_one_epoch(tmp_path):
    """queries.ts walPeak: per UTC hour, bytes over seconds of consecutive runs of one epoch; a
    pair that doesn't move forward (a new epoch's restart, a backwards position) is a gap; a read
    replica's run is timed when its position was read (standby.observed_ts)."""
    path = _ops_db(tmp_path)
    now = datetime.now(timezone.utc)
    rows = []
    lsn = 10**9
    for m in range(200, 79, -10):  # 2 h at 1,000 B/s
        rows.append(("s", 1, now - timedelta(minutes=m), lsn, None))
        lsn += 1000 * 600
    for m in range(70, 9, -10):  # then 4,000 B/s: the peak
        rows.append(("s", 1, now - timedelta(minutes=m), lsn, None))
        lsn += 4000 * 600
    rows.append(("s", 2, now - timedelta(minutes=5), 10**6, None))  # a new epoch, far behind: a gap
    # a read replica: written 10 min apart, read 20 min apart, so 500 B/s, not 1,000
    rlsn = 5 * 10**9
    for k, m in enumerate(range(100, 39, -10)):
        observed = (now - timedelta(minutes=200 - 20 * k)).isoformat()
        rows.append(
            ("r", 1, now - timedelta(minutes=m), rlsn, json.dumps({"observed_ts": observed}))
        )
        rlsn += 1000 * 600
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.executemany(
            "INSERT INTO cdc_ops.main.ingest_runs (source_id, run_id, epoch, written_at, wal_lsn, standby, status)"
            " VALUES (?, uuid()::VARCHAR, ?, ?, ?, ?, 'drained')",
            rows,
        )
    _, got = read(path, "walPeak")
    by = {r["source_id"]: r for r in got}
    assert by["s"]["peak_bytes_per_s"] == pytest.approx(4000)
    assert by["s"]["history_s"] == pytest.approx(200 * 60, abs=60)
    assert by["r"]["peak_bytes_per_s"] == pytest.approx(500)
    assert read(path, "walPeakOld")[1] == []


def test_the_setup_card_stays_while_a_queued_first_copy_is_blocked(tmp_path):
    """A queued start: no lane rule; its blocked tables and their codes come from the requests."""
    path = tmp_path / "cdc_ops.duckdb"
    progress = dict(backfills=["public.orders", "public.items"], queue=True)
    body = json.dumps(dict(stop="done", state="ok", code="start_ok", progress=progress))
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("INSERT INTO cdc_ops.main.setup VALUES ('q', ?, now(), 'x')", [body])
        con.execute(
            "INSERT INTO cdc_ops.main.ingest_status (source_id, written_at, status) "
            "VALUES ('q', now(), 'drained')"
        )
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, batch_id, "
            "table_name, state, reason_code, priority, attempts, size_estimate, queued_at, "
            "asked_at, updated_at) VALUES "
            "('q','r1','b','public.orders','blocked','out_of_memory',1,0,0,now(),now(),now()), "
            "('q','r2','b','public.items','queued',NULL,1,0,0,now(),now(),now())"
        )

    def row():
        return read(path, "setupStatus")[1][0]

    got = row()
    assert (got["blocked"], got["blocked_codes"]) == (["public.orders"], ["out_of_memory"])
    assert got["shown"] and got["unconfirmed"] == [] and got["backfilling"]  # items still waits
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute(
            "UPDATE cdc_ops.main.backfill_requests SET state='blocked' WHERE request_id='r2'"
        )
    assert row()["blocked"] == ["public.items", "public.orders"] and not row()["backfilling"]
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute("DELETE FROM cdc_ops.main.backfill_requests")
    assert row()["blocked"] == [] and not row()["shown"]


def test_the_dive_ignores_queue_rows_of_a_source_that_doesnt_use_the_queue(tmp_path):
    """The alerts view's rule: the newest apply run row that says, or the earlier release's."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, batch_id, "
            "table_name, state, priority, attempts, size_estimate, queued_at, asked_at, updated_at) "
            "VALUES ('q','r1','b','public.t','queued',1,0,0,now(),now(),now())"
        )

    def shown(on_queue, status, minute):
        with duckdb.connect() as con:
            con.execute(f"ATTACH '{path}' AS cdc_ops")
            con.execute(
                "INSERT INTO cdc_ops.main.apply_runs (source_id, run_id, written_at, status, "
                "rebuild_queue) VALUES ('q', uuid()::VARCHAR, "
                "now() - INTERVAL (?) MINUTE, ?, ?)",
                [10 - minute, status, on_queue],
            )
        return [r["table_name"] for r in read(path, "tableStatus")[1] if r["req_state"]]

    assert shown(True, "done", 1) == ["public.t"]
    assert shown(None, "failed", 2) == ["public.t"]  # a run that never opened the store
    assert shown(None, "done", 3) == []  # rolled back
    assert shown(True, "done", 4) == ["public.t"]
    assert shown(False, "done", 5) == []


def test_the_batch_line_stays_after_a_later_single_rebuild_finishes(tmp_path):
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, batch_id, "
            "table_name, state, priority, attempts, size_estimate, queued_at, asked_at, updated_at) "
            "SELECT 'q', t, b, 'public.' || t, s, 1, 0, 0, now() - INTERVAL (m) MINUTE, "
            "now() - INTERVAL (m) MINUTE, now() FROM (VALUES ('a', 'all', 'running', 9), "
            "('b', 'all', 'queued', 9), ('c', 'one', 'complete', 1)) v(t, b, s, m)"
        )
    by = {r["table_name"]: r["in_batch"] for r in read(path, "tableStatus")[1]}
    assert by == {"public.a": True, "public.b": True}  # c is rebuilt: no longer of the batch shown


@pytest.mark.parametrize("state", ["queued", "blocked"])
def test_after_a_rollback_the_setup_card_flags_a_table_its_old_request_covered(tmp_path, state):
    """The earlier release leaves the request as it was; the card mustn't keep reading it."""
    path = tmp_path / "cdc_ops.duckdb"
    body = json.dumps(
        dict(
            stop="done",
            state="ok",
            code="backfill_unconfirmed",
            progress=dict(backfills=["public.orders"]),
        )  # fmt: skip
    )
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute("INSERT INTO cdc_ops.main.setup VALUES ('q', ?, now(), 'x')", [body])
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, batch_id, "
            "table_name, state, reason_code, priority, attempts, size_estimate, queued_at, "
            "asked_at, updated_at) VALUES ('q','r1','b','public.orders',?,'out_of_memory',"
            "1,0,0,now(),now(),now())",
            [state],
        )

    def row():
        return read(path, "setupStatus")[1][0]

    assert row()["unconfirmed"] == []
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute(
            "INSERT INTO cdc_ops.main.apply_runs (source_id, run_id, written_at, status) "
            "VALUES ('q', 'earlier', now(), 'done')"
        )
    assert (row()["unconfirmed"], row()["blocked"]) == (["public.orders"], [])


def test_a_single_rebuild_asked_after_a_batch_joins_it_in_the_progress_line(tmp_path):
    """Seen on a real deploy: "Resync tables that need it" of four tables, then "Start first copy"
    of one more, all still live. The card counted the one."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_requests (source_id, request_id, batch_id, "
            "table_name, state, priority, attempts, size_estimate, queued_at, asked_at, updated_at) "
            "SELECT 'q', t, b, 'public.' || t, s, p, 0, 0, now() - INTERVAL (m) MINUTE, "
            "now() - INTERVAL (m) MINUTE, now() FROM (VALUES "
            "('mid1', 'all', 'running', 1, 2), ('mid2', 'all', 'running', 1, 2), "
            "('big1', 'all', 'queued', 1, 2), ('big2', 'all', 'queued', 1, 2), "
            "('small2', 'one', 'queued', 0, 1)) v(t, b, s, p, m)"
        )
    by = {r["table_name"]: r["in_batch"] for r in read(path, "tableStatus")[1]}
    assert by == {f"public.{t}": True for t in ("mid1", "mid2", "big1", "big2", "small2")}


@pytest.mark.parametrize("state", ["needs_resync", "needs_action"])
def test_a_finished_rebuild_isnt_flagged_from_applys_older_row(tmp_path, state):
    """Publication reaches cdc_ops at once; apply's row for the table only at apply's next run."""
    path = tmp_path / "cdc_ops.duckdb"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.apply_status (source_id, relation_id, schema_name, "
            "table_name, state, epoch, applied_lsn, written_at) "
            "VALUES ('q', 1, 'public', 't', ?, 1, 5, now() - INTERVAL 5 MINUTE)",
            [state],
        )
        con.execute(
            "INSERT INTO cdc_ops.main.backfill_status (source_id, generation_id, table_name, state, "
            "created_at, updated_at) VALUES ('q', 'g', 'public.t', 'published', "
            "now() - INTERVAL 3 MINUTE, now() - INTERVAL 1 MINUTE)"
        )

    def status():
        [row] = [r for r in read(path, "tableStatus")[1] if r["table_name"] == "public.t"]
        return row["status"]

    assert status() != "needs_action"
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{path}' AS cdc_ops")
        con.execute("UPDATE cdc_ops.main.apply_status SET written_at = now()")  # apply ran since
    assert status() == "needs_action"
