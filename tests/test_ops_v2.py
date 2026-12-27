"""Format 2 cdc_ops writer fields: add-only, created and written only by a
format-2 report. v1 reports keep their tables, statements and values unchanged."""

import json
from types import SimpleNamespace

import pytest
from test_compaction import Statements
from test_compaction import config as compact_config
from test_expiry import vars_of
from test_ops import ingest_config, observed, ops_db, row  # noqa: F401 (fixture)
from test_phase2 import Harness

from cdc_flight.core.apply.apply import TableResult
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.ops import ops_apply, ops_compact, ops_ingest
from cdc_flight.core.ops.ops import Ops
from cdc_flight.core.ops.releases import QUEUE
from cdc_flight.core.runtime.config import BackfillConfig
from cdc_flight.sources.postgres.adapter import PostgresAdapter

POSITION = dict(
    format_version=2,
    confirmed_end=500,
    open_unit_anchor=500,
    partial=True,
    open_chunks=2,
    durable_frame_end=7,
    config_revision=3,
)


def v2_harness(stores, tmp_path):
    """The (format-2) Harness store; kept as a name for the tests below."""
    h = Harness(stores, tmp_path)
    h.store.con.execute(
        f"ALTER TABLE {h.log.prefix}tables ADD COLUMN IF NOT EXISTS pending_keys_v2 VARCHAR"
    )
    return h


def columns(con, table):
    return {r[0] for r in con.execute(f"DESCRIBE cdc_ops.main.{table}").fetchall()}


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_format2_ingest_fields_reach_status_and_history(stores, tmp_path, ops_db):  # noqa: F811
    h = v2_harness(stores, tmp_path)
    # A cdc_ops from before format 2: the v1 table shapes, created as the old writers did.
    Ops(ops_db, h.config.database, h.config.source_id)._schema(ops_ingest.TABLES)
    ops_db.execute(
        "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,as_of,status) "
        "VALUES (?, 'r', 100, 'drained')",
        [h.config.source_id],
    )
    assert "last_conflict_run_id" not in columns(ops_db, "ingest_status")
    seen = observed(run_id="v2", as_of=200, **POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), seen) == "written"
    status = row(ops_db, "ingest_status")[0]
    runs = {r["run_id"]: r for r in row(ops_db, "ingest_runs")}
    # Upgraded in place by Ops._schema (ADD COLUMN IF NOT EXISTS), no manual SQL.
    assert {"last_conflict_at", "last_conflict_run_id", *POSITION} <= columns(
        ops_db, "ingest_status"
    )
    for got in (status, runs["v2"]):
        assert {k: got[k] for k in POSITION} == POSITION
    # The older v1 row is NULL in the added columns: NULL format_version means v1.
    assert runs["r"]["format_version"] is None and runs["r"]["durable_frame_end"] is None
    # A newer v1 report replaces the status part, as any newer read does.
    ops_ingest.report_ingest(ops_db, ingest_config(h), observed(run_id="v1", as_of=300))
    assert row(ops_db, "ingest_status")[0]["run_id"] == "v1"


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_format2_apply_backfill_and_compaction_fields(stores, tmp_path, ops_db):  # noqa: F811
    h = v2_harness(stores, tmp_path)
    m = f"{h.apply.mirror}._cdc"
    # Stand in for a format-2 mirror (Apply2.ADDED_COLUMNS).
    h.store.con.execute(
        f"ALTER TABLE {m}.apply_state ADD COLUMN IF NOT EXISTS blocked_unit_start_lsn UBIGINT"
    )
    rel = h.apply.registered("public.third")[0]
    h.store.con.execute(
        f"UPDATE {m}.apply_state SET state='needs_action',blocked_commit_lsn=42,"
        "blocked_unit_start_lsn=40 WHERE relation_id=?",
        [rel],
    )
    results = [TableResult("public.items", "caught_up", 5, events=3, units=2)]
    assert ops_apply.report_apply(ops_db, h.config, "a2", results, format_version=2) == "written"

    # The run's own row says whether the source uses the queue: doctor's rule over releases.
    def on_queue(run_id):
        [run] = [
            r for r in row(ops_db, "apply_runs")
            if (r["run_id"], r["table_name"]) == (run_id, None)
        ]  # fmt: skip
        return run["rebuild_queue"]

    assert on_queue("a2") is False
    h.store.con.execute(
        f"INSERT OR REPLACE INTO {h.log.prefix}releases (command, keyless_guard) "
        "VALUES ('backfill', ?), ('apply', ?)",
        [QUEUE, QUEUE],
    )
    ops_apply.report_apply(ops_db, h.config, "a2q", [], format_version=2)
    assert on_queue("a2q") is True
    ops_apply.report_apply(ops_db, h.config, "a2n", [], format_version=2, store_ready=False)
    assert on_queue("a2n") is None
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["format_version"], third["blocked_unit_start_lsn"]) == (2, 40)
    assert third["blocked_unit_end_lsn"] is None  # no complete unit 40 yet
    h.store.con.execute(
        f"INSERT INTO {h.log.prefix}units_v2 (epoch,unit_start_lsn,end_lsn,complete) "
        "VALUES (1,40,55,true)"
    )
    ops_apply.report_apply(ops_db, h.config, "a3", [], format_version=2)
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["blocked_unit_start_lsn"], third["blocked_unit_end_lsn"]) == (40, 55)
    assert third["blocked_commit_lsn"] == 42  # the original commit, a diagnosis
    runs = {r["table_name"]: r for r in row(ops_db, "apply_runs")}
    assert (runs["public.items"]["units_applied"], runs["public.items"]["format_version"]) == (2, 2)
    assert runs[None]["units_applied"] is None and runs[None]["format_version"] == 2
    assert ops_apply.report_table(ops_db, h.config, "t", "public.third", format_version=2)
    # Retired columns: the current generation's list; another generation's reads NULL.
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert third["retired_columns"] is None
    (generation,) = h.store.con.execute(
        f"SELECT generation_id FROM {m}.apply_state WHERE relation_id=?", [rel]
    ).fetchone()
    for owner, expected in ((generation, [["b", "VARCHAR", 25, -1, 77]]), ("old", None)):
        h.store.con.execute(
            f"UPDATE {m}.apply_state SET retired_columns=? WHERE relation_id=?",
            [json.dumps({"generation_id": owner, "columns": [["b", "VARCHAR", 25, -1, 77]]}), rel],
        )
        ops_apply.report_table(ops_db, h.config, f"t-{owner}", "public.third", format_version=2)
        third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
        got = third["retired_columns"]
        assert (json.loads(got) if got else None) == expected, owner
    # The dropped-columns setting: resolved by apply's own report (its default), kept by
    # another writer's; and whether handling is active (every stamped command at level 3).
    results = [TableResult("public.items", "caught_up", 5, events=3, units=2)]
    ops_apply.report_apply(ops_db, h.config, "dc1", results, format_version=2)
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["dropped_columns"], third["dropped_columns_source"]) == ("retire", "source")
    assert third["dropped_columns_active"] is False
    h.store.con.execute(
        f"UPDATE {m}.apply_state SET dropped_columns='remove' WHERE relation_id=?", [rel]
    )
    for command in ("apply", "backfill", "table-action", "table-membership", "quarantine"):
        h.store.con.execute(
            f"INSERT INTO {h.log.prefix}releases (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,3,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET keyless_guard=3",
            [command],
        )
    ops_apply.report_apply(ops_db, h.config, "dc2", results, format_version=2)
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["dropped_columns"], third["dropped_columns_source"]) == ("remove", "table")
    assert third["dropped_columns_active"] is True
    ops_apply.report_table(ops_db, h.config, "dc3", "public.third", format_version=2)
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["dropped_columns"], third["dropped_columns_source"]) == ("remove", "table")

    def active(run):
        ops_apply.report_table(ops_db, h.config, run, "public.third", format_version=2)
        return [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0][
            "dropped_columns_active"
        ]

    releases = f"{h.log.prefix}releases"
    h.store.con.execute(f"UPDATE {releases} SET keyless_guard=2 WHERE command='backfill'")
    assert active("dc4") is False  # one command below the level
    h.store.con.execute(f"UPDATE {releases} SET keyless_guard=3 WHERE command='backfill'")
    h.store.con.execute(f"DELETE FROM {releases} WHERE command='quarantine'")
    assert active("dc5") is False  # one command with no row
    h.store.con.execute(
        f"INSERT INTO {releases} (command,keyless_guard,recorded_at,not_deployed_by,"
        "not_deployed_at) VALUES ('quarantine',NULL,current_timestamp,'cli:o',current_timestamp)"
    )
    assert active("dc6") is True  # declared not deployed counts
    # A table-action's refresh knows the source's default (its stub carries it).
    h.store.con.execute(
        f"UPDATE {m}.apply_state SET dropped_columns=NULL WHERE relation_id=?", [rel]
    )
    ops_apply.report_table(
        ops_db, h.config, "dc7", "public.third", format_version=2, drop_default="remove"
    )
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["dropped_columns"], third["dropped_columns_source"]) == ("remove", "source")
    # Delete handling (deletes_mode): resolved as the dropped-columns setting is.
    assert (third["deletes"], third["deletes_source"]) == ("hard", "source")  # dc2's report
    h.store.con.execute(f"UPDATE {m}.apply_state SET deletes='soft' WHERE relation_id=?", [rel])
    ops_apply.report_table(ops_db, h.config, "dl1", "public.third", format_version=2)
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["deletes"], third["deletes_source"]) == ("hard", "source")  # kept: no default
    ops_apply.report_table(
        ops_db, h.config, "dl2", "public.third", format_version=2, deletes_default="hard"
    )
    third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
    assert (third["deletes"], third["deletes_source"]) == ("soft", "table")
    # A schema hold's diff: shown while the table is needs_action, NULL otherwise.
    diff = {"schema_version": "v2", "missing": [["b", "VARCHAR"]], "added": [["c", "VARCHAR"]]}
    for state, code, expected in (
        ("needs_action", "schema_changed", diff),
        ("needs_action", "type_changed", diff),
        ("live", None, None),
        ("needs_action", "poison", None),  # another hold, written by a state change
    ):
        h.store.con.execute(
            f"UPDATE {m}.apply_state SET state=?,schema_diff=?,hold_code=?,"
            "hold_code_at=updated_at WHERE relation_id=?",
            [state, json.dumps(diff), code, rel],
        )
        ops_apply.report_table(
            ops_db, h.config, f"d-{state}-{code}", "public.third", format_version=2
        )
        third = [r for r in row(ops_db, "apply_status") if r["table_name"] == "third"][0]
        got = third["schema_diff"]
        assert (json.loads(got) if got else None) == expected, state
    Backfill(
        h.store.con, BackfillConfig(**vars_of(h.config)), adapter=PostgresAdapter()
    ).initialize()
    assert ops_apply.report_backfill(ops_db, h.config, "b2", format_version=2, units=9) == "written"
    fold = {"sql": 3, "fallback:truncate": 1, "fallback:layouts": 2, "redo:ConversionException": 1}
    assert ops_apply.report_backfill(ops_db, h.config, "b3", format_version=2, fold=fold)
    back = {r["run_id"]: r for r in row(ops_db, "backfill_runs")}
    assert (back["b2"]["format_version"], back["b2"]["units_applied"]) == (2, 9)
    # Catch-up batches by path: NULL when no Backfill was built, else counted.
    counts = ("sql_batches", "fallback_batches", "redo_batches")
    assert tuple(back["b2"][c] for c in counts) == (None, None, None)
    assert tuple(back["b3"][c] for c in counts) == (3, 3, 1)
    result = SimpleNamespace(
        run_id="c2",
        status="done",
        error=None,
        days=["20260101"],
        batches=5,
        manifests=6,
        kept_day=None,
        kept_reason=None,
        budget=None,
        expired=0,
        would_expire=0,
        skipped=0,
        format_version=2,
        chunks=11,
        units=4,
    )
    assert ops_compact.report_compaction(ops_db, compact_config(h), result, 100, None) == "written"
    status = row(ops_db, "compaction_status")[0]
    assert (status["chunks_pruned"], status["units_pruned"], status["format_version"]) == (11, 4, 2)
    # Legacy counters are never relabelled: NULL on a format-2 run.
    assert status["batches_pruned"] is None and status["manifests_pruned"] is None


@pytest.mark.parametrize("prune", [False, True], ids=["steady", "prune_hour"])
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_format2_reports_cost_the_same_statements(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
    prune,
):
    # The prune hour is 00:00-01:00 UTC by the wall clock: pin it, both ways, so the
    # counts don't depend on when the test runs.
    monkeypatch.setattr(ops_ingest, "prune_window", lambda: prune)
    monkeypatch.setattr(ops_apply, "prune_window", lambda: prune)
    h = v2_harness(stores, tmp_path)
    h.store.con.execute(
        f"ALTER TABLE {h.apply.mirror}._cdc.apply_state "
        "ADD COLUMN IF NOT EXISTS blocked_unit_start_lsn UBIGINT"
    )
    seen = observed(**POSITION)
    ops_ingest.report_ingest(ops_db, ingest_config(h), seen)
    ops_apply.report_apply(ops_db, h.config, "r", [], format_version=2)
    con = Statements(ops_db)
    ops_ingest.report_ingest(con, ingest_config(h), dict(seen, run_id="2", as_of=101))
    # the deleted-source check and two writes, + history prune
    assert len([s for s in con.seen if "duckdb_" not in s]) == 3 + prune
    con = Statements(ops_db)
    results = [TableResult("public.items", "caught_up", 5, events=1, units=1)]
    ops_apply.report_apply(con, h.config, "r2", results, format_version=2)
    # + the history prune and the stale not_started prune
    assert len([s for s in con.seen if "duckdb_" not in s]) == 3 + 2 * prune


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_conflict_run_is_leased_not_busy_and_not_a_success(stores, tmp_path, ops_db):  # noqa: F811
    """A v2 run that kept durable progress, then stopped on a compaction conflict:
    its checkpoint and history are recorded (busy would drop both); it is not a
    success, and repeated conflicts are visible."""
    h = v2_harness(stores, tmp_path)
    ok = observed(run_id="ok", as_of=100, checkpoint=400, **POSITION)
    ops_ingest.report_ingest(ops_db, ingest_config(h), ok)
    hit = observed(run_id="c1", status="conflict", as_of=200, checkpoint=500, **POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), hit) == "written"
    status = row(ops_db, "ingest_status")[0]
    assert (status["status"], status["checkpoint_lsn"]) == ("conflict", 500)
    assert status["last_success_run_id"] == "ok" and status["last_busy_run_id"] is None
    assert status["last_conflict_run_id"] == "c1" and status["last_conflict_at"] is not None
    assert {r["run_id"] for r in row(ops_db, "ingest_runs")} == {"ok", "c1"}
    # The conflict report reports its own (older) lease time: a later run's status,
    # written first, survives it.
    later = observed(run_id="later", as_of=250, checkpoint=600, **POSITION)
    ops_ingest.report_ingest(ops_db, ingest_config(h), later)
    late_conflict = observed(run_id="c0", status="conflict", as_of=150, checkpoint=450, **POSITION)
    ops_ingest.report_ingest(ops_db, ingest_config(h), late_conflict)
    kept = row(ops_db, "ingest_status")[0]
    assert (kept["run_id"], kept["checkpoint_lsn"]) == ("later", 600)
    # A later success keeps the last conflict visible.
    ops_ingest.report_ingest(ops_db, ingest_config(h), dict(ok, run_id="ok2", as_of=300))
    # Like last_busy_*, the marker is the last REPORTED conflict (c0 reported last).
    assert row(ops_db, "ingest_status")[0]["last_conflict_run_id"] == "c0"


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_pending_key_change_is_listed_in_holds_without_a_held_reason(stores, tmp_path, ops_db):  # noqa: F811
    """A queued key change stalls apply at its frozen cut while the
    table reads live; format 2's holds JSON names it. It never sets held_reason."""
    h = v2_harness(stores, tmp_path)
    rel = h.apply.registered("public.items")[0]
    queue = '[{"epoch":1,"keys":["v"],"cut_lsn":40,"observed_lsn":55}]'
    h.store.con.execute(
        f"UPDATE {h.log.prefix}tables SET pending_keys_v2=? WHERE relation_id=?", [queue, rel]
    )
    ops_ingest.report_ingest(ops_db, ingest_config(h), observed(**POSITION))
    holds = json.loads(row(ops_db, "ingest_status")[0]["holds"])
    pending = [x for x in holds if x["relation_id"] == rel]
    assert pending == [
        {
            "v": 1,
            "relation_id": rel,
            "table": "public.items",
            "reason": "key_change_pending",
            "detail": None,  # one item shape for both kinds (UNION ALL of structs)
            "held_since": None,
            "pending_count": 1,
            "frozen_cut": 40,
            "first_observed_lsn": 55,
        }
    ]
    held = h.store.con.execute(
        f"SELECT held_reason FROM {h.log.prefix}tables WHERE relation_id=?", [rel]
    ).fetchone()[0]
    assert held is None
    # After activation the queue is empty: the item is gone.
    h.store.con.execute(f"UPDATE {h.log.prefix}tables SET pending_keys_v2=NULL")
    ops_ingest.report_ingest(ops_db, ingest_config(h), observed(as_of=200, **POSITION))
    holds = json.loads(row(ops_db, "ingest_status")[0]["holds"])
    assert not [x for x in holds if x.get("reason") == "key_change_pending"]


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_initialize_v2_creates_every_ops_table_with_v2_columns_and_no_rows(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
):
    from cdc_flight.core.ops.ops_init import TABLES_V2, OpsUnavailable, initialize_v2

    h = v2_harness(stores, tmp_path)
    created = initialize_v2(ops_db, h.config.database, h.config.source_id)
    assert created == sorted(TABLES_V2)
    for table in created:
        assert ops_db.execute(f"SELECT count(*) FROM cdc_ops.main.{table}").fetchone()[0] == 0
    assert {"format_version", "last_conflict_run_id", "durable_frame_end"} <= columns(
        ops_db, "ingest_status"
    )
    assert {"chunks_pruned", "units_pruned"} <= columns(ops_db, "compaction_status")
    assert "blocked_unit_start_lsn" in columns(ops_db, "apply_status")
    # The followed schema changes' log: add-only, nothing writes it yet.
    assert columns(ops_db, "schema_changes") == {
        "source_id", "table_name", "relation_id", "written_at", "code", "column_name",
        "detail", "effect", "run_id", "old_name",
    }  # fmt: skip
    # The source's WAL position at each ingest run's end (the WAL generation rate).
    assert "wal_lsn" in columns(ops_db, "ingest_runs")
    assert initialize_v2(ops_db, h.config.database, h.config.source_id) == created  # idempotent
    # The writers then report into the pre-created tables unchanged.
    seen = observed(**POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), seen) == "written"
    # Without cdc_ops attached (a local store), it refuses rather than pretending.
    ops_db.execute("DETACH cdc_ops")
    with pytest.raises(OpsUnavailable):
        initialize_v2(ops_db, h.config.database, h.config.source_id)


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_cleanup_release_count_is_history_only_and_heals_an_old_schema(stores, tmp_path, ops_db):  # noqa: F811
    h = v2_harness(stores, tmp_path)
    ddl = ops_ingest.TABLES_V2["ingest_runs"].replace(",cleanup_release_attempts INTEGER", "")
    ops_db.execute(f"CREATE TABLE cdc_ops.main.ingest_runs ({ddl},future_note VARCHAR)")
    ops_db.execute(
        "INSERT INTO cdc_ops.main.ingest_runs (source_id,run_id,future_note) "
        "VALUES ('legacy','old','preserve')"
    )
    assert "cleanup_release_attempts" not in columns(ops_db, "ingest_runs")
    for i, count in enumerate((None, 0, 2, 4)):
        assert (
            ops_ingest.report_ingest(
                ops_db,
                ingest_config(h),
                observed(
                    run_id=f"count-{i}",
                    as_of=100 + i,
                    status="failed" if count == 4 else "drained",
                    error="GuardedIngestConflict" if count == 4 else None,
                    cleanup_release_attempts=count,
                ),
            )
            == "written"
        )
    runs = {r["run_id"]: r for r in row(ops_db, "ingest_runs")}
    assert runs["old"]["future_note"] == "preserve"
    assert runs["old"]["cleanup_release_attempts"] is None
    assert [runs[f"count-{i}"]["cleanup_release_attempts"] for i in range(4)] == [None, 0, 2, 4]
    assert "cleanup_release_attempts" not in columns(ops_db, "ingest_status")
    # Existing busy policy omits history even if a no-progress conflict cleaned up.
    assert (
        ops_ingest.report_ingest(
            ops_db,
            ingest_config(h),
            observed(run_id="busy", status="busy", cleanup_release_attempts=2),
        )
        == "written"
    )
    assert len(row(ops_db, "ingest_runs")) == len(runs)


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_the_runs_followed_schema_changes_are_written_with_it(stores, tmp_path, ops_db):  # noqa: F811
    """Apply.schema_changes reach cdc_ops.schema_changes in one more INSERT, only when the run
    followed any; a run that followed none writes nothing there."""
    h = v2_harness(stores, tmp_path)
    change = dict(
        relation_id=7,
        table_name="public.items",
        run_id="r1",
        code="column_retyped",
        column_name="amount",
        detail="type changed from numeric(10,2) to numeric(12,2) in the source table",
        effect=(
            "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,2) in place; "
            "its values are kept. No resync needed."
        ),
    )
    ops_apply.report_apply(ops_db, h.config, "r-", [], format_version=2)  # creates the tables
    con = Statements(ops_db)
    ops_apply.report_apply(con, h.config, "r0", [], format_version=2)
    quiet = len([s for s in con.seen if "duckdb_" not in s])
    assert row(ops_db, "schema_changes") == []
    con = Statements(ops_db)
    written = ops_apply.report_apply(
        con, h.config, "r1", [], format_version=2, schema_changes=[change]
    )
    assert written == "written"
    assert len([s for s in con.seen if "duckdb_" not in s]) == quiet + 1
    (stored,) = row(ops_db, "schema_changes")
    assert stored["written_at"] is not None and stored["old_name"] is None
    assert {k: stored[k] for k in change} == change
    assert stored["source_id"] == h.config.source_id
