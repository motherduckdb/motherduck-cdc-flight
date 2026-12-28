"""`cdc-flight-doctor` (core/ops/doctor.py): each check over a local cdc_ops and change log,
the read-only guard, the exit codes, and one node on MotherDuck."""

import datetime as dt
import inspect
import json
import re
import uuid

import duckdb
import pytest

from cdc_flight import alert_view, cli, notifier
from cdc_flight.core.ops import doctor, doctor_cli, ops, releases

NOW = dt.datetime.now(dt.timezone.utc)


@pytest.fixture(autouse=True)
def _clock():
    global NOW
    NOW = dt.datetime.now(dt.timezone.utc)


def ago(**kw):
    return NOW - dt.timedelta(**kw)


class Db:
    def __init__(self, con):
        self.con = con

    def add(self, table, **cols):
        marks = ", ".join("?" for _ in cols)
        self.con.execute(
            f"INSERT INTO cdc_ops.main.{table} ({', '.join(cols)}) VALUES ({marks})",
            list(cols.values()),
        )

    def release(self, command, level=None, declared=None):
        self.con.execute(
            "INSERT INTO cdc_internal.s.releases (command, keyless_guard, not_deployed_by) "
            "VALUES (?, ?, ?)",
            [command, level, declared],
        )

    def run(self, source="s"):
        return doctor.diagnose(self.con, source, "cdc_internal", "cdc_ops")

    def check(self, check_id):
        [found] = [c for c in self.run() if c.id == check_id]
        return found


def make_stores(con, database="cdc_internal", ops_database="cdc_ops"):
    ops.Ops(con, None, None, ops_database)._schema({}, bootstrap=True)
    alert_view.install(con, ops_database)
    con.execute(
        f"CREATE TABLE IF NOT EXISTS {ops_database}.main.alerts_heartbeat "
        f"({notifier.NOTIFIER_TABLES['alerts_heartbeat']})"
    )
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {database}.s")
    con.execute(
        f"CREATE TABLE IF NOT EXISTS {database}.s.releases (command VARCHAR PRIMARY KEY, "
        "keyless_guard INTEGER, flight_id VARCHAR, recorded_at TIMESTAMPTZ, "
        "not_deployed_by VARCHAR, not_deployed_at TIMESTAMPTZ)"
    )


@pytest.fixture
def db(tmp_path):
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    for name in ("cdc_ops", "cdc_internal"):
        con.execute(f"ATTACH '{tmp_path / name}.duckdb' AS {name}")
    make_stores(con)
    con.execute(FAKE_FLIGHTS)
    yield Db(con)
    con.close()


def heartbeat(db, at):
    db.con.execute(
        "INSERT OR REPLACE INTO cdc_ops.main.alerts_heartbeat (id, evaluated_at) "
        "VALUES ('notifier', ?)",
        [at],
    )


FAKE_FLIGHTS = """
CREATE TABLE fake_flights (id UUID, current_version INTEGER, schedule_cron VARCHAR,
    schedule_status VARCHAR, status VARCHAR, config MAP(VARCHAR, VARCHAR));
CREATE MACRO md_get_flight(flight_id := NULL) AS TABLE
    SELECT current_version, schedule_cron, schedule_status, status FROM fake_flights
    WHERE id = flight_id;
CREATE MACRO md_get_flight_version(flight_id := NULL, version_number := NULL) AS TABLE
    SELECT config FROM fake_flights WHERE id = flight_id AND current_version = version_number;
CREATE MACRO md_user_info() AS TABLE SELECT 'owner' AS username;
"""
INGEST_ID, NOTIFY_ID = str(uuid.UUID(int=1)), str(uuid.UUID(int=2))


def live(db, flight_id, version=1, cron=None, config=None, status="ACTIVE", schedule_status=None):
    """What MotherDuck reports for a Flight."""
    db.con.execute("DELETE FROM fake_flights WHERE id = ?", [flight_id])
    db.con.execute(
        "INSERT INTO fake_flights VALUES (?, ?, ?, ?, ?, ?)",
        [
            flight_id,
            version,
            cron,
            schedule_status or ("ACTIVE" if cron else None),
            status,
            config or {},
        ],  # fmt: skip
    )


def healthy(db, beat=True):
    """A source with nothing to report."""
    for source, command, flight_id in (("s", "ingest", INGEST_ID), ("*", "notify", NOTIFY_ID)):
        db.add("flights", source_id=source, command=command, flight_id=flight_id,
               flight_version=1, package_version="1.0", schedule="none", written_by="owner",
               written_at=ago(days=1))  # fmt: skip
        live(db, flight_id)
    if beat:
        heartbeat(db, ago(minutes=1))
    db.add("ingest_runs", source_id="s", run_id="i1", written_at=ago(minutes=2), status="drained")
    db.add("apply_runs", source_id="s", run_id="a1", written_at=ago(minutes=2), status="done")
    db.add("apply_status", source_id="s", relation_id=1, run_id="a1", as_of=10,
           table_name="public.t", state="live")  # fmt: skip
    for command in releases.LOG_READERS:
        db.release(command, releases.STAMP[command])


def test_a_healthy_source_exits_zero(db):
    healthy(db)
    checks = db.run()
    assert {c.id: c.state for c in checks if c.state in (doctor.PROBLEM, doctor.UNCHECKED)} == {}
    assert doctor.exit_code(checks) == 0
    text = doctor.as_text("s", checks)
    assert "every table is live (1)" in text and "Not checked by this command:" in text
    body = json.loads(json.dumps(doctor.as_json("s", checks)))
    assert body["v"] == 1 and {c["id"] for c in body["checks"]} >= {"alerts", "notifier", "tables"}


def test_an_open_alert_is_a_problem_and_a_digest_one_a_note(db):
    healthy(db)
    db.add("apply_status", source_id="s", relation_id=2, run_id="a1", as_of=10,
           table_name="public.bad", state="needs_action")  # fmt: skip
    found = db.check("alert:table_needs_action")
    assert found.state == doctor.PROBLEM and found.next_step
    assert doctor.exit_code(db.run()) == 2
    db.add("schema_changes", source_id="s", table_name="public.t", written_at=NOW, code="widened",
           detail="a column widened", effect="nothing to do.")  # fmt: skip
    assert db.check("alert:schema_followed").state == doctor.NOTE


def test_the_tables_check_reads_the_rows_the_view_reads(db):
    healthy(db)
    for relation, name, run, as_of, state, code in (
        (2, "public.stale", "a0", 5, "needs_action", None),
        (3, "public.removed", "a1", 10, "removed", "removed"),
        (4, "public.bad", "a1", 10, "needs_action", None),
    ):
        db.add("apply_status", source_id="s", relation_id=relation, run_id=run, as_of=as_of,
               table_name=name, state=state, hold_code=code)  # fmt: skip
    raised = [
        r[0]
        for r in db.con.execute(
            "SELECT table_name FROM cdc_ops.main.alerts WHERE rule = 'table_needs_action'"
        ).fetchall()
    ]
    assert raised == ["public.bad"]
    found = db.check("tables")
    assert [r["table_name"] for r in found.details] == raised
    assert found.state == doctor.NOTE and "public.bad needs_action" in found.summary


@pytest.mark.parametrize(
    "check_id, table, own",
    [
        ("last_ingest_run", "ingest_runs", {}),
        ("last_apply_run", "apply_runs", {}),
        ("last_backfill_run", "backfill_runs", {}),
        ("last_compaction_run", "compaction_status", {}),
        ("last_preflight_run", "preflight_status", {}),
    ],
)
def test_the_newest_run_that_is_not_busy_decides(db, check_id, table, own):
    healthy(db)
    for t in ("ingest_runs", "apply_runs"):
        db.con.execute(f"DELETE FROM cdc_ops.main.{t}")
    assert db.check(check_id).state == doctor.NOTE  # none recorded
    db.add(table, source_id="s", run_id="r1", written_at=ago(minutes=5), status="failed", **own)
    found = db.check(check_id)
    assert (
        found.state == doctor.PROBLEM
        and "run: failed, 5 min ago" in found.summary
        and found.next_step
    )
    if table in ("ingest_runs", "apply_runs", "backfill_runs"):
        db.add(table, source_id="s", run_id="r2", written_at=ago(minutes=1), status="busy")
        assert db.check(check_id).state == doctor.PROBLEM
    if table == "apply_runs":  # a table's row isn't the run's
        db.add(
            table, source_id="s", run_id="r3", written_at=NOW, status="done", table_name="public.t"
        )
        assert db.check(check_id).state == doctor.PROBLEM


def test_an_unknown_status_is_never_ok(db):
    healthy(db)
    db.add("ingest_runs", source_id="s", run_id="r9", written_at=NOW, status="something new")
    assert db.check("last_ingest_run").state == doctor.NOTE


def test_a_rebuild_is_a_note(db):
    healthy(db)
    db.add("backfill_status", source_id="s", generation_id="g0", table_name="public.t",
           state="snapshotting", created_at=ago(days=2))  # fmt: skip
    db.add("backfill_status", source_id="s", generation_id="g1", table_name="public.t",
           state="published", created_at=ago(days=1))  # fmt: skip
    assert db.check("rebuilds").state == doctor.OK
    db.add("backfill_status", source_id="s", generation_id="g2", table_name="public.t",
           state="catching_up", chunks=3, chunks_total=9, created_at=NOW)  # fmt: skip
    found = db.check("rebuilds")
    assert found.state == doctor.NOTE and "catching_up (chunk 3 of about 9)" in found.summary


def test_muted_and_disabled_rules_are_named(db):
    healthy(db)
    assert not [c for c in db.run() if c.id == "muted_rules"]
    db.add("alert_settings", source_id="s", rule="slot_lost", enabled=False)
    db.add("alert_settings", source_id="*", rule="*", muted_until=NOW + dt.timedelta(hours=1))
    db.add("alert_settings", source_id="s", rule="new_epoch", muted_until=ago(hours=1))
    found = db.check("muted_rules")
    assert found.state == doctor.NOTE
    assert "slot_lost (disabled)" in found.summary and "every rule (muted)" in found.summary
    assert "new_epoch" not in found.summary


def test_the_notifier(db):
    healthy(db, beat=False)
    assert db.check("notifier").state == doctor.PROBLEM  # deployed, never evaluated
    heartbeat(db, ago(minutes=20))
    assert "20 min ago" in db.check("notifier").summary
    heartbeat(db, ago(minutes=1))
    assert db.check("notifier").state == doctor.OK
    db.con.execute("DELETE FROM cdc_ops.main.flights WHERE command = 'notify'")
    assert db.check("notifier").state == doctor.NOTE


def test_release_levels_name_what_waits(db):
    healthy(db)
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = 7 WHERE command = 'apply'")
    db.con.execute("DELETE FROM cdc_internal.s.releases WHERE command IN ('ingest', 'epoch')")
    db.release("epoch", declared="deploy")
    found = db.check("release_levels")
    assert found.state == doctor.NOTE and doctor.exit_code(db.run()) == 0
    assert found.details == ["apply (level 7)", "ingest (no level recorded)"]
    assert "soft deletes" in found.summary


def pinned(db, package):
    """The registry's pin of every deployed Flight."""
    db.con.execute("UPDATE cdc_ops.main.flights SET package = ?", [package])


def levels_of(package):
    older = {c: releases.STAMP[c] - 2 for c in releases.LOG_READERS}
    return {"1.0.0": older, "1.1.0": dict(releases.STAMP)}.get(package)


def checked(db):
    [found] = [c for c in doctor.check_releases(source_of(db), levels_of)]
    return found


def source_of(db):
    return doctor.Source(db.con, "s", "cdc_internal", "cdc_ops")


def test_release_levels_are_compared_with_the_deployed_releases(db):
    healthy(db)
    pinned(db, "1.0.0")
    older = releases.STAMP["apply"] - 2
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = ?", [older])
    found = checked(db)
    # What that release records: not behind, though below this package's level.
    assert "level of the release they're deployed at, or a newer one" in found.summary
    db.con.execute(
        "UPDATE cdc_internal.s.releases SET keyless_guard = ? WHERE command = 'apply'", [older - 1]
    )
    found = checked(db)
    assert found.state == doctor.NOTE and found.details == [f"apply (level {older - 1})"]
    assert found.summary.startswith("Flights below the level of the release they're deployed at")
    pinned(db, "1.1.0")
    assert f"apply (level {older - 1})" in checked(db).details and len(checked(db).details) > 1


def test_a_release_it_cannot_know_is_not_judged_and_a_missing_level_still_shows(db):
    healthy(db)
    pinned(db, "0123456789abcdef0123456789abcdef01234567")
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = 1")
    found = checked(db)
    assert found.state == doctor.NOTE and found.details == []
    assert found.summary.startswith(
        "release levels not judged: this package doesn't know those of 0123456789ab."
    )
    db.con.execute("DELETE FROM cdc_internal.s.releases WHERE command = 'apply'")
    assert checked(db).details == ["apply (no level recorded)"]


def test_an_older_release_says_what_waits_for_an_upgrade(db, monkeypatch):
    healthy(db)
    pinned(db, "1.0.0")
    level = releases.STAMP["apply"] - 2
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = ?", [level])
    monkeypatch.setattr(doctor, "FEATURES", (("a newer thing", level + 1),))
    found = checked(db)
    assert found.state == doctor.NOTE and found.summary.endswith(
        "until they are upgraded to this package's release: a newer thing"
    )
    assert found.next_step == "upgrade the source (upgrading.md)"


def test_an_older_view_and_no_view_are_unchecked(db, monkeypatch):
    healthy(db)
    monkeypatch.setattr(alert_view, "VERSION", alert_view.VERSION + 1)
    assert db.check("alerts_view").state == doctor.UNCHECKED
    assert doctor.exit_code(db.run()) == 3
    monkeypatch.setattr(alert_view, "VERSION", alert_view.VERSION - 2)
    assert db.check("alerts_view").state == doctor.NOTE
    db.con.execute("DROP VIEW cdc_ops.main.alerts")
    assert db.check("alerts").state == doctor.UNCHECKED


def test_an_unreadable_input_never_reads_ok_and_stops_nothing(db):
    healthy(db)
    db.con.execute("DROP TABLE cdc_internal.s.releases")
    db.con.execute("ALTER TABLE cdc_ops.main.backfill_status DROP COLUMN chunks")
    db.con.execute("DROP TABLE cdc_ops.main.sources")
    db.con.execute("CREATE TABLE cdc_ops.main.sources (other INTEGER)")
    checks = {c.id: c for c in db.run()}
    assert checks["release_levels"].state == doctor.UNCHECKED
    assert checks["rebuilds"].state == doctor.UNCHECKED
    assert checks["source"].state == doctor.UNCHECKED and "sources" in checks["source"].summary
    assert checks["last_ingest_run"].state == doctor.OK


def test_the_sources_it_knows(db):
    db.add("flights", source_id="s", command="ingest", flight_id="f", written_at=NOW)
    assert db.run()  # deployed, never ran
    with pytest.raises(doctor.UnknownSource) as exc:
        db.run("other")
    assert exc.value.known == ["s"]
    with pytest.raises(SystemExit, match="no source other .* known sources: s"):
        doctor_cli.run(db.con, "other", "cdc_internal", "cdc_ops")


@pytest.mark.parametrize("how", ["tombstone", "lifecycle"])
def test_a_deleted_source_gets_one_note(db, how):
    if how == "tombstone":
        db.add("deleted_sources", source_id="s", deleted_at=NOW)
    else:
        db.add("ingest_status", source_id="s", lifecycle="deleting_or_deleted")
    [check] = db.run()
    assert check.state == doctor.NOTE and "deleted" in check.summary
    assert doctor_cli.run(db.con, "s", "cdc_internal", "cdc_ops")[0] == 0


def test_an_unchecked_line_names_its_check(db, monkeypatch):
    healthy(db)

    def broken(*args, **kwargs):
        raise RuntimeError("a connection string that must not print")

    monkeypatch.setattr(doctor.Source, "rows", broken)
    monkeypatch.setattr(doctor, "read", broken)
    monkeypatch.setattr(doctor, "known_source", lambda src: (True, False, []))
    text = doctor.as_text("s", db.run())
    for name in doctor.NAMES.values():
        assert f"{name} could not be checked (RuntimeError)" in text
    assert "connection string" not in text


@pytest.mark.parametrize(
    "interval_s, minutes, state",
    [
        (3600, 20, doctor.OK),
        (3600, 181, doctor.PROBLEM),
        (180, 16, doctor.PROBLEM),
        (None, 14, doctor.OK),
        (None, 90, doctor.NOTE),  # an uneven schedule: how long is too long isn't known
    ],
)
def test_the_notifier_is_judged_by_its_schedule(db, interval_s, minutes, state):
    healthy(db, beat=False)
    db.con.execute(
        "UPDATE cdc_ops.main.flights SET interval_s = ? WHERE command = 'notify'", [interval_s]
    )
    heartbeat(db, ago(minutes=minutes))
    assert db.check("notifier").state == state


def test_page_alerts_print_before_notify_alerts(db):
    healthy(db)
    db.add("apply_status", source_id="s", relation_id=2, run_id="a1", as_of=10,
           table_name="public.bad", state="needs_action")  # fmt: skip
    db.add("ingest_status", source_id="s", slots_as_of=int(NOW.timestamp() * 1e6),
           slots=json.dumps([{"v": 1, "name": "x", "is_current": True, "wal_status": "lost"}]))  # fmt: skip
    ids = [c.id for c in db.run() if c.id.startswith("alert:")]
    assert ids.index("alert:slot_lost") < ids.index("alert:table_needs_action")


def test_a_failed_preflight_outdated_by_ingest_is_a_note(db):
    healthy(db)  # ingest succeeded 2 minutes ago
    db.add("preflight_status", source_id="s", run_id="p", written_at=ago(days=30), status="failed")
    assert db.check("last_preflight_run").state == doctor.NOTE
    db.con.execute("UPDATE cdc_ops.main.preflight_status SET written_at = ?", [ago(minutes=1)])
    assert db.check("last_preflight_run").state == doctor.PROBLEM


def test_the_status_database_default_follows_the_flights(monkeypatch):
    seen = []
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x")
    monkeypatch.setenv("CDC_OPS_DATABASE", "my_ops")

    def connect(database, ops_database, mirror_database=None):
        seen.append(ops_database)
        raise RuntimeError

    monkeypatch.setattr(doctor_cli, "connect", connect)
    with pytest.raises(SystemExit, match="status database my_ops"):
        doctor_cli.main(["--source", "s"])
    assert seen == ["my_ops"]


def contents(con):
    tables = con.execute(
        "SELECT database_name, schema_name, table_name FROM duckdb_tables() ORDER BY ALL"
    ).fetchall()
    views = con.execute("SELECT view_name, sql FROM duckdb_views() WHERE NOT internal").fetchall()
    rows = "SELECT COLUMNS(*)::VARCHAR FROM {}.{}.{}"
    return views, {t: sorted(map(repr, con.execute(rows.format(*t)).fetchall())) for t in tables}


def test_it_changes_nothing(db):
    healthy(db)
    before = contents(db.con)
    db.run()
    assert contents(db.con) == before


@pytest.mark.parametrize(
    "sql",
    [
        "WITH x AS (SELECT 1) DELETE FROM t WHERE i IN (FROM x)",
        "SELECT 1; INSERT INTO t VALUES (9)",
        "UPDATE t SET i = 2",
        "ATTACH 'x.duckdb'",
        "EXPLAIN ANALYZE DELETE FROM t",
    ],
)
def test_anything_but_one_select_is_refused(sql):
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT 1 AS i")
    with pytest.raises(doctor.ReadOnlyError):
        doctor.read(con, sql)
    assert con.execute("SELECT i FROM t").fetchall() == [(1,)]
    assert doctor.read(con, "SELECT i FROM t WHERE i = ?", [1]) == [{"i": 1}]


def test_the_command_connects_to_motherduck_without_saving_attachments(monkeypatch):
    calls = []

    class Con:
        def execute(self, sql):
            calls.append(sql)

    monkeypatch.setattr(
        doctor_cli.duckdb, "connect", lambda address: calls.append(address) or Con()
    )
    doctor_cli.connect("cdc_internal", "cdc_ops")
    assert calls == [
        "md:cdc_ops?attach_mode=single",
        "SET TimeZone='UTC'",
        "ATTACH IF NOT EXISTS 'md:cdc_internal' AS \"cdc_internal\"",
    ]


@pytest.mark.parametrize("argv", [["--nope"], ["--source"], ["--source", "Bad-Id"]])
def test_a_usage_error_exits_one_not_two(argv, capsys):
    with pytest.raises(SystemExit) as exc:
        doctor_cli.main(argv)
    assert isinstance(exc.value.code, str)  # a message: Python exits 1


def test_no_token_never_opens_a_browser(monkeypatch):
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    monkeypatch.setattr(doctor_cli.duckdb, "connect", lambda *a: pytest.fail("connected"))
    with pytest.raises(SystemExit, match="MOTHERDUCK_TOKEN is required"):
        doctor_cli.main(["--source", "s"])


def test_flights_that_match_their_deploy_are_ok(db):
    healthy(db)
    found = db.check("flights")
    assert found.state == doctor.OK and "(2)" in found.summary


@pytest.mark.parametrize(
    "change, words",
    [
        (dict(version=2), "it was changed (version 2, deployed 1)"),
        (dict(cron="* * * * *"), "its schedule is * * * * *, deployed none"),
        (dict(status="DELETING"), "its status is DELETING"),
        (dict(config={"CDC_SOURCE_ID": "other"}), "its source is other"),
    ],
)
def test_a_flight_that_differs_is_a_problem(db, change, words):
    healthy(db)
    live(db, INGEST_ID, **change)
    found = db.check("flight:ingest")
    assert found.state == doctor.PROBLEM and words in found.summary and found.next_step
    assert doctor.exit_code(db.run()) == 2


def test_a_disabled_schedule_and_default_config_are_compared_as_they_run(db):
    healthy(db)
    # A disabled schedule keeps its cron; "" means the default database.
    live(db, INGEST_ID, cron="* * * * *", schedule_status="DISABLED",
         config={"CDC_DATABASE": "", "CDC_OPS_DATABASE": "", "CDC_SOURCE_ID": "s"})  # fmt: skip
    assert db.check("flights").state == doctor.OK
    db.con.execute(
        "UPDATE cdc_ops.main.flights SET schedule = '* * * * *' WHERE command = 'ingest'"
    )
    assert "its schedule is none" in db.check("flight:ingest").summary


@pytest.mark.parametrize(
    "deployer, state", [("owner", doctor.PROBLEM), ("other", doctor.UNCHECKED)]
)
def test_a_flight_that_is_not_there(db, deployer, state):
    healthy(db)
    db.con.execute("DELETE FROM fake_flights WHERE id = ?", [INGEST_ID])
    db.con.execute("UPDATE cdc_ops.main.flights SET written_by = ?", [deployer])
    assert db.check("flight:ingest").state == state


def test_one_unreadable_flight_does_not_hide_the_others(db):
    healthy(db)
    db.con.execute("UPDATE cdc_ops.main.flights SET flight_id = 'x' WHERE command = 'ingest'")
    live(db, NOTIFY_ID, version=3)
    assert db.check("flight:ingest").state == doctor.UNCHECKED
    assert db.check("flight:notifier").state == doctor.PROBLEM


@pytest.mark.parametrize(
    "key, what, option",
    [
        ("CDC_DATABASE", "change-log", "--database"),
        ("CDC_OPS_DATABASE", "status", "--ops-database"),
    ],
)
def test_a_database_this_report_did_not_read_names_the_option(db, key, what, option):
    """Usually the command's arguments, so never "changed since its deploy"."""
    healthy(db)
    live(db, INGEST_ID, config={key: "shop_internal"})
    [found] = [c for c in db.run() if c.id.startswith("flight")]
    assert found.state == doctor.UNCHECKED
    assert f"uses the {what} database shop_internal, but this report read" in found.summary
    assert found.next_step == f"run this command again with {option} shop_internal"
    assert doctor.exit_code(db.run()) == 3


def test_the_only_motherduck_functions_called_are_reads():
    source = inspect.getsource(doctor)
    assert {name.lower() for name in re.findall(r"\b(?:MD|md)_\w+(?=\()", source)} == {
        "md_get_flight",
        "md_get_flight_version",
        "md_user_info",
    }


def test_preflight_statuses_are_the_ones_preflight_records():
    source = inspect.getsource(cli.main)
    for status, written in (
        ("ready", 'or "ready"'),
        ("failed", 'status="failed"'),
        ("waiting_for_primary", 'status="waiting_for_primary"'),
    ):
        assert status in doctor.PREFLIGHT_HEALTH and written in source


@pytest.mark.parametrize("stores", ["motherduck"], indirect=True)
def test_doctor_reads_a_source_on_motherduck(stores, capsys):
    """The command's own connection and queries, with the second database attached."""
    store = stores[0]
    database, ops_database = store.database.strip('"'), store.mirror_database.strip('"')
    make_stores(store.con, database, ops_database)
    add = f"INSERT INTO {ops_database}.main."
    # One of the account's own Flights, read only: recorded at its current version.
    real = store.con.execute(
        'SELECT flight_id::VARCHAR, current_version FROM MD_LIST_FLIGHTS("LIMIT" := 1, '
        '"OFFSET" := 0, owner_only := true)'
    ).fetchone()
    assert real, "the test account owns no Flight"
    me = store.con.execute("SELECT username FROM md_user_info()").fetchone()[0]
    for command, flight_id, version in (("ingest", *real), ("apply", str(uuid.uuid4()), 1)):
        store.con.execute(
            add + "flights (source_id, command, flight_id, flight_version, written_by, written_at) "
            "VALUES ('s', ?, ?, ?, ?, current_timestamp)",
            [command, flight_id, version, me],
        )
    store.con.execute(
        add + "ingest_runs (source_id, run_id, written_at, status) "
        "VALUES ('s', 'i1', current_timestamp, 'failed')"
    )
    store.con.execute(
        f"INSERT OR IGNORE INTO {database}.s.releases (command, keyless_guard) VALUES ('apply', 1)"
    )
    before = store.con.execute(f"SELECT count(*) FROM {ops_database}.main.ingest_runs").fetchone()
    con = doctor_cli.connect(database, ops_database)
    try:
        code, out = doctor_cli.run(con, "s", database, ops_database, as_json=True)
    finally:
        con.close()
    checks = {c["id"]: c for c in json.loads(out)["checks"]}
    assert code == 2 and checks["last_ingest_run"]["state"] == doctor.PROBLEM
    # The real Flight is whichever the account lists first, so only its read is asserted: it may
    # well differ from this made-up source.
    assert not [
        c
        for c in checks.values()
        if c["state"] == doctor.UNCHECKED and not c["id"].startswith("flight_")
    ], checks
    assert checks["release_levels"]["state"] == doctor.NOTE
    assert "not found" not in checks.get("flight:ingest", {}).get("summary", "")
    assert "not found" in checks["flight:apply"]["summary"]
    after = store.con.execute(f"SELECT count(*) FROM {ops_database}.main.ingest_runs").fetchone()
    assert after == before
    # A missing database is an error or unchecked release levels, and is never created.
    missing = database + "_absent"
    with pytest.raises(Exception):
        doctor_cli.connect(database, missing)
    con = doctor_cli.connect(missing, ops_database)
    try:
        con_checks = doctor.diagnose(con, "s", missing, ops_database)
    finally:
        con.close()
    assert [c.state for c in con_checks if c.id == "release_levels"] == [doctor.UNCHECKED]
    assert "could not attach" in capsys.readouterr().err
    names = store.con.execute("SELECT alias FROM MD_ALL_DATABASES()").fetchall()
    assert (missing,) not in names


def queued(db, state, table="public.t", request_id=None, reason_code=None):
    db.add("backfill_requests", source_id="s", request_id=request_id or table, table_name=table,
           state=state, reason_code=reason_code, reason="free text from an error")  # fmt: skip


def queue_on(db):
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = ?", [releases.QUEUE])


def test_below_the_queues_level_the_queue_is_not_in_use(db):
    healthy(db)
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = ?", [releases.QUEUE - 1])
    queued(db, "blocked", reason_code="other")
    found = db.check("queue")
    assert (found.state, found.summary) == (
        doctor.OK,
        "the rebuild queue is not in use for this source",
    )


@pytest.mark.parametrize(
    "missing", ["DROP TABLE cdc_ops.main.backfill_requests", "DROP TABLE cdc_internal.s.releases"]
)
def test_without_the_queues_tables_nothing_is_unchecked(db, missing):
    healthy(db)
    queue_on(db)
    db.con.execute(missing)
    assert db.check("queue").state == doctor.OK


def test_the_queue_lists_live_requests_blocked_first(db):
    healthy(db)
    queue_on(db)
    assert db.check("queue").summary == "no table rebuild is queued"
    queued(db, "queued", "public.a")
    queued(db, "blocked", "public.b", reason_code="out_of_memory")
    queued(db, "retry_wait", "public.c")
    db.con.execute(
        "UPDATE cdc_ops.main.backfill_requests SET not_before = '2026-12-27 15:05:40+01' "
        "WHERE table_name = 'public.c'"
    )
    queued(db, "complete", "public.d")
    found = db.check("queue")
    assert found.state == doctor.NOTE
    assert found.summary == (
        "rebuild queue: public.b blocked (the copy ran out of memory), public.c waiting to retry "
        "(not before 2026-12-27 14:05 UTC), public.a queued"
    )
    assert found.next_step == "the operations Dive shows what to do for a blocked table"
    assert "free text" not in str(found)


@pytest.mark.parametrize(
    "reason, said, step",
    [
        (
            "infra",
            ": MotherDuck or the source database, or the connection to it, failed",
            "a later run may succeed; if it fails again, ",
        ),
        ("config", ": a setting is wrong", ""),
        ("from a later release", "", ""),
        (None, "", ""),
    ],
)
def test_a_failed_backfill_says_why(db, reason, said, step):
    healthy(db)
    db.add("backfill_runs", source_id="s", run_id="b1", written_at=ago(minutes=2), status="failed",
           reason=reason)  # fmt: skip
    found = db.check("last_backfill_run")
    assert found.state == doctor.PROBLEM
    assert found.summary.startswith("the newest backfill run: failed, ")
    assert found.summary.endswith(said or "min ago")
    assert found.next_step == step + "open the backfill Flight's run log"


def test_an_ops_database_from_before_the_reason_still_reads(db):
    healthy(db)
    db.con.execute("ALTER TABLE cdc_ops.main.backfill_runs DROP COLUMN reason")
    db.add("backfill_runs", source_id="s", run_id="b1", written_at=ago(minutes=2), status="failed")
    assert db.check("last_backfill_run").state == doctor.PROBLEM


def test_every_backfill_reason_has_words():
    from cdc_flight.core.backfill import reasons

    assert set(doctor.RUN_REASONS) == reasons.RETRYABLE | reasons.BLOCKED
    assert {k for k, v in doctor.RUN_REASONS.items() if v[1]} == reasons.RETRYABLE


@pytest.mark.parametrize("lease", [None, "2026-12-27 14:40:00+00"])
def test_a_running_rebuild_says_when_its_worker_was_last_heard_from(db, tmp_path, lease):
    """The claim and the generation lease must both expire before another run takes over."""
    healthy(db)
    queue_on(db)
    queued(db, "running", "public.t")
    assert db.check("queue").summary == "rebuild queue: public.t running"  # no mirror to read
    db.con.execute(f"ATTACH '{tmp_path / 'mirror.duckdb'}' AS s_mirror")
    db.con.execute("CREATE SCHEMA s_mirror._cdc")
    db.con.execute(
        "CREATE TABLE s_mirror._cdc.backfill_requests (schema_name VARCHAR, table_name VARCHAR, "
        "relation_id INTEGER, state VARCHAR, claim_expires_at TIMESTAMPTZ)"
    )
    db.con.execute(
        "CREATE TABLE s_mirror._cdc.generations (relation_id INTEGER, state VARCHAR, "
        "expires_at TIMESTAMPTZ)"
    )
    db.con.execute(
        "INSERT INTO s_mirror._cdc.backfill_requests VALUES "
        "('public', 't', 1, 'running', '2026-12-27 15:20:00+01')"
    )
    db.con.execute("INSERT INTO s_mirror._cdc.generations VALUES (1, 'snapshotting', ?)", [lease])
    heard, after = ("14:25", "14:40") if lease else ("14:05", "14:20")
    assert db.check("queue").summary == (
        "rebuild queue: public.t running (its backfill run was last heard from "
        f"2026-12-27 {heard} UTC; if it stays quiet, another backfill run can take it over after "
        f"2026-12-27 {after} UTC)"
    )


def test_a_source_at_the_queues_level_is_told_the_retry_waits(db):
    healthy(db)
    db.con.execute("UPDATE cdc_internal.s.releases SET keyless_guard = ?", [releases.QUEUE])
    found = db.check("release_levels")
    assert found.summary.endswith(
        "Not available until they run this release: retrying a newly added table's first copy"
    )
