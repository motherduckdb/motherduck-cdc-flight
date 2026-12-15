"""Preflight's report mode: the Setup Flight's `check` at stop B runs the source's Preflight Flight
with CDC_CREATE_OBJECTS=report. It runs every check and creates nothing: the slot, the publication
and the heartbeat stay exactly as the DBA script left them. It writes nothing to MotherDuck, and
its one JSON line keeps names and addresses out of the public items."""

import io
import json
import sys
import uuid
from contextlib import redirect_stdout

import psycopg2
import pytest
from conftest import private_database
from psycopg2.extensions import parse_dsn

from cdc_flight import cli
from cdc_flight.core.errors import PreflightError
from cdc_flight.core.runtime.config import IngestConfig
from cdc_flight.sources.postgres import preflight
from cdc_flight.sources.postgres.adapter import PostgresAdapter

ITEMS = [
    "version",
    "encoding",
    "wal_level",
    "wal_cap",
    "slots",
    "senders",
    "slot_leftover",
    "tables",
    "rehearsal",
]


def config(dsn, tables, slot=None, **extra):
    """Each test's own slot name: slot names are cluster-wide, so two tests sharing one would see
    each other's slot across their private databases."""
    return IngestConfig(
        "rpt",
        slot or f"md_cdc_rpt_{uuid.uuid4().hex[:8]}",
        "md_cdc_rpt_pub",
        tuple(tables),
        heartbeat="public.md_cdc_heartbeat",
        allow_local=True,
        dsn=dsn,
        **extra,
    )


def admin(dsn):
    con = psycopg2.connect(dsn)
    con.autocommit = True
    return con


def run(con, *statements):
    with con.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def server_objects(con):
    """What report mode must never change: this database's slots, every publication and its tables,
    and the heartbeat table (whether it exists, and its rows). Only this database's slots: a test
    running beside it in another private database has its own."""
    with con.cursor() as cur:
        cur.execute(
            "SELECT slot_name,plugin,database FROM pg_replication_slots "
            "WHERE database = current_database() ORDER BY 1"
        )
        slots = cur.fetchall()
        cur.execute(
            "SELECT p.pubname,p.puballtables,p.pubinsert,p.pubupdate,p.pubdelete,p.pubtruncate,"
            "coalesce(array_agg(r.prrelid::regclass::text ORDER BY 1) "
            "FILTER (WHERE r.prrelid IS NOT NULL),'{}') "
            "FROM pg_publication p LEFT JOIN pg_publication_rel r ON r.prpubid=p.oid "
            "GROUP BY 1,2,3,4,5,6 ORDER BY 1"
        )
        publications = cur.fetchall()
        cur.execute("SELECT to_regclass('public.md_cdc_heartbeat') IS NOT NULL")
        (heartbeat,) = cur.fetchone()
        rows = []
        if heartbeat:
            cur.execute("SELECT id,marker FROM public.md_cdc_heartbeat ORDER BY 1")
            rows = cur.fetchall()
    return slots, publications, heartbeat, rows


def dba_script(con):
    """Stop B's state: the tables, then the heartbeat and the publication the DBA script makes.
    No slot: the first real preflight (at start) creates it."""
    run(
        con,
        "CREATE TABLE public.orders(id int PRIMARY KEY, note text)",
        "CREATE TABLE public.lines(id int PRIMARY KEY, qty int)",
        "CREATE TABLE public.memos(body text)",  # no key: refused
        "CREATE TABLE public.md_cdc_heartbeat(id text PRIMARY KEY, marker text NOT NULL)",
        "CREATE PUBLICATION md_cdc_rpt_pub FOR TABLE public.orders, public.lines, "
        "public.md_cdc_heartbeat WITH (publish_via_partition_root = true)",
    )


@pytest.mark.postgres
def test_report_mode_reports_every_item_and_creates_nothing(private_pg_database):
    con = admin(private_pg_database)
    try:
        dba_script(con)
        before = server_objects(con)
        out = preflight.report(
            config(private_pg_database, ["public.orders", "public.lines", "public.memos"])
        )
        assert server_objects(con) == before  # C3: no slot, publication or heartbeat change
    finally:
        con.close()
    assert out["status"] == "report"
    assert [i["id"] for i in out["check"]] == ITEMS
    items = {i["id"]: i for i in out["check"]}
    assert items["wal_level"] == dict(id="wal_level", ok=True, value="logical")
    assert items["tables"] == dict(id="tables", ok=False, value="2/3")
    # The keyless table is also why the rehearsal refuses: start's preflight would, too.
    assert items["rehearsal"]["ok"] is False and out["ready"] is False
    assert "public.memos" in out["full"]["rehearsal"]
    tables = {t["table"]: t for t in out["full"]["tables"]}
    assert tables["public.orders"]["ok"] and tables["public.orders"]["keys"] == ["id"]
    assert tables["public.orders"]["toast"] is True  # `note text` is TOAST-capable
    assert tables["public.memos"]["reason"] == "no_key"
    assert out["full"]["client_addr"]


@pytest.mark.postgres
def test_a_source_ready_at_stop_b_reports_ready_and_still_creates_no_slot(private_pg_database):
    con = admin(private_pg_database)
    cfg = config(private_pg_database, ["public.orders", "public.lines"])
    try:
        dba_script(con)
        before = server_objects(con)
        out = preflight.report(cfg)
        after = server_objects(con)
    finally:
        con.close()
    assert after == before and not [s for s in after[0] if s[0] == cfg.slot]
    assert out["ready"] is True, out
    assert out["full"]["rehearsal"] is None
    slots = next(i for i in out["check"] if i["id"] == "slots")
    free, total = map(int, slots["value"].split("/"))
    assert slots["ok"] and 0 < free <= total


@pytest.mark.postgres
def test_a_leftover_slot_fails_until_dropped_then_preflight_creates_its_own(private_pg_database):
    """An earlier setup's slot: report mode fails `slot_leftover` (and changes nothing). Once the
    DBA drops it, the next setup's first preflight creates the slot itself and records it."""
    con = admin(private_pg_database)
    cfg = config(private_pg_database, ["public.orders", "public.lines"])
    try:
        dba_script(con)
        run(con, f"SELECT pg_create_logical_replication_slot('{cfg.slot}','pgoutput')")
        before = server_objects(con)
        out = preflight.report(cfg)
        assert server_objects(con) == before
        items = {i["id"]: i for i in out["check"]}
        assert items["slot_leftover"] == dict(id="slot_leftover", ok=False, value="exists")
        assert out["ready"] is False
        assert out["full"]["slot_leftover"] == (
            f"A replication slot {cfg.slot} already exists on your PostgreSQL server, left by an "
            "earlier setup of rpt. Setup won't reuse it, because nothing would ever drop it. A DBA "
            "checks that nothing reads it and drops it: SELECT pg_drop_replication_slot(slot_name) "
            f"FROM pg_replication_slots WHERE slot_name = '{cfg.slot}' AND NOT active; Then run the "
            "check again."
        )
        assert cfg.slot not in json.dumps(out["check"])
        # Without the check, preflight would adopt it: created.slot stays false.
        assert (
            preflight.check(cfg, create_objects=True, identity_default=True).created.get("slot")
            is None
        )
        run(con, f"SELECT pg_drop_replication_slot('{cfg.slot}')")
        out = preflight.report(cfg)
        assert {i["id"]: i for i in out["check"]}["slot_leftover"]["ok"] is True
        assert "slot_leftover" not in out["full"]
        assert out["ready"] is True, out
        assert preflight.check(cfg, create_objects=True, identity_default=True).created == {
            "slot": True
        }
    finally:
        con.close()


@pytest.mark.postgres
def test_a_leftover_slot_in_another_database_counts_too(pg_dsn, private_pg_database):
    """Slot names are cluster-wide: a slot with the source's name in another database of the same
    server blocks this source's slot just the same, so report mode fails slot_leftover for it."""
    con = admin(private_pg_database)
    cfg = config(private_pg_database, ["public.orders", "public.lines"])
    try:
        dba_script(con)
        with private_database(pg_dsn, "cdc_p0_other") as other_dsn:
            other = admin(other_dsn)
            try:
                run(other, f"SELECT pg_create_logical_replication_slot('{cfg.slot}','pgoutput')")
                before = server_objects(con)
                out = preflight.report(cfg)
                assert server_objects(con) == before
            finally:
                other.close()
    finally:
        con.close()
    items = {i["id"]: i for i in out["check"]}
    assert items["slot_leftover"] == dict(id="slot_leftover", ok=False, value="exists")
    assert out["ready"] is False


@pytest.mark.postgres
def test_with_no_tables_it_reports_on_the_publications_tables(private_pg_database):
    """The Setup Flight's provisional deploy file names no tables: report mode reports on the
    publication's members, minus the heartbeat, and still creates nothing."""
    con = admin(private_pg_database)
    try:
        dba_script(con)
        before = server_objects(con)
        out = preflight.report(config(private_pg_database, []))
        assert server_objects(con) == before
    finally:
        con.close()
    assert sorted(t["table"] for t in out["full"]["tables"]) == ["public.lines", "public.orders"]
    assert out["ready"] is True, out


@pytest.mark.postgres
def test_missing_objects_are_reported_never_created(private_pg_database):
    """Before the DBA script's second part: no heartbeat, no publication. A superuser could create
    them, so the rehearsal passes, but report mode still creates nothing."""
    con = admin(private_pg_database)
    try:
        run(con, "CREATE TABLE public.orders(id int PRIMARY KEY)")
        before = server_objects(con)
        out = preflight.report(config(private_pg_database, ["public.orders"]))
        assert server_objects(con) == before
        assert before[2] is False and not [p for p in before[1] if p[0] == "md_cdc_rpt_pub"]
    finally:
        con.close()
    assert out["status"] == "report"


@pytest.mark.postgres
def test_the_public_items_hold_no_name_or_address(private_pg_database):
    con = admin(private_pg_database)
    try:
        dba_script(con)
    finally:
        con.close()
    out = preflight.report(config(private_pg_database, ["public.orders", "public.lines"]))
    public = json.dumps(out["check"])
    options = parse_dsn(private_pg_database)
    for value in (options["dbname"], options.get("host"), options.get("user"), "orders"):
        if value:
            assert value not in public
    assert out["full"]["client_addr"] not in public
    for item in out["check"]:
        assert set(item) == {"id", "ok", "value"}
        assert item["value"] is None or isinstance(item["value"], str)


@pytest.mark.parametrize("writer, slot", [("self", True), ("external", False)])
def test_the_rehearsal_skips_the_slot_only_on_a_read_replica(monkeypatch, writer, slot):
    """On a read replica the slot's creation can wait for the primary: report mode rehearses
    everything else (its `heartbeat` item stands in for the wait's precondition)."""

    class Rehearsed(Exception):
        pass

    def check(cfg, **options):
        assert options["rehearse"] and options["create_objects"]
        assert options["rehearse_slot"] is slot
        raise Rehearsed

    monkeypatch.setattr(preflight, "check", check)
    with pytest.raises(Rehearsed):
        preflight.report(config("host=h", ["public.t"], heartbeat_writer=writer))


def test_the_adapter_routes_report_mode(monkeypatch):
    seen = []
    monkeypatch.setattr(preflight, "report", lambda c, **o: seen.append(o) or {"status": "report"})
    monkeypatch.setattr(preflight, "check", lambda *a, **o: pytest.fail("check called"))
    assert PostgresAdapter().preflight("cfg", report=True) == {"status": "report"}
    assert seen == [{}]


@pytest.mark.parametrize("value", [None, "", "0", "1", "report"])
def test_create_objects_accepts_blank_0_1_or_report(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("CDC_CREATE_OBJECTS", raising=False)
    else:
        monkeypatch.setenv("CDC_CREATE_OBJECTS", value)
    assert cli.create_objects_mode() == (None if value in (None, "", "0") else value)


def preflight_env(monkeypatch, create_objects):
    for key, value in dict(
        CDC_SOURCE_ID="s",
        CDC_PG_DSN="host=h",
        CDC_TABLES='["public.t"]',
        CDC_CREATE_OBJECTS=create_objects,
        MOTHERDUCK_TOKEN="test-not-a-token",
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["cdc-flight", "preflight"])


def no_connection(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("connected")

    monkeypatch.setattr(cli.duckdb, "connect", refuse)
    monkeypatch.setattr(PostgresAdapter, "preflight", refuse)


@pytest.mark.parametrize("value", ["yes", "Report", "report ", "2", "true", "00"])
def test_any_other_create_objects_value_is_refused_before_any_connection(monkeypatch, value):
    """A typo never falls through to creating objects, or to a normal preflight run."""
    preflight_env(monkeypatch, value)
    no_connection(monkeypatch)
    with pytest.raises(SystemExit, match='blank, "0", "1" or "report"'):
        cli.main()


def test_report_mode_prints_one_line_and_never_connects_to_motherduck(monkeypatch):
    preflight_env(monkeypatch, "report")

    def refuse(*a, **k):
        raise AssertionError("connected to MotherDuck")

    monkeypatch.setattr(cli.duckdb, "connect", refuse)
    report = dict(status="report", ready=True, check=[], full={})
    monkeypatch.setattr(PostgresAdapter, "preflight", lambda self, c, **o: o and report)
    out = io.StringIO()
    with redirect_stdout(out):
        cli.main()
    assert [json.loads(line) for line in out.getvalue().splitlines()] == [report]


@pytest.mark.parametrize(
    "error, expected",
    [
        (
            PreflightError("report mode is for a primary"),
            {"message": "report mode is for a primary"},
        ),
        (psycopg2.OperationalError('connection to server at "db.example" failed'), {}),
    ],
)
def test_a_refused_report_names_no_host(monkeypatch, error, expected):
    preflight_env(monkeypatch, "report")
    monkeypatch.setattr(cli.duckdb, "connect", lambda *a, **k: pytest.fail("connected"))

    def fail(self, c, **o):
        raise error

    monkeypatch.setattr(PostgresAdapter, "preflight", fail)
    out = io.StringIO()
    with redirect_stdout(out):
        cli.main()
    line = json.loads(out.getvalue())
    assert line["status"] == "refused" and line["ready"] is False
    assert "db.example" not in out.getvalue()
    for key, value in expected.items():
        assert line[key] == value
