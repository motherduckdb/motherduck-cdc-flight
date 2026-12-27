"""R1 of the 0.4.0 refactor: the adapter interface (cdc_flight.core.adapter) and the PostgreSQL
adapter wrapping today's functions (dev-docs/sources.md). Nothing calls the adapter yet; these
tests hold it to the existing behaviour, so routing a caller through it later changes nothing."""

import os
from decimal import Decimal

import psycopg2
import pytest

from cdc_flight.core import adapter as core
from cdc_flight.core.apply import mirror
from cdc_flight.core.log import format3
from cdc_flight.sources.postgres import replication
from cdc_flight.sources.postgres import types as pg_types
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.positions import current_sql, role_of


def test_the_postgres_adapter_satisfies_the_protocols():
    pg = PostgresAdapter()
    assert isinstance(pg, core.SourceAdapter)
    assert isinstance(pg.types, core.TypeMapping)
    assert pg.kind == "postgres"
    assert pg.log_format == core.LogFormat(
        "postgres", format3.READABLE, format3.Binding, format3.READER
    )


def test_the_errors_are_todays_classes():
    from cdc_flight.core.log.ingest_common import SourceMismatch
    from cdc_flight.core.log.retention_common import HistoryDropped
    from cdc_flight.sources.postgres.connect import PreflightError

    assert core.ERRORS == (SourceMismatch, HistoryDropped, PreflightError, mirror.Blocked)


def _oids():
    known = set(pg_types._PG_NAMES) | set(pg_types._PG_ARRAYS) | set(pg_types._NATIVE_ARRAYS)
    return sorted(
        known | {16, 17, 20, 21, 23, 25, 26, 114, 700, 701, 1043, 1082, 1700, 3802, 99999}
    )


TYPMODS = (-1, 4 + 10, ((12 << 16) | 2) + 4, ((40 << 16) | 3) + 4, 3, 6)


def test_the_type_mapping_is_mirrors_exactly():
    types = PostgresAdapter().types
    assert types.revisions == mirror.TYPE_MAPPINGS
    for oid in _oids():
        for typmod in TYPMODS:
            assert types.source_type_text(oid, typmod) == pg_types.source_type_text(oid, typmod)
            for revision in mirror.TYPE_MAPPINGS:
                for key in (False, True):
                    want = pg_types.duck_type(oid, typmod, types=revision, key=key)
                    assert types.duck_type(oid, typmod, revision, key) == want, (oid, typmod)


def test_the_casts_and_keys_are_mirrors_exactly():
    types = PostgresAdapter().types
    dtypes = {pg_types.duck_type(o, t, types=r) for o in _oids() for t in TYPMODS for r in (1, 2)}
    for dtype in sorted(dtypes):
        for revision in mirror.TYPE_MAPPINGS:
            assert types.cast_sql("c0", dtype, revision) == pg_types.cast_sql("c0", dtype)
    pairs = [(23, -1, 20, -1), (20, -1, 23, -1), (1043, 14, 1043, 24), (1043, 14, 25, -1),
             (1042, 14, 1042, 24), (1700, -1, 1700, -1)]  # fmt: skip
    for old_oid, old_mod, new_oid, new_mod in pairs:
        old = mirror.Column("c", "VARCHAR", old_oid, old_mod)
        new = mirror.Column("c", "VARCHAR", new_oid, new_mod)
        assert types.kept(old, new) == pg_types.type_kept(old, new)
    columns = [mirror.Column("k", "DOUBLE", 701, -1), mirror.Column("v", "VARCHAR", 25, -1)]
    assert types.float_keys(columns, ("k",)) == pg_types.float_keys(columns, ("k",))
    floats = pg_types.float_keys(columns, ("k",))
    for value in ("-0", "0", "1.5", "NaN"):
        assert types.canonical_key("k", value, floats) == mirror.canonical_key(
            "k", value, floats, kind="postgres"
        )


def test_a_position_orders_by_lsn_and_prints_as_x_y():
    a, b = core.Position(5, "gtid-a"), core.Position(6)
    assert a < b and core.Position(5, "x") == core.Position(5, "y")
    for lsn in (0, 1, 0xFFFFFFFF, 1 << 32, (7 << 32) | 0x2B, (1 << 64) - 1):
        assert core.Position(lsn).text() == replication.lsn_text(lsn)
    for bad in (-1, 1 << 64, 1.0, "1"):
        with pytest.raises(ValueError):
            core.Position(bad)


def test_current_position_sends_todays_sql():
    sent = []

    class Cursor:
        description = True

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, statement, params=None):
            sent.append(statement)

        def fetchall(self):
            return [(Decimal(1234),)]  # psycopg2 returns a pg_lsn difference as numeric

    class Session:
        def cursor(self):
            return Cursor()

    class Config:
        heartbeat_writer = "self"

    for writer in ("self", "external"):
        Config.heartbeat_writer = writer
        assert PostgresAdapter().current_position(Session(), Config) == core.Position(1234)
        assert sent[-1] == current_sql(role_of(writer))


def test_every_protocol_method_is_wired():
    """R8 wired the last three (ensure_capture, drop_capture, describe), which the conformance
    suite drives (tests/test_conformance.py): no method raises NotImplementedError any more."""
    import ast
    import inspect

    from cdc_flight.sources.postgres import adapter as module

    raises = [
        node.lineno
        for node in ast.walk(ast.parse(inspect.getsource(module)))
        if isinstance(node, ast.Raise)
        and isinstance(node.exc, ast.Call)
        and getattr(node.exc.func, "id", None) == "NotImplementedError"
    ]
    assert raises == []


def test_retention_is_the_slot_check_with_the_runs_role(monkeypatch):
    """R4b: ingest's slot check through the adapter, on the capture it names, at the durable
    checkpoint, with the role the heartbeat writer implies (a standby reads the conflict
    columns)."""
    from cdc_flight.sources.postgres import retention
    from cdc_flight.sources.postgres.positions import PRIMARY, STANDBY

    seen = []

    def health(con, slot, checkpoint, role=PRIMARY):
        seen.append((con, slot, checkpoint, role))
        return {"confirmed": checkpoint}

    class Config:
        heartbeat_writer = "self"

    monkeypatch.setattr(retention, "slot_health", health)
    pg = PostgresAdapter()
    assert pg.retention("s", Config, "slot_2", core.Position(9)) == {"confirmed": 9}
    Config.heartbeat_writer = "external"
    pg.retention("s", Config, "slot_2", core.Position(9))
    assert seen == [("s", "slot_2", 9, PRIMARY), ("s", "slot_2", 9, STANDBY)]


def test_catalog_facts_is_preflights_read(monkeypatch):
    """R5a: ingest's catalog reads through the adapter, the full read and the keys-only
    start read alike, with the same ids."""
    from cdc_flight.sources.postgres import preflight

    seen = []

    def facts(con, oids, *, keys_only=False):
        seen.append((con, list(oids), keys_only))
        return {7: {"key": ["id"]}}

    monkeypatch.setattr(preflight, "catalog_facts", facts)
    pg = PostgresAdapter()
    assert pg.catalog_facts("s", [7, 9]) == {7: {"key": ["id"]}}
    pg.catalog_facts("s", [7], keys_only=True)
    assert seen == [("s", [7, 9], False), ("s", [7], True)]


def test_the_marker_is_todays_upsert(monkeypatch):
    """R5b: backfill's marker through the marker capability: the statement and parameters
    Backfill.write_marker sent before (row key, generation id), in the heartbeat table; the
    composite delegates to it."""
    from psycopg2 import sql

    from cdc_flight.sources.postgres import marker

    sent = []
    monkeypatch.setattr(marker, "query", lambda con, statement, params=None: sent.append(
        (con, statement, params)))  # fmt: skip

    class Config:
        heartbeat = "ops.heartbeat"

    marker.write_marker("s", "ops.heartbeat", "backfill:7", "g-1")
    PostgresAdapter().write_marker("s", Config, "backfill:8", "g-2")
    want = sql.SQL(
        "INSERT INTO {} (id,marker) VALUES (%s,%s) "
        "ON CONFLICT(id) DO UPDATE SET marker=excluded.marker"
    ).format(sql.Identifier("ops", "heartbeat"))
    assert sent == [("s", want, ["backfill:7", "g-1"]), ("s", want, ["backfill:8", "g-2"])]


def test_backfill_writes_its_marker_through_the_capability(monkeypatch):
    from cdc_flight.core.backfill import backfill
    from cdc_flight.sources.postgres import marker

    seen = []
    monkeypatch.setattr(marker, "write_marker", lambda *a: seen.append(a))

    class Fake:
        pg = "pg"
        adapter = PostgresAdapter()

        class config:
            heartbeat = "ops.heartbeat"

    backfill.Backfill.write_marker(Fake, {"relation_id": 7, "generation_id": "g-1"})
    assert seen == [("pg", "ops.heartbeat", "backfill:7", "g-1")]


class FakeReplication:
    """ReplicationStream's surface as ingest drives it, recording each call."""

    def __init__(self, wires):
        self.calls, self.wires = [], list(wires)

        class Conn:
            ssl_in_use = False

        self.conn = Conn()

    def show(self, name):
        self.calls.append(("show", name))
        return {"DateStyle": "ISO, MDY", "IntervalStyle": "postgres", "TimeZone": "UTC",
                "extra_float_digits": "3", "bytea_output": "hex"}.get(name, "")  # fmt: skip

    def start(self, slot, lsn, publication):
        self.calls.append(("start", slot, lsn, publication))

    def read(self, timeout):
        self.calls.append(("read", timeout))
        if not self.wires:
            return None
        return replication.XLogData(0, 0, self.wires.pop(0))

    def acknowledge(self, lsn):
        self.calls.append(("acknowledge", lsn))

    def close(self):
        self.calls.append(("close",))


def test_the_stream_makes_todays_replication_calls_and_yields_the_wire(monkeypatch):
    """R4a: ingest's loop through the adapter's stream. The calls reach ReplicationStream as
    before, and each item is the decoded pgoutput message with its wire, which is what the
    spool digests (the payload contract in dev-docs/sources.md)."""
    import pgstream

    from cdc_flight.sources.postgres import ca as pg_ca
    from cdc_flight.sources.postgres.pgoutput import decode
    from cdc_flight.sources.postgres.stream import PostgresStream

    monkeypatch.setattr(pg_ca, "note_in_use", lambda used: None)
    wire = pgstream.begin(100, 100, 7)
    fake = FakeReplication([wire])
    stream = PostgresStream(fake, 1 << 20)
    assert isinstance(stream, core.ChangeStream)
    verified = []
    stream.check(lambda show, regular: verified.append(regular), "r")
    assert verified == ["r"]

    class Config:
        publication = "pub"

    stream.start(Config, "slot", core.Position(42))
    item = stream.read(1.0)
    assert item == core.StreamItem(decode(wire), wire)
    assert stream.read(1.0) is None
    stream.acknowledge(core.Position(43))
    stream.close()
    assert [c for c in fake.calls if c[0] != "show"] == [
        ("start", "slot", 42, "pub"), ("read", 1.0), ("read", 1.0), ("acknowledge", 43), ("close",),
    ]  # fmt: skip


def test_the_stream_keeps_the_size_limit():
    import pgstream

    from cdc_flight.sources.postgres.stream import PostgresStream

    wire = pgstream.insert(101, ("1", "x" * 64))
    with pytest.raises(ValueError, match="max_event_bytes"):
        PostgresStream(FakeReplication([wire]), 8).read(1.0)


@pytest.mark.postgres
def test_on_a_real_source_identity_and_position_match_todays_reads():
    """Against PostgreSQL: identity is the triple the core's identity check compares (system
    id, database OID, timeline), and the current position is an int Position."""
    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.sources.postgres.connect import connect, query
    from cdc_flight.sources.postgres.epoch import identify

    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    config = IngestConfig("adapter", "s", "p", ("public.t",), heartbeat="public.hb", database="d",
                          dsn=dsn, allow_local=True)  # fmt: skip
    pg = PostgresAdapter()
    system_id, database_id, timeline = pg.identity(config)
    assert (system_id, timeline) == identify(config)
    con = connect(config)
    try:
        want = query(con, "SELECT oid FROM pg_database WHERE datname=current_database()")[0][0]
        assert database_id == int(want)
        position = pg.current_position(con, config)
        assert type(position.lsn) is int and position.lsn > 0
    finally:
        con.close()


def test_the_chunk_reader_is_wired_to_the_keyed_reader():
    """B1 of the backfill seam: chunk_reader is sources/postgres/chunks.py's reader."""
    from cdc_flight.sources.postgres.chunks import KeyedChunks

    relation = (1, "s", "t")
    reader = PostgresAdapter().chunk_reader(
        "session", relation, [], ["id"], {"id": "integer"}, timeout_seconds=30, max_bytes=1024
    )
    assert isinstance(reader, KeyedChunks) and isinstance(reader, core.ChunkReader)
    assert (reader.session, reader.relation, reader.keys) == ("session", relation, ["id"])
    assert (reader.timeout_seconds, reader.max_bytes, reader.standby) == (30, 1024, False)


# D2 step 4: backfill's reads and the append snapshot delegate to today's functions -------------

DELEGATES = [
    ("relation_name", ("s", 7), {}, "reads", "relation", ("s", 7), {}),
    ("columns", ("s", 7), {}, "reads", "columns", ("s", 7), {}),
    ("key", ("s", 7), {}, "reads", "key", ("s", 7), {}),
    ("row_security_refusal", ("s", "t", 7), {"named": False}, "reads",
     "row_security_refusal", ("s", "t", 7), {"named": False}),
    ("primary_position", ("s",), {}, "reads", "primary_position", ("s",), {}),
    ("append_refusal", ("s", "c", 7), {}, "snapshot", "refusal", ("s", "c", 7), {}),
    ("table_refusal", ("s", "c", 7, ["x"], ("y",)), {}, "snapshot", "source_refusal",
     ("s", "c", 7, ["x"], ("y",)), {}),
    # D2 step 4c: ingest's and bootstrap's reads.
    ("source_binding", ("c",), {}, "stream", "source_binding", ("c",), {}),
    ("label_guard", ("s",), {}, "session", "label_guard", ("s",), {}),
    ("live_columns", ("s", 7), {}, "catalog", "live_columns", ("s", 7), {}),
    ("observed_captures", ("s", "b", "cur", 3), {"extra": ("x",), "role": "standby"}, "slots",
     "observed_slots", ("s", "b", "cur", 3), {"extra": ("x",), "role": "standby"}),
    # D2 step 4d: delete-source's reads and drops.
    ("capture_objects", ("s", "c"), {}, "capture_objects", "observe_objects", ("s", "c"), {}),
    # D2 step 4e: table membership's reads and the type identity report's source side.
    ("resolve", ("s", "ns", "t"), {}, "catalog", "resolve", ("s", "ns", "t"), {}),
    ("validate_table", ("s", "ns.t", (7,)), {"identity_default": "x"}, "catalog",
     "validate_table", ("s", "ns.t", (7,)), {"identity_default": "x"}),
    ("captured", ("s", "pub", 7), {}, "capture", "published", ("s", "pub", 7), {}),
    ("append_add_refusal", ("s", "pub", "ns.t", (7,)), {"where": " on the primary"}, "append_add",
     "append_add_refusal", ("s", "pub", "ns.t", (7,), " on the primary"), {}),
    ("source_types", ("s", [7]), {}, "catalog", "source_types", ("s", [7]), {}),
]  # fmt: skip


def test_capture_add_remedy_is_publish_statement_in_keyed_add_tables_words(monkeypatch):
    """D2 step 4f: the member wraps capture.publish_statement (looked up at call time)."""
    from cdc_flight.sources.postgres import capture

    seen = []
    monkeypatch.setattr(capture, "publish_statement", lambda *a: seen.append(a) or "STMT;")
    text = PostgresAdapter().capture_add_remedy("pub", "shop.t", where=" on the primary")
    assert text == "not in the publication; ask the DBA to run on the primary: STMT;"
    assert seen == [("pub", "shop", "t")]


def test_drop_capture_object_is_todays_drop(monkeypatch):
    """drop_object returns nothing; the member passes the call through unchanged."""
    from cdc_flight.sources.postgres import capture_objects

    seen = []
    monkeypatch.setattr(capture_objects, "drop_object", lambda *a, **k: seen.append((a, k)))
    PostgresAdapter().drop_capture_object("s", {"kind": "slot", "name": "x"})
    assert seen == [(("s", {"kind": "slot", "name": "x"}), {})]


def test_in_use_moved_to_faults_is_the_same_function():
    from cdc_flight.sources.postgres import capture_objects, faults

    assert capture_objects.in_use is faults.in_use
    assert PostgresAdapter().faults.in_use is faults.in_use


# D2 step 4c: the PostgreSQL-only namespaces (adapter.replica, adapter.pgoutput).
NAMESPACE_DELEGATES = [
    ("replica", "read", ("s", "c"), "slots", "standby_read"),
    ("replica", "diagnostics", ("row", 15), "slots", "standby_diagnostics"),
    ("replica", "adopted_warning", ("c",), "slots", "adopted_slot_warning"),
    ("pgoutput", "extensions", ("s",), "session", "extensions"),
]


@pytest.mark.parametrize("member, args, kwargs, module, function, want, want_kw", DELEGATES)
def test_each_backfill_member_is_todays_function(monkeypatch, member, args, kwargs, module,
                                                 function, want, want_kw):  # fmt: skip
    import importlib

    target = importlib.import_module(f"cdc_flight.sources.postgres.{module}")
    seen = []
    monkeypatch.setattr(target, function, lambda *a, **k: seen.append((a, k)) or "result")
    assert getattr(PostgresAdapter(), member)(*args, **kwargs) == "result"
    assert seen == [(want, want_kw)]


@pytest.mark.parametrize("namespace, step, args, module, function", NAMESPACE_DELEGATES)
def test_each_namespace_step_is_todays_function(monkeypatch, namespace, step, args, module,
                                                function):  # fmt: skip
    import importlib

    target = importlib.import_module(f"cdc_flight.sources.postgres.{module}")
    seen = []
    monkeypatch.setattr(target, function, lambda *a, **k: seen.append((a, k)) or "result")
    assert getattr(getattr(PostgresAdapter(), namespace), step)(*args) == "result"
    assert seen == [(args, {})]


def test_the_role_is_cores_and_positions_names_are_the_same_objects():
    """D2 step 4c: the role is core's; it reads only the configured heartbeat writer."""
    from cdc_flight.sources.postgres import positions

    assert positions.role_of is core.role_of
    assert (positions.PRIMARY, positions.STANDBY) == (core.PRIMARY, core.STANDBY)
    assert core.role_of("external") == "standby" and core.role_of("self") == "primary"


@pytest.mark.parametrize("purpose, function", [("read", "connect_checked"),
                                               ("chunks", "connect_snapshot")])  # fmt: skip
def test_connect_purposes_are_todays_checked_connections(monkeypatch, purpose, function):
    from cdc_flight.sources.postgres import reads

    monkeypatch.setattr(reads, function, lambda config: ("session", config))
    assert PostgresAdapter().connect("cfg", purpose=purpose) == ("session", "cfg")


def test_begin_snapshot_is_replication_then_export_primary(monkeypatch):
    from cdc_flight.sources.postgres import snapshot

    calls = []
    monkeypatch.setattr(snapshot, "replication", lambda config: calls.append("repl") or "repl")
    monkeypatch.setattr(
        snapshot,
        "export_primary",
        lambda repl, slot, wait: calls.append((repl, slot, wait)) or snapshot.Export(42, "snap"),
    )
    snap = PostgresAdapter().begin_snapshot("cfg", label="cdc_gen_1", wait=5)
    assert calls == ["repl", ("repl", "cdc_gen_1", 5)]
    assert snap.position == core.Position(42) and snap.repl == "repl" and snap.session is None


def test_faults_and_standby_are_the_postgres_modules():
    from cdc_flight.sources.postgres import faults
    from cdc_flight.sources.postgres.snapshot import Standby

    assert PostgresAdapter().faults is faults
    assert PostgresAdapter().standby is Standby


def test_a_failed_standby_export_leaves_its_connection_to_the_core(monkeypatch):
    """D2 step 4: the standby backfill's recovery-conflict check asks
    the export's connection whether a FATAL closed it, so a failing export must not close or drop
    it; the core's `finally` closes the handle."""
    from cdc_flight.sources.postgres import faults, snapshot

    class Repl:
        closed = 0

        def close(self):
            self.closed = 2

    repl = Repl()
    monkeypatch.setattr(snapshot, "replication", lambda config: repl)

    def export_standby(config, con, slot, wait):
        con.closed = 2  # a recovery-conflict FATAL arrives as a closed connection
        raise snapshot.psycopg2.OperationalError("terminating connection")

    monkeypatch.setattr(snapshot, "export_standby", export_standby)
    standby = PostgresAdapter().standby
    snap = standby.open("cfg")
    with pytest.raises(snapshot.psycopg2.OperationalError) as caught:
        standby.export(snap, label="cdc_gen_1", wait=5)
    assert standby.session_of(snap) is repl and snap.position is None
    assert faults.recovery_conflict(caught.value, standby.session_of(snap))
    snap.close()  # the core's finally


def test_connect_names_its_purposes(monkeypatch):
    from cdc_flight.sources.postgres import connect

    monkeypatch.setattr(connect, "connect", lambda config: ("plain", config))
    assert PostgresAdapter().connect("cfg", purpose="plain") == ("plain", "cfg")
    with pytest.raises(ValueError, match="unknown connect purpose 'ingest'"):
        PostgresAdapter().connect("cfg", purpose="ingest")


# SourceSnapshot.guarded classifies a row-security stop (D2 step 4a) -------------------------------


def _guarded_outcome(monkeypatch, raise_inside, *, filtered):
    """What escapes PostgresSnapshot.guarded and chunks.refused (core's old rls_failures
    wrapper) for the same error raised inside the copy."""
    from contextlib import contextmanager

    from cdc_flight.sources.postgres import chunks, row_security, snapshot

    @contextmanager
    def guarded_read(con, check, oid, schema, name):
        yield

    monkeypatch.setattr(row_security, "guarded_read", guarded_read)
    monkeypatch.setattr(row_security, "filtered", lambda exc, check, oid: filtered)
    relation = (7, "public", "t")
    outcomes = []
    snap = snapshot.PostgresSnapshot("cfg", None, snapshot.Export(1, "s"))
    for wrapper in (lambda: snap.guarded("check", relation), lambda: chunks.refused(relation, "c")):
        try:
            with wrapper():
                raise_inside()
        except Exception as exc:
            outcomes.append((type(exc), str(exc)))
    return outcomes


def test_guarded_refuses_a_row_security_stop_with_chunks_refuseds_text(monkeypatch):
    from cdc_flight.core.errors import ReadRefused
    from cdc_flight.sources.postgres import row_security

    def refused():
        raise row_security.Refused("has row-level security the role can't bypass")

    mine, today = _guarded_outcome(monkeypatch, refused, filtered=False)
    assert mine == today and mine[0] is ReadRefused

    def off():
        raise psycopg2.errors.InsufficientPrivilege("query would be affected by row-level security")

    mine, today = _guarded_outcome(monkeypatch, off, filtered=True)
    assert mine == today and mine[0] is ReadRefused


def test_guarded_lets_another_privilege_error_through_as_itself(monkeypatch):
    def denied():
        raise psycopg2.errors.InsufficientPrivilege("permission denied for table t")

    mine, today = _guarded_outcome(monkeypatch, denied, filtered=False)
    assert mine == today and mine[0] is psycopg2.errors.InsufficientPrivilege
