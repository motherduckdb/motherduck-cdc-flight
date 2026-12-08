"""Every TypeMapping lookup takes the store's kind (D2 step 4h).

A test-only kind, "marked", whose TypeMapping answers differently from PostgreSQL's in every
member, is registered only through a fixture: the registry the rest of the suite (and
test_type_mapping_fold's REGISTERED) sees never holds it. Each site is driven with a store, or
a reader, of that kind, and its output must carry the marked mapping's answers, not
PostgreSQL's; the mapping records each member it was asked for.
"""

import contextlib
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from test_ingest_log2 import log2  # noqa: F401 (fixture)

from cdc_flight.core import kinds
from cdc_flight.core.adapter import TEXT_TYPES
from cdc_flight.core.apply import mirror, mirror2, sql_fold, type_identity
from cdc_flight.core.apply.apply import Apply
from cdc_flight.core.apply.mirror import Column
from cdc_flight.core.apply.sql_path import SqlImages
from cdc_flight.core.errors import SourceMismatch
from cdc_flight.sources.postgres.types import PostgresTypes

KIND = "marked"
MARKED_TYPE = "MARKED_TYPE"


class Marked(PostgresTypes):
    """PostgreSQL's mapping with every answer marked, and each member it was asked for."""

    negative_zero = "−marked"

    def __init__(self):
        self.asked = set()

    def duck_type(self, type_id, typmod, revision, key=False):
        self.asked.add("duck_type")
        return MARKED_TYPE

    def source_type_text(self, type_id, typmod):
        self.asked.add("source_type_text")
        return "marked_type"

    def cast_sql(self, expression, dtype, revision=None):
        self.asked.add("cast_sql")
        return f"MARKED_CAST({expression})"

    def kept(self, old, new):
        self.asked.add("kept")
        return True

    def float_keys(self, columns, keys):
        self.asked.add("float_keys")
        return frozenset(keys)

    def canonical_key(self, name, value, float_names):
        self.asked.add("canonical_key")
        return f"marked:{value}"


@pytest.fixture
def marked(monkeypatch):
    """The marked kind's mapping, registered for this test only."""
    found = Marked()
    monkeypatch.setitem(kinds._MAPPINGS, KIND, found)
    return found


COLUMNS = [[1, "id", 25, -1], [0, "v", 25, -1]]
DESCRIPTOR = {"identity": "f", "columns": COLUMNS}


def test_the_marked_kind_is_never_in_the_shared_registry():
    assert KIND not in kinds.KINDS and KIND not in kinds._MAPPINGS


def test_mirrors_descriptor_columns_kept_dtype_and_reconcile(marked):
    columns = mirror.descriptor_columns(DESCRIPTOR, TEXT_TYPES, ("id",), kind=KIND)
    assert {c.dtype for c in columns} == {MARKED_TYPE}
    # The stored type is kept when it's the kind's own revision-1 type: here, the marked one.
    stored = Column("v", MARKED_TYPE, 25, -1)
    incoming = Column("v", "BIGINT", 20, -1)
    assert mirror.kept_dtype(stored, incoming, kind=KIND).dtype == MARKED_TYPE
    reconciled = mirror.reconcile(None, json.dumps(DESCRIPTOR), ["id"], kind=KIND)
    assert {c.dtype for c in reconciled} == {MARKED_TYPE}
    assert {"duck_type"} <= marked.asked


def test_mirrors_fold_groups_keys_by_the_kinds_canonical_key(marked):
    events = [
        dict(
            commit_lsn=1,
            commit_ts_us=0,
            op="insert",
            full_old=False,
            payload={"old": None, "new": {"id": {"kind": "value", "value": "1"}}},
        )
    ]
    images = mirror.fold({}, events, ["id"], ["id"], float_keys={"id"}, kind=KIND)
    assert list(images) == [("marked:1",)]
    assert "canonical_key" in marked.asked


def test_mirror2s_fold_passes_the_kind_on(marked, monkeypatch):
    seen = {}
    monkeypatch.setattr(mirror, "fold", lambda *a, **k: seen.update(k) or {})
    mirror2.fold({}, [], ["id"], ["id"], {}, float_keys=frozenset(), kind=KIND)
    assert seen["kind"] == KIND


def test_sql_folds_float_keys_case_and_casts(marked):
    assert sql_fold.float_keys((), ("k",), kind=KIND) == frozenset({"k"})
    layout = sql_fold.Layout(
        columns=(Column("k", "DOUBLE", 701, -1),), keys=("k",), names=("k",), full_old=False
    )
    folded = sql_fold.fold_sql(layout, 7, kind=KIND)
    assert "'−marked'" in folded and "'-0'" not in folded
    source = sql_fold.source_sql(layout, 7, "SELECT 1", kind=KIND)
    assert "MARKED_CAST(c0)" in source
    batch = SimpleNamespace(layout=layout, frames="SELECT 1", events=1)
    assert "MARKED_CAST(c0)" in SqlImages(batch, 7, kind=KIND).source()
    assert {"float_keys", "cast_sql"} <= marked.asked


def test_apply_folds_a_batch_with_its_readers_kind(marked):
    events = [
        dict(
            commit_lsn=1,
            commit_ts_us=0,
            op="insert",
            schema_version="v",
            payload={"old": None, "new": {"id": {"kind": "value", "value": "1"}}},
        )
    ]
    owner = SimpleNamespace(reader=SimpleNamespace(kind=KIND))
    current = {"columns": None, "keys": ["id"], "epoch": 1}
    _, columns, images, blocked = Apply.fold_batch(
        owner, 9, current, events, descriptors={"v": json.dumps(DESCRIPTOR)}
    )
    assert blocked is None and {c.dtype for c in columns} == {MARKED_TYPE}
    assert list(images) == [("marked:1",)]


def test_the_type_report_compares_with_the_stores_kind(marked):
    stored = type_identity.MirrorTypes([Column("u", MARKED_TYPE, 25, -1)], types=2, keys=())
    found = type_identity._compare(stored, {"u": (2950, -1)}, kind=KIND)
    assert found and found[0][3] == "widened"  # the marked mapping keeps every change
    assert {"duck_type", "kept"} <= marked.asked


def test_a_store_kind_another_adapter_doesnt_serve_refuses():
    kinds.same("postgres", "postgres")
    with pytest.raises(SourceMismatch, match="adapter is 'postgres', but the store's kind is"):
        kinds.same("postgres", KIND)


def test_a_reader_keeps_the_kind_it_read_and_refuses_a_change():
    holder = SimpleNamespace()
    assert kinds.carry(holder, "postgres", "_kind") == "postgres"
    kinds.carry(holder, "postgres", "_kind")  # the same again: fine
    with pytest.raises(SourceMismatch, match="kind changed"):
        kinds.carry(holder, KIND, "_kind")


# The backfill, append, merge and table-action sites (each through its entry): each with a reader,
# a store or an owner of the marked kind; stubs where a store or a source is costly. ---------


class Recorder:
    """A connection that records each statement; reads return nothing and a zero count."""

    def __init__(self):
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append(sql)
        return SimpleNamespace(fetchall=lambda: [], fetchone=lambda: (0,))


def marked_reader(**more):
    return SimpleNamespace(kind=KIND, **more)


@contextlib.contextmanager
def held(*_):
    yield SimpleNamespace(progress_scan=lambda *a, **k: None, guard=lambda: None)


def bare_backfill(**more):
    from cdc_flight.core.backfill.backfill import Backfill

    backfill = Backfill.__new__(Backfill)
    backfill.adapter = SimpleNamespace(
        kind="postgres",
        relation_name=lambda pg, rid: [("public", "t")],
        columns=lambda pg, rid: [("id", 20, -1, "int8")],
        key=lambda pg, rid: ["id"],
        table_refusal=lambda pg, config, rid, *a: None,
    )
    backfill._pg = object()
    backfill.reader = marked_reader()
    for name, value in more.items():
        setattr(backfill, name, value)
    return backfill


def test_backfills_catalog_and_verify_use_the_readers_kind(marked):
    backfill = bare_backfill()
    columns, _ = backfill.catalog(7, "public.t")
    assert {c.dtype for c in columns} == {MARKED_TYPE}
    gen = dict(relation_id=7, columns=columns, key_columns=["id"], type_mapping=None)
    backfill.verify_source("public.t", gen)  # the marked mapping keeps the column
    assert {"duck_type", "kept"} <= marked.asked


def test_backfills_chunk_casts_use_the_readers_kind(marked):
    con = Recorder()
    backfill = bare_backfill(
        con=con,
        config=SimpleNamespace(chunk_rows=10),
        verify_source=lambda table, gen: {},
        chunk_reader=lambda *a: None,
        read_chunk=lambda reader, after, limit: SimpleNamespace(
            rows=[("1",)], capped=False, replay=None
        ),
        external=lambda gen: False,
        staging_current=lambda gen, schema: {"target": "staging"},
        held=held,
    )
    gen = dict(
        generation_id="g",
        columns=[Column("id", "BIGINT", 20, -1)],
        key_columns=["id"],
        chunk_key=None,
        pin_lsn=1,
        chunks=0,
        rows=0,
        replay_bound=None,
    )
    try:
        backfill.scan_chunk("public.t", gen, "token")
    except Exception:
        pass  # past the INSERT, the stubs stop it; the statement is what's checked
    assert any("MARKED_CAST(c0)" in sql for sql in con.sql)


def test_append_backfills_copy_and_verify_use_the_readers_kind(marked):
    from cdc_flight.core.backfill import append_backfill

    con = Recorder()
    gen = dict(generation_id="g", columns=[Column("id", "BIGINT", 20, -1)], rows=0, chunks=0)
    backfill = bare_backfill(
        con=con,
        config=SimpleNamespace(chunk_timeout_seconds=30, chunk_rows=10, max_chunk_bytes=1 << 20),
        staging_current=lambda gen, schema: {"target": "staging"},
        held=held,
        generation=lambda generation_id: gen,
    )
    batches = iter([[("1",)], []])
    cursor = SimpleNamespace(fetchmany=lambda n: next(batches))
    snap = SimpleNamespace(
        rows=lambda columns, schema, name: contextlib.nullcontext(cursor),
        batch_timeout=lambda seconds: None,
    )
    append_backfill._copy_rows(backfill, snap, "public.t", gen, "token", None, None)
    assert any("MARKED_CAST(c0)" in sql for sql in con.sql)
    verified = dict(relation_id=7, columns=[Column("id", MARKED_TYPE, 20, -1)], type_mapping=None)
    append_backfill.verify_source(backfill, "public.t", verified)
    assert {"cast_sql", "kept"} <= marked.asked


def test_applys_merge_casts_use_the_readers_kind(marked):
    con = Recorder()
    owner = SimpleNamespace(reader=marked_reader(), con=con)
    columns = [Column("id", "BIGINT", 20, -1)]
    Apply._merge(owner, "t", ["id"], columns, "p.parquet", precheck=True, defer=set())
    joined = " ".join(con.sql)
    assert "MARKED_CAST(c0)" in joined and "MARKED_CAST(r.c0)" in joined  # source, precheck


def test_append_applys_insert_casts_use_the_readers_kind(marked):
    from cdc_flight.core.apply.append_apply import write_append

    con = Recorder()
    apply = SimpleNamespace(
        reader=marked_reader(),
        con=con,
        transaction=contextlib.nullcontext,
        _create=lambda current, columns: None,
        execute=con.execute,
    )
    batch = SimpleNamespace(
        rows=[({"id": "1"}, 1, 1, 0)], truncate_lsn=None, deletes_ignored=0, relation_id=7
    )
    write_append(
        apply,
        {"target": "t", "columns": None},
        [Column("id", "BIGINT", 20, -1)],
        batch,
        guard=lambda: None,
        commit_state=lambda: None,
        fault=None,
        dry_run=False,
    )
    assert any("MARKED_CAST(c0)" in sql for sql in con.sql)


def test_the_confirm_type_trial_uses_the_readers_kind(marked):
    from cdc_flight.core.backfill import table_actions

    descriptor = SimpleNamespace(json=json.dumps(DESCRIPTOR))
    reader = marked_reader(
        units=lambda epoch, start, end: ["page"],
        events=lambda page, relation_id, high: [
            dict(commit_lsn=7, schema_version="v", key_layout_hash="k", op="update")
        ],
        descriptors=lambda page, high: {(9, "v", "k"): descriptor},
    )
    state = dict(types=2, keys=("id",), columns=[Column("v", MARKED_TYPE, 1043, -1)])
    apply = SimpleNamespace(reader=reader, state=lambda relation_id: state)
    observed = dict(unit_start_lsn=1, unit_end_lsn=9, blocked=7, epoch=1)
    table_actions.type_change(apply, 9, observed)
    assert "duck_type" in marked.asked  # the descriptor under the marked mapping


def test_apply_runs_and_backfills_sql_path_pass_the_readers_kind(marked, monkeypatch):
    from cdc_flight.core.apply import apply_run
    from cdc_flight.core.apply.apply_run import ApplyRun
    from cdc_flight.core.apply.sql_path import PageFacts, SqlBatch
    from cdc_flight.core.backfill import backfill as backfill_module

    seen = []

    def decide(*args, **kwargs):
        seen.append(kwargs["kind"])
        return None, [Column("id", "BIGINT", 20, -1)], None

    monkeypatch.setattr(apply_run, "decide", decide)
    monkeypatch.setattr(backfill_module, "decide", decide)
    unit = SimpleNamespace(start=1, end=2, digest="d", days=["20261208"])
    facts = PageFacts(1, 1, [], None, None, None, 0)
    plan = SimpleNamespace(
        layouts_ambiguous=set(), rows={7: facts}, descriptors={}, frames="F", batched=True
    )
    run = SimpleNamespace(
        reader=marked_reader(), fold_stats={}, _page_plan=lambda rid, page, high: plan
    )
    current = {"columns": None, "keys": ["id"]}
    batch = ApplyRun._plan(run, 7, current, [unit], 2, set())
    assert isinstance(batch, SqlBatch)
    run._unit_ends = set()
    _, _, images, _, _ = ApplyRun._fold_read_batch(run, 7, current, batch)
    assert images.kind == KIND

    monkeypatch.setattr(backfill_module, "versions_of", lambda descriptors, rid: {})
    backfill = bare_backfill(
        fold_stats={},
        _page=lambda epoch, low, high: [unit],
        execute=lambda sql: SimpleNamespace(
            fetchone=lambda: (0, 0, 0, 0, 1, 1, [], None, None, None, 0)  # checks, PageFacts
        ),
    )
    backfill.reader = marked_reader(
        descriptors=lambda page, high: {},
        _bounds=lambda page, high: (1, 1, 2),
        check_frames=lambda *a: None,
    )
    gen = dict(relation_id=7, epoch=1)
    planned, _ = backfill._catch_up_plan(gen, current, 1, 2)
    assert isinstance(planned, SqlBatch) and seen == [KIND, KIND]
    written = []
    backfill.lease = lambda generation_id, token: SimpleNamespace(guard=None)
    backfill._write = lambda current, columns, images, **k: written.append(images)
    try:
        backfill._catch_up_sql(dict(gen, generation_id="g"), "t", current, planned, None)
    except Exception:
        pass  # past the write, the stubs stop it; the images are what's checked
    assert written and written[0].kind == KIND


# The entry checks and the carriers ------------------------------------------------------------


def test_ingest_refuses_a_store_of_another_kind_before_any_source_read():
    from cdc_flight.core.log.ingest import run_once
    from cdc_flight.sources.postgres.adapter import PostgresAdapter

    class Untouched(PostgresAdapter):
        def __getattribute__(self, name):
            if name not in ("kind", "__class__", "__dict__"):
                raise AssertionError(f"the adapter was used ({name}) before the kind check")
            return super().__getattribute__(name)

    log = SimpleNamespace(format_version=2, kind=KIND)
    with pytest.raises(SourceMismatch, match="adapter is 'postgres', but the store's kind is"):
        run_once(SimpleNamespace(), log, adapter=Untouched())


def test_backfill_refuses_a_store_of_another_kind_before_any_source_read():
    def registered(*a, **k):
        raise AssertionError("the run read its registration before the kind check")

    backfill = bare_backfill(registered=registered, config=SimpleNamespace(chunk_rows=1))
    with pytest.raises(SourceMismatch, match="adapter is 'postgres', but the store's kind is"):
        backfill.run_table("public.t")


def test_the_carriers_read_the_kind_the_store_records(log2, monkeypatch):  # noqa: F811
    from cdc_flight.core.log.ingest_log2 import IngestLog2
    from cdc_flight.core.log.unit_store import UnitReader

    assert IngestLog2(log2.con, log2.config).kind == "postgres"  # NULL is postgres
    assert UnitReader(log2.con, log2.config).kind == "postgres"
    monkeypatch.setitem(kinds.KINDS, KIND, replace(kinds.KINDS["postgres"], name=KIND))
    log2.execute("ALTER TABLE {s}protocol_v2 ADD COLUMN IF NOT EXISTS source_kind VARCHAR")
    log2.execute("UPDATE {s}protocol_v2 SET source_kind=? WHERE id=1", [KIND])
    fresh = IngestLog2(log2.con, log2.config)
    assert fresh.kind == UnitReader(log2.con, log2.config).kind == fresh.reader().kind == KIND
