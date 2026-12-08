"""Every TypeMapping lookup takes the store's kind (D2 step 4h).

A test-only kind, "marked", whose TypeMapping answers differently from PostgreSQL's in every
member, is registered only through a fixture: the registry the rest of the suite (and
test_type_mapping_fold's REGISTERED) sees never holds it. Each site is driven with a store, or
a reader, of that kind, and its output must carry the marked mapping's answers, not
PostgreSQL's; the mapping records each member it was asked for.
"""

import json
from types import SimpleNamespace

import pytest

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
