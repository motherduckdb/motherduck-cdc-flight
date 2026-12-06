"""The neutral message types frozen for 0.5.0's MySQL format line (dev-docs/sources.md, "The
interface"): their fields and checks, descriptor_json against PostgreSQL's frozen descriptor bytes, and
the stream and adapter signatures (resume_token, open_stream's relations). No stream produces these
yet; PostgreSQL's formats 2 and 3 keep their pgoutput-shaped dict."""

import inspect
import json
from dataclasses import asdict, fields

import pytest
from conformance_memory import MemoryAdapter, MemoryStream

from cdc_flight.core import adapter as a
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.pgoutput import Relation as PgRelation
from cdc_flight.sources.postgres.stream import PostgresStream

PG_RELATIONS = [
    PgRelation(16384, "public", "orders", "f", ((1, "id", 23, -1), (0, "note", 25, -1))),
    PgRelation(1, "s", "t", "d", ()),
    PgRelation(
        4294967295, "схема", 'name "quoted"', "i", ((1, "k", 1043, 68), (1, "k2", 1700, 655366))
    ),
    PgRelation(42, "a", "b", "n", ((0, "ünï", 3802, -1),)),
]


def neutral(rel):
    return a.Relation(rel.oid, rel.namespace, rel.name, rel.identity, rel.columns)


@pytest.mark.parametrize("rel", PG_RELATIONS)
def test_descriptor_json_is_the_frozen_format_2_3_descriptor(rel):
    """The spool stores json.dumps(asdict(relation), sort_keys=True) for a pgoutput Relation, and
    its version is pgoutput's: descriptor_json and descriptor_version give the same bytes."""
    assert a.descriptor_json(neutral(rel)) == json.dumps(asdict(rel), sort_keys=True)
    assert a.descriptor_version(neutral(rel)) == rel.version


def test_the_descriptor_names_oid_not_relation_id():
    assert '"oid": 16384' in a.descriptor_json(neutral(PG_RELATIONS[0]))
    assert "relation_id" not in a.descriptor_json(neutral(PG_RELATIONS[0]))


def test_the_frozen_fields():
    names = {t: tuple(f.name for f in fields(t)) for t in (a.Begin, a.Relation, a.Change)}
    assert names == {
        a.Begin: ("commit", "commit_ts_us", "txid"),
        a.Relation: ("relation_id", "namespace", "name", "identity", "columns"),
        a.Change: ("op", "relation_id", "old", "new", "old_kind"),
    }
    assert tuple(f.name for f in fields(a.Commit)) == (
        "commit",
        "end",
        "commit_ts_us",
        "source_txn",
    )
    assert tuple(f.name for f in fields(a.Truncate)) == ("relation_ids", "options")
    assert tuple(f.name for f in fields(a.Keepalive)) == ("position",)
    assert tuple(f.name for f in fields(a.Rename)) == ("relation_id", "namespace", "name")
    assert tuple(f.name for f in fields(a.Cell)) == ("kind", "value")
    assert tuple(f.name for f in fields(a.StreamItem)) == ("message", "payload")


V, N, U = a.Cell("value", "1"), a.Cell("null"), a.Cell("unchanged")


def test_valid_messages():
    a.Begin(commit=1 << 63, commit_ts_us=-5, txid=(1 << 32) - 1)
    a.Change("insert", 1, None, (V, N), "none")
    a.Change("update", 1, (V, N), (V, U), "full")
    a.Change("update", 1, (V,), (V,), "key")
    a.Change("update", 1, None, (V,), "none")
    a.Change("delete", 1, (V, N), None, "full")
    a.Truncate((1, 2), 0)
    a.Commit(10, 11, 0)
    a.Commit(10, 11, 0, "3E11FA47-71CA-11E1-9E33-C80AA9429562:23")
    a.Keepalive(0)
    a.Rename(7, "db", "t2")
    a.StreamItem(a.Keepalive(1), None)


@pytest.mark.parametrize(
    "make",
    [
        lambda: a.Cell("text", "x"),
        lambda: a.Cell("value"),
        lambda: a.Cell("null", "x"),
        lambda: a.Cell("unchanged", ""),
        lambda: a.Begin(-1, 0, 0),
        lambda: a.Begin(1 << 64, 0, 0),
        lambda: a.Begin(1, 0.5, 0),
        lambda: a.Begin(1, 0, 1 << 32),
        lambda: a.Relation(1 << 32, "s", "t", "f", ()),
        lambda: a.Relation(1, "", "t", "f", ()),
        lambda: a.Relation(1, "s", "t", "x", ()),
        lambda: a.Relation(1, "s", "t", "f", [(1, "id", 23, -1)]),
        lambda: a.Relation(1, "s", "t", "f", ((1, "id", 23),)),
        lambda: a.Relation(1, "s", "t", "f", (("1", "id", 23, -1),)),
        lambda: a.Change("upsert", 1, None, (V,), "none"),
        lambda: a.Change("insert", 1, None, [V], "none"),
        lambda: a.Change("insert", 1, None, (("value", "1"),), "none"),
        lambda: a.Change("insert", 1, (V,), (V,), "full"),
        lambda: a.Change("insert", 1, None, None, "none"),
        lambda: a.Change("update", 1, (V,), (V,), "none"),
        lambda: a.Change("update", 1, None, (V,), "full"),
        lambda: a.Change("update", 1, (V,), None, "full"),
        lambda: a.Change("delete", 1, None, None, "none"),
        lambda: a.Change("delete", 1, (V,), (V,), "full"),
        lambda: a.Change("delete", 1, (V,), None, "partial"),
        lambda: a.Truncate((), 0),
        lambda: a.Truncate([1], 0),
        lambda: a.Truncate((1,), 256),
        lambda: a.Commit(10, 10, 0),
        lambda: a.Commit(10, 9, 0),
        lambda: a.Commit(10, 11, 0, ""),
        lambda: a.Keepalive(-1),
        lambda: a.Rename(1, "db", ""),
    ],
)
def test_invalid_messages_are_refused(make):
    with pytest.raises(ValueError):
        make()


def test_the_stream_has_resume_token_and_open_stream_takes_relations():
    assert "resume_token" in dir(a.ChangeStream)
    for open_stream in (
        a.SourceAdapter.open_stream,
        PostgresAdapter.open_stream,
        MemoryAdapter.open_stream,
    ):
        params = inspect.signature(open_stream).parameters
        assert params["relations"].kind is inspect.Parameter.KEYWORD_ONLY
        assert params["relations"].default is None
        assert params["fence"].kind is inspect.Parameter.KEYWORD_ONLY


def test_postgresql_has_no_resume_token():
    stream = PostgresStream(object(), 1024)
    assert isinstance(stream, a.ChangeStream)
    assert stream.resume_token() is None
    assert MemoryStream(None, None).resume_token() is None
