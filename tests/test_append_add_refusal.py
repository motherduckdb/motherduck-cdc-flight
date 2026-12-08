"""Append add-table's refusal text, branch by branch and byte for byte (D2 step 4e).

Pinned before the source half of membership's refusal tree moves into the adapter
(`append_add_refusal`), so the move must keep every string. The capability functions it reads
are faked on their own modules, which both the old core code and the adapter's member look up
at call time; the statement builders run for real. No PostgreSQL needed.
"""

from types import SimpleNamespace

import pytest

from cdc_flight.core.actions import membership
from cdc_flight.core.errors import PreflightError
from cdc_flight.sources.postgres import capture, catalog, reads
from cdc_flight.sources.postgres.adapter import PostgresAdapter

TABLE, OID, PUB = "shop.t", 4242, "cdc_pub"
FOUND = (OID, "r", "d", True)
FULL = "ALTER TABLE shop.t REPLICA IDENTITY FULL;"
PUBLISH = 'ALTER PUBLICATION "cdc_pub" ADD TABLE "shop"."t";'


class Log:
    def __init__(self, *, writer="self", registry=(), status=None):
        self.config = SimpleNamespace(heartbeat_writer=writer)
        self._registry = list(registry)
        self._status = status or {}

    def registry(self):
        return self._registry

    def execute(self, *args, **kwargs):  # release_status's reads go through the fake below
        raise AssertionError("not reached")


def refused(reason):
    exc = PreflightError(f"shop.t can't be captured in append mode ({reason})")
    exc.reason = reason
    return exc


@pytest.fixture
def source(monkeypatch):
    """The source half's reads, set per test: key, unique indexes, published, validate_append."""
    state = SimpleNamespace(key=None, indexes=[], published=True, invalid=None)
    monkeypatch.setattr(reads, "key", lambda pg, oid: state.key)
    monkeypatch.setattr(catalog, "qualifying_unique_indexes", lambda pg, oid: state.indexes)
    monkeypatch.setattr(capture, "published", lambda pg, pub, oid: state.published)

    def validate_append(pg, name, found, **options):
        if state.invalid is not None:
            raise state.invalid

    monkeypatch.setattr(catalog, "validate_append", validate_append)
    monkeypatch.setattr(membership, "release_status", lambda execute: state.status)
    state.status = {}
    return state


def refusal(log):
    return membership._append_refusal(log, "pg", PUB, TABLE, FOUND, adapter=PostgresAdapter())


def test_a_key_means_add_it_keyed(source):
    source.key = ["id"]
    assert refusal(Log()) == (
        "shop.t has a primary key or replica identity index: add it keyed, not in append mode"
    )


def test_a_qualifying_unique_index_means_capture_it_keyed_with_each_statement(source):
    source.indexes = ["t_a", "t_b"]
    assert refusal(Log()) == (
        "shop.t has a unique index that can be its key: capture it keyed instead. Run "
        "ALTER TABLE shop.t REPLICA IDENTITY USING INDEX t_a; or "
        "ALTER TABLE shop.t REPLICA IDENTITY USING INDEX t_b; then add it keyed"
    )


def test_another_validate_append_refusal_is_its_own_text(source):
    source.invalid = refused("partitioned")
    assert refusal(Log()) == "shop.t can't be captured in append mode (partitioned)"


def test_identity_not_full_and_published_needs_only_full(source):
    source.invalid, source.published = refused("append_identity"), True
    assert refusal(Log()) == (
        f"shop.t can't be captured in append mode (append_identity). Run {FULL}"
    )


def test_identity_not_full_and_unpublished_needs_full_then_the_publication(source):
    source.invalid, source.published = refused("append_identity"), False
    assert refusal(Log()) == (
        "shop.t can't be captured in append mode (append_identity). Run, in this order: "
        f"{FULL} then {PUBLISH}"
    )


@pytest.mark.parametrize("writer, where", [("self", ""), ("external", " on the primary")])
def test_not_published_asks_the_dba_on_the_right_server(source, writer, where):
    source.published = False
    assert refusal(Log(writer=writer)) == (
        f"not in the publication; ask the DBA to run{where}: {PUBLISH}"
    )


# The registry half (stays in core) --------------------------------------------------------------


def row(relation_id, held_reason, name=TABLE):
    schema, table = name.split(".")
    return dict(
        relation_id=relation_id, schema_name=schema, table_name=table, held_reason=held_reason
    )


@pytest.mark.parametrize(
    "held, text",
    [(None, "captured keyed"), ("paused", "held: paused")],
)
def test_a_registered_table_must_be_removed_first(source, held, text):
    assert refusal(Log(registry=[row(OID, held)])) == (
        f"shop.t is registered ({text}): remove it, then add it in append mode"
    )


def test_another_table_under_the_name_must_be_removed_first(source):
    assert refusal(Log(registry=[row(OID + 1, None)])) == (
        "another registered table is captured under this name: use the "
        '"Remove" action on shop.t, then add this one in append mode (ask the agent)'
    )


def test_a_missing_keyed_flight_release_refuses(source):
    source.status = {"apply": "ok", "backfill": "missing"}
    assert refusal(Log()) == (
        "append mode needs every Flight that runs a keyed path on this release or later "
        "(apply: ok, backfill: missing). Run each missing one once in its Flight, or, if this "
        "source has no such Flight, declare it: cdc-flight-tables releases --not-deployed "
        "<command>"
    )


def test_every_check_passing_is_none(source):
    assert refusal(Log(registry=[row(OID, "unmanaged")])) is None
