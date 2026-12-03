"""R1 of the 0.4.0 refactor: the adapter interface (cdc_flight.core.adapter) and the PostgreSQL
adapter wrapping today's functions (dev-docs/sources.md). Nothing calls the adapter yet; these
tests hold it to the existing behaviour, so routing a caller through it later changes nothing."""

import os
from decimal import Decimal

import pytest

from cdc_flight import format3, mirror, replication
from cdc_flight.core import adapter as core
from cdc_flight.positions import current_sql, role_of
from cdc_flight.sources.postgres.adapter import PostgresAdapter


def test_the_postgres_adapter_satisfies_the_protocols():
    pg = PostgresAdapter()
    assert isinstance(pg, core.SourceAdapter)
    assert isinstance(pg.types, core.TypeMapping)
    assert pg.kind == "postgres"
    assert pg.log_format == core.LogFormat(
        "postgres", format3.READABLE, format3.Binding, format3.READER
    )


def test_the_errors_are_todays_classes():
    from cdc_flight.ingest_common import SourceMismatch
    from cdc_flight.pg_connect import PreflightError
    from cdc_flight.retention_common import HistoryDropped

    assert core.ERRORS == (SourceMismatch, HistoryDropped, PreflightError, mirror.Blocked)


def _oids():
    known = set(mirror._PG_NAMES) | set(mirror._PG_ARRAYS) | set(mirror._NATIVE_ARRAYS)
    return sorted(
        known | {16, 17, 20, 21, 23, 25, 26, 114, 700, 701, 1043, 1082, 1700, 3802, 99999}
    )


TYPMODS = (-1, 4 + 10, ((12 << 16) | 2) + 4, ((40 << 16) | 3) + 4, 3, 6)


def test_the_type_mapping_is_mirrors_exactly():
    types = PostgresAdapter().types
    assert types.revisions == mirror.TYPE_MAPPINGS
    for oid in _oids():
        for typmod in TYPMODS:
            assert types.source_type_text(oid, typmod) == mirror.source_type_text(oid, typmod)
            for revision in mirror.TYPE_MAPPINGS:
                for key in (False, True):
                    want = mirror.duck_type(oid, typmod, types=revision, key=key)
                    assert types.duck_type(oid, typmod, revision, key) == want, (oid, typmod)


def test_the_casts_and_keys_are_mirrors_exactly():
    types = PostgresAdapter().types
    dtypes = {mirror.duck_type(o, t, types=r) for o in _oids() for t in TYPMODS for r in (1, 2)}
    for dtype in sorted(dtypes):
        for revision in mirror.TYPE_MAPPINGS:
            assert types.cast_sql("c0", dtype, revision) == mirror.cast_sql("c0", dtype)
    pairs = [(23, -1, 20, -1), (20, -1, 23, -1), (1043, 14, 1043, 24), (1043, 14, 25, -1),
             (1042, 14, 1042, 24), (1700, -1, 1700, -1)]  # fmt: skip
    for old_oid, old_mod, new_oid, new_mod in pairs:
        old = mirror.Column("c", "VARCHAR", old_oid, old_mod)
        new = mirror.Column("c", "VARCHAR", new_oid, new_mod)
        assert types.kept(old, new) == mirror.type_kept(old, new)
    columns = [mirror.Column("k", "DOUBLE", 701, -1), mirror.Column("v", "VARCHAR", 25, -1)]
    assert types.float_keys(columns, ("k",)) == mirror.float_keys(columns, ("k",))
    floats = mirror.float_keys(columns, ("k",))
    for value in ("-0", "0", "1.5", "NaN"):
        assert types.canonical_key("k", value, floats) == mirror.canonical_key("k", value, floats)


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


@pytest.mark.parametrize(
    "method,args",
    [
        ("ensure_capture", (None, None)),
        ("drop_capture", (None, None)),
        ("open_stream", (None, None, None)),
        ("retention", (None, None, None)),
        ("write_marker", (None, None, None)),
        ("chunk_reader", (None, None, None, None, None)),
        ("describe", (None, None)),
        ("catalog_facts", (None, None)),
    ],
)
def test_the_seams_of_later_prs_are_not_wired_yet(method, args):
    kwargs = {"create": False} if method == "ensure_capture" else {}
    with pytest.raises(NotImplementedError, match=r"in R[45]"):
        getattr(PostgresAdapter(), method)(*args, **kwargs)


@pytest.mark.postgres
def test_on_a_real_source_identity_and_position_match_todays_reads():
    """Against PostgreSQL: identity is the triple the core's identity check compares (system
    id, database OID, timeline), and the current position is an int Position."""
    from cdc_flight.config import IngestConfig
    from cdc_flight.epoch import identify
    from cdc_flight.pg_connect import connect, query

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
