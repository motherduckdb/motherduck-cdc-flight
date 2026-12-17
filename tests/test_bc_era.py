# ruff: noqa: F811 (the imported fixtures are used as parameters)
"""BC dates and timestamps (dev-docs/apply.md): PostgreSQL's ISO text ends a BC value with
" BC", which DuckDB's cast ignores (a date: stored silently as AD) or refuses (a timestamp).
cast_sql rewrites it to the astronomical year (Y BC is 1 - Y) first, so the mirror holds the
true value on every path that casts: backfill, both folds and the append paths.

- The cast itself, in DuckDB: every BC form PostgreSQL prints, and every other text unchanged.
- End to end on PostgreSQL, under both type mapping revisions: the snapshot and the log path
  for date, timestamp, timestamptz, a date key, a date key holding the same day AD and BC,
  and revision 2's date[] list.
- docs/upgrading.md's query, which finds the tables that need a resync after the upgrade: on
  the primary (every major in the PostgreSQL tier) and on a hot standby (the replica tier).
"""

import dataclasses
import os
import re
from pathlib import Path

import duckdb
import psycopg2
import pytest
from psycopg2 import sql
from test_backfill import drive
from test_native_types_pg import stamp
from test_replica_capture import pair, query, replayed  # noqa: F401 (the pair fixture)
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_hold import add_to_publication, ingest_once

from cdc_flight.core.actions.membership import add_table
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.log.ingest import run_once
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.types import cast_sql

ROOT = Path(__file__).resolve().parents[1]

# ----------------------------------------------------------------------------
# The cast, in DuckDB


def cast(text, dtype):
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    return con.execute(
        f"SELECT CAST({cast_sql('x', dtype)} AS VARCHAR) FROM (SELECT ?::VARCHAR AS x)", [text]
    ).fetchone()[0]


@pytest.mark.parametrize(
    "text,dtype,stored",
    [
        ("4713-01-01 BC", "DATE", "4713-01-01 (BC)"),
        ("0044-03-15 BC", "DATE", "0044-03-15 (BC)"),
        ("0001-01-01 BC", "DATE", "0001-01-01 (BC)"),  # 1 BC is year 0
        ("0001-12-31 23:59:59.999999 BC", "TIMESTAMP", "0001-12-31 (BC) 23:59:59.999999"),
        ("4714-11-24 00:00:00 BC", "TIMESTAMP", "4714-11-24 (BC) 00:00:00"),
        ("0044-03-15 12:00:00+00 BC", "TIMESTAMPTZ", "0044-03-15 (BC) 12:00:00+00"),
        ("0044-03-15 17:30:00.25+05:30 BC", "TIMESTAMPTZ", "0044-03-15 (BC) 12:00:00.25+00"),
        # PostgreSQL prints a zone's local mean time offset with seconds before 1883 or so
        ("0044-03-15 07:03:58.5-04:56:02 BC", "TIMESTAMPTZ", "0044-03-15 (BC) 12:00:00.5+00"),
        ("4714-11-23 19:03:58-04:56:02 BC", "TIMESTAMPTZ", "4714-11-24 (BC) 00:00:00+00"),
    ],
)
def test_a_bc_value_is_stored_as_its_astronomical_year(text, dtype, stored):
    assert cast(text, dtype) == stored


def test_1_bc_is_year_0_and_before_ad_1():
    con = duckdb.connect()
    year, before = con.execute(
        f"SELECT year(v), v < DATE '0001-01-01' FROM "
        f"(SELECT {cast_sql('x', 'DATE')} AS v FROM (SELECT '0001-01-01 BC' AS x))"
    ).fetchone()
    assert (year, before) == (0, True)


@pytest.mark.parametrize(
    "text,dtype",
    [
        ("2024-02-29", "DATE"),
        ("0001-01-01", "DATE"),
        ("infinity", "DATE"),
        ("-infinity", "DATE"),
        ("2024-02-29 23:59:59.123456", "TIMESTAMP"),
        ("infinity", "TIMESTAMP"),
        ("1849-12-31 19:03:58-04:56:02", "TIMESTAMPTZ"),
        ("2024-02-29 01:02:03.5+05:30", "TIMESTAMPTZ"),
        ("-infinity", "TIMESTAMPTZ"),
    ],
)
def test_every_other_text_casts_as_before(text, dtype):
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    plain = con.execute(f"SELECT CAST(CAST(? AS {dtype}) AS VARCHAR)", [text]).fetchone()[0]
    assert cast(text, dtype) == plain


def test_null_stays_null():
    for dtype in ("DATE", "TIMESTAMP", "TIMESTAMPTZ"):
        assert cast(None, dtype) is None


@pytest.mark.parametrize("text", ["BC", "x BC", "0044-03-15 BC BC", "-0044-03-15 BC"])
def test_a_malformed_bc_text_still_fails_loudly(text):
    with pytest.raises(duckdb.Error):
        cast(text, "DATE")


def test_list_elements_are_rewritten_too():
    assert (
        cast('{"0044-03-15 BC",2020-01-01,NULL}', "DATE[]")
        == "['0044-03-15 (BC)', 2020-01-01, NULL]"
    )
    assert (
        cast('{"0044-03-15 12:00:00+00 BC"}', "TIMESTAMPTZ[]") == "['0044-03-15 (BC) 12:00:00+00']"
    )


# ----------------------------------------------------------------------------
# End to end on PostgreSQL


def mirror_text(apply, table, column_type):
    """The mirror's (id, v) rows as PostgreSQL's ISO text would print them, UTC."""
    schema, name = table.split(".")
    if column_type.endswith("[]"):
        value = "list_transform(v, lambda e: CAST(e AS VARCHAR))"
    elif column_type == "timestamptz":
        value = "CAST(timezone('UTC', v) AS VARCHAR)"
    else:
        value = "CAST(v AS VARCHAR)"
    rows = apply.con.execute(
        f'SELECT id, {value} FROM {apply.mirror}."{schema}"."{name}" ORDER BY id'
    ).fetchall()
    return [(i, [pg_form(e) for e in v] if isinstance(v, list) else pg_form(v)) for i, v in rows]


def pg_form(text):
    """DuckDB's '0044-03-15 (BC) 12:00:00' is PostgreSQL's '0044-03-15 12:00:00 BC'."""
    if text is None or " (BC)" not in text:
        return text
    return text.replace(" (BC)", "") + " BC"


def source_text(source, table, column_type):
    schema, name = table.split(".")
    if column_type.endswith("[]"):
        value = "array(SELECT e::text FROM unnest(v) e)"
    elif column_type == "timestamptz":
        value = "(v AT TIME ZONE 'UTC')::text"
    else:
        value = "v::text"
    cur = source.con.cursor()
    cur.execute(
        sql.SQL(f"SELECT id, {value} FROM {{}}.{{}} ORDER BY id").format(
            sql.Identifier(schema), sql.Identifier(name)
        )
    )
    return [tuple(r) for r in cur.fetchall()]


def create(source, name, column_type, key, values):
    pk = "PRIMARY KEY (v)" if key else "PRIMARY KEY (id)"
    ident = sql.Identifier(name)
    source.execute(sql.SQL(f"CREATE TABLE {{}} (id int, v {column_type}, {pk})").format(ident))
    source.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(ident))
    for i, value in enumerate(values, 1):
        source.execute(sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(ident), [i, value])


def mirror(schema_source, name, native):
    """Publish `name`, add it and backfill it; returns (table, the backfill's result)."""
    source, ingest, log, backfill, apply = schema_source
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    if native:
        stamp(log)
    log.forget()
    table = f"{source.schema}.{name}"
    add_table(log, apply, source.con, ingest.publication, table, adapter=PostgresAdapter())
    config = dataclasses.replace(backfill.config, publication=ingest.publication)
    snap = Backfill(backfill.con, config, adapter=PostgresAdapter())
    snap.initialize()
    return table, drive(snap, table, ingest, log)


CASES = {
    # kind: (PostgreSQL type, key, an AD value, BC values)
    "date": ("date", False, "2024-02-29", ["4713-01-01 BC", "0001-01-01 BC", "0100-01-01 BC"]),
    "timestamp": (
        "timestamp",
        False,
        "2024-02-29 01:02:03",
        ["0044-03-15 12:00:00 BC", "0001-12-31 23:59:59.999999 BC", "0100-01-01 00:00:00.5 BC"],
    ),
    "timestamptz": (
        "timestamptz",
        False,
        "2024-02-29 01:02:03+00",
        [
            "0044-03-15 12:00:00+00 BC",
            "0044-03-15 17:30:00.25+05:30 BC",
            "0100-01-01 00:00:00.5+00 BC",
        ],
    ),
    "date_key": ("date", True, "2024-02-29", ["4713-01-01 BC", "0001-01-01 BC", "0100-01-01 BC"]),
}


@pytest.mark.postgres
@pytest.mark.parametrize("native", [False, True], ids=["rev1", "rev2"])
@pytest.mark.parametrize("kind", sorted(CASES))
def test_bc_values_reach_the_mirror_on_both_paths(schema_source, kind, native):
    source, ingest, log, backfill, apply = schema_source
    column_type, key, ad, bc = CASES[kind]
    tag = f"{kind}_{'n' if native else 't'}"

    # The snapshot path: BC rows seeded before capture.
    name = f"bc_snap_{tag}"
    create(source, name, column_type, key, [ad, *bc])
    table, result = mirror(schema_source, name, native)
    assert result.status == "published", result
    assert mirror_text(apply, table, column_type) == source_text(source, table, column_type)

    # The log path: an AD row mirrored first, then BC inserts and (keyless) an update to BC.
    name = f"bc_log_{tag}"
    create(source, name, column_type, key, [ad])
    table, result = mirror(schema_source, name, native)
    assert result.status == "published", result
    ident = sql.Identifier(name)
    for i, value in enumerate(bc[:2], 2):
        source.execute(sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(ident), [i, value])
    if key:  # a BC key's row changes, then one goes away
        source.execute(sql.SQL("UPDATE {} SET id=20 WHERE id=2").format(ident))
        source.execute(sql.SQL("DELETE FROM {} WHERE id=3").format(ident))
    else:
        source.execute(sql.SQL("UPDATE {} SET v=%s WHERE id=1").format(ident), [bc[2]])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    apply.apply_table(table, "bc")
    state = apply.state(apply.registered(table)[0])
    assert state["state"] == "live", state
    assert mirror_text(apply, table, column_type) == source_text(source, table, column_type)


@pytest.mark.postgres
@pytest.mark.parametrize("native", [False, True], ids=["rev1", "rev2"])
def test_the_same_day_ad_and_bc_are_two_keys(schema_source, native):
    """Before the fix, both cast to one key: the snapshot failed on the duplicate, and the
    log path's BC insert overwrote the AD row."""
    source, ingest, log, backfill, apply = schema_source
    tag = "n" if native else "t"
    ad, bc = "0044-03-15", "0044-03-15 BC"

    name = f"bc_same_snap_{tag}"
    create(source, name, "date", True, [ad, bc])
    table, result = mirror(schema_source, name, native)
    assert result.status == "published", result
    assert mirror_text(apply, table, "date") == [(1, ad), (2, bc)]

    name = f"bc_same_log_{tag}"
    create(source, name, "date", True, [ad])
    table, result = mirror(schema_source, name, native)
    assert result.status == "published", result
    source.execute(sql.SQL("INSERT INTO {} VALUES (2, %s)").format(sql.Identifier(name)), [bc])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    apply.apply_table(table, "bc")
    assert apply.state(apply.registered(table)[0])["state"] == "live"
    assert mirror_text(apply, table, "date") == [(1, ad), (2, bc)]


@pytest.mark.postgres
def test_a_native_date_list_holds_bc_elements(schema_source):
    source, ingest, log, backfill, apply = schema_source
    name = "bc_list"
    create(source, name, "date[]", False, ['{"0044-03-15 BC",2020-01-01,NULL}'])
    table, result = mirror(schema_source, name, native=True)
    assert result.status == "published", result
    assert (
        apply.con.execute(
            f'SELECT typeof(v) FROM {apply.mirror}."{source.schema}"."{name}"'
        ).fetchone()[0]
        == "DATE[]"
    )
    source.execute(
        sql.SQL("INSERT INTO {} VALUES (2, %s)").format(sql.Identifier(name)),
        ['{"4713-01-01 BC"}'],
    )
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    apply.apply_table(table, "bc")
    assert mirror_text(apply, table, "date[]") == source_text(source, table, "date[]")


# ----------------------------------------------------------------------------
# docs/upgrading.md's query


def upgrade_query(publication):
    text = (ROOT / "docs" / "upgrading.md").read_text()
    section = text.split("### Upgrading to 0.5.2: BC dates and timestamps", 1)[1]
    statement = re.search(r"```sql\n(.*?)```", section, re.S).group(1)
    assert statement.count("'<publication>'") == 1
    assert re.fullmatch(r"\w+", publication)  # the statement's % signs rule out parameters
    return statement.replace("'<publication>'", f"'{publication}'")


SEED = [
    # (column, type, the values of rows 1..4); the BC rows each column should report
    ('"D d"', "date", ["4713-01-01 BC", "-infinity", "0001-01-01", None]),
    ("ts", "timestamp", ["2020-01-01", "-infinity", "0001-01-01 00:00", "0002-01-01 BC"]),
    # Under a New York session, AD 0001-01-01 00:00+00 prints as BC: the query judges in UTC.
    ("tz", "timestamptz", ["2020-01-01+00", "0001-01-01 00:00+00 BC", "0001-01-01 00:00+00", None]),
    ("da", "date[]", [None, '{"0044-03-15 BC",2020-01-01}', None, "{NULL}"]),
    (
        "ta",
        "timestamptz[]",
        [None, "{-infinity}", '{"0001-01-01 00:00+00"}', '{"0010-01-01 00:00+00 BC"}'],
    ),
    ("x", "text", ["0044-03-15 BC", None, None, None]),
]
EXPECTED = [("D d", 1), ("da", 1), ("ta", 1), ("ts", 1), ("tz", 1)]


def seed(con, schema, publication):
    """A published table with BC values in some columns, quoted names, and an AD-only one,
    and the role the docs name: one that can only read the published tables (no superuser:
    a catalog-wide cast once failed there on pg_toast). Returns the role."""
    reader = f"{schema}_reader"
    with con.cursor() as cur:
        cur.execute("SET TimeZone='America/New_York'")
        columns = ", ".join(f"{name} {kind}" for name, kind, _ in SEED)
        cur.execute(f'CREATE TABLE {schema}."T x" (id int PRIMARY KEY, {columns})')
        for row in range(4):
            cur.execute(
                f'INSERT INTO {schema}."T x" VALUES (%s, {", ".join(["%s"] * len(SEED))})',
                [row + 1, *(values[row] for _, _, values in SEED)],
            )
        cur.execute(f"CREATE TABLE {schema}.plain (id int PRIMARY KEY, d date)")
        cur.execute(f"INSERT INTO {schema}.plain VALUES (1, '2020-01-01')")
        cur.execute(f'CREATE PUBLICATION {publication} FOR TABLE {schema}."T x", {schema}.plain')
        cur.execute(f"CREATE ROLE {reader} NOLOGIN NOSUPERUSER")
        cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {reader}")
        cur.execute(f'GRANT SELECT ON {schema}."T x", {schema}.plain TO {reader}')
    return reader


def drop_reader(con, reader):
    with con.cursor() as cur:
        cur.execute(f"DROP OWNED BY {reader}")
        cur.execute(f"DROP ROLE {reader}")


def found(con, schema, publication, reader):
    """The docs query's rows for the seeded table, run as `reader`, read-only."""
    statement = upgrade_query(publication)
    with con.cursor() as cur:
        cur.execute("SET TimeZone='America/New_York'")
        cur.execute("BEGIN READ ONLY")
        try:
            cur.execute(f"SET LOCAL ROLE {reader}")
            cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname=current_user")
            assert cur.fetchone() == (False,)
            cur.execute(statement)
            rows = cur.fetchall()
        finally:
            cur.execute("ROLLBACK")
    return [(column, count) for s, table, column, count in rows if s == schema and table == "T x"]


@pytest.mark.postgres
def test_the_upgrade_query_names_each_column_with_bc_values(schema_source):
    source = schema_source[0]
    publication = f"{source.schema}_bc"
    con = psycopg2.connect(os.environ["CDC_TEST_PG_DSN"])
    con.autocommit = True
    reader = None
    try:
        reader = seed(con, source.schema, publication)
        assert found(con, source.schema, publication, reader) == EXPECTED
    finally:
        with con.cursor() as cur:
            cur.execute(f"DROP PUBLICATION IF EXISTS {publication}")
        if reader:
            drop_reader(con, reader)
        con.close()


@pytest.mark.replica
def test_the_upgrade_query_runs_on_a_hot_standby(pair):
    reader = seed(pair["primary"], pair["schema"], pair["publication"])
    try:
        replayed(pair)
        found_rows = found(pair["standby"], pair["schema"], pair["publication"], reader)
        assert found_rows == EXPECTED
    finally:
        drop_reader(pair["primary"], reader)
