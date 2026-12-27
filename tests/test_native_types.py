"""Native mirror types (type mapping revision 2; dev-docs/apply.md, type mapping revisions).

- the mapping: revision 1 is unchanged; revision 2 maps uuid, interval and 1-D arrays of
  mapped element types, and keeps interval and arrays as text in the key;
- the strict parsers, over PostgreSQL's own text forms (CORPUS, generated from
  PostgreSQL 16; test_the_corpus_is_postgresqls_own_output regenerates it from the
  server under test): exact, or an error (a hold) for a value the mirror can't hold;
- an older build's generic CAST on a revision-2 mirror errors or agrees with the parser
  (the rollback argument in the design note);
- a mirror keeps its revision: reconcile keeps a stored revision-1 type;
- the gate (types_for) and both folds end to end over the real Spool and IngestLog2.
"""

import duckdb
import pgstream
import pytest
from test_column_retire import I, drive, same
from test_sql_fold_e2e import OID, TABLE

from cdc_flight.core.apply import apply as apply_module
from cdc_flight.core.apply.apply import types_for
from cdc_flight.core.apply.mirror import (
    NATIVE,
    NATIVE_TYPES,
    TEXT_TYPES,
    Blocked,
    Column,
    reconcile,
)
from cdc_flight.core.ops.releases import RELEASE_STAMPED
from cdc_flight.sources.postgres.types import cast_sql, duck_type

NUMERIC_5_2 = ((5 << 16) | 2) + 4
# (type OID, typmod, a PostgreSQL value expression, its text form, the mirror value as
# DuckDB prints it, or None: the cast fails, a hold).
CORPUS = [
    (1186, -1, "interval '1 year 2 mons 3 days 04:05:06.789'", "1 year 2 mons 3 days 04:05:06.789",
     "1 year 2 months 3 days 04:05:06.789"),
    (1186, -1, "interval '-1 year +2 mons -3 days +04:05:06'", "-10 mons -3 days +04:05:06",
     "-10 months -3 days 04:05:06"),
    (1186, -1, "interval '1 day'", "1 day", "1 day"),
    (1186, -1, "interval '24 hours'", "24:00:00", "24:00:00"),
    (1186, -1, "interval '-00:00:00.000001'", "-00:00:00.000001", "-00:00:00.000001"),
    (1186, -1, "interval '178000000 years'", "178000000 years", "178000000 years"),
    (1186, -1, "interval '1 mon -1 day'", "1 mon -1 days", "1 month -1 day"),
    (1186, -1, "interval '0'", "00:00:00", "00:00:00"),
    (1186, -1, "interval '2147483647 days'", "2147483647 days", "2147483647 days"),
    (1186, -1, "interval '-2147483648 days'", "-2147483648 days", "-2147483648 days"),
    (1186, -1, "interval '2562047788 hours' + interval '54.775807 seconds'", "2562047788:00:54.775807",
     "2562047788:00:54.775807"),
    (1186, -1, "-(interval '2562047788 hours' + interval '54.775807 seconds') - interval '0.000001 seconds'",
     "-2562047788:00:54.775808", "-2562047788:00:54.775808"),
    (1186, -1, "interval '-1 days +04:05:06'", "-1 days +04:05:06", "-1 day 04:05:06"),
    (1186, -1, "interval '1 day -00:00:01'", "1 day -00:00:01", "1 day -00:00:01"),
    (1186, -1, "interval '-1 years -2 mons'", "-1 years -2 mons", "-1 year -2 months"),
    (2950, -1, "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'::uuid",
     "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    (1016, -1, "'{1,2,NULL}'::int8[]", "{1,2,NULL}", "[1, 2, NULL]"),
    (1016, -1, "'{}'::int8[]", "{}", "[]"),
    (1016, -1, "'{NULL}'::int8[]", "{NULL}", "[NULL]"),
    (1016, -1, "'[0:2]={1,2,3}'::int8[]", "[0:2]={1,2,3}", None),
    (1016, -1, "'{{1,2},{3,4}}'::int8[]", "{{1,2},{3,4}}", None),
    (1007, -1, "'{-2147483648,7}'::int4[]", "{-2147483648,7}", "[-2147483648, 7]"),
    (1009, -1,
     "ARRAY['a b','c,d',NULL,'NULL','','\"q\"','back\\slash','{x}','  sp  ','null']::text[]",
     '{"a b","c,d",NULL,"NULL","","\\"q\\"","back\\\\slash","{x}","  sp  ","null"}',
     # As a value: duckdb 2.0 renders a backslash element differently in LIST::VARCHAR.
     ["a b", "c,d", None, "NULL", "", '"q"', "back\\slash", "{x}", "  sp  ", "null"]),
    (1009, -1, "ARRAY['[1,2]']::text[]", '{"[1,2]"}', "['[1,2]']"),
    (1009, -1, "ARRAY['x]','y']::text[]", "{x],y}", "['x]', y]"),
    (1015, -1, "ARRAY['é','ü']::varchar[]", "{é,ü}", "[é, ü]"),
    (1022, -1, "'{1.5,-0,NaN,Infinity,1e300}'::float8[]", "{1.5,-0,NaN,Infinity,1e+300}",
     "[1.5, -0.0, nan, inf, 1e+300]"),
    (1000, -1, "'{t,f,NULL}'::bool[]", "{t,f,NULL}", "[true, false, NULL]"),
    (1231, NUMERIC_5_2, "'{1.50,-2.25}'::numeric(5,2)[]", "{1.50,-2.25}", "[1.50, -2.25]"),
    (1231, NUMERIC_5_2, "'{1.50,NaN}'::numeric(5,2)[]", "{1.50,NaN}", None),
    (1185, -1, "ARRAY['2024-01-02 03:04:05.123456+00'::timestamptz]",
     '{"2024-01-02 03:04:05.123456+00"}', "['2024-01-02 03:04:05.123456+00']"),
    (1182, -1, "ARRAY['2024-01-02'::date,'infinity'::date]", "{2024-01-02,infinity}",
     "[2024-01-02, infinity]"),
    (2951, -1, "ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid]",
     "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}", "[a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11]"),
]  # fmt: skip


@pytest.fixture
def duck():
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    yield con
    con.close()


def strict(con, text, dtype, *, as_value=False):
    """The parsed value as DuckDB renders it in VARCHAR, or (as_value) as the Python value."""
    cast = cast_sql("v", dtype) if as_value else f"({cast_sql('v', dtype)})::VARCHAR"
    return con.execute(f"SELECT {cast} FROM (SELECT ?::VARCHAR AS v)", [text]).fetchone()[0]


# The mapping --------------------------------------------------------------------------


def test_revision_1_is_unchanged():
    for oid in (2950, 1186, 1016, 1009, 869, 3904):
        assert duck_type(oid, -1) == "VARCHAR" == duck_type(oid, -1, TEXT_TYPES)
    assert duck_type(1700, NUMERIC_5_2) == "DECIMAL(5,2)"


def test_revision_2_maps_uuid_interval_and_arrays_outside_the_key():
    assert duck_type(2950, -1, NATIVE) == "UUID"
    assert duck_type(2950, -1, NATIVE, key=True) == "UUID"  # canonical text: a key too
    assert duck_type(1186, -1, NATIVE) == "INTERVAL"
    assert duck_type(1186, -1, NATIVE, key=True) == "VARCHAR"  # equality normalizes
    assert duck_type(1016, -1, NATIVE) == "BIGINT[]"
    assert duck_type(1016, -1, NATIVE, key=True) == "VARCHAR"
    assert duck_type(1009, -1, NATIVE) == "VARCHAR[]"
    assert duck_type(1231, NUMERIC_5_2, NATIVE) == "DECIMAL(5,2)[]"
    assert duck_type(1231, -1, NATIVE) == "VARCHAR"  # unconstrained numeric[]: no exact type
    for oid in (869, 3904, 3807, 1187):  # inet, int4range, jsonb[], interval[]
        assert duck_type(oid, -1, NATIVE) == "VARCHAR"
    with pytest.raises(ValueError, match="type mapping revision"):
        duck_type(25, -1, 3)


# The parsers --------------------------------------------------------------------------


@pytest.mark.parametrize("oid,typmod,_expr,text,expected", CORPUS)
def test_the_strict_parsers_are_exact_or_hold(duck, oid, typmod, _expr, text, expected):
    dtype = duck_type(oid, typmod, NATIVE)
    if expected is None:
        with pytest.raises(duckdb.Error):
            strict(duck, text, dtype)
    else:
        as_value = isinstance(expected, list)
        assert strict(duck, text, dtype, as_value=as_value) == expected


def test_a_value_that_cant_be_held_names_the_way_out(duck):
    for text, dtype in (("{{1}}", "BIGINT[]"), ("infinity", "INTERVAL")):
        with pytest.raises(duckdb.Error, match='"Resync" action with text types'):
            strict(duck, text, dtype)


def test_null_stays_null(duck):
    for dtype in ("INTERVAL", "UUID", "BIGINT[]", "VARCHAR[]"):
        assert duck.execute(f"SELECT {cast_sql('NULL::VARCHAR', dtype)} IS NULL").fetchone()[0]


@pytest.mark.parametrize("oid,typmod,_expr,text,expected", CORPUS)
def test_an_older_builds_generic_cast_errors_or_agrees(duck, oid, typmod, _expr, text, expected):
    """An older build resuming a revision-2 mirror without a schema step casts with a
    plain CAST(v AS <stored type>): it must never store a value the parser would store
    differently (months, days and microseconds compared apart, as DuckDB prints them)."""
    dtype = duck_type(oid, typmod, NATIVE)
    try:
        generic = duck.execute(f"SELECT CAST(?::VARCHAR AS {dtype})::VARCHAR", [text]).fetchone()[0]
    except duckdb.Error:
        return  # poison: the older build holds, closed
    assert expected is not None and generic == expected


# Before PostgreSQL 15 (its pg_itm output rewrite), interval output keeps an int32 hour: an
# interval of 2^31 hours or more is "out of range" (checked on 13 and 14), so those servers
# never send the int64 bounds; PostgreSQL 15 and later do.
PG15_ONLY = ("2562047788 hours",)


@pytest.mark.pg_compat("native_types")
def test_the_corpus_is_postgresqls_own_output(pg_dsn, pg_version):
    """CORPUS's text forms are what the server under test prints, under the binding's
    pinned settings (IntervalStyle postgres, DateStyle ISO, UTC, extra_float_digits)."""
    import psycopg2

    with psycopg2.connect(pg_dsn) as pg, pg.cursor() as cur:
        cur.execute(
            "SET IntervalStyle=postgres; SET DateStyle='ISO, MDY'; SET TimeZone='UTC'; "
            "SET extra_float_digits=1"
        )
        for _oid, _typmod, expr, text, _expected in CORPUS:
            if pg_version < 150000 and any(part in expr for part in PG15_ONLY):
                continue
            cur.execute(f"SELECT ({expr})::text")
            assert cur.fetchone()[0] == text, expr


# A mirror keeps its revision ----------------------------------------------------------


def desc(columns, keys=("id",)):
    return {"identity": "d", "columns": [[int(n in keys), n, o, m] for n, o, m in columns]}


def test_a_revision_1_mirror_keeps_text_and_adds_text():
    stored = [Column("id", "BIGINT", 20, -1), Column("u", "VARCHAR", 2950, -1)]
    incoming = desc([("id", 20, -1), ("u", 2950, -1), ("i", 1186, -1)])
    out = reconcile(stored, incoming, ("id",), kind="postgres")
    assert [c.dtype for c in out] == ["BIGINT", "VARCHAR", "VARCHAR"]


def test_a_revision_2_mirror_keeps_a_stored_text_type():
    """A uuid column an older build added as VARCHAR stays VARCHAR (no hold); a new one is
    UUID; a source retype to uuid of a text column stays VARCHAR and holds as type_changed
    ("Confirm type change"), as in revision 1."""
    stored = [Column("id", "BIGINT", 20, -1), Column("u", "VARCHAR", 2950, -1)]
    incoming = desc([("id", 20, -1), ("u", 2950, -1), ("v", 2950, -1)])
    out = reconcile(stored, incoming, ("id",), types=NATIVE, kind="postgres")
    assert [c.dtype for c in out] == ["BIGINT", "VARCHAR", "UUID"]
    retyped = [Column("id", "BIGINT", 20, -1), Column("t", "VARCHAR", 25, -1)]
    with pytest.raises(Blocked) as held:
        reconcile(
            retyped, desc([("id", 20, -1), ("t", 2950, -1)]), ("id",), types=NATIVE, kind="postgres"
        )
    assert held.value.code == "type_changed"


def test_a_native_column_an_older_build_retypes_still_holds():
    stored = [Column("id", "BIGINT", 20, -1), Column("u", "UUID", 2950, -1)]
    with pytest.raises(Blocked, match="'u' changed type"):
        reconcile(
            stored, desc([("id", 20, -1), ("u", 2950, -1)]), ("id",), kind="postgres"
        )  # revision 1


# The gate -----------------------------------------------------------------------------


def levels(level, **over):
    return [{"c": c, "g": over.get(c, level), "n": None} for c in RELEASE_STAMPED]


def test_a_new_generation_is_native_only_once_every_stamped_flight_runs_it():
    assert types_for(levels(NATIVE_TYPES)) == NATIVE
    assert types_for(levels(NATIVE_TYPES), "native") == NATIVE
    assert types_for(levels(NATIVE_TYPES), "text") == TEXT_TYPES  # the owner's way out
    assert types_for(levels(NATIVE_TYPES - 1)) == TEXT_TYPES
    assert types_for(levels(NATIVE_TYPES, backfill=NATIVE_TYPES - 1)) == TEXT_TYPES
    assert types_for(levels(NATIVE_TYPES)[1:]) == TEXT_TYPES  # a command never recorded
    assert types_for([]) == TEXT_TYPES


# End to end, both folds ---------------------------------------------------------------


NATIVE_LAYOUT = dict(
    identity="d",
    keys=("id",),
    columns=(
        (1, "id", 2950, -1),
        (0, "iv", 1186, -1),
        (0, "tags", 1009, -1),
        (0, "ns", 1016, -1),
    ),
)
K1, K2 = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12"


STARTED = []  # (table, generations.type_mapping, apply_state.type_mapping) per start


def drive_native(tmp_path, monkeypatch, script, *, gated=True):
    """Both folds over the real Spool and IngestLog2 (test_column_retire.drive), the table
    started from the log with every stamped Flight recorded at NATIVE_TYPES (gated: the
    real gate, apply.types_for, picks the revision) or with none recorded."""
    monkeypatch.setattr("test_column_retire.AB", NATIVE_LAYOUT)
    STARTED.clear()
    real = apply_module.Apply.start_from_log

    def start(apply, table, **options):
        if gated and not apply.execute("SELECT 1 FROM {s}releases LIMIT 1").fetchone():
            for command in RELEASE_STAMPED:
                apply.execute(
                    "INSERT INTO {s}releases (command,keyless_guard,flight_id,recorded_at) "
                    "VALUES (?,?,'f',current_timestamp)",
                    [command, NATIVE_TYPES],
                )
        out = real(apply, table, **options)
        relation_id = apply.registered(table)[0]
        STARTED.append(
            (table,)
            + apply.execute(
                "SELECT g.type_mapping,a.type_mapping FROM {m}apply_state a JOIN {m}generations g "
                "USING (generation_id) WHERE a.relation_id=?",
                [relation_id],
            ).fetchone()
        )
        return out

    monkeypatch.setattr(apply_module.Apply, "start_from_log", start)
    return drive(tmp_path, script, level=None)


def test_both_folds_write_native_values(tmp_path, monkeypatch):
    out = same(
        drive_native(
            tmp_path,
            monkeypatch,
            [
                ("commit", [I(K1, "1 mon -1 days", '{"a b",NULL}', "{1,2}")]),
                ("commit", [I(K2, "-10 mons -3 days +04:05:06", "{}", "{NULL}")]),
                ("apply",),
                ("commit", [pgstream.update(OID, (K1, "00:00:00", "{x}", "{3}"), None, "O")]),
            ],
        )
    )
    assert out["state"] == "live"
    # A log-only generation records its revision too (generations and apply_state).
    assert (TABLE, NATIVE, NATIVE) in STARTED
    rows = {str(r["id"]): r for r in out["rows"]}
    assert set(rows) == {K1, K2}
    assert rows[K1]["tags"] == ["x"] and rows[K1]["ns"] == [3]
    assert rows[K2]["tags"] == [] and rows[K2]["ns"] == [None]


def test_a_value_native_types_cant_hold_holds_on_both_folds(tmp_path, monkeypatch):
    out = same(
        drive_native(
            tmp_path,
            monkeypatch,
            [
                ("commit", [I(K1, "1 day", "{a}", "{1}")]),
                ("apply",),
                ("commit", [I(K2, "1 day", "{{a}}", "{1}")]),
            ],
        )
    )
    assert out["state"] == "needs_action"
    # A poison hold: its detail stays the parsed "<error> applying transaction <lsn>" form
    # (table_actions.POISON_DETAIL), which never carries a value; docs/how-it-works.md and
    # the cast's own message name the way out (test_a_value_that_cant_be_held_...).
    assert out["results"][-1][1] == "InvalidInputException applying transaction 110"


def test_below_the_level_the_same_table_is_text(tmp_path, monkeypatch):
    out = same(
        drive_native(
            tmp_path,
            monkeypatch,
            [("commit", [I(K1, "1 day", "{{a}}", "{1}")])],
            gated=False,
        )
    )
    assert out["state"] == "live"
    assert out["rows"] == [dict(id=K1, iv="1 day", tags="{{a}}", ns="{1}")]
    assert (TABLE, TEXT_TYPES, TEXT_TYPES) in STARTED


# The stored-type rule outside reconcile -------------------------------------------------


def test_the_types_report_keeps_a_stored_text_type_on_a_native_mirror():
    """`cdc-flight-tables types` on a revision-2 mirror whose uuid column an older build
    stored as text (oid 25): the source's uuid retype is a held retype under the same
    mirror type (VARCHAR), not a mirror type change it would skip."""
    from cdc_flight.core.apply.type_identity import MirrorTypes, _compare

    stored = MirrorTypes([Column("u", "VARCHAR", 25, -1)], types=NATIVE, keys=("id",))
    assert _compare(stored, {"u": (2950, -1)}, kind="postgres") == [
        ("u", [25, -1], [2950, -1], "holds")
    ]
    native = MirrorTypes([Column("u", "UUID", 2950, -1)], types=NATIVE, keys=("id",))
    assert _compare(native, {"u": (2950, -1)}, kind="postgres") == []


def test_the_confirm_type_trial_keeps_a_stored_text_type_on_a_native_mirror():
    """ "Confirm type change"'s trial (table_actions.type_change) on the same mirror: the
    change is offered, not refused as a mirror type change."""
    from types import SimpleNamespace

    from cdc_flight.core.backfill import table_actions

    version, key_hash = "v2", "k"
    descriptor = SimpleNamespace(
        json=desc([("id", 20, -1), ("u", 2950, -1)]),
    )
    reader = SimpleNamespace(
        kind="postgres",  # a postgres store's reader
        units=lambda epoch, start, end: ["page"],
        events=lambda page, relation_id, high: [
            dict(commit_lsn=7, schema_version=version, key_layout_hash=key_hash, op="update")
        ],
        descriptors=lambda page, high: {(OID, version, key_hash): descriptor},
    )
    state = dict(
        types=NATIVE,
        keys=("id",),
        columns=[Column("id", "BIGINT", 20, -1), Column("u", "VARCHAR", 25, -1)],
    )
    apply = SimpleNamespace(reader=reader, state=lambda relation_id: state)
    observed = dict(unit_start_lsn=1, unit_end_lsn=9, blocked=7, epoch=1)
    assert table_actions.type_change(apply, OID, observed) == (
        version,
        [["u", [25, -1], [2950, -1]]],
        None,
    )
