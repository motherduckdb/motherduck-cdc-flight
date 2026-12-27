"""Reconcile and backfill compare each column's source type
(OID, typmod), not only its mirror type. A change that keeps every value (a varchar
widening, a wider integer) is kept as the column's current type; any other holds."""

import json

import pytest

from cdc_flight.core.apply.mirror import NATIVE, TEXT_TYPES, Blocked, Column, reconcile
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.types import type_kept

VARCHAR, TEXT, BPCHAR, INT2, INT4, INT8 = 1043, 25, 1042, 21, 23, 20
TS, TSTZ, TIME, TIMETZ, INTERVAL, VARBIT = 1114, 1184, 1083, 1266, 1186, 1562
INT2_ARRAY, INT4_ARRAY, INT8_ARRAY = 1005, 1007, 1016
TEXT_ARRAY, NUMERIC_ARRAY, NUMERIC, INET, UUID = 1009, 1231, 1700, 869, 2950


def col(oid, typmod=-1, dtype=None):
    dtype = dtype or ("BIGINT" if oid in (INT2, INT4, INT8) else "VARCHAR")
    return Column("v", dtype, oid, typmod)


def descriptor(oid, typmod):
    return json.dumps(dict(identity="f", columns=[[1, "id", INT4, -1], [0, "v", oid, typmod]]))


@pytest.mark.parametrize(
    "old,new,kept",
    [
        ((VARCHAR, 14), (VARCHAR, 24), True),  # varchar(10) -> varchar(20)
        ((VARCHAR, 14), (VARCHAR, -1), True),  # -> unlimited varchar
        ((VARCHAR, 14), (TEXT, -1), True),
        ((VARCHAR, 24), (VARCHAR, 14), False),  # a narrowing truncates
        ((TEXT, -1), (VARCHAR, 24), False),  # the review's text -> varchar(20) USING upper
        ((TEXT, -1), (TEXT, -1), True),  # the same type (a same-type rewrite: a stated limit)
        ((BPCHAR, 7), (BPCHAR, 9), False),  # padding changes values
        ((BPCHAR, 7), (TEXT, -1), False),
        ((INT4, -1), (INT8, -1), True),
        ((INT2, -1), (INT4, -1), True),
        ((INT8, -1), (INT4, -1), False),
        # A larger precision of timestamp, timestamptz or time, or none (unlimited).
        ((TS, 3), (TS, 6), True),
        ((TS, 3), (TS, -1), True),
        ((TSTZ, 0), (TSTZ, 6), True),
        ((TIME, 3), (TIME, 6), True),
        ((TS, 6), (TS, 3), False),  # a narrowing rounds
        ((TS, -1), (TS, 3), False),
        ((TS, -1), (TS, 6), False),  # not probed: only increases and to unlimited
        ((TS, 3), (TSTZ, 6), False),  # another type
        # Not probed yet: timetz, interval (its typmod packs the field range) and varbit.
        ((TIMETZ, 3), (TIMETZ, 6), False),
        ((INTERVAL, 3), (INTERVAL, 6), False),
        ((VARBIT, 8), (VARBIT, 16), False),
        # A wider integer array.
        ((INT4_ARRAY, -1), (INT8_ARRAY, -1), True),
        ((INT2_ARRAY, -1), (INT4_ARRAY, -1), True),
        ((INT8_ARRAY, -1), (INT4_ARRAY, -1), False),
        ((INT4_ARRAY, -1), (INT8, -1), False),
        # Already the mirror's text form (probed): to text or unlimited varchar.
        ((INT4_ARRAY, -1), (TEXT, -1), True),
        ((TEXT_ARRAY, -1), (TEXT, -1), True),
        ((NUMERIC, -1), (TEXT, -1), True),
        ((NUMERIC, -1), (VARCHAR, -1), True),
        ((UUID, -1), (TEXT, -1), True),
        ((INET, -1), (TEXT, -1), False),  # the retype adds a host address's mask
        ((UUID, -1), (VARCHAR, 24), False),  # a limited varchar may truncate
        ((NUMERIC_ARRAY, -1), (TEXT, -1), False),  # not probed
        ((TEXT, -1), (INET, -1), False),  # the other way parses
    ],
)
def test_which_source_type_changes_keep_every_value(old, new, kept):
    assert type_kept(col(*old), col(*new)) is kept


def test_reconcile_holds_a_value_changing_retype_and_keeps_a_widening():
    columns = [Column("id", "BIGINT", INT4, -1), col(TEXT)]
    with pytest.raises(Blocked) as held:
        reconcile(columns, descriptor(VARCHAR, 24), ("id",), kind="postgres")
    # The owner-facing text names both source types; the diff lists every retyped column.
    assert held.value.reason == (
        "column 'v' changed type in PostgreSQL (from text to character varying(20)); the "
        "mirror's type in MotherDuck is unchanged. If the change didn't alter any values, "
        'use the "Confirm type change" action (no reload needed), then the "Retry" action. '
        'If values changed, use the "Resync" action.'
    )
    assert held.value.code == "type_changed"
    assert held.value.diff == dict(
        changed=[dict(column="v", old="text", new="character varying(20)", mirror_type="VARCHAR")]
    )
    with pytest.raises(
        Blocked,
        match=r"use the \"Resync\" action \(an exact re-snapshot\) or the \"Start from log\"",
    ):
        reconcile(columns, descriptor(VARCHAR, 24), ("id",), append=True, kind="postgres")
    widened = reconcile(
        [Column("id", "BIGINT", INT4, -1), col(VARCHAR, 14)],
        descriptor(TEXT, -1),
        ("id",),
        kind="postgres",
    )
    assert widened[1] == col(TEXT)  # persisted: later checks compare with text
    assert reconcile(widened, descriptor(TEXT, -1), ("id",), kind="postgres") == widened


@pytest.mark.parametrize("types", [TEXT_TYPES, NATIVE])
@pytest.mark.parametrize(
    "old,new",
    [((TS, 3), (TS, 6)), ((TSTZ, 0), (TSTZ, -1)), ((TIME, 3), (TIME, 6)),
     ((INT4_ARRAY, -1), (INT8_ARRAY, -1))],
)  # fmt: skip
def test_reconcile_keeps_a_precision_increase_under_both_revisions(types, old, new):
    """A precision increase leaves the mirror type as it is (probed: values unchanged under
    both type mapping revisions), so it is kept as the column's current source type."""
    adapter = PostgresAdapter()
    stored = Column("v", adapter.types.duck_type(*old, types), *old)
    columns = [Column("id", "BIGINT", INT4, -1), stored]
    kept = reconcile(columns, descriptor(*new), ("id",), types=types, kind="postgres")
    assert kept[1] == Column("v", stored.dtype, *new)
    assert reconcile(kept, descriptor(*new), ("id",), types=types, kind="postgres") == kept
    # The reverse (a narrowing) still holds.
    with pytest.raises(Blocked) as held:
        reconcile(
            [columns[0], Column("v", stored.dtype, *new)],
            descriptor(*old),
            ("id",),
            types=types,
            kind="postgres",
        )
    assert held.value.code == "type_changed"


# The pre-deploy report and its accept (type_identity), against real PostgreSQL --------

from test_backfill import drive  # noqa: E402
from test_schema_cases import schema_source  # noqa: E402,F401

from cdc_flight.core.apply import type_identity  # noqa: E402
from cdc_flight.core.log.ingest import run_once  # noqa: E402


@pytest.mark.postgres
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_the_report_lists_a_retype_and_accept_rewrites_only_after_its_dry_run(
    stores,
    schema_source,  # noqa: F811
):
    source, ingest, log, backfill, apply = schema_source
    table = f"{source.schema}.t_type"
    assert drive(backfill, table, ingest, log).status == "published"
    pg = source.con
    assert type_identity.report(apply, pg, adapter=PostgresAdapter()) == {}
    # A retype before the release that compares source types (text -> varchar(20)).
    source.execute("ALTER TABLE t_type ALTER COLUMN a TYPE varchar(20)")
    found = type_identity.report(apply, pg, adapter=PostgresAdapter())
    assert found == {
        table: [dict(column="a", stored=[TEXT, -1], current=[VARCHAR, 24], verdict="holds")]
    }
    would = type_identity.accept(apply, pg, table, dry_run=True, adapter=PostgresAdapter())
    assert would["status"] == "would" and would["columns"] == ["a"]
    assert would["confirm"].startswith(f"ACCEPT TYPES {table} ")
    wrong = type_identity.accept(
        apply, pg, table, confirm=f"ACCEPT TYPES {table} 0", adapter=PostgresAdapter()
    )
    assert (
        wrong["status"] == "refused"
        and type_identity.report(apply, pg, adapter=PostgresAdapter()) == found
    )
    done = type_identity.accept(
        apply, pg, table, confirm=would["confirm"], adapter=PostgresAdapter()
    )
    assert (
        done["status"] == "done"
        and type_identity.report(apply, pg, adapter=PostgresAdapter()) == {}
    )
    relation_id, _ = apply.registered(table)
    (audit,) = apply.execute(
        "SELECT detail FROM {m}runs WHERE relation_id=? AND status='accept-types'", [relation_id]
    ).fetchone()
    assert audit == would["confirm"]
    # The accepted type applies: no hold at the next event.
    source.execute("INSERT INTO t_type VALUES (100,'after',100)")
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert apply.apply_table(table, "after").status == "caught_up"
    # A later widening is reported as kept, never as a hold.
    source.execute("ALTER TABLE t_type ALTER COLUMN a TYPE varchar(40)")
    (entry,) = type_identity.report(apply, pg, adapter=PostgresAdapter())[table]
    assert entry["verdict"] == "widened"
    assert (
        type_identity.accept(apply, pg, table, dry_run=True, adapter=PostgresAdapter())["status"]
        == "already"
    )


# Every kept precision increase, end to end: column -> (before, after, a value before the
# ALTER, a value only the new type holds).
KEPT_PAIRS = {
    "ts6": ("timestamp(3)", "timestamp(6)", "'2024-02-29 23:59:59.999'", "'2024-02-29 23:59:59.999999'"),
    "ts": ("timestamp(3)", "timestamp", "'infinity'", "'-infinity'"),
    "tz6": ("timestamptz(0)", "timestamptz(6)", "'2024-01-02 03:04:05+00'", "'2024-01-02 03:04:05.123456+00'"),
    "tz": ("timestamptz(0)", "timestamptz", "'-infinity'", "'1999-12-31 23:59:59.5+00'"),
    "tm6": ("time(3)", "time(6)", "'23:59:59.999'", "'23:59:59.999999'"),
    "tm": ("time(3)", "time", "'24:00:00'", "'00:00:00.000001'"),
    "a48": ("int4[]", "int8[]", "'{-2147483648,2147483647,NULL}'", "'{9223372036854775807,-9223372036854775808}'"),
    "a24": ("int2[]", "int4[]", "'{-32768,32767,NULL}'", "'{2147483647,-1}'"),
    "a28": ("int2[]", "int8[]", "'{}'", "'{9223372036854775807,NULL}'"),
}  # fmt: skip


# The retypes to text a mirror column already holding the text form keeps (revision 1 holds
# arrays and uuid as text; both revisions hold unconstrained numeric and inet as text).
TEXT_PAIRS = {
    "ia": ("int4[]", "text", "'{1,-2,NULL}'", "'any text'"),
    "ta": ("text[]", "text", """'{"a b",NULL,"x,y"}'""", "'{\"not\",an array'"),
    "n": ("numeric", "text", "'12345678901234567890.123456789012345678901'", "'NaN-ish'"),
    # Wider than DECIMAL's 38 digits, so text in the mirror too: its trailing zeros are kept.
    "nw": ("numeric(50,10)", "text", "'1.5'", "'1.5000000000'"),
    "nf": (
        "numeric(50,10)",
        "text",
        "'1234567890123456789012345678901234567890.0123456789'",
        "'-1234567890123456789012345678901234567890.0123456789'",
    ),
    "u": ("uuid", "text", "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", "'no uuid'"),
}
TEXT_IN_BOTH = ("n", "nw", "nf")


def kept_end_to_end(schema_source, revision, pairs, name, update):  # noqa: F811
    """Mirror a table of `pairs`' old types under `revision`, retype every column at once, then
    write rows only the new types hold and an update: the type identity report says widened,
    apply catches up with no hold, the recorded types are PostgreSQL's, and the mirror equals
    the source."""
    from test_native_types_pg import stamp
    from test_phase2 import assert_mirror_equals_source
    from test_table_hold import add_to_publication, ingest_once

    from cdc_flight.core.actions.membership import add_table

    source, ingest, log, backfill, apply = schema_source
    table = f"{source.schema}.{name}"
    source.execute(
        f"CREATE TABLE {name} (id int PRIMARY KEY, "
        + ", ".join(f"{c} {old}" for c, (old, *_) in pairs.items())
        + ")"
    )
    source.execute(f"ALTER TABLE {name} REPLICA IDENTITY FULL")
    row = ", ".join(before for _, _, before, _ in pairs.values())
    source.execute(f"INSERT INTO {name} VALUES (1, {row})")
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    if revision == "native":
        stamp(log)
        log.forget()
    added = add_table(log, apply, source.con, ingest.publication, table, adapter=PostgresAdapter())
    assert added.status in ("added", "adopted"), added
    backfill.requested_types = "text" if revision == "text" else None
    assert drive(backfill, table, ingest, log).status == "published"
    relation_id, _ = apply.registered(table)
    (mapping,) = apply.execute(
        "SELECT type_mapping FROM {m}apply_state WHERE relation_id=?", [relation_id]
    ).fetchone()
    assert mapping == (NATIVE if revision == "native" else TEXT_TYPES)
    # Every retype at once, then rows that only the new types hold, and an update.
    source.execute(
        f"ALTER TABLE {name} "
        + ", ".join(f"ALTER COLUMN {c} TYPE {new}" for c, (_, new, *_) in pairs.items())
    )
    (entries,) = type_identity.report(apply, source.con, adapter=PostgresAdapter()).values()
    assert {e["column"]: e["verdict"] for e in entries} == dict.fromkeys(pairs, "widened")
    after = ", ".join(value for *_, value in pairs.values())
    source.execute(f"INSERT INTO {name} VALUES (2, {after})")
    source.execute(f"UPDATE {name} SET {update} WHERE id = 1")
    ingest_once(ingest, log)
    assert apply.apply_table(table, "kept").status == "caught_up"
    # Each column's recorded source type is now the source's current one.
    current = dict(
        source.execute(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attnum > 1 AND NOT attisdropped",
            [name],
        )
    )
    kept = {
        c.name: PostgresAdapter().types.source_type_text(c.type_oid, c.typmod)
        for c in apply.state(relation_id)["columns"]
        if c.name in pairs
    }
    assert kept == current
    assert_mirror_equals_source(apply, source, table)


@pytest.mark.postgres
@pytest.mark.parametrize("stores", ["local"], indirect=True)
@pytest.mark.parametrize("revision", ["text", "native"])
def test_every_kept_precision_increase_applies_with_no_hold_and_equal_values(
    stores,
    schema_source,  # noqa: F811
    revision,
):
    kept_end_to_end(schema_source, revision, KEPT_PAIRS, f"t_kept_{revision}", "a48 = '{1,2}'")


@pytest.mark.postgres
@pytest.mark.parametrize("stores", ["local"], indirect=True)
@pytest.mark.parametrize("revision", ["text", "native"])
def test_a_retype_to_text_of_a_column_already_text_applies_with_no_hold(
    stores,
    schema_source,  # noqa: F811
    revision,
):
    """Every one under revision 1; under revision 2 the ones whose mirror column is still
    text (arrays and uuid have native mirror types there, so theirs is a type change)."""
    pairs = TEXT_PAIRS if revision == "text" else {c: TEXT_PAIRS[c] for c in TEXT_IN_BOTH}
    update = "n = '1.0'" if revision == "native" else "ia = 'changed'"
    kept_end_to_end(schema_source, revision, pairs, f"t_text_{revision}", update)


@pytest.mark.postgres
@pytest.mark.parametrize("stores", ["local"], indirect=True)
@pytest.mark.parametrize("revision", ["text", "native"])
def test_an_inet_retyped_to_text_holds(stores, schema_source, revision):  # noqa: F811
    """inet's mirror column holds its text form, but PostgreSQL's retype to text adds a host
    address's mask (192.168.1.5 becomes 192.168.1.5/32): the values changed, so the table holds
    type_changed, under both revisions, and the mirror keeps its old values."""
    from test_native_types_pg import stamp
    from test_table_hold import add_to_publication, ingest_once

    from cdc_flight.core.actions.membership import add_table

    source, ingest, log, backfill, apply = schema_source
    name = f"t_inet_{revision}"
    table = f"{source.schema}.{name}"
    source.execute(f"CREATE TABLE {name} (id int PRIMARY KEY, ip inet)")
    source.execute(f"ALTER TABLE {name} REPLICA IDENTITY FULL")
    source.execute(f"INSERT INTO {name} VALUES (1, '192.168.1.5'), (2, '::1'), (3, '10.0.0.0/8')")
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    if revision == "native":
        stamp(log)
        log.forget()
    added = add_table(log, apply, source.con, ingest.publication, table, adapter=PostgresAdapter())
    assert added.status in ("added", "adopted"), added
    backfill.requested_types = "text" if revision == "text" else None
    assert drive(backfill, table, ingest, log).status == "published"
    m = apply.mirror

    def mirrored():
        return apply.con.execute(
            f'SELECT id, ip FROM {m}."{source.schema}"."{name}" ORDER BY id'
        ).fetchall()

    before = mirrored()
    source.execute(f"ALTER TABLE {name} ALTER COLUMN ip TYPE text")
    assert [r[0] for r in source.execute(f"SELECT ip FROM {name} ORDER BY id")] == [
        "192.168.1.5/32",
        "::1/128",
        "10.0.0.0/8",
    ]
    (entries,) = type_identity.report(apply, source.con, adapter=PostgresAdapter()).values()
    assert [(e["column"], e["verdict"]) for e in entries] == [("ip", "holds")]
    source.execute(f"INSERT INTO {name} VALUES (4, 'after')")
    ingest_once(ingest, log)
    result = apply.apply_table(table, "inet")
    assert result.status == "needs_action", result
    relation_id, _ = apply.registered(table)
    (code,) = apply.execute(
        "SELECT hold_code FROM {m}apply_state WHERE relation_id=?", [relation_id]
    ).fetchone()
    assert code == "type_changed"
    assert mirrored() == before  # nothing past the retype applied


@pytest.mark.parametrize(
    "oid,typmod,text",
    [
        (25, -1, "text"),
        (1043, 10004, "character varying(10000)"),
        (1043, -1, "character varying"),
        (1042, 5, "character(1)"),
        (1700, ((12 << 16) | 2) + 4, "numeric(12,2)"),
        (1700, -1, "numeric"),
        (1700, ((5 << 16) | ((-2) & 0x7FF)) + 4, "numeric(5,-2)"),
        (23, -1, "integer"),
        (20, -1, "bigint"),
        (1184, -1, "timestamp with time zone"),
        (1184, 3, "timestamp(3) with time zone"),
        (1083, 0, "time(0) without time zone"),
        (1007, -1, "integer[]"),
        (1015, 24, "character varying(20)[]"),
        (99999, -1, "oid 99999"),
        (99999, 7, "oid 99999 typmod 7"),
    ],
)
def test_a_source_type_reads_as_postgresql_writes_it(oid, typmod, text):
    from cdc_flight.sources.postgres.types import source_type_text

    assert source_type_text(oid, typmod) == text


def test_a_type_hold_lists_every_retyped_column():
    columns = [Column("id", "BIGINT", INT4, -1), col(TEXT), Column("w", "VARCHAR", TEXT, -1)]
    incoming = {
        "identity": "d",
        "columns": [[1, "id", INT4, -1], [0, "v", VARCHAR, 24], [0, "w", VARCHAR, 9]],
    }
    with pytest.raises(Blocked) as held:
        reconcile(columns, incoming, ("id",), kind="postgres")
    assert held.value.reason.startswith("column 'v' changed type in PostgreSQL")
    assert [c["column"] for c in held.value.diff["changed"]] == ["v", "w"]
    assert held.value.diff["changed"][1]["new"] == "character varying(5)"
