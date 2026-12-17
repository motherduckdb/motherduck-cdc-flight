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
    ],
)
def test_which_source_type_changes_keep_every_value(old, new, kept):
    assert type_kept(col(*old), col(*new)) is kept


def test_reconcile_holds_a_value_changing_retype_and_keeps_a_widening():
    columns = [Column("id", "BIGINT", INT4, -1), col(TEXT)]
    with pytest.raises(Blocked) as held:
        reconcile(columns, descriptor(VARCHAR, 24), ("id",))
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
        reconcile(columns, descriptor(VARCHAR, 24), ("id",), append=True)
    widened = reconcile(
        [Column("id", "BIGINT", INT4, -1), col(VARCHAR, 14)], descriptor(TEXT, -1), ("id",)
    )
    assert widened[1] == col(TEXT)  # persisted: later checks compare with text
    assert reconcile(widened, descriptor(TEXT, -1), ("id",)) == widened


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
    kept = reconcile(columns, descriptor(*new), ("id",), types=types)
    assert kept[1] == Column("v", stored.dtype, *new)
    assert reconcile(kept, descriptor(*new), ("id",), types=types) == kept
    # The reverse (a narrowing) still holds.
    with pytest.raises(Blocked) as held:
        reconcile(
            [columns[0], Column("v", stored.dtype, *new)], descriptor(*old), ("id",), types=types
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
        reconcile(columns, incoming, ("id",))
    assert held.value.reason.startswith("column 'v' changed type in PostgreSQL")
    assert [c["column"] for c in held.value.diff["changed"]] == ["v", "w"]
    assert held.value.diff["changed"][1]["new"] == "character varying(5)"
