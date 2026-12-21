"""Type widening in place (schema_policy.py; dev-docs/apply.md, type widening), on local stores.

A column retyped at the source to a type the mirror column can take with every value kept
(PostgresTypes.widen) changes in place: apply runs ALTER ... SET DATA TYPE in the batch's
transaction, before any write, and records the change. Here:
- the rule (type_widens): what widens, what holds (row 9), key columns;
- both folds across a widening page: the same mirror, the old version's cells cast into the
  new type (the SQL fold hands the page to the Python fold);
- the gate: below SCHEMA_FOLLOW, or with type_widening hold, the change holds as before;
- a key column holds;
- the mirror refusing the change holds retype_failed (the approved text, the error's class);
- the History rows (the mirror's runs and Apply.schema_changes);
- a widening during a backfill generation's catch-up fails the generation.
"""

import itertools

import pgstream
import pytest
from test_sql_fold_e2e import OID, TABLE, Side

from cdc_flight.core.apply.apply import RETYPE_FAILED
from cdc_flight.core.apply.mirror import Column
from cdc_flight.core.ops import releases
from cdc_flight.sources.postgres.types import type_widens

INT2, INT4, INT8, NUMERIC, TEXT, VARCHAR = 21, 23, 20, 1700, 25, 1043
DATE, TIMESTAMP, TIMESTAMPTZ, FLOAT8, BYTEA, UUID, BOOL = 1082, 1114, 1184, 701, 17, 2950, 16


def numeric(precision, scale):
    return ((precision << 16) | scale) + 4


def col(oid, typmod=-1, dtype=None, name="v"):
    from cdc_flight.sources.postgres.types import duck_type

    return Column(name, dtype or duck_type(oid, typmod, 2), oid, typmod)


# The rule ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "old,new,widens",
    [
        ((NUMERIC, numeric(10, 2)), (NUMERIC, numeric(12, 2)), True),
        ((NUMERIC, numeric(10, 2)), (NUMERIC, numeric(12, 4)), True),
        ((NUMERIC, numeric(10, 2)), (NUMERIC, numeric(38, 20)), True),
        ((NUMERIC, numeric(10, 2)), (NUMERIC, numeric(10, 3)), False),  # fewer whole digits
        ((NUMERIC, numeric(10, 4)), (NUMERIC, numeric(12, 2)), False),  # scale down rounds
        ((NUMERIC, numeric(10, 2)), (NUMERIC, -1), True),  # unconstrained: VARCHAR
        ((INT2, -1), (NUMERIC, numeric(5, 0)), True),
        ((INT4, -1), (NUMERIC, numeric(12, 2)), True),
        ((INT4, -1), (NUMERIC, numeric(9, 0)), False),  # 2147483647 doesn't fit
        ((INT8, -1), (NUMERIC, numeric(19, 0)), True),
        ((INT8, -1), (NUMERIC, numeric(20, 2)), False),
        ((INT8, -1), (NUMERIC, -1), True),
        ((INT2, -1), (NUMERIC, -1), True),
        ((DATE, -1), (TIMESTAMP, -1), True),
        ((DATE, -1), (TIMESTAMPTZ, -1), False),  # depends on the ALTER's TimeZone
        ((INT4, -1), (TEXT, -1), True),
        ((NUMERIC, numeric(10, 2)), (TEXT, -1), True),
        ((BOOL, -1), (VARCHAR, -1), True),  # unlimited varchar
        ((BOOL, -1), (VARCHAR, 14), False),  # a limited varchar: not on the list
        ((UUID, -1), (TEXT, -1), True),  # revision 2: UUID to VARCHAR
        ((DATE, -1), (TEXT, -1), False),  # its text depends on DateStyle
        # inet's retype to text adds a host address's mask; its mirror is VARCHAR anyway.
        ((869, -1), (TEXT, -1), False),
        ((869, -1, "INET"), (TEXT, -1), False),  # even if its mirror type differed
        ((TIMESTAMP, -1), (TEXT, -1), False),
        ((FLOAT8, -1), (TEXT, -1), False),  # NaN against nan
        ((BYTEA, -1), (TEXT, -1), False),
        ((1007, -1), (TEXT, -1), False),  # a revision-2 array's text differs
        ((TEXT, -1), (INT4, -1), False),  # a narrowing
    ],
)
def test_which_mirror_type_changes_widen_in_place(old, new, widens):
    o, n = col(*old), col(*new)
    assert type_widens(o, n) == (n.dtype if widens else None)
    assert type_widens(o, n, key=True) is None  # never a key column


def test_a_change_that_keeps_the_mirror_type_is_not_a_widening():
    # uuid -> text under revision 1 is VARCHAR -> VARCHAR: type_kept's question, not this one.
    assert type_widens(col(UUID, dtype="VARCHAR"), col(TEXT)) is None


# Local apply ----------------------------------------------------------------------------

LAYOUT = dict(
    identity="f",
    keys=("id",),
    columns=((1, "id", TEXT, -1), (0, "a", NUMERIC, numeric(10, 2)), (0, "b", TEXT, -1)),
)
WIDER = ((1, "id", TEXT, -1), (0, "a", NUMERIC, numeric(12, 4)), (0, "b", TEXT, -1))
LSN = itertools.count(100, 10)


def follow(log):
    """Every log reader at SCHEMA_FOLLOW, as a build that follows schema changes records it."""
    for command in releases.LOG_READERS:
        log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard,not_deployed_by=NULL,not_deployed_at=NULL",
            [command, releases.SCHEMA_FOLLOW],
        )


def commit(side, *messages):
    lsn = next(LSN)
    side.feed(
        [
            pgstream.begin(lsn, -5 + lsn * 1_000_003, 7),
            *messages,
            pgstream.commit(lsn, lsn + 5, lsn * 1_000_003 + 7),
        ]
    )


def I(*cells):  # noqa: E743
    return pgstream.insert(OID, cells)


def relation(columns):
    return pgstream.relation(OID, "public", "items", "f", columns)


@pytest.fixture
def sides(tmp_path):
    made = []

    def make(fold="python", *, open_gate=True, tag=None, layout=LAYOUT, **apply_options):
        path = tmp_path / str(len(made))
        path.mkdir()
        side = Side(
            path,
            tag or fold[0],
            fold,
            layout,
            max_commits=1,
            apply_options=dict(apply_options),
        )
        if open_gate:
            follow(side.log)
        made.append(side)
        return side

    yield make
    for side in made:
        side.con.close()


def apply(side):
    return list(side.apply.run(tables=(TABLE,), run_id=f"run{next(LSN)}"))


def mirror_type(side, column="a"):
    return side.con.execute(
        "SELECT data_type FROM duckdb_columns() WHERE database_name=? AND table_name='items' "
        "AND column_name=?",
        [side.config.mirror_database, column],
    ).fetchone()[0]


def rows(side):
    m = side.apply.mirror
    return side.con.execute(f"SELECT id,a::VARCHAR,b FROM {m}.public.items ORDER BY id").fetchall()


def state(side):
    m = side.apply.mirror
    return side.con.execute(
        f"SELECT state,hold_code,detail FROM {m}._cdc.apply_state WHERE table_name='items'"
    ).fetchone()


def widen_script(side):
    """Rows under numeric(10,2), then one batch whose page spans the old version (an insert),
    the widening, and rows only the new type holds."""
    commit(side, I("1", "1.50", "x"), I("2", "-2.25", "y"))
    assert [r.status for r in apply(side)] == ["caught_up"]
    commit(side, I("3", "3.10", "before"))  # the old version, in the widening batch
    commit(side, relation(WIDER), I("4", "12345678.1234", "after"))
    return apply(side)


@pytest.mark.parametrize("fold", ["python", "sql"])
def test_a_widening_changes_the_mirror_column_in_place_with_its_values(sides, fold):
    side = sides(fold)
    results = widen_script(side)
    assert [r.status for r in results] == ["caught_up"], results
    assert mirror_type(side) == "DECIMAL(12,4)"
    assert rows(side) == [
        ("1", "1.5000", "x"),
        ("2", "-2.2500", "y"),
        ("3", "3.1000", "before"),
        ("4", "12345678.1234", "after"),
    ]
    assert state(side)[:2] == ("live", None)
    # The stored column is the new source type, so the next batch compares with it.
    commit(side, I("5", "5.0001", "next"))
    assert [r.status for r in apply(side)] == ["caught_up"]
    assert rows(side)[-1] == ("5", "5.0001", "next")


def test_both_folds_reach_the_same_mirror_across_the_widening(sides):
    python, sql = sides("python"), sides("sql")
    for side in (python, sql):
        widen_script(side)
    assert rows(python) == rows(sql)
    assert mirror_type(python) == mirror_type(sql) == "DECIMAL(12,4)"
    # The SQL fold hands the widening page to the Python fold (two layouts in one page).
    assert any(k.startswith("fallback:") for k in sql.apply.fold_stats), sql.apply.fold_stats


def test_the_change_is_recorded_for_history(sides):
    side = sides()
    widen_script(side)
    m = side.apply.mirror
    (detail,) = side.con.execute(
        f"SELECT detail FROM {m}._cdc.runs WHERE status='column_retyped'"
    ).fetchone()
    assert detail == (
        "column 'a' (type changed from numeric(10,2) to numeric(12,4) in the source table): "
        "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,4) in place; its "
        "values are kept. No resync needed."
    )
    (change,) = side.apply.schema_changes
    assert change == dict(
        relation_id=change["relation_id"],
        table_name="public.items",
        run_id=change["run_id"],
        code="column_retyped",
        column_name="a",
        detail="type changed from numeric(10,2) to numeric(12,4) in the source table",
        effect=(
            "the replica table's column changed from DECIMAL(10,2) to DECIMAL(12,4) in place; "
            "its values are kept. No resync needed."
        ),
    )


@pytest.mark.parametrize(
    "options,open_gate",
    [({}, False), ({"type_widening": "hold"}, True)],
    ids=["below-the-level", "type_widening-hold"],
)
def test_below_the_level_or_with_hold_the_change_holds_as_before(sides, options, open_gate):
    side = sides(open_gate=open_gate, **options)
    results = widen_script(side)
    assert results[0].status == "needs_action"
    assert state(side)[:2] == ("needs_action", "schema_changed")
    assert "column 'a' changed type" in state(side)[2]
    assert mirror_type(side) == "DECIMAL(10,2)"
    assert rows(side)[-1] == ("3", "3.10", "before")  # the earlier transaction applied
    assert side.apply.schema_changes == []


INT_KEY = dict(
    identity="f",
    keys=("id",),
    columns=((1, "id", INT4, -1), (0, "a", NUMERIC, numeric(10, 2)), (0, "b", TEXT, -1)),
)


def test_a_key_column_holds(sides):
    """An integer key retyped to a numeric that holds it would widen, but never a key column:
    DuckDB refuses to retype one, so the table holds as before (then the "Resync" action)."""
    side = sides(layout=INT_KEY)
    commit(side, I("1", "1.50", "x"))
    apply(side)
    wider_key = (
        (1, "id", NUMERIC, numeric(12, 0)),
        (0, "a", NUMERIC, numeric(10, 2)),
        (0, "b", TEXT, -1),
    )
    commit(side, relation(wider_key), I("2", "2.00", "y"))
    assert [r.status for r in apply(side)] == ["needs_action"]
    assert state(side)[:2] == ("needs_action", "schema_changed")
    assert "column 'id' changed type" in state(side)[2]


def test_the_mirror_refusing_the_change_holds_retype_failed(sides):
    side = sides()
    commit(side, I("1", "1.50", "x"))
    apply(side)
    m = side.apply.mirror
    # Something that depends on the column: DuckDB won't retype an indexed column.
    side.con.execute(f"CREATE INDEX items_a ON {m}.public.items (a)")
    commit(side, relation(WIDER), I("2", "2.5", "y"))
    results = apply(side)
    assert results[0].status == "needs_action"
    held, code, detail = state(side)
    assert (held, code) == ("needs_action", "retype_failed")
    error = detail[detail.index("in place (") + len("in place (") : detail.index("). Remove")]
    assert detail == RETYPE_FAILED.format(
        column="a", old="numeric(10,2)", new="numeric(12,4)", error=error
    )
    assert error.endswith(("Exception", "Error")) and " " not in error  # the class, no message
    assert mirror_type(side) == "DECIMAL(10,2)"  # rolled back with the batch
    assert side.apply.schema_changes == []
    # Remove what depends on it, then retry: the widening applies.
    side.con.execute(f"DROP INDEX {m}.public.items_a")
    relation_id, _ = side.apply.registered(TABLE)
    side.apply.execute(
        "UPDATE {m}apply_state SET state='live',hold_code=NULL,detail=NULL WHERE relation_id=?",
        [relation_id],
    )
    assert [r.status for r in apply(side)] == ["caught_up"]
    assert mirror_type(side) == "DECIMAL(12,4)" and rows(side)[-1] == ("2", "2.5000", "y")


def test_a_crash_after_the_alter_rolls_it_back_with_the_batch(sides):
    """The ALTER, the MERGE and the checkpoint are one transaction: a failure before the commit
    leaves the mirror column's old type and the old checkpoint, and the retry widens."""
    side = sides()
    commit(side, I("1", "1.50", "x"))
    apply(side)
    commit(side, relation(WIDER), I("2", "2.5", "y"))

    def crash(stage):
        if stage == "after_merge":
            raise RuntimeError("crash before the commit")

    with pytest.raises(RuntimeError, match="crash before the commit"):
        list(side.apply.run(tables=(TABLE,), run_id="crash", fault=crash))
    assert mirror_type(side) == "DECIMAL(10,2)" and rows(side) == [("1", "1.50", "x")]
    assert side.apply.schema_changes == []  # nothing committed, nothing recorded
    assert [r.status for r in apply(side)] == ["caught_up"]
    assert mirror_type(side) == "DECIMAL(12,4)"
    assert rows(side) == [("1", "1.5000", "x"), ("2", "2.5000", "y")]
    assert [c["code"] for c in side.apply.schema_changes] == ["column_retyped"]


def test_todays_column_audit_rows_are_schema_changes_too(sides):
    """A column remove mode drops (column_removed) reaches cdc_ops.schema_changes with
    today's texts, as do column_renamed and column_readded; column_excluded doesn't."""
    from cdc_flight.core.apply.apply import SCHEMA_CHANGE_CODES

    assert SCHEMA_CHANGE_CODES == {
        "column_retyped",
        "column_renamed",
        "column_readded",
        "column_removed",
    }
    side = sides(dropped_columns="remove")
    commit(side, I("1", "1.50", "x"))
    apply(side)
    commit(side, relation(LAYOUT["columns"][:2]), I("2", "2.00"))
    assert [r.status for r in apply(side)] == ["caught_up"]
    (change,) = side.apply.schema_changes
    assert (change["code"], change["column_name"], change["effect"]) == (
        "column_removed",
        "b",
        "removed from the replica table",
    )
    assert change["detail"] == "dropped at the source"


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_an_insert_only_table_never_widens(stores):
    """An insert-only (append) table's write has no ALTER (append_apply reconciles without
    widen), so a widening holds as before, the gate open and type_widening in_place."""
    from test_apply2 import OTHER
    from test_keyless_append import append_env, apply, ins

    env = append_env(stores)
    follow(env.log)
    as_int = ((1, "id", TEXT, -1), (0, "v", INT4, -1))
    env.commit(pgstream.relation(OTHER, "public", "others", "f", as_int), ins("1", "5"))
    assert apply(env).status == "caught_up"
    as_numeric = ((1, "id", TEXT, -1), (0, "v", NUMERIC, numeric(12, 2)))
    env.commit(pgstream.relation(OTHER, "public", "others", "f", as_numeric), ins("2", "6.50"))
    held = apply(env)
    assert held.status == "needs_action"
    assert "column 'v' changed type" in held.detail
    code = env.store.con.execute(
        f"SELECT hold_code FROM {env.apply.mirror}._cdc.apply_state WHERE relation_id=?",
        [OTHER],
    ).fetchone()[0]
    assert code == "schema_changed"


def test_an_inet_retyped_to_text_holds_with_the_gate_open(sides):
    """inet to text is not a widening (its retype adds a host address's mask): with every log
    reader at SCHEMA_FOLLOW and type_widening in_place, the table still holds type_changed."""
    inet = dict(
        identity="f",
        keys=("id",),
        columns=((1, "id", TEXT, -1), (0, "a", 869, -1), (0, "b", TEXT, -1)),
    )
    side = sides(layout=inet)
    commit(side, I("1", "192.168.1.5", "x"))
    assert [r.status for r in apply(side)] == ["caught_up"]
    as_text = ((1, "id", TEXT, -1), (0, "a", TEXT, -1), (0, "b", TEXT, -1))
    commit(side, relation(as_text), I("2", "192.168.1.6/32", "y"))
    assert [r.status for r in apply(side)] == ["needs_action"]
    assert state(side)[:2] == ("needs_action", "type_changed")
    assert side.apply.schema_changes == []


def test_the_approved_texts():
    assert RETYPE_FAILED.format(
        column="c", old="numeric(10,2)", new="numeric(12,2)", error="ConversionException"
    ) == (
        "Column 'c' changed type in the source table from numeric(10,2) to numeric(12,2), but "
        "the replica table couldn't change it in place (ConversionException). Remove what "
        "depends on the column, or change the table's type widening to hold (ask the agent), "
        'then use the "Retry" action; or use the "Resync" action.'
    )
    from cdc_flight import alert_rules
    from cdc_flight.core.ops.hold_codes import HOLD_CODES

    assert "retype_failed" in HOLD_CODES
    assert alert_rules.HOLD_NEXT["retype_failed"] == (
        "remove what depends on the column, or change the table's type widening to hold, then "
        'the "Retry" action; or the "Resync" action'
    )


# A widening during a backfill generation's catch-up, against real PostgreSQL ------------------

from test_backfill import drive  # noqa: E402
from test_schema_cases import schema_source  # noqa: E402,F401


@pytest.mark.postgres
@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_widening_during_catch_up_fails_the_generation_and_a_resync_takes_the_new_type(
    stores,
    schema_source,  # noqa: F811
):
    """A generation never widens in place (staging has its own column list): the generation
    fails, as a drop does, and the retried resync snapshots the new schema. Every log reader
    at SCHEMA_FOLLOW, so apply itself would follow it."""
    from test_table_hold import add_to_publication, ingest_once

    from cdc_flight.core.actions.membership import add_table
    from cdc_flight.sources.postgres.adapter import PostgresAdapter

    source, ingest, log, backfill, apply = schema_source
    name = "t_widen_catchup"
    table = f"{source.schema}.{name}"
    source.execute(f"CREATE TABLE {name} (id int PRIMARY KEY, a numeric(10,2))")
    source.execute(f"ALTER TABLE {name} REPLICA IDENTITY FULL")
    source.execute(f"INSERT INTO {name} SELECT i, i + 0.25 FROM generate_series(1,5) i")
    add_to_publication(source, ingest, name)
    ingest_once(ingest, log)
    follow(log)
    added = add_table(log, apply, source.con, ingest.publication, table, adapter=PostgresAdapter())
    assert added.status in ("added", "adopted"), added
    widened = []

    def between(result):
        # Once the snapshot is read, before catch-up: the widening and a row only it holds.
        if result.status in ("waiting_for_marker", "waiting_for_ingest") and not widened:
            source.execute(f"ALTER TABLE {name} ALTER COLUMN a TYPE numeric(12,4)")
            source.execute(f"INSERT INTO {name} VALUES (6, 12345678.1234)")
            widened.append(result.status)

    failed = drive(backfill, table, ingest, log, between=between)
    assert widened, "the generation never reached catch-up"
    # Backfill's source check (verify_source) sees the column's type change against the
    # generation's own list before any page folds; a page that got there would refuse it too
    # (reconcile without widen), so either way the generation fails.
    assert failed.status == "failed", failed
    assert failed.detail == "source schema changed during backfill: column 'a'"
    relation_id, _ = backfill.registered(table)
    assert backfill.active(relation_id) is None
    # The retried resync snapshots the new schema and publishes it.
    published = drive(backfill, table, ingest, log)
    assert published.status == "published", published
    m = apply.mirror
    (dtype,) = apply.con.execute(
        "SELECT data_type FROM duckdb_columns() WHERE database_name=? AND table_name=? "
        "AND column_name='a'",
        [apply.config.mirror_database, name],
    ).fetchone()
    assert dtype == "DECIMAL(12,4)"
    values = apply.con.execute(
        f'SELECT id, a::VARCHAR FROM {m}."{source.schema}"."{name}" ORDER BY id'
    ).fetchall()
    assert values[0] == (1, "1.2500") and values[-1] == (6, "12345678.1234")


# Through apply's own connection and guard, on either store (the remote evidence) -------------


def test_a_widening_commits_with_its_batch_in_one_transaction(stores, tmp_path):
    """On the store apply really writes (MotherDuck in md_suite): one batch's ALTER ... SET
    DATA TYPE, its MERGE and the checkpoint commit together, or not at all, through apply's
    own connection and guard.
    - A crash after the ALTER and the MERGE, before the commit: the old type, no batch row,
      the stored columns unchanged.
    - The mirror refusing the ALTER (an index on the column): retype_failed, and the same.
    - Then the batch applies: the new type, the old version's rows cast into it."""
    import json

    from test_phase2 import ITEMS, Harness, numeric, relation_message

    h = Harness(stores, tmp_path)
    follow(h.log)
    w = h.wire
    h.ingest(
        w.txn(
            relation_message(1, "items", ITEMS),
            *[w.insert(1, (str(i), f"v{i}", "t", f"{i}.50")) for i in range(1, 4)],
        )
    )
    assert h.run("items").status == "caught_up"
    wider = [*ITEMS[:3], (1, "amount", NUMERIC, numeric(12, 4))]
    h.ingest(
        w.txn(w.insert(1, ("4", "v4", "t", "4.25"))),  # the old version, in the same batch
        w.txn(relation_message(1, "items", wider), w.insert(1, ("5", "v5", "t", "12345678.1234"))),
    )
    m = h.apply.mirror
    relation_id, _ = h.apply.registered("public.items")

    def amount_type():
        return h.store.con.execute(
            "SELECT data_type FROM duckdb_columns() WHERE database_name=? AND table_name='items' "
            "AND column_name='amount'",
            [h.config.mirror_database],
        ).fetchone()[0]

    def stored_columns():
        return json.loads(
            h.store.con.execute(
                f"SELECT columns FROM {m}._cdc.apply_state WHERE relation_id=?", [relation_id]
            ).fetchone()[0]
        )

    before = stored_columns()
    untouched = [(1, "1.50"), (2, "2.50"), (3, "3.50")]

    def crash(stage):
        if stage == "after_merge":
            raise RuntimeError("crash before the commit")

    with pytest.raises(RuntimeError, match="crash before the commit"):
        h.run("items", fault=crash)
    assert amount_type() == "DECIMAL(10,2)"
    assert h.rows("items", "id, amount::VARCHAR") == untouched
    assert stored_columns() == before and h.state("items")[0] == "live"

    h.store.con.execute(f"CREATE INDEX items_amount ON {m}.public.items (amount)")
    held = h.run("items")
    assert held.status == "needs_action"
    code = h.store.con.execute(
        f"SELECT hold_code FROM {m}._cdc.apply_state WHERE relation_id=?", [relation_id]
    ).fetchone()[0]
    assert code == "retype_failed"
    assert amount_type() == "DECIMAL(10,2)"
    assert h.rows("items", "id, amount::VARCHAR") == untouched
    assert stored_columns() == before
    assert h.apply.schema_changes == []

    h.store.con.execute(f"DROP INDEX {m}.public.items_amount")
    h.store.con.execute(
        f"UPDATE {m}._cdc.apply_state SET state='live',hold_code=NULL,detail=NULL,"
        "blocked_commit_lsn=NULL WHERE relation_id=?",
        [relation_id],
    )
    result = h.run("items")
    assert result.status == "caught_up", result
    assert amount_type() == "DECIMAL(12,4)"
    assert h.rows("items", "id, amount::VARCHAR") == [
        (1, "1.5000"),
        (2, "2.5000"),
        (3, "3.5000"),
        (4, "4.2500"),
        (5, "12345678.1234"),
    ]
    assert h.state("items")[0] == "live"
    (amount,) = [c for c in stored_columns() if c[0] == "amount"]
    assert amount == ["amount", "DECIMAL(12,4)", NUMERIC, numeric(12, 4)]  # the new source type
    assert [c["code"] for c in h.apply.schema_changes] == ["column_retyped"]


# A BC date widened to timestamp, against real PostgreSQL (and MotherDuck as a single node) ---


@pytest.mark.postgres
@pytest.mark.parametrize("native", [False, True], ids=["rev1", "rev2"])
def test_a_bc_date_widened_to_timestamp_keeps_its_value(schema_source, native):  # noqa: F811
    """date -> timestamp in place on a mirror holding BC dates (stored as their astronomical
    year, dev-docs/apply.md): the ALTER's cast keeps every BC date, 1 BC's leap day and
    +-infinity, as PostgreSQL's own date::timestamp does; a BC timestamp written after it
    lands too. Both type mapping revisions."""
    from psycopg2 import sql
    from test_bc_era import create, mirror, mirror_text, source_text

    from cdc_flight.core.log.ingest import run_once
    from cdc_flight.sources.postgres.adapter import PostgresAdapter

    source, ingest, log, backfill, apply = schema_source
    name = f"bc_widen_{'n' if native else 't'}"
    dates = [
        "2024-02-29",
        "0044-03-15 BC",
        "0001-02-29 BC",  # 1 BC (year 0) is a leap year
        "0001-01-01 BC",
        "4713-01-01 BC",
        "infinity",
        "-infinity",
    ]
    create(source, name, "date", False, dates)
    table, result = mirror(schema_source, name, native)
    assert result.status == "published", result
    assert mirror_text(apply, table, "date") == source_text(source, table, "date")
    follow(log)
    ident = sql.Identifier(name)
    source.execute(sql.SQL("ALTER TABLE {} ALTER COLUMN v TYPE timestamp").format(ident))
    later = ["0044-03-15 12:00:00.5 BC", "2024-03-01 00:00:00"]
    for i, value in enumerate(later, len(dates) + 1):
        source.execute(sql.SQL("INSERT INTO {} VALUES (%s, %s)").format(ident), [i, value])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    applied = apply.apply_table(table, "widen")
    assert applied.status == "caught_up", applied
    state = apply.state(apply.registered(table)[0])
    assert state["state"] == "live", state
    (dtype,) = [c.dtype for c in state["columns"] if c.name == "v"]
    assert dtype == "TIMESTAMP"
    assert mirror_text(apply, table, "timestamp") == source_text(source, table, "timestamp")
    assert len(mirror_text(apply, table, "timestamp")) == len(dates) + len(later)
