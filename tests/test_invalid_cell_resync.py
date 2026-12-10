"""A resync clears an invalid-cell hold, keyed and insert-only, on real PostgreSQL (R4, R3b).

PostgreSQL never omits a change, so the hold is written by ingest's own code
(IngestLog2._write_invalid_holds) from an event placed as the spool would record it: the
change's unit start, its ordinal and its commit. The source row is valid in PostgreSQL, so the
resync's mirror then equals the source: the change the hold stood for is recovered.
- keyed: apply holds needs_resync, naming the column; a second invalid change before the resync
  writes nothing (R3a); the resync publishes and apply catches up; an invalid change after the
  resync's snapshot is a new hold (R3b).
- insert-only: the same hold, and a new snapshot generation clears it.
"""

from types import SimpleNamespace

import pytest
from psycopg2 import sql
from test_append_snapshot import _drive, _mirror_rows, _setup, _source_rows
from test_backfill import drive
from test_schema_cases import resync, schema_source  # noqa: F401 (fixture)
from test_table_hold import ingest_once

from cdc_flight.core.backfill import table_actions as ta

PG = pytest.mark.postgres
FIX = "Fix the value at the source first: a resync fails while it's still there."


def write_hold(log, relation_id, column, unit, commit, code="zero_date"):
    """Ingest's write of one spool event, in an append whose chunks reach past it."""
    log.acquire("test")
    try:
        with log.transaction():
            log._spool = None
            log.invalid_pending = ((log.epoch, relation_id, column, code, unit, 0, commit),)
            chunk = SimpleNamespace(epoch=log.epoch, unit_start_lsn=unit, first_frame=0, count=1)
            log._write_invalid_holds([chunk])
    finally:
        log.release()


def holds(log, relation_id):
    return log.execute(
        "SELECT version,reason,detail,cut_lsn,new_from_lsn FROM {s}key_changes "
        "WHERE relation_id=? AND reason IS NOT NULL ORDER BY version",
        [relation_id],
    ).fetchall()


def insert_then_ingest(source, ingest, log, name, values):
    """(the unit start before it, the position after it): the commit lies between."""
    unit = log.checkpoint()
    source.execute(
        sql.SQL("INSERT INTO {} VALUES ({})").format(
            sql.Identifier(name), sql.SQL(",").join(sql.Placeholder() * len(values))
        ),
        list(values),
    )
    ingest_once(ingest, log)
    return unit, log.checkpoint()


@PG
def test_a_resync_clears_a_keyed_tables_hold_and_a_later_change_holds_again(schema_source):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    name = "t_default"
    table = f"{source.schema}.{name}"
    assert drive(backfill, table, ingest, log).status == "published"
    ingest_once(ingest, log)
    assert apply.apply_table(table, "a0").status == "caught_up"
    relation_id = apply.registered(table)[0]
    unit, commit = insert_then_ingest(source, ingest, log, name, (100, "x", 1))
    write_hold(log, relation_id, "a", unit, commit)
    unit2, commit2 = insert_then_ingest(source, ingest, log, name, (101, "y", 2))
    write_hold(log, relation_id, "a", unit2, commit2)
    ((version, reason, detail, cut, new_from),) = holds(log, relation_id)  # R3(a)
    assert (reason, detail, cut, new_from) == ("zero_date", "a", unit, commit)
    result = apply.apply_table(table, "a1")
    assert result.status == "needs_resync", result
    assert ": a holds " in result.detail and result.detail.endswith(FIX)
    resync(source, ingest, log, backfill, apply, table)  # the mirror equals the source again
    unit3, commit3 = insert_then_ingest(source, ingest, log, name, (102, "z", 3))
    write_hold(log, relation_id, "a", unit3, commit3, "undecodable_text")
    assert [(r[0], r[1]) for r in holds(log, relation_id)] == [
        (version, "zero_date"),
        (version + 1, "undecodable_text"),
    ]  # R3(b)
    assert apply.apply_table(table, "a2").status == "needs_resync"


@PG
def test_a_new_snapshot_clears_an_insert_only_tables_hold(schema_source):  # noqa: F811
    source, ingest, log, snap, apply, table = _setup(schema_source, name="t_ic")
    name = table.split(".")[1]
    assert ta.start_from_log(apply, table, run_id="s", actor="t").status == "done"
    relation_id = snap.registered(table, append_ok=True)[0]
    unit, commit = insert_then_ingest(source, ingest, log, name, ("x", 9))
    write_hold(log, relation_id, "msg", unit, commit)
    ((_, reason, detail, _, _),) = holds(log, relation_id)
    assert (reason, detail) == ("zero_date", "msg")
    result = apply.apply_table(table, "a1")
    assert result.status == "needs_resync", result
    assert ": msg holds " in result.detail
    result = _drive(snap, table, ingest, log)
    assert result.status == "published", result
    ingest_once(ingest, log)
    assert apply.apply_table(table, "a2").status == "caught_up"
    assert _mirror_rows(apply, table) == _source_rows(source, name)


@PG
def test_an_invalid_change_during_a_resync_never_publishes_a_clean_mirror(schema_source):  # noqa: F811
    """B1: an invalid change after the resync's snapshot and before its publication. The table
    pin is still the old generation's, so only the running generation's pin makes ingest write
    the hold; the resync then fails, or publishes into a table that's still held. Never a
    mirror that silently lacks the change."""
    source, ingest, log, backfill, apply = schema_source
    name = "t_default"
    table = f"{source.schema}.{name}"
    assert drive(backfill, table, ingest, log).status == "published"
    ingest_once(ingest, log)
    assert apply.apply_table(table, "a0").status == "caught_up"
    relation_id = apply.registered(table)[0]
    unit, commit = insert_then_ingest(source, ingest, log, name, (100, "x", 1))
    write_hold(log, relation_id, "a", unit, commit)
    assert apply.apply_table(table, "a1").status == "needs_resync"
    placed = []

    def mid_resync(result):
        running = log.execute(
            "SELECT count(*) FROM {s}retention_pins WHERE kind='generation' AND relation_id=?",
            [relation_id],
        ).fetchone()[0]
        if not placed and running:  # registered: its snapshot predates what commits now
            placed.append(insert_then_ingest(source, ingest, log, name, (101, "y", 2)))
            write_hold(log, relation_id, "a", *placed[0])

    result = drive(backfill, table, ingest, log, between=mid_resync)
    assert placed, "the test needs a running generation to place the change in"
    assert len(holds(log, relation_id)) == 2
    ingest_once(ingest, log)
    after = apply.apply_table(table, "a2")
    assert result.status == "failed" or after.status == "needs_resync", (result, after)
