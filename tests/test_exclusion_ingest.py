"""Column exclusion at ingest, end to end on PostgreSQL (exclusion.py; dev-docs/log-format.md,
format 3): a real ingest run on a format-3 store.

- a configured list activates only once every log reader records EXCLUSION, at a unit
  start: the frames hold EXCLUDED cells, no excluded value is stored anywhere, the change
  is recorded (configured), the descriptor's set is stored, and min_reader becomes 4;
- an active exclusion keeps applying after the levels fall back;
- a rename of the excluded column fails the strict check: every non-key column is
  excluded from that Relation message on, the change is recorded (unverified) and the
  table holds (a reasoned catalog hold, like the catalog checks');
- an older build (min_reader 3) refuses the store;
- below the level nothing activates (the control: the value is stored).
"""

import json

import pytest
from test_backfill2_pg import populated2  # noqa: F401 (fixture)

from cdc_flight import exclusion as ex
from cdc_flight.ingest import run_once
from cdc_flight.mirror import FORMAT3
from cdc_flight.releases import LOG_READERS

SECRET = "SECRET-91c4"


def stamp(log, level):
    for command in LOG_READERS:
        log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard",
            [command, level],
        )


def configure(log, source, table, names):
    """What the "Change excluded columns" action will record: the list and its baseline."""
    schema, name = table.split(".")
    oid = source.execute(
        "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=%s AND c.relname=%s",
        [schema, name],
    )[0][0]
    live = source.execute(
        "SELECT attnum,attname,atttypid FROM pg_attribute WHERE attrelid=%s AND attnum>0 "
        "AND NOT attisdropped AND attgenerated='' ORDER BY attnum",
        [oid],
    )
    relnatts = source.execute("SELECT relnatts FROM pg_class WHERE oid=%s", [oid])[0][0]
    baseline = ex.Baseline(
        tuple(a for a, _, _ in live),
        tuple(n for _, n, _ in live),
        tuple(t for _, _, t in live),
        relnatts,
    )
    state = ex.Exclusion(frozenset(names), frozenset(a for a, n, _ in live if n in names), baseline)
    with log.transaction():
        ex.ensure_objects(log.execute)
    log.execute(
        "UPDATE {s}tables SET excluded_columns=?,exclusion_baseline=? WHERE relation_id=?",
        [state.to_json(), baseline.to_json(), oid],
    )
    log.forget()
    return oid


def stored_anywhere(log, text):
    """Rows of any frames day table, any ledger or descriptor table, holding `text`."""
    tables = [
        t
        for (t,) in log.execute(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name=?", [log.config.source_id]
        ).fetchall()
    ]
    hits = 0
    for table in tables:
        hits += log.execute(
            f"SELECT count(*) FROM {{s}}{table} t WHERE to_json(t)::VARCHAR LIKE ?", [f"%{text}%"]
        ).fetchone()[0]
    return hits


def changes(log, oid):
    return log.execute(
        "SELECT names,reason FROM {s}exclusion_changes WHERE relation_id=? "
        "ORDER BY unit_start_lsn,frame_ordinal",
        [oid],
    ).fetchall()


def min_reader(log):
    return log.execute("SELECT min_reader FROM {s}protocol_v2").fetchone()[0]


@pytest.mark.postgres
def test_an_exclusion_activates_redacts_and_widens_on_a_rename(stores, populated2):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, ex.EXCLUSION)
    source.execute("INSERT INTO big VALUES (900001, 'before', NULL)")
    assert run_once(ingest, log).status == "drained"
    assert log.config.format_version == 3  # cut over (levels >= 5)
    oid = configure(log, source, big, {"v"})
    source.execute("INSERT INTO big VALUES (900002, %s, 'n')", [SECRET])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) == 0
    assert changes(log, oid) == [('["v"]', "configured")]
    assert min_reader(log) == ex.EXCLUSION_READER
    assert log.execute("SELECT count(*) FROM {s}descriptor_exclusions_v3").fetchone()[0] >= 1
    # The levels fall back: an active exclusion still applies.
    stamp(log, FORMAT3)
    source.execute("INSERT INTO big VALUES (900003, %s, 'n')", [SECRET + "-2"])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) == 0
    # A rename of the excluded column: every non-key column hidden, the table held.
    source.execute("ALTER TABLE big RENAME COLUMN v TO v_old")
    source.execute("INSERT INTO big VALUES (900004, %s, %s)", [SECRET + "-3", SECRET + "-4"])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) == 0
    last = changes(log, oid)[-1]
    assert last[1] == ex.UNVERIFIED and set(json.loads(last[0])) >= {"v_old", "note"}
    # Held like a catalog signal: queued with its reason, then a reasoned key change.
    held = log.execute(
        "SELECT (SELECT list(reason) FROM {s}key_changes WHERE relation_id=$1),"
        "(SELECT catalog_state FROM {s}tables WHERE relation_id=$1),"
        "(SELECT pending_keys_v2 FROM {s}tables WHERE relation_id=$1)",
        [oid],
    ).fetchone()
    reasons = set(held[0] or ()) | {json.loads(held[1] or "{}").get("reason")}
    assert ex.UNVERIFIED in reasons, held


@pytest.mark.postgres
def test_below_the_level_nothing_activates(stores, populated2):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, FORMAT3)  # cut over, but not EXCLUSION
    source.execute("INSERT INTO big VALUES (900001, 'before', NULL)")
    assert run_once(ingest, log).status == "drained"
    oid = configure(log, source, big, {"v"})
    source.execute("INSERT INTO big VALUES (900002, %s, 'n')", [SECRET])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) > 0  # the control: not excluded
    assert changes(log, oid) == [] and min_reader(log) == 3


@pytest.mark.postgres
def test_an_older_build_refuses_a_store_with_an_active_exclusion(stores, populated2, monkeypatch):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    stamp(log, ex.EXCLUSION)
    source.execute("INSERT INTO big VALUES (900001, 'before', NULL)")
    assert run_once(ingest, log).status == "drained"
    configure(log, source, f"{source.schema}.big", {"v"})
    source.execute("INSERT INTO big VALUES (900002, %s, 'n')", [SECRET])
    assert run_once(ingest, log).status == "drained"
    assert min_reader(log) == 4
    from cdc_flight import runtime
    from cdc_flight.ingest_common import SourceMismatch

    monkeypatch.setattr(runtime, "READER", 3)  # an older build (0.2.0's reader)
    with pytest.raises(SourceMismatch):
        runtime.open_log(log.con, log.config)


@pytest.mark.postgres
def test_an_active_exclusion_applies_in_a_new_epoch_with_the_gate_down(stores, populated2):  # noqa: F811
    """Once any exclusion activated (min_reader 4), a list applies whatever the levels, also
    where this epoch has no history (a recovered slot starts a new epoch): simulated by
    clearing the history and dropping the levels below EXCLUSION."""
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, ex.EXCLUSION)
    source.execute("INSERT INTO big VALUES (900001, 'before', NULL)")
    assert run_once(ingest, log).status == "drained"
    configure(log, source, big, {"v"})
    source.execute("INSERT INTO big VALUES (900002, %s, 'n')", [SECRET])
    assert run_once(ingest, log).status == "drained"
    assert min_reader(log) == ex.EXCLUSION_READER
    log.execute("DELETE FROM {s}exclusion_changes")  # no history in this epoch
    stamp(log, FORMAT3)  # and the gate down (a rolled-back Flight)
    source.execute("INSERT INTO big VALUES (900003, %s, 'n')", [SECRET + "-2"])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) == 0


@pytest.mark.postgres
def test_an_unverified_widening_stays_and_holds_in_the_next_run(stores, populated2):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, ex.EXCLUSION)
    source.execute("INSERT INTO big VALUES (900001, 'before', NULL)")
    assert run_once(ingest, log).status == "drained"
    oid = configure(log, source, big, {"v"})
    source.execute("ALTER TABLE big RENAME COLUMN v TO v_old")
    source.execute("INSERT INTO big VALUES (900002, %s, %s)", [SECRET, SECRET + "-n"])
    assert run_once(ingest, log).status == "drained"
    rows = len(changes(log, oid))
    assert changes(log, oid)[-1][1] == ex.UNVERIFIED
    # The next run: the same list in the registry, so it starts widened, records nothing
    # new (no "configured" row narrowing it back) and holds again.
    log.exclusion_holds = frozenset()
    source.execute("INSERT INTO big VALUES (900003, %s, %s)", [SECRET + "-2", SECRET + "-3"])
    assert run_once(ingest, log).status == "drained"
    assert stored_anywhere(log, SECRET) == 0
    assert len(changes(log, oid)) == rows
    assert oid in log.exclusion_holds
