"""A backfill's claim against concurrent writes to the mirror, on real PostgreSQL and a local store.
A catalog conflict (another run creating the mirror's schema) is retried, never read as another
run's claim; a real claim still is. Each path leaves the retention pins it should."""

import duckdb
import pytest
from test_initialize_race import three  # noqa: F401  (fixture)

from cdc_flight.core.backfill import backfill as backfill_mod
from cdc_flight.core.backfill.backfill import MIRROR_BUSY, Backfill
from cdc_flight.core.log import retention_common
from cdc_flight.core.runtime.config import LeaseBusy
from cdc_flight.sources.postgres.adapter import PostgresAdapter


def _backfill(con, config):
    backfill = Backfill(con, config, adapter=PostgresAdapter())
    backfill.initialize()
    return backfill


def _generation_pins(backfill):
    return [
        r[0]
        for r in backfill.retention.execute(
            "SELECT generation_id FROM {s}retention_pins WHERE kind='generation'"
        ).fetchall()
    ]


def test_another_run_creating_the_mirror_schema_doesnt_fail_the_claim(three, monkeypatch):  # noqa: F811
    """The race: another run's transaction creates the table's mirror schema and stays open. The
    start retries the schema (before the pin) and claims: one generation, one pin. Before the fix
    it failed with "already has an active backfill" though no other backfill existed."""
    source, tables, ingest, log, config, con = three
    schema = tables[0].split(".")[0]
    _backfill(con, config)
    other = con.cursor()
    other.execute("BEGIN")
    other.execute(f'CREATE SCHEMA IF NOT EXISTS "{config.mirror_database}"."{schema}"')
    monkeypatch.setattr(retention_common, "_init_sleep", lambda s: other.execute("COMMIT"))
    backfill = _backfill(con.cursor(), config)
    result = backfill.run_table(tables[0], max_chunks=1, start=True)
    assert result.status != "busy" and result.generation
    assert _generation_pins(backfill) == [result.generation]
    backfill.close()


def test_another_runs_real_claim_still_reads_as_a_claim(three):  # noqa: F811
    """A committed claim by another run: today's path. The start releases its own pin and resumes
    the other run's generation; no pin leaks."""
    source, tables, ingest, log, config, con = three
    first = _backfill(con, config)
    gen = first.run_table(tables[0], max_chunks=1, start=True).generation
    second = _backfill(con.cursor(), config)
    resumed = second.run_table(tables[0], max_chunks=1, start=True)
    assert resumed.generation == gen
    assert _generation_pins(second) == [gen]
    first.close()
    second.close()


def _failing_start(backfill, error, calls):
    real = backfill._start

    def fake(*args, **kwargs):
        calls.append(1)
        raise error

    backfill._start = fake
    return real


def test_a_non_conflict_error_keeps_the_pin(three):  # noqa: F811
    """It may follow a commit whose response was lost: the pin stays for the sweep."""
    source, tables, ingest, log, config, con = three
    backfill, calls = _backfill(con, config), []
    _failing_start(
        backfill, duckdb.TransactionException("TransactionContext Error: commit failed"), calls
    )
    relation_id = backfill.registered(tables[0])[0]
    with pytest.raises(duckdb.TransactionException, match="commit failed"):
        backfill.start(tables[0])
    assert calls == [1] and len(_generation_pins(backfill)) == 1
    assert backfill.active(relation_id) is None
    backfill.close()


def test_a_conflict_that_never_clears_releases_the_pin_and_says_the_mirror_stayed_busy(
    three,  # noqa: F811
    monkeypatch,
):
    """No other claim, and the conflict lasts to the run's deadline: nothing started, the pin
    released, and the run reports the mirror busy, never "already has an active backfill"."""
    source, tables, ingest, log, config, con = three
    backfill, calls = _backfill(con, config), []
    real = _failing_start(
        backfill, duckdb.TransactionException("Catalog write-write conflict on create"), calls
    )
    clock = [0.0]
    monkeypatch.setattr(retention_common, "_init_clock", lambda: clock[0])
    monkeypatch.setattr(
        retention_common, "_init_sleep", lambda s: clock.__setitem__(0, clock[0] + s)
    )
    with pytest.raises(LeaseBusy) as raised:
        backfill.start(tables[0], deadline=20.0)
    assert str(raised.value) == MIRROR_BUSY.format(table=tables[0])
    assert len(calls) > 1  # retried with the same generation and pin
    assert _generation_pins(backfill) == []
    backfill._start = real
    monkeypatch.undo()
    result = backfill.run_table(tables[1], max_chunks=1, start=True)  # the source is unharmed
    assert result.generation
    backfill.close()


def test_the_busy_result_says_which_part_stayed_busy(three, monkeypatch):  # noqa: F811
    source, tables, ingest, log, config, con = three
    backfill = _backfill(con, config)

    def busy(*args, **kwargs):
        raise LeaseBusy(MIRROR_BUSY.format(table=tables[0]))

    monkeypatch.setattr(backfill, "start", busy)
    result = backfill.run_table(tables[0], max_chunks=1, start=True)
    assert (result.status, result.generation) == ("busy", "")
    assert result.detail == MIRROR_BUSY.format(table=tables[0])
    backfill.close()


def test_mirror_busy_is_the_approved_wording():
    """Word for word (the user's approval, 2026-12-12); the CLI adds the rerun hint."""
    assert backfill_mod.MIRROR_BUSY.format(table="public.orders") == (
        "public.orders: the MotherDuck mirror database stayed busy with other writes; "
        "nothing started"
    )
