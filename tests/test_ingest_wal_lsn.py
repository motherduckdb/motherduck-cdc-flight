"""ingest_runs.wal_lsn: the source's WAL position at each run's end, for the WAL generation rate.

A primary's run records its own end read (the current WAL position). A read replica's run records
its received position, which keeps up with the primary's WAL while replay lags, and falls back to
the run's own read (the replay position) when nothing has been received since the replica started.
"""

from datetime import datetime, timezone

import pytest
from test_ops import ingest_config, observed, ops_db, row  # noqa: F401 (fixture)
from test_ops_v2 import POSITION, columns, v2_harness

from cdc_flight.core.ops import ops_ingest
from cdc_flight.sources.postgres.slots import standby_diagnostics

T = datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc)


def test_a_primary_records_its_runs_end_position():
    assert ops_ingest.wal_lsn(dict(wal_lsn=5000)) == 5000


def test_a_read_replica_records_its_received_position_over_the_replay_read():
    standby = standby_diagnostics((150, 170, T, "streaming", T, None, T), 60)
    assert ops_ingest.wal_lsn(dict(wal_lsn=150, standby=standby)) == 170


def test_a_read_replica_with_nothing_received_falls_back_to_the_runs_read():
    standby = standby_diagnostics((150, None, T, None, None, None, T), 60)
    assert ops_ingest.wal_lsn(dict(wal_lsn=150, standby=standby)) == 150


def test_a_run_without_a_position_records_none():
    assert ops_ingest.wal_lsn({}) is None
    assert ops_ingest.wal_lsn(dict(standby=standby_diagnostics((None,) * 7, 60))) is None


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_the_runs_history_row_carries_the_position(stores, tmp_path, ops_db):  # noqa: F811
    h = v2_harness(stores, tmp_path)
    primary = observed(run_id="p1", as_of=200, wal_lsn=9_000_000, **POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), primary) == "written"
    standby = standby_diagnostics((150, 170, T, None, None, None, T), 60)
    replica = observed(run_id="r1", as_of=201, wal_lsn=150, standby=standby, **POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), replica) == "written"
    unknown = observed(run_id="u1", as_of=202, **POSITION)
    assert ops_ingest.report_ingest(ops_db, ingest_config(h), unknown) == "written"
    assert "wal_lsn" in columns(ops_db, "ingest_runs")
    runs = {r["run_id"]: r["wal_lsn"] for r in row(ops_db, "ingest_runs")}
    assert runs == {"p1": 9_000_000, "r1": 170, "u1": None}
