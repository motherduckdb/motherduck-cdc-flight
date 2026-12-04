# ruff: noqa: F811 (the imported pair fixture is used as a parameter)
"""create_slot's trial decode on a real standby (sources/postgres/capture.py): the peek reads the
replay position there (pg_current_wal_lsn() fails during recovery), and the slot it returns
streams. Opt-in like tests/test_replica_capture.py (compose profile `replica`)."""

import time

import psycopg2
import psycopg2.extras
import pytest
from test_replica_capture import Snapshots, dba_setup, pair, query, replayed  # noqa: F401

from cdc_flight.sources.postgres import capture
from cdc_flight.sources.postgres.positions import STANDBY

pytestmark = pytest.mark.replica


def test_a_standby_slot_passes_its_trial_decode_and_streams(pair):
    dba_setup(pair)
    with Snapshots(pair):
        capture.create_slot(
            pair["standby"], pair["slot"], publication=pair["publication"], role=STANDBY
        )
    query(pair["primary"], f"INSERT INTO {pair['table']} VALUES (1, 'after')")
    replayed(pair)
    con = psycopg2.connect(
        pair["dsns"]["standby"], connection_factory=psycopg2.extras.LogicalReplicationConnection
    )
    try:
        cur = con.cursor()
        cur.start_replication(
            slot_name=pair["slot"],
            decode=False,
            options={"proto_version": "1", "publication_names": pair["publication"]},
        )
        messages, deadline = 0, time.monotonic() + 10
        while time.monotonic() < deadline and messages == 0:
            if cur.read_message() is not None:
                messages += 1
            else:
                time.sleep(0.05)
    finally:
        con.close()
    assert messages > 0  # the insert decoded from the standby slot
