"""The failover warning preflight always reports, by source mode and server (no PostgreSQL).

A plain primary is covered by tests/test_phase2.py and a standby by
tests/test_replica_capture.py, against real servers.
"""

import pytest

from cdc_flight.sources.postgres import connect as pg_connect
from cdc_flight.sources.postgres.preflight import (
    FAILOVER_AURORA,
    FAILOVER_EXTERNAL,
    FAILOVER_PRIMARY,
    failover_warning,
)


@pytest.mark.parametrize(
    ("external", "aurora", "version", "expected"),
    [
        (False, False, 170011, FAILOVER_PRIMARY),
        (False, True, 170011, FAILOVER_AURORA),
        (False, True, 170000, FAILOVER_AURORA),
        # Only Aurora PostgreSQL 17 is qualified: other majors keep the general warning.
        (False, True, 160000, FAILOVER_PRIMARY),
        (False, True, 169999, FAILOVER_PRIMARY),
        (False, True, 180000, FAILOVER_PRIMARY),
        (True, False, 170011, FAILOVER_EXTERNAL),
        (True, True, 170011, FAILOVER_EXTERNAL),
    ],
)
def test_one_warning_by_mode_server_and_version(external, aurora, version, expected):
    assert failover_warning(external=external, aurora=aurora, version=version) == expected


def test_the_aurora_warning_keeps_the_recovery_steps_for_another_cluster():
    assert "within the cluster" in FAILOVER_AURORA
    assert "major version upgrade" in FAILOVER_AURORA
    assert "recover-slot and resync every table" in FAILOVER_AURORA
    assert "recover-slot and resync every table" in FAILOVER_PRIMARY


class Cursor:
    def __init__(self, seen, answer):
        self.seen, self.answer, self.description = seen, answer, [("x",)]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement, params=None):
        self.seen.append(statement)

    def fetchall(self):
        return [(self.answer,)]


class Con:
    def __init__(self, answer):
        self.seen, self.answer = [], answer

    def cursor(self):
        return Cursor(self.seen, self.answer)


@pytest.mark.parametrize("answer", [True, False])
def test_is_aurora_asks_the_server_for_aurora_version(answer):
    con = Con(answer)
    assert pg_connect.is_aurora(con) is answer
    assert con.seen == ["SELECT to_regproc('aurora_version') IS NOT NULL"]
