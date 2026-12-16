"""Report mode on a real read replica (compose profile `replica`): the Setup Flight's check with
CDC_HEARTBEAT_WRITER=external. Opt-in like tests/test_replica_capture.py: marked `replica`, skipped
unless CDC_TEST_REPLICA_DSNS maps a major to {"primary": dsn, "standby": dsn}.

The DBA's side (the table, the heartbeat table, the publication, the heartbeat job's upsert) is
done on the primary by the test; report mode connects to the standby only, creates nothing, and
writes nothing."""

import json
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import psycopg2
import pytest

from cdc_flight.core.runtime.config import IngestConfig
from cdc_flight.core.setup import public, read_actions
from cdc_flight.sources.postgres import heartbeat_job, preflight, standby

pytestmark = pytest.mark.replica

PAIRS = json.loads(os.getenv("CDC_TEST_REPLICA_DSNS") or "{}")


def connect(dsn):
    con = psycopg2.connect(dsn)
    con.autocommit = True
    return con


def query(con, sql, params=None):
    with con.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else None


@pytest.fixture(params=sorted(PAIRS) or ["none"])
def pair(request):
    if request.param == "none":
        pytest.skip("set CDC_TEST_REPLICA_DSNS (a primary + standby per major) to run")
    dsns = PAIRS[request.param]
    primary, standby_con = connect(dsns["primary"]), connect(dsns["standby"])
    suffix = uuid.uuid4().hex[:8]
    schema = f"rr_{suffix}"
    names = dict(
        schema=schema,
        source=f"rr_{suffix}",
        slot=f"rr_{suffix}_slot",
        publication=f"rr_{suffix}_pub",
        heartbeat=f"{schema}.pulse",
        table=f"{schema}.items",
    )
    query(primary, f"CREATE SCHEMA {schema}")
    try:
        yield dict(
            major=int(request.param), dsns=dsns, primary=primary, standby=standby_con, **names
        )
    finally:
        query(
            standby_con,
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name=%s AND NOT active",
            [names["slot"]],
        )
        query(primary, f"DROP PUBLICATION IF EXISTS {names['publication']}")
        query(primary, f"DROP SCHEMA {schema} CASCADE")
        primary.close()
        standby_con.close()


def replayed(pair):
    (lsn,) = query(pair["primary"], "SELECT pg_current_wal_lsn()")[0]
    for _ in range(200):
        if query(pair["standby"], "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", [lsn])[0][0]:
            return
        time.sleep(0.05)
    raise AssertionError("the standby didn't replay the primary's WAL")


def dba_setup(pair):
    """On the primary: what the setup script makes (the table, the heartbeat, the publication)."""
    primary = pair["primary"]
    query(primary, f"CREATE TABLE {pair['table']} (id int PRIMARY KEY, v text)")
    query(primary, f"CREATE TABLE {pair['heartbeat']} (id text PRIMARY KEY, marker text NOT NULL)")
    query(
        primary,
        f"CREATE PUBLICATION {pair['publication']} FOR TABLE {pair['table']}, {pair['heartbeat']} "
        "WITH (publish_via_partition_root=true)",
    )
    replayed(pair)


def beat(pair, *, seconds_ago=0, manual=False):
    """The heartbeat job, once: the setup script's UTC ISO marker (or a manual setup's
    clock_timestamp()::text), `seconds_ago` behind the primary's clock; then wait for replay."""
    if manual:
        marker = "clock_timestamp()::text"
    else:  # the setup script's job's own marker expression
        marker = heartbeat_job.MARKER.replace(
            "clock_timestamp()", f"(clock_timestamp() - make_interval(secs => {seconds_ago}))"
        )
    query(
        pair["primary"],
        f"INSERT INTO {pair['heartbeat']} (id, marker) VALUES (%s, {marker}) "
        "ON CONFLICT (id) DO UPDATE SET marker = excluded.marker",
        [f"external:{pair['source']}"],
    )
    replayed(pair)


def config(pair, *, host="standby"):
    return IngestConfig(
        pair["source"],
        pair["slot"],
        pair["publication"],
        (pair["table"],),
        heartbeat=pair["heartbeat"],
        heartbeat_writer="external",
        dsn=pair["dsns"][host],
        allow_local=True,
    )


def slots(pair):
    return query(
        pair["standby"],
        "SELECT slot_name FROM pg_replication_slots WHERE slot_name=%s",
        [pair["slot"]],
    )


class NoWait:
    def __call__(self, seconds):
        raise AssertionError(f"re-read the heartbeat ({seconds} s)")


class Wait:
    """The re-read's wait: records it and runs `then` (the job writing again), never sleeps."""

    def __init__(self, then=None):
        self.waits, self.then = [], then

    def __call__(self, seconds):
        self.waits.append(seconds)
        if self.then:
            self.then()


def items(report):
    return {i["id"]: i for i in report["check"]}


def classify(report):
    return read_actions._classify(report, None)


@pytest.mark.parametrize("manual", [False, True])
def test_a_ready_read_replica_reports_ready_and_creates_no_slot(pair, manual):
    dba_setup(pair)
    beat(pair, manual=manual)
    started = time.monotonic()
    report = preflight.report(config(pair), sleep=NoWait())
    assert time.monotonic() - started < 30  # no slot wait: nothing asks the primary for a snapshot
    assert [i["id"] for i in report["check"]] == list(preflight.STANDBY_REPORT_ITEMS)
    found = items(report)
    assert found["version"]["value"] == str(pair["major"])
    assert found["feedback"] == dict(id="feedback", ok=True, value="on")
    assert found["heartbeat"] == dict(id="heartbeat", ok=True, value="fresh")
    assert found["upstream_slot"]["ok"]  # the compose standby streams from a physical slot
    assert report["ready"], report
    assert report["full"]["rehearsal"] is None
    assert report["full"]["texts"] == {}
    assert slots(pair) == []
    assert classify(report) == ("check_ok", "c_approval", "owner", [])
    public.check_items(report["check"])  # every value has its public shape


def test_feedback_off_sends_setup_back_to_the_server_checklist(pair):
    dba_setup(pair)
    beat(pair)
    standby_con = pair["standby"]
    query(standby_con, "ALTER SYSTEM SET hot_standby_feedback = off")
    query(standby_con, "SELECT pg_reload_conf()")
    try:
        for _ in range(100):
            report = preflight.report(config(pair), sleep=NoWait())
            if not items(report)["feedback"]["ok"]:
                break
            time.sleep(0.05)
        assert items(report)["feedback"] == dict(id="feedback", ok=False, value="off")
        assert not report["ready"]
        assert classify(report) == ("check_failed", "a_server", "admin", ["feedback"])
        assert slots(pair) == []
    finally:
        query(standby_con, "ALTER SYSTEM RESET hot_standby_feedback")
        query(standby_con, "SELECT pg_reload_conf()")


def test_the_primarys_host_sends_setup_back_to_the_answers(pair):
    dba_setup(pair)
    beat(pair)
    report = preflight.report(config(pair, host="primary"), sleep=NoWait())
    assert items(report)["replica"] == dict(id="replica", ok=False, value=None)
    assert report["full"]["texts"]["replica"] == standby.PRIMARY_GIVEN
    assert not report["ready"]
    assert classify(report) == ("check_wrong_host", "s0_answers", "owner", [])
    assert query(
        pair["primary"],
        "SELECT count(*) FROM pg_replication_slots WHERE slot_name=%s",
        [pair["slot"]],
    ) == [(0,)]


def test_the_primarys_host_with_no_heartbeat_yet_goes_back_without_a_wait(pair):
    """The script ran but no job writes yet (no heartbeat row): the host answered is still the
    reason, so no re-read wait (NoWait fails the test if it's asked to wait)."""
    dba_setup(pair)
    report = preflight.report(config(pair, host="primary"), sleep=NoWait())
    assert items(report)["replica"]["ok"] is False
    assert items(report)["heartbeat"]["ok"] is False
    assert report["full"]["texts"]["replica"] == standby.PRIMARY_GIVEN
    # check's result picks the texts of the stop it sends setup to: the host's only.
    assert classify(report) == ("check_wrong_host", "s0_answers", "owner", [])


def test_a_missing_heartbeat_row_is_the_dbas(pair):
    dba_setup(pair)
    wait = Wait()
    report = preflight.report(config(pair), sleep=wait)
    assert items(report)["heartbeat"] == dict(id="heartbeat", ok=False, value="missing")
    assert not report["ready"]
    assert report["full"]["texts"]["heartbeat"] == standby.HEARTBEAT_STALE
    assert wait.waits == [75]
    assert classify(report) == ("check_failed", "b_database", "dba", [])


def test_a_heartbeat_that_stopped_is_stale(pair):
    dba_setup(pair)
    beat(pair, seconds_ago=600)
    wait = Wait()
    report = preflight.report(config(pair), sleep=wait)
    assert items(report)["heartbeat"] == dict(id="heartbeat", ok=False, value="stale")
    assert not report["ready"]
    assert report["full"]["texts"]["heartbeat"] == standby.HEARTBEAT_STALE
    assert wait.waits == [75]
    assert classify(report) == ("check_failed", "b_database", "dba", [])


def test_a_heartbeat_that_advances_but_stays_old_passes_with_the_clock_warning(pair):
    """A primary clock 10 minutes behind the replica's: every marker reads 10 minutes old, but
    the job runs, so the row changes within the re-read."""
    dba_setup(pair)
    beat(pair, seconds_ago=600)
    report = preflight.report(config(pair), sleep=Wait(lambda: beat(pair, seconds_ago=599)))
    assert items(report)["heartbeat"] == dict(id="heartbeat", ok=True, value="clock_skew")
    (warning,) = [w for w in report["full"]["warnings"] if "clocks may differ" in w]
    assert warning.startswith("The heartbeat job on the primary is running")
    assert report["ready"] and slots(pair) == []
    assert classify(report) == ("check_ok", "c_approval", "owner", [])


def test_a_heartbeat_that_catches_up_passes_without_a_warning(pair):
    dba_setup(pair)
    beat(pair, seconds_ago=600)
    report = preflight.report(config(pair), sleep=Wait(lambda: beat(pair)))
    assert items(report)["heartbeat"] == dict(id="heartbeat", ok=True, value="fresh")
    assert not [w for w in report["full"]["warnings"] if "clocks" in w]
    assert report["ready"]


def test_the_marker_written_now_is_fresh_by_the_replicas_clock(pair):
    """The setup script's marker expression, read back on the replica: the item compares it with
    the replica's clock_timestamp(), both aware."""
    dba_setup(pair)
    beat(pair)
    (marker,) = query(pair["standby"], f"SELECT marker FROM {pair['heartbeat']}")[0]
    at = standby.marker_time(marker)
    assert at is not None and abs(datetime.now(UTC) - at) < timedelta(seconds=30)
