"""Report mode on a read replica (the Setup Flight's check, CDC_HEARTBEAT_WRITER=external): the
heartbeat marker's parse, the `heartbeat` item's re-read, check's classification of a replica's
items, and their public shapes. The replica pair cases are in tests/test_replica_report.py."""

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import psycopg2
import pytest

from cdc_flight.core.runtime.config import IngestConfig
from cdc_flight.core.setup import public, read_actions
from cdc_flight.sources.postgres import preflight, standby

PRIMARY_GIVEN_TEXT = (
    "This host is a primary. In replica mode the host is the read replica's own instance endpoint."
)
HEARTBEAT_TEXT = (
    "The heartbeat job on the primary hasn't written in the last 3 minutes, or the read replica "
    "isn't replaying. Check `SELECT jobname, active FROM cron.job;` on the primary, as the admin "
    "that ran the setup script, then run check again."
)


# The clock-skew warning (approved 2026-12-15), as check renders it for setup's 60 s interval.
CLOCK_SKEW_600 = (
    "The heartbeat job on the primary is running: its row on the read replica changed within 75 "
    "seconds. But its time differs from the read replica's clock by 600 seconds, so the "
    "primary's and the read replica's clocks may differ, or the read replica replays that far "
    "behind. Setup can go on. If the clocks differ, the heartbeat age the operations Dive shows "
    "for this source is off by the same amount."
)


# The missing-heartbeat text (approved 2026-12-15), for setup's heartbeat table.
HEARTBEAT_MISSING_TEXT = (
    "The read replica has no heartbeat table public.md_cdc_heartbeat that this source's database "
    "role can read. The setup script creates it on the primary and grants the role SELECT on it. "
    "Have the DBA run the setup script on the primary again (it's safe to re-run), then run check "
    "again."
)


def test_the_approved_texts_are_verbatim():
    assert standby.PRIMARY_GIVEN == PRIMARY_GIVEN_TEXT
    assert standby.HEARTBEAT_STALE == HEARTBEAT_TEXT
    assert standby.CLOCK_SKEW.format(wait=60 + 15, seconds=600) == CLOCK_SKEW_600
    rendered = standby.HEARTBEAT_MISSING.format(heartbeat="public.md_cdc_heartbeat")
    assert rendered == HEARTBEAT_MISSING_TEXT


# The marker --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text, expected",
    [
        # The setup script's job: explicit UTC ISO 8601.
        ("2026-12-15T19:38:21.123456Z", datetime(2026, 12, 15, 19, 38, 21, 123456, tzinfo=UTC)),
        ("2026-12-15T19:38:21Z", datetime(2026, 12, 15, 19, 38, 21, tzinfo=UTC)),
        # A manual setup's clock_timestamp()::text under the default ISO DateStyle.
        ("2026-12-15 19:38:21.5+00", datetime(2026, 12, 15, 19, 38, 21, 500000, tzinfo=UTC)),
        (" 2026-12-15 20:38:21+01 ", datetime(2026, 12, 15, 19, 38, 21, tzinfo=UTC)),
        ("2026-12-15 14:08:21-05:30", datetime(2026, 12, 15, 19, 38, 21, tzinfo=UTC)),
    ],
)
def test_the_marker_parses_in_both_forms(text, expected):
    assert standby.marker_time(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "Tue Dec 15 19:38:21.123456 2026 UTC",  # DateStyle Postgres
        "12/15/2026 19:38:21.123456 UTC",  # DateStyle SQL
        "15.12.2026 19:38:21.123456 UTC",  # DateStyle German
        "2026-12-15 19:38:21",  # no time zone: never guessed
        "2026-12-15T19:38:21",
        "2026-13-45T19:38:21Z",  # the shape, not a date
        "",
        None,
        42,
    ],
)
def test_any_other_marker_is_unknown(text):
    assert standby.marker_time(text) is None


# The heartbeat item, against a plain server (it reads a table and the server's clock) ----------


@pytest.fixture
def beat(private_pg_database):
    con = psycopg2.connect(private_pg_database)
    con.autocommit = True
    with con.cursor() as cur:
        cur.execute(
            "CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL)"
        )
    cfg = IngestConfig(
        "rpt",
        f"md_cdc_rpt_{uuid.uuid4().hex[:8]}",
        "md_cdc_rpt_pub",
        ("public.t",),
        heartbeat="public.md_cdc_heartbeat",
        heartbeat_writer="external",
        allow_local=True,
        dsn=private_pg_database,
    )
    try:
        yield con, cfg
    finally:
        con.close()


def mark(con, marker):
    with con.cursor() as cur:
        cur.execute(
            "INSERT INTO public.md_cdc_heartbeat VALUES ('external:rpt', %s) "
            "ON CONFLICT (id) DO UPDATE SET marker = excluded.marker",
            [marker],
        )


def utc(seconds_ago):
    at = datetime.now(UTC) - timedelta(seconds=seconds_ago)
    return at.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class Sleep:
    """Stands in for the re-read's wait: records it, and runs `then` (the job writing again)."""

    def __init__(self, then=None):
        self.waits, self.then = [], then

    def __call__(self, seconds):
        self.waits.append(seconds)
        if self.then:
            self.then()


def item(con, cfg, sleep):
    return standby.heartbeat_item(con, cfg, sleep=sleep)


@pytest.mark.postgres
@pytest.mark.parametrize("marker_age", [0, 170, -3])
def test_a_fresh_marker_passes_without_a_reread(beat, marker_age):
    con, cfg = beat
    mark(con, utc(marker_age))
    sleep = Sleep()
    assert item(con, cfg, sleep) == (dict(id="heartbeat", ok=True, value="fresh"), None, None)
    assert sleep.waits == []


@pytest.mark.postgres
def test_a_manual_setups_marker_is_read_too(beat):
    con, cfg = beat
    with con.cursor() as cur:
        cur.execute(
            "INSERT INTO public.md_cdc_heartbeat VALUES ('external:rpt', clock_timestamp()::text)"
        )
    assert item(con, cfg, Sleep())[0]["value"] == "fresh"


@pytest.mark.postgres
def test_a_marker_that_doesnt_change_is_stale(beat):
    con, cfg = beat
    mark(con, utc(200))
    sleep = Sleep()
    assert item(con, cfg, sleep) == (
        dict(id="heartbeat", ok=False, value="stale"),
        HEARTBEAT_TEXT,
        None,
    )
    assert sleep.waits == [75]  # one interval plus 15 s


@pytest.mark.postgres
def test_the_reread_follows_the_interval(beat):
    con, cfg = beat
    cfg = replace(cfg, heartbeat_interval_seconds=30)
    mark(con, utc(95))  # past 3 × 30 s
    sleep = Sleep()
    assert item(con, cfg, sleep)[0]["value"] == "stale"
    assert sleep.waits == [45]


@pytest.mark.postgres
@pytest.mark.parametrize("first, then", [(200, 2), (-400, 1)])
def test_an_old_or_future_marker_that_comes_back_fresh_passes_without_a_warning(beat, first, then):
    con, cfg = beat
    mark(con, utc(first))
    result = item(con, cfg, Sleep(lambda: mark(con, utc(then))))
    assert result == (dict(id="heartbeat", ok=True, value="fresh"), None, None)


@pytest.mark.postgres
@pytest.mark.parametrize("offset", [600, -600])
def test_a_changing_marker_still_off_the_clock_passes_with_the_clock_warning(beat, offset):
    """The job runs (the row changed), but its time stays 10 minutes off the replica's clock,
    behind or ahead: the clocks may differ, or the replica replays that far behind."""
    con, cfg = beat
    mark(con, utc(offset))
    item_, text, warning = item(con, cfg, Sleep(lambda: mark(con, utc(offset - 60))))
    assert item_ == dict(id="heartbeat", ok=True, value="clock_skew") and text is None
    assert warning == CLOCK_SKEW_600.replace("600 seconds", f"{abs(offset - 60)} seconds")
    assert "changed within 75 seconds" in warning
    assert "the primary's and the read replica's clocks may differ" in warning


@pytest.mark.postgres
def test_an_unreadable_marker_passes_only_if_it_changes(beat):
    con, cfg = beat
    mark(con, "Tue Dec 15 19:38:21.123456 2026 UTC")
    assert item(con, cfg, Sleep())[0] == dict(id="heartbeat", ok=False, value="stale")
    advancing = Sleep(lambda: mark(con, "Tue Dec 15 19:39:21.123456 2026 UTC"))
    assert item(con, cfg, advancing) == (dict(id="heartbeat", ok=True, value="unknown"), None, None)


@pytest.mark.postgres
def test_a_missing_row_is_read_again_and_passes_once_the_job_writes(beat):
    con, cfg = beat
    sleep = Sleep()
    assert item(con, cfg, sleep) == (
        dict(id="heartbeat", ok=False, value="missing"),
        HEARTBEAT_TEXT,
        None,
    )
    assert sleep.waits == [75]
    assert item(con, cfg, Sleep(lambda: mark(con, utc(1))))[0]["value"] == "fresh"


@pytest.mark.postgres
def test_a_missing_or_unreadable_table_is_missing_without_a_wait(beat):
    con, cfg = beat
    sleep = Sleep()
    gone = replace(cfg, heartbeat="public.no_such_table")
    assert item(con, gone, sleep) == (
        dict(id="heartbeat", ok=False, value="missing"),
        HEARTBEAT_MISSING_TEXT.replace("public.md_cdc_heartbeat", "public.no_such_table"),
        None,
    )
    role = f"rpt_{uuid.uuid4().hex[:8]}"
    with con.cursor() as cur:
        cur.execute(f"CREATE ROLE {role}")
        cur.execute(f"SET ROLE {role}")
    try:
        assert item(con, cfg, sleep) == (
            dict(id="heartbeat", ok=False, value="missing"),
            HEARTBEAT_MISSING_TEXT,  # the grant is the script's: not the job's text
            None,
        )
    finally:
        with con.cursor() as cur:
            cur.execute("RESET ROLE")
            cur.execute(f"DROP ROLE {role}")
    assert sleep.waits == []


# check's classification and its public shapes ----------------------------------------------


def report(failing=(), *, texts=None, ready=None):
    items = [dict(id=i, ok=i not in failing, value=None) for i in preflight.STANDBY_REPORT_ITEMS]
    if ready is None:
        ready = not [i for i in failing if i not in preflight.WARNING_ITEMS]
    return dict(status="report", ready=ready, check=items, full=dict(texts=texts or {}, tables=[]))


@pytest.mark.parametrize(
    "failing, expected",
    [
        ((), ("check_ok", "c_approval", "owner", [])),
        (("upstream_slot",), ("check_ok", "c_approval", "owner", [])),
        (("wal_cap",), ("check_ok", "c_approval", "owner", [])),
        (("version",), ("check_failed", "a_server", "admin", ["version"])),
        (("feedback",), ("check_failed", "a_server", "admin", ["feedback"])),
        (("feedback", "slots"), ("check_failed", "a_server", "admin", ["feedback", "slots"])),
        (("heartbeat",), ("check_failed", "b_database", "dba", [])),
        (("replica",), ("check_wrong_host", "s0_answers", "owner", [])),
        (("endpoint",), ("check_wrong_host", "s0_answers", "owner", [])),
        # A primary given as the host fails its server items too: the answer comes first.
        (("replica", "feedback", "heartbeat"), ("check_wrong_host", "s0_answers", "owner", [])),
        (("endpoint", "version"), ("check_wrong_host", "s0_answers", "owner", [])),
    ],
)
def test_check_classifies_a_replicas_items(failing, expected):
    assert read_actions._classify(report(failing), None) == expected


def test_on_a_primary_a_failing_version_stays_at_stop_b():
    """A primary's checklist has no version item: only a read replica's sends it to stop A."""
    items = [dict(id=i, ok=i != "version", value=None) for i in preflight.REPORT_ITEMS]
    primary = dict(status="report", ready=False, check=items, full={})
    assert read_actions._classify(primary, None) == ("check_failed", "b_database", "dba", [])
    items = [
        dict(id=i, ok=i not in ("version", "wal_level"), value=None) for i in preflight.REPORT_ITEMS
    ]
    primary = dict(status="report", ready=False, check=items, full={})
    assert read_actions._classify(primary, None) == (
        "check_failed",
        "a_server",
        "admin",
        ["wal_level"],
    )


def test_failing_server_items_are_checklist_ids_the_public_row_accepts():
    for ident in read_actions.SERVER_ITEMS:
        assert public.failing_items([ident]) == [ident]


def checked(rep):
    ctx = SimpleNamespace(
        deploy=SimpleNamespace(
            run_report=lambda flight_id: rep,
            egress=lambda region: None,
            finalize=lambda source, draft, tables: "0" * 64,
        )
    )
    inputs = SimpleNamespace(source_id="rpt")
    return read_actions._checked(ctx, inputs, dict(answers={}), "f", "cdc_rpt_pg")


def test_check_gives_the_owner_the_failing_items_text():
    endpoint = standby.endpoint_refusal("db.cluster-ro-x.us-east-1.rds.amazonaws.com")
    full, update = checked(report(("replica",), texts=dict(replica=PRIMARY_GIVEN_TEXT)))
    assert full["text"] == PRIMARY_GIVEN_TEXT and update["stop"] == "s0_answers"
    full, update = checked(report(("endpoint",), texts=dict(endpoint=endpoint)))
    assert full["text"] == endpoint and update["next_actor"] == "owner"
    full, update = checked(report(("heartbeat",), texts=dict(heartbeat=HEARTBEAT_TEXT)))
    assert full["text"] == HEARTBEAT_TEXT and update["stop"] == "b_database"
    full, _ = checked(report(("feedback",)))
    assert "text" not in full


def test_check_gives_only_the_texts_of_the_stop_it_sends_setup_to():
    # Feedback off and the job stopped: the admin's stop first, with no DBA text on it.
    full, update = checked(report(("feedback", "heartbeat"), texts=dict(heartbeat=HEARTBEAT_TEXT)))
    assert update["stop"] == "a_server" and "text" not in full
    # The primary's host, before the script ran: back to the answers, with the host's text only.
    full, update = checked(
        report(
            ("replica", "feedback", "heartbeat"),
            texts=dict(replica=PRIMARY_GIVEN_TEXT, heartbeat=HEARTBEAT_TEXT),
        )
    )
    assert update["stop"] == "s0_answers" and full["text"] == PRIMARY_GIVEN_TEXT


@pytest.mark.postgres
def test_without_a_sleep_a_missing_row_is_read_again_at_once(beat):
    """On a primary given as the host (sleep=None): no 75 s wait before setup goes back."""
    con, cfg = beat
    assert item(con, cfg, None)[0] == dict(id="heartbeat", ok=False, value="missing")


def test_the_public_row_accepts_a_replicas_items_and_their_values():
    items = [
        dict(id="version", ok=True, value="17"),
        dict(id="replica", ok=True, value=None),
        dict(id="feedback", ok=False, value="off"),
        dict(id="endpoint", ok=True, value=None),
        dict(id="upstream_slot", ok=False, value=None),
        *(dict(id="heartbeat", ok=True, value=v) for v in ("fresh", "clock_skew", "unknown")),
        *(dict(id="heartbeat", ok=False, value=v) for v in ("stale", "missing")),
    ]
    assert public.check_items(items) == items
    for bad in (
        dict(id="feedback", ok=True, value="1"),
        dict(id="heartbeat", ok=True, value="2026-12-15T19:38:21Z"),  # never the marker
        dict(id="endpoint", ok=False, value="db.cluster-ro-x"),  # never a host
    ):
        with pytest.raises(public.PublicValueError):
            public.check_items([bad])
