"""PostgreSQL 18's idle_replication_slot_timeout (sources/postgres/idle_timeout.py): preflight refuses a
timeout no longer than the gap between ingest runs, setup's check fails it, and a timeout up to five
times the interval is a warning. 0 is off, and before PostgreSQL 18 there's no such setting: then
nothing changes.

The PostgreSQL tests run on the suite's server (16 or 17, without the setting) and stand in
PostgreSQL 18's value for idle_timeout.read.
"""

import pytest
from test_preflight_report import ITEMS, admin, config, dba_script, server_objects

from cdc_flight.core.errors import PreflightError
from cdc_flight.core.log.bootstrap import ingest_interval
from cdc_flight.core.setup import read_actions
from cdc_flight.sources.postgres import idle_timeout, preflight

S14_1MIN = (
    "idle_replication_slot_timeout is 10min: a replication slot left idle that long is invalidated "
    "at the next checkpoint. The slot is idle between ingest runs too, so a gap between runs or an "
    "ingest outage longer than 10min loses the slot. Set it to 0 (off), or above the outage you "
    "want to survive."
)
S14B_1MIN = (
    "idle_replication_slot_timeout is 1min, no longer than the gap between ingest runs (about "
    "4min), so the slot would be invalidated between runs. Set it to 0 (off), or well above 4min "
    "(above the outage you want to survive)."
)


@pytest.mark.parametrize(
    "seconds, shown", [(180, "3min"), (90, "90s"), (3600, "1h"), (86400, "1d"), (61, "61s")]
)
def test_the_gap_is_printed_as_show_prints_a_time_setting(seconds, shown):
    assert idle_timeout.show_form(seconds) == shown


@pytest.mark.parametrize(
    "seconds, interval, verdict",
    [
        (0, None, None),  # 0 is off
        (0, 60, None),
        (240, None, "refuse"),  # no interval known: */3 (180 s) plus a minute of jitter
        (241, None, "warn"),  # one second past the gap
        (900, None, "warn"),  # 5 × the interval
        (901, None, None),  # past it: nothing
        (660, 600, "refuse"),  # a */10 schedule: 600 s plus jitter
        (661, 600, "warn"),
        (3000, 600, "warn"),
        (3001, 600, None),
    ],
)
def test_refuse_at_or_below_the_gap_warn_up_to_five_intervals(seconds, interval, verdict):
    got = idle_timeout.assess(seconds, f"{seconds}s", interval)
    assert (got[0] if got else None) == verdict


def test_the_refusal_names_the_gap_it_compares_against():
    """The gap is the interval plus the jitter: a timeout exactly at it is refused, naming it."""
    verdict, text = idle_timeout.assess(240, "4min")
    assert verdict == "refuse" and "(about 4min)" in text and "well above 4min" in text
    verdict, text = idle_timeout.assess(660, "11min", 600)  # */10
    assert verdict == "refuse" and "(about 11min)" in text


def test_the_texts_are_the_approved_ones_verbatim():
    assert idle_timeout.assess(60, "1min") == ("refuse", S14B_1MIN)
    assert idle_timeout.assess(600, "10min") == ("warn", S14_1MIN)


def test_the_interval_is_read_only_when_the_timeout_is_set(monkeypatch):
    calls = []

    def interval():
        calls.append(1)
        return None

    monkeypatch.setattr(idle_timeout, "read", lambda con: None)  # before PostgreSQL 18
    assert idle_timeout.check(None, interval) is None and calls == []
    monkeypatch.setattr(idle_timeout, "read", lambda con: (0, "0"))  # off
    assert idle_timeout.check(None, interval) is None and calls == []
    monkeypatch.setattr(idle_timeout, "read", lambda con: (60, "1min"))
    assert idle_timeout.check(None, interval) == ("refuse", S14B_1MIN, "1min") and calls == [1]


def test_the_ingest_interval_is_best_effort():
    assert ingest_interval(None, None, None) is None  # no ops database

    class Failing:
        def execute(self, *args):
            raise RuntimeError("unreachable")

    class Config:
        database, source_id = "cdc_internal", "s"

    assert ingest_interval(Failing(), Config(), "cdc_ops") is None


# Setup's check -----------------------------------------------------------------------------------


def primary_report(failing=(), texts=None):
    ids = [*preflight.REPORT_ITEMS]
    ids.insert(ids.index("wal_cap") + 1, "idle_timeout")
    items = [dict(id=i, ok=i not in failing, value=None) for i in ids]
    full = dict(tables=[], **({"texts": texts} if texts else {}))
    return dict(status="report", ready=not failing, check=items, full=full)


def test_a_failing_idle_timeout_sends_setup_back_to_stop_a_with_its_own_text():
    report = primary_report(("idle_timeout",), texts={"idle_timeout": S14B_1MIN})
    assert read_actions._classify(report, None) == (
        "check_failed",
        "a_server",
        "admin",
        ["idle_timeout"],
    )
    assert read_actions.STOP_TEXTS["a_server"] == ("idle_timeout",)


# Preflight, on the suite's PostgreSQL ------------------------------------------------------------


@pytest.mark.postgres
def test_without_the_setting_the_report_is_unchanged(private_pg_database):
    """PostgreSQL before 18 (the suite's server): no idle_timeout item, no texts on a primary."""
    con = admin(private_pg_database)
    try:
        dba_script(con)
        out = preflight.report(config(private_pg_database, ["public.orders", "public.lines"]))
    finally:
        con.close()
    assert [i["id"] for i in out["check"]] == ITEMS
    assert "texts" not in out["full"] and "warnings" not in out["full"]


@pytest.mark.postgres
def test_a_timeout_set_to_0_changes_nothing(private_pg_database, monkeypatch):
    monkeypatch.setattr(idle_timeout, "read", lambda con: (0, "0"))
    con = admin(private_pg_database)
    try:
        dba_script(con)
        out = preflight.report(config(private_pg_database, ["public.orders", "public.lines"]))
    finally:
        con.close()
    assert [i["id"] for i in out["check"]] == ITEMS
    assert "texts" not in out["full"] and "warnings" not in out["full"]


@pytest.mark.postgres
def test_a_timeout_at_or_below_the_gap_fails_the_report_with_s14b(private_pg_database, monkeypatch):
    monkeypatch.setattr(idle_timeout, "read", lambda con: (60, "1min"))
    con = admin(private_pg_database)
    try:
        dba_script(con)
        before = server_objects(con)
        out = preflight.report(config(private_pg_database, ["public.orders", "public.lines"]))
        assert server_objects(con) == before
    finally:
        con.close()
    ids = [i["id"] for i in out["check"]]
    assert ids[ids.index("wal_cap") + 1] == "idle_timeout"
    item = next(i for i in out["check"] if i["id"] == "idle_timeout")
    assert item == dict(id="idle_timeout", ok=False, value="1min")
    assert out["ready"] is False
    assert out["full"]["texts"] == {"idle_timeout": S14B_1MIN}


@pytest.mark.postgres
def test_a_timeout_up_to_five_intervals_is_a_warning_only(private_pg_database, monkeypatch):
    monkeypatch.setattr(idle_timeout, "read", lambda con: (600, "10min"))
    con = admin(private_pg_database)
    try:
        dba_script(con)
        out = preflight.report(config(private_pg_database, ["public.orders", "public.lines"]))
    finally:
        con.close()
    item = next(i for i in out["check"] if i["id"] == "idle_timeout")
    assert item == dict(id="idle_timeout", ok=True, value="10min")
    assert out["full"]["warnings"] == [S14_1MIN] and out["full"]["texts"] == {}


@pytest.mark.postgres
def test_every_preflight_refuses_a_timeout_at_or_below_the_gap(private_pg_database, monkeypatch):
    """Before any slot is created; the interval comes from the caller (the ingest schedule)."""
    monkeypatch.setattr(idle_timeout, "read", lambda con: (600, "10min"))
    con = admin(private_pg_database)
    try:
        dba_script(con)
        cfg = config(private_pg_database, ["public.orders", "public.lines"])
        before = server_objects(con)
        # A */10 schedule: 10min is no longer than 600 s plus a minute.
        with pytest.raises(PreflightError) as refused:
            preflight.check(cfg, create_objects=True, idle_gap_s=lambda: 600)
        assert str(refused.value) == (
            "idle_replication_slot_timeout is 10min, no longer than the gap between ingest runs "
            "(about 11min), so the slot would be invalidated between runs. Set it to 0 (off), or "
            "well above 11min (above the outage you want to survive)."
        )
        assert server_objects(con) == before  # refused before anything was created
    finally:
        con.close()
