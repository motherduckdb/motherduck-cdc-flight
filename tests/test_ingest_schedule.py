"""[ingest] schedule: ingest's cron while [ingest] enabled = true (default */3), its 2-to-60-minute
bounds, and the refusal that points [flights.ingest] schedule at it. A file without the key plans
exactly as before (the deploy golden holds that)."""

import json

import pytest
import test_deploy_flights as t

from cdc_flight.deploy import deploy_flights as df

ENABLED = {"enabled = false": "enabled = true"}


def with_schedule(tmp_path, cron, enabled=True, name="shop.toml"):
    """The example with `schedule = <cron>` under [ingest] (a TOML literal, so quotes stay)."""
    replace = {"enabled = false": f"enabled = {'true' if enabled else 'false'}\nschedule = {cron}"}
    return t.source_file(tmp_path, name=name, **replace)


def refused(path):
    with pytest.raises(df.SourceError) as exc:
        df.load_source(path)
    return str(exc.value)


def test_absent_is_the_default_cron():
    assert df.ingest_schedule(None) == df.INGEST_SCHEDULE == "*/3 * * * *"


@pytest.mark.parametrize(
    "cron, gaps",
    [
        ("*/2 * * * *", (2, 2)),
        ("*/5 * * * *", (5, 5)),
        ("0 * * * *", (60, 60)),
        ("0,30 * * * *", (30, 30)),
        ("0,50 * * * *", (10, 50)),
        ("0 0 * * *", (1440, 1440)),
        ("*/5 * * * 1-5", (5, 1440)),  # weekdays only: a weekend without runs
        ("*/5 9-17 * * *", (5, 905)),  # office hours: the night gap
    ],
)
def test_the_gaps_over_a_day(cron, gaps):
    assert df.cron_gaps(cron) == gaps


@pytest.mark.parametrize(
    "cron",
    ["*/2 * * * *", "*/3 * * * *", "*/15 * * * *", "0 * * * *", "0,50 * * * *", "7,37 * * * *"],
)
def test_crons_two_to_sixty_minutes_apart_are_accepted(cron):
    assert df.ingest_schedule(cron) == cron


@pytest.mark.parametrize(
    "value, message",
    [
        ("* * * * *", df.INGEST_SCHEDULE_FAST),
        ("*/1 * * * *", df.INGEST_SCHEDULE_FAST),
        ("0,1,30 * * * *", df.INGEST_SCHEDULE_FAST),  # irregular: its smallest gap counts
        ("0 */2 * * *", df.INGEST_SCHEDULE_SLOW),
        ("0,50 */2 * * *", df.INGEST_SCHEDULE_SLOW),  # irregular: its largest gap counts
        ("*/5 9-17 * * *", df.INGEST_SCHEDULE_SLOW),
        ("*/5 * * * 1-5", df.INGEST_SCHEDULE_SLOW),
        ("0 0 * * *", df.INGEST_SCHEDULE_SLOW),
        ("*/3 * * *", df.INGEST_SCHEDULE_CRON),
        ("every 3 minutes", df.INGEST_SCHEDULE_CRON),
        ("*/x * * * *", df.INGEST_SCHEDULE_CRON),
        ("", df.INGEST_SCHEDULE_CRON),
        (180, df.INGEST_SCHEDULE_CRON),
    ],
)
def test_a_cron_outside_the_bounds_or_not_a_cron_is_refused(value, message):
    with pytest.raises(df.SourceError) as exc:
        df.ingest_schedule(value)
    assert str(exc.value) == message


def test_the_owner_facing_texts():
    assert df.INGEST_SCHEDULE_FLIGHTS_KEY == (
        "[flights.ingest] schedule: the ingest schedule is [ingest] schedule (used while [ingest] "
        "enabled = true)"
    )
    assert (
        df.INGEST_SCHEDULE_CRON == 'ingest.schedule must be a 5-field cron, such as "*/3 * * * *"'
    )
    assert df.INGEST_SCHEDULE_FAST == (
        "ingest.schedule runs ingest more often than every 2 minutes: runs would overlap and each "
        "is billed"
    )
    assert df.INGEST_SCHEDULE_SLOW == (
        "ingest.schedule leaves more than 60 minutes between runs: the source keeps its WAL (or "
        "binlog) that long; use a shorter interval"
    )


def test_flights_ingest_schedule_points_at_the_new_key(tmp_path):
    path = t.source_file(tmp_path)
    path.write_text(path.read_text() + '\n[flights.ingest]\nschedule = "*/5 * * * *"\n')
    assert refused(path) == df.INGEST_SCHEDULE_FLIGHTS_KEY


def test_the_file_key_loads_and_is_refused_out_of_bounds(tmp_path):
    src = df.load_source(with_schedule(tmp_path, '"*/5 * * * *"'))
    assert src.ingest_schedule == "*/5 * * * *"
    assert (
        refused(with_schedule(tmp_path, '"*/1 * * * *"', name="fast.toml"))
        == df.INGEST_SCHEDULE_FAST
    )
    assert (
        refused(with_schedule(tmp_path, '"0 */2 * * *"', name="slow.toml"))
        == df.INGEST_SCHEDULE_SLOW
    )
    assert refused(with_schedule(tmp_path, "5", name="int.toml")) == df.INGEST_SCHEDULE_CRON


def test_the_schedule_is_used_only_while_enabled(tmp_path):
    off = df.load_source(with_schedule(tmp_path, '"*/5 * * * *"', enabled=False))
    assert off.ingest_schedule == "*/5 * * * *"  # kept, allowed, unused
    assert df.schedule_of(off, "ingest") == "none"
    assert df.desired(off, "ingest", {}, t.VERSION).schedule is None
    on = df.load_source(with_schedule(tmp_path, '"*/5 * * * *"', name="on.toml"))
    assert df.schedule_of(on, "ingest") == "*/5 * * * *"
    assert df.desired(on, "ingest", {}, t.VERSION).schedule == "*/5 * * * *"


def test_a_file_without_the_key_plans_and_digests_as_before(tmp_path):
    """The key's default is today's cron: the same desired Flights, so the same digest."""
    plain = df.load_source(t.source_file(tmp_path, **ENABLED))
    explicit = df.load_source(with_schedule(tmp_path, '"*/3 * * * *"', name="explicit.toml"))
    a = df.plan(None, plain, t.VERSION, mine=[], everyone=[])
    b = df.plan(None, explicit, t.VERSION, mine=[], everyone=[])
    assert df.digest("my-org", a) == df.digest("my-org", b)


def test_the_plan_shows_the_change_and_apply_sets_the_cron(tmp_path, capsys):
    md = t.FakeMD()
    assert t.run(md, t.source_file(tmp_path, **ENABLED), "--apply", capsys=capsys)[0] == 0
    ingest = md.by_name("cdc-shop-ingest")
    assert md.flights_[ingest]["summary"]["schedule_cron"] == df.INGEST_SCHEDULE
    five = with_schedule(tmp_path, '"*/5 * * * *"', name="five.toml")
    code, out = t.run(md, five, capsys=capsys)
    assert code == 0 and "update: schedule (schedule */3 * * * * -> */5 * * * *)" in out
    assert t.run(md, five, "--apply", capsys=capsys)[0] == 0
    assert md.flights_[ingest]["summary"]["schedule_cron"] == "*/5 * * * *"
    plan = json.loads(t.run(md, five, capsys=capsys)[1].splitlines()[-1])["plan"]
    assert {s["action"] for s in plan} == {"unchanged"}


def test_the_registry_records_the_custom_cron_and_its_interval(tmp_path):
    rows = [dict(command=c, name=c, id="x", version=1) for c in t.ALL]
    for cron, interval in (('"*/5 * * * *"', 300), ('"0,50 * * * *"', 3000)):
        src = df.load_source(with_schedule(tmp_path, cron, name=f"r{interval}.toml"))
        got = {r["command"]: (r["schedule"], r["interval_s"]) for r in df.registry_rows(src, rows)}
        assert got["ingest"] == (cron.strip('"'), interval)  # uneven: its largest gap


def test_a_skewed_cron_is_judged_by_its_longest_gap_not_inferred(tmp_path):
    """Eight runs two minutes apart, then a 46-minute wait: interval_s is the 46 minutes (2760 s),
    so ingest_absent waits 5 x 46 min. Inferred from the runs, the 75th-percentile gap (2 min)
    would page on every hour's long wait."""
    cron = '"0,2,4,6,8,10,12,14 * * * *"'
    src = df.load_source(with_schedule(tmp_path, cron))
    rows = [dict(command="ingest", name="ingest", id="x", version=1)]
    [row] = df.registry_rows(src, rows)
    assert (row["schedule"], row["interval_s"]) == ("0,2,4,6,8,10,12,14 * * * *", 2760)
