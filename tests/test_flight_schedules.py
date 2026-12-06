"""delete-source turns off its source's Flights' schedules (flight_schedules.py): the checks,
the statuses, the dry run's list, and the cleanup keeping `flights` after a failure. Local
DuckDB for cdc_ops; MotherDuck's Flight functions are a stand-in."""

from types import SimpleNamespace

import duckdb
import pytest

from cdc_flight import delete_source_flight
from cdc_flight.core.ops import ops_cleanup
from cdc_flight.core.ops.ops import Ops
from cdc_flight.core.runtime import flight_schedules
from cdc_flight.core.runtime.flightlog import Run

SOURCE, OTHER = "gone", "kept"
SELF = "00000000-0000-0000-0000-0000000000ff"


@pytest.fixture
def con(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'cdc_ops.duckdb'}' AS cdc_ops")
    assert Ops(con, "memory", "x").report({}, lambda: None) == "written"
    yield con
    con.close()


def flight(con, source, command, fid, name=None):
    con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name) "
        "VALUES (?, ?, ?, ?)",
        [source, command, fid, name or f"cdc-{source}-{command}"],
    )


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class MD:
    """The connection, with MotherDuck's Flight functions answered from `flights`:
    {id: dict(name, owner, status)} or {id: Exception} for a lookup that raises."""

    def __init__(self, con, flights, *, user="alice", update_error=None, user_error=None):
        self.con, self.flights, self.user = con, flights, user
        self.update_error, self.user_error = update_error, user_error
        self.updated, self.looked_up = [], []

    def execute(self, sql, params=()):
        if sql.startswith("SELECT current_user"):
            if self.user_error:
                raise self.user_error
            return Rows([(self.user,)])
        if "MD_GET_FLIGHT(" in sql:
            fid = params[0]
            self.looked_up.append(fid)
            f = self.flights.get(fid)
            if f is None:
                raise duckdb.CatalogException(f'Catalog Error: Flight "{fid}" not found')
            if isinstance(f, Exception):
                raise f
            return Rows([(f["name"], f["owner"], f["status"])])
        if "MD_UPDATE_FLIGHT(" in sql:
            assert "schedule_cron := ''" in sql
            if self.update_error:
                raise self.update_error
            self.updated.append(params[0])
            self.flights[params[0]]["status"] = "DISABLED"
            return Rows([(params[0],)])
        return self.con.execute(sql, params)

    def interrupt(self):
        self.con.interrupt()


def active(name, owner="alice"):
    return dict(name=name, owner=owner, status="ACTIVE")


def seeded(con):
    flight(con, SOURCE, "apply", "a")
    flight(con, SOURCE, "compact", "c")
    flight(con, SOURCE, "delete-source", SELF)
    flight(con, SOURCE, "epoch", "e")
    flight(con, SOURCE, "ingest", "i")
    flight(con, SOURCE, "preflight", "p")
    flight(con, SOURCE, "quarantine", "q")
    flight(con, OTHER, "ingest", "other-i")
    flight(con, "*", "notifier", "n")
    return MD(
        con,
        {
            "a": active("cdc-gone-apply"),
            "c": dict(name="cdc-gone-compact", owner="alice", status="DISABLED"),
            SELF: active("cdc-gone-delete-source"),
            "e": active("renamed-epoch"),
            "i": active("cdc-gone-ingest"),
            "q": active("cdc-gone-quarantine", owner="bob"),
            "other-i": active("cdc-kept-ingest"),
            "n": active("cdc-alerts"),
            # "p" is absent: MD_GET_FLIGHT's clean "not found"
        },
    )


def statuses(flights):
    return {f["command"]: f["status"] for f in flights}


def test_each_flight_is_checked_then_only_an_active_schedule_is_turned_off(con):
    md = seeded(con)
    flights = flight_schedules.unschedule(md, "memory", SOURCE, "cdc_ops", SELF)
    assert statuses(flights) == {
        "apply": "unscheduled",
        "compact": "was_unscheduled",
        "delete-source": "skipped:self",  # never looked up or updated
        "epoch": "skipped:renamed",
        "ingest": "unscheduled",
        "preflight": "skipped:missing",
        "quarantine": "skipped:owner",  # owned by someone else than the token's user
    }
    assert sorted(md.updated) == ["a", "i"]
    assert SELF not in md.looked_up
    # other sources' and the notifier's Flights are never read
    assert not {"other-i", "n"} & set(md.looked_up)
    assert not flight_schedules.any_failed(flights)
    # a re-run finds them off
    again = flight_schedules.unschedule(md, "memory", SOURCE, "cdc_ops", SELF)
    assert statuses(again)["apply"] == statuses(again)["ingest"] == "was_unscheduled"


@pytest.mark.parametrize(
    "error", [duckdb.IOException("network"), duckdb.InterruptException("watchdog")]
)
def test_a_lookup_or_update_error_is_failed_with_its_type_only(con, error):
    md = seeded(con)
    md.flights["a"] = error  # the lookup raises: not "not found", so failed, never skipped
    md.update_error = duckdb.PermissionException("token=secret-should-not-appear")
    flights = flight_schedules.unschedule(md, "memory", SOURCE, "cdc_ops", SELF)
    got = statuses(flights)
    assert got["apply"] == f"failed:{type(error).__name__}"
    assert got["ingest"] == "failed:PermissionException"
    assert "secret" not in repr(flights)
    assert flight_schedules.any_failed(flights)


def test_no_user_fails_every_flight_but_its_own(con):
    md = seeded(con)
    md.user_error = duckdb.IOException("down")
    got = statuses(flight_schedules.unschedule(md, "memory", SOURCE, "cdc_ops", SELF))
    assert got.pop("delete-source") == "skipped:self"
    assert set(got.values()) == {"failed:IOException"}
    assert md.updated == []


def test_the_dry_run_lists_the_active_ones_and_updates_nothing(con):
    md = seeded(con)
    found = flight_schedules.preview(md, "memory", SOURCE, "cdc_ops", SELF)
    assert [f["command"] for f in found] == ["apply", "ingest"]
    assert md.updated == []


def test_no_rows_and_no_cdc_ops(con):
    md = MD(con, {})
    assert flight_schedules.unschedule(md, "memory", SOURCE, "cdc_ops", SELF) == []
    assert flight_schedules.unschedule(md, "memory", SOURCE, "missing_db", SELF) is None


def owner():
    return SimpleNamespace(database="memory", source_id=SOURCE, ops_database="cdc_ops")


@pytest.mark.parametrize(
    ("dry_run", "status", "key"),
    [
        (True, "would", "would_unschedule"),
        (True, "already", "would_unschedule"),
        (False, "done", "flights"),
        (False, "already", "flights"),
        (False, "waiting", None),
        (False, "refused", None),
        (True, "refused", None),
    ],
)
def test_the_step_runs_on_the_cleanups_paths_only(con, dry_run, status, key):
    md = seeded(con)
    out = dict(status=status, detail="d", next_steps=[])
    got = delete_source_flight.schedules(
        md, owner(), SimpleNamespace(dry_run=dry_run), out, Run(), SELF
    )
    assert got["status"] == status  # never changes the deletion's status
    for k in ("would_unschedule", "flights"):
        assert (k in got) is (k == key), (k, key)
    if key is None:
        assert md.updated == []


def test_next_steps_name_what_is_left(con):
    md = seeded(con)
    md.update_error = duckdb.PermissionException("no")
    got = delete_source_flight.schedules(
        md, owner(), SimpleNamespace(dry_run=False), dict(status="done"), Run(), SELF
    )
    # in command order; no line for the Flight's own, an off one, or a missing one
    assert got["next_steps"] == [
        "turn off the schedule of cdc-gone-apply in MotherDuck, or run delete-source again",
        "cdc-gone-epoch wasn't changed (its name changed): turn off its schedule in "
        "MotherDuck if it still runs",
        "turn off the schedule of cdc-gone-ingest in MotherDuck, or run delete-source again",
        "cdc-gone-quarantine wasn't changed (it's owned by someone else): turn off its "
        "schedule in MotherDuck if it still runs",
    ]
    empty = delete_source_flight.schedules(
        MD(con, {}),
        SimpleNamespace(database="memory", source_id="none", ops_database="cdc_ops"),
        SimpleNamespace(dry_run=False),
        dict(status="done"),
        Run(),
        SELF,
    )
    assert empty["flights"] == []
    assert empty["next_steps"] == [
        "no Flights were recorded for this source: turn off their schedules in MotherDuck"
    ]


def test_the_cleanup_keeps_the_flights_rows_while_one_failed(con):
    md = seeded(con)
    md.update_error = duckdb.PermissionException("no")
    out = delete_source_flight.schedules(
        md, owner(), SimpleNamespace(dry_run=False), dict(status="done", run_id="r"), Run(), SELF
    )
    out = delete_source_flight.cleanup_ops(con, owner(), SimpleNamespace(dry_run=False), out, Run())
    assert out["ops_cleanup"] == "done" and "flights" not in out["ops_rows_removed"]
    left = con.execute(
        "SELECT count(*) FROM cdc_ops.main.flights WHERE source_id = ?", [SOURCE]
    ).fetchone()[0]
    assert left == 7
    # the re-run (`already`): the update now works, so the rows go
    md.update_error = None
    out = delete_source_flight.schedules(
        md,
        owner(),
        SimpleNamespace(dry_run=False),
        dict(status="already", run_id="r2"),
        Run(),
        SELF,
    )
    assert not flight_schedules.any_failed(out["flights"])
    out = delete_source_flight.cleanup_ops(con, owner(), SimpleNamespace(dry_run=False), out, Run())
    assert out["ops_rows_removed"]["flights"] == 7
    assert (
        ops_cleanup.remove(con, "memory", OTHER, "cdc_ops", "x", keep=("flights",))[1].get(
            "flights"
        )
        is None
    )


def test_the_step_stops_at_its_deadline_and_keeps_the_rest_for_a_rerun(con):
    md = seeded(con)
    ticks = iter(range(100))  # each clock read is one second later
    flights = flight_schedules.unschedule(
        md, "memory", SOURCE, "cdc_ops", SELF, deadline=3, clock=lambda: next(ticks)
    )
    got = statuses(flights)
    assert got["delete-source"] == "skipped:self"  # never counted against the deadline
    assert flight_schedules.DEADLINE_STATUS in got.values()
    assert flight_schedules.any_failed(flights)  # so the cleanup keeps the rows
    # a hard cap: the last Flight started still fits (its lookup and update, 2 x WATCHDOG)
    ticks = iter(range(100))
    flights = flight_schedules.unschedule(
        md, "memory", SOURCE, "cdc_ops", SELF, deadline=12, clock=lambda: next(ticks)
    )
    got = statuses(flights)
    # clock 1 and 2: 1 + 10 and 2 + 10 fit in 12; clock 3: 3 + 10 doesn't, so epoch never starts
    assert (got["apply"], got["compact"], got["epoch"]) == (
        "unscheduled",
        "was_unscheduled",
        flight_schedules.DEADLINE_STATUS,
    )
    assert flight_schedules.DEADLINE == 40


@pytest.mark.parametrize(
    ("message", "missing"),
    [
        # exactly what MD_GET_FLIGHT said for a missing id (live, 2026-12-02)
        ('Catalog Error: Flight "6344a2f8-02bd-4b4c-97f6-c62933dbf3e9" not found', True),
        ('Catalog Error: Flight "6344a2f8-02bd-4b4c-97f6-c62933dbf3e9" not found; retry', False),
        ("Catalog Error: Table with name flights not found!", False),
        ("not found", False),
    ],
)
def test_only_motherduck_s_exact_not_found_is_missing(message, missing):
    assert flight_schedules._missing(duckdb.CatalogException(message)) is missing
    assert flight_schedules._missing(duckdb.IOException(message)) is False


def test_none_recorded_only_on_the_deleting_run(con):
    other = SimpleNamespace(database="memory", source_id="none", ops_database="cdc_ops")
    real = SimpleNamespace(dry_run=False)
    done = delete_source_flight.schedules(
        MD(con, {}), other, real, dict(status="done"), Run(), SELF
    )
    assert done["next_steps"] == [
        "no Flights were recorded for this source: turn off their schedules in MotherDuck"
    ]
    # an `already` re-run after a clean cleanup reads no rows: the first run removed them
    again = delete_source_flight.schedules(
        MD(con, {}), other, real, dict(status="already"), Run(), SELF
    )
    assert again["flights"] == [] and again["next_steps"] == []
