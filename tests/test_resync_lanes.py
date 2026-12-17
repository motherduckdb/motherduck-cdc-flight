"""resync-all's rebuild lanes (core/backfill/lanes.py): the plan, the owner texts, the release
check, the carried lane keys, the lane record in cdc_ops, and the table-action's resync-all."""

import json

import pytest
from test_action_flight import (
    BACKFILL_FLIGHT,
    Trigger,
    go,
    mirror_sql,
    needs_resync,
    rel,
    start_generation,
)
from test_ops import ops_db, row  # noqa: F401 (fixture)
from test_phase2 import Harness
from test_table_actions import LOCAL, caught_up_items

from cdc_flight import cli
from cdc_flight.core.actions import action_flight as af
from cdc_flight.core.backfill import lanes
from cdc_flight.core.runtime import chain as chain_mod
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG, BackfillChain, ConfigError, hand_off

SELF_ID = "11111111-1111-1111-1111-111111111111"
SINCE = "2026-12-17T05:00:00.123456Z"

# ---- the plan --------------------------------------------------------------------------------


def test_the_plan_balances_largest_first_then_runs_each_lane_smallest_first():
    sized = [("s.a", 100), ("s.b", 90), ("s.c", 50), ("s.d", 40), ("s.e", 10)]
    # Largest first into the lightest lane: a→0 (100), b→1 (90), c→1 (140), d→0 (140), e→0.
    assert lanes.plan(sized, 2) == [["s.e", "s.d", "s.a"], ["s.c", "s.b"]]


def test_the_plan_never_has_more_lanes_than_tables_and_breaks_ties_by_name():
    assert lanes.plan([("s.b", 0), ("s.a", 0)], 4) == [["s.a"], ["s.b"]]
    assert lanes.plan([("s.a", 5)], 2) == [["s.a"]]
    assert lanes.plan([("s.a", 1), ("s.b", 2), ("s.c", 3)], 1) == [["s.a", "s.b", "s.c"]]


def test_a_lane_whose_queue_wouldnt_fit_is_cut_and_the_rest_left_for_a_repeat(monkeypatch):
    monkeypatch.setattr(af, "queue_fits", lambda queue: len(queue) <= 2)
    assert af.fit([["s.a", "s.b", "s.c", "s.d", "s.e"], ["s.f"]]) == [
        ["s.a", "s.b", "s.c"],
        ["s.f"],
    ]


# ---- the texts (approved, verbatim) ----------------------------------------------------------


def test_the_dry_run_and_the_result_are_s15():
    assert lanes.DRY_RUN.format(n=5, lanes=2) == (
        "Rebuilds 5 tables, 2 read at a time, the smallest first in each. Each replica table keeps "
        "its data as of its Last updated time until its rebuild finishes."
    )
    assert lanes.started_text([["a", "b", "c"], ["d", "e"]]) == (
        "Started 2 rebuilds; 3 queued behind them."
    )
    assert lanes.started_text([["a"], ["b"]]) == "Started 2 rebuilds."


def test_one_table_reads_in_the_singular():
    """Singular forms (pending the user's approval): one table's dry run and result, and one
    table still queued."""
    assert lanes.dry_run_text(1, 1) == (
        "Rebuilds 1 table. Its replica table keeps its data as of its Last updated time until its "
        "rebuild finishes."
    )
    assert lanes.dry_run_text(3, 1) == lanes.DRY_RUN.format(n=3, lanes=1)
    assert lanes.started_text([["a"]]) == "Started 1 rebuild."
    assert lanes.started_text([["a", "b", "c"]]) == "Started 1 rebuild; 2 queued behind it."
    assert lanes.fallback_text("0.5.2", 1) == S22_3.replace("(3 tables", "(1 table")
    assert lanes.fallback_text(None, 1) == S22B_3.replace("(3 tables", "(1 table")
    assert lanes.fallback_text("0.5.2", 2) == S22_3.replace("(3 tables", "(2 tables")
    assert lanes.fallback_text(None, 2) == S22B_3.replace("(3 tables", "(2 tables")


S22_3 = (
    "This source's backfill Flight is on 0.5.2, which can't run rebuilds side by side, so this "
    'started one rebuild (3 tables still queued). Use the "Resync all queued tables" action again '
    "for the next one, or update the source's Flights to rebuild them side by side."
)
S22_0 = (
    "This source's backfill Flight is on 0.5.2, which can't run rebuilds side by side, so this "
    "started one rebuild."
)
S22B_3 = (
    "This source's backfill Flight doesn't report a release that runs rebuilds side by side, so "
    'this started one rebuild (3 tables still queued). Use the "Resync all queued tables" action '
    "again for the next one, or update the source's Flights to a release to rebuild them side by "
    "side."
)
S22B_0 = (
    "This source's backfill Flight doesn't report a release that runs rebuilds side by side, so "
    "this started one rebuild."
)


def test_an_older_release_is_named_s22():
    assert lanes.release_ok("0.5.2") == (False, "0.5.2")
    assert lanes.fallback_text("0.5.2", 3) == S22_3
    assert lanes.fallback_text("0.5.2", 0) == S22_0


@pytest.mark.parametrize("version", [None, "", "garbage", "0.6.0.dev3+g1a2b3c4", 7])
def test_a_version_that_says_nothing_is_s22b(version):
    """NULL, an unreadable row, garbage, a dev build: the Flight may even be newer, so the text
    names no release."""
    assert lanes.release_ok(version) == (False, None)
    assert lanes.fallback_text(None, 3) == S22B_3
    assert lanes.fallback_text(None, 0) == S22B_0


def test_the_lanes_release_and_later_run_lanes_and_a_candidate_before_it_doesnt():
    assert lanes.release_ok(lanes.LANES_RELEASE) == (True, None)
    major, minor, patch = (int(p) for p in lanes.LANES_RELEASE.split("."))
    assert lanes.release_ok(f"{major}.{minor}.{patch + 1}") == (True, None)
    candidate = f"{lanes.LANES_RELEASE}rc1"
    assert lanes.release_ok(candidate) == (False, candidate)


# ---- the inputs and the carried keys -----------------------------------------------------------


@pytest.mark.parametrize("value", ["0", "5", "two", "1.5"])
def test_cdc_lanes_is_one_to_four(value):
    with pytest.raises(af.InputError, match="CDC_LANES"):
        af.parse({"CDC_ACTION": "resync-all", "CDC_LANES": value})


def test_cdc_lanes_is_only_for_resync_all():
    assert "CDC_LANES" in FLIGHT_CONFIG["table-action"]
    dry = {"CDC_ACTION": "resync-all", "CDC_DRY_RUN": "1"}
    assert af.parse({**dry, "CDC_LANES": "3"}).values["lanes"] == 3
    assert "lanes" not in af.parse(dry).values
    with pytest.raises(af.InputError, match="CDC_LANES"):
        af.parse({"CDC_ACTION": "compact-now", "CDC_LANES": "2"})


def test_the_lane_keys_are_declared_and_carried_to_every_hand_off():
    """A re-trigger and each hand-off pass them on (they're not chain state)."""
    for key in ("CDC_BACKFILL_LANE_SINCE", "CDC_BACKFILL_LANE_ID"):
        assert key in FLIGHT_CONFIG["backfill"] and key in chain_mod.CARRIED
    env = {
        "MOTHERDUCK_FLIGHT_ID": SELF_ID,
        "CDC_BACKFILL_QUEUE": "public.b,public.c",
        "CDC_BACKFILL_LANE_SINCE": SINCE,
        "CDC_BACKFILL_LANE_ID": "run-1:0",
    }
    made = BackfillChain.from_env("public.a", env)
    assert (made.lane_since, made.lane_id) == (SINCE, "run-1:0")
    calls = []
    hand_off(made, {"public.b", "public.c"}, lambda target, o: calls.append(o) or 1)
    assert calls[0]["CDC_BACKFILL_LANE_SINCE"] == SINCE
    assert calls[0]["CDC_BACKFILL_LANE_ID"] == "run-1:0"
    assert calls[0]["CDC_BACKFILL_QUEUE"] == "public.c"


@pytest.mark.parametrize(
    "key, value",
    [("CDC_BACKFILL_LANE_SINCE", "yesterday"), ("CDC_BACKFILL_LANE_ID", "x;DROP"),
     ("CDC_BACKFILL_LANE_ID", "run:12")],
)  # fmt: skip
def test_a_malformed_lane_key_is_refused_naming_it(key, value):
    with pytest.raises(ConfigError, match=key):
        BackfillChain.from_env("public.a", {key: value})


# ---- the backfill's side: lane_next --------------------------------------------------------------


class Lane:
    def __init__(self, ended=False):
        self.ended, self.records = ended, []

    def pair(self):
        return (lambda: self.ended, lambda outcome, table: self.records.append((outcome, table)))


def _next(monkeypatch, chain, lane, managed=frozenset({"public.b", "public.c"})):
    calls = []
    monkeypatch.setattr(cli, "run_flight", lambda con, target, o: calls.append(o) or ("r", 1))
    handed = cli.lane_next(
        chain, set(managed), object(), "published", None, False, None, (SystemExit,),
        lambda t: False, lane.pair() if lane else None,
    )  # fmt: skip
    return handed, calls


def lane_chain(queue, lane_id="run-1:0"):
    return BackfillChain(
        "public.a", self_flight_id=SELF_ID, queue=tuple(queue), lane_since=SINCE, lane_id=lane_id
    )


def test_a_hand_off_moves_the_lane_row_to_the_next_table(monkeypatch):
    lane = Lane()
    handed, calls = _next(monkeypatch, lane_chain(["public.b", "public.c"]), lane)
    assert handed == ("handed_off", "public.b") and len(calls) == 1
    assert lane.records == [("handed_off", "public.b")]


def test_a_lanes_last_table_ends_its_row_done(monkeypatch):
    """The gap: a lane's last table has no queue, so before this nothing ended its row."""
    lane = Lane()
    handed, calls = _next(monkeypatch, lane_chain([]), lane)
    assert handed is None and calls == [] and lane.records == [("empty", None)]


def test_a_lane_marked_stopped_while_its_run_waited_hands_nothing_off(monkeypatch):
    """A run that sat PENDING past the idle rule, after a repeat of resync-all took its lane's
    remaining tables: it ends as a last table and doesn't start them twice."""
    lane = Lane(ended=True)
    handed, calls = _next(monkeypatch, lane_chain(["public.b", "public.c"]), lane)
    assert handed is None and calls == [] and lane.records == []


def test_setups_lanes_are_unchanged(monkeypatch):
    plain = BackfillChain("public.a", self_flight_id=SELF_ID, queue=("public.b",))
    handed, calls = _next(monkeypatch, plain, None)
    assert handed == ("handed_off", "public.b") and "CDC_BACKFILL_LANE_ID" not in calls[0]
    assert cli.lane_record(None, None, plain) is None
    assert _next(monkeypatch, BackfillChain("public.a", self_flight_id=SELF_ID), None)[0] is None


def test_a_failed_hand_off_ends_the_row_so(monkeypatch):
    lane = Lane()
    monkeypatch.setattr(
        cli, "run_flight", lambda con, target, o: (_ for _ in ()).throw(RuntimeError("no"))
    )
    handed = cli.lane_next(
        lane_chain(["public.b"]), {"public.b"}, object(), "published", None, False, None,
        (SystemExit,), lambda t: False, lane.pair(),
    )  # fmt: skip
    assert handed == ("handoff_failed", "public.b")
    assert lane.records == [("handoff_failed", "public.b")]


# ---- the record, in a local cdc_ops ------------------------------------------------------------


def _ops_at(con):
    return (con, "x", "src", "cdc_ops")


def test_the_record_starts_moves_and_ends_a_lane(stores, ops_db):  # noqa: F811
    at = _ops_at(ops_db)
    assert lanes.record_start(*at, since=SINCE, lanes={"r:0": ["s.a", "s.b"], "r:1": ["s.c"]}) == (
        "written"
    )
    rows = {r["lane_id"]: r for r in row(ops_db, "backfill_lanes")}
    assert json.loads(rows["r:0"]["tables"]) == ["s.a", "s.b"] and rows["r:0"]["running"] == "s.a"
    assert rows["r:0"]["started_at"].startswith("2026-12-17 05:00:00.123456")
    lanes.record_handoff(*at, "r:0", "handed_off", "s.b")
    lanes.record_handoff(*at, "r:1", "empty", None)
    rows = {r["lane_id"]: r for r in row(ops_db, "backfill_lanes")}
    assert rows["r:0"]["running"] == "s.b" and rows["r:0"]["last_progress_at"]
    assert rows["r:1"]["end_reason"] == "done" and rows["r:1"]["ended_at"]
    assert lanes.lane_ended(*at, "r:1") and not lanes.lane_ended(*at, "r:0")
    assert not lanes.lane_ended(*at, "r:missing")


def test_an_ended_lane_is_never_reopened(stores, ops_db):  # noqa: F811
    at = _ops_at(ops_db)
    lanes.record_start(*at, since=SINCE, lanes={"r:0": ["s.a", "s.b"]})
    lanes.record_stopped(*at, ["r:0"])
    lanes.record_handoff(*at, "r:0", "handed_off", "s.b")
    lanes.record_handoff(*at, "r:0", "empty", None)
    (only,) = row(ops_db, "backfill_lanes")
    assert only["end_reason"] == "stopped" and only["running"] == "s.a"


def _lane_row(con, lane_id, tables, running, minutes_ago, ended=False, source="src"):
    con.execute(
        "INSERT INTO cdc_ops.main.backfill_lanes (source_id,lane_id,started_at,tables,running,"
        "ended_at) VALUES (?,?,current_timestamp - ?::INTERVAL,?,?,"
        + ("current_timestamp" if ended else "NULL")
        + ")",
        [source, lane_id, f"{minutes_ago} minutes", json.dumps(tables), running],
    )


def test_a_lane_is_live_while_its_table_runs_or_it_moved_recently(stores, ops_db):  # noqa: F811
    at = _ops_at(ops_db)
    lanes.record_start(*at, since=SINCE, lanes={})  # creates the table
    _lane_row(ops_db, "fresh:0", ["s.a", "s.b"], "s.a", 5)
    _lane_row(ops_db, "busy:0", ["s.c", "s.d", "s.e"], "s.d", 300)  # an active backfill
    _lane_row(ops_db, "idle:0", ["s.f", "s.g"], "s.f", 45)
    _lane_row(ops_db, "over:0", ["s.h", "s.i"], "s.h", 600, ended=True)
    version, queued, stopped = lanes.observe(*at, active_tables={"s.d"})
    assert version is None  # no flights row: S22b
    assert queued == {"s.a", "s.b", "s.d", "s.e"} and stopped == ["idle:0"]


def test_the_backfills_release_comes_from_its_flights_row(stores, ops_db):  # noqa: F811
    at = _ops_at(ops_db)
    lanes.record_start(*at, since=SINCE, lanes={})
    ops_db.execute(
        "INSERT INTO cdc_ops.main.flights (source_id,command,package_version,written_at) VALUES "
        "('src','backfill',?,current_timestamp),('src','apply','0.5.2',current_timestamp),"
        "('other','backfill','0.5.2',current_timestamp)",
        [lanes.LANES_RELEASE],
    )
    assert lanes.observe(*at, active_tables=set())[0] == lanes.LANES_RELEASE


def test_an_unreadable_record_reads_as_no_lanes_and_no_release():
    """A local store with no cdc_ops: one rebuild (S22b), never an error."""

    class Broken:
        def execute(self, *args):
            raise RuntimeError("down")

    assert lanes.observe(Broken(), "x", "src", "cdc_ops", set()) == (None, set(), [])
    assert lanes.lane_ended(Broken(), "x", "src", "cdc_ops", "r:0") is False


# ---- resync-all on the table-action -----------------------------------------------------------


def lanes_on(h, con, version=None):
    """The harness's cdc_ops with the backfill Flight's release."""
    lanes.record_start(con, h.config.database, h.config.source_id, "cdc_ops", since=SINCE, lanes={})
    con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id,command,package_version,written_at) "
        "VALUES (?,'backfill',?,current_timestamp)",
        [h.config.source_id, version or lanes.LANES_RELEASE],
    )


def four_need_a_resync(h, monkeypatch, sizes=None):
    caught_up_items(h)
    tables = ["public.items", "public.other", "public.third", "public.fourth"]
    for hours, table in zip((1, 3, 2, 4), tables):
        needs_resync(h, table, hours)
    sizes = sizes or {
        "public.items": 40,
        "public.other": 30,
        "public.third": 20,
        "public.fourth": 10,
    }
    monkeypatch.setattr(lanes, "sizes", lambda execute, mirror, names: {t: sizes[t] for t in names})
    return tables


@LOCAL
def test_resync_all_starts_every_table_in_lanes(stores, tmp_path, ops_db, monkeypatch):  # noqa: F811
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    would = go(h, dry_run="1", action="resync-all")
    assert would["status"] == "would" and would["detail"] == lanes.DRY_RUN.format(n=4, lanes=2)
    # Largest first into the lighter lane: items (40) → 0, other (30) → 1, third (20) → 1
    # (30 < 40), fourth (10) → 0 (40 < 50); then each lane smallest first.
    assert would["observed"]["lanes"] == [
        ["public.fourth", "public.items"],
        ["public.third", "public.other"],
    ]
    trigger = Trigger()
    run_id = "run-lanes"
    out = go(h, trigger=trigger, action="resync-all", preview_id=would["preview_id"], run_id=run_id)
    assert out["status"] == "done" and out["detail"] == "Started 2 rebuilds; 2 queued behind them."
    assert out["remaining"] == 0 and out["next_steps"] == [] and out["lanes_failed"] == 0
    (_, first), (_, second) = trigger.calls
    assert first["CDC_BACKFILL_TABLE"] == "public.fourth"
    assert first["CDC_BACKFILL_QUEUE"] == "public.items"
    assert second["CDC_BACKFILL_TABLE"] == "public.third"
    assert second["CDC_BACKFILL_QUEUE"] == "public.other"
    assert first["CDC_BACKFILL_LANE_ID"] == f"{run_id}:0" and second["CDC_BACKFILL_LANE_ID"] == (
        f"{run_id}:1"
    )
    since = first["CDC_BACKFILL_LANE_SINCE"]
    assert since == second["CDC_BACKFILL_LANE_SINCE"] and chain_mod.LANE_SINCE.fullmatch(since)
    for _, passed in trigger.calls:
        assert set(passed) <= set(FLIGHT_CONFIG["backfill"])
    rows = {r["lane_id"]: r for r in row(ops_db, "backfill_lanes")}
    assert json.loads(rows[f"{run_id}:0"]["tables"]) == ["public.fourth", "public.items"]
    assert rows[f"{run_id}:1"]["running"] == "public.third"
    # One audit row per lane head.
    heads = {
        r[0]
        for r in mirror_sql(
            h, "SELECT relation_id FROM {m}runs WHERE run_id=?", [run_id]
        ).fetchall()
    }
    assert heads == {rel(h, "public.fourth"), rel(h, "public.third")}


@LOCAL
def test_cdc_lanes_sets_how_many_run_at_once(stores, tmp_path, ops_db, monkeypatch):  # noqa: F811
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    one = go(h, dry_run="1", action="resync-all", lanes="1")
    assert one["observed"]["lanes"] == [
        ["public.fourth", "public.third", "public.other", "public.items"]
    ]
    four = go(h, dry_run="1", action="resync-all", lanes="4")
    assert len(four["observed"]["lanes"]) == 4
    assert four["detail"] == lanes.DRY_RUN.format(n=4, lanes=4)


@LOCAL
def test_a_repeat_leaves_live_lanes_alone_and_restarts_a_stopped_ones_tables(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
):
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    start_generation(h, "public.fourth")  # lane 0's head runs
    src = h.config.source_id
    _lane_row(ops_db, "old:0", ["public.fourth", "public.items"], "public.fourth", 120, source=src)
    _lane_row(ops_db, "old:1", ["public.third", "public.other"], "public.third", 45, source=src)
    would = go(h, dry_run="1", action="resync-all")
    # items waits in live lane 0; lane 1 is stopped, so its two tables start again.
    assert sorted(t for lane in would["observed"]["lanes"] for t in lane) == [
        "public.other",
        "public.third",
    ]
    assert {r["lane_id"]: r["ended_at"] for r in row(ops_db, "backfill_lanes")}["old:1"] is None
    out = go(h, trigger=Trigger(), action="resync-all", preview_id=would["preview_id"])
    assert out["status"] == "done"
    ended = {r["lane_id"]: r["end_reason"] for r in row(ops_db, "backfill_lanes")}
    assert ended["old:1"] == "stopped" and ended["old:0"] is None


@LOCAL
@pytest.mark.parametrize(
    "version, text", [("0.5.2", S22_3), (None, S22B_3), ("garbage", S22B_3),
                      ("0.6.0.dev3+g1a2b3c4", S22B_3)],
)  # fmt: skip
def test_an_old_or_unknown_backfill_gets_one_table_and_no_lane_keys(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
    version,
    text,  # noqa: F811
):
    """None: no flights row at all."""
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    if version is not None:
        lanes_on(h, ops_db, version)
    would = go(h, dry_run="1", action="resync-all")
    assert would["observed"]["lanes"] == [["public.fourth"]] and would["remaining"] == 3
    assert would["observed"]["lane_release"] is False
    trigger = Trigger()
    out = go(h, trigger=trigger, action="resync-all", preview_id=would["preview_id"])
    assert out["detail"] == text and out["next_steps"] == ["resync-all again"]
    assert trigger.calls == [
        (
            BACKFILL_FLIGHT,
            {
                "CDC_BACKFILL_TABLE": "public.fourth",
                "CDC_BACKFILL_START": "1",
                "CDC_BACKFILL_TYPES": "",
            },
        )
    ]
    assert lanes.observe(ops_db, "x", h.config.source_id, "cdc_ops", set())[1:] == (set(), [])


@LOCAL
def test_an_old_backfill_with_one_table_left_says_so_without_a_count(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
):
    h = Harness(stores, tmp_path)
    caught_up_items(h)
    needs_resync(h, "public.items", 1)
    monkeypatch.setattr(lanes, "sizes", lambda execute, mirror, names: dict.fromkeys(names, 0))
    lanes_on(h, ops_db, "0.5.2")
    would = go(h, dry_run="1", action="resync-all")
    out = go(h, trigger=Trigger(), action="resync-all", preview_id=would["preview_id"])
    assert out["detail"] == S22_0 and out["next_steps"] == []


@LOCAL
def test_a_lane_whose_trigger_failed_is_ended_and_the_others_still_start(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
):
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    would = go(h, dry_run="1", action="resync-all")

    class Second(Trigger):
        def __call__(self, target, overrides):
            if self.calls:
                raise RuntimeError("no")
            return super().__call__(target, overrides)

    out = go(h, trigger=Second(), action="resync-all", preview_id=would["preview_id"], run_id="r2")
    assert out["status"] == "done" and out["lanes_failed"] == 1
    assert out["next_steps"] == ["resync-all again"]
    ended = {r["lane_id"]: r["end_reason"] for r in row(ops_db, "backfill_lanes")}
    assert ended == {"r2:0": None, "r2:1": "handoff_failed"}


@LOCAL
def test_resync_all_with_lanes_follows_the_table_action_chart(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
    capsys,
):
    from test_explainer import drift

    from cdc_flight.core.runtime.flightlog import Run

    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    would = go(h, dry_run="1", action="resync-all")
    capsys.readouterr()
    go(h, trigger=Trigger(), run=Run(), action="resync-all", preview_id=would["preview_id"])
    assert not drift("table-action", capsys.readouterr().out, required=["claim", "trigger"])


@LOCAL
def test_a_cut_queue_counts_only_what_started_and_asks_for_a_repeat(
    stores,
    tmp_path,
    ops_db,  # noqa: F811
    monkeypatch,
):
    """A lane's queue that wouldn't fit is cut (no new text): S15 counts the tables actually
    queued, and the rest wait for a repeat ("resync-all again")."""
    h = Harness(stores, tmp_path)
    four_need_a_resync(h, monkeypatch)
    lanes_on(h, ops_db)
    monkeypatch.setattr(af, "queue_fits", lambda queue: len(queue) == 0)  # heads only
    would = go(h, dry_run="1", action="resync-all")
    assert would["detail"] == lanes.DRY_RUN.format(n=2, lanes=2) and would["remaining"] == 2
    assert would["next_steps"] == ["resync-all again"]
    trigger = Trigger()
    out = go(h, trigger=trigger, action="resync-all", preview_id=would["preview_id"])
    assert out["detail"] == "Started 2 rebuilds." and out["remaining"] == 2
    assert out["next_steps"] == ["resync-all again"]
    assert [o["CDC_BACKFILL_QUEUE"] for _, o in trigger.calls] == ["", ""]


def test_a_lane_whose_row_was_never_written_hands_off_as_usual(stores, ops_db, monkeypatch):  # noqa: F811
    """The row insert is best effort, so a lane may run with no row. It isn't "ended" (the
    hand-off goes ahead), and the row updates are no-ops."""
    at = _ops_at(ops_db)
    lanes.record_start(*at, since=SINCE, lanes={})  # the table exists; this lane's row doesn't

    class Config:
        database, source_id = "x", "src"

    monkeypatch.setattr(cli, "OPS_DATABASE", lambda: "cdc_ops")
    env = {
        "MOTHERDUCK_FLIGHT_ID": SELF_ID,
        "CDC_BACKFILL_QUEUE": "public.b,public.c",
        "CDC_BACKFILL_LANE_SINCE": SINCE,
        "CDC_BACKFILL_LANE_ID": "lost:0",
    }
    chain = BackfillChain.from_env("public.a", env)  # as the Flight builds it (keys carried)
    pair = cli.lane_record(ops_db, Config(), chain)
    assert pair[0]() is False
    calls = []
    monkeypatch.setattr(cli, "run_flight", lambda con, target, o: calls.append(o) or ("r", 1))
    handed = cli.lane_next(
        chain, {"public.b", "public.c"}, object(), "published", None, False, None, (SystemExit,),
        lambda t: False, pair,
    )  # fmt: skip
    assert handed == ("handed_off", "public.b") and len(calls) == 1
    assert calls[0]["CDC_BACKFILL_LANE_ID"] == "lost:0"
    assert row(ops_db, "backfill_lanes") == []
    assert lanes.record_handoff(*at, "lost:0", "empty", None) == "written"  # a no-op UPDATE
    assert row(ops_db, "backfill_lanes") == []


def test_a_lane_just_handed_on_keeps_its_running_table_from_a_repeat(stores, ops_db):  # noqa: F811
    """Right after a hand-off the next table's run may still be PENDING, with no active backfill:
    the lane is live by its progress, and its running table is queued, not started again."""
    at = _ops_at(ops_db)
    lanes.record_start(*at, since=SINCE, lanes={"r:0": ["s.t1", "s.t2", "s.t3"]})
    lanes.record_handoff(*at, "r:0", "handed_off", "s.t2")  # last_progress_at = now
    _, queued, stopped = lanes.observe(*at, active_tables=set())
    assert queued == {"s.t2", "s.t3"} and stopped == []
