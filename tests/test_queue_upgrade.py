"""A source running as released 0.5.3 does (below the queue's release level: Setup's two
lanes, actions that start backfills directly), upgraded to the durable queue while it is busy.
The levels are forced in the test (0.5.3 itself records 8, main 9; both are below the queue);
`Platform` is the queue's end-to-end stand-in for MotherDuck's Flight runs."""

import uuid
from types import SimpleNamespace

import duckdb
import pytest
from test_action_flight import go
from test_queue_e2e import (
    BACKFILL_FLIGHT,
    NAMES,
    Killed,
    SetupConnection,
    platform,  # noqa: F401 (fixture)
)

from cdc_flight import cli
from cdc_flight.core.backfill import backfill as backfill_mod
from cdc_flight.core.backfill import queue, queue_spec
from cdc_flight.core.ops import releases
from cdc_flight.core.setup import inputs as setup_inputs
from cdc_flight.core.setup import read_actions
from cdc_flight.core.setup.read_actions import Context
from cdc_flight.deploy import setup_flight

pytestmark = pytest.mark.postgres

STAMPED = ("apply", "backfill", "table-action", "table-membership")
QUEUE_TABLES = ("backfill_requests", "backfill_batches", "backfill_queue", "backfill_wake")


def levels(platform, **by_command):  # noqa: F811
    for command, level in by_command.items():
        platform.backfill.execute(
            "INSERT OR REPLACE INTO {s}releases (command,keyless_guard) VALUES (?,?)",
            [command.replace("_", "-"), level],
        )


def released(platform, monkeypatch):  # noqa: F811
    """The store as 0.5.3 leaves it: level 9, no queue tables."""
    for command in STAMPED:
        monkeypatch.setitem(releases.STAMP, command, releases.SCHEMA_FOLLOW)
        levels(platform, **{command.replace("-", "_"): releases.SCHEMA_FOLLOW})
    for table in QUEUE_TABLES:
        platform.backfill.execute(f"DROP TABLE IF EXISTS {{m}}{table}")
    assert not queue.enabled(platform.backfill)
    slots = platform.slots

    def slots_or_none():  # no queue table yet, so no slot is taken
        try:
            return slots()
        except duckdb.CatalogException:
            return 0

    monkeypatch.setattr(platform, "slots", slots_or_none)


def upgrade(platform, monkeypatch):  # noqa: F811
    """The deploy of the queue's release: every Flight records its level."""
    for command in STAMPED:
        monkeypatch.setitem(releases.STAMP, command, releases.QUEUE)
        levels(platform, **{command.replace("-", "_"): releases.QUEUE})
    assert queue.enabled(platform.backfill)


def start_lanes(platform, monkeypatch):  # noqa: F811
    """Setup's start below the level: its own trigger, one lane head at a time."""
    con = SetupConnection(platform)
    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: BACKFILL_FLIGHT)
    trigger = setup_flight.make_trigger_backfill(con, "owner")
    lanes = read_actions.lanes_of(list(platform.tables))
    for lane in lanes:
        assert trigger("shop", lane[0], queue=lane[1:])
    return lanes


def generations(platform):  # noqa: F811
    """{table: [its generations' states, oldest first]}."""
    out = {}
    for table, state in platform.rows(
        "SELECT t.table_name,g.state FROM {m}generations g JOIN {s}tables t USING (relation_id) "
        "ORDER BY g.created_at"
    ):
        out.setdefault(table, []).append(state)
    return out


def copying(platform):  # noqa: F811
    """The tables a run holds now."""
    return sorted(
        r[0]
        for r in platform.rows(
            "SELECT t.table_name FROM {m}generations g JOIN {s}tables t USING (relation_id) "
            "WHERE g.state IN ('snapshotting','catching_up') AND g.expires_at>current_timestamp"
        )
    )


ONE_EACH = {name: ["published"] for name in NAMES}


def test_setups_lanes_in_flight_are_imported_once_and_nothing_is_copied_twice(
    platform,  # noqa: F811
    monkeypatch,
):
    released(platform, monkeypatch)
    lanes = start_lanes(platform, monkeypatch)
    platform.step()  # each lane's first table: started, its next run waiting
    platform.step()
    handed = [config for _, config in platform.pending]
    assert len(handed) == len(lanes) == 2
    assert any(c.get("CDC_BACKFILL_QUEUE") for c in handed)
    assert platform.rows("SELECT count(*) FROM {m}generations") == [(2,)]
    upgrade(platform, monkeypatch)
    # The platform can deliver a hand-off twice.
    platform.pending.append(next(p for p in platform.pending if p[1].get("CDC_BACKFILL_QUEUE")))
    platform.writes = 4
    platform.pump()
    assert generations(platform) == ONE_EACH
    assert platform.requests() == dict.fromkeys(NAMES, "complete")
    ((imports,),) = platform.rows(
        "SELECT count(*) FROM {m}backfill_batches WHERE batch_id LIKE 'import-%'"
    )
    assert imports == 1
    platform.assert_copied()
    assert platform.run_apply() == []


def kill_lane(platform, monkeypatch, overrides):  # noqa: F811
    """A lane's run under the old rules, gone mid copy: its lease stays until it expires."""
    scan = backfill_mod.Backfill.scan_chunk
    seen = []

    def dying(self, *args, **kwargs):
        seen.append(1)
        if len(seen) == 2:
            raise Killed
        return scan(self, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(backfill_mod.Backfill, "scan_chunk", dying)
        m.setattr(backfill_mod.Backfill, "release_generation", lambda *a: None)
        m.setattr(cli, "lane_next", lambda *a, **k: None, raising=False)
        with pytest.raises(Killed):
            platform.run_backfill(overrides)
    platform.pending.clear()


def age(platform):  # noqa: F811
    """The old run's lease runs out and nobody has touched its generation for an hour."""
    platform.backfill.execute(
        "UPDATE {m}generations SET expires_at=current_timestamp-INTERVAL 1 SECOND,"
        "updated_at=current_timestamp-INTERVAL 1 HOUR "
        "WHERE state IN ('snapshotting','catching_up')"
    )


def old_lane_run(platform):  # noqa: F811
    big, _, third = platform.tables
    return {"CDC_BACKFILL_TABLE": big, "CDC_BACKFILL_QUEUE": third}


def test_a_running_old_backfill_is_left_alone_and_its_hand_off_resumes_it(
    platform,  # noqa: F811
    monkeypatch,
):
    released(platform, monkeypatch)
    kill_lane(platform, monkeypatch, old_lane_run(platform))
    assert copying(platform) == ["big"]
    ((generation,),) = platform.rows("SELECT generation_id FROM {m}generations")
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    platform.action(action="start-snapshot", table=platform.tables[1])
    platform.pump()  # new workers, while the old run still holds big
    assert generations(platform) == {"big": ["snapshotting"], "pairs": ["published"]}
    assert "big" not in platform.requests()
    age(platform)  # the old run ends and hands off, on the new code
    hand_off = {**old_lane_run(platform), "CDC_BACKFILL_START": "0"}
    platform.trigger(BACKFILL_FLIGHT, hand_off)
    platform.pump()
    assert generations(platform) == ONE_EACH
    assert platform.rows(
        "SELECT g.generation_id FROM {m}generations g JOIN {s}tables t USING (relation_id) "
        "WHERE t.table_name='big'"
    ) == [(generation,)]
    platform.assert_copied()


def test_a_dead_old_lane_is_adopted_by_applys_wake(platform, monkeypatch):  # noqa: F811
    released(platform, monkeypatch)
    kill_lane(platform, monkeypatch, old_lane_run(platform))
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    assert platform.run_apply() == []  # still leased: nothing to wake for
    age(platform)
    ((_, config),) = platform.run_apply()
    assert config == queue_spec.WORKER_CONFIG
    platform.pump()
    assert generations(platform) == {"big": ["published"]}
    platform.assert_copied("big")


def test_a_hand_off_to_the_lanes_next_table_after_the_upgrade_claims_it(platform, monkeypatch):  # noqa: F811
    """The other shape a 0.5.3 run hands on: the NEXT table, with START=1."""
    released(platform, monkeypatch)
    start_lanes(platform, monkeypatch)
    third = platform.tables[2]
    for _ in range(40):
        if any(c.get("CDC_BACKFILL_TABLE") == third for _, c in platform.pending):
            break
        platform.step()
    ((_, config),) = [p for p in platform.pending if p[1].get("CDC_BACKFILL_TABLE") == third]
    assert config.get("CDC_BACKFILL_START") != "0", config
    assert "third" not in generations(platform)
    upgrade(platform, monkeypatch)
    platform.pump()
    assert generations(platform) == ONE_EACH
    assert platform.requests()["third"] == "complete"
    platform.assert_copied()


def action(platform, **env):  # noqa: F811
    """(preview, result) of one table action, whatever the result."""
    h = SimpleNamespace(
        apply=platform.apply,
        config=platform.backfill.config,
        store=SimpleNamespace(con=platform.backfill.con),
    )
    preview = go(h, dry_run="1", **env)
    if preview["status"] != "would":
        return preview, None
    return preview, lambda: go(
        h,
        trigger=platform.trigger,
        run_id=str(uuid.uuid4()),
        preview_id=preview["preview_id"],
        **env,
    )


def request_rows(platform):  # noqa: F811
    if not platform.rows(
        "SELECT count(*) FROM duckdb_tables() WHERE table_name='backfill_requests' "
        f"AND database_name='{platform.backfill.config.mirror_database}'"
    )[0][0]:
        return []
    return platform.rows("SELECT table_name,state FROM {m}backfill_requests")


@pytest.mark.parametrize("behind", ["apply", "backfill"])
def test_nothing_enqueues_until_backfill_and_apply_are_both_at_the_level(
    platform,  # noqa: F811
    monkeypatch,
    behind,
):
    released(platform, monkeypatch)
    ahead = {c.replace("-", "_"): releases.QUEUE for c in STAMPED if c != behind}
    levels(platform, **ahead)
    for command in STAMPED:  # each run records its own level: the one behind still old
        if command != behind:
            monkeypatch.setitem(releases.STAMP, command, releases.QUEUE)
    assert not queue.enabled(platform.backfill)
    big = platform.tables[0]
    _, confirm = action(platform, action="start-snapshot", table=big)
    assert confirm()["status"] == "done"
    ((_, config),) = platform.pending
    assert config["CDC_BACKFILL_TABLE"] == big  # the direct trigger, not a queue worker
    assert request_rows(platform) == []
    assert platform.run_apply() == []
    platform.pump()
    assert request_rows(platform) == []
    platform.assert_copied("big")


def test_actions_while_an_old_run_still_holds_a_table(platform, monkeypatch):  # noqa: F811
    """The deploy recorded the level while a 0.5.3 run is mid copy: no second generation."""
    released(platform, monkeypatch)
    kill_lane(platform, monkeypatch, old_lane_run(platform))
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    big = platform.tables[0]
    preview, _ = action(platform, action="start-snapshot", table=big)
    assert preview["status"] == "refused", preview
    assert preview["detail"] == "a backfill is already running for this table"
    platform.pump()
    assert generations(platform)["big"] == ["snapshotting"], generations(platform)
    age(platform)
    platform.run_apply()
    platform.pump()
    assert generations(platform)["big"] == ["published"], (
        generations(platform),
        platform.requests(),
    )
    platform.assert_copied("big")


def test_a_preview_made_before_the_upgrade_and_confirmed_after(platform, monkeypatch):  # noqa: F811
    released(platform, monkeypatch)
    big = platform.tables[0]
    preview, confirm = action(platform, action="start-snapshot", table=big)
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    out = confirm()
    assert out["status"] == "done" and out["detail"].startswith("queued: "), out
    platform.pump()
    assert generations(platform) == {"big": ["published"]}
    assert platform.requests() == {"big": "complete"}
    assert [c for c in platform.ran if c[1]] == []


def test_a_first_copy_abandoned_before_the_upgrade_is_queued_again_only_when_asked(
    platform,  # noqa: F811
    monkeypatch,
):
    released(platform, monkeypatch)
    big, _, third = platform.tables
    kill_lane(platform, monkeypatch, old_lane_run(platform))
    platform.backfill.execute("UPDATE {m}generations SET expires_at=NULL")
    platform.backfill.abandon(big)
    assert generations(platform) == {"big": ["abandoned"]}
    upgrade(platform, monkeypatch)
    # A late hand-off of another lane names big: an import does not bring it back.
    platform.trigger(BACKFILL_FLIGHT, {"CDC_BACKFILL_TABLE": third, "CDC_BACKFILL_QUEUE": big})
    platform.pump()
    assert platform.requests() == {"third": "complete"}
    platform.action(action="start-snapshot", table=big)
    platform.pump()
    assert generations(platform)["big"] == ["abandoned", "published"]
    assert platform.requests()["big"] == "complete"
    platform.assert_copied("big", "third")


def test_live_requests_across_a_rollback_and_a_second_upgrade(platform, monkeypatch):  # noqa: F811
    released(platform, monkeypatch)
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    big, pairs, _ = platform.tables
    platform.action(action="start-snapshot", table=big)
    platform.action(action="start-snapshot", table=pairs)
    platform.pending.clear()
    released_levels = {c.replace("-", "_"): releases.SCHEMA_FOLLOW for c in STAMPED}
    for command in STAMPED:
        monkeypatch.setitem(releases.STAMP, command, releases.SCHEMA_FOLLOW)
    levels(platform, **released_levels)
    assert platform.run_apply() == []  # below the level apply wakes nothing
    platform.trigger(BACKFILL_FLIGHT, {"CDC_BACKFILL_TABLE": big})  # rebuilt the old way
    platform.pump()
    assert generations(platform) == {"big": ["published"]}
    assert dict(request_rows(platform)) == {"big": "queued", "pairs": "queued"}
    upgrade(platform, monkeypatch)
    ((_, config),) = platform.run_apply()
    platform.trigger(BACKFILL_FLIGHT, config)
    platform.pump()
    assert platform.requests() == {"big": "complete", "pairs": "complete"}
    assert generations(platform) == {"big": ["published"], "pairs": ["published"]}


def test_status_of_a_released_start_reads_the_queue_after_the_upgrade():
    class Deploy:
        def backfills_unconfirmed(self, source, lanes, *, since):
            # 30 minutes on: the queued table, and one nothing asked for, have not started
            return ["public.orders", "public.dead"]

        def backfills_progress(self, source, tables):
            return {}

        def queue_requests(self, source):
            return {
                "public.orders": ("queued", None, None),
                "public.shared": ("blocked", "refused", "the table has no key"),
            }

    deploy = Deploy()
    ctx = Context(con=None, run_id="r", user="owner_a", deploy=read_actions.Deploy(
        backfills_unconfirmed=deploy.backfills_unconfirmed,
        backfills_progress=deploy.backfills_progress,
        queue_requests=deploy.queue_requests,
    ))  # fmt: skip
    body = dict(
        stop="done",
        code="start_ok",
        at="2026-12-27T00:00:00+00:00",
        progress=dict(backfills=["public.orders", "public.shared", "public.dead"]),
    )
    inputs = setup_inputs.parse({"CDC_ACTION": "status", "CDC_SOURCE_ID": "shop"})
    out = read_actions.status(ctx, inputs, rows={"shop": body})
    assert [b["state"] for b in out.full["backfills"]] == ["waiting", "failed", "not_started"]
    # A table nothing asked for is still flagged; a queued one isn't.
    assert out.full["unconfirmed"] == ["public.dead"]


def test_old_runs_take_no_slot_and_the_queue_keeps_to_its_own_limit(platform, monkeypatch):  # noqa: F811
    released(platform, monkeypatch)
    kill_lane(platform, monkeypatch, {"CDC_BACKFILL_TABLE": platform.tables[0]})
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    platform.action(action="start-snapshot", table=platform.tables[1])
    platform.action(action="start-snapshot", table=platform.tables[2])
    for _ in range(2):  # each worker's first run: its claim holds a slot until the chain ends
        target, config = platform.pending.pop(0)
        platform.run_backfill(config)
    assert platform.slots() == 2
    ((unfinished,),) = platform.rows(
        "SELECT count(*) FROM {m}generations WHERE state IN ('snapshotting','catching_up')"
    )
    assert unfinished == 3 and "big" not in platform.requests()  # one old run, two queued
    platform.pump()
    assert platform.most_slots == 2


def copied_the_old_way(platform, monkeypatch):  # noqa: F811
    """Every table live below the level, then every one needing a resync."""
    released(platform, monkeypatch)
    start_lanes(platform, monkeypatch)
    platform.pump()
    platform.assert_copied()
    platform.hold(*NAMES)


def test_a_resync_preview_made_before_the_upgrade_is_queued_once_when_confirmed_after(
    platform,  # noqa: F811
    monkeypatch,
):
    copied_the_old_way(platform, monkeypatch)
    big = platform.tables[0]
    _, confirm = action(platform, action="resync", table=big, expected_state="needs_resync")
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    out = confirm()
    assert out["status"] == "done" and out["detail"].startswith("queued: "), out
    assert platform.requests() == {"big": "queued"}


def test_a_resync_all_preview_of_one_table_does_not_confirm_a_batch(platform, monkeypatch):  # noqa: F811
    copied_the_old_way(platform, monkeypatch)
    preview, confirm = action(platform, action="resync-all")
    assert preview["remaining"] == 2, preview  # one table per use, before the upgrade
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    out = confirm()
    assert out["status"] == "refused", out
    assert request_rows(platform) == [] and platform.pending == []
    _, confirm = action(platform, action="resync-all")
    assert confirm()["detail"] == "rebuild queue: queued 3 tables"


def test_resync_all_while_an_old_run_still_holds_a_table(platform, monkeypatch):  # noqa: F811
    copied_the_old_way(platform, monkeypatch)
    big = platform.tables[0]
    _, confirm = action(platform, action="resync", table=big, expected_state="needs_resync")
    assert confirm()["status"] == "done"
    kill_lane(platform, monkeypatch, platform.pending.pop()[1])
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    _, confirm = action(platform, action="resync-all")
    assert confirm()["detail"] == "rebuild queue: queued 2 tables"
    platform.pump()
    assert platform.requests() == {"pairs": "complete", "third": "complete"}
    assert generations(platform)["big"] == ["published", "snapshotting"]  # one active


def test_a_blocked_request_is_closed_by_apply_once_the_old_way_copied_the_table(
    platform,  # noqa: F811
    monkeypatch,
):
    released(platform, monkeypatch)
    upgrade(platform, monkeypatch)
    queue.initialize(platform.backfill)
    big = platform.tables[0]
    platform.action(action="start-snapshot", table=big)
    platform.pending.clear()
    platform.backfill.execute(
        "UPDATE {m}backfill_requests SET state='blocked',reason_code='other'"
    )
    for command in STAMPED:  # rolled back, and the table copied by a direct run
        monkeypatch.setitem(releases.STAMP, command, releases.SCHEMA_FOLLOW)
        levels(platform, **{command.replace("-", "_"): releases.SCHEMA_FOLLOW})
    platform.trigger(BACKFILL_FLIGHT, {"CDC_BACKFILL_TABLE": big})
    platform.pump()
    upgrade(platform, monkeypatch)
    assert platform.run_apply() == []  # closed by apply itself: no worker to start
    assert platform.requests() == {"big": "complete"}
