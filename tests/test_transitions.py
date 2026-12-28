"""The upgrade transition table (deploy/transitions.py)."""

import pytest

from cdc_flight.core.ops import releases
from cdc_flight.deploy import manifest, origin, support
from cdc_flight.deploy import transitions as tr
from cdc_flight.deploy import upgrade_apply as ua


def levels(release):
    return manifest.load(release)["levels"]


def number(release):
    return tuple(int(part) for part in release.split("."))


def test_every_origin_is_an_older_release_this_tool_can_still_deploy():
    own = max(support.TIERS, key=number)
    for release in tr.ORIGINS:
        assert support.TIERS[release] == support.DEPLOY and manifest.load(release)
        assert number(release) <= number(own)


def test_a_release_cannot_forget_to_list_the_one_before_it():
    deployable = {r for r, tier in support.TIERS.items() if tier == support.DEPLOY}
    assert deployable - {origin.version()} <= set(tr.ORIGINS)


@pytest.mark.parametrize("start", [*tr.ORIGINS, "9.9.9"])
def test_a_supported_origin_upgrades_to_the_tools_release(start):
    tr.check(start, "9.9.9", "9.9.9")


@pytest.mark.parametrize(
    "origin, target",
    [("0.5.3", "9.9.9"), ("0.4.2", "9.9.9"), ("abc123", "9.9.9"), (None, "9.9.9"),
     ("0.7.0", "9.9.8")],
)  # fmt: skip
def test_an_unknown_transition_refuses(origin, target):
    with pytest.raises(tr.Unsupported):
        tr.check(origin, target, "9.9.9")


def test_the_0_5_3_to_0_6_0_graph():
    """History, not a supported path: following schema changes and the queue switch on,
    older backfill runs end first, and the shared components follow the sources."""
    gates = tr.crossed(levels("0.5.3"), levels("0.6.0"))
    assert [g.level for g in gates] == [releases.SCHEMA_FOLLOW, releases.QUEUE]
    assert tr.waited_for(gates) == (
        ("backfill",),
        ("apply", "backfill", "table-action", "table-membership"),
    )
    assert ua.ORDER == ("source", "setup", "notifier", "dive")
    with pytest.raises(tr.Unsupported):
        tr.check("0.5.3", "0.6.0", "0.6.0")


def test_a_level_raise_from_the_last_release_opens_only_its_own_gate():
    gates = tr.crossed(levels("0.7.0"), releases.STAMP)
    assert [g.level for g in gates] == [releases.FIRST_COPY_INTENT]
    assert tr.waited_for(gates) == ((), tr.BEFORE_RELEASES)
    assert tr.waited_for(tr.crossed(releases.STAMP, releases.STAMP)) == ((), ())
    # The highest gate is the level this code records: a release that raises it adds its gate.
    assert max(g.level for g in tr.GATES) == max(releases.STAMP.values())


def test_a_gate_counts_only_the_commands_the_source_deploys():
    after = {"apply": releases.STAMP["apply"], "table-membership": releases.STAMP["apply"]}
    before = dict.fromkeys(after, releases.QUEUE)
    assert releases.FIRST_COPY_INTENT in [g.level for g in tr.crossed(before, after)]
    # One command already there and one that never recorded: still closed before.
    half = {"apply": releases.STAMP["apply"]}
    assert releases.FIRST_COPY_INTENT in [g.level for g in tr.crossed(half, after)]


def run(number_, status, version):
    return dict(run_number=number_, status=status, flight_version=version)


def test_old_runs_are_the_unfinished_ones_of_an_older_version():
    listed = {
        "a": [run(3, "RUN_STATUS_RUNNING", 5), run(2, "PENDING", 4), run(1, "SUCCEEDED", 4),
              run(4, "RUN_STATUS_FAILED", 1), run(5, "NEW_STATUS", 4), run(6, "RUNNING", None)],
        "b": [run(1, "RUNNING", 9)],
    }  # fmt: skip
    assert tr.old_runs(listed.get, {"a": 5}) == [("a", 2), ("a", 5), ("a", 6)]
    assert tr.old_runs(listed.get, {"b": None}) == [("b", 1)]  # not yet updated: all are old


@pytest.mark.parametrize("ends_at, gives_up", [(60, False), (10**9, True)])
def test_the_wait_renews_and_is_bounded(ends_at, gives_up):
    now, beats, said = [0], [], []

    def sleep(seconds):
        now[0] += seconds

    def runs(_):
        return [run(7, "RUNNING", 1)] if now[0] < ends_at else []

    def wait():
        tr.wait_for_old_runs(
            runs, {"f": 2}, clock=lambda: now[0], sleep=sleep,
            beat=lambda: beats.append(now[0]), say=said.append,
        )  # fmt: skip

    if gives_up:
        with pytest.raises(tr.StillRunning) as caught:
            wait()
        assert caught.value.runs == [("f", 7)] and now[0] == tr.RUN_WAIT_S
    else:
        wait()
        assert now[0] == ends_at
    assert len(beats) == now[0] / tr.POLL_S and said == [
        "waiting for run 7 of Flight f to end (still running the old code)"
    ]
