"""setup's backfill lanes: CDC_BACKFILL_QUEUE, the handoff to a lane's next table, and the
one-handoff-per-run rule in the backfill command."""

import pytest

from cdc_flight import cli
from cdc_flight.core.errors import SourceMismatch
from cdc_flight.core.log.retention_common import SourceDeleted
from cdc_flight.core.runtime import chain as chain_mod
from cdc_flight.core.runtime.chain import (
    FLIGHT_CONFIG,
    QUEUE_MAX_BYTES,
    BackfillChain,
    ConfigError,
    hand_off,
    parse_queue,
)

SELF_ID = "11111111-1111-1111-1111-111111111111"


class Recorder:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def __call__(self, target, overrides):
        if self.fail:
            raise RuntimeError("MD_RUN_FLIGHT failed")
        self.calls.append((target, dict(overrides)))
        return ("run", len(self.calls))


def lane(queue, **kw):
    return BackfillChain("public.a", self_flight_id=SELF_ID, queue=tuple(queue), **kw)


# ---- the config key ----------------------------------------------------------------------------


def test_the_queue_is_a_declared_backfill_key_carried_by_a_plain_retrigger():
    """Declared (MD rejects an undeclared key), and not chain state: a re-trigger of the same table
    carries it unchanged."""
    assert "CDC_BACKFILL_QUEUE" in FLIGHT_CONFIG["backfill"]
    assert "CDC_BACKFILL_QUEUE" in chain_mod.CARRIED
    env = {"CDC_BACKFILL_QUEUE": "public.b,public.c", "MOTHERDUCK_FLIGHT_ID": SELF_ID}
    made = BackfillChain.from_env("public.a", env)
    assert made.queue == ("public.b", "public.c")
    assert made.carried["CDC_BACKFILL_QUEUE"] == "public.b,public.c"


def test_parse_queue_drops_duplicates_and_its_own_table():
    assert parse_queue("", "public.a") == ()
    assert parse_queue("public.b, public.a,public.b,public.c", "public.a") == (
        "public.b",
        "public.c",
    )


@pytest.mark.parametrize(
    "raw",
    [
        "public",
        "public.b,",
        "public.b;drop",
        "a.b.c",
        "public.b c",
        ",".join(["s.t"] * (QUEUE_MAX_BYTES // 4 + 1)),  # over the byte cap
    ],
)
def test_a_malformed_or_oversized_queue_is_refused(raw):
    with pytest.raises(ConfigError, match="CDC_BACKFILL_QUEUE"):
        parse_queue(raw, "public.a")


def test_the_queue_cap_is_in_bytes_well_under_the_probed_config_size():
    """A probe ran a Flight with a 100 KB config value intact; the cap is 64 KB, at the byte."""
    assert QUEUE_MAX_BYTES <= 100_000 * 2 // 3
    longest = "s" * 63 + "." + "t" * 63
    n = (QUEUE_MAX_BYTES + 1) // (len(longest) + 1)  # names that fit, joined by commas
    assert len(",".join([longest] * n)) <= QUEUE_MAX_BYTES
    assert parse_queue(",".join([longest] * n), "public.a")
    over = ",".join([longest] * (n + 1))
    assert len(over) > QUEUE_MAX_BYTES
    with pytest.raises(ConfigError, match="at most"):
        parse_queue(over, "public.a")


def test_hand_off_starts_the_next_managed_table_with_the_rest():
    trigger = Recorder()
    made = lane(["public.b", "public.c", "public.d"], carried={"CDC_BACKFILL_TYPES": "text"})
    outcome = hand_off(made, {"public.b", "public.c", "public.d"}, trigger)
    assert outcome == ("handed_off", "public.b")
    [(target, overrides)] = trigger.calls
    assert target == SELF_ID
    assert overrides["CDC_BACKFILL_TABLE"] == "public.b"
    assert overrides["CDC_BACKFILL_START"] == "1"  # a new generation for the new table
    assert overrides["CDC_BACKFILL_QUEUE"] == "public.c,public.d"
    assert overrides["CDC_BACKFILL_LAST_PROGRESS"] == ""  # the next table's chain starts fresh
    assert overrides["CDC_BACKFILL_STALLED_RUNS"] == overrides["CDC_BACKFILL_WAITING_RUNS"] == "0"
    assert overrides["CDC_BACKFILL_TYPES"] == "text"  # the operator's one-off overrides carry


def test_hand_off_keeps_only_managed_tables_and_ends_an_empty_lane():
    trigger = Recorder()
    assert hand_off(lane(["public.x", "public.c"]), {"public.c"}, trigger) == (
        "handed_off",
        "public.c",
    )
    assert trigger.calls[0][1]["CDC_BACKFILL_QUEUE"] == ""
    assert hand_off(lane(["public.x"]), {"public.c"}, Recorder()) == ("empty", None)
    assert hand_off(lane([]), {"public.c"}, Recorder()) == ("empty", None)


def test_hand_off_skips_tables_that_already_have_a_generation():
    """A duplicated lane (an ambiguous trigger, a manual queued run) reaches a table the other copy
    already backfilled: it moves past it rather than starting a second generation."""
    trigger = Recorder()
    made = lane(["public.b", "public.c", "public.d"])
    outcome = hand_off(
        made, {"public.b", "public.c", "public.d"}, trigger, {"public.b"}.__contains__
    )
    assert outcome == ("handed_off", "public.c")
    assert trigger.calls[0][1]["CDC_BACKFILL_QUEUE"] == "public.d"
    everything = {"public.b", "public.c", "public.d"}
    assert hand_off(made, everything, Recorder(), everything.__contains__) == ("empty", None)


def test_has_generation_says_false_when_it_cant_tell():
    assert cli.has_generation(None, "public.b") is False


def test_hand_off_without_a_flight_id_or_with_a_failed_trigger():
    no_id = BackfillChain("public.a", self_flight_id="", queue=("public.b",))
    assert hand_off(no_id, {"public.b"}, Recorder()) == ("no_flight_id", "public.b")
    assert hand_off(lane(["public.b"]), {"public.b"}, Recorder(fail=True)) == (
        "handoff_failed",
        "public.b",
    )


# ---- cli: exactly one handoff per run, after its final outcome ---------------------------------


class Result:
    def __init__(self, status):
        self.status = status


def _lane_next(monkeypatch, *, result, outcome, raised=None, abandon=False, queue=("public.b",)):
    calls = []
    monkeypatch.setattr(
        cli, "hand_off", lambda chain, managed, trigger, started: calls.append(chain.queue)
    )
    stops = (SystemExit, ConfigError, SourceMismatch, SourceDeleted)
    cli.lane_next(
        lane(queue), {"public.b"}, result, outcome, raised, abandon, None, stops, lambda t: False
    )
    return calls


@pytest.mark.parametrize(
    "status, outcome",
    [
        ("published", "stopped"),
        ("failed", None),  # cli exits 2 before after_backfill
        ("refused", None),
        ("busy", "stopped"),
        ("snapshotting", "stalled"),
        ("waiting_for_marker", "waiting"),
        ("catching_up", "trigger_failed"),
        ("snapshotting", "disabled"),
    ],
)
def test_every_table_level_end_hands_off_once(monkeypatch, status, outcome):
    """Advance on every end of this table's chain, including failed and busy (status flags them):
    one bad table never strands the tables behind it."""
    raised = SystemExit(2) if status in ("failed", "refused") else None
    assert _lane_next(monkeypatch, result=Result(status), outcome=outcome, raised=raised) == [
        ("public.b",)
    ]


def test_no_handoff_while_the_tables_own_chain_continues(monkeypatch):
    """The table re-triggered itself: its next run hands off later, so a lane never doubles."""
    assert _lane_next(monkeypatch, result=Result("snapshotting"), outcome="triggered") == []


@pytest.mark.parametrize(
    "raised",
    [
        SourceDeleted("source s is being deleted; run delete-source to finish"),
        SourceMismatch("the store's kind changed"),
        SystemExit("CDC_BACKFILL_TYPES must be native or text"),
        ConfigError("CDC_BACKFILL_QUEUE is malformed"),
    ],
)
def test_a_source_level_stop_ends_the_lane(monkeypatch, raised):
    """Before the table had an outcome, a refusal for the whole source: handing off would only
    burn runs refusing the same way."""
    assert _lane_next(monkeypatch, result=None, outcome=None, raised=raised) == []


def test_a_table_level_crash_before_an_outcome_still_hands_off(monkeypatch):
    """An error that isn't a source-level stop (say the source dropped the connection mid-scan)
    ends this table only."""
    assert _lane_next(monkeypatch, result=None, outcome=None, raised=OSError("reset")) == [
        ("public.b",)
    ]


def test_no_queue_or_an_abandon_hands_off_nothing(monkeypatch):
    assert _lane_next(monkeypatch, result=Result("published"), outcome="stopped", queue=()) == []
    assert _lane_next(monkeypatch, result=None, outcome=None, abandon=True) == []


# ---- a failed handoff fails the run --------------------------------------------------------------


def test_a_failed_handoff_exits_nonzero_without_reporting_the_table_failed():
    """The table's own backfill succeeded: its report and alerts stay as they are. The run exits
    3 with a line naming the handoff and the lane's next table."""
    code, line = cli.handoff_failure(("handoff_failed", "public.b"), {}, None, "public.a")
    assert code == 3
    assert line == dict(status="handoff_failed", table="public.a", next_table="public.b")


@pytest.mark.parametrize(
    "handed, failure, raised",
    [
        (None, {}, None),  # no queue, or no handoff due
        (("handed_off", "public.b"), {}, None),
        (("empty", None), {}, None),
        (("no_flight_id", "public.b"), {}, None),
        # The run already failed or exited for its own reason: that stays its outcome.
        (("handoff_failed", "public.b"), {"status": "failed", "error": "ApplyError"}, None),
        (("handoff_failed", "public.b"), {}, SystemExit(3)),
    ],
)
def test_anything_else_keeps_the_runs_own_outcome(handed, failure, raised):
    assert cli.handoff_failure(handed, failure, raised, "public.a") == (None, None)
