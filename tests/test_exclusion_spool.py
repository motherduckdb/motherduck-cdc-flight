"""Column exclusion in the spool and the store's recovery (exclusion.py; dev-docs/log-format.md,
format 3): the replay rule by position, widening within a unit, and a durable open unit's
descriptors read back with their exclusion sets.

- past a durable prefix, a Relation message of a table with exclusions runs the catalog
  check; inside it, the recorded set at that position applies and the check never runs;
- within a unit a set only widens (a verdict that drops a name keeps it);
- each change is an event at the relation's next frame position;
- a durable open unit whose descriptors carry an exclusion set recovers them (the side
  table), and replaying the same wire through a spool with those recorded sets is
  byte-identical, whether the widening frame was durable or not.
"""

import pgstream
import pytest
from test_format3_cut import LAYOUT, commit
from test_format3_protocol import binding, config
from test_sql_fold_e2e import OID, Side

from cdc_flight import exclusion as ex
from cdc_flight import format3 as f3
from cdc_flight.spool2 import Spool

COLS = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "b", 25, -1))
REL = pgstream.relation(101, "public", "items", "f", COLS)


def spool(**kwargs):
    return Spool(
        config(),
        {101: ("id",)},
        900,
        "m",
        binding=binding(),
        start_lsn=90,
        unit_config=f3.UnitConfig(max_commits=5, chunk_frames=3),
        clock=lambda: 0.0,
        protocol=3,
        **kwargs,
    )


def txn(s, lsn, *messages):
    out = []
    for wire in (pgstream.begin(lsn, lsn, 7), *messages, pgstream.commit(lsn, lsn + 5, lsn)):
        out.extend(s.feed(wire))
    return out


def test_past_the_prefix_the_check_runs_and_a_set_only_widens():
    calls = []

    def verify(oid, relation):
        calls.append(oid)
        names = frozenset({"b"}) if len(calls) > 1 else frozenset()
        return names, "verified" if names else None, None

    s = spool(exclusions={101: {"a"}}, verify=verify)
    s.feed(REL)
    assert s.exclusions[101] == {"a"}  # a verdict of nothing keeps "a": it only widens
    txn(s, 100, pgstream.insert(101, ("1", "x", "y")))
    s.feed(REL)  # a later Relation message: the check widens to b
    assert calls == [101, 101] and s.exclusions[101] == {"a", "b"}
    (event,) = s.drain_exclusion_events()
    assert event[:5] == (101, 90, 2, frozenset({"a", "b"}), "verified")


def test_inside_a_durable_prefix_the_recorded_set_applies_and_no_check_runs():
    first = spool(
        exclusions={101: {"a"}}, verify=lambda oid, rel: (frozenset({"b"}), "verified", None)
    )
    first.feed(REL)
    out = txn(first, 100, pgstream.insert(101, ("1", "x", "y")))
    out += txn(first, 110, pgstream.insert(101, ("2", "x", "y")))
    prefix = [c for c in out if isinstance(c, f3.f2.Chunk)]
    assert prefix and prefix[0].descriptors[0].excluded == (1, 2)  # a and b

    def never(oid, rel):
        raise AssertionError("the catalog check ran inside a durable prefix")

    again = spool(
        exclusions={101: {"a"}}, verify=never, recorded={101: [(0, {"a", "b"})]}, replay=prefix
    )
    again.feed(REL)
    txn(again, 100, pgstream.insert(101, ("1", "x", "y")))
    txn(again, 110, pgstream.insert(101, ("2", "x", "y")))  # byte-identical: no error


@pytest.mark.parametrize("durable_widening", [True, False], ids=["durable", "not-durable"])
def test_a_durable_open_unit_recovers_its_exclusion_sets_and_replays(tmp_path, durable_widening):
    """A store-level open unit (two commits of a three-commit unit) written with an
    exclusion set: recovery reads the descriptors back with it from the side table, and a
    spool given the recorded set replays byte-identically. Without the widening frame
    durable, the prefix holds only the starting set's descriptors."""
    side = Side(tmp_path, "rx", "sql", LAYOUT, max_commits=3, apply_options={})
    try:
        with side.log.transaction():
            ex.ensure_objects(side.log.execute)
        names = frozenset({LAYOUT["columns"][1][1]})
        side.spool = Spool(
            side.log_config,
            {OID: ("id",), 102: ("id",), 900: ("id",)},
            900,
            "marker",
            binding=side.log_config.text_binding,
            start_lsn=side.log.checkpoint(),
            unit_config=side.log_config.unit_config,
            clock=lambda: 0,
            protocol=3,
            exclusions={OID: names},
        )
        side.spool.feed(
            pgstream.relation(OID, "public", "items", LAYOUT["identity"], LAYOUT["columns"])
        )
        cells = tuple("v" for _ in LAYOUT["columns"])
        commit(side, 100, cells)
        if durable_widening:
            commit(side, 110, cells)
        side.log.acquire("writer")
        try:
            recovery = side.log.recovery()
        finally:
            side.log.release()
        if not durable_widening:
            # One commit: nothing durable (Side's chunks hold three frames), so there's no
            # prefix to replay and the next run checks the catalog live.
            assert recovery.prefix == () and recovery.open_anchor is None
            return
        assert recovery.prefix
        descs = {d.oid: d for c in recovery.prefix for d in c.descriptors}
        assert descs[OID].exclusion_hash == f3.exclusion_hash(names) and descs[OID].excluded
        replay = Spool(
            side.log_config,
            {OID: ("id",), 102: ("id",), 900: ("id",)},
            900,
            "marker",
            binding=recovery.binding,
            start_lsn=recovery.confirmed_end,
            unit_config=recovery.unit_config,
            replay=recovery.prefix,
            clock=lambda: 0,
            protocol=3,
            exclusions={OID: names},
            recorded={OID: [(0, names)]},
        )
        replay.feed(
            pgstream.relation(OID, "public", "items", LAYOUT["identity"], LAYOUT["columns"])
        )
        for lsn in (100, 110):
            for wire in (
                pgstream.begin(lsn, lsn, 7),
                pgstream.insert(OID, cells),
                pgstream.commit(lsn, lsn + 5, lsn),
            ):
                replay.feed(wire)
    finally:
        side.con.close()
