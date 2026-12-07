"""The invalid-cell hold on an insert-only (append) table, and where append generations judge it.

- ingest writes a reasoned row with no key and leaves tables.key_version alone; apply holds the
  table needs_resync (not needs_action) with the code and the column, applying nothing at or
  after the unit start (R4);
- start-from-log passes it, accepting that the omitted change is missing (A2);
- A1: append generations judge an invalid hold at greatest(cut_lsn, new_from_lsn), so a snapshot
  between the unit start and the omitted change's commit never passes it; other catalog holds
  keep their cut.

The spool's event is placed on the spool directly (as test_invalid_cell_store does): a
format-2/3 spool never omits a change itself.
"""

from collections import Counter

import pgstream
import pytest
from test_apply2 import OTHER, OTHER_TABLE
from test_keyless_append import LOCAL, append_env, apply, ins, rows

from cdc_flight.core.adapter import INVALID_CODES
from cdc_flight.core.apply.append_apply import passed_catalog_version
from cdc_flight.core.backfill.append_backfill import catalog_change
from cdc_flight.core.backfill.backfill import GenerationFailed


def held(env, after, code="zero_date", column="v"):
    """A transaction whose only change (an insert into the append table) was omitted: its
    COMMIT, with the spool's hold event at the ordinal the change would have had; then the
    transaction of `after`, in the same append, so its chunks reach past the event."""
    lsn = env.lsn
    env.lsn += 20
    s = env.spool
    items = list(s.feed(pgstream.begin(lsn, -5, 7)))
    s.invalid_holds.append((OTHER, column, code, s.anchor, s.frame_count, lsn))
    items += s.feed(pgstream.commit(lsn, lsn + 5, -4))
    for wire in (pgstream.begin(lsn + 10, -5, 7), after, pgstream.commit(lsn + 10, lsn + 15, -4)):
        items += s.feed(wire)
    env.log.acquire("writer")
    env.log._spool = s  # attached per run, as Backend2 does
    try:
        env.log.append(items, partition_day="20261106")
        env.log.record_keys(dict(env.catalog_keys), env.log.checkpoint(), env.log.checkpoint())
    finally:
        env.log.release()
    return lsn


def holds(env):
    return env.store.con.execute(
        f"SELECT version,key_columns,new_from_lsn,reason,detail FROM {env.log.prefix}key_changes "
        "WHERE relation_id=? AND reason IS NOT NULL",
        [OTHER],
    ).fetchall()


def registry_version(env):
    return env.store.con.execute(
        f"SELECT key_version FROM {env.log.prefix}tables WHERE relation_id=?", [OTHER]
    ).fetchone()[0]


@LOCAL
@pytest.mark.parametrize("code", INVALID_CODES)
def test_an_insert_only_table_holds_needs_resync_naming_the_column(stores, code):
    env = append_env(stores)
    env.commit(ins("1", "a"))
    env.commit(ins("2", "b"))
    assert apply(env).status == "caught_up"
    before = registry_version(env)
    commit = held(env, ins("3", "c"), code)
    env.commit(ins("4", "d"))
    ((_, keys, new_from, reason, detail),) = holds(env)
    assert (keys, new_from, reason, detail) == (None, commit, code, "v")
    assert registry_version(env) == before  # an append hold leaves the registry's version
    result = apply(env)
    assert result.status == "needs_resync", result
    assert ": v holds " in result.detail and result.detail.endswith(
        "Fix the value at the source first: a resync fails while it's still there."
    )
    assert rows(env) == Counter({("1", "a"): 1, ("2", "b"): 1})


@LOCAL
def test_start_from_log_clears_it_accepting_the_gap(stores):
    env = append_env(stores)
    env.commit(ins("1", "a"))
    held(env, ins("2", "b"))
    env.commit(ins("3", "c"))
    assert apply(env).status == "needs_resync"
    env.apply.start_append(OTHER_TABLE, accept_incomplete=True)
    env.commit(ins("4", "d"))
    env.commit(ins("5", "e"))
    assert apply(env).status == "caught_up"
    assert ("4", "d") in rows(env)


# A1: append generations' pass point -----------------------------------------------------------

CUT, COMMIT = 1_000, 2_000  # the unit start, then the omitted change's commit


def reasoned(env, version, reason):
    env.store.con.execute(
        f"INSERT INTO {env.log.prefix}key_changes (relation_id,version,key_columns,cut_lsn,"
        "new_from_lsn,epoch,reason) VALUES (?,?,NULL,?,?,1,?)",
        [OTHER, version, CUT, COMMIT, reason],
    )


@LOCAL
@pytest.mark.parametrize("code", INVALID_CODES)
def test_a_snapshot_between_the_unit_start_and_the_commit_never_passes_it(stores, code):
    env = append_env(stores, start=False)
    reasoned(env, 1, code)
    assert passed_catalog_version(env.apply, OTHER, 1, CUT) == 0
    assert passed_catalog_version(env.apply, OTHER, 1, COMMIT - 1) == 0  # the lagging snapshot
    assert passed_catalog_version(env.apply, OTHER, 1, COMMIT) == 1
    lagging = dict(relation_id=OTHER, epoch=1, pin_lsn=COMMIT - 1)
    with pytest.raises(GenerationFailed, match=code):
        catalog_change(env.apply, lagging, COMMIT + 100)  # a catch-up through the commit
    catalog_change(env.apply, dict(lagging, pin_lsn=COMMIT), COMMIT + 100)  # at or past it


@LOCAL
def test_other_catalog_holds_keep_their_cut(stores):
    """The greatest() is for the invalid codes only: a catalog append hold's new_from_lsn is
    the source's position after the run (>= its cut), and its pass point stays the cut."""
    env = append_env(stores, start=False)
    reasoned(env, 1, "partitions_changed")
    assert passed_catalog_version(env.apply, OTHER, 1, CUT) == 1
    catalog_change(env.apply, dict(relation_id=OTHER, epoch=1, pin_lsn=CUT), COMMIT + 100)


@LOCAL
def test_a_running_append_resync_gets_a_new_row_and_catalog_change_fails_it(stores):
    """B1, insert-only: during a resync (a generation pin registered, the table pin still the
    old one) an invalid change writes a new row, and the generation's catalog check fails on
    it: its HOLD_POSITION (the change's commit) is in (pin, high]."""
    env = append_env(stores)
    env.commit(ins("1", "a"))
    held(env, ins("2", "b"))
    ((_, _, first_commit, _, _),) = holds(env)
    snapshot = env.lsn + 5  # the resync's snapshot, past the first hold
    env.store.con.execute(
        f"INSERT INTO {env.log.prefix}retention_pins (owner,kind,relation_id,generation_id,"
        "source_epoch,pinned_lsn,created_at,updated_at) VALUES ('generation:g1','generation',"
        "?,'g1',1,?,current_timestamp,current_timestamp)",
        [OTHER, snapshot],
    )
    env.lsn = snapshot + 10
    second = held(env, ins("3", "c"))
    assert [h[2] for h in holds(env)] == [first_commit, second]
    gen = dict(relation_id=OTHER, epoch=1, pin_lsn=snapshot)
    with pytest.raises(GenerationFailed, match="zero_date"):
        catalog_change(env.apply, gen, second + 100)
