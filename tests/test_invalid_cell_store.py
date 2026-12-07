"""The invalid-cell hold in the store (ingest_log2._write_invalid_holds, apply's needs_resync).

The spool's events (spool2._omit) come from neutral MySQL messages, and no opener accepts a MySQL
store before C4, so these tests place the spool's drained event directly on a format-3 store's
spool: ingest's write is the same for every kind.
- the row: reason = the code, cut_lsn = the unit start, new_from_lsn = the omitted change's
  commit; keyed, the table's next key version with its current key and tables.key_version moved
  to it (R1);
- the write gate: only in the append whose chunks reach past the event's ordinal (H1);
- one row per hold, however many invalid changes follow, while no generation has passed it (R3a);
- apply holds the table needs_resync with the code, past nothing at or after the cut (R4).
"""

import json

import pgstream
from test_format3_cut import LAYOUT
from test_sql_fold_e2e import OID, START, Side


def _side(tmp_path):
    return Side(tmp_path, "ic", "sql", LAYOUT, max_commits=2, apply_options={})


def _txn(side, lsn, key, hold=None):
    """One insert transaction at `lsn`; with `hold` (code), the spool's event for an omitted
    change right after the insert, at the next ordinal, in this transaction."""
    items = [
        i
        for wire in (
            pgstream.begin(lsn, lsn, 7),
            pgstream.insert(OID, tuple(key for _ in LAYOUT["columns"])),
        )
        for i in side.spool.feed(wire)
    ]
    if hold:
        s = side.spool
        s.invalid_holds.append((OID, "v", hold, s.anchor, s.frame_count, lsn))
    items += side.spool.feed(pgstream.commit(lsn, lsn + 5, lsn))
    return items


def _append(side, items):
    side.log.acquire("writer")
    side.log._spool = side.spool  # attached per run (release forgets it), as Backend2 does
    try:
        side.log.append(items, partition_day="20261106")
        checkpoint = side.log.checkpoint()
        side.log.record_keys(dict(side.catalog_keys), checkpoint, checkpoint)
    finally:
        side.log.release()


def _rows(side):
    return side.log.execute(
        "SELECT version,key_columns,cut_lsn,new_from_lsn,reason FROM {s}key_changes "
        "WHERE relation_id=? AND reason IS NOT NULL ORDER BY version",
        [OID],
    ).fetchall()


def _key_version(side):
    return side.log.execute(
        "SELECT key_version FROM {s}tables WHERE relation_id=?", [OID]
    ).fetchone()[0]


def _apply_state(side):
    m = side.apply.mirror
    return side.con.execute(
        f"SELECT state,hold_code FROM {m}._cdc.apply_state WHERE relation_id=?", [OID]
    ).fetchone()


def test_a_keyed_hold_is_the_next_key_version_at_the_unit_start(tmp_path):
    side = _side(tmp_path)
    before = _key_version(side)
    _append(
        side, _txn(side, 100, "1") + _txn(side, 200, "2", hold="zero_date") + _txn(side, 300, "3")
    )
    ((version, keys, cut, new_from, reason),) = _rows(side)
    assert reason == "zero_date" and new_from == 200
    assert cut == START  # the unit's start: before both transactions
    assert json.loads(keys) == list(LAYOUT["keys"])  # the current key, never NULL (R1)
    assert version == _key_version(side) == before + 1


def test_the_row_waits_for_an_append_that_reaches_past_its_ordinal(tmp_path):
    side = _side(tmp_path)
    first = _txn(side, 100, "1") + _txn(side, 200, "2", hold="undecodable_text")
    chunks = [i for i in first if hasattr(i, "first_frame")]
    (event,) = side.spool.invalid_holds
    short = [c for c in chunks if c.first_frame + c.count <= event[4]]
    assert short, "the test needs a chunk ending at or before the omitted change's ordinal"
    _append(side, short)
    assert _rows(side) == []  # its chunks don't reach past the ordinal: no row yet (H1)
    _append(side, [i for i in first if i not in short])
    assert [r[4] for r in _rows(side)] == ["undecodable_text"]


def test_one_row_per_hold_while_no_generation_passes_it(tmp_path):
    side = _side(tmp_path)
    for n in range(6):
        _append(side, _txn(side, 100 + 100 * n, str(n + 1), hold="zero_date"))
    assert len(_rows(side)) == 1  # R3(a)


def test_apply_holds_the_keyed_table_needs_resync_at_the_cut(tmp_path):
    side = _side(tmp_path)
    _append(side, _txn(side, 100, "1") + _txn(side, 150, "2"))  # one complete unit
    side.apply.run()
    assert _apply_state(side)[0] != "needs_resync"
    unit = side.spool.anchor  # the next unit: the held change's
    _append(side, _txn(side, 200, "3", hold="zero_date") + _txn(side, 300, "4"))
    ((_, _, cut, new_from, _),) = _rows(side)
    assert (cut, new_from) == (unit, 200)
    side.apply.run()
    assert _apply_state(side) == ("needs_resync", "zero_date")
    m = side.apply.mirror
    keys = [
        r[0] for r in side.con.execute(f'SELECT "id" FROM {m}.public.items ORDER BY 1').fetchall()
    ]
    assert [str(k) for k in keys] == [
        "1",
        "2",
    ]  # nothing at or after the cut (the unit start) is applied
