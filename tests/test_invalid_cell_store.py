"""The invalid-cell hold in the store (ingest_log2._write_invalid_holds, apply's needs_resync).

The spool's events (spool2._omit) come from neutral MySQL messages, and no opener accepts a MySQL
store before C4, so these tests place the spool's drained event directly on a format-3 store's
spool: ingest's write is the same for every kind.
- the row: reason = the code, cut_lsn = the unit start, new_from_lsn = the omitted change's
  commit; keyed, the table's next key version with its current key and tables.key_version moved
  to it (R1);
- the write gate: only in the append whose chunks reach past the event's ordinal (H1);
- one row per hold, however many invalid changes follow, while no generation has passed it (R3a),
  and a new row for an invalid change once a generation's pin is at or past it (R3b);
- a crash before the append that reaches the change, then a restart, writes exactly one row;
- an event no durable chunk reached is forgotten with the run (forget), whose next run's
  spool emits it again: one row, even while a resync runs (where nothing absorbs a duplicate),
  and likewise one exclusion change; an event waits for chunks of its own epoch;
- apply holds the table needs_resync with the code and the column, past nothing at or after the
  cut (R4).
"""

import json

import pgstream
from test_format3_cut import LAYOUT
from test_sql_fold_e2e import OID, START, Side

from cdc_flight.core.log.ingest_log2 import IngestLog2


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
        "SELECT version,key_columns,cut_lsn,new_from_lsn,reason,detail FROM {s}key_changes "
        "WHERE relation_id=? AND reason IS NOT NULL ORDER BY version",
        [OID],
    ).fetchall()


def _key_version(side):
    return side.log.execute(
        "SELECT key_version FROM {s}tables WHERE relation_id=?", [OID]
    ).fetchone()[0]


def _apply_state(side, columns="state,hold_code"):
    m = side.apply.mirror
    return side.con.execute(
        f"SELECT {columns} FROM {m}._cdc.apply_state WHERE relation_id=?", [OID]
    ).fetchone()


def test_a_keyed_hold_is_the_next_key_version_at_the_unit_start(tmp_path):
    side = _side(tmp_path)
    before = _key_version(side)
    _append(
        side, _txn(side, 100, "1") + _txn(side, 200, "2", hold="zero_date") + _txn(side, 300, "3")
    )
    ((version, keys, cut, new_from, reason, detail),) = _rows(side)
    assert (reason, detail, new_from) == ("zero_date", "v", 200)  # the column's name (Q1)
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
    side.spool.invalid_holds.append(event)  # the next run's spool emits it again (N1)
    _append(side, [i for i in first if i not in short])
    assert [r[4] for r in _rows(side)] == ["undecodable_text"]


def test_one_row_per_hold_while_no_generation_passes_it(tmp_path):
    side = _side(tmp_path)
    for n in range(6):
        _append(side, _txn(side, 100 + 100 * n, str(n + 1), hold="zero_date"))
    assert len(_rows(side)) == 1  # R3(a)


def test_a_new_row_once_a_generations_pin_is_at_or_past_the_hold(tmp_path):
    """R3(b): the table pin is the signal. Before it (the pin start_from_log left at S) no
    second row; once a generation's pin is at the hold's new_from_lsn, an invalid change after
    it is a new hold."""
    side = _side(tmp_path)
    _append(side, _txn(side, 100, "1", hold="zero_date"))
    _append(side, _txn(side, 200, "2", hold="zero_date"))
    _append(side, _txn(side, 210, "5", hold="zero_date") + _txn(side, 220, "6"))
    ((version, *_),) = _rows(side)  # the pin at S, before the hold: still one row
    side.log.execute(
        "UPDATE {s}retention_pins SET pinned_lsn=? WHERE owner=?", [100, f"table:{OID}"]
    )
    _append(side, _txn(side, 300, "3", hold="undecodable_text") + _txn(side, 400, "4"))
    rows = _rows(side)
    assert [(r[0], r[3], r[4]) for r in rows] == [
        (version, 100, "zero_date"),
        (version + 1, 300, "undecodable_text"),
    ]
    assert _key_version(side) == version + 1


def test_a_crash_before_the_append_then_a_restart_writes_one_row(tmp_path):
    """3e's round-2 repro, on the store: the chunks before the omitted change are durable, the
    event is pending, the run crashes (the pending event is lost with the process), a restart
    re-emits it (its ordinal is past the durable prefix: spool2._omit, test_invalid_cell), and
    the append reaching it writes one row; a later run that re-emits it again writes none."""
    side = _side(tmp_path)
    first = _txn(side, 100, "1") + _txn(side, 200, "2", hold="zero_date")
    (event,) = side.spool.invalid_holds
    chunks = [i for i in first if hasattr(i, "first_frame")]
    short = [c for c in chunks if c.first_frame + c.count <= event[4]]
    _append(side, short)
    assert _rows(side) == [] and side.log.invalid_pending == ()  # release forgets it
    side.log = IngestLog2(side.con, side.log_config)  # the crash: a new process
    side.spool.invalid_holds.append(event)  # the restart's spool records it again
    _append(side, [i for i in first if i not in short])
    assert len(_rows(side)) == 1
    side.spool.invalid_holds.append(event)  # a wrongly re-emitted event: deduped (R3a)
    _append(side, _txn(side, 300, "3"))
    assert len(_rows(side)) == 1


def test_apply_holds_the_keyed_table_needs_resync_at_the_cut(tmp_path):
    side = _side(tmp_path)
    _append(side, _txn(side, 100, "1") + _txn(side, 150, "2"))  # one complete unit
    side.apply.run()
    assert _apply_state(side)[0] != "needs_resync"
    unit = side.spool.anchor  # the next unit: the held change's
    _append(side, _txn(side, 200, "3", hold="zero_date") + _txn(side, 300, "4"))
    ((_, _, cut, new_from, _, _),) = _rows(side)
    assert (cut, new_from) == (unit, 200)
    side.apply.run()
    assert _apply_state(side) == ("needs_resync", "zero_date")
    (detail,) = _apply_state(side, "detail")
    assert detail.startswith("A zero or incomplete date: v holds a zero or incomplete date")
    assert detail.endswith(
        "Fix the value at the source first: a resync fails while it's still there."
    )
    m = side.apply.mirror
    keys = [
        r[0] for r in side.con.execute(f'SELECT "id" FROM {m}.public.items ORDER BY 1').fetchall()
    ]
    assert [str(k) for k in keys] == [
        "1",
        "2",
    ]  # nothing at or after the cut (the unit start) is applied


def _generation_pin(side, lsn, add=True):
    if add:
        side.log.execute(
            "INSERT INTO {s}retention_pins (owner,kind,relation_id,generation_id,source_epoch,"
            "pinned_lsn,created_at,updated_at) VALUES (?,'generation',?,?,1,?,"
            "current_timestamp,current_timestamp)",
            ["generation:g1", OID, "g1", lsn],
        )
    else:
        side.log.execute("DELETE FROM {s}retention_pins WHERE owner='generation:g1'")


def test_a_running_resync_makes_each_invalid_change_a_new_row(tmp_path):
    """B1: while a generation is registered the table pin is still the old generation's
    (it moves only at publication), so an invalid change after the resync's snapshot writes a
    row and bumps the key version, holding the generation, instead of being absorbed by the
    hold before it. With no generation pin, it's absorbed again (R3a)."""
    side = _side(tmp_path)
    _append(side, _txn(side, 100, "1", hold="zero_date") + _txn(side, 110, "2"))
    ((first, *_),) = _rows(side)
    _generation_pin(side, 150)  # the resync's snapshot, past the hold; the table pin is at S
    _append(side, _txn(side, 200, "3", hold="zero_date") + _txn(side, 210, "4"))
    assert [(r[0], r[3]) for r in _rows(side)] == [(first, 100), (first + 1, 200)]
    assert _key_version(side) == first + 1
    _generation_pin(side, None, add=False)
    _append(side, _txn(side, 300, "5", hold="zero_date") + _txn(side, 310, "6"))
    assert len(_rows(side)) == 2  # no generation and the table pin before it: absorbed


def test_with_no_pin_at_all_and_no_generation_it_is_absorbed(tmp_path):
    """3e's question (41's answer): a missing table pin (compaction expiry, removal) with no
    generation running skips; a generation registered later snapshots after the change."""
    side = _side(tmp_path)
    _append(side, _txn(side, 100, "1", hold="zero_date") + _txn(side, 110, "2"))
    side.log.execute("DELETE FROM {s}retention_pins WHERE owner=?", [f"table:{OID}"])
    _append(side, _txn(side, 200, "3", hold="zero_date") + _txn(side, 210, "4"))
    assert len(_rows(side)) == 1


def _unreached(side, hold):
    """A run whose chunks end at or before the event's ordinal; returns the rest and the event."""
    first = _txn(side, 100, "1") + _txn(side, 200, "2", hold=hold)
    (event,) = side.spool.invalid_holds
    chunks = [i for i in first if hasattr(i, "first_frame")]
    short = [c for c in chunks if c.first_frame + c.count <= event[4]]
    assert short, "the test needs a chunk ending at or before the omitted change's ordinal"
    _append(side, short)
    return [i for i in first if i not in short], event


def test_an_unreached_event_is_forgotten_with_the_run_and_emitted_again(tmp_path):
    """N1: release forgets the pending event; the next run's spool (replaying from the durable
    position) emits it again and the append reaching it writes one row. With a generation pin,
    a stale copy kept across runs would be a second row: nothing absorbs it then (B1)."""
    side = _side(tmp_path)
    _generation_pin(side, 50)
    rest, event = _unreached(side, "zero_date")
    assert _rows(side) == [] and side.log.invalid_pending == ()
    side.spool.invalid_holds.append(event)  # the next run's spool emits it again
    _append(side, rest)
    assert [(r[3], r[4]) for r in _rows(side)] == [(200, "zero_date")]


def test_an_unreached_exclusion_change_is_forgotten_and_written_once(tmp_path):
    """3e's condition for N1 on exclusion_pending: a run whose exclusion event no durable
    chunk reaches, then forget() (release) and the next run's re-emitted event: exactly one
    exclusion_changes row."""
    from cdc_flight.core.apply import exclusion as ex

    side = _side(tmp_path)
    with side.log.transaction():
        ex.ensure_objects(side.log.execute)
    # A position inside the second transaction: where _txn places an invalid event's.
    first = _txn(side, 100, "1") + _txn(side, 200, "2", hold="zero_date")
    (hold,) = side.spool.invalid_holds
    side.spool.invalid_holds.clear()
    position = hold[3], hold[4]
    event = (OID, *position, frozenset({"v"}), "configured", None)
    chunks = [i for i in first if hasattr(i, "first_frame")]
    short = [c for c in chunks if c.first_frame + c.count <= position[1]]
    assert short, "the test needs a chunk ending at or before the event's ordinal"
    side.spool.add_exclusion_event(event)
    _append(side, short)
    changes = "SELECT names,reason FROM {s}exclusion_changes WHERE relation_id=?"
    assert side.log.execute(changes, [OID]).fetchall() == []
    assert side.log.exclusion_pending == ()  # release forgot it
    side.spool.add_exclusion_event(event)  # the next run's spool emits it again
    _append(side, [i for i in first if i not in short])
    assert side.log.execute(changes, [OID]).fetchall() == [('["v"]', "configured")]


def test_an_event_waits_for_chunks_of_its_own_epoch(tmp_path):
    """N1: reach is keyed by (epoch, unit start), so a pending event from another epoch at the
    same unit start and ordinal is never written by this epoch's chunks."""
    side = _side(tmp_path)
    first = _txn(side, 100, "1") + _txn(side, 200, "2", hold="zero_date")
    (event,) = side.spool.invalid_holds
    side.spool.invalid_holds.clear()
    side.log.acquire("writer")
    side.log._spool = side.spool
    try:
        other = (side.log.epoch + 1, *event)
        side.log.invalid_pending = (other,)
        side.log.append(first, partition_day="20261106")
        assert side.log.invalid_pending == (other,)
    finally:
        side.log.release()
    assert _rows(side) == []
