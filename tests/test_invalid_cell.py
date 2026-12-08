"""The `invalid` cell kind (core.adapter): a value the source can't represent exactly.

- the type: only the closed code set, carried as the cell's text, never source bytes;
- the encoder never encodes one;
- in an excluded column the spool stores it as EXCLUDED, redacted like any excluded value, so the
  chunks (frames, digests, charged bytes) equal those of the same stream with any value there,
  in new and old images alike;
- in a captured column (keys and old images included) the change is omitted: the log is the wire
  with that change deleted (mid-transaction, first or sole change), the spool never raises, and
  it records one hold event (the first invalid column in descriptor order, the unit, the
  ordinal the change would have had, its commit), past the durable prefix only;
- PostgreSQL's decoder never makes one (I5; the conformance suite checks every format-2/3
  harness's stream too).
"""

from dataclasses import asdict

import pytest
from test_mysql1_protocol import ANCHOR, SENTINEL, feed, neutral_stream, spool

from cdc_flight.core import adapter as a
from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import mysql1 as m1


@pytest.mark.parametrize("code", a.INVALID_CODES)
def test_an_invalid_cell_carries_one_of_the_codes(code):
    assert a.Cell("invalid", code).value == code


@pytest.mark.parametrize(
    "value", [None, "", "0000-00-00", "ZERO_DATE", b"zero_date", "unsupported_type"]
)
def test_an_invalid_cell_refuses_anything_but_a_code(value):
    with pytest.raises(ValueError):
        a.Cell("invalid", value)


def test_the_code_set_is_closed():
    assert a.INVALID_CODES == ("zero_date", "undecodable_text")


@pytest.mark.parametrize("image", ["old", "new"])
def test_the_encoder_never_encodes_an_invalid_cell(image):
    cells = (a.Cell("value", "1"), a.Cell("invalid", "zero_date"))
    change = (
        a.Change("insert", 7, None, cells, "none")
        if image == "new"
        else a.Change("delete", 7, cells, None, "full")
    )
    with pytest.raises(ValueError, match="never encoded"):
        m1.encode_change(change, "f")


def _with_invalid(messages, code):
    """The stream with relation 7's excluded `ssn` (index 1) invalid wherever it held SENTINEL."""

    def swap(cells):
        if cells is None:
            return None
        return tuple(
            a.Cell("invalid", code) if c.value == SENTINEL and i == 1 else c
            for i, c in enumerate(cells)
        )

    out = []
    for m in messages:
        if isinstance(m, a.Change) and m.relation_id == 7:
            m = a.Change(m.op, m.relation_id, swap(m.old), swap(m.new), m.old_kind)
        out.append(m)
    return out


def _chunks(messages):
    """The spool's output: every chunk, and every unit record (its boundary and unit digest)."""
    return [
        (asdict(c) | {"table": c.table.to_pylist()}) if isinstance(c, f2.Chunk) else asdict(c)
        for c in feed(spool(), messages)
        if isinstance(c, (f2.Chunk, f2.UnitComplete))
    ]


@pytest.mark.parametrize("code", a.INVALID_CODES)
def test_an_excluded_invalid_cell_stores_as_any_excluded_value(code):
    stream = neutral_stream()
    swapped = _with_invalid(stream, code)
    # The swap hits an insert's new image and an update's old and new images.
    assert sum(m != s for m, s in zip(stream, swapped)) == 2
    expected = _chunks(stream)
    assert expected and _chunks(swapped) == expected


# A captured invalid cell: the change is omitted (spool2._omit) -------------------------

# relation id -> the captured, non-key column an invalid value goes in (7's ssn and note are
# excluded; 9 has (id, v)).
CAPTURED = {7: 2, 9: 1}


def _changes(stream):
    return [i for i, m in enumerate(stream) if isinstance(m, a.Change)]


def _invalid_at(stream, index, code="zero_date", column=None):
    """The stream with message `index` (a Change) carrying an invalid cell in a captured column
    (its new image, else its old one); `column` overrides the column index (0: the key)."""
    m = stream[index]
    col = CAPTURED[m.relation_id] if column is None else column
    image = "new" if m.new is not None else "old"
    cells = list(getattr(m, image))
    cells[col] = a.Cell("invalid", code)
    out = list(stream)
    out[index] = a.Change(
        m.op,
        m.relation_id,
        tuple(cells) if image == "old" else m.old,
        tuple(cells) if image == "new" else m.new,
        m.old_kind,
    )
    return out


def _deleted(stream, index):
    return stream[:index] + stream[index + 1 :]


@pytest.mark.parametrize("index", _changes(neutral_stream()))
def test_the_log_is_the_wire_with_the_change_deleted(index):
    """3e's oracle (H3): every chunk, digest and charged byte equals the same stream without the
    change, whether it's mid-transaction, the first or the sole change of its transaction."""
    stream = neutral_stream()
    assert _chunks(_invalid_at(stream, index)) == _chunks(_deleted(stream, index))


def test_the_cases_cover_mid_transaction_and_sole_changes():
    stream = neutral_stream()
    sizes = []
    for i in _changes(stream):
        begin = max(j for j in range(i) if isinstance(stream[j], a.Begin))
        end = min(j for j in range(i, len(stream)) if isinstance(stream[j], a.Commit))
        sizes.append(sum(isinstance(m, a.Change) for m in stream[begin:end]))
    assert 1 in sizes and max(sizes) > 1


@pytest.mark.parametrize("code", a.INVALID_CODES)
def test_an_omitted_change_records_one_hold_event_and_never_raises(code):
    stream = neutral_stream()
    index = _changes(stream)[1]  # the second change of the first transaction (relation 9)
    s = spool()
    out = feed(s, _invalid_at(stream, index, code))
    assert [c for c in out if isinstance(c, f2.UnitComplete)]
    ((oid, column, got, unit, ordinal, commit),) = s.drain_invalid_holds()
    assert (oid, column, got) == (9, "v", code)
    begin = max(j for j in range(index) if isinstance(stream[j], a.Begin))
    assert commit == stream[begin].commit and unit == ANCHOR
    assert ordinal == 1  # after the first change's frame: the position it would have had
    assert s.drain_invalid_holds() == [] and s.drain_exclusion_events() == []


@pytest.mark.parametrize("image", ["key in new", "key in old", "old image"])
def test_keys_and_old_images_omit_too(image):
    """I4: a key column can't be excluded, so an invalid key always omits; an old image follows
    the new image's rule."""
    stream = neutral_stream()
    update = next(i for i in _changes(stream) if stream[i].op == "update")
    m = stream[update]
    if image == "key in new":
        changed = _invalid_at(stream, update, column=0)
    else:
        col = 0 if image == "key in old" else CAPTURED[7]
        cells = list(m.old)
        cells[col] = a.Cell("invalid", "zero_date")
        changed = list(stream)
        changed[update] = a.Change(m.op, 7, tuple(cells), m.new, m.old_kind)
    s = spool()
    assert _chunks(changed) == _chunks(_deleted(stream, update))
    feed(s, changed)
    ((oid, column, *_),) = s.drain_invalid_holds()
    assert (oid, column) == (7, "id" if "key" in image else "v")


def test_the_first_invalid_column_in_descriptor_order_is_named():
    stream = neutral_stream()
    index = _changes(stream)[0]  # relation 7's insert: (id, ssn, v, note), ssn and note excluded
    m = stream[index]
    cells = (
        a.Cell("value", "1"),
        a.Cell("invalid", "zero_date"),
        a.Cell("invalid", "undecodable_text"),
        a.Cell("invalid", "zero_date"),
    )
    changed = list(stream)
    changed[index] = a.Change(m.op, 7, None, cells, m.old_kind)
    s = spool()
    feed(s, changed)
    ((_, column, code, *_),) = s.drain_invalid_holds()
    assert (column, code) == ("v", "undecodable_text")  # ssn and note are excluded: never named


def test_a_replayed_prefix_never_records_the_hold_again():
    """H1: the event is recorded only past the durable prefix (frame_count >= replay_end); a drop
    inside a replayed prefix records nothing, one past it records it again (ingest never wrote
    it: its write needs ordinal < reach, the same test)."""
    stream = neutral_stream()
    index = _changes(stream)[1]
    changed = _invalid_at(stream, index)
    unit_config = m1.UnitConfig(max_commits=50, chunk_frames=1)
    first = spool(unit_config=unit_config)
    out = feed(first, changed, close=False)
    ((*_, ordinal, _commit),) = first.drain_invalid_holds()
    chunks = tuple(c for c in out if isinstance(c, f2.Chunk))
    covering = tuple(c for c in chunks if c.first_frame <= ordinal)
    short = tuple(c for c in chunks if c.first_frame + c.count <= ordinal)
    assert covering and short and len(short) < len(covering)
    again = spool(unit_config=unit_config, replay=covering)
    feed(again, changed)
    assert again.drain_invalid_holds() == []  # ordinal < replay_end: already durable past it
    resumed = spool(unit_config=unit_config, replay=short)
    feed(resumed, changed)
    assert [e[4] for e in resumed.drain_invalid_holds()] == [ordinal]


# I5: PostgreSQL never produces an invalid cell --------------------------------------------------


def test_pgoutput_cells_are_values_nulls_or_unchanged_and_bad_bytes_refuse():
    """pgoutput's decoder makes only value, null and unchanged cells; text that isn't UTF-8 (which
    the server never sends: the slot's client encoding is UTF8) refuses the run, never an
    `invalid` cell. Only feed_message (a neutral-message source) settles invalid cells."""
    import pgstream

    from cdc_flight.sources.postgres.pgoutput import decode

    message = decode(pgstream.insert(5, ("1", None, pgstream.UNCHANGED, "é")))
    assert [c.kind for c in message["new"]] == ["value", "null", "unchanged", "value"]
    with pytest.raises(UnicodeDecodeError):
        decode(pgstream.insert(5, ("1", b"\xff\xfe")))
