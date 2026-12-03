"""R2 of the 0.4.0 refactor: the spool takes decoded messages (Spool.feed_decoded), with the bytes
its format line digests. `feed(wire)` decodes and calls it; this holds the two paths to identical
units, frames, digests and descriptors, on format 2 and on format 3 with an exclusion (the path that
redacts the wire before hashing)."""

from dataclasses import fields, is_dataclass

import pgstream
import pytest
import test_exclusion_spool as ex3
import test_spool2 as s2

from cdc_flight.pgoutput import decode

COLS3 = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "b", 25, -1))


def stream(cols, second=True):
    """Relations, then transactions with every op: inserts, FULL and key-only updates, an
    UNCHANGED cell, deletes, a TRUNCATE, a second table, and a Relation message mid-stream."""
    width = len(cols)
    rel = pgstream.relation(101, "public", "items", "f", cols)
    rel_default = pgstream.relation(101, "public", "items", "d", cols)
    other = pgstream.relation(102, "public", "items102", "f", ((1, "id", 25, -1), (0, "v", 25, -1)))
    row = lambda k, *v: (k, *(v + ("x",) * (width - 1 - len(v))))  # noqa: E731
    messages = [rel, other] if second else [rel]
    two = (lambda *m: list(m)) if second else (lambda *m: [])  # noqa: E731
    lsn = 100
    for body in (
        [pgstream.insert(101, row("1", "a")), *two(pgstream.insert(102, ("1", "v")))],
        [pgstream.update(101, row("1", "b"), row("1", "a"), "O")],
        [pgstream.update(101, row("1", pgstream.UNCHANGED), row("1", "b"), "O")],
        [rel_default, pgstream.update(101, row("1", "c"), ("1",) + (None,) * (width - 1), "K")],
        [
            pgstream.delete(101, ("1",) + (None,) * (width - 1), "K"),
            *two(pgstream.delete(102, ("1", "v"))),
        ],
        [pgstream.insert(101, row("2", None)), pgstream.truncate([101, 102] if second else [101])],
    ):
        messages += [pgstream.begin(lsn, lsn, 7), *body, pgstream.commit(lsn, lsn + 5, lsn)]
        lsn += 10
    return messages


def comparable(item):
    if is_dataclass(item):
        out = {}
        for f in fields(item):
            value = getattr(item, f.name)
            out[f.name] = value.to_pylist() if hasattr(value, "to_pylist") else comparable(value)
        return (type(item).__name__, out)
    if isinstance(item, (list, tuple)):
        return [comparable(x) for x in item]
    return item


def run(make, messages, decoded):
    s = make()
    out = []
    for wire in messages:
        out.extend(s.feed_decoded(decode(wire), wire) if decoded else s.feed(wire))
    out.extend(s.close())
    return comparable(out)


@pytest.mark.parametrize("protocol", [2, 3])
def test_feed_and_feed_decoded_give_identical_units(protocol):
    if protocol == 2:
        make, cols = s2.spool, ((1, "id", 25, -1), (0, "v", 25, -1))
    else:

        def verify(oid, relation):
            return frozenset({"a"}), "verified", None

        def make():
            return ex3.spool(exclusions={101: {"a"}}, verify=verify)

        cols = COLS3
    messages = stream(cols, second=protocol == 2)
    via_wire = run(make, messages, decoded=False)
    assert via_wire  # the stream produced chunks and a completed unit
    assert run(make, messages, decoded=True) == via_wire


def test_feed_decoded_keeps_the_size_limit():
    wire = pgstream.insert(101, ("1", "x" * 64))
    small = s2.spool()
    small.config = small.config.__class__(**{**small.config.__dict__, "max_event_bytes": 8})
    with pytest.raises(ValueError, match="max_event_bytes"):
        small.feed_decoded(decode(wire), wire)
