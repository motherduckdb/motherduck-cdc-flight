"""Format 3 (column exclusion at ingest): the protocol primitives, before any production
entry point selects them (dev-docs/log-format.md, format 3).

- the golden (fixtures/format3-protocol.json): binding, unit header, cell tags, the
  exclusion hash, redacted wires and projections, and a fixed stream's chunk, chain and
  unit digests;
- redaction: every cell kind, in every tuple of a message;
- the oracle: each format-3 chunk's digests are recomputed from its stored frames and
  descriptors alone, rebuilding the redacted wire, so nothing outside the frames (no
  excluded value) is hashed; seeded fuzz over streams and exclusion sets;
- privacy at the primitive: a sentinel value in an excluded column appears nowhere in the
  frames, the ledger fields or the descriptors, and `wire_length` is the redacted length;
- the exclusion set is fixed for a unit: a durable prefix replayed under another set is
  refused.
"""

import hashlib
import io
import json
import os
import random
import struct
from pathlib import Path

import pgstream
import pyarrow as pa
import pytest
from test_format2_protocol import SETTINGS, config
from wire_spool import WireSpool as Spool

from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log.spool2 import OP_TAG, TERMINAL_HEADER

GOLDEN = Path(__file__).parent / "fixtures/format3-protocol.json"
SENTINEL = "SECRET-7f3a"
COLS = ((1, "id", 25, -1), (0, "ssn", 25, -1), (0, "v", 25, -1), (0, "note", 25, -1))
REL = pgstream.relation(101, "public", "items", "f", COLS)
OTHER = pgstream.relation(102, "public", "other", "d", ((1, "id", 25, -1), (0, "v", 25, -1)))
N = int(os.getenv("CDC_TEST_FORMAT3_FUZZ", "120"))


def binding():
    return f3.Binding("f2", SETTINGS, (("plpgsql", "1.0"),))


def spool(exclusions=None, **kwargs):
    return Spool(
        config(),
        {101: ("id",), 102: ("id",)},
        900,
        "marker",
        binding=binding(),
        start_lsn=90,
        unit_config=kwargs.pop("unit_config", f3.UnitConfig(max_commits=2, chunk_frames=3)),
        clock=lambda: 0.0,
        protocol=3,
        exclusions={101: ("ssn", "note")} if exclusions is None else exclusions,
        **kwargs,
    )


def feed(s, messages, close=True):
    out = []
    for wire in messages:
        out.extend(s.feed(wire))
    if close:
        out.extend(s.close())
    return out


def stream():
    """Every tuple shape on the excluded table, next to a table without exclusions."""
    new = ("1", SENTINEL, "v1", pgstream.UNCHANGED)
    return [
        REL,
        OTHER,
        pgstream.begin(100, -5, 7),
        pgstream.insert(101, ("1", SENTINEL, "v1", SENTINEL)),
        pgstream.insert(102, ("9", "plain")),
        pgstream.commit(100, 101, -4),
        pgstream.begin(110, -3, 8),
        pgstream.update(101, new, ("1", SENTINEL, "v0", SENTINEL), "O"),
        pgstream.update(101, ("1", None, "v2", "x"), ("1", None, None, None), "K"),
        pgstream.delete(101, ("1", SENTINEL, "v2", None), "O"),
        pgstream.commit(110, 111, -2),
        pgstream.begin(120, -1, 9),
        pgstream.delete(101, ("1", None, None, None), "K"),
        pgstream.truncate((101, 102), options=1),
        pgstream.commit(120, 121, 0),
        pgstream.begin(130, 1, 10),  # an empty transaction
        pgstream.commit(130, 131, 2),
    ]


# The oracle ----------------------------------------------------------------------------


def _tuple(image):
    out = [struct.pack("!h", len(image["kinds"]))]
    for value, kind in zip(image["values"], image["kinds"]):
        if kind == f2.TEXT:
            data = value.encode()
            out += [b"t", struct.pack("!I", len(data)), data]
        else:
            out.append({f2.NULL: b"n", f2.UNCHANGED: b"u", f3.EXCLUDED: f3.REDACTED}[kind])
    return b"".join(out)


def rebuilt_wire(row):
    """The redacted wire, from the stored frame alone."""
    if row["record_kind"] == f2.COMMIT:
        return pgstream.commit(row["commit_lsn"], row["end_lsn"], row["end_ts_us"])
    if row["op"] == "truncate":
        return pgstream.truncate(tuple(row["truncate_oids"]), options=row["truncate_options"])
    head = {"insert": b"I", "update": b"U", "delete": b"D"}[row["op"]]
    out = head + struct.pack("!I", row["relation_id"])
    if row["old"] is not None:
        out += {f2.OLD_KEY: b"K", f2.OLD_FULL: b"O"}[row["old_tuple_kind"]] + _tuple(row["old"])
    if row["new"] is not None:
        out += b"N" + _tuple(row["new"])
    return out


def rebuilt_header(row, bind, epoch):
    wire_length = row["wire_length"]
    if row["record_kind"] == f2.COMMIT:
        return f2.COMMIT_HEADER.pack(
            f2.COMMIT,
            f3.FORMAT_VERSION,
            bind,
            epoch,
            row["commit_lsn"],
            row["commit_ts_us"],
            row["txid"],
            row["event_ordinal"],
            bytes.fromhex(row["transaction_digest"]),
            wire_length,
        )
    gone = row["exclusion_hash"]
    return f3.EVENT_HEADER.pack(
        f2.EVENT,
        f3.FORMAT_VERSION,
        bind,
        epoch,
        row["commit_lsn"],
        row["commit_ts_us"],
        row["txid"],
        row["event_ordinal"],
        OP_TAG[row["op"]],
        row["relation_id"],
        bytes.fromhex(row["schema_version"]) if row["schema_version"] else f2.ZERO_HASH,
        bytes.fromhex(row["key_layout_hash"]) if row["key_layout_hash"] else f2.ZERO_HASH,
        bytes.fromhex(gone) if gone else f2.ZERO_HASH,
        wire_length,
    )


def check_oracle(units, unit_config):
    """Recompute every chunk digest, chain and transaction digest from the frames."""
    bind = binding().digest
    for anchor, chunks in units:
        header = unit_config.header(bind, 1, anchor)
        chain = hashlib.sha256(f3.domain("prefix") + header).digest()
        txn = None
        for chunk in chunks:
            h = hashlib.sha256(f3.domain("chunk") + header + f2.ORDINAL.pack(chunk.first_frame))
            charged = 0
            for row in chunk.table.to_pylist():
                wire = rebuilt_wire(row)
                assert len(wire) == row["wire_length"]  # the redacted length is stored
                if row["record_kind"] == f2.EVENT and txn is None:
                    txn = hashlib.sha256(
                        f3.domain("transaction")
                        + struct.pack(
                            "!32sIQqI",
                            bind,
                            1,
                            row["commit_lsn"],
                            row["commit_ts_us"],
                            row["txid"],
                        )
                    )
                if row["record_kind"] == f2.COMMIT:
                    if txn is None:  # an empty transaction
                        txn = hashlib.sha256(
                            f3.domain("transaction")
                            + struct.pack(
                                "!32sIQqI",
                                bind,
                                1,
                                row["commit_lsn"],
                                row["commit_ts_us"],
                                row["txid"],
                            )
                        )
                    txn.update(
                        TERMINAL_HEADER.pack(
                            f2.COMMIT,
                            f3.FORMAT_VERSION,
                            bind,
                            1,
                            row["commit_lsn"],
                            row["commit_ts_us"],
                            row["txid"],
                            row["event_ordinal"],
                            len(wire),
                        )
                    )
                    txn.update(wire)
                    assert txn.hexdigest() == row["transaction_digest"]
                    txn = None
                head = rebuilt_header(row, bind, 1)
                if row["record_kind"] == f2.EVENT:
                    txn.update(head)
                    txn.update(wire)
                h.update(f2.ORDINAL.pack(row["frame_ordinal"]) + head + wire)
                charged += 8 + len(head) + len(wire)
            assert h.hexdigest() == chunk.digest and charged == chunk.bytes
            chain = hashlib.sha256(
                f3.domain("chain")
                + chain
                + header
                + struct.pack(
                    "!5Q",
                    chunk.first_frame,
                    chunk.count,
                    chunk.event_count,
                    chunk.member_count,
                    chunk.bytes,
                )
                + bytes.fromhex(chunk.digest)
            ).digest()
            assert chain.hex() == chunk.chain_digest


def units_of(out):
    units, current = [], []
    anchor = 90
    for item in out:
        if isinstance(item, f2.Chunk):
            current.append(item)
        elif isinstance(item, f2.UnitComplete):
            units.append((anchor, current))
            anchor, current = item.end_lsn, []
    return units


def never_stored(out, sentinel=SENTINEL):
    """No byte of the sentinel in any frame (Arrow IPC), descriptor or ledger field."""
    for item in out:
        if isinstance(item, f2.Chunk):
            sink = io.BytesIO()
            with pa.ipc.new_stream(sink, item.table.schema) as writer:
                writer.write_table(item.table)
            assert sentinel.encode() not in sink.getvalue()
            assert sentinel not in repr(
                [d.json for d in item.descriptors] + [item.digest, item.chain_digest]
            )


# The golden ----------------------------------------------------------------------------


def golden_values():
    s = spool()
    out = feed(s, stream())
    chunks = [c for c in out if isinstance(c, f2.Chunk)]
    units = [u for u in out if isinstance(u, f2.UnitComplete)]
    wire = pgstream.update(
        101, ("1", SENTINEL, "v", pgstream.UNCHANGED), ("1", "a", None, "b"), "O"
    )
    return dict(
        format_version=f3.FORMAT_VERSION,
        mapping_revision=f3.CELL_MAPPING_REVISION,
        cell_tags=[f2.ABSENT, f2.NULL, f2.UNCHANGED, f2.TEXT, f3.EXCLUDED],
        redacted_byte=f3.REDACTED.hex(),
        binding=binding().digest.hex(),
        unit_header=f3.UnitConfig().header(binding().digest, 1, 90).hex(),
        exclusion_hash=f3.exclusion_hash(("note", "ssn")).hex(),
        arrow_schema=f3.FRAME_SCHEMA.to_string(),
        redacted_update=f3.redact(wire, (1, 3)).hex(),
        event_header=f3.EVENT_HEADER.pack(
            f2.EVENT,
            f3.FORMAT_VERSION,
            binding().digest,
            1,
            100,
            -5,
            7,
            0,
            ord("U"),
            101,
            bytes.fromhex("12" * 32),
            f2.key_layout(("id",)),
            f3.exclusion_hash(("note", "ssn")),
            len(f3.redact(wire, (1, 3))),
        ).hex(),
        projections=[
            {k: r[k] for k in ("op", "old", "new", "old_key", "new_key", "exclusion_hash")}
            for c in chunks
            for r in c.table.to_pylist()
            if r["record_kind"] == f2.EVENT
        ],
        chunks=[[c.first_frame, c.count, c.bytes, c.digest, c.chain_digest] for c in chunks],
        units=[[u.end_lsn, u.frame_count, u.bytes, u.digest] for u in units],
    )


def test_the_format3_golden():
    assert golden_values() == json.loads(GOLDEN.read_text())


def test_format_2_is_unchanged_by_format_3():
    """The format-2 binding and unit header keep their bytes (test_format2_protocol's
    golden pins them); format 3's differ in version, mapping and domain."""
    b2 = f2.Binding("f2", SETTINGS, (("plpgsql", "1.0"),))
    assert binding().digest != b2.digest
    assert f3.UnitConfig().header(b2.digest, 1, 90) != f2.UnitConfig().header(b2.digest, 1, 90)
    with pytest.raises(ValueError, match="mapping"):
        f3.Binding("f2", SETTINGS, mapping_revision=1)
    with pytest.raises(ValueError, match="mapping"):
        f2.Binding("f2", SETTINGS, mapping_revision=2)


# Redaction -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "wire,indices,expected",
    [
        (pgstream.insert(5, ("a", None)), (0,), b"I" + struct.pack("!I", 5) + b"N\x00\x02xn"),
        (pgstream.insert(5, ("a", None)), (1,), b"I\x00\x00\x00\x05N\x00\x02t\x00\x00\x00\x01ax"),
        (
            pgstream.update(5, ("k", pgstream.UNCHANGED), ("k", "old"), "O"),
            (1,),
            b"U\x00\x00\x00\x05O\x00\x02t\x00\x00\x00\x01kxN\x00\x02t\x00\x00\x00\x01kx",
        ),
        (
            pgstream.delete(5, ("k", None), "K"),
            (1,),
            b"D\x00\x00\x00\x05K\x00\x02t\x00\x00\x00\x01kx",
        ),
    ],
)
def test_redaction_replaces_each_excluded_cell_in_every_tuple(wire, indices, expected):
    assert f3.redact(wire, indices) == expected
    assert f3.redact(wire, ()) is wire  # nothing excluded: the received bytes


@pytest.mark.parametrize(
    "wire",
    [b"I\x00\x00\x00\x05N\x00\x01t\x00\x00\x00\x09ab", b"I\x00\x00\x00\x05N\x00\x01q", b"C\x00"],
)
def test_malformed_messages_refuse(wire):
    with pytest.raises(ValueError):
        f3.redact(wire, (0,))


def test_a_key_column_cant_be_excluded_and_format_2_has_no_exclusions():
    s = spool({101: ("id",)})
    with pytest.raises(ValueError, match="key column"):
        s.feed(REL)
    with pytest.raises(ValueError, match="format 3"):
        Spool(
            config(),
            {101: ("id",)},
            900,
            "m",
            binding=f2.Binding("f2", SETTINGS, (("plpgsql", "1.0"),)),
            start_lsn=90,
            exclusions={101: ("ssn",)},
        )
    with pytest.raises(ValueError, match="another change-log format"):
        Spool(
            config(),
            {101: ("id",)},
            900,
            "m",
            binding=f2.Binding("f2", SETTINGS, (("plpgsql", "1.0"),)),
            start_lsn=90,
            protocol=3,
        )


def test_excluded_cells_are_stored_excluded_and_never_hashed():
    out = feed(spool(), stream())
    never_stored(out)
    check_oracle(units_of(out), f3.UnitConfig(max_commits=2, chunk_frames=3))
    rows = [r for c in out if isinstance(c, f2.Chunk) for r in c.table.to_pylist()]
    events = [r for r in rows if r["record_kind"] == f2.EVENT and r["relation_id"] == 101]
    gone = f3.exclusion_hash(("ssn", "note")).hex()
    assert {r["exclusion_hash"] for r in events} == {gone}
    for r in events:
        for name in ("old", "new"):
            if r[name] is not None:
                assert [r[name]["kinds"][i] for i in (1, 3)] == [f3.EXCLUDED] * 2
                assert [r[name]["values"][i] for i in (1, 3)] == [None, None]
    other = [r for r in rows if r["record_kind"] == f2.EVENT and r["relation_id"] == 102]
    assert [r["exclusion_hash"] for r in other] == [None]


def test_the_same_stream_without_exclusions_differs_only_where_it_must():
    """A table with no exclusions is hashed as received; an excluded one isn't."""
    plain = feed(spool({}), stream())
    redacted = feed(spool(), stream())
    assert [c.digest for c in plain if isinstance(c, f2.Chunk)] != [
        c.digest for c in redacted if isinstance(c, f2.Chunk)
    ]
    check_oracle(units_of(plain), f3.UnitConfig(max_commits=2, chunk_frames=3))
    assert any(SENTINEL in repr(c.table.to_pylist()) for c in plain if isinstance(c, f2.Chunk))


def test_a_durable_prefix_replays_only_under_its_own_exclusion_set():
    messages = stream()[:9]  # inside the second transaction: an open unit
    first = feed(spool(), messages, close=False)
    prefix = [c for c in first if isinstance(c, f2.Chunk)]
    assert prefix
    again = spool(replay=prefix)
    feed(again, messages, close=False)  # byte-identical under the same set
    other = spool({101: ("ssn",)}, replay=prefix)
    with pytest.raises(ValueError, match="durable prefix differs"):
        feed(other, messages, close=False)


# Fuzz ----------------------------------------------------------------------------------


def _random_stream(rng):
    width = rng.randrange(2, 6)
    names = ["id"] + [f"c{i}" for i in range(1, width)]
    rel = pgstream.relation(
        101, "public", "items", "f", tuple((int(n == "id"), n, 25, -1) for n in names)
    )

    def cell():
        return rng.choice(
            [SENTINEL, "", 'é\n"\\', None, pgstream.UNCHANGED, "v" * rng.randrange(40)]
        )

    def row(key, unchanged=True):
        return (key,) + tuple(
            cell() if unchanged else rng.choice([SENTINEL, None, "x"]) for _ in names[1:]
        )

    messages, lsn = [rel, OTHER], 1000
    for _ in range(rng.randrange(1, 25)):
        lsn += 64
        messages.append(pgstream.begin(lsn, lsn, 3))
        for _ in range(rng.choice([0, 1, 1, 3])):
            k = str(rng.randrange(9))
            op = rng.choice(["i", "u", "uk", "d", "dk", "o"])
            if op == "i":
                messages.append(pgstream.insert(101, row(k, unchanged=False)))
            elif op == "u":
                messages.append(pgstream.update(101, row(k), row(k, unchanged=False), "O"))
            elif op == "uk":
                messages.append(pgstream.update(101, row(k), (k,) + (None,) * (width - 1), "K"))
            elif op == "d":
                messages.append(pgstream.delete(101, row(k, unchanged=False), "O"))
            elif op == "dk":
                messages.append(pgstream.delete(101, (k,) + (None,) * (width - 1), "K"))
            else:
                messages.append(pgstream.insert(102, (k, SENTINEL)))
        messages.append(pgstream.commit(lsn, lsn + 8, lsn))
    excluded = tuple(n for n in names[1:] if rng.random() < 0.6)
    return messages, excluded


@pytest.mark.parametrize("seed", range(N))
def test_fuzz_the_oracle_holds_and_nothing_excluded_is_stored(seed):
    rng = random.Random(seed)
    messages, excluded = _random_stream(rng)
    unit = f3.UnitConfig(max_commits=rng.choice([1, 2, 5]), chunk_frames=rng.choice([2, 3, 50]))
    s = spool({101: excluded, 102: ("v",)}, unit_config=unit)
    out = feed(s, messages)
    check_oracle(units_of(out), unit)
    if excluded:
        # The sentinel may still sit in a column that isn't excluded: check the excluded ones.
        for c in out:
            if isinstance(c, f2.Chunk):
                for r in c.table.to_pylist():
                    for name in ("old", "new"):
                        img = r[name] if r["relation_id"] == 101 else None
                        if img:
                            for i, kind in enumerate(img["kinds"]):
                                if kind == f3.EXCLUDED:
                                    assert img["values"][i] is None
    # Table 102's excluded column carries only the sentinel: it is never stored.
    for c in out:
        if isinstance(c, f2.Chunk):
            for r in c.table.to_pylist():
                if r["relation_id"] == 102 and r["new"]:
                    assert SENTINEL not in r["new"]["values"]
