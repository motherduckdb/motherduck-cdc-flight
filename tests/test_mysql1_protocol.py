"""mysql format 1: the protocol primitives, before any entry point selects them
(dev-docs/sources/mysql/log-format.md). Golden pass 1 (records); chunks and units from the spool come
with the spool's neutral path.

- the golden (fixtures/mysql1-protocol.json): binding, unit, event and commit headers, every
  canonical record's bytes (with an untagged and a tagged GTID), redaction, projections and a MySQL
  relation's descriptor;
- the record grammar is pgoutput v1's: pgoutput's own decoder reads every change and truncate
  record back to the same cells, and format 3's redaction parser and the spool's marker byte apply;
- refusals: a relation that isn't `f` (FULL row images only), an update or delete without its full
  old image, an unchanged cell, too many columns or too long a value, a commit without its GTID, a wrong binding;
- the oracle and fuzz: seeded changes round-trip through the encoder and pgoutput's decoder, and
  redaction replaces exactly the excluded cells; a sentinel in an excluded column never survives;
- format 2 and 3 are unchanged by mysql 1 (their goldens are re-checked here).
"""

import hashlib
import json
import os
import random
import struct
from pathlib import Path

import pytest
import test_format2_protocol
import test_format3_protocol

from cdc_flight.core import adapter as a
from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import format3 as f3
from cdc_flight.core.log import mysql1 as m1
from cdc_flight.sources.postgres.pgoutput import decode

GOLDEN = Path(__file__).parent / "fixtures/mysql1-protocol.json"
SENTINEL = "SECRET-9c41"
N = int(os.getenv("CDC_TEST_MYSQL1_FUZZ", "200"))
GTID = "3e11fa47-71ca-11e1-9e33-c80aa9429562:23"
TAGGED_GTID = "3e11fa47-71ca-11e1-9e33-c80aa9429562:billing:7"
SETTINGS = tuple(
    sorted(
        {
            **{k: v for k, v in m1.SETTINGS.items() if v is not None},
            "character_set_server": "utf8mb4",
            "lower_case_table_names": "0",
        }.items()
    )
)
# Illustrative MySQL type ids (binlog column type codes) and typmods: the implementer's type-id
# table replaces these before the golden freezes (with text_forms).
REL = a.Relation(
    7,
    "shop",
    "orders",
    "f",
    ((1, "id", 8, 0), (0, "ssn", 15, 1020), (0, "v", 15, 1020), (0, "note", 252, 0)),
)


def V(text):
    return a.Cell("value", text)


NULL = a.Cell("null")


def binding():
    return m1.Binding("mysql-src", SETTINGS)


def records():
    """Every record shape, in a fixed order."""
    return {
        "insert": m1.encode_change(
            a.Change("insert", 7, None, (V("1"), V(SENTINEL), V(""), NULL), "none"), "f"
        ),
        "update": m1.encode_change(
            a.Change(
                "update",
                7,
                (V("1"), V(SENTINEL), V("v0"), V("𝄞 ünï")),
                (V("1"), V(SENTINEL), V("v1"), NULL),
                "full",
            ),
            "f",
        ),
        "delete": m1.encode_change(
            a.Change("delete", 7, (V("1"), NULL, V("v1"), NULL), None, "full"), "f"
        ),
        "update_key_change": m1.encode_change(
            a.Change(
                "update",
                7,
                (V("1"), V("a"), V("b"), V("c")),
                (V("2"), V("a"), V("b"), V("c")),
                "full",
            ),
            "f",
        ),
        "insert_high_id": m1.encode_change(
            a.Change("insert", 0x80000001, None, (V("1"),), "none"), "f"
        ),
        "truncate": m1.encode_truncate(a.Truncate((7, 9), 0)),
        "commit": m1.encode_commit(a.Commit(100, 4294967296 + 4, -4, GTID)),
        "commit_tagged": m1.encode_commit(
            a.Commit(4294967296 + 5, 4294967296 + 120, 0, TAGGED_GTID)
        ),
    }


def golden_values():
    bind = binding().digest
    recs = records()
    excluded = (1, 3)
    image_old = f3.image((V("1"), V(SENTINEL), V("v0"), V("x")), excluded)
    image_new = f3.image((V("1"), V(SENTINEL), V("v1"), NULL), excluded)
    keys = (0,)
    return dict(
        format_version=m1.FORMAT_VERSION,
        mapping_revision=m1.CELL_MAPPING_REVISION,
        domain=m1.DOMAIN,
        cell_tags=[f2.ABSENT, f2.NULL, f2.UNCHANGED, f2.TEXT, f3.EXCLUDED],
        binding=bind.hex(),
        unit_header=m1.UnitConfig().header(bind, 1, 90).hex(),
        arrow_schema=m1.FRAME_SCHEMA.to_string(),
        event_header=m1.EVENT_HEADER.pack(
            f2.EVENT,
            m1.FORMAT_VERSION,
            bind,
            1,
            100,
            -5,
            23,
            0,
            ord("U"),
            7,
            bytes.fromhex(a.descriptor_version(REL)),
            f2.key_layout(("id",)),
            f3.exclusion_hash(("note", "ssn")),
            len(f3.redact(recs["update"], excluded)),
        ).hex(),
        commit_header=m1.COMMIT_HEADER.pack(
            f2.COMMIT,
            m1.FORMAT_VERSION,
            bind,
            1,
            100,
            -5,
            23,
            3,
            bytes.fromhex("34" * 32),
            len(recs["commit"]),
        ).hex(),
        records={name: rec.hex() for name, rec in recs.items()},
        redacted_update=f3.redact(recs["update"], excluded).hex(),
        exclusion_hash=f3.exclusion_hash(("note", "ssn")).hex(),
        projections=dict(
            old=image_old,
            new=image_new,
            old_key=f2.project(image_old, keys),
            new_key=f2.project(image_new, keys),
        ),
        descriptor=a.descriptor_json(REL),
        descriptor_version=a.descriptor_version(REL),
    )


def test_the_mysql1_golden():
    expected = json.loads(GOLDEN.read_text())
    expected.pop("pass2")
    assert golden_values() == expected


def test_formats_2_and_3_are_unchanged_by_mysql1():
    test_format2_protocol.test_protocol_header_bytes_and_mapping_revision_are_golden()
    test_format2_protocol.test_mapping_golden_covers_every_tuple_marker_and_absent_key()
    test_format3_protocol.test_the_format3_golden()
    assert m1.DOMAIN not in (f2.Binding.DOMAIN, f3.DOMAIN)
    assert binding().digest != f3.Binding("mysql-src", test_format2_protocol.SETTINGS).digest


# The grammar: pgoutput's decoder and format 3's parser read the records ------------------


def cells_of(decoded):
    return None if decoded is None else tuple(decoded)


@pytest.mark.parametrize("name", ["insert", "update", "delete", "update_key_change"])
def test_change_records_are_pgoutput_v1_grammar(name):
    rec = records()[name]
    decoded = decode(rec)
    assert decoded["kind"] == name.split("_")[0] and decoded["oid"] == 7
    assert rec[5:6] in (b"N", b"O")  # the spool's marker byte: N for an insert, O otherwise
    assert len(f3.tuple_cells(rec)) == (1 if name == "insert" else 2 if name != "delete" else 1)


def test_the_truncate_and_commit_records():
    recs = records()
    decoded = decode(recs["truncate"])
    assert decoded["kind"] == "truncate" and tuple(decoded["relations"]) == (7, 9)
    for name, gtid in (("commit", GTID), ("commit_tagged", TAGGED_GTID)):
        rec = recs[name]
        assert decode(rec[:26])["kind"] == "commit"  # pgoutput's Commit layout, flags 0
        (length,) = struct.unpack_from("!i", rec, 26)
        assert rec[30:] == gtid.encode() and length == len(gtid.encode())


# Refusals -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "make",
    [
        lambda: m1.encode_change(a.Change("update", 7, (V("1"),), (V("1"),), "key"), "f"),
        lambda: m1.encode_change(a.Change("delete", 7, (V("1"),), None, "key"), "f"),
        lambda: m1.encode_change(
            a.Change("update", 7, (V("1"),), (a.Cell("unchanged"),), "full"), "f"
        ),
        lambda: m1.encode_change(
            a.Change("insert", 7, None, (V("1"),) * (m1.MAX_COLUMNS + 1), "none"), "f"
        ),
        lambda: m1.encode_change(a.Change("insert", 7, None, (V("1"),), "none"), "d"),
        lambda: m1.encode_change(a.Change("update", 7, (V("1"),), (V("1"),), "key"), "d"),
        lambda: m1.encode_change(a.Change("insert", 7, None, (a.Cell("unchanged"),), "none"), "f"),
        lambda: m1.encode_change(a.Change("delete", 7, (a.Cell("unchanged"),), None, "full"), "f"),
        lambda: m1.encode_change(a.Change("insert", 0, None, (V("1"),), "none"), "f"),
        lambda: m1.encode_commit(a.Commit(1, 2, 0)),
        lambda: m1.encode_change("not a change", "f"),
        lambda: m1.encode_truncate((7,)),
        lambda: m1.encode_commit(None),
    ],
)
def test_the_encoder_refuses(make):
    with pytest.raises(ValueError):
        make()


def test_a_redacted_delete_by_hand():
    """One redaction written out byte by byte, apart from the oracle's own grammar."""
    rec = m1.encode_change(a.Change("delete", 7, (V("1"), V("ab"), NULL), None, "full"), "f")
    assert rec == bytes.fromhex("44000000074f0003740000000131740000000261626e")
    assert f3.redact(rec, (1,)) == bytes.fromhex("44000000074f0003740000000131786e")


def test_a_value_longer_than_an_int32_is_refused(monkeypatch):
    monkeypatch.setattr(m1, "MAX_VALUE_BYTES", 4)
    m1.encode_change(a.Change("insert", 7, None, (V("abcd"),), "none"), "f")
    with pytest.raises(ValueError):
        m1.encode_change(a.Change("insert", 7, None, (V("abcde"),), "none"), "f")


@pytest.mark.parametrize(
    "settings",
    [
        tuple((k, "MINIMAL" if k == "binlog_row_image" else v) for k, v in SETTINGS),
        tuple((k, "ON" if k == "binlog_transaction_compression" else v) for k, v in SETTINGS),
        tuple((k, "SYSTEM" if k == "time_zone" else v) for k, v in SETTINGS),
        tuple((k, "MINIMAL" if k == "binlog_row_metadata" else v) for k, v in SETTINGS),
        tuple((k, "PARTIAL_JSON" if k == "binlog_row_value_options" else v) for k, v in SETTINGS),
        tuple((k, "null" if k == "zero_date_policy" else v) for k, v in SETTINGS),
        tuple((k, "OFF_PERMISSIVE" if k == "gtid_mode" else v) for k, v in SETTINGS),
        tuple((k, "WARN" if k == "enforce_gtid_consistency" else v) for k, v in SETTINGS),
        tuple(p for p in SETTINGS if p[0] != "lower_case_table_names"),
        SETTINGS + (("extra", "x"),),
    ],
)
def test_the_binding_refuses_other_settings(settings):
    with pytest.raises(ValueError):
        m1.Binding("mysql-src", settings)


def test_the_binding_has_no_extensions_and_one_mapping_revision():
    with pytest.raises(ValueError):
        m1.Binding("mysql-src", SETTINGS, (("x", "1"),))
    with pytest.raises(ValueError):
        m1.Binding("mysql-src", SETTINGS, (), 2)
    with pytest.raises(ValueError):
        m1.UnitConfig(mapping_revision=2)


# The oracle and fuzz --------------------------------------------------------------------


def random_cells(rng, width, unchanged=False):
    kinds = ["value", "value", "null"] + (["unchanged"] if unchanged else [])
    out = []
    for _ in range(width):
        kind = rng.choice(kinds)
        if kind == "value":
            out.append(V(rng.choice(["", SENTINEL, "x" * rng.randrange(40), "ü𝄞", "a\x00b"])))
        else:
            out.append(a.Cell(kind))
    return tuple(out)


def as_cells(decoded):
    if decoded is None:
        return None
    return tuple(a.Cell(c.kind, c.value) for c in decoded)


@pytest.mark.parametrize("seed", range(N))
def test_fuzz_records_round_trip_and_redact_exactly(seed):
    rng = random.Random(seed)
    width = rng.randrange(1, 9)
    op = rng.choice(["insert", "update", "delete"])
    old_kind = "none" if op == "insert" else "full"
    old = None if op == "insert" else random_cells(rng, width)
    new = None if op == "delete" else random_cells(rng, width)
    change = a.Change(op, rng.randrange(1, 1 << 32), old, new, old_kind)
    rec = m1.encode_change(change, "f")

    decoded = decode(rec)
    assert decoded["oid"] == change.relation_id
    assert as_cells(decoded["old"]) == change.old and as_cells(decoded["new"]) == change.new
    assert rec[5:6] == {"none": b"N", "key": b"K", "full": b"O"}[old_kind]

    excluded = tuple(sorted(rng.sample(range(width), rng.randrange(0, width + 1))))
    redacted = f3.redact(rec, excluded)
    assert redacted == oracle_redacted(change, excluded)
    survivors = [
        c.value
        for cells in (old or (), new or ())
        for i, c in enumerate(cells)
        if i not in excluded and c.kind == "value"
    ]
    if excluded and not any(SENTINEL in v for v in survivors):
        assert SENTINEL.encode() not in redacted


def oracle_redacted(change, excluded):
    """The redacted record rebuilt from the change alone: each excluded cell `x`."""

    def tup(cells):
        out = [struct.pack("!h", len(cells))]
        for i, c in enumerate(cells):
            if i in excluded:
                out.append(f3.REDACTED)
            elif c.kind == "value":
                data = c.value.encode()
                out += [b"t", struct.pack("!i", len(data)), data]
            else:
                out.append({"null": b"n", "unchanged": b"u"}[c.kind])
        return b"".join(out)

    out = {"insert": b"I", "update": b"U", "delete": b"D"}[change.op]
    out += struct.pack("!I", change.relation_id)
    if change.old is not None:
        out += {"key": b"K", "full": b"O"}[change.old_kind] + tup(change.old)
    if change.new is not None:
        out += b"N" + tup(change.new)
    return out


def test_a_mysql_relation_has_the_frozen_descriptor_shape():
    value = json.loads(a.descriptor_json(REL))
    assert set(value) == {"columns", "identity", "name", "namespace", "oid"}
    assert value["oid"] == 7 and value["namespace"] == "shop" and value["identity"] == "f"


# Golden pass 2: chunks and units from the spool ------------------------------------------

from cdc_flight.core.log.spool2 import OP_TAG, TERMINAL_HEADER, Spool  # noqa: E402
from cdc_flight.core.runtime.config import IngestConfig  # noqa: E402


def config(source_id="mysql_src"):
    return IngestConfig(source_id, "s", "p", ("shop.orders",), epoch=1)


FILE = 1 << 32  # one binlog file index step
REL2 = a.Relation(9, "shop", "items", "f", ((1, "id", 8, 0), (0, "v", 15, 1020)))
REL2_RENAMED = a.Relation(9, "shop", "items2", "f", REL2.columns)
GTIDS = [
    "3e11fa47-71ca-11e1-9e33-c80aa9429562:24",
    TAGGED_GTID,
    "3e11fa47-71ca-11e1-9e33-c80aa9429562:25",
    "3e11fa47-71ca-11e1-9e33-c80aa9429562:26",
    "3e11fa47-71ca-11e1-9e33-c80aa9429562:27",
]


def neutral_stream():
    """Five transactions: rows on two tables (one with exclusions), a key-changing update and a
    delete under a tagged GTID, a rename with no row change, a binlog rotation, a truncate. Within
    a file the next commit is the previous end + 1; across the rotation it is the next file's
    first GTID event + 1."""
    full = "full"
    return [
        REL,
        REL2,
        a.Begin(FILE + 101, -5, 24),
        a.Change("insert", 7, None, (V("1"), V(SENTINEL), V("v1"), V(SENTINEL)), "none"),
        a.Change("insert", 9, None, (V("10"), V("x")), "none"),
        a.Commit(FILE + 101, FILE + 400, -4, GTIDS[0]),
        a.Begin(FILE + 401, -3, 7),
        a.Change(
            "update",
            7,
            (V("1"), V(SENTINEL), V("v1"), V(SENTINEL)),
            (V("2"), V(SENTINEL), V("v2"), NULL),
            full,
        ),
        a.Change("delete", 9, (V("10"), V("x")), None, full),
        a.Keepalive(FILE + 790),
        a.Commit(FILE + 401, FILE + 800, -2, GTIDS[1]),
        a.Begin(FILE + 801, -1, 25),
        a.Rename(9, "shop", "items2"),
        a.Commit(FILE + 801, FILE + 900, 0, GTIDS[2]),
        REL2_RENAMED,
        a.Begin(2 * FILE + 151, 1, 26),
        a.Change("insert", 9, None, (V("11"), V("y")), "none"),
        a.Commit(2 * FILE + 151, 2 * FILE + 500, 2, GTIDS[3]),
        a.Begin(2 * FILE + 501, 3, 27),
        a.Truncate((7, 9), 0),
        a.Commit(2 * FILE + 501, 2 * FILE + 600, 4, GTIDS[4]),
    ]


ANCHOR = FILE + 100


def spool_binding():
    return m1.Binding("mysql_src", SETTINGS)


def spool(**kwargs):
    return Spool(
        config(),
        {7: ("id",), 9: ("id",)},
        900,
        "marker",
        binding=spool_binding(),
        start_lsn=ANCHOR,
        unit_config=kwargs.pop("unit_config", m1.UnitConfig(max_commits=2, chunk_frames=3)),
        clock=lambda: 0.0,
        protocol=1,
        kind="mysql",
        exclusions={7: ("ssn", "note")},
        **kwargs,
    )


def feed(s, messages, close=True):
    out = []
    for message in messages:
        out.extend(s.feed_message(message))
    if close:
        out.extend(s.close())
    return out


def _tuple_bytes(image):
    out = [struct.pack("!h", len(image["kinds"]))]
    for value, kind in zip(image["values"], image["kinds"]):
        if kind == f2.TEXT:
            data = value.encode()
            out += [b"t", struct.pack("!i", len(data)), data]
        else:
            out.append({f2.NULL: b"n", f2.UNCHANGED: b"u", f3.EXCLUDED: f3.REDACTED}[kind])
    return b"".join(out)


def rebuilt_record(row):
    """The (redacted) canonical record, from the stored frame alone."""
    if row["record_kind"] == f2.COMMIT:
        gtid = row["source_txn"].encode()
        return (
            b"C"
            + struct.pack("!BQQq", 0, row["commit_lsn"], row["end_lsn"], row["end_ts_us"])
            + struct.pack("!i", len(gtid))
            + gtid
        )
    if row["op"] == "truncate":
        ids = row["truncate_oids"]
        return b"T" + struct.pack(f"!iB{len(ids)}I", len(ids), row["truncate_options"], *ids)
    out = {"insert": b"I", "update": b"U", "delete": b"D"}[row["op"]]
    out += struct.pack("!I", row["relation_id"])
    if row["old"] is not None:
        out += {f2.OLD_KEY: b"K", f2.OLD_FULL: b"O"}[row["old_tuple_kind"]] + _tuple_bytes(
            row["old"]
        )
    if row["new"] is not None:
        out += b"N" + _tuple_bytes(row["new"])
    return out


def _txn_start(bind, row):
    return hashlib.sha256(
        m1.domain("transaction")
        + struct.pack("!32sIQqI", bind, 1, row["commit_lsn"], row["commit_ts_us"], row["txid"])
    )


def check_oracle(out, unit_config):
    """Every transaction, chunk, chain and unit digest recomputed from the stored frames alone."""
    bind = spool_binding().digest
    anchor, chunks = ANCHOR, []
    for item in out:
        if isinstance(item, f2.Chunk):
            chunks.append(item)
            continue
        header = unit_config.header(bind, 1, anchor)
        chain = hashlib.sha256(m1.domain("prefix") + header).digest()
        txn, events, frames, total, members = None, 0, 0, 0, 0
        for chunk in chunks:
            h = hashlib.sha256(m1.domain("chunk") + header + f2.ORDINAL.pack(chunk.first_frame))
            charged = 0
            for row in chunk.table.to_pylist():
                record = rebuilt_record(row)
                assert len(record) == row["wire_length"]
                if row["record_kind"] == f2.EVENT:
                    assert row["source_txn"] is None
                    txn = txn or _txn_start(bind, row)
                    head = m1.EVENT_HEADER.pack(
                        f2.EVENT,
                        m1.FORMAT_VERSION,
                        bind,
                        1,
                        row["commit_lsn"],
                        row["commit_ts_us"],
                        row["txid"],
                        row["event_ordinal"],
                        OP_TAG[row["op"]],
                        row["relation_id"],
                        bytes.fromhex(row["schema_version"])
                        if row["schema_version"]
                        else f2.ZERO_HASH,
                        bytes.fromhex(row["key_layout_hash"])
                        if row["key_layout_hash"]
                        else f2.ZERO_HASH,
                        bytes.fromhex(row["exclusion_hash"])
                        if row["exclusion_hash"]
                        else f2.ZERO_HASH,
                        len(record),
                    )
                    txn.update(head + record)
                    events += len(row["truncate_oids"]) if row["op"] == "truncate" else 1
                else:
                    assert row["source_txn"]
                    txn = txn or _txn_start(bind, row)
                    txn.update(
                        TERMINAL_HEADER.pack(
                            f2.COMMIT,
                            m1.FORMAT_VERSION,
                            bind,
                            1,
                            row["commit_lsn"],
                            row["commit_ts_us"],
                            row["txid"],
                            row["event_ordinal"],
                            len(record),
                        )
                        + record
                    )
                    assert txn.hexdigest() == row["transaction_digest"]
                    txn, members = None, members + 1
                    head = m1.COMMIT_HEADER.pack(
                        f2.COMMIT,
                        m1.FORMAT_VERSION,
                        bind,
                        1,
                        row["commit_lsn"],
                        row["commit_ts_us"],
                        row["txid"],
                        row["event_ordinal"],
                        bytes.fromhex(row["transaction_digest"]),
                        len(record),
                    )
                h.update(f2.ORDINAL.pack(row["frame_ordinal"]) + head + record)
                charged += 8 + len(head) + len(record)
                frames += 1
                last_end = row["end_lsn"]
            assert h.hexdigest() == chunk.digest and charged == chunk.bytes
            total += charged
            chain = hashlib.sha256(
                m1.domain("chain")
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
        unit = hashlib.sha256(
            m1.domain("terminal")
            + header
            + chain
            + struct.pack("!5Q", last_end, members, events, frames, total)
        ).hexdigest()
        assert unit == item.digest and last_end == item.end_lsn
        anchor, chunks = item.end_lsn, []


def golden_values_pass2():
    s = spool()
    out = feed(s, neutral_stream())
    chunks = [c for c in out if isinstance(c, f2.Chunk)]
    units = [u for u in out if isinstance(u, f2.UnitComplete)]
    return dict(
        chunks=[[c.first_frame, c.count, c.bytes, c.digest, c.chain_digest] for c in chunks],
        units=[[u.unit_start_lsn, u.end_lsn, u.frame_count, u.bytes, u.digest] for u in units],
        commits=[
            [r["commit_lsn"], r["end_lsn"], r["source_txn"]]
            for c in chunks
            for r in c.table.to_pylist()
            if r["record_kind"] == f2.COMMIT
        ],
        renames=[list(e) for e in s.drain_rename_events()],
    )


def test_the_mysql1_golden_pass2():
    assert golden_values_pass2() == json.loads(GOLDEN.read_text())["pass2"]


def test_the_oracle_recomputes_every_digest_from_the_frames():
    unit_config = m1.UnitConfig(max_commits=2, chunk_frames=3)
    out = feed(spool(unit_config=unit_config), neutral_stream())
    assert sum(isinstance(i, f2.UnitComplete) for i in out) == 3
    check_oracle(out, unit_config)
    never_stored(out)


def test_frames_carry_the_gtid_on_commits_only_and_the_mysql1_schema():
    out = feed(spool(), neutral_stream())
    rows = [r for c in out if isinstance(c, f2.Chunk) for r in c.table.to_pylist()]
    for c in out:
        if isinstance(c, f2.Chunk):
            assert c.table.schema.equals(m1.FRAME_SCHEMA, check_metadata=True)
    assert [r["source_txn"] for r in rows if r["record_kind"] == f2.COMMIT] == GTIDS
    assert all(r["source_txn"] is None for r in rows if r["record_kind"] == f2.EVENT)


def test_a_rename_is_a_commit_with_no_row_and_its_end_is_from_end():
    """The rename's transaction still writes its COMMIT frame, so from_end is a durable
    position; the event is released only by that Commit."""
    s = spool()
    messages = neutral_stream()
    i = messages.index(a.Rename(9, "shop", "items2"))
    feed(s, messages[: i + 1], close=False)
    assert s.drain_rename_events() == []
    out = feed(s, messages[i + 1 :])
    rows = [r for c in out if isinstance(c, f2.Chunk) for r in c.table.to_pylist()]
    rename_commit = [
        r for r in rows if r["record_kind"] == f2.COMMIT and r["end_lsn"] == FILE + 900
    ]
    assert len(rename_commit) == 1 and rename_commit[0]["event_ordinal"] == 0
    s2 = spool()
    feed(s2, messages)
    assert s2.drain_rename_events() == [(9, "shop", "items2", FILE + 900, 0)]
    assert s2.drain_rename_events() == []


def test_a_multi_pair_rename_orders_its_pairs():
    s = spool()
    feed(
        s,
        [
            REL,
            REL2,
            a.Begin(FILE + 101, 0, 1),
            a.Rename(7, "shop", "tmp"),
            a.Rename(9, "shop", "orders"),
            a.Rename(7, "shop", "items"),
            a.Commit(FILE + 101, FILE + 200, 0, GTIDS[0]),
        ],
    )
    assert s.drain_rename_events() == [
        (7, "shop", "tmp", FILE + 200, 0),
        (9, "shop", "orders", FILE + 200, 1),
        (7, "shop", "items", FILE + 200, 2),
    ]


def test_a_durable_prefix_replays_byte_identically_and_a_different_one_is_refused():
    unit_config = m1.UnitConfig(max_commits=50, chunk_frames=3)
    first = feed(spool(unit_config=unit_config), neutral_stream(), close=False)
    prefix = tuple(c for c in first if isinstance(c, f2.Chunk))
    assert prefix
    replayed = feed(spool(unit_config=unit_config, replay=prefix), neutral_stream())
    assert [c for c in replayed if isinstance(c, f2.UnitComplete)]
    changed = neutral_stream()
    changed[3] = a.Change("insert", 7, None, (V("9"), V("q"), V("v9"), V("z")), "none")
    with pytest.raises(ValueError, match="durable prefix differs"):
        feed(spool(unit_config=unit_config, replay=prefix), changed)


def test_the_mysql_spool_refuses_pgoutput_and_mismatched_lines():
    s = spool()
    with pytest.raises(ValueError, match="reads the neutral message"):
        s.feed_decoded({"kind": "begin"}, b"B")
    with pytest.raises(ValueError, match="unsupported change-log format"):
        Spool(
            config(), {}, 900, "m", binding=spool_binding(), start_lsn=0, protocol=2, kind="mysql"
        )
    with pytest.raises(ValueError, match="another change-log format"):
        Spool(
            config(),
            {},
            900,
            "m",
            binding=f3.Binding("mysql_src", test_format2_protocol.SETTINGS),
            start_lsn=0,
            protocol=1,
            kind="mysql",
        )


def never_stored(out):
    import io

    import pyarrow as pa

    for item in out:
        if isinstance(item, f2.Chunk):
            sink = io.BytesIO()
            with pa.ipc.new_stream(sink, item.table.schema) as writer:
                writer.write_table(item.table)
            assert SENTINEL.encode() not in sink.getvalue()
