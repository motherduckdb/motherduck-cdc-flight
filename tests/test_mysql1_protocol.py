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
    assert golden_values() == json.loads(GOLDEN.read_text())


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
