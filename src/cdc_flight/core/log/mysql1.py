"""mysql format 1: MySQL's change-log format line (dev-docs/sources/mysql/log-format.md). Not
selected by any entry point yet: no store is created in it, and the spool doesn't write it.

It is format 3's frame schema, headers, unit and chunk rules, digest construction and column
exclusion, with its own digest domain (`cdc-flight:mysql1:`), its own binding (the MySQL settings
it requires), cell mapping revision 1 within the mysql line, and its own digest payload: a
**canonical record** the core encodes from the neutral message (core.adapter), never the binlog
event. The record borrows pgoutput v1's byte grammar for Insert, Update, Delete, Truncate and
Commit, with no pgoutput semantics:
- cell tags `t` (Int32 length, then UTF-8), `n` and `u` only, so format 3's redaction parser and
  the spool's old-tuple marker (`payload[5]`) apply unchanged;
- the relation id is the core-assigned one (Int32 on the wire, a uint32);
- a Commit record is pgoutput's Commit layout (flags 0) followed by the transaction's GTID, framed
  as an Int32 length and UTF-8, so every transaction digest binds its GTID;
- no streaming, Type or Origin records.
"""

import struct
from dataclasses import dataclass

import pyarrow as pa

from cdc_flight.core.adapter import Change, Commit, Truncate
from cdc_flight.core.log import format2 as f2
from cdc_flight.core.log import format3 as f3

KIND = "mysql"
FORMAT_VERSION = 1
CELL_MAPPING_REVISION = 1
DOMAIN = "cdc-flight:mysql1:"
# Format 3's frames plus `source_txn`: the transaction's GTID on COMMIT frames (NULL on EVENT
# frames), so every digest is recomputable from the stored frames. A GTID is server identity and
# sequence, not row data: column exclusion doesn't apply to it.
FRAME_SCHEMA = f3.FRAME_SCHEMA.append(pa.field("source_txn", pa.string())).with_metadata(
    {**(f3.FRAME_SCHEMA.metadata or {}), b"format": b"mysql1"}
)
# Format 3's headers: the EVENT header binds the relation's exclusion hash.
EVENT_HEADER = f3.EVENT_HEADER
COMMIT_HEADER = f2.COMMIT_HEADER

# The binding: the server settings the line requires, recorded and verified before streaming.
# A fixed value must match exactly; a None value is recorded as observed (it can't change under a
# store: the binding is in every digest).
SETTINGS = {
    "binlog_format": "ROW",
    "binlog_row_image": "FULL",
    "binlog_row_metadata": "FULL",
    "binlog_row_value_options": "",
    "binlog_transaction_compression": "OFF",
    "gtid_mode": "ON",
    "enforce_gtid_consistency": "ON",
    "time_zone": "+00:00",
    "zero_date_policy": "hold",
    "character_set_server": None,
    "lower_case_table_names": None,
}

MAX_COLUMNS = 32767  # TupleData's Int16 column count
MAX_VALUE_BYTES = (1 << 31) - 1  # Int32 length
_CELL = {"null": b"n", "unchanged": b"u"}
_OLD = {"key": b"K", "full": b"O"}
_OP = {"insert": b"I", "update": b"U", "delete": b"D"}


def domain(name):
    return f2.framed((DOMAIN + name).encode("ascii"))


@dataclass(frozen=True)
class Binding(f2.Binding):
    """The mysql1 binding: format 2's fields and digest construction, under this line's domain
    and settings. `extensions` is always empty for MySQL."""

    mapping_revision: int = CELL_MAPPING_REVISION
    MAPPING = CELL_MAPPING_REVISION
    DOMAIN = DOMAIN

    def __post_init__(self):
        if not isinstance(self.source_id, str) or not self.source_id:
            raise ValueError("source binding requires a source identity")
        if type(self.settings) is not tuple or any(
            type(item) is not tuple or len(item) != 2 for item in self.settings
        ):
            raise ValueError("binding settings must be immutable name/value pairs")
        settings = dict(self.settings)
        if len(self.settings) != len(SETTINGS) or set(settings) != set(SETTINGS):
            raise ValueError("the complete mysql1 settings binding is required")
        if any(type(v) is not str for v in settings.values()):
            raise ValueError("binding settings must be text")
        for name, required in SETTINGS.items():
            if required is not None and settings[name] != required:
                raise ValueError(f"mysql format 1 requires {name}={required!r}")
        if self.extensions != ():
            raise ValueError("mysql format 1 has no extension bindings")
        f2.uint(self.mapping_revision, 32, "mapping_revision")
        if self.mapping_revision != CELL_MAPPING_REVISION:
            raise ValueError("unsupported cell mapping revision")


# A descriptor is format 3's (its exclusion set is part of its identity).
Descriptor = f3.Descriptor


@dataclass(frozen=True)
class UnitConfig(f2.UnitConfig):
    mapping_revision: int = CELL_MAPPING_REVISION
    MAPPING = CELL_MAPPING_REVISION
    DOMAIN = DOMAIN


def _tuple(cells):
    if len(cells) > MAX_COLUMNS:
        raise ValueError("more columns than a record can hold")
    out = [struct.pack("!h", len(cells))]
    for cell in cells:
        if cell.kind == "value":
            data = cell.value.encode()
            if len(data) > MAX_VALUE_BYTES:
                raise ValueError("a value longer than a record can hold")
            out += [b"t", struct.pack("!i", len(data)), data]
        else:
            out.append(_CELL[cell.kind])
    return b"".join(out)


def encode_change(change: Change, identity: str) -> bytes:
    """A row change's canonical record. mysql format 1 is FULL row image only: the relation's
    identity is `f`, an update or delete carries its full old image (`O`), and no cell is
    `unchanged`. A MINIMAL row image (`d`, key-only old images, unchanged cells) would be its own
    binding value, not this one."""
    if type(change) is not Change:
        raise ValueError("a change record encodes a Change")
    if identity != "f":
        raise ValueError("mysql format 1 captures FULL row images only (identity f)")
    if change.relation_id == 0:
        raise ValueError("relation id 0 is reserved (TRUNCATE frames); ids start at 1")
    if change.op != "insert" and change.old_kind != "full":
        raise ValueError("an update or delete needs its full old image")
    for cells in (change.old, change.new):
        if cells and any(c.kind == "unchanged" for c in cells):
            raise ValueError("no unchanged cell under the FULL row image")
        if cells and any(c.kind == "invalid" for c in cells):
            # The spool decides an invalid cell (excluded: a placeholder; else a hold) before
            # encoding: no invalid value is ever encoded, so none can be stored as a guess.
            raise ValueError("an invalid cell is never encoded")
    out = _OP[change.op] + struct.pack("!I", change.relation_id)
    if change.old is not None:
        out += _OLD[change.old_kind] + _tuple(change.old)
    if change.new is not None:
        out += b"N" + _tuple(change.new)
    return out


def encode_truncate(truncate: Truncate) -> bytes:
    if type(truncate) is not Truncate:
        raise ValueError("a truncate record encodes a Truncate")
    ids = truncate.relation_ids
    return b"T" + struct.pack(f"!iB{len(ids)}I", len(ids), truncate.options, *ids)


def encode_commit(commit: Commit) -> bytes:
    """pgoutput's Commit layout (flags 0, commit, end, timestamp), then the GTID: an Int32 length
    and its UTF-8 bytes. A mysql1 commit always has its GTID."""
    if type(commit) is not Commit:
        raise ValueError("a commit record encodes a Commit")
    if commit.source_txn is None:
        raise ValueError("a mysql1 commit carries its GTID")
    gtid = commit.source_txn.encode()
    return (
        b"C"
        + struct.pack("!BQQq", 0, commit.commit, commit.end, commit.commit_ts_us)
        + struct.pack("!i", len(gtid))
        + gtid
    )
