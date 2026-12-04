"""Format-3 protocol primitives: column exclusion at ingest. Not selected by production
entry points yet (the cutover is a later change; dev-docs/log-format.md, format 3).

Format 3 is format 2 plus one cell kind and one rule about what is hashed:
- an excluded column's cell, in every tuple of a message (new, a FULL old, a key-only
  old), whatever it was on the wire (text, null or unchanged TOAST), is stored as EXCLUDED
  with no value;
- every digest, charged byte, `wire_length` and so every chunk boundary is computed over
  the REDACTED wire: the received message with each excluded cell replaced by the single
  byte `x` (not a pgoutput tag). Format 2 hashes the received bytes, which would let a
  reader of the store test guesses of an excluded value and would store its length;
- a relation's exclusion set is part of its descriptor's identity (`exclusion_hash`, NULL
  when it has none), carried on every EVENT frame.
The headers, frame layout and chunk/unit rules are format 2's, with FORMAT_VERSION 3, cell
mapping revision 2 and the digest domain `cdc-flight:format3:`.
"""

import hashlib
import struct
from dataclasses import dataclass

import pyarrow as pa

from cdc_flight.core.log import format2 as f2

FORMAT_VERSION = 3
# The store formats this build reads (a store records one: protocol_v2.format_version), and
# the highest min_reader it satisfies: 4, a store with an active column exclusion
# (exclusion.EXCLUSION_READER), and 5, one whose mirror keeps deleted rows
# (deletes_mode.SOFT_READER); an older build refuses either.
READABLE = (2, 3)
READER = 5
CELL_MAPPING_REVISION = 2
EXCLUDED = 4
CELL_CODES = {**f2.CELL_CODES, "excluded": EXCLUDED}
REDACTED = b"x"
FRAME_SCHEMA = f2.FRAME_SCHEMA.append(pa.field("exclusion_hash", pa.string())).with_metadata(
    {**(f2.FRAME_SCHEMA.metadata or {}), b"format": b"3"}
)
DOMAIN = "cdc-flight:format3:"
# Format 2's EVENT header with the relation's exclusion hash (ZERO_HASH: none) after its
# key layout hash, so the third part of the descriptor identity is in every digest.
EVENT_HEADER = struct.Struct("!BH32sIQqIQBI32s32s32sQ")
_LENGTH = struct.Struct("!i")
_COUNT = struct.Struct("!h")


def domain(name):
    return f2.framed((DOMAIN + name).encode("ascii"))


@dataclass(frozen=True)
class Binding(f2.Binding):
    mapping_revision: int = CELL_MAPPING_REVISION
    MAPPING = CELL_MAPPING_REVISION
    DOMAIN = DOMAIN


@dataclass(frozen=True)
class UnitConfig(f2.UnitConfig):
    mapping_revision: int = CELL_MAPPING_REVISION
    MAPPING = CELL_MAPPING_REVISION
    DOMAIN = DOMAIN


@dataclass(frozen=True)
class Descriptor(f2.Descriptor):
    """A format-2 descriptor plus its relation's exclusion set at the time: the excluded
    column indices (sorted) and their hash (None: no exclusions)."""

    excluded: tuple = ()
    exclusion_hash: bytes | None = None


def exclusion_hash(names):
    """The identity of an exclusion set: a domain-separated SHA-256 of the sorted names,
    or None for an empty set (stored as NULL)."""
    names = tuple(sorted(set(names)))
    if any(type(n) is not str or not n for n in names):
        raise ValueError("excluded column names must be non-empty text")
    if not names:
        return None
    return hashlib.sha256(
        domain("exclusions") + b"".join(f2.framed(n.encode()) for n in names)
    ).digest()


def excluded_indices(names, excluded, key_indices):
    """The column indices of `excluded` names among the relation's `names` (those not in
    the relation are ignored: a dropped column keeps its entry). A key column can't be
    excluded."""
    indices = tuple(i for i, name in enumerate(names) if name in set(excluded))
    if set(indices) & {i for i in key_indices if i >= 0}:
        raise ValueError("a key column can't be excluded")
    return indices


def _tuple_end(data, pos, cells):
    """Parse one TupleData at `pos`; append each cell's (start, end) to `cells`; return
    its end."""
    if pos + 2 > len(data):
        raise ValueError("truncated tuple")
    (count,) = _COUNT.unpack_from(data, pos)
    if count < 0:
        raise ValueError("negative column count")
    pos += 2
    for _ in range(count):
        start = pos
        if pos >= len(data):
            raise ValueError("truncated tuple")
        kind = data[pos : pos + 1]
        pos += 1
        if kind == b"t":
            if pos + 4 > len(data):
                raise ValueError("truncated tuple")
            (size,) = _LENGTH.unpack_from(data, pos)
            if size < 0 or pos + 4 + size > len(data):
                raise ValueError("truncated tuple value")
            pos += 4 + size
        elif kind not in (b"n", b"u"):
            raise ValueError("unsupported tuple cell kind")
        cells.append((start, pos))
    return pos


def tuple_cells(wire):
    """[[(start, end) per cell] per tuple] of an Insert, Update or Delete message, in wire
    order (an Update's old tuple first)."""
    kind = wire[:1]
    tuples = []
    if kind not in (b"I", b"U", b"D"):
        raise ValueError("only Insert, Update and Delete carry tuples")
    pos = 5  # tag + relation OID
    while pos < len(wire):
        marker = wire[pos : pos + 1]
        if marker not in (b"N", b"K", b"O"):
            raise ValueError("invalid tuple marker")
        cells = []
        pos = _tuple_end(wire, pos + 1, cells)
        tuples.append(cells)
        if marker == b"N":
            break
    if pos != len(wire) or not tuples:
        raise ValueError("trailing bytes or no tuple in a change message")
    return tuples


def redact(wire, indices):
    """The redacted wire: each cell at `indices`, in every tuple, replaced by `x`. The
    received bytes when nothing is excluded (format 2's hot path)."""
    if not indices:
        return wire
    keep = set(indices)
    out, last = [], 0
    for cells in tuple_cells(wire):
        for i, (start, end) in enumerate(cells):
            if i in keep:
                out.append(wire[last:start])
                out.append(REDACTED)
                last = end
    out.append(wire[last:])
    return b"".join(out)


def image(cells, excluded=()):
    """format2.image, with the excluded indices' cells EXCLUDED (no value)."""
    if cells is None:
        return None
    gone = set(excluded)
    return {
        "values": [None if i in gone else c.value for i, c in enumerate(cells)],
        "kinds": [EXCLUDED if i in gone else CELL_CODES[c.kind] for i, c in enumerate(cells)],
    }


def validate_image(value, width, excluded=()):
    """format2.validate_image, accepting EXCLUDED exactly at the excluded indices."""
    if value is None:
        return
    kinds = value.get("kinds") if type(value) is dict else None
    if type(kinds) is list:
        gone = set(excluded)
        for i, kind in enumerate(kinds):
            if (kind == EXCLUDED) != (i in gone):
                raise ValueError("EXCLUDED cells differ from the exclusion set")
        stripped = dict(value, kinds=[f2.NULL if k == EXCLUDED else k for k in kinds])
        f2.validate_image(stripped, width)
        return
    f2.validate_image(value, width)
