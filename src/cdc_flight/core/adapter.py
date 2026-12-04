"""The source-adapter interface (dev-docs/sources.md): what the core asks of a source.

R1 of the 0.4.0 refactor: the types only. Nothing in the core calls an adapter yet; R2–R5 route
the spool, the type mapping, ingest's loop, backfill and the catalog reads through it, each with
no behaviour change for PostgreSQL. The error types are defined in core.errors (since R3). This
module imports no source's code: mapping() loads only a kind's pure type mapping.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

# The errors an adapter may raise (dev-docs/sources.md, "Errors"); an I/O error propagates as is.
from cdc_flight.core.errors import Blocked, HistoryDropped, PreflightError, SourceMismatch

ERRORS = (SourceMismatch, HistoryDropped, PreflightError, Blocked)


@dataclass(frozen=True, order=True)
class Position:
    """A position in a source's change stream: an orderable uint64 (the frames' `*_lsn`
    columns), strictly increasing within an epoch, plus an opaque resume token the core stores
    beside the checkpoint (PostgreSQL: none). Ordered by `lsn` only."""

    lsn: int
    token: str | None = field(default=None, compare=False)

    def __post_init__(self):
        if type(self.lsn) is not int or not 0 <= self.lsn < 1 << 64:
            raise ValueError("a position is a uint64")

    def text(self):
        """The core's position text for every kind: X/Y (dev-docs/sources.md)."""
        return f"{self.lsn >> 32:X}/{self.lsn & 0xFFFFFFFF:X}"


# The logical messages a ChangeStream yields. Cells are (kind, text) pairs already encoded by the
# source's binding: the spool frames them as they are.


@dataclass(frozen=True)
class Begin:
    txid: int
    commit_ts_us: int  # microseconds since 2000-01-01 UTC


@dataclass(frozen=True)
class Relation:
    relation_id: int  # stable per table (dev-docs/sources.md)
    descriptor: str  # deterministic JSON


@dataclass(frozen=True)
class Change:
    op: str  # insert | update | delete
    relation_id: int
    old: Any
    new: Any
    old_tuple_kind: int


@dataclass(frozen=True)
class Truncate:
    relation_ids: tuple
    options: int


@dataclass(frozen=True)
class Commit:
    position: Position
    end_position: Position
    commit_ts_us: int


@dataclass(frozen=True)
class Keepalive:
    position: Position


LogicalMessage = Begin | Relation | Change | Truncate | Commit | Keepalive


@dataclass(frozen=True)
class StreamItem:
    """One message a ChangeStream read: the decoded message, and the bytes its format line
    digests, stores the length of and redacts (PostgreSQL: the pgoutput message). The payload
    is canonical: re-reading the same position yields the same bytes (dev-docs/sources.md)."""

    message: Any
    payload: bytes


@dataclass(frozen=True)
class LogFormat:
    """A source kind's change-log format line: the format versions it writes and reads, its
    binding class, and the highest min_reader its builds satisfy."""

    kind: str
    versions: tuple
    binding: type
    reader: int


@runtime_checkable
class TypeMapping(Protocol):
    """A source's types in the mirror (dev-docs/sources.md, "The interface")."""

    revisions: tuple

    def duck_type(self, type_id: int, typmod: int, revision: int, key: bool = False) -> str: ...

    def source_type_text(self, type_id: int, typmod: int) -> str: ...

    def cast_sql(self, expression: str, dtype: str, revision: int | None = None) -> str: ...

    def kept(self, old, new) -> bool: ...

    def float_keys(self, columns, keys) -> set: ...

    def canonical_key(self, name: str, value, float_names) -> Any: ...


@runtime_checkable
class ChangeStream(Protocol):
    """One run's stream, driven by ingest's loop: checked, started, read without blocking
    past `timeout`, acknowledged (never past the core's durable checkpoint), closed."""

    def check(self, verify, regular) -> None: ...

    def start(self, config, capture: str, position: Position) -> None: ...

    def read(self, timeout: float) -> StreamItem | None: ...

    def acknowledge(self, position: Position) -> None: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class Chunk:
    """One keyed snapshot chunk: its rows (each cell the column's text, or None), `size` (the
    text bytes counted against max_chunk_bytes), `capped` (the byte cap stopped it: short, but
    not the table's end) and, from a standby, `replay` (the replay position read after the
    chunk's snapshot, so it bounds what the snapshot saw; None from a primary)."""

    rows: list
    size: int
    capped: bool
    replay: Position | None = None


@runtime_checkable
class ChunkReader(Protocol):
    """One table's keyed snapshot reads, in key order. `read` returns the rows after the key
    values `after` (None: from the start), at most `limit` of them, each read in its own
    transaction on the session it was given (the caller owns the session's lifetime). It
    raises core.errors' ReadFailed types (ReadRefused, SourceChanged, NotStandby,
    ReplayRegressed) with the text the generation fails with, and ReplayBehind for a lagging
    standby (a retry); any other error propagates as the driver raised it."""

    def read(self, after, limit: int) -> Chunk: ...


@runtime_checkable
class SourceAdapter(Protocol):
    """What the core asks of a source. An adapter returns data: it never writes MotherDuck
    and never reads the store or the mirror."""

    kind: str
    log_format: LogFormat
    types: TypeMapping

    def connect(self, config, *, purpose: str): ...

    def identity(self, config) -> tuple: ...  # (system_id, database_id, extra)

    def current_position(self, session, config) -> Position: ...

    def preflight(self, config, **options): ...

    def ensure_capture(self, session, config, *, create: bool): ...

    def drop_capture(self, session, config): ...

    def open_stream(self, config, *, fence) -> ChangeStream: ...

    def retention(self, session, config, capture: str, confirmed: Position): ...

    def write_marker(self, session, config, key: str, token) -> None: ...

    def chunk_reader(self, session, table, columns, keys, types, **options) -> ChunkReader: ...

    def describe(self, session, tables) -> dict: ...

    def catalog_facts(self, session, relation_ids, *, keys_only: bool = False) -> dict: ...


_MAPPINGS = {}


def mapping(kind=None):
    """A source kind's TypeMapping. `None` is PostgreSQL: every store is until R7 records a
    kind (protocol_v2.source_kind, NULL meaning postgres). One instance per kind."""
    kind = kind or "postgres"
    found = _MAPPINGS.get(kind)
    if found is None:
        if kind != "postgres":
            raise ValueError(f"unknown source kind {kind!r}")
        from cdc_flight.sources.postgres.types import PostgresTypes

        found = _MAPPINGS[kind] = PostgresTypes()
    return found
