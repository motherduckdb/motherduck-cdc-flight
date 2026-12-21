"""The source-adapter interface (dev-docs/sources.md): what the core asks of a source.

R1 of the 0.4.0 refactor: the types only. Nothing in the core calls an adapter yet; R2–R5 route
the spool, the type mapping, ingest's loop, backfill and the catalog reads through it, each with
no behaviour change for PostgreSQL. The error types are defined in core.errors (since R3). This
module imports no source's code: mapping() loads only a kind's pure type mapping.
"""

from __future__ import annotations

import hashlib
import json
import warnings
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

# The errors an adapter may raise (dev-docs/sources.md, "Errors"); an I/O error propagates as is.
from cdc_flight.core.errors import Blocked, HistoryDropped, PreflightError, SourceMismatch

ERRORS = (SourceMismatch, HistoryDropped, PreflightError, Blocked)

# The type mapping's revisions (dev-docs/design.md, type mapping). A mirror keeps the
# revision its generation was built with (apply_state.type_mapping; NULL is 1), so a new
# release never retypes an existing mirror: only a new generation (a new table, a resync,
# start-from-log) takes revision 2, once every stamped Flight runs NATIVE_TYPES. Core names the
# numbers; each kind's TypeMapping.revisions declares which it supports. Moved byte-identical
# from sources/postgres/types.py in D2 step 4g, which re-imports them.
TEXT_TYPES, NATIVE = 1, 2
TYPE_MAPPINGS = (TEXT_TYPES, NATIVE)

# A run's role, from the configured heartbeat writer alone: an external writer means a read
# replica (cli refuses `external` for a kind without the `standby` capability). Moved from
# sources/postgres/positions.py byte-identical in D2 step 4c, which re-imports these names.
PRIMARY = "primary"
STANDBY = "standby"


def role_of(heartbeat_writer: str) -> str:
    return STANDBY if heartbeat_writer == "external" else PRIMARY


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


# The neutral messages a ChangeStream yields (dev-docs/sources.md, "The interface"; frozen
# for 0.5.0's MySQL format line). Positions are uint64s in the frames' `*_lsn` space; times are
# microseconds since 2000-01-01 UTC. Cells are already the source's binding text: the spool frames
# them as they are. PostgreSQL's formats 2 and 3 keep their pgoutput-shaped dict (StreamItem's
# message, through Spool.feed_decoded); no stream produces these yet.

CELL_KINDS = ("value", "null", "unchanged", "invalid")
# An `invalid` cell's code: the hold a value the source can't represent exactly raises, unless its
# column is excluded (dev-docs/sources.md). The closed set; the cell never carries source bytes.
INVALID_CODES = ("zero_date", "undecodable_text")
OLD_KINDS = ("none", "key", "full")
OPS = ("insert", "update", "delete")
IDENTITIES = ("f", "d", "i", "n")


def _uint(value, bits, name):
    if type(value) is not int or not 0 <= value < 1 << bits:
        raise ValueError(f"{name} must be a uint{bits}")
    return value


def _time(value, name):
    if type(value) is not int:
        raise ValueError(f"{name} must be an int (microseconds since 2000-01-01 UTC)")
    return value


def _text(value, name):
    if type(value) is not str or not value:
        raise ValueError(f"{name} must be non-empty text")
    return value


@dataclass(frozen=True)
class Cell:
    """One column's cell: `value` (text), `null`, `unchanged` (a value the source didn't
    send), or `invalid` (a value the source can't represent exactly; its `value` is the hold
    code from INVALID_CODES, never the source's bytes): never a guess. The spool holds the
    table on an `invalid` cell unless its column is excluded. Excluded cells are the spool's to
    make, never a source's."""

    kind: str
    value: str | None = None

    def __post_init__(self):
        if self.kind not in CELL_KINDS:
            raise ValueError(f"a cell kind is one of {CELL_KINDS}")
        if (self.kind in ("value", "invalid")) != (type(self.value) is str):
            raise ValueError("value and invalid cells carry text; null and unchanged cells none")
        if self.kind == "invalid" and self.value not in INVALID_CODES:
            raise ValueError(f"an invalid cell's code is one of {INVALID_CODES}")


def _cells(cells, name):
    if cells is None:
        return
    if type(cells) is not tuple or any(type(c) is not Cell for c in cells):
        raise ValueError(f"{name} must be None or a tuple of Cell")


@dataclass(frozen=True)
class Begin:
    """A transaction's start. `commit` is known when Begin is emitted, orders this transaction
    and is never reused; it's strictly greater than the previous transaction's `Commit.end`. A
    source that learns its order only at commit buffers the transaction in its adapter."""

    commit: int
    commit_ts_us: int
    txid: int

    def __post_init__(self):
        _uint(self.commit, 64, "commit")
        _time(self.commit_ts_us, "commit_ts_us")
        _uint(self.txid, 32, "txid")


@dataclass(frozen=True)
class Relation:
    """A table's shape. It comes before the relation's first Change and every schema change;
    re-sending one is free. `columns` are (flags, name, type_id, typmod), flags 1 for a key
    column, type ids in the kind's namespace. The descriptor JSON is descriptor_json()."""

    relation_id: int
    namespace: str
    name: str
    identity: str
    columns: tuple

    def __post_init__(self):
        _uint(self.relation_id, 32, "relation_id")
        _text(self.namespace, "namespace")
        _text(self.name, "name")
        if self.identity not in IDENTITIES:
            raise ValueError(f"identity is one of {IDENTITIES}")
        if type(self.columns) is not tuple or any(
            type(c) is not tuple
            or len(c) != 4
            or type(c[0]) is not int
            or type(c[1]) is not str
            or type(c[2]) is not int
            or type(c[3]) is not int
            for c in self.columns
        ):
            raise ValueError("columns are (flags, name, type_id, typmod) tuples")


@dataclass(frozen=True)
class Change:
    """One row change. `old` and `new` are None or a tuple of Cell, one per column of the
    relation's last Relation. `old_kind`: `none` for an insert, `full` for every update and
    delete of an `f` relation, `key` for a key-only old image."""

    op: str
    relation_id: int
    old: tuple | None
    new: tuple | None
    old_kind: str

    def __post_init__(self):
        if self.op not in OPS:
            raise ValueError(f"op is one of {OPS}")
        _uint(self.relation_id, 32, "relation_id")
        _cells(self.old, "old")
        _cells(self.new, "new")
        if self.old_kind not in OLD_KINDS:
            raise ValueError(f"old_kind is one of {OLD_KINDS}")
        if (self.old is None) != (self.old_kind == "none"):
            raise ValueError("old_kind none exactly when there's no old image")
        if self.op == "insert" and (self.old is not None or self.new is None):
            raise ValueError("an insert has a new image and no old one")
        if self.op == "update" and self.new is None:
            raise ValueError("an update has a new image")
        if self.op == "delete" and (self.new is not None or self.old is None):
            raise ValueError("a delete has an old image and no new one")


@dataclass(frozen=True)
class Truncate:
    relation_ids: tuple
    options: int

    def __post_init__(self):
        if type(self.relation_ids) is not tuple or not self.relation_ids:
            raise ValueError("relation_ids must be a non-empty tuple")
        for relation_id in self.relation_ids:
            _uint(relation_id, 32, "relation_id")
        _uint(self.options, 8, "options")


@dataclass(frozen=True)
class Commit:
    """A transaction's end. `commit` equals its Begin's; `end` (the resume point) is greater.
    `source_txn` is the source's transaction id, bound into the digest by formats that hash
    it (MySQL: the GTID); None for PostgreSQL."""

    commit: int
    end: int
    commit_ts_us: int
    source_txn: str | None = None

    def __post_init__(self):
        _uint(self.commit, 64, "commit")
        _uint(self.end, 64, "end")
        if self.end <= self.commit:
            raise ValueError("a commit's end is after its commit position")
        _time(self.commit_ts_us, "commit_ts_us")
        if self.source_txn is not None:
            _text(self.source_txn, "source_txn")


@dataclass(frozen=True)
class Keepalive:
    """No change; the source's current position, for acknowledgement only."""

    position: int

    def __post_init__(self):
        _uint(self.position, 64, "position")


@dataclass(frozen=True)
class Rename:
    """A captured table renamed in the stream: from here its relation keeps `relation_id` under
    `namespace`.`name`. One per pair of a multi-pair rename, in statement order. No frame and no
    payload; the core records the name history and holds the table `renamed`. The adapter maps
    the new name to the id itself, and emits nothing for a table it doesn't map. PostgreSQL
    never emits it (an OID is stable across a rename)."""

    relation_id: int
    namespace: str
    name: str

    def __post_init__(self):
        _uint(self.relation_id, 32, "relation_id")
        _text(self.namespace, "namespace")
        _text(self.name, "name")


LogicalMessage = Begin | Relation | Change | Truncate | Commit | Keepalive | Rename


def descriptor_json(relation: Relation) -> str:
    """A relation's descriptor JSON, the frozen format-2/3 shape: exactly what the spool stores
    for a pgoutput Relation (`{"columns", "identity", "name", "namespace", "oid"}`, sorted keys,
    json's default separators), with `oid` the relation id."""
    return json.dumps(
        {
            "columns": [list(c) for c in relation.columns],
            "identity": relation.identity,
            "name": relation.name,
            "namespace": relation.namespace,
            "oid": relation.relation_id,
        },
        sort_keys=True,
    )


def descriptor_version(relation: Relation) -> str:
    """The descriptor's version: the SHA-256 of descriptor_json, as pgoutput.Relation.version."""
    return hashlib.sha256(descriptor_json(relation).encode()).hexdigest()


@dataclass(frozen=True)
class StreamItem:
    """One message a ChangeStream read: the decoded message, and the bytes its format line
    digests, stores the length of and redacts. PostgreSQL: the pgoutput-shaped dict and the
    pgoutput message. A format whose payload the core encodes from the neutral message (MySQL):
    None. A payload is canonical: re-reading the same position yields the same bytes."""

    message: Any
    payload: bytes | None


@dataclass(frozen=True)
class LogFormat:
    """A source kind's change-log format line: the format versions it writes and reads, its
    binding class, and the highest min_reader its builds satisfy."""

    kind: str
    versions: tuple
    binding: type
    reader: int


# A renamed table's registry hold detail (held_reason 'renamed'), as a source's preflight
# writes it. Following a rename (schema_policy's table_renames) compares the new name against
# exactly this text, so an older preflight's text, or a stale name, simply holds.
RENAMED_DETAIL = "renamed to {schema}.{name}"


def renamed_detail(schema, name):
    return RENAMED_DETAIL.format(schema=schema, name=name)


@runtime_checkable
class TypeMapping(Protocol):
    """A source's types in the mirror (dev-docs/sources.md, "The interface")."""

    revisions: tuple
    # The kind's text for float -0 as its stream sends it: both folds group a float key's -0
    # as 0 (canonical_key, and sql_fold's CASE). None: the kind never sends -0's own text, so
    # nothing is normalized and the SQL fold omits the CASE (D2 step 4g).
    negative_zero: str | None

    def duck_type(self, type_id: int, typmod: int, revision: int, key: bool = False) -> str: ...

    def source_type_text(self, type_id: int, typmod: int) -> str: ...

    def cast_sql(self, expression: str, dtype: str, revision: int | None = None) -> str: ...

    def kept(self, old, new) -> bool: ...

    # The mirror type a column widened at the source takes in place, values kept, or None
    # (the change holds). Only where the mirror type changes; never for a key column.
    def widen(self, old, new, key: bool = False) -> str | None: ...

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

    def resume_token(self) -> str | None:
        """The source's resume token at the end of the unit the core is closing (MySQL: the
        executed GTID set), stored beside the checkpoint; None for a kind without one."""
        ...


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
class SourceSnapshot(Protocol):
    """An append snapshot (D2 step 4): a consistent cut of the source, held from
    `begin_snapshot` until `attach` opens a read at it, then read in batches. Opaque to the core:
    no slot, snapshot name or transaction id appears here. Each method raises the driver's errors
    (the kind's `faults` classify them)."""

    position: Position  # the exact cut C: commits before it are in the snapshot

    def attach(self) -> None:
        """Open the read session at the snapshot, then release what held it."""
        ...

    def refusal(self, relation_id, columns=None, excluded=()) -> str | None:
        """Why the table can't be snapshotted (`table_refusal`, on the snapshot's session)."""
        ...

    def size(self, relation_id) -> int:
        """The table's size in bytes, for the time estimate."""
        ...

    def guarded(self, check_session, relation):
        """A context manager over the copy: the row-security checks run on `check_session`
        (current catalogs), not on the snapshot's older ones; it must be usable after the
        copy's transaction failed (autocommit). `relation` is (relation_id, namespace, name).
        A copy that row-level security stopped raises core.errors.ReadRefused, carrying the
        text the generation fails with; any other privilege error propagates unchanged. A null
        context for a kind without `row_security`."""
        ...

    def rows(self, columns, namespace: str, name: str):
        """A context manager over a cursor whose `fetchmany` gives each row's cells as text, in
        the text form the kind's TypeMapping casts from (None for NULL). Reads only each
        column's `.name`."""
        ...

    def batch_timeout(self, seconds: float) -> None:
        """The time limit for the next reads."""
        ...

    def commit(self) -> None:
        """End the read and release the snapshot."""
        ...

    def close(self) -> None: ...


@runtime_checkable
class SourceAdapter(Protocol):
    """What the core asks of a source. An adapter returns data: it never writes MotherDuck
    and never reads the store or the mirror."""

    kind: str
    log_format: LogFormat
    types: TypeMapping

    def connect(self, config, *, purpose: str):
        """A session. `purpose` "read": catalog and position reads, with the kind's value
        formats checked. "chunks": chunk reads, each in one transaction under its own statement
        timeout (PostgreSQL: autocommit off). "plain": a session with no checks."""
        ...

    def identity(self, config) -> tuple: ...  # (system_id, database_id, extra)

    def current_position(self, session, config) -> Position: ...

    def preflight(self, config, **options): ...

    def ensure_capture(self, session, config, *, create: bool): ...

    def drop_capture(self, session, config): ...

    def open_stream(self, config, *, fence, relations=None) -> ChangeStream: ...

    # `relations`: {(namespace, name): relation_id} valid at the run's start position, for a
    # kind whose relation ids the core assigns; None for PostgreSQL (OIDs). Within the run the
    # adapter keeps the translation and updates it on each rename it emits.

    def retention(self, session, config, capture: str, confirmed: Position): ...

    def write_marker(self, session, config, key: str, token) -> None: ...

    def chunk_reader(self, session, table, columns, keys, types, **options) -> ChunkReader: ...

    def describe(self, session, tables) -> dict: ...

    def catalog_facts(self, session, relation_ids, *, keys_only: bool = False) -> dict: ...

    # Ingest's and bootstrap's reads (D2 step 4c: every kind) -----------------------------------

    def source_binding(self, config) -> tuple:
        """(binding, major), observed on the actual change-stream session before streaming or
        provisioning: `binding` is the kind's `log_format.Binding`; `major` is a kind-defined
        int the store keeps as `server_major` and the backend rechecks."""
        ...

    def label_guard(self, session):
        """The source label's withhold check (a core.ops.source_label.Guard), from this
        session's effective values. Never raises: it fails closed (`Guard(failed=True)`,
        withhold). A kind may always withhold."""
        ...

    def live_columns(self, session, relation_id) -> list:
        """The relation's live columns and its column count, in one read: (position, name,
        type_id, column_count) in position order. A relation with no columns gives one row of
        NULLs; a relation that's gone gives no row. `type_id` is the kind's own, as in
        `columns`. `columns` can't serve: it lists published columns only, and the column
        exclusion's verify needs each position and the count to see a dropped column
        (PostgreSQL: attnum and relnatts)."""
        ...

    def observed_captures(self, session, base, current, epoch, *, extra=(), role=PRIMARY):
        """The capture objects for the operations Dive (display only, best effort): the
        current one and any pending one for `base`, plus `extra` by exact name. Never read for
        a decision. A kind may return []. PostgreSQL: its replication slots."""
        ...

    # Delete-source's reads and drops (D2 step 4d: every kind) ----------------------------------

    def capture_objects(self, session, config) -> dict:
        """Read only: what delete-source decides from. {database, role, can_replicate, slots:
        {name: (plugin, database, active, retained bytes)}, publication, heartbeat}, `role` the
        database role this source connects as (None: not known), the last two this role's USAGE
        on each object's owner ([] when the object is absent). A kind with no capture objects
        reports none, and then `drop_capture_object` is never called."""
        ...

    def drop_capture_object(self, session, item):
        """Drop one capture object core delete_source decided is ours: {kind, name}. Only
        delete-source calls it, after its guard. A heartbeat item runs the shared rule
        (`heartbeat_statement`) and returns its outcome: dropped, kept: in use, kept: busy or
        absent."""
        ...

    def heartbeat_statement(self, heartbeat: str, source_id: str, publication=None) -> str:
        """The guarded statement for a source's heartbeat table: delete this source's markers,
        drop the table only if nothing else uses it (delete-source's DBA line, setup's discard).
        A kind with no heartbeat table is never asked (capture_objects reports none)."""
        ...

    def role_drop_statement(self, role: str) -> str:
        """The DBA's guarded drop of the source's default role (printed, never run): setup's
        discard, and delete-source when the source connects as it. Only asked when
        capture_objects reported that role."""
        ...

    def heartbeat_job_unschedule(self, source_id: str) -> str:
        """The DBA's statement that stops an external heartbeat writer's job for the source
        (printed, never run; delete-source in `heartbeat_writer = "external"` mode). It does
        nothing where the job or its scheduler is absent."""
        ...

    # Table membership's reads (D2 step 4e: every kind) ------------------------------------------

    def resolve(self, session, namespace: str, name: str):
        """The table, or None when no such table: an opaque `found` whose `found[0]` is its
        relation id. Core reads only `found[0]` and passes `found` back to this adapter."""
        ...

    def validate_table(self, session, name: str, found, **options) -> dict:
        """A keyed or keyless table's capture checks: {oid, keys, ...}, or PreflightError
        carrying the owner's remedy."""
        ...

    def captured(self, session, capture_set: str, relation_id) -> bool:
        """Whether the table is in the capture set (PostgreSQL: the publication). A kind that
        captures every table returns True."""
        ...

    def append_add_refusal(self, session, capture_set, table, found, *, where: str):
        """Append add-table's source checks, in the order the owner fixes them: the first that
        fails, as the owner's remedy text, or None (core's registry checks follow). `where` is
        core's text for where the DBA runs a remedy (" on the primary" for replica capture). A
        kind without `append_snapshot` returns the capability text."""
        ...

    def capture_add_remedy(self, capture_set, table: str, *, where: str) -> str:
        """The owner's text when a keyed add-table finds the table outside the capture set:
        what to run, and `where` (core's " on the primary" for replica capture, else ""). Pure:
        no session. A kind whose `captured` is always True never reaches it."""
        ...

    def source_types(self, session, relation_ids) -> dict:
        """Each table's live columns' (type_id, type_modifier), {relation_id: {name: (type_id,
        type_modifier)}}: the type identity report's source side. Both are the kind's own, as in
        `columns`."""
        ...

    # Backfill's reads (D2 step 4: every kind) ------------------------------------------------

    def relation_name(self, session, relation_id) -> list:
        """At most one (namespace, name) for the relation id; [] once the table is gone."""
        ...

    def columns(self, session, relation_id) -> list:
        """The published columns in order: (name, type_id, type_modifier, type_text). type_id
        and type_modifier are the kind's own: only its TypeMapping reads them."""
        ...

    def key(self, session, relation_id) -> list | None:
        """The key columns (the replica identity, else the primary key), or None."""
        ...

    def row_security_refusal(self, session, table, relation_id, *, named: bool = True):
        """Why row-level security keeps the role from reading the whole table, or None. A kind
        without `row_security` returns None."""
        ...

    def primary_position(self, session) -> Position:
        """The source's position as a writer sees it: backfill's B, before its marker. It's
        `current_position` for a run whose role is the primary; a kind without `standby` may
        return the same value from both."""
        ...

    # The append snapshot (D2 step 4: every kind; one without `append_snapshot` refuses) -------

    def append_refusal(self, session, config, relation_id) -> str | None:
        """The start's source checks: why an append snapshot can't start, or None. A kind
        without `append_snapshot` returns the capability text."""
        ...

    def table_refusal(self, session, config, relation_id, columns=None, excluded=()):
        """Why the table can't be snapshotted, or None (also rerun after the copy, on a session
        of its own). A kind without `append_snapshot` returns the capability text."""
        ...

    def begin_snapshot(self, config, *, label: str, wait: float) -> SourceSnapshot:
        """Take a consistent cut and hold it. `label` is an opaque name, unique per generation
        (PostgreSQL: the temporary slot's), which a kind may ignore. Raises SnapshotRefused,
        always for a kind without `append_snapshot`."""
        ...

    # Namespaces -----------------------------------------------------------------------------

    @property
    def faults(self):
        """The driver's error classes and predicates (K2): STOPPED and DRIVER_ERROR (each an
        exception class or a tuple of classes: what `except` takes), recovery_conflict(exc,
        session), database_dropped(exc) and in_use(exc): a drop refused because a reader
        holds the object (retry later; since 4d)."""
        ...

    @property
    def standby(self):
        """Read-replica mode's snapshot steps (PostgreSQL only, behind the `standby` capability;
        outside this protocol's frozen surface). A kind without `standby` raises
        SourceMismatch."""
        ...


class _Legacy:
    """LEGACY: the `kind` an outside caller of a frozen 0.4.0 function gets by omitting it."""

    def __repr__(self):
        return "LEGACY"


# The default `kind` of the frozen 0.4.0 functions that look a TypeMapping up (D2 step 4h):
# an outside caller that omits it gets PostgreSQL's mapping, as in 0.4.0. Core always passes
# the store's kind (tests/test_type_mapping_fold.py). It resolves only in `mapping` below,
# and warns there (DeprecationWarning) from 0.5.0; both retire at 0.6.0.
LEGACY = _Legacy()
MAPPING_WITHOUT_KIND = (
    'a TypeMapping looked up without a source kind gets PostgreSQL\'s mapping; pass kind="postgres" '
    "(0.6.0 makes kind required)"
)


def mapping(kind=None):
    """A source kind's TypeMapping, one instance per kind, from the kind registry
    (core.kinds.mapping). The frozen 0.4.0 contract: `None` (and LEGACY, its D2 step 4h stand-in
    for an omitted kind) is PostgreSQL, as a store's NULL protocol_v2.source_kind is. Core never
    calls this with neither: it passes the store's kind. Since 0.5.0 that default warns
    (DeprecationWarning, MAPPING_WITHOUT_KIND); 0.6.0 makes `kind` required."""
    from cdc_flight.core import kinds

    if kind is None or kind is LEGACY:
        warnings.warn(MAPPING_WITHOUT_KIND, DeprecationWarning, stacklevel=2)
        kind = kinds.POSTGRES
    return kinds.mapping(kind)
