# Source adapters

The 0.4.0 layout separates a source-neutral core from the PostgreSQL adapter. The refactor
preserves PostgreSQL's persisted encodings and adds a nullable source-kind guard to store
metadata. [The layout](#the-layout) describes the flat entry points and the compatibility
aliases. The interface below is also the contract for adding a source.

## What's core and what's an adapter

**The core** owns every MotherDuck write, every frozen rule, and the run loops:
- the change log (units, frames, digests, retention and compaction) and the spool that builds units;
- the fold rules and apply (both folds), backfill generations and publication;
- the actions, cdc_ops, alerting, the Dive and deploy;
- ingest's and backfill's run loops (the budget, the heartbeat cadence, checkpoints, chaining);
- the epoch transition, and the judge of catalog checks and holds.

**An adapter** owns everything that talks to the source database, and what the source's types and values
mean:
- connections and TLS;
- the change stream and its positions;
- snapshot chunk reads and the backfill marker;
- catalog facts and preflight's checks;
- creating and dropping its capture objects;
- retention status;
- the type mapping, the casts and the value encoding (the binding).

An adapter returns data. It never writes MotherDuck, and never reads the store or the mirror.

## The interface

The types are in `cdc_flight/core/adapter.py`, and the PostgreSQL adapter is in
`cdc_flight/sources/postgres/adapter.py`. The conformance suite uses the composite adapter.
Production commands call the individual PostgreSQL capability modules.

```python
class SourceAdapter(Protocol):
    kind: str                    # "postgres", "mysql"; recorded in the store
    log_format: LogFormat        # the format line, binding class, cell mapping, READER level
    types: TypeMapping
    settings_keys: frozenset     # the Flight config keys it reads (from R7)

    def connect(self, config, *, purpose) -> SourceSession
    def identity(self, config) -> tuple             # (system_id, database_id, extra)
    def preflight(self, config, **options)
    def ensure_capture(self, session, config, *, create: bool) -> CaptureState
    def drop_capture(self, session, config) -> DropResult
    def open_stream(self, config, *, fence, relations=None) -> ChangeStream
    def retention(self, session, config, capture: str, confirmed: Position) -> RetentionStatus
    def current_position(self, session, config) -> Position
    def write_marker(self, session, config, key: str, token) -> None  # since R5
    def chunk_reader(self, session, table, columns, keys, types, **options) -> ChunkReader  # since B1
    def describe(self, session, tables) -> dict     # table -> TableFacts (stable relation id, key, columns)
    def catalog_facts(self, session, relation_ids, *, keys_only=False) -> dict  # since R5
    # Since D2 step 4: backfill's reads, every kind.
    def relation_name(self, session, relation_id) -> list   # at most one (namespace, name); [] once gone
    def columns(self, session, relation_id) -> list         # (name, type_id, type_modifier, type_text)
    def key(self, session, relation_id) -> list | None
    def row_security_refusal(self, session, table, relation_id, *, named=True) -> str | None
    def primary_position(self, session) -> Position         # backfill's B, before its marker
    # Since D2 step 4: the append snapshot, every kind (one without append_snapshot refuses).
    def append_refusal(self, session, config, relation_id) -> str | None
    def table_refusal(self, session, config, relation_id, columns=None, excluded=()) -> str | None
    def begin_snapshot(self, config, *, label, wait) -> SourceSnapshot
    # Since D2 step 4c: ingest's and bootstrap's reads, every kind.
    def source_binding(self, config) -> tuple               # (log_format.Binding, major) from the stream session
    def label_guard(self, session) -> Guard                 # never raises; Guard(failed=True) withholds
    def live_columns(self, session, relation_id) -> list    # (position, name, type_id, column_count); [] once gone
    def observed_captures(self, session, base, current, epoch, *, extra=(), role=PRIMARY) -> list  # display only
    # Since D2 step 4d: delete-source's reads and drops, every kind.
    def capture_objects(self, session, config) -> dict      # what delete-source decides from (read only)
    def drop_capture_object(self, session, item) -> None    # only delete-source, after its guard
    # Since D2 step 4e: table membership's reads and the type identity report's, every kind.
    def resolve(self, session, namespace, name)             # None, or `found`: core reads only found[0]
    def validate_table(self, session, name, found, **options) -> dict  # or PreflightError with the remedy
    def captured(self, session, capture_set, relation_id) -> bool      # in the capture set (the publication)
    def append_add_refusal(self, session, capture_set, table, found, *, where) -> str | None
    def source_types(self, session, relation_ids) -> dict  # {relation_id: {name: (type_id, type_modifier)}}
    def capture_add_remedy(self, capture_set, table, *, where) -> str  # since 4f: keyed add's "not captured" text
    faults      # property (K2): STOPPED, DRIVER_ERROR, recovery_conflict(exc, session), database_dropped(exc),
                # in_use(exc) (since 4d: a drop refused while a reader holds the object)
    standby     # property: read-replica mode's steps, PostgreSQL only; SourceMismatch without `standby`
    replica     # property (since 4c): ingest's B read and diagnostics, bootstrap's adopted-slot warning;
                # PostgreSQL only, apart from `standby` so backfill and ingest keep their own reach

class SourceSnapshot(Protocol):                      # since D2 step 4
    position: Position                               # the exact cut C
    def attach(self) -> None                         # open the read at the snapshot, then release the hold
    def refusal(self, relation_id, columns=None, excluded=()) -> str | None
    def size(self, relation_id) -> int               # bytes
    def guarded(self, check_session, relation)       # context manager; null without row_security
    def rows(self, columns, namespace, name)         # context manager: a cursor, fetchmany gives text cells
    def batch_timeout(self, seconds) -> None
    def commit(self) -> None
    def close(self) -> None

class ChangeStream(Protocol):                       # since R4
    def check(self, verify, regular) -> None
    def start(self, config, capture: str, position: Position) -> None
    def read(self, timeout: float) -> StreamItem | None
    def acknowledge(self, position: Position) -> None
    def close(self) -> None
    def resume_token(self) -> str | None            # since 0.5.0's types

class StreamItem:                                    # frozen dataclass
    message: LogicalMessage
    payload: bytes | None

class ChunkReader(Protocol):                        # since B1 (backfill seam)
    def read(self, after, limit: int) -> Chunk

class Chunk:                                         # frozen dataclass
    rows: list               # each cell the column's text, or None
    size: int                # text bytes counted against max_chunk_bytes
    capped: bool             # the byte cap stopped it: short, not the table's end
    replay: Position | None  # a standby's replay position read after the chunk; None from a primary
```

**The chunk reader** (since B1): backfill's keyed snapshot reads, in key order. `read` returns at most
`limit` rows after the key values `after` (None: from the start), each chunk in its own transaction on the
session it was given. The reader owns that transaction (its settings come first); the caller owns the
session's lifetime. `table` is (relation id, schema, name); `options` carry the statement timeout, the byte
cap and, on a standby, the generation's persisted replay bound and pin, which the reader checks before the read.
Backfill builds the reader through the adapter's `chunk_reader` (since D2 step 4a), which delegates to
`chunks.KeyedChunks`.

**Backfill's reads and the append snapshot** (since D2 step 4; backfill, the append copy and the standby
copy call them since 4a, through the adapter cli's backfill entry builds). Each PostgreSQL member delegates to the function backfill calls today (`reads`, `snapshot`), so the
SQL text stays byte-identical. `connect`'s purposes are "read" (value formats checked), "chunks" (each read
in its own transaction under its own statement timeout) and "plain" (no checks); any other raises. `columns`' type_id and type_modifier are the kind's
own, read only by its TypeMapping. `primary_position` is the writer's position; `current_position` is the
position for the run's role, which a kind without `standby` may return from both. The snapshot handle has no
slot, snapshot name or transaction id. `begin_snapshot` takes the cut and holds it (PostgreSQL: a temporary
slot with EXPORT_SNAPSHOT), `attach` opens the read and then releases the hold, and `commit` ends the read.
Its `rows` cells are in the text form the kind's TypeMapping casts from. A kind without `append_snapshot`
returns the capability text from the two refusals, and `begin_snapshot` raises SnapshotRefused.
`adapter.standby` is PostgreSQL's read-replica path, outside the frozen surface: `open` (the replication
connection) and `export` are separate steps, so an export that fails leaves the handle for the core's
recovery-conflict check (`session_of`) and its `close`; the replay position is read inside the snapshot
before the export is released.

**The stream** (since R4): ingest's loop drives it. `open_stream` connects without starting; `fence(lsn)`
runs before every status value the stream sends. `check` runs the session checks before streaming: the core's
`verify(show, regular)` and the source's own (PostgreSQL: the negotiated TLS state and the value formats
pgoutput renders with). `start` streams from `position` on the capture object (PostgreSQL: the slot).
`read` returns None when nothing arrived within `timeout`, and raises on a message over `max_event_bytes`.
`acknowledge` sends feedback, never past the core's durable checkpoint. The core closes the stream on every
exit, including a failed check.

**Retention** (since R4): under the lease, before the stream starts, ingest checks the capture object it will
stream from against the durable checkpoint `confirmed`. The adapter returns the capture's positions and status,
or raises `SourceMismatch` when its history is gone, it was invalidated, or it's ahead of the checkpoint
(resync required), and `LeaseBusy` when another reader holds it (the run reports busy). PostgreSQL: the slot
(`sources/postgres/retention.py`), reading a standby's recovery-conflict columns when the heartbeat writer is
external. Ingest calls it as `adapter.retention` (since D2 step 4b), through the adapter cli's ingest entry
builds and passes to `run_once`.

**The message a stream yields.** For formats 2 and 3, `StreamItem.message` is the pgoutput-shaped dict that
`Spool.feed_decoded` reads, and `StreamItem.payload` is the pgoutput bytes. The dict's keys and kinds are
declared once, as `spool2.DECODED_KEYS` and `spool2.DECODED_KINDS`, and a test pins that `feed_decoded` reads
no other key or kind. That shape is the format-2/3 stream contract. A new source's message and payload are
defined with its own format version (MySQL: a later release), not by emitting pgoutput.

**The neutral message** (frozen for 0.5.0, defined in `core/adapter.py`). It's the message a format line other
than PostgreSQL's 2 and 3 reads; no stream produces it yet, and the spool doesn't read it yet. **LogicalMessage**
is one of:
- `Begin(commit, commit_ts_us, txid)`: `commit` is known when Begin is emitted, orders the transaction, is never
  reused, and is strictly greater than the previous transaction's `end`. A source that learns its order only at
  commit buffers the transaction in its adapter.
- `Relation(relation_id, namespace, name, identity, columns)`: `columns` are `(flags, name, type_id, typmod)`. The
  descriptor JSON is `descriptor_json(relation)`, the format-2/3 shape with `oid` set to the relation id, and its
  version is `descriptor_version(relation)`.
- `Change(op, relation_id, old, new, old_kind)`: `old` and `new` are None or a tuple of `Cell(kind, value)`, with
  kinds `value`, `null` and `unchanged`. `old_kind` is `none`, `key` or `full`.
- `Truncate(relation_ids, options)`.
- `Commit(commit, end, commit_ts_us, source_txn=None)`: `source_txn` is the source's transaction id (MySQL: the
  GTID), None for PostgreSQL.
- `Keepalive(position)`.
- `Rename(relation_id, namespace, name)`: a captured table renamed in the stream keeps its id. The adapter maps the
  new name itself and emits nothing for a table it doesn't map; the core records the name and holds the table
  `renamed`. PostgreSQL never emits it.

Positions are uint64s and times microseconds since 2000-01-01 UTC; the types refuse anything else.

**For a kind whose relation ids the core assigns** (not PostgreSQL), `open_stream`'s `relations` is the map
`{(namespace, name): relation_id}` valid at the run's start position. `ChangeStream.resume_token()` returns the
source's resume token when the core closes a unit (MySQL: the executed GTID set), or None (PostgreSQL). A
format whose payload the core encodes from the neutral message yields `StreamItem(message, None)`.

Cells arrive already encoded by the binding, and the spool frames them as they are. Each
message also carries **the bytes its format line digests**. For PostgreSQL that's the pgoutput message: formats
2 and 3 hash it into the transaction digest, store its length, read the old-tuple marker from it, and redact
excluded columns in it. A new format line defines its own digest payload. The spool's entry point is
`Spool.feed_decoded(message, payload)` (since R2); `Spool.feed(wire)` decodes pgoutput and calls it. Since R4
ingest feeds each `StreamItem` to `feed_decoded`.

The payload is **canonical**: reading the same position again yields the same bytes, so a re-read
transaction gets the same digest. A source whose wire isn't (a binlog event carries a server timestamp or a
checksum that can differ on re-read, for example) defines a canonical payload in its format line and
derives it from the decoded message; a conformance case re-reads a transaction and compares digests.

**TypeMapping** (since R3, the core reaches a kind's mapping through `core.adapter.mapping(kind)`,
PostgreSQL until stores record a kind; PostgreSQL's is `sources/postgres/types.py`, and `mapping()`
imports nothing else of the source's code):
- `duck_type(type_id, typmod, revision, key)`;
- `source_type_text(type_id, typmod)`;
- `cast_sql(expr, dtype, revision)`;
- `kept(old, new)`: the widenings the mirror keeps;
- key canonicalization (for example, a float key's `-0` is `0`);
- `negative_zero` (since D2 step 4g): the kind's text for float -0, or None. Both folds read it: the Python
  fold's `canonical_key` and the SQL fold's float-key CASE, which None omits. PostgreSQL's is `"-0"`;
- its type-mapping revisions, from the numbers core names (`core/adapter.py`: `TEXT_TYPES`, `NATIVE`,
  `TYPE_MAPPINGS`, since 4g).

Mirror and the SQL fold take the mapping from the registry, and core imports `sources/postgres/types.py` only
through kinds.py's factory.

**The store's kind** (since D2 step 4h). Every TypeMapping lookup in core takes the kind the store records
(`protocol_v2.source_kind`), never the running build's.
- The objects that open a store keep it as `.kind`: apply's and backfill's `UnitReader`, and the log
  (`IngestLog2`). It's read with the store's own row and normalized by `kinds.check`, where NULL means
  `postgres`, and there's no default.
- A reader and a log on one store must agree.
- Ingest and backfill refuse (SourceMismatch) when the source adapter's kind isn't the store's.
- `kinds.mapping(kind)` needs a kind: None raises.
- `tests/test_type_mapping_fold.py` finds any core lookup without the store's kind, and
  `tests/test_store_kind_sites.py` drives each site with a test-only kind.

**The outside contract.** For a caller outside the package, these are the frozen 0.4.0 functions that take a kind:
mirror's `canonical_key`, `descriptor_columns`, `kept_dtype`, `reconcile` and `fold`; mirror2's `fold`; sql_fold's
`float_keys`, `fold_sql` and `source_sql`; and sql_path's `decide` and `SqlImages`.
- Each requires `kind` (since 0.6.0): omitting it, or passing None, raises TypeError. Before 0.6.0 that was
  PostgreSQL's mapping (0.5 warned); pass `kind="postgres"` for it.
- `core.adapter.mapping` requires it too.
- A store's NULL `protocol_v2.source_kind` is still PostgreSQL: its opener reads it so.
- Core itself always passes the store's kind.

## Conventions every adapter maps into

These are frozen in the change-log formats and the confirm literals. An adapter converts to them; it never
changes them.

- **Positions** are an orderable uint64 (the frames' `*_lsn` columns), strictly increasing within an epoch,
  plus an opaque resume token the core stores beside the checkpoint.
  - PostgreSQL: the LSN, with no token.
  - MySQL: `(binlog file index << 32) | offset`, valid for one server identity, with the GTID set as the
    token.
  - A reconnect resumes at the same uint64.
- **Position text:** the core renders every source's position as `X/Y` (the high and low 32 bits in hex), in
  confirm literals and inputs. An adapter never shows its own position form there.
- **Relation ids** are a stable uint32 per table, kept across renames and restarts. PostgreSQL: the table's
  OID. Another source assigns and persists its own; it's never a per-session id.
- **Source identity** maps into the store's `source` row (`system_id`, `database_oid`, and so on), whose
  column names stay.
- **Commit timestamps** are microseconds since 2000-01-01 UTC.
- **The replica-identity vocabulary:**
  - the descriptor's identity letter: `f` full, `d` default, `i` index, `n` nothing;
  - the old-tuple kinds: key-only and full old image;
  - UNCHANGED cells.
  A source maps its row images onto these. For MySQL, a FULL row image is `f` with full old images.
- **Cells** are the binding's text, NULL, UNCHANGED (a value the source didn't send) or EXCLUDED, never a
  guess. A delete's old image carries at least the key.

## Contracts (each one a conformance test)

`tests/test_conformance.py` runs each contract against every kind's harness: PostgreSQL
(`tests/conformance_pg.py`) and an in-memory reference adapter (`tests/conformance_memory.py`, a test double
that also serves as a model of every method).
- **The harness:** it drives its source and nothing else. A test the harness can't drive is skipped by its
  capability flags, never by kind.
- **Stream properties:** read through an interpreter over `spool2.DECODED_KEYS`.
- **Formats 2 and 3:** an acceptance test feeds the PostgreSQL items into a real spool.

- A commit's changes come between its Begin and Commit, in commit order; positions never go backwards within
  an epoch.
- A Relation message comes before a relation's first change and before every schema change. Its descriptor
  is deterministic: the same table gives the same JSON.
- `acknowledge` never confirms past the core's durable checkpoint.
- The payload is canonical: re-reading a position yields the same bytes and the same digest.
- A chunk read is consistent within the chunk, and `current_position` is at or before any chunk read after
  it.
- `write_marker` produces a change the stream delivers after every change committed before it.
- Resuming from a position P, in the core's order (`retention` at the durable checkpoint, then `open_stream`
  and `start` at P), either delivers every change committed after P, starting with the first commit after P,
  or raises `HistoryDropped` or `SourceMismatch` before the first change is yielded. A silent skip fails.
  PostgreSQL resumes silently from a slot's confirmed point when asked to start earlier, so its refusal is
  `retention`'s.
- A different server has a different identity (the core's identity check raises `SourceMismatch`).
- Backfill's reads name a table by its relation id until it's dropped, list its columns in order and its
  key, and `primary_position` moves past each commit.
- An append snapshot reads exactly the rows committed before its position, as text cells.
- `standby` is offered only by a kind with the capability; `faults` has K2's shape.

## Errors

They're defined in `cdc_flight/core/errors.py` (since R3), which imports nothing; the modules that
defined them before re-export them.

An adapter raises only the core's error types, or lets an I/O error propagate unchanged:
- `SourceMismatch`;
- `HistoryDropped`;
- `PreflightError`, with an approved refusal text;
- `Blocked`, with a hold code registered in `hold_codes`. A new code and its text are approved like any
  owner-facing string;
- from a chunk reader, `ReadFailed`'s types, each with the text the generation fails with: `ReadRefused`
  (row-level security stopped the read), `SourceChanged` (a column or the table is gone; not a
  `SourceMismatch`), `NotStandby` and `ReplayRegressed`. Backfill fails the generation with exactly that text.
  `ReplayBehind` (a lagging standby) is a retry. From the snapshot copy, `SnapshotRefused` (a `ReadFailed`) and
  `ExportWaiting` (a standby's export waited past its bound: a retry, and not preflight's `WaitingForPrimary`). A recovery conflict, a lost connection or a lost grant
  propagates as the driver raised it, so backfill's conflict retry still classifies it.

## What an adapter may not touch

- An adapter package (`cdc_flight/sources/<kind>/`) imports only `core.*` and its own package.
  - Never a flat module, never another kind's package, and never `duckdb` directly: store access goes
    through core APIs.
  - Its **capability modules** (below) import less: the core's adapter module (types, errors and hold
    codes), `core.errors`, config's helpers, the format binding modules (`core/log/format2`, `format3`) and
    their own package. Never the core's apply, ops, backfill or log-writing modules. They are the contract a
    new source mirrors.
  - Its other modules are the source's commands and plumbing (PostgreSQL's preflight, epoch, standby,
    connect, ca, ssh_tunnel and so on), which may use core APIs.
  - `tests/test_layout.py` enforces this.
- It reads only its own registered config keys (the authority registry checks environment reads).
- It never changes frames, digests, the fold rules, a frozen region, a golden or a pin.

## Capability modules

An adapter is a set of capability modules, one per thing a command asks of the source. For
PostgreSQL, these files live in `src/cdc_flight/sources/postgres/`:
- `stream.py`: open, check, start, read and acknowledge the change stream;
- `retention.py`: the capture's health against the checkpoint;
- `catalog.py`: catalog facts, the current position, a table's live columns, add-table's table
  resolution and validation (with the owner's REPLICA IDENTITY remedies), and the columns' source
  types for the type identity report (`source_types`);
- `marker.py`: the change marker: backfill's generation marker and ingest's heartbeat (the same upsert);
- `slots.py`: slot and standby observation for the operations Dive, and a standby run's B read;
- `session.py`: a run's regular connection, the source's preflight, the source label's guard, and the
  run's role;
- `chunks.py`: backfill's keyed chunk reads (the protocol's `chunk_reader`), with the row-level security
  guard and, on a standby, the replay readings around each chunk;
- `reads.py`: backfill's source reads (since B2): its checked sessions, a table's relation, published
  columns, key and row-security refusal, and a primary's current position. It is kept apart from `session.py`
  and `catalog.py`, which import preflight, so a backfill reaches no preflight write;
- `snapshot.py`: the append snapshot copy's source side (since B3). This covers:
  - the start's source checks;
  - the exported slot, on a primary under a cancel timer, on a standby under the cancel, then
    `pg_cancel_backend`, then `pg_terminate_backend`;
  - the import (one REPEATABLE READ, read-only transaction, the snapshot set first);
  - the rows cursor and each batch's timeout.

  There is no resume: an interrupted copy fails its generation;
- `faults.py`: the driver errors the core's except chains name (`STOPPED`, `DRIVER_ERROR`), and the
  recovery-conflict and dropped-database predicates;
- `capture.py`: create and drop the managed streaming slot for preflight, standby capture,
  or a new epoch. Each caller sets its own timeout. Creation checks the slot with a bounded
  read-only peek using the configured publication. The peek stops at the primary's insert
  position or the standby's replay position and does not advance the slot. For the recognized
  concurrent-DDL decoding error, the caller's new slot is dropped and creation is tried again,
  with up to three attempts total. The classifier requires SQLSTATE `XX000` and the matching
  catalog error text. PG13 uses `for relid`; PG14–18 use `for relation OID`. Other errors
  propagate. `tests/test_capture_paths.py` and `tests/test_decode_wedge.py` pin these paths
  and the error handling. It also reads whether a table is in the publication, and writes the owner's
  ALTER PUBLICATION statement, for add-table;
- `append_add.py`: append add-table's source checks (the protocol's `append_add_refusal`, since 4e): a key,
  a unique index that can be one, the append checks with the REPLICA IDENTITY FULL and publication
  remedies, then the publication. Core keeps the registry's checks. It is a module of its own so only
  table-membership and `cdc-flight-tables` reach it;
- `capture_objects.py`: delete-source's reads of the capture objects (the slots, the publication
  and the heartbeat table, and whether this role may drop them) and their drops. Core
  `delete_source` decides what is ours to drop and is the only caller of the adapter's
  `drop_capture_object`, whose PostgreSQL member is the only caller of `drop_object` (since 4d). It is kept
  apart from `capture.py`, which preflight, ingest, epoch and table-membership import, so those
  commands never reach these drops;
- and the type mapping, `types.py`.

The adapter class (`sources/postgres/adapter.py`) is the composite that satisfies the protocol. It only
delegates. Core moves onto it one capability at a time (D2 step 4): backfill since 4a, ingest's retention
check since 4b, ingest, its backend and bootstrap (preflight's and ingest's entry) since 4c,
delete-source since 4d, and table-membership and `cdc-flight-tables` since 4e; the other
commands still import the capability modules they use. `PostgresAdapter.pgoutput` (the format-2 binding
verify's extension inventory) is PostgreSQL only and outside the protocol. A run's role (`role_of`, from the
configured heartbeat writer) is core's, in `core/adapter.py`.

- **A command never imports the composite.** The authority scan follows imports, including function-level
  ones, so an import of the composite would put every capability's writes in the command's reach (backfill
  would reach slot creation). A command reaches it only through the adapter factory, by member (below).
- A test pins which commands reach the adapter module (backfill and ingest, which build one, and preflight,
  which shares ingest's entry function), and the authority
  registry pins each command's reach and write sites.
- A new source keeps the same split. Any future dispatch between source kinds must keep
  its imports visible to the authority scan, which rejects computed imports.

**The adapter factory** (`Kind.adapter` in `core/kinds.py`) is the one path to a kind's adapter. Core
moves onto it one capability at a time. The authority scan (`tests/authority_scan.py`) counts its
reach by the members a command uses, never by the whole class:
- **The factory's import is no edge from kinds.py.** A factory is a bare import and `return Class()`.
- **Building an adapter** (`adapter = kind.adapter()`, only in a cli ENTRY function) reaches the
  adapter module's module-level imports. That's every import outside a member's body.
- **Each use of `adapter.X` or `<expr>.adapter.X`** reaches member X's imports in every registered
  kind's class, with `self.Y` inside a member counting as Y. An adapter class has no base.
- **An adapter travels only as `adapter`:** a parameter `adapter`, a keyword `adapter=adapter`, or
  `<obj>.adapter = adapter`. Any other move fails the scan:
  - another name;
  - a positional argument;
  - `return` or `yield`;
  - `getattr`, `setattr` or `vars`;
  - a container.

  Only kinds.py names an adapter module or class.
- **Nothing outside the registry names a registry factory** (`_postgres_adapter`), and no code
  spells `'adapter'` as a string (docstrings aside). A string would let `getattr`, `vars`,
  `operator.attrgetter` or a subscript build an adapter the scan can't see.
- **kinds.py itself is held to these rules,** except for the `Kind.adapter` field,
  `Kind(adapter=<factory>)` and the factories' bodies.
- **Every member core uses is defined on every registered class.** A kind without the capability
  refuses, or returns None, through the member.

## The layout

- **`cdc_flight/core/`:** `log`, `apply`, `backfill`, `actions`, `ops` and `runtime`, plus
  `adapter.py`, `errors.py`, and the store-kind guard in `kinds.py`.
  - A core module's import closure, including function-level imports, may reach PostgreSQL
    only through the allowed capability modules. Core imports those modules by name.
  - A computed import (`importlib`) in core is a test failure, because the closure can't follow it.
- **`cdc_flight/sources/postgres/`:** the capability modules, and the PostgreSQL modules moved whole:
  - `epoch`, `ca` (was `pg_ca`), `connect` (was `pg_connect`), `pgoutput`, `positions`, `preflight`,
    `rds_global_ca`, `replication`, `row_security`, `source_label`, `standby` and `text_settings`
    (`type_identity` moved to `core/apply/` in the 0.5.0 module cleanup; its old path is an alias);
  - `ssh_tunnel`, which is PostgreSQL transport: it imports `psycopg2` and the CA module.
- **Flat (`cdc_flight/*.py`):** a pinned set, each with its reason in `tests/test_layout.py`:
  - `cli` and `run_logs`, which deployed stubs import by name;
  - the redaction chain;
  - the run loops and mixed modules still waiting on a seam;
  - the four modules the notifier build embeds by flat name.
- **Aliases.** Each moved module left a shim at its old path. It replaces itself in `sys.modules` with the
  moved module, so both names give one module object.
  - Code and tests import the new path. No test reads a shim's file in place of the code: `srcscan`
    skips shims.
  - The names a deployed stub imports (`pg_ca`, `ssh_tunnel`, `drop_mode` and `deletes_mode`) keep their
    shims permanently.
  - So do the names the frozen copies in `tests/reference` import. Those copies are never edited.
- **Logger names.** A moved module that names its logger after itself keeps its pre-0.4.0 name, because
  `run_logs` persists the logger name in `cdc_ops`.

## The source kind

- **Where it's recorded:** `protocol_v2.source_kind` is a nullable field guarded by `core/kinds.py`.
- **What 0.4.0 writes:** PostgreSQL stores keep NULL. NULL, a store without the column, and
  an explicit `'postgres'` value all identify PostgreSQL.
- **How openers read it:** every opener reads the kind beside its `min_reader` gate, without naming the
  column, because a store from before 0.4.0 lacks it until its ingest adds it under the ingest lease.
- **Any other kind is refused** before the command can write to the store. The guard validates
  PostgreSQL stores. Production calls the PostgreSQL capabilities directly.
- **A future source** writes its kind and raises `min_reader` for its first store, as described
  under [Formats](#formats). This lets older builds refuse the store before writing to it.

## Formats

- **PostgreSQL** keeps change-log formats 2 and 3 exactly ([log-format.md](log-format.md)).
- **A new source** gets its own format line, recorded with the store's source kind:
  - its binding (output settings) and cell mapping (text forms);
  - a golden like `tests/fixtures/format3-protocol.json`;
  - a frozen region with its pin.
  MySQL's line, mysql format 1, is drafted in [sources/mysql/log-format.md](sources/mysql/log-format.md).
  Its first store also sets a `min_reader` that every build without source kinds refuses.
- **The fold rules are shared** ([apply.md](apply.md)). A rule for one source only would be a protocol change.

## The refactor's rules

Every PR of the 0.4.0 refactor changes no behaviour for PostgreSQL. It must keep these green and unchanged:
- the format goldens, the differential fold tests and the frozen pins;
- the authority registry (only its `module` fields may move, mechanically) and the budgets;
- the specs and `test_roundtrips`;
- **the SQL-text recorder** (`tests/test_sql_text.py`, fixture `tests/fixtures/sql-text.json`):
  - the exact text of the SQL fold's statements;
  - every DuckDB statement of a store's initialize, ingest appends and apply runs on both folds (hard and
    soft deletes);
  - every statement the PostgreSQL side executes during preflight, recorded at the connection, per
    major version;
  - an append table's start, inserts, a truncate and apply;
  - on a live source (per major, hard and soft deletes): an ingest run, a keyed backfill (start, chunks,
    a delete during catch-up, publish), an apply run and a recover-slot dry run. Both sides are recorded:
    every DuckDB statement, and every PostgreSQL statement including the replication stream's commands.
    These are pinned per connection, because ingest and backfill use several connections and threads.
  Each scenario is pinned as its ordered sequence of statements, so the round trips are pinned too (the
  SQL fold's "same round trips" rule, and the budgets). A PR meant to change no behaviour reproduces it byte
  for byte and statement for statement. A PR that changes SQL on purpose updates the
  fixture (`CDC_SQL_TEXT_UPDATE=1`), and the reviewer reads the diff.

**Existing test assertions and fixtures never change in a refactor PR.** New tests and new test functions
may be added.

## Adding a source (the checklist)

1. **The format line:** the binding, cell mapping, golden and frozen region, reviewed as a protocol change.
2. **The type mapping and casts,** with a round-trip test for every mapped type.
3. **The stream:** positions, relation ids, identity, and `HistoryDropped` on a purged position.
4. **The chunk reader and the marker.**
5. **Preflight and catalog facts,** with approved refusal texts.
6. **The conformance suite** (`tests/test_conformance.py`) passing with the source's harness, which has the
   same interface as `tests/conformance_pg.py` and its capability flags, in its own CI job (a service
   container for the source). Also an acceptance test for its format line, as
   `test_postgres_items_build_units_in_the_spool` is for formats 2 and 3.
7. **Docs:** `docs/sources/<kind>/` setup and limits; STATUS.md.
