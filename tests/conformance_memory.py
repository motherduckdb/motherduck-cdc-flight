"""A reference adapter and its harness, for the conformance suite (tests/test_conformance.py).

This is a TEST DOUBLE, not a supported source: nothing ships it, no store is ever created for it,
and the core's kind check (core/kinds.py) refuses its kind. It exists to keep the suite about the
SourceAdapter contract rather than PostgreSQL, and as a small, readable model of every method for
a new source's author.

The source is a list of committed transactions over in-memory tables. Its stream speaks the
format-2/3 message shape (the dicts Spool.feed_decoded reads: spool2.DECODED_KEYS), because that
is the stream contract those formats define; its payload is the message's canonical JSON. A new
source with its own format line defines its own message and payload with that format.

Like PostgreSQL, it resumes silently from its capture's confirmed point when asked to start
earlier, and retention() is what refuses a resume below what the source still has. With
`refuses_at_start` (a harness capability flag) it refuses at start instead, as a source whose
stream knows its history is gone does (MySQL's purged binlog): the contract accepts either.
"""

import json
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from types import SimpleNamespace

from cdc_flight.core.adapter import PRIMARY, Chunk, Position, StreamItem
from cdc_flight.core.errors import HistoryDropped, SourceMismatch

EPOCH_2000_US = 946_684_800_000_000


@dataclass(frozen=True)
class Cell:
    """A cell as the format-2/3 shape carries it: kind "value" (its text), "null", or
    "unchanged" (a value the source didn't send)."""

    kind: str
    value: str | None = None


@dataclass
class Table:
    oid: int
    name: str
    columns: list  # names
    key: list
    identity: str  # "default" (old image: the key) or "full" (old image: every column)
    rows: dict = field(default_factory=dict)  # key tuple -> {column: text}
    dtypes: dict = field(default_factory=dict)  # column -> its type's text


class Source:
    """The in-memory server: its tables, its committed history, its captures."""

    def __init__(self, server_id="memory-1", *, refuses_at_start=False):
        self.server_id = server_id
        self.refuses_at_start = refuses_at_start
        self.tables = {}  # name -> Table
        self.history = []  # [(commit, end, time_us, xid, [message dict])]
        self.next_lsn = 1000
        self.next_oid = 16384
        self.captures = {}  # slot name -> confirmed lsn
        self.active = set()  # slots a stream is reading

    def position(self):
        return self.next_lsn

    def relation_message(self, table):
        relation = dict(oid=table.oid, name=table.name, columns=list(table.columns),
                        key=list(table.key), identity=table.identity)  # fmt: skip
        return dict(kind="relation", relation=relation)

    def commit(self, changes, time_us):
        """Apply one transaction's (op, table, before, after) changes and log it."""
        xid = len(self.history) + 1
        commit = self.next_lsn + 1
        messages = [dict(kind="begin", final_lsn=commit, time=time_us, xid=xid)]
        sent = set()
        for op, table, before, after in changes:
            if table.name not in sent:
                messages.append(self.relation_message(table))
                sent.add(table.name)
            old = None
            if op != "insert":
                cols = table.key if table.identity == "default" else table.columns
                old = [
                    Cell("value", before[c]) if c in cols else Cell("null") for c in table.columns
                ]
            new = None if op == "delete" else [Cell("value", after[c]) for c in table.columns]
            messages.append(dict(kind=op, oid=table.oid, old=old, new=new))
        end = commit + 1
        messages.append(dict(kind="commit", lsn=commit, end=end, time=time_us))
        self.history.append((commit, end, time_us, xid, messages))
        self.next_lsn = end + 1
        return commit


def canonical(message):
    """The payload: the message's canonical JSON (the same message, the same bytes)."""

    def default(value):
        return [value.kind, value.value]

    return json.dumps(message, sort_keys=True, default=default, separators=(",", ":")).encode()


class MemoryStream:
    def __init__(self, source, fence):
        self.source, self.fence, self.queue, self.slot = source, fence, [], None

    def check(self, verify, regular):
        pass

    def start(self, config, capture, position):
        if capture not in self.source.captures:
            raise SourceMismatch("capture is gone")
        if self.source.refuses_at_start and position.lsn < self.source.captures[capture]:
            raise HistoryDropped("the capture no longer has history from that position")
        self.slot = capture
        self.source.active.add(capture)
        # As PostgreSQL: from the later of the requested and the confirmed point.
        start = max(position.lsn, self.source.captures[capture])
        for _, end, _, _, messages in self.source.history:
            if end > start:
                self.queue.extend(StreamItem(m, canonical(m)) for m in messages)

    def read(self, timeout):
        return self.queue.pop(0) if self.queue else None

    def acknowledge(self, position):
        self.fence(position.lsn)
        confirmed = self.source.captures[self.slot]
        self.source.captures[self.slot] = max(confirmed, position.lsn)

    def close(self):
        self.source.active.discard(self.slot)

    def resume_token(self):
        return None


class MemoryAdapter:
    kind = "memory"
    log_format = None
    types = None

    def __init__(self, source):
        self.source = source

    def connect(self, config, *, purpose):
        return self.source

    def identity(self, config):
        return (self.source.server_id, 1, None)

    def current_position(self, session, config):
        return Position(session.position())

    def preflight(self, config, **options):
        return None

    def ensure_capture(self, session, config, *, create):
        if config.slot in session.captures:
            return "present"
        if not create:
            return "missing"
        session.captures[config.slot] = session.position()
        return "created"

    def drop_capture(self, session, config):
        if config.slot not in session.captures:
            return "absent"
        if config.slot in session.active:
            return "busy"
        del session.captures[config.slot]
        return "dropped"

    def open_stream(self, config, *, fence, relations=None):
        return MemoryStream(self.source, fence)

    def retention(self, session, config, capture, confirmed):
        if capture not in session.captures:
            raise SourceMismatch("capture is gone")
        if session.captures[capture] > confirmed.lsn and not session.refuses_at_start:
            raise SourceMismatch("capture history is ahead of the durable checkpoint")
        return dict(confirmed=session.captures[capture])

    def write_marker(self, session, config, key, token):
        table = session.tables["pulse"]
        before = table.rows.get((key,))
        after = dict(id=key, marker=token)
        table.rows[(key,)] = after
        session.commit([("update" if before else "insert", table, before, after)], 0)

    def chunk_reader(self, session, table, columns, keys, types, **options):
        return MemoryChunks(session, table, [c.name for c in columns], keys)

    def describe(self, session, tables):
        found = {}
        for name in tables:
            table = session.tables.get(name.split(".")[-1])
            if table is not None:
                found[name] = dict(relation_id=table.oid, key=table.key, columns=table.columns)
        return found

    def catalog_facts(self, session, relation_ids, *, keys_only=False):
        return {
            t.oid: dict(key=list(t.key)) for t in session.tables.values() if t.oid in relation_ids
        }

    # Ingest's and bootstrap's reads (D2 step 4c) --------------------------------------------------

    def source_binding(self, config):
        """No log format of its own (log_format None): no binding, major 0."""
        return None, 0

    def label_guard(self, session):
        """No connection values to read: always withhold, as a kind may."""
        from cdc_flight.core.ops.source_label import Guard

        return Guard(failed=True)

    def live_columns(self, session, relation_id):
        """(position, name, type_id, column_count); one NULL row with no columns; [] when gone."""
        table = self._table(session, relation_id)
        if table is None:
            return []
        count = len(table.columns)
        return [(i, c, 0, count) for i, c in enumerate(table.columns, 1)] or [(None, None, None, 0)]

    def observed_captures(self, session, base, current, epoch, *, extra=(), role=PRIMARY):
        """No capture objects to show."""
        return []

    # Delete-source's reads and drops (D2 step 4d) -------------------------------------------------

    def capture_objects(self, session, config):
        """No capture objects: nothing to drop, nothing left for the DBA."""
        return dict(
            database="memory", role=None, can_replicate=False, slots={}, publication=[],
            heartbeat=[],
        )  # fmt: skip

    def drop_capture_object(self, session, item):
        raise AssertionError("a memory source has no capture objects to drop")

    def heartbeat_statement(self, heartbeat, source_id, publication=None):
        raise AssertionError("a memory source has no heartbeat table")

    def role_drop_statement(self, role):
        raise AssertionError("a memory source has no database role")

    def heartbeat_job_unschedule(self, source_id):
        raise AssertionError("a memory source has no heartbeat job")

    # Table membership's reads (D2 step 4e) -------------------------------------------------------

    def resolve(self, session, namespace, name):
        table = session.tables.get(name)
        return None if table is None else (table.oid,)

    def validate_table(self, session, name, found, **options):
        table = self._table(session, found[0])
        return dict(oid=found[0], keys=list(table.key))

    def captured(self, session, capture_set, relation_id):
        """Every table is captured."""
        return True

    def append_add_refusal(self, session, capture_set, table, found, *, where):
        keyed = self._table(session, found[0]).key
        return f"{table} has a key: add it keyed, not in append mode" if keyed else None

    def capture_add_remedy(self, capture_set, table, *, where):
        """Never reached: every table is captured."""
        raise AssertionError("a memory source captures every table")

    def source_types(self, session, relation_ids):
        """type_id 0 and type_modifier -1, as in `columns`."""
        return {
            t.oid: {c: (0, -1) for c in t.columns}
            for t in session.tables.values()
            if t.oid in relation_ids
        }

    # Backfill's reads ----------------------------------------------------------------------------

    @staticmethod
    def _table(session, relation_id):
        return next((t for t in session.tables.values() if t.oid == relation_id), None)

    def relation_name(self, session, relation_id):
        table = self._table(session, relation_id)
        return [] if table is None else [("memory", table.name)]

    def columns(self, session, relation_id):
        """type_id 0 and type_modifier -1: this source has no type ids (its mapping is none)."""
        table = self._table(session, relation_id)
        return [(c, 0, -1, table.dtypes.get(c, "text")) for c in table.columns] if table else []

    def key(self, session, relation_id):
        table = self._table(session, relation_id)
        return list(table.key) if table is not None and table.key else None

    def row_security_refusal(self, session, table, relation_id, *, named=True):
        return None  # no row-level security

    def primary_position(self, session):
        return Position(session.position())

    # The append snapshot: a copy of every table's rows at a position -----------------------------

    def append_refusal(self, session, config, relation_id):
        return self.table_refusal(session, config, relation_id)

    def table_refusal(self, session, config, relation_id, columns=None, excluded=()):
        return None if self._table(session, relation_id) is not None else "no longer exists"

    def begin_snapshot(self, config, *, label, wait):
        return MemorySnapshot(self.source)

    @property
    def faults(self):
        return SimpleNamespace(
            STOPPED=(),
            DRIVER_ERROR=(),
            recovery_conflict=lambda exc, session: False,
            database_dropped=lambda exc: False,
            in_use=lambda exc: False,
        )

    @property
    def standby(self):
        raise SourceMismatch("read-replica mode isn't available for a memory source")

    @property
    def replica(self):
        raise SourceMismatch("read-replica mode isn't available for a memory source")

    @property
    def pgoutput(self):
        raise SourceMismatch("the pgoutput binding verify is PostgreSQL's")


class MemorySnapshot:
    """The cut: every table's rows as they were at `position`, read after attach()."""

    def __init__(self, source):
        self.source = source
        self.position = Position(source.position())
        self.held = {t.oid: (t.name, [dict(r) for _, r in sorted(t.rows.items())])
                     for t in source.tables.values()}  # fmt: skip
        self.session = None

    def attach(self):
        self.session = self.source

    def refusal(self, relation_id, columns=None, excluded=()):
        return None if relation_id in self.held else "no longer exists"

    def size(self, relation_id):
        _, rows = self.held[relation_id]
        return sum(len(v.encode()) for row in rows for v in row.values() if v is not None)

    def guarded(self, check_session, relation):
        return nullcontext()

    @contextmanager
    def rows(self, columns, namespace, name):
        (rows,) = [rows for held, rows in self.held.values() if held == name]
        picked = iter([tuple(row.get(c.name) for c in columns) for row in rows])

        class Cursor:
            @staticmethod
            def fetchmany(n):
                return [r for _, r in zip(range(n), picked)]

        yield Cursor()

    def batch_timeout(self, seconds):
        pass

    def commit(self):
        self.held = {}

    def close(self):
        pass


class MemoryChunks:
    def __init__(self, source, relation, columns, keys):
        self.source, self.columns, self.keys = source, columns, keys
        self.table = source.tables[relation[2]]

    def read(self, after, limit):
        rows = sorted(self.table.rows.items())
        if after is not None:
            rows = [(k, r) for k, r in rows if k > tuple(after)]
        picked = [tuple(r[c] for c in self.columns) for _, r in rows[:limit]]
        size = sum(len(v.encode()) for row in picked for v in row if v is not None)
        return Chunk(picked, size, False)


class MemoryHarness:
    """The memory source's harness: the same interface as conformance_pg.PostgresHarness."""

    kind = "memory"
    capabilities = frozenset({"rename", "lose_history", "identity_full", "other_server"})

    def __init__(self, *, refuses_at_start=False):
        self.source = Source(refuses_at_start=refuses_at_start)
        if refuses_at_start:
            self.capabilities = self.capabilities | {"refuses_at_start"}
        self.adapter = MemoryAdapter(self.source)
        self.tag = "cdc_conf_memory"
        self.session = self.source
        self.create_table("pulse", [("id", "text"), ("marker", "text")], ["id"])
        self.clock_us = 800_000_000_000_000  # a fixed, increasing source clock

    def config(self, **changes):
        from types import SimpleNamespace

        values = dict(slot=self.tag, publication=self.tag, heartbeat="memory.pulse")
        values.update(changes)
        return SimpleNamespace(**values)

    def qualified(self, table):
        return f"memory.{table}"

    def create_table(self, name, columns, key, *, identity="default"):
        self.source.next_oid += 1
        names = [c for c, _ in columns]
        self.source.tables[name] = Table(
            self.source.next_oid, name, names, list(key), identity, dtypes=dict(columns)
        )
        return self.source.next_oid

    def drop_table(self, name):
        del self.source.tables[name]

    def relation_id(self, name):
        return self.source.tables[name].oid

    def commit(self, *writes):
        self.clock_us += 1_000_000
        changes = []
        for op, name, *rest in writes:
            table = self.source.tables[name]
            if op == "insert":
                (row,) = rest
                row = {c: (None if row.get(c) is None else str(row[c])) for c in table.columns}
                table.rows[tuple(row[k] for k in table.key)] = row
                changes.append((op, table, None, row))
            else:
                where = {k: str(v) for k, v in rest[0].items()}
                key = tuple(where[k] for k in table.key)
                before = table.rows[key]
                if op == "update":
                    after = {**before, **{k: str(v) for k, v in rest[1].items()}}
                    table.rows[key] = after
                else:
                    after = None
                    del table.rows[key]
                changes.append((op, table, before, after))
        self.source.commit(changes, self.clock_us)
        return self.clock_us

    def rename(self, old, new):
        table = self.source.tables.pop(old)
        table.name = new
        self.source.tables[new] = table

    def add_column(self, table, name, dtype):
        target = self.source.tables[table]
        target.columns.append(name)
        target.dtypes[name] = dtype
        for row in target.rows.values():
            row[name] = None

    def capture(self):
        return self.adapter.ensure_capture(self.session, self.config(), create=True)

    def chunk_session(self):
        return self.source

    def lose_history(self, position):
        self.source.captures[self.tag] = max(self.source.captures[self.tag], position.lsn)

    def confirmed(self):
        return Position(self.source.captures[self.tag])

    def open(self, position):
        stream = self.adapter.open_stream(self.config(), fence=lambda lsn: None)
        try:
            stream.start(self.config(), self.tag, position)
        except BaseException:
            stream.close()  # a refused start leaves no open stream
            raise
        return stream

    def other_server(self):
        return MemoryAdapter(Source(server_id="memory-2"))

    def close(self):
        pass
