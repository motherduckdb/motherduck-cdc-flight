"""Bounded format-2 spool, the active ingest path since the format-2 cutover.

Only source I/U/D/T and COMMIT messages produce frames. Session metadata can be
re-sent anywhere without changing charged bytes or retry identities.
"""

import hashlib
import json
import struct
import threading
import time
from dataclasses import asdict

import pyarrow as pa

from cdc_flight.core import adapter as _a
from cdc_flight.core.log import format2 as _f2
from cdc_flight.core.log import format3 as _f3
from cdc_flight.core.log import formats
from cdc_flight.core.log import mysql1 as _m1
from cdc_flight.core.log.format2 import (
    ABSENT,
    COMMIT,
    COMMIT_HEADER,
    EVENT,
    EVENT_HEADER,
    FRAME_SCHEMA,
    NO_OLD,
    OLD_FULL,
    OLD_KEY,
    ORDINAL,
    TEXT,
    ZERO_HASH,
    Binding,
    Chunk,
    Descriptor,
    UnitComplete,
    image,
    key_layout,
    project,
    uint,
    validate_image,
    validate_projection,
)

# The decoded message feed_decoded reads (formats 2 and 3; dev-docs/sources.md): pgoutput's
# shape, with the pgoutput bytes as its payload. Listed once: the conformance suite's stream
# interpreter reads these names, and a test pins that feed_decoded reads no other key or kind.
DECODED_KINDS = (
    "begin", "commit", "relation", "insert", "update", "delete", "truncate", "type", "origin",
)  # fmt: skip
DECODED_KEYS = (
    "kind", "xid", "final_lsn", "time", "lsn", "end", "oid", "old", "new", "relation",
    "relations", "options",
)  # fmt: skip

OP_TAG = {"insert": ord("I"), "update": ord("U"), "delete": ord("D"), "truncate": ord("T")}
TERMINAL_HEADER = struct.Struct("!BH32sIQqIQQ")  # COMMIT_HEADER without its digest field
_FRAME_ROW_TYPE = pa.struct(FRAME_SCHEMA)
# The protocol modules a spool can write: format 2 (production) and format 3 (column
# exclusion; dev-docs/log-format.md, format 3), which no production entry point selects yet.
PROTOCOLS = {2: _f2, 3: _f3}
_NULL = _a.Cell("null")  # an excluded invalid cell's placeholder: EXCLUDED and redacted next


def _small_frame_table(rows):
    """One typed conversion; preserve the full schema when extracting its columns."""
    array = pa.array(rows, type=_FRAME_ROW_TYPE, from_pandas=False)
    if array.null_count:
        raise ValueError("null frame rows are invalid")
    return pa.Table.from_struct_array(array).replace_schema_metadata(FRAME_SCHEMA.metadata)


def _frame_table(rows):
    # One EVENT + COMMIT, or a COMMIT-only empty transaction. Larger chunks keep
    # the column builder; both paths have exactly the same persisted row contract.
    if len(rows) <= 2:
        return _small_frame_table(rows)
    return pa.Table.from_pylist(rows, schema=FRAME_SCHEMA)


_ROW_TYPES = {id(m.FRAME_SCHEMA): pa.struct(m.FRAME_SCHEMA) for m in (_f3, _m1)}


def _frame_table3(rows, schema=_f3.FRAME_SCHEMA):
    """Format 3's frames (and mysql 1's), with format 2's small-chunk path (one typed
    conversion)."""
    if len(rows) <= 2:
        array = pa.array(rows, type=_ROW_TYPES[id(schema)], from_pandas=False)
        if array.null_count:
            raise ValueError("null frame rows are invalid")
        return pa.Table.from_struct_array(array).replace_schema_metadata(schema.metadata)
    return pa.Table.from_pylist(rows, schema=schema)


class Spool:
    def __init__(
        self,
        config,
        key_columns,
        heartbeat_oid,
        marker,
        *,
        binding: Binding,
        start_lsn,
        unit_config=None,
        replay=(),
        terminal=None,
        clock=time.monotonic,
        max_descriptor_bytes=64 * 1024 * 1024,
        protocol=2,
        exclusions=None,
        verify=None,
        recorded=None,
        configuring=None,
        kind="postgres",
    ):
        # `protocol`: the format written, within the source `kind`'s line (formats.FORMATS:
        # PostgreSQL's 2 and 3, mysql's 1). `exclusions` (format 3's rules): {relation id: column
        # names} whose cells are EXCLUDED and redacted before any hash.
        found = formats.FORMATS.get((kind, protocol))  # the format registry, keyed by kind
        if found is None:
            raise ValueError("unsupported change-log format")
        self.f = found
        # Format 3's frames, headers and column exclusion: format 3, and mysql 1 (its rules are
        # format 3's). mysql 1 reads the neutral message (feed_message), PostgreSQL the
        # pgoutput-shaped dict (feed_decoded).
        self.v3 = self.f is not _f2
        self.neutral = self.f is _m1
        self.identities = {}  # mysql 1: relation id -> its identity letter (the encoder's)
        self.txn_renames = []  # mysql 1: this transaction's renames, until its Commit
        self.rename_events = []  # mysql 1: (relation id, namespace, name, from_end, seq)
        if exclusions and not self.v3:
            raise ValueError("column exclusion needs format 3")
        self.exclusions = {oid: frozenset(names) for oid, names in (exclusions or {}).items()}
        # The catalog check at each Relation message of a table with exclusions (format 3;
        # exclusion.verify): verify(oid, relation) -> (excluded names, reason or None).
        self.verify = verify
        # A durable open unit's recorded changes {oid: [(frame_ordinal, names)]}: a replay
        # applies them by position and never re-reads the catalog.
        self.recorded = {
            oid: sorted((int(o), frozenset(n)) for o, n in changes)
            for oid, changes in (recorded or {}).items()
        }
        # Lists that activate in this run past a durable open unit's prefix {oid: names}: at
        # the relation's first Relation message past it, or the next unit start, whichever
        # comes first (recorded as configured).
        self.configuring = {oid: frozenset(n) for oid, n in (configuring or {}).items()}
        # Changes made in this run, for ingest to record durably (exclusion_changes): (oid,
        # unit start, frame ordinal of the relation's next frame, names, reason).
        self.exclusion_events = []
        self.invalid_holds = []  # (oid, column, code, unit start, ordinal, commit): drain_invalid_holds
        self._events_lock = threading.Lock()  # the append worker drains them
        if (verify or recorded) and not self.v3:
            raise ValueError("column exclusion needs format 3")
        if type(binding) is not self.f.Binding:
            raise ValueError("the binding belongs to another change-log format")
        self.config = config
        self.epoch = uint(config.epoch, 32, "epoch")
        self.binding = binding
        if binding.source_id != config.source_id:
            raise ValueError("source binding mismatch")
        self.binding_hash = binding.digest
        self.unit_config = unit_config or self.f.UnitConfig(chunk_bytes=config.chunk_bytes)
        if self.unit_config.mapping_revision != binding.mapping_revision:
            raise ValueError("unit cell mapping revision mismatch")
        self.key_columns = {oid: tuple(keys) for oid, keys in key_columns.items()}
        self.heartbeat_oid, self.marker, self.clock = heartbeat_oid, marker, clock
        self.max_descriptor_bytes = uint(max_descriptor_bytes, 64, "max_descriptor_bytes")
        if not self.max_descriptor_bytes:
            raise ValueError("descriptor memory budget must be positive")
        self.relations, self.cache_bytes = {}, 0
        self.active = False
        self.replay = tuple(replay)
        self.terminal = terminal
        if terminal and (terminal.epoch, terminal.unit_start_lsn, terminal.config_revision) != (
            self.epoch,
            start_lsn,
            self.unit_config.revision,
        ):
            raise ValueError("recorded terminal belongs to another unit/config")
        expected = 0
        for chunk in self.replay:
            if (
                chunk.epoch != self.epoch
                or chunk.unit_start_lsn != start_lsn
                or chunk.first_frame != expected
                or chunk.config_revision != self.unit_config.revision
                or chunk.mapping_revision != binding.mapping_revision
                or chunk.count <= 0
            ):
                raise ValueError("invalid durable prefix or cell mapping revision")
            expected += chunk.count
        self.replay_end, self.replay_index = expected, 0
        self._start_unit(uint(start_lsn, 64, "start_lsn"))

    def _start_unit(self, anchor):
        self.anchor = anchor
        self.unit_header = self.unit_config.header(self.binding_hash, self.epoch, anchor)
        self.chain = hashlib.sha256(self.f.domain("prefix") + self.unit_header).digest()
        self.frame_count = self.event_count = self.members = self.unit_bytes = 0
        self.rows, self.descriptors = [], {}
        self.buffer_bytes = self.descriptor_bytes = 0
        self.force_close = self.marker_seen = False
        self.unit_opened = None
        self.last_end = None
        self._start_chunk()

    def _start_chunk(self):
        self.chunk_first = self.frame_count
        self.chunk_hash = hashlib.sha256(
            self.f.domain("chunk") + self.unit_header + ORDINAL.pack(self.chunk_first)
        )
        self.chunk_events = self.chunk_members = 0

    def _descriptor(self, relation):
        """A pgoutput Relation (formats 2 and 3): its descriptor JSON is the dataclass's."""
        self._describe(
            relation,
            relation.oid,
            lambda: relation.version,
            lambda: json.dumps(asdict(relation), sort_keys=True),
        )

    def _describe(self, relation, oid, version, json_text):
        """Cache a relation's descriptor. `version` and `json_text` are computed only once the
        relation is known to be registered (the order of checks is the contract)."""
        if oid not in self.key_columns:
            raise ValueError("unregistered relation; run preflight before ingest")
        names = tuple(col[1] for col in relation.columns)
        keys = self.key_columns[oid]
        indices = tuple(names.index(k) if k in names else -1 for k in keys)
        fields = (
            oid,
            version(),
            names,
            keys,
            json_text(),
            key_layout(keys),
            relation.namespace,
            relation.name,
            indices,
        )
        if self.v3:
            self._exclusion_step(oid, relation)
            excluded = _f3.excluded_indices(names, self.exclusions.get(oid, ()), indices)
            gone = tuple(names[i] for i in excluded)
            desc = _f3.Descriptor(*fields, excluded, _f3.exclusion_hash(gone))
        else:
            desc = Descriptor(*fields)
        size = len(desc.json.encode()) + sum(len(k.encode()) for k in keys)
        previous = self.relations.get(oid)
        total = self.cache_bytes + size - (previous[2] if previous else 0)
        if total > self.max_descriptor_bytes:
            raise ValueError("Relation cache exceeds descriptor memory budget")
        self.relations[oid] = (desc, indices, size)
        self.cache_bytes = total

    def _exclusion_step(self, oid, relation):
        """The relation's excluded names from this Relation message on: in a durable
        prefix, the recorded set at this position; past it, the catalog check's, and
        within a unit a set only widens (dev-docs/log-format.md, format 3)."""
        current = self.exclusions.get(oid)
        if self.frame_count < self.replay_end:
            changes = [n for o, n in self.recorded.get(oid, ()) if o <= self.frame_count]
            if changes:
                self.exclusions[oid] = changes[-1]
            return
        if oid in self.configuring:
            self._configure(oid)
            current = self.exclusions.get(oid)
        if current is None or self.verify is None:
            return
        names, reason, registry = self.verify(oid, relation)
        widened = frozenset(current) | frozenset(names)
        # A change to record: the set grew, or the registry state changed (a verified step
        # that only moved the baseline, or the first unverified widening). A flagged table
        # that widens further records its own reason (unverified_schema_change).
        if widened != current or registry is not None:
            self.exclusions[oid] = widened
            self.add_exclusion_event(
                (oid, self.anchor, self.frame_count, widened, reason or "verified", registry)
            )

    def _configure(self, oid):
        """A configuring list takes effect here (past the prefix): the relation's set widens
        to it, its descriptor (when described) is re-made, and the change is recorded."""
        names = self.configuring.pop(oid)
        current = frozenset(self.exclusions.get(oid, ()))
        widened = current | names
        if widened == current:
            return
        self.exclusions[oid] = widened
        entry = self.relations.get(oid)
        if entry is not None:
            desc, indices, size = entry
            excluded = _f3.excluded_indices(desc.names, widened, indices)
            gone = tuple(desc.names[i] for i in excluded)
            fields = [getattr(desc, f) for f in _f2.Descriptor.__dataclass_fields__]
            desc = _f3.Descriptor(*fields, excluded, _f3.exclusion_hash(gone))
            self.relations[oid] = (desc, indices, size)
        self.add_exclusion_event((oid, self.anchor, self.frame_count, widened, "configured", None))

    def add_exclusion_event(self, event):
        """(oid, unit start, frame ordinal, names, reason, registry state or None). A later
        change at the same position replaces an earlier one (the set in force there)."""
        with self._events_lock:
            self.exclusion_events = [e for e in self.exclusion_events if e[:3] != event[:3]] + [
                event
            ]

    def drain_exclusion_events(self):
        with self._events_lock:
            out, self.exclusion_events = self.exclusion_events, []
        return out

    def _key(self, desc):
        key = (desc.oid, desc.version, desc.key_hash)
        return key + (desc.exclusion_hash,) if self.v3 else key

    def _keep_descriptor(self, entry):
        desc, _indices, size = entry
        key = self._key(desc)
        if key not in self.descriptors:
            if self.descriptor_bytes + size > self.max_descriptor_bytes:
                # Memory pressure cannot invent a replay-dependent chunk boundary.
                raise ValueError("pending descriptors exceed memory budget")
            self.descriptors[key] = desc
            self.descriptor_bytes += size

    def _add(self, row, header, wire, logical_events):
        charge = ORDINAL.size + len(header) + len(wire)
        if self.transaction_bytes + charge > self.config.max_transaction_bytes:
            raise ValueError("transaction exceeds charged-wire budget")
        out = []
        if self.rows and (
            self.buffer_bytes + charge > self.unit_config.chunk_bytes
            or len(self.rows) + 1 > self.unit_config.chunk_frames
        ):
            out.append(self._flush())
        ordinal = self.frame_count
        row.update(
            unit_start_lsn=self.anchor,
            frame_ordinal=ordinal,
            source_epoch=self.epoch,
            commit_lsn=self.commit,
            commit_ts_us=self.timestamp,
            txid=self.txid,
            wire_length=len(wire),
        )
        self.chunk_hash.update(ORDINAL.pack(ordinal))
        self.chunk_hash.update(header)
        self.chunk_hash.update(wire)
        self.rows.append(row)
        self.frame_count += 1
        self.event_count += logical_events
        self.chunk_events += logical_events
        self.chunk_members += row["record_kind"] == COMMIT
        self.buffer_bytes += charge
        self.unit_bytes += charge
        self.transaction_bytes += charge
        return out

    def feed_decoded(self, msg, wire):
        """One PostgreSQL message, already decoded (`msg`, the pgoutput-shaped dict), with the
        bytes its format line digests, stores the length of and redacts (`wire`: the pgoutput
        message, frozen in formats 2 and 3). The caller has decoded `wire` into `msg`: the
        source's stream (dev-docs/sources.md), or a test helper that decodes and calls this.
        The units and digests are the same either way."""
        if self.neutral:
            raise ValueError("mysql format 1 reads the neutral message (feed_message)")
        if len(wire) > self.config.max_event_bytes:
            raise ValueError("pgoutput message exceeds max_event_bytes")
        kind = msg["kind"]
        if kind == "relation":
            self._descriptor(msg["relation"])
            return []
        if kind in ("type", "origin"):
            return []
        if kind == "begin":
            return self._begin(msg["final_lsn"], msg["time"], msg["xid"])
        if kind not in OP_TAG and kind != "commit":
            raise ValueError("unsupported source message")
        if not self.active:
            raise ValueError("change outside transaction")
        if kind == "commit":
            return self._commit(msg["lsn"], msg["end"], msg["time"], wire)
        if kind == "truncate":
            return self._event(kind, None, None, None, msg["relations"], msg["options"], wire)
        return self._event(kind, msg["oid"], msg["old"], msg["new"], None, None, wire)

    def feed_message(self, message):
        """One neutral message (core.adapter; mysql format 1). Its digest payload is the canonical
        record the core encodes from it (core/log/mysql1.py), never the source's bytes."""
        if not self.neutral:
            raise ValueError("the neutral message is mysql format 1's (PostgreSQL: feed_decoded)")
        kind = type(message)
        if kind is _a.Relation:
            self._describe(
                message,
                message.relation_id,
                lambda: _a.descriptor_version(message),
                lambda: _a.descriptor_json(message),
            )
            self.identities[message.relation_id] = message.identity
            return []
        if kind is _a.Keepalive:
            return []
        if kind is _a.Begin:
            return self._begin(message.commit, message.commit_ts_us, message.txid)
        if kind not in (_a.Change, _a.Truncate, _a.Commit, _a.Rename):
            raise ValueError("unsupported source message")
        if not self.active:
            raise ValueError("change outside transaction")
        if kind is _a.Rename:
            # Recorded at its transaction's end (from_end), when the Commit makes it a position.
            self.txn_renames.append((message.relation_id, message.namespace, message.name))
            return []
        if kind is _a.Commit:
            wire = self._record(_m1.encode_commit(message))
            return self._commit(
                message.commit, message.end, message.commit_ts_us, wire, message.source_txn
            )
        if kind is _a.Truncate:
            wire = self._record(_m1.encode_truncate(message))
            return self._event(
                "truncate", None, None, None, message.relation_ids, message.options, wire
            )
        entry = self.relations.get(message.relation_id)
        if entry is None:
            raise ValueError("missing Relation descriptor")
        (old, bad_old), (new, bad_new) = (
            self._settle(entry[0], c) for c in (message.old, message.new)
        )
        if bad_old or bad_new:
            column, code = min(bad_old + bad_new)[1:]
            self._omit(message.relation_id, column, code)
            return []
        if (old, new) != (message.old, message.new):
            message = _a.Change(message.op, message.relation_id, old, new, message.old_kind)
        wire = self._record(_m1.encode_change(message, self.identities[message.relation_id]))
        return self._event(message.op, message.relation_id, old, new, None, None, wire)

    @staticmethod
    def _settle(desc, cells):
        """A change's `invalid` cells, decided under the relation's current exclusion set and
        before anything is hashed, charged or stored: (cells, bad). In an excluded column a
        placeholder (its cell is EXCLUDED and its bytes redacted, so the frame and digests are
        those of any value there); in any other column, keys and old images included, `bad`
        lists (index, column, code) and the change is omitted (_omit)."""
        if cells is None or not any(c.kind == "invalid" for c in cells):
            return cells, []
        if len(cells) != len(desc.names):
            raise ValueError("tuple/descriptor width mismatch")
        excluded = set(desc.excluded)
        bad = [
            (i, desc.names[i], c.value)
            for i, c in enumerate(cells)
            if c.kind == "invalid" and i not in excluded
        ]
        return tuple(_NULL if c.kind == "invalid" else c for c in cells), bad

    def _omit(self, oid, column, code):
        """A change with an `invalid` cell in a captured column: nothing of it is recorded,
        hashed, charged or framed, so the log is the wire with that change deleted, and the
        hold row ingest writes from this event is the only evidence of the omission (no digest
        binds it). `column` is the first invalid column in descriptor order, so a replay
        records the same. Past the durable prefix only (`frame_count >= replay_end`, as
        _exclusion_step): a replayed prefix never records it again. `ordinal` is the position
        the change would have had; ingest writes the row in the append whose chunks reach past
        it (`ordinal < reach`), the same strict test, so the two agree on every crash."""
        if self.frame_count < self.replay_end:
            return
        event = (oid, column, code, self.anchor, self.frame_count, self.commit)
        with self._events_lock:
            self.invalid_holds.append(event)

    def drain_invalid_holds(self):
        """The omitted changes' hold events (_omit), oldest first: their own list, never
        exclusion_events (whose per-position dedupe a widening at the same place would use)."""
        with self._events_lock:
            out, self.invalid_holds = self.invalid_holds, []
        return out

    def _record(self, wire):
        if len(wire) > self.config.max_event_bytes:
            raise ValueError("change record exceeds max_event_bytes")
        return wire

    def drain_rename_events(self):
        """mysql 1's renames made durable-ready by their transaction's Commit: (relation id,
        namespace, name, from_end, seq), for ingest to record with the unit that makes it durable."""
        with self._events_lock:
            out, self.rename_events = self.rename_events, []
        return out

    def _begin(self, commit, timestamp, txid):
        if self.active:
            raise ValueError("nested transaction")
        self.active = True
        self.commit, self.timestamp, self.txid = commit, timestamp, txid
        if self.commit < self.anchor or (self.last_end and self.commit < self.last_end):
            raise ValueError("source commit is behind complete boundary")
        if self.unit_opened is None:
            self.unit_opened = self.clock()
        self.ordinal = self.transaction_bytes = 0
        self.txn_renames = []
        self.transaction_hash = hashlib.sha256(
            self.f.domain("transaction")
            + struct.pack(
                "!32sIQqI",
                self.binding_hash,
                self.epoch,
                self.commit,
                self.timestamp,
                self.txid,
            )
        )
        return []

    def _event(self, kind, oid, old_cells, new_cells, relations, options, wire):
        """One INSERT/UPDATE/DELETE (`oid`, the old and new cells) or TRUNCATE (`relations`,
        `options`) frame, with the bytes its format digests."""
        if kind == "truncate":
            old = new = old_key = new_key = None
            oid, version, khash, entry, old_kind = 0, None, ZERO_HASH, None, NO_OLD
            oids = list(relations)
            logical_events = len(oids)
            if any(oid not in self.relations for oid in oids):
                raise ValueError("missing Relation descriptor for TRUNCATE")
        else:
            entry = self.relations.get(oid)
            if entry is None:
                raise ValueError("missing Relation descriptor")
            desc, indices, _size = entry
            for cells in (old_cells, new_cells):
                if cells is not None and len(cells) != len(desc.names):
                    raise ValueError("tuple/descriptor width mismatch")
            if self.v3:
                # Redacted before anything is hashed, charged or stored (format 3's rule).
                old = _f3.image(old_cells, desc.excluded)
                new = _f3.image(new_cells, desc.excluded)
                wire = _f3.redact(wire, desc.excluded)
            else:
                old, new = image(old_cells), image(new_cells)
            old_key, new_key = project(old, indices), project(new, indices)
            # The caller decoded this wire (the source's stream, or a test helper), or the core
            # encoded it (mysql 1), which validated this marker; keep K versus O without a
            # second parser.
            marker = wire[5]
            if marker not in (ord("K"), ord("O"), ord("N")) or (
                (old_cells is None) != (marker == ord("N"))
            ):
                raise ValueError("old tuple marker disagrees with decoded presence")
            old_kind = {ord("K"): OLD_KEY, ord("O"): OLD_FULL}.get(marker, NO_OLD)
            version, khash = desc.version, desc.key_hash
            oids = options = None
            logical_events = 1
            if oid == self.heartbeat_oid and new is not None and "marker" in desc.names:
                i = desc.names.index("marker")
                if new["kinds"][i] == TEXT and new["values"][i] == self.marker:
                    self.marker_seen = self.force_close = True
                if "id" in desc.names:
                    key_i = desc.names.index("id")
                    if new["kinds"][key_i] == TEXT and new["values"][key_i].startswith("backfill:"):
                        # Backfill writes source-owned heartbeat IDs. This close request
                        # is source content, unlike the current run's marker-match flag.
                        self.force_close = True
        common = (
            EVENT,
            self.f.FORMAT_VERSION,
            self.binding_hash,
            self.epoch,
            self.commit,
            self.timestamp,
            self.txid,
            self.ordinal,
            OP_TAG[kind],
            oid,
            bytes.fromhex(version) if version else ZERO_HASH,
            khash,
        )
        if self.v3:
            # Format 3 binds the relation's exclusion hash into the header (ZERO_HASH: none).
            gone = (entry[0].exclusion_hash if entry else None) or ZERO_HASH
            header = _f3.EVENT_HEADER.pack(*common, gone, len(wire))
        else:
            header = EVENT_HEADER.pack(*common, len(wire))
        self.transaction_hash.update(header)
        self.transaction_hash.update(wire)
        row = dict(
            record_kind=EVENT,
            event_ordinal=self.ordinal,
            relation_id=oid,
            schema_name=entry[0].namespace if entry else None,
            table_name=entry[0].table_name if entry else None,
            schema_version=version,
            key_layout_hash=khash.hex() if entry else None,
            op=kind,
            old=old,
            new=new,
            old_key=old_key,
            new_key=new_key,
            old_tuple_kind=old_kind,
            truncate_oids=oids,
            truncate_options=options,
        )
        if self.v3:
            gone = entry[0].exclusion_hash if entry else None
            row["exclusion_hash"] = gone.hex() if gone else None
        out = self._add(row, header, wire, logical_events)
        if entry:
            self._keep_descriptor(entry)
        elif kind == "truncate":
            for truncated_oid in oids:
                self._keep_descriptor(self.relations[truncated_oid])
        self.ordinal += logical_events
        return out

    def _commit(self, lsn, end, time, wire, source_txn=None):
        if lsn != self.commit or end <= self.commit:
            raise ValueError("invalid commit boundary")
        terminal = TERMINAL_HEADER.pack(
            COMMIT,
            self.f.FORMAT_VERSION,
            self.binding_hash,
            self.epoch,
            self.commit,
            self.timestamp,
            self.txid,
            self.ordinal,
            len(wire),
        )
        self.transaction_hash.update(terminal)
        self.transaction_hash.update(wire)
        digest = self.transaction_hash.digest()
        header = COMMIT_HEADER.pack(
            COMMIT,
            self.f.FORMAT_VERSION,
            self.binding_hash,
            self.epoch,
            self.commit,
            self.timestamp,
            self.txid,
            self.ordinal,
            digest,
            len(wire),
        )
        row = dict(
            record_kind=COMMIT,
            # On control rows this stored field is the transaction event count.
            event_ordinal=self.ordinal,
            op="commit",
            old_tuple_kind=NO_OLD,
            end_lsn=end,
            end_ts_us=time,
            transaction_digest=digest.hex(),
        )
        if self.neutral:
            row["source_txn"] = source_txn  # mysql 1: the GTID the digest binds (on COMMIT only)
        out = self._add(row, header, wire, 0)
        self.active = False
        self.members += 1
        self.last_end = end
        if self.txn_renames:
            with self._events_lock:
                self.rename_events.extend(
                    (rid, namespace, name, end, seq)
                    for seq, (rid, namespace, name) in enumerate(self.txn_renames)
                )
            self.txn_renames = []
        due = (
            self.members >= self.unit_config.max_commits
            or self.unit_bytes >= self.unit_config.target_bytes
            or (self.clock() - self.unit_opened) * 1000 >= self.unit_config.max_delay_ms
            or self.force_close
        )
        if self.terminal:
            if self.last_end > self.terminal.end_lsn:
                raise ValueError("replay passed recorded terminal")
            due = self.last_end == self.terminal.end_lsn
        if due and self.frame_count >= self.replay_end:
            out.extend(self.close())
        return out

    def request_close(self):
        self.force_close = True

    def close(self):
        """Close only at a complete source boundary, after the durable prefix matched."""
        if self.active:
            raise ValueError("cannot close inside a source transaction")
        if not self.members:
            return []
        if self.frame_count < self.replay_end:
            self.force_close = True
            return []
        if self.terminal and self.last_end != self.terminal.end_lsn:
            raise ValueError("cannot cut a recorded complete unit")
        out = [self._flush()] if self.rows else []
        digest = hashlib.sha256(
            self.f.domain("terminal")
            + self.unit_header
            + self.chain
            + struct.pack(
                "!5Q",
                self.last_end,
                self.members,
                self.event_count,
                self.frame_count,
                self.unit_bytes,
            )
        ).hexdigest()
        complete = UnitComplete(
            self.epoch,
            self.anchor,
            self.last_end,
            self.members,
            self.event_count,
            self.frame_count,
            self.unit_bytes,
            self.chain.hex(),
            digest,
            self.unit_config.revision,
            self.marker_seen,
        )
        if self.terminal and complete != self.terminal:
            raise ValueError("recorded terminal changed on replay")
        out.append(complete)
        self.replay, self.replay_end, self.replay_index, self.terminal = (), 0, 0, None
        self._start_unit(self.last_end)
        for oid in list(self.configuring):  # the run's first unit past the open one
            self._configure(oid)
        return out

    def poll(self):
        if self.unit_opened is not None and (
            (self.clock() - self.unit_opened) * 1000 >= self.unit_config.max_delay_ms
        ):
            self.force_close = True
            if not self.active:
                return self.close()
        return []

    def _flush(self):
        if not self.rows:
            raise ValueError("cannot flush an empty chunk")
        for row in self.rows:
            if row["record_kind"] == EVENT and row["relation_id"]:
                key = (
                    row["relation_id"],
                    row["schema_version"],
                    bytes.fromhex(row["key_layout_hash"]),
                )
                if self.v3:
                    gone = row["exclusion_hash"]
                    key += (bytes.fromhex(gone) if gone else None,)
                desc = self.descriptors[key]
                for name in ("old", "new"):
                    if self.v3:
                        _f3.validate_image(row[name], len(desc.names), desc.excluded)
                    else:
                        validate_image(row[name], len(desc.names))
                    if row[name] is not None and ABSENT in row[name]["kinds"]:
                        raise ValueError("ABSENT is not a source tuple cell tag")
                for name in ("old_key", "new_key"):
                    validate_image(row[name], len(desc.keys))
                validate_projection(row["old"], row["old_key"], desc.key_indices)
                validate_projection(row["new"], row["new_key"], desc.key_indices)
                if (
                    type(row["old_tuple_kind"]) is not int
                    or row["old_tuple_kind"] not in (NO_OLD, OLD_KEY, OLD_FULL)
                    or ((row["old"] is None) != (row["old_tuple_kind"] == NO_OLD))
                ):
                    raise ValueError("invalid K/O old tuple presence")
        if self.v3:
            for row in self.rows:
                row.setdefault("exclusion_hash", None)
        if self.neutral:
            for row in self.rows:
                row.setdefault("source_txn", None)
        table = (
            _frame_table3(self.rows, self.f.FRAME_SCHEMA) if self.v3 else _frame_table(self.rows)
        )
        digest = self.chunk_hash.digest()
        self.chain = hashlib.sha256(
            self.f.domain("chain")
            + self.chain
            + self.unit_header
            + struct.pack(
                "!5Q",
                self.chunk_first,
                len(self.rows),
                self.chunk_events,
                self.chunk_members,
                self.buffer_bytes,
            )
            + digest
        ).digest()
        chunk = Chunk(
            self.epoch,
            self.anchor,
            self.chunk_first,
            len(self.rows),
            self.chunk_events,
            self.chunk_members,
            digest.hex(),
            self.chain.hex(),
            self.buffer_bytes,
            tuple(self.descriptors.values()),
            self.unit_config.revision,
            self.binding.mapping_revision,
            table,
        )
        if self.replay_index < len(self.replay):
            expected = self.replay[self.replay_index]
            if chunk != expected:
                raise ValueError(f"durable prefix differs at frame {self.chunk_first}")
            self.replay_index += 1
        self.rows, self.descriptors = [], {}
        self.buffer_bytes = self.descriptor_bytes = 0
        self._start_chunk()
        return chunk


def logical_events(rows):
    """Project physical frames to ordered logical table events without COMMIT controls."""
    for row in rows:
        if row["record_kind"] == COMMIT:
            continue
        if row["record_kind"] != EVENT:
            raise ValueError("unknown format-2 frame kind")
        if row["op"] != "truncate":
            yield row
            continue
        for subindex, oid in enumerate(row["truncate_oids"]):
            yield dict(row, relation_id=oid, event_ordinal=row["event_ordinal"] + subindex)
