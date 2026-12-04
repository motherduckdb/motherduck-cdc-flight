"""Small representation hooks for the single pipelined ingest loop."""

import json
import logging

import pyarrow.compute as pc

from cdc_flight.core import kinds
from cdc_flight.core.log.format2 import COMMIT, OUTPUT_SETTINGS, UnitComplete
from cdc_flight.core.log.format2 import Chunk as Chunk2
from cdc_flight.core.log.ingest_log import SourceMismatch
from cdc_flight.core.log.spool2 import Spool as Spool2
from cdc_flight.core.log.unit_progress import Progress
from cdc_flight.sources.postgres.preflight import query

logger = logging.getLogger(__name__)


class Backend2:
    def __init__(self, log):
        self.log = log
        # Column exclusion for this run (setup_exclusions): starting sets, a durable open
        # unit's recorded changes, the catalog check, and configured lists to record.
        self.exclusions, self.recorded, self.verify = {}, {}, None
        self.pending_configured, self.widened = [], set()
        self.configuring = {}
        # "Current as of" (ops): the last COMMIT frame's commit_ts_us per unit, from this
        # run's durable chunks, and (epoch, end, ts) of the last unit made durable (ts None
        # when its last commit was durable before this run). Memory only, no statement.
        self._unit_commit_ts = {}
        self.durable_through = None

    def recover(self):
        recovery = self.log.recovery()
        if recovery.confirmed_end != self.log.acquired_lsn or recovery.epoch != self.log.epoch:
            raise SourceMismatch("spool anchor differs from the leased stream start")
        self.durable_frames = (
            {recovery.open_anchor: sum(c.count for c in recovery.prefix)}
            if recovery.open_anchor is not None
            else {}
        )
        return recovery

    def cut_format3(self, recovery, fault=None):
        """The automatic format-3 cutover (dev-docs/log-format.md, format 3), under the
        lease, after recovery and before any stream: when the store is format 2, no
        durable open unit is pending (a format-2 prefix completes in format 2) and every
        command that opens the log runs FORMAT3 (releases.format3_ready). Returns the
        recovery the run streams from: format 3's after a cut, else the one given."""
        from cdc_flight.core.ops.releases import format3_ready, format3_waiting

        if self.log.config.format_version == 3 or recovery.open_anchor is not None:
            return recovery
        rows = [
            dict(zip("cgn", r))
            for r in self.log.execute(
                "SELECT command,keyless_guard,not_deployed_by FROM {s}releases"
            ).fetchall()
        ]
        if not format3_ready(rows):
            logger.info(
                "format-3 cutover waits for: %s (below release level 5, or not recorded)",
                ", ".join(format3_waiting(rows)),
            )
            return recovery
        cut = self.log.cut_to_format3(fault)
        logger.warning("format-3 cutover: the change log is format 3 from %s", cut)
        return self.recover()

    def setup_exclusions(self, recovery, regular):
        """Column exclusion for this run (format 3; exclusion.py): each table's starting set
        and the live catalog check. A configured list activates only once every log reader
        runs EXCLUSION (exclusion.exclusion_ready) and only at a unit start; once active it
        always applies, whatever the levels. A durable open unit replays its recorded sets."""
        from cdc_flight.core.apply import exclusion as ex

        log = self.log
        self.exclusions, self.recorded, self.verify = {}, {}, None
        self.configuring = {}
        # This run's holds only: a widened table is held again below from its registry
        # flag, which the "Change excluded columns" action clears.
        log.exclusion_holds = frozenset()
        if log.config.format_version != 3:
            return
        # From the registration read this run already made: no statement when no table
        # has an exclusion list (the steady state of most sources).
        rows = [
            (r["relation_id"], r["excluded_columns"], r["exclusion_baseline"], r["key_columns"])
            for r in log.registry()
            if r.get("excluded_columns")
        ]
        self.widened = {r["relation_id"] for r in log.registry() if r.get("exclusion_widened")}
        if not rows:
            return
        with log.transaction():
            ex.ensure_objects(log.execute)  # add-only DDL, before any exclusion write
        history = {}
        for oid, unit, ordinal, names, reason in log.execute(
            "SELECT relation_id,unit_start_lsn,frame_ordinal,names,reason FROM "
            "{s}exclusion_changes WHERE epoch=? ORDER BY unit_start_lsn,frame_ordinal",
            [log.epoch],
        ).fetchall():
            history.setdefault(oid, []).append(
                (unit, ordinal, frozenset(json.loads(names)), reason)
            )
        # Once any exclusion has activated on this source (min_reader raised), every list
        # applies whatever the levels, in every epoch: a new epoch starts with no history.
        minimum, source_kind = log.execute(
            f"SELECT min_reader,{kinds.SQL} FROM {{s}}protocol_v2 p WHERE id=1"
        ).fetchone()
        kinds.check(source_kind)
        active = minimum >= ex.EXCLUSION_READER
        releases = [
            dict(zip("cgn", r))
            for r in log.execute(
                "SELECT command,keyless_guard,not_deployed_by FROM {s}releases"
            ).fetchall()
        ]
        ready = ex.exclusion_ready(releases)
        anchor = recovery.open_anchor
        self.states, self.keys = {}, {}
        # Each relation's set at the start of the durable prefix (its first descriptor there).
        prefix_sets, configuring = {}, {}
        for chunk in recovery.prefix if anchor is not None else ():
            for desc in chunk.descriptors:
                if desc.oid not in prefix_sets:
                    gone = getattr(desc, "excluded", ())
                    prefix_sets[desc.oid] = frozenset(desc.names[i] for i in gone)
        for oid, listed, baseline, keys in rows:
            listed = json.loads(listed)
            state = ex.Exclusion(
                frozenset(listed["names"]),
                frozenset(listed["attnums"]),
                ex.Baseline.from_json(baseline),
            )
            past = history.get(oid, [])
            if not past and not ready and not active:
                logger.info("exclusion for relation %s waits for release level 6", oid)
                continue
            # An unverified widening stays until the owner's "Change excluded columns" clears
            # the registry flag: every run starts widened and holds again.
            widened = oid in self.widened
            if widened:
                log.exclusion_holds = frozenset(log.exclusion_holds | {oid})
            if anchor is not None:  # replay: the sets recorded for this open unit
                before = [n for u, o, n, _r in past if u < anchor or (u == anchor and o == 0)]
                if not before:
                    if not active:
                        continue  # activates at the next unit start
                    # No history for this open unit (the list changed while it was open):
                    # the durable prefix replays under the set its descriptors recorded, and
                    # the list activates at the first Relation message past it.
                    before = [prefix_sets.get(oid, frozenset())]
                    configuring[oid] = state.names
                start = before[-1]
                self.recorded[oid] = [(o, n) for u, o, n, _r in past if u == anchor and o > 0]
            elif widened:
                # Still every non-key column (the last recorded set, else the first Relation
                # message's check widens it): no new row while nothing grows.
                start = past[-1][2] if past and past[-1][3] == ex.UNVERIFIED else state.names
            else:
                start = state.names
                if not past or past[-1][2] != start:
                    self.pending_configured.append((oid, start))
            self.exclusions[oid] = start
            self.states[oid] = state
            self.keys[oid] = tuple(json.loads(keys or "[]"))

        def verify(oid, relation):
            state = self.states[oid]
            # One statement: the live columns (pgoutput's filter) and relnatts together.
            rows = query(
                regular,
                "SELECT a.attnum,a.attname,a.atttypid,c.relnatts FROM pg_class c "
                "LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT "
                "a.attisdropped AND a.attgenerated='' WHERE c.oid=%s ORDER BY a.attnum",
                [oid],
            )
            relnatts = rows[0][3] if rows else 0
            live = [(a, n, t) for a, n, t, _ in rows if a is not None]
            verdict = ex.verify(
                state,
                [(name, typ) for _flags, name, typ, _mod in relation.columns],
                ([(int(a), n, int(t)) for a, n, t in live], int(relnatts)),
                self.keys[oid],
            )
            registry = None
            if oid in self.widened:
                # Already widened (the registry says so): every non-key column. A row only
                # if that grows (a new column), recorded as the unverified widening it is.
                everything = frozenset(
                    name for _f, name, _t, _m in relation.columns if name not in self.keys[oid]
                )
                return everything, ex.UNVERIFIED, None
            if verdict.reason == ex.UNVERIFIED:
                log.exclusion_holds = frozenset(log.exclusion_holds | {oid})
                self.widened.add(oid)
                registry = (state.to_json(), state.baseline.to_json(), True)
            elif verdict.exclusion is not None:
                self.states[oid] = verdict.exclusion
                registry = (
                    verdict.exclusion.to_json(),
                    verdict.exclusion.baseline.to_json(),
                    False,
                )
            return verdict.excluded, verdict.reason, registry

        self.verify = verify if self.exclusions else None
        # Lists activating past an open unit's prefix (the spool's next Relation message of
        # the relation, or its next unit start).
        self.configuring = configuring

    def verify_session(self, show, regular):
        binding = self.log.config.text_binding
        observed = tuple((name, show(name)) for name in OUTPUT_SETTINGS)
        # Extension inventory is database metadata, not session state. All output
        # GUCs above are read on the actual replication connection.
        extensions = tuple(
            query(regular, "SELECT extname,extversion FROM pg_extension ORDER BY extname")
        )
        major = int(show("server_version_num")) // 10000
        try:
            binding.verify(observed, extensions)
            if major != self.log.config.server_major:
                raise ValueError("server major changed")
        except ValueError:
            self.log.protocol_changed(
                "binding_changed",
                binding.digest.hex(),
                "replication_session_mismatch",
                self.log.acquired_lsn,
            )

    def spool(self, config, keys, heartbeat_oid, marker, recovery):
        from cdc_flight.core.log import format3

        spool = Spool2(
            config,
            keys,
            heartbeat_oid,
            marker,
            # The store's recorded format: its binding's class (format 3's: mapping 2).
            protocol=3 if isinstance(recovery.binding, format3.Binding) else 2,
            exclusions=self.exclusions or None,
            verify=self.verify,
            recorded=self.recorded or None,
            configuring=getattr(self, "configuring", None) or None,
            binding=recovery.binding,
            start_lsn=recovery.confirmed_end,
            unit_config=recovery.unit_config,
            replay=recovery.prefix,
            terminal=recovery.terminal,
        )
        self.log._spool = spool
        # A configured list activating at this run's first unit start (position 0).
        for oid, names in self.pending_configured:
            spool.add_exclusion_event((oid, recovery.confirmed_end, 0, names, "configured", None))
        self.pending_configured = []
        return spool

    def budget(self, item):
        if isinstance(item, Chunk2):
            descriptors = sum(
                len(d.json.encode()) + sum(len(k.encode()) for k in d.keys)
                for d in item.descriptors
            )
            return max(item.bytes, item.table.nbytes) + descriptors, item.count
        # Bounded terminal metadata; COMMIT controls are already charged in chunks.
        return 256, 1

    def counts(self, item):
        # Called only after collect established and fenced this durable result.
        if isinstance(item, Chunk2):
            self.durable_frames[item.unit_start_lsn] = item.first_frame + item.count
            ts = last_commit_ts(item.table)
            if ts is not None:
                self._unit_commit_ts[item.unit_start_lsn] = ts
            return 1, 0
        self.durable_frames.pop(item.unit_start_lsn, None)
        if isinstance(item, UnitComplete):
            ts = self._unit_commit_ts.pop(item.unit_start_lsn, None)
            self.durable_through = (item.epoch, item.end_lsn, ts)
        return 0, item.member_count

    def progress(self, spool):
        if not self.partial(spool):
            return None
        return Progress(
            spool.epoch,
            spool.anchor,
            spool.commit if spool.active else None,
            self.durable_frames.get(spool.anchor, 0),
        )

    def drained(self, items, past=None):
        """Self mode: this run's heartbeat marker closed a unit. External mode (`past`
        = B, the standby's replay position under the lease; design Rule U): a unit
        that ends strictly after B. Replay at B may already show a commit ending at B
        (redo runs before the pointer moves), so `>=` could stop before it is read."""
        if past is not None:
            return any(isinstance(item, UnitComplete) and item.end_lsn > past for item in items)
        return any(isinstance(item, UnitComplete) and item.marker for item in items)

    def partial(self, spool):
        return spool.active or spool.frame_count > 0

    def poll(self, spool):
        return spool.poll()

    def close_at_boundary(self, spool):
        spool.request_close()
        return [] if spool.active else spool.close()


def last_commit_ts(table):
    """The commit_ts_us of a frames table's last COMMIT frame (frames are in order), or
    None. One vectorized pass over two columns already in memory."""
    commits = table.column("commit_ts_us").filter(pc.equal(table.column("record_kind"), COMMIT))
    return commits[len(commits) - 1].as_py() if len(commits) else None
