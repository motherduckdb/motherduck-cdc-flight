"""The upgrade journal in the owner-only MotherDuck database `cdc_deploy`: each approved
upgrade, what it has attempted, and which process may act on it. Its schema version is
SCHEMA; a tool refuses a journal of another one. No command uses it yet
(dev-docs/installation.md, "The upgrade journal").

The journal says what was attempted, never what is true: decisions read live state.

The claim rows alone can't keep two processes apart: DuckDB detects a conflict by column, so
two transactions that change different columns of one row both commit, and a delete never
conflicts with an update. So every transaction that changes an upgrade's claims
first adds one to the guard of the upgrade's row: of two, one fails.

No clock is shared between clients. Each claim row carries a heartbeat counter; its holder
raises it, and another process of the same upgrade takes it over only after watching it stay
unchanged for TTL_S on its own clock. The holder stops by itself when its last renewal is
TTL_S old. Stored times are the writing client's clock, for a person to read: nothing
compares them with any clock."""

import json
import logging
import threading
import time
import uuid
from contextlib import contextmanager

import duckdb

from cdc_flight.core.apply.attach import LocalStore
from cdc_flight.deploy import deploy_store

SCHEMA = 1
TTL_S = 120
BEAT_S = 30
POLL_S = 5

UPGRADES, EVENTS, CLAIMS = "upgrades", "upgrade_events", "upgrade_claims"
TABLES = {
    UPGRADES: "id VARCHAR PRIMARY KEY, schema_version INTEGER, org_id VARCHAR, region VARCHAR, "
    "actor VARCHAR, target VARCHAR, digest VARCHAR, plan VARCHAR, approvals VARCHAR, "
    "state VARCHAR, guard BIGINT, created_at TIMESTAMPTZ, closed_at TIMESTAMPTZ",
    EVENTS: "upgrade_id VARCHAR, seq BIGINT, component VARCHAR, phase VARCHAR, "
    "command VARCHAR, kind VARCHAR, evidence VARCHAR, holder VARCHAR, token BIGINT, "
    "recorded_at TIMESTAMPTZ, PRIMARY KEY (upgrade_id, seq)",
    CLAIMS: "resource VARCHAR PRIMARY KEY, upgrade_id VARCHAR, holder VARCHAR, token BIGINT, "
    "beat BIGINT",
}
RECORD = ("org_id", "region", "actor", "target", "digest", "plan", "approvals")
KINDS = ("intent", "started", "done", "settled", "stopped")

logger = logging.getLogger("cdc_flight.journal")
# Another client's committed or concurrent write to the same rows.
RACED = (duckdb.TransactionException, duckdb.ConstraintException)


class Refused(Exception):
    """`code`: no_database, unknown_schema, unknown_upgrade, closed, claimed (another open
    upgrade has a resource; `upgrade_id` names it) or held (another process has this one)."""

    def __init__(self, code, upgrade_id=None):
        super().__init__(code if upgrade_id is None else f"{code}: upgrade {upgrade_id}")
        self.code, self.upgrade_id = code, upgrade_id


class Lost(Exception):
    """This process no longer holds its claim, or can't show it does: it must not write."""


def boottime():
    """Seconds on a clock that also counts time the machine was suspended."""
    for name in ("CLOCK_BOOTTIME", "CLOCK_MONOTONIC"):  # Linux, then macOS's
        clock = getattr(time, name, None)
        if clock is not None:
            return time.clock_gettime(clock)
    return time.monotonic()


class Journal:
    """The journal over its own cursor of `con`, so a heartbeat runs while the caller's
    connection is inside a long call."""

    def __init__(self, con, database=deploy_store.DATABASE, *, clock=boottime, sleep=time.sleep):
        self.con = con.cursor()
        self.database = database
        self.clock, self.sleep = clock, sleep
        self.lock = threading.RLock()

    def table(self, name):
        return f"{deploy_store._quoted(self.database)}.main.{name}"

    def rows(self, sql, params=()):
        with self.lock:
            return self.con.execute(sql, list(params)).fetchall()

    def changed(self, sql, params=()):
        return self.rows(sql, params)[0][0]

    @contextmanager
    def transaction(self):
        with self.lock:
            self.con.execute("BEGIN TRANSACTION")
            try:
                yield
                self.con.execute("COMMIT")
            except BaseException:
                try:  # a failed COMMIT or a lost connection has nothing left to roll back
                    self.con.execute("ROLLBACK")
                except Exception:
                    pass
                raise

    def attached(self):
        try:
            with self.lock:  # the heartbeat uses this cursor too
                return deploy_store.Store(self.con, self.database).attach()
        except LocalStore:  # a local store without it (tests)
            return False

    @contextmanager
    def guarded(self, upgrade_id):
        """A transaction that changes the upgrade's claims: only one of two commits."""
        with self.transaction():
            self.con.execute(
                f"UPDATE {self.table(UPGRADES)} SET guard = guard + 1 WHERE id = ?", [upgrade_id]
            )
            yield

    def exists(self):
        """Whether the journal's tables are there; False also without the database. Refuses
        a journal of another schema. Writes nothing."""
        if not self.attached():
            return False
        found = self.rows(
            "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = ?",
            [self.database, UPGRADES],
        )
        if not found:
            return False
        other = f"SELECT 1 FROM {self.table(UPGRADES)} WHERE schema_version IS DISTINCT FROM ?"
        if self.rows(other + " LIMIT 1", [SCHEMA]):
            raise Refused("unknown_schema")
        return True

    def ensure(self):
        """Create the tables. The database must exist: a deploy never creates it."""
        with self.lock:
            if not self.attached():
                raise Refused("no_database")
            self.exists()
            # upgrades last: exists() reads it, so a crash in between leaves no journal.
            for name, columns in reversed(TABLES.items()):
                self.con.execute(f"CREATE TABLE IF NOT EXISTS {self.table(name)} ({columns})")

    def open(self, upgrade_id, record, resources):
        """Record an approved upgrade and claim its resources, in one transaction. `record`:
        RECORD's values (plan and approvals as JSON-able values)."""
        self.ensure()
        holder, sent = uuid.uuid4().hex, self.clock()
        values = [record[name] for name in RECORD]
        values[-2:] = [json.dumps(v, sort_keys=True) for v in values[-2:]]
        try:
            with self.transaction():
                for resource in sorted(set(resources)):
                    found = self.rows(
                        f"SELECT upgrade_id FROM {self.table(CLAIMS)} WHERE resource = ?",
                        [resource],
                    )
                    if found:
                        raise Refused("claimed", found[0][0])
                    self.con.execute(
                        f"INSERT INTO {self.table(CLAIMS)} (resource, upgrade_id, holder, token, beat) "
                        "VALUES (?, ?, ?, 1, 0)",
                        [resource, upgrade_id, holder],
                    )
                self.con.execute(
                    f"INSERT INTO {self.table(UPGRADES)} (id, schema_version, {', '.join(RECORD)}, "
                    "state, guard, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', 0, "
                    "current_timestamp)",
                    [upgrade_id, SCHEMA, *values],
                )
        except RACED:
            raise Refused("held") from None
        return Claim(self, upgrade_id, holder, 1, len(set(resources)), sent)

    def upgrade(self, upgrade_id):
        """The upgrade's row (plan and approvals decoded), or None. Call exists() first."""
        names = ("id", "schema_version", *RECORD, "state")
        found = self.rows(
            f"SELECT {', '.join(names)} FROM {self.table(UPGRADES)} WHERE id = ?", [upgrade_id]
        )
        if not found:
            return None
        row = dict(zip(names, found[0]))
        row["plan"], row["approvals"] = json.loads(row["plan"]), json.loads(row["approvals"])
        return row

    def unfinished(self):
        """[(id, target, released)] of the open upgrades; `released` says every claim was
        given up. It says nothing about a holder being alive. Call exists() first."""
        return self.rows(
            f"SELECT u.id, u.target, count(c.holder) = 0 FROM {self.table(UPGRADES)} u "
            f"LEFT JOIN {self.table(CLAIMS)} c ON c.upgrade_id = u.id WHERE u.state = 'open' "
            "GROUP BY u.id, u.target ORDER BY u.id"
        )

    def _claims(self, upgrade_id):
        return self.rows(
            f"SELECT resource, holder, token, beat FROM {self.table(CLAIMS)} "
            "WHERE upgrade_id = ? ORDER BY resource",
            [upgrade_id],
        )

    def take(self, upgrade_id):
        """Claim an open upgrade's resources again. At once when its last process released
        them; otherwise after watching every heartbeat stay unchanged for TTL_S, refusing
        ("held") as soon as one moves."""
        if not self.exists():
            raise Refused("unknown_upgrade")
        found = self.upgrade(upgrade_id)
        if found is None:
            raise Refused("unknown_upgrade")
        if found["state"] != "open":
            raise Refused("closed", upgrade_id)
        seen = self._claims(upgrade_id)
        if any(holder is not None for _, holder, _, _ in seen):
            until = self.clock() + TTL_S
            while (left := until - self.clock()) > 0:
                self.sleep(min(POLL_S, left))
                if self._claims(upgrade_id) != seen:
                    raise Refused("held", upgrade_id)
        holder, sent = uuid.uuid4().hex, self.clock()
        token = 1 + max((row[2] for row in seen), default=0)
        try:
            with self.guarded(upgrade_id):
                for resource, old, old_token, beat in seen:
                    if not self.changed(
                        f"UPDATE {self.table(CLAIMS)} SET holder = ?, token = ?, beat = 0 "
                        "WHERE resource = ? AND upgrade_id = ? AND holder IS NOT DISTINCT FROM ? "
                        "AND token = ? AND beat = ?",
                        [holder, token, resource, upgrade_id, old, old_token, beat],
                    ):
                        raise Refused("held", upgrade_id)
        except RACED:
            raise Refused("held", upgrade_id) from None
        return Claim(self, upgrade_id, holder, token, len(seen), sent)

    def events(self, upgrade_id):
        """The upgrade's events in order, as dicts (evidence decoded)."""
        names = ("upgrade_id", "seq", "component", "phase", "command", "kind", "evidence")
        found = self.rows(
            f"SELECT {', '.join(names)}, CAST(recorded_at AS VARCHAR) FROM {self.table(EVENTS)} "
            "WHERE upgrade_id = ? ORDER BY seq",
            [upgrade_id],
        )
        out = [dict(zip((*names, "recorded_at"), row)) for row in found]
        for event in out:
            event["evidence"] = json.loads(event["evidence"])
        return out

    def open_intents(self, resources):
        """The intents on `resources` (a component is its resource), of any upgrade, with no
        later `done` and no `settled` naming them: effects that may still land."""
        names = sorted(set(resources))
        if not names:
            return []
        marks = ", ".join("?" * len(names))
        ids = self.rows(
            f"SELECT DISTINCT upgrade_id FROM {self.table(EVENTS)} "
            f"WHERE component IN ({marks}) ORDER BY upgrade_id",
            names,
        )
        events = [e for (upgrade_id,) in ids for e in self.events(upgrade_id)]
        settled = {
            (e["evidence"]["upgrade_id"], e["evidence"]["seq"])
            for e in events
            if e["kind"] == "settled"
        }
        pending = {}
        for event in events:
            key = tuple(event[k] for k in ("upgrade_id", "component", "phase", "command"))
            if event["kind"] == "intent" and event["component"] in names:
                pending.setdefault(key, []).append(event)
            elif event["kind"] == "done":
                pending.pop(key, None)
        return [
            e
            for found in pending.values()
            for e in found
            if (e["upgrade_id"], e["seq"]) not in settled
        ]


class Claim:
    """This process's hold on an upgrade's resources. Every write goes: record the intent
    (which renews), read the live state, check(), then call."""

    def __init__(self, journal, upgrade_id, holder, token, resources, renewed):
        self.journal = journal
        self.upgrade_id, self.holder, self.token = upgrade_id, holder, token
        self.resources, self.renewed = resources, renewed
        self.lost = False
        self._stop, self._thread = threading.Event(), None

    def _held(self, sql, set_params=()):
        """Run `sql` (an UPDATE or DELETE of the claims, without its WHERE) on this
        process's rows; all of them, or the claim is lost."""
        journal = self.journal
        count = journal.changed(
            f"{sql} WHERE upgrade_id = ? AND holder = ? AND token = ?",
            [*set_params, self.upgrade_id, self.holder, self.token],
        )
        if count != self.resources:
            self.lost = True
            raise Lost(self.upgrade_id)

    def renew(self, event=None):
        """Raise the heartbeat, and record `event` (component, phase, command, kind,
        evidence) in the same transaction."""
        journal = self.journal
        sent = journal.clock()
        try:
            with journal.guarded(self.upgrade_id):
                self._held(f"UPDATE {journal.table(CLAIMS)} SET beat = beat + 1")
                if event is not None:
                    component, phase, command, kind, evidence = event
                    journal.con.execute(
                        f"INSERT INTO {journal.table(EVENTS)} (upgrade_id, seq, component, phase, "
                        "command, kind, evidence, holder, token, recorded_at) "
                        "SELECT ?, coalesce(max(seq), 0) + 1, "
                        "?, ?, ?, ?, ?, ?, ?, current_timestamp "
                        f"FROM {journal.table(EVENTS)} WHERE upgrade_id = ?",
                        [self.upgrade_id, component, phase, command, kind,
                         json.dumps(evidence, sort_keys=True), self.holder, self.token,
                         self.upgrade_id],
                    )  # fmt: skip
        except RACED:
            self.lost = True
            raise Lost(self.upgrade_id) from None
        self.renewed = sent

    def record(self, kind, component, phase, command="", evidence=None):
        if kind not in KINDS:
            raise ValueError(f"unknown journal event kind {kind!r}")
        if kind == "settled" and not {"upgrade_id", "seq"} <= set(evidence or {}):
            raise ValueError("a settled event names the intent's upgrade_id and seq")
        self.renew((component, phase, command, kind, evidence or {}))

    def check(self):
        """Immediately before a write call: raise Lost unless a renewal sent less than TTL_S
        ago succeeded. It can't fence a call already in flight."""
        if self.lost or self.journal.clock() - self.renewed >= TTL_S:
            self.lost = True
            raise Lost(self.upgrade_id)

    def _beat(self, every):
        while not self._stop.wait(every):
            try:
                self.renew()
            except Lost:
                return
            except Exception as exc:  # the next beat retries; check() enforces the deadline
                logger.warning("journal heartbeat failed (%s)", type(exc).__name__)

    def start(self, every=BEAT_S):
        self._thread = threading.Thread(target=self._beat, args=(every,), daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def release(self):
        """A clean stop: the upgrade stays open and its next process takes it at once."""
        self.stop()
        journal = self.journal
        try:
            with journal.guarded(self.upgrade_id):
                self._held(f"UPDATE {journal.table(CLAIMS)} SET holder = NULL")
        except RACED:
            self.lost = True
            raise Lost(self.upgrade_id) from None
        self.lost = True  # given up: check() must not pass

    def close(self, state):
        """Finish or abandon the upgrade and give up its claims, in one transaction."""
        if state not in ("finished", "abandoned"):
            raise ValueError(f"unknown upgrade state {state!r}")
        self.stop()
        journal = self.journal
        try:
            with journal.guarded(self.upgrade_id):
                self._held(f"DELETE FROM {journal.table(CLAIMS)}")
                journal.con.execute(
                    f"UPDATE {journal.table(UPGRADES)} SET state = ?, "
                    "closed_at = current_timestamp WHERE id = ?",
                    [state, self.upgrade_id],
                )
        except RACED:
            self.lost = True
            raise Lost(self.upgrade_id) from None
        self.lost = True
