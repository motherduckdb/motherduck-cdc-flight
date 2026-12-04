"""Column exclusion at ingest: the registry list, its catalog check and its history
(dev-docs/log-format.md, format 3; the design's strict attnum rule).

A table's configured list is X (excluded names) and E (their attnums), with the last
verified state P (the ordered live attnums, their names and type OIDs, and relnatts). On
every Relation message of a table with exclusions, ingest reads the table's live columns
from the catalog and accepts the step only if (`verify`):
1. the catalog's live list matches the Relation message positionally (names, type OIDs);
2. its attnums are P's minus some, plus attnums above P's relnatts;
3. every attnum in E still exists with its name in P, or is gone (a drop);
4. every name in X present in the catalog sits at an attnum in E or above P's relnatts.
Then E' = (E ∩ live attnums) ∪ {attnum : name in X} and P := the catalog. Anything else
fails closed: every non-key column is excluded from that message on, and the table holds.
"""

import json
from dataclasses import dataclass

from cdc_flight.core.log.format3 import exclusion_hash

# The release level from which every command that opens the change log handles EXCLUDED
# cells (apply folds them), so a configured exclusion may activate (exclusion_ready).
EXCLUSION = 6
# The store's min_reader once any exclusion has activated: an older build (which would
# capture the excluded columns in clear) refuses the store before any write.
EXCLUSION_READER = 4
# The approved hold texts (catalog_checks' reason detail; short form for lists).
UNVERIFIED = "unverified_schema_change"
UNVERIFIED_DETAIL = (
    "the table's columns changed in a way that can't be matched to its excluded columns, "
    'so every column except the key is hidden from then on; use the "Change excluded '
    'columns" action to confirm which columns to exclude, which resyncs the table'
)
UNVERIFIED_SHORT = "excluded columns couldn't be matched after a column change"

# Registry columns (cdc_internal.<source>.tables) and the history, created on first use.
# exclusion_widened: the strict check failed and every non-key column is excluded; it stays
# (each run starts widened and holds) until the owner's "Change excluded columns" clears it.
REGISTRY_COLUMNS = (
    ("excluded_columns", "VARCHAR"),
    ("exclusion_baseline", "VARCHAR"),
    ("exclusion_widened", "BOOLEAN"),
)
CHANGES_DDL = (
    "CREATE TABLE IF NOT EXISTS {s}exclusion_changes (relation_id UINTEGER, epoch UINTEGER, "
    "unit_start_lsn UBIGINT, frame_ordinal UBIGINT, exclusion_hash VARCHAR, names VARCHAR, "
    "reason VARCHAR, recorded_at TIMESTAMPTZ, "
    "PRIMARY KEY(relation_id, epoch, unit_start_lsn, frame_ordinal))"
)
DESCRIPTOR_DDL = (
    "CREATE TABLE IF NOT EXISTS {s}descriptor_exclusions_v3 (epoch UINTEGER, relation_id "
    "UINTEGER, version VARCHAR, key_hash VARCHAR, exclusion_hash VARCHAR, excluded VARCHAR, "
    "PRIMARY KEY(epoch, relation_id, version, key_hash, exclusion_hash))"
)
# configured: the owner's list, first activated; verified: an accepted schema step that
# changed the recorded state (an excluded column dropped or re-added at a new attnum, or the
# baseline alone, e.g. a column added: its row carries the same names); the
# unverified widening to every non-key column. (Under the strict rule an accepted step
# never renames an excluded column: that fails check 3 or 4.)
REASONS = ("configured", "verified", UNVERIFIED)


def ensure_objects(execute):
    """The exclusion objects, add-only (ALTERs and CREATEs before any write that uses
    them: callers run this first in their transaction)."""
    for column, dtype in REGISTRY_COLUMNS:
        execute(f"ALTER TABLE {{s}}tables ADD COLUMN IF NOT EXISTS {column} {dtype}")
    execute(CHANGES_DDL)
    execute(DESCRIPTOR_DDL)


def exclusion_ready(rows):
    """Whether a configured exclusion may activate: every command that opens the log
    records EXCLUSION or later, or is declared not deployed (rows as releases.
    format3_ready's). Consulted only to activate a set: an active one always applies."""
    from cdc_flight.core.ops.releases import LOG_READERS

    by_command = {r["c"]: r for r in rows or ()}
    for command in LOG_READERS:
        row = by_command.get(command)
        if row is None or (row["g"] is None and row["n"] is None):
            return False
        if row["g"] is not None and row["g"] < EXCLUSION:
            return False
    return True


@dataclass(frozen=True)
class Baseline:
    """P: the last verified live columns, in attnum order, and relnatts."""

    attnums: tuple
    names: tuple
    types: tuple
    relnatts: int

    def to_json(self):
        return json.dumps(
            dict(
                attnums=list(self.attnums),
                names=list(self.names),
                types=list(self.types),
                relnatts=self.relnatts,
            ),
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, text):
        value = json.loads(text)
        return cls(
            tuple(value["attnums"]), tuple(value["names"]), tuple(value["types"]), value["relnatts"]
        )


@dataclass(frozen=True)
class Exclusion:
    """A table's configured list: X (names) and E (attnums), and its baseline P."""

    names: frozenset
    attnums: frozenset
    baseline: Baseline

    def to_json(self):
        return json.dumps(
            dict(names=sorted(self.names), attnums=sorted(self.attnums)), sort_keys=True
        )


@dataclass(frozen=True)
class Verdict:
    """verify's answer for one Relation message: the excluded names to apply from it, the
    new state to record (None: unchanged) and the reason (None: no change)."""

    excluded: frozenset
    exclusion: Exclusion | None
    reason: str | None


def verify(exclusion, relation_columns, catalog, keys):
    """The strict check (the module docstring). `relation_columns`: the Relation message's
    [(name, type OID)] in order; `catalog`: (the live [(attnum, name, type OID)] in attnum
    order, relnatts), read after the message; `keys`: the registered key column names."""
    live, relnatts = catalog
    p = exclusion.baseline
    names_now = {name: attnum for attnum, name, _ in live}
    attnums_now = [attnum for attnum, _, _ in live]
    by_attnum = dict(zip(p.attnums, p.names, strict=True))
    ok = [(name, typ) for _, name, typ in live] == list(relation_columns)  # 1
    ok = ok and all(a in p.attnums or a > p.relnatts for a in attnums_now)  # 2
    ok = ok and list(a for a in attnums_now if a in p.attnums) == [
        a for a in p.attnums if a in set(attnums_now)
    ]
    for a in exclusion.attnums:  # 3
        if a in attnums_now and dict((x, n) for x, n, _ in live)[a] != by_attnum.get(a):
            ok = False
    for name in exclusion.names:  # 4
        at = names_now.get(name)
        if at is not None and at not in exclusion.attnums and at <= p.relnatts:
            ok = False
    if not ok:
        everything = frozenset(name for name, _ in relation_columns if name not in keys)
        return Verdict(everything, None, UNVERIFIED)
    kept = {a for a in exclusion.attnums if a in names_now.values()}
    added = {names_now[name] for name in exclusion.names if name in names_now}
    attnums = frozenset(kept | added)
    names_by_attnum = {attnum: name for attnum, name, _ in live}
    excluded = frozenset(names_by_attnum[a] for a in attnums)
    if excluded & set(keys):
        raise ValueError("a key column can't be excluded")
    baseline = Baseline(
        tuple(attnums_now),
        tuple(name for _, name, _ in live),
        tuple(typ for _, _, typ in live),
        relnatts,
    )
    after = Exclusion(exclusion.names, attnums, baseline)
    changed = after != exclusion
    return Verdict(excluded, after if changed else None, "verified" if changed else None)


def changes_row(relation_id, epoch, unit_start_lsn, frame_ordinal, excluded, reason):
    """An exclusion_changes row; its hash only through format 3's primitive."""
    if reason not in REASONS:
        raise ValueError(f"unknown exclusion change reason {reason!r}")
    digest = exclusion_hash(excluded)
    return [
        relation_id,
        epoch,
        unit_start_lsn,
        frame_ordinal,
        digest.hex() if digest else None,
        json.dumps(sorted(excluded)),
        reason,
    ]


CHANGES_INSERT = (
    "INSERT INTO {s}exclusion_changes (relation_id,epoch,unit_start_lsn,frame_ordinal,"
    "exclusion_hash,names,reason,recorded_at) VALUES (?,?,?,?,?,?,?,current_timestamp) "
    # A later change at the same position is the set in force there: the latest wins (rows
    # are written in order), also once an earlier one waited in exclusion_pending.
    "ON CONFLICT DO UPDATE SET exclusion_hash=excluded.exclusion_hash,names=excluded.names,"
    "reason=excluded.reason,recorded_at=excluded.recorded_at"
)


# The owner surface: the "Change excluded columns" action and the "Enable" action's input
# (membership.exclude_columns, membership.add_table). Approved texts.


def configured(names, live, relnatts):
    """The registry state for a list the owner sets: X, E (the attnums of its names now)
    and P (the live columns now)."""
    baseline = Baseline(
        tuple(a for a, _, _ in live),
        tuple(n for _, n, _ in live),
        tuple(t for _, _, t in live),
        relnatts,
    )
    attnums = frozenset(a for a, n, _ in live if n in names)
    return Exclusion(frozenset(names), attnums, baseline)


def parse_names(text):
    """CDC_EXCLUDED_COLUMNS / CDC_EXCLUDE: comma-separated names (blank: none)."""
    names = [n.strip() for n in (text or "").split(",")]
    names = [n for n in names if n]
    if len(set(names)) != len(names):
        raise ValueError("a column is listed twice")
    return tuple(sorted(names))


def digest(names):
    """The confirm literal's short digest of a list (format 3's exclusion hash)."""
    value = exclusion_hash(names)
    return value.hex()[:12] if value else "none"


def confirmation(table, names):
    return f"EXCLUDE COLUMNS {table} {digest(names)}"


def quoted_names(names):
    return ", ".join(f"'{n}'" for n in sorted(names))


def _columns(names):
    return ("column " if len(names) == 1 else "columns ") + quoted_names(names)


def refusal(table, names, live, keys, heartbeat):
    """Why a list can't be set (C1-C3), or None."""
    if table == heartbeat:
        return f"{table} is the source's heartbeat table; its columns can't be excluded"
    present = {n for _, n, _ in live}
    for name in sorted(names):
        if name in keys:
            return f"{table}: '{name}' is a key column, so it can't be excluded"
        if name not in present:
            return f"{table}: the source table has no column '{name}'"
    return None


def preview(table, before, after, *, widened, captured, one_way, waiting, unmanaged):
    """The "Change excluded columns" action's preview (B1-B7), joined with "; "."""
    added, removed = sorted(after - before), sorted(before - after)
    parts = []
    if added:
        own = "its values" if len(added) == 1 else "their values"
        parts.append(
            f'{_columns(added)} will be excluded from the "Ingest" Flight\'s next run '
            f"onward: {own} won't be stored in MotherDuck from then on, and the mirror "
            f"drops {'it' if len(added) == 1 else 'them'}"
        )
        if captured:
            parts.append(
                "values captured before then stay in the change log until compaction drops "
                "those days, after every mirror of the source has applied them, and in any "
                "database history (snapshots, point-in-time restore) until it expires"
            )
        if one_way:
            parts.append(
                "this is one-way for the source: once an exclusion takes effect, older "
                "releases without column exclusion can no longer run this source"
            )
        if waiting:
            parts.append(WAITING)
    if removed:
        parts.append(
            f"{_columns(removed)} will no longer be excluded; the mirror has no values for "
            f"{'it' if len(removed) == 1 else 'them'}, so this starts a resync, which waits "
            'for the "Ingest" Flight\'s next run'
        )
    if widened:
        parts.append(
            "this confirms the excluded columns after a column change that couldn't be "
            "matched, and resyncs the table"
        )
    if unmanaged:
        parts.append(
            f"{table} isn't enabled yet: the list applies before any of its values are captured"
        )
    first = parts[0]
    if not first.startswith(table):
        parts[0] = f"{table}: {first}"
    return "; ".join(parts)


def done(table, after, resync):
    """The action's result (D)."""
    if after:
        own = "are" if len(after) > 1 else "is"
        text = (
            f'{table}: {_columns(after)} {own} excluded from the "Ingest" Flight\'s next run onward'
        )
    else:
        text = f"{table}: no columns are excluded"
    return text + ("; a resync started" if resync else "")


def already(table, names):
    shown = quoted_names(names) if names else "none"
    return f"{table}'s excluded columns are already {shown}"


WAITING = (
    "it takes effect once every Flight that reads the change log runs a release with column "
    "exclusion; until then the columns are still captured"
)


def enable_text(names, waiting=False):
    """The "Enable" action's preview addition (E); `waiting`: below the release level with
    nothing active yet, so ingest still captures them (B4's sentence)."""
    start = f"{_columns(names)} {'are' if len(names) > 1 else 'is'} excluded from the start"
    if waiting:  # not yet: no "never captured" (the waiting sentence says until when)
        return f"{start}; {WAITING}"
    return (
        f"{start}, so {'their values are' if len(names) > 1 else 'its values are'} never captured"
    )


def levels(execute):
    """(active, ready): an exclusion has taken effect on the source (min_reader), and every
    log reader runs EXCLUSION (exclusion_ready)."""
    (min_reader,) = execute("SELECT min_reader FROM {s}protocol_v2 WHERE id=1").fetchone()
    releases = [
        dict(zip("cgn", r))
        for r in execute("SELECT command,keyless_guard,not_deployed_by FROM {s}releases").fetchall()
    ]
    return min_reader >= EXCLUSION_READER, exclusion_ready(releases)
