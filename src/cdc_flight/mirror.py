"""Typed mirror contract: type mapping, schema reconciliation and ordered folding.

Pure functions only; database effects live in apply.py. Values stay lossless
PostgreSQL text until the MERGE casts them, so a cast failure blocks the table
inside the database transaction instead of corrupting a row.
"""

import json
from dataclasses import dataclass, field

RESERVED_PREFIX = "_cdc_"

# Built-in type OIDs. Anything else (enums, domains, arrays, ranges, extension
# types) is kept as its exact text form.
_INTEGER = {20, 21, 23, 26}  # int8, int2, int4, oid
_FLOAT = {700, 701}
_TEXT_EXACT = {25, 1043, 1042, 18, 19, 2950, 1186, 869, 650, 829, 774, 790, 1266}


# PostgreSQL's names for the common source types (format_type), by OID; arrays by their
# element's OID. Only for the text an owner reads (a type hold); never a decision.
_PG_NAMES = {
    16: "boolean", 17: "bytea", 18: '"char"', 20: "bigint", 21: "smallint", 23: "integer",
    25: "text", 26: "oid", 114: "json", 142: "xml", 650: "cidr", 700: "real",
    701: "double precision", 774: "macaddr8", 790: "money", 829: "macaddr", 869: "inet",
    1042: "character", 1043: "character varying", 1082: "date",
    1083: "time without time zone", 1114: "timestamp without time zone",
    1184: "timestamp with time zone", 1186: "interval", 1266: "time with time zone",
    1560: "bit", 1562: "bit varying", 1700: "numeric", 2950: "uuid", 3802: "jsonb",
}  # fmt: skip
_PG_ARRAYS = {
    1000: 16, 1001: 17, 1005: 21, 1007: 23, 1009: 25, 1014: 1042, 1015: 1043, 1016: 20,
    1021: 700, 1022: 701, 1115: 1114, 1182: 1082, 1185: 1184, 1231: 1700, 2951: 2950,
    199: 114, 3807: 3802,
}  # fmt: skip
_PRECISION_TIMES = {1083: "time", 1114: "timestamp", 1184: "timestamp", 1266: "time"}


def source_type_text(type_oid, typmod):
    """A source column's type as PostgreSQL writes it (format_type): `integer`,
    `character varying(10000)`, `numeric(12,2)`, `timestamp(3) with time zone`, an
    array as `text[]`; an unknown type as `oid <n>` (and `typmod <m>`)."""
    if type_oid in _PG_ARRAYS:
        return source_type_text(_PG_ARRAYS[type_oid], typmod) + "[]"
    name = _PG_NAMES.get(type_oid)
    if name is None:
        return f"oid {type_oid}" + (f" typmod {typmod}" if typmod != -1 else "")
    if typmod < 0:
        return name
    if type_oid in (1042, 1043) and typmod >= 4:
        return f"{name}({typmod - 4})"
    if type_oid == 1700 and typmod >= 4:
        # The scale is 11-bit signed (PostgreSQL 15 allows a negative one).
        precision = ((typmod - 4) >> 16) & 0xFFFF
        scale = (((typmod - 4) & 0x7FF) ^ 1024) - 1024
        return f"numeric({precision},{scale})"
    if type_oid in (1560, 1562):
        return f"{name}({typmod})"
    if type_oid in _PRECISION_TIMES:
        zone = name.removeprefix(_PRECISION_TIMES[type_oid])
        return f"{_PRECISION_TIMES[type_oid]}({typmod}){zone}"
    return name


# The type mapping's revisions (dev-docs/design.md, type mapping). A mirror keeps the
# revision its generation was built with (apply_state.type_mapping; NULL is 1), so a new
# release never retypes an existing mirror: only a new generation (a new table, a resync,
# start-from-log) takes revision 2, once every stamped Flight runs NATIVE_TYPES.
TEXT_TYPES, NATIVE = 1, 2
TYPE_MAPPINGS = (TEXT_TYPES, NATIVE)
_UUID, _INTERVAL = 2950, 1186
# Revision 2: one-dimensional arrays of these element types become LISTs. Others (enum,
# domain, range, inet, json, interval, bytea, user types) keep their text form.
_NATIVE_ARRAYS = {
    1000: 16, 1005: 21, 1007: 23, 1016: 20, 1021: 700, 1022: 701, 1009: 25, 1014: 1042,
    1015: 1043, 2951: 2950, 1182: 1082, 1115: 1114, 1185: 1184, 1231: 1700,
}  # fmt: skip


def duck_type(type_oid, typmod, types=TEXT_TYPES, key=False):
    """Map a pgoutput column to the mirror's DuckDB type (DESIGN type table), under the
    mirror's type mapping revision `types`. `key`: the column is in the replica identity;
    under revision 2 only uuid goes native there (one text per value, as the folds'
    text grouping needs); interval and arrays stay text."""
    if types == NATIVE:
        if type_oid == _UUID:
            return "UUID"
        if not key and type_oid == _INTERVAL:
            return "INTERVAL"
        if not key and type_oid in _NATIVE_ARRAYS:
            element = duck_type(_NATIVE_ARRAYS[type_oid], typmod, NATIVE)
            # An unconstrained numeric[] has no exact element type: the whole value stays text.
            if element != "VARCHAR" or _NATIVE_ARRAYS[type_oid] in (25, 1042, 1043):
                return element + "[]"
    elif types != TEXT_TYPES:
        raise ValueError(f"unknown type mapping revision {types!r}")
    if type_oid == 16:
        return "BOOLEAN"
    if type_oid in _INTEGER:
        return "BIGINT"
    if type_oid in _FLOAT:
        return "DOUBLE"
    if type_oid == 1700:
        if typmod >= 4:
            precision = ((typmod - 4) >> 16) & 0xFFFF
            scale = (typmod - 4) & 0xFFFF
            if 1 <= precision <= 38 and 0 <= scale <= precision:
                return f"DECIMAL({precision},{scale})"
        # Unconstrained or out-of-range numeric: exact text, never a lossy decimal.
        return "VARCHAR"
    if type_oid == 1082:
        return "DATE"
    if type_oid == 1083:
        return "TIME"
    if type_oid == 1114:
        return "TIMESTAMP"
    if type_oid == 1184:
        return "TIMESTAMPTZ"
    if type_oid in (114, 3802):
        return "JSON"
    if type_oid == 17:
        return "BLOB"
    return "VARCHAR"


# PostgreSQL's interval output under IntervalStyle=postgres (pinned by the binding and
# every connection's settings): [N year[s]] [N mon[s]] [N day[s]] [±H:MM:SS[.f]], each part
# signed on its own. DuckDB's own cast refuses mixed signs and long hour counts, so revision
# 2 parses it here, keeping months, days and microseconds apart as PostgreSQL stores them.
_INTERVAL_RE = (
    r"^(?:([+-]?\d+) years? ?)?(?:([+-]?\d+) mons? ?)?(?:([+-]?\d+) days? ?)?"
    r"(?:([+-])?(\d+):(\d\d):(\d\d)(?:\.(\d{1,6}))?)?$"
)
_INTERVAL_PARTS = ("y", "mo", "d", "sg", "h", "mi", "se", "f")
# One element of a PostgreSQL array's text form: a quoted element (\-escapes), or a bare
# one, which PostgreSQL never prints with braces, commas, quotes, backslashes or spaces.
_ELEMENT_RE = r'"(?:[^"\\]|\\.)*"|[^,{}"\\\s]+'
_ARRAY_RE = rf"\{{(?:(?:{_ELEMENT_RE})(?:,(?:{_ELEMENT_RE}))*)?\}}"


def _interval_sql(x):
    parts = f"regexp_extract({x}, '{_INTERVAL_RE}', {list(_INTERVAL_PARTS)})"

    def num(part):
        return f"coalesce(nullif(p__iv.{part},'')::HUGEINT,0)"

    micros = (
        f"({num('h')}*3600000000+{num('mi')}*60000000+{num('se')}*1000000"
        f"+coalesce(rpad(nullif(p__iv.f,''),6,'0')::HUGEINT,0))"
    )
    value = (
        f"to_months(({num('y')}*12+{num('mo')})::INTEGER)+to_days({num('d')}::INTEGER)"
        f"+to_microseconds((CASE WHEN p__iv.sg='-' THEN -1 ELSE 1 END*{micros})::BIGINT)"
    )
    return (
        f"CASE WHEN {x} IS NULL THEN NULL "
        f"WHEN {x}='' OR NOT regexp_full_match({x}, '{_INTERVAL_RE}') "
        f"THEN error('not a PostgreSQL interval the mirror can hold: '||left({x},60)||"
        f"'; use the \"Resync\" action with text types') "
        f"ELSE (SELECT {value} FROM (SELECT {parts} AS p__iv)) END"
    )


def _array_sql(x, element):
    each = (
        "CASE WHEN t__a='NULL' THEN NULL WHEN left(t__a,1)='\"' "
        "THEN regexp_replace(t__a[2:-2], '\\\\(.)', '\\1', 'g') ELSE t__a END"
    )
    return (
        f"CASE WHEN {x} IS NULL THEN NULL WHEN NOT regexp_full_match({x}, '{_ARRAY_RE}') "
        f"THEN error('not a one-dimensional array with default bounds: '||left({x},60)||"
        f"'; use the \"Resync\" action with text types') "
        f"ELSE list_transform(list_transform(regexp_extract_all({x}, '{_ELEMENT_RE}'), "
        f"t__a -> {each}), e__a -> {cast_sql('e__a', element)}) END"
    )


def cast_sql(expression, dtype):
    """SQL converting a staged PostgreSQL text value to the mirror type; errors are loud."""
    if dtype == "VARCHAR":
        return expression
    if dtype == "INTERVAL":
        return _interval_sql(expression)
    if dtype.endswith("[]"):
        return _array_sql(expression, dtype[:-2])
    if dtype == "BLOB":
        # bytea_output=hex is checked by preflight; never guess the escape format.
        return (
            f"CASE WHEN {expression} IS NULL THEN NULL WHEN left({expression},2)='\\x' "
            f"THEN from_hex(substr({expression},3)) "
            f"ELSE error('bytea value is not in hex output format') END"
        )
    return f"CAST({expression} AS {dtype})"


@dataclass(frozen=True)
class Column:
    name: str
    dtype: str
    type_oid: int
    typmod: int


def descriptor_columns(descriptor, types=TEXT_TYPES, keys=()):
    """Columns of a stored Relation descriptor (Phase 1 schema_versions JSON), under the
    mirror's type mapping revision; `keys`: the registered key columns."""
    value = json.loads(descriptor) if isinstance(descriptor, str) else descriptor
    return [
        Column(name, duck_type(type_oid, typmod, types, name in keys), type_oid, typmod)
        for _flags, name, type_oid, typmod in value["columns"]
    ]


def kept_dtype(stored, incoming):
    """A mirror column keeps its stored mirror type when that is its source type's
    revision-1 (text) type: a column added by an older build to a revision-2 mirror stays
    VARCHAR, rather than holding as retyped at the next schema step (so does a source
    retype to a natively mapped type, which goes through type_kept as in revision 1)."""
    if stored.dtype != incoming.dtype and stored.dtype == duck_type(
        incoming.type_oid, incoming.typmod
    ):
        return Column(incoming.name, stored.dtype, incoming.type_oid, incoming.typmod)
    return incoming


SCHEMA_CHANGED = "schema_changed"  # reconcile's holds that need an operator
# The release level from which apply retires a dropped column (releases.py stamps it;
# apply.retire_active reads it). Here, so apply needn't import releases.
COLUMN_RETIRE = 3
# The release level from which a new generation's mirror takes native types (type mapping
# revision NATIVE; apply.types_for reads it).
NATIVE_TYPES = 4
# The release level from which every command that opens the change log reads format 3
# (dev-docs/log-format.md, format 3): the gate for a source's cutover (releases.LOG_READERS).
FORMAT3 = 5


class Blocked(Exception):
    """A change that apply must not guess about; the table moves to a held state."""

    def __init__(self, state, reason, commit_lsn=None, *, code):
        # code: the hold's apply_status.hold_code (hold_codes.HOLD_CODES; checked by tests).
        super().__init__(reason)
        self.state, self.reason, self.commit_lsn, self.code = state, reason, commit_lsn, code


_VARCHAR, _TEXT = 1043, 25
_INT_WIDTH = {21: 2, 23: 4, 20: 8}  # int2, int4, int8


def type_kept(old, new):
    """True when `new`'s source type (OID, typmod) holds `old`'s values unchanged: the
    same type, a varchar widening (a longer or unlimited varchar, or text), or a wider
    integer. Anything else under the same mirror type, a USING rewrite included, may
    have changed values; bpchar never widens (its padding
    changes values)."""
    if (old.type_oid, old.typmod) == (new.type_oid, new.typmod):
        return True
    if old.type_oid in _INT_WIDTH and new.type_oid in _INT_WIDTH:
        return _INT_WIDTH[new.type_oid] >= _INT_WIDTH[old.type_oid]
    if old.type_oid != _VARCHAR:
        return False
    if new.type_oid == _TEXT:
        return True
    return new.type_oid == _VARCHAR and (
        new.typmod == -1 or (old.typmod != -1 and new.typmod >= old.typmod)
    )


@dataclass(frozen=True)
class RetiredColumn:
    """A column dropped at the source and kept in the mirror, its values frozen
    (dev-docs/apply.md, dropped columns). `at`: the commit whose schema dropped it; `ts`:
    that commit's time (microseconds since 2000-01-01, PostgreSQL's epoch), None when
    unknown (an entry an earlier build recorded)."""

    column: Column
    at: int
    ts: int | None = None


class MirrorColumns(list):
    """reconcile's result when dropped columns are handled (`retire=`): the mirror's live
    columns (the list itself, as plain reconcile returns), plus
    - `retired`: every retired column after this step (RetiredColumn, in retire order);
    - `in_batch`: names retired by a step of this batch. The fold, the stage and the
      MERGE also carry them, so a cell a pre-drop event of the batch set is written;
    - `readded`: {name: index of the step that re-added it} for retired names back in
      this batch (a fresh ADD COLUMN: the physical column is replaced; fold_batch strips
      the name from the events of earlier steps).
    A plain list where nothing was retired or re-added is equivalent."""

    def __init__(
        self,
        columns,
        retired=(),
        in_batch=(),
        readded=None,
        removed=(),
        renamed=(),
        excluded=(),
        exclusion=None,
    ):
        super().__init__(columns)
        self.retired = tuple(retired)
        self.in_batch = tuple(in_batch)
        self.readded = dict(readded or {})
        # Remove mode: the columns this batch drops from the mirror table (RetiredColumn,
        # for the record); never folded, staged or written.
        self.removed = tuple(removed)
        # An owner's mapping (map-columns): (old, new, step, discards) per rename. The
        # events of earlier steps read `old` as `new`; `discards`: `new` was a retired
        # column, whose physical column is dropped first.
        self.renamed = tuple(renamed)
        # Column exclusion: (name, commit, retired copy) per column this batch drops from
        # the mirror because ingest now excludes it (never folded, staged or written), and
        # the generation's exclusion state after the batch (None: unchanged).
        self.excluded = tuple(excluded)
        self.exclusion = exclusion

    def retired_in_batch(self):
        """The in-batch retired columns still retired (not re-added), as Columns."""
        retired = {r.column.name: r.column for r in self.retired}
        return [retired[name] for name in self.in_batch if name in retired]


# A column the generation excludes back with values (the owner removed it from the list):
# the mirror has no values for it, so only a resync can add it (exclusion's approved texts).
UNEXCLUDED = "column_unexcluded"


@dataclass(frozen=True)
class ExclusionState:
    """A generation's column exclusion (dev-docs/apply.md, excluded columns): `names`, the
    columns it never writes, whatever the frames hold (its snapshot left them out, or apply
    dropped them when ingest began excluding them); `seen`, those of them its frames have
    shown excluded. A name in `names` but not `seen` may still carry values in frames from
    before ingest activated it (ignored); a name in `seen` back with values was removed
    from the list, which needs a resync. `resyncing`: a resync of the table is in progress
    (the hold's text says so; not stored)."""

    names: frozenset = frozenset()
    seen: frozenset = frozenset()
    resyncing: bool = False

    def to_json(self, generation):
        return json.dumps(
            dict(generation_id=generation, names=sorted(self.names), seen=sorted(self.seen)),
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, value, generation):
        """apply_state.excluded_columns, generation-scoped (another generation's: none)."""
        if not value:
            return cls()
        stored = json.loads(value)
        if stored.get("generation_id") != generation:
            return cls()
        return cls(frozenset(stored.get("names", ())), frozenset(stored.get("seen", ())))

    def __bool__(self):
        return bool(self.names)


def unexcluded_hold(name, resyncing):
    if resyncing:
        reason = f"column {name!r} is no longer excluded; a resync is in progress"
    else:
        reason = (
            f"column {name!r} is no longer excluded, and the mirror has no values for it; "
            'use the "Resync" action'
        )
    return Blocked("needs_resync", reason, code="column_unexcluded")


def exclusion_step(columns, state, step, descriptor, commit):
    """One schema step's exclusion (`step`: the names its frames carry as EXCLUDED), before
    reconcile: returns (columns, state, dropped). A live mirror column the step newly
    excludes leaves the mirror (dropped: (name, commit, False)), whatever the
    dropped-columns setting, and so does a retired copy of an excluded name ((name,
    commit, True)): a retired column keeps values. Raises the needs_resync hold for a
    column the generation has seen excluded that comes back with values. reconcile is then
    given `state.names` as `hidden`."""
    value = json.loads(descriptor) if isinstance(descriptor, str) else descriptor
    present = [name for _flags, name, _oid, _mod in value["columns"]]
    back = [name for name in present if name in state.seen and name not in step]
    if back:
        raise unexcluded_hold(back[0], state.resyncing)
    after = ExclusionState(state.names | step, state.seen | step, state.resyncing)
    if columns is None or not step:
        return columns, after, ()
    dropped = tuple((c.name, commit, False) for c in columns if c.name in step)
    previous = columns if isinstance(columns, MirrorColumns) else MirrorColumns(columns)
    retired = [r for r in previous.retired if r.column.name not in step]
    dropped += tuple(
        (r.column.name, commit, True) for r in previous.retired if r.column.name in step
    )
    if not dropped:
        return columns, after, ()
    kept = MirrorColumns(
        [c for c in columns if c.name not in step],
        retired,
        tuple(n for n in previous.in_batch if n not in step),
        {n: i for n, i in previous.readded.items() if n not in step},
        previous.removed,
        previous.renamed,
    )
    return kept, after, dropped


def with_exclusion(columns, dropped, before, after):
    """A batch's columns carrying its exclusion change (MirrorColumns.excluded and
    .exclusion) for the write; unchanged when nothing changed."""
    if not dropped and after == before:
        return columns
    out = columns if isinstance(columns, MirrorColumns) else MirrorColumns(columns or ())
    out.excluded, out.exclusion = tuple(dropped), after
    return out


@dataclass(frozen=True)
class ColumnMap:
    """An owner's answer to an ambiguous step (the table-action map-columns), for one
    schema version: `renames` ((old, new), ...); `drops` ((name, "retire" | "remove" |
    None: the table's mode), ...). Every live column the step loses is in exactly one."""

    renames: tuple = ()
    drops: tuple = ()


def _mapped(lost, incoming, known, keys, mapping, retired_names):
    """Check an owner's mapping against the step it answers; raise Blocked if it doesn't
    fit (the action's dry run runs this same check)."""
    renames, drops = dict(mapping.renames), dict(mapping.drops)
    names = {c.name for c in incoming}
    new = {c.name for c in incoming if c.name not in known}

    def refuse(reason):
        raise Blocked(
            "needs_action", f"the column mapping doesn't fit: {reason}", code=SCHEMA_CHANGED
        )

    lost_names = [c.name for c in lost]
    for name in lost_names:
        if name not in renames and name not in drops:
            refuse(f"column {name!r} is missing and not mapped")
    for name in sorted((set(renames) | set(drops)) - set(lost_names)):
        refuse(f"column {name!r} isn't missing in this schema change")
    if set(renames) & set(drops):
        refuse("a column is both renamed and dropped")
    targets = list(renames.values())
    if len(set(targets)) != len(targets):
        refuse("two columns renamed to one name")
    for old, target in renames.items():
        if old in keys:
            refuse(f'key column {old!r} can\'t be renamed; use the "Resync" action')
        if target not in names or (target not in new and target not in retired_names):
            refuse(f"{target!r} isn't a new column in this schema change")
    for name in drops:
        if name in keys:
            refuse(f'key column {name!r} can\'t be dropped; use the "Resync" action')
    return renames, drops


def _lost_check(columns, kept_names, incoming):
    """The survivors of a drop step keep their relative order in the descriptor."""
    survivors = [c.name for c in columns if c.name in kept_names]
    return [c.name for c in incoming if c.name in kept_names] == survivors


def reconcile(
    columns,
    descriptor,
    keys,
    *,
    retire=None,
    step=0,
    remove=False,
    mapping=None,
    append=False,
    retire_ts=None,
    closed=False,
    types=TEXT_TYPES,
    hidden=frozenset(),
):
    """Return the mirror columns after accepting descriptor, or raise Blocked.

    `columns` is the current mirror column list, or None before the mirror exists.
    Supported: identical columns, and new columns appended. Anything else needs
    an operator: a missing column (drop/rename), a changed mirror type, or a
    changed replica identity.

    `retire` (None: off, the behaviour above): the commit LSN of the step's first event,
    when dropped-column handling is active (the release level, apply_run). Then an
    unambiguous drop (columns lost, no new name in the same step, survivors in order and
    unchanged, no key lost) is accepted: the lost columns are retired, and a retired name
    that reappears in a step that loses nothing is a fresh ADD. Returns MirrorColumns.
    `step`: this step's index in the batch (MirrorColumns.readded). `remove`: the table's
    dropped columns are removed instead (MirrorColumns.removed); a name removed earlier in
    the batch and back is a fresh ADD too. `mapping` (a ColumnMap, with `retire`): the
    owner's answer for this step when it loses a column: a rename keeps the column's
    place and values under the new name, a drop is retired or removed (its mode, else the
    table's); new names that aren't rename targets are additions. `append`: an insert-only
    table (the type hold's text names its other way out). `closed`: dropped-column
    handling exists but isn't active yet (the release level), so a lost column's hold
    says how to get it handled. `types`: the mirror's type mapping revision
    (apply_state.type_mapping); a column keeps a stored revision-1 type (kept_dtype).
    `hidden`: the generation's excluded names (exclusion_step), never mirror columns: left
    out of the step's columns before anything else compares them.
    """
    value = json.loads(descriptor) if isinstance(descriptor, str) else descriptor
    incoming = [c for c in descriptor_columns(value, types, keys) if c.name not in hidden]
    if columns is not None and types != TEXT_TYPES:
        stored = {c.name: c for c in columns}
        incoming = [kept_dtype(stored[c.name], c) if c.name in stored else c for c in incoming]
    names = [column.name for column in incoming]
    if len(set(names)) != len(names):
        raise Blocked(
            "needs_action", "duplicate column names in relation descriptor", code=SCHEMA_CHANGED
        )
    for name in names:
        if name.startswith(RESERVED_PREFIX):
            raise Blocked(
                "needs_action",
                f"source column uses reserved prefix {RESERVED_PREFIX}",
                code=SCHEMA_CHANGED,
            )
    missing_keys = [key for key in keys if key not in names]
    if missing_keys:
        raise Blocked(
            "needs_action", "replica identity column missing from relation", code=SCHEMA_CHANGED
        )
    identity = value["identity"]
    if identity == "n":
        raise Blocked(
            "needs_action", "replica identity NOTHING cannot be applied", code=SCHEMA_CHANGED
        )
    if identity in ("d", "i"):
        flagged = {name for flags, name, _oid, _mod in value["columns"] if flags & 1}
        if flagged != set(keys):
            raise Blocked(
                "needs_action",
                "replica identity columns differ from registered key",
                code=SCHEMA_CHANGED,
            )
    if columns is None:
        return incoming if retire is None else MirrorColumns(incoming)
    by_name = {column.name: column for column in incoming}
    known = {column.name for column in columns}
    lost = [column for column in columns if column.name not in by_name]
    previous = columns if isinstance(columns, MirrorColumns) else MirrorColumns(columns)
    retired_names = {r.column.name for r in previous.retired}
    renames, drops = {}, {}
    if lost and retire is not None and mapping is not None:
        renames, drops = _mapped(lost, incoming, known, keys, mapping, retired_names)
        kept_names = [renames.get(c.name, c.name) for c in columns if c.name not in drops]
        if [c.name for c in incoming if c.name in set(kept_names)] != kept_names:
            raise Blocked(
                "needs_action",
                "the column mapping doesn't fit: the columns kept change order",
                code=SCHEMA_CHANGED,
            )
    elif lost and (
        retire is None
        or any(column.name not in known for column in incoming)  # maybe a rename
        or not _lost_check(columns, known - {c.name for c in lost}, incoming)
    ):
        if closed:
            blocked = Blocked(
                "needs_action",
                f"column {lost[0].name!r} dropped or renamed; it can't be handled automatically "
                "until this source's Flights are redeployed. To fix it, either: (1) redeploy, "
                'then use the "Retry" action; or (2) use the "Resync" action.',
                code=SCHEMA_CHANGED,
            )
        else:
            blocked = Blocked(
                "needs_action",
                f"column {lost[0].name!r} dropped or renamed; use the "
                '"Resolve missing columns" action to say whether it was renamed or dropped, '
                'or the "Resync" action',
                code=SCHEMA_CHANGED,
            )
        # What the hold shows, and what map-columns answers (apply_status.schema_diff).
        blocked.diff = dict(
            # [name, mirror type, PostgreSQL type]: a rename keeps the mirror type and a
            # source type that keeps every value (type_kept).
            missing=[[c.name, c.dtype, source_type_text(c.type_oid, c.typmod)] for c in lost],
            added=[
                [c.name, c.dtype, source_type_text(c.type_oid, c.typmod)]
                for c in incoming
                if c.name not in known
            ],
        )
        raise blocked
    kept, retyped = [], []
    for column in columns:
        if column.name in renames:
            other = by_name[renames[column.name]]
            if other.dtype != column.dtype or not type_kept(column, other):
                raise Blocked(
                    "needs_action",
                    f"the column mapping doesn't fit: renaming {column.name!r} to "
                    f'{other.name!r} changes its type; use the "Resync" action',
                    code=SCHEMA_CHANGED,
                )
            kept.append(other)
            continue
        other = by_name.get(column.name)
        if other is None:
            continue  # retired or removed below (a drop)
        if other.dtype != column.dtype:
            raise Blocked(
                "needs_action", f"column {column.name!r} changed type", code=SCHEMA_CHANGED
            )
        if not type_kept(column, other):
            retyped.append((column, other))
        # A widening is kept as the column's current source type (later checks use it).
        kept.append(other)
    if retyped:
        column, other = retyped[0]
        old = source_type_text(column.type_oid, column.typmod)
        new = source_type_text(other.type_oid, other.typmod)
        way_out = (
            'use the "Resync" action (an exact re-snapshot) or the "Start from log" action'
            if append
            else 'use the "Resync" action'
        )
        # The owner-facing text: the column, its source type before
        # and after, and the two ways out. The Dive matches its "column 'c' changed type".
        blocked = Blocked(
            "needs_action",
            f"column {column.name!r} changed type in PostgreSQL (from {old} to {new}); the "
            "mirror's type in MotherDuck is unchanged. If the change didn't alter any values, "
            'use the "Confirm type change" action (no reload needed), then the "Retry" '
            f"action. If values changed, {way_out}.",
            code="type_changed",
        )
        # Every column the step retyped, for the agent and the Dive (apply_status.schema_diff).
        blocked.diff = dict(
            changed=[
                dict(
                    column=c.name,
                    old=source_type_text(c.type_oid, c.typmod),
                    new=source_type_text(o.type_oid, o.typmod),
                    mirror_type=c.dtype,
                )
                for c, o in retyped
            ]
        )
        raise blocked
    # Mirror order is append-only; the descriptor's relative order is irrelevant.
    targets = set(renames.values())
    added = [c for c in incoming if c.name not in known and c.name not in targets]
    if retire is None:
        return kept + added
    retired = [r for r in previous.retired if r.column.name not in by_name]
    readded = dict(previous.readded)
    gone = {r.column.name for r in (*previous.retired, *previous.removed)}
    for column in added:
        if column.name in gone:
            readded[column.name] = step  # back alone (nothing lost in this step)
    renamed = (
        *previous.renamed,
        *((old, new, step, new in retired_names) for old, new in renames.items()),
    )
    default = "remove" if remove else "retire"
    dropped = [c for c in lost if c.name not in renames]
    removing = [
        RetiredColumn(c, retire, retire_ts)
        for c in dropped
        if (drops.get(c.name) or default) == "remove"
    ]
    removed_names = {r.column.name for r in removing}
    retiring = [RetiredColumn(c, retire, retire_ts) for c in dropped if c.name not in removed_names]
    return MirrorColumns(
        kept + added,
        retired + retiring,
        (*previous.in_batch, *(r.column.name for r in retiring)),
        readded,
        (*previous.removed, *removing),
        renamed,
    )


NEGATIVE_ZERO = "-0"  # PostgreSQL's text for float -0 (any extra_float_digits)


def float_keys(columns, keys):
    """The key columns whose mirror type is DOUBLE (PostgreSQL float4/float8): the fold
    groups them by canonical value (dev-docs/apply.md, float keys)."""
    return frozenset(c.name for c in columns or () if c.name in keys and c.dtype == "DOUBLE")


def canonical_key(name, value, float_names):
    """A key cell's text as the fold groups it: a float key's -0 is 0 (PostgreSQL, its
    unique index and the typed MERGE treat them as equal); every other text, NaN
    included, is itself."""
    return "0" if value == NEGATIVE_ZERO and name in float_names else value


@dataclass
class Image:
    """Latest state of one key after folding events in commit order.

    Absent `values` entries are unknown and must come from the existing mirror
    row; `complete` images can be inserted when the mirror lacks the key.
    """

    op: str  # upsert | delete
    values: dict = field(default_factory=dict)
    complete: bool = False
    commit_lsn: int = 0
    commit_ts_us: int = 0


def fold(state, events, keys, mirror_names, *, float_keys, soft=False):
    """Fold events (already in commit/ordinal order) into per-key images.

    Each event is a dict with commit_lsn, commit_ts_us, op, full_old (the event's
    relation had REPLICA IDENTITY FULL) and payload where payload holds raw old/new
    cells keyed by column name. SQL NULL, unchanged TOAST and a
    column absent from the event's schema version are distinct: absent columns did
    not exist yet and fold to NULL; unchanged cells inherit an earlier image, the
    full old image, or the mirror row. A key change deletes the old key.

    `float_keys` (required; `float_keys(columns, keys)`): float key columns, grouped and
    written by canonical value, so a -0 key and a 0 key are one key (sql_fold.fold_sql
    does the same).

    `soft` (soft-delete mode, dev-docs/apply.md): a delete image keeps the row's last known
    values, an earlier image's in the batch with each cell the FULL old image has replacing
    it (its key always);
    a key change's old key is such a delete image carrying the pre-change values.
    """
    for event in events:
        op = event["op"]
        payload = event["payload"]
        old, new = payload.get("old"), payload.get("new")
        commit = event["commit_lsn"]

        def key_of(image, fallback=None):
            values = []
            for name in keys:
                cell = image.get(name, {"kind": "absent"}) if image else {"kind": "absent"}
                if cell["kind"] == "unchanged" and fallback is not None:
                    cell = fallback.get(name, {"kind": "absent"})
                if cell["kind"] != "value":
                    raise Blocked(
                        "needs_action",
                        f"replica identity cell is {cell['kind']}, not a value",
                        commit,
                        code="key_cell",
                    )
                values.append(canonical_key(name, cell["value"], float_keys))
            return tuple(values)

        if op == "truncate":
            raise Blocked(
                "needs_resync",
                'the source table was truncated; use the "Resync" action',
                commit,
                code="truncate",
            )
        if op == "delete":
            key = key_of(old)
            values = {}
            if soft:
                previous = state.get(key)
                if previous is not None and previous.op == "upsert":
                    values = dict(previous.values)
                for name, cell in (old or {}).items():
                    if name not in keys and not event.get("full_old", False):
                        continue
                    if cell["kind"] in ("value", "null"):
                        values[name] = cell["value"]
                values.update(zip(keys, key))  # the key as it is grouped
            state[key] = Image(
                "delete", values, commit_lsn=commit, commit_ts_us=event["commit_ts_us"]
            )
            continue
        if op not in ("insert", "update") or new is None:
            raise Blocked(
                "needs_action", f"unsupported change {op!r}", commit, code="unsupported_change"
            )
        new_key = key_of(new, fallback=old)
        old_key = key_of(old) if old else new_key
        if op == "insert":
            base = Image("upsert", complete=True)
        else:
            previous = state.get(old_key)
            if previous is None:
                base = Image("upsert")
            elif previous.op == "delete":
                # The source cannot update a deleted row; treat as unknown baseline.
                base = Image("upsert")
            else:
                base = Image("upsert", dict(previous.values), previous.complete)
        values = dict(base.values)
        # A key-only old tuple (identity default/index) carries NULL placeholders for
        # non-key columns; only a FULL old image describes the whole prior row.
        full_old = event.get("full_old", False)
        for image, is_old in ((old, True), (new, False)):
            for name, cell in (image or {}).items():
                if is_old and not full_old and name not in keys:
                    continue
                if cell["kind"] in ("value", "null"):
                    values[name] = cell["value"]
        for name in mirror_names:
            if name not in new:
                # Column did not exist in this schema version. An ADD COLUMN waits
                # for writers of the table, so versions are monotonic per relation.
                values[name] = None
            elif op == "insert" and new[name]["kind"] != "value" and new[name]["kind"] != "null":
                raise Blocked(
                    "needs_action",
                    "insert without a complete new image",
                    commit,
                    code="incomplete_insert",
                )
        for name in float_keys:  # the key is written as it is grouped
            if name in values:
                values[name] = canonical_key(name, values[name], float_keys)
        complete = base.complete or all(name in values for name in mirror_names)
        if old_key != new_key:
            if not complete:
                raise Blocked(
                    "needs_action",
                    "key change with unchanged columns and no full old image",
                    commit,
                    code="key_change_ambiguous",
                )
            before = {}
            if soft:  # the old key's tombstone: its values before the change
                previous = state.get(old_key)
                if previous is not None and previous.op == "upsert":
                    before = dict(previous.values)
                for name, cell in old.items():
                    if (full_old or name in keys) and cell["kind"] in ("value", "null"):
                        before[name] = cell["value"]
                before.update(zip(keys, old_key))
            state[old_key] = Image(
                "delete", before, commit_lsn=commit, commit_ts_us=event["commit_ts_us"]
            )
        state[new_key] = Image("upsert", values, complete, commit, event["commit_ts_us"])
    return state
