"""PostgreSQL's type mapping (dev-docs/sources.md, "The interface", TypeMapping): its type OIDs and their
DuckDB mirror types, its text forms and the casts that parse them, the widenings the mirror
keeps, and its float-key canonicalization. Moved from mirror.py in R3 of the 0.4.0 refactor,
unchanged. Core reaches it only through the kind registry's TypeMapping (since D2 step 4g, which
dropped mirror's re-export of these names).
"""

# The type mapping's revisions are core's numbers (core/adapter.py, since D2 step 4g); this
# mapping supports both (PostgresTypes.revisions).
from cdc_flight.core.adapter import NATIVE, TEXT_TYPES, TYPE_MAPPINGS  # noqa: F401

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
        f"lambda t__a: {each}), lambda e__a: {cast_sql('e__a', element)}) END"
    )


_ERA_TYPES = frozenset({"DATE", "TIMESTAMP", "TIMESTAMPTZ"})
_BC_YEAR = r"^(\d+)-"  # the year of "0044-03-15 12:00:00+00 BC"
_BC_REST = r"^\d+(-[^A-Za-z]*) BC$"  # the rest, without " BC" (ISO text has no letters)


def _era_sql(x):
    """PostgreSQL's ISO text ends a BC value with " BC" (after any zone offset), which
    DuckDB's cast ignores (a date) or refuses (a timestamp). DuckDB takes the astronomical
    year instead: Y BC is 1 - Y (1 BC is year 0). Any other text is unchanged."""
    return (
        f"CASE WHEN suffix({x}, ' BC') "
        f"THEN CAST(1 - CAST(regexp_extract({x}, '{_BC_YEAR}', 1) AS BIGINT) AS VARCHAR)"
        f" || regexp_extract({x}, '{_BC_REST}', 1) ELSE {x} END"
    )


def cast_sql(expression, dtype):
    """SQL converting a staged PostgreSQL text value to the mirror type; errors are loud.
    A BC date or timestamp is stored as its astronomical year (dev-docs/apply.md)."""
    if dtype == "VARCHAR":
        return expression
    if dtype in _ERA_TYPES:
        return f"CAST({_era_sql(expression)} AS {dtype})"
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


_VARCHAR, _TEXT = 1043, 25
_INT_WIDTH = {21: 2, 23: 4, 20: 8}  # int2, int4, int8
_INT_ARRAY_WIDTH = {1005: 2, 1007: 4, 1016: 8}  # int2[], int4[], int8[]
# timestamp, timestamptz and time: the typmod is the fractional-second precision. timetz
# and interval are left out until a probe covers them (interval's typmod also packs its
# field range).
_PRECISION_KEPT = frozenset((1114, 1184, 1083))
# Source types whose mirror column already holds PostgreSQL's text form, and whose text a
# retype to text keeps exactly under any session settings (probed): int4[] and text[] (as text
# under type mapping revision 1), numeric (unconstrained, or too wide for DECIMAL) and uuid (as
# text under revision 1). Where the mirror type differs, a retype is a widening instead. Not
# inet: its retype to text adds a host address's mask (192.168.1.5 becomes 192.168.1.5/32).
_TEXT_KEPT = frozenset((1007, 1009, 1700, 2950))


def _precision_kept(old, new):
    """A larger precision, or none (unlimited), of the same time type."""
    return new.typmod == -1 or (old.typmod != -1 and new.typmod >= old.typmod)


def type_kept(old, new):
    """True when `new`'s source type (OID, typmod) holds `old`'s values unchanged: the
    same type, a varchar widening (a longer or unlimited varchar, or text), a wider
    integer or integer array, a larger precision of a timestamp, timestamptz or time, or one
    of _TEXT_KEPT to text or unlimited varchar.
    Anything else under the same mirror type, a USING rewrite included, may have changed
    values; bpchar never widens (its padding changes values)."""
    if (old.type_oid, old.typmod) == (new.type_oid, new.typmod):
        return True
    if old.type_oid in _INT_WIDTH and new.type_oid in _INT_WIDTH:
        return _INT_WIDTH[new.type_oid] >= _INT_WIDTH[old.type_oid]
    if old.type_oid in _INT_ARRAY_WIDTH and new.type_oid in _INT_ARRAY_WIDTH:
        return _INT_ARRAY_WIDTH[new.type_oid] >= _INT_ARRAY_WIDTH[old.type_oid]
    if old.type_oid == new.type_oid and old.type_oid in _PRECISION_KEPT:
        return _precision_kept(old, new)
    if old.type_oid in _TEXT_KEPT and (
        new.type_oid == _TEXT or (new.type_oid == _VARCHAR and new.typmod == -1)
    ):
        return True
    if old.type_oid != _VARCHAR:
        return False
    if new.type_oid == _TEXT:
        return True
    return new.type_oid == _VARCHAR and (
        new.typmod == -1 or (old.typmod != -1 and new.typmod >= old.typmod)
    )


_NUMERIC, _DATE, _TIMESTAMP = 1700, 1082, 1114
# The digits an integer type needs before the point (int2, int4, int8).
_INT_DIGITS = {21: 5, 23: 10, 20: 19}
# Source types whose PostgreSQL text equals DuckDB's VARCHAR cast of their mirror value under
# any session settings (probed on both type mapping revisions): a column of one of them
# retyped to text widens in place. Dates, timestamps, intervals, floats, bytea and revision-2
# arrays aren't here: their text depends on the ALTER's session or differs. Nor inet: its retype
# to text adds a host address's mask (192.168.1.5 becomes 192.168.1.5/32).
_TEXT_WIDENS = frozenset({21, 23, 20, _NUMERIC, 16, 1083, 2950, 114, 3802})


def _numeric_digits(typmod):
    """(precision, scale) of a constrained numeric's typmod, else None."""
    if typmod < 4:
        return None
    return ((typmod - 4) >> 16) & 0xFFFF, (((typmod - 4) & 0x7FF) ^ 1024) - 1024


def type_widens(old, new, key=False):
    """`new`'s mirror type when the mirror column can change from `old`'s in place with every
    value kept (dev-docs/apply.md, type widening), else None: a numeric with no fewer digits
    before or after the point, an integer to a numeric that holds it, a numeric or integer to
    unconstrained numeric, date to timestamp, or a type in _TEXT_WIDENS to text or unlimited
    varchar. Only where the mirror type changes (otherwise type_kept decides), and never a key
    column (DuckDB refuses to retype one). `old` and `new` are Columns (dtype, OID, typmod)."""
    if key or old.dtype == new.dtype:
        return None
    if new.type_oid == _NUMERIC:
        before = _numeric_digits(old.typmod) if old.type_oid == _NUMERIC else None
        after = _numeric_digits(new.typmod)
        if after is None:  # unconstrained numeric, a VARCHAR mirror column
            whole = old.type_oid in _INT_WIDTH or (
                old.type_oid == _NUMERIC and old.dtype.startswith("DECIMAL")
            )
            return new.dtype if whole else None
        if not new.dtype.startswith("DECIMAL"):
            return None
        if old.type_oid in _INT_DIGITS:
            return new.dtype if after[0] - after[1] >= _INT_DIGITS[old.type_oid] else None
        if before is not None and old.dtype.startswith("DECIMAL"):
            widened = after[0] - after[1] >= before[0] - before[1] and after[1] >= before[1]
            return new.dtype if widened else None
        return None
    if old.type_oid == _DATE and new.type_oid == _TIMESTAMP:
        return new.dtype
    if new.type_oid == _TEXT or (new.type_oid == _VARCHAR and new.typmod == -1):
        return new.dtype if old.type_oid in _TEXT_WIDENS else None
    return None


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


class PostgresTypes:
    """PostgreSQL's type mapping (sources/postgres/types.py, moved from mirror unchanged)."""

    revisions = TYPE_MAPPINGS
    negative_zero = NEGATIVE_ZERO  # the one source: canonical_key reads the same constant

    def duck_type(self, type_id, typmod, revision, key=False):
        return duck_type(type_id, typmod, types=revision, key=key)

    def source_type_text(self, type_id, typmod):
        return source_type_text(type_id, typmod)

    def cast_sql(self, expression, dtype, revision=None):
        return cast_sql(expression, dtype)  # one cast for both revisions today

    def kept(self, old, new):
        return type_kept(old, new)

    def widen(self, old, new, key=False):
        return type_widens(old, new, key)

    def float_keys(self, columns, keys):
        return float_keys(columns, keys)

    def canonical_key(self, name, value, float_names):
        return canonical_key(name, value, float_names)
