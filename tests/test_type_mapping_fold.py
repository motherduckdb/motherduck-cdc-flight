"""Apply's type mapping through the kind registry (D2 step 4g).

- Every registered TypeMapping's float -0 rule agrees with its own canonical_key, and both folds
  read the one `negative_zero` (None: no normalization, the SQL fold omits its CASE).
- No "-0" literal or NEGATIVE_ZERO is left in core: the folds take it from the mapping.
- The tripwire: while sql_fold or mirror look a mapping up with no kind, the only registered
  TypeMapping is PostgreSQL's. D2 step 4h threads the store's recorded kind first; registering
  another kind's mapping before it fails here.
"""

import ast
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from cdc_flight.core import kinds
from cdc_flight.core.apply import sql_fold

SRC = Path(__file__).resolve().parents[1] / "src" / "cdc_flight"
REGISTERED = sorted(kinds.KINDS)


@pytest.mark.parametrize("kind", REGISTERED)
def test_each_mappings_negative_zero_is_what_its_canonical_key_groups_as_zero(kind):
    mapping = kinds.mapping(kind)
    zero = mapping.negative_zero
    if zero is None:  # nothing normalized: the value is kept
        assert mapping.canonical_key("k", "-0", {"k"}) == "-0"
        return
    assert mapping.canonical_key("k", zero, {"k"}) == "0"
    assert mapping.canonical_key("v", zero, {"k"}) == zero  # not a float key: kept
    assert mapping.canonical_key("k", "1.5", {"k"}) == "1.5"


def test_postgresqls_negative_zero_is_its_constant():
    from cdc_flight.sources.postgres.types import NEGATIVE_ZERO, PostgresTypes

    assert PostgresTypes.negative_zero is NEGATIVE_ZERO == "-0"


def _key_sql(monkeypatch, negative_zero):
    """sql_fold's float-key expression under a mapping whose -0 text is `negative_zero`."""
    fake = SimpleNamespace(negative_zero=negative_zero, float_keys=lambda columns, keys: {"k"})
    monkeypatch.setattr(sql_fold, "mapping", lambda *a: fake)
    monkeypatch.setattr(sql_fold, "key_cell", lambda p: ("tag", f"v{p}"))
    return sql_fold._key_value(SimpleNamespace(columns=(), keys=("k",)), "k", 3, kind="fake")


def test_the_sql_folds_case_uses_the_mappings_text_and_none_omits_it(monkeypatch):
    assert _key_sql(monkeypatch, "-0") == "CASE WHEN (v3)='-0' THEN '0' ELSE (v3) END"
    assert _key_sql(monkeypatch, "−zero") == "CASE WHEN (v3)='−zero' THEN '0' ELSE (v3) END"
    assert _key_sql(monkeypatch, None) == "v3"


NEGATIVE_ZERO_TEXT = re.compile(r"(?<![0-9A-Za-z_])-0(?![0-9.xX])")


def _docstrings(tree):
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                found.add(id(body[0].value))
    return found


def negative_zero_sites(text, where="x.py"):
    """Each "-0" in a string constant (f-string parts included, docstrings aside) and each
    NEGATIVE_ZERO name: a fold's -0 text that isn't the mapping's."""
    tree = ast.parse(text)
    docs = _docstrings(tree)
    found = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docs
            and NEGATIVE_ZERO_TEXT.search(node.value)
        ):
            found.append(f"{where}:{node.lineno} {node.value!r}")
        name = getattr(node, "id", None) or (node.name if isinstance(node, ast.alias) else "")
        if "NEGATIVE_ZERO" in (name or ""):
            found.append(f"{where}:{getattr(node, 'lineno', '?')} NEGATIVE_ZERO")
    return found


def test_no_negative_zero_literal_or_constant_is_left_in_core():
    """The differentials prove the two folds agree, not that both moved: so no -0 is left."""
    found = []
    for path in sorted((SRC / "core").rglob("*.py")):
        found += negative_zero_sites(path.read_text(), str(path.relative_to(SRC)))
    assert found == []


@pytest.mark.parametrize(
    "text",
    [
        "x = '-0'\n",
        "x = f\"CASE WHEN ({v})='-0' THEN '0' END\"\n",
        "x = 'WHEN v=-0 THEN'\n",
        "from m import NEGATIVE_ZERO\n",
    ],
)
def test_canary_a_negative_zero_anywhere_in_a_string_is_found(text):
    assert negative_zero_sites(text)


def test_canary_dates_numbers_and_docstrings_are_not_negative_zero():
    text = '"""a float key\'s -0 is 0"""\nx = "2024-01-02"\ny = "-0.5"\nz = "a-0"\n'
    assert negative_zero_sites(text) == []


LOOKUPS = {"mapping", "_types"}
# The one place LEGACY (and 0.4.0's None) resolves to PostgreSQL's mapping (core/adapter.py).
RESOLVER = ("core/adapter.py", "mapping")
# The frozen 0.4.0 functions whose `kind` defaults to LEGACY for outside callers (D2 step 4h):
# computed below by AST and pinned both ways, so one can't be added or dropped silently.
LEGACY_DEFAULTED = {
    "core/apply/mirror.py:canonical_key",
    "core/apply/mirror.py:descriptor_columns",
    "core/apply/mirror.py:kept_dtype",
    "core/apply/mirror.py:reconcile",
    "core/apply/mirror.py:fold",
    "core/apply/mirror2.py:fold",
    "core/apply/sql_fold.py:float_keys",
    "core/apply/sql_fold.py:fold_sql",
    "core/apply/sql_fold.py:source_sql",
    "core/apply/sql_path.py:decide",
    "core/apply/sql_path.py:SqlImages.__init__",
}


def _modules():
    for path in sorted((SRC / "core").rglob("*.py")):
        yield str(path.relative_to(SRC)), path.read_text()


def _defs(tree):
    """(qualified name, def node) for every function, methods as Class.name."""
    out = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            out.append((node.name, node))
        elif isinstance(node, ast.ClassDef):
            out += [
                (f"{node.name}.{n.name}", n)
                for n in node.body
                if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
            ]
    return out


def _kind_default(fn):
    """The default of `fn`'s `kind` parameter (an AST node), or None if it has none."""
    args = fn.args
    positional = args.posonlyargs + args.args
    pairs = list(zip(positional[len(positional) - len(args.defaults) :], args.defaults))
    pairs += [(a, d) for a, d in zip(args.kwonlyargs, args.kw_defaults) if d is not None]
    return next((d for a, d in pairs if a.arg == "kind"), None)


def legacy_defaulted(modules):
    return {
        f"{where}:{name}"
        for where, text in modules
        for name, fn in _defs(ast.parse(text))
        if isinstance(_kind_default(fn), ast.Name) and _kind_default(fn).id == "LEGACY"
    }


# A `kind` default that isn't a TypeMapping's, with its reason.
KIND_DEFAULT_EXCEPTIONS = {
    "core/log/spool2.py:Spool.__init__": "the change-log format line ingest writes "
    "(formats.FORMATS[(kind, protocol)]), not a TypeMapping lookup; it predates D2 step 4h",
}


def defaulted_kinds(modules):
    """R2: a def outside LEGACY_DEFAULTED whose `kind` defaults at all (to None, a string, or
    LEGACY) lets a forwarding intermediate drop the store's kind."""
    found = []
    for where, text in modules:
        for name, fn in _defs(ast.parse(text)):
            entry = f"{where}:{name}"
            if (where, name) == RESOLVER or entry in LEGACY_DEFAULTED | set(
                KIND_DEFAULT_EXCEPTIONS
            ):
                continue
            if _kind_default(fn) is not None:
                found.append(f"{where}:{name}")
    return found


# Where `self.kind` is the store's: SqlImages stores the kind its caller passed (a reader's).
SELF_KIND = {"SqlImages"}


def _stores_kind(node, owner_class):
    """The argument is the store's kind: a `kind` parameter or local, an attribute chain
    ending `reader.kind` or `log.kind` (the opener's carrier), or `self.kind` in a class that
    keeps the kind its caller passed. Anything else (self.config.kind, adapter.kind, a
    literal) is a build's value, not the store's."""
    if isinstance(node, ast.Name):
        return node.id == "kind"
    if isinstance(node, ast.Attribute) and node.attr == "kind":
        value = node.value
        if isinstance(value, ast.Attribute) and value.attr in ("reader", "log"):
            return True
        if isinstance(value, ast.Name) and value.id in ("reader", "log"):
            return True
        return isinstance(value, ast.Name) and value.id == "self" and owner_class in SELF_KIND
    return False


def _kindless_arg(node):
    """A `kind` value that isn't the store's: missing, None, LEGACY or a string literal."""
    return (
        node is None
        or (isinstance(node, ast.Constant) and (node.value is None or isinstance(node.value, str)))
        or (isinstance(node, ast.Name) and node.id == "LEGACY")
    )


# Where each lookup is defined: `mapping` (core.adapter's resolver, kinds' registry) and
# mirror's `_types`.
LOOKUP_HOMES = {
    "mapping": {"cdc_flight.core.adapter", "cdc_flight.core.kinds"},
    "_types": {"cdc_flight.core.apply.mirror"},
}


def _dotted(where):
    return "cdc_flight." + where.removesuffix(".py").replace("/", ".")


def _bindings(tree, where, homes):
    """{local name: target} for each name `homes` ({target: {defining module}}) binds here: the
    target defined in this module, imported from its module (aliases followed), and
    {module alias: modules} for `from cdc_flight.x import module [as m]`."""
    here = _dotted(where)
    names = {t: t for t, mods in homes.items() if here in mods}
    modules = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            for a in node.names:
                if a.name in homes and node.module in homes[a.name]:
                    names[a.asname or a.name] = a.name
                full = f"{node.module}.{a.name}"
                if any(full in mods for mods in homes.values()):
                    modules[a.asname or a.name] = full
        elif isinstance(node, ast.Import):
            for a in node.names:
                if any(a.name in mods for mods in homes.values()):
                    modules[a.asname or a.name] = a.name
    return names, modules


def kindless_lookups(text, where="x.py", frozen=None):
    """Each place core may look a TypeMapping up without the store's kind:
    - a call to a lookup (`mapping`, `_types`, or an alias of either; any `.mapping(...)`) whose
      kind is missing, None, LEGACY or a string literal;
    - a call to a LEGACY-defaulted function (`frozen`: {name: {defining module}}) whose `kind=`
      is the same;
    - a reference to either that isn't a call (an alias stored or passed as a value,
      functools.partial included), which a later call would make without a kind.
    Names resolve to their definitions, so an unrelated local `decide` or `self.fold` isn't
    one. A method of the mapping a lookup returned (`mapping(kind).float_keys`) is the mapping's,
    and a class passed to isinstance is a type check."""
    tree = ast.parse(text)
    homes = {**LOOKUP_HOMES, **(frozen or {})}
    names, modules = _bindings(tree, where, homes)
    parent = {c: n for n in ast.walk(tree) for c in ast.iter_child_nodes(n)}
    shadowed = set()  # a local variable or parameter reusing a bound name, inside its function
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            local = {a.arg for a in fn.args.args + fn.args.kwonlyargs + fn.args.posonlyargs}
            local |= {
                n.id
                for n in ast.walk(fn)
                if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
            }
            shadowed |= {id(n) for n in ast.walk(fn) if isinstance(n, ast.Name) and n.id in local}
    owner = {}  # each node's enclosing class name, for SELF_KIND
    for cls in ast.walk(tree):
        if isinstance(cls, ast.ClassDef):
            owner.update({id(n): cls.name for n in ast.walk(cls)})
    found = []
    for node in ast.walk(tree):
        if isinstance(getattr(node, "ctx", None), ast.Store) or id(node) in shadowed:
            continue
        if isinstance(node, ast.Name) and node.id in names:
            target = names[node.id]
        elif isinstance(node, ast.Attribute) and (
            isinstance(node.value, ast.Name)
            and node.value.id in modules
            and modules[node.value.id] in homes.get(node.attr, ())
        ):
            target = node.attr
        elif isinstance(node, ast.Attribute) and node.attr == "mapping":
            target = "mapping"  # any `.mapping`: kinds.mapping, adapter.mapping, an alias's
        else:
            continue
        up = parent.get(node)
        if isinstance(up, ast.Call) and up.func is node:
            if target in LOOKUPS:
                kind = (
                    up.args[0]
                    if up.args
                    else next((k.value for k in up.keywords if k.arg == "kind"), None)
                )
            else:
                kind = next((k.value for k in up.keywords if k.arg == "kind"), None)
            if _kindless_arg(kind):
                found.append(f"{where}:{node.lineno}")
            elif not _stores_kind(kind, owner.get(id(node))):
                found.append(f"{where}:{node.lineno} (a kind that isn't the store's)")
            continue
        if isinstance(node, ast.Attribute) and node.attr == "mapping" and target == "mapping":
            if not (isinstance(node.value, ast.Name) and node.value.id in modules):
                continue  # an attribute named mapping that isn't a lookup's module
        if (
            isinstance(up, ast.Call)
            and getattr(up.func, "id", None) in ("isinstance", "issubclass")
            and node in up.args[1:]
        ):
            continue  # a type check
        if isinstance(up, ast.Tuple) and isinstance(parent.get(up), ast.Call):
            call = parent[up]
            if getattr(call.func, "id", None) in ("isinstance", "issubclass"):
                continue
        found.append(f"{where}:{node.lineno} (a reference to {target})")
    return found


def _frozen_homes():
    """{name: {defining module}} for LEGACY_DEFAULTED (a method by its class)."""
    homes = {}
    for entry in LEGACY_DEFAULTED:
        where, qual = entry.rsplit(":", 1)
        homes.setdefault(qual.split(".")[0], set()).add(_dotted(where))
    return homes


def core_kindless_lookups():
    frozen = _frozen_homes()
    found = []
    for where, text in _modules():
        if where == RESOLVER[0]:
            continue  # the resolver itself
        found += kindless_lookups(text, where, frozen)
    return found


def test_the_legacy_defaulted_functions_are_exactly_the_pinned_set():
    assert legacy_defaulted(_modules()) == LEGACY_DEFAULTED


def test_no_other_core_function_defaults_its_kind():
    assert defaulted_kinds(_modules()) == []


def test_core_looks_every_type_mapping_up_with_the_stores_kind():
    """D2 step 4h: every lookup on apply's, backfill's and the folds' paths takes the kind the
    store's opener read. The tripwire before it: had a site been left, no kind but PostgreSQL
    could register a TypeMapping (it would fold with PostgreSQL's rules, silently)."""
    assert core_kindless_lookups() == []


def test_kinds_mapping_needs_a_kind_and_the_frozen_shim_keeps_none_as_postgresql():
    from cdc_flight.core import adapter

    with pytest.raises(ValueError, match="needs the store's kind"):
        kinds.mapping(None)
    with pytest.warns(DeprecationWarning, match="without a source kind"):
        legacy = (adapter.mapping(None), adapter.mapping(adapter.LEGACY), adapter.mapping())
    assert legacy[0] is legacy[1] is legacy[2] is kinds.mapping("postgres")


@pytest.mark.parametrize(
    "text",
    [
        "from cdc_flight.core.adapter import mapping\nmapping().cast_sql\n",
        "from cdc_flight.core import kinds\nkinds.mapping()\n",
        "from cdc_flight.core.adapter import mapping as m\nm(None).kept\n",  # an alias
        "def f(adapter):\n    adapter.mapping(kind=None)\n",
        "from cdc_flight.core.adapter import mapping\nmapping('postgres').cast_sql\n",  # hard-coded
        "from cdc_flight.core.apply.mirror import _types\n_types(LEGACY).duck_type\n",
        "from cdc_flight.core.adapter import mapping\nlookup = mapping\n",  # a value reference
        "import functools\nfrom cdc_flight.core.apply.mirror import fold\nf = functools.partial(fold, x=1)\n",  # a partial
        "from cdc_flight.core.apply.mirror import fold\nfold(state, events, keys, names, float_keys=f)\n",  # no kind=
        "from cdc_flight.core.apply import mirror\nmirror.fold(s, e, k, n, float_keys=f, kind='postgres')\n",
    ],
)
def test_canary_each_kindless_shape_is_found(text):
    assert kindless_lookups(text, frozen=FROZEN)


@pytest.mark.parametrize(
    "text",
    [
        "from cdc_flight.core.adapter import mapping\nmapping(self.reader.kind).cast_sql\n",
        "from cdc_flight.core.adapter import mapping\nmapping(log.kind).kept\n",
        "from cdc_flight.core.apply.mirror import _types\n_types(kind)\n",
        "from cdc_flight.core.adapter import mapping\nclass SqlImages:\n"
        "    def source(self):\n        return mapping(self.kind)\n",
        "from cdc_flight.core.apply.mirror import fold\nfold(s, e, k, n, float_keys=f, kind=self.reader.kind)\n",
        "self.fold == 'sql'\ndef decide(x):\n    return x\ndecide(1)\n",  # unrelated names
        "from cdc_flight.core.apply.sql_path import SqlImages\nisinstance(i, SqlImages)\n",
        "def f(kind):\n    mapping = _types(kind)\n    return mapping.duck_type(1, 2, 1)\n",
        "x = mapping(kind).float_keys(columns, keys)\n",
    ],
)
def test_canary_a_lookup_with_the_stores_kind_passes(text):
    assert kindless_lookups(text, frozen=FROZEN) == []


FROZEN = {"fold": {"cdc_flight.core.apply.mirror"}, "SqlImages": {"cdc_flight.core.apply.sql_path"}}


@pytest.mark.parametrize(
    "text",
    [
        "from cdc_flight.core.adapter import mapping\nmapping(self.config.kind).cast_sql\n",
        "from cdc_flight.core.adapter import mapping\nmapping(adapter.kind).cast_sql\n",
        "from cdc_flight.core.adapter import mapping\nmapping(other_kind).cast_sql\n",
        "from cdc_flight.core.apply.mirror import fold\nfold(s, e, k, n, float_keys=f, kind=cfg.kind)\n",
        "class Elsewhere:\n    def f(self):\n        return _types(self.kind)\n",
    ],
)
def test_canary_a_kind_that_isnt_the_stores_is_found(text):
    """S1 (the PR review): passing *a* kind isn't enough; it must be the store's."""
    text = "from cdc_flight.core.apply.mirror import _types\n" + text
    assert kindless_lookups(text, frozen=FROZEN)


def test_canary_a_defaulted_intermediate_is_found():
    text = "def forward(x, *, kind=None):\n    return fold(x, kind=kind)\n"
    assert defaulted_kinds([("core/x.py", text)]) == ["core/x.py:forward"]


def test_only_an_omitted_kind_warns():
    """Since 0.5.0, core.adapter.mapping warns when the kind is omitted (None or LEGACY), the 0.4.0
    default that 0.6.0 retires. An explicit kind never warns, and core always passes one."""
    import warnings

    from cdc_flight.core import adapter

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        assert adapter.mapping("postgres") is kinds.mapping("postgres")
    for kind in (None, adapter.LEGACY):
        with pytest.warns(DeprecationWarning, match=r"pass kind=\"postgres\""):
            adapter.mapping(kind)
