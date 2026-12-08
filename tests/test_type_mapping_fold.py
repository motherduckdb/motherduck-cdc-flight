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
    return sql_fold._key_value(SimpleNamespace(columns=(), keys=("k",)), "k", 3)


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


def kindless_lookups(text, where="x.py"):
    """Each call that looks a TypeMapping up with no kind: `mapping`, `_types` or a name
    imported as either, called bare or as an attribute (kinds.mapping(), adapter.mapping()),
    with no argument or only None."""
    tree = ast.parse(text)
    names = set(LOOKUPS)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names |= {a.asname for a in node.names if a.name in LOOKUPS and a.asname}
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        called = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
        if called not in names:
            continue
        args = [*node.args, *(k.value for k in node.keywords)]
        if all(isinstance(a, ast.Constant) and a.value is None for a in args):
            found.append(f"{where}:{node.lineno}")
    return found


def core_kindless_lookups():
    found = []
    for path in sorted((SRC / "core").rglob("*.py")):
        found += kindless_lookups(path.read_text(), str(path.relative_to(SRC)))
    return found


def test_tripwire_kindless_lookups_need_postgresql_to_be_the_only_mapping():
    """Until D2 step 4h threads the store's recorded kind into every core site that looks a
    TypeMapping up (the folds, apply, backfill, type_identity), a kindless lookup is
    PostgreSQL's, so no other kind may register a TypeMapping. 4h's scope is every site this
    scan finds; the test relaxes by itself when the last one is gone."""
    if core_kindless_lookups():
        assert REGISTERED == ["postgres"], (
            "a second TypeMapping is registered while core still looks mappings up with no "
            f"kind ({len(core_kindless_lookups())} sites): land D2 step 4h first"
        )


def test_canary_the_tripwire_sees_fold_and_non_fold_sites():
    found = " ".join(core_kindless_lookups())
    assert re.search(r"core/apply/sql_fold\.py:\d+", found)  # a fold
    assert re.search(r"core/apply/mirror\.py:\d+", found)
    assert re.search(r"core/backfill/backfill\.py:\d+", found)  # not a fold


@pytest.mark.parametrize(
    "text",
    [
        "from cdc_flight.core.adapter import mapping\nmapping().cast_sql\n",
        "from cdc_flight.core import kinds\nkinds.mapping()\n",
        "from cdc_flight.core.adapter import mapping as m\nm(None).kept\n",
        "def f(adapter):\n    adapter.mapping(kind=None)\n",
        "_types().duck_type\n",
    ],
)
def test_canary_each_kindless_lookup_shape_is_found(text):
    assert kindless_lookups(text)


def test_canary_a_lookup_with_a_kind_is_not_kindless():
    assert kindless_lookups("mapping(store_kind).cast_sql\n_types(kind)\n") == []
