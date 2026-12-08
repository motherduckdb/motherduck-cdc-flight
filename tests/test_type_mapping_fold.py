"""Apply's type mapping through the kind registry (D2 step 4g).

- Every registered TypeMapping's float -0 rule agrees with its own canonical_key, and both folds
  read the one `negative_zero` (None: no normalization, the SQL fold omits its CASE).
- No "-0" literal or NEGATIVE_ZERO is left in core: the folds take it from the mapping.
- The tripwire (41): while sql_fold or mirror look a mapping up with no kind, the only registered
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


def test_no_negative_zero_literal_or_constant_is_left_in_core():
    """3e's point 2: the differentials prove the two folds agree, not that both moved."""
    found = []
    for path in sorted((SRC / "core").rglob("*.py")):
        text = path.read_text()
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and node.value == "-0":
                found.append(f"{path.relative_to(SRC)}:{node.lineno} '-0'")
            if isinstance(node, (ast.Name, ast.alias)) and "NEGATIVE_ZERO" in (
                getattr(node, "id", None) or getattr(node, "name", "")
            ):
                found.append(
                    f"{path.relative_to(SRC)}:{getattr(node, 'lineno', '?')} NEGATIVE_ZERO"
                )
    assert found == []


def _kindless_lookups():
    """`mapping()` in sql_fold and `_types()` in mirror called with no kind."""
    calls = []
    for module, name in (("core/apply/sql_fold.py", "mapping"), ("core/apply/mirror.py", "_types")):
        tree = ast.parse((SRC / module).read_text())
        calls += [
            f"{module}:{n.lineno}"
            for n in ast.walk(tree)
            if isinstance(n, ast.Call)
            and getattr(n.func, "id", None) == name
            and not n.args
            and not n.keywords
        ]
    return calls


def test_tripwire_kindless_fold_lookups_need_postgresql_to_be_the_only_mapping():
    """41 (round 2 of round-d2-step4f-types-plan): until D2 step 4h threads the store's recorded
    kind through sql_fold and mirror, a kindless lookup is PostgreSQL's, so no other kind may
    register a TypeMapping. When 4h removes the kindless lookups, this relaxes by itself."""
    if _kindless_lookups():
        assert REGISTERED == ["postgres"], (
            "a second TypeMapping is registered while the folds still look mappings up with no "
            "kind: land D2 step 4h (the store's recorded kind) first"
        )


def test_canary_the_tripwire_sees_a_kindless_lookup():
    assert _kindless_lookups()  # today: both folds look up with no kind
    assert re.search(r"sql_fold\.py:\d+", " ".join(_kindless_lookups()))
