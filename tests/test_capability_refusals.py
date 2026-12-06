"""Actions a source kind can't run (core/kinds.py capabilities): refused at input validation, before
any connection, write or preview, with one frozen text. Driven end to end through the action
Flights' mains with a baked test-only kind (tests/kind_fixtures.py) that lacks the capabilities."""

import ast
import json

import pytest
from flight_stub import BACKFILL_FLIGHT, COMPACT_FLIGHT
from kind_fixtures import MEMORY, second_kind  # noqa: F401 (fixture)
from srcscan import dotted, is_shim, src_files

from cdc_flight import epoch_flight as ef
from cdc_flight.core import kinds
from cdc_flight.core.actions import action_flight as af
from cdc_flight.core.actions import action_types

SKIP = {
    "CDC_ACTION": "skip-to-lsn",
    "CDC_EXPECTED_EPOCH": "1",
    "CDC_TO_LSN": "0/10",
    "CDC_CONFIRM": "SKIP probe TO 0/10",
}
ACCEPT = {"CDC_ACTION": "accept-types", "CDC_TABLE": "public.items"}
# (the Flight's main, its owner, the action's inputs, the capability it needs)
CASES = {
    "epoch skip-to-lsn": (ef.main, lambda: ef.Owner("probe"), SKIP, "skip_to_position"),
    "table-action accept-types": (
        af.main,
        lambda: af.Owner("probe", BACKFILL_FLIGHT, COMPACT_FLIGHT),
        ACCEPT,
        "type_identity",
    ),
}


@pytest.fixture(autouse=True)
def _unbaked(monkeypatch):
    monkeypatch.setattr(kinds, "_baked", None)


@pytest.fixture
def no_connection(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("connected before the capability check")

    for module in (ef, af):
        monkeypatch.setattr(module.duckdb, "connect", refuse)


def test_the_refusal_text_is_frozen():
    assert action_types.CAPABILITY_ABSENT == "{action} isn't available for a {kind} source"


@pytest.mark.parametrize("case", sorted(CASES))
@pytest.mark.parametrize("dry_run", [True, False])
def test_an_action_the_kind_cant_run_is_refused_before_connecting(
    case,
    dry_run,
    second_kind,  # noqa: F811
    no_connection,
    capsys,
):
    main, owner, inputs, capability = CASES[case]
    assert capability not in second_kind.capabilities
    kinds.bake(MEMORY)
    environ = (
        dict(inputs, CDC_DRY_RUN="1")
        if dry_run
        else dict(inputs, CDC_PREVIEW_ID="00000000-0000-4000-8000-000000000000")
    )
    assert main(owner(), environ) == 2
    result = json.loads(capsys.readouterr().out.splitlines()[-1])
    action = inputs["CDC_ACTION"]
    assert result["status"] == "refused"
    assert result["detail"] == f"{action} isn't available for a Memory source"
    assert not result.get("preview_id")


@pytest.mark.parametrize("case", sorted(CASES))
def test_with_nothing_baked_the_action_passes_validation(case, no_connection):
    """postgres has both capabilities: the action goes on to connect, as before."""
    main, owner, inputs, _ = CASES[case]
    environ = dict(inputs, CDC_DRY_RUN="1", CDC_PG_DSN="host=example.invalid")
    with pytest.raises(AssertionError, match="connected before the capability check"):
        main(owner(), environ)


def test_require_names_only_known_capabilities():
    """Every call of action_types.require names a capability literally, and a known one."""
    calls = []
    for path in src_files():
        if is_shim(path):
            continue
        tree = ast.parse(path.read_text())
        direct = any(
            isinstance(n, ast.ImportFrom)
            and n.module == "cdc_flight.core.actions.action_types"
            and any(a.name == "require" for a in n.names)
            for n in ast.walk(tree)
        )
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            ours = (
                isinstance(func, ast.Attribute)
                and func.attr == "require"
                and isinstance(func.value, ast.Name)
                and func.value.id == "action_types"
            ) or (direct and isinstance(func, ast.Name) and func.id == "require")
            if ours:
                first = node.args[0] if node.args else None
                assert isinstance(first, ast.Constant), (dotted(path), ast.unparse(node))
                calls.append((dotted(path), first.value))
    assert {name for _, name in calls} <= kinds.CAPABILITIES, calls
    assert sorted(calls) == [
        ("core.actions.action_flight", "type_identity"),
        ("epoch_flight", "skip_to_position"),
    ]
