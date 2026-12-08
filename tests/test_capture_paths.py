"""R5c of the 0.4.0 refactor: every slot is created and the epoch path's slots dropped in one capability
module, sources.postgres.capture (dev-docs/sources.md). The authority registry now lists one create site
and one drop site there. These tests keep, as structure, the per-path conditions the registry listed
before the move:

- which functions may call create_slot and drop_slot;
- preflight.check creates only past its create_objects gate (the standby path, too);
- without create_objects, check never reaches create_slot, on a primary or in external mode;
- bootstrap (create_objects) creates the configured slot exactly once (create_slot itself may recreate
  it after a failed trial decode, under the same name: tests/test_decode_wedge.py).
"""

import ast
from dataclasses import replace
from pathlib import Path

import pytest
from srcscan import is_shim
from test_phase1 import pg_phase1  # noqa: F401 (fixture)

from cdc_flight.sources.postgres import capture, preflight
from cdc_flight.sources.postgres.connect import PreflightError

SRC = Path(__file__).resolve().parents[1] / "src/cdc_flight"

CALLERS = {
    "create_slot": {
        ("sources.postgres.preflight", "check"),  # primary, first registration, create_objects only
        ("sources.postgres.standby", "create_standby_slot"),  # external mode, create_objects only
        ("sources.postgres.epoch", "_recreate"),  # the new-epoch path (recover and skip)
    },
    "drop_slot": {("sources.postgres.epoch", "_drop_quietly")},  # the new-epoch path's cleanup
}
# delete-source's drops of the slots, publication and heartbeat table (capture_objects, G2d).
# Since D2 step 4d core drops through the adapter: delete_source calls the member, and only the
# member names capture_objects.drop_object.
DROP_OBJECT_CALLERS = {("core.actions.delete_source", "delete_source")}
DROP_OBJECT_NAMERS = {"sources.postgres.adapter"}


def _module(path):
    return ".".join(path.relative_to(SRC).with_suffix("").parts)


def _calls(tree, name, owner="capture"):
    """(top-level function, line) of each `<owner>.<name>` reference in a module."""
    for fn in tree.body:
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for node in ast.walk(fn):
                if (
                    isinstance(node, ast.Attribute)
                    and node.attr == name
                    and isinstance(node.value, ast.Name)
                    and node.value.id == owner
                ):
                    yield fn.name, node.lineno


@pytest.mark.parametrize("name", sorted(CALLERS))
def test_only_the_known_paths_call_the_capture_writes(name):
    found = set()
    for path in SRC.rglob("*.py"):
        if path.parts[-3:] == ("sources", "postgres", "capture.py") or is_shim(path):
            continue  # the capability itself; an alias at an old flat path (R6)
        found |= {(_module(path), fn) for fn, _ in _calls(ast.parse(path.read_text()), name)}
    assert found == CALLERS[name]


def test_only_delete_source_calls_drop_object():
    """Two layers: only the adapter's member names drop_object (as an import, a bare call or an
    attribute) outside capture_objects.py, and only core delete_source calls the member."""
    namers, callers = set(), set()
    for path in SRC.rglob("*.py"):
        if path.name == "capture_objects.py" or is_shim(path):
            continue
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            named = (
                (isinstance(node, ast.Name) and node.id == "drop_object")
                or (isinstance(node, ast.Attribute) and node.attr == "drop_object")
                or (isinstance(node, ast.alias) and node.name == "drop_object")
            )
            if named:
                namers.add(_module(path))
        callers |= {(_module(path), fn) for fn, _ in _calls(tree, "drop_capture_object", "adapter")}
    assert namers == DROP_OBJECT_NAMERS
    assert callers == DROP_OBJECT_CALLERS


def test_delete_source_drops_only_what_its_guard_decided():
    """drop_object runs only inside delete_source's loop over observe()'s `drop` list (the core
    decides what is ours to drop; the rest goes to the DBA), after the reader-attached check."""
    tree = ast.parse((SRC / "core/actions/delete_source.py").read_text())
    (fn,) = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "delete_source"]
    loops = [
        n
        for n in ast.walk(fn)
        if isinstance(n, ast.For) and ast.unparse(n.iter) == "observed['drop']"
    ]
    (loop,) = loops
    module = ast.Module(body=[fn], type_ignores=[])
    calls = [line for _, line in _calls(module, "drop_capture_object", "adapter")]
    assert calls and all(loop.lineno < line <= loop.end_lineno for line in calls)
    checks = [
        n.lineno
        for n in ast.walk(fn)
        if isinstance(n, ast.If) and "observed['slot_active']" in ast.unparse(n.test)
    ]
    assert checks and max(checks) < loop.lineno


def test_check_creates_only_past_its_create_objects_gate():
    """In preflight.check, both slot creations (the primary's capture.create_slot and the
    standby path's create_standby_slot) come after `if missing and not create_objects:
    raise`, or inside the rehearse branch, which itself requires create_objects."""
    text = (SRC / "sources/postgres/preflight.py").read_text()
    tree = ast.parse(text)
    check = next(f for f in tree.body if isinstance(f, ast.FunctionDef) and f.name == "check")
    gate = next(
        n.lineno
        for n in ast.walk(check)
        if isinstance(n, ast.If) and ast.unparse(n.test) == "missing and (not create_objects)"
    )
    rehearse_guard = next(
        n.lineno
        for n in ast.walk(check)
        if isinstance(n, ast.If) and ast.unparse(n.test) == "rehearse and (not create_objects)"
    )
    creates = [
        n.lineno
        for n in ast.walk(check)
        if isinstance(n, ast.Call)
        and ast.unparse(n.func) in ("capture.create_slot", "standby.create_standby_slot")
    ]
    assert len(creates) == 3, creates  # the primary's, and the standby's (rehearse and bootstrap)
    assert rehearse_guard < gate < min(creates)


class Called(Exception):
    pass


def _forbid(monkeypatch):
    def create(con, name, **_):
        raise Called(f"create_slot({name})")

    def drop(con, name):
        raise Called(f"drop_slot({name})")

    monkeypatch.setattr(capture, "create_slot", create)
    monkeypatch.setattr(capture, "drop_slot", drop)


@pytest.mark.postgres
@pytest.mark.parametrize("writer", ["self", "external"])
def test_check_without_create_objects_never_creates_a_slot(pg_phase1, monkeypatch, writer):  # noqa: F811
    """The slot is missing: check refuses (on a primary, external mode also refuses as
    not a standby). Either way capture.create_slot is never reached."""
    _, config = pg_phase1
    _forbid(monkeypatch)
    with pytest.raises(PreflightError):
        preflight.check(replace(config, heartbeat_writer=writer))


@pytest.mark.postgres
@pytest.mark.pg_compat("slot_create")
def test_bootstrap_creates_the_configured_slot_once(pg_phase1, monkeypatch):  # noqa: F811
    source, config = pg_phase1
    seen, real = [], capture.create_slot

    def create(con, name, **options):
        seen.append(name)
        return real(con, name, **options)

    monkeypatch.setattr(capture, "create_slot", create)
    preflight.check(config, create_objects=True)
    assert seen == [config.slot]
    assert (
        source.execute(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name=%s", [config.slot]
        )[0][0]
        == 1
    )
