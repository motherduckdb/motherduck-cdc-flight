"""Every v0.4.0 import path and public name still resolves.

0.4.0's CHANGELOG promised that old import paths keep working. Later releases move modules (with
alias shims) and move names between modules, so this pins the promise by name, not just by path:
tests/fixtures/v040-public-names.json lists, for each module in v0.4.0's src/cdc_flight, its
top-level public names: functions, classes and assigned names (tuple targets included), at module
level or inside a top-level if/try. For a v0.4.0 alias shim, the list also carries its target's
names, because the shim was the same module object. The list is frozen: generate() below wrote it
once from the v0.4.0 tag (`python tests/test_v040_names.py`), and it is never regenerated.

A name that moves keeps a re-export at its old path. A deliberate removal needs a major or minor
release with a CHANGELOG entry, and the list's entry is dropped in the same change.
"""

import ast
import importlib
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures/v040-public-names.json"
NAMES = json.loads(FIXTURE.read_text())
SHIM = re.compile(
    r"^from (cdc_flight(?:\.\w+)*) import (\w+) as _m$\s*^sys\.modules\[__name__\] = _m$", re.M
)


@pytest.mark.parametrize("module", sorted(NAMES))
def test_a_v040_module_still_has_its_public_names(module):
    found = importlib.import_module(module)
    assert [name for name in NAMES[module] if not hasattr(found, name)] == []


def test_the_frozen_list_covers_v040():
    # v0.4.0 had 196 modules under src/cdc_flight (68 of them alias shims) and 2205 public names;
    # cdc_flight.bootstrap.source_binding retired at 0.5.0, so 2204 remain pinned.
    assert len(NAMES) == 196
    assert sum(map(len, NAMES.values())) == 2204
    assert {"LABEL_MAX", "DESCRIPTION_MAX"} <= set(
        NAMES["cdc_flight.sources.postgres.source_label"]
    )


def test_the_password_keys_reexport_is_the_capabilitys():
    from cdc_flight.core.runtime import logredact
    from cdc_flight.sources.postgres import credentials

    assert logredact.PASSWORD_KEYS is credentials.PASSWORD_KEYS
    with pytest.raises(AttributeError):
        logredact.NOT_A_NAME  # noqa: B018


def test_loading_logredact_loads_no_source_package():
    """The v0.4.0 name is resolved on access, so the redact seam holds at load."""
    code = (
        "import sys, cdc_flight.core.runtime.logredact; "
        "print(sorted(m for m in sys.modules if m.startswith('cdc_flight.sources')))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"


def _targets(node):
    if isinstance(node, ast.Name):
        yield node.id
    elif isinstance(node, (ast.Tuple, ast.List)):
        for element in node.elts:
            yield from _targets(element)
    elif isinstance(node, ast.Starred):
        yield from _targets(node.value)


def _defined(body):
    """The names a module body binds at top level, into top-level if/try blocks."""
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            yield node.name
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                yield from _targets(target)
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            yield from _targets(node.target)
        elif isinstance(node, ast.If):
            yield from _defined(node.body)
            yield from _defined(node.orelse)
        elif isinstance(node, ast.Try):
            for block in (node.body, node.orelse, node.finalbody, *(h.body for h in node.handlers)):
                yield from _defined(block)


def generate(tag="v0.4.0"):
    """The list, from `tag`'s src/cdc_flight (run once; the fixture is frozen)."""

    def git(*args):
        return subprocess.run(["git", *args], capture_output=True, text=True, check=True).stdout

    files = [f for f in git("ls-tree", "-r", "--name-only", tag, "--", "src/cdc_flight").split()]
    source, names = {}, {}
    for path in sorted(f for f in files if f.endswith(".py")):
        module = path.removeprefix("src/").removesuffix(".py").replace("/", ".")
        module = module.removesuffix(".__init__")
        source[module] = git("show", f"{tag}:{path}")
        names[module] = {n for n in _defined(ast.parse(source[module]).body) if n[0] != "_"}
    for module, text in source.items():
        shim = SHIM.search(text)
        if shim:
            names[module] |= names.get(f"{shim.group(1)}.{shim.group(2)}", set())
    return {module: sorted(found) for module, found in sorted(names.items())}


if __name__ == "__main__":
    FIXTURE.write_text(json.dumps(generate(), indent=0, sort_keys=True) + "\n")
