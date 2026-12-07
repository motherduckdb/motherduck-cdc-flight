"""Every v0.4.0 import path and public name still resolves.

0.4.0's CHANGELOG promised that old import paths keep working. Later releases move modules (with
alias shims) and move names between modules, so this pins the promise by name, not just by path:
tests/fixtures/v040-public-names.json lists, for each module in v0.4.0's src/cdc_flight, its
top-level public definitions (functions, classes, assignments). For a v0.4.0 alias shim, the list also
carries its target's names, because the shim was the same module object. The list is frozen: it was
generated once from the v0.4.0 tag and is never regenerated.

A name that moves keeps a re-export at its old path. A deliberate removal needs a major or minor
release with a CHANGELOG entry, and the list's entry is dropped in the same change.
"""

import importlib
import json
from pathlib import Path

import pytest

NAMES = json.loads((Path(__file__).parent / "fixtures/v040-public-names.json").read_text())


@pytest.mark.parametrize("module", sorted(NAMES))
def test_a_v040_module_still_has_its_public_names(module):
    found = importlib.import_module(module)
    assert [name for name in NAMES[module] if not hasattr(found, name)] == []


def test_the_frozen_list_covers_v040():
    # v0.4.0 had 196 modules under src/cdc_flight, and 68 of them were alias shims.
    assert len(NAMES) == 196
    assert NAMES["cdc_flight.sources.postgres.source_label"]
    assert "source_binding" in NAMES["cdc_flight.bootstrap"]


def test_the_password_keys_reexport_is_the_capabilitys():
    from cdc_flight.core.runtime import logredact
    from cdc_flight.sources.postgres import credentials

    assert logredact.PASSWORD_KEYS is credentials.PASSWORD_KEYS
