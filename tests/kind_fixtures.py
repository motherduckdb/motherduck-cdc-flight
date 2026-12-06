"""A registered test-only second source kind, for the kind dispatch's and the deploy tools' tests.

`second_kind` registers a test-only kind "memory" (named for the in-memory reference adapter,
tests/conformance_memory.py, which the adapter wiring connects to it) in core.kinds.KINDS for one
test, then removes it. It is never shipped: nothing
under src registers it, and the core's kind check refuses "memory" outside this fixture.

Import the fixture where it's used (`from kind_fixtures import second_kind  # noqa: F401`), as
other shared fixtures are; it isn't in conftest.py.
"""

import pytest

from cdc_flight.core import kinds

MEMORY = "memory"
# What the reference adapter provides: the required set and the append snapshot. No capture
# objects, slots, standby, TOAST, RLS or type identity; acknowledge is real (server_confirm).
MEMORY_CAPABILITIES = kinds.REQUIRED | {"append_snapshot", "server_confirm"}
# The commands a memory source would deploy (all of them, until a capability refusal says otherwise).
MEMORY_COMMANDS = kinds.COMMANDS


def _no_credentials(value):
    return (), (), ()


@pytest.fixture
def second_kind(monkeypatch):
    kind = kinds.Kind(
        name=MEMORY,
        stored=MEMORY,
        label="Memory",
        section=MEMORY,
        capabilities=MEMORY_CAPABILITIES,
        commands=MEMORY_COMMANDS,
        types=kinds.KINDS[kinds.POSTGRES].types,  # the reference adapter's cells are PostgreSQL's
        credentials=lambda: _no_credentials,
    )
    monkeypatch.setitem(kinds.KINDS, MEMORY, kind)
    monkeypatch.setattr(kinds, "_MAPPINGS", {})
    monkeypatch.setattr(kinds, "_baked", None)
    yield kind
