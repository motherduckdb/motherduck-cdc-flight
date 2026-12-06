"""PostgreSQL's facade over the shared tunnel engine (sources/postgres/ssh_tunnel.py over
core/tunnel/ssh.py): the error classes PostgreSQL code catches, the conversion at every raising
entry, the one baked state, and that nothing else in PostgreSQL's code reaches the engine."""

import ast
import copy
import importlib
from pathlib import Path

import psycopg2
import pytest

from cdc_flight.core.tunnel import ssh as engine
from cdc_flight.sources.postgres import ssh_tunnel as facade

# The flat name deployed stubs import (`from cdc_flight import ssh_tunnel`), resolved by name as
# a stub's import resolves it: code never imports an alias statically (test_layout).
alias = importlib.import_module("cdc_flight.ssh_tunnel")

SRC = Path(__file__).resolve().parents[1] / "src" / "cdc_flight"
SETTINGS = dict(
    host="bastion.example.com",
    port=22,
    user="cdc_tunnel",
    host_key="ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJ+1Cm9rUfFsNmR8U0E2xOPt7dcy9WkSaYb2Ma3cyVxt",
    secret="cdc_ssh",
)


@pytest.fixture(autouse=True)
def clean():
    facade._reset()
    yield
    facade._reset()


def test_the_alias_is_the_facade_and_its_classes_are_both_kinds_of_error():
    assert alias is facade  # deployed stubs call cdc_flight.ssh_tunnel.bake: unchanged
    assert issubclass(facade.TunnelError, engine.TunnelError)
    assert issubclass(facade.TunnelError, psycopg2.OperationalError)
    assert issubclass(facade.TunnelConfigError, engine.TunnelConfigError)
    assert issubclass(facade.TunnelConfigError, facade.TunnelError)
    # The engine's base is a RuntimeError: an OSError base can't share a class with psycopg2's.
    assert issubclass(engine.TunnelError, RuntimeError)
    assert not issubclass(engine.TunnelError, OSError)


def test_only_the_postgres_facade_imports_the_engine():
    importers = set()
    for path in SRC.rglob("*.py"):
        if path.is_relative_to(SRC / "core" / "tunnel"):
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
            if any(n.startswith("cdc_flight.core.tunnel") for n in names):
                importers.add(path.relative_to(SRC).as_posix())
    assert importers == {"sources/postgres/ssh_tunnel.py"}


def test_the_facade_holds_no_state():
    state = {"_baked", "_tunnel", "_failed", "_lock"}
    assert state.isdisjoint(vars(facade))
    assert state <= set(vars(engine))


ENGINE_ERRORS = [
    (engine.TunnelError(engine.E1.format(port=22)), facade.TunnelError, engine.E1.format(port=22)),
    (engine.TunnelError(engine.E7), facade.TunnelError, engine.E7),
    (
        engine.TunnelConfigError(engine.E6.format(secret="cdc_ssh")),
        facade.TunnelConfigError,
        engine.E6.format(secret="cdc_ssh"),
    ),
    (engine.TunnelConfigError(engine.E10), facade.TunnelConfigError, engine.E10),
    (engine.TargetChanged("the target changed"), facade.TunnelConfigError, facade.E8),
]
ENTRIES = {
    "bake": ("bake", lambda: facade.bake(SETTINGS)),
    "load_key": ("load_key", lambda: facade.load_key("cdc_ssh", {})),
    "local_port": ("local_port", lambda: facade.local_port("db.example.com", 5432)),
    "probe": ("probe", lambda: facade.probe("db.example.com", 5432)),
}


@pytest.mark.parametrize("entry", sorted(ENTRIES))
@pytest.mark.parametrize("raised,cls,text", ENGINE_ERRORS, ids=lambda v: type(v).__name__)
def test_every_raising_entry_converts_each_engine_error(monkeypatch, entry, raised, cls, text):
    """An engine error never escapes the facade: it arrives as the PostgreSQL class (so
    `except psycopg2.Error` handlers see it as before), with the exact fixed text, and no engine
    or library exception as context."""
    name, call = ENTRIES[entry]
    error = copy.copy(raised)

    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(engine, name, fail)
    with pytest.raises(cls) as exc:
        call()
    assert type(exc.value) is cls
    assert str(exc.value) == text
    assert isinstance(exc.value, psycopg2.OperationalError)
    assert exc.value.__context__ is None and exc.value.__cause__ is None


def test_a_refused_forward_is_converted_too(monkeypatch):
    monkeypatch.setattr(engine, "forward_refused", lambda before: engine.TunnelError("E4 text"))
    error = facade.forward_refused(0)
    assert type(error) is facade.TunnelError and str(error) == "E4 text"
    monkeypatch.setattr(engine, "forward_refused", lambda before: None)
    assert facade.forward_refused(0) is None


def test_one_baked_state_seen_through_either_name():
    alias.bake(SETTINGS)
    assert engine.baked() == facade.baked() == engine.check_settings(SETTINGS)
    with pytest.raises(engine.TunnelConfigError, match="already baked differently"):
        engine.bake({**SETTINGS, "port": 2222})
    facade._reset()
    engine.bake(SETTINGS)
    assert alias.baked() == engine.baked()
    with pytest.raises(facade.TunnelConfigError, match="already baked differently"):
        alias.bake({**SETTINGS, "port": 2222})
