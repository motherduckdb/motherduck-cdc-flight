"""The source-kind registry (core/kinds.py): Kind, KINDS, the store's kind, the
baked kind, and the test-only second kind (tests/kind_fixtures.py)."""

import ast
from pathlib import Path

import pytest
from kind_fixtures import MEMORY, second_kind  # noqa: F401 (fixture)
from srcscan import SRC, dotted, is_shim, src_files

from cdc_flight.core import adapter as core_adapter
from cdc_flight.core import kinds
from cdc_flight.core.errors import SourceMismatch
from cdc_flight.sources.postgres import credentials
from cdc_flight.sources.postgres.types import PostgresTypes


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(kinds, "_baked", None)
    monkeypatch.setattr(kinds, "_MAPPINGS", {})


# --- the registry -------------------------------------------------------------------------


def test_postgres_is_the_one_shipped_kind():
    assert set(kinds.KINDS) == {kinds.POSTGRES}
    pg = kinds.KINDS[kinds.POSTGRES]
    assert pg.name == kinds.POSTGRES and pg.stored is None and pg.section == "postgres"
    assert kinds.REQUIRED <= pg.capabilities <= kinds.CAPABILITIES
    assert "resume_token" not in pg.capabilities  # PostgreSQL's stream returns None
    assert {"capture_objects", "skip_to_position", "standby", "server_confirm"} <= pg.capabilities
    assert pg.commands == kinds.COMMANDS


def test_each_registered_name_is_its_kinds_name():
    assert all(kind.name == name for name, kind in kinds.KINDS.items())


def test_the_commands_are_build_flights_entry_points():
    from cdc_flight.deploy import build_flight

    # The org-wide Setup Flight isn't a source's command.
    assert kinds.COMMANDS == set(build_flight.ENTRY) - build_flight.ORG_COMMANDS


def test_the_factories_build_the_kinds_parts():
    pg = kinds.KINDS[kinds.POSTGRES]
    assert isinstance(pg.types(), PostgresTypes)
    assert pg.credentials() is credentials.dsn_parts
    from cdc_flight.sources.postgres.adapter import PostgresAdapter

    assert type(pg.adapter()) is PostgresAdapter
    assert pg.adapter() is not pg.adapter()  # a new adapter per call: a run builds one


@pytest.mark.parametrize(
    "change, error",
    [
        (dict(capabilities=frozenset({"stream"})), "lacks"),
        (dict(capabilities=kinds.REQUIRED | {"teleport"}), "unknown capabilities"),
        (dict(commands=frozenset({"ingest", "fly"})), "unknown commands"),
    ],
)
def test_a_kind_record_is_checked_when_built(change, error):
    base = dict(
        name="x",
        stored="x",
        label="X",
        section="x",
        capabilities=kinds.REQUIRED,
        commands=frozenset({"ingest"}),
        types=object,
        credentials=object,
    )
    with pytest.raises(ValueError, match=error):
        kinds.Kind(**{**base, **change})


def test_a_kinds_formats_come_from_the_format_registry():
    from cdc_flight.core.log import formats

    assert kinds.KINDS[kinds.POSTGRES].formats == formats.versions(kinds.POSTGRES) == (2, 3)


def test_the_kind_names_agree_with_the_format_registry():
    """One spelling per kind across the two registries, and every registered kind has formats.
    The format registry may name a kind not registered yet (mysql's formats land before its
    adapter registers it), never the reverse."""
    from cdc_flight.core.log import formats

    assert formats.POSTGRES == kinds.POSTGRES
    assert set(kinds.KINDS) <= set(formats.kinds())
    assert all(kind.formats for kind in kinds.KINDS.values())


def test_the_second_kind_has_no_formats_of_its_own(second_kind):  # noqa: F811
    assert second_kind.formats == ()


# --- the store's kind -----------------------------------------------------------------------


def test_null_or_postgres_is_postgres_and_anything_else_is_refused():
    assert kinds.of_store(None).name == kinds.of_store("postgres").name == kinds.POSTGRES
    assert kinds.check(None) == kinds.check("postgres") == kinds.POSTGRES
    assert kinds.supported(None) and kinds.supported("postgres")
    assert not kinds.supported("mysql")
    with pytest.raises(
        SourceMismatch, match="^unsupported source kind 'mysql': this build supports postgres$"
    ):
        kinds.of_store("mysql")
    with pytest.raises(SourceMismatch, match="^unsupported source kind 'mysql'"):
        kinds.get("mysql")


def test_the_mapping_is_one_instance_per_kind_through_the_registry():
    found = kinds.mapping("postgres")
    assert isinstance(found, PostgresTypes)
    # The frozen shim keeps 0.4.0's None-is-PostgreSQL (with a DeprecationWarning since 0.5.0);
    # kinds.mapping needs the store's kind.
    with pytest.warns(DeprecationWarning, match="without a source kind"):
        legacy = (core_adapter.mapping(None), core_adapter.mapping(core_adapter.LEGACY))
    assert legacy[0] is found is legacy[1]
    with pytest.raises(ValueError, match="needs the store's kind"):
        kinds.mapping(None)
    with pytest.raises(ValueError, match="unknown source kind 'mysql'"):
        kinds.mapping("mysql")
    with pytest.raises(ValueError, match="unknown source kind 'mysql'"):
        core_adapter.mapping("mysql")


def test_credential_parsers_are_each_kinds():
    assert kinds.credential_parsers() == (credentials.dsn_parts,)


# --- the baked kind --------------------------------------------------------------------------


def test_nothing_baked_is_postgres_and_a_bake_is_once():
    assert kinds.baked() is None
    kinds.bake("postgres")
    kinds.bake("postgres")  # the same bake again is fine
    assert kinds.baked() == "postgres"


def test_an_unregistered_bake_is_refused_before_anything_runs():
    with pytest.raises(SourceMismatch, match="unsupported source kind 'mysql'"):
        kinds.bake("mysql")
    assert kinds.baked() is None


def test_a_second_different_bake_raises(second_kind):  # noqa: F811
    kinds.bake("postgres")
    with pytest.raises(SourceMismatch, match="already baked as 'postgres'"):
        kinds.bake(MEMORY)


# --- the test-only second kind -----------------------------------------------------------------


def test_the_second_kind_registers_only_inside_its_fixture(second_kind):  # noqa: F811
    assert set(kinds.KINDS) == {kinds.POSTGRES, MEMORY}
    assert kinds.of_store(MEMORY) is second_kind
    assert kinds.check(MEMORY) == MEMORY and kinds.supported(MEMORY)
    assert "capture_objects" not in second_kind.capabilities
    assert kinds.credential_parsers()[1]("mysql://u:p@h/db") == ((), (), ())
    with pytest.raises(SourceMismatch, match="this build supports memory, postgres$"):
        kinds.get("mysql")


def test_the_second_kind_is_gone_after_its_fixture():
    assert set(kinds.KINDS) == {kinds.POSTGRES}
    assert not kinds.supported(MEMORY)


# --- dispatch hygiene --------------------------------------------------------------


def test_only_the_registry_imports_a_sources_composite_adapter():
    """core/kinds.py's adapter factory is the one core import of a source's adapter module
    (test_authority's adapter_moves pins the rest of src, and how the scan counts its reach)."""
    found = set()
    for path in src_files():
        name = dotted(path)
        if not name.startswith("core.") or is_shim(path):
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom) and (node.module or "").endswith(".adapter"):
                if (node.module or "").startswith("cdc_flight.sources."):
                    found.add(name)
    assert found == {"core.kinds"}


def test_no_core_module_compares_a_kinds_name():
    """Capability flags, never `if kind ==` (R8's rule): core never compares a kind's
    name with a literal, apart from the registry itself."""
    offenders = []
    for path in src_files():
        name = dotted(path)
        if not name.startswith("core.") or name == "core.kinds" or is_shim(path):
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Compare):
                text = ast.unparse(node)
                if "kind" in text and any(
                    isinstance(c, ast.Constant) and c.value in ("postgres", "mysql", MEMORY)
                    for c in ast.walk(node)
                ):
                    offenders.append(f"{name}: {text}")
    assert offenders == []


def test_the_sources_ddl_has_the_kind_column():
    from cdc_flight import ops_schema

    columns = [c.split()[0] for c in ops_schema.SOURCES["sources"].split(",")]
    assert columns[-1] == "source_kind"
    assert "source_kind VARCHAR" in ops_schema.SOURCES["sources"]
    assert Path(SRC / "ops_schema.py").exists()


# --- cli resolves the kind before any connection -------------------------------------------------


def _args(owner=None):
    from types import SimpleNamespace

    return SimpleNamespace(owner=owner)


def test_cli_resolves_postgres_when_nothing_is_baked(monkeypatch):
    from cdc_flight import cli

    monkeypatch.setenv("CDC_HEARTBEAT_WRITER", "external")
    assert cli.resolve_kind(_args()).name == kinds.POSTGRES  # postgres has standby


def test_cli_refuses_read_replica_mode_for_a_kind_without_standby(monkeypatch, second_kind):  # noqa: F811
    from cdc_flight import cli

    kinds.bake(MEMORY)
    monkeypatch.setenv("CDC_HEARTBEAT_WRITER", "external")
    with pytest.raises(
        SourceMismatch, match="^read-replica mode isn't available for a Memory source$"
    ):
        cli.resolve_kind(_args())
    monkeypatch.delenv("CDC_HEARTBEAT_WRITER")
    with pytest.raises(SourceMismatch, match="read-replica mode isn't available"):
        cli.resolve_kind(_args('{"source_id": "s", "heartbeat_writer": "external"}'))
    assert cli.resolve_kind(_args('{"source_id": "s"}')).name == MEMORY  # self: fine
    assert cli.resolve_kind(_args("not json")).name == MEMORY  # the action refuses it itself


def test_cli_resolves_the_kind_before_dispatch():
    """resolve_kind runs right after argument parsing, before any command's code."""
    import inspect

    from cdc_flight import cli

    source = inspect.getsource(cli.main)
    assert source.index("resolve_kind(args)") < source.index("table_action_main(args)")
    assert source.index("resolve_kind(args)") < source.index("IngestConfig.from_env()")


def test_a_kinds_label_is_its_deploy_specs():
    """One owner-facing name per kind: the registry's label is the deploy spec's (run-time code
    words its refusals from the registry, without loading the deploy spec)."""
    for kind in kinds.KINDS.values():
        assert kind.label and kind.deploy is not None
        assert kind.deploy().label == kind.label


def test_the_capability_refusal_names_the_kind_by_its_label():
    from cdc_flight.core.actions import action_types

    text = action_types.CAPABILITY_ABSENT.format(
        action="skip-to-lsn", kind=kinds.KINDS[kinds.POSTGRES].label
    )
    assert text == "skip-to-lsn isn't available for a PostgreSQL source"
