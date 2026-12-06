"""A kind's deploy spec (core.deploy_spec), reached through core.kinds.Kind.deploy: PostgreSQL's is
today's deploy rules, and every spec module is pure (core.kinds reaches it from every command)."""

import ast
import sys
from pathlib import Path

from cdc_flight.core import kinds
from cdc_flight.core.deploy_spec import DeploySpec
from cdc_flight.deploy import build_flight
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.sources.postgres import deploy_spec as pg

SRC = Path(__file__).resolve().parents[1] / "src"


def test_postgres_reaches_its_spec_through_the_registry():
    spec = kinds.get(kinds.POSTGRES).deploy()
    assert spec is pg.SPEC and isinstance(spec, DeploySpec)
    assert df.SPEC is spec
    assert build_flight.PG_COMMANDS == spec.source_commands
    assert df.DESTRUCTIVE == spec.destructive == ("epoch", "delete-source")
    assert spec.extra is None and spec.bake_kind is False  # no PostgreSQL stub changes


def test_postgres_spec_is_todays_deploy_file_shape():
    assert pg.SPEC.top_level_keys == {"pg_ca", "pg_ca_file"}
    assert pg.SPEC.section_keys == df.SCHEMA["postgres"]
    assert pg.SPEC.top_level_keys <= df.SCHEMA[""]
    assert set(pg.SPEC.source_commands) | set(pg.SPEC.destructive) <= kinds.COMMANDS


def test_every_spec_module_imports_only_the_standard_library_and_core():
    """A spec module is reached from every command (core.kinds' factory), so it imports no driver,
    no TLS module, no tunnel: only the standard library and cdc_flight.core."""
    for kind in kinds.KINDS.values():
        if kind.deploy is None:
            continue
        module = sys.modules[type(kind.deploy()).__module__]  # core.deploy_spec
        spec_module = sys.modules[kind.deploy().validate.__module__]
        for mod in {module, spec_module}:
            for node in ast.walk(ast.parse(Path(mod.__file__).read_text())):
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom) and not node.level:
                    names = [node.module]
                else:
                    continue
                for name in names:
                    top = name.split(".")[0]
                    allowed = top in sys.stdlib_module_names or name.startswith("cdc_flight.core")
                    assert allowed, (mod.__name__, name)
