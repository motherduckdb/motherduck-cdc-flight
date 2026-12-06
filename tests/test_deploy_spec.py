"""A kind's deploy spec (core.deploy_spec), reached through core.kinds.Kind.deploy: PostgreSQL's is
today's deploy rules, and every spec module is pure (core.kinds reaches it from every command)."""

import ast
import sys
from pathlib import Path

from authority_scan import _imports, _path, _source
from srcscan import src_files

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
    assert df.KIND_KEY in df.SCHEMA[""] and "postgres" not in df.SCHEMA[""]  # chosen per type
    assert set(pg.SPEC.source_commands) | set(pg.SPEC.destructive) <= kinds.COMMANDS


SPEC_MODULES = [
    p
    for p in src_files(SRC / "cdc_flight/sources")
    if p.name == "deploy_spec.py" and p.parent.parent.name == "sources"
]
DRIVERS = ("psycopg", "psycopg2", "pymysql", "pymysqlreplication", "paramiko")


def _top_imports(path):
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and not node.level:
            yield node.module


def test_every_spec_module_imports_only_the_standard_library_and_core():
    """A spec module is reached from every command (core.kinds' factory), so it imports no driver,
    no TLS module, no tunnel: only the standard library and cdc_flight.core. Every
    sources/*/deploy_spec.py, registered or not (MySQL's isn't yet)."""
    assert {p.parent.name for p in SPEC_MODULES} >= {"postgres", "mysql"}
    core_spec = SRC / "cdc_flight/core/deploy_spec.py"
    for path in [core_spec, *SPEC_MODULES]:
        for name in _top_imports(path):
            top = name.split(".")[0]
            allowed = top in sys.stdlib_module_names or name.startswith("cdc_flight.core")
            assert allowed, (path, name)


def test_every_spec_modules_closure_has_no_tls_tunnel_or_driver():
    """What matters is the closure (the authority scan follows imports inside functions too): a
    spec's whole import graph stays in core, never reaching core.tls, core.tunnel or a driver."""
    for path in SPEC_MODULES:
        start = ".".join(path.relative_to(SRC / "cdc_flight").with_suffix("").parts)
        pending, reached = {start}, set()
        while pending:
            name = pending.pop()
            if name in reached:
                continue
            reached.add(name)
            pending |= set(_imports(ast.parse(_source(name))))
        kind = path.parent.name
        allowed_packages = {"__init__", "core", "sources", f"sources.{kind}", start}
        outside = {m for m in reached if m not in allowed_packages and not m.startswith("core.")}
        assert outside == set(), (start, sorted(outside))
        tls = {m for m in reached if m.startswith(("core.tls", "core.tunnel"))}
        assert tls == set(), (start, sorted(tls))
        for name in reached:
            drivers = {n for n in _top_imports(_path(name)) if n.split(".")[0] in DRIVERS}
            assert drivers == set(), (start, name, sorted(drivers))


def test_the_mysql_package_marker_imports_nothing():
    """sources/mysql/__init__.py runs whenever the spec or the credential parser is imported."""
    init = SRC / "cdc_flight/sources/mysql/__init__.py"
    assert list(_top_imports(init)) == []
