"""The 0.4.0 layout (dev-docs/sources.md): three zones, and the aliases left at the old paths.

- core/ never reaches PostgreSQL code (psycopg, psycopg2 or a sources.postgres module) except
  through a capability module; the closure follows every import, function-level ones included,
  and a computed import (importlib) in core is a failure, not a blind spot.
- sources/<kind>/ imports only core.* and its own package: never a flat module, another kind,
  or duckdb. Its capability modules import less: the core's adapter types and errors, config
  helpers, the format bindings and their own package.
- The flat modules left at cdc_flight/ are a pinned set, each with its reason.
- Each module moved in R6 left an alias shim at its old path, of one exact form. Nothing in
  src, scripts or tests imports or names a shim (tests/reference, frozen copies, are exempt
  by rule). The names deployed stubs import (STUB_PATHS) and the frozen references import
  (REF_PATHS) resolve, through their shims.
"""

import ast
import hashlib
import importlib
import re
import sys
from pathlib import Path

import pytest
from authority_scan import dynamic_imports
from srcscan import SRC, dotted, is_shim, src_files

ROOT = SRC.parents[1]
REFERENCE = ROOT / "tests/reference"

# Old flat module -> its module since R6. Each old path holds an alias shim.
MOVED = {
    "action_base": "core.actions.action_base",
    "action_flight": "core.actions.action_flight",
    "action_types": "core.actions.action_types",
    "append_action": "core.actions.append_action",
    "append_apply": "core.apply.append_apply",
    "append_backfill": "core.backfill.append_backfill",
    "apply": "core.apply.apply",
    "apply2": "core.apply.apply2",
    "apply_run": "core.apply.apply_run",
    "attach": "core.apply.attach",
    "audits": "core.ops.audits",
    "backfill": "core.backfill.backfill",
    "catalog_checks": "core.apply.catalog_checks",
    "chain": "core.runtime.chain",
    "compact": "core.log.compact",
    "config": "core.runtime.config",
    "deletes_mode": "core.apply.deletes_mode",
    "distribution": "core.runtime.distribution",
    "drop_mode": "core.apply.drop_mode",
    "epoch": "sources.postgres.epoch",
    "exclusion": "core.apply.exclusion",
    "expiry": "core.log.expiry",
    "flight_schedules": "core.runtime.flight_schedules",
    "format2": "core.log.format2",
    "format3": "core.log.format3",
    "generation_commands": "core.backfill.generation_commands",
    "generation_spec": "core.backfill.generation_spec",
    "generation_spec_text": "core.backfill.generation_spec_text",
    "generations": "core.backfill.generations",
    "hold_codes": "core.ops.hold_codes",
    "ingest_common": "core.log.ingest_common",
    "ingest_log": "core.log.ingest_log",
    "ingest_log2": "core.log.ingest_log2",
    "lifecycle_commands": "core.backfill.lifecycle_commands",
    "lifecycle_spec": "core.backfill.lifecycle_spec",
    "lifecycle_spec_text": "core.backfill.lifecycle_spec_text",
    "mirror": "core.apply.mirror",
    "mirror2": "core.apply.mirror2",
    "ops": "core.ops.ops",
    "ops_apply": "core.ops.ops_apply",
    "ops_cleanup": "core.ops.ops_cleanup",
    "ops_compact": "core.ops.ops_compact",
    "ops_init": "core.ops.ops_init",
    "pg_ca": "sources.postgres.ca",
    "pg_connect": "sources.postgres.connect",
    "pgoutput": "sources.postgres.pgoutput",
    "positions": "sources.postgres.positions",
    "preflight": "sources.postgres.preflight",
    "publication_commands": "core.backfill.publication_commands",
    "rds_global_ca": "core.tls.rds_global_ca",
    "releases": "core.ops.releases",
    "replication": "sources.postgres.replication",
    "retention": "core.log.retention",
    "retention2": "core.log.retention2",
    "retention_common": "core.log.retention_common",
    "row_security": "sources.postgres.row_security",
    "runtime": "core.runtime.runtime",
    "label_cli": "core.ops.label_cli",
    "ops_ingest": "core.ops.ops_ingest",
    "source_label": "core.ops.source_label",
    "spool2": "core.log.spool2",
    "sql_fold": "core.apply.sql_fold",
    "sql_path": "core.apply.sql_path",
    "ssh_tunnel": "sources.postgres.ssh_tunnel",
    "standby": "sources.postgres.standby",
    "standby_backfill": "core.backfill.standby_backfill",
    "table_actions": "core.backfill.table_actions",
    "table_set": "core.backfill.table_set",
    "text_settings": "sources.postgres.text_settings",
    # Moved again in G2e: the PostgreSQL path is an alias too.
    "type_identity": "core.apply.type_identity",
    "unit_progress": "core.log.unit_progress",
    "unit_store": "core.log.unit_store",
    # The 0.5.0 module cleanup, group 1 (G1a-G1c).
    "quarantine_flight": "core.actions.quarantine_flight",
    # Group 2 (G2a).
    "ingest": "core.log.ingest",
    "ingest_backend": "core.log.ingest_backend",
    "explain": "core.runtime.explain",
    "flightlog": "core.runtime.flightlog",
    "logredact": "core.runtime.logredact",
    "run_logs": "core.runtime.run_logs",
    # G2b.
    "bootstrap": "core.log.bootstrap",
    # G2c.
    "membership": "core.actions.membership",
    # G2d.
    "delete_source": "core.actions.delete_source",
    # G2e.
    "tables_cli": "core.ops.tables_cli",
}
# Where a move happened, for its alias text; every other MOVED entry moved in R6.
MOVED_IN = {
    name: "the 0.5.0 module cleanup"
    for name in (
        "action_base",
        "action_flight",
        "bootstrap",
        "delete_source",
        "explain",
        "flightlog",
        "ingest",
        "ingest_backend",
        "label_cli",
        "logredact",
        "membership",
        "ops_ingest",
        "quarantine_flight",
        "rds_global_ca",
        "run_logs",
        "source_label",
        "tables_cli",
        "type_identity",
    )
}

# Deployed Flight stubs import these by their flat names (build_flight.STUB and the bake
# lines); a stub already deployed must keep resolving, so their shims are permanent.
STUB_PATHS = {"pg_ca", "ssh_tunnel", "drop_mode", "deletes_mode", "run_logs"}
# The frozen references (tests/reference) import these flat names; they're never edited.
REF_PATHS = {"config", "ingest_common", "pgoutput", "unit_store", "format2", "format3"}
# Updated when tests/reference/spool2_ref.py was added (the spool before it read the neutral
# message, for the PostgreSQL equivalence test); the copies already there are unchanged.
REFERENCE_SHA256 = "504f3859c7e8f9af7b5898db5c6d180d311b4edd16f55fd4097dec811ddfef8d"

# The modules still at cdc_flight/, each with why it isn't in core/ or sources/ yet.
FLAT = {
    "__init__": "the package",
    "cli": "the Flight entry: deployed stubs import cdc_flight.cli",
    "delete_source_flight": "imports sources.postgres directly: waits on kind dispatch (D2)",
    "epoch_flight": "imports sources.postgres directly: waits on kind dispatch (D2)",
    "membership_flight": "imports sources.postgres directly: waits on kind dispatch (D2)",
    "backfill2": "a deprecated alias of backfill's names (not an R6 shim): removed later",
    "store": "the store's kind dispatch (R7)",
    "source": "the source's kind dispatch (R7)",
    "ops_schema": "the notifier build embeds it by flat name (build_notifier.MODULES)",
    "alert_rules": "the notifier build embeds it by flat name (build_notifier.MODULES)",
    "alert_view": "the notifier build embeds it by flat name (build_notifier.MODULES)",
    "notifier": "the notifier build embeds it by flat name (build_notifier.MODULES)",
}

# A command's view of PostgreSQL from core: exactly the modules (sources.postgres) core imports
# (pinned both ways below, so a stale entry fails); the closure stops at them. Since D2 step 4f:
# the adapter (kinds.py's factory), credentials (kinds.py, logredact), deploy_spec (kinds.py),
# stream (bootstrap's frozen 0.4.0 re-export, until 0.5.0) and types (kinds.py only, since 4g).
CAPABILITIES = {
    f"sources.postgres.{name}"
    for name in ("adapter", "credentials", "deploy_spec", "stream", "types")
}  # fmt: skip
# What PostgresAdapter's members import (pinned exactly below): each is held to
# CAPABILITY_IMPORTS too, since the core reaches them through the adapter (D2 step 4f, 41's Q1).
MEMBER_TARGETS = {
    f"sources.postgres.{name}"
    for name in ("append_add", "capture", "capture_objects", "catalog", "chunks", "connect",
                 "epoch", "faults", "marker", "positions", "preflight", "reads", "retention",
                 "session", "slots", "snapshot", "stream")
}  # fmt: skip
# A member target outside the restriction, with its reason.
MEMBER_TARGET_EXCEPTIONS = {
    "sources.postgres.epoch": "the `identity` member reads epoch.identify; epoch.py is the epoch "
    "command's own module and imports the ingest lease (core.log.ingest_log)",
}
# What a capability module may import besides its own package.
CAPABILITY_IMPORTS = {
    "core.adapter",
    "core.deploy_spec",
    "core.errors",
    "core.runtime.config",
    "core.log.format2",
    "core.log.format3",
}
PG_DRIVERS = {"psycopg", "psycopg2"}

SHIM = '''"""Alias: `cdc_flight.{old}` is `cdc_flight.{new}` (moved in {when}).
Importing either name gives the same module object, so patches and attributes are shared."""

import sys

from cdc_flight.{package} import {name} as _m

sys.modules[__name__] = _m
'''

MODULES = {dotted(p): p for p in src_files(shims=True)}


def _resolve(name):
    """A module name with any alias followed (an old flat name -> its moved module)."""
    return MOVED.get(name, name)


def imports(text, follow=True):
    """(cdc_flight modules, top-level external packages) a module's source imports, at any
    depth (function-level imports too); cdc_flight names are dotted without the prefix,
    aliases followed unless not `follow` (the names as written)."""
    ours, external = set(), set()
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module == "cdc_flight":
                ours |= {a.name for a in node.names}
            elif node.module.startswith("cdc_flight."):
                base = node.module.removeprefix("cdc_flight.")
                for a in node.names:  # `from cdc_flight.core.log import format3`
                    sub = f"{base}.{a.name}"
                    ours.add(sub if sub in MODULES else base)
            else:
                external.add(node.module.split(".")[0])
        elif isinstance(node, ast.Import):
            for a in node.names:
                if a.name.startswith("cdc_flight."):
                    ours.add(a.name.removeprefix("cdc_flight."))
                else:
                    external.add(a.name.split(".")[0])
    return ({_resolve(m) for m in ours} if follow else ours), external


def _imports(name):
    """A module's imports; a name that isn't a module (`from cdc_flight import __version__`)
    imports nothing."""
    return imports(MODULES[name].read_text()) if name in MODULES else (set(), set())


def core_violations(name, imports_of=_imports):
    """What a core module reaches that it mustn't: a PostgreSQL driver, or a sources module
    other than a capability (whose own imports aren't followed). Also any computed import
    on the way, which the closure couldn't follow."""
    seen, todo, bad = set(), [name], set()
    while todo:
        module = todo.pop()
        if module in seen:
            continue
        seen.add(module)
        if module in CAPABILITIES:
            continue
        if module.startswith("sources."):
            bad.add(module)
            continue
        ours, external = imports_of(module)
        bad |= {f"{module} imports {d}" for d in external & PG_DRIVERS}
        todo += sorted(ours)
    return bad


# --- zone 1: core ---------------------------------------------------------------------


def test_core_never_reaches_postgresql_but_through_a_capability():
    core = sorted(m for m in MODULES if m.startswith("core.") and not is_shim(MODULES[m]))
    assert core, "no core modules found"
    assert {m: v for m in core if (v := core_violations(m))} == {}


def test_core_has_no_import_the_closure_cannot_see():
    found = {
        m: lines
        for m, p in MODULES.items()
        if m.startswith("core") and (lines := dynamic_imports(p.read_text()))
    }
    assert found == {}


def test_canary_core_reaching_postgresql_fails():
    """A core module importing a non-capability PostgreSQL module, directly, through a flat
    alias, at function level or via an intermediate core module, and one importing a driver."""
    fake = {
        "core.a": "def f():\n    from cdc_flight import pg_connect\n",
        "core.b": "from cdc_flight.core.c import x\n",
        "core.c": "import psycopg2\n",
        "core.d": "from cdc_flight.sources.postgres import stream\n",  # a capability: fine
    }

    def imports_of(name):
        return imports(fake[name]) if name in fake else _imports(name)

    assert core_violations("core.a", imports_of) == {"sources.postgres.connect"}
    assert core_violations("core.b", imports_of) == {"core.c imports psycopg2"}
    assert core_violations("core.d", imports_of) == set()
    assert dynamic_imports("import importlib\nimportlib.import_module('cdc_flight.preflight')\n")


# --- zone 2: sources ------------------------------------------------------------------


def source_violations(name, text):
    kind = name.split(".")[1]
    ours, external = imports(text)
    bad = {f"external {e}" for e in external & {"duckdb"}}
    for module in ours:
        if module.startswith(f"sources.{kind}") or module.startswith("core."):
            continue
        bad.add(module)  # a flat module, another kind, or the sources package itself
    if name in (CAPABILITIES | MEMBER_TARGETS) - set(MEMBER_TARGET_EXCEPTIONS):
        bad |= {m for m in ours if m.startswith("core.") and m not in CAPABILITY_IMPORTS}
    return bad


def core_postgresql_imports():
    """The sources.postgres modules core imports (any depth: function-level imports too)."""
    found = set()
    for name, path in MODULES.items():
        if name.startswith("core.") and not is_shim(path):
            found |= {m for m in imports(path.read_text())[0] if m.startswith("sources.postgres.")}
    return found


def adapter_member_imports():
    """The sources.postgres modules each PostgresAdapter member (method or property) imports."""
    tree = ast.parse(MODULES["sources.postgres.adapter"].read_text())
    (cls,) = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "PostgresAdapter"]
    found = set()
    for member in cls.body:
        if isinstance(member, ast.FunctionDef):
            ours = imports(ast.unparse(member))[0]
            found |= {m for m in ours if m.startswith("sources.postgres.")}
    return found


def test_capabilities_are_exactly_what_core_imports():
    assert core_postgresql_imports() == CAPABILITIES


def test_only_the_kind_registry_imports_the_postgresql_type_mapping():
    """D2 step 4g: mirror and sql_fold take the mapping from the registry (kinds.mapping)."""
    importers = {
        name
        for name, path in MODULES.items()
        if name.startswith("core.")
        and not is_shim(path)
        and "sources.postgres.types" in imports(path.read_text())[0]
    }
    assert importers == {"core.kinds"}


def test_member_targets_are_exactly_what_the_adapters_members_import():
    assert adapter_member_imports() == MEMBER_TARGETS
    # Exactly one exception (41, #210): a second needs this line edited too.
    assert set(MEMBER_TARGET_EXCEPTIONS) == {"sources.postgres.epoch"}


def test_canary_a_member_target_importing_core_past_the_allowed_set_fails():
    assert source_violations(
        "sources.postgres.catalog", "from cdc_flight.core.apply import apply\n"
    ) == {"core.apply.apply"}
    assert (
        source_violations("sources.postgres.epoch", "from cdc_flight.core.log import ingest_log\n")
        == set()
    )


def test_a_source_package_imports_only_core_and_itself():
    sources = [m for m in MODULES if m.startswith("sources.") and not is_shim(MODULES[m])]
    assert "sources.postgres.preflight" in sources
    found = {m: v for m in sources if (v := source_violations(m, MODULES[m].read_text()))}
    assert found == {}


def test_canary_a_source_reaching_past_its_zone_fails():
    assert source_violations("sources.postgres.epoch", "import duckdb\n") == {"external duckdb"}
    assert source_violations("sources.postgres.epoch", "from cdc_flight import cli\n") == {"cli"}
    assert source_violations(
        "sources.postgres.epoch", "def f():\n    from cdc_flight.sources.mysql import x\n"
    ) == {"sources.mysql"}
    assert source_violations("sources.postgres.epoch", "from cdc_flight import config\n") == set()
    assert source_violations(
        "sources.postgres.stream", "from cdc_flight.core.apply import apply\n"
    ) == {"core.apply.apply"}


# --- zone 3: flat, and the aliases ----------------------------------------------------


def test_the_flat_modules_are_the_pinned_set():
    flat = {m for m, p in MODULES.items() if "." not in m and not is_shim(p)}
    flat -= {"core", "sources", "deploy"}  # packages
    assert flat == set(FLAT)


def test_each_moved_module_left_one_exact_alias():
    shims = {p.stem for p in src_files(shims=True) if p.parent == SRC and is_shim(p)}
    assert shims == set(MOVED)
    for old, new in MOVED.items():
        package, _, name = new.rpartition(".")
        when = MOVED_IN.get(old, "R6 of the 0.4.0 refactor")
        expected = SHIM.format(old=old, new=new, package=package, name=name, when=when)
        assert (SRC / f"{old}.py").read_text() == expected, old
        assert MODULES[new] and not is_shim(MODULES[new]), new


@pytest.mark.parametrize("old", sorted(MOVED))
def test_an_alias_is_its_target_module(old):
    assert importlib.import_module(f"cdc_flight.{old}") is importlib.import_module(
        f"cdc_flight.{MOVED[old]}"
    )


def _tracked(root, pattern="*.py"):
    return sorted(p for p in root.rglob(pattern) if "__pycache__" not in p.parts)


def test_nothing_imports_or_names_an_alias():
    """Code imports the moved module, never its alias; and no test reads an alias's file in
    place of the code (a source scan of a shim passes vacuously); the file names are
    checked in tests and scripts, where a path is read. tests/reference, frozen
    copies of old code, is exempt by rule: it keeps its old imports (REF_PATHS)."""
    files = [p for p in src_files() if not is_shim(p)]
    files += _tracked(ROOT / "scripts")
    files += [p for p in _tracked(ROOT / "tests") if REFERENCE not in p.parents]
    imported, named = {}, {}
    path_of = re.compile(r"cdc_flight/(" + "|".join(MOVED) + r")\.py\b")
    for path in files:
        text = path.read_text()
        tree = ast.parse(text)
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                if node.module == "cdc_flight":
                    names = [a.name for a in node.names]
                elif node.module.startswith("cdc_flight."):
                    names = [node.module.removeprefix("cdc_flight.")]
            elif isinstance(node, ast.Import):
                names = [a.name.removeprefix("cdc_flight.") for a in node.names]
            hits = sorted(n for n in names if n in MOVED)
            if hits:
                imported.setdefault(path.relative_to(ROOT).as_posix(), []).extend(hits)
        checked = SRC not in path.parents and path.name != "test_layout.py"
        if checked and (hits := path_of.findall(text)):
            named[path.relative_to(ROOT).as_posix()] = sorted(set(hits))
    assert imported == {}
    assert named == {}


def test_the_names_deployed_stubs_import_resolve_through_permanent_aliases():
    """build_flight's stub text imports `from cdc_flight import X` (the template and the bake
    lines). Every such X is pinned here: a moved one's alias stays, since a deployed stub
    keeps importing it."""
    from cdc_flight.deploy import build_flight

    tree = ast.parse(Path(build_flight.__file__).read_text())
    texts = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)]
    named, core = set(), set()
    for text in texts:
        if isinstance(text, str):
            # Not anchored at the line start: the template's BAKE placeholder precedes one.
            named |= set(re.findall(r"from cdc_flight import (\w+)$", text, re.M))
            named |= set(re.findall(r"from cdc_flight\.(?!core )(\w+) import \w+$", text, re.M))
            core |= set(re.findall(r"from cdc_flight\.core import (\w+)$", text, re.M))
    assert named == STUB_PATHS | {"cli"}
    # A non-PostgreSQL stub's baked kind: `from cdc_flight.core import kinds` is itself the
    # deployed contract (core.kinds, pinned by tests/test_deployed_contracts.py), not an alias.
    assert core == {"kinds"}
    # A type's own stub lines (DeploySpec.bake_lines) come from its spec module: exactly MySQL's
    # bake module, the frozen bake API (bake.server_id, bake.ca, bake.ca_pem) the adapter provides.
    kind_bakes = set()
    spec_modules = [
        p
        for p in src_files(SRC / "sources")
        if p.name == "deploy_spec.py" and p.parent.parent.name == "sources"
    ]
    assert spec_modules
    for path in spec_modules:
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                kind_bakes |= set(
                    re.findall(r"from (cdc_flight\.sources\.\w+) import (\w+)$", node.value, re.M)
                )
                assert not re.search(r"from cdc_flight import \w+$", node.value, re.M), path
    assert kind_bakes == {("cdc_flight.sources.mysql", "bake")}
    assert STUB_PATHS <= set(MOVED)
    for name in named:
        importlib.import_module(f"cdc_flight.{name}")


def test_the_frozen_references_are_unchanged_and_their_imports_resolve():
    digest = hashlib.sha256()
    for path in _tracked(REFERENCE, "*"):
        if path.is_file():
            digest.update(path.relative_to(REFERENCE).as_posix().encode() + b"\0")
            digest.update(path.read_bytes() + b"\0")
    assert digest.hexdigest() == REFERENCE_SHA256
    named = set()
    for path in _tracked(REFERENCE):
        ours, _ = imports(path.read_text(), follow=False)
        named |= ours
    assert named == REF_PATHS
    assert REF_PATHS <= set(MOVED)
    for name in named:
        importlib.import_module(f"cdc_flight.{name}")


def test_the_action_command_modules_are_real_modules_never_aliases():
    """build_flight and deploy_flights load ACTION_COMMANDS' values with importlib (an Owner
    class each), which the static alias scan can't see: each value names a module itself,
    not an old flat path."""
    from cdc_flight.deploy import build_flight

    for command, module in build_flight.ACTION_COMMANDS.items():
        assert module not in MOVED, (command, module)
        assert module in MODULES and not is_shim(MODULES[module]), (command, module)
        assert importlib.import_module(f"cdc_flight.{module}").Owner


def test_ops_schema_stays_stdlib_only():
    """The notifier build embeds ops_schema verbatim (build_notifier.MODULES), and core's run_logs
    imports its RUN_LOGS DDL from the flat module: it must import nothing of the package."""
    ours, external = imports(MODULES["ops_schema"].read_text())
    assert ours == set()
    assert external <= set(sys.stdlib_module_names)


def test_no_flat_module_shadows_a_package_module_name_by_accident():
    """A flat module is either pinned (FLAT) or an alias (MOVED), never both."""
    assert set(FLAT) & set(MOVED) == set()
