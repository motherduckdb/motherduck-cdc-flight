"""flights/authority.json and flights/budgets.json against the code.

Static (AST and imports only, no I/O). Each checker takes its inputs as arguments, so the
negative canaries at the end feed it fakes and assert that it fires.
"""

import ast
import dataclasses
import importlib
import json
import re

import pytest
from authority_scan import (
    ROOT,
    _cli_roots,
    _imports,
    _source,
    action_command_modules,
    adapter_class,
    adapter_moves,
    adapter_registry,
    adapter_uses,
    build_flight,
    closure,
    dynamic_imports,
    flight_modules,
    reach,
    scan,
    scan_all,
)
from srcscan import SRC, dotted, is_shim, rel, src_files

AUTHORITY = json.loads((ROOT / "flights/authority.json").read_text())
BUDGETS = json.loads((ROOT / "flights/budgets.json").read_text())
COMMANDS = tuple(build_flight.ENTRY)
KINDS = (
    "env",
    "pg_write",
    "md_create",
    "run_flight",
    "update_flight",
    "update_dive",
    "delete_flight",
    "tls_probe",
)
SITE_FIELDS = {
    "kind", "module", "function", "token", "effect", "commands", "not_executed", "slot", "note",
}  # fmt: skip
BUDGET_FIELDS = {
    "id", "scope", "unit", "target", "admission_cap", "os_cap", "overshoot", "owner",
    "enforcer", "hard", "code", "bounds", "exhaustion", "evidence", "evidence_kind",
}  # fmt: skip
ENFORCERS = ("code", "os", "postgres", "motherduck", "ci")


def site_key(site):
    return (site["kind"], site["module"], site["function"], site["token"])


# --- checkers -------------------------------------------------------------------------


def check_sites(found, sites, reach_of):
    """Every scanned site is listed and every listed site still exists; a site's commands
    can reach its module; a message site executes nothing."""
    errors = []
    listed = {site_key(s): s for s in sites}
    for key in sorted(found - set(listed)):
        errors.append(f"unlisted site {key}: add it to flights/authority.json")
    for key in sorted(set(listed) - found):
        errors.append(f"stale site {key}: no longer in the code")
    for key, site in listed.items():
        if set(site) - SITE_FIELDS or site["kind"] not in KINDS:
            errors.append(f"{key}: unknown field or kind")
        if site["effect"] == "message" and site["commands"]:
            errors.append(f"{key}: a message site executes for no command")
        skipped = site.get("not_executed", {})
        for command in [*site["commands"], *skipped]:
            if command not in reach_of:
                errors.append(f"{key}: unknown command {command}")
            elif site["module"] not in reach_of[command]:
                errors.append(f"{key}: {command} can't reach {site['module']}")
        if site["effect"] == "message":
            continue
        # The judgement is explicit: every command that can reach the module
        # either executes the site or says why not, never both.
        reachers = {c for c, modules in reach_of.items() if site["module"] in modules}
        if set(site["commands"]) & set(skipped):
            errors.append(f"{key}: a command both executes and doesn't")
        missing = reachers - set(site["commands"]) - set(skipped)
        if missing:
            errors.append(f"{key}: no decision for {sorted(missing)} (commands or not_executed)")
        if any(not reason for reason in skipped.values()):
            errors.append(f"{key}: a not_executed entry needs its reason")
    return errors


def derived(sites, command):
    """A command's authority as the union of its sites."""
    mine = [s for s in sites if command in s["commands"] and s["effect"] != "message"]
    return {
        "secrets": sorted({s["slot"] for s in mine if s["kind"] == "env"}),
        "ddl": sorted({s["token"] for s in mine if s["kind"] == "pg_write"}),
        "create": sorted({s["token"] for s in mine if s["kind"] == "md_create"}),
        "triggers": any(s["kind"] == "run_flight" for s in mine),
    }


def check_commands(commands, sites):
    errors = []
    if set(commands) != set(COMMANDS):
        errors.append(f"commands {sorted(commands)} != build_flight.ENTRY {sorted(COMMANDS)}")
    for name, entry in commands.items():
        got = derived(sites, name)
        for field, want in (
            ("secrets", sorted(entry["secrets"])),
            ("ddl", sorted(entry["postgres"]["ddl"])),
            ("create", sorted(entry["motherduck"]["create"])),
            ("triggers", bool(entry["triggers"])),
        ):
            if got[field] != want:
                errors.append(f"{name}.{field}: inventory {want}, sites {got[field]}")
    return errors


def owner_flight_fields(command):
    module = build_flight.ACTION_COMMANDS.get(command)
    if module is None:
        return set()
    owner = importlib.import_module(f"cdc_flight.{module}").Owner
    return {f.name for f in dataclasses.fields(owner) if f.name.endswith("_flight")}


# A Flight whose id a command reads from cdc_ops.flights, by the command it looks up there
# (cli.follow_renames; test_the_looked_up_flights_are_the_ones_the_code_names).
LOOKUPS = {"apply": {"table-membership"}}


def check_triggers(
    commands, flight_config, owner_fields, self_readers, creators=None, lookups=None
):
    """Trigger targets are exactly what the code can name: declared *_FLIGHT_ID config,
    an Owner *_flight setting, the runtime's own id (backfill's re-trigger), a command's row in
    cdc_ops.flights (`lookups`: {command: the commands it looks up}; source `ops_flights`, whose
    key and target are that command), or a Flight this run created itself (`creators`: {command: the commands of the Flights it creates}, from its
    executed MD_CREATE_FLIGHT sites; the Setup Flight's check runs the Preflight Flight it made)."""
    errors = []
    creators = creators or {}
    lookups = lookups or {}
    for name, entry in commands.items():
        want = {
            *(("config", k) for k in flight_config.get(name, ()) if k.endswith("_FLIGHT_ID")),
            *(("owner", f) for f in owner_fields(name)),
            *(("runtime", "MOTHERDUCK_FLIGHT_ID") for _ in [0] if name in self_readers),
            *(("ops_flights", c) for c in lookups.get(name, ())),
        }
        got = {(t["source"], t["key"]) for t in entry["triggers"]}
        created = {(t["source"], t["key"]) for t in entry["triggers"] if t["source"] == "created"}
        allowed = {("created", c) for c in creators.get(name, ())}
        if created - allowed:
            errors.append(
                f"{name}: triggers a Flight it doesn't create: {sorted(created - allowed)}"
            )
        got -= created & allowed
        errors += [
            f"{name}: looks up {t['key']} in cdc_ops.flights but names {t['target']}"
            for t in entry["triggers"]
            if t["source"] == "ops_flights" and t["target"] != t["key"]
        ]
        if got != want:
            errors.append(f"{name}: triggers {sorted(got)}, code names {sorted(want)}")
    return errors


def literal(node):
    """A numeric constant expression (10 * 1024 * 1024, 1 << 32, "540")."""
    value = eval(compile(ast.Expression(node), "<budget>", "eval"), {"__builtins__": {}})  # noqa: S307
    if isinstance(value, str):
        return float(value) if value else None  # os.getenv(KEY, ""): unset by default
    return value


def module_tree(module):
    """A pointer's module: dotted under src (core.log.compact), or a tests/, deploy/ or
    scripts/ module. Never an R6 alias shim: a pointer naming a pre-0.4.0 path would
    resolve against the shim's one line, not the module's code."""
    rel = module.replace(".", "/")
    for path in (ROOT / "src/cdc_flight" / f"{rel}.py", ROOT / "tests" / f"{module}.py",
                 ROOT / "src/cdc_flight/deploy" / f"{module}.py", ROOT / "scripts" / f"{module}.py"):  # fmt: skip
        if path.exists():
            if is_shim(path):
                raise LookupError(f"{module} is an alias shim; point at its new module")
            return ast.parse(path.read_text())
    raise LookupError(module)


def resolve(pointer, tree_of=module_tree):
    """(default, bounds or None) for a budget's code pointer."""
    kind, module, name = pointer.split(":")
    tree = tree_of(module)
    if kind == "const":
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == name for t in node.targets
            ):
                return literal(node.value), None
    if kind == "field":
        cls, field = name.split(".")
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and node.name == cls:
                for item in node.body:
                    if (
                        isinstance(item, ast.AnnAssign)
                        and isinstance(item.target, ast.Name)
                        and item.target.id == field
                    ):
                        return literal(item.value), None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        func = ast.unparse(node.func)
        if kind == "integer" and func.endswith("integer") and len(node.args) == 5:
            if isinstance(node.args[1], ast.Constant) and node.args[1].value == name:
                return literal(node.args[2]), [literal(node.args[3]), literal(node.args[4])]
        if kind == "getenv" and func.endswith("getenv") and len(node.args) == 2:
            if isinstance(node.args[0], ast.Constant) and node.args[0].value == name:
                return literal(node.args[1]), None
    raise LookupError(pointer)


def functions_in(path):
    tree = ast.parse((ROOT / path).read_text())
    return {
        n.name for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    }


def doc_anchors(path):
    """GitHub-style heading slugs of a markdown file."""
    anchors = set()
    for line in (ROOT / path).read_text().splitlines():
        if line.startswith("#"):
            text = line.lstrip("#").strip().lower()
            anchors.add(re.sub(r"[^\w\- ]", "", text).replace(" ", "-"))
    return anchors


def check_budgets(budgets, resolver=resolve, tests_in=functions_in, anchors_in=doc_anchors):
    errors, seen = [], set()
    for b in budgets:
        bid = b.get("id", "?")
        if bid in seen:
            errors.append(f"{bid}: duplicate id")
        seen.add(bid)
        if set(b) - BUDGET_FIELDS:
            errors.append(f"{bid}: unknown fields {sorted(set(b) - BUDGET_FIELDS)}")
        if b.get("enforcer") not in ENFORCERS:
            errors.append(f"{bid}: enforcer must be one of {ENFORCERS}")
        if b.get("code"):
            try:
                value, bounds = resolver(b["code"])
            except (LookupError, ValueError, SyntaxError) as exc:
                errors.append(f"{bid}: code pointer {b['code']} doesn't resolve ({exc})")
                continue
            recorded = b["target"] if b["target"] is not None else b["admission_cap"]
            if b["unit"] != "invariant" and value != recorded:
                errors.append(f"{bid}: registry {recorded}, code {value}")
            if bounds is not None and bounds != b.get("bounds"):
                errors.append(f"{bid}: bounds {b.get('bounds')}, code {bounds}")
        if not b.get("hard"):
            continue
        evidence, kind = b.get("evidence"), b.get("evidence_kind")
        if not evidence or kind not in ("test", "doc"):
            errors.append(f"{bid}: a hard budget needs evidence (test or doc)")
            continue
        if b["enforcer"] == "code" and kind != "test":
            errors.append(f"{bid}: a hard code-enforced budget needs a test")
        if kind == "test":
            path, _, name = evidence.partition("::")
            if not (ROOT / path).exists() or name not in tests_in(path):
                errors.append(f"{bid}: evidence test {evidence} doesn't exist")
        else:
            path, _, anchor = evidence.partition("#")
            if not (ROOT / path).exists() or (anchor and anchor not in anchors_in(path)):
                errors.append(f"{bid}: evidence doc {evidence} doesn't exist")
    return errors


# --- the real inventory ---------------------------------------------------------------

REACH = {command: reach(command) for command in COMMANDS}


def test_a_command_reaches_the_adapter_module_only_where_it_builds_one():
    """The composite adapter's module joins a command's reach only where its cli entry builds
    one (backfill since D2 step 4a; ingest since 4b, whose entry `main` preflight shares;
    delete-source since 4d; table-membership since 4e; setup, for its reach probe), and then
    only with its module-level imports: each member's imports count where a member is used
    (authority_scan, member-level reach)."""
    assert {c for c in COMMANDS if "sources.postgres.adapter" in REACH[c]} == {
        "backfill",
        "delete-source",
        "ingest",
        "preflight",
        "setup",
        "table-membership",
    }


def test_every_site_is_listed_and_reachable():
    assert check_sites(scan_all(), AUTHORITY["sites"], REACH) == []


def test_each_commands_authority_is_the_union_of_its_sites():
    assert check_commands(AUTHORITY["commands"], AUTHORITY["sites"]) == []


def test_pg_secret_commands_are_the_ones_built_with_a_ca():
    pg = {c for c, e in AUTHORITY["commands"].items() if "pg_dsn" in e["secrets"]}
    assert pg == set(build_flight.PG_COMMANDS)


def test_pg_commands_are_the_commands_whose_imports_reach_pg_ca():
    """The Setup Flight reaches pg_ca only to bake it into a Preflight stub (SETUP_TLS_MODULES)."""
    assert set(build_flight.PG_COMMANDS) == {
        c for c in COMMANDS if "sources.postgres.ca" in REACH[c]
    } - {"setup"}


TLS_MODULES = ("core.tls", "sources.postgres.ca")
DRIVERS = ("psycopg", "psycopg2", "pymysql")
# The modules a non-source command reaches that import a database driver: the shared CLI entry
# point (cli imports every command's driver-backed code) and the redaction chain's PostgreSQL DSN
# parser (psycopg2's parse_dsn). Shrink-only: a third module bringing a driver into apply, compact
# or an action Flight fails here; dropping one (a cli split, a pure DSN parser) needs only this edit.
NON_SOURCE_DRIVER_MODULES = {"cli", "sources.postgres.credentials"}
# The Setup Flight (org-wide, no PostgreSQL secret) reaches the deploy package: check creates the
# source's "Preflight" Flight through deploy_flights, and bootstrap the Dive through deploy_dive
# (dev-docs/authority.md, "The Setup Flight"). These are exactly the TLS and driver modules that
# brings in, each with why. Equality both ways: a new one fails, and a dropped one needs this edit.
# None connects for setup: every PostgreSQL site in them is not_executed for setup, and its one
# PostgreSQL I/O is the reach probe (connect kind tls_probe: a socket, SSLRequest and a handshake).
SETUP_TLS_MODULES = {
    "core.tls": "deploy_flights checks a deploy file's CA files (core.tls.cas)",
    "core.tls.cas": "deploy_flights validates pg_ca_file and bakes CA names into stubs",
    "core.tls.rds_global_ca": "the bundled RDS CA, imported by core.tls.cas",
    "sources.postgres.ca": "build_flight bakes the PG_CA settings into a PostgreSQL stub",
}
SETUP_DRIVER_MODULES = {
    "cli": "the shared entry point (as for every command)",
    "sources.postgres.credentials": "core.kinds' DSN parser (as for every command)",
    "sources.postgres.ssh_tunnel": "deploy_flights and build_flight check SSH tunnel settings",
    "sources.postgres.preflight": "membership_flight, an ACTION_COMMANDS module deploy_flights loads",
    "sources.postgres.connect": "imported by preflight (membership_flight)",
    "sources.postgres.row_security": "imported by preflight (membership_flight)",
    "sources.postgres.standby": "imported by preflight (membership_flight)",
    "sources.postgres.epoch": "epoch_flight, an ACTION_COMMANDS module deploy_flights loads",
    "sources.postgres.capture": "imported by sources.postgres.epoch (epoch_flight)",
    "sources.postgres.capture_objects": "the adapter's capture_objects member, which "
    "delete_source_flight uses (deploy_flights imports it)",
    "sources.postgres.faults": "the adapter's faults member, used by a reached action module",
}


def _is_tls(module):
    return any(module == m or module.startswith(m + ".") for m in TLS_MODULES)


def driver_modules():
    found = set()
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names = [node.module]
            else:
                continue
            if any(n.split(".")[0] in DRIVERS for n in names):
                found.add(".".join(path.relative_to(SRC).with_suffix("").parts))
    return found


def test_the_non_source_commands_reach_no_tls_module():
    """Both directions (D4): a command that connects to the source reaches its kind's TLS module
    (the test above), and one that doesn't (apply, compact, the action Flights without a source
    secret) reaches no TLS module of any kind, nor the shared CA material."""
    for command in set(COMMANDS) - set(build_flight.PG_COMMANDS):
        tls = {m for m in REACH[command] if _is_tls(m)}
        expected = set(SETUP_TLS_MODULES) if command == "setup" else set()
        assert tls == expected, (command, sorted(tls))


def test_the_non_source_commands_reach_a_driver_only_through_the_pinned_modules():
    drivers = driver_modules()
    assert drivers  # the scan sees the PostgreSQL modules' imports
    for command in set(COMMANDS) - set(build_flight.PG_COMMANDS):
        if command == "setup":
            assert REACH[command] & drivers == set(SETUP_DRIVER_MODULES), command
        else:
            assert REACH[command] & drivers <= NON_SOURCE_DRIVER_MODULES, command


def test_trigger_targets_match_config_owner_settings_and_the_runtime_id():
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    self_readers = {
        c
        for s in AUTHORITY["sites"]
        if s["kind"] == "env"
        and s["token"] == "MOTHERDUCK_FLIGHT_ID"
        and s["module"] == "core.runtime.chain"
        for c in s["commands"]
    }
    # The Setup Flight creates the source's "Preflight" Flight (MD.create, executed for setup) and
    # runs it in report mode; start deploys the source's Flights and runs the Preflight and Backfill
    # Flights it made: its only triggers, each to a Flight it created itself.
    creators = {
        c: {"preflight", "backfill"}
        for s in AUTHORITY["sites"]
        if s["kind"] == "md_create" and s["token"] == "FLIGHT" and s["effect"] == "executes"
        for c in s["commands"]
    }
    errors = check_triggers(
        AUTHORITY["commands"], FLIGHT_CONFIG, owner_flight_fields, self_readers, creators, LOOKUPS
    )
    assert errors == []
    starts = AUTHORITY["principals"]["dive"]["starts"]
    assert set(starts) <= set(build_flight.ACTION_COMMANDS) | build_flight.ORG_COMMANDS


READERS = ("flag", "integer", "flight_id")


def _resolve(dotted, module=None, level=0):
    """The module object an import names, or None when it can't be imported."""
    import importlib

    if level:
        package = f"cdc_flight.{module}".rsplit(".", level)[0] if module else None
        if package is None:
            return None
        dotted = f"{package}.{dotted}" if dotted else package
    try:
        return importlib.import_module(dotted)
    except ImportError:
        return None


def computed_reader_keys(source, module=None):
    """Line numbers where chain's typed readers (flag, integer, flight_id) get a key that isn't
    a literal CDC_ or MOTHERDUCK_ name. A call is chain's reader by identity: a name imported as an
    object that *is* chain.flag/integer/flight_id (through any path: core.runtime.chain, the
    cdc_flight.chain shim, a re-export), or an attribute of any name bound to the chain module.
    A module's own helper of the same name isn't one (deploy_flights' TOML `flag`). A star import
    from the chain module fails outright (line of the import)."""
    from cdc_flight.core.runtime import chain

    targets = {getattr(chain, name) for name in READERS}
    tree = ast.parse(source)
    readers, modules, bad = set(), set(), []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            origin = _resolve(node.module or "", module, node.level)
            for alias in node.names:
                if alias.name == "*":
                    if origin is chain:
                        bad.append(node.lineno)
                    continue
                bound = alias.asname or alias.name
                value = getattr(origin, alias.name, None) if origin is not None else None
                if value is None and origin is not None:
                    value = _resolve(f"{origin.__name__}.{alias.name}")
                if value is chain:
                    modules.add(bound)
                elif any(value is t for t in targets):
                    readers.add(bound)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname and _resolve(alias.name) is chain:
                    modules.add(alias.asname)
    for node in ast.walk(tree):
        func = node.func if isinstance(node, ast.Call) else None
        is_reader = (isinstance(func, ast.Name) and func.id in readers) or (
            isinstance(func, ast.Attribute)
            and func.attr in READERS
            and (
                (isinstance(func.value, ast.Name) and func.value.id in modules)
                or _resolve(ast.unparse(func.value)) is chain
            )
        )
        if is_reader and len(node.args) >= 2:
            key = node.args[1]
            if not (
                isinstance(key, ast.Constant)
                and re.fullmatch(r"(CDC|MOTHERDUCK)_[A-Z0-9_]+", str(key.value))
            ):
                bad.append(node.lineno)
    return sorted(bad)


def test_config_readers_get_literal_runtime_keys():
    """chain's typed readers take a literal CDC_ or MOTHERDUCK_ key wherever they're called, so a
    computed key can't read a secret through them."""
    bad = {m: computed_reader_keys(_source(m), m) for m in flight_modules()}
    assert {m: lines for m, lines in bad.items() if lines} == {}


@pytest.mark.parametrize(
    "source",
    [
        "from cdc_flight.core.runtime.chain import flag\nflag(env, key, False)\n",
        "from cdc_flight.core.runtime.chain import flag as f\nf(env, 'PG_DSN', False)\n",
        "from cdc_flight.core.runtime import chain\nchain.integer(env, name, 1)\n",
        # The frozen shim is the same module object: still chain's reader.
        "from cdc_flight.chain import flag\nflag(env, key, False)\n",
        "from cdc_flight.core.runtime import chain as _m\n_m.flight_id(env, key)\n",
        "import cdc_flight.chain as c\nc.integer(env, key, 1)\n",
        "import cdc_flight.core.runtime.chain\ncdc_flight.core.runtime.chain.flag(env, key, 0)\n",
    ],
)
def test_canary_a_computed_key_to_chains_reader_fails(source):
    assert computed_reader_keys(source) == [2]


@pytest.mark.parametrize(
    "source",
    ["from cdc_flight.core.runtime.chain import *\n", "from cdc_flight.chain import *\n"],
)
def test_canary_a_star_import_from_chain_fails(source):
    assert computed_reader_keys(source) == [1]


def test_a_modules_own_helper_named_flag_isnt_chains_reader():
    source = "def flag(value, where, default):\n    return value\nflag(raw, 'x.y', True)\n"
    assert computed_reader_keys(source) == []


def test_no_module_imports_by_a_computed_name():
    """The closure sees only static imports; a computed import would hide authority."""
    found = {m: dynamic_imports(_source(m), m) for m in flight_modules()}
    assert {m: lines for m, lines in found.items() if lines} == {}


def test_budget_registry_matches_the_code_and_its_evidence():
    assert check_budgets(BUDGETS["budgets"]) == []


def test_inventories_are_versioned_and_never_read_by_flight_code():
    """Data for the tests only: no Flight module or build step reads them."""
    assert AUTHORITY["version"] == 1 and BUDGETS["version"] == 1
    readers = [
        rel(path)
        for path in [
            ROOT / "src/cdc_flight/deploy/build_flight.py",
            *src_files(),
        ]
        if re.search(r"authority\.json|budgets\.json", path.read_text())
    ]
    assert readers == []


# --- negative canaries: each checker must fire ----------------------------------------

FAKE_COMMAND = {"canary": {"canary_mod"}}


def test_canary_an_unlisted_secret_read_fails():
    found = scan("canary_mod", 'import os\ndef main():\n    return os.environ["STRIPE_KEY"]\n')
    errors = check_sites(found, [], FAKE_COMMAND)
    assert errors == ["unlisted site ('env', 'canary_mod', 'main', 'STRIPE_KEY'): "
                      "add it to flights/authority.json"]  # fmt: skip


def test_canary_a_module_reached_only_through_a_function_level_import_is_scanned():
    """reach() follows imports inside function bodies: standby_backfill is imported only
    in backfill.standby_backfill(), yet it is in backfill's reach and its sites are
    scanned and listed."""
    standby = "core.backfill.standby_backfill"  # both in core/backfill since the seam's B4
    tree = ast.parse(_source("core.backfill.backfill"))
    module_level = {n for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom))}
    assert not any(standby in _imports(n) for n in module_level)
    assert standby in set(_imports(tree))
    assert standby in REACH["backfill"]
    assert standby in flight_modules()
    # Its export slot is created through it (sources.postgres.snapshot, since the backfill
    # seam's B3): reached only through that function-level import, and scanned.
    assert "sources.postgres.snapshot" in REACH["backfill"]
    found = scan_all(["sources.postgres.snapshot"])
    site = ("pg_write", "sources.postgres.snapshot", "export_standby", "replication_slot")
    assert site in found
    fake = "import os\ndef f():\n    from cdc_flight import hidden_mod\n"
    assert list(_imports(ast.parse(fake))) == ["hidden_mod"]


# --- the adapter: member-level reach (D2 step 4) -------------------------------------------


def test_an_adapter_travels_only_as_adapter():
    """Every src module handles an adapter only as `adapter.X`, `adapter=adapter`,
    `<obj>.adapter = adapter`, a parameter `adapter`, or `adapter = kind.adapter()` in a cli
    ENTRY function, and only kinds.py's factory names an adapter module or class: so each
    command's reach counts exactly the members it uses."""
    errors = []
    for path in src_files():
        errors += adapter_moves(dotted(path), path.read_text())
    assert errors == []


def test_every_member_src_uses_is_on_every_registered_adapter():
    """No exception list: a kind without a capability refuses (or returns None) through the
    member, which every registered class defines."""
    used = set()
    for path in src_files():
        used |= adapter_uses(ast.parse(path.read_text()))[1]
    for module, cls in adapter_registry().values():
        members = adapter_class(module, cls)[1]
        assert used <= set(members), (module, sorted(used - set(members)))


CANARY_KINDS = """
def _canary_adapter():
    from cdc_flight.canary_adapter import CanaryAdapter

    return CanaryAdapter()


KINDS = {"canary": Kind(adapter=_canary_adapter)}
"""
CANARY_ADAPTER = """
from cdc_flight import canary_top


def helper():
    from cdc_flight import canary_helper


class CanaryAdapter:
    types = None

    def read(self, session):
        from cdc_flight import canary_read

    def write(self, session):
        from cdc_flight import canary_write

    def both(self, session):
        self.write(session)
"""
CANARY_REGISTRY = {"_canary_adapter": ("canary_adapter", "CanaryAdapter")}


def canary_reach(**modules):
    texts = {"core.kinds": CANARY_KINDS, "canary_adapter": CANARY_ADAPTER, **modules}
    return closure(set(modules), source=lambda name: texts.get(name, ""))


def test_canary_the_registry_factory_is_no_edge():
    assert canary_reach(canary_mod="from cdc_flight.core import kinds\n") == {
        "canary_mod",
        "core",
        "core.kinds",
    }


def test_canary_building_an_adapter_reaches_its_module_level_imports_only():
    found = canary_reach(canary_mod="def main(kind):\n    adapter = kind.adapter()\n")
    assert {"canary_adapter", "canary_top", "canary_helper"} <= found  # R2: helper()'s import
    assert not {"canary_read", "canary_write"} & found


def test_canary_a_member_brings_only_its_own_imports():
    found = canary_reach(canary_mod="def f(adapter):\n    adapter.read(1)\n")
    assert "canary_read" in found and "canary_write" not in found
    found = canary_reach(canary_mod="def f(self):\n    self.adapter.read(1)\n")  # R5
    assert "canary_read" in found and "canary_write" not in found


def test_canary_a_namespace_members_whole_module_closure_counts():
    """D2 step 4c: a namespace property (adapter.replica: slots.Replica)
    brings its module's whole closure, so a write imported by any step of the namespace's
    module, or anything it imports, is in the reach of a command that uses the namespace."""
    adapter = CANARY_ADAPTER + (
        "\n    @property\n    def replica(self):\n"
        "        from cdc_flight.canary_ns import Replica\n\n        return Replica\n"
    )
    namespace = (
        "class Replica:\n    @staticmethod\n    def read(session):\n"
        "        from cdc_flight import canary_ns_write\n"
    )
    texts = {
        "core.kinds": CANARY_KINDS,
        "canary_adapter": adapter,
        "canary_ns": namespace,
        "canary_mod": "def f(adapter):\n    adapter.replica.read(1)\n",
    }
    found = closure({"canary_mod"}, source=lambda name: texts.get(name, ""))
    assert {"canary_ns", "canary_ns_write"} <= found
    assert "canary_write" not in found  # still only the member used, not the whole class


def test_canary_self_y_inside_a_member_counts_as_y():
    assert "canary_write" in canary_reach(canary_mod="def f(adapter):\n    adapter.both(1)\n")


def test_canary_a_member_missing_from_a_registered_class_fails():
    with pytest.raises(ValueError, match="no member 'drop'"):
        canary_reach(canary_mod="def f(adapter):\n    adapter.drop(1)\n")


def test_canary_an_adapter_class_with_a_base_fails():
    with pytest.raises(ValueError, match="has no base"):
        adapter_class("canary_adapter", "CanaryAdapter", source=lambda name: (
            "class Base:\n    pass\nclass CanaryAdapter(Base):\n    pass\n"
        ))  # fmt: skip


def test_canary_a_factory_that_does_more_than_import_and_return_fails():
    kinds = CANARY_KINDS.replace("return CanaryAdapter()", "return CanaryAdapter(1)")
    with pytest.raises(ValueError, match="bare import"):
        adapter_registry(source=lambda name: kinds)


@pytest.mark.parametrize(
    "text",
    [
        "from cdc_flight.canary_adapter import CanaryAdapter\n",  # R4
        "def f(kind):\n    return CanaryAdapter()\n",  # R4
        "def f(kind):\n    adapter = kind.adapter()\n",  # built outside cli
        "def f(adapter):\n    a = adapter\n",
        "def f(adapter):\n    g(adapter)\n",
        "def f(adapter):\n    return adapter\n",
        "def f(adapter):\n    yield adapter\n",
        "def f(adapter):\n    g(*adapter)\n",
        "def f(adapter):\n    g([adapter])\n",
        "def f(adapter):\n    partial(g, adapter=adapter)\n",
        "def f(adapter):\n    getattr(adapter, 'read')\n",
        "def f(o, adapter):\n    setattr(o, 'adapter', adapter)\n",
        "def f(adapter):\n    vars(adapter)\n",
        "def f(adapter):\n    adapter.__dict__\n",
        "def f(self):\n    a = self.adapter\n",
        "from cdc_flight.core import adapter\n",
        # A registry factory named or reached by a string (D2 step 4):
        "from cdc_flight.core.kinds import _canary_adapter\nx = _canary_adapter()\n",
        "def f(kinds):\n    x = kinds._canary_adapter()\n",
        "def f(kind):\n    x = vars(kind)['adapter']()\n",
        "def f(kind):\n    x = kind.__dict__['adapter']()\n",
        "def f(kind):\n    x = operator.attrgetter('adapter')(kind)()\n",
    ],
)
def test_canary_each_other_move_of_an_adapter_fails(text):
    assert adapter_moves("canary_mod", text, CANARY_REGISTRY) != []


def test_canary_kinds_py_may_hold_the_registry_but_not_hand_out_adapters():
    """F2: kinds.py is exempt only for the Kind.adapter field, Kind(adapter=<factory>) and
    the factories' bodies; a helper there that builds an adapter fails like anywhere else."""
    registry = """
class Kind:
    adapter: object = None


def _canary_adapter():
    from cdc_flight.canary_adapter import CanaryAdapter

    return CanaryAdapter()


KINDS = {"canary": Kind(adapter=_canary_adapter)}
"""
    assert adapter_moves("core.kinds", registry, CANARY_REGISTRY) == []
    helper = registry + "\n\ndef make(kind):\n    return kind.adapter()\n"
    assert adapter_moves("core.kinds", helper, CANARY_REGISTRY) != []
    direct = registry + "\n\ndef make():\n    return _canary_adapter()\n"
    assert adapter_moves("core.kinds", direct, CANARY_REGISTRY) != []


@pytest.mark.parametrize(
    "module, text",
    [
        ("canary_mod", "def f(adapter):\n    adapter.read(1)\n"),
        ("canary_mod", "def f(adapter):\n    g(adapter=adapter)\n"),
        ("canary_mod", "def f(self, adapter):\n    self.adapter = adapter\n"),
        ("canary_mod", "def f(self):\n    self.adapter.read(1)\n"),
        ("cli", "def backfill_main(args):\n    adapter = kind.adapter()\n"),
        ("core.ops.tables_cli", "def main():\n    adapter = kind.adapter()\n"),  # 4e
    ],
)
def test_canary_the_allowed_moves_pass(module, text):
    assert adapter_moves(module, text, CANARY_REGISTRY) == []


@pytest.mark.parametrize(
    "module, text",
    [
        ("core.ops.tables_cli", "def _types(args):\n    adapter = kind.adapter()\n"),
        ("core.ops.label_cli", "def main():\n    adapter = kind.adapter()\n"),
        ("core.actions.membership", "def add_table():\n    adapter = kind.adapter()\n"),
        ("cli", "def helper(args):\n    adapter = kind.adapter()\n"),
    ],
)
def test_canary_a_build_outside_the_builder_sites_fails(module, text):
    """D2 step 4e: the one builder outside cli's ENTRY functions is core.ops.tables_cli:main.
    Another function there, a `main` elsewhere, a non-cli module and a non-ENTRY cli function
    all fail."""
    assert adapter_moves(module, text, CANARY_REGISTRY) != []


# Modules no Flight command imports, each with its reason. A stale entry (a module that
# is now reached, or one that no longer exists) fails.
NOT_REACHED = {
    "core.apply.apply2": "format-2 aliases kept for one release; no command imports them",
    "backfill2": "format-2 aliases kept for one release; no command imports them",
    "core.ops.audits": "invariant audits, run by tests and operators, never by a Flight",
    "core.backfill.generation_spec_text": "prose for tests and docs; no command imports it (design property)",
    "core.release_version": "release ordering, read by the deploy tools; no Flight reaches them",
    "core.backfill.lifecycle_spec_text": "prose for tests and docs; no command imports it (design property)",
    "core.ops.hold_codes": "the closed hold-code set, read by tests and docs",
    "notifier": "the notifier Flight, built self-contained by scripts/build_notifier.py (no package install)",
    "core.ops.label_cli": "the cdc-flight-label CLI, run outside a Flight",
    "core.ops.ops_queue": "the queue's cdc_ops copy; apply's wake and the queue's writers call it next",
    "core.ops.doctor": "cdc-flight-doctor's checks; only its CLI imports them",
    "core.ops.doctor_cli": "the cdc-flight-doctor CLI, run outside a Flight",
    "core.ops.tables_cli": "the cdc-flight-tables CLI, run outside a Flight",
    "core.apply.type_identity": "the pre-deploy type identity report, run by an operator",
    "source": "a real-PostgreSQL test fixture",
    "store": "the executable protocol model, for tests",
    # MySQL's deploy pieces, until the adapter registers the kind in core.kinds (which then reaches
    # them from every command, and these entries go stale).
    "sources.mysql": "MySQL's package, not registered in core.kinds yet",
    "sources.mysql.deploy_spec": "MySQL's deploy spec, not registered in core.kinds yet",
    "sources.mysql.credentials": "MySQL's DSN parser, not registered in core.kinds yet",
    # The deploy tools the Setup Flight doesn't reach (it reaches deploy_flights, deploy_dive,
    # build_flight, deploy_store and origin for its check and bootstrap; alert_rules, alert_view and
    # ops_init come with them).
    "deploy.build_notifier": "builds the notifier Flight's self-contained source, run by the deploy CLI",
    "deploy.deploy_notifier": "the notifier's deploy, run by the deploy CLI",
    "deploy.deploy_file": "the deploy file's export and diff, run by the deploy CLI",
    "deploy.main": "cdc-flight-deploy's command dispatch, run outside a Flight",
    "deploy.setup_cli": "cdc-flight-deploy setup, the Setup Flight's client, run outside a Flight",
}


def test_every_module_is_reached_by_a_command_or_listed_with_a_reason():
    # Every module under src, dotted (core.adapter), a package as its own name (its
    # __init__). The deploy tools count too: the Setup Flight reaches part of deploy/.
    modules = {dotted(p) for p in src_files()}
    reached = set(flight_modules())
    assert reached <= modules
    assert not set(NOT_REACHED) & reached, "stale NOT_REACHED entry: now reached"
    assert set(NOT_REACHED) <= modules, "stale NOT_REACHED entry: no such module"
    assert modules - reached == set(NOT_REACHED)


@pytest.mark.parametrize(
    "where, line",
    [("module", "from cdc_flight import mirror"), ("function", "from cdc_flight import mirror")],
)
def test_reach_refuses_cli_imports_it_cannot_follow(where, line):
    """cli imports cdc_flight only at module level or in an ENTRY function: an import in
    any other function is refused (fail closed), and a relative import too."""
    cli = _source("cli")
    if where == "function":
        with pytest.raises(ValueError, match="only at module level or in an ENTRY function"):
            _cli_roots("apply", cli + f"\n\ndef _late():\n    {line}\n")
    else:
        assert _cli_roots("apply", cli + f"\n{line}\n")
    with pytest.raises(ValueError, match="absolute cdc_flight imports"):
        list(_imports(ast.parse("from . import mirror\n")))


def test_canary_an_unlisted_trigger_target_fails():
    commands = {"ingest": {"triggers": [{"source": "config", "key": "CDC_APPLY_FLIGHT_ID"}]}}
    config = {"ingest": ("CDC_APPLY_FLIGHT_ID", "CDC_OTHER_FLIGHT_ID")}
    errors = check_triggers(commands, config, lambda c: set(), set())
    assert len(errors) == 1 and "CDC_OTHER_FLIGHT_ID" in errors[0]
    found = scan("canary_mod", 'def f(con):\n    con.execute("SELECT * FROM MD_RUN_FLIGHT(x)")\n')
    assert check_sites(found, [], FAKE_COMMAND)


def test_the_looked_up_flights_are_the_ones_the_code_names():
    import inspect

    from cdc_flight import cli

    named = re.findall(r"command='([\w-]+)'", inspect.getsource(cli.follow_renames))
    assert set(named) == LOOKUPS["apply"] and named


@pytest.mark.parametrize(
    "triggers",
    [
        [],
        [{"target": "other", "source": "ops_flights", "key": "other"}],
        [{"target": "other", "source": "ops_flights", "key": "table-membership"}],
    ],
    ids=["missing", "wrong_key", "wrong_target"],
)
def test_canary_a_looked_up_flight_listed_wrongly_fails(triggers):
    commands = {"apply": {"triggers": triggers}}
    assert check_triggers(commands, {}, lambda c: set(), set(), lookups=LOOKUPS)


def test_canary_unlisted_pg_ddl_fails():
    found = scan(
        "canary_mod", "def f(pg):\n    pg.execute(\"SELECT pg_drop_replication_slot('s')\")\n"
    )
    assert check_sites(found, [], FAKE_COMMAND)
    sites = [{"kind": "pg_write", "module": "canary_mod", "function": "f", "token": "drop_slot",
              "effect": "executes", "commands": ["canary"]}]  # fmt: skip
    entry = {"secrets": [], "postgres": {"ddl": []}, "motherduck": {"create": []}, "triggers": []}
    assert check_commands({"canary": entry}, sites)


def test_canary_a_budget_that_drifts_from_the_code_fails():
    budget = {"id": "x", "scope": "run", "unit": "s", "target": 541, "admission_cap": None,
              "os_cap": None, "overshoot": "", "owner": "", "enforcer": "code", "hard": False,
              "code": "field:core.runtime.config:ApplyConfig.runtime_seconds", "exhaustion": ""}  # fmt: skip
    assert check_budgets([budget]) == ["x: registry 541, code 540"]


def test_canary_a_hard_budget_without_its_evidence_test_fails():
    budget = {"id": "y", "scope": "run", "unit": "s", "target": None, "admission_cap": 15,
              "os_cap": None, "overshoot": "", "owner": "", "enforcer": "code", "hard": True,
              "code": "const:core.actions.action_base:PREVIEW_MINUTES", "exhaustion": "",
              "evidence": "tests/test_action_flight.py::test_does_not_exist",
              "evidence_kind": "test"}  # fmt: skip
    errors = check_budgets([budget])
    assert errors == [
        "y: evidence test tests/test_action_flight.py::test_does_not_exist doesn't exist"
    ]
    budget.update(evidence="docs/operations.md", evidence_kind="doc")
    assert check_budgets([budget]) == ["y: a hard code-enforced budget needs a test"]


@pytest.mark.parametrize("kind", ["const", "field", "integer", "getenv"])
def test_canary_an_unresolvable_code_pointer_fails(kind):
    budget = {"id": "z", "scope": "run", "unit": "s", "target": 1, "admission_cap": None,
              "os_cap": None, "overshoot": "", "owner": "", "enforcer": "code", "hard": False,
              "code": f"{kind}:chain:NOPE.nope" if kind == "field" else f"{kind}:chain:NOPE",
              "exhaustion": ""}  # fmt: skip
    errors = check_budgets([budget])
    assert len(errors) == 1 and "doesn't resolve" in errors[0]


def test_canary_a_reaching_command_with_no_decision_fails():
    """A command that can reach a site's module must be in commands or not_executed."""
    site = {"kind": "pg_write", "module": "canary_mod", "function": "f", "token": "drop_slot",
            "effect": "executes", "commands": ["canary"]}  # fmt: skip
    reach_of = {"canary": {"canary_mod"}, "other": {"canary_mod"}}
    errors = check_sites({site_key(site)}, [site], reach_of)
    assert errors == ["('pg_write', 'canary_mod', 'f', 'drop_slot'): no decision for ['other'] "
                      "(commands or not_executed)"]  # fmt: skip
    site["not_executed"] = {"other": "never calls f"}
    assert check_sites({site_key(site)}, [site], reach_of) == []
    site["not_executed"] = {"canary": "both"}
    assert "a command both executes and doesn't" in " ".join(
        check_sites({site_key(site)}, [site], reach_of)
    )


def check_deploy_secrets(commands, attached, secret_for):
    """deploy_flights attaches a command's PostgreSQL secret exactly when its inventory
    reads pg_dsn (the plan's S7 item: what's attached vs what's read). `secret_for` is the
    source file's per-command secret (table-membership's own with membership_secret)."""
    errors = []
    for name, secrets in attached.items():
        reads = "pg_dsn" in commands[name]["secrets"]
        if (secret_for(name) in secrets) != reads:
            errors.append(
                f"{name}: deploy_flights attaches {sorted(secrets)}, reads pg_dsn={reads}"
            )
    return errors


EXAMPLE = ROOT / "docs/deploy_flights.example.toml"


def two_roles(tmp_path):
    """The example with its membership_secret lines uncommented (the two-role setup)."""
    text = re.sub(r"^# (membership_(secret|key) =)", r"\1", EXAMPLE.read_text(), flags=re.M)
    assert "\nmembership_secret =" in text
    path = tmp_path / "two_roles.toml"
    path.write_text(text)
    return path


def deployed_secrets(path):
    import uuid

    from cdc_flight.deploy import deploy_flights

    src = deploy_flights.load_source(path)
    ids = {c: str(uuid.uuid4()) for c in deploy_flights.ORDER}
    attached = {
        c: set(deploy_flights.desired(src, c, ids, "0.0.1").secrets) for c in src.commands()
    }
    return attached, src.secret_for


@pytest.mark.parametrize("roles", ["one", "two"])
def test_deploy_flights_attaches_the_pg_secret_exactly_where_it_is_read(roles, tmp_path):
    attached, secret_for = deployed_secrets(EXAMPLE if roles == "one" else two_roles(tmp_path))
    # A source's deploy: every command but the org-wide ones (the Setup Flight is one per org).
    assert set(attached) == set(COMMANDS) - build_flight.ORG_COMMANDS
    if roles == "two":
        assert secret_for("table-membership") != secret_for("ingest")
    assert check_deploy_secrets(AUTHORITY["commands"], attached, secret_for) == []


@pytest.mark.parametrize("roles", ["one", "two"])
def test_canary_an_attached_secret_the_inventory_does_not_read_fails(roles, tmp_path):
    attached, secret_for = deployed_secrets(EXAMPLE if roles == "one" else two_roles(tmp_path))
    attached["apply"] = attached["apply"] | {secret_for("ingest")}
    errors = check_deploy_secrets(AUTHORITY["commands"], attached, secret_for)
    assert len(errors) == 1 and errors[0].startswith("apply:")


# --- the Setup Flight: org-wide, no PostgreSQL credentials ---------------------------------------


def test_setup_holds_no_postgresql_credentials():
    """Reach isn't what keeps the Setup Flight safe; having no credentials is. Its authority names
    no PostgreSQL or SSH secret, its config declares no DSN variable, and its stub bakes no OWNER
    (so no secret name): the deploy attaches no Flights secret to it."""
    from cdc_flight.core.runtime.chain import FLIGHT_CONFIG

    entry = AUTHORITY["commands"]["setup"]
    assert not {"pg_dsn", "ssh_key"} & set(entry["secrets"])
    assert entry["postgres"] == {"connect": "tls_probe", "ddl": []}
    assert not [k for k in FLIGHT_CONFIG["setup"] if "DSN" in k or k.endswith("_ENV")]
    stub = build_flight.stub("setup", "0" * 40, "0.5.0")
    assert "OWNER" not in stub and "_DSN" not in stub and "dsn_env" not in stub


def test_setup_executes_no_postgresql_site_but_its_probe():
    """Every PostgreSQL write and every PostgreSQL or SSH secret read the Setup Flight can reach is
    not_executed for it, with a reason; its one executed PostgreSQL site is the reach probe."""
    reach = REACH["setup"]
    executed, judged = [], []
    for s in AUTHORITY["sites"]:
        if s["module"] not in reach or s["effect"] == "message":
            continue
        postgres = s["kind"] in ("pg_write", "tls_probe") or (
            s["kind"] == "env" and s.get("slot") in ("pg_dsn", "ssh_key")
        )
        if not postgres:
            continue
        if "setup" in s["commands"]:
            executed.append((s["kind"], s["module"], s["function"]))
        else:
            assert s.get("not_executed", {}).get("setup"), site_key(s)
            judged.append(s)
    assert executed == [("tls_probe", "sources.postgres.probe", "tls_probe")]
    assert judged  # the deploy package does bring PostgreSQL sites into reach


def test_canary_a_new_action_command_joins_setups_reach(monkeypatch):
    """The pinned computed imports load any ACTION_COMMANDS module, so the scan adds them all to the
    reach of a command that reaches one: a new entry whose module reaches another driver module
    must fail setup's driver equality."""
    import authority_scan

    drivers = driver_modules()
    extra = "sources.postgres.snapshot"  # a driver module setup doesn't reach today
    assert extra in drivers and extra not in REACH["setup"]
    real = authority_scan.action_command_modules
    monkeypatch.setattr(
        authority_scan, "action_command_modules", lambda source=None: real() | {extra}
    )
    grown = authority_scan.closure((), given={"__init__", "cli"}, entry=_cli_roots("setup"))
    assert grown & drivers != set(SETUP_DRIVER_MODULES)
    assert extra in grown & drivers


PINNED = 'importlib.import_module(f"cdc_flight.{build_flight.ACTION_COMMANDS[command]}")'


@pytest.mark.parametrize(
    "module, function, call, refused",
    [
        # The pinned shape in a pinned function: followed, not refused.
        ("deploy.deploy_flights", "owner_values", PINNED, False),
        # Another argument in a pinned function: refused.
        (
            "deploy.deploy_flights",
            "owner_values",
            'importlib.import_module(f"cdc_flight.{c}")',
            True,
        ),
        # The pinned shape in a function that isn't pinned: refused.
        ("deploy.deploy_flights", "helper", PINNED, True),
        # The pinned shape in a module that isn't pinned: refused.
        ("deploy.deploy_dive", "owner_values", PINNED, True),
    ],
)
def test_canary_only_the_pinned_computed_imports_are_followed(module, function, call, refused):
    source = f"import importlib\n\ndef {function}(command):\n    {call}\n"
    assert dynamic_imports(source, module) == ([4] if refused else [])


def test_canary_a_computed_action_commands_table_is_refused():
    source = "ACTION_COMMANDS = dict(table_action='core.actions.action_flight')\n"
    with pytest.raises(ValueError, match="dict literal"):
        action_command_modules(lambda name: source)


@pytest.mark.parametrize(
    "line", ["socket.create_connection((host, port))", "socket.socket().connect((host, port))"]
)
def test_canary_a_source_socket_is_a_tls_probe_site(line):
    source = f"import socket\n\ndef probe(host, port):\n    {line}\n"
    assert ("tls_probe", "sources.postgres.x", "probe", "SSLRequest") in scan(
        "sources.postgres.x", source
    )
