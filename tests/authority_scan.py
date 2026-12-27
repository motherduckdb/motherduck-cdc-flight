"""Static scanner for flights/authority.json. No I/O beyond reading source.

A *site* is one place in a Flight's code that uses authority beyond plain config:
- `env`: an environment read whose key isn't a `CDC_` literal (a secret, a runtime value,
  or a key computed at run time);
- `pg_write`: a PostgreSQL write or DDL (PostgreSQL-only tokens, or a write verb in a
  psycopg2 `sql.SQL(...)` template);
- `md_create`: a MotherDuck `CREATE DATABASE` / `CREATE SCHEMA`;
- `run_flight`: an `MD_RUN_FLIGHT` call (starting another Flight);
- `update_flight`: an `MD_UPDATE_FLIGHT` call (changing another Flight: delete-source turns
  off its source's Flights' schedules).

Sites are keyed by (kind, module, enclosing function, token), never by line, so an edit
elsewhere in a file doesn't churn the inventory.
"""

import ast
import functools
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from cdc_flight.deploy import build_flight  # noqa: E402

CONFIG_KEY = re.compile(r"^CDC_[A-Z0-9_]+$")
RUNTIME_KEY = re.compile(r"^(CDC|MOTHERDUCK)_[A-Z0-9_]+$")
# Tokens only PostgreSQL statements carry (DuckDB has no publications or slots).
PG_TOKENS = (
    ("create_publication", re.compile(r"\bCREATE PUBLICATION\b")),
    ("alter_publication", re.compile(r"\bALTER PUBLICATION\b")),
    ("drop_publication", re.compile(r"\bDROP PUBLICATION\b")),
    ("create_slot", re.compile(r"\bpg_create_logical_replication_slot\b")),
    ("drop_slot", re.compile(r"\bpg_drop_replication_slot\b")),
    ("advance_slot", re.compile(r"\bpg_replication_slot_advance\b")),
    ("replication_slot", re.compile(r"\bCREATE_REPLICATION_SLOT\b")),
)
# psycopg2's sql.SQL is PostgreSQL-only, so a write verb in its template is a PG write.
PG_VERB = re.compile(r"^\s*(INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|TRUNCATE)\s+(\w+)", re.I)
MD_CREATE = re.compile(r"\bCREATE\s+(DATABASE|SCHEMA)\b", re.I)
# MotherDuck objects the Setup Flight creates (md_create, by object type): a share, a Dive, a Flight.
MD_CREATE_OBJECTS = (
    ("SHARE", re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?SHARE\b", re.I)),
    ("DIVE", re.compile(r"\bMD_CREATE_DIVE\b")),
    ("FLIGHT", re.compile(r"\bMD_CREATE_FLIGHT\b")),
)
ENV_CALLS = ("getenv", "environ.get", "environ.pop", "environ.setdefault")
# chain.py's typed config readers: (environ, key, ...).
CONFIG_READERS = ("flag", "integer", "flight_id")


def _path(name):
    """A cdc_flight module's file: `apply` is apply.py; a dotted name (`core.adapter`) is in
    its subpackage; a package (`core`) is its __init__.py."""
    base = ROOT / "src/cdc_flight" / name.replace(".", "/")
    return base / "__init__.py" if base.is_dir() else base.with_suffix(".py")


def _source(name):
    return _path(name).read_text()


def _imports(node):
    """cdc_flight module names imported anywhere under node (function bodies included)."""
    for child in ast.walk(node):
        if isinstance(child, ast.ImportFrom) and child.level:
            raise ValueError(
                "use absolute cdc_flight imports; the closure check skips relative ones"
            )
        if isinstance(child, ast.ImportFrom):
            names = [child.module or ""]
            # `from cdc_flight[.package] import submodule`: the submodule too
            if child.module == "cdc_flight" or (
                (child.module or "").startswith("cdc_flight.")
                and _path(child.module.split(".", 1)[1]).name == "__init__.py"
            ):
                names = [f"{child.module}.{alias.name}" for alias in child.names]
                if child.module != "cdc_flight":
                    names.append(child.module)
        elif isinstance(child, ast.Import):
            names = [alias.name for alias in child.names]
        else:
            continue
        for name in names:
            if name == "cdc_flight":
                yield "__init__"
            elif name.startswith("cdc_flight."):
                parts = name.split(".")[1:]
                if _path(parts[0]).name != "__init__.py":
                    yield parts[0]  # a top-level module (or a name scanned from a test's text)
                    continue
                # A subpackage: each package on the way runs its __init__; a name that isn't a
                # module (an attribute imported from a package) stops at its package.
                for i in range(1, len(parts) + 1):
                    if _path(".".join(parts[:i])).exists():
                        yield ".".join(parts[:i])


def _cli_roots(command, cli=None):
    """cli's module-level imports and the command's ENTRY function. Fail closed: an
    import in any other cli function is refused, since nothing here would follow it."""
    tree = ast.parse(cli if cli is not None else _source("cli"))
    module_level = [n for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom))]
    for node in tree.body:
        if node in module_level or (
            isinstance(node, ast.FunctionDef) and node.name in build_flight.ENTRY.values()
        ):
            continue
        if any(_imports(node)):
            raise ValueError(
                "cli.py imports cdc_flight only at module level or in an ENTRY function"
            )
    entry = next(
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name == build_flight.ENTRY[command]
    )
    return [*module_level, entry]


# --- the adapter: member-level reach (D2 step 4) ---------------------------------------------------
#
# A kind's adapter is built only by core/kinds.py's registry factory (`Kind(adapter=...)`), called as
# `kind.adapter()` in a cli ENTRY function. Following the factory's import as a plain edge would put
# every member's imports (every capability's writes) in every command's reach, so the closure counts
# the adapter by what a command uses:
# - the factory's import is no edge from kinds.py;
# - a `<expr>.adapter()` call adds the adapter module's module-level imports: every import outside a
#   member's body (module level, module-level functions, decorators, defaults, the class body);
# - each use of `adapter.X` or `<expr>.adapter.X` adds member X's imports, for every registered
#   kind's class, `self.Y` inside a member counting as Y.
# `adapter_moves` keeps that sound: an adapter travels only under the name `adapter`.

KINDS_MODULE = "core.kinds"


def _module_name(dotted_name):
    return dotted_name.split(".", 1)[1] if dotted_name.startswith("cdc_flight.") else dotted_name


def adapter_registry(source=_source):
    """{factory name: (adapter module, class name)} for each `Kind(adapter=<name>)` in kinds.py.
    A factory is a bare `from cdc_flight.<module> import <Class>` and `return <Class>()`;
    anything else raises, since the closure couldn't see what it builds."""
    tree = ast.parse(source(KINDS_MODULE))
    named = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Kind":
            for kw in node.keywords:
                if kw.arg == "adapter":
                    if not isinstance(kw.value, ast.Name):
                        raise ValueError("Kind(adapter=...) names a module-level factory")
                    named.add(kw.value.id)
    registry = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in named:
            body = [b for b in node.body if not (isinstance(b, ast.Expr) and _key(b.value))]
            ok = (
                len(body) == 2
                and isinstance(body[0], ast.ImportFrom)
                and (body[0].module or "").startswith("cdc_flight.")
                and len(body[0].names) == 1
                and body[0].names[0].asname is None
                and isinstance(body[1], ast.Return)
                and isinstance(body[1].value, ast.Call)
                and getattr(body[1].value.func, "id", None) == body[0].names[0].name
                and not body[1].value.args
                and not body[1].value.keywords
            )
            if not ok:
                raise ValueError(f"{node.name}: a factory is a bare import and `return Class()`")
            registry[node.name] = (_module_name(body[0].module), body[0].names[0].name)
    if named - set(registry):
        raise ValueError(f"no module-level factory {sorted(named - set(registry))}")
    return registry


def _module_of(nodes):
    return ast.Module(body=list(nodes), type_ignores=[])


def adapter_class(module, name, source=_source):
    """(module-level imports, {member: its imports, closed over self.Y}) of one adapter class."""
    tree = ast.parse(source(module))
    found = [n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == name]
    if len(found) != 1:
        raise ValueError(f"{module}: no single class {name}")
    cls = found[0]
    if cls.bases or cls.keywords:
        raise ValueError(f"{module}.{name}: an adapter class has no base (members resolve here)")
    members, bodies = {}, {}
    for stmt in cls.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            members[stmt.name] = set(_imports(_module_of(stmt.body)))
            bodies[stmt.name] = stmt
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if isinstance(target, ast.Name):
                    members[target.id] = set()
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            members[stmt.target.id] = set()
    # Module level: everything outside a member's body (its decorators and defaults included).
    outside = []
    for node in tree.body:
        if node is not cls:
            outside.append(node)
            continue
        for stmt in cls.body:
            if stmt.__class__ in (ast.FunctionDef, ast.AsyncFunctionDef):
                outside.extend(stmt.decorator_list)
                outside.extend(stmt.args.defaults)
                outside.extend(d for d in stmt.args.kw_defaults if d is not None)
            else:
                outside.append(stmt)
    module_level = set()
    for node in outside:
        module_level |= set(_imports(node if isinstance(node, ast.stmt) else ast.Expr(node)))
    # self.Y counts as member Y, transitively.
    calls = {
        m: {
            n.attr
            for n in ast.walk(body)
            if isinstance(n, ast.Attribute)
            and isinstance(n.value, ast.Name)
            and n.value.id == "self"
            and n.attr in members
        }
        for m, body in bodies.items()
    }
    closed = {}
    for m in members:
        seen, todo, imports = set(), [m], set()
        while todo:
            y = todo.pop()
            if y in seen:
                continue
            seen.add(y)
            imports |= members[y]
            todo.extend(calls.get(y, ()))
        closed[m] = imports
    return module_level, closed


def adapter_uses(tree):
    """(whether the tree builds an adapter, {member X used as adapter.X or <expr>.adapter.X})."""
    builds = any(
        isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "adapter"
        for n in ast.walk(tree)
    )
    used = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Attribute):
            v = n.value
            if (isinstance(v, ast.Name) and v.id == "adapter") or (
                isinstance(v, ast.Attribute) and v.attr == "adapter"
            ):
                used.add(n.attr)
    return builds, used


def _kinds_imports(tree, factories):
    """kinds.py's imports, its registry factories' bodies left out."""
    nodes = [n for n in tree.body if not (isinstance(n, ast.FunctionDef) and n.name in factories)]
    return set(_imports(_module_of(nodes)))


def closure(roots, source=_source, *, given=(), entry=()):
    """Every module reachable from the `roots` modules and the `entry` nodes (a cli ENTRY
    function and cli's module-level imports): imports anywhere in a module (function bodies
    included), at any depth, with the adapter counted by member (above). `given` modules are
    reached but not followed (cli, whose other ENTRY functions aren't this command's)."""
    registry = adapter_registry(source)
    classes = {(m, c): adapter_class(m, c, source) for m, c in registry.values()}
    adapter_modules = {m for m, _ in registry.values()}
    pending, reached = set(roots), set(given)
    for node in entry:
        pending |= set(_imports(node))
    trees = [(None, _module_of(entry))] if entry else []
    while pending or trees:
        if trees:
            name, tree = trees.pop()
        else:
            name = pending.pop()
            if name in reached:
                continue
            if name in adapter_modules:
                raise ValueError(f"{name} is imported outside kinds.py's factory")
            reached.add(name)
            tree = ast.parse(source(name))
            if name == KINDS_MODULE:
                pending |= _kinds_imports(tree, set(registry))
            else:
                pending |= set(_imports(tree))
            if any(m == name for m, _ in ACTION_IMPORT_SITES):
                # A pinned computed import can load any action command's Owner module.
                pending |= set(action_command_modules(source))
        builds, used = adapter_uses(tree)
        if builds and registry:
            for (module, _), (module_level, _) in classes.items():
                reached.add(module)
                pending |= module_level
        for member in used:
            for (module, cls), (_, members) in classes.items():
                if member not in members:
                    raise ValueError(f"{module}.{cls} has no member {member!r}")
                pending |= members[member]
    return frozenset(reached)


@functools.cache
def reach(command):
    """Every module a command's run can import: cli's module-level imports, every import
    in its entry function, and their closure (above)."""
    return closure((), given={"__init__", "cli"}, entry=_cli_roots(command))


# The adapter's moves -----------------------------------------------------------------------------

BUILDERS = frozenset(build_flight.ENTRY.values())
# Where `adapter = kind.adapter()` may stand: cli's ENTRY functions, and the one operator console
# script outside a Flight whose commands take an adapter (cdc-flight-tables; D2 step 4e).
BUILDER_SITES = frozenset({("cli", f) for f in BUILDERS} | {("core.ops.tables_cli", "main")})
FORBIDDEN_CALLS = frozenset({"getattr", "setattr", "hasattr", "delattr", "vars", "partial", "dict"})


def _is_adapter(node):
    return (isinstance(node, ast.Name) and node.id == "adapter") or (
        isinstance(node, ast.Attribute) and node.attr == "adapter"
    )


def adapter_moves(module, text, registry=None):
    """Where `module` handles an adapter other than as `adapter.X`, `adapter=adapter`,
    `<obj>.adapter = adapter`, a parameter named `adapter`, or `adapter = kind.adapter()`
    in a cli ENTRY function; any naming of an adapter class, module or registry factory, and any
    'adapter' string (docstrings aside), which getattr, vars, attrgetter or a subscript could build
    one from. kinds.py is held to the same rules except for the registry itself: the `adapter` field
    of Kind, `Kind(adapter=<factory>)`, and the factories' bodies."""
    registry = adapter_registry() if registry is None else registry
    adapter_modules = {m for m, _ in registry.values()}
    class_names = {c for _, c in registry.values()}
    factories = set(registry)
    tree = ast.parse(text)
    docs = _docstrings(tree)
    parent = {}
    function = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parent[child] = node
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for child in ast.walk(node):
                function.setdefault(child, node.name)
    registry_nodes = set()
    if module == KINDS_MODULE:
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name in factories:
                registry_nodes |= set(ast.walk(node))  # a factory's import and `return Class()`
            if isinstance(node, ast.ClassDef) and node.name == "Kind":
                registry_nodes |= {
                    n
                    for stmt in node.body
                    if isinstance(stmt, ast.AnnAssign)
                    and isinstance(stmt.target, ast.Name)
                    and stmt.target.id == "adapter"
                    for n in ast.walk(stmt)
                }  # the field
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.keyword)
                and node.arg == "adapter"
                and isinstance(parent.get(node), ast.Call)
                and getattr(parent[node].func, "id", None) == "Kind"
                and isinstance(node.value, ast.Name)
                and node.value.id in factories
            ):
                registry_nodes |= set(ast.walk(node))  # Kind(adapter=<factory>)
    errors = []

    def fail(node, why):
        errors.append(f"{module}:{node.lineno}: {why}")

    for node in ast.walk(tree):
        if node in registry_nodes:
            continue
        if isinstance(node, ast.Constant) and node.value == "adapter" and id(node) not in docs:
            fail(node, "spells 'adapter' as a string (getattr, vars, attrgetter, a subscript)")
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            if isinstance(node, ast.ImportFrom) and any(a.name in factories for a in node.names):
                fail(node, "imports a registry factory (build adapters with kind.adapter())")
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            else:
                names = [node.module or ""] + [f"{node.module}.{a.name}" for a in node.names]
            if any(_module_name(n) in adapter_modules for n in names):
                fail(node, "imports an adapter module (only kinds.py's factory does)")
            if any((a.asname or a.name.split(".")[-1]) == "adapter" for a in node.names):
                fail(node, "binds the name `adapter` to an import")
            continue
        if isinstance(node, ast.Name) and node.id in class_names | factories:
            fail(node, f"names {node.id} (build adapters with kind.adapter())")
        if isinstance(node, ast.Attribute) and node.attr in class_names | factories:
            fail(node, f"names {node.attr} (build adapters with kind.adapter())")
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) in FORBIDDEN_CALLS:
            if any(_is_adapter(a) for a in node.args) or any(
                kw.arg == "adapter" or (isinstance(kw.value, ast.Name) and kw.value.id == "adapter")
                for kw in node.keywords
            ):
                fail(node, f"passes an adapter through {node.func.id}()")
        if not _is_adapter(node):
            continue
        up = parent.get(node)
        if isinstance(node.ctx, ast.Store):
            ok = (
                isinstance(up, ast.Assign)
                and len(up.targets) == 1
                and (
                    (isinstance(node, ast.Attribute) and isinstance(up.value, ast.Name)
                     and up.value.id == "adapter")
                    or (isinstance(node, ast.Name) and isinstance(up.value, ast.Call)
                        and isinstance(up.value.func, ast.Attribute)
                        and up.value.func.attr == "adapter"
                        and (module, function.get(up)) in BUILDER_SITES)
                )
            )  # fmt: skip
            if not ok:
                fail(node, "binds `adapter` other than from kind.adapter() in a cli ENTRY function")
            continue
        if isinstance(up, ast.Attribute) and up.value is node:
            if up.attr.startswith("__"):
                fail(node, f"reaches the adapter's {up.attr}")
            continue
        if isinstance(up, ast.keyword) and up.arg == "adapter" and isinstance(node, ast.Name):
            continue
        if (
            isinstance(up, ast.Assign)
            and up.value is node
            and isinstance(node, ast.Name)
            and all(isinstance(t, ast.Attribute) and t.attr == "adapter" for t in up.targets)
        ):
            continue
        if (
            isinstance(up, ast.Call)
            and up.func is node
            and (module, function.get(up)) in BUILDER_SITES
            and isinstance(parent.get(up), ast.Assign)
        ):
            continue  # adapter = kind.adapter(), checked as a Store above
        fail(
            node, f"moves an adapter as {type(up).__name__} (only adapter.X, adapter=, .adapter =)"
        )
    return errors


def _key(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _strings(node):
    """String constants under node, f-string parts included."""
    for child in ast.walk(node):
        if isinstance(child, ast.Constant) and isinstance(child.value, str):
            yield child


def _docstrings(tree):
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and _key(body[0].value) is not None:
                out.add(id(body[0].value))
    return out


def scan(module, text):
    """The sites in one module's source: {(kind, module, function, token)}."""
    tree = ast.parse(text)
    docs = _docstrings(tree)
    sites = set()

    def visit(node, where):
        for child in ast.iter_child_nodes(node):
            name = where
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = f"{where}.{child.name}" if where != "<module>" else child.name
            check(child, name)
            visit(child, name)

    def env(where, key_node):
        key = _key(key_node)
        if key is None:
            sites.add(("env", module, where, f"<{ast.unparse(key_node)}>"))
        elif not CONFIG_KEY.match(key):
            sites.add(("env", module, where, key))

    def check(node, where):
        if isinstance(node, ast.Call):
            func = ast.unparse(node.func)
            if func in ("socket.create_connection", "socket.socket") and module.startswith(
                "sources."
            ):
                # A source connection outside the drivers: the Setup Flight's reach probe.
                sites.add(("tls_probe", module, where, "SSLRequest"))
            if func.endswith(ENV_CALLS) and node.args:
                env(where, node.args[0])
            elif func.split(".")[-1] in CONFIG_READERS and len(node.args) >= 2:
                if ast.unparse(node.args[0]).endswith("environ"):
                    env(where, node.args[1])
            if func.endswith("sql.SQL") and node.args:
                for s in _strings(node.args[0]):
                    verb = PG_VERB.match(s.value)
                    if verb:
                        sites.add(("pg_write", module, where, verb.group(1).upper()))
        elif isinstance(node, ast.Subscript) and ast.unparse(node.value).endswith("environ"):
            env(where, node.slice)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) in docs:
                return
            for token, pattern in PG_TOKENS:
                if pattern.search(node.value):
                    sites.add(("pg_write", module, where, token))
            create = MD_CREATE.search(node.value)
            if create and "PUBLICATION" not in node.value.upper():
                sites.add(("md_create", module, where, create.group(1).upper()))
            if "MD_RUN_FLIGHT" in node.value:
                sites.add(("run_flight", module, where, "MD_RUN_FLIGHT"))
            if "MD_UPDATE_FLIGHT" in node.value:
                sites.add(("update_flight", module, where, "MD_UPDATE_FLIGHT"))
            for token, pattern in MD_CREATE_OBJECTS:
                if pattern.search(node.value):
                    sites.add(("md_create", module, where, token))
            if re.search(r"\bMD_UPDATE_DIVE_(CONTENT|METADATA)\b", node.value):
                sites.add(("update_dive", module, where, "MD_UPDATE_DIVE"))
            if "MD_DELETE_FLIGHT" in node.value:
                sites.add(("delete_flight", module, where, "MD_DELETE_FLIGHT"))

    visit(tree, "<module>")
    return sites


@functools.cache
def flight_modules():
    """Every module some command's run can reach."""
    return tuple(sorted(set().union(*(reach(c) for c in build_flight.ENTRY))))


def scan_all(modules=None, source=_source):
    sites = set()
    for module in modules or flight_modules():
        sites |= scan(module, source(module))
    return sites


IMPORT_CALLS = ("importlib.import_module", "__import__", "import_module")
# The computed imports the scan follows instead of refusing (the Setup Flight reaches the deploy
# package; dev-docs/authority.md): each loads one action command's Owner module, by exactly
# `f"cdc_flight.{ACTION_COMMANDS[<name>]}"`, and every ACTION_COMMANDS module joins the reach of a
# command that reaches one of these modules (closure, below). Pinned by (module, function) and the
# argument's AST shape, never a line number: a moved line still matches, a changed argument doesn't.
ACTION_IMPORT_SITES = frozenset(
    {
        ("deploy.build_flight", "owner_settings"),
        ("deploy.deploy_flights", "owner_values"),
        ("deploy.deploy_flights", "depends"),
        ("deploy.manifest", "_owner_fields"),
    }
)


def _is_action_module_name(arg):
    """`f"cdc_flight.{ACTION_COMMANDS[<name>]}"` (ACTION_COMMANDS bare or as an attribute)."""
    if not isinstance(arg, ast.JoinedStr) or len(arg.values) != 2:
        return False
    prefix, field = arg.values
    if not (isinstance(prefix, ast.Constant) and prefix.value == "cdc_flight."):
        return False
    if not (
        isinstance(field, ast.FormattedValue) and field.conversion == -1 and not field.format_spec
    ):
        return False
    target = field.value
    if not (isinstance(target, ast.Subscript) and isinstance(target.slice, ast.Name)):
        return False
    table = target.value
    return (isinstance(table, ast.Name) and table.id == "ACTION_COMMANDS") or (
        isinstance(table, ast.Attribute) and table.attr == "ACTION_COMMANDS"
    )


def dynamic_imports(text, module=None):
    """Calls that import a module by a computed name (invisible to the closure), except the
    pinned ACTION_IMPORT_SITES in `module`."""
    tree = ast.parse(text)
    pinned = set()
    for fn in ast.walk(tree):
        if (
            isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
            and (
                module,
                fn.name,
            )
            in ACTION_IMPORT_SITES
        ):
            for node in ast.walk(fn):
                if (
                    isinstance(node, ast.Call)
                    and ast.unparse(node.func) in IMPORT_CALLS
                    and len(node.args) == 1
                    and not node.keywords
                    and _is_action_module_name(node.args[0])
                ):
                    pinned.add(id(node))
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and ast.unparse(node.func) in IMPORT_CALLS
        and id(node) not in pinned
    ]


def action_command_modules(source=_source):
    """build_flight.ACTION_COMMANDS' modules, read from its module-level dict literal."""
    tree = ast.parse(source("deploy.build_flight"))
    for node in tree.body:
        targets = node.targets if isinstance(node, ast.Assign) else []
        if any(isinstance(t, ast.Name) and t.id == "ACTION_COMMANDS" for t in targets):
            if not isinstance(node.value, ast.Dict):
                raise ValueError("build_flight.ACTION_COMMANDS must be a dict literal")
            return frozenset(v.value for v in node.value.values)
    raise ValueError("build_flight.ACTION_COMMANDS is missing")
