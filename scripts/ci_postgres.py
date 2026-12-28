"""Plan and verify the PostgreSQL jobs for a GitHub Actions run."""

import ast
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

SERVERS = {13: "postgres13", 16: "postgres", 18: "postgres18"}
PORTS = {13: 55413, 16: 55432, 18: 55418}


CORE = Path("src/cdc_flight/core")
# Core still owns some PostgreSQL catalog, wire-format and type contracts.
CORE_PG_FILES = {
    CORE / name
    for name in (
        "actions/delete_source.py",  # decides what to drop from the source objects it reads
        "actions/membership.py",  # add-table and column exclusion read the source catalog
        "adapter.py",
        "apply/append_apply.py",
        "apply/apply.py",
        "apply/catalog_checks.py",
        "apply/mirror.py",
        "apply/mirror2.py",
        "apply/sql_fold.py",
        "apply/sql_path.py",
        "apply/type_identity.py",  # the type identity report reads the source catalog
        "backfill/step.py",  # drives the engine's source reads with the adapter's query
        "backfill/table_actions.py",
        "log/bootstrap.py",
        "log/format2.py",
        "log/format3.py",
        "log/formats.py",  # picks PostgreSQL's format modules by kind and revision
        "log/ingest.py",
        "log/ingest_backend.py",
        "log/ingest_common.py",
        "log/ingest_log.py",
        "log/ingest_log2.py",
        "log/mysql1.py",  # pgoutput's byte grammar, and spooled beside formats 2 and 3
        "log/spool2.py",
        "log/unit_store.py",
        "ops/ops.py",
        "ops/releases.py",
        "ops/tables_cli.py",  # connects to the source: type identity and add/remove
        "runtime/config.py",
        "runtime/duck_views.py",  # ingest registers its frame uploads through it
        "runtime/explain.py",  # reads pg_class.reltuples on the source connection
        "runtime/fdwait.py",  # every wait on the replication connection and the tunnel's sockets
        "runtime/runtime.py",
        # The CA material: its pins govern PostgreSQL's verify-full (sources/postgres/ca.py).
        "tls/__init__.py",
        "tls/cas.py",
        "tls/rds_global_ca.py",
        # The SSH tunnel engine: every tunnelled PostgreSQL connection goes through it.
        "tunnel/__init__.py",
        "tunnel/ssh.py",
    )
}
# Core files with no PostgreSQL contract: a change to one skips the PostgreSQL tier. Every core
# file is in exactly one of the two sets (tests/test_ci_postgres.py); one in neither is "full".
CORE_NEUTRAL_FILES = {
    CORE / name
    for name in (
        "__init__.py",
        "backfill/concurrency.py",
        "backfill/worker.py",
        "actions/__init__.py",
        "actions/action_base.py",
        "actions/action_flight.py",
        "actions/action_types.py",
        "actions/append_action.py",
        "actions/quarantine_flight.py",
        "apply/__init__.py",
        "apply/apply2.py",
        "apply/apply_run.py",
        "apply/attach.py",
        "apply/deletes_mode.py",
        "apply/drop_mode.py",
        "apply/exclusion.py",
        "apply/schema_policy.py",
        "backfill/__init__.py",
        "backfill/append_backfill.py",
        "backfill/backfill.py",
        "backfill/generation_commands.py",
        "backfill/generation_spec.py",
        "backfill/generation_spec_text.py",
        "backfill/generations.py",
        "backfill/intents.py",
        "backfill/lifecycle_commands.py",
        "backfill/lifecycle_spec.py",
        "backfill/lifecycle_spec_text.py",
        "backfill/publication_commands.py",
        "backfill/queue.py",
        "backfill/queue_spec.py",
        "backfill/reasons.py",
        "backfill/standby_backfill.py",
        "backfill/table_set.py",
        "backfill/wake.py",
        "deploy_spec.py",
        "errors.py",
        "kinds.py",
        "log/__init__.py",
        "log/compact.py",
        "log/expiry.py",
        "log/retention.py",
        "log/retention2.py",
        "log/retention_common.py",
        "log/unit_progress.py",
        "ops/__init__.py",
        "ops/audits.py",
        "ops/deploy_cleanup.py",
        "ops/doctor.py",
        "ops/doctor_cli.py",
        "ops/hold_codes.py",
        "ops/label_cli.py",
        "ops/ops_apply.py",
        "ops/ops_cleanup.py",
        "ops/ops_compact.py",
        "ops/ops_ingest.py",
        "ops/ops_queue.py",
        "ops/ops_init.py",
        "ops/source_label.py",
        "release_version.py",
        "runtime/__init__.py",
        "runtime/chain.py",
        "runtime/cpu.py",
        "runtime/distribution.py",
        "runtime/flight_schedules.py",
        "runtime/flightlog.py",
        "runtime/logredact.py",
        "runtime/run_logs.py",
        "runtime/source_connect.py",
        # First-time setup's pure generators (the PostgreSQL script lives in sources/postgres).
        "setup/__init__.py",
        "setup/answers.py",
        "setup/egress.py",
        "setup/inputs.py",
        "setup/public.py",
        "setup/read_actions.py",
        "setup/store.py",
        "setup/plan_text.py",
        "setup/write_actions.py",
    )
}
DIVE_FILES = {"dive/index.html", "dive/gallery.html", "dive/queries.snapshot.json"}
DIVE_DIRS = ("dive/src/", "dive/runtime/", "dive/gallery/")
# Query/writer contracts, tooling and shared runtime stay in the ordinary PR gate.
PARTIAL_UI_FILES = {
    Path(name)
    for name in (
        "dive/index.html",
        "dive/gallery.html",
        "dive/src/kit.tsx",
        "dive/src/screens/agent.tsx",
        "dive/src/screens/drawer.tsx",
        "dive/src/screens/help.tsx",
        "dive/src/screens/logs.tsx",
        "dive/src/screens/overview.tsx",
        "dive/src/screens/source.tsx",
        "dive/src/theme.ts",
    )
}
PARTIAL_PG16_FILES = tuple(
    f"tests/test_{name}.py"
    for name in (
        "actions_spec",
        "active_format",
        "adapter_protocol",
        "alert_rules",
        "apply2",
        "apply_fold_identity",
        "arrow_spool",
        "authority",
        "backfill_sql_fold",
        "bc_era",
        "ci_postgres",
        "column_retire",
        "deploy_flights",
        "dist",
        "distribution_name",
        "dive_queries",
        "docs",
        "exclusion_spool",
        "float_keys",
        "format2_builder",
        "format2_protocol",
        "format3_cut",
        "format3_protocol",
        "format3_store",
        "keyless_append",
        "keyless_golden",
        "keyless_guard",
        "mirror2",
        "mirror2_content",
        "native_types",
        "pgoutput",
        "pgoutput_fast",
        "protocols",
        "release_manifest",
        "replica_mode",
        "soft_deletes",
        "spool2",
        "spool_decoded",
        "spool_equivalence",
        "sql_fold",
        "sql_fold_apply",
        "sql_fold_e2e",
        "sql_text",
    )
)
HARNESS_PREFIXES = (
    "test_ci_",
    "test_conftest",
    "test_md_",
    "test_perf_",
    "test_layout",
    "test_docs",
    "test_dist",
    "test_package_stub",
)
PG_MARKERS = {"postgres", "replica", "pg_compat", "pg_sensitive"}
LOCAL_LIBRARIES = {"duckdb", "pyarrow", "pytest"}
OPAQUE_IMPORTS = {"atexit", "importlib", "runpy", "subprocess", "__main__"}
SAFE_CONFTEST_FIXTURES = {
    "track_source_namespaces",
    "isolate_nested_harness_environment",
    "stores",
}


def path_kind(path, *, has_zones):
    """Return the approved source zone or require further test inspection."""
    name = path.as_posix()
    if name.startswith("docs/"):
        return "safe"
    if name in DIVE_FILES:
        return "safe"
    if name.startswith(DIVE_DIRS) and path.suffix in {
        ".ts",
        ".tsx",
        ".css",
        ".svg",
        ".png",
        ".html",
    }:
        return "safe"
    if has_zones and path in CORE_NEUTRAL_FILES:
        return "safe"
    if (
        path.parent == Path("tests")
        and path.suffix == ".py"
        and path.stem.startswith("test_")
        and not path.stem.startswith(HARNESS_PREFIXES)
    ):
        return "test"
    return "full"


def import_names(node, packages, package=""):
    if isinstance(node, ast.Import):
        return {alias.name.removeprefix("tests.") for alias in node.names}
    if not isinstance(node, ast.ImportFrom):
        return set()
    if any(alias.name == "*" for alias in node.names):
        return {"<unresolved>"}
    module = node.module or ""
    if node.level:
        try:
            module = importlib.util.resolve_name("." * node.level + module, package)
        except ImportError:
            return {"<unresolved>"}
    if module == "tests":
        return {alias.name for alias in node.names}
    if module.startswith("tests."):
        return {module.removeprefix("tests.")}
    related = {f"{module}.{alias.name}" for alias in node.names}
    if module == "cdc_flight":
        # Treat unresolved flat exports conservatively, even if there is no file.
        return related
    return {module} | (related & packages.keys())


def source_imports():
    root = Path("src")
    packages = {
        ".".join(p.relative_to(root).with_suffix("").parts).removesuffix(".__init__"): p
        for p in (root / "cdc_flight").rglob("*.py")
    }
    graph = {}
    blocked = set()
    for name, path in packages.items():
        if name != "cdc_flight.core" and not name.startswith("cdc_flight.core."):
            blocked.add(name)
            continue
        package = name if path.name == "__init__.py" else name.rpartition(".")[0]
        imports, opaque = inspect_imports(path, packages, package)
        graph[name] = imports & packages.keys()
        if (
            opaque
            or path in CORE_PG_FILES
            or any(imp.startswith("cdc_flight.") and imp not in packages for imp in imports)
        ):
            blocked.add(name)
    return packages, {name for name in packages if closure({name}, graph) & blocked}


def inspect_imports(path, packages, package=""):
    imports = set()
    opaque = path.is_symlink()
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        imports.update(import_names(node, packages, package))
        if isinstance(node, ast.Name) and node.id in {
            "__import__",
            "eval",
            "exec",
            "pytest_plugins",
        }:
            opaque = True
        if isinstance(node, ast.Attribute) and node.attr in {
            "getfixturevalue",
            "_exit",
            "exit",
            "modules",
        }:
            opaque = True
        if isinstance(node, ast.alias) and node.name in {"_exit", "exit", "modules", "__main__"}:
            opaque = True
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if (
                node.value == "__main__"
                or "CDC_TEST_PG" in node.value
                or "CDC_TEST_REPLICA_DSNS" in node.value
            ):
                opaque = True
    root_names = {name.split(".", 1)[0] for name in imports}
    external = sys.stdlib_module_names | LOCAL_LIBRARIES | {"cdc_flight"}
    unknown = root_names - external - packages.keys()
    return imports, opaque or bool(unknown or root_names & OPAQUE_IMPORTS)


def closure(roots, graph):
    seen = set()
    todo = list(roots)
    while todo:
        name = todo.pop()
        if name not in seen:
            seen.add(name)
            todo.extend(graph.get(name, ()))
    return seen


def collectable_tests(changed):
    modules = {p.stem: p for p in Path("tests").glob("*.py")}
    if any(not p.is_file() or p.is_symlink() for p in changed):
        return []
    packages, blocked_source = source_imports()
    known = packages | modules
    imports, opaque = {}, set()
    readers = defaultdict(set)
    for name, path in modules.items():
        used, unresolved = inspect_imports(path, known)
        imports[name] = used & modules.keys()
        if (
            unresolved
            or used & blocked_source
            or any(imp.startswith("cdc_flight.") and imp not in packages for imp in used)
            or "cdc_flight" in used
            or name == "conftest"
            or name.startswith(("md_", *HARNESS_PREFIXES))
        ):
            opaque.add(name)
        for imported in imports[name]:
            readers[imported].add(name)
    affected = closure({p.stem for p in changed}, readers)
    if closure(affected, imports) & opaque:
        return []
    return [modules[name] for name in sorted(affected) if name.startswith("test_")]


def changed_pr_paths(pull_request):
    base, head = (pull_request[side]["sha"] for side in ("base", "head"))
    # Treat renames as deletion plus addition, so a sensitive old path still counts.
    merge_base = subprocess.check_output(["git", "merge-base", base, head]).strip()
    raw = subprocess.check_output(
        ["git", "diff", "--name-only", "-z", "--no-renames", merge_base, head, "--"]
    )
    if not raw:
        return []
    if not raw.endswith(b"\0") or any(not part for part in raw[:-1].split(b"\0")):
        raise ValueError("invalid changed-path list")
    return [Path(os.fsdecode(part)) for part in raw[:-1].split(b"\0")]


def partial_paths(paths):
    # A missing or symlinked path may be the old side of a rename, a deletion,
    # or other uncertain input. These changes keep the ordinary PR gate.
    return bool(paths) and all(
        path.is_file()
        and not path.is_symlink()
        and ((path.parent == Path("docs") and path.suffix == ".md") or path in PARTIAL_UI_FILES)
        for path in paths
    )


def narrow_pull_request(pull_request, *, paths=None):
    if any(label["name"] == "full-matrix" for label in pull_request["labels"]):
        return False
    paths = changed_pr_paths(pull_request) if paths is None else paths
    if not paths:
        return False
    zones = Path("tests/test_layout.py").is_file()
    tests = []
    for path in paths:
        kind = path_kind(path, has_zones=zones)
        if kind == "full":
            return False
        if kind == "test":
            tests.append(path)
    if not tests:
        return True
    targets = collectable_tests(tests)
    if not targets:
        return False
    return collect_independently(targets)


def collect_independently(targets):
    with tempfile.TemporaryDirectory(prefix="pg-collection-") as temp:
        record_path = Path(temp) / "collection.json"
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                __file__,
                "inspect-collection",
                str(record_path),
                *map(str, targets),
            ],
            capture_output=True,
            timeout=90,
        )
        if result.returncode:
            return False
        try:
            record = json.loads(record_path.read_text())
        except (OSError, ValueError):
            return False
    return (
        isinstance(record, dict)
        and record.keys() == {"accepted", "items"}
        and record["accepted"] is True
        and type(record["items"]) is int
        and record["items"] >= max(1, len(targets))
    )


def inspect_collection(record_path, paths):
    import pytest

    class Collection:
        accepted = False
        skipped = False
        items = 0

        def pytest_collectreport(self, report):
            self.skipped |= report.skipped

        def pytest_collection_finish(self, session):
            collected = {item.path.relative_to(Path.cwd()).as_posix() for item in session.items}
            self.items = len(session.items)
            self.accepted = collected == set(paths) and all(
                independent_item(item) for item in session.items
            )

    for name in (
        "PYTEST_ADDOPTS",
        "PYTEST_PLUGINS",
        "CDC_TEST_PG_DSN",
        "CDC_TEST_PG_MAJOR",
        "CDC_TEST_REPLICA_DSNS",
        "CDC_TEST_MD",
        "MOTHERDUCK_TOKEN",
        "motherduck_token",
    ):
        os.environ.pop(name, None)
    os.environ["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    collector = Collection()
    result = pytest.main(
        ["--collect-only", "-q", "-p", "no:cacheprovider", *paths], plugins=[collector]
    )
    if result != pytest.ExitCode.OK or not collector.accepted or collector.skipped:
        return False
    Path(record_path).write_text(json.dumps({"accepted": True, "items": collector.items}))
    return True


def independent_item(item):
    if PG_MARKERS & {marker.name for marker in item.iter_markers()}:
        return False
    if any(name.startswith(("pg_", "postgres")) for name in item.fixturenames):
        return False
    for name, definitions in item._fixtureinfo.name2fixturedefs.items():
        for definition in definitions:
            module = definition.func.__module__
            if module == "conftest" and name not in SAFE_CONFTEST_FIXTURES:
                return False
            if module != "conftest" and not module.startswith("_pytest."):
                # Local fixture modules were checked in the transitive import graph.
                if not Path("tests", f"{module}.py").is_file():
                    return False
    return True


def plan(pull_request=False, *, narrow=False, partial=False):
    if partial and not (pull_request and narrow):
        raise ValueError("partial CI requires PostgreSQL compatibility lanes on a pull request")
    tests = []
    for major, service in SERVERS.items():
        count = 6 if pull_request and major == 16 else 4
        if narrow and major != 16:
            tests.append(
                dict(
                    name=f"compatibility (PG{major})",
                    major=major,
                    service=service,
                    port=PORTS[major],
                    shard="",
                    shard_number=0,
                )
            )
            continue
        for shard in range(1, count + 1):
            lane = "partial tests" if partial else "tests"
            tests.append(
                dict(
                    name=f"{lane} (PG{major}, shard {shard}/{count})",
                    major=major,
                    service=service,
                    port=PORTS[major],
                    shard=f"{shard}/{count}",
                    shard_number=shard,
                )
            )
            if partial:
                tests[-1]["selected_files"] = list(PARTIAL_PG16_FILES)
    replicas = [
        dict(
            name=f"replica (PG{major} primary + standby)",
            major=major,
            primary_port=55600 + major,
            standby_port=55610 + major,
        )
        for major in (16, 18)
    ]
    return tests, replicas


def verify(expected, pages):
    """Compare the PostgreSQL jobs against the plan, keeping duplicate names visible."""
    prefixes = ("tests (PG", "partial tests (PG", "compatibility (PG", "replica (PG")
    # The duckdb leg's jobs carry "duckdb <version> " before the same names, so each leg's verify
    # counts its own jobs only: the lock's leg ignores them (they don't start with its prefixes).
    legs = {" ".join(name.split(" ", 2)[:2]) + " " for name in expected}
    if len(legs) == 1 and next(iter(legs)).startswith("duckdb "):
        prefixes = tuple(next(iter(legs)) + p for p in prefixes)
    actual = Counter()
    for page in pages:
        for job in page["jobs"]:
            name = job["name"].rsplit(" / ", 1)[-1]
            if name.startswith(prefixes):
                actual[name, job["conclusion"]] += 1
    required = Counter((name, "success") for name in expected)
    if required != actual:
        raise SystemExit(
            f"PostgreSQL jobs differ from plan: missing={required - actual}, "
            f"unexpected={actual - required}"
        )
    print(f"All {len(expected)} planned PostgreSQL jobs passed")


def main():
    if sys.argv[1:2] == ["inspect-collection"]:
        raise SystemExit(0 if inspect_collection(sys.argv[2], sys.argv[3:]) else 1)
    if sys.argv[1:] == ["verify"]:
        verify(json.loads(os.environ["EXPECTED_POSTGRES_JOBS"]), json.load(sys.stdin))
        return
    if sys.argv[1:] != ["plan"]:
        raise SystemExit("usage: ci_postgres.py plan|verify")
    is_pr = os.environ["GITHUB_EVENT_NAME"] == "pull_request"
    narrow = partial = False
    if is_pr:
        try:
            event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
            request = event["pull_request"]
            paths = changed_pr_paths(request)
            narrow = narrow_pull_request(request, paths=paths)
            partial = (
                narrow
                and partial_paths(paths)
                and all(
                    Path(file).is_file() and not Path(file).is_symlink()
                    for file in PARTIAL_PG16_FILES
                )
            )
        except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError, SyntaxError):
            narrow = partial = False
            print("Could not classify the PR paths; using the full PostgreSQL matrix")
    if partial:
        print("partial CI (docs/UI)")
    tests, replicas = plan(is_pr, narrow=narrow, partial=partial)
    expected = [row["name"] for row in tests + replicas]
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"tests={json.dumps({'include': tests})}", file=output)
        print(f"replicas={json.dumps({'include': replicas})}", file=output)
        print(f"expected={json.dumps(expected)}", file=output)


if __name__ == "__main__":
    main()
