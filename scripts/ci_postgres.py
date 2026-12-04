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
        "adapter.py",
        "apply/append_apply.py",
        "apply/apply.py",
        "apply/catalog_checks.py",
        "apply/mirror.py",
        "apply/mirror2.py",
        "apply/sql_fold.py",
        "apply/sql_path.py",
        "backfill/table_actions.py",
        "log/format2.py",
        "log/format3.py",
        "log/ingest_common.py",
        "log/ingest_log.py",
        "log/ingest_log2.py",
        "log/spool2.py",
        "log/unit_store.py",
        "ops/ops.py",
        "ops/releases.py",
        "runtime/config.py",
        "runtime/runtime.py",
    )
}
DIVE_FILES = {"dive/index.html", "dive/gallery.html", "dive/queries.snapshot.json"}
DIVE_DIRS = ("dive/src/", "dive/runtime/", "dive/gallery/")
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
    if CORE in path.parents and has_zones and path.suffix == ".py" and path not in CORE_PG_FILES:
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


def narrow_pull_request(pull_request):
    if any(label["name"] == "full-matrix" for label in pull_request["labels"]):
        return False
    base, head = (pull_request[side]["sha"] for side in ("base", "head"))
    # Treat renames as deletion plus addition, so a sensitive old path still counts.
    merge_base = subprocess.check_output(["git", "merge-base", base, head]).strip()
    raw = subprocess.check_output(
        ["git", "diff", "--name-only", "-z", "--no-renames", merge_base, head, "--"]
    )
    if not raw or not raw.endswith(b"\0"):
        return False
    zones = Path("tests/test_layout.py").is_file()
    tests = []
    for raw_path in raw.split(b"\0")[:-1]:
        path = Path(os.fsdecode(raw_path))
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


def plan(pull_request=False, *, narrow=False):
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
            tests.append(
                dict(
                    name=f"tests (PG{major}, shard {shard}/{count})",
                    major=major,
                    service=service,
                    port=PORTS[major],
                    shard=f"{shard}/{count}",
                    shard_number=shard,
                )
            )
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
    prefixes = ("tests (PG", "compatibility (PG", "replica (PG")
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
    narrow = False
    if is_pr:
        try:
            event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
            narrow = narrow_pull_request(event["pull_request"])
        except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError, SyntaxError):
            print("Could not classify the PR paths; using the full PostgreSQL matrix")
    tests, replicas = plan(is_pr, narrow=narrow)
    expected = [row["name"] for row in tests + replicas]
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"tests={json.dumps({'include': tests})}", file=output)
        print(f"replicas={json.dumps({'include': replicas})}", file=output)
        print(f"expected={json.dumps(expected)}", file=output)


if __name__ == "__main__":
    main()
