"""R5f of the 0.4.0 refactor: tests that scan the source see every module, subpackages
included. tests/srcscan.py is the one scanner; a canary pins that it sees a nested module,
and a meta-test bans the flat `.glob("*.py")` pattern from coming back."""

import ast
from pathlib import Path

from srcscan import SRC, dotted, rel, src_files

TESTS = Path(__file__).resolve().parent


def test_the_scanner_sees_a_module_planted_in_a_nested_subpackage(tmp_path):
    (tmp_path / "flat.py").write_text("")
    nested = tmp_path / "sources" / "canary"
    nested.mkdir(parents=True)
    (nested / "__init__.py").write_text("")
    (nested / "hidden_mod.py").write_text("")
    (tmp_path / "__pycache__").mkdir()
    (tmp_path / "__pycache__" / "stale.py").write_text("")
    files = src_files(tmp_path)
    assert [rel(p, tmp_path) for p in files] == [
        "flat.py", "sources/canary/__init__.py", "sources/canary/hidden_mod.py",
    ]  # fmt: skip
    assert {dotted(p, tmp_path) for p in files} == {
        "flat", "sources.canary", "sources.canary.hidden_mod",
    }  # fmt: skip


def test_the_scanner_covers_the_real_subpackages():
    names = {dotted(p) for p in src_files()}
    assert {"ingest", "core.adapter", "sources.postgres.capture"} <= names
    assert any(n.startswith("deploy.") for n in names)


def test_no_test_globs_python_files_flat():
    """`.glob("*.py")` sees one directory: a test scanning the source with it silently
    misses core/, sources/ and deploy/. Use srcscan.src_files (rglob). A named pattern
    such as tests' "test_*.py" (listing test files) isn't a source scan and is allowed."""
    offenders = []
    for path in sorted(TESTS.glob("test_*.py")) + [
        TESTS / "authority_scan.py",
        TESTS / "conftest.py",
    ]:
        for node in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "glob"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and str(node.args[0].value).startswith("*")
                and str(node.args[0].value).endswith(".py")
                and path.name != "test_srcscan.py"
            ):
                offenders.append(f"{path.name}:{node.lineno}")
    assert offenders == []


def test_the_meta_test_catches_a_flat_glob(tmp_path):
    tree = ast.parse('for p in SRC.glob("*.py"):\n    pass\n')
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and n.func.attr == "glob"]
    assert calls and calls[0].args[0].value == "*.py"
    assert SRC.is_dir()
