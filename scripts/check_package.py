"""Check an installed motherduck-pg-cdc-flight against this checkout, from a clean venv:

    uv venv /tmp/pkg && uv pip install --python /tmp/pkg/bin/python .
    /tmp/pkg/bin/python -I scripts/check_package.py .

The installed version is pyproject's, the installed modules are byte-identical to
src/cdc_flight, every module imports, and every command's entry function exists. A
package Flight runs exactly this code (docs/flights.md, "Package install").
Run with -I so neither the checkout nor the environment can supply cdc_flight.
"""

import ast
import importlib
import importlib.metadata
import sys
import tomllib
from pathlib import Path


def main(repo):
    project = tomllib.loads((repo / "pyproject.toml").read_text())["project"]
    installed = importlib.metadata.version(project["name"])
    assert installed == project["version"], (installed, project["version"])
    import cdc_flight

    package = Path(cdc_flight.__file__).parent
    assert repo.resolve() not in package.resolve().parents, f"imported from the checkout: {package}"
    source = repo / "src/cdc_flight"
    expected = sorted(p.name for p in source.glob("*.py"))
    found = sorted(p.name for p in package.glob("*.py"))
    assert found == expected, sorted(set(found) ^ set(expected))
    for name in expected:
        assert (package / name).read_bytes() == (source / name).read_bytes(), name
        importlib.import_module(
            "cdc_flight" if name == "__init__.py" else f"cdc_flight.{name[:-3]}"
        )
    # The deploy tools (cdc-flight-deploy): the same modules and charts, in installed mode.
    for pattern in ("deploy/*.py", "deploy/charts/*.mmd"):
        expected_files = sorted(p.relative_to(source) for p in source.glob(pattern))
        found_files = sorted(p.relative_to(package) for p in package.glob(pattern))
        assert found_files == expected_files, sorted(set(found_files) ^ set(expected_files))
        for name in expected_files:
            assert (package / name).read_bytes() == (source / name).read_bytes(), name
    from cdc_flight.deploy import main as deploy_main
    from cdc_flight.deploy import origin

    assert origin.checkout_root() is None, "the installed deploy tools think they're a checkout"
    assert "cdc_flight.deploy.main:main" in {
        e.value
        for e in importlib.metadata.entry_points(group="console_scripts")
        if e.name == "cdc-flight-deploy"
    }
    assert callable(deploy_main.main)
    # build_flight.py's ENTRY, read without importing it (it imports from src/).
    tree = ast.parse((repo / "src/cdc_flight/deploy/build_flight.py").read_text())
    entry = next(
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "ENTRY"
    )
    cli = importlib.import_module("cdc_flight.cli")
    for command, function in sorted(entry.items()):
        assert callable(getattr(cli, function, None)), (command, function)
    print(f"{project['name']} {installed}: {len(expected)} modules, {len(entry)} commands ok")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
