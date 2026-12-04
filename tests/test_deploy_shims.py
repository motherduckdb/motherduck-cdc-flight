"""The scripts/ deploy tools are shims over cdc_flight.deploy: each runs its own checkout's
src/, whatever cdc_flight the environment has installed (an editable install may point at
another checkout)."""

import subprocess
import sys
from pathlib import Path

import pytest
from srcscan import dotted, rel, src_files

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ("build_flight", "build_notifier", "deploy_dive", "deploy_flights", "deploy_notifier")


@pytest.mark.parametrize("tool", TOOLS)
def test_the_shim_runs_the_module_from_its_own_checkout(tool):
    probe = (
        "import runpy, sys\n"
        f"sys.argv = [{str(ROOT / 'scripts' / f'{tool}.py')!r}, '--help']\n"
        "try:\n"
        "    runpy.run_path(sys.argv[0], run_name='__main__')\n"
        "except SystemExit as exc:\n"
        "    assert exc.code in (None, 0), exc.code\n"
        f"print(sys.modules['cdc_flight.deploy.{tool}'].__file__)\n"
    )
    # -I: no user site and no script directory on the path; the shim adds src/ itself.
    out = subprocess.run(
        [sys.executable, "-I", "-c", probe], capture_output=True, text=True, check=True, cwd="/"
    ).stdout.splitlines()[-1]
    assert Path(out) == ROOT / "src" / "cdc_flight" / "deploy" / f"{tool}.py"


def test_a_shim_is_only_a_shim():
    for tool in TOOLS:
        text = (ROOT / "scripts" / f"{tool}.py").read_text()
        assert f"from cdc_flight.deploy.{tool} import main" in text
        assert len(text.splitlines()) < 15, tool


def test_nothing_in_a_flight_imports_the_deploy_tools():
    runtime = [p for p in src_files() if dotted(p).split(".")[0] != "deploy"]
    users = [rel(p) for p in runtime if "cdc_flight.deploy" in p.read_text()]
    assert users == []
