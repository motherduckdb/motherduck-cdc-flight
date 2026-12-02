"""cdc-flight-deploy from an installed release (cdc_flight/deploy/origin.py): the built wheel,
unpacked as an index install would leave it (no direct_url.json), deploys only its own release,
and builds exactly what the checkout builds (charts, notifier, Dive, plan digest)."""

import json
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from cdc_flight.deploy import build_notifier, origin

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402

VERSION = origin.version()


def test_this_checkout_is_checkout_mode(tmp_path):
    here = ROOT / "src/cdc_flight/deploy"
    assert origin.checkout_root(here) == ROOT
    # The same layout without .git, or naming another project, is installed mode.
    copy = tmp_path / "src/cdc_flight/deploy"
    copy.mkdir(parents=True)
    (tmp_path / "pyproject.toml").write_text((ROOT / "pyproject.toml").read_text())
    assert origin.checkout_root(copy) is None
    (tmp_path / ".git").write_text("gitdir: elsewhere\n")  # a worktree's .git is a file
    assert origin.checkout_root(copy) == tmp_path
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "other"\n')
    assert origin.checkout_root(copy) is None
    # site-packages/cdc_flight/deploy: never a checkout.
    assert origin.checkout_root(tmp_path / "site-packages/cdc_flight/deploy") is None


@pytest.fixture(scope="module")
def installed(tmp_path_factory):
    """The wheel unpacked into a directory first on sys.path: what an index install leaves."""
    if not shutil.which("uv"):
        pytest.skip("uv is not on PATH")
    out = tmp_path_factory.mktemp("wheel")
    subprocess.run(["uv", "build", "-q", "--wheel", "-o", str(out), str(ROOT)], check=True)
    (wheel,) = out.glob("*.whl")
    target = tmp_path_factory.mktemp("site")
    zipfile.ZipFile(wheel).extractall(target)
    return target


def probe(target, body, tmp_path):
    """Run `body` (it prints one JSON line) with the installed copy first on sys.path, from /,
    isolated (-I: no script directory, no PYTHONPATH, no user site)."""
    script = tmp_path / "probe.py"
    script.write_text(
        "import json, sys\n"
        f"sys.path.insert(0, {str(target)!r})\n"
        f"sys.path.insert(1, {str(ROOT / 'tests')!r})\n" + body
    )
    run = subprocess.run(
        [sys.executable, "-I", str(script)], capture_output=True, text=True, cwd="/", timeout=120
    )
    assert run.returncode == 0, run.stderr[-3000:]
    return json.loads(run.stdout.strip().splitlines()[-1])


def test_the_installed_copy_is_installed_mode_and_what_imports(installed, tmp_path):
    found = probe(
        installed,
        "import cdc_flight\n"
        "from cdc_flight.deploy import origin, main\n"
        "print(json.dumps(dict(root=origin.checkout_root(), file=cdc_flight.__file__,\n"
        "    version=origin.installed_version(), usage=main.usage())))\n",
        tmp_path,
    )
    assert found["root"] is None
    assert found["file"].startswith(str(installed))
    assert found["version"] == VERSION
    assert f"from this release ({VERSION})" in found["usage"]


def test_installed_mode_deploys_only_its_own_release(installed, tmp_path):
    found = probe(
        installed,
        "from cdc_flight.deploy import origin\n"
        "out = {}\n"
        f"for package in ({VERSION!r}, '0.0.9', {t.SHA!r}):\n"
        "    try:\n"
        "        out[package] = origin.release(package, 'shop.toml')\n"
        "    except origin.OriginError as exc:\n"
        "        out[package] = str(exc)\n"
        "print(json.dumps(out))\n",
        tmp_path,
    )
    assert found[VERSION] == VERSION
    assert found["0.0.9"] == (
        f'refused: this is cdc-flight-deploy {VERSION}, but shop.toml pins package = "0.0.9". '
        f'Set package = "{VERSION}", or run release 0.0.9\'s command: '
        "uvx --from motherduck-pg-cdc-flight==0.0.9 cdc-flight-deploy flights shop.toml"
    )
    assert found[t.SHA] == (
        f"refused: shop.toml pins a commit ({t.SHA[:12]}); a commit pin needs a checkout of it: "
        "run scripts/deploy_flights.py there"
    )


def test_a_direct_url_install_is_refused(installed, tmp_path):
    site = tmp_path / "site"
    shutil.copytree(installed, site)
    (info,) = site.glob("*.dist-info")
    (info / "direct_url.json").write_text('{"url": "file:///x.whl", "archive_info": {}}')
    found = probe(
        site,
        "from cdc_flight.deploy import origin\n"
        "try:\n"
        "    origin.installed_version(); print(json.dumps('allowed'))\n"
        "except origin.OriginError as exc:\n"
        "    print(json.dumps(str(exc)))\n",
        tmp_path,
    )
    assert found.startswith("refused: this motherduck-pg-cdc-flight is installed from a URL")


def test_the_installed_release_builds_what_the_checkout_builds(installed, tmp_path):
    """Charts, the notifier (its embedded modules and duckdb pin) and the Dive are the
    checkout's bytes; so is the plan digest of a source deploy against the same MotherDuck."""
    from cdc_flight.deploy import build_flight, deploy_dive

    path = t.source_file(tmp_path, **{t.SHA: VERSION})
    found = probe(
        installed,
        "import contextlib, io\n"
        "from cdc_flight.deploy import build_flight, build_notifier, deploy_dive\n"
        "import test_deploy_flights as t\n"
        "build_flight.on_pypi = lambda version: None\n"
        "out = io.StringIO()\n"
        "with contextlib.redirect_stdout(out):\n"
        f"    t.df.main([{str(path)!r}], md=t.FakeMD())\n"
        "print(json.dumps(dict(\n"
        "    charts={c: build_flight.chart(c) for c in build_flight.FLIGHT_CONFIG},\n"
        "    notifier=build_notifier.source(), pin=build_notifier.duckdb_pin(),\n"
        "    dive=deploy_dive.BUNDLE.read_text(), description=deploy_dive.description(),\n"
        "    plan=out.getvalue())))\n",
        tmp_path,
    )
    assert found["charts"] == {c: build_flight.chart(c) for c in build_flight.FLIGHT_CONFIG}
    assert found["notifier"] == build_notifier.source()
    assert found["pin"] == build_notifier.duckdb_pin()
    assert found["description"] == deploy_dive.description()
    if deploy_dive.BUNDLE.is_file():
        assert found["dive"] == deploy_dive.BUNDLE.read_text()
    plan = found["plan"]
    assert f", release {VERSION} (installed package):" in plan.splitlines()[0]
    # The checkout's plan of the same release (pinned() would read the tag v<VERSION>).
    import contextlib
    import io

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        t.df.main([str(path)], md=t.FakeMD(), version=VERSION)
    digest = re.compile(r"^plan digest: (\w+)$", re.M)
    assert digest.search(plan).group(1) == digest.search(out.getvalue()).group(1)


def test_the_console_script_dispatches_each_subcommand(capsys):
    from cdc_flight.deploy import main

    assert main.main([]) == 2
    assert "{flights,dive,notifier}" in capsys.readouterr().out
    assert main.main(["deploy"]) == 2
    assert "unknown command 'deploy'" in capsys.readouterr().err
    for name in main.COMMANDS:
        with pytest.raises(SystemExit) as exc:
            main.main([name, "--help"])
        assert exc.value.code == 0
        assert f"usage: cdc-flight-deploy {name}" in capsys.readouterr().out


def test_the_notifier_pin_from_metadata_equals_pyproject():
    """Installed, the notifier's duckdb pin comes from Requires-Dist: the same string."""
    import importlib.metadata

    requires = importlib.metadata.requires(origin.PACKAGE) or []
    assert build_notifier.duckdb_pin() in requires
    assert json.dumps(build_notifier.requirements()) == json.dumps(
        build_notifier.duckdb_pin() + "\n"
    )
