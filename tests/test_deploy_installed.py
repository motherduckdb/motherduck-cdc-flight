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
        # 0.0.9 predates the rename: its command is under the former name.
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
    assert found.startswith("refused: this motherduck-cdc-flight is installed from a URL")


# Source shapes from test_deploy_flights, each pinned to this release.
SHAPES = {
    "example": {},
    "ingest_enabled": {"enabled = false": "enabled = true"},
    "destructive_opt_out": {"enabled = true": "enabled = false"},
    "soft_deletes": t.SOFT,
    "logs_absent": {"[logs]\nenabled = true\ndays = 7": ""},
    "logs_3_days": {"days = 7": "days = 3"},
}
DIGEST = re.compile(r"^plan digest: (\w+)$", re.M)


def plans(tmp_path):
    """Each shape's source file, plus the alerts shape and the notifier file."""
    files = {
        name: t.source_file(tmp_path, name=f"{name}.toml", **{t.SHA: VERSION, **edits})
        for name, edits in SHAPES.items()
    }
    files["alerts"] = t.source_file(
        tmp_path, text=t.EXAMPLE.read_text() + t.ALERTS, name="alerts.toml", **{t.SHA: VERSION}
    )
    import test_deploy_notifier as tn

    return files, tn.write(tmp_path)


def test_the_installed_release_builds_what_the_checkout_builds(installed, tmp_path, monkeypatch):
    """Charts, the notifier (its embedded modules and duckdb pin) and the Dive are the
    checkout's bytes; so is the plan digest of every source shape and of the notifier,
    against the same MotherDuck."""
    from cdc_flight.deploy import build_flight, deploy_dive

    files, notifier = plans(tmp_path)
    found = probe(
        installed,
        "import contextlib, io\n"
        "from cdc_flight.deploy import build_flight, build_notifier, deploy_dive\n"
        "import test_deploy_flights as t, test_deploy_notifier as tn\n"
        "from test_deploy_notifier import md as fake_notifier_md\n"
        "build_flight.on_pypi = lambda version: None\n"
        "plans = {}\n"
        f"for name, path in { ({k: str(v) for k, v in files.items()})!r}.items():\n"
        "    out = io.StringIO()\n"
        "    with contextlib.redirect_stdout(out):\n"
        "        t.df.main([path], md=t.FakeMD())\n"
        "    plans[name] = out.getvalue()\n"
        "out = io.StringIO()\n"
        "with contextlib.redirect_stdout(out):\n"
        f"    tn.dn.main([{str(notifier)!r}], md=fake_notifier_md())\n"
        "plans['notifier'] = out.getvalue()\n"
        "bundle = deploy_dive.BUNDLE\n"
        "print(json.dumps(dict(\n"
        "    charts={c: build_flight.chart(c) for c in build_flight.FLIGHT_CONFIG},\n"
        "    notifier=build_notifier.source(), pin=build_notifier.duckdb_pin(),\n"
        "    dive=bundle.read_text() if bundle.is_file() else None,\n"
        "    description=deploy_dive.description() if deploy_dive.META.is_file() else None,\n"
        "    plans=plans)))\n",
        tmp_path,
    )
    assert found["charts"] == {c: build_flight.chart(c) for c in build_flight.FLIGHT_CONFIG}
    assert found["notifier"] == build_notifier.source()
    assert found["pin"] == build_notifier.duckdb_pin()
    # The wheel carries the bundle and its description exactly when the build had a bundle.
    bundle = deploy_dive.BUNDLE
    assert found["dive"] == (bundle.read_text() if bundle.is_file() else None)
    assert found["description"] == (deploy_dive.description() if bundle.is_file() else None)
    assert set(found["plans"]) == {*files, "notifier"}
    for name, plan in found["plans"].items():
        assert ", release" in plan and "(installed package):" in plan, (name, plan[:200])
    # The checkout's plans of the same release (pinned() would read the tag v<VERSION>).
    import contextlib
    import io

    import test_deploy_notifier as tn
    from test_deploy_notifier import md as fake_notifier_md

    # Like the probe: no PyPI request (the version may not be published yet, as for a release PR).
    monkeypatch.setattr(t.df.build_flight, "on_pypi", lambda version: None)
    for name, path in files.items():
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            t.df.main([str(path)], md=t.FakeMD(), version=VERSION)
        theirs = DIGEST.search(found["plans"][name]).group(1)
        assert theirs == DIGEST.search(out.getvalue()).group(1), name
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        tn.dn.main([str(notifier)], md=fake_notifier_md())
    theirs = DIGEST.search(found["plans"]["notifier"]).group(1)
    assert theirs == DIGEST.search(out.getvalue()).group(1), "notifier"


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


def test_installed_mode_takes_a_release_candidate_as_a_release(monkeypatch):
    """An installed 0.3.0rc1 deploys a 0.3.0rc1 pin, and refuses 0.3.0 (and vice versa) with
    the release message, never the commit one."""
    monkeypatch.setattr(origin, "installed_version", lambda: "0.3.0rc1")
    assert origin.release("0.3.0rc1", "shop.toml") == "0.3.0rc1"
    with pytest.raises(
        origin.OriginError, match='pins package = "0.3.0". Set package = "0.3.0rc1"'
    ):
        origin.release("0.3.0", "shop.toml")
    monkeypatch.setattr(origin, "installed_version", lambda: "0.3.0")
    with pytest.raises(origin.OriginError, match="uvx --from motherduck-pg-cdc-flight==0.3.0rc1"):
        origin.release("0.3.0rc1", "shop.toml")


def test_a_refusal_names_the_distribution_the_pinned_release_has(monkeypatch):
    """PyPI has no renames: a pin up to 0.3.0 is told to run that release's command under the
    former name, a later one under the current name."""
    from cdc_flight.core.runtime import distribution

    assert (
        distribution.name_of("0.3.0")
        == distribution.name_of("0.3.0rc1")
        == "motherduck-pg-cdc-flight"
    )
    assert distribution.name_of("0.2.0") == "motherduck-pg-cdc-flight"
    assert distribution.name_of("0.3.1") == distribution.name_of("0.4.0rc1") == distribution.NAME
    monkeypatch.setattr(origin, "installed_version", lambda: "0.3.1")
    with pytest.raises(origin.OriginError, match=r"uvx --from motherduck-pg-cdc-flight==0\.3\.0 "):
        origin.release("0.3.0", "shop.toml")
    monkeypatch.setattr(origin, "installed_version", lambda: "0.3.0")
    with pytest.raises(origin.OriginError, match=r"uvx --from motherduck-cdc-flight==0\.3\.1 "):
        origin.release("0.3.1", "shop.toml")
