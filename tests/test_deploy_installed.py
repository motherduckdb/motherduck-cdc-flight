"""cdc-flight-deploy from an installed release (cdc_flight/deploy/origin.py): the built wheel,
unpacked as an index install would leave it (no direct_url.json), deploys only the releases support.py allows,
and builds exactly what the checkout builds (charts, notifier, Dive, plan digest)."""

import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from cdc_flight.deploy import build_notifier, origin, support

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402

VERSION = origin.version()
# CDC_INSTALLED_VENV: a venv with the wheel installed (uv venv; uv pip install <wheel>), so
# the dependencies come from the wheel's metadata. The installed-copy probes then run with its
# interpreter against its site-packages, not the unpacked wheel in this venv.
VENV = os.environ.get("CDC_INSTALLED_VENV")


def python():
    return str(Path(VENV) / "bin/python") if VENV else sys.executable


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
    if VENV:
        site = subprocess.run(
            [python(), "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
            capture_output=True, text=True, check=True,
        )  # fmt: skip
        return Path(site.stdout.strip())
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
        [python(), "-I", str(script)], capture_output=True, text=True, cwd="/", timeout=120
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


def test_installed_mode_deploys_the_releases_it_supports(installed, tmp_path):
    older = sorted(r for r, tier in support.TIERS.items() if tier == support.DEPLOY)
    found = probe(
        installed,
        "from cdc_flight.deploy import origin\n"
        "out = {}\n"
        f"for package in ({VERSION!r}, *{older!r}, '0.5.3', '0.0.9', {t.SHA!r}):\n"
        "    try:\n"
        "        out[package] = origin.release(package, 'shop.toml')\n"
        "    except origin.OriginError as exc:\n"
        "        out[package] = str(exc)\n"
        "print(json.dumps(out))\n",
        tmp_path,
    )
    assert [found[r] for r in (VERSION, *older)] == [VERSION, *older]
    assert found["0.5.3"] == (
        f'refused: shop.toml pins package = "0.5.3", and cdc-flight-deploy {VERSION} can inspect '
        "release 0.5.3 and upgrade from it, but not deploy it. "
        f'Set package = "{VERSION}", or run release 0.5.3\'s command: '
        "uvx --from motherduck-cdc-flight==0.5.3 cdc-flight-deploy flights shop.toml"
    )
    assert found["0.0.9"] == (
        f'refused: shop.toml pins package = "0.0.9", and cdc-flight-deploy {VERSION} doesn\'t '
        f'know release 0.0.9. Set package = "{VERSION}", or run release 0.0.9\'s command: '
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
        # A source's plan header names its source database type; the notifier's doesn't.
        tail = (
            "(installed package):"
            if name == "notifier"
            else "(installed package), source database type "
        )
        assert ", release" in plan and tail in plan, (name, plan[:200])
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
    assert "{flights,dive,notifier,file,setup,upgrade}" in capsys.readouterr().out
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
        origin.OriginError, match='pins package = "0.3.0".*Set package = "0.3.0rc1"'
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


# --- the installed release runs: every module imports, every alias is its target, each
# --- Flight stub reaches CLI dispatch, the built notifier runs (no MotherDuck, no deploy)

SSH = {
    "host": "bastion.example.com",
    "port": 22,
    "user": "tunnel",
    "secret": "cdc_ssh",
    "host_key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILK+PwXOJvhFSMkQ0wJu4YBXl0rNgi3mWQGzfFDe5t6x",
}


def test_every_installed_module_imports_from_the_installed_copy(installed, tmp_path):
    """pkgutil.walk_packages over the installed cdc_flight imports every module, each from the
    installed copy: a subpackage missing from the wheel (no __init__, no package data) fails."""
    found = probe(
        installed,
        "import importlib, pkgutil, cdc_flight\n"
        "names, failed = [], {}\n"
        "def onerror(name):\n"
        "    failed[name] = 'walk'\n"
        "for m in pkgutil.walk_packages(cdc_flight.__path__, 'cdc_flight.', onerror=onerror):\n"
        "    try:\n"
        "        importlib.import_module(m.name)\n"
        "        names.append(m.name)\n"
        "    except BaseException as exc:\n"
        "        failed[m.name] = repr(exc)[:300]\n"
        "files = {n: sys.modules[n].__file__ for n in names}\n"
        "print(json.dumps(dict(names=names, failed=failed, files=files)))\n",
        tmp_path,
    )
    assert found["failed"] == {}
    src = ROOT / "src"
    expected = {
        ".".join(p.relative_to(src).with_suffix("").parts).removesuffix(".__init__")
        for p in (src / "cdc_flight").rglob("*.py")
        if "__pycache__" not in p.parts
    } - {"cdc_flight"}
    assert set(found["names"]) == expected
    site = str(Path(installed).resolve())
    assert [
        n for n, f in found["files"].items() if not str(Path(f).resolve()).startswith(site)
    ] == []


def test_every_installed_alias_is_its_target_module(installed, tmp_path):
    """Each alias shim left at an old flat path (R6 of the 0.4.0 refactor) imports, in the
    installed copy, as the very module it names: the deployed stubs, frozen references and
    any caller of an old name share one module object."""
    shims = {}
    from srcscan import SRC, src_files

    for path in (p for p in src_files(shims=True) if p.parent == SRC):  # aliases are flat
        text = path.read_text()
        match = re.search(r"^from cdc_flight\.([\w.]+) import (\w+) as _m$", text, re.M)
        if match and "sys.modules[__name__] = _m" in text:
            shims[f"cdc_flight.{path.stem}"] = f"cdc_flight.{match[1]}.{match[2]}"
    assert shims  # the layout has aliases to check
    found = probe(
        installed,
        "import importlib\n"
        f"shims = {shims!r}\n"
        "out = {}\n"
        "for old, new in shims.items():\n"
        "    a, b = importlib.import_module(old), importlib.import_module(new)\n"
        "    out[old] = [a is b, sys.modules[old] is sys.modules[new], b.__file__]\n"
        "print(json.dumps(out))\n",
        tmp_path,
    )
    site = str(Path(installed).resolve())
    for old, (same, registered, file) in found.items():
        assert same and registered, old
        assert str(Path(file).resolve()).startswith(site), old


BUILD = """
import uuid
from cdc_flight.deploy import build_flight, origin
from cdc_flight.core.apply import deletes_mode, drop_mode
version = origin.installed_version()
owners = {
    "table-action": {"source_id": "probe", "backfill_flight": str(uuid.UUID(int=1)),
                     "compact_flight": str(uuid.UUID(int=2))},
    "table-membership": {"source_id": "probe", "backfill_flight": str(uuid.UUID(int=1))},
}
out = {}
for command in sorted(build_flight.ENTRY):
    owner = None
    if command in build_flight.ACTION_COMMANDS:
        owner = owners.get(command, {"source_id": "probe"})
    pg = command in build_flight.PG_COMMANDS
    baked = dict(
        pg_ca="rds-us-east-1" if pg else None,
        ssh=SSH if pg else None,
        logs_days=7,
        dropped_columns=next(m for m in drop_mode.MODES if m != drop_mode.DEFAULT)
        if command in drop_mode.COMMANDS else None,
        deletes=next(m for m in deletes_mode.MODES if m != deletes_mode.DEFAULT)
        if command in deletes_mode.COMMANDS else None,
    )
    source = build_flight.stub(command, version, version, owner, **baked)
    out[command] = dict(source=source, baked={**baked, "ssh": pg})
print(json.dumps(out))
"""

# Runs a stub as the Flight does (a script, __main__), stopping at the CLI's argument parse:
# everything before it (version check, bakes, the stub's imports) is the deployed path.
DISPATCH = """
import argparse, json, runpy, sys
site, stub = sys.argv[1], sys.argv[2]
sys.path.insert(0, site)


class Dispatch(BaseException):
    pass


def stop(self, args=None, namespace=None):
    raise Dispatch()


argparse.ArgumentParser.parse_args = stop
sys.argv = ["main.py"]
try:
    runpy.run_path(stub, run_name="__main__")
    reached = False
except Dispatch:
    reached = True
m = sys.modules
from cdc_flight.core.apply import deletes_mode, drop_mode

names = ("cdc_flight.cli", "cdc_flight.pg_ca", "cdc_flight.ssh_tunnel", "cdc_flight.drop_mode",
         "cdc_flight.deletes_mode", "cdc_flight.run_logs")
pg_ca, ssh, logs = m.get("cdc_flight.pg_ca"), m.get("cdc_flight.ssh_tunnel"), m.get("cdc_flight.run_logs")
print(json.dumps(dict(
    reached=reached,
    argv=sys.argv,
    files={n: m[n].__file__ for n in names if n in m},
    baked=dict(
        pg_ca=pg_ca and pg_ca.baked(),
        ssh=bool(ssh and ssh.baked()),
        logs_days=logs and logs._capture and logs._capture.days,
        dropped_columns=drop_mode._baked,
        deletes=deletes_mode._baked,
    ),
)))
"""


def test_each_installed_flight_stub_runs_to_cli_dispatch(installed, tmp_path):
    """Each command's stub, built by the installed release with every bake a deploy can add
    (PG CA, SSH tunnel, logs, dropped-columns and deletes defaults), runs as a script against
    the installed copy: its version check passes, each bake lands in the installed module the
    stub names (an alias shim's target), and it reaches the CLI's dispatch."""
    from cdc_flight.deploy import build_flight

    built = probe(installed, f"SSH = {SSH!r}\n" + BUILD, tmp_path)
    assert set(built) == set(build_flight.ENTRY)
    driver = tmp_path / "dispatch.py"
    driver.write_text(DISPATCH)
    site = str(Path(installed).resolve())
    for command, b in built.items():
        stub = tmp_path / f"{command}.py"
        stub.write_text(b["source"])
        run = subprocess.run(
            [python(), "-I", str(driver), str(installed), str(stub)],
            capture_output=True, text=True, cwd="/", timeout=120,
        )  # fmt: skip
        assert run.returncode == 0, (command, run.stderr[-3000:])
        lines = run.stdout.strip().splitlines()
        assert lines[0].startswith("pg-cdc-flight-stub version_check ok "), (command, lines[0])
        got = json.loads(lines[-1])
        assert got["reached"], command
        assert got["argv"][:2] == ["main.py", command]
        assert got["baked"] == b["baked"], command
        assert "cdc_flight.cli" in got["files"]
        for name, file in got["files"].items():
            assert str(Path(file).resolve()).startswith(site), (command, name)


NOTIFIER = """
import io, os, runpy, urllib.request
from cdc_flight.deploy import build_notifier
built = os.path.join(TMP, "notifier_flight.py")
with open(built, "w") as f:
    f.write(build_notifier.source())
for name in [n for n in sys.modules if n == "cdc_flight" or n.startswith("cdc_flight.")]:
    del sys.modules[name]  # the built file stands alone: nothing of the package


class NoPackage:  # the site stays on sys.path (duckdb is there), but cdc_flight can't load
    def find_spec(self, name, path=None, target=None):
        if name == "cdc_flight" or name.startswith("cdc_flight."):
            raise ImportError(f"the built notifier imported {name} from the package")


sys.meta_path.insert(0, NoPackage())
import duckdb
real, opened, posted = duckdb.connect, [], []


def connect(target, *args, **kwargs):  # MotherDuck faked: a local cdc_ops
    opened.append(target)
    con = real()
    con.execute(f"ATTACH '{os.path.join(TMP, 'cdc_ops.duckdb')}' AS cdc_ops")
    con.execute("USE cdc_ops")
    return con


def urlopen(request, *args, **kwargs):  # the network faked
    posted.append(getattr(request, "full_url", request))
    return io.BytesIO(b"ok")


duckdb.connect, urllib.request.urlopen = connect, urlopen
os.environ.update({"CDC_ALERT_ROUTES": "slack", "cdc_alerts_SLACK_WEBHOOK_URL": "https://hooks.invalid/x"})
try:
    runpy.run_path(built, run_name="__main__")
    code = "returned"
except SystemExit as exc:
    code = exc.code
mods = {m: getattr(sys.modules[m], "__file__", None) for m in sys.modules if m.startswith("cdc_flight")}
print(json.dumps(dict(code=code, opened=opened, posted=posted, modules=mods)))
"""


def test_the_installed_notifier_build_runs_to_its_end(installed, tmp_path):
    """The notifier built by the installed release runs as the Flight runs it (__main__), with
    MotherDuck and the network faked: it connects once, posts only to the configured hook,
    exits 0, and runs on the four embedded modules alone (no file of the package)."""
    found = probe(
        installed,
        f"TMP = {str(tmp_path)!r}\n" + NOTIFIER,
        tmp_path,
    )
    assert found["code"] == 0
    assert found["opened"] == ["md:cdc_ops?attach_mode=single"]
    assert set(found["posted"]) <= {"https://hooks.invalid/x"}
    assert found["modules"] == {
        m: None for m in ["cdc_flight"] + [f"cdc_flight.{n}" for n in build_notifier.MODULES]
    }
