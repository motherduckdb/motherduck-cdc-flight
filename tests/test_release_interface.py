"""This tool's render of an older release's Flights, run by that release's published package.

A release this tool may deploy (support.TIERS) must accept what the tool gives its Flights:
the requirement, the stub's install check and bake lines, its arguments and its owner
settings. CI builds one environment per such release, installed from the package index, and
names their folder in CDC_RELEASE_VENVS (<folder>/<release>/bin/python, with the [ssh] extra). Nothing connects
anywhere, and no command's work runs.
"""

import os
import subprocess
from pathlib import Path

import pytest
import test_deploy_flights as t
from deploy_golden import _host_key

from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import manifest, origin, support

VENVS = os.environ.get("CDC_RELEASE_VENVS")


def checked(tiers=None, own=None, tagged=None):
    """The releases to prove: every one in DEPLOY, except this code's own version while it has
    no tag (the release PR lists it before it's published). Any other one must install."""
    tiers = support.TIERS if tiers is None else tiers
    own = origin.version() if own is None else own
    if tagged is None:
        listed = ["git", "-C", str(t.ROOT), "tag", "-l", f"v{own}"]
        tagged = bool(subprocess.run(listed, capture_output=True, text=True, check=True).stdout)
    deploy = sorted(r for r, tier in tiers.items() if tier == support.DEPLOY)
    return [r for r in deploy if r != own or tagged]


RELEASES = checked()

# Every setting with a bake line, stated and not its default.
SETTINGS = {
    "enabled = false": "enabled = true",
    "# [backfill]\n# concurrency = 2": "[backfill]\nconcurrency = 3",
    '# [apply]\n# dropped_columns = "retire"': '[apply]\ndropped_columns = "remove"',
    '# deletes = "hard"': 'deletes = "soft"',
    '# type_widening = "in_place"': 'type_widening = "hold"',
    '# table_renames = "follow"': 'table_renames = "hold"',
    "days = 7 ": "days = 5 ",
}

# Runs in the release's environment, before the stub: the release's parser reads the stub's
# arguments and its Owner reads OWNER, and the run stops there.
HARNESS = """
import argparse, importlib, json, sys

OWNERS = {
    "table-action": "cdc_flight.core.actions.action_flight",
    "table-membership": "cdc_flight.membership_flight",
    "quarantine": "cdc_flight.core.actions.quarantine_flight",
    "epoch": "cdc_flight.epoch_flight",
    "delete-source": "cdc_flight.delete_source_flight",
}
parse = argparse.ArgumentParser.parse_args


def parse_and_stop(self, *args, **kwargs):
    found = parse(self, *args, **kwargs)
    if found.owner is not None:
        module = importlib.import_module(OWNERS[found.command])
        module.Owner.from_dict(json.loads(found.owner))
    print("accepted", found.command, "owner" if found.owner else "-")
    raise SystemExit(0)


argparse.ArgumentParser.parse_args = parse_and_stop
exec(compile(open(sys.argv[1]).read(), "stub", "exec"), {"__name__": "__main__"})
"""


def variants(tmp_path):
    """Source files that between them bake every setting: a named CA, then a CA file with a
    bastion."""
    from cdc_flight.sources.postgres import ca

    pem = ca.CAS["rds-us-east-1"][0]  # any real CA certificate
    (tmp_path / "provider.pem").write_text(pem)
    named = dict(SETTINGS)
    filed = dict(SETTINGS) | {
        f'pg_ca = "{t.CA}"': 'pg_ca_file = "provider.pem"',
        "# [ssh]": (
            '[ssh]\nhost = "bastion.example.com"\nuser = "cdc"\nsecret = "cdc_ssh"\n'
            f'host_key = "{_host_key()}"\n# [ssh]'
        ),
    }
    return {"named-ca": named, "ca-file-and-ssh": filed}


def rendered(tmp_path, monkeypatch, release, replace):
    """The Flight versions this tool, installed, would create for `release`."""
    monkeypatch.setattr(origin, "checkout_root", lambda: None)
    path = t.source_file(tmp_path, **{f'package = "{t.SHA}"': f'package = "{release}"'}, **replace)
    src = df.load_source(path)
    md = t.FakeMD(secrets=("cdc_pg", "cdc_ssh"))
    plan = df.run(md, src, release)
    df.run(md, src, release, apply=True, expect=plan.summary["digest"])
    return {f["summary"]["flight_name"]: f["versions"][-1] for f in md.flights_.values()}


needs_releases = pytest.mark.skipif(
    not VENVS, reason="CI's release environments (CDC_RELEASE_VENVS)"
)


def test_only_an_unpublished_own_version_is_left_out():
    tiers = {"1.1.0": support.DEPLOY, "1.0.0": support.DEPLOY, "0.9.0": support.RECOGNISED}
    assert checked(tiers, "1.1.0", tagged=False) == ["1.0.0"]  # the release PR
    assert checked(tiers, "1.1.0", tagged=True) == ["1.0.0", "1.1.0"]
    assert checked(tiers, "1.2.0", tagged=False) == ["1.0.0", "1.1.0"]


@needs_releases
@pytest.mark.parametrize("release", RELEASES)
def test_the_published_package_matches_its_manifest(tmp_path, release):
    actions = tmp_path / "actions.json"
    with actions.open("w") as out:
        shown = ["git", "-C", str(t.ROOT), "show", f"v{release}:flights/actions.json"]
        subprocess.run(shown, stdout=out, check=True)
    script = str(t.ROOT / "scripts" / "release_manifest.py")
    run = subprocess.run(
        [str(Path(VENVS) / release / "bin" / "python"), "-I", script, "check", release]
        + ["--actions", str(actions)],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=tmp_path,
    )
    assert run.returncode == 0, run.stdout + run.stderr


@needs_releases
@pytest.mark.parametrize("release", RELEASES)
def test_the_release_runs_what_this_tool_renders(tmp_path, monkeypatch, release):
    python = Path(VENVS) / release / "bin" / "python"
    harness = tmp_path / "harness.py"
    harness.write_text(HARNESS)
    baked = set()
    for name, replace in variants(tmp_path).items():
        stubs = rendered(tmp_path, monkeypatch, release, replace)
        assert len(stubs) == len(manifest.load(release)["order"])
        for flight, version in stubs.items():
            # CI's environment holds the [ssh] extra, which the tunnel variant asks for.
            wanted = {f"{origin.PACKAGE}{extra}=={release}" for extra in ("", "[ssh]")}
            assert set(version["requirements_txt"].splitlines()) <= wanted, flight
            stub = tmp_path / "stub.py"
            stub.write_text(version["source_code"])
            run = subprocess.run(
                [str(python), "-I", str(harness), str(stub)],
                capture_output=True,
                text=True,
                timeout=120,
                env={"PATH": os.environ["PATH"]},
                cwd=tmp_path,
            )
            assert run.returncode == 0 and "accepted " in run.stdout, (name, flight, run.stderr)
            baked |= {line.split(" = ")[0] for line in version["source_code"].splitlines()}
    lines = {"DELETES", "DROPPED_COLUMNS", "CONCURRENCY", "LOGS_DAYS", "PG_CA", "PG_CA_PEM", "SSH"}
    lines |= {"TYPE_WIDENING", "TABLE_RENAMES"}
    assert lines <= baked, f"a setting never reached a stub: {sorted(lines - baked)}"
