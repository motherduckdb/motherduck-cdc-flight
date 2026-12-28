"""Release manifests, support tiers and the stub contract (dev-docs/releases.md)."""

import hashlib
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import flight_stub
import pytest

from cdc_flight.deploy import build_flight, manifest, origin, support
from cdc_flight.sources.postgres import ca

ROOT = Path(__file__).resolve().parents[1]
VERSION = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
CONTRACT = ROOT / "tests/fixtures/stub-contract-1.json"
# A committed manifest never changes: a release's facts are what that release shipped.
FROZEN = {
    "0.5.3": "54def5fec17172c340e34ee21bd06ec798d934bbf483209a3ab38bb93ca9852f",
    "0.6.0": "87c560f293e52a8c9be62f1da66906963b4e0d8536651ede45480bd68c23df66",
    "0.6.1": "6301d7018050d783bdd24c401a7c52a812ab515cfb8099ed1c1a43fc618fb771",
    "0.7.0": "7f207a419e36e3e033bcd6f04fd628c5e3dcc6f3f185e7677503ce7a9c9ed38d",
}


def folder_digest(folder):
    files = sorted(p for p in folder.rglob("*") if p.is_file())
    joined = "".join(f"{p.relative_to(folder).as_posix()}\0{p.read_text()}\0" for p in files)
    return hashlib.sha256(joined.encode()).hexdigest()


def contract_stubs():
    """Every command's stub with every setting it can bake set to something not its default."""
    bake = dict(ssh=None, logs_days=30)
    found = {}
    for command in sorted(build_flight.ENTRY):
        if command in build_flight.ORG_COMMANDS:
            continue
        given = dict(bake)
        flags = flight_stub.DEFAULT_FLAGS.get(command)
        if flags:
            given["owner"] = flight_stub.owner_of(flags)
        if command in build_flight.PG_COMMANDS:
            given["pg_ca"] = "rds-global"
            given["ssh"] = dict(
                host="bastion.example.com",
                port=22,
                user="cdc_tunnel",
                host_key="ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAOhB7/zzhC+HXDdGOdLwJln5NYwm6UNXx3chmQSVTG4",
                secret="cdc_ssh",
            )
        entry = manifest.build(VERSION)["commands"][command]["bake"]
        if "dropped_columns" in entry:
            given["dropped_columns"] = "remove"
        if "deletes" in entry:
            given["deletes"] = "soft"
        if "concurrency" in entry:
            given["concurrency"] = 3
        if "type_widening" in entry:
            given["schema_policy"] = {"type_widening": "hold", "table_renames": "hold"}
        found[command] = build_flight.stub(command, "1.2.3", "1.2.3", **given)
    # The other CA form, exclusive with pg_ca: a file's PEM, baked with its sha256.
    found["preflight (pg_ca_file)"] = build_flight.stub(
        "preflight", "1.2.3", "1.2.3", pg_ca_file=ca.RDS_US_EAST_1_PEM
    )
    return found


def test_the_stub_template_is_contract_1():
    # The template every published release since 0.3.1 ships. A change is a new stub contract:
    # manifests name the contract, and an older release's Flights keep this one.
    digest = hashlib.sha1(build_flight.STUB.encode()).hexdigest()
    assert digest.startswith("8803b34976"), digest


def test_the_bake_lines_are_contract_1():
    assert contract_stubs() == json.loads(CONTRACT.read_text())


def test_this_version_has_a_full_manifest():
    # A release PR bumps pyproject's version and writes the manifest (DEVELOPING.md).
    assert "commands" in (manifest.load(VERSION) or {}), (
        f"run: .venv/bin/python scripts/release_manifest.py write {VERSION} (DEVELOPING.md)"
    )


def test_each_committed_manifest_is_frozen():
    found = {p.name: folder_digest(p) for p in manifest.MANIFESTS.iterdir() if p.is_dir()}
    assert found == FROZEN


def test_the_tier_table_matches_the_manifests():
    have = {p.name: manifest.load(p.name) for p in manifest.MANIFESTS.iterdir() if p.is_dir()}
    assert sorted(have) == sorted(support.TIERS)
    for release, tier in support.TIERS.items():
        body = have[release]
        assert body["version"] == release
        assert ("commands" in body) == (tier == support.DEPLOY), release
        assert set(body["levels"]) == set(body["log_readers"])
        if tier == support.DEPLOY:
            assert body["stub_contract"] == manifest.STUB_CONTRACT
            assert sorted(body["commands"]) == sorted(body["order"])
            for command in body["order"]:
                assert manifest.chart(release, command).strip()


def test_the_actions_are_the_contracts_names_and_inputs():
    actions = manifest.build(VERSION)["actions"]
    assert "cancel-rebuilds" in actions["flights"]["table-action"]
    # Inspecting a release before the queue: the name it doesn't have.
    assert "cancel-rebuilds" not in manifest.load("0.5.3")["actions"]["flights"]["table-action"]
    assert actions["flights"]["table-action"]["pause"]["required"] == [
        "CDC_TABLE",
        "CDC_EXPECTED_STATE",
    ]


def test_bake_settings_say_what_they_accept():
    bake = manifest.build(VERSION)["commands"]["preflight"]["bake"]
    assert bake["pg_ca"]["values"] == sorted(ca.CAS)
    assert bake["logs_days"]["range"] == [1, 30]


def test_tiers():
    assert support.tier("9.9.9", own="9.9.9") == support.DEPLOY
    assert support.tier("0.6.0", own="9.9.9") == support.DEPLOY
    assert support.tier("0.5.3", own="9.9.9") == support.RECOGNISED
    assert support.tier("0.5.2", own="9.9.9") == support.UNKNOWN


@pytest.mark.parametrize("recognised", [False, True])
def test_check_names_what_differs(tmp_path, recognised):
    expected = manifest.files("9.9.9", recognised=recognised)
    for name, text in expected.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    assert manifest.differences(tmp_path, expected) == []
    (tmp_path / "manifest.json").write_text("{}")
    (tmp_path / "extra").write_text("")
    assert manifest.differences(tmp_path, expected) == ["extra", "manifest.json"]


def test_the_script_writes_once_and_checks(tmp_path):
    def run(*args):
        script = ROOT / "scripts/release_manifest.py"
        return subprocess.run(
            [sys.executable, str(script), *args, "--out", str(tmp_path)],
            capture_output=True,
            text=True,
            env={"PYTHONPATH": str(ROOT / "src"), "PATH": "/usr/bin:/bin"},
        )

    missing = run("check", "9.9.9")
    assert missing.returncode == 1 and "release_manifest.py write 9.9.9" in missing.stdout
    assert run("write", "9.9.9").returncode == 0
    assert run("check", "9.9.9").returncode == 0
    again = run("write", "9.9.9")
    assert again.returncode == 1 and "written once" in again.stderr
    (tmp_path / "9.9.9/charts/apply.mmd").write_text("changed")
    failed = run("check", "9.9.9")
    assert failed.returncode == 1 and "charts/apply.mmd" in failed.stdout


def test_the_owners_table_names_the_releases_in_the_tiers():
    """docs/upgrading.md says what a deploy command does with each release: the same releases
    as support.TIERS, less the tool's own (its first row)."""
    text = (Path(__file__).parents[1] / "docs" / "upgrading.md").read_text()
    section = text.split("## What a deploy command can deploy")[1].split("\n## ")[0]
    rows = [line.split("|")[1] for line in section.splitlines() if re.match(r"\| `\d", line)]
    named = {tier: set() for tier in (support.DEPLOY, support.RECOGNISED)}
    for tier, cell in zip(named, rows):
        named[tier] = set(re.findall(r"\d+\.\d+\.\d+", cell))
    own = origin.version()
    for tier, releases in named.items():
        wanted = {r for r, found in support.TIERS.items() if found == tier}
        assert releases - {own} == wanted - {own}
