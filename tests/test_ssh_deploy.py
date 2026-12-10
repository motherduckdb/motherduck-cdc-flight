"""The SSH tunnel's build and deploy side: the stub's baked SSH literal, the `[ssh]` extra in
requirements and in pyproject, and the deploy file's [ssh] section (plan, secrets, digest)."""

import ast
import base64
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import paramiko
import pytest

from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
from cdc_flight.deploy import build_flight
from cdc_flight.sources.postgres import ssh_tunnel

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402

SHA = "0123456789abcdef0123456789abcdef01234567"
HOST_KEY = paramiko.RSAKey.generate(2048)
LINE = f"ssh-rsa {HOST_KEY.get_base64()}"
SSH = dict(host="bastion.example.com", port=22, user="cdc_tunnel", host_key=LINE, secret="cdc_ssh")


def baked_literal(source):
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "SSH":
            return ast.literal_eval(node.value)
    return None


@pytest.mark.parametrize("command", build_flight.PG_COMMANDS)
def test_a_postgres_stub_bakes_the_tunnel_before_the_ca(command):
    if command in build_flight.ACTION_COMMANDS:
        pytest.skip("action commands need owner settings; covered through deploy below")
    source = build_flight.stub(command, SHA, "0.0.1", pg_ca="rds-global", ssh=SSH)
    assert baked_literal(source) == SSH
    assert source.index("ssh_tunnel.bake(SSH)") < source.index("pg_ca.bake(PG_CA)")
    assert source.index("ssh_tunnel.bake(SSH)") < source.index("from cdc_flight.cli import main")


@pytest.mark.parametrize("command", build_flight.PG_COMMANDS)
def test_a_postgres_stub_bakes_the_tunnel_before_a_ca_file(command):
    """The same order with a CA file (--pg-ca-file) in place of a named CA."""
    from cdc_flight.sources.postgres import ca as pg_ca

    if command in build_flight.ACTION_COMMANDS:
        pytest.skip("action commands need owner settings; covered through deploy below")
    source = build_flight.stub(command, SHA, "0.0.1", pg_ca_file=pg_ca.RDS_US_EAST_1_PEM, ssh=SSH)
    assert source.index("ssh_tunnel.bake(SSH)") < source.index(
        "pg_ca.bake_pem(PG_CA_PEM, PG_CA_SHA256)"
    )
    assert source.index("pg_ca.bake_pem(") < source.index("from cdc_flight.cli import main")


def test_a_stub_without_a_tunnel_is_unchanged():
    assert build_flight.stub("ingest", SHA, "0.0.1") == build_flight.stub(
        "ingest", SHA, "0.0.1", ssh=None
    )
    assert "SSH" not in build_flight.stub("ingest", SHA, "0.0.1")


def test_only_postgres_commands_take_a_tunnel():
    with pytest.raises(ValueError, match="doesn't connect to PostgreSQL"):
        build_flight.stub("apply", SHA, "0.0.1", ssh=SSH)
    with pytest.raises(ValueError):
        build_flight.stub("ingest", SHA, "0.0.1", ssh=dict(SSH, port=0))


def test_the_key_variable_is_never_a_config_key():
    for command in build_flight.PG_COMMANDS:
        assert ssh_tunnel.key_variable("cdc_ssh") not in FLIGHT_CONFIG[command]
    assert not any(
        k.endswith(ssh_tunnel.KEY_SUFFIX) for keys in FLIGHT_CONFIG.values() for k in keys
    )
    with pytest.raises(ValueError, match="can't hold the SSH key"):
        build_flight.stub("ingest", SHA, "0.0.1", token="cdc_ssh", ssh=SSH)


def test_the_requirements_name_the_extra():
    assert build_flight.requirements("0.3.0", ssh=True) == "motherduck-cdc-flight[ssh]==0.3.0\n"
    assert build_flight.requirements(SHA, ssh=True).startswith(
        "motherduck-cdc-flight[ssh] @ git+https://github.com/"
    )
    assert build_flight.requirements("0.3.0") == "motherduck-cdc-flight==0.3.0\n"


def test_the_baked_stub_runs_the_tunnel_bake(tmp_path, monkeypatch):
    """Executing the stub's bake lines (its literals, not the install check) bakes exactly
    the settings: the stub is the only place they come from."""
    source = build_flight.stub("preflight", SHA, "0.0.1", ssh=SSH)
    lines = [line for line in source.splitlines() if line.startswith(("SSH = ", "ssh_tunnel."))]
    ssh_tunnel._reset()
    try:
        exec("\n".join(["from cdc_flight import ssh_tunnel", *lines]), {})
        assert ssh_tunnel.baked() == SSH
    finally:
        ssh_tunnel._reset()


# --- pyproject's extra -----------------------------------------------------------------


def extra():
    return tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["optional-dependencies"][
        "ssh"
    ]


def test_the_extra_is_pinned_exactly():
    assert extra() and all(re.fullmatch(r"[a-z0-9-]+==[0-9][0-9.]*", r) for r in extra())
    assert any(r.startswith("paramiko==") for r in extra())


@pytest.mark.parametrize("platform", ["x86_64-manylinux_2_28", "aarch64-manylinux_2_28"])
def test_the_extra_is_its_whole_closure(tmp_path, platform):
    """The SSH job resolves the extra's paramiko pin on both platforms."""
    if os.environ.get("CDC_REQUIRE_ONLINE") != "1":
        pytest.skip("online dependency closure requires CDC_REQUIRE_ONLINE=1 (SSH job)")
    assert shutil.which("uv"), "online dependency closure requires uv on PATH"
    (paramiko_pin,) = [r for r in extra() if r.startswith("paramiko==")]
    req = tmp_path / "req.in"
    req.write_text(paramiko_pin + "\n")
    run = subprocess.run(
        ["uv", "pip", "compile", "-q", "--python-version", "3.12", "--python-platform", platform,
         "--no-header", "--no-annotate", str(req)],
        capture_output=True, text=True, timeout=120,
    )  # fmt: skip
    assert run.returncode == 0, run.stderr
    assert sorted(run.stdout.split()) == sorted(extra())


# --- the deploy file's [ssh] --------------------------------------------------------------

SECTION = f"""
[ssh]
host = "bastion.example.com"
user = "cdc_tunnel"
host_key = "{LINE}"
secret = "cdc_ssh"
"""


def ssh_source(tmp_path, section=SECTION, name="ssh.toml"):
    return t.source_file(tmp_path, text=t.EXAMPLE.read_text() + section, name=name)


def test_the_section_loads_with_port_22_by_default(tmp_path):
    src = t.df.load_source(ssh_source(tmp_path))
    assert src.ssh == SSH
    assert t.df.load_source(t.source_file(tmp_path)).ssh is None


@pytest.mark.parametrize(
    "edit, message",
    [
        (('user = "cdc_tunnel"', 'user = "a b"'), "ssh user"),
        (('secret = "cdc_ssh"', 'secret = "cdc_pg"'), "its own Flights secret"),
        (('secret = "cdc_ssh"', ""), "ssh settings must be exactly|ssh secret"),
        ((LINE, LINE + " " + LINE), "one '<type> <base64>' line"),
        (('host = "bastion.example.com"', 'host = "bastion.example.com"\nport = 0'), "ssh port"),
        (
            ('host = "bastion.example.com"', 'host = "bastion.example.com"\nbogus = 1'),
            "unknown key",
        ),
        ((LINE, "-----BEGIN OPENSSH PRIVATE KEY-----"), "looks like a private key"),
        # The secret's own form: the base64 of the key file, pasted into the deploy file.
        (
            (LINE, base64.b64encode(b"-----BEGIN OPENSSH PRIVATE KEY-----\nb3Bl").decode()),
            "looks like a private key",
        ),
        ((LINE, "b3BlbnNzaC1rZXktdjEAAAAABG5vbmU"), "looks like a private key"),
    ],
)
def test_a_bad_section_is_refused_before_any_network_call(tmp_path, edit, message):
    path = ssh_source(tmp_path, SECTION.replace(*edit))
    with pytest.raises(t.df.SourceError, match=message):
        t.df.load_source(path)


def test_the_tunnel_goes_into_the_postgres_flights_only(tmp_path, capsys):
    md = t.FakeMD(secrets=("cdc_pg", "cdc_ssh"))
    code, out = t.run(md, ssh_source(tmp_path), "--apply", capsys=capsys)
    assert code == 0, out
    fingerprint = ssh_tunnel.fingerprint(HOST_KEY.asbytes())
    assert f"  ssh: through a bastion host, host key {fingerprint}" in out
    assert "bastion.example.com" not in out and "cdc_tunnel@" not in out
    for command in t.ALL:
        version = md.current(f"cdc-shop-{command}")
        pg = command in build_flight.PG_COMMANDS
        assert (baked_literal(version["source_code"]) == SSH) is pg, command
        assert ("cdc_ssh" in version["flight_secret_names"]) is pg, command
        assert ("[ssh]" in version["requirements_txt"]) is pg, command
        assert ssh_tunnel.key_variable("cdc_ssh") not in version["config"], command


def test_adding_a_tunnel_changes_the_plan_digest(tmp_path, capsys):
    digest = re.compile(r"^plan digest: (\w+)$", re.M)
    md = t.FakeMD(secrets=("cdc_pg", "cdc_ssh"))
    t.df.main([str(t.source_file(tmp_path))], md=md, version=t.VERSION)
    plain = digest.search(capsys.readouterr().out).group(1)
    t.df.main([str(ssh_source(tmp_path))], md=md, version=t.VERSION)
    tunneled = digest.search(capsys.readouterr().out).group(1)
    assert plain != tunneled


def test_a_missing_ssh_secret_is_refused_by_name(tmp_path):
    md = t.FakeMD(secrets=("cdc_pg",))
    with pytest.raises(SystemExit, match="cdc_ssh"):
        t.df.main([str(ssh_source(tmp_path))], md=md, version=t.VERSION)
