"""The plan names what an update changes inside a Flight (baked_changes): the settings baked into
its stub, its config keys and its Flights secrets. Notes stay outside the digest; turning a
Flight's run logs off (W1) or removing its SSH tunnel (W2) is a warning, in the digest.
Connection values never print. Owner-facing texts approved by the user on 2026-12-10."""

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402
from test_ssh_deploy import SECTION, ssh_source  # noqa: E402

from cdc_flight.deploy import baked_changes as bc  # noqa: E402
from cdc_flight.deploy import build_flight  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402

PKG = build_flight.PACKAGE


def stub(command="ingest", sha=t.SHA, version=t.VERSION, **kw):
    return build_flight.stub(command, sha, version, **kw)


def plan(md, path, capsys):
    code, out = t.run(md, path, capsys=capsys)
    return code, out, json.loads(out.splitlines()[-1])


def step(summary, command):
    return next(s for s in summary["plan"] if s["command"] == command)


def deployed(tmp_path, capsys, path=None):
    md = t.FakeMD(secrets=("cdc_pg", "cdc_flight_pkg", "cdc_ssh"))
    assert t.run(md, path or t.source_file(tmp_path), "--apply", capsys=capsys)[0] == 0
    return md


# --- the owner-facing texts ----------------------------------------------------------------


def test_the_owner_facing_texts():
    assert bc.PREFIX == "this --apply changes: "
    assert bc.LOGS_OFF == (
        "this --apply turns off this Flight's run logs: its runs stop writing log lines to the "
        "table cdc_ops.run_logs"
    )
    assert bc.SSH_OFF == (
        "this --apply removes this Flight's SSH tunnel: the Flight then connects to the source "
        "database directly"
    )
    assert bc.STUB_ONLY == "the Flight's stub code changed, but no setting did"


# --- reading a stub ------------------------------------------------------------------------


def test_baked_reads_literals_and_never_runs_code(tmp_path):
    values = bc.baked(stub(logs_days=7, pg_ca=t.CA))
    assert values["COMMAND"] == "ingest" and values["LOGS_DAYS"] == 7
    assert values["PG_CA"] == t.CA and values["EXPECTED_SHA"] == t.SHA
    marker = tmp_path / "ran"
    evil = f"{bc.STUB_MARK}\nX = __import__('pathlib').Path({str(marker)!r}).touch()\nY = 1\n"
    assert bc.baked(evil) == {"Y": 1} and not marker.exists()
    assert bc.baked("print('not a stub')\n") is None
    assert bc.baked(bc.STUB_MARK + "\nthis is ( not python\n") is None


@pytest.mark.parametrize(
    "old, new, items, warnings",
    [
        (dict(), dict(version="0.0.2"), [f"package {PKG} 0.0.1 -> 0.0.2"], []),
        (dict(sha="0.4.0", version="0.4.0"), dict(sha="0.4.1", version="0.4.1"),
         [f"package {PKG} 0.4.0 -> 0.4.1"], []),
        (dict(), dict(sha=t.OTHER_SHA), [f"package commit {t.SHA[:12]} -> {t.OTHER_SHA[:12]}"], []),
        (dict(sha="0.4.1", version="0.4.1"), dict(),
         [f"package {PKG} 0.4.1 -> commit {t.SHA[:12]}"], []),
        (dict(logs_days=7), dict(logs_days=14), ["run logs kept 7 -> 14 days"], []),
        (dict(), dict(logs_days=7), ["run logs off -> kept 7 days"], []),
        (dict(logs_days=7), dict(), [], [bc.LOGS_OFF]),
        (dict(pg_ca=t.CA), dict(), [f"built-in CA certificate {t.CA} -> CA certificate none"], []),
        (dict(command="apply"), dict(command="apply", dropped_columns="remove"),
         ["dropped-column mode retire -> remove"], []),
    ],
)  # fmt: skip
def test_each_baked_setting_is_named(old, new, items, warnings):
    assert bc.stub_changes(stub(**old), stub(**new)) == (items, warnings)


def test_a_ca_file_shows_its_pin_and_never_its_text():
    from test_pg_ca_file import cert, pem

    text = pem(cert("Baked Root")[0])
    items, _ = bc.stub_changes(stub(pg_ca=t.CA), stub(pg_ca_file=text))
    [item] = [i for i in items if "CA certificate" in i]
    pin = bc.baked(stub(pg_ca_file=text))["PG_CA_SHA256"]
    assert item == f"built-in CA certificate {t.CA} -> CA certificate file {pin[:8]}"
    assert "BEGIN" not in item


def test_ssh_changes_name_the_field_never_the_value():
    from test_ssh_deploy import SSH

    other = dict(SSH, host="other.example.com", user="someone")
    assert bc.stub_changes(stub(), stub(ssh=SSH)) == (["SSH tunnel off -> on"], [])
    assert bc.stub_changes(stub(ssh=SSH), stub()) == ([], [bc.SSH_OFF])
    items, warnings = bc.stub_changes(stub(ssh=SSH), stub(ssh=other))
    assert items == ["SSH tunnel's bastion host changed", "SSH tunnel's bastion user changed"]
    assert not warnings and not any("example.com" in i or "someone" in i for i in items)


def test_owner_settings_by_key_and_mysql_server_id():
    a = {"OWNER": json.dumps({"backfill_flight": "1", "source": "s"})}
    b = {"OWNER": json.dumps({"backfill_flight": "2", "source": "s", "notify_flight": "n"})}
    assert bc._owner(a, b) == "owner settings backfill_flight, notify_flight changed"
    old = bc.STUB_MARK + "\nEXPECTED_VERSION = '1'\nMYSQL_SERVER_ID = 4242\n"
    new = bc.STUB_MARK + "\nEXPECTED_VERSION = '1'\nMYSQL_SERVER_ID = 4243\n"
    assert bc.stub_changes(old, new) == (["MySQL server_id 4242 -> 4243"], [])


@pytest.mark.parametrize(
    "body",
    ["X = " + "-" * 200_000 + "1\n", "X = a" + ".b" * 200_000 + "\n"],
    ids=["unary-minus", "attribute-chain"],
)
def test_a_source_the_parser_cant_hold_falls_back(body):
    """Deep nesting raises MemoryError or RecursionError in ast.parse: it reads as no stub."""
    deep = bc.STUB_MARK + "\n" + body
    assert bc.baked(deep) is None
    assert bc.stub_changes(deep, stub()) == ([], [])


def test_an_unreadable_side_falls_back_to_the_plain_line():
    assert bc.stub_changes("print(1)\n", stub()) == ([], [])
    assert bc.stub_changes(stub(), "print(1)\n") == ([], [])


def test_config_and_secrets_by_name_only():
    assert bc.config_change({"A": "1", "B": "x"}, {"A": "2", "C": "y"}) == (
        "config keys A, B, C changed"
    )
    assert bc.secrets_changes(("cdc_pg", "cdc_flight_pkg"), ("cdc_pg", "cdc_ssh")) == [
        "Flights secret cdc_ssh attached",
        "Flights secret cdc_flight_pkg detached",
    ]


# --- in the plan ---------------------------------------------------------------------------


def test_logs_off_is_a_warning_in_the_digest(tmp_path, capsys):
    md = deployed(tmp_path, capsys)
    off = t.source_file(
        tmp_path, name="off.toml", **{"[logs]\nenabled = true": "[logs]\nenabled = false"}
    )
    _, out, s = plan(md, off, capsys)
    ingest = step(s, "ingest")
    assert ingest["warnings"] == [bc.LOGS_OFF] and ingest["changes"] == []
    assert f"update: source_code; {bc.LOGS_OFF}" in out
    # The warning is in the digest: the same Flights without it would hash differently.
    steps = df.plan(md, df.load_source(off), t.VERSION)
    bare = [df.dataclasses.replace(x, warning="") for x in steps]
    assert df.digest("my-org", steps) != df.digest("my-org", bare)


def test_a_new_commit_names_the_package_and_keeps_the_digest(tmp_path, capsys):
    md = deployed(tmp_path, capsys)
    newer = t.source_file(tmp_path, name="new.toml", **{t.SHA: t.OTHER_SHA})
    _, out, s = plan(md, newer, capsys)
    item = f"package commit {t.SHA[:12]} -> {t.OTHER_SHA[:12]}"
    assert step(s, "ingest")["changes"] == [item] and step(s, "ingest")["warnings"] == []
    assert f"({bc.PREFIX}{item})" in out
    # Notes stay out of the digest: the same steps without them hash the same.
    steps = df.plan(md, df.load_source(newer), t.VERSION)
    bare = [df.dataclasses.replace(x, note="", changes=()) for x in steps]
    assert df.digest("my-org", steps) == df.digest("my-org", bare)


def test_the_changes_come_before_a_schedule_note(tmp_path, capsys):
    enabled = {"enabled = false": "enabled = true"}
    md = deployed(tmp_path, capsys, t.source_file(tmp_path, **enabled))
    both = t.source_file(tmp_path, name="both.toml", **{
        "enabled = false": 'enabled = true\nschedule = "*/5 * * * *"',
        "days = 7 ": "days = 14 ",
    })  # fmt: skip
    _, out, _ = plan(md, both, capsys)
    assert f"({bc.PREFIX}run logs kept 7 -> 14 days; schedule */3 * * * * -> */5 * * * *)" in out


def test_a_schedule_alone_keeps_todays_line(tmp_path, capsys):
    enabled = {"enabled = false": "enabled = true"}
    md = deployed(tmp_path, capsys, t.source_file(tmp_path, **enabled))
    five = t.source_file(tmp_path, name="five.toml", **{
        "enabled = false": 'enabled = true\nschedule = "*/5 * * * *"'})  # fmt: skip
    _, out, _ = plan(md, five, capsys)
    assert "update: schedule (schedule */3 * * * * -> */5 * * * *)" in out


def test_ssh_removed_is_a_warning_and_the_secret_is_named(tmp_path, capsys):
    md = deployed(tmp_path, capsys, ssh_source(tmp_path, SECTION))
    _, out, s = plan(md, t.source_file(tmp_path, name="direct.toml"), capsys)
    ingest = step(s, "ingest")
    assert bc.SSH_OFF in ingest["warnings"]
    assert "Flights secret cdc_ssh detached" in ingest["changes"]
    assert "bastion.example.com" not in "\n".join(
        line for line in out.splitlines() if line.lstrip().startswith("ingest")
    )
