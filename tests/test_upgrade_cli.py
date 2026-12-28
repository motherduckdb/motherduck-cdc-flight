"""`cdc-flight-deploy upgrade` end to end (deploy/upgrade_cli.py): the command over the real
planner, source adapter, executor and journal, on the source fixture's fake MotherDuck. Apply,
a process lost part way and resumed from another directory, abandon, and refusals that write
nothing. The executor's and the adapters' own rules are in their tests."""

import functools
import json
import re
from types import SimpleNamespace

import pytest

pytest.importorskip("psycopg")

import test_source_inventory as ts  # noqa: E402
from test_journal import Clock  # noqa: E402
from test_source_adapter import Live, deployed  # noqa: E402

from cdc_flight.core.ops import doctor_cli  # noqa: E402
from cdc_flight.deploy import (  # noqa: E402
    deploy_flights,
    installation_doctor,
    installation_identity,
    transitions,
    upgrade_cli,
)
from cdc_flight.deploy import journal as jn  # noqa: E402

world = ts.world
deployable = ts.deployable

IDENTITY = installation_identity.Identity("owner", ts.ORG, ts.ORG, "r1")
FILE = f"""
[installation]
org = "{ts.ORG}"
owner = "owner"
sources = ["shop"]
"""


class Died(BaseException):
    """The process is gone: nothing more is written, not even to the journal."""


class Con:
    """The command's connection: reads as the fixture allows them, the journal on a cursor."""

    def __init__(self, live, real):
        self.execute, self.cursor, self.close = live.con.execute, real.cursor, lambda: None


class Command:
    def __init__(self, world, tmp_path, monkeypatch, capsys):
        self.world, self.monkeypatch, self.capsys = world, monkeypatch, capsys
        self.live = Live(world)
        self.live.runs = lambda flight_id: []
        self.path = tmp_path / "installation.toml"
        self.path.write_text(FILE)
        clock = Clock()
        monkeypatch.setattr(
            jn, "Journal", functools.partial(jn.Journal, clock=clock, sleep=clock.sleep)
        )
        monkeypatch.setattr(doctor_cli, "require_token", lambda: None)
        monkeypatch.setattr(doctor_cli, "connect", lambda *args: Con(self.live, world.con))
        monkeypatch.setattr(deploy_flights, "MD", lambda con: self.live)
        monkeypatch.setattr(installation_identity, "check", lambda con, described: IDENTITY)
        # The command's own reference: elsewhere this stays a checkout, which describes the
        # fixtures' releases by the running code.
        installed = SimpleNamespace(checkout_root=lambda: None, version=lambda: ts.TARGET)
        monkeypatch.setattr(upgrade_cli, "origin", installed)
        monkeypatch.setattr(transitions, "ORIGINS", (ts.PIN,))

    def __call__(self, *args, path=None):
        """(exit code, what it printed)."""
        code = upgrade_cli.main([str(path or self.path), *args])
        return code, self.capsys.readouterr().out

    def digest(self):
        code, out = self("--json")
        assert code == 0, out
        return json.loads(out)["digest"]

    def journal_tables(self):
        return self.world.con.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE table_name IN "
            "('upgrades', 'upgrade_events', 'upgrade_claims')"
        ).fetchone()[0]

    def dies_at(self, write):
        """Lose the process just after the first `write` has landed."""
        real = self.live._effect
        gone = []

        def effect(name, call):
            out = real(name, call)
            if name == write and not gone:
                gone.append(True)
                for method in ("record", "release"):
                    self.monkeypatch.setattr(jn.Claim, method, lambda claim, *a, **k: claim.stop())
                raise Died
            return out

        self.live._effect = effect


@pytest.fixture
def command(deployable, world, tmp_path, monkeypatch, capsys):
    deployed(world)
    return Command(world, tmp_path, monkeypatch, capsys)


def upgrade_id(out):
    return re.search(r"--abandon (\w+)", out)[1]


def test_apply_carries_out_the_previewed_plan(command):
    digest = command.digest()
    assert command.live.writes == [] and command.journal_tables() == 0  # a preview only reads
    code, out = command("--apply", "--expect", digest)
    assert code == 0 and re.search(r"upgrade \w+: finished", out), out
    assert "source shop: done" in out
    writes = list(command.live.writes)
    assert {"update", "file", "registry", "releases"} <= set(writes)

    code, out = command()
    assert code == 0 and "Unfinished upgrade" not in out, out
    code, out = command("--apply", "--expect", command.digest())
    assert code == 0 and "Nothing to upgrade. Nothing was written." in out
    assert command.live.writes == writes


def test_an_override_source_is_told_to_drop_its_entry(command):
    saved = command.world.path("shop")
    command.world.con.execute("DELETE FROM cdc_deploy.main.deploy_files")
    command.path.write_text(f'{FILE}[source.shop]\nfile = "{saved}"\n')
    code, out = command("--apply", "--expect", command.digest())
    assert code == 0 and "remove its [source.shop] entry" in out, out
    assert str(saved) not in out
    command.path.write_text(FILE)
    code, out = command("--apply", "--expect", command.digest())
    assert code == 0 and "Nothing to upgrade" in out, out


def test_a_lost_upgrade_is_listed_and_resumed_from_another_directory(
    command, tmp_path, monkeypatch
):
    digest = command.digest()
    release, record = jn.Claim.release, jn.Claim.record
    command.dies_at("file")
    with pytest.raises(Died):
        command("--apply", "--expect", digest)
    command.capsys.readouterr()
    monkeypatch.setattr(jn.Claim, "release", release)
    monkeypatch.setattr(jn.Claim, "record", record)

    code, out = command()
    assert "Unfinished upgrade" in out and "a process may be working on it" in out, out
    assert re.search(r"done so far: source shop \(Flights preflight, [^)]*apply", out), out
    assert f"--expect {digest}" in out
    found = upgrade_id(out)

    other = tmp_path / "elsewhere"
    other.mkdir()
    monkeypatch.chdir(other)
    (other / "installation.toml").write_text(FILE)
    code, out = command("--resume", found, "--expect", digest, path="installation.toml")
    assert code == 0 and f"upgrade {found}: finished" in out, out
    assert "didn't say it had ended" in out and "waiting: an earlier attempt's write" in out
    assert command.live.writes.count("file") == 1
    assert "Unfinished upgrade" not in command()[1]


def test_a_stopped_upgrade_says_how_to_go_on_and_can_be_abandoned(command):
    digest = command.digest()
    command.live.fail = ("registry", 1, "before")
    code, out = command("--apply", "--expect", digest)
    assert code == 3 and "Nothing more will be written. Resume to check again." in out, out
    found = upgrade_id(out)
    assert f"--resume {found} --expect {digest}" in out
    assert "pw@host" not in out

    # The part-done source previews as blocked, so applying again is refused: only resume.
    command.live.fail = None
    code, out = command()
    assert code == 2 and "resume, don't deploy it by hand" in out, out
    code, out = command("--apply", "--expect", digest)
    assert code == 2 and "the plan has blocked components" in out, out

    writes = list(command.live.writes)
    code, out = command("--abandon", found)
    assert code == 0 and f"upgrade {found}: abandoned." in out, out
    assert "Nothing was undone, so the installation may be partly upgraded." in out
    assert "Confirmed done before it was abandoned: source shop (Flights " in out
    assert "A write that was under way may also have arrived." in out
    assert command.live.writes == writes
    # Lost among the Flights or the registry: the source is left blocked, and listed no more.
    code, out = command()
    assert code == 2 and "Unfinished upgrade" not in out, out
    assert "changed since the last recorded deploy" in out


@pytest.mark.parametrize(
    "args, said",
    [
        (("--apply", "--expect", "u2:other"), "differs from the approved digest"),
        (("--apply", "--expect", "u1:older"), "another release's preview"),
        (("--resume", "nothing", "--expect", "u2:other"), "there is no such upgrade"),
        (("--abandon", "nothing"), "there is no such upgrade"),
    ],
)
def test_a_refusal_writes_nothing(command, args, said):
    code, out = command(*args)
    assert code == 2 and said in out, out
    assert command.live.writes == [] and command.journal_tables() == 0
    assert "--resume" not in out


def test_a_blocked_plan_is_refused(command, monkeypatch):
    digest = command.digest()
    monkeypatch.setattr(transitions, "ORIGINS", ())
    code, out = command("--apply", "--expect", digest)
    assert code == 2 and "the plan has blocked components" in out, out
    assert command.live.writes == [] and command.journal_tables() == 0


@pytest.mark.parametrize(
    "args",
    [
        ("--apply",),
        ("--resume", "x"),
        ("--expect", "u2:x"),
        ("--apply", "--json", "--expect", "u2:x"),
    ],
)
def test_a_usage_error_opens_nothing(command, args, monkeypatch):
    monkeypatch.setattr(doctor_cli, "connect", lambda *a: pytest.fail("connected"))
    with pytest.raises(SystemExit) as stopped:
        command(*args)
    assert isinstance(stopped.value.code, str)  # exit 1: 2 means blocked


def test_the_doctor_lists_an_unfinished_upgrade(command):
    digest = command.digest()

    def reading():
        return installation_doctor._upgrades(Con(command.live, command.world.con))

    assert reading() == ([], [])  # no journal: none
    command.live.fail = ("registry", 1, "before")
    found = upgrade_id(command("--apply", "--expect", digest)[1])
    listed, lines = reading()
    assert [(one["id"], one["released"]) for one in listed] == [(found, True)]
    assert [(line["state"], line["kind"]) for line in lines] == [("problem", "decision")]
    assert f"upgrade {found} to {ts.TARGET} is unfinished: source shop" in lines[0]["summary"]
    command.world.con.execute("UPDATE cdc_deploy.main.upgrades SET schema_version = 99")
    listed, lines = reading()
    assert listed is None and lines[0]["state"] == "unchecked", lines
    assert "another release wrote the upgrade journal" in lines[0]["summary"]
    code, out = command()
    assert "Unfinished upgrades: unknown: another release wrote" in out, out


def stopped_before_any_write(command):
    """An upgrade approved and left open with nothing changed; returns (digest, id)."""
    digest = command.digest()
    command.live.fail = ("update", 1, "before")
    found = upgrade_id(command("--apply", "--expect", digest)[1])
    command.live.fail = None
    return digest, found


def state_of(command, found):
    return command.world.con.execute(
        "SELECT state FROM cdc_deploy.main.upgrades WHERE id = ?", [found]
    ).fetchone()[0]


def test_abandon_checks_who_is_asking(command, monkeypatch):
    _, found = stopped_before_any_write(command)

    def refuse(con, described):
        raise installation_identity.IdentityError("connected as another user")

    monkeypatch.setattr(installation_identity, "check", refuse)
    with pytest.raises(SystemExit, match="another user"):
        command("--abandon", found)
    assert state_of(command, found) == "open"


def test_an_unreadable_journal_is_unknown_and_named(command):
    digest, found = stopped_before_any_write(command)
    assert command()[0] == 0  # the plan itself is complete
    command.world.con.execute("UPDATE cdc_deploy.main.upgrades SET schema_version = 99")
    code, out = command()
    assert code == 3 and "Unfinished upgrades: unknown: another release wrote" in out, out
    for args in (("--resume", found, "--expect", digest), ("--abandon", found)):
        code, out = command(*args)
        assert code == 2 and "another release wrote the upgrade journal" in out, out


def test_a_closed_upgrade_gets_no_commands(command):
    digest, found = stopped_before_any_write(command)
    assert command("--abandon", found)[0] == 0
    code, out = command("--resume", found, "--expect", digest)
    assert code == 2 and "--resume" not in out and "--abandon" not in out, out


def test_a_source_left_before_its_release_records_is_finished_by_a_new_apply(command):
    """The other half of what abandon says: not every part-done source is blocked."""
    digest = command.digest()
    command.live.fail = ("releases", 1, "before")
    found = upgrade_id(command("--apply", "--expect", digest)[1])
    command.live.fail = None
    code, out = command("--abandon", found)
    assert code == 0 and "finished by a new --apply" in out, out
    code, out = command("--apply", "--expect", command.digest())
    assert code == 0 and "finished" in out, out
    assert "releases" in command.live.writes
