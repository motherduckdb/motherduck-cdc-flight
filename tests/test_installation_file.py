"""The installation descriptor and the identity check (dev-docs/installation.md): parsing on
text, identity on a local DuckDB with stand-ins for MotherDuck's two functions."""

from pathlib import Path

import duckdb
import pytest
from readonly_connection import ReadOnlyConnection

from cdc_flight.deploy import deploy_dive
from cdc_flight.deploy import installation_file as file
from cdc_flight.deploy import installation_identity as identity

PRIVATE = ("secret-share-ref", "private-title", "private-dir", "Acme Org", "person@example.com")

FULL = """
[installation]
org = "Acme Org"
region = "us-east-1"
owner = "person@example.com"
sources = ["orders", "billing"]

[source.billing]
file = "private-dir/billing.toml"

[setup]
mode = "inspect-only"
visibility = "owner"

[notifier]
mode = "managed"
file = "private-dir/notifier.toml"

[dive]
mode = "managed"
title = "private-title"
share = "secret-share-ref"
"""

MINIMAL = '[installation]\norg = "o"\nowner = "u"\nsources = ["orders"]\n'


def load(text, base="/base"):
    return file.load_text(text, base)


def test_a_full_descriptor():
    got = load(FULL)
    assert got.sources == ("orders", "billing")
    assert (got.database, got.ops_database) == ("cdc_internal", "cdc_ops")
    assert got.overrides == {"billing": Path("/base/private-dir/billing.toml")}
    assert got.setup == file.Component(file.INSPECT_ONLY, visibility="owner")
    assert got.notifier.file == Path("/base/private-dir/notifier.toml")
    assert got.dive.share == "secret-share-ref"
    shown = repr(got)
    assert not [value for value in PRIVATE[:3] if value in shown]


def test_omission_says_nothing_and_absent_is_said():
    got = load(MINIMAL)
    assert {got.setup.mode, got.notifier.mode, got.dive.mode} == {file.UNSPECIFIED}
    assert load(MINIMAL + '[dive]\nmode = "absent"\n').dive == file.Component(file.ABSENT)


def test_paths_are_relative_to_the_descriptor(tmp_path, monkeypatch):
    (tmp_path / "conf").mkdir()
    path = tmp_path / "conf" / "production.toml"
    path.write_text(MINIMAL + '[source.orders]\nfile = "../orders.toml"\n')
    monkeypatch.chdir("/")
    assert file.load(path).overrides == {"orders": tmp_path / "orders.toml"}


@pytest.mark.parametrize(
    "change, message",
    [
        (("org = \"o\"\n", ""), "org must be"),
        (('owner = "u"', 'owner = ""'), "owner must be"),
        (('sources = ["orders"]', "sources = []"), "at least one source"),
        (('sources = ["orders"]', 'sources = ["orders", "orders"]'), "twice"),
        (('sources = ["orders"]', 'sources = ["Or-ders"]'), "lowercase"),
        (('sources = ["orders"]', 'sources = [1]'), "lowercase"),
        (('owner = "u"', 'owner = "u"\nregion = "nowhere"'), "region"),
        (('owner = "u"', 'owner = "u"\nops_database = "cdc_internal"'), "must differ"),
        (('owner = "u"', 'owner = "u"\nsecret-share-ref = 1'), "unknown key"),
    ],
)  # fmt: skip
def test_installation_refusals(change, message):
    assert change[0] in MINIMAL
    with pytest.raises(file.DescriptorError, match=message) as refused:
        load(MINIMAL.replace(*change))
    assert "secret-share-ref" not in str(refused.value)


@pytest.mark.parametrize(
    "extra, message",
    [
        ("[dive]\n", "mode must be"),
        ('[dive]\nmode = "delete"\n', "mode must be"),
        ('[dive]\nmode = "absent"\ntitle = "private-title"\n', "takes no other key"),
        ('[dive]\nmode = "managed"\ntitle = "private-title"\n', "share is required"),
        ('[notifier]\nmode = "managed"\n', "file is required"),
        ('[setup]\nmode = "managed"\nvisibility = "private-title"\n', "visibility must be"),
        ('[source.billing]\nfile = "private-dir/x"\n', "doesn't list"),
        ("[private-title]\n", "unknown key"),
        ('[dive]\nmode = "managed\n', "not valid TOML"),
    ],
)
def test_component_refusals(extra, message):
    with pytest.raises(file.DescriptorError, match=message) as refused:
        load(MINIMAL + extra)
    assert not [value for value in PRIVATE if value in str(refused.value)]


@pytest.mark.parametrize(
    "line",
    [
        "# password=hunter2",
        'x = "postgresql://someone:pw@host/db"',
        "# " + "a1" * 40,
    ],
)
def test_a_credential_anywhere_is_refused_and_not_repeated(line):
    with pytest.raises(file.DescriptorError, match="line 5 looks like a credential") as refused:
        load(MINIMAL + line + "\n")
    assert "hunter2" not in str(refused.value) and "a1a1" not in str(refused.value)


def test_an_unreadable_descriptor(tmp_path):
    with pytest.raises(file.DescriptorError, match="FileNotFoundError") as refused:
        file.load(tmp_path / "private-dir.toml")
    assert "private-dir" not in str(refused.value)


# Written out, not imported: a changed or added statement fails here first.
READS = (
    "SELECT * FROM md_user_info()",
    "SELECT type FROM MD_ALL_DATABASES() WHERE lower(alias) = ?",
)
WHO = (
    '[installation]\norg = "private-org-name"\nowner = "private-owner-name"\nsources = ["orders"]\n'
)
PRIVATE_IDENTITY = ("private-org-name", "private-owner-name", "private-other", "eu-central-1")


@pytest.fixture
def connection():
    """MotherDuck's md_user_info() and MD_ALL_DATABASES() as local tables, on a connection
    that runs only the check's two reads; `.con` is the unguarded one, to set a case up."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE who (username VARCHAR, org_id UUID, org_name VARCHAR, region VARCHAR)"
    )
    con.execute(
        "INSERT INTO who VALUES ('private-owner-name', uuid(), 'private-org-name', 'us-east-1')"
    )
    con.execute("CREATE TABLE databases (alias VARCHAR, type VARCHAR)")
    con.execute(
        "INSERT INTO databases VALUES ('cdc_internal', 'motherduck'), ('cdc_ops', 'motherduck')"
    )
    con.execute("CREATE MACRO md_user_info() AS TABLE SELECT * FROM who")
    con.execute("CREATE MACRO MD_ALL_DATABASES() AS TABLE SELECT * FROM databases")
    guarded = ReadOnlyConnection(con, READS)
    yield guarded
    assert guarded.refused == []
    con.close()


def test_the_identity(connection):
    got = identity.check(connection, load(WHO))
    assert (got.username, got.org_name) == ("private-owner-name", "private-org-name")
    assert got.region == "us-east-1" and isinstance(got.org_id, str)
    assert set(connection.ran) == set(READS)


def refused(connection, installation, message):
    with pytest.raises(identity.IdentityError, match=message) as error:
        identity.check(connection, installation)
    assert not [value for value in PRIVATE_IDENTITY if value in str(error.value)]


@pytest.mark.parametrize(
    "change, message",
    [
        ("UPDATE who SET username = 'private-other'", "owner"),
        ("UPDATE who SET org_name = 'private-other'", "org"),
        ("UPDATE who SET org_name = NULL", "didn't report"),
        ("INSERT INTO who SELECT * FROM who", "exactly one"),
        ("DELETE FROM who", "exactly one"),
        ("DELETE FROM databases WHERE alias = 'cdc_ops'", "ops_database isn't"),
        ("INSERT INTO databases VALUES ('CDC_OPS', 'motherduck share')", "more than one"),
        ("UPDATE databases SET type = 'motherduck share' WHERE alias = 'cdc_ops'", "share"),
        ("DELETE FROM databases WHERE alias = 'cdc_internal'", "database isn't"),
    ],
)
def test_identity_refusals(connection, change, message):
    connection.con.execute(change)
    refused(connection, load(WHO), message)


@pytest.mark.parametrize(
    "value, message", [("'eu-central-1'", "region isn't"), ("NULL", "can't be read")]
)
def test_a_declared_region_must_be_the_connected_one(connection, value, message):
    connection.con.execute(f"UPDATE who SET region = {value}")
    declared = WHO.replace("sources", 'region = "us-east-1"\nsources')
    refused(connection, load(declared), message)


def test_the_guard_refuses_before_executing(connection):
    with pytest.raises(AssertionError):
        connection.execute("DELETE FROM who")
    assert connection.con.execute("SELECT count(*) FROM who").fetchone() == (1,)
    assert connection.refused.pop() == "DELETE FROM who"


def test_dive_remove_buttons_names_actions_of_sources():
    dive = '[dive]\nmode = "managed"\ntitle = "t"\nshare = "s"\nremove_buttons = '
    assert load(MINIMAL + dive + '["shop:delete-source"]\n').dive.remove_buttons == (
        "shop:delete-source",
    )
    for bad in ('"shop:epoch"', '["shop"]', '["shop:drop"]', '["Shop!:epoch"]', "[1]"):
        with pytest.raises(file.DescriptorError, match="remove_buttons"):
            load(MINIMAL + dive + bad + "\n")
    assert set(file.ACTIONS) == set(deploy_dive.FLIGHT_KINDS.values())
