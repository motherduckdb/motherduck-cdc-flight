"""The connection's two forms: a whole DSN in the Flights secret (today's), or the split form,
where the deploy file holds host, port, database and user, the stub bakes them (SOURCE_CONNECT,
core.runtime.source_connect), and the Flights secret holds only the password. Owner-facing texts
approved by the user on 2026-12-10."""

import json
import sys
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
import test_deploy_flights as t  # noqa: E402

from cdc_flight.core.runtime import logredact, source_connect  # noqa: E402
from cdc_flight.deploy import baked_changes as bc  # noqa: E402
from cdc_flight.deploy import deploy_flights as df  # noqa: E402
from cdc_flight.sources.mysql import deploy_spec as my  # noqa: E402
from cdc_flight.sources.postgres import deploy_spec as pg  # noqa: E402

DSN_KEY = 'key = "DSN"                    # its key: Flights read the variable cdc_pg_DSN\n'
SPLIT = 'host = "db.example.com"\ndatabase = "shop"\nuser = "cdc_shop"\n'
PASSWORD = "s3cret-Pa55'word"  # a quote and a backslash-free value: libpq quoting is tested below


@pytest.fixture(autouse=True)
def fresh():
    source_connect._reset()
    yield
    source_connect._reset()


def split_file(tmp_path, extra="", name="split.toml"):
    return t.source_file(tmp_path, name=name, **{DSN_KEY: SPLIT + extra})


def plan(md, path, capsys):
    code, out = t.run(md, path, capsys=capsys)
    return code, out, json.loads(out.splitlines()[-1])


# --- the texts ---------------------------------------------------------------------------------


def test_the_owner_facing_texts():
    assert pg.SPLIT_TOGETHER == (
        "In the deploy file, postgres.host, postgres.database and postgres.user go together: set "
        "all three (the Flights secret then holds only the password), or none (the Flights secret "
        "holds the whole DSN)"
    )
    assert pg.SPLIT_KEY.startswith('In the deploy file, postgres.key = "DSN" means')
    assert pg.HOST_RULE == (
        "In the deploy file, postgres.host must be a host name or an IP address, never a URL or "
        "user@host"
    )
    assert pg.SSLMODE_RULE.endswith(
        "with a CA certificate (pg_ca or pg_ca_file) it must be verify-full"
    )
    assert (
        "the read-only database role's Flights secret, holding its password" in pg.MEMBERSHIP_USER
    )
    assert source_connect.DSN_ENV_SET.format(secret="cdc_pg") == (
        "CDC_DSN_ENV can't be set on this Flight: its connection (host, port, database, user) is "
        "baked into its source code, and only the password comes from the Flights secret cdc_pg"
    )
    assert bc.SPLIT_WARNING.format(name="cdc_pg", key="PASSWORD") == (
        "this --apply makes this Flight read only a password from the Flights secret cdc_pg (key "
        "PASSWORD): set that secret's PASSWORD first, or the Flight can't connect"
    )
    assert bc.CREATE_SPLIT_WARNING.format(name="cdc_pg", key="PASSWORD") == (
        "these Flights read only a password from the Flights secret cdc_pg (key PASSWORD): set it "
        "before the first run."
    )


# --- the deploy file ---------------------------------------------------------------------------


def test_the_split_form_loads_and_bakes_only_the_password_variable(tmp_path):
    src = df.load_source(split_file(tmp_path))
    assert src.settings["connect"] == dict(
        host="db.example.com", port=5432, dbname="shop", user="cdc_shop", sslmode="verify-full"
    )  # the example names a CA: verify-full
    assert src.dsn_env == "cdc_pg_PASSWORD"
    d = df.desired(src, "ingest", {"apply": "a"}, t.VERSION)
    [line] = [x for x in d.source_code.splitlines() if x.startswith("SOURCE_CONNECT = ")]
    baked = json.loads(line.split(" = ", 1)[1])
    assert baked == dict(src.settings["connect"], form="libpq", password_env="cdc_pg_PASSWORD")
    assert not d.config.get("CDC_DSN_ENV") and d.secrets == ("cdc_pg",)
    # A command that doesn't connect bakes nothing; an action Flight's OWNER keeps its default.
    assert "SOURCE_CONNECT" not in df.desired(src, "apply", {}, t.VERSION).source_code
    epoch = df.desired(src, "epoch", {"backfill": "b", "compact": "c"}, t.VERSION).source_code
    assert "SOURCE_CONNECT = " in epoch and '"dsn_env": "CDC_PG_DSN"' in epoch


def test_a_whole_dsn_file_is_unchanged(tmp_path):
    """No SOURCE_CONNECT: the stub, config and digest are today's (the deploy golden holds it)."""
    src = df.load_source(t.source_file(tmp_path))
    assert src.settings["connect"] is None
    d = df.desired(src, "ingest", {"apply": "a"}, t.VERSION)
    assert "SOURCE_CONNECT" not in d.source_code and d.config["CDC_DSN_ENV"] == "cdc_pg_DSN"


@pytest.mark.parametrize(
    "replace, message",
    [
        ({DSN_KEY: 'host = "db.example.com"\nuser = "u"\n'}, pg.SPLIT_TOGETHER),
        ({DSN_KEY: "port = 5433\n"}, pg.SPLIT_TOGETHER),
        ({DSN_KEY: SPLIT + 'key = "DSN"\n'}, pg.SPLIT_KEY),
        ({DSN_KEY: SPLIT.replace("db.example.com", "u:pw@db.example.com")}, pg.HOST_RULE),
        ({DSN_KEY: SPLIT.replace("db.example.com", "db example")}, pg.HOST_RULE),
        ({DSN_KEY: SPLIT + 'sslmode = "require"\n'}, pg.SSLMODE_RULE),  # with the example's CA
        ({DSN_KEY: SPLIT + 'sslmode = "disable"\n'}, pg.SSLMODE_RULE),
        ({DSN_KEY: SPLIT + 'membership_user = "ro"\n'}, pg.MEMBERSHIP_USER),
        ({DSN_KEY: SPLIT + 'membership_secret = "cdc_ro"\n'}, pg.MEMBERSHIP_USER),
        (
            {
                DSN_KEY: SPLIT + 'membership_secret = "cdc_ro"\nmembership_user = "ro"\n'
                'membership_key = "PASS-WORD"\n'
            },
            pg.KEY_CHARACTERS.format(
                key="postgres.membership_key", variable="<membership_secret>_<membership_key>"
            ),
        ),
        ({DSN_KEY: SPLIT.replace("db.example.com", "[::1")}, pg.HOST_RULE),
    ],
)
def test_split_form_refusals(tmp_path, replace, message):
    with pytest.raises(df.SourceError) as exc:
        df.load_source(t.source_file(tmp_path, **replace))
    assert str(exc.value) == message


def test_sslmode_without_a_ca_defaults_to_require(tmp_path):
    path = split_file(tmp_path)
    path.write_text(path.read_text().replace(f'pg_ca = "{t.CA}"', ""))
    assert df.load_source(path).settings["connect"]["sslmode"] == "require"


def test_the_read_only_role_has_its_own_user_and_password(tmp_path):
    src = df.load_source(
        split_file(tmp_path, 'membership_secret = "cdc_ro"\nmembership_user = "cdc_ro_user"\n')
    )
    d = df.desired(src, "table-membership", {"backfill": str(uuid.uuid4())}, t.VERSION)
    [line] = [x for x in d.source_code.splitlines() if x.startswith("SOURCE_CONNECT = ")]
    baked = json.loads(line.split(" = ", 1)[1])
    assert (baked["user"], baked["password_env"]) == ("cdc_ro_user", "cdc_ro_PASSWORD")
    assert d.secrets == ("cdc_ro",)


def test_mysql_gets_the_same_shape():
    fields = my.validate(dict(secret="cdc_my", host="db.example.com", user="cdc", server_id=7))
    assert fields["connect"] == dict(host="db.example.com", port=3306, user="cdc")
    assert fields["key"] == "PASSWORD"
    for table, message in (
        (dict(secret="s", host="h", server_id=7), my.SPLIT_TOGETHER),
        (dict(secret="s", host="h", user="u", key="DSN", server_id=7), my.SPLIT_KEY),
        (dict(secret="s", host="u@h", user="u", server_id=7), my.HOST_RULE),
    ):
        with pytest.raises(ValueError) as exc:
            my.validate(table)
        assert str(exc.value) == message
    assert my.validate(dict(secret="s", server_id=7))["connect"] is None  # today's form


# --- the runtime -------------------------------------------------------------------------------

LIBPQ = dict(form="libpq", host="db.example.com", port=5432, dbname="shop", user="cdc_shop",
             sslmode="require", password_env="cdc_pg_PASSWORD")  # fmt: skip


def test_the_dsn_comes_from_the_bake_and_the_password_variable():
    from psycopg2.extensions import parse_dsn

    assert source_connect.dsn({"CDC_PG_DSN": "whole"}, "CDC_PG_DSN") == "whole"  # no bake
    source_connect.bake(LIBPQ)
    tricky = "pa'ss\\word x"
    text = source_connect.dsn({"cdc_pg_PASSWORD": tricky}, "CDC_PG_DSN")
    assert parse_dsn(text) == dict(host="db.example.com", port="5432", dbname="shop",
                                   user="cdc_shop", password=tricky, sslmode="require")  # fmt: skip
    assert source_connect.dsn({}, "CDC_PG_DSN") == ""  # the caller reports the missing secret
    assert source_connect.describe() == "cdc_pg_PASSWORD"


def test_a_set_cdc_dsn_env_is_refused_with_a_bake():
    source_connect.bake(LIBPQ)
    with pytest.raises(source_connect.ConnectError) as exc:
        source_connect.dsn({"cdc_pg_PASSWORD": "x", "CDC_DSN_ENV": "OTHER_DSN"}, "OTHER_DSN")
    assert str(exc.value) == source_connect.DSN_ENV_SET.format(secret="cdc_pg")
    assert source_connect.dsn({"cdc_pg_PASSWORD": "x", "CDC_DSN_ENV": " "}, "x")  # blank: fine


def test_a_mysql_bake_assembles_what_the_acceptance_gate_accepts():
    from cdc_flight.sources.mysql import credentials

    source_connect.bake(dict(form="mysql", host="db.example.com", port=3306, user="cdc",
                             password_env="cdc_my_PASSWORD"))  # fmt: skip
    text = source_connect.dsn({"cdc_my_PASSWORD": "p@ss:w/rd"}, "CDC_PG_DSN")
    host, port, user, password, _, _ = credentials.parse(text)
    assert (host, port, user, password) == ("db.example.com", 3306, "cdc", "p@ss:w/rd")


def test_a_bad_bake_and_a_second_bake_are_refused():
    with pytest.raises(source_connect.ConnectError):
        source_connect.bake(dict(LIBPQ, sslmode="disable"))
    with pytest.raises(source_connect.ConnectError):
        source_connect.bake(dict(LIBPQ, password_env="MOTHERDUCK_TOKEN"))
    source_connect.bake(LIBPQ)
    source_connect.bake(LIBPQ)  # the same: fine
    with pytest.raises(source_connect.ConnectError):
        source_connect.bake(dict(LIBPQ, host="other"))


def test_the_run_logs_never_hold_the_password_host_or_user():
    """The baked connection's password, host and user are redacted from run logs."""
    source_connect.bake(LIBPQ)
    environ = {"cdc_pg_PASSWORD": PASSWORD}
    redactor = logredact.Redactor.from_environ(environ)
    dsn = source_connect.dsn(environ, "CDC_PG_DSN")
    line = f"connect failed: {dsn} (host db.example.com, user cdc_shop)"
    text, secrets, names = redactor.text(line)
    assert PASSWORD not in text and "db.example.com" not in text and dsn not in text
    assert secrets >= 1 and names >= 1


# --- the plan ----------------------------------------------------------------------------------


def quiet_lines(md, path):
    """The plan as other readers see it (the Dive's Setup view): run() with diff=False."""
    return "\n".join(df.run(md, df.load_source(path), t.VERSION, diff=False).lines)


def test_a_new_split_source_warns_once_and_names_no_value(tmp_path, capsys):
    md = t.FakeMD()
    _, _, s = plan(md, split_file(tmp_path), capsys)
    out = quiet_lines(md, split_file(tmp_path))
    warned = [x for x in s["plan"] if x["warnings"]]
    assert [x["command"] for x in warned] == ["preflight"]
    assert warned[0]["warnings"] == [bc.CREATE_SPLIT_WARNING.format(name="cdc_pg", key="PASSWORD")]
    assert (
        "db.example.com" not in out and "cdc_shop" not in out
    )  # names only: the plan can reach the Dive


def test_a_whole_dsn_new_source_has_no_warning(tmp_path, capsys):
    _, _, s = plan(t.FakeMD(), t.source_file(tmp_path), capsys)
    assert not any(x["warnings"] for x in s["plan"])


def test_switching_forms_warns_and_field_changes_are_named(tmp_path, capsys):
    md = t.FakeMD()
    assert t.run(md, t.source_file(tmp_path), "--apply", capsys=capsys)[0] == 0
    _, _, s = plan(md, split_file(tmp_path), capsys)
    out = quiet_lines(md, split_file(tmp_path))
    ingest = next(x for x in s["plan"] if x["command"] == "ingest")
    assert bc.TO_SPLIT["libpq"] in ingest["changes"]
    assert ingest["warnings"] == [bc.SPLIT_WARNING.format(name="cdc_pg", key="PASSWORD")]
    assert "db.example.com" not in out
    assert t.run(md, split_file(tmp_path), "--apply", capsys=capsys)[0] == 0
    moved = split_file(tmp_path, name="moved.toml")
    moved.write_text(moved.read_text().replace("db.example.com", "db2.example.com"))
    _, _, s = plan(md, moved, capsys)
    ingest = next(x for x in s["plan"] if x["command"] == "ingest")
    assert ingest["changes"] == ["PostgreSQL connection's host changed"] and not ingest["warnings"]
    assert "db2.example.com" not in quiet_lines(md, moved)
    _, _, s = plan(md, t.source_file(tmp_path, name="back.toml"), capsys)
    ingest = next(x for x in s["plan"] if x["command"] == "ingest")
    assert ingest["changes"] == [
        bc.TO_DSN.format(label="PostgreSQL"),
        "config keys CDC_DSN_ENV changed",
    ]
    assert ingest["warnings"] == [bc.DSN_WARNING.format(name="cdc_pg", key="DSN")]


def test_the_ingest_config_reads_the_baked_connection(monkeypatch):
    """The runtime path short of the network: IngestConfig.from_env assembles the DSN from the bake
    and the password variable, and connection_options keeps every baked field."""
    from psycopg2.extensions import parse_dsn

    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.sources.postgres.connect import connection_options

    source_connect.bake(LIBPQ)
    monkeypatch.setenv("CDC_SOURCE_ID", "shop")
    monkeypatch.setenv("CDC_TABLES", '["public.t"]')
    monkeypatch.setenv("cdc_pg_PASSWORD", PASSWORD)
    monkeypatch.delenv("CDC_DSN_ENV", raising=False)
    monkeypatch.delenv("CDC_PG_DSN", raising=False)
    config = IngestConfig.from_env()
    options = connection_options(config)
    assert {
        k: options[k] for k in ("host", "port", "dbname", "user", "password", "sslmode")
    } == dict(
        host="db.example.com",
        port="5432",
        dbname="shop",
        user="cdc_shop",
        password=PASSWORD,
        sslmode="require",
    )
    assert parse_dsn(config.dsn)["password"] == PASSWORD
    monkeypatch.delenv("cdc_pg_PASSWORD")
    with pytest.raises(ValueError, match="secret environment variable is missing"):
        IngestConfig.from_env()


def test_a_bracketed_ipv6_literal_is_a_host(tmp_path):
    path = split_file(tmp_path)
    path.write_text(path.read_text().replace('"db.example.com"', '"[2001:db8::1]"'))
    assert df.load_source(path).settings["connect"]["host"] == "2001:db8::1"


def test_the_key_refusals_are_the_approved_texts():
    assert pg.KEY_CHARACTERS.format(key="postgres.key", variable="<secret>_<key>") == (
        "In the deploy file, postgres.key must be letters, digits and _ (the Flight reads the "
        "environment variable <secret>_<key>)"
    )
    assert pg.KEY_CHARACTERS.format(
        key="postgres.membership_key", variable="<membership_secret>_<membership_key>"
    ) == (
        "In the deploy file, postgres.membership_key must be letters, digits and _ (the Flight "
        "reads the environment variable <membership_secret>_<membership_key>)"
    )
    with pytest.raises(ValueError) as exc:
        my.validate(dict(secret="s", host="h", user="u", key="PASS-WORD", server_id=7))
    assert str(exc.value) == (
        "In the deploy file, mysql.key must be letters, digits and _ (the Flight reads the "
        "environment variable <secret>_<key>)"
    )
