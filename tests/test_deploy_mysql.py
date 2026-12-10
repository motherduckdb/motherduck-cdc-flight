"""MySQL's deploy pieces (sources/mysql/deploy_spec.py, sources/mysql/credentials.py): the [mysql]
section, its stub lines and their order, its requirements, the CA it bakes, the server_id clash
guard, and the mysql:// credential parser the redaction uses.

MySQL isn't registered yet (production KINDS is postgres alone until the adapter lands), so these
tests register a mysql Kind with the real spec and parser for one test, as kind_fixtures does for
the test-only kind."""

import ast
import re
from pathlib import Path
from urllib.parse import quote

import deploy_golden
import pytest
import test_deploy_flights as t

from cdc_flight.core import kinds
from cdc_flight.core.runtime import logredact
from cdc_flight.core.tls import cas
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.sources.mysql import credentials
from cdc_flight.sources.mysql import deploy_spec as my

SHA = t.SHA
VERSION = deploy_golden.VERSION
NON_SOURCE = sorted(kinds.COMMANDS - set(my.SOURCE_COMMANDS))


@pytest.fixture
def mysql(monkeypatch):
    kind = kinds.Kind(
        name="mysql",
        stored="mysql",
        label="MySQL",  # its deploy spec's label
        section="mysql",
        capabilities=kinds.REQUIRED,
        commands=kinds.COMMANDS,
        types=kinds.KINDS[kinds.POSTGRES].types,
        credentials=lambda: credentials.dsn_parts,
        deploy=lambda: my.SPEC,
    )
    monkeypatch.setitem(kinds.KINDS, "mysql", kind)
    monkeypatch.setattr(kinds, "_MAPPINGS", {})
    monkeypatch.setattr(kinds, "_baked", None)
    return kind


SECTION = '[mysql]\nsecret = "cdc_my"\nserver_id = 4242\n'


def file(tmp_path, section=SECTION, extra="", name="shop.toml"):
    path = tmp_path / name
    path.write_text(
        f'org = "my-org"\nsource = "shop"\npackage = "{SHA}"\n'
        'source_database_type = "mysql"\n'
        + extra
        + section
        + '[preflight]\ntables = ["app.orders"]\n'
    )
    return path


def refused(path):
    with pytest.raises(df.SourceError) as exc:
        df.load_source(path)
    return str(exc.value)


def stubs(src):
    return {c: df.desired(src, c, {}, VERSION) for c in src.commands()}


# --- the [mysql] section -----------------------------------------------------------------------


def test_the_mysql_section_loads_into_the_sources_settings(tmp_path, mysql):
    src = df.load_source(file(tmp_path))
    assert src.kind == "mysql" and src.spec is my.SPEC
    assert src.settings == dict(
        secret="cdc_my", key="DSN", server_id=4242, ca=None, ca_file=None, connect=None
    )  # the whole-DSN form (no host or user)
    assert src.secret_for("ingest") == "cdc_my"
    assert df.config_values(src, "ingest", {})["CDC_DSN_ENV"] == "cdc_my_DSN"


@pytest.mark.parametrize(
    "section, message",
    [
        ("[mysql]\nserver_id = 1\n", my.SECRET_REQUIRED),
        ('[mysql]\nsecret = "cdc_my"\n', my.SERVER_ID_REQUIRED),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = 0\n', my.SERVER_ID_RANGE),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = -3\n', my.SERVER_ID_RANGE),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = 4294967296\n', my.SERVER_ID_RANGE),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = true\n', my.SERVER_ID_RANGE),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = "7"\n', my.SERVER_ID_RANGE),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = 7\nkey = "URL"\n', my.KEY_DSN),
        (
            '[mysql]\nsecret = "cdc_my"\nserver_id = 7\nca = "acme"\n',
            my.UNKNOWN_CA.format(name="acme", known=list(my.CAS)),
        ),
        (
            '[mysql]\nsecret = "cdc_my"\nserver_id = 7\nca = "rds-global"\nca_file = "x.pem"\n',
            my.CA_EXCLUSIVE,
        ),
        ('[mysql]\nsecret = "cdc_my"\nserver_id = 7\nca_file = ""\n', my.CA_FILE_PATH),
    ],
)
def test_the_mysql_section_is_checked(tmp_path, mysql, section, message):
    assert refused(file(tmp_path, section)) == message


def test_the_server_id_range_ends_are_accepted(tmp_path, mysql):
    for n in (1, my.SERVER_ID_MAX):
        section = f'[mysql]\nsecret = "cdc_my"\nserver_id = {n}\n'
        assert df.load_source(file(tmp_path, section)).settings["server_id"] == n


def test_postgresql_settings_are_refused_in_a_mysql_file(tmp_path, mysql):
    assert refused(file(tmp_path, extra='pg_ca = "rds-global"\n')) == (
        'pg_ca is a PostgreSQL setting, but this file\'s source_database_type is "mysql": set '
        "[mysql] ca or ca_file instead"
    )
    message = refused(file(tmp_path, extra='[postgres]\nsecret = "cdc_pg"\n'))
    assert message.startswith("[postgres] is for PostgreSQL sources") and "[mysql]" in message


def test_a_mysql_section_needs_the_type(tmp_path, mysql):
    path = tmp_path / "pg.toml"
    path.write_text(
        f'org = "my-org"\nsource = "shop"\npackage = "{SHA}"\n[postgres]\nsecret = "cdc_pg"\n'
        + SECTION
        + '[preflight]\ntables = ["public.orders"]\n'
    )
    assert refused(path) == '[mysql] needs source_database_type = "mysql"'


def test_server_id_is_never_flight_config(tmp_path, mysql):
    src = df.load_source(file(tmp_path))
    for command, d in stubs(src).items():
        assert "4242" not in repr(d.config), command
        assert not any("SERVER_ID" in k for k in d.config), command


# --- the stub lines ----------------------------------------------------------------------------


def _lines(code, patterns):
    """Each pattern's line index in code (None when absent)."""
    lines = code.splitlines()
    return [
        next((i for i, line in enumerate(lines) if re.fullmatch(p, line)), None) for p in patterns
    ]


def test_server_id_only_in_binlog_readers_and_the_ca_only_in_source_commands(tmp_path, mysql):
    section = SECTION + 'ca = "rds-global"\n'
    for command, d in stubs(df.load_source(file(tmp_path, section))).items():
        code = d.source_code
        assert ("MYSQL_SERVER_ID = 4242\n" in code) == (command in my.BINLOG_READERS), command
        assert ("bake.server_id(MYSQL_SERVER_ID)\n" in code) == (command in my.BINLOG_READERS)
        assert ("MYSQL_CA = 'rds-global'\n" in code) == (command in my.SOURCE_COMMANDS), command
        assert ("bake.ca(MYSQL_CA)\n" in code) == (command in my.SOURCE_COMMANDS)
        imports = code.count("from cdc_flight.sources.mysql import bake\n")
        assert imports == (1 if command in my.SOURCE_COMMANDS else 0), command
        assert "SOURCE_KIND = 'mysql'\n" in code  # every stub, source command or not


def test_the_stub_line_order_is_pinned(tmp_path, mysql):
    """SOURCE_KIND and kinds.bake first, then the server id, then the CA and its bake, then SSH."""
    ssh = "\n" + deploy_golden.SSH_BLOCK.format(host_key=deploy_golden._host_key())
    path = tmp_path / "shop.toml"
    path.write_text(file(tmp_path, SECTION + 'ca = "rds-global"\n').read_text() + ssh)
    src = df.load_source(path)
    for command in my.BINLOG_READERS:
        code = df.desired(src, command, {}, VERSION).source_code
        literals = _lines(
            code, ["SOURCE_KIND = .*", "MYSQL_SERVER_ID = .*", "MYSQL_CA = .*", "SSH = .*"]
        )
        calls = _lines(
            code,
            [
                r"kinds\.bake\(SOURCE_KIND\)",
                r"bake\.server_id\(MYSQL_SERVER_ID\)",
                r"bake\.ca\(MYSQL_CA\)",
                r"ssh_tunnel\.bake\(SSH\)",
            ],
        )
        assert None not in literals and literals == sorted(literals), (command, literals)
        assert None not in calls and calls == sorted(calls), (command, calls)
        assert max(literals) < min(calls)  # the literals, then the bake code


def test_requirements_install_the_mysql_extra_with_ssh_beside_it(tmp_path, mysql):
    src = df.load_source(file(tmp_path))
    for d in stubs(src).values():
        assert "[mysql]" in d.requirements_txt
    ssh = "\n" + deploy_golden.SSH_BLOCK.format(host_key=deploy_golden._host_key())
    path = tmp_path / "ssh.toml"
    path.write_text(file(tmp_path).read_text() + ssh)
    src = df.load_source(path)
    for command, d in stubs(src).items():
        want = "[mysql,ssh]" if command in my.SOURCE_COMMANDS else "[mysql]"
        assert want in d.requirements_txt, command


def test_a_ca_file_is_read_checked_and_baked_with_its_pin(tmp_path, mysql):
    (tmp_path / "ca").mkdir()
    (tmp_path / "ca" / "provider.pem").write_text(cas.RDS_US_EAST_1_PEM)
    src = df.load_source(file(tmp_path, SECTION + 'ca_file = "ca/provider.pem"\n'))
    pem, sha, _ = cas.check_file(cas.RDS_US_EAST_1_PEM)
    assert src.settings["ca_pem"] == (pem, sha)
    for command, d in stubs(src).items():
        baked = f"MYSQL_CA_PEM = {pem!r}\nMYSQL_CA_SHA256 = {sha!r}\n" in d.source_code
        assert baked == (command in my.SOURCE_COMMANDS), command
        assert ("bake.ca_pem(MYSQL_CA_PEM, MYSQL_CA_SHA256)\n" in d.source_code) == baked
        assert "MYSQL_CA = " not in d.source_code


def test_a_bad_ca_file_is_refused_under_its_mysql_key(tmp_path, mysql):
    assert refused(file(tmp_path, SECTION + 'ca_file = "missing.pem"\n')).startswith(
        "mysql.ca_file: "
    )
    (tmp_path / "junk.pem").write_text("not a certificate\n")
    assert refused(file(tmp_path, SECTION + 'ca_file = "junk.pem"\n')).startswith("mysql.ca_file: ")


def test_no_ca_bakes_no_ca_lines(tmp_path, mysql):
    for command, d in stubs(df.load_source(file(tmp_path))).items():
        assert "MYSQL_CA" not in d.source_code, command


# --- the server_id clash guard -----------------------------------------------------------------


def _stub_with(server_id):
    return f"# cdc_flight Flight stub.\nSOURCE_KIND = 'mysql'\nMYSQL_SERVER_ID = {server_id}\n"


def _md(*others):
    md = t.FakeMD(secrets=("cdc_my",))
    md.stored_kind = "absent"
    for name, code in others:
        md.add(name, source_code=code)
    return md


def test_another_of_my_sources_baking_the_same_server_id_refuses_the_plan(tmp_path, mysql):
    src = df.load_source(file(tmp_path))
    md = _md(("cdc-crm-ingest", _stub_with(4242)))
    with pytest.raises(SystemExit) as exc:
        df.plan(md, src, VERSION)
    assert str(exc.value) == (
        "refused: "
        + my.SERVER_ID_CLAIMED.format(value="4242", flight="cdc-crm-ingest")
        + "; nothing was changed"
    )


def test_other_ids_other_code_and_this_sources_own_flights_pass(tmp_path, mysql):
    src = df.load_source(file(tmp_path))
    md = _md(
        ("cdc-crm-ingest", _stub_with(4243)),  # another id
        ("hand-written", "MYSQL_SERVER_ID = 4242\n"),  # not a package stub
        ("cdc-pg-ingest", "# cdc_flight Flight stub.\nPG_CA = 'rds-global'\n"),  # no server id
    )
    assert {s.action for s in df.plan(md, src, VERSION)} == {"create"}
    # This source's own Flights (an ingest already deployed with the id) aren't a clash.
    md = _md((src.flights["ingest"].name, _stub_with(4242)))
    steps = df.plan(md, src, VERSION)
    assert all(s.action != "REFUSE" or "server_id" not in (s.reason or "") for s in steps)


def test_only_the_deployers_own_flights_are_compared(tmp_path, mysql):
    """A guard, not the authority: someone else's Flight is never read (preflight checks the server)."""
    src = df.load_source(file(tmp_path))
    md = _md()
    md.add("cdc-theirs-ingest", owner="someone-else", source_code=_stub_with(4242))
    assert {s.action for s in df.plan(md, src, VERSION)} == {"create"}


def test_postgres_plans_never_run_the_guard(tmp_path):
    src = deploy_golden.load_variant(t.ROOT, "example")
    assert src.spec.replica_literal is None
    md, _ = deploy_golden.seeded(deploy_golden.load_variant(t.ROOT, "example"))
    md.add("cdc-crm-ingest", source_code=_stub_with(4242))
    df.plan(md, src, VERSION)  # no SystemExit: PostgreSQL has no replica id


# --- credentials: the one acceptance parser and the redaction parts ---------------------------

PASSWORDS = ["p@a:b/c", "simple", "with space", "per%cent", "q?uery#frag", "ünï"]


@pytest.mark.parametrize("password", PASSWORDS)
def test_every_accepted_password_is_found_raw_and_decoded(password):
    encoded = quote(password, safe="")
    dsn = f"mysql://app_user:{encoded}@db.example.com:3307/app?ssl-mode=VERIFY_IDENTITY"
    host, port, user, decoded, database, query = credentials.parse(dsn)
    assert (host, port, user, decoded, database) == (
        "db.example.com",
        3307,
        "app_user",
        password,
        "app",
    )
    passwords, hosts, users = credentials.dsn_parts(dsn)
    assert password in passwords and encoded in passwords
    assert hosts == ["db.example.com"] and users == ["app_user"]


def test_the_examples_parse_with_their_defaults():
    assert credentials.parse("mysql://u:p@db.example.com/app")[:2] == ("db.example.com", 3306)
    assert credentials.parse("mysql://u:p@[2001:db8::1]:3310/app")[:2] == ("2001:db8::1", 3310)
    assert credentials.dsn_parts("mysql://u:p@[2001:db8::1]:3310/app")[1] == ["2001:db8::1"]
    assert credentials.dsn_parts("mysql://u%40x:p%40a%3Ab%2Fc@db.example.com:3307/app") == (
        ["p@a:b/c", "p%40a%3Ab%2Fc"],
        ["db.example.com"],
        ["u@x", "u%40x"],
    )


@pytest.mark.parametrize(
    "dsn",
    [
        "mysql+pymysql://u:p@db.example.com/app",
        "postgresql://u:p@db.example.com/app",
        "host=db.example.com user=u password=p",
        "mysql://u@db.example.com/app?password=p",
        "mysql://u@db.example.com/app?PWD=p",
        "mysql://u:p@db1.example.com,db2.example.com/app",
        "mysql://u:p@/app",
        "mysql://u:p@db.example.com:port/app",
        "mysql://u:p@db_example!/app",
    ],
)
def test_other_spellings_are_refused(dsn):
    with pytest.raises(ValueError):
        credentials.parse(dsn)


@pytest.mark.parametrize(
    "value",
    [None, 3, b"mysql://u:p@h/d", "", "mysql://[", "plain text"],
)
def test_dsn_parts_never_raises(value):
    assert credentials.dsn_parts(value) == ((), (), ())


@pytest.mark.parametrize(
    "query",
    [
        "socket=/tmp/m.sock",
        "SOCKET=/tmp/m.sock",
        "unix_socket=/tmp/m.sock",
        "Unix_Socket=/tmp/m.sock",
        "ssl-mode=DISABLED",
        "ssl-mode=REQUIRED",
        "ssl_mode=VERIFY_CA",
        "sslmode=preferred",
        "ssl-ca=/etc/ca.pem",
        "ssl_ca=/etc/ca.pem",
        "ssl-capath=/etc/certs",
        "ssl=0",
        "ssl=false",
        "SSL=Disabled",
        "ssl-verify-server-cert=0",
        "ssl-verify-server-cert=false",
        "ssl-disabled=true",
        "ssl-disabled=",
        "tls-version=TLSv1",
        "TLS_VERSION=TLSv1.3",
        "tls-ciphersuites=TLS_AES_128_GCM_SHA256",
        "tls_ciphersuites=TLS_AES_128_GCM_SHA256",
        "ssl-cipher=RC4-SHA",
        "ssl_cipher=AES128-SHA",
    ],
)
def test_a_socket_or_weaker_tls_in_the_query_is_refused(query):
    with pytest.raises(ValueError):
        credentials.parse(f"mysql://u:p@db.example.com/app?{query}")


@pytest.mark.parametrize(
    "query",
    [
        "ssl-mode=VERIFY_IDENTITY",
        "ssl_mode=verify_identity",
        "SSLMODE=Verify_Identity",
        "connect_timeout=10",
        "",
    ],
)
def test_verify_identity_and_harmless_options_are_accepted(query):
    assert credentials.parse(f"mysql://u:p@db.example.com/app?{query}")[0] == "db.example.com"


@pytest.mark.parametrize("port", ["0", "65536", "99999999", "x"])
def test_a_port_outside_1_to_65535_is_refused_never_defaulted(port):
    with pytest.raises(ValueError, match="port"):
        credentials.parse(f"mysql://u:p@db.example.com:{port}/app")


@pytest.mark.parametrize(
    "dsn",
    [
        "mysql://u:s3cr%40t@db.example.com/app?ssl-mode=REQUIRED",
        "mysql://u:s3cr%40t@a.example.com,db.example.com/app",
        "mysql://u:s3cr%40t@db.example.com:0/app",
        "mysql://u:s3cr%40t@db.example.com/app?socket=/tmp/m.sock",
    ],
)
def test_a_refused_dsn_is_still_redacted(dsn):
    """parse refuses these, but their text can still reach a log: dsn_parts finds the parts anyway."""
    with pytest.raises(ValueError):
        credentials.parse(dsn)
    passwords, hosts, users = credentials.dsn_parts(dsn)
    assert {"s3cr@t", "s3cr%40t"} <= set(passwords)
    assert "db.example.com" in hosts and users == ["u"]


def test_a_query_password_is_redacted_though_refused():
    passwords, _, _ = credentials.dsn_parts("mysql://u@db.example.com/app?PWD=hunter2")
    assert passwords == ["hunter2"]


def test_a_host_is_found_lowercased_and_as_spelled():
    assert credentials.dsn_parts("mysql://u:p@DB.Example.com/app")[1] == [
        "db.example.com",
        "DB.Example.com",
    ]


def test_the_tunnel_target_is_one_host_and_a_port():
    assert credentials.tunnel_target("mysql://u:p@db.example.com/app") == ("db.example.com", 3306)
    assert credentials.tunnel_target("mysql://u:p@db.example.com:3307/app") == (
        "db.example.com",
        3307,
    )
    for dsn in (
        "mysql://u:p@db.example.com/app?socket=/tmp/mysql.sock",
        "mysql://u:p@a.example.com,b.example.com/app",
        "host=db.example.com",
    ):
        with pytest.raises(ValueError) as exc:
            credentials.tunnel_target(dsn)
        assert str(exc.value) == credentials.E8


def test_the_redactor_hides_a_mysql_dsn_in_both_spellings(mysql):
    dsn = "mysql://app%40corp:p%40a%3Ab%2Fc@db.example.com:3307/app"
    redactor = logredact.Redactor.from_environ({"CDC_DSN_ENV": "cdc_my_DSN", "cdc_my_DSN": dsn})
    text = redactor.text(
        f"can't connect with {dsn}: Access denied for user 'app@corp'@'10.0.0.5' "
        "(using password p@a:b/c) to db.example.com"
    )
    for secret in ("p@a:b/c", "p%40a%3Ab%2Fc", "db.example.com", "app@corp", "app%40corp"):
        assert secret not in text, (secret, text)


def test_the_package_marker_is_import_free():
    init = Path(credentials.__file__).with_name("__init__.py").read_text()
    assert not [n for n in ast.walk(ast.parse(init)) if isinstance(n, (ast.Import, ast.ImportFrom))]


# --- alerts ------------------------------------------------------------------------------------


def test_a_postgresql_alert_rule_is_refused_for_a_mysql_source(tmp_path, mysql):
    for rule in ("slot_lost", "wal_retained", "wal_retained_bytes"):
        path = file(tmp_path, extra=f"[alerts.{rule}]\nenabled = false\n")
        assert refused(path) == df.RULE_OF_OTHER.format(rule=rule, label="MySQL")
    assert refused(file(tmp_path, extra="[alerts.slot_lost]\nenabled = false\n")) == (
        "[alerts.slot_lost]: slot_lost isn't an alert rule for MySQL sources"
    )
    src = df.load_source(
        file(
            tmp_path,
            extra="[alerts]\nmuted_until = 2026-12-01T06:00:00Z\n[alerts.mirror_behind]\nthreshold = 30\n",
        )
    )
    assert [row[0] for row in src.alerts] == ["*", "mirror_behind"]


def test_the_organizations_defaults_may_set_any_rule():
    rows = df.alert_settings({"slot_lost": {"enabled": False}, "mirror_behind": {"threshold": 30}})
    assert {row[0] for row in rows} == {"slot_lost", "mirror_behind"}
