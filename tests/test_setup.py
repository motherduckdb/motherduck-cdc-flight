"""First-time setup's library (docs/setup.md): the answers, the egress table, PostgreSQL's
checklist and DBA script, and the generated deploy file.

The DBA script's SQL runs here against real PostgreSQL (CDC_TEST_PG_DSN) piece by piece, the
way psql would run it, with the gates and the "yes" read by the test; its psql meta-commands
are checked as text."""

import contextlib
import dataclasses
import ipaddress
import re
import tomllib
import uuid
from pathlib import Path

import pytest

from cdc_flight.core.setup import answers as setup_answers
from cdc_flight.core.setup import egress
from cdc_flight.core.setup.answers import AnswerError, parse
from cdc_flight.deploy import setup_file
from cdc_flight.sources.postgres import setup as pg_setup

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = Path(__file__).parent / "fixtures" / "setup_dba_rds.sql"
GOLDEN_REPLICA = Path(__file__).parent / "fixtures" / "setup_dba_rds_replica.sql"

BASE = dict(
    provider="rds",
    host="db.example.com",
    database="shop",
    tables=[["public", "orders"], ["sales", "*"]],
    source_id="shop",
    region="us-east-1",
)


def answers(**over):
    raw = dict(BASE)
    raw.update(over)
    return parse(raw)


# --- answers ---------------------------------------------------------------------------


def test_answers_parse_with_defaults():
    a = answers()
    assert (a.role, a.secret, a.port, a.mode, a.dive_visibility) == (
        "cdc_shop",
        "cdc_shop_pg",
        5432,
        "primary",
        "owner",
    )
    assert a.tables == (("public", "orders"), ("sales", "*"))


@pytest.mark.parametrize(
    "field, value",
    [
        ("host", "postgresql://cdc:hunter2@db.example.com/shop"),
        ("host", "host=db.example.com password=hunter2"),
        ("database", "shop password=hunter2"),
        ("database", "user:hunter2@db.example.com"),
        ("source_id", "host=a port=5432"),
        ("secret", "sslpassword=hunter2"),
    ],
)
def test_a_connection_string_is_refused_and_never_echoed(field, value):
    with pytest.raises(AnswerError) as err:
        answers(**{field: value})
    assert err.value.field == field
    assert "hunter2" not in str(err.value) and value not in str(err.value)


@pytest.mark.parametrize("name", ["passwordless-db", "password_reset", "user@home"])
def test_ordinary_names_that_contain_password_pass(name):
    assert answers(database=name).database == name


@pytest.mark.parametrize(
    "value, reason",
    [
        ("10.0.0.5", "not an IP address"),
        ("db.example.com:5432", "host name only"),
        ("localhost", "host name such as"),
        ("-bad.example.com", "host name such as"),
    ],
)
def test_host_shapes(value, reason):
    with pytest.raises(AnswerError, match=reason):
        answers(host=value)


def test_an_unknown_key_shaped_like_a_connection_string_is_never_echoed():
    with pytest.raises(AnswerError) as err:
        answers(**{"host=db.example.com password=hunter2": 1})
    assert err.value.field == "answers" and "hunter2" not in str(err.value)


def test_refusals_name_the_field():
    for over, field in [
        ({"provider": "oracle"}, "provider"),
        ({"port": 70000}, "port"),
        ({"tables": []}, "tables"),
        ({"tables": [["public"]]}, "tables[0]"),
        ({"source_id": "Shop"}, "source_id"),
        ({"region": "mars"}, "region"),
        ({"database": "x" * 64}, "database"),
        ({"extra": 1}, "extra"),
        ({"host=db.example.com password=hunter2": 1}, "answers"),
        ({"rls_opt_in": [["public", "*"]]}, "rls_opt_in[0].table"),
    ]:
        with pytest.raises(AnswerError) as err:
            answers(**over)
        assert err.value.field == field, over


# --- egress ------------------------------------------------------------------------------


def test_the_egress_table_is_checked_for_this_release():
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    base = re.sub(r"rc\d+$", "", version)
    assert egress.CHECKED_FOR == base, (
        "a new release: compare core/setup/egress.py with MotherDuck's page (egress.SOURCE), "
        "then set CHECKED and CHECKED_FOR"
    )


def test_the_egress_addresses_are_public_ipv4():
    assert egress.ADDRESSES
    for region, addrs in egress.ADDRESSES.items():
        # Every listed region is a valid answer.
        assert setup_answers.REGION.fullmatch(region), region
        aws = re.fullmatch(r"[a-z]{2}-[a-z]+-\d", region)
        assert len(addrs) == (2 if aws else 4), region  # MotherDuck's page: 2 per AWS, 4 per Azure
        assert len(set(addrs)) == len(addrs), region
        for a in addrs:
            ip = ipaddress.ip_address(a)
            assert ip.version == 4 and ip.is_global, (region, a)
    assert egress.addresses("xx-nowhere-1") is None


# --- checklist -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "provider, ids",
    [
        ("rds", ["wal_level", "wal_cap", "slots", "senders", "restart", "network"]),
        ("aurora", ["wal_level", "wal_cap", "slots", "senders", "restart", "network"]),
        ("self_managed", ["wal_level", "wal_cap", "slots", "senders", "restart", "network"]),
        ("supabase", ["ipv4", "wal_cap", "slots", "senders", "network"]),
    ],
)
def test_checklist_items_per_provider(provider, ids):
    a = answers(provider=provider)
    items = pg_setup.checklist(a, egress.addresses(a.region))
    assert [i.id for i in items] == ids
    assert "54.145.91.19, 32.195.40.107" in items[-1].text


def test_an_unlisted_region_points_to_motherducks_page():
    a = answers(region="xx-nowhere-1")
    text = pg_setup.checklist(a, egress.addresses(a.region))[-1].text
    assert text.startswith(
        "This release doesn't list MotherDuck's Flight addresses for the region xx-nowhere-1."
    )
    assert egress.SOURCE in text and "port 5432" in text
    assert not re.search(r"\d+\.\d+\.\d+\.\d+", text)


@pytest.mark.parametrize(
    "region, addrs",
    [
        ("eastus", "20.121.39.72, 20.121.39.73, 20.121.39.74, 20.121.39.75"),
        ("uksouth", "20.68.3.212, 20.68.3.213, 20.68.3.214, 20.68.3.215"),
    ],
)
def test_an_azure_region_is_an_answer_and_lists_its_four_addresses(region, addrs):
    a = answers(region=region)
    assert a.region == region
    text = pg_setup.checklist(a, egress.addresses(a.region))[-1].text
    assert text.endswith(f"for the region {region}: {addrs}.")


def test_no_region_says_how_to_find_it_never_none():
    a = answers(region=None)
    assert a.region is None
    for mode, to in (("primary", ""), ("replica", " to the read replica")):
        a = dataclasses.replace(a, mode=mode)
        text = pg_setup.network_text(a, egress.addresses(a.region))
        assert text == (
            "Setup couldn't read the org's MotherDuck region. Find it with SELECT region FROM "
            "md_user_info(), and its Flight addresses on MotherDuck's page \"Connecting to external "
            f'systems" ({egress.SOURCE}), and allow connections{to} on port 5432 from those addresses.'
        )
        assert "None" not in text


REPLICA_HOST = "shop-replica.abc123.us-east-1.rds.amazonaws.com"


def test_a_read_replica_on_a_provider_setup_doesnt_cover_is_refused():
    """Aurora and Supabase replicas, and an RDS endpoint that isn't one instance's, are refused with
    the approved texts (preflight's own endpoint text for the last)."""
    from cdc_flight.sources.postgres.standby import endpoint_refusal

    reader = "shop.cluster-ro-abc123.us-east-1.rds.amazonaws.com"
    cases = [
        (answers(mode="replica", provider="aurora", host=REPLICA_HOST), pg_setup.REPLICA_AURORA),
        (answers(mode="replica", provider="supabase", host="db.abc.supabase.co"), pg_setup.REPLICA_SUPABASE),
        (answers(mode="replica", host=reader), endpoint_refusal(reader)),
    ]  # fmt: skip
    for a, text in cases:
        with pytest.raises(pg_setup.SetupUnsupported) as exc:
            pg_setup.checklist(a, None)
        assert str(exc.value) == text
    assert pg_setup.REPLICA_AURORA == (
        "Aurora readers don't support logical decoding. Set up the source from the cluster (writer) "
        "endpoint, as a primary."
    )
    assert pg_setup.REPLICA_SUPABASE == (
        "Setup doesn't support a Supabase read replica: it isn't qualified. Set up the source on the "
        "primary, or follow docs/read-replica.md by hand."
    )


def test_an_rds_read_replicas_checklist_covers_both_instances():
    a = answers(mode="replica", host=REPLICA_HOST)
    items = pg_setup.checklist(a, ["203.0.113.1/32"])
    assert [i.id for i in items] == [
        "version", "wal_level", "pg_cron", "feedback", "wal_cap", "slots", "senders", "restart", "network",
    ]  # fmt: skip
    # The user's approved wording (2026-12-15; the wal_cap item's last sentence, 2026-12-17), verbatim.
    assert {i.id: i.text for i in items} == {
        "version": "Both instances run PostgreSQL 16 or later: logical decoding on a read replica needs it.",
        "wal_level": "Make one custom parameter group in the instances' family, such as postgres17 (the "
        "default group can't be changed or copied), and attach it to both the primary and the read replica. "
        "In it, set rds.logical_replication = 1. It sets wal_level = logical on both.",
        "pg_cron": "In the same group, add pg_cron to shared_preload_libraries, keeping the libraries it "
        "already lists, and set cron.database_name = shop. The heartbeat job runs with pg_cron on the primary.",
        "feedback": "In the same group, set hot_standby_feedback = 1. Without it the primary can remove "
        "catalog rows the read replica's slot needs, and the slot is lost.",
        "wal_cap": "In the same group, set max_slot_wal_keep_size to a size comfortably below each "
        "instance's storage, so a stalled slot hits this cap before it fills the disk (it's unlimited by "
        "default). On the primary it also caps the slot RDS keeps for the read replica. Size it for the "
        "longest pause you want capture to survive: the WAL written in that time at the busiest. After the "
        "first day of runs, the Dive shows the outage it covers.",
        "slots": "On the read replica, max_replication_slots leaves room for 2 more slots.",
        "senders": "On the read replica, max_wal_senders leaves room for about 3 more senders.",
        "restart": "Reboot the primary, then the read replica: rds.logical_replication and "
        "shared_preload_libraries are static, so plan a maintenance window. After the read replica's "
        "reboot, wait until RDS shows that its replication resumed (about 3 minutes).",
        "network": "Allow connections to the read replica on port 5432 from MotherDuck's Flight addresses "
        "for the region us-east-1: 203.0.113.1/32.",
    }
    unlisted = pg_setup.checklist(
        answers(mode="replica", host=REPLICA_HOST, region="eu-west-9"), None
    )[-1]
    assert unlisted.text.endswith(
        "and allow connections to the read replica on port 5432 from those addresses."
    )
    # The ids are public ones: the Dive and check's failing items name them.
    from cdc_flight.core.setup import public

    assert {"pg_cron", "wal_level", "slots", "senders", "restart", "network", "wal_cap"} <= set(
        public.CHECKLIST_IDS
    )
    # A primary's checklist is unchanged.
    assert [i.id for i in pg_setup.checklist(answers(), None)][0] == "wal_level"


def test_a_read_replicas_deploy_file_names_the_external_heartbeat():
    a = answers(mode="replica", host=REPLICA_HOST)
    text = setup_file.deploy_file_text(a, org="o", package="0.5.1", tables=[("public", "orders")])
    assert f'host = "{REPLICA_HOST}"' in text
    assert 'heartbeat_writer = "external"\nheartbeat_interval_seconds = 60\n' in text
    primary = setup_file.deploy_file_text(
        answers(), org="o", package="0.5.1", tables=[("public", "orders")]
    )
    assert "heartbeat_writer" not in primary


# --- the DBA script as text -------------------------------------------------------------------


def test_the_rds_script_matches_its_golden():
    """Regenerate with: uv run python -c 'from tests.test_setup import write_golden; write_golden()'"""
    assert pg_setup.dba_script(answers()) == GOLDEN.read_text()


def test_the_rds_read_replica_script_matches_its_golden():
    assert pg_setup.dba_script(_replica_answers()) == GOLDEN_REPLICA.read_text()


def _replica_answers():
    return answers(mode="replica", host="shop-replica.abc123.us-east-1.rds.amazonaws.com")


def write_golden():
    GOLDEN.parent.mkdir(exist_ok=True)
    GOLDEN.write_text(pg_setup.dba_script(answers()))
    GOLDEN_REPLICA.write_text(pg_setup.dba_script(_replica_answers()))


def test_the_script_holds_no_password_and_asks_before_any_change():
    script = pg_setup.dba_script(answers())
    assert "PASSWORD '" not in script.upper()
    phase1, phase2 = script.split("\\prompt", 1)
    # Phase 1 runs no dynamic SQL and no DDL but its temp tables; phase 2 makes the changes.
    assert "EXECUTE format(" not in phase1  # its one EXECUTE is a version-gated catalog SELECT
    assert all(
        line.strip().startswith("EXECUTE 'SELECT")
        for line in phase1.splitlines()
        if "EXECUTE " in line
    )
    for ddl in ("CREATE ROLE", "CREATE PUBLICATION", "CREATE POLICY", "CREATE TABLE IF NOT EXISTS"):
        assert ddl not in phase1, ddl
        assert ddl in phase2, ddl
    for grant in ("GRANT rds_replication", "ALTER ROLE %I REPLICATION", "GRANT SELECT ON %I.%I"):
        assert grant in phase2, grant
    assert phase2.index("\\password") < phase2.index("COMMIT;")
    assert script.startswith("-- The CDC setup script") and "\\set ON_ERROR_STOP on" in script


def test_rds_grants_rds_replication_and_others_the_attribute():
    # The DO block holds both branches; the provider literal picks one.
    assert "('provider', 'rds', NULL)" in pg_setup.dba_script(answers())
    assert "('provider', 'self_managed', NULL)" in pg_setup.dba_script(
        answers(provider="self_managed")
    )


HOSTILE = 'we\'ird "t" $md_cdc$ ; DROP TABLE x; -- ü'


def test_hostile_names_reach_sql_only_as_literals_and_psql_quotes():
    a = answers(
        database=HOSTILE[:40],
        role='r\'ole "x"',
        tables=[[HOSTILE[:30], HOSTILE[:30]]],
        rls_opt_in=[[HOSTILE[:30], HOSTILE[:30]]],
    )
    script = pg_setup.dba_script(a)
    literal = pg_setup.literal
    # Every occurrence of a name is inside its SQL literal or its psql double-quoted form.
    for name in (a.database, a.role, HOSTILE[:30]):
        cleaned = script.replace(literal(name), "").replace(pg_setup.psql_quoted(name), "")
        assert name not in cleaned, name
    assert f"\\connect {pg_setup.psql_quoted(a.database)}" in script
    assert f"\\password {pg_setup.psql_quoted(a.role)}" in script


# --- the deploy file ---------------------------------------------------------------------------


def test_the_deploy_file_text():
    text = setup_file.deploy_file_text(
        answers(), org="My Org", package="0.4.1", tables=[("public", "orders"), ("sales", "items")]
    )
    raw = tomllib.loads(text)
    assert raw["org"] == "My Org" and raw["source"] == "shop" and raw["pg_ca"] == "rds-global"
    assert raw["postgres"] == {
        "secret": "cdc_shop_pg", "host": "db.example.com", "port": 5432, "database": "shop",
        "user": "cdc_shop",
    }  # fmt: skip
    assert raw["preflight"] == {"tables": ["public.orders", "sales.items"], "create_objects": True}
    assert raw["ingest"] == {"enabled": True} and raw["destructive"] == {"enabled": True}
    assert "pg_ca" not in tomllib.loads(
        setup_file.deploy_file_text(
            answers(provider="self_managed"), org="o", package="0.4.1", tables=[("p", "t")]
        )
    )


@pytest.mark.parametrize("provider", setup_answers.PROVIDERS)
def test_the_deploy_file_validates_as_a_source_file(provider):
    deploy_flights = pytest.importorskip("cdc_flight.deploy.deploy_flights")
    if not hasattr(deploy_flights, "load_source_text"):
        pytest.skip("load_source_text arrives with the deploy file in MotherDuck")
    text = setup_file.deploy_file_text(
        answers(provider=provider), org="o", package="0.4.1", tables=[("public", "orders")]
    )
    src = deploy_flights.load_source_text(text, {})
    assert src.source == "shop" and src.tables == ("public.orders",)


def test_the_deploy_file_refuses_names_the_pipeline_cant_carry():
    with pytest.raises(setup_file.SetupFileError, match=r"tables\[1\]"):
        setup_file.deploy_file_text(
            answers(), org="o", package="0.4.1", tables=[("p", "t"), ("a b", "c")]
        )
    with pytest.raises(setup_file.SetupFileError, match="no keyed table"):
        setup_file.deploy_file_text(answers(), org="o", package="0.4.1", tables=[])


# --- the DBA script against real PostgreSQL ------------------------------------------------------


def _run(cur, pieces, *, answer="yes"):
    """Run the script's pieces as psql would. Returns the gate values; stops where psql stops."""
    gates = {}
    for p in pieces:
        if p.kind == "meta" or p.kind == "password":
            continue
        if p.kind == "flag":
            cur.execute(p.text)
            gates[p.var] = cur.fetchone()[0]
            continue
        if p.kind == "sql":
            cur.execute(p.text)
        elif p.kind == "gate":
            cur.execute(p.text)
            gates[p.var] = cur.fetchone()[0]
            if not gates[p.var]:
                return gates
        elif p.kind == "prompt":
            if answer != "yes":
                gates["applied"] = False
                return gates
    gates["applied"] = True
    return gates


@pytest.fixture
def pg_source(pg_dsn):
    """A private database with tables of every kind setup decides on, and unique role names."""
    import psycopg2
    from conftest import private_database

    role = f"cdc_setup_{uuid.uuid4().hex[:8]}"
    others = [f"{role}_owner", f"{role}_admin"]
    try:
        with private_database(pg_dsn, "cdc_p0_setup") as dsn:
            con = psycopg2.connect(dsn)
            con.autocommit = True
            try:
                con.cursor().execute(_FIXTURE.format(owner=others[0], admin=others[1]))
                yield con, con.cursor(), role, others
            finally:
                con.close()
    finally:
        # The roles' grants and objects lived in the private database, dropped by now.
        admin = psycopg2.connect(pg_dsn)
        admin.autocommit = True
        with admin.cursor() as c:
            for r in [role, *others]:
                c.execute(f'DROP ROLE IF EXISTS "{r}"')
        admin.close()


_FIXTURE = '''
CREATE SCHEMA sales;
CREATE SCHEMA "Odd ""S""";
CREATE TABLE public.orders (id int PRIMARY KEY, note text);
CREATE TABLE public.events (at timestamptz, what text);
CREATE TABLE public.nothing (id int PRIMARY KEY);
ALTER TABLE public.nothing REPLICA IDENTITY NOTHING;
CREATE TABLE public.secrets (id int PRIMARY KEY, v text);
ALTER TABLE public.secrets ENABLE ROW LEVEL SECURITY;
CREATE TABLE public.shared (id int PRIMARY KEY, v text);
ALTER TABLE public.shared ENABLE ROW LEVEL SECURITY;
CREATE TABLE sales.items (id int PRIMARY KEY);
CREATE TABLE sales.by_day (id int, d date, PRIMARY KEY (id, d)) PARTITION BY RANGE (d);
CREATE TABLE sales.by_day_2026 PARTITION OF sales.by_day FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE "Odd ""S"""."t'ble ""x""" (id int PRIMARY KEY);
CREATE ROLE {owner} NOLOGIN;
CREATE ROLE {admin} NOLOGIN;
'''


def _answers_for(role, **over):
    raw = dict(
        provider="self_managed",
        host="db.example.com",
        database="ignored",
        tables=[["public", "*"], ["sales", "*"], ['Odd "S"', 't\'ble "x"'], ["public", "missing"]],
        source_id="shop",
        region="us-east-1",
        role=role,
        rls_opt_in=[["public", "shared"]],
    )
    raw.update(over)
    return parse(raw)


def _fresh(con):
    cur = con.cursor()
    cur.execute("DISCARD TEMP")
    return cur


def test_the_script_on_postgresql(pg_source):
    con, cur, role, _ = pg_source
    a = _answers_for(role)
    pieces = pg_setup.dba_script_pieces(a)

    # Phase 1 alone changes nothing.
    gates = _run(cur, pieces, answer="no")
    assert gates["md_cdc_ready"] is True or _server_not_ready(cur), gates
    cur.execute("SELECT schema_name, table_name, decision FROM md_cdc_setup_tables ORDER BY 1, 2")
    decisions = {(s, t): d for s, t, d in cur.fetchall()}
    assert decisions == {
        ('Odd "S"', 't\'ble "x"'): "keyed",
        ("public", "events"): "left out",
        ("public", "missing"): "left out",
        ("public", "nothing"): "left out",
        ("public", "orders"): "keyed",
        ("public", "secrets"): "left out",
        ("public", "shared"): "keyed, read-all policy",
        ("sales", "by_day"): "keyed",
        ("sales", "items"): "keyed",
    }
    cur.execute("SELECT item FROM md_cdc_setup_server ORDER BY 1")
    assert [r[0] for r in cur.fetchall()] == sorted(
        ["version", "wal_level", "encoding", "primary", "slots", "senders", "wal_cap"]
    )
    cur.execute("SELECT count(*) FROM pg_roles WHERE rolname = %s", [role])
    assert cur.fetchone()[0] == 0
    cur.execute("SELECT count(*) FROM pg_publication")
    assert cur.fetchone()[0] == 0

    # Phase 2.
    cur = _fresh(con)
    assert _run(cur, pieces, answer="yes")["applied"]
    _assert_applied(cur, role)

    # A re-run verifies and changes nothing.
    cur = _fresh(con)
    gates = _run(cur, pieces, answer="yes")
    assert gates["applied"] and gates["md_cdc_pub_fits"]
    cur.execute("SELECT bool_and(ok) FROM md_cdc_setup_existing")
    assert cur.fetchone()[0] is True
    _assert_applied(cur, role)


def _server_not_ready(cur):
    cur.execute("SELECT count(*) > 0 FROM md_cdc_setup_server WHERE blocking AND NOT ok")
    return cur.fetchone()[0]


def _assert_applied(cur, role):
    cur.execute(
        "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'md_cdc_shop_pub' ORDER BY 1, 2"
    )
    assert cur.fetchall() == [
        ('Odd "S"', 't\'ble "x"'),
        ("public", "md_cdc_heartbeat"),
        ("public", "orders"),
        ("public", "shared"),
        ("sales", "by_day"),
        ("sales", "items"),
    ]
    cur.execute(
        "SELECT puballtables, pubviaroot FROM pg_publication WHERE pubname = 'md_cdc_shop_pub'"
    )
    assert cur.fetchone() == (False, True)
    cur.execute(
        "SELECT rolcanlogin, rolreplication, rolsuper, rolcreaterole, rolbypassrls FROM pg_roles WHERE rolname = %s",
        [role],
    )
    assert cur.fetchone() == (True, True, False, False, False)
    for table, can in [
        ("public.orders", True),
        ("public.shared", True),
        ("public.secrets", False),
        ("public.events", False),
        ("sales.items", True),
    ]:
        cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", [role, table])
        assert cur.fetchone()[0] is can, table
    cur.execute(
        "SELECT has_table_privilege(%s, 'public.md_cdc_heartbeat', 'INSERT, UPDATE, SELECT')",
        [role],
    )
    assert cur.fetchone()[0] is True
    cur.execute(
        "SELECT schemaname, tablename, roles FROM pg_policies WHERE policyname = 'md_cdc_read_all'"
    )
    assert cur.fetchall() == [("public", "shared", [role])]


def test_a_rerun_refuses_a_widened_role_or_publication(pg_source):
    con, cur, role, _ = pg_source
    pieces = pg_setup.dba_script_pieces(_answers_for(role))
    assert _run(cur, pieces)["applied"]

    cur = _fresh(con)
    cur.execute(f"ALTER ROLE {role} CREATEROLE")
    gates = _run(cur, pieces)
    assert gates["md_cdc_ready"] is False
    cur.execute("SELECT item FROM md_cdc_setup_existing WHERE NOT ok")
    assert [r[0] for r in cur.fetchall()] == ["role"]

    cur = _fresh(con)
    cur.execute(f"ALTER ROLE {role} NOCREATEROLE")
    cur.execute("ALTER PUBLICATION md_cdc_shop_pub ADD TABLE public.events")
    gates = _run(cur, pieces)
    assert (gates["md_cdc_ready"], gates.get("md_cdc_pub_fits")) == (
        True,
        False,
    ) or _server_not_ready(cur)


def _existing_rows(cur, pieces):
    """Phase 1's printed check of existing objects (the last SELECT of its piece), as psql
    shows it: {item: (status, detail)}."""
    piece = next(p for p in pieces if "FROM md_cdc_setup_existing;" in p.text)
    cur.execute("SELECT item" + piece.text.rsplit("\nSELECT item", 1)[1])
    return {item: (status, detail) for item, status, detail in cur.fetchall()}


def test_phase_one_prints_a_reason_only_for_a_row_that_doesnt_fit(pg_source):
    """A passing row's detail is blank (its sentence says why it would fail); a failing row's
    names what's wrong."""
    con, cur, role, _ = pg_source
    pieces = pg_setup.dba_script_pieces(_answers_for(role))
    _run(cur, pieces, answer="no")  # phase 1 only, nothing exists yet
    rows = _existing_rows(cur, pieces)
    assert set(rows) == {
        "role_create",
        "replication_grant",
        "publication_create",
        "heartbeat_create",
    }
    assert all(detail is None for status, detail in rows.values() if status == "ok")
    cur = _fresh(con)
    assert _run(cur, pieces)["applied"]

    cur = _fresh(con)
    cur.execute(f"ALTER ROLE {role} CREATEROLE")
    _run(cur, pieces)
    rows = _existing_rows(cur, pieces)
    assert rows["role"] == (
        "DOESN'T FIT",
        "it exists: it must be a login role with no SUPERUSER, CREATEROLE, CREATEDB or BYPASSRLS, "
        "no role membership but rds_replication or pg_read_all_stats, and no objects of its own",
    )
    assert {item: v for item, v in rows.items() if item != "role"} == {
        item: ("ok", None) for item in rows if item != "role"
    }


def test_an_existing_role_that_owns_objects_stops_the_script(pg_source):
    con, cur, role, _ = pg_source
    cur.execute(f"CREATE ROLE {role} LOGIN")
    cur.execute("CREATE TABLE public.app_owned (id int PRIMARY KEY)")
    cur.execute(f"ALTER TABLE public.app_owned OWNER TO {role}")
    gates = _run(cur, pg_setup.dba_script_pieces(_answers_for(role)))
    assert gates["md_cdc_ready"] is False
    cur.execute("SELECT item FROM md_cdc_setup_existing WHERE NOT ok")
    assert [r[0] for r in cur.fetchall()] == ["role"]


def test_a_heartbeat_of_another_shape_stops_the_script(pg_source):
    con, cur, role, _ = pg_source
    cur.execute("CREATE TABLE public.md_cdc_heartbeat (id int PRIMARY KEY, marker text)")
    gates = _run(cur, pg_setup.dba_script_pieces(_answers_for(role)))
    assert gates["md_cdc_ready"] is False
    cur.execute("SELECT item FROM md_cdc_setup_existing WHERE NOT ok")
    assert [r[0] for r in cur.fetchall()] == ["heartbeat"]


def test_a_table_this_admin_cant_manage_stops_the_script(pg_source):
    con, cur, role, (owner, admin) = pg_source
    cur.execute(f"ALTER TABLE sales.items OWNER TO {owner}")
    cur.execute(f"GRANT USAGE ON SCHEMA sales TO {admin}")
    cur.execute(f"GRANT TEMP ON DATABASE {_dbname(cur)} TO {admin}")
    cur.execute(f"SET ROLE {admin}")
    try:
        gates = _run(
            cur,
            pg_setup.dba_script_pieces(
                _answers_for(role, tables=[["sales", "items"]], rls_opt_in=[])
            ),
        )
        assert gates["md_cdc_ready"] is False
        cur.execute("SELECT decision, reason FROM md_cdc_setup_tables")
        decision, reason = cur.fetchone()
        assert decision == "needs its owner" and owner in reason and admin in reason
    finally:
        with contextlib.suppress(Exception):
            cur.execute("RESET ROLE")


def _dbname(cur):
    cur.execute("SELECT current_database()")
    return cur.fetchone()[0]


def test_answers_module_exports():
    assert setup_answers.PROVIDERS == ("rds", "aurora", "self_managed", "supabase")


def _decisions(cur):
    cur.execute(
        "SELECT schema_name, table_name, decision, reason FROM md_cdc_setup_tables ORDER BY 1, 2"
    )
    return {(s, t): (d, r) for s, t, d, r in cur.fetchall()}


def _version(cur):
    cur.execute("SELECT current_setting('server_version_num')::int")
    return cur.fetchone()[0]


def test_a_rerun_never_asks_for_the_password_again(pg_source):
    con, cur, role, _ = pg_source
    pieces = pg_setup.dba_script_pieces(_answers_for(role))
    first = _run(cur, pieces)
    assert first["applied"] and first["md_cdc_new_role"] is True
    again = _run(_fresh(con), pieces)
    assert again["applied"] and again["md_cdc_new_role"] is False
    script = pg_setup.dba_script(_answers_for(role))
    assert "\\if :md_cdc_new_role\n" in script and "its password is unchanged" in script


def test_restrictive_and_lookalike_policies_leave_the_table_out(pg_source):
    con, cur, role, _ = pg_source
    cur.execute(
        "CREATE POLICY only_some ON public.shared AS RESTRICTIVE FOR SELECT TO PUBLIC USING (id > 0)"
    )
    cur.execute("ALTER TABLE sales.items ENABLE ROW LEVEL SECURITY")
    cur.execute("CREATE POLICY md_cdc_read_all ON sales.items FOR SELECT TO PUBLIC USING (true)")
    a = _answers_for(role, rls_opt_in=[["public", "shared"], ["sales", "items"]])
    _run(cur, pg_setup.dba_script_pieces(a), answer="no")
    got = _decisions(cur)
    assert got[("public", "shared")] == (
        "left out",
        "a restrictive row-level security policy applies to the CDC role",
    )
    assert (
        got[("sales", "items")][0] == "left out"
        and "md_cdc_read_all exists" in got[("sales", "items")][1]
    )


@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE PUBLICATION md_cdc_shop_pub FOR TABLES IN SCHEMA sales WITH (publish_via_partition_root = true)",
        "CREATE PUBLICATION md_cdc_shop_pub FOR TABLE public.orders WHERE (id > 0) WITH (publish_via_partition_root = true)",
        "CREATE PUBLICATION md_cdc_shop_pub FOR TABLE public.orders (id) WITH (publish_via_partition_root = true)",
    ],
    ids=["tables-in-schema", "row-filter", "column-list"],
)
def test_a_publication_preflight_would_refuse_doesnt_fit(pg_source, ddl):
    con, cur, role, _ = pg_source
    if _version(cur) < 150000:
        pytest.skip("PostgreSQL 15+ forms")
    cur.execute(ddl)
    gates = _run(cur, pg_setup.dba_script_pieces(_answers_for(role)))
    assert gates["md_cdc_ready"] is False
    cur.execute("SELECT item FROM md_cdc_setup_existing WHERE ok IS NOT TRUE")
    assert [r[0] for r in cur.fetchall()] == ["publication"]


def test_wildcards_and_duplicates(pg_source):
    con, cur, role, _ = pg_source
    cur.execute("CREATE SCHEMA empty")
    a = _answers_for(
        role,
        tables=[["sales", "*"], ["sales", "items"], ["empty", "*"], ["nowhere", "*"]],
        rls_opt_in=[],
    )
    _run(cur, pg_setup.dba_script_pieces(a), answer="no")
    got = _decisions(cur)
    assert sorted(got) == [
        ("empty", "*"),
        ("nowhere", "*"),
        ("sales", "by_day"),
        ("sales", "items"),
    ]
    assert got[("empty", "*")] == ("left out", "no tables in this schema, or no such schema")


def test_a_schema_this_admin_cant_grant_on_needs_its_owner(pg_source):
    con, cur, role, (owner, admin) = pg_source
    cur.execute(f"ALTER TABLE sales.items OWNER TO {owner}")
    cur.execute(f"GRANT {owner} TO {admin}")
    cur.execute(f"GRANT USAGE ON SCHEMA sales TO {admin}")  # no grant option
    cur.execute(f"GRANT TEMP ON DATABASE {_dbname(cur)} TO {admin}")
    cur.execute(f"SET ROLE {admin}")
    try:
        _run(
            cur,
            pg_setup.dba_script_pieces(
                _answers_for(role, tables=[["sales", "items"]], rls_opt_in=[])
            ),
        )
        decision, reason = _decisions(cur)[("sales", "items")]
        assert decision == "needs its owner" and "cannot grant USAGE on the schema sales" in reason
    finally:
        cur.execute("RESET ROLE")


def _keyed(answers_tables):
    return [f"{s}.{t}" for s, t in answers_tables]


def test_preflight_as_the_created_role_accepts_the_result(pg_source):
    """The script's output is what preflight needs: connected as the created role, with
    create_objects it only creates the slot (the RLS read-all table included)."""
    import secrets

    from psycopg2.extensions import make_dsn

    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.sources.postgres import preflight

    con, cur, role, _ = pg_source
    tables = [["public", "orders"], ["public", "shared"], ["sales", "items"], ["sales", "by_day"]]
    a = _answers_for(role, tables=tables, rls_opt_in=[["public", "shared"]])
    assert _run(cur, pg_setup.dba_script_pieces(a))["applied"]
    password = secrets.token_hex(16)  # a local, throwaway test role's password
    cur.execute(f"ALTER ROLE {role} PASSWORD %s", [password])
    dsn = make_dsn(con.dsn, user=role, password=password)
    slot = f"md_cdc_setup_{uuid.uuid4().hex[:8]}"
    before = _objects(cur)
    config = IngestConfig(
        "shop", slot, "md_cdc_shop_pub", tuple(_keyed(tables)), dsn=dsn, allow_local=True
    )
    preflight.check(config, create_objects=True, identity_default=True)
    cur.execute("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", [slot])
    assert cur.fetchone()[0] == 1
    assert _objects(cur) == before  # only the slot is new


def _objects(cur):
    cur.execute(
        "SELECT (SELECT array_agg(pubname ORDER BY pubname) FROM pg_publication), "
        "(SELECT array_agg(c.oid::regclass::text ORDER BY 1) FROM pg_class c JOIN pg_namespace n "
        "ON n.oid = c.relnamespace WHERE n.nspname IN ('public', 'sales') AND c.relkind IN ('r', 'p'))"
    )
    return cur.fetchone()


def test_a_non_superuser_admin_runs_the_whole_script(pg_source):
    """An admin with CREATEROLE and REPLICATION (PostgreSQL 16+), member of the tables' owner,
    with the schema and database privileges the script checks for."""
    con, cur, role, (owner, admin) = pg_source
    if _version(cur) < 160000:
        pytest.skip("before 16 only a superuser can give a role REPLICATION")
    db = _dbname(cur)
    for t in ("public.orders", "sales.items"):
        cur.execute(f"ALTER TABLE {t} OWNER TO {owner}")
    cur.execute(f"ALTER ROLE {admin} CREATEROLE REPLICATION")
    cur.execute(f"GRANT {owner} TO {admin}")
    cur.execute(f"GRANT CREATE, TEMP ON DATABASE {db} TO {admin}")
    cur.execute(f"GRANT USAGE, CREATE ON SCHEMA public TO {admin} WITH GRANT OPTION")
    cur.execute(f"GRANT USAGE ON SCHEMA sales TO {admin} WITH GRANT OPTION")
    a = _answers_for(role, tables=[["public", "orders"], ["sales", "items"]], rls_opt_in=[])
    cur.execute(f"SET ROLE {admin}")
    try:
        gates = _run(cur, pg_setup.dba_script_pieces(a))
        assert gates["applied"], gates
    finally:
        cur.execute("RESET ROLE")
    # The same admin runs it again: "safe to run again" holds for a non-superuser admin too.
    cur = _fresh(con)
    cur.execute(f"SET ROLE {admin}")
    try:
        again = _run(cur, pg_setup.dba_script_pieces(a))
        assert again["applied"] and again["md_cdc_new_role"] is False, again
    finally:
        cur.execute("RESET ROLE")
    cur.execute(
        "SELECT tablename FROM pg_publication_tables WHERE pubname = 'md_cdc_shop_pub' ORDER BY 1"
    )
    assert [r[0] for r in cur.fetchall()] == ["items", "md_cdc_heartbeat", "orders"]
    cur.execute("SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = %s", [role])
    assert cur.fetchone() == (True, False)


def test_every_publication_tables_read_names_one_publication():
    """pg_publication_tables calls pg_get_publication_tables per publication it scans; a filter
    that can't be pushed down (a join) lets a concurrent DROP PUBLICATION elsewhere raise. Every
    read names this source's publication directly: the PL/pgSQL variable or a scalar subquery."""
    script = pg_setup.dba_script(answers())
    reads = [m.start() for m in re.finditer(r"FROM pg_publication_tables p", script)]
    assert len(reads) == 4
    for start in reads:
        clause = script[start : start + 220]
        assert (
            "p.pubname = v_pub" in clause
            or "p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication')" in clause
        ), clause
        assert not clause.startswith(
            "FROM pg_publication_tables p, md_cdc_setup_input i\n WHERE i.kind = 'publication'"
        )


def _function_scan_loops(plan):
    """Actual Loops of each Function Scan on pg_get_publication_tables in an EXPLAIN JSON plan."""
    import json

    found = []

    def walk(node):
        if node.get("Node Type") == "Function Scan" and "pg_get_publication_tables" in json.dumps(
            node
        ):
            found.append(node.get("Actual Loops"))
        for child in node.get("Plans", []):
            walk(child)

    walk(plan[0]["Plan"])
    return found


def test_the_publication_filter_reaches_pg_get_publication_tables_once(pg_source):
    """The pushdown the script's reads rely on, on this server's major: with several
    publications, pg_get_publication_tables runs once for the scalar-subquery filter and for a
    parameter (generic plan, as the PL/pgSQL variable v_pub gets), never per publication."""
    con, cur, role, _ = pg_source
    for i in range(4):
        cur.execute(f"CREATE TABLE public.pub_t{i} (id int PRIMARY KEY)")
        cur.execute(f"CREATE PUBLICATION pub_p{i} FOR TABLE public.pub_t{i}")
    cur.execute(
        "CREATE TEMP TABLE md_cdc_setup_input (kind text NOT NULL, a text NOT NULL, b text)"
    )
    cur.execute(
        "INSERT INTO md_cdc_setup_input (kind, a, b) VALUES ('publication', 'pub_p2', NULL)"
    )
    cur.execute(
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT p.tablename FROM pg_publication_tables p "
        "WHERE p.pubname = (SELECT a FROM md_cdc_setup_input WHERE kind = 'publication')"
    )
    assert _function_scan_loops(cur.fetchone()[0]) == [1]
    cur.execute("SET plan_cache_mode = force_generic_plan")
    cur.execute(
        "PREPARE pub_one(text) AS SELECT p.tablename FROM pg_publication_tables p WHERE p.pubname = $1"
    )
    cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE pub_one('pub_p2')")
    assert _function_scan_loops(cur.fetchone()[0]) == [1]
    cur.execute("DEALLOCATE pub_one")
    cur.execute("RESET plan_cache_mode")


# --- a read replica's script (it runs on the primary) ------------------------------------------

# pg_cron's catalog, as the script reads and writes it, in the private database: no test image
# has pg_cron. The job's schedule records its arguments, keyed by (name, user) as pg_cron does.
_CRON_STAND_IN = """
CREATE SCHEMA cron;
CREATE TABLE cron.job (jobid serial, jobname text, username text DEFAULT current_user,
                       schedule text, command text, active boolean DEFAULT true);
CREATE FUNCTION cron.schedule(name text, sched text, cmd text) RETURNS bigint LANGUAGE sql AS $$
  DELETE FROM cron.job WHERE jobname = name AND username = current_user;
  INSERT INTO cron.job (jobname, schedule, command) VALUES (name, sched, cmd) RETURNING jobid::bigint $$;
GRANT USAGE ON SCHEMA cron TO PUBLIC;
GRANT SELECT ON cron.job TO PUBLIC;
"""


def _replica_pieces(monkeypatch, role, **over):
    # Replica mode is RDS-only in setup; the script's SQL doesn't depend on the provider, and a test
    # server has no rds_replication, so the self-managed role branch stands in.
    monkeypatch.setattr(pg_setup, "replica_refusal", lambda answers: None)
    a = _answers_for(role, mode="replica", tables=[["public", "orders"]], rls_opt_in=[], **over)
    return pg_setup.dba_script_pieces(a)


def _without_extension(piece):
    return piece.text.replace("CREATE EXTENSION IF NOT EXISTS pg_cron;\n", "")


def test_a_read_replicas_script_on_postgresql(pg_source, monkeypatch):
    con, cur, role, _ = pg_source
    db = _dbname(cur)
    pieces = _replica_pieces(monkeypatch, role)
    if _version(cur) < 160000:
        gates = _run(cur, pieces, answer="no")
        assert gates["md_cdc_ready"] is False
        return

    # Without pg_cron preloaded (no cron.database_name), phase 1 stops before any change.
    gates = _run(cur, pieces, answer="no")
    assert gates["md_cdc_ready"] is False
    cur.execute("SELECT item, value, ok, blocking FROM md_cdc_setup_server ORDER BY item")
    rows = {r[0]: r[1:] for r in cur.fetchall()}
    assert set(rows) == {"version", "wal_level", "encoding", "primary", "pg_cron"}
    assert rows["pg_cron"] == ("not preloaded", False, True)
    gate = next(p for p in pieces if p.kind == "gate" and p.var == "md_cdc_ready")
    assert gate.message.endswith(
        " In replica mode, run this script on the primary: the read replica can't be written."
    )

    # pg_cron serving this database: phase 1 is ready; phase 2 gives the role SELECT only.
    cur = _fresh(con)
    cur.execute(_CRON_STAND_IN)
    cur.execute(f"SET cron.database_name = '{db}'")
    gates = _run(cur, pieces[:-1], answer="yes")
    assert gates["md_cdc_ready"] and gates["applied"], gates
    cur.execute(
        "SELECT has_table_privilege(%s, 'public.md_cdc_heartbeat', 'SELECT'),"
        " has_table_privilege(%s, 'public.md_cdc_heartbeat', 'INSERT, UPDATE')",
        [role, role],
    )
    assert cur.fetchone() == (True, False)

    # The job, after the commit: it writes this source's marker in UTC ISO form.
    assert pieces[-1].text.startswith("-- The heartbeat job on the primary")
    cur.execute(_without_extension(pieces[-1]))
    assert cur.fetchall() == [("md_cdc_heartbeat_shop", "* * * * *", True)]
    cur.execute("SELECT command FROM cron.job WHERE jobname = 'md_cdc_heartbeat_shop'")
    cur.execute(cur.fetchone()[0])
    cur.execute("SELECT marker FROM public.md_cdc_heartbeat WHERE id = 'external:shop'")
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z", cur.fetchone()[0])

    # A re-run by the same admin fits, and updates the one job.
    cur = _fresh(con)
    cur.execute(f"SET cron.database_name = '{db}'")
    again = _run(cur, pieces[:-1], answer="yes")
    assert again.get("applied"), (again, _existing_rows(cur, pieces))
    assert _existing_rows(cur, pieces)["cron_job"] == ("ok", None)
    cur.execute(_without_extension(pieces[-1]))
    cur.execute("SELECT count(*) FROM cron.job WHERE jobname = 'md_cdc_heartbeat_shop'")
    assert cur.fetchone()[0] == 1


def test_a_read_replicas_script_stops_on_anothers_job_or_an_unwritable_heartbeat(
    pg_source, monkeypatch
):
    con, cur, role, (owner, admin) = pg_source
    if _version(cur) < 160000:
        pytest.skip("a read replica needs PostgreSQL 16 or later")
    db = _dbname(cur)
    pieces = _replica_pieces(monkeypatch, role)
    cur.execute(_CRON_STAND_IN)
    cur.execute(
        "INSERT INTO cron.job (jobname, username) VALUES ('md_cdc_heartbeat_shop', 'other_admin')"
    )
    cur.execute("CREATE TABLE public.md_cdc_heartbeat (id text PRIMARY KEY, marker text NOT NULL)")
    cur.execute(f"ALTER TABLE public.md_cdc_heartbeat OWNER TO {owner}")
    cur.execute(f"GRANT TEMP ON DATABASE {db} TO {admin}")
    cur.execute(f"SET ROLE {admin}")
    try:
        cur.execute(f"SET cron.database_name = '{db}'")
        gates = _run(cur, pieces, answer="no")
        rows = _existing_rows(cur, pieces)
    finally:
        cur.execute("RESET ROLE")
    assert gates["md_cdc_ready"] is False
    assert rows["cron_job"] == (
        "DOESN'T FIT",
        "The heartbeat job md_cdc_heartbeat_shop already exists, scheduled by other_admin. Run this "
        "script as other_admin, or unschedule that job first.",
    )
    assert rows["heartbeat_write"] == (
        "DOESN'T FIT",
        f"This admin can't write the heartbeat table public.md_cdc_heartbeat, which {owner} owns, so "
        f"the heartbeat job would fail. As {owner}, run: GRANT SELECT, INSERT, UPDATE ON "
        f"public.md_cdc_heartbeat TO {admin}; then run this script again.",
    )
