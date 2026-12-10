"""discard's DBA lines run on PostgreSQL as printed (sources/postgres/setup.py): the publication's
drop, and the default role's guarded drop, which stops on a role that owns anything. Role names
are cluster-wide, so each test makes its own."""

import uuid

import psycopg2
import pytest

from cdc_flight.sources.postgres import capture_objects as pg_setup


def admin(dsn):
    con = psycopg2.connect(dsn)
    con.autocommit = True
    return con


def run(con, *statements):
    with con.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def role_exists(con, role):
    with con.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_roles WHERE rolname = %s", [role])
        return bool(cur.fetchone()[0])


@pytest.fixture
def role(private_pg_database):
    name = f"cdc_dl_{uuid.uuid4().hex[:8]}"
    con = admin(private_pg_database)
    try:
        run(
            con,
            f'CREATE ROLE "{name}" LOGIN',
            "CREATE TABLE public.orders(id int PRIMARY KEY)",
            f'GRANT SELECT ON public.orders TO "{name}"',
            f'GRANT USAGE ON SCHEMA public TO "{name}"',
        )
        yield con, name
    finally:
        with con.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [name])
            if cur.fetchone():
                cur.execute(f'REASSIGN OWNED BY "{name}" TO CURRENT_USER')
                cur.execute(f'DROP OWNED BY "{name}"')
                cur.execute(f'DROP ROLE "{name}"')
        con.close()


@pytest.mark.postgres
def test_the_role_block_drops_a_role_with_grants_only(role):
    con, name = role
    run(con, pg_setup.role_drop_statement(name))
    assert not role_exists(con, name)
    run(con, pg_setup.role_drop_statement(name))  # again: nothing to drop, no error


@pytest.mark.postgres
def test_the_role_block_stops_on_a_role_that_owns_something(role):
    con, name = role
    run(con, "CREATE TABLE public.owned(id int)", f'ALTER TABLE public.owned OWNER TO "{name}"')
    with pytest.raises(psycopg2.errors.RaiseException, match=f"the role {name} owns objects"):
        run(con, pg_setup.role_drop_statement(name))
    assert role_exists(con, name)


@pytest.mark.postgres
def test_the_publication_line_drops_it_and_is_safe_to_repeat(private_pg_database):
    con = admin(private_pg_database)
    try:
        run(
            con,
            "CREATE TABLE public.t(id int PRIMARY KEY)",
            "CREATE PUBLICATION md_cdc_shop_pub FOR TABLE public.t",
        )
        line = pg_setup.publication_drop_statement("md_cdc_shop_pub")
        run(con, line, line)
        with con.cursor() as cur:
            cur.execute("SELECT count(*) FROM pg_publication WHERE pubname = 'md_cdc_shop_pub'")
            assert cur.fetchone()[0] == 0
    finally:
        con.close()


HOSTILE = "x$$; DROP TABLE public.sentinel; DO $$BEGIN"


@pytest.mark.postgres
def test_a_role_name_with_dollar_quotes_cant_end_the_block(private_pg_database):
    """An owner-chosen role name is data, never SQL: "$$" in it can't close the block's dollar
    quote and run what follows with the DBA's privileges."""
    con = admin(private_pg_database)
    name = f"{HOSTILE} {uuid.uuid4().hex[:6]}"
    quoted = '"' + name.replace('"', '""') + '"'
    try:
        run(con, "CREATE TABLE public.sentinel(id int)", f"CREATE ROLE {quoted}")
        statement = pg_setup.role_drop_statement(name)
        assert statement.startswith("DO $md_cdc_")
        run(con, statement)
        assert not role_exists(con, name)
        with con.cursor() as cur:
            cur.execute("SELECT to_regclass('public.sentinel') IS NOT NULL")
            assert cur.fetchone()[0]  # the "DROP TABLE" in the name never ran
    finally:
        with con.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [name])
            if cur.fetchone():
                cur.execute(f"DROP ROLE {quoted}")
        con.close()


@pytest.mark.parametrize(
    "role", ["cdc_shop", HOSTILE, "a$md_cdc_$b", "$$", "x$md_cdc_" + "0" * 64 + "$y"]
)
def test_the_dollar_tag_never_appears_in_the_role_name(role):
    statement = pg_setup.role_drop_statement(role)
    tag = statement.split(" ", 2)[1]
    assert tag.startswith("$md_cdc_") and tag.endswith("$") and tag not in role
    assert statement.rstrip().endswith(f"END {tag};")


@pytest.mark.postgres
def test_a_role_name_with_both_quote_kinds_round_trips(private_pg_database):
    """Inside the EXECUTE strings the name is identifier-quoted first ("" for "), then
    literal-quoted ('' for '), so a name with both drops exactly that role."""
    con = admin(private_pg_database)
    name = f'o\'brien "the" role {uuid.uuid4().hex[:6]}'
    quoted = '"' + name.replace('"', '""') + '"'
    try:
        run(con, f"CREATE ROLE {quoted}")
        run(con, pg_setup.role_drop_statement(name))
        assert not role_exists(con, name)
    finally:
        with con.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [name])
            if cur.fetchone():
                cur.execute(f"DROP ROLE {quoted}")
        con.close()
