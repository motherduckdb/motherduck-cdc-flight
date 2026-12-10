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


@pytest.mark.parametrize(
    "role",
    [HOSTILE, "o'brien", 'a"b', "Cdc_shop", "1cdc", "", "cdc shop", "x" * 64, "cdc_$$"],
)
def test_a_role_that_isnt_a_plain_identifier_is_refused_before_any_sql(role):
    """A role name goes into a DO body only as a plain identifier: anything else, an injection
    included, is refused before a statement exists (discard drops only the default role
    cdc_<source>, which always passes)."""
    with pytest.raises(ValueError, match="plain identifier"):
        pg_setup.role_drop_statement(role)


@pytest.mark.parametrize(
    "text", ["cdc_shop", HOSTILE, "a$md_cdc_$b", "$$", "x$md_cdc_" + "0" * 64 + "$y"]
)
def test_the_dollar_tag_never_appears_in_its_text(text):
    tag = pg_setup._dollar_tag(text)
    assert tag.startswith("$md_cdc_") and tag.endswith("$") and tag not in text


def test_the_role_block_ends_with_its_own_tag():
    statement = pg_setup.role_drop_statement("cdc_shop")
    tag = statement.split(" ", 2)[1]
    assert statement.startswith("DO $md_cdc_") and statement.rstrip().endswith(f"END {tag};")
