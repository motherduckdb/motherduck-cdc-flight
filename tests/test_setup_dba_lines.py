"""discard's DBA lines run on PostgreSQL as printed (sources/postgres/setup.py): the publication's
drop, and the default role's guarded drop, which stops on a role that owns anything. Role names
are cluster-wide, so each test makes its own."""

import uuid

import psycopg2
import pytest
from psycopg2.extensions import make_dsn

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


@pytest.fixture
def admins(private_pg_database):
    """Two admins that aren't superusers (CREATEROLE, like RDS's master user): `creator` creates
    the role as the DBA's setup script does and grants it access; `other` didn't create it."""
    tag = uuid.uuid4().hex[:8]
    name, names = f"cdc_dl_{tag}", (f"adm_dl_{tag}", f"adm_dl_{tag}_b")
    password = uuid.uuid4().hex
    root = admin(private_pg_database)
    cons = []
    try:
        for login in names:
            run(root, f"CREATE ROLE \"{login}\" LOGIN CREATEROLE PASSWORD '{password}'")
            run(root, f'GRANT CREATE ON SCHEMA public TO "{login}"')
        cons = [
            admin(make_dsn(private_pg_database, user=login, password=password)) for login in names
        ]
        run(
            cons[0],
            f'CREATE ROLE "{name}" LOGIN',
            "CREATE TABLE public.orders(id int PRIMARY KEY)",
            f'GRANT SELECT ON public.orders TO "{name}"',
            f'GRANT USAGE ON SCHEMA public TO "{name}"',
        )
        yield root, cons[0], cons[1], name
    finally:
        for con in cons:
            con.close()
        for login in (name, *names):
            if role_exists(root, login):
                run(
                    root,
                    f'REASSIGN OWNED BY "{login}" TO CURRENT_USER',
                    f'DROP OWNED BY "{login}"',
                    f'DROP ROLE "{login}"',
                )
        root.close()


def member(con, role, of):
    with con.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid "
            "JOIN pg_roles g ON g.oid = m.member WHERE r.rolname = %s AND g.rolname = %s",
            [of, role],
        )
        return bool(cur.fetchone()[0])


@pytest.mark.postgres
def test_the_role_block_runs_as_the_admin_that_created_the_role(admins):
    """DROP OWNED needs the role's privileges, which a CREATEROLE admin doesn't have even for a
    role it created (on every major): the block grants the role to the admin first."""
    root, creator, _, name = admins
    run(creator, pg_setup.role_drop_statement(name))
    assert not role_exists(root, name)
    run(creator, pg_setup.role_drop_statement(name))  # again: nothing to drop, no error


@pytest.mark.postgres
def test_the_role_block_as_an_admin_that_cant_drop_it_changes_nothing(admins):
    """An admin that didn't create the role can't drop it (16+: no ADMIN OPTION; earlier: the
    creator's grants stay). The block fails as a whole: the role stays, with no grant to the
    admin left behind."""
    root, _, other, name = admins
    with pytest.raises(psycopg2.Error):
        run(other, pg_setup.role_drop_statement(name))
    assert role_exists(root, name)
    with other.cursor() as cur:
        cur.execute("SELECT current_user")
        (login,) = cur.fetchone()
    assert not member(root, login, name)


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


def test_the_role_block_is_one_dollar_quoted_do():
    statement = pg_setup.role_drop_statement("cdc_shop")
    tag = statement.split(" ", 2)[1]
    assert statement.startswith(f"DO {tag} BEGIN") and statement.rstrip().endswith(f"END {tag};")
    assert statement.count(tag) == 2


# --- dollar quoting: every generated DO block -------------------------------------------------

DD = "$" + "$"
TAGGED = "$md_cdc_0123abcd$"
HOSTILE_TEXTS = [
    f"x{DD}; DROP TABLE public.canary; DO {DD}BEGIN",
    f"y{TAGGED}; DROP TABLE public.canary; --",
    "o'brien; DROP TABLE public.canary; --",
    'a"b; DROP TABLE public.canary;',
    "$",
    "ends with $md_cdc_",
]


@pytest.mark.parametrize("text", HOSTILE_TEXTS)
def test_dollar_quote_never_lets_the_body_end_early(text):
    """The quoted body is exactly the text: the closing tag's first occurrence is the end."""
    quoted = pg_setup.dollar_quote(text)
    tag = quoted[: quoted.index("$", 1) + 1]
    assert quoted == f"{tag}{text}{tag}"
    assert (text + tag).find(tag) == len(text)


def test_dollar_quote_keeps_two_dollar_signs_for_a_body_without_any():
    assert pg_setup.dollar_quote(" BEGIN NULL; END ") == f"{DD} BEGIN NULL; END {DD}"


def _canary_script(text):
    """A DO block whose body carries `text` only inside a quoted literal, the way a generated
    statement carries a name."""
    literal = "'" + text.replace("'", "''") + "'"
    return f"DO {pg_setup.dollar_quote(f' BEGIN RAISE NOTICE %, {literal}; END ')};".replace(
        "NOTICE %,", "NOTICE '%',"
    )


@pytest.mark.postgres
@pytest.mark.parametrize("text", HOSTILE_TEXTS)
def test_hostile_text_in_a_do_body_runs_nothing_else(private_pg_database, text):
    con = admin(private_pg_database)
    try:
        run(con, "CREATE TABLE public.canary(id int)")
        run(con, _canary_script(text))
        with con.cursor() as cur:
            cur.execute("SELECT to_regclass('public.canary') IS NOT NULL")
            assert cur.fetchone()[0]
    finally:
        con.close()


@pytest.mark.postgres
@pytest.mark.parametrize("text", HOSTILE_TEXTS)
def test_hostile_text_in_a_do_body_through_real_psql(private_pg_database, text):
    """The same through psql's own statement splitter, as a DBA runs the lines."""
    import shutil
    import subprocess

    psql = shutil.which("psql")
    if psql is None:
        pytest.skip("no psql on this host")
    con = admin(private_pg_database)
    try:
        run(con, "CREATE TABLE public.canary(id int)")
        subprocess.run(
            [psql, "-X", "-v", "ON_ERROR_STOP=1", private_pg_database],
            input=_canary_script(text) + "\n",
            text=True,
            check=True,
            capture_output=True,
        )
        with con.cursor() as cur:
            cur.execute("SELECT to_regclass('public.canary') IS NOT NULL")
            assert cur.fetchone()[0]
    finally:
        con.close()


@pytest.mark.parametrize("source", HOSTILE_TEXTS + ["Shop", "1shop"])
def test_the_heartbeat_block_refuses_a_source_id_that_isnt_an_identifier(source):
    with pytest.raises(ValueError):
        pg_setup.heartbeat_statement("public.md_cdc_heartbeat", source, None)


def test_the_heartbeat_block_for_an_identifier_is_one_dollar_quoted_do():
    statement = pg_setup.heartbeat_statement("public.md_cdc_heartbeat", "shop", "md_cdc_shop_pub")
    assert statement.startswith(f"DO {DD} ") and statement.endswith(f"END {DD};")
    assert statement.count(DD) == 2
