"""Row-level security on captured tables (row_security.py), against PostgreSQL.

Each test gets a schema and roles of its own. The CDC role is a NOLOGIN role entered
with `-c role=...` on the test superuser's DSN, so RLS applies as it would to a real
replication role (the checks use current_user)."""

import uuid

import psycopg2
import psycopg2.errors
import pytest
from psycopg2.extensions import make_dsn
from test_format2_protocol import config

from cdc_flight.sources.postgres import preflight, row_security
from cdc_flight.sources.postgres.connect import connect, query

pytestmark = pytest.mark.postgres


class Env:
    def __init__(self, dsn):
        self.dsn = dsn
        self.tag = uuid.uuid4().hex[:10]
        self.schema = f"rls_{self.tag}"
        self.role = f"cdc_rls_{self.tag}"
        self.group = f"grp_rls_{self.tag}"
        self.admin = psycopg2.connect(dsn)
        self.admin.autocommit = True
        self.sql(f"CREATE SCHEMA {self.schema}")
        self.sql(f"CREATE ROLE {self.role} NOLOGIN")
        self.sql(f"CREATE ROLE {self.group} NOLOGIN")
        self.sql(f"GRANT USAGE ON SCHEMA {self.schema} TO {self.role}")

    def sql(self, statement, params=None):
        return query(self.admin, statement, params)

    def table(self, name, rows=10, *, key="int"):
        t = f"{self.schema}.{name}"
        value = {"int": "i", "text": "lpad(i::text,8,'0')", "uuid": "md5(i::text)::uuid"}[key]
        self.sql(f"CREATE TABLE {t} (id {key} PRIMARY KEY, v int)")
        self.sql(f"INSERT INTO {t} SELECT {value},i FROM generate_series(1,{rows}) i")
        self.sql(f"GRANT SELECT ON {t} TO {self.role}")
        return t

    def oid(self, t):
        return self.sql("SELECT %s::regclass::oid", [t])[0][0]

    def cfg(self):
        return config(dsn=make_dsn(self.dsn, options=f"-c role={self.role}"), allow_local=True)

    def connect(self):
        """A source connection as the CDC role, built as every Flight builds one."""
        return connect(self.cfg())

    def state(self, t):
        con = self.connect()
        try:
            return row_security.state(con, self.oid(t))
        finally:
            con.close()

    def close(self):
        self.sql(f"DROP SCHEMA {self.schema} CASCADE")
        for role in (self.role, self.group):
            self.sql(f"DROP OWNED BY {role}")
            self.sql(f"DROP ROLE {role}")
        self.admin.close()


@pytest.fixture
def env(pg_dsn):
    e = Env(pg_dsn)
    try:
        yield e
    finally:
        e.close()


def read_all(e, t):
    return f"CREATE POLICY read_all ON {t} FOR SELECT TO {e.role} USING (true)"


def test_every_source_connection_reads_with_row_security_off(env):
    con = env.connect()
    try:
        assert query(con, "SHOW row_security")[0][0] == "off"
    finally:
        con.close()
    # A DSN can't turn it back on: the guard comes after DSN options.
    cfg = config(dsn=make_dsn(env.dsn, options="-c row_security=on"), allow_local=True)
    con = connect(cfg)
    try:
        assert query(con, "SHOW row_security")[0][0] == "off"
    finally:
        con.close()


def test_without_rls_or_policy_states(env):
    plain = env.table("plain")
    assert env.state(plain).readable and not env.state(plain).active
    t = env.table("nopolicy")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    current = env.state(t)
    assert current.active and not current.readable
    text = row_security.refusal(t, current)
    assert f"CREATE POLICY cdc_read ON {t} FOR SELECT TO {env.role} USING (true);" in text
    assert "BYPASSRLS" in text


def test_read_all_policy_naming_the_role_qualifies(env):
    t = env.table("readall")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    assert env.state(t).policy_path
    # FOR ALL counts too.
    u = env.table("forall")
    env.sql(f"ALTER TABLE {u} ENABLE ROW LEVEL SECURITY")
    env.sql(f"CREATE POLICY p ON {u} FOR ALL TO {env.role} USING (true)")
    assert env.state(u).policy_path


@pytest.mark.parametrize(
    "policy",
    [
        "FOR SELECT USING (true)",  # PUBLIC
        "FOR SELECT TO {group} USING (true)",  # a group the role is in
        "FOR SELECT TO {role} USING (1=1)",  # not the literal true
        "FOR INSERT TO {role} WITH CHECK (true)",  # no USING: polqual is NULL
        "FOR SELECT TO {role} USING (v > 5)",
    ],
)
def test_policies_that_do_not_qualify(env, policy):
    t = env.table("nq")
    env.sql(f"GRANT {env.group} TO {env.role}")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(f"CREATE POLICY p ON {t} " + policy.format(group=env.group, role=env.role))
    assert not env.state(t).readable


@pytest.mark.parametrize("to", ["PUBLIC", "{role}", "{group}"])
def test_a_restrictive_policy_that_applies_refuses(env, to):
    t = env.table("restr")
    env.sql(f"GRANT {env.group} TO {env.role}")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    env.sql(
        f"CREATE POLICY half ON {t} AS RESTRICTIVE FOR SELECT TO "
        + to.format(role=env.role, group=env.group)
        + " USING (v > 5)"
    )
    current = env.state(t)
    assert not current.readable and current.restrictive == ("half",)
    text = row_security.refusal(t, current)
    assert "restrictive row-level security policy half applies" in text
    assert f"ALTER POLICY half ON {t} TO ..." in text


def test_a_restrictive_policy_for_another_role_does_not_refuse(env):
    t = env.table("other")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    env.sql(f"CREATE POLICY half ON {t} AS RESTRICTIVE FOR SELECT TO {env.group} USING (v > 5)")
    assert env.state(t).policy_path


def test_owner_and_bypassrls_are_exempt_force_is_not(env):
    t = env.table("owned")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(f"ALTER TABLE {t} OWNER TO {env.role}")
    assert env.state(t).readable and not env.state(t).active
    env.sql(f"ALTER TABLE {t} FORCE ROW LEVEL SECURITY")
    current = env.state(t)
    assert not current.readable and current.forced and current.owner
    assert "NO FORCE ROW LEVEL SECURITY" in row_security.refusal(t, current)
    env.sql(f"ALTER ROLE {env.role} BYPASSRLS")
    assert not env.state(t).active


def test_ownership_counts_membership_of_the_owner_role(env):
    t = env.table("grpowned")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(f"ALTER TABLE {t} OWNER TO {env.group}")
    env.sql(f"GRANT {env.group} TO {env.role}")
    assert not env.state(t).active  # PostgreSQL's own rule: has_privs_of_role
    env.sql(f"ALTER TABLE {t} FORCE ROW LEVEL SECURITY")
    current = env.state(t)
    assert current.owner and "forced" in row_security.refusal(t, current)


def test_partitioned_parent_policies_decide(env):
    p = f"{env.schema}.parted"
    env.sql(f"CREATE TABLE {p} (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
    env.sql(f"CREATE TABLE {p}_a PARTITION OF {p} FOR VALUES FROM (0) TO (100)")
    env.sql(f"INSERT INTO {p} SELECT i,i FROM generate_series(1,10) i")
    env.sql(f"GRANT SELECT ON {p} TO {env.role}")
    # A leaf's own RLS doesn't apply to a read through the parent.
    env.sql(f"ALTER TABLE {p}_a ENABLE ROW LEVEL SECURITY")
    assert env.state(p).readable
    con = env.connect()
    try:
        assert query(con, f"SELECT count(*) FROM {p}")[0][0] == 10
    finally:
        con.close()
    env.sql(f"ALTER TABLE {p} ENABLE ROW LEVEL SECURITY")
    assert not env.state(p).readable


def test_a_read_outside_guarded_read_fails_on_a_policy_path_table(env):
    """R3-M1: row_security=off is the default, so only guarded_read opts in."""
    t = env.table("outside")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    con = env.connect()
    try:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege) as raised:
            query(con, f"SELECT count(*) FROM {t}")
        assert raised.value.pgcode == "42501"
        # The table is readable through guarded_read, so this isn't a "now applies" stop:
        # a read that skipped the guard is a bug, re-raised as it is.
        assert not row_security.filtered(raised.value, con, env.oid(t))
        env.sql(f"DROP POLICY read_all ON {t}")
        assert row_security.filtered(raised.value, con, env.oid(t))
        # row_security_active is the role's state whatever the GUC (N4).
        assert query(con, "SELECT row_security_active(%s)", [env.oid(t)])[0][0] is True
    finally:
        con.close()


def guarded_count(env, t, *, check=None, during=None):
    con = env.connect()
    con.autocommit = False
    other = env.connect() if check == "other" else None
    try:
        with con:
            with row_security.guarded_read(con, other or con, env.oid(t), *t.split(".")):
                count = query(con, f"SELECT count(*) FROM {t}")[0][0]
                if during:
                    during()
        return count
    finally:
        con.close()
        if other:
            other.close()


def test_guarded_read_reads_every_row_on_both_paths(env):
    t = env.table("both", rows=10)
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    env.sql(f"CREATE POLICY few ON {t} FOR SELECT TO {env.group} USING (v < 3)")
    assert guarded_count(env, t) == 10
    plain = env.table("plain2", rows=7)
    assert guarded_count(env, plain) == 7
    nopolicy = env.table("np")
    env.sql(f"ALTER TABLE {nopolicy} ENABLE ROW LEVEL SECURITY")
    with pytest.raises(row_security.Refused):
        guarded_count(env, nopolicy)


def test_policy_and_rls_changes_wait_for_a_guarded_read(env):
    t = env.table("locked")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    blocked = []

    def during():
        env.sql("SET lock_timeout='200ms'")
        try:
            for statement in (
                f"CREATE POLICY p2 ON {t} AS RESTRICTIVE FOR SELECT USING (v > 5)",
                f"DROP POLICY read_all ON {t}",
                f"ALTER TABLE {t} FORCE ROW LEVEL SECURITY",
                f"ALTER TABLE {t} DISABLE ROW LEVEL SECURITY",
                f"ALTER TABLE {t} OWNER TO {env.group}",
            ):
                try:
                    env.sql(statement)
                except psycopg2.errors.LockNotAvailable:
                    blocked.append(statement)
        finally:
            env.sql("RESET lock_timeout")

    assert guarded_count(env, t, during=during) == 10
    assert len(blocked) == 5


@pytest.mark.parametrize("check", ["same", "other"])
def test_a_membership_change_during_the_read_fails_it(env, check):
    t = env.table("member")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    env.sql(f"CREATE POLICY half ON {t} AS RESTRICTIVE FOR SELECT TO {env.group} USING (v > 5)")
    with pytest.raises(row_security.Refused) as raised:
        guarded_count(
            env, t, check=check, during=lambda: env.sql(f"GRANT {env.group} TO {env.role}")
        )
    assert "changed during the read" in str(raised.value)


def test_repeatable_read_catalog_visibility(env):
    """Why the append copy's checks run on another connection: under REPEATABLE READ,
    pg_has_role sees a GRANT made after the snapshot; SQL reads of pg_auth_members and
    pg_policy don't."""
    t = env.table("rr")
    con = env.connect()
    con.set_session(isolation_level="REPEATABLE READ", autocommit=False)
    try:
        query(con, "SELECT 1 FROM pg_class LIMIT 1")  # the snapshot
        env.sql(f"GRANT {env.group} TO {env.role}")
        env.sql(f"CREATE POLICY later ON {t} FOR SELECT USING (true)")
        assert query(con, "SELECT pg_has_role(%s,'MEMBER')", [env.group])[0][0] is True
        assert (
            query(
                con,
                "SELECT count(*) FROM pg_auth_members m JOIN pg_roles g ON g.oid=m.roleid "
                "WHERE g.rolname=%s",
                [env.group],
            )[0][0]
            == 0
        )
        assert (
            query(con, "SELECT count(*) FROM pg_policy WHERE polrelid=%s", [env.oid(t)])[0][0] == 0
        )
    finally:
        con.rollback()
        con.close()


@pytest.mark.parametrize("key", ["int", "text", "uuid"])
def test_policy_path_chunks_keep_their_index_scan(env, key):
    """R4: a policy-path chunk read plans like an exempt one (an index scan), so a
    keyset scan stays linear."""
    t = env.table("ix", rows=20000, key=key)
    # The aliases are the backfill's own (an output column named id would capture ORDER BY).
    env.sql(f"ANALYZE {t}")
    statement = f"EXPLAIN SELECT id::text AS c0,v::text AS c1 FROM {t} WHERE ROW(id) > ROW(%s::{key}) ORDER BY id LIMIT 1000"
    first = {"int": "100", "text": "00000100", "uuid": "00000000-0000-0000-0000-000000000000"}[key]
    exempt = [r[0] for r in env.sql(statement, [first])]
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    con = env.connect()
    con.autocommit = False
    try:
        with con:
            with row_security.guarded_read(con, con, env.oid(t), *t.split(".")):
                plan = [r[0] for r in query(con, statement, [first])]
    finally:
        con.close()
    assert any("Index" in line for line in plan), plan
    assert plan[0].split("(")[0] == exempt[0].split("(")[0]


def test_registration_emptiness_is_read_as_the_backfill_reads(env):
    con = env.connect()
    try:

        def empty(t):
            schema, name = t.split(".")
            return preflight.observed_empty(con, dict(oid=env.oid(t), schema=schema, name=name))

        hidden = env.table("hidden", rows=5)
        env.sql(f"ALTER TABLE {hidden} ENABLE ROW LEVEL SECURITY")
        assert empty(hidden) is False  # unreadable: never "empty" (it read as empty before)
        open_ = env.table("open", rows=0)
        assert empty(open_) is True
        via = env.table("via", rows=0)
        env.sql(f"ALTER TABLE {via} ENABLE ROW LEVEL SECURITY")
        env.sql(read_all(env, via))
        assert empty(via) is True
        env.sql(f"INSERT INTO {via} VALUES (1,1)")
        assert empty(via) is False
        assert query(con, "SELECT 1")[0][0] == 1  # no transaction left open
    finally:
        con.close()


def test_validators_refuse_new_tables_and_report_captured_ones(env):
    t = env.table("val")
    env.sql(f"ALTER TABLE {t} REPLICA IDENTITY FULL")
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    con = env.connect()
    try:
        found = preflight.resolve(con, *t.split("."))
        with pytest.raises(preflight.TableInvalid) as raised:
            preflight.validate_table(con, t, found)
        assert raised.value.reason == "row_security"
        managed = preflight.validate_table(con, t, found, managed=True)
        assert "changes are still captured" in managed["row_security"]
        k = env.table("keyless")
        query(env.admin, f"ALTER TABLE {k} DROP CONSTRAINT keyless_pkey")
        env.sql(f"ALTER TABLE {k} REPLICA IDENTITY FULL")
        env.sql(f"ALTER TABLE {k} ENABLE ROW LEVEL SECURITY")
        found = preflight.resolve(con, *k.split("."))
        with pytest.raises(preflight.TableInvalid) as raised:
            preflight.validate_append(con, k, found)
        assert raised.value.reason == "row_security"
        assert "row_security" in preflight.validate_append(con, k, found, managed=True)
        env.sql(read_all(env, t))
        assert "row_security" not in preflight.validate_table(
            con, t, preflight.resolve(con, *t.split("."))
        )
    finally:
        con.close()


def test_logical_decoding_carries_what_policies_hide(private_pg_database):
    """Changes come from the WAL, which RLS doesn't filter."""
    e = Env(private_pg_database)
    slot = f"rls_{e.tag}"
    try:
        t = e.table("wal", rows=0)
        e.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
        e.sql(f"ALTER ROLE {e.role} REPLICATION")
        e.sql("SELECT pg_create_logical_replication_slot(%s,'test_decoding')", [slot])
        e.sql(f"INSERT INTO {t} VALUES (1,1),(2,2)")
        con = e.connect()  # the CDC role, under the policy-less RLS that hides every row
        try:
            assert query(con, "SELECT row_security_active(%s)", [e.oid(t)])[0][0] is True
            changes = query(
                con, "SELECT data FROM pg_logical_slot_peek_changes(%s,NULL,NULL)", [slot]
            )
        finally:
            con.close()
        inserts = [c for (c,) in changes if c.startswith(f"table {t}: INSERT")]
        assert len(inserts) == 2
    finally:
        e.sql("SELECT pg_drop_replication_slot(%s)", [slot])
        e.close()


def test_a_lost_select_grant_is_not_read_as_row_security(env):
    t = env.table("nogrant")
    env.sql(f"REVOKE SELECT ON {t} FROM {env.role}")
    con = env.connect()
    try:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege) as raised:
            query(con, f"SELECT count(*) FROM {t}")
        assert not row_security.filtered(raised.value, con, env.oid(t))
    finally:
        con.close()


def test_guarded_read_on_one_connection_requires_read_committed(env):
    t = env.table("iso")
    con = env.connect()
    con.set_session(isolation_level="REPEATABLE READ", autocommit=False)
    try:
        with pytest.raises(RuntimeError, match="read committed"):
            with row_security.guarded_read(con, con, env.oid(t), *t.split(".")):
                pass
    finally:
        con.rollback()
        con.close()


def test_the_heartbeat_must_be_outside_row_security(env):
    t = env.table("pulse")
    assert row_security.heartbeat_refusal(t, env.state(t)) is None
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))  # a read-all policy isn't enough for its writes
    assert f"ALTER TABLE {t} DISABLE ROW LEVEL SECURITY;" in row_security.heartbeat_refusal(
        t, env.state(t)
    )
    env.sql(f"ALTER TABLE {t} OWNER TO {env.role}")
    assert row_security.heartbeat_refusal(t, env.state(t)) is None
    env.sql(f"ALTER TABLE {t} FORCE ROW LEVEL SECURITY")
    assert "NO FORCE ROW LEVEL SECURITY" in row_security.heartbeat_refusal(t, env.state(t))


def test_registration_emptiness_is_read_committed_under_a_repeatable_read_default(env):
    """observed_empty begins READ COMMITTED whatever the session default, so its checks
    (on the same connection) and the read see the same catalogs."""
    t = env.table("rrempty", rows=0)
    env.sql(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
    env.sql(read_all(env, t))
    con = env.connect()
    try:
        query(con, "SET default_transaction_isolation = 'repeatable read'")
        schema, name = t.split(".")
        assert preflight.observed_empty(con, dict(oid=env.oid(t), schema=schema, name=name))
    finally:
        con.close()
