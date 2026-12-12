"""Row-level security (RLS) on captured tables.

PostgreSQL filters a read through a table's RLS policies without an error: a role
under a policy that shows it nothing reads an empty table. A backfill (or preflight's
emptiness check) that read that way would publish a partial mirror. Changes are
captured from the WAL, which RLS doesn't filter, so only reads of table data matter.

Two ways a table is fully readable by the connecting role:

- **Exempt:** RLS doesn't apply to the role (`row_security_active` is false: RLS off,
  BYPASSRLS, a superuser, or the owner, by membership too, without FORCE). Every source
  connection sets `row_security = off` (pg_connect.connection_options), so PostgreSQL
  itself fails any read that RLS would filter instead of returning part of a table.
- **Policy path:** a permissive SELECT or ALL policy whose USING is exactly `true`,
  naming the role itself (not PUBLIC, not a group), and no restrictive SELECT or ALL
  policy that applies to the role (PUBLIC, the role, or any role it is a member of).
  Such a table is read only by `guarded_read`: under an ACCESS SHARE lock, which holds
  off every policy and RLS change on the table until commit, with the role's state
  checked before and after the read, and `row_security = on` for that transaction only.

Anything else is refused. Catalog reads by SQL see the transaction's snapshot (an
imported REPEATABLE READ snapshot is older than the lock), so a caller in such a
transaction passes a separate autocommit connection to run the checks on.
"""

from contextlib import contextmanager
from dataclasses import dataclass

import psycopg2.errors
from psycopg2 import sql

from cdc_flight.sources.postgres.connect import GUARD_OPTION, query  # noqa: F401 (GUARD_OPTION re-exported)

SELECTING = "p.polcmd IN ('r','*')"  # SELECT and ALL policies govern what a read sees

STATE = (
    "SELECT row_security_active(c.oid),c.relforcerowsecurity,"
    "pg_has_role(c.relowner,'USAGE'),current_user::text,"
    # The read-all policies: permissive, USING exactly true, naming the role itself.
    "(SELECT array_agg(ARRAY[p.oid::text,p.polroles::text,pg_get_expr(p.polqual,p.polrelid)] "
    "ORDER BY p.oid) FROM pg_policy p WHERE p.polrelid=c.oid AND p.polpermissive AND "
    f"{SELECTING} AND (SELECT oid FROM pg_roles WHERE rolname=current_user)=ANY(p.polroles) "
    "AND pg_get_expr(p.polqual,p.polrelid)='true'),"
    # The restrictive policies that apply: PUBLIC, or any role the role is a member of
    # (MEMBER counts NOINHERIT memberships too, so it errs on the safe side).
    "(SELECT array_agg(p.polname::text ORDER BY p.polname) FROM pg_policy p "
    f"WHERE p.polrelid=c.oid AND NOT p.polpermissive AND {SELECTING} AND (0=ANY(p.polroles) "
    "OR EXISTS(SELECT 1 FROM unnest(p.polroles) r WHERE r<>0 AND pg_has_role(r,'MEMBER')))),"
    # The role's membership in every role a restrictive policy names: pg_has_role reads
    # the current state in any isolation level, so a GRANT or REVOKE shows up here.
    "(SELECT array_agg(ARRAY[r::text,pg_has_role(r,'MEMBER')::text] ORDER BY r) FROM "
    "(SELECT DISTINCT unnest(p.polroles) r FROM pg_policy p WHERE p.polrelid=c.oid "
    f"AND NOT p.polpermissive AND {SELECTING}) x WHERE r<>0) "
    "FROM pg_class c WHERE c.oid=%s"
)


@dataclass(frozen=True)
class State:
    """One relation's RLS state for the connecting role. Equal states (the fingerprint)
    mean the same rows are visible."""

    active: bool  # RLS applies to the role (row_security_active)
    forced: bool
    owner: bool
    role: str
    read_all: tuple  # the qualifying permissive policies: (oid, roles, qual)
    restrictive: tuple  # names of the restrictive policies that apply to the role
    members: tuple  # (role oid, member) for each role a restrictive policy names

    @property
    def policy_path(self):
        return self.active and bool(self.read_all) and not self.restrictive

    @property
    def readable(self):
        return not self.active or self.policy_path


def state(con, oid):
    """The relation's State, or None if it no longer exists."""
    rows = query(con, STATE, [oid])
    if not rows:
        return None
    active, forced, owner, role, read_all, restrictive, members = rows[0]
    return State(
        bool(active),
        bool(forced),
        bool(owner),
        role,
        tuple(tuple(p) for p in read_all or ()),
        tuple(restrictive or ()),
        tuple(tuple(m) for m in members or ()),
    )


def _quote(name):
    """An identifier as the owner would type it (preflight.sql_name's rule)."""
    plain = name.isascii() and name.isidentifier() and name == name.lower()
    return name if plain else '"' + name.replace('"', '""') + '"'


def _table(name):
    schema, _, table = name.partition(".")
    return f"{_quote(schema)}.{_quote(table)}"


SETUP = "docs/setup-manual.md, Row-level security"


def refusal(name, current, *, named=True):
    """Why `name` can't be read in full by the connecting role, or None. `named=False`
    leaves out the leading "<name>: " for a caller that names the table itself."""
    why = _refusal(name, current)
    return why if why is None or named else why.removeprefix(f"{name}: ")


def _refusal(name, current):
    if current is None or current.readable:
        return None
    role, table = _quote(current.role), _table(name)
    read_all = f"CREATE POLICY cdc_read ON {table} FOR SELECT TO {role} USING (true);"
    if current.restrictive:
        policy = _quote(current.restrictive[0])
        return (
            f"{name}: the restrictive row-level security policy {policy} applies to {role}, "
            "the role this Flight connects as, so a backfill would copy only some rows; ask the "
            f"table's owner (the DBA) to exclude {role} from it (ALTER POLICY {policy} ON "
            f"{table} TO ...), or give {role} BYPASSRLS ({SETUP})"
        )
    if current.forced and current.owner:
        return (
            f"{name}: row-level security is forced on it (FORCE ROW LEVEL SECURITY), so it "
            f"applies to its owner {role}, the role this Flight connects as, and a backfill "
            "would copy only the rows its policies show; ask the DBA to run: "
            f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY; or give {role} a policy that "
            f"reads every row: {read_all} ({SETUP})"
        )
    return (
        f"{name}: row-level security is on and applies to {role}, the role this Flight "
        "connects as, so a backfill would copy only the rows its policies show; ask the "
        f"table's owner (the DBA) to give {role} a policy that reads every row, with no "
        f"restrictive policy that applies to it: {read_all} or give {role} BYPASSRLS ({SETUP})"
    )


def heartbeat_refusal(name, current):
    """The heartbeat is written and read under row_security=off, so RLS must not apply to
    the role on it at all (a read-all policy isn't enough for its writes)."""
    if current is None or not current.active:
        return None
    table, role = _table(name), _quote(current.role)
    fix = (
        f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY;"
        if current.forced and current.owner
        else f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY;"
    )
    return (
        f"the heartbeat table {name} has row-level security that applies to {role}, the role "
        f"this Flight connects as, so its writes and reads fail; ask the DBA to run: {fix}"
    )


def report(name, current):
    """Re-preflight's warning for a captured table that is no longer fully readable:
    its changes still apply (the WAL isn't filtered); a resync is refused."""
    return (
        f"{name}: row-level security applies to {_quote(current.role)}; changes are still "
        f"captured, but a resync will be refused until it can read every row ({SETUP})"
    )


def changed(name, role):
    return (
        f"{name}: row-level security on it, or {_quote(role)}'s roles, changed during the read; "
        "the backfill stopped rather than copy only some rows. Run preflight to see what changed."
    )


def stopped(name):
    """A read that row_security=off refused. Only an exempt read can get there (the
    policy path reads with row_security on): RLS began to apply after the read was
    qualified as exempt."""
    return (
        f"{name}: row-level security now applies to the role this Flight connects as; the "
        "backfill stopped rather than copy only some rows (preflight's message says how to "
        "fix it)"
    )


class Refused(Exception):
    """The relation can't be read in full now; the message is the owner-facing text."""


@contextmanager
def guarded_read(con, check, oid, schema, name):
    """Wrap one read in `con`'s open transaction. `check` runs the catalog checks: `con`
    itself under READ COMMITTED, or a separate autocommit connection to the same server
    when `con` holds an older snapshot. Exempt: nothing to do (row_security=off fails a
    filtered read). Policy path: lock, check, `row_security = on` for this transaction,
    the read, check again; a different state raises Refused before the caller commits
    anything it read. Raises Refused for a relation that isn't readable."""
    qualified = f"{schema}.{name}"
    if check is con:
        # The checks must see the catalogs as of each statement: under REPEATABLE READ
        # (a DBA may make it the role's or database's default) a policy committed between
        # the first check and the lock would be invisible to both checks while the
        # planner applies it. Callers set READ COMMITTED on the transaction.
        isolation = query(con, "SHOW transaction_isolation")[0][0]
        if isolation != "read committed":
            raise RuntimeError(f"guarded_read on one connection needs read committed ({isolation})")
    first = state(check, oid)
    if first is None:
        raise Refused(f"{qualified}: the source table no longer exists")
    if not first.active:
        yield
        return
    if not first.policy_path:
        raise Refused(refusal(qualified, first))
    query(
        con,
        sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(sql.Identifier(schema, name)),
    )
    before = state(check, oid)
    if before is None or not before.policy_path:
        raise Refused(refusal(qualified, before) or changed(qualified, first.role))
    query(con, "SET LOCAL row_security = on")
    yield
    if state(check, oid) != before:
        raise Refused(changed(qualified, before.role))


def filtered(exc, check, oid):
    """True when `exc` is the error `row_security = off` raises on a read RLS would
    filter: SQLSTATE 42501 (never the message text, which lc_messages localizes) and the
    relation, re-read on `check` (a usable connection: not the failed transaction), is
    no longer fully readable. A lost SELECT grant is also 42501: that stays as it was."""
    if not isinstance(exc, psycopg2.errors.InsufficientPrivilege):
        return False
    current = state(check, oid)
    if not check.autocommit:
        check.rollback()
    return current is not None and not current.readable
