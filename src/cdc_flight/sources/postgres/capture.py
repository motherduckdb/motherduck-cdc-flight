"""The PostgreSQL capture object: the logical replication slot (dev-docs/sources.md, capability
modules). Every new slot is created here, and the epoch path drops slots here, so a change to how a
slot is made (for example a trial decode before first use) has one place to go. Moved from preflight,
epoch and standby in R5c of the 0.4.0 refactor; the statements are unchanged, and each caller keeps
its own timeout and error handling around the call.
"""

from cdc_flight.pg_connect import query


def create_slot(con, name):
    """Create logical slot `name` with pgoutput on `con`, inside whatever statement_timeout
    the caller set. psycopg2 errors propagate (QueryCanceled, DuplicateObject, ...)."""
    query(con, "SELECT * FROM pg_create_logical_replication_slot(%s,'pgoutput')", [name])


def drop_slot(con, name):
    """Drop slot `name`. The caller checks it's ours and inactive first."""
    query(con, "SELECT pg_drop_replication_slot(%s)", [name])
