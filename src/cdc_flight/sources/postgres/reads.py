"""The source reads a backfill makes (the backfill seam's B2; dev-docs/sources.md): its checked
sessions, a table's facts (relation, published columns, key, row security) and a primary's current
position. Each is the statement backfill ran itself before, in the same order.

A capability module apart from session and catalog, which import preflight: through this one a
backfill reaches no slot creation or other preflight write (the authority registry pins each
command's reach).
"""

from cdc_flight.core.adapter import Position
from cdc_flight.sources.postgres import row_security
from cdc_flight.sources.postgres.connect import catalog_key, check_formats, connect, query
from cdc_flight.sources.postgres.positions import PRIMARY, current_sql


def connect_checked(config):
    """A regular connection whose value formats are checked (connect.check_formats)."""
    con = connect(config)
    check_formats(lambda name: query(con, "SHOW " + name)[0][0])
    return con


def connect_snapshot(config):
    """A checked connection for chunk reads, which need a transaction for a server-side
    cursor and their own statement timeout: autocommit off."""
    con = connect_checked(config)
    con.autocommit = False
    return con


def relation(session, relation_id):
    """[(schema, name)] of the relation with this id, or [] once it's gone."""
    return query(
        session,
        "SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n "
        "ON n.oid=c.relnamespace WHERE c.oid=%s",
        [relation_id],
    )


def columns(session, relation_id):
    """The published columns (pgoutput's set: not dropped, not generated), in order:
    [(name, type oid, typmod, type text)]."""
    return query(
        session,
        "SELECT attname,atttypid,atttypmod,format_type(atttypid,atttypmod) FROM pg_attribute "
        "WHERE attrelid=%s AND attnum>0 AND NOT attisdropped AND attgenerated='' "
        "ORDER BY attnum",
        [relation_id],
    )


def key(session, relation_id):
    """The replica identity index's columns, else the primary key's (a list), or None."""
    return catalog_key(session, relation_id)


def row_security_refusal(session, table, relation_id, *, named=True):
    """Why row-level security keeps the role from reading the whole table, or None
    (row_security.py)."""
    return row_security.refusal(table, row_security.state(session, relation_id), named=named)


def primary_position(session):
    """A primary's current position (backfill's B, before its marker)."""
    return Position(int(query(session, current_sql(PRIMARY))[0][0]))


def identify(config):
    """IDENTIFY_SYSTEM's (system id, timeline), on a replication connection of its own."""
    repl = connect(config, replication=True)
    try:
        with repl.cursor() as cur:
            cur.execute("IDENTIFY_SYSTEM")
            system_id, timeline = cur.fetchone()[:2]
    finally:
        repl.close()
    return system_id, timeline
