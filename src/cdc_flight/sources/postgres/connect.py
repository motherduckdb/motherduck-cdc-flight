"""preflight's connection layer (re-exported), shipped alone by backfill."""

import psycopg2
from psycopg2.extensions import parse_dsn
from psycopg2.extras import LogicalReplicationConnection

from cdc_flight.sources.postgres import ca as pg_ca
from cdc_flight.sources.postgres import ssh_tunnel
from cdc_flight.sources.postgres.text_settings import connection_settings

# Every source connection's default: a read that row-level security would filter fails
# (row_security.py; only its guarded_read opts in, per transaction).
GUARD_OPTION = "-c row_security=off"

# TCP keepalives on every connection, both ends: libpq's (the Flight's socket) and the server's
# (its socket, which through a tunnel is the bastion's leg). A connection left idle, such as
# ingest's regular session during a long stream, keeps its flow alive through middleboxes that
# drop idle flows, and a dead peer is noticed in about a minute. Forced: a DSN can't loosen them.
KEEPALIVE = "-c tcp_keepalives_idle=30 -c tcp_keepalives_interval=10 -c tcp_keepalives_count=3"
LIBPQ_KEEPALIVES = dict(
    keepalives="1", keepalives_idle="30", keepalives_interval="10", keepalives_count="3"
)


from cdc_flight.core.errors import PreflightError  # noqa: E402,F401 (re-exported)


def query(con, statement, params=None):
    with con.cursor() as cur:
        cur.execute(statement, params)
        return cur.fetchall() if cur.description else []


def connection_options(config):
    """Every client's connection parameters, ingest's stream included. A --pg-ca Flight
    forces verify-full against its baked roots (explicit keywords beat PGSSLMODE etc.)."""
    options = parse_dsn(config.dsn)
    options.setdefault("connect_timeout", "10")
    options["options"] = connection_settings(config, options.get("options", ""))
    # After the DSN's own options, so a later -c wins over the DSN's.
    options["options"] = f"{options['options']} {KEEPALIVE}"
    options.update(LIBPQ_KEEPALIVES)
    # Last, so a DSN can't turn it back on.
    options["options"] = f"{options['options']} {GUARD_OPTION}"
    if pg_ca.baked():
        options["sslmode"] = "verify-full"
        options["sslrootcert"] = pg_ca.ca_file()
        # libpq's default floor since PostgreSQL 13; forced so a DSN can't lower it.
        options["ssl_min_protocol_version"] = "TLSv1.2"
    else:
        options.setdefault("sslmode", "disable" if config.allow_local else "require")
    if ssh_tunnel.baked():
        # A baked tunnel (ssh_tunnel.py): libpq connects to the local forward; `host` stays,
        # so verify-full checks the database's own name and sends it as SNI.
        host, port = ssh_tunnel.check_target(options, config.allow_local)
        options["hostaddr"] = "127.0.0.1"
        options["port"] = str(ssh_tunnel.local_port(host, port))
    pg_ca.note_options(options, via="ssh" if ssh_tunnel.baked() else None)
    return options


# Every regular connection's statement bound; epoch restores it after a longer wait.
STATEMENT_TIMEOUT = "30s"


def connect(config, *, replication=False):
    options = connection_options(config)
    refused = ssh_tunnel.refusals()
    try:
        if replication:
            con = psycopg2.connect(**options, connection_factory=LogicalReplicationConnection)
        else:
            con = psycopg2.connect(**options)
    except psycopg2.OperationalError:
        # Through a tunnel, a forward the bastion refused reaches libpq as a closed
        # connection: say it was the bastion (E4), not the database.
        error = ssh_tunnel.forward_refused(refused)
        if error is not None:
            raise error from None
        raise
    if replication:
        pg_ca.note_in_use(con.info.ssl_in_use)
        return con
    pg_ca.note_in_use(con.info.ssl_in_use)
    con.autocommit = True
    query(con, f"SET statement_timeout='{STATEMENT_TIMEOUT}'")
    return con


def catalog_key(con, oid):
    """The replica identity index's columns, else the primary key's."""
    rows = query(
        con,
        "SELECT array_agg(a.attname ORDER BY k.ord) FROM pg_index i "
        "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord) "
        "JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
        "WHERE i.indrelid=%s AND (i.indisreplident OR i.indisprimary) "
        "AND k.ord<=i.indnkeyatts GROUP BY i.indexrelid,i.indisreplident "
        "ORDER BY i.indisreplident DESC LIMIT 1",
        [oid],
    )
    return list(rows[0][0]) if rows else None


def check_formats(show):
    """pgoutput text values use these session formats. Apply casts expect ISO dates,
    hex bytea and round-trip floats, and never guess another style."""
    if not show("DateStyle").upper().startswith("ISO"):
        raise PreflightError("DateStyle must use ISO output for the replication role")
    if show("bytea_output") != "hex":
        raise PreflightError("bytea_output must be hex for the replication role")
    if int(show("extra_float_digits")) < 1:
        raise PreflightError("extra_float_digits must be at least 1 for exact float output")


def is_aurora(con):
    """Whether `con` is on Aurora PostgreSQL (its aurora_version() function exists), from
    the server, never the hostname. Shared by preflight's Aurora checks."""
    return bool(query(con, "SELECT to_regproc('aurora_version') IS NOT NULL")[0][0])
