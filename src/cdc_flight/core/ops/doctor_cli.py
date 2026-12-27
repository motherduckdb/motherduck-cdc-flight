"""`cdc-flight-doctor`: one source's state from MotherDuck, read only (doctor.py), run outside
a Flight (no Flight command imports this module) with the owner's token.

    cdc-flight-doctor --source ID [--database DB] [--ops-database DB] [--json]

No PostgreSQL connection and no DSN. Exit 0: nothing wrong; 2: at least one problem; 3: no
problem found, but something could not be checked; 1: the command could not run."""

import argparse
import json
import os
import sys

import duckdb

from cdc_flight.core.ops import doctor
from cdc_flight.core.runtime.config import identifier, quoted


class Parser(argparse.ArgumentParser):
    def error(self, message):  # argparse's own exit, 2, means "problem found" here
        self.print_usage(sys.stderr)
        raise SystemExit(f"{self.prog}: {message}")


def connect(database, ops_database, mirror_database=None):
    """The log database's status database as the current one, and the change-log database
    beside it when it can be attached (only the release levels need it). `attach_mode=single`
    keeps the owner's saved attachments as they are; a missing md: database is an error, not
    created."""
    con = duckdb.connect(f"md:{ops_database}?attach_mode=single")
    try:
        con.execute("SET TimeZone='UTC'")
    except BaseException:
        con.close()
        raise
    try:
        con.execute(f"ATTACH IF NOT EXISTS 'md:{database}' AS {quoted(database)}")
    except Exception as exc:  # doctor reports the release levels as unchecked
        print(
            f"cdc-flight-doctor: could not attach the change-log database ({type(exc).__name__})",
            file=sys.stderr,
        )
    if mirror_database:
        try:  # only a running rebuild's "last heard from" reads it: silent without
            con.execute(f"ATTACH IF NOT EXISTS 'md:{mirror_database}' AS {quoted(mirror_database)}")
        except Exception:
            pass
    return con


def main(argv=None):
    parser = Parser(prog="cdc-flight-doctor")
    parser.add_argument("--source", help="the source id (default: CDC_SOURCE_ID)")
    parser.add_argument(
        "--database", help="the change-log database (default: CDC_DATABASE, else cdc_internal)"
    )
    parser.add_argument(
        "--ops-database", help="the status database (default: CDC_OPS_DATABASE, else cdc_ops)"
    )
    parser.add_argument("--json", action="store_true", help="print JSON")
    args = parser.parse_args(argv)
    try:
        source = identifier(args.source or os.getenv("CDC_SOURCE_ID", ""))
        database = identifier(args.database or os.getenv("CDC_DATABASE") or "cdc_internal")
        ops_database = identifier(args.ops_database or os.getenv("CDC_OPS_DATABASE") or "cdc_ops")
    except ValueError as exc:
        raise SystemExit(f"cdc-flight-doctor: {exc}") from None
    if not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")):
        raise SystemExit("MOTHERDUCK_TOKEN is required; browser login is disabled")
    try:
        con = connect(database, ops_database, doctor.mirror_database(source))
    except Exception as exc:
        raise SystemExit(
            f"cdc-flight-doctor: could not open the status database {ops_database} "
            f"({type(exc).__name__})"
        ) from None
    try:
        code, out = run(con, source, database, ops_database, args.json)
    finally:
        con.close()
    print(out)
    raise SystemExit(code)


def run(con, source, database, ops_database, as_json=False):
    """(exit code, the report) on an open connection (tests use a local database)."""
    try:
        checks = doctor.diagnose(con, source, database, ops_database)
    except doctor.UnknownSource as exc:
        known = ", ".join(exc.known) or "none"
        raise SystemExit(
            f"cdc-flight-doctor: no source {source} in the database {ops_database}; "
            f"known sources: {known}"
        ) from None
    out = (
        json.dumps(doctor.as_json(source, checks), default=str)
        if as_json
        else doctor.as_text(source, checks)
    )
    return doctor.exit_code(checks), out
