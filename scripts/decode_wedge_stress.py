"""Throwaway server only: stress a PostgreSQL logical-decoding race at slot creation.

A newly created logical slot can be unusable from its first START_REPLICATION: decoding fails with
"pg_attribute catalog is missing N attribute(s) for relation OID ..." (PostgreSQL 13: "catalog is missing N
attribute(s) for relid ..."), the same on every retry. It happens
when another session creates a table and alters it, in two transactions, while the slot is being built.

This script reproduces that shape on a server you can throw away:
- one session loops CREATE TABLE (3 columns), ALTER TABLE ... REPLICA IDENTITY FULL, INSERT;
- another loops: create a pgoutput slot, start streaming it (a publication that doesn't list those tables),
  and drop it.
A slot that fails is retried twice (to show the failure repeats) and then dropped.

It creates and drops its own database. Usage:
    CDC_WEDGE_DSN='host=... port=... user=... password=...' python scripts/decode_wedge_stress.py <seconds>
The last line is one JSON object: the server version, slots created, slots wedged, the first errors, and the
DDL session's error if it stopped (a stopped DDL session makes "no wedges" meaningless).
"""

import json
import os
import re
import sys
import threading
import time

import psycopg2
import psycopg2.errors
import psycopg2.extras

DSN = os.environ["CDC_WEDGE_DSN"]
SECONDS = float(sys.argv[1])
DB = "decode_wedge_stress"
# Both wordings of the elog (13, and 14 and later); kept standalone, so not imported from cdc_flight.
WEDGE = re.compile(r"catalog is missing \d+ attribute\(s\) for rel(?:id|ation OID) \d+")


def connect(db, **options):
    con = psycopg2.connect(f"{DSN} dbname={db}", **options)
    return con


def autocommit(db=DB):
    con = connect(db)
    con.autocommit = True
    return con


def run(con, statement, params=None):
    with con.cursor() as cur:
        cur.execute(statement, params)
        return cur.fetchall() if cur.description else None


def drop(con, slot):
    """A just-closed stream's walsender may hold the slot for a moment."""
    for _ in range(100):
        try:
            run(con, "SELECT pg_drop_replication_slot(%s)", [slot])
            return
        except psycopg2.errors.ObjectInUse:
            time.sleep(0.05)
    raise RuntimeError(f"slot {slot} stayed active")


def start(slot):
    """Start streaming the slot for 0.3 s: None, or the error's first line."""
    con = connect(DB, connection_factory=psycopg2.extras.LogicalReplicationConnection)
    try:
        cur = con.cursor()
        cur.start_replication(
            slot_name=slot, decode=False, options={"proto_version": "1", "publication_names": "p"}
        )
        end = time.monotonic() + 0.3
        while time.monotonic() < end:
            cur.read_message()
            time.sleep(0.01)
        return None
    except psycopg2.Error as exc:
        return str(exc).strip().splitlines()[0]
    finally:
        con.close()


def main():
    admin = autocommit("postgres")
    run(admin, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    run(admin, f"CREATE DATABASE {DB}")
    setup = autocommit()
    run(setup, "CREATE TABLE published (id int PRIMARY KEY)")
    run(setup, "CREATE PUBLICATION p FOR TABLE published")
    stop = threading.Event()
    cycles = [0]
    ddl_error = [None]

    def ddl():
        con = autocommit()
        n = 0
        try:
            while not stop.is_set():
                n += 1
                run(con, f"CREATE TABLE t{n} (a int, b int, c text)")
                run(con, f"ALTER TABLE t{n} REPLICA IDENTITY FULL")
                run(con, f"INSERT INTO t{n} VALUES (1, 2, 'x')")
                if n > 20:
                    run(con, f"DROP TABLE IF EXISTS t{n - 20}")
                cycles[0] = n
        except Exception as exc:  # recorded in the summary; the run is then not evidence
            ddl_error[0] = f"{type(exc).__name__}: {str(exc).strip().splitlines()[0]}"
            stop.set()
        finally:
            con.close()

    worker = threading.Thread(target=ddl, daemon=True)
    worker.start()
    deadline = time.monotonic() + SECONDS
    slots, wedged, other, errors = 0, 0, 0, []
    while time.monotonic() < deadline and not stop.is_set():
        slots += 1
        name = f"stress_{slots}"
        run(setup, "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", [name])
        try:  # a slot left behind would retain WAL
            run(setup, "INSERT INTO published VALUES (%s) ON CONFLICT DO NOTHING", [slots])
            error = start(name)
            if error is not None:
                retries = [start(name), start(name)]
                if WEDGE.search(error):
                    wedged += 1
                else:
                    other += 1
                if len(errors) < 5:
                    errors.append({"slot": name, "error": error, "retries": retries})
                print(f"slot {name}: {error} | retries: {retries}", flush=True)
        finally:
            drop(setup, name)
    stop.set()
    worker.join(timeout=10)
    version = run(setup, "SHOW server_version")[0][0]
    setup.close()
    run(admin, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    admin.close()
    print(
        json.dumps(
            dict(
                version=version,
                seconds=SECONDS,
                slots=slots,
                wedged=wedged,
                other_errors=other,
                ddl_cycles=cycles[0],
                ddl_error=ddl_error[0],
                errors=errors,
            )
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
