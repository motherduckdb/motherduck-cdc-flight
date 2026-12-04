"""Live check of the baked verify-full TLS against a real PostgreSQL (read only).

usage: python scripts/check_pg_tls.py <ENV_VAR_NAME> [CA name or CA file path, default rds-global]

Reads the DSN from the named environment variable (never from the command line) and
never prints it. Two connections, through cdc_flight's own connection_options with
the CA baked, as a --pg-ca Flight connects:
  1. the DSN as given (its real host name): must connect; prints the negotiated TLS
     version from pg_stat_ssl for this session;
  2. the same DSN with host=<the host's IPv4 address>: must fail the certificate's
     name check (OperationalError), which proves verify-full checks the name.
Exit 0 only when both behave; prints PASS or FAIL per check, nothing else secret.
"""

import socket
import sys
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import os  # noqa: E402

import psycopg2  # noqa: E402
from psycopg2.extensions import make_dsn, parse_dsn  # noqa: E402

from cdc_flight.core.runtime.config import IngestConfig  # noqa: E402
from cdc_flight.sources.postgres import ca as pg_ca  # noqa: E402
from cdc_flight.sources.postgres.preflight import connect, ipv4_refusal  # noqa: E402


def main():
    if len(sys.argv) not in (2, 3):
        raise SystemExit(__doc__)
    variable, ca = sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else "rds-global"
    dsn = os.environ.get(variable, "")
    if not dsn:
        raise SystemExit(f"{variable} is not set")
    if ca in pg_ca.CAS:
        pg_ca.bake(ca)
    else:  # a CA file, checked as --pg-ca-file checks it
        try:
            pem, sha, warnings = pg_ca.check_file(Path(ca).read_text())
        except OSError as exc:
            raise SystemExit(
                f"{ca}: not a known CA name ({', '.join(sorted(pg_ca.CAS))}) "
                f"or a readable CA file ({exc.strerror})"
            ) from None
        except pg_ca.CAError as exc:
            raise SystemExit(f"{ca}: {exc}") from None
        for warning in warnings:
            print(f"warning: {warning}")
        pg_ca.bake_pem(pem, sha)
    config = IngestConfig("tlscheck", "unused", "unused", ("public.unused",), dsn=dsn)
    try:
        host = parse_dsn(dsn).get("host", "")
    except psycopg2.ProgrammingError:
        # Its message quotes part of the string, which can be the password.
        raise SystemExit(f"{variable} is not a valid DSN (its value is never shown)") from None
    if not host or host.replace(".", "").isdigit():
        raise SystemExit("the DSN's host must be a host name (the check replaces it with its IP)")
    ok = True

    try:
        con = connect(config)
        try:
            with con.cursor() as cur:
                cur.execute("SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
                ssl_on, version = cur.fetchone()
        finally:
            con.close()
        good = ssl_on is True
        print(f"{'PASS' if good else 'FAIL'} host name: connected, ssl={ssl_on} version={version}")
        ok &= good
    except psycopg2.OperationalError as exc:
        print(f"FAIL host name: did not connect ({type(exc).__name__})")
        ok = False

    why = ipv4_refusal(host)
    if why:
        print(f"FAIL host=IP: {why}")
        raise SystemExit(1)
    address = socket.getaddrinfo(host, None, socket.AF_INET)[0][4][0]
    by_ip = replace(config, dsn=make_dsn(dsn, host=address))
    try:
        connect(by_ip).close()
        print("FAIL host=IP: connected, so the name was not checked")
        ok = False
    except psycopg2.OperationalError as exc:
        named = "does not match" in str(exc) or "server certificate" in str(exc)
        print(
            f"{'PASS' if named else 'FAIL'} host=IP: refused ({'name check' if named else 'other error'})"
        )
        ok &= named
    raise SystemExit(0 if ok else 1)


def guarded(run=main):
    """main(), with any unexpected error reduced to its type: a driver or resolver message
    can quote the DSN."""
    try:
        run()
    except SystemExit:
        raise
    except Exception as exc:
        raise SystemExit(f"FAIL: {type(exc).__name__} (its message isn't shown)") from None


if __name__ == "__main__":
    guarded()
