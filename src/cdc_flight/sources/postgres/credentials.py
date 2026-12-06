"""PostgreSQL's credential parser for the run-log redaction (logredact; core.kinds.credential_parsers).

The contract every kind's parser keeps:
- `dsn_parts(value) -> (passwords, hosts, users)`: three tuples or lists of strings found in a
  connection string of this kind (empty when there are none);
- **never raises**: a value that doesn't parse as this kind's DSN returns `((), (), ())`. The
  redactor tries every kind's parser on every DSN-like value, so a value of another kind (a
  MySQL URL given to libpq) must come back empty, not fail.

PostgreSQL's uses libpq's own parser (psycopg2's parse_dsn), as connect.py does, for both the URI
and the keyword form. Moved from logredact (the 0.5.0 module cleanup, the redact seam).
"""

PASSWORD_KEYS = ("password", "sslpassword")


def dsn_parts(value):
    """(passwords, hosts, users) of a DSN in URI or keyword form; empty when it doesn't
    parse. libpq's own parser (psycopg2's parse_dsn), as pg_connect.py uses."""
    try:
        from psycopg2.extensions import parse_dsn

        options = parse_dsn(value)
    except Exception:
        return (), (), ()
    passwords = [options[k] for k in PASSWORD_KEYS if options.get(k)]
    hosts = []
    for key in ("host", "hostaddr"):
        hosts += [h for h in str(options.get(key) or "").split(",") if h]
    users = [options["user"]] if options.get("user") else []
    return passwords, hosts, users
