"""MySQL's credential parser, and the SSH tunnel's target, for the one DSN form MySQL sources accept:

    mysql://user:password@host:port/database?option=value

The user and password are URL-encoded; the port defaults to 3306; there's no socket path and no host
list. Core-written and frozen at the handoff, like deploy_spec.py: the redaction chain and the
tunnel depend on it.

`parse(dsn)` is the **one acceptance function**: MySQL's connection code must accept exactly what it
accepts (an implementer obligation, pinned at the handoff), so what redaction finds and what a Flight
connects with can't drift. It refuses every other spelling: another scheme (`mysql+pymysql://`), a
keyword string, a password in the query string, a host list, a socket.

`dsn_parts(value) -> (passwords, hosts, users)` keeps the contract every kind's parser keeps
(sources/postgres/credentials.py): **it never raises**, and a value that isn't a MySQL DSN (a libpq
keyword string, plain text) returns `((), (), ())`, so the redactor can try every kind's parser on
every DSN-like value.

`tunnel_target(dsn) -> (host, port)` raises ValueError(E8) for a DSN a tunnel can't forward. It
imports no tunnel code: MySQL's tunnel facade (the implementer's) converts the error, as
PostgreSQL's facade converts its own.
"""

import re
from urllib.parse import parse_qsl, unquote, urlsplit

SCHEME = "mysql"
DEFAULT_PORT = 3306
E8 = "with an SSH tunnel the DSN needs one host name (no socket, no host list)"
# Query options that would carry a credential: refused, so a password can only sit in the userinfo.
CREDENTIAL_OPTIONS = ("password", "passwd", "pwd", "password1", "password2", "password3")
_HOST = re.compile(r"[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?|\[[0-9A-Fa-f:.]+\]")


def parse(dsn):
    """(host, port, user, password, database, query) of a MySQL DSN, decoded, or ValueError: the one
    form MySQL sources accept, and nothing else."""
    if not isinstance(dsn, str) or not dsn.startswith(f"{SCHEME}://"):
        raise ValueError("not a mysql:// DSN")
    url = urlsplit(dsn)
    options = {k.lower() for k, _ in parse_qsl(url.query, keep_blank_values=True)}
    if options & set(CREDENTIAL_OPTIONS):
        raise ValueError("a mysql:// DSN carries its password in the userinfo, not the query")
    netloc = url.netloc.rpartition("@")[2]
    host_part = netloc.rsplit(":", 1)[0] if not netloc.endswith("]") else netloc
    if not host_part or "," in netloc or not _HOST.fullmatch(host_part):
        raise ValueError("a mysql:// DSN names one host")
    try:
        port = url.port or DEFAULT_PORT
    except ValueError:
        raise ValueError("a mysql:// DSN's port must be a number") from None
    return (
        url.hostname,
        port,
        unquote(url.username or ""),
        unquote(url.password or ""),
        url.path.lstrip("/"),
        url.query,
    )


def _raw_userinfo(dsn):
    """The user and password as the DSN spells them (URL-encoded), before decoding."""
    userinfo = urlsplit(dsn).netloc.rpartition("@")[0]
    user, _, password = userinfo.partition(":")
    return user, password


def dsn_parts(value):
    """(passwords, hosts, users) of a MySQL DSN, each in both its decoded and its raw (URL-encoded)
    spelling when they differ: the environment holds the encoded DSN, while a driver error may print
    the decoded value. Empty when the value isn't a MySQL DSN. Never raises."""
    try:
        host, _, user, password, _, _ = parse(value)
        raw_user, raw_password = _raw_userinfo(value)
        raw_host = urlsplit(value).netloc.rpartition("@")[2].rsplit(":", 1)[0]
    except Exception:
        return (), (), ()

    def both(decoded, raw):
        return [v for v in dict.fromkeys((decoded, raw)) if v]

    return both(password, raw_password), both(host, raw_host.strip("[]")), both(user, raw_user)


def tunnel_target(dsn):
    """(host, port) for the SSH tunnel's forward: one host name and a port. ValueError(E8) for a
    socket, a host list or anything that isn't a MySQL DSN."""
    try:
        host, port, _, _, _, query = parse(dsn)
    except ValueError:
        raise ValueError(E8) from None
    if "socket=" in query.lower():
        raise ValueError(E8)
    return host, port
