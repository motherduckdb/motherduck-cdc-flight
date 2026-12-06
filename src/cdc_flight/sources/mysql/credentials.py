"""MySQL's credential parser, and the SSH tunnel's target, for the one DSN form MySQL sources accept:

    mysql://user:password@host:port/database?option=value

The user and password are URL-encoded; the port defaults to 3306; there's no socket path and no host
list. Core-written and frozen at the handoff, like deploy_spec.py: the redaction chain and the
tunnel depend on it.

`parse(dsn)` is the **one acceptance function**: MySQL's connection code must accept exactly what it
accepts (an implementer obligation, pinned at the handoff), so what redaction finds and what a Flight
connects with can't drift. It refuses every other spelling: another scheme (`mysql+pymysql://`), a
keyword string, a password in the query string, a host list, a socket, a port 0, and any TLS
option weaker than VERIFY_IDENTITY (another ssl-mode, a CA in the DSN, TLS turned off).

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
# A socket path in place of the host: refused (one host name, always).
SOCKET_OPTIONS = ("socket", "unix_socket")
# TLS is VERIFY_IDENTITY against the baked CA, never weaker (the deploy-by-kind design's TLS rule):
# an ssl-mode other than VERIFY_IDENTITY, a CA from the DSN, or TLS turned off is refused here.
SSL_MODE_OPTIONS = ("ssl-mode", "ssl_mode", "sslmode")
SSL_MODE = "VERIFY_IDENTITY"
SSL_CA_OPTIONS = ("ssl-ca", "ssl_ca", "ssl-capath", "ssl_capath")
SSL_OFF = {
    "ssl": ("0", "false", "disabled"),
    "ssl-verify-server-cert": ("0", "false"),
    "ssl_verify_server_cert": ("0", "false"),
}
SSL_DISABLED_OPTIONS = ("ssl-disabled", "ssl_disabled")
# The TLS version floor and cipher choice are the adapter's, never the DSN's (a DSN could downgrade).
TLS_TUNING_OPTIONS = (
    "tls-version",
    "tls_version",
    "tls-ciphersuites",
    "tls_ciphersuites",
    "ssl-cipher",
    "ssl_cipher",
)
_HOST = re.compile(r"[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?|\[[0-9A-Fa-f:.]+\]")


def _split(dsn):
    """The structure of a mysql:// value, with no acceptance policy: (url, raw userinfo, raw host
    part, query options as (lowercased name, value) pairs). ValueError when it isn't mysql://."""
    if not isinstance(dsn, str) or not dsn.startswith(f"{SCHEME}://"):
        raise ValueError("not a mysql:// DSN")
    url = urlsplit(dsn)
    userinfo, _, netloc = url.netloc.rpartition("@")
    host_part = netloc if netloc.endswith("]") else netloc.rsplit(":", 1)[0]
    options = [(k.lower(), v) for k, v in parse_qsl(url.query, keep_blank_values=True)]
    return url, userinfo, host_part, options


def _refuse_options(options):
    for name, value in options:
        if name in CREDENTIAL_OPTIONS:
            raise ValueError("a mysql:// DSN carries its password in the userinfo, not the query")
        if name in SOCKET_OPTIONS:
            raise ValueError("a mysql:// DSN names one host, not a socket")
        if name in SSL_MODE_OPTIONS and value.upper() != SSL_MODE:
            raise ValueError(f"a mysql:// DSN's TLS is {SSL_MODE}: no other ssl-mode")
        if name in SSL_CA_OPTIONS:
            raise ValueError(
                "a mysql:// DSN takes no CA: the deploy file's [mysql] ca or ca_file names it"
            )
        if name in TLS_TUNING_OPTIONS:
            raise ValueError("a mysql:// DSN takes no TLS version or cipher: the adapter sets them")
        if value.lower() in SSL_OFF.get(name, ()) or name in SSL_DISABLED_OPTIONS:
            raise ValueError(f"a mysql:// DSN's TLS is {SSL_MODE}: it can't be turned off")


def parse(dsn):
    """(host, port, user, password, database, query) of a MySQL DSN, decoded, or ValueError: the one
    form MySQL sources accept, and nothing else."""
    url, _, host_part, options = _split(dsn)
    _refuse_options(options)
    if not host_part or "," in url.netloc or not _HOST.fullmatch(host_part):
        raise ValueError("a mysql:// DSN names one host")
    try:
        port = url.port
    except ValueError:
        port = 0
    if port is None:
        port = DEFAULT_PORT
    elif port == 0:  # an explicit 0, or a port that isn't a number in range
        raise ValueError("a mysql:// DSN's port must be a number from 1 to 65535")
    return (
        url.hostname,
        port,
        unquote(url.username or ""),
        unquote(url.password or ""),
        url.path.lstrip("/"),
        url.query,
    )


def dsn_parts(value):
    """(passwords, hosts, users) of a mysql:// value, each in both its decoded and its raw
    (URL-encoded) spelling when they differ: the environment holds the encoded DSN, while a driver
    error may print the decoded value. Lenient on purpose: a DSN parse() refuses (a host list, a
    query password, a weaker ssl-mode) is still redacted, since its text can reach a log. Empty
    when the value isn't mysql://. Never raises."""
    try:
        url, userinfo, host_part, options = _split(value)
        raw_user, _, raw_password = userinfo.partition(":")
        passwords = [unquote(raw_password), raw_password]
        passwords += [v for k, v in options if k in CREDENTIAL_OPTIONS]
        users = [unquote(raw_user), raw_user]
        hosts = []
        for raw in host_part.split(","):
            raw = raw if raw.endswith("]") else raw.rsplit(":", 1)[0]
            raw = raw.strip("[]")
            hosts += [raw.lower(), raw]
    except Exception:
        return (), (), ()

    def kept(values):
        return [v for v in dict.fromkeys(values) if v]

    return kept(passwords), kept(hosts), kept(users)


def tunnel_target(dsn):
    """(host, port) for the SSH tunnel's forward: one host name and a port. ValueError(E8) for a
    socket, a host list or anything that isn't a MySQL DSN."""
    try:
        host, port, _, _, _, _ = parse(dsn)
    except ValueError:
        raise ValueError(E8) from None
    return host, port
