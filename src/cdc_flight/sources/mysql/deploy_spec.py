"""MySQL's deploy spec (core.deploy_spec.DeploySpec): the [mysql] section, its source commands, its
config, OWNER and secrets, and its stub lines. Core-written and frozen at the handoff (with
credentials.py): the implementer adds Owner fields, alert rules and the example under core review.

FROZEN at the handoff (the deploy-by-kind design): the [mysql] keys and their checks; server_id
required and baked (never Flight config); the stub lines and their bake API
(`from cdc_flight.sources.mysql import bake`: bake.server_id, bake.ca, bake.ca_pem), and which
commands carry them; the named CAs.

Imports nothing beyond core (core.kinds reaches this module from every command), and no TLS module:
the spec checks a CA file's shape (a relative path); the deploy tools read and check its PEM.
"""

import re

from cdc_flight.core.deploy_spec import HOST, NAME, DeploySpec
from cdc_flight.core.runtime.config import identifier

# The commands that connect to MySQL, and those that read its binlog (they bake the server id).
SOURCE_COMMANDS = ("backfill", "delete-source", "epoch", "ingest", "preflight", "table-membership")
BINLOG_READERS = ("backfill", "delete-source", "ingest", "preflight")
DESTRUCTIVE = ("epoch", "delete-source")
SECTION_KEYS = frozenset({"secret", "key", "ca", "ca_file", "server_id", "host", "port", "user"})
# The provider CAs a MySQL source may name (their PEMs and pins are core.tls.cas's).
CAS = ("rds-global", "rds-us-east-1")
SERVER_ID_MAX = 4294967295
REPLICA_LITERAL = "MYSQL_SERVER_ID"

# Owner-facing strings (approved wording).
SECRET_REQUIRED = "mysql.secret is required"
KEY_DSN = "mysql.key must end in DSN (the variable is <secret>_<key>)"
SERVER_ID_REQUIRED = (
    "mysql.server_id is required: ask the database's administrator for a replica id no other "
    "replica of this server uses"
)
SERVER_ID_RANGE = f"mysql.server_id must be a whole number from 1 to {SERVER_ID_MAX}"
UNKNOWN_CA = "mysql.ca: unknown CA {name!r}; known: {known}"
CA_EXCLUSIVE = "mysql.ca and mysql.ca_file are exclusive: name one CA"
CA_FILE_PATH = "mysql.ca_file must be a path"
# The split form (approved by the user on 2026-12-10, the same as PostgreSQL's): the
# connection in the deploy file, only the password in the Flights secret.
SPLIT_TOGETHER = (
    "In the deploy file, mysql.host and mysql.user go together: set both (the Flights secret then "
    "holds only the password), or neither (the Flights secret holds the whole DSN)"
)
SPLIT_KEY = (
    'In the deploy file, mysql.key = "DSN" means the Flights secret holds a whole DSN: with '
    'mysql.host and mysql.user set, the secret holds only the password (key = "PASSWORD")'
)
HOST_RULE = (
    "In the deploy file, mysql.host must be a host name or an IP address, never a URL or user@host"
)
SERVER_ID_CLAIMED = (
    "mysql.server_id {value} is already baked into your Flight {flight!r}, which reads another "
    "source: each MySQL source needs its own server_id"
)


def validate(table):
    """The [mysql] section's Source settings, or ValueError. Shape only: a CA file's contents are
    the deploy tools' to read (ca_file_key)."""
    secret = table.get("secret")
    if secret is None:
        raise ValueError(SECRET_REQUIRED)
    if not isinstance(secret, str):
        raise ValueError("mysql.secret must be a string")
    identifier(secret)
    connect = _connect(table)
    key = table.get("key", "PASSWORD" if connect else "DSN")
    if connect:
        if not isinstance(key, str) or key.upper().endswith("DSN"):
            raise ValueError(SPLIT_KEY)
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}", f"{secret}_{key}"):
            raise ValueError(
                "In the deploy file, mysql.key must be letters, digits and _ (the Flight reads "
                "the environment variable <secret>_<key>)"
            )
    elif not isinstance(key, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", f"{secret}_{key}"
    ):
        raise ValueError(KEY_DSN)
    server_id = table.get("server_id")
    if server_id is None:
        raise ValueError(SERVER_ID_REQUIRED)
    if (
        isinstance(server_id, bool)
        or not isinstance(server_id, int)
        or not 1 <= server_id <= SERVER_ID_MAX
    ):
        raise ValueError(SERVER_ID_RANGE)
    ca, ca_file = table.get("ca"), table.get("ca_file")
    if ca is not None and ca_file is not None:
        raise ValueError(CA_EXCLUSIVE)
    if ca is not None and ca not in CAS:
        raise ValueError(UNKNOWN_CA.format(name=ca, known=list(CAS)))
    if ca_file is not None and (not isinstance(ca_file, str) or not ca_file):
        raise ValueError(CA_FILE_PATH)
    return dict(
        secret=secret, key=key, server_id=server_id, ca=ca, ca_file=ca_file, connect=connect
    )


def _connect(table):
    """The split form's connection fields, or None (the whole-DSN form)."""
    given = [k for k in ("host", "user") if table.get(k) is not None]
    if not given:
        if "port" in table:
            raise ValueError(SPLIT_TOGETHER)
        return None
    if len(given) != 2:
        raise ValueError(SPLIT_TOGETHER)
    host, user, port = table.get("host"), table.get("user"), table.get("port", 3306)
    if not isinstance(host, str) or not HOST.fullmatch(host) or ".." in host:
        raise ValueError(HOST_RULE)
    if not isinstance(user, str) or not NAME.fullmatch(user):
        raise ValueError("In the deploy file, mysql.user must be a MySQL user name")
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        raise ValueError("mysql.port must be 1..65535")
    return dict(host=host.strip("[]"), port=port, user=user)


def connect_for(src, command):
    """The stub's SOURCE_CONNECT for a source command in the split form, else None."""
    connect = src.settings.get("connect")
    if not connect or command not in SOURCE_COMMANDS:
        return None
    return dict(connect, form="mysql", password_env=dsn_env_for(src, command))


def secret_for(src, command):
    return src.settings["secret"]


def dsn_env_for(src, command):
    return f"{src.settings['secret']}_{src.settings['key']}"


def config_values(src, command):
    if command not in SOURCE_COMMANDS or src.settings.get("connect"):
        return {}
    return {"CDC_DSN_ENV": dsn_env_for(src, command)}


def owner_values(src, command):
    # The split form bakes the connection: OWNER keeps its default dsn_env, unused.
    return dict(dsn_env="" if src.settings.get("connect") else dsn_env_for(src, command))


def secret_names(fields):
    return {fields["secret"]}


def bake_lines(src, command):
    """(literal lines, bake code) for a command's stub: the server id in the binlog readers, the
    CA in every source command, in that order; nothing for the rest."""
    literals, calls = [], []
    if command in BINLOG_READERS:
        literals.append(f"{REPLICA_LITERAL} = {src.settings['server_id']!r}\n")
        calls.append(f"bake.server_id({REPLICA_LITERAL})\n")
    if command in SOURCE_COMMANDS:
        pem = src.settings.get("ca_pem")
        if src.settings.get("ca"):
            literals.append(f"MYSQL_CA = {src.settings['ca']!r}\n")
            calls.append("bake.ca(MYSQL_CA)\n")
        elif pem:
            literals.append(f"MYSQL_CA_PEM = {pem[0]!r}\nMYSQL_CA_SHA256 = {pem[1]!r}\n")
            calls.append("bake.ca_pem(MYSQL_CA_PEM, MYSQL_CA_SHA256)\n")
    if not calls:
        return "", ""
    return "".join(literals), "from cdc_flight.sources.mysql import bake\n\n" + "".join(calls)


SPEC = DeploySpec(
    label="MySQL",
    section_keys=SECTION_KEYS,
    top_level_keys=frozenset(),
    source_commands=SOURCE_COMMANDS,
    destructive=DESTRUCTIVE,
    validate=validate,
    config_values=config_values,
    owner_values=owner_values,
    secret_for=secret_for,
    dsn_env_for=dsn_env_for,
    secret_names=secret_names,
    extra="mysql",
    bake_kind=True,
    bake_lines=bake_lines,
    replica_literal=REPLICA_LITERAL,
    replica_clash=SERVER_ID_CLAIMED,
    connect_for=connect_for,
    ca_file_key="ca_file",
)
