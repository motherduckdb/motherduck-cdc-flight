"""PostgreSQL's deploy spec (core.deploy_spec.DeploySpec): the [postgres] section, its source commands,
its config and OWNER values, and its secrets. Moved from deploy_flights unchanged: a PostgreSQL deploy
plans byte for byte as before (tests/test_deploy_golden.py).

Imports nothing beyond core (core.kinds reaches this module from every command). The CA keys
(pg_ca, pg_ca_file) are named here, but checked by the deploy tools against the TLS module.
"""

import re

from cdc_flight.core.deploy_spec import HOST, NAME, DeploySpec
from cdc_flight.core.runtime.config import identifier

# The commands that connect to PostgreSQL. tests/test_authority.py pins this to the commands
# whose imports reach the PostgreSQL TLS module (and only those).
SOURCE_COMMANDS = ("backfill", "delete-source", "epoch", "ingest", "preflight", "table-membership")
DESTRUCTIVE = ("epoch", "delete-source")
SECTION_KEYS = frozenset(
    {
        "secret",
        "key",
        "membership_secret",
        "membership_key",
        "publication",
        "heartbeat",
        "heartbeat_writer",
        "heartbeat_interval_seconds",
        "slot",
        # The split form (docs/flights.md, "The two forms of the connection"): the connection
        # in the deploy file, only the password in the Flights secret.
        "host",
        "port",
        "database",
        "user",
        "sslmode",
        "membership_user",
    }
)
# Owner-facing, approved by the user on 2026-12-10.
SPLIT_TOGETHER = (
    "In the deploy file, postgres.host, postgres.database and postgres.user go together: set all "
    "three (the Flights secret then holds only the password), or none (the Flights secret holds "
    "the whole DSN)"
)
SPLIT_KEY = (
    'In the deploy file, postgres.key = "DSN" means the Flights secret holds a whole DSN: with '
    "postgres.host, postgres.database and postgres.user set, the secret holds only the password "
    '(key = "PASSWORD")'
)
HOST_RULE = (
    "In the deploy file, postgres.host must be a host name or an IP address, never a URL or "
    "user@host"
)
SSLMODE_RULE = (
    "In the deploy file, postgres.sslmode must be verify-full, verify-ca or require; with a CA "
    "certificate (pg_ca or pg_ca_file) it must be verify-full"
)
MEMBERSHIP_USER = (
    "In the deploy file, postgres.membership_user needs postgres.membership_secret: the read-only "
    "database role's Flights secret, holding its password"
)
# Draft for the user: the split form's key must make a usable variable name.
KEY_CHARACTERS = "{key} must be letters, digits and _ (the variable is {variable})"
SSLMODES = ("verify-full", "verify-ca", "require")


def host_name(value, rule):
    """A host name or an IP literal: never a URL, user@host or a port suffix; `rule` is the
    refusal."""
    if not isinstance(value, str) or not HOST.fullmatch(value) or ".." in value:
        raise ValueError(rule)
    return value.strip("[]")


def port_number(value, where):
    if not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= 65535:
        raise ValueError(f"{where} must be 1..65535")
    return value


TOP_LEVEL_KEYS = frozenset({"pg_ca", "pg_ca_file"})


def _text(value, where, default=None):
    if value is None:
        if default is None:
            raise ValueError(f"{where} is required")
        return default
    if not isinstance(value, str):
        raise ValueError(f"{where} must be a string")
    return value


def _connect(pg):
    """The split form's connection fields, or None (the whole-DSN form)."""
    given = [k for k in ("host", "database", "user") if pg.get(k) is not None]
    if not given:
        for key in ("port", "sslmode", "membership_user"):
            if key in pg:
                raise ValueError(SPLIT_TOGETHER)
        return None
    if len(given) != 3:
        raise ValueError(SPLIT_TOGETHER)
    sslmode = pg.get("sslmode")
    if sslmode is not None and sslmode not in SSLMODES:
        raise ValueError(SSLMODE_RULE)
    names = {}
    for key in ("database", "user"):
        value = _text(pg.get(key), f"postgres.{key}")
        if not NAME.fullmatch(value):
            raise ValueError(f"postgres.{key} must be a PostgreSQL name")
        names[key] = value
    return dict(
        host=host_name(pg.get("host"), HOST_RULE),
        port=port_number(pg.get("port", 5432), "postgres.port"),
        dbname=names["database"],
        user=names["user"],
        sslmode=sslmode,  # None: verify-full with a CA, else require (deploy_flights decides)
    )


def validate(pg):
    """The [postgres] section's Source fields, or ValueError."""
    pg_secret = identifier(_text(pg.get("secret"), "postgres.secret"))
    connect = _connect(pg)
    pg_key = _text(pg.get("key"), "postgres.key", "PASSWORD" if connect else "DSN")
    if connect:
        if pg_key.upper().endswith("DSN"):
            raise ValueError(SPLIT_KEY)
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}", f"{pg_secret}_{pg_key}"):
            raise ValueError(KEY_CHARACTERS.format(key="postgres.key", variable="<secret>_<key>"))
    elif not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", f"{pg_secret}_{pg_key}"):
        raise ValueError("postgres.key must end in DSN (the variable is <secret>_<key>)")
    membership_secret = _text(pg.get("membership_secret"), "postgres.membership_secret", "")
    membership_user = _text(pg.get("membership_user"), "postgres.membership_user", "")
    default_key = "PASSWORD" if connect else "DSN"
    membership_key = _text(pg.get("membership_key"), "postgres.membership_key", default_key)
    if membership_secret:
        identifier(membership_secret)
        variable = f"{membership_secret}_{membership_key}"
        if connect:
            if not membership_user:
                raise ValueError(MEMBERSHIP_USER)
            if not NAME.fullmatch(membership_user):
                raise ValueError("postgres.membership_user must be a PostgreSQL name")
            if membership_key.upper().endswith("DSN"):
                raise ValueError(SPLIT_KEY.replace("postgres.key", "postgres.membership_key"))
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}", variable):
                raise ValueError(
                    KEY_CHARACTERS.format(
                        key="postgres.membership_key",
                        variable="<membership_secret>_<membership_key>",
                    )
                )
        elif not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", variable):
            raise ValueError("postgres.membership_key must end in DSN")
        if membership_secret == pg_secret:
            raise ValueError("postgres.membership_secret is the replication secret: omit it")
    elif "membership_key" in pg:
        raise ValueError("postgres.membership_key needs postgres.membership_secret")
    elif membership_user:
        raise ValueError(MEMBERSHIP_USER)
    publication = _text(pg.get("publication"), "postgres.publication", "")
    slot = _text(pg.get("slot"), "postgres.slot", "")
    for value in (publication, slot):
        if value:
            identifier(value)
    heartbeat = _text(pg.get("heartbeat"), "postgres.heartbeat", "")
    if heartbeat and not re.fullmatch(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*", heartbeat):
        raise ValueError("postgres.heartbeat must be schema.table")
    writer = _text(pg.get("heartbeat_writer"), "postgres.heartbeat_writer", "self")
    if writer not in ("self", "external"):
        raise ValueError("postgres.heartbeat_writer must be self or external")
    interval = pg.get("heartbeat_interval_seconds", 0)
    if (
        not isinstance(interval, int)
        or isinstance(interval, bool)
        or not (interval == 0 or 1 <= interval <= 86400)
    ):
        raise ValueError("postgres.heartbeat_interval_seconds must be 1..86400")
    if interval and writer != "external":
        raise ValueError("postgres.heartbeat_interval_seconds is for heartbeat_writer = external")
    return dict(
        connect=connect,
        membership_user=membership_user,
        pg_secret=pg_secret,
        pg_key=pg_key,
        membership_secret=membership_secret,
        membership_key=membership_key,
        publication=publication,
        heartbeat=heartbeat,
        slot=slot,
        heartbeat_writer=writer,
        heartbeat_interval_seconds=interval,
    )


def secret_for(src, command):
    """The PostgreSQL secret a command reads: table-membership's own when set (the optional
    read-only role, docs/operations.md), else the [postgres] one."""
    if command == "table-membership" and src.membership_secret:
        return src.membership_secret
    return src.pg_secret


def dsn_env_for(src, command):
    if command == "table-membership" and src.membership_secret:
        return f"{src.membership_secret}_{src.membership_key}"
    return f"{src.pg_secret}_{src.pg_key}"


def connect_for(src, command):
    """The stub's SOURCE_CONNECT for a source command in the split form, else None. `sslmode`
    must be resolved by the caller (deploy_flights: verify-full with a CA, else require)."""
    connect = src.settings.get("connect")
    if not connect or command not in SOURCE_COMMANDS:
        return None
    user = connect["user"]
    if command == "table-membership" and src.membership_secret:
        user = src.settings["membership_user"]
    return dict(connect, form="libpq", user=user, password_env=dsn_env_for(src, command))


def config_values(src, command):
    sets = {}
    if command in SOURCE_COMMANDS and not src.settings.get("connect"):
        sets["CDC_DSN_ENV"] = dsn_env_for(src, command)
    for key, value in (
        ("CDC_PUBLICATION", src.publication),
        ("CDC_HEARTBEAT", src.heartbeat),
        ("CDC_SLOT", src.slot),
        ("CDC_HEARTBEAT_WRITER", "external" if src.heartbeat_writer == "external" else ""),
        (
            "CDC_HEARTBEAT_INTERVAL_SECONDS",
            str(src.heartbeat_interval_seconds) if src.heartbeat_interval_seconds else "",
        ),
    ):
        if value:
            sets[key] = value
    return sets


def owner_values(src, command):
    # The split form bakes the connection (SOURCE_CONNECT): OWNER keeps its default dsn_env, unused.
    return dict(
        dsn_env="" if src.settings.get("connect") else dsn_env_for(src, command),
        publication=src.publication,
        heartbeat=src.heartbeat,
        slot=src.slot,
        heartbeat_writer="external" if src.heartbeat_writer == "external" else "",
    )


def secret_names(fields):
    return {fields["pg_secret"], fields["membership_secret"]} - {""}


SPEC = DeploySpec(
    label="PostgreSQL",
    section_keys=SECTION_KEYS,
    top_level_keys=TOP_LEVEL_KEYS,
    source_commands=SOURCE_COMMANDS,
    destructive=DESTRUCTIVE,
    validate=validate,
    config_values=config_values,
    owner_values=owner_values,
    secret_for=secret_for,
    dsn_env_for=dsn_env_for,
    secret_names=secret_names,
    connect_for=connect_for,
)
