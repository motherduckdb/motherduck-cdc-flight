"""PostgreSQL's deploy spec (core.deploy_spec.DeploySpec): the [postgres] section, its source commands,
its config and OWNER values, and its secrets. Moved from deploy_flights unchanged: a PostgreSQL deploy
plans byte for byte as before (tests/test_deploy_golden.py).

Imports nothing beyond core (core.kinds reaches this module from every command). The CA keys
(pg_ca, pg_ca_file) are named here, but checked by the deploy tools against the TLS module.
"""

import re

from cdc_flight.core.deploy_spec import DeploySpec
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
    }
)
TOP_LEVEL_KEYS = frozenset({"pg_ca", "pg_ca_file"})


def _text(value, where, default=None):
    if value is None:
        if default is None:
            raise ValueError(f"{where} is required")
        return default
    if not isinstance(value, str):
        raise ValueError(f"{where} must be a string")
    return value


def validate(pg):
    """The [postgres] section's Source fields, or ValueError."""
    pg_secret = identifier(_text(pg.get("secret"), "postgres.secret"))
    pg_key = _text(pg.get("key"), "postgres.key", "DSN")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", f"{pg_secret}_{pg_key}"):
        raise ValueError("postgres.key must end in DSN (the variable is <secret>_<key>)")
    membership_secret = _text(pg.get("membership_secret"), "postgres.membership_secret", "")
    membership_key = _text(pg.get("membership_key"), "postgres.membership_key", "DSN")
    if membership_secret:
        identifier(membership_secret)
        if not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]{0,126}_DSN", f"{membership_secret}_{membership_key}"
        ):
            raise ValueError("postgres.membership_key must end in DSN")
        if membership_secret == pg_secret:
            raise ValueError("postgres.membership_secret is the replication secret: omit it")
    elif "membership_key" in pg:
        raise ValueError("postgres.membership_key needs postgres.membership_secret")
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


def config_values(src, command):
    sets = {}
    if command in SOURCE_COMMANDS:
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
    return dict(
        dsn_env=dsn_env_for(src, command),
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
)
