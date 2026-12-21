"""Validate explicitly selected PostgreSQL objects before provisioning CDC."""

import logging
import socket
import time
from dataclasses import dataclass, field, replace

import psycopg2
import psycopg2.errors
from psycopg2 import sql
from psycopg2.extensions import parse_dsn

from cdc_flight.core.adapter import renamed_detail
from cdc_flight.core.errors import SlotUnusable
from cdc_flight.core.runtime.config import table_name
from cdc_flight.sources.postgres import ca as pg_ca
from cdc_flight.sources.postgres import capture, idle_timeout, row_security, ssh_tunnel
from cdc_flight.sources.postgres.connect import (  # noqa: F401
    STATEMENT_TIMEOUT,
    PreflightError,
    catalog_key,
    check_formats,
    connect,
    connection_options,
    is_aurora,
    query,
)

# The pre-0.4.0 name: run_logs persists the logger name (cdc_ops).
logger = logging.getLogger("cdc_flight.preflight")

# The failover warning, by source mode (docs/how-it-works.md, docs/read-replica.md).
FAILOVER_PRIMARY = (
    "a failover or major upgrade can leave the new server without this slot: then run the "
    "epoch Flight's recover-slot and resync every table"
)
# On Aurora the slot is on the cluster's shared storage: it survives a failover or a reboot
# within the cluster at the confirmed position. Qualified on Aurora PostgreSQL 17 only, so
# other majors keep FAILOVER_PRIMARY (AURORA_QUALIFIED is server_version_num's range).
FAILOVER_AURORA = (
    "Aurora keeps this slot through a failover or reboot within the cluster, so ingest "
    "continues; a major version upgrade, or a move to another cluster (a restore, clone or "
    "Global Database switchover), leaves it without this slot: then run the epoch Flight's "
    "recover-slot and resync every table"
)
AURORA_QUALIFIED = range(170000, 180000)
FAILOVER_EXTERNAL = (
    "promotion or failover of this read replica (standby) isn't supported: after one, "
    "recreate the source against a new read replica and backfill it"
)


def failover_warning(*, external, aurora, version):
    """The one failover warning preflight always reports, by source mode and server
    (version is server_version_num)."""
    if external:
        return FAILOVER_EXTERNAL
    return FAILOVER_AURORA if aurora and version in AURORA_QUALIFIED else FAILOVER_PRIMARY


@dataclass
class SourceInfo:
    identity: tuple
    initial_lsn: int
    tables: list
    heartbeat_oid: int
    warnings: list
    # Against a registry (after the first registration; see classify):
    held: dict = field(default_factory=dict)  # relation_id -> (reason, detail)
    held_names: dict = field(default_factory=dict)  # relation_id -> registered (schema, name)
    present: list = field(default_factory=list)  # registered OIDs found under their name
    unmanaged: list = field(default_factory=list)  # unregistered publication members
    stale: list = field(default_factory=list)  # CDC_TABLES names that were removed or renamed
    undeclared: list = field(default_factory=list)  # active tables CDC_TABLES omits
    # What this run created (create_objects): delete-source drops only these.
    created: dict = field(default_factory=dict)
    # External mode (a standby): its timeline, recorded at registration; None otherwise.
    timeline: int | None = None

    @property
    def keys(self):
        return {table["oid"]: tuple(table["keys"]) for table in self.tables}


def qualified(name):
    return sql.SQL(".").join(map(sql.Identifier, table_name(name)))


def ddl_plan(config, tables=None):
    """The provisioning DDL. `tables` is the publication's table list: CDC_TABLES at the
    first registration, the registry's captured tables afterwards (CDC_TABLES may be
    unset then). SQL composition stays separate from the connection secret."""
    names = [qualified(name) for name in (*(tables or config.tables), config.heartbeat)]
    return [
        sql.SQL("CREATE TABLE {} (id text PRIMARY KEY, marker text NOT NULL)").format(
            qualified(config.heartbeat)
        ),
        sql.SQL("CREATE PUBLICATION {} FOR TABLE {} WITH (publish_via_partition_root=true)").format(
            sql.Identifier(config.publication), sql.SQL(", ").join(names)
        ),
        sql.SQL("SELECT * FROM pg_create_logical_replication_slot({},'pgoutput')").format(
            sql.Literal(config.slot)
        ),
    ]


# One statement for every managed table: the key exactly as
# catalog_key reads it, plus (the end read only) the facts ingest's per-run checks compare.
_KEY_JOIN = (
    "FROM pg_class c LEFT JOIN LATERAL ("
    "SELECT array_agg(a.attname::text ORDER BY k.ord) AS key,bool_or(i.indisprimary) AS primary_key "
    "FROM (SELECT i.indexrelid FROM pg_index i WHERE i.indrelid=c.oid "
    "AND (i.indisreplident OR i.indisprimary) ORDER BY i.indisreplident DESC LIMIT 1) x "
    "JOIN pg_index i ON i.indexrelid=x.indexrelid "
    "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord) "
    "JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
    "WHERE k.ord<=i.indnkeyatts) k ON TRUE "
    "WHERE c.oid=ANY(%s::oid[])"
)
CATALOG_KEYS = "SELECT c.oid::bigint,k.key " + _KEY_JOIN
CATALOG_FACTS = (
    "SELECT c.oid::bigint,k.key,k.primary_key,c.relkind::text,c.relreplident::text,"
    "c.relfilenode::bigint,"
    "(SELECT p.oid::bigint FROM pg_constraint p WHERE p.conrelid=c.oid AND p.contype='p'),"
    # The leaf set as a count and a digest: a fixed-size value however many partitions.
    "CASE WHEN c.relkind='p' THEN (SELECT count(*)::text||':'||"
    "coalesce(md5(string_agg(t.relid::bigint::text,',' ORDER BY t.relid::bigint)),'') "
    "FROM pg_partition_tree(c.oid) t WHERE t.isleaf) END,"
    "(SELECT array_agg(a.attname::text ORDER BY a.attnum) FROM pg_attribute a "
    "WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),"
    # A partitioned root's new column carries atthasmissing on its leaves only.
    "(SELECT array_agg(DISTINCT a.attname::text) FROM pg_attribute a "
    "WHERE a.attnum>0 AND NOT a.attisdropped AND a.atthasmissing AND a.attrelid IN "
    "(SELECT c.oid WHERE c.relkind<>'p' UNION ALL "
    "SELECT t.relid FROM pg_partition_tree(c.oid) t WHERE c.relkind='p' AND t.isleaf)) " + _KEY_JOIN
)


def catalog_facts(con, oids, *, keys_only=False):
    """{oid: facts} for every table in `oids` that still exists (a dropped one is
    absent), in one statement. facts: key (catalog_key's columns, or None); unless
    `keys_only` (ingest's start read): from_pk (the key is the primary key's index),
    relkind, replident, relfilenode, pk_oid (the primary key constraint), leaves (a
    partitioned table's leaf count and digest), columns (live, in attnum order) and
    missing (live columns with atthasmissing, a partitioned table's from its leaves)."""
    if not oids:
        return {}
    params = [sorted(int(o) for o in oids)]
    if keys_only:
        return {
            int(oid): dict(key=list(key) if key else None)
            for oid, key in query(con, CATALOG_KEYS, params)
        }
    rows = query(con, CATALOG_FACTS, params)
    return {
        int(oid): dict(
            key=list(key) if key else None,
            from_pk=bool(primary) if key else False,
            relkind=relkind,
            replident=replident,
            relfilenode=int(filenode) if filenode is not None else None,
            pk_oid=int(pk) if pk is not None else None,
            leaves=leaves,
            columns=list(columns or ()),
            missing=sorted(missing or ()),
        )
        for oid, key, primary, relkind, replident, filenode, pk, leaves, columns, missing in rows
    }


def check_publication_options(con, version, publication):
    """Reject publication features newer than PostgreSQL 13 that change what pgoutput
    sends. Backfill and the TOAST check read only ordinary columns of listed tables."""
    if (
        version >= 150000
        and query(
            con,
            "SELECT count(*) FROM pg_publication_namespace s JOIN pg_publication p "
            "ON p.oid=s.pnpubid WHERE p.pubname=%s",
            [publication],
        )[0][0]
    ):
        # FOR TABLES IN SCHEMA would publish tables created later.
        raise PreflightError("publication must explicitly list tables, not schemas")
    if version >= 180000:
        (generated,) = query(
            con, "SELECT pubgencols FROM pg_publication WHERE pubname=%s", [publication]
        )[0]
        if generated != "n":
            raise PreflightError("publication must use publish_generated_columns=none")


def resolve(con, schema, table):
    """(oid, relkind, replica identity, SELECT granted) of schema.table, or None."""
    rows = query(
        con,
        "SELECT c.oid,c.relkind,c.relreplident,has_table_privilege(c.oid,'SELECT') "
        "FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid "
        "WHERE n.nspname=%s AND c.relname=%s",
        [schema, table],
    )
    return rows[0] if rows else None


def relation_name(con, oid):
    """(schema, name) of a relation by OID, or None if it no longer exists."""
    rows = query(
        con,
        "SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n "
        "ON c.relnamespace=n.oid WHERE c.oid=%s",
        [oid],
    )
    return tuple(rows[0]) if rows else None


class TableInvalid(PreflightError):
    """A per-table check failed. `reason` is the held reason (see classify)."""

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def validate_table(con, name, found, *, managed=False, identity_default=False):
    """Preflight's per-table checks (also add-table's). `found` is resolve()'s row.
    `managed`: a registered, captured table (classify), whose no_key advice differs.
    `identity_default`: every Flight of the source runs releases.IDENTITY_DEFAULT, so a
    TOAST-capable table may keep the default replica identity (apply fills unchanged
    values from the mirror row); below it, FULL is required as before."""
    schema, table = table_name(name)
    if not found:
        raise PreflightError(
            f"{name}: table does not exist or is not an ordinary/partitioned table"
        )
    if found[1] not in ("r", "p"):
        raise TableInvalid(
            "invalid_kind", f"{name}: not an ordinary or partitioned table (relkind {found[1]})"
        )
    oid, kind, identity, can_select = found
    if not can_select:
        raise no_select(con, name)
    rls = check_row_security(con, name, oid, managed=managed)
    key = catalog_key(con, oid)
    if not key or identity == "n":
        advice = keyless_advice(con, name, found, managed=managed) if not key else ""
        raise TableInvalid(
            "no_key", f"{name}: a primary key or replica identity index is required{advice}"
        )
    toast = query(
        con,
        "SELECT count(*) FROM pg_attribute WHERE attrelid=%s AND attnum>0 "
        "AND NOT attisdropped AND attgenerated='' AND attstorage!='p'",
        [oid],
    )[0][0]
    if toast and identity != "f" and not identity_default:
        raise TableInvalid(
            "identity_not_full",
            f"{name}: set REPLICA IDENTITY FULL for TOAST-capable columns; "
            f"{OWNER}{full_statement(name)}",
        )
    if kind == "p":
        leaves = query(
            con,
            "SELECT c.oid,c.oid::regclass::text,c.relreplident,"
            "EXISTS(SELECT 1 FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 "
            "AND NOT a.attisdropped AND a.attgenerated='' AND a.attstorage!='p'),"
            "EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=c.oid AND (i.indisprimary OR i.indisreplident)) "
            "FROM pg_partition_tree(%s) t JOIN pg_class c ON c.oid=t.relid WHERE t.isleaf",
            [oid],
        )
        for _, leaf_name, leaf_identity, leaf_toast, leaf_key in leaves:
            if not leaf_key or leaf_identity == "n":
                raise TableInvalid(
                    "leaf_invalid",
                    f"{leaf_name}: a primary key or replica identity index is required",
                )
            if leaf_toast and leaf_identity != "f" and not identity_default:
                raise TableInvalid(
                    "leaf_invalid",
                    f"{leaf_name}: set REPLICA IDENTITY FULL on every TOAST-capable leaf "
                    f"partition; {OWNER}ALTER TABLE {leaf_name} REPLICA IDENTITY FULL;",
                )
    return dict(oid=oid, schema=schema, name=table, keys=key, **rls)


def qualifying_unique_indexes(con, oid):
    """Unique indexes PostgreSQL would accept for REPLICA IDENTITY USING INDEX: unique,
    valid, not deferrable, not partial, no expressions, every key column NOT NULL
    (INCLUDE columns aren't checked, as PostgreSQL doesn't). Smallest first (key column
    count, then size). Index names: an index lives in its table's schema,
    and REPLICA IDENTITY USING INDEX takes the bare name."""
    rows = query(
        con,
        "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid "
        "WHERE i.indrelid=%s "
        "AND i.indisunique AND i.indisvalid AND i.indimmediate AND i.indpred IS NULL "
        "AND i.indexprs IS NULL AND 0 <> ALL (i.indkey) AND NOT EXISTS ("
        "SELECT 1 FROM unnest(i.indkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a "
        "ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
        "WHERE k.ord<=i.indnkeyatts AND NOT a.attnotnull) "
        "ORDER BY i.indnkeyatts,pg_relation_size(i.indexrelid),c.relname",
        [oid],
    )
    return [r[0] for r in rows]


def sql_name(identifier):
    """A PostgreSQL identifier as the owner would type it: bare when it is plainly a
    lowercase identifier, else quoted. Approximate: a reserved word stays bare (which
    PostgreSQL may reject), and a name it quotes might not have needed quoting."""
    plain = identifier.isascii() and identifier.isidentifier() and identifier == identifier.lower()
    return identifier if plain else '"' + identifier.replace('"', '""') + '"'


def sql_table(name):
    schema, table = table_name(name)
    return f"{sql_name(schema)}.{sql_name(table)}"


def identity_statements(name, indexes):
    """The owner's statements that give a keyless table a key from a qualifying index."""
    return [
        f"ALTER TABLE {sql_table(name)} REPLICA IDENTITY USING INDEX {sql_name(i)};"
        for i in indexes
    ]


def full_statement(name):
    return f"ALTER TABLE {sql_table(name)} REPLICA IDENTITY FULL;"


# Refusals name the exact SQL a human runs with their own client: the agent and the
# Flights never need admin credentials (docs/setup-manual.md, the DBA script).
OWNER = "ask the table's owner (the DBA) to run: "
OWNERS = "ask the tables' owner (the DBA) to run:\n"


def current_role(con):
    return sql_name(query(con, "SELECT current_user")[0][0])


def grant_select(con, name):
    return f"GRANT SELECT ON {sql_table(name)} TO {current_role(con)};"


def no_select(con, name):
    return TableInvalid(
        "no_select",
        f"{name}: the role this Flight connects as can't read it; {OWNER}{grant_select(con, name)}",
    )


def qualified_names(pairs):
    """(schema, name) pairs as the owner would type them, for a statement."""
    return ", ".join(f"{sql_name(schema)}.{sql_name(name)}" for schema, name in pairs)


def add_tables(publication, pairs):
    return f"ALTER PUBLICATION {sql_name(publication)} ADD TABLE {qualified_names(pairs)};"


def registered_slot_missing(slot):
    """A registered source's slot is gone (the approved text). Preflight never re-creates it:
    a new slot starts at the current position, so the changes since the old slot's confirmed
    position would be skipped without a new epoch or a resync."""
    return (
        f"the replication slot {slot} is missing, and this source is already registered: the "
        "changes since the slot's last confirmed position can't be read. Use the \"Recover "
        "slot\" action (the epoch Flight's recover-slot), then resync every table. Preflight "
        "never re-creates a registered source's slot: a new slot would start at the current "
        "position and skip those changes without a trace."
    )


def provisioning_plan(con, config, ddl, missing):
    """Who creates the missing objects, and the exact SQL. On RDS only the tables' owner
    can create a publication for them, so the owner creates the heartbeat (granting this
    role what ingest needs on it) and the publication; preflight with
    CDC_CREATE_OBJECTS=1 then creates only the slot, which needs replication rights."""
    owner = []
    if "heartbeat table" in missing:
        owner += [
            ddl[0].as_string(con) + ";",
            f"GRANT SELECT, INSERT, UPDATE ON {sql_table(config.heartbeat)} "
            f"TO {current_role(con)};",
        ]
    if "publication" in missing:
        owner.append(ddl[1].as_string(con) + ";")
    text = OWNERS + "\n".join(owner) if owner else ""
    if "replication slot" in missing:
        slot = (
            "the replication slot: run preflight with CDC_CREATE_OBJECTS=1, which creates "
            "only what is missing (this role can create the slot)"
        )
        text = f"{text}\nthen {slot}" if text else slot
    return text


def membership_plan(con, config, members, wanted, ddl):
    """The first registration's publication must list exactly the configured tables and
    the heartbeat: the statements that make it so, or the alternatives. A missing
    heartbeat (no OID yet) is created by the owner, then added."""

    def pairs(oids):
        return sorted(filter(None, (relation_name(con, oid) for oid in oids)))

    lines = []
    if None in wanted:
        lines += [
            ddl[0].as_string(con) + ";",
            f"GRANT SELECT, INSERT, UPDATE ON {sql_table(config.heartbeat)} "
            f"TO {current_role(con)};",
            add_tables(config.publication, [table_name(config.heartbeat)]),
        ]
        wanted = wanted - {None}
    if wanted - members:
        lines.append(add_tables(config.publication, pairs(wanted - members)))
    if members - wanted:
        extra = qualified_names(pairs(members - wanted))
        lines += [
            f"-- only if no other subscriber or source uses {sql_name(config.publication)}:",
            f"ALTER PUBLICATION {sql_name(config.publication)} DROP TABLE {extra};",
        ]
    return (
        "publication membership differs from the configured tables and heartbeat; "
        "use a publication of its own (CDC_PUBLICATION), or list every published table in "
        "CDC_TABLES, or " + OWNERS + "\n".join(lines)
    )


def can_provision(con, config, missing, owned_oids):
    """Whether this role can create the missing heartbeat and publication itself:
    CREATE on the heartbeat's schema, CREATE on the database, and ownership of every
    table the publication lists (PostgreSQL's rule; on RDS the replication role
    usually owns none)."""
    if (
        "heartbeat table" in missing
        and not query(
            con,
            "SELECT coalesce((SELECT has_schema_privilege(oid,'CREATE') FROM pg_namespace "
            "WHERE nspname=%s),false)",
            [table_name(config.heartbeat)[0]],
        )[0][0]
    ):
        return False
    if "publication" in missing:
        if not query(con, "SELECT has_database_privilege(current_database(),'CREATE')")[0][0]:
            return False
        if (
            owned_oids
            and not query(
                con,
                "SELECT coalesce(bool_and(pg_has_role(current_user,c.relowner,'USAGE')),true) "
                "FROM pg_class c WHERE c.oid=ANY(%s::oid[])",
                [list(owned_oids)],
            )[0][0]
        ):
            return False
    return True


def keyless_advice(con, name, found, *, managed=False):
    """What a keyless table's owner can do, appended to its `no_key` message: a
    qualifying unique index first (capture it keyed), else insert-only capture. For a
    table already captured keyed (`managed`, which is published), restoring its key is the
    fix; append capture means removing it first. One index query per such table."""
    oid, kind, identity, _ = found
    indexes = qualifying_unique_indexes(con, oid)
    if indexes:
        return (
            "; it has a unique index that can be its key, so capture it keyed: run "
            + " or ".join(identity_statements(name, indexes))
        )
    if managed:
        if kind == "p":
            return "; restore its key"  # a keyless partitioned table can't be appended
        return "; restore its key, or remove it and add it in append mode"
    if kind == "p":
        return "; a keyless partitioned table can't be captured: add a key"
    if identity == "f":
        return "; or capture it insert-only: add it in append mode"
    return (
        f"; or capture it insert-only: run {full_statement(name)} before the table joins "
        "the publication, then add it in append mode"
    )


def check_row_security(con, name, oid, *, managed=False):
    """Row-level security (row_security.py): refuse (`row_security`) a table the role
    can't read in full. A captured table (`managed`) isn't held: its changes still apply
    (the WAL isn't filtered) and a resync is refused, so it's reported instead, as a
    warning: {"row_security": text}, which check() moves to its warnings."""
    current = row_security.state(con, oid)
    why = row_security.refusal(name, current)
    if why is None:
        return {}
    if managed:
        return {"row_security": row_security.report(name, current)}
    raise TableInvalid("row_security", why)


def validate_append(con, name, found, *, managed=False):
    """add-table's checks for append (insert-only) capture of a keyless table: ordinary
    (a keyless partitioned table is refused: FULL on the root reaches no leaf), readable,
    and REPLICA IDENTITY FULL (published without it, its UPDATE and DELETE fail on the
    source). `found` is resolve()'s row. A key that appears after add doesn't matter."""
    if not found:
        raise PreflightError(f"{name}: table does not exist or is not an ordinary table")
    oid, kind, identity, can_select = found
    if kind == "p":
        raise TableInvalid(
            "append_partitioned", f"{name}: a keyless partitioned table can't be captured"
        )
    if kind != "r":
        raise TableInvalid("invalid_kind", f"{name}: not an ordinary table (relkind {kind})")
    if not can_select:
        raise no_select(con, name)
    rls = check_row_security(con, name, oid, managed=managed)
    if identity != "f":
        raise TableInvalid(
            "append_identity",
            f"{name}: append mode needs REPLICA IDENTITY FULL; {OWNER}{full_statement(name)}",
        )
    schema, table = table_name(name)
    return dict(oid=oid, schema=schema, name=table, keys=(), append=True, **rls)


def observed_empty(con, table):
    """Whether the table is empty, read as the backfill reads it (row_security.py): a
    table that can't be read in full now, or whose row-level security changes during the
    read, is never "empty" (False: it then needs a full backfill)."""
    statement = sql.SQL("SELECT NOT EXISTS (SELECT 1 FROM {})").format(
        sql.Identifier(table["schema"], table["name"])
    )
    # READ COMMITTED whatever the session default: guarded_read's checks run here.
    query(con, "BEGIN ISOLATION LEVEL READ COMMITTED")
    try:
        with row_security.guarded_read(con, con, table["oid"], table["schema"], table["name"]):
            empty = query(con, statement)[0][0]
    except row_security.Refused:
        empty = False
    except psycopg2.errors.InsufficientPrivilege as exc:
        # row_security=off refused a filtered read (or SELECT is gone): never "empty".
        logger.info(
            "%s: emptiness not observed (%s); treated as not empty",
            table["name"],
            type(exc).__name__,
        )
        empty = False
    finally:
        query(con, "ROLLBACK")
    return empty


def classify(con, config, registry, identity_default=False):
    """Configured tables against the registry, by OID (the registry is the truth).

    Each registered table not removed or unmanaged:
    - found under its registered name with its OID: present, validated as usual;
    - its OID gone: held `dropped`, or `replaced` if another table now has the name;
    - its OID under another name: held `renamed`. It still exists, so its key is
      still tracked by OID (a key change during the hold must not be missed).
    CDC_TABLES, if set, is a declaration: a removed or former name is stale (ignored
    and reported); an unknown name is refused (run add-table); an active table it
    omits is captured and reported. Unset, there's nothing to check.
    """
    heartbeat = config.heartbeat
    tables, held, present, names = [], {}, [], {}
    for row in registry:
        name = f"{row['schema_name']}.{row['table_name']}"
        if row["held_reason"] in ("removed", "unmanaged") or name == heartbeat:
            continue
        oid = row["relation_id"]
        names[oid] = (row["schema_name"], row["table_name"])
        found = resolve(con, row["schema_name"], row["table_name"])
        append = row.get("capture_mode") == "append"
        if found and found[0] == oid and append:
            # Keyless append capture: its own checks, and never key-tracked (a key
            # that appears later doesn't change the mode).
            try:
                tables.append(validate_append(con, name, found, managed=True))
                present.append(oid)
            except TableInvalid as exc:
                held[oid] = (exc.reason, str(exc))
            continue
        if found and found[0] == oid:
            try:
                tables.append(
                    validate_table(
                        con, name, found, managed=True, identity_default=identity_default
                    )
                )
                present.append(oid)
            except TableInvalid as exc:
                # One table failing a check holds alone; the source keeps running.
                held[oid] = (exc.reason, str(exc))
                keys = catalog_key(con, oid)
                if keys:  # still tracked by OID while it has a key
                    tables.append(
                        dict(
                            oid=oid,
                            schema=row["schema_name"],
                            name=row["table_name"],
                            keys=keys,
                            held=True,
                        )
                    )
            continue
        current = relation_name(con, oid)
        if current is None:
            held[oid] = (
                ("replaced", f"{name} is now a different table")
                if found
                else ("dropped", f"{name} was dropped")
            )
        else:
            held[oid] = ("renamed", renamed_detail(current[0], current[1]))
            tables.append(
                dict(
                    oid=oid,
                    schema=current[0],
                    name=current[1],
                    keys=() if append else catalog_key(con, oid),
                    held=True,
                    append=append,
                )
            )
    # Later rows win: an active row over a removed one of the same name.
    order = sorted(registry, key=lambda r: r["held_reason"] != "removed")
    known = {
        f"{r['schema_name']}.{r['table_name']}": r for r in order if r["held_reason"] != "unmanaged"
    }
    formers = {r["former_name"] for r in registry if r["former_name"]}
    stale = []
    for name in config.tables:
        row = known.get(name)
        if row is None and name not in formers:
            raise PreflightError(f"{name} is not registered for this source; run add-table")
        if row is None or row["held_reason"] == "removed":
            stale.append(name)
    undeclared = sorted(
        name
        for name, row in known.items()
        if config.tables and row["held_reason"] is None and name not in (heartbeat, *config.tables)
    )
    return tables, held, present, stale, undeclared, names


POOLER = (
    "connection poolers can't carry logical replication; use the database's direct endpoint "
    "(on Supabase: db.<project-ref>.supabase.co, which needs the IPv4 add-on)"
)
IPV6_ONLY = (
    "the database host resolves only to IPv6 addresses, and MotherDuck Flights connect over "
    "IPv4; use an endpoint with an IPv4 address (some providers sell one as an add-on, for "
    "example Supabase's IPv4 add-on)"
)
NO_ADDRESS = (
    "the database host doesn't resolve to any address; check the host name in the secret's DSN"
)


# getaddrinfo's definite "this name has no address of that family" answers (the last two
# are platform-dependent). Any other failure (EAI_AGAIN, EAI_FAIL, ...) may be temporary,
# so it gets the general text, never advice about the host or the provider.
NO_SUCH_ADDRESS = tuple(
    code
    for code in (
        socket.EAI_NONAME,
        getattr(socket, "EAI_NODATA", None),
        getattr(socket, "EAI_ADDRFAMILY", None),
    )
    if code is not None
)
NO_IPV4 = "direct host has no reachable IPv4 DNS address"


def _lookup(host, port, family):
    """True: addresses; False: definitely none of that family; None: the lookup failed
    in another (possibly temporary) way."""
    try:
        socket.getaddrinfo(host, int(port), family, socket.SOCK_STREAM)
        return True
    except socket.gaierror as exc:
        return False if exc.errno in NO_SUCH_ADDRESS else None
    except OSError:
        return None


def ipv4_refusal(host, port=5432):
    """Why a Flight can't reach `host` over IPv4, or None. Flights have no IPv6 route, so
    a host with only AAAA records is told apart from one that doesn't resolve at all;
    only definite answers are classified. The host itself is never in the message (it
    comes from the DSN)."""
    ipv4 = _lookup(host, port, socket.AF_INET)
    if ipv4:
        return None
    if ipv4 is None:
        return NO_IPV4
    ipv6 = _lookup(host, port, socket.AF_INET6)
    if ipv6 is None:
        return NO_IPV4
    return IPV6_ONLY if ipv6 else NO_ADDRESS


def check(
    config,
    *,
    create_objects=False,
    slot=None,
    fault=None,
    registry=None,
    rehearse=False,
    identity_default=False,
    rehearse_slot=True,
    idle_gap_s=None,
):
    """Validate the source. `slot` is the registered epoch's slot when it differs
    from the configured base name (after a slot-loss epoch transition). `fault` is
    called with a stage name after each group of checks (progress lines).

    `registry` (the ingest log's tables rows) makes the registry the truth for which
    tables are captured: a registered table that disappeared holds instead of
    refusing the source (see classify). Without it (the first registration) every
    configured table must be valid.

    `rehearse` (with create_objects): every check, including whether this role can create
    the missing objects, then return None before creating anything. A fresh store runs it
    before writing its bootstrap marker, so a refusal leaves no incomplete bootstrap.

    `rehearse_slot` (external mode): False skips the rehearsal's standby slot creation, which
    can wait for the primary (report mode: setup's `heartbeat` item stands in for that wait's
    precondition).

    `idle_gap_s`: the ingest schedule's longest gap in seconds (or a function returning it,
    called only on PostgreSQL 18 with idle_replication_slot_timeout set), for that setting's
    check (idle_timeout.py). None: the default */3."""
    if rehearse and not create_objects:
        raise ValueError("rehearse is only for create_objects")
    fault = fault or (lambda stage: None)
    if slot is not None and slot != config.slot:
        config = replace(config, slot=slot)
    options = parse_dsn(config.dsn)
    host = options.get("host", "")
    port = options.get("port", "5432")
    external = config.heartbeat_writer == "external"
    if external:
        from cdc_flight.sources.postgres import (
            standby,  # external mode only (table-membership cuts it)
        )
    timeline = reached = None  # external mode: from the replication session
    if external and standby.endpoint_refusal(host):
        raise PreflightError(standby.endpoint_refusal(host))
    if not config.allow_local:
        if not host or host.startswith("/") or host in ("localhost", "127.0.0.1", "::1"):
            raise PreflightError("use a direct IPv4 Postgres host reachable from the Flight region")
        if "pooler" in host.lower() or port in ("6432", "6543"):
            raise PreflightError(POOLER)
        # A baked Flight forces verify-full whatever the DSN says (connection_options).
        if not pg_ca.baked() and options.get("sslmode", "require") not in (
            "require",
            "verify-ca",
            "verify-full",
        ):
            raise PreflightError("TLS is required for remote Postgres connections")
        # Through a tunnel the bastion resolves the host (often a private name): the channel
        # probe below replaces this check.
        if not ssh_tunnel.baked():
            why = ipv4_refusal(host, port)
            if why:
                raise PreflightError(why)
    if ssh_tunnel.baked():
        # Each tunnel step has its own error (ssh_tunnel E1-E10), before any PostgreSQL
        # connection: the DSN target, the bastion, its host key, the key, the forward.
        try:
            ssh_tunnel.probe(*ssh_tunnel.check_target(options, config.allow_local))
        except ssh_tunnel.TunnelError as exc:
            raise PreflightError(str(exc)) from None
    fault("after_endpoint")
    if pg_ca.baked():
        # Defense in depth: a baked Flight connects only with verify-full against its
        # own roots (connection_options forces it; this guards a future refactor).
        effective = connection_options(config)
        if (
            effective.get("sslmode") != "verify-full"
            or effective.get("sslrootcert") != pg_ca.ca_file()
        ):
            raise PreflightError("this Flight requires verify-full TLS with its baked CA")
    con = connect(config)
    try:
        fault("after_connect")
        version = int(query(con, "SHOW server_version_num")[0][0])
        if version < 130000:
            raise PreflightError("PostgreSQL 13 or newer is required")
        # Before wal_level: on an Aurora reader its advice can't work (standby.AURORA_READER).
        from cdc_flight.sources.postgres.standby import AURORA_READER, aurora_reader

        if aurora_reader(con):
            raise PreflightError(AURORA_READER)
        if query(con, "SHOW wal_level")[0][0] != "logical":
            raise PreflightError("set wal_level=logical and restart PostgreSQL")
        if query(con, "SHOW server_encoding")[0][0] != "UTF8":
            raise PreflightError("server_encoding must be UTF8")
        check_formats(lambda name: query(con, "SHOW " + name)[0][0])
        # PostgreSQL 18's idle slot timeout: one no longer than the gap between ingest runs loses
        # the slot between runs, so every run refuses it, before any slot is created.
        idle = idle_timeout.check(con, idle_gap_s)
        if idle and idle[0] == "refuse":
            raise PreflightError(idle[1])
        fault("after_server")
        # Capability testing also supports managed-provider replication roles whose
        # pg_roles.rolreplication bit is false. Fail before provisioning anything.
        try:
            repl = connect(config, replication=True)
            try:
                with repl.cursor() as cur:
                    cur.execute("IDENTIFY_SYSTEM")
                    identified = cur.fetchone()
                    system_id = identified[0]
                    if external:
                        # The timeline, and the address this session reached: the
                        # regular session must have reached the same server.
                        timeline = int(identified[1])
                        cur.execute("SELECT host(inet_server_addr()),inet_server_port()")
                        reached = cur.fetchone()

                    def show(name):
                        cur.execute("SHOW " + name)
                        return cur.fetchone()[0]

                    # pgoutput renders values in the walsender session, whose
                    # settings can differ from a regular session's (DSN options).
                    check_formats(show)
            finally:
                repl.close()
        except psycopg2.Error as exc:
            if external:
                raise PreflightError(
                    "grant replication capability and allow direct replication connections "
                    f"to the standby (on RDS, on the primary: GRANT rds_replication TO "
                    f"{current_role(con)};)"
                ) from exc
            raise PreflightError(
                "grant replication capability and allow direct replication connections"
            ) from exc
        in_recovery = query(con, "SELECT pg_is_in_recovery()")[0][0]
        if in_recovery and not external:
            raise PreflightError(
                "this server is a standby: capturing from a standby needs "
                "CDC_HEARTBEAT_WRITER=external and the heartbeat job on the primary"
            )
        if external and not in_recovery:
            raise PreflightError(
                "CDC_HEARTBEAT_WRITER=external is for a standby in this release, and this "
                "server is a primary (promotion and failover aren't supported)"
            )
        standby_warnings = standby.standby_checks(con, version, reached) if external else []
        fault("after_replication")
        tables, held, present, stale, undeclared, held_names = [], {}, [], [], [], {}
        if not registry:
            # The first registration: every configured table must be valid now, and
            # CDC_TABLES (optional afterwards; the registry is the table set) names them.
            if not config.tables:
                raise PreflightError("CDC_TABLES is required to register")
            # A first registration: `identity_default` from the Flights the deploy put in
            # cdc_ops (bootstrap.deployed), which it records with the registration.
            for name in config.tables:
                found = resolve(con, *table_name(name))
                tables.append(validate_table(con, name, found, identity_default=identity_default))
        else:
            tables, held, present, stale, undeclared, held_names = classify(
                con, config, registry, identity_default
            )
        fault("after_tables")
        # The publication's tables, for the DDL plan: CDC_TABLES at the first
        # registration, else every registered table that still exists (CDC_TABLES may
        # be unset). Held ones too: a renamed table, under its current name, resumes
        # from its checkpoint when relabelled, so leaving it out would lose its changes.
        ddl = ddl_plan(config, registry and [f"{t['schema']}.{t['name']}" for t in tables])
        missing = []
        heartbeat = query(con, "SELECT to_regclass(%s)::oid", [config.heartbeat])[0][0]
        if heartbeat:
            why = row_security.heartbeat_refusal(
                config.heartbeat, row_security.state(con, heartbeat)
            )
            if why:
                raise PreflightError(why)
        pub = query(
            con,
            "SELECT puballtables,pubinsert,pubupdate,pubdelete,pubtruncate,pubviaroot "
            "FROM pg_publication WHERE pubname=%s",
            [config.publication],
        )
        slot = query(
            con,
            "SELECT plugin,database,active,confirmed_flush_lsn,wal_status "
            "FROM pg_replication_slots WHERE slot_name=%s",
            [config.slot],
        )
        if not heartbeat:
            missing.append("heartbeat table")
        if not pub:
            missing.append("publication")
        if not slot:
            missing.append("replication slot")
            if registry is not None:
                # Registered (a store exists): only the epoch Flight's recover-slot may make
                # a new slot, as a new epoch. Refused with or without create_objects, before
                # anything is created.
                fault("objects_missing")
                raise PreflightError(registered_slot_missing(config.slot))
        if external and (not heartbeat or not pub):
            # The DBA makes these on the primary; a standby can't create anything.
            fault("objects_missing")
            names = (registry and [f"{t['schema']}.{t['name']}" for t in tables]) or config.tables
            raise PreflightError(
                "missing "
                + ", ".join(m for m in missing if m != "replication slot")
                + "; "
                + standby.primary_setup_sql(config, names)
            )
        if missing and not create_objects:
            fault("objects_missing")
            raise PreflightError(
                "missing "
                + ", ".join(missing)
                + "; "
                + provisioning_plan(con, config, ddl, missing)
            )
        # Validate existing objects before making any new ones.
        if pub and pub[0][0]:
            raise PreflightError(
                "publication must explicitly list tables (it is FOR ALL TABLES); use a "
                "publication of its own (CDC_PUBLICATION), or, only if no other subscriber or "
                f"source uses {sql_name(config.publication)}, "
                + OWNERS
                + f"DROP PUBLICATION {sql_name(config.publication)};\n"
                + ddl[1].as_string(con)
                + ";"
            )
        if pub and not all(pub[0][1:]):
            raise PreflightError(
                "publication must publish insert/update/delete/truncate via roots; use a "
                "publication of its own (CDC_PUBLICATION), or, only if no other subscriber or "
                f"source uses {sql_name(config.publication)}, "
                + OWNER
                + f"ALTER PUBLICATION {sql_name(config.publication)} SET (publish = "
                "'insert, update, delete, truncate', publish_via_partition_root = true);"
            )
        if pub:
            check_publication_options(con, version, config.publication)
        if slot and (
            slot[0][0] != "pgoutput" or slot[0][1] != query(con, "SELECT current_database()")[0][0]
        ):
            raise PreflightError("slot must use pgoutput and belong to this database")
        if slot and slot[0][4] == "lost":
            raise PreflightError("replication slot is lost; explicit source resync is required")
        if slot and external:
            standby.standby_slot_check(con, version, config.slot)
        if not slot:
            available = query(
                con,
                "SELECT current_setting('max_replication_slots')::int-count(*) FROM pg_replication_slots",
            )[0][0]
            if available <= 0:
                raise PreflightError("increase max_replication_slots before provisioning")
        # Check every existing object before provisioning missing ones.
        if heartbeat:
            columns = query(
                con,
                "SELECT attname,atttypid,attnotnull FROM pg_attribute WHERE attrelid=%s "
                "AND attnum>0 AND NOT attisdropped ORDER BY attnum",
                [heartbeat],
            )
            primary = query(
                con,
                "SELECT array_agg(a.attname ORDER BY k.ord) "
                "FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(num,ord) "
                "JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num "
                "WHERE i.indrelid=%s AND i.indisprimary GROUP BY i.indexrelid",
                [heartbeat],
            )
            if columns != [("id", 25, True), ("marker", 25, True)] or primary != [(["id"],)]:
                raise PreflightError("heartbeat requires id text PRIMARY KEY, marker text NOT NULL")
            # External mode only reads it: the primary's job writes it.
            lacking = [
                privilege
                for privilege in (("SELECT",) if external else ("SELECT", "INSERT", "UPDATE"))
                if not query(con, "SELECT has_table_privilege(%s,%s)", [heartbeat, privilege])[0][0]
            ]
            if lacking:
                raise PreflightError(
                    f"the role this Flight connects as needs {', '.join(lacking)} on the "
                    f"heartbeat table; {OWNER}GRANT {', '.join(lacking)} ON "
                    f"{sql_table(config.heartbeat)} TO {current_role(con)};"
                )
        unmanaged = []
        if pub:
            # Membership by OID: names change, OIDs don't.
            members = {
                oid
                for (oid,) in query(
                    con,
                    "SELECT r.prrelid FROM pg_publication_rel r JOIN pg_publication p "
                    "ON p.oid=r.prpubid WHERE p.pubname=%s",
                    [config.publication],
                )
            }
            active = {t["oid"] for t in tables if not t.get("held")}
            if not registry:
                if members != active | {heartbeat}:
                    raise PreflightError(
                        membership_plan(con, config, members, active | {heartbeat}, ddl)
                    )
            else:
                if heartbeat not in members:
                    raise PreflightError(
                        "the heartbeat table must stay in the publication; "
                        + OWNER
                        + add_tables(config.publication, [table_name(config.heartbeat)])
                    )
                # A table taken out of the publication holds; it doesn't stop the source.
                for t in tables:
                    if not t.get("held") and t["oid"] not in members:
                        held[t["oid"]] = (
                            "unpublished",
                            f"{t['schema']}.{t['name']} is not in the publication: "
                            + OWNER
                            + add_tables(config.publication, [(t["schema"], t["name"])])
                            + " Or remove-table.",
                        )
                tables = [t for t in tables if t["oid"] not in held or t.get("held")]
                present = [oid for oid in present if oid not in held]
                registered = {r["relation_id"] for r in registry}
                # Members nobody registered (a recreated table, a DBA's addition) are
                # registered `unmanaged` by ingest: logged, never applied, reported.
                for oid in sorted(members - registered - {heartbeat}):
                    where = relation_name(con, oid)
                    if where:
                        unmanaged.append(
                            dict(
                                oid=oid,
                                schema=where[0],
                                name=where[1],
                                keys=catalog_key(con, oid) or [],
                            )
                        )
            if version >= 150000:
                filtered = query(
                    con,
                    "SELECT r.prrelid,r.prqual IS NOT NULL,r.prattrs IS NOT NULL "
                    "FROM pg_publication_rel r JOIN pg_publication p ON p.oid=r.prpubid "
                    "WHERE p.pubname=%s AND (r.prqual IS NOT NULL OR r.prattrs IS NOT NULL)",
                    [config.publication],
                )
                if filtered and (not registry or any(o == heartbeat for o, _, _ in filtered)):
                    raise PreflightError("publication row filters and column lists are unsupported")
                for oid, row_filter, columns in filtered:
                    # Per table: that table holds. The detail names the kind, never its SQL.
                    kinds = " and ".join(
                        k for k, on in (("row filter", row_filter), ("column list", columns)) if on
                    )
                    held.setdefault(
                        oid, ("publication_filter", f"the publication has a {kinds} on this table")
                    )
                    present = [o for o in present if o != oid]
                    for t in tables:
                        if t["oid"] == oid:
                            t["held"] = True
        available_senders = query(
            con, "SELECT current_setting('max_wal_senders')::int-count(*) FROM pg_stat_replication"
        )[0][0]
        if available_senders <= 0:
            raise PreflightError("increase max_wal_senders or free a replication connection")
        owner_objects = [m for m in missing if m != "replication slot"]
        if owner_objects:
            listed = [t["oid"] for t in tables] + ([heartbeat] if heartbeat else [])
            if not can_provision(con, config, owner_objects, listed):
                fault("objects_missing")
                raise PreflightError(
                    f"this role can't create the {' and '.join(owner_objects)}; "
                    + provisioning_plan(con, config, ddl, missing)
                )
        if rehearse:
            if external and not slot and rehearse_slot:
                # Before the store's bootstrap marker: a timed-out wait
                # leaves nothing behind, so waiting_for_primary is retryable. Only with
                # create_objects (rehearse requires it).
                standby.create_standby_slot(con, config)
                return {"slot": True}
            return None
        created = {}
        if not heartbeat:
            query(con, ddl[0])
            created["heartbeat"] = True
            heartbeat = query(con, "SELECT to_regclass(%s)::oid", [config.heartbeat])[0][0]
        if not pub:
            query(con, ddl[1])
            created["publication"] = True
        if not slot and external:
            standby.create_standby_slot(con, config)
            created["slot"] = True
        elif not slot:
            try:
                capture.create_slot(con, config.slot, publication=config.publication)
            except SlotUnusable as exc:
                raise PreflightError(str(exc)) from None
            created["slot"] = True
        if missing:
            fault("after_objects_created")
        else:
            fault("after_objects_present")
        initial = query(
            con,
            "SELECT confirmed_flush_lsn-'0/0'::pg_lsn FROM pg_replication_slots WHERE slot_name=%s",
            [config.slot],
        )[0][0]
        # The slot exists now. A table empty at this moment has every earlier row's
        # delete in the log from the registered start, so a log-only generation is
        # exact for it. Registration keeps only the first observation.
        for table in tables:
            table["empty"] = observed_empty(con, table)
        database_oid = query(con, "SELECT oid FROM pg_database WHERE datname=current_database()")[
            0
        ][0]
        tables.append(
            dict(
                oid=heartbeat,
                schema=table_name(config.heartbeat)[0],
                name=table_name(config.heartbeat)[1],
                keys=["id"],
                empty=None,
            )
        )
        warnings = [t.pop("row_security") for t in tables if "row_security" in t]
        if query(con, "SHOW max_slot_wal_keep_size")[0][0] == "-1":
            warnings.append(
                "max_slot_wal_keep_size is unlimited; size source WAL retention explicitly"
            )
        if idle and idle[0] == "warn":
            warnings.append(idle[1])
        warnings.append(
            failover_warning(
                external=external, aurora=not external and is_aurora(con), version=version
            )
        )
        warnings += standby_warnings
        if ssh_tunnel.kex_warning():
            warnings.append(ssh_tunnel.kex_warning())
        return SourceInfo(
            (system_id, database_oid),
            int(initial),
            tables,
            heartbeat,
            warnings,
            held=held,
            held_names={oid: held_names[oid] for oid in held if oid in held_names},
            present=present,
            unmanaged=unmanaged,
            stale=stale,
            undeclared=undeclared,
            created=created,
            timeline=timeline if external else None,
        )
    finally:
        con.close()


# Report mode (the Setup Flight's `check`, at stop B): the public items' ids. The server ones are
# the setup checklist's ids, so a failing one sends setup back to stop A.
REPORT_SERVER_ITEMS = ("wal_level", "wal_cap", "slots", "senders")
# `idle_timeout` (PostgreSQL 18, only when set) follows `wal_cap` in both lists' reports.
REPORT_ITEMS = (
    "version",
    "encoding",
    *REPORT_SERVER_ITEMS,
    "slot_leftover",
    "tables",
    "rehearsal",
)
# On a read replica (external mode): the same items read on the replica, PostgreSQL 16 or later,
# and the replica's own. `upstream_slot` is a warning (as `wal_cap` is): it never blocks `ready`.
STANDBY_REPORT_ITEMS = (
    "version",
    "encoding",
    "wal_level",
    "replica",
    "feedback",
    "endpoint",
    "upstream_slot",
    "wal_cap",
    "slots",
    "senders",
    "slot_leftover",
    "tables",
    "heartbeat",
    "rehearsal",
)
WARNING_ITEMS = ("wal_cap", "upstream_slot")


def _report_table(con, name, *, identity_default):
    """One configured table's owner-only report: its key, replica identity, TOAST-capable
    columns, row-level security and, if preflight would refuse it, the reason."""
    row = dict(table=name, ok=False, reason=None, keys=None, identity=None, toast=None)
    found = resolve(con, *table_name(name))
    if not found:
        return dict(row, reason="missing")
    row["identity"] = {"d": "default", "n": "nothing", "f": "full", "i": "index"}.get(found[2])
    if found[3]:
        row["keys"] = catalog_key(con, found[0]) or []
        row["toast"] = bool(
            query(
                con,
                "SELECT count(*) FROM pg_attribute WHERE attrelid=%s AND attnum>0 "
                "AND NOT attisdropped AND attgenerated='' AND attstorage!='p'",
                [found[0]],
            )[0][0]
        )
    try:
        validate_table(con, name, found, identity_default=identity_default)
    except TableInvalid as exc:
        return dict(row, reason=exc.reason, detail=str(exc))
    except PreflightError as exc:
        return dict(row, reason="invalid", detail=str(exc))
    return dict(row, ok=True)


def _report_server(con, slot, *, min_version=130000):
    """The public server items: (id, ok, value), every value a setting or a count."""
    version = int(query(con, "SHOW server_version_num")[0][0])
    slots_max, slots_used, has_slot = query(
        con,
        "SELECT current_setting('max_replication_slots')::int,count(*),"
        "coalesce(bool_or(slot_name=%s),false) FROM pg_replication_slots",
        [slot],
    )[0]
    senders_max, senders_used = query(
        con, "SELECT current_setting('max_wal_senders')::int,count(*) FROM pg_stat_replication"
    )[0]
    wal_level = query(con, "SHOW wal_level")[0][0]
    wal_cap = query(con, "SHOW max_slot_wal_keep_size")[0][0]
    encoding = query(con, "SHOW server_encoding")[0][0]
    return [
        dict(id="version", ok=version >= min_version, value=str(version // 10000)),
        dict(id="encoding", ok=encoding == "UTF8", value=encoding),
        dict(id="wal_level", ok=wal_level == "logical", value=wal_level),
        dict(id="wal_cap", ok=wal_cap != "-1", value=wal_cap),
        # Free for this source's slot: one free, or the slot already exists.
        dict(
            id="slots",
            ok=has_slot or slots_used < slots_max,
            value=f"{slots_max - slots_used}/{slots_max}",
        ),
        dict(
            id="senders",
            ok=senders_used < senders_max,
            value=f"{senders_max - senders_used}/{senders_max}",
        ),
        # A new source's slot left by an earlier setup: preflight would adopt it silently (its
        # registration would record created.slot false, so Delete source wouldn't drop it). The
        # DBA drops it first.
        dict(id="slot_leftover", ok=not has_slot, value="exists" if has_slot else None),
    ]


# The approved text for a leftover slot (owner-only: it names the slot), with its guarded drop.
SLOT_LEFTOVER = (
    "A replication slot {slot} already exists on your PostgreSQL server, left by an earlier setup "
    "of {source}. Setup won't reuse it, because nothing would ever drop it. A DBA checks that "
    "nothing reads it and drops it: {drop} Then run the check again."
)


def slot_leftover_text(config):
    """SLOT_LEFTOVER for this source, with the DBA's guarded drop (printed, never executed).
    config.slot is an identifier (IngestConfig checks it), so it quotes as a literal."""
    drop = (
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
        f"WHERE slot_name = '{config.slot}' AND NOT active;"
    )
    return SLOT_LEFTOVER.format(slot=config.slot, source=config.source_id, drop=drop)


def published_tables(con, config):
    """The publication's member tables, minus the heartbeat, as schema.table names: what the DBA
    script published after its phase 1 decisions."""
    rows = query(
        con,
        "SELECT schemaname,tablename FROM pg_publication_tables WHERE pubname=%s "
        "ORDER BY schemaname,tablename",
        [config.publication],
    )
    heartbeat = table_name(config.heartbeat)
    return tuple(f"{s}.{t}" for s, t in rows if (s, t) != heartbeat)


def _report_standby(con, config):
    """A read replica's own items (external mode), between `wal_level` and `wal_cap`: whether it
    is one (`replica`), `feedback`, `endpoint` and `upstream_slot`. Returns (items, texts,
    warnings): texts by item id, for the owner."""
    from cdc_flight.sources.postgres import standby  # external mode only

    host = parse_dsn(config.dsn).get("host", "")
    reached = None
    try:
        repl = connect(config, replication=True)
        try:
            with repl.cursor() as cur:
                cur.execute("SELECT host(inet_server_addr()),inet_server_port()")
                reached = cur.fetchone()
        finally:
            repl.close()
    except psycopg2.Error:
        reached = None  # the rehearsal reports the replication grant
    texts, warnings = {}, []
    recovery = standby.in_recovery(con)
    if not recovery:
        texts["replica"] = standby.PRIMARY_GIVEN
    feedback = query(con, "SHOW hot_standby_feedback")[0][0]
    endpoint, why, warning = standby.endpoint_item(con, host, reached)
    if why:
        texts["endpoint"] = why
    if warning:
        warnings.append(warning)
    upstream = bool(query(con, "SHOW primary_slot_name")[0][0])
    if not upstream:
        warnings.append(
            "primary_slot_name is empty on the standby: without a physical slot upstream the "
            "primary may remove WAL the standby still needs"
        )
    items = [
        dict(id="replica", ok=recovery, value=None),
        dict(
            id="feedback",
            ok=feedback == "on",
            value=feedback if feedback in ("on", "off") else None,
        ),
        endpoint,
        dict(id="upstream_slot", ok=upstream, value=None),
    ]
    return items, texts, warnings


def report(config, *, identity_default=True, sleep=time.sleep):
    """Report mode: what the first preflight would find, creating nothing. For a source not yet
    registered (the Setup Flight's check): a registered source's slot always reads as leftover.

    It runs preflight's rehearsal (every check, including whether the role could create what's
    missing, but nothing created: no slot, heartbeat or publication), then reads the server
    settings and each configured table, each reported on its own rather than stopping at the
    first refusal. Returns {"status": "report", "ready", "check": [{id, ok, value}], "full":
    {...}}. `check` is public-safe: ids and settings or counts, never a name or an address.
    `full` is the owner's: the rehearsal's message, each table's facts, and the address the
    server sees this Flight connect from (`client_addr`).

    `identity_default`: a new source is deployed by the current release, whose Flights all
    run releases.IDENTITY_DEFAULT, so a TOAST-capable table may keep the default identity.

    On a read replica (heartbeat_writer external) it reports STANDBY_REPORT_ITEMS: the
    rehearsal skips the slot (its creation can wait for the primary), and the `heartbeat`
    item (the primary's job, seen on the replica) stands in for that wait's precondition. It
    may re-read the heartbeat once, after one interval plus 15 s (`sleep`). `full` adds
    `texts` (the owner's text for each failing replica item) and `warnings`.

    With no configured tables (the Setup Flight's provisional deploy file), it reports on the
    publication's tables, minus the heartbeat."""
    external = config.heartbeat_writer == "external"
    if not config.tables:
        con = connect(config)
        try:
            config = replace(config, tables=published_tables(con, config))
        finally:
            con.close()
    try:
        check(
            config,
            create_objects=True,
            rehearse=True,
            identity_default=identity_default,
            rehearse_slot=not external,
        )
        rehearsal = None
    except PreflightError as exc:
        rehearsal = str(exc)
    texts, warnings = {}, []
    con = connect(config)
    try:
        items = _report_server(con, config.slot, min_version=160000 if external else 130000)
        if external:
            own, texts, warnings = _report_standby(con, config)
            at = next(n for n, i in enumerate(items) if i["id"] == "wal_level") + 1
            items[at:at] = own
        tables = [
            _report_table(con, name, identity_default=identity_default) for name in config.tables
        ]
        if external:
            from cdc_flight.sources.postgres import standby

            # On a primary given as the host, setup goes back to the answers: no 75 s wait.
            heartbeat, text, warning = standby.heartbeat_item(
                con, config, sleep=sleep if "replica" not in texts else None
            )
            if text:
                texts["heartbeat"] = text
            if warning:
                warnings.append(warning)
        # PostgreSQL 18's idle slot timeout, after wal_cap: only when it's set (0 is off, and before
        # 18 it doesn't exist), so a report without it is unchanged. Setup's check runs before the
        # source has an ingest schedule, so it compares against the default */3.
        idle_found = idle_timeout.read(con)
        client = query(con, "SELECT host(inet_client_addr())")[0][0]
    finally:
        con.close()
    idle_texts, idle_warnings = {}, []
    if idle_found and idle_found[0]:
        verdict = idle_timeout.assess(*idle_found)
        at = next(n for n, i in enumerate(items) if i["id"] == "wal_cap") + 1
        refused = bool(verdict) and verdict[0] == "refuse"
        items[at:at] = [dict(id="idle_timeout", ok=not refused, value=idle_found[1])]
        if refused:
            idle_texts["idle_timeout"] = verdict[1]
        elif verdict:
            idle_warnings.append(verdict[1])
    good = sum(t["ok"] for t in tables)
    items.append(
        dict(id="tables", ok=bool(tables) and good == len(tables), value=f"{good}/{len(tables)}")
    )
    if external:
        items.append(heartbeat)
    items.append(dict(id="rehearsal", ok=rehearsal is None, value=None))
    full = dict(rehearsal=rehearsal, tables=tables, client_addr=client)
    if external:
        full.update(texts={**texts, **idle_texts}, warnings=warnings + idle_warnings)
    elif idle_texts or idle_warnings:
        full.update(texts=idle_texts, warnings=idle_warnings)
    if not next(i["ok"] for i in items if i["id"] == "slot_leftover"):
        full["slot_leftover"] = slot_leftover_text(config)
    return dict(
        status="report",
        ready=all(i["ok"] for i in items if i["id"] not in WARNING_ITEMS),
        check=items,
        full=full,
    )
