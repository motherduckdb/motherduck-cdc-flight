"""First-copy intents: a table's approved first copy, recorded with the membership change that
approved it (dev-docs/backfill.md, first-copy intents).

The registry is in the change-log database and the queue in the mirror database, so no one
transaction holds both. The intent is written in the registry transaction, and its
`operation_id` is the queue's batch id, so asking again for the same approval stores one request.

An `execute` here takes the log store's `{s}` prefix. Every state write is compare-and-set, so
a settled intent is never reopened or overwritten."""

from cdc_flight.core.ops.releases import FIRST_COPY_INTENT

PENDING, QUEUED, SATISFIED = "pending", "queued", "satisfied"
CANCELLED, OBSOLETE, EXPIRED = "cancelled", "obsolete", "expired"
# Below the queue's KEEP_DAYS, which prunes the batch that makes a repeated ask a no-op.
EXPIRE_DAYS = 7
# Who records, replays and cancels intents; each must run a release that knows them.
GATED = ("apply", "table-action", "table-membership")

DDL = (
    "CREATE TABLE IF NOT EXISTS {s}first_copy_intents (operation_id VARCHAR PRIMARY KEY, "
    "relation_id UINTEGER, schema_name VARCHAR, table_name VARCHAR, epoch BIGINT, "
    "key_version INTEGER, actor VARCHAR, created_at TIMESTAMPTZ, state VARCHAR, "
    "state_reason VARCHAR, settled_at TIMESTAMPTZ, settled_by VARCHAR)"
)


def ready(execute) -> bool:
    """Whether intents are recorded and replayed: an older table-action cancels without
    knowing them. table-action may be declared not deployed."""
    rows = execute("SELECT command,keyless_guard,not_deployed_by FROM {s}releases").fetchall()
    levels = {command: (level, declared) for command, level, declared in rows}
    for command in GATED:
        level, declared = levels.get(command, (None, None))
        if level is None:
            if command != "table-action" or declared is None:
                return False
        elif level < FIRST_COPY_INTENT:
            return False
    return True


def exists(execute, database, source_id) -> bool:
    """Whether the source has the table: one with no approval yet, or on an older release,
    doesn't. Asked first, since a failed statement would abort the caller's transaction."""
    return bool(
        execute(
            "SELECT count(*) FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name='first_copy_intents'",
            [database, source_id],
        ).fetchone()[0]
    )


def ensure(execute):
    """Add-only, before the guarded write that records one."""
    execute(DDL)


def record(execute, operation_id, relation_id, actor):
    """Inside the membership change's registry transaction, after the registry write."""
    execute(
        "INSERT INTO {s}first_copy_intents (operation_id,relation_id,schema_name,table_name,"
        "epoch,key_version,actor,created_at,state) "
        "SELECT ?,t.relation_id,t.schema_name,t.table_name,s.epoch,t.key_version,?,"
        "current_timestamp,'pending' FROM {s}tables t, {s}source s "
        "WHERE t.relation_id=? AND s.id=1",
        [operation_id, actor, relation_id],
    )


def obsolete(execute, relation_id, reason, by):
    """Inside a remove's or an add's registry transaction: what was approved for the
    relation before this change is no longer approved."""
    execute(
        "UPDATE {s}first_copy_intents SET state=?,state_reason=?,settled_at=current_timestamp,"
        "settled_by=? WHERE relation_id=? AND state=?",
        [OBSOLETE, reason, by, relation_id, PENDING],
    )


def settle(execute, operation_id, state, reason, by, *, was=(PENDING,)):
    """Compare-and-set from one of `was`; whether this call moved it."""
    marks = ",".join("?" for _ in was)
    row = execute(
        "UPDATE {s}first_copy_intents SET state=?,state_reason=?,settled_at=current_timestamp,"
        f"settled_by=? WHERE operation_id=? AND state IN ({marks})",
        [state, reason, by, operation_id, *was],
    ).fetchone()
    return bool(row and row[0])


def pending(execute) -> list[dict]:
    """The pending intents, oldest first, each with whether it is past EXPIRE_DAYS."""
    cursor = execute(
        "SELECT operation_id,relation_id,schema_name,table_name,epoch,key_version,actor,"
        f"created_at,created_at<current_timestamp-INTERVAL {EXPIRE_DAYS} DAY AS expired "
        "FROM {s}first_copy_intents WHERE state='pending' ORDER BY created_at,operation_id"
    )
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def state(execute, database, source_id, operation_id) -> str | None:
    """The intent's state; None when none was recorded."""
    if not exists(execute, database, source_id):
        return None
    row = execute(
        "SELECT state FROM {s}first_copy_intents WHERE operation_id=?", [operation_id]
    ).fetchone()
    return row and row[0]


def cancellable(execute, database, source_id, table=None) -> list[dict]:
    """The intents a cancel covers: pending or queued ones, of `table` (schema.table) or all."""
    if not exists(execute, database, source_id):
        return []
    rows = execute(
        "SELECT operation_id,relation_id,schema_name,table_name,state,created_at FROM "
        "{s}first_copy_intents WHERE state IN ('pending','queued') ORDER BY operation_id"
    ).fetchall()
    return [
        dict(
            operation_id=r[0],
            relation_id=r[1],
            table=f"{r[2]}.{r[3]}",
            state=r[4],
            created_at=r[5],
        )
        for r in rows
        if table is None or f"{r[2]}.{r[3]}" == table
    ]
