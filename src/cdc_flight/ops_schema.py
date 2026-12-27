"""Shared operations DDL: each writer re-exports its shapes; bootstrap creates all
missing tables without importing other writers. No store data or runtime imports.
"""


def extended(tables, added):
    """`tables` with format-2-only columns appended ({table: "col TYPE,..."}). Only a
    format-2 writer passes these to Ops.report (every writer since the format-2 cutover).
    A report adds a missing column to its own tables; the base shapes are those of
    the pre-cutover tables."""
    out = dict(tables)
    for table, columns in added.items():
        ddl = out[table]
        head, sep, key = ddl.partition(",PRIMARY KEY(")
        out[table] = head + "," + columns + (sep + key if sep else "")
    return out


AUDIT = {
    "audit": "source_id VARCHAR,run_id VARCHAR,written_at TIMESTAMPTZ,token_user VARCHAR,"
    "action VARCHAR,inputs VARCHAR,dry_run BOOLEAN,result VARCHAR,"
    # Who started the run (MD_LIST_FLIGHT_RUNS.started_by_name), when the run could tell.
    "started_by VARCHAR,"
    # PostgreSQL TLS (pg_ca.fields). NULL means a pre-TLS build OR an action that never
    # connects to PostgreSQL: read a source's TLS state from ingest_runs, never from here.
    "tls_mode VARCHAR,tls_ca VARCHAR,tls_in_use BOOLEAN,"
    # The caller's CDC_REQUEST_ID (validated; NULL when not given). A run refused for an
    # invalid input exits before any connection and writes no audit row at all.
    "request_id VARCHAR"
}


INGEST = {
    "ingest_status": "source_id VARCHAR PRIMARY KEY,written_at TIMESTAMPTZ,"
    "status_as_of BIGINT,run_id VARCHAR,status VARCHAR,step VARCHAR,error VARCHAR,"
    "epoch INTEGER,checkpoint_lsn UBIGINT,transactions BIGINT,chunks BIGINT,"
    "duration_s DOUBLE,last_success_as_of BIGINT,last_success_run_id VARCHAR,"
    "slots_as_of BIGINT,slots VARCHAR,holds_as_of BIGINT,holds VARCHAR,"
    "last_busy_at TIMESTAMPTZ,last_busy_run_id VARCHAR,last_failure_at TIMESTAMPTZ,"
    "last_failure_run_id VARCHAR,last_failure_step VARCHAR,last_failure_error VARCHAR,"
    # A deleted or deleting source, as a failed run saw it (its slot name is a
    # tombstone, so ingest.observe_after_failure reads nothing and reports this).
    "lifecycle_as_of BIGINT,lifecycle VARCHAR",
    "ingest_runs": "source_id VARCHAR,run_id VARCHAR,as_of BIGINT,written_at TIMESTAMPTZ,"
    "status VARCHAR,transactions BIGINT,chunks BIGINT,duration_s DOUBLE,"
    "retained_bytes BIGINT,lag_bytes BIGINT,"
    # PostgreSQL TLS as the run asked for and got (pg_ca.fields): run rows only, never a
    # status upsert, so an older build leaves NULL (unknown) instead of a stale value.
    "tls_mode VARCHAR,tls_ca VARCHAR,tls_in_use BOOLEAN",
}


_UNIT_DDL = (
    "format_version INTEGER,confirmed_end UBIGINT,open_unit_anchor UBIGINT,partial BOOLEAN,"
    "open_chunks BIGINT,durable_frame_end UBIGINT,config_revision UBIGINT"
)


INGEST_V2 = extended(
    INGEST,
    {
        # "Current as of" (source clock): the commit time of the last commit of the unit
        # ending at the durable checkpoint, with the (epoch, LSN) it belongs to. It is
        # current only while that pair equals (epoch, checkpoint_lsn): an older writer
        # moves the checkpoint without it, so a stale time never reads as current.
        "ingest_status": _UNIT_DDL + ",last_conflict_at TIMESTAMPTZ,last_conflict_run_id VARCHAR,"
        "durable_through_as_of BIGINT,durable_through_commit_ts TIMESTAMPTZ,"
        "durable_through_epoch INTEGER,durable_through_lsn UBIGINT,"
        # A read replica's diagnostics (docs/read-replica.md); NULL for a primary.
        "standby_as_of BIGINT,standby VARCHAR",
        # The run's own time (NULL when unknown) belongs to its (epoch, confirmed_end).
        # wal_lsn: the source's WAL position at the run's end (a primary's current
        # position, a read replica's received or replayed one), for the WAL generation
        # rate between runs. NULL from a writer that doesn't record it; readers also
        # tolerate the column being absent (it's added at a source's next ingest).
        "ingest_runs": _UNIT_DDL + ",cleanup_release_attempts INTEGER,epoch INTEGER,"
        "durable_through_commit_ts TIMESTAMPTZ,standby VARCHAR,wal_lsn UBIGINT",
    },
)


PREFLIGHT = {
    "preflight_status": "source_id VARCHAR PRIMARY KEY,written_at TIMESTAMPTZ,as_of BIGINT,"
    "run_id VARCHAR,status VARCHAR,error VARCHAR,warnings VARCHAR"
}


APPLY = {
    "apply_status": "source_id VARCHAR,relation_id UINTEGER,as_of BIGINT,written_at TIMESTAMPTZ,"
    "run_id VARCHAR,schema_name VARCHAR,table_name VARCHAR,state VARCHAR,"
    "held_since TIMESTAMPTZ,detail VARCHAR,blocked_commit_lsn UBIGINT,epoch INTEGER,"
    "applied_lsn UBIGINT,generation_id VARCHAR,key_version INTEGER,held_reason VARCHAR,"
    "pin_lsn UBIGINT,pin_updated_at TIMESTAMPTZ,quarantine_count INTEGER,quarantines VARCHAR,"
    "PRIMARY KEY(source_id,relation_id)",
    # One row per table per run, plus the run's own row (table_name NULL): its status,
    # and for a failed run the exception type and the step.
    "apply_runs": "source_id VARCHAR,run_id VARCHAR,table_name VARCHAR,"
    "written_at TIMESTAMPTZ,status VARCHAR,events BIGINT,applied_lsn UBIGINT,"
    # rebuild_queue: whether the source used the rebuild queue at this run (releases
    # QUEUE_IN_USE_SQL). NULL: an earlier release's apply wrote the row.
    "error VARCHAR,step VARCHAR,rebuild_queue BOOLEAN",
}


BACKFILL = {
    "backfill_status": "source_id VARCHAR,generation_id VARCHAR,as_of BIGINT,"
    "written_at TIMESTAMPTZ,run_id VARCHAR,relation_id UINTEGER,table_name VARCHAR,"
    "mode VARCHAR,state VARCHAR,chunks BIGINT,chunks_total BIGINT,rows BIGINT,"
    "scan_done BOOLEAN,catchup_lsn UBIGINT,marker_lsn UBIGINT,created_at TIMESTAMPTZ,"
    "updated_at TIMESTAMPTZ,PRIMARY KEY(source_id,generation_id)",
    "backfill_runs": "source_id VARCHAR,run_id VARCHAR,written_at TIMESTAMPTZ,"
    "table_name VARCHAR,generation_id VARCHAR,status VARCHAR,error VARCHAR,step VARCHAR,"
    # PostgreSQL TLS as the run asked for and got (pg_ca.fields): run rows only, never a
    # status upsert, so an older build leaves NULL (unknown) instead of a stale value.
    "tls_mode VARCHAR,tls_ca VARCHAR,tls_in_use BOOLEAN",
}


APPLY_V2 = extended(
    APPLY,
    {
        # The held unit's end too: the Dive builds quarantine's UNIT confirmation from it.
        "apply_status": "format_version INTEGER,blocked_unit_start_lsn UBIGINT,"
        "blocked_unit_end_lsn UBIGINT,"
        # The same "current as of" for the table's checkpoint: current only while
        # (applied_through_epoch, applied_through_lsn) equals (epoch, applied_lsn).
        "applied_through_commit_ts TIMESTAMPTZ,applied_through_epoch INTEGER,"
        "applied_through_lsn UBIGINT,"
        # Keyless append (insert-only) capture: NULL capture_mode is keyed. Under
        # ignore_deletes, deletes_ignored counts the skipped DELETE events; a TRUNCATE
        # empties the mirror in place (last_truncate_lsn, its commit).
        "capture_mode VARCHAR,ignore_deletes BOOLEAN,deletes_ignored UBIGINT,"
        "last_truncate_lsn UBIGINT,"
        # Why the table is held, as a stable code (hold_codes.HOLD_CODES; operations.md).
        # NULL: live, or held with no current code (an older writer): unknown.
        "hold_code VARCHAR,"
        # Columns dropped at the source and kept with frozen values: JSON
        # [[name, mirror type, type oid, typmod, retired at commit lsn], ...] of the
        # current generation; NULL when none (or a mirror an older build wrote).
        "retired_columns VARCHAR,"
        # While held on a schema change: JSON with schema_version and, for a lost column
        # (schema_changed), missing / added: [[name, mirror type]], what the table-action
        # map-columns answers; for a source retype (type_changed), changed: [{column, old,
        # new, mirror_type}] with the PostgreSQL types before and after. NULL otherwise.
        "schema_diff VARCHAR,"
        # What apply does with this table's columns dropped at the source: retire or
        # remove (resolved: the table's own setting, else the source's default), whether
        # that is the table's setting ('table') or the default ('source'), and whether
        # dropped-column handling is active for the source (every Flight at its release;
        # the same on every row of the source).
        # The first two are NULL until apply reports them (an older writer: retire).
        "dropped_columns VARCHAR,dropped_columns_source VARCHAR,dropped_columns_active BOOLEAN,"
        # Column exclusion: the names the current generation excludes (never mirror
        # columns), JSON ["name", ...]; NULL when none (or a mirror an older build wrote).
        "excluded_columns VARCHAR,"
        # What a source delete does to the table's mirror row: hard (removed) or soft (kept,
        # marked _cdc_deleted), resolved from the table's own setting else the source's
        # default, and where it comes from ('table' or 'source'). NULL until apply reports
        # them (an older writer: hard).
        "deletes VARCHAR,deletes_source VARCHAR",
        # Per table: the time at the row's applied_lsn (NULL when unknown or the run's row).
        "apply_runs": "format_version INTEGER,units_applied BIGINT,"
        "applied_through_commit_ts TIMESTAMPTZ",
    },
)


BACKFILL_V2 = extended(
    BACKFILL,
    {
        # Catch-up batches this run folded in SQL, on the Python fold (any reason), and
        # SQL batches redone on the Python fold after the MERGE refused them: run rows
        # only, so an older build leaves NULL.
        "backfill_runs": "format_version INTEGER,units_applied BIGINT,"
        "sql_batches BIGINT,fallback_batches BIGINT,redo_batches BIGINT,"
        # reason: why a failed run failed (core/backfill/reasons.py), NULL otherwise.
        "detail VARCHAR,reason VARCHAR",
        "backfill_status": "pin_lsn UBIGINT,snapshot_lsn UBIGINT",
    },
)


COMPACTION = {
    "compaction_status": "source_id VARCHAR PRIMARY KEY,written_at TIMESTAMPTZ,"
    "run_as_of BIGINT,run_id VARCHAR,status VARCHAR,error VARCHAR,days_dropped INTEGER,"
    "batches_pruned BIGINT,manifests_pruned BIGINT,kept_day VARCHAR,kept_reason VARCHAR,"
    "budget VARCHAR,expired INTEGER,would_expire INTEGER,skipped INTEGER,limits VARCHAR,"
    "pins_as_of BIGINT,pins VARCHAR,days_as_of BIGINT,days VARCHAR,"
    "expirations_as_of BIGINT,expirations VARCHAR,last_busy_at TIMESTAMPTZ,last_busy_run_id VARCHAR"
}


COMPACTION_V2 = extended(
    COMPACTION,
    {"compaction_status": "format_version INTEGER,chunks_pruned BIGINT,units_pruned BIGINT"},
)


# One row per source, written only by ingest (source_label.publish): the owner-set
# label (NULL when unset or withheld), why it is withheld, and the token's user.
SOURCES = {
    "sources": "source_id VARCHAR PRIMARY KEY,written_at TIMESTAMPTZ,label VARCHAR,"
    "description VARCHAR,label_revision BIGINT,label_withheld VARCHAR,owner_user VARCHAR,"
    # The source's kind (core/kinds.py): NULL is postgres, as protocol_v2's NULL
    # source_kind is; readers (the Dive, alert rules) read a missing column as NULL.
    "source_kind VARCHAR"
}


# One row per (source, command), written only by scripts/deploy_flights.py --apply after a
# clean read-back: each deployed Flight's id, so the Dive and agents find a source's
# Flights without knowing their names. A deploy replaces its source's rows.
FLIGHTS = {
    "flights": "source_id VARCHAR,command VARCHAR,flight_id VARCHAR,flight_name VARCHAR,"
    "flight_version INTEGER,package VARCHAR,package_version VARCHAR,written_at TIMESTAMPTZ,"
    "written_by VARCHAR,"
    # The deployed schedule: the cron, or 'none' when unscheduled (ingest deployed with
    # [ingest] enabled = false, an action Flight). NULL: unknown (a row a deploy wrote before
    # these columns). interval_s: seconds between runs when evenly spaced, else NULL.
    "schedule VARCHAR,interval_s INTEGER,"
    # Since when the schedule has been what it is: a redeploy with the same schedule keeps
    # it, so a late ingest isn't forgiven by an unrelated deploy (the alerts view).
    "schedule_since TIMESTAMPTZ,"
    # The Flight's max_runtime_sec, for the notifier's stuck-run check (NULL: unknown).
    "max_runtime_sec INTEGER,"
    # The run logs (run_logs.py) as deployed: whether the stub bakes them on, and their
    # retention in days (NULL when off). NULL logs_enabled: unknown (an older deploy).
    "logs_enabled BOOLEAN,logs_days INTEGER,"
    "PRIMARY KEY(source_id,command)"
}


# Per-source alert thresholds and mutes (docs/alerting.md), written only by
# scripts/deploy_flights.py --apply from the deploy file's [alerts] section, never by a
# Flight's config. rule '*' with muted_until mutes every rule of the source; source_id '*'
# holds the defaults for every source (the notifier's deploy).
ALERT_SETTINGS = {
    "alert_settings": "source_id VARCHAR,rule VARCHAR,threshold DOUBLE,enabled BOOLEAN,"
    "muted_until TIMESTAMPTZ,written_at TIMESTAMPTZ,written_by VARCHAR,"
    "PRIMARY KEY(source_id,rule)"
}


# What only the notifier can see, for the alerts view (docs/alerting.md): a deployed Flight
# gone or stuck, ingest runs that succeed without reporting, the notifier's own failing
# channels. One row per check per notifier run; the view reads each key's newest row while
# it's fresh, and the notifier prunes old rows.
ALERT_OBSERVATIONS = {
    "alert_observations": "alert_key VARCHAR,rule VARCHAR,source_id VARCHAR,table_name VARCHAR,"
    "message VARCHAR,action VARCHAR,since TIMESTAMPTZ,observed_at TIMESTAMPTZ,run_id VARCHAR,"
    "details VARCHAR"
}


# Each run's structured log lines (run_logs.py), written only when the owner baked logs
# on; one row per line, insert only, pruned by each writer after its retention.
RUN_LOGS = {
    "run_logs": "source_id VARCHAR,command VARCHAR,flight_id VARCHAR,flight_run_id VARCHAR,"
    "run_id VARCHAR,seq INTEGER,ts TIMESTAMPTZ,written_at TIMESTAMPTZ,kind VARCHAR,"
    "node VARCHAR,status VARCHAR,level VARCHAR,table_name VARCHAR,slot VARCHAR,"
    "epoch INTEGER,mirror VARCHAR,package_version VARCHAR,fields VARCHAR"
}


# Deleted sources: the tombstone delete-source writes before it removes a source's rows,
# never removed (only deploy_flights --reuse-deleted-source clears one). Every cdc_ops
# writer skips a source listed here (Ops.report; the notifier's NOT_DELETED), so a run
# that started before the deletion can't bring its rows back. The Dive never reads it.
DELETED_SOURCES = {
    "deleted_sources": "source_id VARCHAR PRIMARY KEY,deleted_at TIMESTAMPTZ,run_id VARCHAR"
}
# A writer's guard: one bound parameter (the source id); `{o}` is the database prefix.
NOT_DELETED = "NOT EXISTS (SELECT 1 FROM {o}deleted_sources d WHERE d.source_id = ?)"


# The Setup Flight's public progress, one row per source being set up: a JSON body (v 1) that
# core/setup/public.py builds from closed values only (no host, database, user or address).
# The owner's full record is in cdc_deploy. Removed by delete-source and by setup's discard.
SETUP = {
    "setup": "source_id VARCHAR PRIMARY KEY,body VARCHAR,updated_at TIMESTAMPTZ,updated_by VARCHAR"
}


# Schema changes the Flight followed in a mirror without a hold (a widening in place, a
# table relabelled; the owner's column renames, re-adds and removals too): one row per
# change, append-only, so no primary key. `detail` and `effect` are the History row's
# owner texts; `old_name` is the table's name before a relabel. Removed by delete-source.
SCHEMA_CHANGES = {
    "schema_changes": "source_id VARCHAR,table_name VARCHAR,relation_id UINTEGER,"
    "written_at TIMESTAMPTZ,code VARCHAR,column_name VARCHAR,detail VARCHAR,effect VARCHAR,"
    "run_id VARCHAR,old_name VARCHAR"
}


# The backfill queue's requests (core.backfill.queue's mirror table), copied for the alerts view and
# the Dive (core.ops.ops_queue). The key holds two writers from doubling a row. `reason` is free
# text: no alert reads it.
QUEUE_REQUESTS = {
    "backfill_requests": "source_id VARCHAR,request_id VARCHAR,batch_id VARCHAR,table_name VARCHAR,"
    "kind VARCHAR,state VARCHAR,reason_code VARCHAR,reason VARCHAR,priority INTEGER,"
    "attempts INTEGER,size_estimate BIGINT,"
    "queued_at TIMESTAMPTZ,asked_at TIMESTAMPTZ,not_before TIMESTAMPTZ,progressed_at TIMESTAMPTZ,"
    "updated_at TIMESTAMPTZ,generation_id VARCHAR,PRIMARY KEY(source_id,request_id)"
}


TABLES_V2 = {
    **INGEST_V2,
    **SOURCES,
    **FLIGHTS,
    **ALERT_SETTINGS,
    **ALERT_OBSERVATIONS,
    **PREFLIGHT,
    **APPLY_V2,
    **BACKFILL_V2,
    **COMPACTION_V2,
    **AUDIT,
    **RUN_LOGS,
    **DELETED_SOURCES,
    **SETUP,
    **SCHEMA_CHANGES,
    **QUEUE_REQUESTS,
}


# What delete-source removes for a deleted source (ops_cleanup.py), in this order: one
# idempotent DELETE per table, `WHERE <condition>` with the source id bound once. The small
# tables first, then flights (the notifier observes the sources listed there), run_logs
# last (the largest, on its own budget). Includes the notifier's tables (notifier.py
# NOTIFIER_TABLES, created by the notifier: a missing table is skipped). A source id is never
# '*', so the defaults and the notifier's own rows ('*') are never matched.
PER_SOURCE = {
    "ingest_status": "source_id = ?",
    "ingest_runs": "source_id = ?",
    "preflight_status": "source_id = ?",
    "apply_status": "source_id = ?",
    "apply_runs": "source_id = ?",
    "schema_changes": "source_id = ?",
    "backfill_status": "source_id = ?",
    "backfill_runs": "source_id = ?",
    "backfill_requests": "source_id = ?",
    "compaction_status": "source_id = ?",
    "sources": "source_id = ?",
    "alert_settings": "source_id = ?",
    "alert_observations": "source_id = ?",
    "alert_state": "source_id = ?",
    # No source_id: every alert key's second '|' field is its source (digest keys never match).
    "alert_outbox": "split_part(alert_key, '|', 2) = ?",
    "setup": "source_id = ?",
    "flights": "source_id = ?",
    "run_logs": "source_id = ?",
}
# Tables with per-source rows that delete-source keeps, and why.
KEPT = {
    "audit": "the action history, including the deletion's own record",
    "deleted_sources": "the tombstone",
}
