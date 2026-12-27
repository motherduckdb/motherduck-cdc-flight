"""The alert rules' shared constants (docs/alerting.md): each rule's severity and default
threshold, the hold-code map (a held table's next step, naming actions by their Dive label)
and the run-status map. The `alerts` view and the notifier are rendered from these; tests
hold them equal to hold_codes.HOLD_CODES and to the Dive's HOLD_CODE_KIND and STATUS_HEALTH.
No runtime imports: the notifier's single-file build inlines this module."""

PAGE, NOTIFY, DIGEST = "page", "notify", "digest"


# rule -> (severity, default threshold, unit). A threshold of None: the rule has none.
# Per-source values live in cdc_ops.alert_settings (the deploy file's [alerts] section).
RULES = {
    # page
    "ingest_absent": (PAGE, 5.0, "x interval"),
    "wal_retained": (PAGE, 0.5, "fraction of the WAL limit"),
    "wal_retained_bytes": (PAGE, 50.0, "GiB, when the WAL limit is unset"),
    "wal_time_to_loss_page": (PAGE, 4.0, "hours until the slot reaches its WAL limit"),
    "slot_lost": (PAGE, None, None),
    "mirror_behind_page": (PAGE, 60.0, "minutes"),
    "recovery_stuck": (PAGE, 6.0, "hours"),
    # notify
    "new_epoch": (NOTIFY, None, None),
    "ingest_failing": (NOTIFY, 3.0, "runs"),
    "wal_time_to_loss": (NOTIFY, 24.0, "hours until the slot reaches its WAL limit"),
    "mirror_behind": (NOTIFY, 15.0, "minutes"),
    "table_needs_action": (NOTIFY, 0.0, "minutes"),
    "table_held": (NOTIFY, 15.0, "minutes"),
    "apply_failing": (NOTIFY, 3.0, "runs"),
    "backfill_failed": (NOTIFY, None, None),
    "backfill_stalled": (NOTIFY, 60.0, "minutes"),
    "backfill_blocked": (NOTIFY, None, None),
    "backfill_not_progressing": (NOTIFY, 180.0, "minutes"),
    "backfill_queue_stuck": (NOTIFY, 60.0, "minutes"),
    "replica_heartbeat": (NOTIFY, 3.0, "x heartbeat interval"),
    "replica_lag": (NOTIFY, 5.0, "minutes"),
    "replica_feedback_off": (NOTIFY, None, None),
    "paused_expiring": (NOTIFY, 24.0, "hours"),
    "flight_missing": (NOTIFY, None, None),
    "flight_stuck": (NOTIFY, 10.0, "minutes past max runtime"),
    "notifier_failing": (NOTIFY, 3.0, "runs"),
    # daily digest
    "compaction_problem": (DIGEST, 26.0, "hours without a run"),
    "consumer_expiry": (DIGEST, 72.0, "hours"),
    "storage_budget": (DIGEST, 80.0, "percent of the storage budget"),
    "storage_growth": (DIGEST, 50.0, "percent over the prior 7 days"),
    "long_transaction": (DIGEST, 60.0, "minutes"),
    "schema_followed": (DIGEST, None, None),
}

# Digest rules that report something that happened, not a problem: the digest lists them, but
# its header's "opened" and "resolved" counts leave them out.
EVENT_RULES = frozenset({"schema_followed"})


# rule -> the source database type it belongs to (core.kinds' names, spelled out: this module
# imports nothing); a rule not listed is every type's. PostgreSQL's replication slot and its WAL
# have no MySQL counterpart (MySQL's binlog retention rules are its adapter's). The alerts view
# skips a rule for a source of another type (cdc_ops.sources.source_kind, NULL: postgres), and
# the deploy file refuses [alerts.<rule>] for one.
RULE_KIND = {
    "wal_retained": "postgres",
    "wal_retained_bytes": "postgres",
    "slot_lost": "postgres",
    "wal_time_to_loss": "postgres",
    "wal_time_to_loss_page": "postgres",
    "replica_feedback_off": "postgres",
}
# The type a source with no recorded kind is (cdc_ops.sources.source_kind NULL or missing).
DEFAULT_KIND = "postgres"


def applies(rule, kind):
    """Whether `rule` is evaluated for a source of type `kind`."""
    return RULE_KIND.get(rule, kind) == kind


# hold_code -> the state kind it reads as in the Dive (queries.ts HOLD_CODE_KIND, same values).
HOLD_KIND = {
    "append_update": "append_changed",
    "append_delete": "append_changed",
    "append_keyed_frames": "append_invalid",
    "append_identity": "append_invalid",
    "append_partitioned": "append_invalid",
    "type_changed": "type_changed",
    **{c: "catalog_changed" for c in (
        "pk_replaced", "partitions_changed", "column_default_fill", "column_rewrite",
        "unverified_schema_change")},
    **{c: "blocked" for c in (
        "schema_changed", "source_mismatch", "poison", "missing_baseline", "incomplete_insert",
        "unsupported_change", "key_cell", "key_change_ambiguous", "pin_invariant", "drop_failed",
        "retype_failed")},
    **{c: "needs_resync" for c in (
        "key_changed", "epoch_changed", "history_lost", "retention_expired", "truncate",
        "column_unexcluded", "zero_date", "undecodable_text")},
    "paused": "paused",
    "not_started": "not_started",
    "removed": "removed",
    "unmanaged": "not_enabled",
    **{c: "registry" for c in (
        "dropped", "renamed", "replaced", "unpublished", "invalid_kind", "no_select", "no_key",
        "identity_not_full", "leaf_invalid", "publication_filter")},
}  # fmt: skip


# hold_code -> the next step, as operations.md's "Hold codes" table says it, short. Actions
# are named by their Dive label in double quotes, then "action" (DEVELOPING.md).
_REGISTRY = "fix the source table or its grants (operations.md, Hold codes), then the next ingest run re-checks it"
HOLD_NEXT = {
    "append_update": 'the "Resync" action, the "Quarantine" action for its unit, the "Start from log" action, or the "Remove" action',
    "append_delete": 'the "Resync" action, the "Quarantine" action for its unit, the "Start from log" action, or the "Remove" action',
    "append_keyed_frames": 'the "Remove" action, then add the table again',
    "type_changed": 'if no value changed, the "Confirm type change" action (ask the agent), then the "Retry" action; if values changed, the "Resync" action',
    "schema_changed": 'for a missing column, the "Resolve missing columns" action, then the "Retry" action; otherwise repair the mirror and use the "Retry" action, or the "Resync" action',
    "source_mismatch": 'repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action',
    "poison": 'the "Quarantine" action for the unit, or repair it and use the "Retry" action',
    "missing_baseline": 'repair it and use the "Retry" action, or the "Resync" action',
    "incomplete_insert": 'repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action',
    "unsupported_change": 'repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action',
    "key_cell": 'repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action',
    "key_change_ambiguous": 'repair it and use the "Retry" action, the "Quarantine" action for the unit, or the "Resync" action',
    "drop_failed": 'drop what depends on the column, or change the table\'s dropped-columns setting to retire, then the "Retry" action',
    "retype_failed": 'remove what depends on the column, or change the table\'s type widening to hold, then the "Retry" action; or the "Resync" action',
    "pin_invariant": 'inspect the table\'s registry and retention pins, repair, then the "Retry" action',
    "key_changed": 'the "Resync" action',
    "epoch_changed": 'the "Resync" action',
    "history_lost": 'the "Resync" action',
    "retention_expired": 'the "Resync" action',
    "truncate": 'the "Resync" action',
    "column_unexcluded": 'the "Resync" action',
    "zero_date": 'replace the value at the source (a valid date or NULL; the NO_ZERO_DATE and NO_ZERO_IN_DATE SQL modes prevent new ones), then the "Resync" action',
    "undecodable_text": 'fix the value at the source (or store it in a BINARY or BLOB column), then the "Resync" action',
    "pk_replaced": 'the "Resync" action, or the "Start from log" action for an insert-only table',
    "partitions_changed": 'the "Resync" action, or the "Start from log" action for an insert-only table',
    "column_default_fill": 'the "Resync" action, or the "Start from log" action for an insert-only table',
    "column_rewrite": 'the "Resync" action, or the "Start from log" action for an insert-only table',
    "unverified_schema_change": 'the "Change excluded columns" action, which confirms the list and resyncs the table',
    "paused": 'the "Resume" action',
    "not_started": 'the "Start first copy" action (ask the agent), or see backfill_runs for a refused first backfill',
    "append_identity": _REGISTRY,
    "append_partitioned": _REGISTRY,
    "removed": 'none: the table was removed',
    "unmanaged": 'the "Enable" action',
    **{c: _REGISTRY for c in (
        "dropped", "renamed", "replaced", "unpublished", "invalid_kind", "no_select", "no_key",
        "identity_not_full", "leaf_invalid", "publication_filter")},
}  # fmt: skip


# Why a queued rebuild is blocked: the request's reason_code -> (what happened, what to fix first;
# "" when asking again is enough). The codes are core.backfill.queue_spec's failure codes that
# block, and "refused"; alerts never show the request's free-text reason. A test holds the keys.
QUEUE_REASONS = {
    "copy_interrupted": ("the copy was interrupted", ""),
    "connection_lost": (
        "the copy lost its connection to the source",
        "on a read replica, raise max_standby_streaming_delay",
    ),
    "data_error": (
        "a value couldn't be written to the replica",
        "open the backfill Flight's run log",
    ),
    "source_held": ("the source table is held", "fix the cause shown on the table"),
    "key_changed": ("the table's key (replica identity) changed during the copy", ""),
    "schema_changed": ("the table's columns changed during the copy", ""),
    "needs_full_image": (
        "an update needs the full old row",
        "set REPLICA IDENTITY FULL on the source table",
    ),
    "out_of_memory": (
        "the copy ran out of memory",
        "give the backfill Flight a larger instance in your deploy file",
    ),
    "row_security": (
        "row-level security stops the role from reading the whole table",
        "grant the role BYPASSRLS or change the policy",
    ),
    "copy_too_long": (
        "the copy can't finish within one run",
        'for an insert-only table, use its "Start from log" action instead; for any other, '
        "give the backfill Flight a longer max runtime in your deploy file",
    ),
    "kept_table_in_way": (
        "a kept table in the mirror has the same name",
        "rename or drop that table",
    ),
    "no_free_slot": (
        "the source had no free replication slot or walsender",
        "free one, or raise max_replication_slots, max_wal_senders or max_connections on the source",
    ),
    "no_key": (
        "the table has no primary key or replica identity index",
        "add one on the source table, and wait for the next ingest run to see it",
    ),
    "retention_expired": ("the changes it needed expired before it finished", ""),
    "no_progress": ("repeated runs made no progress", "open the backfill Flight's run log"),
    "refused": ("the table can't be rebuilt as it is", "open the backfill Flight's run log"),
    "other": ("the copy failed", "open the backfill Flight's run log"),
}
# A code this release doesn't know.
QUEUE_REASON_UNKNOWN = ("it failed", "open the backfill Flight's run log")


# Each writer's run statuses -> health (the Dive's STATUS_HEALTH, same values). A status not
# listed reads unknown, never ok.
STATUS_HEALTH = {
    "ingest": {"drained": "ok", "capped": "ok", "busy": "ok", "conflict": "ok", "failed": "failed"},
    "apply": {"done": "ok", "needs_operator": "attention", "failed": "failed"},
    "backfill": {
        "published": "ok", "idle": "ok", "snapshotting": "ok", "catching_up": "ok",
        "waiting_for_ingest": "ok", "waiting_for_marker": "ok", "busy": "ok", "busy_publish": "ok",
        "done": "ok", "abandoned": "ok", "failed": "failed", "waiting_for_replay": "ok",
        "waiting_past_replay": "ok", "waiting_for_primary": "attention",
    },
    "compaction": {
        "done": "ok", "capped": "ok", "busy": "ok", "held": "attention", "failed": "failed",
        "invariant": "failed",
    },
}  # fmt: skip


def threshold_unit(rule):
    """The unit text of `rule`'s threshold, for the deploy file's errors and the docs."""
    return RULES[rule][2]
