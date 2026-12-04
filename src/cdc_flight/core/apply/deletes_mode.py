"""What apply does with a row deleted at the source (dev-docs/apply.md, soft deletes):
`hard` removes it from the mirror (the default); `soft` keeps it, marked deleted
(`_cdc_deleted`, with the delete's commit time in `_cdc_deleted_at`).

The source's default is an owner setting: the deploy file's `[apply] deletes`, baked into
the apply, backfill and table-action stubs (build_flight.py, as drop_mode's: backfill too,
since a new generation's staging follows the setting), never a Flight config key a runner
could override. A table's own setting (apply_state.deletes, the table-action
`set-deletes`) overrides it. Soft mode takes effect only at SOFT_DELETES.
"""

MODES = ("hard", "soft")
DEFAULT = "hard"
# The commands whose stub may bake a default (build_flight.stub, deploy_flights): every one
# that resolves a table's setting (backfill: Backfill.soft_wanted).
COMMANDS = ("apply", "backfill", "table-action")

# A soft table's flag columns: physical, after the mirror columns, never in the stored
# column list (apply_state.columns), like _cdc_commit_lsn. DuckDB can't ADD a column with a
# NOT NULL constraint, so _cdc_deleted has none: every write sets it (merge_clauses, REVIVE)
# and an ADD fills existing rows with the default.
DELETED = "_cdc_deleted"
DELETED_AT = "_cdc_deleted_at"
FLAG_COLUMNS = (
    (DELETED, "BOOLEAN DEFAULT false"),
    (DELETED_AT, "TIMESTAMPTZ"),
)
# The one live-row predicate (mirror alias `m`): the soft MERGE's partial-upsert refusal,
# Python's baseline precheck and backfill catch-up's deferral all use it.
LIVE = f"NOT coalesce(m.{DELETED},false)"  # NULL never occurs (every write sets it)
# The release level from which every command that opens the change log handles soft
# tables (releases.LOG_READERS; deletes_ready): a soft setting takes effect only then.
SOFT_DELETES = 8
# The store's min_reader once any table keeps deleted rows: an older build, which would
# delete tombstones and revive rows without clearing the flags, refuses the store.
SOFT_READER = 5

_baked = None


class DeletesModeError(ValueError):
    pass


def check(mode):
    if mode not in MODES:
        raise DeletesModeError(f"deletes must be one of {', '.join(MODES)}")
    return mode


def bake(mode):
    """Called once by a stub built with a deletes default, before apply runs. Repeating
    the same mode is a no-op; a different one raises."""
    global _baked
    check(mode)
    if _baked is not None and _baked != mode:
        raise DeletesModeError(f"deletes already baked as {_baked!r}")
    _baked = mode


def source_default():
    """The baked default, else hard."""
    return _baked or DEFAULT


def effective(table_setting, source_setting=""):
    """A table's mode: its own setting, else the source's (a config's, else the baked)."""
    return table_setting or source_setting or source_default()


def merge_clauses(updates, names, values, *, defer=False):
    """The soft MERGE's clauses (both folds, dev-docs/apply.md step 5), before its upsert
    clauses: a matched delete writes its known cells (the update CASEs; a delete image is
    never complete) and the flags; a partial upsert of a row marked deleted fails the
    statement like a missing row (`defer`, backfill catch-up: it's skipped, its key
    already deferred); an unmatched delete inserts the tombstone. The matched-upsert
    clause then revives with `revive`."""
    partial = "s._s_op='upsert' AND NOT s._s_complete"
    from cdc_flight.core.apply.sql_fold import BASELINE_ERROR, literal

    refuse = "DO NOTHING" if defer else f"ERROR {literal(BASELINE_ERROR)}"
    return (
        f"WHEN MATCHED AND s._s_op='delete' THEN UPDATE SET {','.join(updates)},"
        f"{DELETED}=true,{DELETED_AT}=s._s_ts "
        f"WHEN MATCHED AND NOT ({LIVE}) AND {partial} THEN {refuse} ",
        f"WHEN NOT MATCHED AND s._s_op='delete' THEN INSERT ({names},_cdc_commit_lsn,"
        f"_cdc_updated_at,{DELETED},{DELETED_AT}) VALUES ({values},s._s_lsn,s._s_ts,true,s._s_ts)",
    )


REVIVE = f",{DELETED}=false,{DELETED_AT}=NULL"


def ddl(execute, target, op):
    """The flag columns' DDL, in the caller's transaction, before any write to the table:
    "add" (hard to soft: existing rows are live), or "drop" (soft to hard, after purge)."""
    if op not in ("add", "drop"):
        raise ValueError(f"unknown flag column change {op!r}")
    for name, dtype in FLAG_COLUMNS:
        if op == "add":
            execute(f"ALTER TABLE {target} ADD COLUMN IF NOT EXISTS {name} {dtype}")
        else:
            execute(f"ALTER TABLE {target} DROP COLUMN IF EXISTS {name}")


def purge(execute, target):
    """Soft to hard's first step: the rows marked deleted go, in a transaction of their own
    (DuckDB can't ALTER a table a transaction has already written). Until the columns'
    "drop" commits, the table is a soft table with no tombstones; apply finishes it."""
    execute(f"DELETE FROM {target} WHERE {DELETED}")


def raise_reader(execute):
    """Before a table first gets the flag columns: the store's min_reader to SOFT_READER, in
    its own log-store transaction (a mirror transaction can't write the log store), so no
    older build runs this source again. Never lowered (one-way)."""
    execute("UPDATE {s}protocol_v2 SET min_reader=greatest(min_reader,?) WHERE id=1", [SOFT_READER])
