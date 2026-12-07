"""Per-run catalog checks: DDL that writes no WAL for the rows it
changes, judged at ingest's end read against tables.catalog_state (written only on
change). The signals, the cut and the append rules: dev-docs/apply.md, "Catalog checks"."""

import json

REASONS = {
    "pk_replaced": (
        'the source table\'s primary key constraint was replaced; use the "Resync" action'
    ),
    "partitions_changed": (
        'a partition of the source table was attached or detached; use the "Resync" action'
    ),
    "column_default_fill": (
        "a column was added with a default value, and PostgreSQL gave it to the existing "
        "rows without logging them, so the change never reached the replica; use the "
        '"Resync" action'
    ),
    "column_rewrite": (
        'a column was added while the source table was rewritten; use the "Resync" action'
    ),
    # Column exclusion's strict check failed (exclusion.verify): every non-key column is
    # hidden from that Relation message on (exclusion.UNVERIFIED_DETAIL, the same text).
    "unverified_schema_change": (
        "the table's columns changed in a way that can't be matched to its excluded columns, "
        'so every column except the key is hidden from then on; use the "Change excluded '
        'columns" action to confirm which columns to exclude, which resyncs the table'
    ),
}

APPEND_REASONS = {
    "partitions_changed": (
        'a partition of the source table was attached or detached; use the "Start from log" '
        "action (rows already in the table aren't copied)"
    ),
    # Column exclusion's failed check (exclusion.py): ingest writes the hold with the frames.
    "unverified_schema_change": REASONS["unverified_schema_change"],
}


def state_of(facts, key_version=0):
    """The facts a later read is compared with (catalog_facts' row), with the table's
    key version when they were read."""
    return dict(
        key_version=key_version,
        key=facts["key"],
        pk_oid=facts["pk_oid"],
        leaves=facts["leaves"],
        relfilenode=facts["relfilenode"],
        columns=list(facts["columns"]),
    )


def encode(state):
    return json.dumps(state, sort_keys=True, separators=(",", ":"))


def judge(stored, facts, *, append=False, key_version=0):
    """(reason or None, state to write or None, warning) for one table's clean read.

    `stored`: its catalog_state (None before this release): adopted, never judged. The
    state to write is None when nothing changed."""
    new = state_of(facts, key_version)
    if stored is None:
        return None, encode(new), False
    old = json.loads(stored)
    old.pop("reason", None)
    if old == new:
        return None, None, False
    # A key change since these facts were stored (the key, or a key version activated
    # meanwhile; a held table isn't read): its own constraint change is not a second
    # signal, so the PK check is skipped. Every other signal is still judged (no read
    # after an activation goes unjudged).
    key_moved = old.get("key") != new["key"] or old.get("key_version") != key_version
    reason, warning = None, False
    added = [c for c in new["columns"] if c not in old.get("columns", ())]
    rewritten = old.get("relfilenode") != new["relfilenode"]
    if (
        not append
        and not key_moved
        and facts["from_pk"]
        and old.get("pk_oid") is not None
        and new["pk_oid"] is not None
        and old["pk_oid"] != new["pk_oid"]
    ):
        reason = "pk_replaced"
    elif old.get("leaves") != new["leaves"]:
        reason = "partitions_changed"
    elif added and set(added) & set(facts["missing"]):
        if append:
            warning = True
        else:
            reason = "column_default_fill"
    elif added and rewritten and not append and facts["relkind"] != "p":
        reason = "column_rewrite"
    elif rewritten and not append:
        warning = True
    if reason is not None:
        new["reason"] = reason
    return reason, encode(new), warning


def pending_reason(stored):
    """The reason a queued key observation carries (None: a key change)."""
    return json.loads(stored).get("reason") if stored else None


# The invalid-cell holds (core.adapter INVALID_CODES): a captured value the source can't
# represent exactly; the change isn't logged (spool2._omit), so the table needs a resync. The
# texts are the user-approved hold messages (2026-12-06, the last sentence 2026-12-07);
# {column} is key_changes.detail, the first invalid column's name ("a column" if a row has none).
INVALID_REASONS = {
    "zero_date": (
        "A zero or incomplete date: {column} holds a zero or incomplete date (for example "
        "0000-00-00 or 2024-00-10), which MySQL allows under some SQL modes and which can't be "
        "stored exactly. Fix the value at the source first: a resync fails while it's still there."
    ),
    "undecodable_text": (
        "Text that isn't valid in its column's character set: {column} holds bytes that don't "
        "decode, so the value can't be stored exactly. Fix the value at the source first: a "
        "resync fails while it's still there."
    ),
}


def invalid_detail(reason, column=None):
    """The held table's detail for an invalid-cell hold (None: not one)."""
    text = INVALID_REASONS.get(reason)
    return text and text.format(column=column if column else "a column")


def hold_detail(reason, *, append=False):
    """The held table's detail for a catalog reason (None: not a catalog hold)."""
    if reason is None:
        return None
    if append:
        return APPEND_REASONS.get(reason)
    return REASONS.get(reason)
