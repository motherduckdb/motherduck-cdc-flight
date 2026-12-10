"""The driver errors the core's snapshot copy and conflict retry tell apart (the backfill seam's
B3; dev-docs/sources.md). The core can't import psycopg2: its except chains name these tuples, in
the order they always had, and ask the two predicates.
"""

import psycopg2
from psycopg2 import errors

# An append snapshot copy stopped by the server: "snapshot copy stopped: <name>".
STOPPED = (errors.QueryCanceled, errors.SnapshotTooOld, errors.UndefinedTable)
# Any other driver error (a lost source connection mid-copy, ...): "snapshot copy failed".
DRIVER_ERROR = psycopg2.Error


def recovery_conflict(exc, con):
    """A recovery conflict by SQLSTATE (40001: canceling the statement, or terminating
    an idle-in-transaction session), or the session found closed (a FATAL delivered
    while idle arrives as a bare closed connection).
    Never by message text."""
    return getattr(exc, "pgcode", None) == "40001" or (con is not None and con.closed != 0)


def database_dropped(exc):
    """57P04: the source database was dropped (never retryable)."""
    return getattr(exc, "pgcode", None) == "57P04"


def in_use(exc):
    """Whether a drop failed because the object is in use (a reader attached): retry later.
    Moved from capture_objects in D2 step 4c's delete-source step (4d), so delete-source asks
    adapter.faults; capture_objects re-imports it."""
    return isinstance(exc, psycopg2.errors.ObjectInUse)
