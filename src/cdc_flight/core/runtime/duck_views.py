"""Registering Python data (Arrow tables) on a DuckDB connection, on duckdb 1.5 and 2.0.

duckdb 2.0 refuses `register` and `unregister` while an earlier `execute()` result on the
connection is unfinished: a SELECT not fetched to its end, such as one
read with `fetchone()`. Its error is ResourceInUseException, "connection has an unfinished result
from execute()". `settle` discards that result first with `abort()`, as the next statement does on
duckdb 1.5. It doesn't use `complete()`: that runs the rest of the SELECT, so a later row's error
(cast_sql's error(), say) would surface here and abort the open transaction. `abort()` leaves the
transaction alone. duckdb 1.5 has neither method, and there `settle` does nothing. Because the
result is discarded, no caller may read a result across a register or unregister (each execute
is fetched where it's called). Every register and unregister
of a DuckDB connection goes through here (tests/test_duck_views.py checks).
"""

import contextlib

import duckdb


def settle(con):
    """Discard the connection's unfinished result, if duckdb has that notion (2.0 and later).

    The result is discarded, not completed: its unread rows are never computed. So no caller may
    read a result across a register or unregister; on duckdb 2.0 it would come back empty."""
    abort = getattr(con, "abort", None)
    if abort is not None:
        abort()


def register(con, name, data):
    """`data` as the view `name` on `con`, kept until it's replaced or the connection closes."""
    settle(con)
    con.register(name, data)


@contextlib.contextmanager
def registered(con, name, data):
    """`data` (an Arrow table) as the view `name` on `con` for the block, then unregistered.

    When the block raises, that error is what the caller gets. On duckdb 2.0 a failed statement
    aborts the open transaction, and `unregister` then fails too ("Current transaction is
    aborted"), which would replace the cause. So on that path DuckDB errors from settling and
    unregistering are suppressed, and the view can outlive the aborted transaction until the
    name is registered again (registering a name replaces its view)."""
    settle(con)
    con.register(name, data)
    try:
        yield name
    except BaseException:
        with contextlib.suppress(duckdb.Error):
            settle(con)
            con.unregister(name)
        raise
    settle(con)
    con.unregister(name)
