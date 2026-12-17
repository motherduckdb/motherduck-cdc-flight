"""Keyed snapshot chunk reads (the adapter's chunk_reader; dev-docs/sources.md).

One table's rows in primary-key order, a chunk at a time, each in its own transaction on the
session backfill gives it (backfill owns the session's lifetime):
- the transaction is READ COMMITTED, READ ONLY, with the chunk's statement timeout, set first;
- the read runs under row_security.guarded_read, whose post-check is inside the transaction,
  before any row reaches the caller;
- it streams through a server-side cursor and stops at max_chunk_bytes of text;
- from a standby, the replay position is read before the chunk (still a standby, not below
  the generation's persisted bound, at or past its pin) and after it.

It raises core.errors' ReadFailed types with the text the generation fails with, and
ReplayBehind for a lagging standby. Anything else (a recovery conflict, a lost connection or
grant) propagates as psycopg2 raised it, for backfill's conflict retry.
"""

import uuid
from contextlib import contextmanager

import psycopg2
from psycopg2 import sql

from cdc_flight.core.adapter import Chunk, Position
from cdc_flight.core.errors import (
    NotStandby,
    ReadRefused,
    ReplayBehind,
    ReplayRegressed,
    SourceChanged,
)
from cdc_flight.sources.postgres import row_security
from cdc_flight.sources.postgres.positions import STANDBY, current_lsn, current_sql


def output_text(column):
    """A column's value as its type's output function writes it, which is the text pgoutput
    sends for the same value: concat calls the output function. A cast to text differs for a
    few types (inet adds /32 to a host address, character(n) drops its padding, boolean
    writes true, xml keeps its declaration), and for domains over them. concat writes NULL
    as an empty string, so the CASE keeps it NULL; num_nulls, unlike IS NULL, doesn't match
    a composite whose fields are all NULL."""
    name = sql.Identifier(column)
    return sql.SQL("CASE WHEN num_nulls({0})=1 THEN NULL ELSE concat({0}) END").format(name)


@contextmanager
def refused(relation, check):
    """A read that row-level security stopped (row_security.py): guarded_read's refusal, or
    row_security=off's error on a read RLS would filter, raises ReadRefused. `check`: a
    connection usable after the read's transaction failed (the reading one, once its `with
    con` has rolled back, or an autocommit one). Any other InsufficientPrivilege propagates."""
    try:
        yield
    except row_security.Refused as exc:
        raise ReadRefused(str(exc)) from exc
    except psycopg2.errors.InsufficientPrivilege as exc:
        oid, schema, name = relation
        if not row_security.filtered(exc, check, oid):
            raise
        raise ReadRefused(row_security.stopped(f"{schema}.{name}")) from exc


class KeyedChunks:
    """The chunk reader for one table. `relation`: (oid, schema, name); `columns`: objects with
    a `name`; `keys`: the key column names; `types`: each key's type text (the resume
    predicate's casts). On a standby (`standby=True`), `replay_floor` is the generation's
    persisted replay bound and `pin` its L."""

    def __init__(
        self,
        session,
        relation,
        columns,
        keys,
        types,
        *,
        timeout_seconds,
        max_bytes,
        standby=False,
        replay_floor=0,
        pin=0,
    ):
        self.session, self.relation = session, relation
        self.columns, self.keys, self.types = columns, keys, types
        self.timeout_seconds, self.max_bytes = timeout_seconds, max_bytes
        self.standby, self.replay_floor, self.pin = standby, replay_floor, pin

    def statement(self, after):
        """The chunk's SELECT and its parameters (the limit is appended by read)."""
        _, schema, name = self.relation
        # Alias the text columns: ORDER BY must resolve to the typed table columns,
        # not to same-named text output columns, or chunks follow text order while
        # the resume predicate compares typed values and skips rows.
        select = sql.SQL(",").join(
            sql.SQL("{} AS {}").format(output_text(c.name), sql.Identifier(f"c{i}"))
            for i, c in enumerate(self.columns)
        )
        order = sql.SQL(",").join(sql.Identifier(k) for k in self.keys)
        where, params = sql.SQL(""), []
        if after is not None:
            where = sql.SQL("WHERE ROW({}) > ROW({})").format(
                order,
                sql.SQL(",").join(sql.SQL("%s::" + self.types[k]) for k in self.keys),
            )
            params = list(after)
        statement = sql.SQL("SELECT {} FROM {} {} ORDER BY {} LIMIT %s").format(
            select, sql.Identifier(schema, name), where, order
        )
        return statement, params

    def read(self, after, limit):
        statement, params = self.statement(after)
        return self.read_statement(statement, [*params, limit])

    def read_statement(self, statement, params):
        """One chunk of `statement` in its own transaction (read's work after the build)."""
        if self.standby:
            return self._read_standby(statement, params)
        con = self.session
        try:
            with refused(self.relation, con), con:
                self.settings(con)
                with row_security.guarded_read(con, con, *self.relation):
                    rows, size, capped = self.fetch(con, statement, params)
        except (psycopg2.errors.UndefinedColumn, psycopg2.errors.UndefinedTable) as exc:
            raise SourceChanged(f"source table changed during backfill: {type(exc).__name__}")
        return Chunk(rows, size, capped)

    def _read_standby(self, statement, params):
        """The chunk between two replay readings in its transaction. Before: still a standby,
        not below the persisted bound, and at or past L (else ReplayBehind, a retry). After:
        replay R, read after the chunk's snapshot, so R bounds what the snapshot saw. The read
        runs under row_security.guarded_read (its checks run on this standby; a mismatch is
        ReadRefused, never a conflict retry)."""
        con, bound = self.session, self.replay_floor or 0
        try:
            with refused(self.relation, con), con:
                self.settings(con)
                with con.cursor() as cur:
                    cur.execute(f"SELECT pg_is_in_recovery(),{current_lsn(STANDBY)}-'0/0'::pg_lsn")
                    standby, before = cur.fetchone()
                if not standby:
                    raise NotStandby(
                        "the source is no longer a standby (promoted?): promotion and failover "
                        "aren't supported; resync"
                    )
                before = int(before)
                if before < bound:
                    raise ReplayRegressed(
                        f"the standby's replay position went backwards ({before} < {bound}): "
                        "another or a rewound instance; resync"
                    )
                if before < self.pin:
                    raise ReplayBehind(before)
                with row_security.guarded_read(con, con, *self.relation):
                    rows, size, capped = self.fetch(con, statement, params)
                with con.cursor() as cur:
                    cur.execute(current_sql(STANDBY))
                    after = int(cur.fetchone()[0])
        except (psycopg2.errors.UndefinedColumn, psycopg2.errors.UndefinedTable) as exc:
            raise SourceChanged(f"source table changed during backfill: {type(exc).__name__}")
        if after < before:
            raise ReplayRegressed(
                f"the standby's replay position went backwards ({after} < {before}): another "
                "or a rewound instance; resync"
            )
        return Chunk(rows, size, capped, Position(after))

    def settings(self, con):
        with con.cursor() as cur:
            # First in the transaction, whatever the session default: row_security's
            # checks run on this connection and must see each statement's catalogs.
            cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY")
            cur.execute(
                sql.SQL("SET LOCAL statement_timeout={}").format(
                    sql.Literal(f"{int(self.timeout_seconds)}s")
                )
            )

    def fetch(self, con, statement, params):
        rows, size, capped = [], 0, False
        with con.cursor(name=f"cdc_chunk_{uuid.uuid4().hex}") as cur:
            cur.execute(statement, params)
            while not capped:
                batch = cur.fetchmany(1000)
                if not batch:
                    break
                for row in batch:
                    rows.append(row)
                    size += sum(len(value.encode()) for value in row if value is not None)
                    if size >= self.max_bytes:
                        capped = True
                        break
        return rows, size, capped
