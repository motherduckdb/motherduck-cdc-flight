"""The conformance suite's PostgreSQL harness (tests/test_conformance.py): drives a real source on
CDC_TEST_PG_DSN through the PostgreSQL adapter. It drives the source and nothing else; the
assertions are the suite's.

Every object it creates is named after one per-test tag (cdc_conf_<8 hex>): its schema, its
publication and its slot. Teardown drops only what this harness recorded creating, through the
adapter's drop_capture for the slot. A local server is shared with slots that must never be
dropped (other runs', other streams').
"""

import uuid

import conftest
import psycopg2
from psycopg2 import sql

from cdc_flight.core.adapter import Position
from cdc_flight.core.runtime.config import IngestConfig
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.sources.postgres.connect import connect, query


class PostgresHarness:
    kind = "postgres"
    # Capability flags: what this source can be made to do (a test the harness can't drive
    # is skipped by flag, never by kind).
    capabilities = frozenset({"rename", "lose_history", "toast", "identity_full", "standby"})

    def __init__(self, dsn):
        self.dsn = dsn
        self.tag = "cdc_conf_" + uuid.uuid4().hex[:8]
        self.adapter = PostgresAdapter()
        self.created = []  # (kind, name), in creation order
        self.sessions = []  # chunk sessions to close
        self.tables = []
        self.session = connect(self.config())
        query(self.session, sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.tag)))
        self.created.append(("schema", self.tag))
        query(
            self.session,
            sql.SQL("CREATE TABLE {}.pulse (id text PRIMARY KEY, marker text)").format(
                sql.Identifier(self.tag)
            ),
        )
        query(self.session, sql.SQL("CREATE PUBLICATION {}").format(sql.Identifier(self.tag)))
        self.created.append(("publication", self.tag))
        self._publish("pulse")

    # The source --------------------------------------------------------------------------------

    def config(self, **changes):
        values = dict(
            source_id="conf",
            slot=self.tag,
            publication=self.tag,
            tables=tuple(f"{self.tag}.{t}" for t in getattr(self, "tables", ())),
            heartbeat=f"{self.tag}.pulse",
            database="conf",
            dsn=self.dsn,
            allow_local=True,
        )
        values.update(changes)
        return IngestConfig(
            values.pop("source_id"), values.pop("slot"), values.pop("publication"),
            values.pop("tables"), **values,
        )  # fmt: skip

    def qualified(self, table):
        return f"{self.tag}.{table}"

    def create_table(self, name, columns, key, *, identity="default"):
        """`columns`: [(name, type)]; `key`: the primary key's column names."""
        cols = sql.SQL(",").join(
            sql.SQL("{} {}").format(sql.Identifier(n), sql.SQL(t)) for n, t in columns
        )
        query(
            self.session,
            sql.SQL("CREATE TABLE {}.{} ({}, PRIMARY KEY ({}))").format(
                sql.Identifier(self.tag),
                sql.Identifier(name),
                cols,
                sql.SQL(",").join(sql.Identifier(k) for k in key),
            ),
        )
        if identity == "full":
            query(
                self.session,
                sql.SQL("ALTER TABLE {}.{} REPLICA IDENTITY FULL").format(
                    sql.Identifier(self.tag), sql.Identifier(name)
                ),
            )
        self._publish(name)
        self.tables.append(name)
        return self.relation_id(name)

    def _publish(self, name):
        query(
            self.session,
            sql.SQL("ALTER PUBLICATION {} ADD TABLE {}.{}").format(
                sql.Identifier(self.tag), sql.Identifier(self.tag), sql.Identifier(name)
            ),
        )

    def drop_table(self, name):
        query(
            self.session,
            sql.SQL("DROP TABLE {}.{}").format(sql.Identifier(self.tag), sql.Identifier(name)),
        )
        self.tables.remove(name)

    def relation_id(self, name):
        return int(query(self.session, "SELECT %s::regclass::oid", [self.qualified(name)])[0][0])

    def commit(self, *writes):
        """One source transaction of neutral writes: ("insert", table, {column: value}),
        ("update", table, {key: value}, {column: value}) or ("delete", table, {key: value}).
        Returns its commit time as µs since 2000-01-01 UTC, read inside it."""
        con = psycopg2.connect(self.dsn)
        try:
            with con, con.cursor() as cur:
                for op, table, *rest in writes:
                    target = sql.SQL("{}.{}").format(
                        sql.Identifier(self.tag), sql.Identifier(table)
                    )
                    if op == "insert":
                        (row,) = rest
                        statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                            target,
                            sql.SQL(",").join(map(sql.Identifier, row)),
                            sql.SQL(",").join(sql.Placeholder() * len(row)),
                        )
                        cur.execute(statement, list(row.values()))
                    else:
                        where, changes = rest[0], (rest[1] if op == "update" else {})
                        match = sql.SQL(" AND ").join(
                            sql.SQL("{}=%s").format(sql.Identifier(k)) for k in where
                        )
                        if op == "update":
                            sets = sql.SQL(",").join(
                                sql.SQL("{}=%s").format(sql.Identifier(k)) for k in changes
                            )
                            statement = sql.SQL("UPDATE {} SET {} WHERE {}").format(
                                target, sets, match
                            )
                        else:
                            statement = sql.SQL("DELETE FROM {} WHERE {}").format(target, match)
                        cur.execute(statement, [*changes.values(), *where.values()])
                cur.execute(
                    "SELECT (extract(epoch FROM statement_timestamp()) - 946684800) * 1000000"
                )
                return int(cur.fetchone()[0])
        finally:
            con.close()

    def rename(self, old, new):
        query(
            self.session,
            sql.SQL("ALTER TABLE {}.{} RENAME TO {}").format(
                sql.Identifier(self.tag), sql.Identifier(old), sql.Identifier(new)
            ),
        )

    def add_column(self, table, name, dtype):
        query(
            self.session,
            sql.SQL("ALTER TABLE {}.{} ADD COLUMN {} {}").format(
                sql.Identifier(self.tag),
                sql.Identifier(table),
                sql.Identifier(name),
                sql.SQL(dtype),
            ),
        )

    # The capture -------------------------------------------------------------------------------

    def capture(self):
        """Create this harness's own slot through the adapter (recorded for teardown)."""
        state = self.adapter.ensure_capture(self.session, self.config(), create=True)
        if state == "created":
            self.created.append(("slot", self.tag))
        return state

    def chunk_session(self):
        """A session for chunk reads (each in its own transaction), closed at teardown."""
        from cdc_flight.sources.postgres.reads import connect_snapshot

        session = connect_snapshot(self.config())
        self.sessions.append(session)
        return session

    def lose_history(self, position):
        """The source no longer has history before `position`: its own slot advanced past it."""
        conftest.wait_slot_released(self.session, self.tag)
        query(
            self.session,
            "SELECT pg_replication_slot_advance(%s,%s::pg_lsn)",
            [self.tag, position.text()],
        )

    def confirmed(self):
        """The slot's confirmed point (what the source treats as acknowledged)."""
        row = query(
            self.session,
            "SELECT confirmed_flush_lsn-'0/0'::pg_lsn FROM pg_replication_slots WHERE slot_name=%s",
            [self.tag],
        )
        return Position(int(row[0][0]))

    def open(self, position):
        stream = self.adapter.open_stream(self.config(), fence=lambda lsn: None)
        try:
            stream.start(self.config(), self.tag, position)
        except BaseException:
            stream.close()  # a refused start leaves no open stream
            raise
        return stream

    # Teardown ----------------------------------------------------------------------------------

    def close(self):
        """Drop only what this harness recorded creating, newest first."""
        for session in self.sessions:
            session.close()
        for kind, name in reversed(self.created):
            try:
                if kind == "slot":
                    conftest.wait_slot_released(self.session, name)
                    self.adapter.drop_capture(self.session, self.config(slot=name))
                elif kind == "publication":
                    query(self.session, sql.SQL("DROP PUBLICATION {}").format(sql.Identifier(name)))
                elif kind == "schema":
                    query(
                        self.session,
                        sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)),
                    )
            except psycopg2.Error:
                pass  # best effort; the next kind still goes
        self.session.close()
