"""The SQL-text recorder: the exact SQL the code generates, pinned (the source-adapter refactor's
safety net; dev-docs/sources.md, "The refactor's rules").

Each scenario records the text of every statement the code sends, normalized only for values that differ
per run (temporary paths and random hex ids), as the ordered sequence of statements: a statement that
appears, disappears, changes by one byte, runs a different number of times or moves fails. The pinned fixture is
tests/fixtures/sql-text.json. A refactor that is meant to change no behaviour must reproduce it exactly;
a change that is meant to alter SQL updates the fixture in the same PR, where the reviewer sees the diff.

- `sql_fold`: the SQL fold's generators (fold_sql, merge_sql, plan_sql, page_plan_sql, source_sql) over the
  differential test's layouts, hard and soft.
- `apply_e2e`: every DuckDB statement of a local store's initialize, ingest appends and apply runs on both
  folds (test_sql_fold_e2e's fixed scenarios, hard and soft): the core's log, apply, MERGE and DDL text.
- `postgres_<major>` (needs CDC_TEST_PG_DSN): every statement the PostgreSQL side executes, recorded at
  the connection (regular and replication), during a first registration with create_objects and a second,
  registered preflight, pinned per major version (13, 16 and 18, as CI runs them).

Update: CDC_SQL_TEXT_UPDATE=1 pytest tests/test_sql_text.py (then review the fixture's diff).
"""

import json
import os
import re
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures/sql-text.json"
UPDATE = os.getenv("CDC_SQL_TEXT_UPDATE") == "1"

_VOLATILE = [
    (re.compile(r"/tmp/[^\s'\"]+|/home/[^\s'\"]+"), "<path>"),
    (re.compile(r"(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])"), "<hex>"),
    (re.compile(r"(?<![0-9a-f])[0-9a-f]{12}(?![0-9a-f])"), "<hex12>"),
    (re.compile(r"cdc_p0_[0-9a-f]{6,}"), "<schema>"),
]


def normalize(text):
    for pattern, token in _VOLATILE:
        text = pattern.sub(token, text)
    return text


def recorded(name, statements):
    """Compare (or, in update mode, write) one scenario: its distinct texts, and the ordered
    sequence of statements as indices into them. The order and the count are pinned too: an
    extra round trip, a statement run twice, or one moved across a transaction boundary fails."""
    sequence = [normalize(s) for s in statements]
    texts = sorted(set(sequence))
    index = {t: i for i, t in enumerate(texts)}
    got = {"texts": texts, "sequence": [index[t] for t in sequence]}
    data = json.loads(FIXTURE.read_text()) if FIXTURE.exists() else {}
    if UPDATE:
        data[name] = got
        FIXTURE.parent.mkdir(parents=True, exist_ok=True)
        FIXTURE.write_text(json.dumps(data, indent=0, sort_keys=True) + "\n")
        return
    assert name in data, f"no pinned SQL for {name}: run with CDC_SQL_TEXT_UPDATE=1"
    want = data[name]
    pinned = [want["texts"][i] for i in want["sequence"]]
    if sequence == pinned:
        return
    at = next(
        (i for i, (a, b) in enumerate(zip(sequence, pinned)) if a != b),
        min(len(sequence), len(pinned)),
    )
    raise AssertionError(
        f"{name}: the generated SQL changed: {len(sequence)} statements, pinned {len(pinned)}; "
        f"the first difference at #{at}:\n"
        f"now:    {sequence[at][:300] if at < len(sequence) else '(none)'}\n"
        f"pinned: {pinned[at][:300] if at < len(pinned) else '(none)'}"
    )


class Recorder:
    """A DuckDB connection that records the text of every statement it executes."""

    def __init__(self, con, sink):
        self._con, self._sink = con, sink

    def execute(self, statement, *args, **kwargs):
        self._sink.append(str(statement))
        return self._con.execute(statement, *args, **kwargs)

    def executemany(self, statement, *args, **kwargs):
        self._sink.append(str(statement))
        return self._con.executemany(statement, *args, **kwargs)

    def cursor(self):
        return Recorder(self._con.cursor(), self._sink)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self._con.__exit__(*exc)

    def __getattr__(self, name):
        return getattr(self._con, name)


# The SQL fold's generators ------------------------------------------------------------------


def test_the_sql_folds_text_is_pinned():
    import test_sql_fold as t

    from cdc_flight import sql_fold

    statements = []
    for seed in range(6):
        g, version, desc, columns, frames, logical = t.scenario(seed)
        keys, names = g.keys, g.names
        full = json.loads(desc)["identity"] == "f"
        layout = sql_fold.Layout(tuple(columns), keys, names, full)
        positions = tuple(names.index(k) + 1 for k in keys)
        versions = {version: (len(names), positions)}
        frames_sql = "SELECT * FROM frames_in"
        statements.append(sql_fold.plan_sql(frames_sql, t.REL, versions))
        statements.append(
            sql_fold.page_plan_sql(frames_sql, [(t.REL, version, len(names), positions)])
        )
        for soft in (False, True):
            source = sql_fold.source_sql(layout, t.REL, frames_sql, soft)
            statements.append(sql_fold.fold_sql(layout, t.REL, soft))
            statements.append(source)
            statements.append(sql_fold.merge_sql('"m"."t"', keys, columns, source, soft))
    recorded("sql_fold", statements)


# The core's DuckDB statements end to end ----------------------------------------------------


@pytest.mark.parametrize("soft", [False, True], ids=["hard", "soft"])
def test_the_apply_runs_text_is_pinned(tmp_path, monkeypatch, soft):
    import test_sql_fold_e2e as e2e

    statements = []
    real = e2e.duckdb.connect

    def connect(*args, **kwargs):
        return Recorder(real(*args, **kwargs), statements)

    monkeypatch.setattr(e2e.duckdb, "connect", connect)
    cases = e2e.SOFT_FIXED if soft else {k: e2e.FIXED[k] for k in sorted(e2e.FIXED)[:6]}
    options = {"deletes": "soft"} if soft else {}
    for name in sorted(cases):
        layout, script = cases[name]
        e2e.run_pair(tmp_path / name, layout, script, max_commits=1, **options)
    recorded("apply_e2e_soft" if soft else "apply_e2e_hard", statements)


# The PostgreSQL side's statements -----------------------------------------------------------


@pytest.mark.postgres
def test_the_postgres_sides_text_is_pinned(stores, monkeypatch):
    """Every statement the PostgreSQL side executes, on regular and replication connections,
    during a first registration (create_objects) and a registered preflight. Recorded at the
    connection (a recording cursor on every psycopg2 connection opened meanwhile), so it doesn't
    depend on which module bound `query` by name, or on import order. psycopg2 composes SQL
    against a connection, so Composed statements are rendered with the cursor."""
    import conftest
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extensions import cursor as base_cursor
    from psycopg2.extras import LogicalReplicationConnection, ReplicationCursor

    from cdc_flight import bootstrap
    from cdc_flight.config import IngestConfig
    from cdc_flight.preflight import query
    from cdc_flight.source import Source

    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    statements = []

    def text(cur, statement):
        return statement.as_string(cur) if isinstance(statement, sql.Composable) else statement

    class Recording(base_cursor):
        def execute(self, statement, params=None):
            statements.append(text(self, statement))
            return super().execute(statement, params)

    class RecordingReplication(ReplicationCursor):
        def execute(self, statement, params=None):
            statements.append(text(self, statement))
            return super().execute(statement, params)

    real = psycopg2.connect

    def connect(*args, **kwargs):
        replication = kwargs.get("connection_factory") is LogicalReplicationConnection
        kwargs.setdefault("cursor_factory", RecordingReplication if replication else Recording)
        return real(*args, **kwargs)

    s, _ = stores
    with Source(dsn) as source:
        schema = source.schema
        # Preflight's SQL differs by major version (publication filters, row security,
        # standby views): one pinned sequence per major CI runs (13, 16, 18).
        major = int(source.execute("SHOW server_version_num")[0][0]) // 10000
        config = IngestConfig(
            "sqltext",
            "pr_" + schema,
            "pr_" + schema,
            (f"{schema}.items",),
            heartbeat=schema + ".pulse",
            database=s.database.strip('"'),
            dsn=dsn,
            allow_local=True,
        )
        try:
            with monkeypatch.context() as patch:
                patch.setattr(psycopg2, "connect", connect)
                patch.setattr(bootstrap, "deployed", lambda con, cfg, ops: ({}, [], False))
                log, _ = bootstrap.bootstrap_log(s.con, config, create_objects=True)
                bootstrap.bootstrap_log(s.con, log.config)
        finally:
            conftest.wait_slot_released(source.con, config.slot)
            query(
                source.con,
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name=%s AND NOT active",
                [config.slot],
            )
            query(
                source.con,
                sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(config.publication)),
            )
    recorded(f"postgres_{major}", [t.replace(schema, "<schema>") for t in statements])
