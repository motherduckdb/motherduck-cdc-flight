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
from types import SimpleNamespace

import pytest
from test_schema_cases import schema_source  # noqa: F401 (fixture)

from cdc_flight.sources.postgres.adapter import PostgresAdapter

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

    from cdc_flight.core.apply import sql_fold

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
            source = sql_fold.source_sql(layout, t.REL, frames_sql, soft, kind="postgres")
            statements.append(sql_fold.fold_sql(layout, t.REL, soft, kind="postgres"))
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
@pytest.mark.pg_compat("postgres_recorder")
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

    from cdc_flight.core.log import bootstrap
    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.source import Source
    from cdc_flight.sources.postgres.preflight import query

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
                log, _ = bootstrap.bootstrap_log(
                    s.con, config, create_objects=True, adapter=PostgresAdapter()
                )
                bootstrap.bootstrap_log(s.con, log.config, adapter=PostgresAdapter())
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


# R0b: per-connection recording (backfill, append, ingest, epoch) ---------------------------
#
# Ingest and backfill use several connections and threads, so statements from two connections
# interleave differently from run to run. These scenarios pin one ordered sequence per
# connection (or cursor), compared as a multiset of sequences: each connection's order and
# counts are pinned, and so is the set of connections.

# Values a live source makes differ per run, masked only where they occur (never a code constant):
# digests (the binding's, over the source's identity), the frames' day table (named after the day
# the frames were written), START_REPLICATION's position, and a page's unit bounds.
_LIVE = [
    (re.compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])"), "<sha256>"),
    (re.compile(r"frames_v2_[0-9]{8}"), "frames_v2_<day>"),
    # The stream's start position (a code constant such as '0/0' stays literal).
    (re.compile(r"(LOGICAL )[0-9A-F]{1,8}/[0-9A-F]{1,8}\b"), r"\1<lsn>"),
]
# Positions, masked before normalize(): a decimal LSN from 1e11 (a long-lived server's WAL) up to
# 1e12 has 12 digits, and normalize()'s <hex12> rule would mask it first.
_POSITIONS = [
    # Only the page's unit bounds: code constants (PG_EPOCH_US, the ordinal multiplier) stay literal.
    (re.compile(r"(unit_start_lsn\s*(?:>=|<=|<|>|=)\s*)[0-9]+"), r"\1<lsn>"),
]


def live(text):
    for pattern, token in _POSITIONS:
        text = pattern.sub(token, text)
    text = normalize(text)
    for pattern, token in _LIVE:
        text = pattern.sub(token, text)
    return text


def test_a_twelve_digit_position_is_a_position():
    """A unit bound past 1e11 is still <lsn>, never <hex12> (a server whose WAL passed ~93 GiB)."""
    bounds = "WHERE unit_start_lsn>=100290481944 AND unit_start_lsn<99999999"
    assert live(bounds) == "WHERE unit_start_lsn>=<lsn> AND unit_start_lsn<<lsn>"
    # Outside a position, an all-digit 12-hex id (a store's random suffix, ~0.4% of them) is
    # still <hex12>.
    assert (
        live('FROM "cdc_p0_123456789012"."sqltext".source')
        == 'FROM "cdc_p0_<hex12>"."sqltext".source'
    )


def oid_masker(named):
    """Mask each source table's OID (`named`: {oid text: relname}) as <oid:relname>, only where
    it stands alone: never inside an identifier, such as a store's random hex suffix whose digit
    run equals an OID (cdc_p0_c16413f31dba)."""
    pattern = re.compile(
        r"(?<![0-9A-Za-z_])(" + "|".join(map(re.escape, named)) + r")(?![0-9A-Za-z_])"
    )
    return lambda text: pattern.sub(lambda m: f"<oid:{named[m.group(1)]}>", text)


def test_an_oid_inside_an_identifier_is_not_masked():
    oids = oid_masker({"16413": "pulse_pkey"})
    assert oids("relation_id=16413 AND rel IN (16413::UINTEGER)") == (
        "relation_id=<oid:pulse_pkey> AND rel IN (<oid:pulse_pkey>::UINTEGER)"
    )
    # A store suffix (12 hex) whose digit run is the OID stays whole, so <hex12> masks it.
    assert live(oids('FROM "cdc_p0_c16413f31dba"."sqltext".source')) == (
        'FROM "cdc_p0_<hex12>"."sqltext".source'
    )


def recorded_per_connection(name, sequences):
    sequences = [[live(s) for s in seq] for seq in sequences if seq]
    texts = sorted({s for seq in sequences for s in seq})
    index = {t: i for i, t in enumerate(texts)}
    got = {
        "texts": texts,
        "connections": sorted([index[s] for s in seq] for seq in sequences),
    }
    data = json.loads(FIXTURE.read_text()) if FIXTURE.exists() else {}
    if UPDATE:
        data[name] = got
        FIXTURE.write_text(json.dumps(data, indent=0, sort_keys=True) + "\n")
        return
    assert name in data, f"no pinned SQL for {name}: run with CDC_SQL_TEXT_UPDATE=1"
    want = data[name]
    pinned = sorted([want["texts"][i] for i in seq] for seq in want["connections"])
    now = sorted([[texts[i] for i in seq] for seq in got["connections"]])
    if now == pinned:
        return
    extra = [s for s in now if s not in pinned]
    gone = [s for s in pinned if s not in now]
    raise AssertionError(
        f"{name}: the generated SQL changed: {len(now)} connections (pinned {len(pinned)}); "
        f"{len(extra)} sequences new or changed, {len(gone)} gone.\n"
        f"first new: {extra[0][:5] if extra else None}\nfirst gone: {gone[0][:5] if gone else None}"
    )


class Connections:
    """Per-connection statement lists for DuckDB (a recording proxy per connection and per
    cursor) and PostgreSQL (a recording cursor per psycopg2 connection; the replication
    stream's libpq connection)."""

    def __init__(self):
        self.lists = []

    def new(self):
        self.lists.append([])
        return self.lists[-1]

    def reset(self):
        for each in self.lists:
            each.clear()

    def duck(self, con):
        connections = self

        class Proxy:
            def __init__(self, con):
                self._con, self._sink = con, connections.new()

            def execute(self, statement, *args, **kwargs):
                self._sink.append(str(statement))
                return self._con.execute(statement, *args, **kwargs)

            def executemany(self, statement, *args, **kwargs):
                self._sink.append(str(statement))
                return self._con.executemany(statement, *args, **kwargs)

            def cursor(self):
                return Proxy(self._con.cursor())

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return self._con.__exit__(*exc)

            def __getattr__(self, name):
                return getattr(self._con, name)

        return Proxy(con)

    def postgres(self, monkeypatch):
        import psycopg2
        from psycopg2 import sql
        from psycopg2.extensions import cursor as base_cursor
        from psycopg2.extras import LogicalReplicationConnection, ReplicationCursor

        from cdc_flight.sources.postgres import replication

        sinks, alive = {}, []

        def sink(cur):
            # Keyed by id(): every connection is kept alive until the scenario ends, so a
            # closed one's id is never reused by the next (which would merge two sequences).
            key = id(cur.connection)
            if key not in sinks:
                alive.append(cur.connection)
                sinks[key] = self.new()
            return sinks[key]

        def text(cur, statement):
            return statement.as_string(cur) if isinstance(statement, sql.Composable) else statement

        class Recording(base_cursor):
            def execute(self, statement, params=None):
                sink(self).append(text(self, statement))
                return super().execute(statement, params)

        class RecordingReplication(ReplicationCursor):
            def execute(self, statement, params=None):
                sink(self).append(text(self, statement))
                return super().execute(statement, params)

            def start_replication(self, *args, **kwargs):
                sink(self).append("START_REPLICATION " + repr(sorted(kwargs)))
                return super().start_replication(*args, **kwargs)

        real = psycopg2.connect

        def connect(*args, **kwargs):
            repl = kwargs.get("connection_factory") is LogicalReplicationConnection
            kwargs.setdefault("cursor_factory", RecordingReplication if repl else Recording)
            return real(*args, **kwargs)

        monkeypatch.setattr(psycopg2, "connect", connect)
        real_stream = replication.connect
        connections = self

        class Stream:
            def __init__(self, conn):
                self._conn, self._sink = conn, connections.new()

            def exec_(self, command, *args, **kwargs):
                self._sink.append(bytes(command).decode())
                return self._conn.exec_(command, *args, **kwargs)

            def send_query(self, command, *args, **kwargs):
                self._sink.append(bytes(command).decode())
                return self._conn.send_query(command, *args, **kwargs)

            def __getattr__(self, name):
                return getattr(self._conn, name)

        monkeypatch.setattr(replication, "connect", lambda *a, **k: Stream(real_stream(*a, **k)))


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_an_append_tables_text_is_pinned(stores, fold):
    """An append (insert-only) table on a local store: inserts with duplicates and a NULL, a
    truncate in place, ignore_deletes, then apply: append_apply's statements and casts."""
    import pgstream
    import test_keyless_append as ka
    from test_apply2 import OTHER

    if stores[0].remote:
        pytest.skip("local store only (the recorder's proxy wraps the store's connection)")
    connections = Connections()
    store = stores[0]
    real = store.con
    store.con = connections.duck(real)
    try:
        env = ka.append_env(stores, fold=fold, ignore_deletes=True, max_commits=1)
        env.commit(ka.ins("1", "a"), ka.ins("1", "a"), ka.ins("2", None))
        assert ka.apply(env).status == "caught_up"
        env.commit(pgstream.delete(OTHER, ("1", "a")))
        env.commit(ka.ins("3", "c"), pgstream.truncate([OTHER]), ka.ins("4", "d"))
        env.feed([], close=True)
        assert ka.apply(env).status == "caught_up"
    finally:
        store.con = real
    recorded_per_connection(f"append_{fold}", connections.lists)


@pytest.mark.postgres
@pytest.mark.parametrize(
    "deletes",
    [
        pytest.param("hard", marks=pytest.mark.pg_compat("ingest_recorder_hard")),
        pytest.param("soft", marks=pytest.mark.pg_compat("ingest_recorder_soft")),
    ],
)
def test_ingest_backfill_and_epoch_text_is_pinned(stores, monkeypatch, deletes):
    """A keyed source on a local store, recorded per connection after its bootstrap (pinned by
    the postgres scenario): an ingest run; a backfill (start, chunks, a delete during catch-up,
    publish), hard and soft; an apply run; a recover-slot dry run after the slot is lost. Both
    sides: every DuckDB statement and every PostgreSQL statement, the replication stream's
    commands included."""
    from dataclasses import replace

    import conftest
    from psycopg2 import sql
    from test_backfill import drive
    from test_sql_fold_e2e import stamp_soft

    from cdc_flight.core.apply import deletes_mode
    from cdc_flight.core.apply.apply_run import ApplyRun
    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.core.log import bootstrap
    from cdc_flight.core.log.ingest import run_once
    from cdc_flight.core.runtime.config import BackfillConfig, IngestConfig
    from cdc_flight.source import Source
    from cdc_flight.sources.postgres.epoch import preview_epoch
    from cdc_flight.sources.postgres.preflight import query

    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    store = stores[0]
    if store.remote:
        pytest.skip("local store only (the recorder's proxy wraps the store's connection)")
    connections = Connections()
    with Source(dsn) as source:
        schema = source.schema
        major = int(source.execute("SHOW server_version_num")[0][0]) // 10000
        source.execute("CREATE TABLE pairs (a int, b text, v int, PRIMARY KEY (a, b))")
        source.execute("ALTER TABLE pairs REPLICA IDENTITY FULL")
        source.execute("INSERT INTO pairs SELECT i % 5, 'k' || i, i FROM generate_series(1, 120) i")
        pairs = f"{schema}.pairs"
        ingest = IngestConfig(
            "sqltext",
            "pr_" + schema,
            "pr_" + schema,
            (pairs,),
            heartbeat=schema + ".pulse",
            database=store.database.strip('"'),
            dsn=dsn,
            allow_local=True,
            runtime_seconds=60,
        )
        config = BackfillConfig(
            "sqltext",
            (pairs,),
            database=store.database.strip('"'),
            mirror_database=store.mirror_database.strip('"'),
            heartbeat=ingest.heartbeat,
            chunk_rows=40,
            marker_wait_seconds=0,
            allow_local=True,
            dsn=dsn,
        )
        con = connections.duck(store.con)
        backfill = None
        try:
            connections.postgres(monkeypatch)
            monkeypatch.setattr(bootstrap, "deployed", lambda c, cfg, ops: ({}, [], False))
            log, _ = bootstrap.bootstrap_log(
                con, ingest, create_objects=True, adapter=PostgresAdapter()
            )
            ingest = log.config
            if deletes == "soft":
                stamp_soft(log)
                monkeypatch.setattr(deletes_mode, "_baked", "soft")
            backfill = Backfill(con, config, adapter=PostgresAdapter())
            backfill.initialize()
            connections.reset()  # the bootstrap is the postgres scenario's

            source.execute("UPDATE pairs SET v = v + 1000 WHERE a = 0")
            assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
            deleted = []

            def between(result):
                if not deleted:
                    source.execute("DELETE FROM pairs WHERE v = 120")
                    deleted.append(result.status)

            assert drive(backfill, pairs, ingest, log, between=between).status == "published"
            apply = ApplyRun(con, replace(config, tables=(pairs,)))
            source.execute("DELETE FROM pairs WHERE a = 1 AND v < 20")
            assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
            assert apply.apply_table(pairs, "run").status == "caught_up"
            conftest.wait_slot_released(source.con, ingest.slot)
            query(source.con, "SELECT pg_drop_replication_slot(%s)", [ingest.slot])
            preview_epoch(ingest, log, "slot_lost")
            # The source tables' OIDs (inlined by the SQL fold) differ per run: named instead.
            named = dict(
                source.execute(
                    "SELECT c.oid::text,c.relname FROM pg_class c JOIN pg_namespace n ON "
                    "n.oid=c.relnamespace WHERE n.nspname=%s",
                    [schema],
                )
            )
        finally:
            monkeypatch.undo()
            if backfill is not None:
                backfill.close()
            conftest.wait_slot_released(source.con, ingest.slot)
            query(
                source.con,
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name LIKE %s AND NOT active",
                [ingest.slot + "%"],
            )
            query(
                source.con,
                sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(ingest.publication)),
            )
    oids = oid_masker(named)
    sequences = [[oids(t.replace(schema, "<schema>")) for t in seq] for seq in connections.lists]
    recorded_per_connection(f"ingest_backfill_epoch_{deletes}_{major}", sequences)


# The keyed snapshot chunk read --------------------------------------------------------------
# Every PostgreSQL statement of one resumed backfill run that reads one chunk, per path: exempt
# (no row security), the policy path (lock, state checks, row_security on, the post-check), a
# byte-capped chunk, and a column dropped under the generation (UndefinedColumn). The read's
# SQL is the same on every major CI runs, so each path has one pinned sequence for all of them.


@pytest.mark.postgres
@pytest.mark.parametrize("path", ["exempt", "policy", "capped", "changed"])
def test_a_keyed_chunk_reads_text_is_pinned(stores, schema_source, monkeypatch, path):  # noqa: F811
    import dataclasses

    from psycopg2 import sql
    from test_row_security_backfill import Role

    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.sources.postgres import row_security

    source, ingest, log, backfill, apply = schema_source
    if stores[0].remote:
        pytest.skip("local store only, as the other live scenarios")
    table, schema = f"{source.schema}.t_default", source.schema
    role = Role(source, ingest)
    try:
        config = backfill.config
        if path == "capped":  # two rows pass 1 KiB of text: the chunk stops there
            source.execute("UPDATE t_default SET a = repeat('x', 600)")
            config = dataclasses.replace(config, max_chunk_bytes=1024)
        reader = Backfill(backfill.con, config, adapter=PostgresAdapter())
        if path == "policy":
            role.rls("t_default")
            reader = role.backfill(backfill)
        assert reader.run_table(table, max_chunks=0).status == "snapshotting"
        reader.close()  # the next run's sessions are new, so the recorder sees all of them
        connections = Connections()
        connections.postgres(monkeypatch)
        if path == "changed":
            # Dropped inside the read's transaction, after the run's source check and before
            # the SELECT (guarded_read's state check comes between): UndefinedColumn.
            state = row_security.state

            def dropped_first(check, oid):
                source.execute(sql.SQL("ALTER TABLE t_default DROP COLUMN n"))
                monkeypatch.setattr(row_security, "state", state)
                return state(check, oid)

            monkeypatch.setattr(row_security, "state", dropped_first)
        try:
            # Capped: a second chunk resumes after the first's key (the ROW(...) > ROW(...) form).
            result = reader.run_table(table, max_chunks=2 if path == "capped" else 1)
        finally:
            monkeypatch.undo()
            reader.close()
        expected = {
            "changed": ("failed", "source table changed during backfill: UndefinedColumn", 0),
            "capped": ("snapshotting", "", 4),  # two byte-capped chunks of two rows each
        }.get(path, ("snapshotting", "", min(8, config.chunk_rows)))
        assert (result.status, result.detail, result.rows) == expected, result
    finally:
        role.drop()
    names = {role.name: "<role>", role.group: "<group>", schema: "<schema>"}

    def masked(text):
        for name, token in names.items():
            text = text.replace(name, token)
        return text

    recorded_per_connection(
        f"chunk_read_{path}", [[masked(t) for t in seq] for seq in connections.lists]
    )


# The standby chunk (replica capture): its replay readings around the read, and each early exit
# (promoted, replay below the persisted bound, replay behind the pin, replay going backwards
# across the read). A scripted connection answers the readings and records every statement;
# guarded_read is a marker here (its SQL is the policy path's, pinned above), so the sequence
# shows that no LOCK, state check or chunk cursor follows an early exit.


class _Standby:
    def __init__(self, sink, standby, before, after):
        self.sink, self.answers, self.closed = sink, [(standby, before), (after,)], 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.sink.append("COMMIT" if exc[0] is None else "ROLLBACK")
        return False

    def cursor(self, name=None):
        connection = self

        class Cursor:
            rows = [("r1",)]

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, statement, params=None):
                kind = "named " if name else ""
                connection.sink.append(
                    kind + (statement if isinstance(statement, str) else repr(statement))
                )

            def fetchone(self):
                return connection.answers.pop(0)

            def fetchmany(self, size):
                rows, Cursor.rows = Cursor.rows, []
                return rows

        return Cursor()


@pytest.mark.parametrize(
    "path,standby,before,after,bound,pin",
    [
        ("ok", True, 150, 160, 140, 100),
        ("promoted", False, 150, 160, 140, 100),
        ("regressed", True, 130, 160, 140, 100),
        ("behind", True, 90, 95, None, 100),
        # Below both the persisted bound and the pin: the bound's failure comes first.
        ("regressed_and_behind", True, 90, 95, 95, 100),
        ("backwards", True, 150, 149, 140, 100),
    ],
)
def test_a_standby_chunks_text_is_pinned(monkeypatch, path, standby, before, after, bound, pin):
    import contextlib
    from types import SimpleNamespace

    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.sources.postgres import chunks, row_security

    sink = []

    @contextlib.contextmanager
    def guarded(con, check, oid, schema, name):
        sink.append("<guarded_read>")
        yield
        sink.append("</guarded_read>")

    monkeypatch.setattr(row_security, "guarded_read", guarded)
    backfill = Backfill.__new__(Backfill)
    backfill.adapter = PostgresAdapter()
    backfill.config = SimpleNamespace(chunk_timeout_seconds=600, max_chunk_bytes=64 << 20)
    backfill._snapshot_pg = _Standby(sink, standby, before, after)
    gen = dict(
        replay_bound=bound,
        pin_lsn=pin,
        finality_mode="external",
        relation_id=1,
        columns=[],
        key_columns=[],
    )
    # The chunk's statement is a placeholder: its text is the keyed scenarios' (above).
    monkeypatch.setattr(chunks.KeyedChunks, "statement", lambda self, after: ("SELECT <chunk>", []))
    try:
        got = Backfill.read_chunk(backfill.chunk_reader(gen, "s", "t", {}), None, 0)
        rows, size, capped, replay = got.rows, got.size, got.capped, got.replay.lsn
        outcome = f"returned rows={rows} size={size} capped={capped} replay={replay}"
    except Exception as exc:  # the exit's kind and text are pinned with the statements
        outcome = f"{type(exc).__name__}: {exc}"
    recorded(f"standby_chunk_{path}", [*sink, outcome])


# The append snapshot copy (primary) ---------------------------------------------------------
# Every PostgreSQL statement of one append snapshot run, per connection: the start's refusal checks
# (catalog, publication, size, the replication-capability probe, free slots), the exported slot,
# the import, the copy in batches (each with its statement timeout), the guarded read's checks and
# B. Also the start's refusals (the size limit, a table outside the publication) and a column added
# after the pin ("changed its columns" inside the snapshot).


def _snapshot_era(source, path):
    """The start's refusal checks read old_snapshot_threshold only before PostgreSQL 17 (it
    was removed in 17): a run that reaches that check has one pinned sequence below 17 and
    one ("_pg17") from 17 on. The size limit and the publication refusals stop before it."""
    if path in ("limit", "publication"):
        return ""
    return "_pg17" if int(source.execute("SHOW server_version_num")[0][0]) >= 170000 else ""


@pytest.mark.postgres
@pytest.mark.parametrize("path", ["copy", "changed", "limit", "publication"])
def test_an_append_snapshots_text_is_pinned(stores, schema_source, monkeypatch, path):  # noqa: F811
    import dataclasses

    from psycopg2 import sql
    from test_append_snapshot import _setup

    from cdc_flight.core.backfill.backfill import Backfill

    if stores[0].remote:
        pytest.skip("local store only, as the other live scenarios")
    rows = tuple(f"r{i}" for i in range(5))
    source, ingest, log, snap, apply, table = _setup(schema_source, rows=rows)
    changes = {
        "copy": dict(chunk_rows=2),  # three batches
        "changed": {},
        "limit": dict(append_snapshot_max_bytes=1),
        "publication": dict(publication="nope"),
    }[path]
    snap = Backfill(
        snap.con, dataclasses.replace(snap.config, **changes), adapter=PostgresAdapter()
    )

    def fault(point):
        if path == "changed" and point == "after_pin":
            source.execute(sql.SQL("ALTER TABLE t_app ADD COLUMN extra int"))

    connections = Connections()
    connections.postgres(monkeypatch)
    try:
        result = snap.run_table(table, fault=fault)
    finally:
        monkeypatch.undo()
        snap.close()
    expected = {
        "copy": "waiting_for_marker",  # copied (3 batches), its marker not yet ingested
        "changed": "failed",
        "limit": "refused",
        "publication": "refused",
    }[path]
    assert result.status == expected, result
    if path == "changed":
        assert result.detail == "before the snapshot, the source table changed its columns", result
    schema = source.schema
    recorded_per_connection(
        f"append_snapshot_{path}{_snapshot_era(source, path)}",
        [[t.replace(schema, "<schema>") for t in seq] for seq in connections.lists],
    )


# The order across connections the per-connection scenarios can't show: one global sequence of
# the append snapshot copy's PostgreSQL events (each connection's creation, statements, session
# settings, fetches, commit and close), so the exporter's close after the import's SET
# TRANSACTION SNAPSHOT and before the first fetch, and the import's set_session, are pinned.


@pytest.mark.postgres
def test_an_append_snapshots_order_across_connections_is_pinned(stores, schema_source, monkeypatch):  # noqa: F811
    import dataclasses

    import psycopg2
    from psycopg2 import sql
    from psycopg2.extensions import connection as base_connection
    from psycopg2.extensions import cursor as base_cursor
    from psycopg2.extras import LogicalReplicationConnection, ReplicationCursor
    from test_append_snapshot import _setup

    from cdc_flight.core.backfill.backfill import Backfill

    if stores[0].remote:
        pytest.skip("local store only, as the other live scenarios")
    source, ingest, log, snap, apply, table = _setup(schema_source, rows=("a", "b", "c"))
    snap = Backfill(
        snap.con, dataclasses.replace(snap.config, chunk_rows=2), adapter=PostgresAdapter()
    )
    events, names, kept = [], {}, []

    def name(con):
        # Labelled by identity. Each labelled connection is kept referenced for the scenario, so a
        # closed one that is garbage-collected can't hand its id(), and so its label, to the next
        # connection opened (that made the labels depend on GC timing).
        if id(con) not in names:
            kept.append(con)
        return names.setdefault(id(con), f"c{len(names)}")

    def text(cur, statement):
        return statement.as_string(cur) if isinstance(statement, sql.Composable) else statement

    def cursor_class(base):
        class Logged(base):
            def execute(self, statement, params=None):
                events.append(f"{name(self.connection)} execute {text(self, statement)}")
                return super().execute(statement, params)

            def fetchmany(self, size=None):
                events.append(f"{name(self.connection)} fetchmany")
                return super().fetchmany(size)

        return Logged

    def connection_class(base, kind):
        class Logged(base):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                events.append(f"{name(self)} connect {kind}")

            def set_session(self, *args, **kwargs):
                events.append(f"{name(self)} set_session {sorted(kwargs.items())}")
                return super().set_session(*args, **kwargs)

            def commit(self):
                events.append(f"{name(self)} commit")
                return super().commit()

            def close(self):
                if not self.closed:
                    events.append(f"{name(self)} close")
                return super().close()

        return Logged

    real = psycopg2.connect
    regular = connection_class(base_connection, "regular")
    replication = connection_class(LogicalReplicationConnection, "replication")

    def connect(*args, **kwargs):
        if kwargs.get("connection_factory") is LogicalReplicationConnection:
            kwargs["connection_factory"] = replication
            kwargs.setdefault("cursor_factory", cursor_class(ReplicationCursor))
        else:
            kwargs.setdefault("connection_factory", regular)
            kwargs.setdefault("cursor_factory", cursor_class(base_cursor))
        return real(*args, **kwargs)

    monkeypatch.setattr(psycopg2, "connect", connect)
    try:
        result = snap.run_table(table)
    finally:
        monkeypatch.undo()
        snap.close()
    assert result.status == "waiting_for_marker", result
    recorded(
        f"append_snapshot_order{_snapshot_era(source, 'copy')}",
        [e.replace(source.schema, "<schema>") for e in events],
    )


# The standby's append copy (replica capture), on scripted connections: one global sequence of its
# PostgreSQL events (connections, statements, session settings, fetches, commit, close) and the
# generation's steps (copy_started, finish_scan). The order pinned: the export slot, the import's
# session and SET TRANSACTION SNAPSHOT, the replay read (C check), the exporter's close,
# copy_started, the source checks, the same-server check, the guarded copy, finish_scan, commit.


class _Scripted:
    """A psycopg2-like connection answering the copy's reads; every event goes to `log`."""

    ANSWERS = (
        ("SHOW DateStyle", [("ISO, MDY",)]),
        ("SHOW bytea_output", [("hex",)]),
        ("SHOW extra_float_digits", [("1",)]),
        ("CREATE_REPLICATION_SLOT", [("slot", "0/100", "snap-1", "pgoutput")]),
        ("SELECT pg_is_in_recovery()", [(True, 300)]),
        ("SELECT relkind,relreplident", [("r", "f")]),
        ("SELECT 1 FROM pg_publication_rel", [(1,)]),
        ("SELECT attname,atttypid,atttypmod FROM", []),
        ("SELECT host(inet_server_addr())", [("h", 5432, "t0")]),
    )

    def __init__(self, log, name, kind):
        self.log, self.name, self.closed, self.autocommit = log, name, 0, False
        self.info = type("Info", (), {"ssl_in_use": False})()
        log.append(f"{name} connect {kind}")

    def get_backend_pid(self):
        return 42

    def cancel(self):
        self.log.append(f"{self.name} cancel")

    def set_session(self, **kwargs):
        self.log.append(f"{self.name} set_session {sorted(kwargs.items())}")

    def commit(self):
        self.log.append(f"{self.name} commit")

    def close(self):
        if not self.closed:
            self.log.append(f"{self.name} close")
        self.closed = 1

    def cursor(self, name=None):
        connection = self

        class Cursor:
            description, answer = None, []

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, statement, params=None):
                text = statement if isinstance(statement, str) else repr(statement)
                connection.log.append(f"{connection.name} execute {text}")
                for prefix, rows in connection.ANSWERS:
                    if text.startswith(prefix):
                        self.description, self.answer = [("x",)], list(rows)
                        return
                self.description, self.answer = None, []

            def fetchall(self):
                return self.answer

            def fetchone(self):
                return self.answer.pop(0)

            def fetchmany(self, size=None):
                connection.log.append(f"{connection.name} fetchmany")
                return []

        return Cursor()


def test_a_standby_append_copys_order_is_pinned(monkeypatch):
    import contextlib

    import psycopg2

    from cdc_flight.core.backfill import standby_backfill as sb
    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.core.runtime.config import BackfillConfig
    from cdc_flight.sources.postgres import row_security

    log = []

    def connect(*args, **kwargs):
        kind = "replication" if "connection_factory" in kwargs else "regular"
        return _Scripted(log, f"c{sum(e.endswith(('regular', 'replication')) for e in log)}", kind)

    @contextlib.contextmanager
    def guarded(con, check, oid, schema, name):
        log.append("<guarded_read>")
        yield
        log.append("</guarded_read>")

    monkeypatch.setattr(psycopg2, "connect", connect)
    monkeypatch.setattr(row_security, "guarded_read", guarded)
    backfill = Backfill.__new__(Backfill)
    backfill.adapter = PostgresAdapter()
    backfill.reader = SimpleNamespace(kind="postgres")  # a postgres store's reader
    backfill.config = BackfillConfig(
        "s", ("public.t",), dsn="host=h dbname=d", allow_local=True, chunk_rows=2
    )
    backfill._pg = backfill._snapshot_pg = None
    gen = dict(
        generation_id="0" * 32,
        pin_lsn=100,
        relation_id=7,
        columns=[],
        excluded_columns=None,
        rows=0,
        chunks=0,
    )

    class Lease:
        def progress_scan(self, gen, **fields):
            log.append(f"progress_scan {sorted(fields)}")

        def finish_scan(self, gen, **fields):
            log.append(f"finish_scan {sorted(fields.items())}")

    @contextlib.contextmanager
    def held(generation_id, token):
        yield Lease()

    backfill.held = held
    backfill.generation = lambda generation_id: gen
    backfill.staging_current = lambda gen, schema: {"target": "x"}
    assert sb.append_copy(backfill, "public.t", gen, "token") is None
    recorded("standby_append_copy_order", log)
