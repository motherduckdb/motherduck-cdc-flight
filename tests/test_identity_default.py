"""REPLICA IDENTITY FULL optional (0.3.0; releases.IDENTITY_DEFAULT): a TOAST-capable
table under the default identity captures and applies correctly.

- apply fills an unchanged TOASTed cell from the mirror row, on both folds, and its live
  path still holds missing_baseline for a partial update of a row the mirror lacks (the
  catch-up deferral is backfill's only);
- on PostgreSQL: a table switched to the default identity with an out-of-line value, its
  updates leaving it unchanged (UNCHANGED cells in the log), applies with the mirror equal
  to the source;
- the gate: below IDENTITY_DEFAULT ingest holds such a table `identity_not_full`, as
  before; at it the hold clears.
"""

import pgstream
import pytest
from test_apply2 import COLUMNS, OID, TABLE, Env, ins
from test_backfill2_pg import populated2  # noqa: F401 (fixture)
from test_exclusion_ingest import stamp
from test_exclusion_md import mirror_columns, publish

from cdc_flight.core.apply.exclusion import EXCLUSION
from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.ops.releases import IDENTITY_DEFAULT, STAMP
from cdc_flight.sources.postgres.adapter import PostgresAdapter

DEFAULT_REL = pgstream.relation(OID, "public", "items", "d", COLUMNS)


def partial(key):
    """An UPDATE under the default identity leaving the TOASTed `v` unchanged."""
    return pgstream.update(OID, (key, pgstream.UNCHANGED))


@pytest.mark.parametrize("stores", ["local"], indirect=True)
@pytest.mark.parametrize("fold", ["sql", "python"])
def test_apply_fills_unchanged_values_and_still_holds_a_missing_row(stores, fold):
    env = Env(stores, fold=fold)
    stamp(env.log, IDENTITY_DEFAULT)  # past the gate: the deferral is backfill's only
    env.apply.start_from_log(TABLE)
    env.commit(DEFAULT_REL, ins("1", "a"))
    env.commit(partial("1"))  # v unchanged: kept from the mirror row
    result = env.apply.apply_table(TABLE, "run")
    assert result.status == "caught_up", result
    assert env.mirror() == {"1": "a"}
    env.commit(partial("9"))  # a row the mirror lacks: apply holds, as always
    env.feed([], close=True)  # apply reads complete units only
    held = env.apply.apply_table(TABLE, "run2")
    assert held.status == "needs_action", held
    assert held.detail == "update of a row absent from the mirror lacks a full image"
    assert env.mirror() == {"1": "a"}


def frames_with_unchanged(log):
    """EVENT frames whose new image has an UNCHANGED cell (kind 2), over every day table."""
    days = [
        t
        for (t,) in log.execute(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name=? AND "
            "table_name LIKE 'frames_v2_%'",
            [log.config.source_id],
        ).fetchall()
    ]
    return sum(
        log.execute(
            f"SELECT count(*) FROM {{s}}{day} WHERE record_kind=1 AND new IS NOT NULL "
            "AND list_contains(new.kinds, 2::UTINYINT)"
        ).fetchone()[0]
        for day in days
    )


@pytest.mark.postgres
def test_a_default_identity_table_with_out_of_line_values_applies(stores, populated2):  # noqa: F811
    """A held table clears past the gate. Then, under the default identity: updates that
    leave an out-of-line value unchanged log it UNCHANGED, and apply keeps the mirror
    equal to the source."""
    from dataclasses import replace

    from test_phase2 import assert_mirror_equals_source

    from cdc_flight.core.apply.apply2 import Apply2

    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, EXCLUSION)  # below the gate: FULL is still required
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    oid = backfill.registered(big)[0]
    # Large, incompressible-by-storage values, stored out of line (EXTERNAL: no compression).
    source.execute("ALTER TABLE big ALTER COLUMN v SET STORAGE EXTERNAL")
    source.execute("UPDATE big SET v = repeat(md5(id::text), 100) WHERE id <= 20")
    source.execute("ALTER TABLE big REPLICA IDENTITY DEFAULT")
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    held = log.execute("SELECT held_reason FROM {s}tables WHERE relation_id=?", [oid]).fetchone()
    assert held == ("identity_not_full",), held
    # Past the gate the hold clears (a cleared table check resyncs: a new generation).
    stamp(log, IDENTITY_DEFAULT)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    held = log.execute("SELECT held_reason FROM {s}tables WHERE relation_id=?", [oid]).fetchone()
    assert held == (None,), held
    publish(backfill, source, ingest, log, big, 600000)
    apply = Apply2(stores[0].con, replace(backfill.config, tables=(big,)), retention=retention())
    assert "v" in mirror_columns(apply, oid)
    # Updates that leave v unchanged: logged UNCHANGED, filled from the mirror row.
    before = frames_with_unchanged(log)
    source.execute("UPDATE big SET note = 'n-' || id WHERE id <= 20")
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert frames_with_unchanged(log) > before  # the path under test really ran
    [outcome] = apply.run()
    assert outcome.status == "caught_up", outcome
    assert_mirror_equals_source(apply, source, big)
    # Then a change of v itself, and a delete (a key-only old image).
    source.execute("UPDATE big SET v = 'short' WHERE id = 3")
    source.execute("DELETE FROM big WHERE id = 4")
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    [outcome] = apply.run()
    assert outcome.status == "caught_up", outcome
    assert_mirror_equals_source(apply, source, big)


@pytest.mark.postgres
def test_an_out_of_line_key_is_logged_in_the_old_tuple():
    """Pinned on this PostgreSQL: an UPDATE under the default identity that
    leaves an out-of-line (EXTERNAL, over the TOAST threshold) primary key unchanged sends
    the key as UNCHANGED in the new tuple, and the key in a `K` old tuple, so the fold's
    key_of fallback reads it (no key_cell hold)."""
    import os
    import uuid

    import psycopg2

    from cdc_flight.sources.postgres import pgoutput

    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    tag = uuid.uuid4().hex[:8]
    table, pub, slot = f"rif_key_{tag}", f"rif_pub_{tag}", f"rif_slot_{tag}"
    con = psycopg2.connect(dsn)
    con.autocommit = True
    cur = con.cursor()
    try:
        cur.execute(f"CREATE TABLE {table} (id text PRIMARY KEY, n int)")
        cur.execute(f"ALTER TABLE {table} ALTER COLUMN id SET STORAGE EXTERNAL")
        key = "k" * 2300  # over the ~2 KB threshold, under the btree limit
        cur.execute(f"INSERT INTO {table} VALUES (%s, 1)", [key])
        cur.execute(f"CREATE PUBLICATION {pub} FOR TABLE {table}")
        cur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", [slot])
        cur.execute(f"UPDATE {table} SET n = 2")
        cur.execute(
            "SELECT data FROM pg_logical_slot_get_binary_changes(%s, NULL, NULL, "
            "'proto_version', '1', 'publication_names', %s)",
            [slot, pub],
        )
        updates = [
            m
            for m in (pgoutput.decode(bytes(row[0])) for row in cur.fetchall())
            if m.get("kind") == "update"
        ]
        cur.execute("SELECT current_setting('server_version')")
        version = cur.fetchone()[0]
    finally:
        cur.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name=%s",
            [slot],
        )
        cur.execute(f"DROP PUBLICATION IF EXISTS {pub}")
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        con.close()
    (update,) = updates
    assert update["new"][0].kind == "unchanged", (version, update["new"][0])
    assert update["old"] is not None, f"no old tuple on PostgreSQL {version}"
    assert update["old"][0].value == key, version


def test_a_new_sources_levels_come_from_its_deployed_flights():
    """The deploy ran before the store existed (it recorded nothing): what it would have
    recorded, from cdc_ops.flights rows."""
    from cdc_flight.core.ops.releases import DESTRUCTIVE_READERS, LOG_READERS, deployed_levels
    from cdc_flight.deploy.deploy_flights import DESTRUCTIVE

    assert DESTRUCTIVE_READERS == DESTRUCTIVE
    every = [(c, f"id-{c}", "0.3.0") for c in LOG_READERS]
    assert deployed_levels(every, "0.3.0")[2] is True
    opted_out = [r for r in every if r[0] not in DESTRUCTIVE]
    deployed, absent, ready = deployed_levels(opted_out, "0.3.0")
    assert ready and absent == list(DESTRUCTIVE) and set(deployed) == set(LOG_READERS) - set(absent)
    older = [(c, f, "0.2.0" if c == "apply" else v) for c, f, v in every]
    assert deployed_levels(older, "0.3.0")[2] is False  # an apply at an older release
    assert deployed_levels([], "0.3.0")[2] is False  # nothing deployed (a local bootstrap)


@pytest.mark.postgres
@pytest.mark.parametrize("deployed_ready", [True, False], ids=["flights-deployed", "none"])
def test_a_new_source_registers_and_ingests_a_default_identity_table(
    stores, monkeypatch, deployed_ready
):
    """A new source whose deploy ran before preflight: the first registration takes the
    deployed Flights' levels (cdc_ops.flights, simulated) and records them, so the first
    ingest run doesn't hold the default-identity TOAST table. With no Flights deployed (a
    local bootstrap), FULL is still required, as before."""
    import os

    import conftest
    from psycopg2 import sql

    from cdc_flight.core.log import bootstrap
    from cdc_flight.core.ops.releases import DESTRUCTIVE_READERS, LOG_READERS
    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.source import Source
    from cdc_flight.sources.postgres.preflight import PreflightError, query

    dsn = os.getenv("CDC_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CDC_TEST_PG_DSN for real PostgreSQL probes")
    s, _ = stores
    flights = {c: f"id-{c}" for c in LOG_READERS if c not in DESTRUCTIVE_READERS}
    monkeypatch.setattr(
        bootstrap,
        "deployed",
        lambda con, config, ops: (
            (flights, list(DESTRUCTIVE_READERS), True) if deployed_ready else ({}, [], False)
        ),
    )
    with Source(dsn) as source:
        schema = source.schema
        source.execute("CREATE TABLE docs (id int PRIMARY KEY, body text)")  # DEFAULT identity
        source.execute("INSERT INTO docs VALUES (1, 'a')")
        ingest = IngestConfig(
            "rif",
            "pr_" + schema,
            "pr_" + schema,
            (f"{schema}.docs",),
            heartbeat=schema + ".pulse",
            database=s.database.strip('"'),
            dsn=dsn,
            allow_local=True,
            flush_seconds=0.1,
            runtime_seconds=60,
        )
        try:
            if not deployed_ready:
                with pytest.raises(PreflightError, match="REPLICA IDENTITY FULL"):
                    bootstrap.bootstrap_log(
                        s.con, ingest, create_objects=True, adapter=PostgresAdapter()
                    )
                return
            log, _ = bootstrap.bootstrap_log(
                s.con, ingest, create_objects=True, adapter=PostgresAdapter()
            )
            levels = dict(log.execute("SELECT command,keyless_guard FROM {s}releases").fetchall())
            assert all(levels[c] == STAMP[c] >= IDENTITY_DEFAULT for c in flights), levels
            source.execute("UPDATE docs SET body = 'b' WHERE id = 1")
            assert run_once(log.config, log, adapter=PostgresAdapter()).status == "drained"
            held = log.execute(
                "SELECT held_reason FROM {s}tables WHERE table_name='docs'"
            ).fetchone()
            assert held == (None,), held
        finally:
            conftest.wait_slot_released(source.con, ingest.slot)
            query(
                source.con,
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                "WHERE slot_name=%s AND NOT active",
                [ingest.slot],
            )
            query(
                source.con,
                sql.SQL("DROP PUBLICATION IF EXISTS {}").format(sql.Identifier(ingest.publication)),
            )
