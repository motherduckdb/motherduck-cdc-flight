# ruff: noqa: F811 (the imported fixtures are used as parameters)
"""Row-level security on the standby read sites (row_security.py): a keyed chunk and an
append snapshot copy from a real standby, on the policy path, read as a non-superuser
role. A role change on the primary, replayed while a read runs, fails it.
Opt-in like tests/test_replica_backfill.py (compose profile `replica`)."""

import uuid
from dataclasses import replace

import pytest
from psycopg2.extensions import make_dsn
from test_phase2 import assert_mirror_equals_source
from test_replica_backfill import (  # noqa: F401 (fixtures)
    Primary,
    Snapshots,
    append_table,
    drive,
    drive_append,
    ingest_once,
    mirror_rows,
    pair,
    primary_rows,
    query,
    replayed,
    standby_backfill,
)

from cdc_flight.core.apply.apply_run import ApplyRun
from cdc_flight.core.backfill import append_backfill as ab
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.sources.postgres import chunks
from cdc_flight.sources.postgres.adapter import PostgresAdapter

pytestmark = pytest.mark.replica


class Role:
    def __init__(self, pair):
        self.pair = pair
        tag = uuid.uuid4().hex[:10]
        self.name, self.group = f"cdc_rlsr_{tag}", f"grp_rlsr_{tag}"
        primary = pair["primary"]
        for role in (self.name, self.group):
            query(primary, f"CREATE ROLE {role} NOLOGIN")
        query(primary, f"GRANT USAGE ON SCHEMA {pair['schema']} TO {self.name}")
        query(primary, f"GRANT SELECT ON ALL TABLES IN SCHEMA {pair['schema']} TO {self.name}")

    def rls(self, table):
        primary = self.pair["primary"]
        query(primary, f"GRANT SELECT ON {table} TO {self.name}")
        query(primary, f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        query(primary, f"CREATE POLICY read_all ON {table} FOR SELECT TO {self.name} USING (true)")
        query(
            primary,
            f"CREATE POLICY hide ON {table} AS RESTRICTIVE FOR SELECT TO {self.group} USING (false)",
        )
        replayed(self.pair)

    def join_group(self):
        query(self.pair["primary"], f"GRANT {self.group} TO {self.name}")
        replayed(self.pair)  # the standby's catalogs now show it

    def backfill(self, backfill):
        config = replace(
            backfill.config, dsn=make_dsn(backfill.config.dsn, options=f"-c role={self.name}")
        )
        snap = Backfill(backfill.con, config, adapter=PostgresAdapter())
        snap.initialize()
        return snap

    def drop(self):
        for role in (self.name, self.group):
            query(self.pair["primary"], f"DROP OWNED BY {role}")
            query(self.pair["primary"], f"DROP ROLE {role}")


@pytest.fixture
def role(pair):
    r = Role(pair)
    try:
        yield r
    finally:
        r.drop()


def test_a_keyed_standby_backfill_on_the_policy_path_is_exact(pair, stores, standby_backfill, role):
    cfg, log, backfill = standby_backfill
    table = pair["table"]
    role.rls(table)
    assert ingest_once(pair, cfg, log).status == "drained"
    as_role = role.backfill(backfill)
    try:
        result = drive(pair, as_role, table, cfg, log)
        assert result.status == "published", result
        assert ingest_once(pair, cfg, log).status == "drained"
        apply = ApplyRun(stores[0].con, replace(backfill.config, tables=(table,)))
        assert apply.run()[0].status == "caught_up"
        assert_mirror_equals_source(apply, Primary(pair["primary"]), table)
    finally:
        as_role.close()


def test_a_role_change_replayed_during_a_keyed_standby_chunk_fails_it(
    pair, stores, standby_backfill, role, monkeypatch
):
    """G6: never a chunk read under one state and checked under another: the change
    fails the generation (not the recovery-conflict retry)."""
    cfg, log, backfill = standby_backfill
    table = pair["table"]
    role.rls(table)
    assert ingest_once(pair, cfg, log).status == "drained"
    as_role = role.backfill(backfill)
    fetch = chunks.KeyedChunks.fetch

    def granted_mid_read(self, con, statement, params):
        role.join_group()
        return fetch(self, con, statement, params)

    monkeypatch.setattr(chunks.KeyedChunks, "fetch", granted_mid_read)
    try:
        result = drive(pair, as_role, table, cfg, log)
        assert result.status == "failed" and "changed during the read" in result.detail, result
        assert as_role.generation(result.generation)["chunks"] in (0, None)
    finally:
        as_role.close()


def test_an_append_standby_copy_on_the_policy_path_is_exact(pair, stores, standby_backfill, role):
    cfg, log, _ = standby_backfill
    table, snap, apply = append_table(pair, stores, cfg, log, standby_backfill)
    snap.close()
    role.rls(table)
    as_role = role.backfill(snap)
    try:
        with Snapshots(pair):
            result = drive_append(pair, as_role, table, cfg, log)
        assert result.status == "published", result
        assert ingest_once(pair, cfg, log).status == "drained"
        assert apply.run()[0].status == "caught_up"
        assert mirror_rows(apply, table) == primary_rows(pair, table)
    finally:
        as_role.close()


def test_a_role_change_replayed_during_an_append_standby_copy_never_sets_scan_done(
    pair, stores, standby_backfill, role, monkeypatch
):
    cfg, log, _ = standby_backfill
    table, snap, apply = append_table(pair, stores, cfg, log, standby_backfill)
    snap.close()
    role.rls(table)
    as_role = role.backfill(snap)
    copy_rows = ab._copy_rows

    def granted_mid_copy(*args, **kwargs):
        role.join_group()
        return copy_rows(*args, **kwargs)

    monkeypatch.setattr(ab, "_copy_rows", granted_mid_copy)
    try:
        with Snapshots(pair):
            result = drive_append(pair, as_role, table, cfg, log)
        assert result.status == "failed" and "changed during the read" in result.detail, result
        assert not as_role.generation(result.generation)["scan_done"]
    finally:
        as_role.close()
