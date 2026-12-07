"""Row-level security through real backfills (row_security.py): keyed chunks and the
append snapshot copy, read as a non-superuser CDC role (`-c role=...` on the test DSN),
so RLS applies as it would to a replication role."""

import dataclasses
import uuid

import pytest
from psycopg2 import sql
from psycopg2.extensions import make_dsn
from test_append_snapshot import _drive, _mirror_rows, _setup, _source_rows
from test_backfill import drive
from test_phase2 import assert_mirror_equals_source
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_checks import ingest_once

from cdc_flight.core.apply.apply import ApplyError
from cdc_flight.core.backfill import append_backfill as ab
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.sources.postgres import chunks, row_security
from cdc_flight.sources.postgres.adapter import PostgresAdapter

pytestmark = pytest.mark.postgres


class Role:
    """A CDC role and a restrictive-policy group, on the test schema."""

    def __init__(self, source, ingest):
        self.source = source
        tag = uuid.uuid4().hex[:10]
        self.name, self.group = f"cdc_rlsb_{tag}", f"grp_rlsb_{tag}"
        for role in (self.name, self.group):
            source.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(role)))
        ident = sql.Identifier(self.name)
        source.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(source.schema), ident)
        )
        source.execute(
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(
                sql.Identifier(source.schema), ident
            )
        )
        source.execute(  # the keyed backfill writes its end marker to the heartbeat
            sql.SQL("GRANT INSERT, UPDATE ON {} TO {}").format(
                sql.Identifier(*ingest.heartbeat.split(".")), ident
            )
        )

    def backfill(self, backfill, *, options="", **changes):
        dsn = make_dsn(backfill.config.dsn, options=f"-c role={self.name} {options}".strip())
        config = dataclasses.replace(backfill.config, dsn=dsn, **changes)
        return Backfill(backfill.con, config, adapter=PostgresAdapter())

    def rls(self, table, *, read_all=True):
        name = sql.Identifier(table)
        self.source.execute(sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(name))
        if read_all:
            self.source.execute(
                sql.SQL("CREATE POLICY read_all ON {} FOR SELECT TO {} USING (true)").format(
                    name, sql.Identifier(self.name)
                )
            )
        # Hidden from the group: granting it to the CDC role mid-read changes what it sees.
        self.source.execute(
            sql.SQL(
                "CREATE POLICY hide ON {} AS RESTRICTIVE FOR SELECT TO {} USING (false)"
            ).format(name, sql.Identifier(self.group))
        )

    def join_group(self):
        self.source.execute(
            sql.SQL("GRANT {} TO {}").format(sql.Identifier(self.group), sql.Identifier(self.name))
        )

    def drop(self):
        for role in (self.name, self.group):
            self.source.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
            self.source.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


@pytest.fixture
def keyed(stores, schema_source):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    role = Role(source, ingest)
    try:
        yield source, ingest, log, backfill, apply, role
    finally:
        role.drop()


def test_keyed_backfill_refuses_without_a_policy_and_publishes_with_one(keyed):
    source, ingest, log, backfill, apply, role = keyed
    table = f"{source.schema}.t_default"
    role.rls("t_default", read_all=False)
    as_role = role.backfill(backfill)
    with pytest.raises(ApplyError, match="row-level security is on and applies to"):
        as_role.run_table(table)
    source.execute(
        sql.SQL("CREATE POLICY read_all ON t_default FOR SELECT TO {} USING (true)").format(
            sql.Identifier(role.name)
        )
    )
    assert drive(as_role, table, ingest, log).status == "published"
    ingest_once(ingest, log)
    assert apply.apply_table(table, "run").status == "caught_up"
    assert_mirror_equals_source(apply, source, table)


def test_a_role_change_during_a_keyed_chunk_fails_the_generation(keyed, monkeypatch):
    source, ingest, log, backfill, apply, role = keyed
    table = f"{source.schema}.t_default"
    role.rls("t_default")
    as_role = role.backfill(backfill)
    fetch = chunks.KeyedChunks.fetch

    def granted_mid_read(self, con, statement, params):
        role.join_group()  # committed by another session while the chunk reads
        return fetch(self, con, statement, params)

    monkeypatch.setattr(chunks.KeyedChunks, "fetch", granted_mid_read)
    result = drive(as_role, table, ingest, log)
    assert result.status == "failed" and "changed during the read" in result.detail, result
    rows = as_role.execute(
        "SELECT state,coalesce(chunks,0) FROM {m}generations WHERE generation_id=?",
        [result.generation],
    ).fetchone()
    assert rows == ("failed", 0)  # the checked-out chunk never reached staging


def test_rls_that_starts_applying_to_an_exempt_read_fails_it(keyed, monkeypatch):
    """row_security=off: the exempt path takes no lock, so RLS enabled between the path
    choice and the read makes PostgreSQL refuse the read, never filter it."""
    source, ingest, log, backfill, apply, role = keyed
    table = f"{source.schema}.t_default"
    as_role = role.backfill(backfill)
    fetch = chunks.KeyedChunks.fetch

    def enabled_mid_read(self, con, statement, params):
        source.execute("ALTER TABLE t_default ENABLE ROW LEVEL SECURITY")
        return fetch(self, con, statement, params)

    monkeypatch.setattr(chunks.KeyedChunks, "fetch", enabled_mid_read)
    result = drive(as_role, table, ingest, log)
    assert result.status == "failed" and "now applies" in result.detail, result


def test_a_policy_committed_before_the_lock_is_seen_under_a_repeatable_read_default(
    keyed, monkeypatch
):
    """The chunk transaction is READ COMMITTED whatever the session default: a restrictive
    policy committed between the path check and the lock is seen by the pre-check, so
    the chunk fails instead of reading through it."""
    source, ingest, log, backfill, apply, role = keyed
    table = f"{source.schema}.t_default"
    role.rls("t_default")
    as_role = role.backfill(backfill, options="-c default_transaction_isolation=repeatable\\ read")
    real = row_security.state
    fired = []

    def state(con, oid):
        current = real(con, oid)
        if not fired and con is as_role._snapshot_pg:
            fired.append(True)  # after the first check, before the lock
            source.execute(
                "CREATE POLICY late ON t_default AS RESTRICTIVE FOR SELECT USING (false)"
            )
        return current

    monkeypatch.setattr(row_security, "state", state)
    result = drive(as_role, table, ingest, log)
    assert fired and result.status == "failed", result
    assert "restrictive row-level security policy late" in result.detail, result


@pytest.fixture
def append(stores, schema_source):  # noqa: F811
    source, ingest, log, snap, apply, table = _setup(schema_source)
    role = Role(source, ingest)
    try:
        yield source, ingest, log, snap, apply, table, role
    finally:
        role.drop()


def test_append_snapshot_on_the_policy_path_copies_every_row(append):
    source, ingest, log, snap, apply, table, role = append
    name = table.split(".")[1]
    role.rls(name)
    as_role = role.backfill(snap)
    result = _drive(as_role, table, ingest, log)
    assert result.status == "published", result
    ingest_once(ingest, log)
    assert apply.apply_table(table, "a1").status == "caught_up"
    assert _mirror_rows(apply, table) == _source_rows(source, name)


def test_a_role_change_during_the_append_copy_never_sets_scan_done(append, monkeypatch):
    """R1: the copy commits batches to staging while the import is open; the post-check
    runs before finish_scan, so the generation fails with scan_done unset."""
    source, ingest, log, snap, apply, table, role = append
    role.rls(table.split(".")[1])
    as_role = role.backfill(snap, chunk_rows=1)
    copy_rows = ab._copy_rows

    def granted_mid_copy(*args, **kwargs):
        role.join_group()
        return copy_rows(*args, **kwargs)

    monkeypatch.setattr(ab, "_copy_rows", granted_mid_copy)
    result = _drive(as_role, table, ingest, log)
    assert result.status == "failed" and "changed during the read" in result.detail, result
    state, scan_done = as_role.execute(
        "SELECT state,coalesce(scan_done,false) FROM {m}generations WHERE generation_id=?",
        [result.generation],
    ).fetchone()
    assert (state, scan_done) == ("failed", False)


def test_append_start_refuses_a_table_it_cannot_read(append):
    source, ingest, log, snap, apply, table, role = append
    role.rls(table.split(".")[1], read_all=False)
    refused = role.backfill(snap).run_table(table)
    assert refused.status == "refused" and "row-level security is on" in refused.detail, refused
    assert snap.execute("SELECT count(*) FROM {m}generations").fetchone()[0] == 0
