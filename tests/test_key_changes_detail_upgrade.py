"""An existing store without key_changes.detail (as 0.4.2 left it) gains the column before any
0.5.0 path reads it.

key_changes.detail is read only by apply's head (the next key change's {cut, reason, detail}).
Each entry path that can reach head runs the schema top-up first, in the same run
(RetentionBase.statements adds the column when it's missing):
- the apply command: ApplyRun.initialize, then head;
- the backfill command: Backfill.initialize (Backfill is an Apply);
- the table-action Flight: action_flight.main's attach runs Apply.initialize before the action;
- cdc-flight-tables: _table_action runs Apply.initialize before the action.
Each test starts from a store whose key_changes has no detail column, and shows head can't read
it before the top-up.
"""

import argparse
import dataclasses
import json
import uuid

import duckdb
import pytest
from test_action_flights_v2 import _LocalMD
from test_apply2 import TABLE, Env

from cdc_flight.core.actions import action_flight as af
from cdc_flight.core.apply.apply2 import Apply2
from cdc_flight.core.backfill.backfill import Backfill
from cdc_flight.core.ops import tables_cli
from cdc_flight.core.runtime.config import BackfillConfig
from cdc_flight.sources.postgres.adapter import PostgresAdapter
from cdc_flight.store import Store, ident

LOCAL = pytest.mark.parametrize("stores", ["local"], indirect=True)


def _columns(con, prefix):
    database, schema = (part.strip('"') for part in prefix.rstrip(".").split("."))
    return {
        row[0]
        for row in con.execute(
            "SELECT column_name FROM duckdb_columns() WHERE database_name=? AND schema_name=? "
            "AND table_name='key_changes'",
            [database, schema],
        ).fetchall()
    }


def old_store(stores):
    """An Env whose change log's key_changes has no detail column, as 0.4.2 left it. head on
    it fails: the binder can't find the column."""
    env = Env(stores)
    env.apply.start_from_log(TABLE)
    con = env.store.con
    con.execute(f"ALTER TABLE {env.log.prefix}key_changes DROP COLUMN detail")
    assert "detail" not in _columns(con, env.log.prefix)
    with pytest.raises(duckdb.BinderException, match="detail"):
        Apply2(con, env.config, retention=env.retention()).head(TABLE)
    return env


def _restored(env):
    assert "detail" in _columns(env.store.con, env.log.prefix)
    head = Apply2(env.store.con, env.config, retention=env.retention()).head(TABLE)
    assert "cut_detail" in head and head["cut_detail"] is None


@LOCAL
def test_the_apply_command_adds_detail_before_its_head_reads_it(stores):
    env = old_store(stores)
    apply = Apply2(env.store.con, env.config, retention=env.retention())
    apply.initialize()
    head = apply.head(TABLE)
    assert head["cut_detail"] is None
    _restored(env)


@LOCAL
def test_the_backfill_command_adds_detail_at_its_initialize(stores):
    env = old_store(stores)
    config = BackfillConfig(
        **{f.name: getattr(env.config, f.name) for f in dataclasses.fields(env.config)}
    )
    Backfill(env.store.con, config, adapter=PostgresAdapter()).initialize()
    _restored(env)


class OwnStores:
    """A local store pair this test opens and closes itself: the table-action Flight and
    cdc-flight-tables open the store and mirror files with their own connections, which DuckDB
    refuses while another connection in the process holds them."""

    def __init__(self, tmp_path):
        name = "cdc_p0_" + uuid.uuid4().hex[:12]
        self.database, self.mirror = name, name + "_mirror"
        self.files = {
            self.database: str(tmp_path / f"{self.database}.duckdb"),
            self.mirror: str(tmp_path / f"{self.mirror}.duckdb"),
        }
        self.open()
        self.stores[0].initialize()

    def open(self):
        self.con = duckdb.connect(self.files[self.database])
        self.con.execute(
            f"ATTACH IF NOT EXISTS '{self.files[self.mirror]}' AS {ident(self.mirror)}"
        )
        self.con.execute("SET TimeZone='UTC'")
        store = Store(self.con, self.database, self.mirror)
        store.address, store.attachment, store.remote = (
            self.files[self.database],
            self.files[self.mirror],
            False,
        )
        self.stores = (store, store)

    def close(self):
        self.stores[0].release_all()
        self.con.close()


def _restored_after_reopen(own, env):
    own.open()
    try:
        assert "detail" in _columns(own.con, env.log.prefix)
        head = Apply2(own.con, env.config).head(TABLE)
        assert "cut_detail" in head and head["cut_detail"] is None
    finally:
        own.close()


def test_the_table_action_flight_adds_detail_in_its_attach(tmp_path, monkeypatch, capsys):
    own = OwnStores(tmp_path)
    env = old_store(own.stores)
    own.close()
    owner = af.Owner(
        env.config.source_id,
        backfill_flight="00000000-0000-0000-0000-000000000001",
        compact_flight="00000000-0000-0000-0000-000000000002",
        database=env.config.database,
        mirror_database=env.config.mirror_database,
        ops_database="ops_absent",
    )
    monkeypatch.setattr(af.duckdb, "connect", _LocalMD(own.files).connect)
    environ = {"CDC_ACTION": "map-columns", "CDC_TABLE": TABLE, "CDC_DRY_RUN": "1"}
    af.main(owner, environ)
    out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    monkeypatch.undo()
    assert "Binder" not in json.dumps(out), out
    _restored_after_reopen(own, env)


def test_the_table_action_flight_writes_the_queues_copy_before_it_finishes(tmp_path, monkeypatch):
    own = OwnStores(tmp_path)
    env = old_store(own.stores)
    own.close()
    owner = af.Owner(
        env.config.source_id,
        backfill_flight="00000000-0000-0000-0000-000000000001",
        compact_flight="00000000-0000-0000-0000-000000000002",
        database=env.config.database,
        mirror_database=env.config.mirror_database,
        ops_database="ops_absent",
    )
    calls = []

    def project_now(con, store, config, ops_database):
        calls.append((config.database, config.source_id, config.mirror_database, ops_database))

    monkeypatch.setattr(af.duckdb, "connect", _LocalMD(own.files).connect)
    monkeypatch.setattr(af, "perform", lambda *a, **k: {"status": "done", "action": "pause"})
    monkeypatch.setattr(af, "finish", lambda *a, **k: calls.append("finish"))
    monkeypatch.setattr(af.wake, "project_now", project_now)
    environ = {"CDC_ACTION": "pause", "CDC_TABLE": TABLE, "CDC_EXPECTED_STATE": "live"}
    af.main(owner, dict(environ, CDC_PREVIEW_ID=str(uuid.uuid4())))
    names = (owner.database, owner.source_id, owner.mirror_database, "ops_absent")
    assert calls == [names, "finish"]


def test_cdc_flight_tables_adds_detail_before_its_action(tmp_path, monkeypatch, capsys):
    own = OwnStores(tmp_path)
    env = old_store(own.stores)
    own.close()
    monkeypatch.setattr(tables_cli.duckdb, "connect", _LocalMD(own.files).connect)
    for key, value in {
        "CDC_SOURCE_ID": env.config.source_id,
        "CDC_DATABASE": env.config.database,
        "CDC_MIRROR_DATABASE": env.config.mirror_database,
        "CDC_TABLES": json.dumps([TABLE]),
    }.items():
        monkeypatch.setenv(key, value)
    args = argparse.Namespace(
        action="map-columns",
        table=TABLE,
        dry_run=True,
        blocked_lsn=None,
        epoch=None,
        confirm=None,
        expected_state=None,
    )
    try:
        tables_cli._table_action(args)
    except SystemExit:
        pass  # a refusal exits 2; what matters is the column and no binder error
    out = capsys.readouterr().out
    monkeypatch.undo()
    assert "Binder" not in out, out
    _restored_after_reopen(own, env)
