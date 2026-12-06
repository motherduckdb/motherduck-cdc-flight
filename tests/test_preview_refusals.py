"""Why a real run's preview can't be spent: the refusal text names the case and, for a
changed state, what changed (action_base.stale_reason), from the payload the dry run
stored (`decided`)."""

import json
import uuid
from contextlib import contextmanager
from datetime import timedelta

import duckdb
import pytest

from cdc_flight.core.actions import action_base as base
from cdc_flight.core.actions import action_flight as af
from cdc_flight.core.actions.action_types import Refused

FIELDS = {"pause": ("state", "epoch")}


class Store:
    """A preview store over a local DuckDB: format 2, previews in schema s."""

    format_version = 2

    def __init__(self):
        self.con = duckdb.connect()
        self.con.execute("CREATE SCHEMA s")
        self.con.execute(base.PREVIEWS_DDL.replace("{s}", "s."))

    def execute(self, sql, params=()):
        return self.con.execute(sql, list(params))


def inputs(preview=None, dry_run=False, table="public.items"):
    env = {
        "CDC_ACTION": "pause",
        "CDC_TABLE": table,
        "CDC_EXPECTED_STATE": "live",
        "CDC_DRY_RUN": "1" if dry_run else "0",
        "CDC_PREVIEW_ID": "" if dry_run else (preview or str(uuid.uuid4())),
    }
    return af.parse(env)


OBSERVED = dict(state="live", epoch=1, format_version=2)


def recorded(store, observed=OBSERVED, table="public.items"):
    preview = str(uuid.uuid4())
    decided = base.decision("pause", observed, FIELDS, store)
    base.record_preview(store, preview, inputs(dry_run=True, table=table), decided, "s.previews")
    return preview


def spend(store, preview, observed=OBSERVED, table="public.items"):
    consume = base.spender(
        store, inputs(preview, table=table), "r2", "flight:t", "s.previews", FIELDS
    )
    with pytest.raises(Refused) as refused:
        consume(observed)
    text = str(refused.value)
    assert text.startswith(base.NO_PREVIEW + " ("), text  # the old text stays the prefix
    return text[len(base.NO_PREVIEW) + 2 : -1]


def test_the_dry_run_stores_what_its_preview_promises():
    store = Store()
    preview = recorded(store)
    (decided,) = store.execute("SELECT decided FROM s.previews WHERE id=?", [preview]).fetchone()
    payload = json.loads(decided)
    assert payload["decision"] == {"state": "live", "epoch": 1}
    assert payload["action"] == "pause" and payload["table"] == ["public", "items"]
    # The hash is still the payload's: previews spend as before.
    base.spender(store, inputs(preview), "r1", "flight:t", "s.previews", FIELDS)(OBSERVED)


def test_each_reason_is_named():
    store = Store()
    missing = str(uuid.uuid4())
    assert spend(store, missing) == f"there is no preview {missing}"
    preview = recorded(store)
    store.execute("UPDATE s.previews SET action='resync' WHERE id=?", [preview])
    assert spend(store, preview) == f"preview {preview} is for resync, not pause"
    store.execute("UPDATE s.previews SET action='pause',used_at=current_timestamp,used_by='r9'")
    assert spend(store, preview) == f"preview {preview} was already spent by run r9"
    store.execute(
        "UPDATE s.previews SET used_at=NULL,created_at=created_at-?::INTERVAL",
        [timedelta(minutes=base.PREVIEW_MINUTES, seconds=1)],
    )
    assert spend(store, preview) == f"preview {preview} is older than 15 minutes"


def test_a_changed_state_names_the_fields_and_their_values():
    store = Store()
    preview = recorded(store)
    moved = dict(OBSERVED, epoch=2, state="paused")
    assert spend(store, preview, moved) == (
        'the inputs or the state changed since the dry run: epoch 1 -> 2; state "live" -> "paused"'
    )
    other = recorded(store)
    assert spend(store, other, table="public.other") == (
        "the inputs or the state changed since the dry run: the table"
    )


def test_a_preview_from_an_older_build_gives_the_general_reason():
    store = Store()
    preview = recorded(store)
    store.execute("UPDATE s.previews SET decided=NULL")
    assert spend(store, preview, dict(OBSERVED, epoch=2)) == (
        "the inputs or the state changed since the dry run"
    )


def test_a_long_value_is_cut():
    assert (
        base._changes(
            json.dumps(dict(decision=dict(d="x" * 100))), json.dumps(dict(decision=dict(d="y")))
        )
        == f'd "{"x" * 56}... -> "y"'
    )


class Log:
    """ensure_previews' interface over a local DuckDB schema s."""

    def __init__(self, con):
        self.con = con

    def catalog(self):
        tables = {}
        for table, column in self.con.execute(
            "SELECT table_name,column_name FROM duckdb_columns() WHERE schema_name='s'"
        ).fetchall():
            tables.setdefault(table, set()).add(column)
        return tables

    @contextmanager
    def transaction(self):
        self.con.execute("BEGIN")
        yield
        self.con.execute("COMMIT")

    def execute(self, sql, params=()):
        return self.con.execute(sql.replace("{s}", "s."), list(params))


def test_ensure_previews_adds_decided_to_an_older_previews_table():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA s; CREATE TABLE s.source (id INTEGER)")
    old = base.PREVIEWS_DDL.replace(", decided VARCHAR", "").replace("{s}", "s.")
    con.execute(old)
    log = Log(con)
    assert "decided" not in log.catalog()["previews"]
    assert base.ensure_previews(log)
    assert "decided" in log.catalog()["previews"]
    assert base.ensure_previews(log)  # then nothing to do
    fresh = duckdb.connect()
    fresh.execute("CREATE SCHEMA s; CREATE TABLE s.source (id INTEGER)")
    assert base.ensure_previews(Log(fresh)) and "decided" in Log(fresh).catalog()["previews"]
