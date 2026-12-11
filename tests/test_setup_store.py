"""core/setup/store.py on a local DuckDB attached as cdc_deploy: drafts are append-only and keyed by
their content, runs keep the full record, and the per-source lease admits one holder at a time."""

import duckdb
import pytest

from cdc_flight.core.setup import store

ANSWERS = dict(provider="rds", host="db.example.test", database="shop", source_id="shop")


@pytest.fixture
def con(tmp_path):
    con = duckdb.connect()
    con.execute(f"ATTACH '{tmp_path / 'deploy.duckdb'}' AS cdc_deploy")
    store.ensure(con)
    yield con
    con.close()


def draft(con, **changes):
    values = dict(answers=ANSWERS, toml="a = 1\n", ca_files={}, script="SELECT 1;", checklist=[])
    values.update(changes)
    return store.add_draft(con, "shop", "flight:owner", **values)


def test_ensure_creates_every_table_and_is_idempotent(con):
    store.ensure(con)
    tables = {
        r[0]
        for r in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'cdc_deploy'"
        ).fetchall()
    }
    assert tables == set(store.TABLES)


def test_a_draft_is_keyed_by_its_content(con):
    digest, written = draft(con)
    assert written and len(digest) == 64
    assert draft(con) == (digest, False)  # the same draft again: nothing new
    other, written = draft(con, toml="a = 2\n")
    assert written and other != digest
    assert con.execute("SELECT count(*) FROM cdc_deploy.main.setup").fetchone()[0] == 2
    assert digest == store.draft_sha256(ANSWERS, "a = 1\n", {}, "SELECT 1;")


def run(con, run_id, action, result, dry_run=False):
    store.record_run(con, run_id, "shop", action, dry_run, {}, result, "o")


def test_the_current_draft_is_the_newest_runs_not_the_newest_row(con):
    """Drafting A, then B, then A again: A is current. setup rows are append-only, so the run log
    decides."""
    assert store.current(con, "shop") == (None, None)
    a, _ = draft(con)
    run(con, "r1", "draft", dict(status="done", draft_sha256=a))
    b, _ = draft(con, toml="a = 2\n")
    run(con, "r2", "draft", dict(status="done", draft_sha256=b))
    assert store.current(con, "shop")[0]["draft_sha256"] == b
    assert draft(con) == (a, False)  # stored again: no new row
    run(con, "r3", "draft", dict(status="done", draft_sha256=a))
    assert store.current(con, "shop")[0]["draft_sha256"] == a
    # A dry run, a refusal or another source's run doesn't move it.
    run(con, "r4", "draft", dict(status="done", draft_sha256=b), dry_run=True)
    run(con, "r5", "draft", dict(status="refused", draft_sha256=b))
    assert store.current(con, "shop")[0]["draft_sha256"] == a


def test_the_preflight_flight_is_the_newest_check_that_touched_it(con):
    a, _ = draft(con, checklist=[{"id": "wal_level", "text": "set it"}])
    run(con, "r1", "draft", dict(status="done", draft_sha256=a))
    run(con, "r2", "check", dict(status="failed", code="check_failed", preflight_flight_id="f-1"))
    stored, flight = store.current(con, "shop")
    assert flight == "f-1" and stored["preflight_flight_id"] == "f-1"
    assert stored["checklist"] == [{"id": "wal_level", "text": "set it"}]
    assert stored["answers"] == ANSWERS


def test_nothing_updates_a_setup_row():
    """cdc_deploy.setup is append-only: no UPDATE statement names it, anywhere in src."""
    import re
    from pathlib import Path

    src = Path(__file__).resolve().parents[1] / "src"
    hits = [
        str(p)
        for p in src.rglob("*.py")
        if re.search(r"UPDATE\s+\{?[^\s]*setup\b(?!_)", p.read_text())
    ]
    assert hits == []


def test_a_run_keeps_its_full_record(con):
    store.record_run(con, "r1", "shop", "check", True, {"CDC_SOURCE_ID": "shop"}, {"a": 1}, "o")
    store.record_run(con, "r1", "shop", "check", True, {"CDC_SOURCE_ID": "shop"}, {"a": 2}, "o")
    assert con.execute("SELECT result FROM cdc_deploy.main.setup_runs").fetchall() == [('{"a":2}',)]


def test_the_lease_admits_one_holder_until_it_expires(con):
    assert store.take_lease(con, "shop", "run-a", 600)
    assert store.take_lease(con, "shop", "run-a", 600)  # its own, again
    assert not store.take_lease(con, "shop", "run-b", 600)
    assert store.take_lease(con, "other", "run-b", 600)  # per source
    store.release_lease(con, "shop", "run-b")  # not its lease: nothing changes
    assert not store.take_lease(con, "shop", "run-b", 600)
    store.release_lease(con, "shop", "run-a")
    assert store.take_lease(con, "shop", "run-b", 600)


def test_an_expired_lease_lapses(con):
    assert store.take_lease(con, "shop", "run-a", -1)
    assert store.take_lease(con, "shop", "run-b", 600)
