"""Soft deletes (deletes_mode.py; dev-docs/apply.md, soft deletes), on local stores.

Both folds' equality, tombstones and batch independence are in test_sql_fold.py and
test_sql_fold_e2e.py. Here:
- the gate: below releases.SOFT_DELETES a soft setting changes nothing;
- the first soft table raises the store's min_reader to SOFT_READER, which an older build
  refuses (one-way);
- the "Change delete handling" action (set-deletes): its previews, refusals and real runs
  (hard to soft at the next apply run, soft to hard now), with the approved strings;
- the "Resync" preview's line for a soft table.
"""

import pgstream
import pytest
from test_backfill import populated  # noqa: F401 (a fixture)
from test_sql_fold_e2e import DEL, OID, TABLE, I, Side, stamp_soft, text_layout

from cdc_flight.core.apply import deletes_mode
from cdc_flight.core.backfill import table_actions
from cdc_flight.core.log.format3 import READER
from cdc_flight.core.ops.releases import LOG_READERS, SOFT_DELETES
from cdc_flight.sources.postgres.adapter import PostgresAdapter

LAYOUT = text_layout("f")


class Source:
    """One local store and its mirror, applied by `fold`."""

    def __init__(self, tmp_path, fold="sql", stamped=True, **apply_options):
        self.side = Side(tmp_path, "x", fold, LAYOUT, max_commits=1, apply_options=apply_options)
        if not stamped:
            self.side.log.execute("DELETE FROM {s}releases")
        elif self.side.config.deletes != "soft":
            stamp_soft(self.side.log)
        self.lsn = 100

    def commit(self, *messages):
        self.side.feed(
            [
                pgstream.begin(self.lsn, -5 + self.lsn * 1_000_003, 7),
                *messages,
                pgstream.commit(self.lsn, self.lsn + 5, self.lsn * 1_000_003 + 7),
            ]
        )
        self.lsn += 10

    def apply(self):
        return list(self.side.apply.run(tables=(TABLE,), run_id=f"run{self.lsn}"))

    def rows(self):
        m = self.side.apply.mirror
        flags = self.flags()
        extra = ",_cdc_deleted,_cdc_deleted_at IS NOT NULL" if flags else ""
        return self.side.con.execute(
            f"SELECT id,a,b{extra} FROM {m}.public.items ORDER BY ALL"
        ).fetchall()

    def flags(self):
        return [
            c
            for (c,) in self.side.con.execute(
                "SELECT column_name FROM duckdb_columns() WHERE database_name=? AND "
                "table_name='items' AND column_name LIKE '_cdc_deleted%' ORDER BY 1",
                [self.side.config.mirror_database],
            ).fetchall()
        ]

    def min_reader(self):
        return self.side.log.execute("SELECT min_reader FROM {s}protocol_v2 WHERE id=1").fetchone()[
            0
        ]

    def action(self, deletes, *, dry_run=True, confirm=None):
        return table_actions.set_deletes(
            self.side.apply,
            TABLE,
            run_id=f"act{self.lsn}",
            actor="tester",
            deletes=deletes,
            dry_run=dry_run,
            confirm=confirm,
        )

    def close(self):
        self.side.con.close()


@pytest.fixture
def source(tmp_path):
    made = []

    def make(**kw):
        path = tmp_path / str(len(made))
        path.mkdir()
        made.append(Source(path, **kw))
        return made[-1]

    yield make
    for s in made:
        s.close()


def test_the_levels():
    assert SOFT_DELETES == 8 and deletes_mode.SOFT_DELETES == SOFT_DELETES
    assert READER == deletes_mode.SOFT_READER == 5


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_below_the_level_a_soft_setting_changes_nothing(source, fold):
    s = source(fold=fold, stamped=False, deletes="soft")
    before = s.min_reader()
    s.commit(I("1", "x", "y"), I("2", "p", "q"))
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    assert s.flags() == [] and s.rows() == [("2", "p", "q")]
    assert s.min_reader() == before


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_a_soft_table_keeps_deleted_rows_and_raises_min_reader(source, fold):
    s = source(fold=fold, deletes="soft")
    s.commit(I("1", "x", "y"), I("2", "p", "q"))
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    assert s.flags() == ["_cdc_deleted", "_cdc_deleted_at"]
    assert s.rows() == [("1", "x", "y", True, True), ("2", "p", "q", False, False)]
    assert s.min_reader() == deletes_mode.SOFT_READER  # an older build refuses the store
    s.commit(I("1", "back", "z"))  # a re-insert revives the row
    s.apply()
    assert s.rows() == [("1", "back", "z", False, False), ("2", "p", "q", False, False)]


def test_the_action_refuses_below_the_level(source):
    s = source(stamped=False)
    s.commit(I("1", "x", "y"))
    s.apply()
    out = s.action("soft")
    assert out.status == "refused"
    assert out.detail == (
        f"{TABLE}: delete handling can change once every Flight of this source runs a "
        "release with soft delete; deploy this release to all of them first"
    )


def test_the_action_turns_a_table_soft_from_the_next_apply_run(source):
    s = source()
    s.commit(I("1", "x", "y"), I("2", "p", "q"))
    s.commit(DEL(("2", "p", "q")))
    s.apply()  # hard: row 2 is gone
    preview = s.action("soft")
    assert preview.status == "would"
    assert preview.detail == (
        f"{TABLE}: deleted rows are kept from the next apply run on, marked _cdc_deleted "
        "with their delete time in _cdc_deleted_at; rows deleted before then are already "
        "gone; this is one-way for the source: once a table keeps deleted rows, older "
        "releases without soft delete can no longer run this source"
    )
    confirm = table_actions.deletes_confirmation(TABLE, "soft")
    assert preview.next_steps == [f"type exactly: {confirm}"]
    assert s.action("soft", dry_run=False, confirm="nope").status == "refused"
    assert s.action("soft", dry_run=False, confirm=confirm).status == "done"
    assert s.flags() == []  # the next apply run adds them
    assert s.action("soft").detail == f"{TABLE}'s delete handling is already soft"
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    assert s.rows() == [("1", "x", "y", True, True)]
    assert s.min_reader() == deletes_mode.SOFT_READER


def test_the_action_turns_a_table_hard_and_removes_its_tombstones_now(source):
    s = source(deletes="soft")
    s.commit(I("1", "x", "y"), I("2", "p", "q"))
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    assert s.rows()[0] == ("1", "x", "y", True, True)
    # "soft" on a table that follows a soft default: a no-change preview
    stays = s.action("soft")
    assert stays.status == "would"
    assert stays.detail == (
        f"{TABLE}: delete handling stays as it is (deleted rows kept and marked); from now on "
        "it follows this table's setting"
    )
    preview = s.action("hard")
    assert preview.detail == (
        f"{TABLE}: deleted rows are removed from the next apply run on, and the rows already "
        "marked deleted are removed now"
    )
    confirm = table_actions.deletes_confirmation(TABLE, "hard")
    assert s.action("hard", dry_run=False, confirm=confirm).status == "done"
    assert s.flags() == [] and s.rows() == [("2", "p", "q")]
    assert s.min_reader() == deletes_mode.SOFT_READER  # one-way: never lowered
    back = s.action("default")  # the source's default is soft: hard to soft again
    assert back.detail.startswith(f"{TABLE}: deleted rows are kept from the next apply run on")


def test_the_action_refuses_an_append_table(source):
    s = source()
    s.commit(I("1", "x", "y"))
    s.apply()
    s.side.con.execute(
        f"UPDATE {s.side.apply.mirror}._cdc.apply_state SET capture_mode='append' "
        "WHERE relation_id=?",
        [OID],
    )
    out = s.action("soft")
    assert out.status == "refused"
    assert out.detail == (
        f"{TABLE} is insert-only; its deletes are held or skipped, so delete handling doesn't apply"
    )


def test_every_log_reader_counts_for_the_gate():
    from cdc_flight.core.ops.releases import deletes_ready

    rows = [{"c": c, "g": SOFT_DELETES, "n": None} for c in LOG_READERS]
    assert deletes_ready(rows)
    for i in range(len(rows)):
        below = [dict(r, g=SOFT_DELETES - 1) if j == i else r for j, r in enumerate(rows)]
        assert not deletes_ready(below), rows[i]["c"]
        absent = [dict(r, g=None, n="deploy") if j == i else r for j, r in enumerate(rows)]
        assert deletes_ready(absent)


@pytest.mark.parametrize("fold", ["sql", "python"])
def test_apply_follows_a_setting_changed_to_hard(source, fold):
    """A table whose resolved setting turns hard without the action (the deploy file's
    default soft to hard; here the stored setting): the next apply run removes the rows
    marked deleted, then the flag columns, before it writes."""
    s = source(fold=fold, deletes="soft")
    s.commit(I("1", "x", "y"), I("2", "p", "q"))
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    m = s.side.apply.mirror
    s.side.con.execute(f"UPDATE {m}._cdc.apply_state SET deletes='hard' WHERE relation_id=?", [OID])
    s.commit(DEL(("2", "p", "q")), I("3", "r", "s"))
    s.apply()
    assert s.flags() == [] and s.rows() == [("3", "r", "s")]


def test_below_the_level_a_soft_table_stays_soft(source):
    """A level read lower later (a Flight recorded an older release) changes nothing on a
    table that already keeps deleted rows."""
    s = source(deletes="soft")
    s.commit(I("1", "x", "y"))
    s.apply()
    s.side.log.execute("UPDATE {s}releases SET keyless_guard=7 WHERE command='compact'")
    s.commit(DEL(("1", "x", "y")))
    s.apply()
    assert s.rows() == [("1", "x", "y", True, True)]


# PostgreSQL end to end: a soft table's resync ------------------------------------------------


@pytest.mark.postgres
@pytest.mark.parametrize("fold", ["sql", "python"])
def test_a_soft_tables_resync_starts_without_tombstones(stores, populated, fold, monkeypatch):  # noqa: F811
    """The first copy and a resync build staging with the flag columns; a resync drops
    the old mirror's tombstones (the approved Q6 = A), while deletes during its catch-up
    are marked in the new mirror. Live rows always equal the source. The source's default
    is soft as a deployed Flight has it: baked into the stub, not in the config."""
    from dataclasses import replace

    from test_backfill import drive

    from cdc_flight.core.apply.apply_run import ApplyRun
    from cdc_flight.core.backfill.backfill import Backfill
    from cdc_flight.core.log.ingest import run_once

    source, _, ingest, log, fixture = populated
    stamp_soft(log)
    pairs = f"{source.schema}.pairs"
    monkeypatch.setattr(deletes_mode, "_baked", "soft")  # the stub's deletes_mode.bake
    config = replace(fixture.config, tables=(pairs,))
    assert config.deletes == ""
    backfill = Backfill(stores[0].con, config, fold=fold, adapter=PostgresAdapter())
    con, m = stores[0].con, backfill.mirror

    def mirror():
        return con.execute(
            f"SELECT a,b,v,_cdc_deleted FROM {m}.{source.schema}.pairs ORDER BY ALL"
        ).fetchall()

    def live_source():
        rows = source.execute("SELECT a::text,b,v FROM pairs ORDER BY 1,2")
        return sorted((int(a), b, v) for a, b, v in rows)

    try:
        assert drive(backfill, pairs, ingest, log).status == "published"
        apply = ApplyRun(con, config, fold=fold)
        source.execute("DELETE FROM pairs WHERE v <= 3")  # three tombstones
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
        list(apply.run(tables=(pairs,), run_id="soft1"))
        before = mirror()
        assert sum(1 for r in before if r[3]) == 3
        assert [r[:3] for r in before if not r[3]] == live_source()

        def delete_during(result):
            if result.status == "catching_up" or result.status.startswith("snapshot"):
                source.execute("DELETE FROM pairs WHERE v = (SELECT max(v) FROM pairs)")

        backfill.requested_types = None
        assert drive(backfill, pairs, ingest, log, between=delete_during).status == "published"
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
        list(apply.run(tables=(pairs,), run_id="soft2"))
        after = mirror()
        assert not any(r[2] <= 3 for r in after)  # the old tombstones are gone
        assert [r[:3] for r in after if not r[3]] == live_source()
        marked = [r for r in after if r[3]]  # deletes since the resync began
        assert marked and all(r[2] > 3 for r in marked)
    finally:
        backfill.close()


def test_backfill_resolves_the_baked_default(source, monkeypatch):
    """A backfill Flight's config has no deletes key: a new generation's staging follows the
    source's default its stub bakes (deletes_mode.COMMANDS has backfill), else the table's."""
    from cdc_flight.core.backfill.backfill import Backfill

    assert "backfill" in deletes_mode.COMMANDS
    s = source()
    s.commit(I("1", "x", "y"))
    s.apply()
    from dataclasses import fields

    from cdc_flight.core.runtime.config import ApplyConfig, BackfillConfig

    shared = {f.name: getattr(s.side.config, f.name) for f in fields(ApplyConfig)}
    backfill = Backfill(s.side.con, BackfillConfig(**shared), adapter=PostgresAdapter())
    assert backfill.config.deletes == ""
    assert backfill.soft_wanted(OID, "public", "items") is False
    monkeypatch.setattr(deletes_mode, "_baked", "soft")
    assert backfill.soft_wanted(OID, "public", "items") is True
    m = s.side.apply.mirror
    s.side.con.execute(f"UPDATE {m}._cdc.apply_state SET deletes='hard' WHERE relation_id=?", [OID])
    assert backfill.soft_wanted(OID, "public", "items") is False  # the table's own setting
