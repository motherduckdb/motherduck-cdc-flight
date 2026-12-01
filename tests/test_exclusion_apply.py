"""Column exclusion at apply (dev-docs/apply.md, excluded columns; mirror.exclusion_step),
on both folds over real spool frames (format 3), compared with each other as
test_sql_fold_e2e does:

- when frames start excluding a live mirror column, apply drops it from the mirror before
  any write (whatever the dropped-columns setting), records a `column_excluded` runs row
  and the generation's set; no excluded value reaches the mirror;
- once the generation's set matches the frames', the SQL fold takes the pages again;
- a column the generation has seen excluded that comes back with values holds
  needs_resync (`column_unexcluded`), with the approved text;
- a generation's set ignores values still in older frames (before ingest activated it),
  and a retired copy of an excluded name is dropped too (exclusion_step, unit level).
"""

import json

import pgstream
from test_sql_fold_e2e import OID, OTHER_TABLE, TABLE, Side, text_layout

from cdc_flight import exclusion as ex
from cdc_flight.mirror import (
    Column,
    ExclusionState,
    MirrorColumns,
    RetiredColumn,
    exclusion_step,
    reconcile,
)

LAYOUT = text_layout("f", extra=("a", "t"))
SECRET = "SECRET-4b"


def relation(layout=LAYOUT):
    return pgstream.relation(OID, "public", "items", layout["identity"], layout["columns"])


class Pair:
    """Two sides (the Python fold, the oracle; the SQL fold) fed the same wire."""

    def __init__(self, tmp_path, **apply_options):
        self.sides = [
            Side(tmp_path, "o", "python", LAYOUT, max_commits=1, apply_options=apply_options),
            Side(tmp_path, "s", "sql", LAYOUT, max_commits=1, apply_options=apply_options),
        ]
        for side in self.sides:
            with side.log.transaction():
                ex.ensure_objects(side.log.execute)
        self.lsn, self.results = 100, [[], []]

    def commit(self, *messages):
        for side in self.sides:
            side.feed(
                [
                    pgstream.begin(self.lsn, self.lsn * 1000, 7),
                    *messages,
                    pgstream.commit(self.lsn, self.lsn + 5, self.lsn * 1000 + 7),
                ]
            )
        self.lsn += 10

    def exclude(self, names):
        """Ingest's set for the table from its next Relation message (a fixed set: the
        spool's catalog check is off)."""
        for side in self.sides:
            side.spool.exclusions[OID] = frozenset(names)
        self.commit(relation())

    def apply(self):
        for side, out in zip(self.sides, self.results):
            for r in side.apply.run(tables=(TABLE, OTHER_TABLE), run_id=f"run{len(out)}"):
                out.append((r.table, r.status, r.boundary, r.events, r.transactions, r.detail))

    def snapshot(self, side, out):
        m = side.apply.mirror
        snap = side.snapshot(out)
        snap["described"] = side.con.execute(f"DESCRIBE {m}.public.items").fetchall()
        state, code = side.con.execute(
            f"SELECT excluded_columns,hold_code FROM {m}._cdc.apply_state WHERE relation_id=?",
            [OID],
        ).fetchone()
        state = json.loads(state) if state else {}
        state.pop("generation_id", None)  # each side's own
        snap["excluded"] = (json.dumps(state), code)
        snap["runs"] = side.con.execute(
            f"SELECT status,detail FROM {m}._cdc.runs WHERE status='column_excluded' ORDER BY 2"
        ).fetchall()
        snap["secret"] = side.con.execute(
            f"SELECT count(*) FROM {m}.public.items t WHERE to_json(t)::VARCHAR LIKE ?",
            [f"%{SECRET}%"],
        ).fetchone()[0]
        return snap

    def snapshots(self):
        python, sql = (self.snapshot(s, o) for s, o in zip(self.sides, self.results))
        assert python == sql
        return sql, dict(self.sides[1].apply.fold_stats)

    def close(self):
        for side in self.sides:
            side.con.close()


def test_an_activation_drops_the_column_and_the_sql_fold_resumes(tmp_path):
    pair = Pair(tmp_path)
    try:
        pair.commit(pgstream.insert(OID, ("1", "a1", "t1")))
        pair.apply()
        pair.exclude({"t"})
        pair.commit(pgstream.insert(OID, ("2", "a2", SECRET)))
        pair.commit(pgstream.update(OID, ("1", "a1b", SECRET + "-2"), ("1", "a1", "t1"), "O"))
        pair.apply()
        snap, stats = pair.snapshots()
        assert [c[0] for c in snap["described"]] == [
            "id",
            "a",
            "_cdc_commit_lsn",
            "_cdc_updated_at",
        ]
        assert snap["secret"] == 0
        assert [r[1] for r in snap["items"]] == ["a1b", "a2"]
        state = json.loads(snap["excluded"][0])
        assert (state["names"], state["seen"]) == (["t"], ["t"])
        (run,) = snap["runs"]
        assert run[1].startswith("column 't' (excluded at commit ")
        assert run[1].endswith("): removed from the mirror; its values are no longer kept")
        assert stats.get("fallback:exclusion")  # the activation's page folds in Python
        # Steady state: the frames' set is the generation's, so the SQL fold takes it.
        before = stats.get("sql", 0)
        pair.commit(pgstream.insert(OID, ("3", "a3", SECRET + "-3")))
        pair.apply()
        snap, stats = pair.snapshots()
        assert stats.get("sql", 0) > before and snap["secret"] == 0
        assert [r[:2] for r in snap["items"]] == [("1", "a1b"), ("2", "a2"), ("3", "a3")]
    finally:
        pair.close()


def test_an_activation_inside_one_page_never_writes_the_value(tmp_path):
    """The values before the activation and the EXCLUDED cells after it in one batch: the
    column is dropped and no earlier value is written either."""
    pair = Pair(tmp_path)
    try:
        pair.commit(pgstream.insert(OID, ("1", "a1", SECRET)))
        pair.exclude({"t"})
        pair.commit(pgstream.insert(OID, ("2", "a2", SECRET + "-2")))
        pair.apply()
        snap, _ = pair.snapshots()
        assert snap["secret"] == 0 and len(snap["items"]) == 2
        assert "t" not in [c[0] for c in snap["described"]]
    finally:
        pair.close()


def test_a_column_back_with_values_holds_for_a_resync(tmp_path):
    pair = Pair(tmp_path)
    try:
        pair.commit(pgstream.insert(OID, ("1", "a1", "t1")))
        pair.exclude({"t"})
        pair.commit(pgstream.insert(OID, ("2", "a2", SECRET)))
        pair.apply()
        pair.exclude(set())  # removed from the list
        pair.commit(pgstream.insert(OID, ("3", "a3", "t3")))
        pair.apply()
        snap, _ = pair.snapshots()
        relation_state = [s for s in snap["state"] if s[0] == OID][0]
        assert relation_state[2] == "needs_resync"
        assert relation_state[5] == (
            "column 't' is no longer excluded, and the mirror has no values for it; "
            'use the "Resync" action'
        )
        assert snap["excluded"][1] == "column_unexcluded"
        assert [r[0] for r in snap["items"]] == ["1", "2"]  # nothing past the hold
    finally:
        pair.close()


def test_the_exclusion_step_rules():
    cols = [Column("id", "VARCHAR", 25, -1), Column("a", "VARCHAR", 25, -1)]
    desc = dict(identity="f", columns=[[1, "id", 25, -1], [0, "a", 25, -1], [0, "t", 25, -1]])
    # A generation whose set has t, not yet seen excluded: older frames' values for t are
    # ignored (no hold, t never becomes a column).
    state = ExclusionState(frozenset({"t"}))
    out, after, dropped = exclusion_step(cols, state, frozenset(), desc, 100)
    assert out == cols and dropped == () and after == state
    merged = reconcile(out, desc, ("id",), hidden=after.names)
    assert [c.name for c in merged] == ["id", "a"]
    # Seen excluded, then back with values: the hold, with the resync-in-progress text.
    seen = ExclusionState(frozenset({"t"}), frozenset({"t"}), resyncing=True)
    try:
        exclusion_step(cols, seen, frozenset(), desc, 100)
        raise AssertionError("no hold")
    except Exception as exc:  # mirror.Blocked
        assert exc.code == "column_unexcluded" and exc.state == "needs_resync"
        assert str(exc) == "column 't' is no longer excluded; a resync is in progress"
    # A retired copy of a newly excluded name is dropped too, as is the live column.
    retired = MirrorColumns(
        cols, (RetiredColumn(Column("t", "VARCHAR", 25, -1), 50),), in_batch=("t",)
    )
    out, after, dropped = exclusion_step(retired, ExclusionState(), frozenset({"t"}), desc, 120)
    assert dropped == (("t", 120, True),) and out.retired == () and out.in_batch == ()
    assert after == ExclusionState(frozenset({"t"}), frozenset({"t"}))
    out, _, dropped = exclusion_step(cols, ExclusionState(), frozenset({"a"}), desc, 130)
    assert dropped == (("a", 130, False),) and [c.name for c in out] == ["id"]
