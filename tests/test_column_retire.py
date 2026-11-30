"""Dropped columns (dev-docs/apply.md, dropped columns): reconcile's rule, and apply end to
end over the real Spool and IngestLog2 (test_sql_fold_e2e's harness), on both folds.

- an unambiguous drop retires the column: it stays in the mirror with its values frozen
  per key, NULL for keys first inserted after it, and leaves `columns`;
- the page holding the drop writes each key's last pre-drop value;
- a retired column back alone is a fresh ADD COLUMN; a drop with a new name in the same
  step (maybe a rename) holds, as does any drop below the release level;
- page cuts change nothing but the documented carve-out: a key deleted and re-inserted
  after the drop keeps its frozen value when both fold in one batch.
"""

import json

import pgstream
import pytest
from test_sql_fold_e2e import OID, OTHER_TABLE, TABLE, Side, U, text_layout

from cdc_flight.mirror import Blocked, Column, MirrorColumns, RetiredColumn, reconcile
from cdc_flight.releases import COLUMN_RETIRE

# reconcile ------------------------------------------------------------------------------


def desc(*names, identity="d", keys=("id",)):
    return {
        "identity": identity,
        "columns": [[1 if n in keys else 0, n, 25, -1] for n in names],
    }


def cols(*names):
    return [Column(n, "VARCHAR", 25, -1) for n in names]


def names(columns):
    return [c.name for c in columns]


def test_without_retire_a_lost_column_holds_as_before():
    with pytest.raises(Blocked, match="'b' dropped or renamed"):
        reconcile(cols("id", "a", "b"), desc("id", "a"), ("id",))


@pytest.mark.parametrize(
    "before,after,lost",
    [
        (("id", "a", "b"), ("id", "a"), ["b"]),
        (("id", "a", "b"), ("id", "b"), ["a"]),
        (("id", "a", "b", "c"), ("id", "c"), ["a", "b"]),  # several in one step
    ],
)
def test_an_unambiguous_drop_retires(before, after, lost):
    out = reconcile(cols(*before), desc(*after), ("id",), retire=500)
    assert isinstance(out, MirrorColumns)
    assert names(out) == list(after)
    assert [r.column.name for r in out.retired] == lost and {r.at for r in out.retired} == {500}
    assert list(out.in_batch) == lost and names(out.retired_in_batch()) == lost


@pytest.mark.parametrize(
    "before,after,detail",
    [
        (("id", "a", "b"), ("id", "a", "c"), "'b' dropped or renamed"),  # maybe a rename
        (("id", "a", "b"), ("id", "c"), "dropped or renamed"),
        (("id", "a", "b", "c"), ("id", "c", "a"), "'b' dropped or renamed"),  # reordered
        (("id", "a", "b"), ("a", "b"), "replica identity column missing"),  # a key
    ],
)
def test_an_ambiguous_drop_holds(before, after, detail):
    with pytest.raises(Blocked, match=detail):
        reconcile(
            cols(*before), desc(*after, keys=("id",) if "id" in after else ()), ("id",), retire=1
        )


def test_a_survivor_type_change_still_holds():
    columns = cols("id", "a", "b")
    changed = {"identity": "d", "columns": [[1, "id", 25, -1], [0, "a", 20, -1]]}
    with pytest.raises(Blocked, match="'a' changed type"):
        reconcile(columns, changed, ("id",), retire=1)


def test_a_retired_column_back_alone_is_readded_and_with_a_loss_holds():
    retired = (RetiredColumn(Column("b", "VARCHAR", 25, -1), 9),)
    start = MirrorColumns(cols("id", "a"), retired)
    out = reconcile(start, desc("id", "a", "b"), ("id",), retire=20, step=3)
    assert names(out) == ["id", "a", "b"] and out.retired == () and out.readded == {"b": 3}
    with pytest.raises(Blocked, match="'a' dropped or renamed"):  # RENAME a TO b
        reconcile(start, desc("id", "b"), ("id",), retire=20)


def test_a_drop_then_an_add_in_two_steps_of_one_batch():
    first = reconcile(cols("id", "a", "b"), desc("id", "a"), ("id",), retire=10)
    second = reconcile(first, desc("id", "a", "c"), ("id",), retire=20, step=1)
    assert names(second) == ["id", "a", "c"]
    assert [r.column.name for r in second.retired] == ["b"] and second.in_batch == ("b",)


# End to end ------------------------------------------------------------------------------

AB = text_layout("d")  # id, a, b (identity default)
A_ONLY = ((1, "id", 25, -1), (0, "a", 25, -1))
A_C = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "c", 25, -1))


def rel(columns, identity="d"):
    return pgstream.relation(OID, "public", "items", identity, columns)


def I(*cells):  # noqa: E743
    return pgstream.insert(OID, cells)


def UPD(new, old=None, kind="O"):
    return pgstream.update(OID, new, old, kind)


def DEL(old, kind="K"):
    return pgstream.delete(OID, old, kind)


def stamp(side, level=COLUMN_RETIRE):
    for command in ("apply", "backfill", "table-action"):
        side.con.execute(
            f"INSERT INTO {side.log.prefix}releases (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp)",
            [command, level],
        )


def drive(tmp_path, script, *, folds=("python", "sql"), level=COLUMN_RETIRE, max_commits=1, **opts):
    """Each fold's (results, mirror rows, physical columns, apply_state)."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    sides = [
        Side(tmp_path, f"r{i}", fold, AB, max_commits=max_commits, apply_options=opts)
        for i, fold in enumerate(folds)
    ]
    try:
        for side in sides:
            if level is not None:
                stamp(side, level)
        lsn, outs = 100, [[] for _ in sides]
        for step in script + [("apply",)]:
            if step[0] == "commit":
                for side in sides:
                    side.feed(
                        [
                            pgstream.begin(lsn, -5 + lsn * 1_000_003, 7),
                            *step[1],
                            pgstream.commit(lsn, lsn + 5, lsn * 1_000_003 + 7),
                        ]
                    )
                lsn += 10
                continue
            for side, out in zip(sides, outs):
                for r in side.apply.run(tables=(TABLE, OTHER_TABLE), run_id=f"run{len(out)}"):
                    if r.table == TABLE:
                        out.append((r.status, r.detail))
        snaps = []
        for side, out in zip(sides, outs):
            m = side.apply.mirror
            physical = [r[0] for r in side.con.execute(f"DESCRIBE {m}.public.items").fetchall()]
            data = [c for c in physical if not c.startswith("_cdc")]
            rows = side.con.execute(
                f"SELECT {','.join(data)} FROM {m}.public.items ORDER BY id"
            ).fetchall()
            state, columns, retired = side.con.execute(
                f"SELECT state,columns,retired_columns FROM {m}._cdc.apply_state "
                f"WHERE relation_id={OID}"
            ).fetchone()
            snaps.append(
                dict(
                    results=out,
                    columns=data,
                    rows=[dict(zip(data, r)) for r in rows],
                    state=state,
                    live=[c[0] for c in json.loads(columns)],
                    retired=[c[0] for c in json.loads(retired)["columns"]] if retired else [],
                )
            )
        return snaps
    finally:
        for side in sides:
            side.con.close()
        for path in tmp_path.glob("cdc_p0_sf_*.duckdb*"):
            path.unlink()


def same(snaps):
    first = snaps[0]
    for other in snaps[1:]:
        assert {k: v for k, v in other.items()} == first, "the folds differ"
    return first


def test_a_drop_alone_retires_and_freezes(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1"), I("2", "a2", "b2")]),
                ("apply",),
                ("commit", [rel(A_ONLY), UPD(("1", "a1x"))]),
                ("commit", [I("3", "a3")]),
            ],
        )
    )
    assert out["state"] == "live" and out["live"] == ["id", "a"] and out["retired"] == ["b"]
    assert out["columns"] == ["id", "a", "b"]  # kept in the mirror
    assert out["rows"] == [
        dict(id="1", a="a1x", b="b1"),  # updated after the drop: b frozen
        dict(id="2", a="a2", b="b2"),
        dict(id="3", a="a3", b=None),  # first inserted after the drop
    ]


def test_the_transition_page_writes_the_last_pre_drop_value(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("commit", [UPD(("1", "a1", "b2"))]),  # before the drop, same page
                ("commit", [rel(A_ONLY), UPD(("1", "a9"))]),
                ("commit", [I("4", "a4")]),  # a new key after it: complete without b
            ],
        )
    )
    assert out["state"] == "live" and out["retired"] == ["b"]
    assert out["rows"] == [dict(id="1", a="a9", b="b2"), dict(id="4", a="a4", b=None)]


def test_a_drop_then_an_add_in_one_page_adds_by_name(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("commit", [rel(A_ONLY), I("2", "a2")]),
                ("commit", [rel(A_C), I("3", "a3", "c3")]),
            ],
        )
    )
    assert out["state"] == "live" and out["live"] == ["id", "a", "c"] and out["retired"] == ["b"]
    assert out["rows"] == [
        dict(id="1", a="a1", b="b1", c=None),
        dict(id="2", a="a2", b=None, c=None),
        dict(id="3", a="a3", b=None, c="c3"),
    ]


def test_a_retired_column_back_alone_is_a_fresh_add(tmp_path):
    for between in (True, False):  # in a later page, and in the drop's own page
        out = same(
            drive(
                tmp_path / str(between),
                [
                    ("commit", [I("1", "a1", "b1"), I("2", "a2", "b2")]),
                    ("apply",),
                    ("commit", [UPD(("2", "a2", "b2x"))]),
                    ("commit", [rel(A_ONLY), I("3", "a3")]),
                    *([("apply",)] if between else []),
                    ("commit", [rel(AB["columns"]), I("4", "a4", "b4")]),
                ],
            )
        )
        assert out["state"] == "live" and out["live"] == ["id", "a", "b"], between
        assert out["retired"] == []
        # No frozen value survives (not even b2x, written in the same page before the drop).
        assert out["rows"] == [
            dict(id="1", a="a1", b=None),
            dict(id="2", a="a2", b=None),
            dict(id="3", a="a3", b=None),
            dict(id="4", a="a4", b="b4"),
        ], between


def test_a_drop_with_a_new_name_holds(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                (
                    "commit",
                    [
                        rel(((1, "id", 25, -1), (0, "a", 25, -1), (0, "c", 25, -1))),
                        I("2", "a2", "c2"),
                    ],
                ),
            ],
        )
    )
    assert out["state"] == "needs_action" and out["retired"] == []
    assert out["results"][-1][1].startswith("column 'b' dropped or renamed")


@pytest.mark.parametrize("level", [None, COLUMN_RETIRE - 1])
def test_below_the_release_level_a_drop_holds(tmp_path, level):
    out = same(
        drive(
            tmp_path,
            [("commit", [I("1", "a1", "b1")]), ("apply",), ("commit", [rel(A_ONLY), I("2", "a2")])],
            level=level,
        )
    )
    assert out["state"] == "needs_action" and out["retired"] == []
    assert out["live"] == ["id", "a", "b"]


def test_page_cuts_change_nothing_but_a_re_inserted_keys_frozen_value(tmp_path):
    """The same wire with one unit per batch and with every unit in one batch: equal
    mirrors, except a retired cell of a key deleted and re-inserted after the drop (the
    documented carve-out: one batch nets it to an update and keeps the frozen value)."""
    script = [
        ("commit", [I("1", "a1", "b1"), I("2", "a2", "b2"), I("3", "a3", "b3")]),
        ("apply",),
        ("commit", [UPD(("3", "a3", "b3x"))]),
        ("commit", [rel(A_ONLY), UPD(("2", "a2x"))]),
        ("commit", [DEL(("1", None))]),
        ("commit", [I("1", "a1new")]),
        ("commit", [I("4", "a4")]),
    ]
    small = drive(tmp_path / "small", script, folds=("python",), max_commits=1, max_batch_events=1)
    large = drive(tmp_path / "large", script, folds=("python",), max_commits=1)
    small, large = small[0], large[0]
    assert small["state"] == large["state"] == "live"
    assert small["live"] == large["live"] and small["retired"] == large["retired"] == ["b"]

    def masked(rows):
        return [dict(r, b="*") if r["id"] == "1" else r for r in rows]

    assert masked(small["rows"]) == masked(large["rows"])
    assert masked(large["rows"]) == [
        dict(id="1", a="a1new", b="*"),
        dict(id="2", a="a2x", b="b2"),
        dict(id="3", a="a3", b="b3x"),
        dict(id="4", a="a4", b=None),
    ]
    # The carve-out, exactly: split batches delete and insert fresh (NULL); one batch
    # nets the delete and re-insert to an update that leaves the retired cell.
    by_id = {r["id"]: r for r in small["rows"]}, {r["id"]: r for r in large["rows"]}
    assert (by_id[0]["1"]["b"], by_id[1]["1"]["b"]) == (None, "b1")


def test_unchanged_cells_after_a_drop_still_inherit(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("commit", [rel(A_ONLY), UPD(("1", U))]),
            ],
        )
    )
    assert out["rows"] == [dict(id="1", a="a1", b="b1")]


class Crash(Exception):
    pass


@pytest.mark.parametrize("stage", ["after_merge", "after_commit"])
def test_a_crash_in_the_drop_batch_then_a_rerun_gives_the_same_mirror(tmp_path, stage):
    script = [
        ("commit", [I("1", "a1", "b1")]),
        ("apply",),
        ("commit", [UPD(("1", "a1", "b2"))]),
        ("commit", [rel(A_ONLY), I("2", "a2")]),
    ]
    (clean,) = drive(tmp_path / "clean", script, folds=("python",))
    (tmp_path / "crash").mkdir()
    side = Side(tmp_path / "crash", "c", "python", AB, max_commits=1, apply_options={})
    try:
        stamp(side)
        lsn = 100
        for step in script:
            if step[0] == "apply":
                side.apply.run(tables=(TABLE,), run_id="r0")
                continue
            side.feed(
                [
                    pgstream.begin(lsn, -5 + lsn * 1_000_003, 7),
                    *step[1],
                    pgstream.commit(lsn, lsn + 5, lsn * 1_000_003 + 7),
                ]
            )
            lsn += 10

        def fault(at):
            if at == stage:
                raise Crash(at)

        with pytest.raises(Crash):
            side.apply.run(tables=(TABLE,), run_id="r1", fault=fault)
        m = side.apply.mirror
        side.con.execute(f"UPDATE {m}._cdc.apply_state SET expires_at=NULL")
        (result,) = side.apply.run(tables=(TABLE,), run_id="r2")
        assert result.status == "caught_up"
        rows = side.con.execute(f"SELECT id,a,b FROM {m}.public.items ORDER BY id").fetchall()
        assert [dict(zip(("id", "a", "b"), r)) for r in rows] == clean["rows"]
        (retired,) = side.con.execute(
            f"SELECT retired_columns FROM {m}._cdc.apply_state WHERE relation_id={OID}"
        ).fetchone()
        assert [c[0] for c in json.loads(retired)["columns"]] == clean["retired"] == ["b"]
    finally:
        side.con.close()
