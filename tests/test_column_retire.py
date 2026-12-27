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

import itertools
import json

import pgstream
import pytest
from test_sql_fold_e2e import OID, OTHER_TABLE, TABLE, Side, U, text_layout

from cdc_flight.core.apply.apply import RETIRE_COMMANDS, retire_active, retired_from, retired_json
from cdc_flight.core.apply.mirror import Blocked, Column, MirrorColumns, RetiredColumn, reconcile
from cdc_flight.core.ops.releases import COLUMN_RETIRE, RELEASE_STAMPED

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
        reconcile(cols("id", "a", "b"), desc("id", "a"), ("id",), kind="postgres")


@pytest.mark.parametrize(
    "before,after,lost",
    [
        (("id", "a", "b"), ("id", "a"), ["b"]),
        (("id", "a", "b"), ("id", "b"), ["a"]),
        (("id", "a", "b", "c"), ("id", "c"), ["a", "b"]),  # several in one step
    ],
)
def test_an_unambiguous_drop_retires(before, after, lost):
    out = reconcile(cols(*before), desc(*after), ("id",), retire=500, kind="postgres")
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
            cols(*before),
            desc(*after, keys=("id",) if "id" in after else ()),
            ("id",),
            retire=1,
            kind="postgres",
        )


def test_a_survivor_type_change_still_holds():
    columns = cols("id", "a", "b")
    changed = {"identity": "d", "columns": [[1, "id", 25, -1], [0, "a", 20, -1]]}
    with pytest.raises(Blocked, match="'a' changed type"):
        reconcile(columns, changed, ("id",), retire=1, kind="postgres")


def test_a_retired_column_back_alone_is_readded_and_with_a_loss_holds():
    retired = (RetiredColumn(Column("b", "VARCHAR", 25, -1), 9),)
    start = MirrorColumns(cols("id", "a"), retired)
    out = reconcile(start, desc("id", "a", "b"), ("id",), retire=20, step=3, kind="postgres")
    assert names(out) == ["id", "a", "b"] and out.retired == () and out.readded == {"b": 3}
    with pytest.raises(Blocked, match="'a' dropped or renamed"):  # RENAME a TO b
        reconcile(start, desc("id", "b"), ("id",), retire=20, kind="postgres")


def test_a_drop_then_an_add_in_two_steps_of_one_batch():
    first = reconcile(cols("id", "a", "b"), desc("id", "a"), ("id",), retire=10, kind="postgres")
    second = reconcile(first, desc("id", "a", "c"), ("id",), retire=20, step=1, kind="postgres")
    assert names(second) == ["id", "a", "c"]
    assert [r.column.name for r in second.retired] == ["b"] and second.in_batch == ("b",)


def test_the_gate_covers_every_stamped_command():
    assert set(RETIRE_COMMANDS) == set(RELEASE_STAMPED)
    rows = [{"c": c, "g": COLUMN_RETIRE, "n": None} for c in RELEASE_STAMPED]
    assert retire_active(rows)
    assert not retire_active(rows[1:])  # one missing
    declared = [dict(rows[0], g=None, n="someone"), *rows[1:]]  # declared not deployed
    assert retire_active(declared)
    assert not retire_active([dict(rows[0], g=COLUMN_RETIRE - 1), *rows[1:]])


def test_retired_columns_belong_to_one_generation():
    retired = (RetiredColumn(Column("b", "VARCHAR", 25, -1), 7),)
    stored = retired_json("g1", retired)
    assert retired_from(stored, "g1") == retired
    assert retired_from(stored, "g2") == ()  # a resync's new generation: none
    assert retired_from(stored, "g1", cols("id", "b")) == ()  # live again
    assert retired_from(None, "g1") == ()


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
    for command in RELEASE_STAMPED:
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
        acted = [[] for _ in sides]
        for step in script + [("apply",)]:
            if step[0] in ("map", "retry"):  # the owner's actions, through the library
                for side, out in zip(sides, acted):
                    out.append(owner_action(side, step))
                continue
            if step[0] == "stamp":  # one command's stamp falls back (a rollback)
                for side in sides:
                    side.con.execute(
                        f"UPDATE {side.log.prefix}releases SET keyless_guard=? WHERE command=?",
                        [step[2], step[1]],
                    )
                continue
            if step[0] == "set":  # the table's own dropped-columns setting
                for side in sides:
                    side.con.execute(
                        f"UPDATE {side.apply.mirror}._cdc.apply_state SET dropped_columns=? "
                        f"WHERE relation_id={OID}",
                        [step[1]],
                    )
                continue
            if step[0] == "mirror_sql":  # a hand change to the mirror
                for side in sides:
                    side.con.execute(step[1].format(m=side.apply.mirror))
                continue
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
                    removed=[c[0] for c in json.loads(retired).get("removed", [])]
                    if retired
                    else [],
                    audit=sorted(
                        side.con.execute(
                            f"SELECT status,detail FROM {m}._cdc.runs WHERE relation_id={OID} "
                            "AND status LIKE 'column_%'"
                        ).fetchall()
                    ),
                    fold=dict(side.apply.fold_stats),
                    actions=acted[sides.index(side)],
                    maps=sorted(
                        side.con.execute(
                            f"SELECT old_name,new_name,kind,mode FROM {m}._cdc.column_maps"
                        ).fetchall(),
                        key=str,
                    ),
                    schema_diff=side.con.execute(
                        f"SELECT schema_diff FROM {m}._cdc.apply_state WHERE relation_id={OID}"
                    ).fetchone()[0],
                )
            )
        return snaps
    finally:
        for side in sides:
            side.con.close()
        for path in tmp_path.glob("cdc_p0_sf_*.duckdb*"):
            path.unlink()


_ACTIONS = itertools.count()


def owner_action(side, step):
    """("map", {renames, drops, drop_mode}): its dry run, then the real run with the dry
    run's literal; ("retry",): the blocked unit as observed. Returns the statuses."""
    from cdc_flight.core.backfill import table_actions

    common = dict(run_id=f"act-{next(_ACTIONS)}-{step[0]}", actor="owner")
    if step[0] == "retry":
        _, observed = table_actions.observe(side.apply, TABLE)
        unit = (observed["unit_start_lsn"], observed["unit_end_lsn"])
        done = table_actions.retry(
            side.apply,
            TABLE,
            expected_blocked_lsn=observed["blocked"],
            expected_unit=unit,
            **common,
        )
        return ("retry", done.status, done.detail)
    inputs = dict(step[1])
    dry = table_actions.map_columns(side.apply, TABLE, dry_run=True, **inputs, **common)
    if dry.status != "would":
        return ("map", dry.status, dry.detail)
    real = table_actions.map_columns(
        side.apply, TABLE, confirm=dry.observed["confirm"], **inputs, **common
    )
    return ("map", real.status, real.detail)


def same(snaps):
    """The folds' snapshots, equal but for their fold counts; the first one."""
    first = {k: v for k, v in snaps[0].items() if k != "fold"}
    for other in snaps[1:]:
        assert {k: v for k, v in other.items() if k != "fold"} == first, "the folds differ"
    return snaps[0]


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
        # The discard is recorded: the one irreversible step of retire mode.
        ((status, detail),) = out["audit"]
        assert status == "column_readded", between
        assert detail.startswith("column 'b' (dropped at the source): back at the source"), detail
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
    assert "redeployed" not in out["results"][-1][1]  # the gate is open: an ambiguous change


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
    # The hold says why it isn't handled, and the three ways out (actions by their labels).
    (held,) = {d for _, d in out["results"] if d}
    assert held == (
        "column 'b' dropped or renamed; it can't be handled automatically until this "
        "source's Flights are redeployed. To fix it, either: (1) redeploy, then use the "
        '"Retry" action; or (2) use the "Resync" action.'
    )


def test_page_cuts_change_nothing_but_a_re_inserted_keys_frozen_value(tmp_path):
    """The same wire with one unit per batch and with every unit in one batch: equal
    mirrors, except a retired cell of a key inserted again after the drop that was
    deleted earlier, after the drop (1) or before it (5) (the documented carve-out: one
    batch nets the delete and the insert to an update of the row still in the mirror)."""
    script = [
        ("commit", [I(k, f"a{k}", f"b{k}") for k in ("1", "2", "3", "5")]),
        ("apply",),
        ("commit", [UPD(("3", "a3", "b3x"))]),
        ("commit", [DEL(("5", None, None))]),  # before the drop
        ("commit", [rel(A_ONLY), UPD(("2", "a2x"))]),
        ("commit", [DEL(("1", None))]),
        ("commit", [I("1", "a1new")]),
        ("commit", [I("4", "a4")]),
        ("commit", [I("5", "a5new")]),
    ]
    # Many small pages: the post-drop ones are single-version, so the SQL fold takes them
    # (as in production) and must equal the Python fold's, retired cells included.
    pages = drive(tmp_path / "small", script, max_commits=1, max_batch_events=1)
    small = same(pages)
    assert pages[1]["fold"].get("sql", 0) >= 3, pages[1]["fold"]  # post-drop pages in SQL
    large = drive(tmp_path / "large", script, folds=("python",), max_commits=1)[0]
    assert small["state"] == large["state"] == "live"
    assert small["live"] == large["live"] and small["retired"] == large["retired"] == ["b"]

    carved = {"1", "5"}  # inserted after the drop, with an earlier delete

    def masked(rows):
        return [dict(r, b="*") if r["id"] in carved else r for r in rows]

    assert masked(small["rows"]) == masked(large["rows"])
    assert masked(large["rows"]) == [
        dict(id="1", a="a1new", b="*"),
        dict(id="2", a="a2x", b="b2"),
        dict(id="3", a="a3", b="b3x"),
        dict(id="4", a="a4", b=None),
        dict(id="5", a="a5new", b="*"),
    ]
    # The carve-out, exactly: split batches delete and insert fresh (NULL); one batch
    # nets the delete and re-insert to an update that leaves the mirror row's cell.
    split, whole = ({r["id"]: r["b"] for r in s["rows"]} for s in (small, large))
    assert {k for k in split if split[k] != whole[k]} == carved
    assert ({k: split[k] for k in carved}, {k: whole[k] for k in carved}) == (
        {"1": None, "5": None},
        {"1": "b1", "5": "b5"},
    )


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


def test_a_drop_at_a_page_start_takes_the_python_fold(tmp_path):
    snaps = drive(
        tmp_path,
        [
            ("commit", [I("1", "a1", "b1")]),
            ("apply",),
            ("commit", [rel(A_ONLY), I("2", "a2")]),  # a single-version page at V2
            ("apply",),
            ("commit", [I("3", "a3")]),  # a later page: the SQL fold again
        ],
    )
    out = same(snaps)
    assert out["state"] == "live" and out["retired"] == ["b"]
    fold = snaps[1]["fold"]
    assert fold.get("fallback:column_set") == 1 and fold.get("sql", 0) >= 2, fold


def test_a_retired_column_back_below_the_level_holds(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("commit", [rel(A_ONLY), I("2", "a2")]),
                ("apply",),
                ("stamp", "quarantine", 1),  # one Flight rolled back below the level
                ("commit", [rel(AB["columns"]), I("3", "a3", "b3")]),
            ],
        )
    )
    assert out["state"] == "needs_action" and out["retired"] == ["b"]
    assert "'b' was dropped and is back" in out["results"][-1][1]
    assert out["rows"] == [dict(id="1", a="a1", b="b1"), dict(id="2", a="a2", b=None)]


def test_an_untracked_mirror_column_is_never_adopted(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("mirror_sql", "ALTER TABLE {m}.public.items ADD COLUMN c VARCHAR"),
                ("commit", [rel(A_C + ((0, "b", 25, -1),)), I("2", "a2", "c2", "b2")]),
            ],
        )
    )
    assert out["state"] == "needs_action"
    assert "mirror column 'c' exists but apply doesn't track it" in out["results"][-1][1]


# Remove mode -----------------------------------------------------------------------------

REMOVE = dict(dropped_columns="remove")


def test_remove_mode_drops_the_column_from_the_mirror(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("commit", [UPD(("1", "a1", "b2"))]),  # in the drop's page: discarded with it
                ("commit", [rel(A_ONLY), UPD(("1", "a9")), I("2", "a2")]),
            ],
            **REMOVE,
        )
    )
    assert out["state"] == "live" and out["columns"] == ["id", "a"] and out["live"] == ["id", "a"]
    assert out["retired"] == [] and out["removed"] == ["b"]
    assert out["rows"] == [dict(id="1", a="a9"), dict(id="2", a="a2")]
    ((status, detail),) = out["audit"]
    assert status == "column_removed"
    assert detail == "column 'b' (dropped at the source): removed from the replica table", detail


def test_a_removed_column_back_is_a_new_column(tmp_path):
    for between in (True, False):
        out = same(
            drive(
                tmp_path / str(between),
                [
                    ("commit", [I("1", "a1", "b1")]),
                    ("apply",),
                    ("commit", [rel(A_ONLY), I("2", "a2")]),
                    *([("apply",)] if between else []),
                    ("commit", [rel(AB["columns"]), I("3", "a3", "b3")]),
                ],
                **REMOVE,
            )
        )
        assert out["state"] == "live" and out["live"] == ["id", "a", "b"], between
        assert out["rows"] == [
            dict(id="1", a="a1", b=None),
            dict(id="2", a="a2", b=None),
            dict(id="3", a="a3", b="b3"),
        ], between


def test_a_table_setting_overrides_the_source_default(tmp_path):
    for setting, source, removed in (("remove", {}, True), ("retire", REMOVE, False)):
        out = same(
            drive(
                tmp_path / setting,
                [
                    ("commit", [I("1", "a1", "b1")]),
                    ("apply",),
                    ("set", setting),
                    ("commit", [rel(A_ONLY), I("2", "a2")]),
                ],
                **source,
            )
        )
        assert out["state"] == "live"
        assert ("b" in out["columns"]) is not removed and (out["removed"] == ["b"]) is removed


def test_a_column_the_mirror_cant_drop_holds_drop_failed(tmp_path):
    out = same(
        drive(
            tmp_path,
            [
                ("commit", [I("1", "a1", "b1")]),
                ("apply",),
                ("mirror_sql", "CREATE INDEX ix_b ON {m}.public.items(b)"),
                ("commit", [rel(A_ONLY), I("2", "a2")]),
            ],
            **REMOVE,
        )
    )
    assert out["state"] == "needs_action" and out["live"] == ["id", "a", "b"]
    assert "'b' was dropped at the source but can't be removed" in out["results"][-1][1]
    assert out["rows"] == [dict(id="1", a="a1", b="b1")]  # nothing of the batch applied


# set-dropped-columns ---------------------------------------------------------------------


def test_set_dropped_columns_previews_confirms_and_writes(tmp_path):
    from cdc_flight.core.backfill import table_actions

    (tmp_path / "s").mkdir()
    side = Side(tmp_path / "s", "s", "python", AB, max_commits=1, apply_options={})
    try:
        act = table_actions.set_dropped_columns
        common = dict(run_id="r1", actor="owner")
        dry = act(side.apply, TABLE, dropped_columns="remove", dry_run=True, **common)
        assert dry.status == "would" and dry.observed["dropped_columns"] == "default"
        assert "takes effect once dropped-column handling is active" in dry.detail  # no stamps
        stamp(side)
        active = act(side.apply, TABLE, dropped_columns="remove", dry_run=True, **common)
        assert "takes effect once" not in active.detail
        assert dry.observed["effective_dropped_columns"] == "remove"
        literal = dry.observed["confirm"]
        assert literal == f"SET DROPPED COLUMNS {TABLE} remove"
        wrong = act(side.apply, TABLE, dropped_columns="remove", confirm="nope", **common)
        assert wrong.status == "refused" and literal in wrong.detail
        done = act(side.apply, TABLE, dropped_columns="remove", confirm=literal, **common)
        assert done.status == "done", done
        assert side.apply.state(OID)["dropped_columns"] == "remove"
        assert side.apply.state(OID)["drop_mode"] == "remove"
        again = act(side.apply, TABLE, dropped_columns="remove", dry_run=True, **common)
        assert again.status == "already"
        back = act(
            side.apply,
            TABLE,
            dropped_columns="default",
            confirm=f"SET DROPPED COLUMNS {TABLE} default",
            **dict(common, run_id="r2"),
        )
        assert back.status == "done" and side.apply.state(OID)["dropped_columns"] is None
        runs = side.con.execute(
            f"SELECT status FROM {side.apply.mirror}._cdc.runs WHERE relation_id={OID} "
            "AND status='set-dropped-columns'"
        ).fetchall()
        assert len(runs) == 2
    finally:
        side.con.close()


def test_the_source_default_is_baked_once():
    import ast
    import importlib.util
    from pathlib import Path

    from cdc_flight.core.apply import drop_mode

    try:
        assert drop_mode.source_default() == "retire"
        assert drop_mode.effective(None, "") == "retire"
        drop_mode.bake("remove")
        drop_mode.bake("remove")  # the same: a no-op
        with pytest.raises(drop_mode.DropModeError):
            drop_mode.bake("retire")
        assert drop_mode.effective(None, "") == "remove"
        assert drop_mode.effective("retire", "") == "retire"  # the table's own wins
        assert drop_mode.effective(None, "retire") == "retire"  # a config's (tests, CLI)
    finally:
        drop_mode._baked = None
    path = Path(__file__).resolve().parents[1] / "src/cdc_flight/deploy/build_flight.py"
    spec = importlib.util.spec_from_file_location("build_flight", path)
    bf = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bf)
    sha, version = "0" * 40, "0.1.0"
    plain = bf.stub("apply", sha, version)
    assert bf.stub("apply", sha, version, dropped_columns="retire") == plain
    baked = bf.stub("apply", sha, version, dropped_columns="remove")
    ast.parse(baked)
    assert "DROPPED_COLUMNS = 'remove'" in baked and "drop_mode.bake(DROPPED_COLUMNS)" in baked
    assert baked.index("drop_mode.bake") < baked.index("from cdc_flight.cli import main")
    with pytest.raises(ValueError, match="doesn't apply dropped columns"):
        bf.stub("ingest", sha, version, dropped_columns="remove")


# map-columns -----------------------------------------------------------------------------

A_C_ONLY = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "c", 25, -1))


def renamed_b_to_c(*more, before=()):
    """b renamed to c at the source, held, mapped, retried."""
    return [
        ("commit", [I("1", "a1", "b1"), I("2", "a2", "b2")]),
        ("apply",),
        *before,
        ("commit", [rel(A_C_ONLY), UPD(("2", "a2", "c2"))]),
        ("apply",),
        *more,
    ]


def test_a_rename_holds_then_map_columns_keeps_the_values_under_the_new_name(tmp_path):
    held = same(drive(tmp_path / "held", renamed_b_to_c()))
    assert held["state"] == "needs_action"
    assert any(d and d.startswith("column 'b' dropped or renamed") for _, d in held["results"])
    diff = json.loads(held["schema_diff"])
    assert diff["missing"] == [["b", "VARCHAR", "text"]]
    assert diff["added"] == [["c", "VARCHAR", "text"]]
    out = same(
        drive(
            tmp_path / "mapped",
            renamed_b_to_c(("map", dict(renames=[("b", "c")])), ("retry",), ("apply",)),
        )
    )
    assert [a[:2] for a in out["actions"]] == [("map", "done"), ("retry", "done")]
    assert out["state"] == "live" and out["live"] == ["id", "a", "c"] and out["retired"] == []
    assert out["columns"] == ["id", "a", "c"]  # renamed in place
    assert out["rows"] == [dict(id="1", a="a1", c="b1"), dict(id="2", a="a2", c="c2")]
    assert out["maps"] == [("b", "c", "rename", None)]
    assert [s for s, _ in out["audit"]] == ["column_renamed"]
    assert out["schema_diff"] is None  # cleared by the write that went live


def test_events_before_the_rename_in_its_unit_are_read_under_the_new_name(tmp_path):
    """Two commits per unit: the update of b and the rename share the blocked unit, so
    Retry folds an event of the old version, whose b is read as c."""
    script = [
        ("commit", [I("1", "a1", "b1"), I("2", "a2", "b2")]),
        ("commit", [I("5", "a5", "b5")]),
        ("apply",),
        ("commit", [UPD(("1", "a1", "b1x"))]),  # the old version, in the blocked unit
        ("commit", [rel(A_C_ONLY), UPD(("2", "a2", "c2"))]),
        ("apply",),
        ("map", dict(renames=[("b", "c")])),
        ("retry",),
        ("apply",),
    ]
    out = same(drive(tmp_path, script, max_commits=2))
    assert [a[1] for a in out["actions"]] == ["done", "done"]
    assert out["state"] == "live" and out["columns"] == ["id", "a", "c"]
    assert out["rows"] == [
        dict(id="1", a="a1", c="b1x"),
        dict(id="2", a="a2", c="c2"),
        dict(id="5", a="a5", c="b5"),
    ]


@pytest.mark.parametrize("mode", ["retire", "remove"])
def test_map_columns_drops_and_adds(tmp_path, mode):
    out = same(
        drive(
            tmp_path,
            renamed_b_to_c(("map", dict(drops=["b"], drop_mode=mode)), ("retry",), ("apply",)),
        )
    )
    assert out["state"] == "live" and out["live"] == ["id", "a", "c"]
    assert out["maps"] == [("b", None, "drop", mode)]
    if mode == "retire":
        assert out["retired"] == ["b"]
        assert out["rows"] == [
            dict(id="1", a="a1", b="b1", c=None),
            dict(id="2", a="a2", b="b2", c="c2"),
        ]
    else:
        assert out["removed"] == ["b"] and "b" not in out["columns"]
        assert out["rows"] == [dict(id="1", a="a1", c=None), dict(id="2", a="a2", c="c2")]


@pytest.mark.parametrize(
    "inputs,reason",
    [
        (dict(), "column 'b' is missing and not mapped"),
        (dict(renames=[("b", "zz")]), "'zz' isn't a new column"),
        (dict(renames=[("a", "c")]), "column 'b' is missing and not mapped"),
        (dict(drops=["a"]), "column 'b' is missing and not mapped"),
        (dict(renames=[("b", "c")], drops=["b"]), "both renamed and dropped"),
    ],
)
def test_a_mapping_that_doesnt_fit_is_refused_by_the_dry_run(tmp_path, inputs, reason):
    out = same(drive(tmp_path, renamed_b_to_c(("map", inputs))))
    ((_, status, detail),) = out["actions"]
    assert status == "refused" and reason in detail, detail
    assert out["maps"] == [] and out["state"] == "needs_action"


def test_a_rename_that_changes_the_type_is_refused(tmp_path):
    typed = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "c", 20, -1))  # c is BIGINT
    script = [
        ("commit", [I("1", "a1", "b1")]),
        ("apply",),
        ("commit", [rel(typed), I("2", "a2", "7")]),
        ("apply",),
        ("map", dict(renames=[("b", "c")])),
    ]
    ((_, status, detail),) = same(drive(tmp_path, script))["actions"]
    assert status == "refused" and "changes its type" in detail


def test_a_rename_onto_a_retired_name_discards_it(tmp_path):
    x = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "b", 25, -1), (0, "x", 25, -1))
    no_x = AB["columns"]
    y_as_x = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "x", 25, -1))  # b renamed to x
    script = [
        ("commit", [rel(x), I("1", "a1", "b1", "x1")]),
        ("apply",),
        ("commit", [rel(no_x), I("2", "a2", "b2")]),  # x dropped: retired
        ("apply",),
        ("commit", [rel(y_as_x), I("3", "a3", "b3as_x")]),  # RENAME b TO x
        ("apply",),
        ("map", dict(renames=[("b", "x")])),
        ("retry",),
        ("apply",),
    ]
    out = same(drive(tmp_path, script))
    assert out["state"] == "live" and out["live"] == ["id", "a", "x"] and out["retired"] == []
    assert out["rows"] == [
        dict(id="1", a="a1", x="b1"),
        dict(id="2", a="a2", x="b2"),
        dict(id="3", a="a3", x="b3as_x"),
    ]
    renamed = [d for s, d in out["audit"] if s == "column_renamed"]
    assert renamed and "the retired column of that name was discarded" in renamed[0]


def test_a_recorded_mapping_can_be_replaced_before_retry(tmp_path):
    out = same(
        drive(
            tmp_path,
            renamed_b_to_c(
                ("map", dict(renames=[("b", "c")])),
                ("map", dict(drops=["b"])),  # the owner corrects it
                ("retry",),
                ("apply",),
            ),
        )
    )
    assert [a[1] for a in out["actions"]] == ["done", "done", "done"]
    assert out["maps"] == [("b", None, "drop", "retire")] and out["retired"] == ["b"]


def test_map_columns_refuses_without_a_schema_hold_or_below_the_level(tmp_path):
    live = same(
        drive(
            tmp_path / "live",
            [("commit", [I("1", "a1", "b1")]), ("apply",), ("map", dict(drops=["b"]))],
        )
    )
    assert live["actions"][0][1] == "refused" and "answers only a hold" in live["actions"][0][2]
    low = same(drive(tmp_path / "low", renamed_b_to_c(("map", dict(drops=["b"]))), level=None))
    assert low["actions"][0][1] == "refused" and "dropped-column handling" in low["actions"][0][2]


def test_a_mapping_answers_only_its_own_step(tmp_path):
    """Schema versions are content-addressed: a later, different change can land on the
    mapped version with the same names lost and new. It holds and asks again; the old
    map never answers it (the retired c stays intact)."""
    ab, ac = AB["columns"], A_C_ONLY
    abc = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "c", 25, -1), (0, "b", 25, -1))
    script = [
        ("commit", [I("1", "a1", "b1")]),
        ("apply",),
        ("commit", [rel(ac), I("2", "a2", "c2")]),  # RENAME b TO c
        ("apply",),
        ("map", dict(renames=[("b", "c")])),
        ("retry",),
        ("apply",),
        ("commit", [rel(A_ONLY), I("3", "a3")]),  # DROP c: retired
        ("apply",),
        ("commit", [rel(ab), I("4", "a4", "b4")]),  # ADD b: back to the first layout
        ("apply",),
        ("commit", [rel(ac), I("5", "a5", "c5")]),  # DROP b, ADD c: the mapped layout again
        ("apply",),
    ]
    del abc
    out = same(drive(tmp_path, script))
    assert out["state"] == "needs_action", out["results"]
    assert any(d and d.startswith("column 'b' dropped or renamed") for _, d in out["results"])
    assert out["retired"] == ["c"]  # its frozen values kept
    assert [s for s, _ in out["audit"]] == ["column_renamed"]  # the first answer only
    assert {r["id"]: r.get("c") for r in out["rows"]} == {
        "1": "b1",
        "2": "c2",
        "3": None,
        "4": None,
    }


def test_a_retired_column_records_when_it_was_dropped(tmp_path):
    from datetime import datetime

    (tmp_path / "t").mkdir()
    side = Side(tmp_path / "t", "t", "python", AB, max_commits=1, apply_options={})
    try:
        stamp(side)
        for lsn, msgs in ((100, [I("1", "a1", "b1")]), (110, [rel(A_ONLY), I("2", "a2")])):
            side.feed(
                [
                    pgstream.begin(lsn, -5 + lsn * 1_000_003, 7),
                    *msgs,
                    pgstream.commit(lsn, lsn + 5, lsn * 1_000_003 + 7),
                ]
            )
            side.apply.run(tables=(TABLE,), run_id=f"r{lsn}")
        (stored,) = side.con.execute(
            f"SELECT retired_columns FROM {side.apply.mirror}._cdc.apply_state "
            f"WHERE relation_id={OID}"
        ).fetchone()
        ((name, _, _, _, at, when),) = json.loads(stored)["columns"]
        assert name == "b" and at > 0
        # The drop's commit time, as the commit message sent it (PostgreSQL's epoch).
        assert datetime.fromisoformat(when).year == 2000
        (retired,) = side.apply.state(OID)["retired"]
        assert retired.ts == 110 * 1_000_003 - 5  # BEGIN's commit time, through the ISO text
    finally:
        side.con.close()


def test_each_drop_can_name_its_own_mode(tmp_path):
    """CDC_DROPS=a:retire,b:remove: per column; a bare name takes CDC_DROP_MODE, else the
    table's setting. The confirmation names each mode."""
    abx = ((1, "id", 25, -1), (0, "a", 25, -1), (0, "b", 25, -1), (0, "x", 25, -1))
    only_id_c = ((1, "id", 25, -1), (0, "c", 25, -1))
    script = [
        ("commit", [rel(abx), I("1", "a1", "b1", "x1")]),
        ("apply",),
        ("commit", [rel(only_id_c), I("2", "c2")]),  # a, b and x gone, c new
        ("apply",),
        ("map", dict(drops=[("a", "retire"), ("b", "remove"), "x"], drop_mode="remove")),
        ("retry",),
        ("apply",),
    ]
    out = same(drive(tmp_path, script))
    assert [a[1] for a in out["actions"]] == ["done", "done"], out["actions"]
    assert out["maps"] == [
        ("a", None, "drop", "retire"),
        ("b", None, "drop", "remove"),
        ("x", None, "drop", "remove"),
    ]
    assert out["retired"] == ["a"] and sorted(out["removed"]) == ["b", "x"]
    assert out["columns"] == ["id", "a", "c"]
    assert "a: retire, b: remove, x: remove" in out["actions"][0][2]


def test_set_dropped_columns_refreshes_the_tables_status():
    from cdc_flight.core.actions.action_flight import REFRESHES

    assert "set-dropped-columns" in REFRESHES


@pytest.mark.parametrize(
    "action,baked,expected",
    [
        ("set-dropped-columns", "remove", "remove"),
        ("pause", None, "retire"),
        ("quarantine", "remove", None),
    ],
)
def test_an_actions_refresh_reports_the_stubs_dropped_columns_default(
    monkeypatch, action, baked, expected
):
    """finish's refresh passes the table-action stub's baked default to report_table (so
    the Dive shows a just-set setting and its source); quarantine's stub has none."""
    from types import SimpleNamespace

    from cdc_flight.core.actions import action_flight as af
    from cdc_flight.core.apply import drop_mode

    calls = []
    monkeypatch.setattr(af.ops_apply, "report_table", lambda *a, **kw: calls.append(kw))
    monkeypatch.setattr(drop_mode, "_baked", None)
    if baked:
        drop_mode.bake(baked)
    owner = SimpleNamespace(database="cdc_internal", source_id="shop", ops_database="cdc_ops")
    inputs = SimpleNamespace(
        action=action, table="public.t", dry_run=False, request_id=None, shown=lambda: {}
    )
    out = {"status": "done", "run_id": "r1"}
    from cdc_flight.core.runtime.flightlog import Run

    af.finish(None, owner, inputs, out, Run(), audit=lambda *a, **kw: False)
    ((kw,),) = [calls]
    assert kw["drop_default"] == expected
