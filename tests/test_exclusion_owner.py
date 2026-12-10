"""Column exclusion's owner surface (exclusion.py; docs/tables.md, excluded columns): the
"Change excluded columns" action (membership.exclude_columns) and the "Enable" action's
CDC_EXCLUDE, with their approved texts.

- the preview's parts, the confirmation (the new list's digest), refusals and results;
- on PostgreSQL: a dry run, a refused confirmation, the real run under the ingest lease
  (the list and its baseline), the next ingest run excluding the column; a removal
  resyncs; confirming the list after an unverified widening clears it, and a resync can
  start again; "Enable" with CDC_EXCLUDE registers the list with the table.
"""

import json

import pytest
from test_backfill2_pg import populated2  # noqa: F401 (fixture)
from test_exclusion_ingest import SECRET, changes, stamp, stored_anywhere

from cdc_flight.core.actions import membership
from cdc_flight.core.actions.action_base import InputError, parse
from cdc_flight.core.apply import exclusion as ex
from cdc_flight.core.apply.apply import ApplyError
from cdc_flight.core.log.ingest import run_once
from cdc_flight.membership_flight import MEMBERSHIP
from cdc_flight.sources.postgres.adapter import PostgresAdapter

T = "public.items"


def test_the_preview_parts_and_results():
    added = ex.preview(
        T,
        frozenset(),
        frozenset({"a", "b"}),
        widened=False,
        captured=True,
        one_way=True,
        waiting=True,
        unmanaged=False,
    )
    assert added == (
        "public.items: columns 'a', 'b' will be excluded from the \"Ingest\" Flight's next run "
        "onward: their values won't be stored in MotherDuck from then on, and the mirror drops "
        "them; values captured before then stay in the change log until compaction drops those "
        "days, after every mirror of the source has applied them, and in any database history "
        "(snapshots, point-in-time restore) until it expires; this is one-way for the source: "
        "once an exclusion takes effect, older releases without column exclusion can no longer "
        "run this source; it takes effect once every Flight that reads the change log runs a "
        "release with column exclusion; until then the columns are still captured"
    )
    removed = ex.preview(
        T,
        frozenset({"c"}),
        frozenset(),
        widened=False,
        captured=True,
        one_way=False,
        waiting=False,
        unmanaged=False,
    )
    assert removed == (
        "public.items: column 'c' will no longer be excluded; the mirror has no values for it, "
        'so this starts a resync, which waits for the "Ingest" Flight\'s next run'
    )
    widened = ex.preview(
        T,
        frozenset({"a"}),
        frozenset({"a"}),
        widened=True,
        captured=True,
        one_way=False,
        waiting=False,
        unmanaged=False,
    )
    assert widened == (
        "public.items: this confirms the excluded columns after a column change that couldn't "
        "be matched, and resyncs the table"
    )
    fresh = ex.preview(
        T,
        frozenset(),
        frozenset({"a"}),
        widened=False,
        captured=False,
        one_way=False,
        waiting=False,
        unmanaged=True,
    )
    assert fresh.endswith(
        "; public.items isn't enabled yet: the list applies before any of its values are captured"
    )
    assert ex.done(T, frozenset({"a", "b"}), False) == (
        "public.items: columns 'a', 'b' are excluded from the \"Ingest\" Flight's next run onward"
    )
    assert (
        ex.done(T, frozenset(), True) == "public.items: no columns are excluded; a resync started"
    )
    assert ex.already(T, frozenset()) == "public.items's excluded columns are already none"
    assert ex.enable_text(frozenset({"a", "b"})) == (
        "columns 'a', 'b' are excluded from the start, so their values are never captured"
    )


def test_the_confirmation_names_the_list_and_refusals():
    assert ex.confirmation(T, ()) == "EXCLUDE COLUMNS public.items none"
    one = ex.confirmation(T, ("b", "a"))
    assert one == ex.confirmation(T, ("a", "b")) != ex.confirmation(T, ("a",))
    assert one.startswith("EXCLUDE COLUMNS public.items ") and len(one.split()[-1]) == 12
    live = [(1, "id", 23), (2, "a", 25)]
    assert ex.refusal(T, {"id"}, live, ("id",), "public.hb") == (
        "public.items: 'id' is a key column, so it can't be excluded"
    )
    assert ex.refusal(T, {"x"}, live, ("id",), "public.hb") == (
        "public.items: the source table has no column 'x'"
    )
    assert ex.refusal("public.hb", {"a"}, live, ("id",), "public.hb") == (
        "public.hb is the source's heartbeat table; its columns can't be excluded"
    )
    assert ex.refusal(T, {"a"}, live, ("id",), "public.hb") is None


def test_the_flight_parses_the_lists():
    base = dict(CDC_ACTION="exclude-columns", CDC_TABLE=T, CDC_DRY_RUN="1")
    inputs = parse({**base, "CDC_EXCLUDED_COLUMNS": "b, a"}, MEMBERSHIP)
    assert inputs.values == {"excluded_columns": ("a", "b")}
    assert parse(base, MEMBERSHIP).values == {}  # blank: none excluded
    with pytest.raises(InputError, match="listed twice"):
        parse({**base, "CDC_EXCLUDED_COLUMNS": "a,a"}, MEMBERSHIP)
    add = parse(dict(CDC_ACTION="add", CDC_TABLE=T, CDC_DRY_RUN="1", CDC_EXCLUDE="a"), MEMBERSHIP)
    assert add.values == {"exclude": ("a",)}


def registry(log, oid):
    row = log.execute(
        "SELECT excluded_columns,exclusion_baseline,exclusion_widened FROM {s}tables "
        "WHERE relation_id=?",
        [oid],
    ).fetchone()
    return (json.loads(row[0]) if row[0] else None), row[1], row[2]


@pytest.mark.postgres
def test_the_action_sets_a_list_and_ingest_excludes_it(stores, populated2):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, ex.EXCLUSION)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    pg = source.con
    dry = membership.exclude_columns(
        log, backfill, pg, big, ("v",), dry_run=True, adapter=PostgresAdapter()
    )
    assert dry.status == "would", dry
    literal = ex.confirmation(big, ("v",))
    assert dry.next_steps == [f"type exactly: {literal}"] and dry.observed["confirm"] == literal
    assert dry.detail.startswith(f"{big}: column 'v' will be excluded from the \"Ingest\"")
    assert "this is one-way for the source" in dry.detail  # nothing active yet
    wrong = membership.exclude_columns(
        log, backfill, pg, big, ("v",), confirm="EXCLUDE", adapter=PostgresAdapter()
    )
    assert (wrong.status, wrong.detail) == ("refused", f"type exactly: {literal}")
    done = membership.exclude_columns(
        log, backfill, pg, big, ("v",), confirm=literal, adapter=PostgresAdapter()
    )
    assert (done.status, done.detail) == (
        "excluded",
        f"{big}: column 'v' is excluded from the \"Ingest\" Flight's next run onward",
    )
    oid = done.observed["oid"]
    listed, baseline, widened = registry(log, oid)
    assert listed["names"] == ["v"] and len(listed["attnums"]) == 1 and widened is False
    assert json.loads(baseline)["names"] == ["id", "v", "note"]
    again = membership.exclude_columns(
        log, backfill, pg, big, ("v",), dry_run=True, adapter=PostgresAdapter()
    )
    assert (again.status, again.detail) == ("already", f"{big}'s excluded columns are already 'v'")
    for names, why in ((("id",), "is a key column"), (("nope",), "has no column 'nope'")):
        refused = membership.exclude_columns(
            log, backfill, pg, big, names, dry_run=True, adapter=PostgresAdapter()
        )
        assert refused.status == "refused" and why in refused.detail
    source.execute("INSERT INTO big VALUES (900002, %s, 'n')", [SECRET])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert stored_anywhere(log, SECRET) == 0
    assert changes(log, oid)[-1] == ('["v"]', "configured")


@pytest.mark.postgres
def test_confirming_after_an_unverified_widening_clears_it(stores, populated2, monkeypatch):  # noqa: F811
    """A rename fails the strict check: every non-key column hidden, the flag set, and no
    new generation starts. Confirming the list (the action) clears the flag and resyncs;
    the table's pending hold stays for the new generation to pass (removing it first
    could let apply through the widened frames if the resync then failed to start)."""
    source, other, ingest, log, backfill, retention = populated2
    big = f"{source.schema}.big"
    stamp(log, ex.EXCLUSION)
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    pg = source.con
    literal = ex.confirmation(big, ("v",))
    oid = membership.exclude_columns(
        log, backfill, pg, big, ("v",), confirm=literal, adapter=PostgresAdapter()
    ).observed["oid"]
    source.execute("ALTER TABLE big RENAME COLUMN v TO v_old")
    source.execute("INSERT INTO big VALUES (900002, %s, %s)", [SECRET, SECRET + "-n"])
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert registry(log, oid)[2] is True
    with pytest.raises(ApplyError, match='"Change excluded columns" action'):
        backfill.run_table(big, max_chunks=1)
    # A mirror exists (as if published): confirming the list resyncs it.
    real_state = backfill.state
    monkeypatch.setattr(
        backfill, "state", lambda r: {"generation": "g"} if r == oid else real_state(r)
    )
    literal = ex.confirmation(big, ("v_old",))
    dry = membership.exclude_columns(
        log, backfill, pg, big, ("v_old",), dry_run=True, adapter=PostgresAdapter()
    )
    assert dry.status == "would" and dry.observed["resync"] is True
    assert dry.detail.endswith(
        "this confirms the excluded columns after a column change that couldn't be matched, "
        "and resyncs the table"
    )
    done = membership.exclude_columns(
        log, backfill, pg, big, ("v_old",), confirm=literal, adapter=PostgresAdapter()
    )
    assert done.status == "excluded_resync" and done.detail.endswith("; a resync started")
    listed, baseline, widened = registry(log, oid)
    assert widened is False and listed["names"] == ["v_old"]
    monkeypatch.setattr(backfill, "state", real_state)
    # The next ingest run records the confirmed list; then a resync starts.
    assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert changes(log, oid)[-1] == ('["v_old"]', "configured")
    # The unverified hold queued a key change; a resync starts once ingest has passed it
    # (as after any catalog hold): a unit past its cut closes after a few commits.
    for i in range(6):
        result = backfill.run_table(big, max_chunks=1)
        if result.status != "waiting_for_ingest":
            break
        # Nothing started, nothing failed: the chain re-triggers the start.
        assert (result.generation, result.detail) == (
            "",
            f'{big}: waiting for the "Ingest" Flight to pass the source key change; the '
            "resync starts after its next run",
        )
        source.execute("INSERT INTO big VALUES (%s, 'x', 'y')", [900010 + i])
        assert run_once(ingest, log, adapter=PostgresAdapter()).status == "drained"
    assert result.status == "snapshotting", result
    assert [c.name for c in backfill.active(oid)["columns"]] == ["id", "note"]


@pytest.mark.postgres
def test_enable_with_a_list_registers_it(stores, populated2):  # noqa: F811
    source, other, ingest, log, backfill, retention = populated2
    schema = source.schema
    source.execute("CREATE TABLE fresh (id int PRIMARY KEY, secret text, note text)")
    source.execute("ALTER TABLE fresh REPLICA IDENTITY FULL")
    source.execute(f'ALTER PUBLICATION "{ingest.publication}" ADD TABLE fresh')
    table = f"{schema}.fresh"
    pg = source.con
    refused = membership.add_table(
        log,
        backfill,
        pg,
        ingest.publication,
        table,
        exclude=("id",),
        dry_run=True,
        adapter=PostgresAdapter(),
    )
    assert refused.status == "refused" and "is a key column" in refused.detail
    # Below the release level, nothing active: ingest still captures it, and says so.
    stamp(log, 5)
    dry = membership.add_table(
        log,
        backfill,
        pg,
        ingest.publication,
        table,
        exclude=("secret",),
        dry_run=True,
        adapter=PostgresAdapter(),
    )
    assert dry.status == "would" and dry.detail.endswith(
        "; column 'secret' is excluded from the start; "
        "it takes effect once every Flight that reads the change log runs a release with "
        "column exclusion; until then the columns are still captured, then start its backfill"
    )
    stamp(log, ex.EXCLUSION)
    dry = membership.add_table(
        log,
        backfill,
        pg,
        ingest.publication,
        table,
        exclude=("secret",),
        dry_run=True,
        adapter=PostgresAdapter(),
    )
    assert dry.status == "would" and dry.detail.endswith(
        "; column 'secret' is excluded from the start, so its values are never captured, "
        "then start its backfill"
    )
    added = membership.add_table(
        log, backfill, pg, ingest.publication, table, exclude=("secret",), adapter=PostgresAdapter()
    )
    assert added.status == "added", added
    oid = added.observed["oid"]
    listed, baseline, widened = registry(log, oid)
    assert listed["names"] == ["secret"] and widened is False
    assert json.loads(baseline)["names"] == ["id", "secret", "note"]
