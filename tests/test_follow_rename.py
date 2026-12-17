"""Following a table rename (schema_policy's table_renames; dev-docs/apply.md, table renames).

Apply, finding a table held `renamed`, decides whether to follow it and asks the
table-membership Flight (follow-rename), which re-checks everything live and runs the
existing relabel. Here, against real PostgreSQL:
- the path: apply asks, membership relabels in place, apply resumes under the new name from
  its checkpoint, and the next ingest reports the configured old name as stale;
- each refusal: the gate, the table's setting, a second rename, a table that isn't renamed,
  another schema, a name the mirror holds; every one leaves the hold;
- what apply asks for: never below the level, with hold, or with its own table list; once
  per hold;
- the cli's start of the Flight (best effort) and the action's inputs.
"""

import pytest
from test_backfill import drive
from test_phase2 import assert_mirror_equals_source
from test_schema_cases import schema_source  # noqa: F401 (fixture)
from test_table_hold import ingest_once

from cdc_flight.core.actions import membership
from cdc_flight.core.adapter import renamed_detail
from cdc_flight.core.ops import releases
from cdc_flight.sources.postgres.adapter import PostgresAdapter

PG = pytest.mark.postgres


def follow(log):
    """Every log reader at SCHEMA_FOLLOW, as a build that follows schema changes records it."""
    for command in releases.LOG_READERS:
        log.execute(
            "INSERT INTO {s}releases AS r (command,keyless_guard,flight_id,recorded_at) "
            "VALUES (?,?,'f',current_timestamp) ON CONFLICT (command) DO UPDATE SET "
            "keyless_guard=excluded.keyless_guard,not_deployed_by=NULL,not_deployed_at=NULL",
            [command, releases.SCHEMA_FOLLOW],
        )


def renamed(schema_source, *, open_gate=True, to="t_renamed"):  # noqa: F811
    """t_rename mirrored, then renamed at the source and held `renamed` by ingest."""
    source, ingest, log, backfill, apply = schema_source
    old = f"{source.schema}.t_rename"
    assert drive(backfill, old, ingest, log).status == "published"
    if open_gate:
        follow(log)
    source.execute(f"ALTER TABLE t_rename RENAME TO {to}")
    source.execute(f"INSERT INTO {to} VALUES (500,'during the hold',500)")
    held = ingest_once(ingest, log)
    assert held.held[0]["reason"] == "renamed"
    relation_id, _ = apply.registered(old)
    return old, relation_id


def deployed(apply):
    """The same store as a deployed apply Flight sees it: no table list of its own (the deploy
    never sets apply's CDC_TABLES), so every registered table is applied."""
    from dataclasses import replace

    return type(apply)(apply.con, replace(apply.config, tables=()))


def asked(apply, table):
    run = deployed(apply)
    assert run.apply_table(table, "run").status == "source_missing"
    return list(run.follow_renames)


def follow_rename(schema_source, relation_id):  # noqa: F811
    source, _, log, _, apply = schema_source
    return membership.follow_rename(log, apply, source.con, relation_id, adapter=PostgresAdapter())


@PG
def test_apply_asks_and_membership_follows_with_no_resync(stores, schema_source, monkeypatch):  # noqa: F811
    """The whole path on the store apply really writes (MotherDuck as a single md node): a
    deployed apply run asks, the cli starts follow-rename (only the Flight start is faked: the
    membership run executes here, against the same store and mirror), the real relabel renames
    the mirror table and the registry row, and apply resumes from its checkpoint under the new
    name with no resync."""
    from cdc_flight import cli

    source, ingest, log, _, apply = schema_source
    schema = source.schema
    old, relation_id = renamed(schema_source)
    new = f"{schema}.t_renamed"
    generation = apply.state(relation_id)["generation"]
    run = deployed(apply)
    assert run.apply_table(old, "run").status == "source_missing"
    assert run.follow_renames == [(relation_id, renamed_detail(schema, "t_renamed"))]
    results = []

    def run_flight(con, target, overrides):  # the membership Flight's run, in process
        assert (target, overrides["CDC_ACTION"]) == ("membership-flight", "follow-rename")
        results.append(
            membership.follow_rename(
                log,
                apply,
                source.con,
                int(overrides["CDC_RELATION_ID"]),
                adapter=PostgresAdapter(),
            )
        )
        return "r", 1

    monkeypatch.setattr(cli, "run_flight", run_flight)
    assert cli.follow_renames(_Con("membership-flight"), run, "cdc_ops", "src", "run1", 100) == 1
    (result,) = results
    assert result.status == "relabelled", result
    assert result.detail == (
        f"renamed from {old}: the mirror keeps its data and resumes from its checkpoint"
    )
    # The mirror table was renamed in the mirror database, and the registry relabelled.
    tables = {
        name
        for (name,) in apply.con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name=? AND schema_name=?",
            [apply.config.mirror_database, schema],
        ).fetchall()
    }
    assert "t_renamed" in tables and "t_rename" not in tables
    assert log.execute(
        "SELECT table_name,held_reason,former_name FROM {s}tables WHERE relation_id=?",
        [relation_id],
    ).fetchone() == ("t_renamed", None, old)
    # Asked once for this hold.
    assert deployed(apply).apply_table(new, "run").status == "caught_up"
    # Apply resumes from its checkpoint under the new name: no new generation.
    assert apply.state(relation_id)["generation"] == generation
    assert_mirror_equals_source(apply, source, new)
    # A deployed source's ingest list still names the old table: reported, never refused.
    after = ingest_once(ingest, log)
    assert after.stale == [old] and new in after.undeclared


@PG
def test_below_the_level_neither_side_follows(stores, schema_source):  # noqa: F811
    old, relation_id = renamed(schema_source, open_gate=False)
    _, _, _, _, apply = schema_source
    assert asked(apply, old) == []
    result = follow_rename(schema_source, relation_id)
    assert result.status == "refused" and result.detail == membership.FOLLOW_GATE.format(table=old)


@PG
def test_with_table_renames_hold_neither_side_follows(stores, schema_source):  # noqa: F811
    old, relation_id = renamed(schema_source)
    _, _, _, _, apply = schema_source
    apply.execute(
        "UPDATE {m}apply_state SET table_renames='hold' WHERE relation_id=?", [relation_id]
    )
    assert asked(apply, old) == []
    result = follow_rename(schema_source, relation_id)
    assert result.status == "refused" and result.detail == membership.FOLLOW_HOLD.format(table=old)


@PG
def test_a_second_rename_since_the_hold_refuses(stores, schema_source):  # noqa: F811
    source, _, log, _, apply = schema_source
    old, relation_id = renamed(schema_source)
    source.execute(
        "ALTER TABLE t_renamed RENAME TO t_renamed_again"
    )  # the hold still says t_renamed
    result = follow_rename(schema_source, relation_id)
    assert result.status == "refused"
    assert result.detail == membership.FOLLOW_MOVED_ON.format(table=old)
    assert apply.state(relation_id)["target"].endswith('"t_rename"')  # nothing moved


@PG
def test_a_table_that_isnt_renamed_refuses(stores, schema_source):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    table = f"{source.schema}.t_rename"
    assert drive(backfill, table, ingest, log).status == "published"
    follow(log)
    relation_id, _ = apply.registered(table)
    result = follow_rename(schema_source, relation_id)
    assert result.status == "refused"
    assert result.detail == membership.FOLLOW_NOT_RENAMED.format(table=table)


@PG
def test_a_name_the_mirror_holds_refuses_and_keeps_the_hold(stores, schema_source):  # noqa: F811
    source, _, log, _, apply = schema_source
    old, relation_id = renamed(schema_source)
    apply.con.execute(f"CREATE TABLE {apply.mirror}.{source.schema}.t_renamed (x int)")
    result = follow_rename(schema_source, relation_id)
    assert result.status == "refused" and "already exists in the mirror" in result.detail
    (reason,) = log.execute(
        "SELECT held_reason FROM {s}tables WHERE relation_id=?", [relation_id]
    ).fetchone()
    assert reason == "renamed"


@PG
def test_another_schema_refuses(stores, schema_source):  # noqa: F811
    source, ingest, log, backfill, apply = schema_source
    other = f"{source.schema}_other"
    source.execute(f'CREATE SCHEMA "{other}"')
    try:
        old = f"{source.schema}.t_rename"
        assert drive(backfill, old, ingest, log).status == "published"
        follow(log)
        source.execute(f'ALTER TABLE t_rename SET SCHEMA "{other}"')
        ingest_once(ingest, log)
        relation_id, _ = apply.registered(old)
        result = follow_rename(schema_source, relation_id)
        assert result.status == "refused" and "moved to another schema" in result.detail
    finally:
        source.execute(f'DROP SCHEMA "{other}" CASCADE')


@PG
def test_apply_asks_once_per_hold_and_not_with_its_own_table_list(stores, schema_source):  # noqa: F811
    from dataclasses import replace

    source, _, _, _, apply = schema_source
    old, relation_id = renamed(schema_source)
    detail = renamed_detail(source.schema, "t_renamed")
    assert asked(apply, old) == [(relation_id, detail)]
    apply.record_follow_request(relation_id, detail, "run1")
    assert asked(apply, old) == []  # already asked for this hold
    # The run it started ended busy (or failed) and the hold persists: asked again once the
    # request is FOLLOW_RETRY_MINUTES old.
    from cdc_flight.core.apply.apply_run import FOLLOW_RETRY_MINUTES

    apply.execute(
        "UPDATE {m}runs SET updated_at=current_timestamp - INTERVAL "
        f"{FOLLOW_RETRY_MINUTES + 1} MINUTE WHERE status='follow_rename_requested'"
    )
    assert asked(apply, old) == [(relation_id, detail)]
    apply.record_follow_request(relation_id, detail, "run1b")
    assert asked(apply, old) == []  # the fresh request suppresses again
    # A different hold (another name) asks again.
    apply.execute("DELETE FROM {m}runs WHERE status='follow_rename_requested'")
    apply.record_follow_request(relation_id, renamed_detail(source.schema, "x"), "run2")
    assert asked(apply, old) == [(relation_id, detail)]
    # An apply with its own table list would still name the old table: never asks.
    listed = type(apply)(apply.con, replace(apply.config, tables=(old,)))
    assert listed.apply_table(old, "run").status == "source_missing"
    assert listed.follow_renames == []


# The cli's start, and the action's inputs ------------------------------------------------


class _Con:
    def __init__(self, flight):
        self.flight, self.seen = flight, []

    def execute(self, sql, params=None):
        self.seen.append(sql)
        return self

    def fetchone(self):
        return (self.flight,) if self.flight else None


class _Apply:
    def __init__(self, asks):
        self.follow_renames, self.recorded = list(asks), []

    def record_follow_request(self, relation_id, detail, run_id):
        self.recorded.append((relation_id, detail, run_id))


def test_the_cli_starts_one_follow_rename_per_table_and_records_it(monkeypatch):
    from cdc_flight import cli

    started = []

    def run_flight(con, target, overrides):
        started.append((target, overrides))
        if overrides["CDC_RELATION_ID"] == "2":
            raise RuntimeError("start failed")
        return "r", 1

    monkeypatch.setattr(cli, "run_flight", run_flight)
    apply = _Apply([(1, "renamed to s.a"), (2, "renamed to s.b")])
    assert cli.follow_renames(_Con("fid"), apply, "cdc_ops", "src", "run9", 100) == 1
    assert started == [
        ("fid", {"CDC_ACTION": "follow-rename", "CDC_RELATION_ID": "1"}),
        ("fid", {"CDC_ACTION": "follow-rename", "CDC_RELATION_ID": "2"}),
    ]
    assert apply.recorded == [(1, "renamed to s.a", "run9")]  # a failed start asks again
    # No membership Flight, nothing to ask, or too little budget: nothing starts.
    started.clear()
    assert cli.follow_renames(_Con(None), _Apply([(1, "d")]), "cdc_ops", "src", "r", 100) == 0
    assert cli.follow_renames(_Con("fid"), _Apply([]), "cdc_ops", "src", "r", 100) == 0
    assert cli.follow_renames(_Con("fid"), _Apply([(1, "d")]), "cdc_ops", "src", "r", 1) == 0
    assert started == []


def test_follow_rename_takes_a_relation_id_and_no_dry_run_or_preview():
    from cdc_flight.core.actions.action_base import InputError, parse
    from cdc_flight.membership_flight import MEMBERSHIP

    def env(**extra):
        return {"CDC_ACTION": "follow-rename", **extra}

    inputs = parse(env(CDC_RELATION_ID="16384"), MEMBERSHIP)
    assert inputs.values == {"relation_id": 16384} and not inputs.dry_run
    assert inputs.preview_id is None and inputs.table is None
    for bad, match in [
        (env(), "CDC_RELATION_ID is required"),
        (env(CDC_RELATION_ID="0"), "relation id"),
        (env(CDC_RELATION_ID="x"), "relation id"),
        (env(CDC_RELATION_ID="1", CDC_DRY_RUN="1"), "no dry run or preview"),
        (
            env(CDC_RELATION_ID="1", CDC_PREVIEW_ID="00000000-0000-0000-0000-000000000001"),
            "no dry run",
        ),
        (env(CDC_RELATION_ID="1", CDC_TABLE="public.t"), "CDC_TABLE is not used"),
    ]:
        with pytest.raises(InputError, match=match):
            parse(bad, MEMBERSHIP)


@pytest.mark.parametrize("stores", ["local"], indirect=True)
def test_a_followed_rename_writes_its_history_row(stores, tmp_path):
    """A follow-rename run that relabelled writes the approved table_relabelled row to
    cdc_ops.schema_changes with the old name (finish's refresh hook); any other result writes
    none."""
    import uuid
    from types import SimpleNamespace

    from test_ops import ops_db as _ops_db  # noqa: F401
    from test_ops import row

    from cdc_flight import membership_flight as mf

    path = tmp_path / "cdc_ops.duckdb"
    for store in stores:
        store.con.execute(f"ATTACH IF NOT EXISTS '{path}' AS cdc_ops")
    con = stores[0].con
    owner = mf.Owner(
        "src",
        str(uuid.uuid4()),
        database=stores[0].database.strip('"'),
        mirror_database=stores[0].mirror_database.strip('"'),
    )
    inputs = SimpleNamespace(action="follow-rename", values={"relation_id": 7})
    out = dict(result="relabelled", observed={"old": "s.old", "new": "s.new"})
    assert mf.followed(con, owner, inputs, dict(out, result="refused"), "r1") is None
    assert mf.followed(con, owner, SimpleNamespace(action="add", values={}), out, "r1") is None
    mf.followed(con, owner, inputs, out, "r1")()
    (written,) = row(con, "schema_changes")
    assert {
        k: written[k] for k in ("source_id", "relation_id", "table_name", "code", "old_name")
    } == {
        "source_id": "src",
        "relation_id": 7,
        "table_name": "s.new",
        "code": "table_relabelled",
        "old_name": "s.old",
    }
    assert written["detail"] == "source table renamed from 's.old' to 's.new'"
    assert written["effect"] == "the replica table was renamed to match. No resync needed."
    assert written["column_name"] is None and written["run_id"] == "r1"
