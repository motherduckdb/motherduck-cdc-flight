"""The Setup step's approve / compare / apply (deploy/setup_adapter.py), over a fake MotherDuck:
Flights in FakeMD, the two databases' catalogs in DuckDB."""

import dataclasses
import hashlib
import json
import re

import duckdb
import pytest
from test_deploy_flights import FakeMD

from cdc_flight.core.setup import read_actions
from cdc_flight.core.setup import store as setup_store
from cdc_flight.deploy import (
    deploy_dive,
    installation_file,
    setup_flight,
)
from cdc_flight.deploy import (
    setup_adapter as sa,
)

OLD, NEW = "0.0.1", "0.0.2"
PINNED = {
    "setup": "40f4bc030874",
    "setup_runs": "0e689b27c487",
    "setup_previews": "135f4abdd44f",
    "setup_leases": "9688d46a358d",
}
WRITE = re.compile(r"^\s*(CREATE|ALTER|DROP|DELETE|UPDATE|INSERT|ATTACH|COPY|GRANT|MD_)", re.I)
TITLE = "CDC operations"
NO_DIVE = installation_file.Component(mode=installation_file.ABSENT)
MANAGED = installation_file.Component(
    mode=installation_file.MANAGED,
    title=TITLE,
    share="md:_share/cdc_ops/00000000-0000-0000-0000-000000000000",
)


class Con:
    """DuckDB with the two databases, and MotherDuck's two listings."""

    def __init__(self, tmp_path):
        self.real = duckdb.connect()
        for name in ("cdc_ops", "cdc_deploy"):
            self.real.execute(f"ATTACH '{tmp_path / name}.duckdb' AS {name}")
        self.shares, self.dives, self.ran = {"cdc_ops"}, {TITLE}, []

    def execute(self, sql, params=()):
        self.ran.append(sql)
        if "MD_LIST_DATABASE_SHARES" in sql:
            return self.real.execute("SELECT ?", [int(params[0] in self.shares)])
        if "MD_LIST_DIVES" in sql:
            return self.real.execute("SELECT ?", [int(params[0] in self.dives)])
        return self.real.execute(sql, list(params or ()))


class Live(FakeMD):
    def __init__(self, tmp_path, fail=None):
        super().__init__()
        self.con = Con(tmp_path)
        self.databases = {"cdc_ops", "cdc_deploy"}
        self.fail, self.updates = fail, 0
        self.create(setup_flight.definition(OLD, OLD))
        (self.fid,) = self.flights_
        self.rows = [dict(source_id="*", command="setup", flight_id=self.fid)]
        deploy_dive.create_schema(self.con, "cdc_ops")
        setup_store.ensure(self.con)

    def database_exists(self, name):
        return name in self.databases

    def flight_registry(self, database="cdc_ops"):
        return self.rows if database in self.databases else []

    def setup_sources(self, database="cdc_ops"):
        return []

    def update(self, flight_id, d, fields):
        if self.fail == "before":
            self.fail = None
            raise OSError("postgres://user:pw@host")
        super().update(flight_id, d, fields)
        self.updates += 1
        if self.fail == "after":
            self.fail = None
            raise OSError("postgres://user:pw@host")


class Journal:
    def __init__(self, on_intent=None):
        self.entries, self.on_intent = [], on_intent

    def intent(self, phase):
        self.entries.append(("intent", phase.name, None))
        if self.on_intent:
            self.on_intent(phase)

    def done(self, phase, evidence):
        json.dumps(evidence)
        self.entries.append(("done", phase.name, evidence))


@pytest.fixture
def md(tmp_path, monkeypatch):
    from cdc_flight.deploy import origin, support

    for version in (OLD, NEW):
        monkeypatch.setitem(support.TIERS, version, support.DEPLOY)
    monkeypatch.setattr(origin, "version", lambda: NEW)
    return Live(tmp_path)


def approve(md, dive=MANAGED):
    return sa.approve(md, NEW, NEW, dive)


def states(phases):
    return {p.name: p.state for p in phases}


def drop_column(md, table="flights", column="logs_days"):
    md.con.real.execute(f"ALTER TABLE cdc_ops.main.{table} DROP COLUMN {column}")


def test_apply_updates_the_flight_and_makes_what_is_missing(md):
    drop_column(md)
    md.con.real.execute("DROP TABLE cdc_deploy.main.setup_leases")
    plan = sa.planned(md, NEW, NEW, MANAGED)
    assert plan.step.action == "update"
    assert plan.schema == ("cdc_deploy.setup_leases", "cdc_ops.flights.logs_days")
    approval = approve(md)
    assert states(sa.compare(md, approval, MANAGED)) == dict(flight="todo", schema="todo")
    journal = Journal()
    result = sa.apply(md, approval, journal, MANAGED)
    assert states(result.phases) == dict(flight="done", schema="done") and md.updates == 1
    assert [e[:2] for e in journal.entries] == [
        ("intent", "flight"), ("done", "flight"), ("intent", "schema"), ("done", "schema"),
    ]  # fmt: skip
    again = Journal()
    sa.apply(md, approval, again, MANAGED)
    assert md.updates == 1
    assert [e[2] for e in again.entries] == [dict(found=True)] * 2


def test_an_unchanged_flight_with_a_missing_column_is_still_an_update(md):
    sa.apply(md, approve(md), Journal(), MANAGED)
    assert sa.planned(md, NEW, NEW, MANAGED).step.action == "unchanged"
    drop_column(md)
    plan = sa.planned(md, NEW, NEW, MANAGED)
    assert plan.step.action == "update" and plan.schema == ("cdc_ops.flights.logs_days",)
    sa.apply(md, approve(md), Journal(), MANAGED)
    assert sa.missing_schema(md) == () and md.updates == 1


def test_the_preview_and_the_comparison_write_nothing(md):
    drop_column(md)
    md.con.ran.clear()
    sa.compare(md, approve(md), MANAGED)
    assert [sql for sql in md.con.ran if WRITE.match(sql)] == []
    assert md.updates == 0


def test_the_schema_phase_can_only_add(md):
    """Every statement create_schema() and ensure() can issue, on an empty catalog and on one
    with a column short."""
    for prepare in (
        lambda: [md.con.real.execute(f"DROP TABLE {t}") for t in _tables(md)],
        lambda: drop_column(md),
    ):
        prepare()
        md.con.ran.clear()
        deploy_dive.create_schema(md.con, "cdc_ops")
        setup_store.ensure(md.con)
        writes = [sql for sql in md.con.ran if not sql.lstrip().upper().startswith("SELECT")]
        assert writes
        for sql in writes:
            assert re.match(
                r"\s*(CREATE TABLE IF NOT EXISTS|ALTER TABLE \S+ ADD COLUMN IF NOT EXISTS)\b", sql
            ), sql
            assert not re.search(r"\b(DROP|DELETE|UPDATE|INSERT)\b", sql), sql
        assert sa.missing_schema(md) == ()


def _tables(md):
    return [
        f"{d}.main.{t}"
        for d, t in md.con.real.execute(
            "SELECT database_name, table_name FROM duckdb_tables()"
        ).fetchall()
    ]


def test_something_missing_that_was_not_approved_is_a_conflict(md):
    approval = approve(md)
    drop_column(md)
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, approval, Journal(), MANAGED)
    assert stopped.value.phases[0].name == "schema" and md.updates == 0


@pytest.mark.parametrize("when", ["before", "after"])
def test_a_failed_flight_update_resumes_once(md, when):
    approval = approve(md)
    md.fail = when
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, approval, Journal(), MANAGED)
    assert stopped.value.phases[0].state == "unknown" and "pw@host" not in str(stopped.value)
    sa.apply(md, approval, Journal(), MANAGED)
    assert md.updates == 1


@pytest.mark.parametrize("phase", ["flight", "schema"])
def test_what_changes_while_intent_blocks_is_seen_before_the_write(md, phase):
    drop_column(md)
    approval = approve(md)

    def change(wanted):
        if wanted.name != phase:
            return
        if phase == "flight":
            md.grants[md.fid] = 1
        else:
            drop_column(md, "flights", "logs_enabled")

    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, approval, Journal(change), MANAGED)
    assert stopped.value.phases[0].state == "conflict"
    assert md.updates == (0 if phase == "flight" else 1)


@pytest.mark.parametrize("effect", ["cdc_ops", "cdc_deploy", "row", "share", "dive"])
def test_a_missing_bootstrap_effect_is_refused_with_the_command(md, effect):
    approval = approve(md)
    if effect == "share":
        md.con.shares.clear()
    elif effect == "dive":
        md.con.dives.clear()
    elif effect == "row":
        md.rows = []
    else:
        md.databases.remove(effect)
    plan = sa.planned(md, NEW, NEW, MANAGED)
    assert plan.step.action == "blocked" and "setup bootstrap" in plan.step.reason
    with pytest.raises(sa.Refused, match="setup bootstrap"):
        approve(md)
    with pytest.raises(sa.Stopped, match="setup bootstrap"):
        sa.apply(md, approval, Journal(), MANAGED)
    assert md.updates == 0


def test_a_dive_the_file_does_not_manage_is_never_required(md):
    md.con.dives.clear()
    assert sa.planned(md, NEW, NEW, NO_DIVE).unchecked == ()
    plan = sa.planned(md, NEW, NEW, installation_file.Component())
    assert plan.step.action == "update" and "wasn't checked" in plan.unchecked[0]
    assert not [sql for sql in md.con.ran if "MD_LIST_DIVES" in sql]


def test_another_operations_database_is_blocked(md):
    assert sa.planned(md, NEW, NEW, NO_DIVE, ops_database="other").step.action == "blocked"


# ---- an upgrade starts no run: everything `setup bootstrap` does is required or made above ----


FLIGHT, USER = "11111111-1111-1111-1111-111111111111", "owner"
EFFECTS = ("cdc_ops", "cdc_deploy", "row", "share", "dive")


class Bootstrapped:
    """Records what make_bootstrap() does on an installation without the effects `missing`."""

    def __init__(self, tmp_path, missing):
        self.con = Con(tmp_path)
        deploy_dive.create_schema(self.con, "cdc_ops")
        setup_store.ensure(self.con)
        if "row" not in missing:
            self.con.execute(
                "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) "
                "VALUES ('*', 'setup', ?)",
                [FLIGHT],
            )
        self.missing, self.ran = missing, []

    def execute(self, sql, params=()):
        self.ran.append(sql)
        head = sql.lstrip().upper()
        if head.startswith("CREATE DATABASE") or head.startswith("ATTACH"):
            return self.con.real.execute("SELECT 1")
        if "MD_LIST_DATABASE_SHARES" in sql:
            return _Rows([] if "share" in self.missing else [("md:_share/x",)])
        if sql.startswith("SELECT id FROM MD_LIST_DIVES"):
            return _Rows([] if "dive" in self.missing else [("d",)])
        if "MD_LIST_DIVES" in sql:
            return _Rows([(int("dive" not in self.missing),)])
        if head.startswith("CREATE SHARE"):
            return _Rows([("md:_share/cdc_ops/00000000-0000-0000-0000-000000000000",)])
        if "MD_CREATE_DIVE" in sql or "MD_UPDATE_DIVE" in sql:
            return _Rows([])
        return self.con.real.execute(sql, list(params or ()))


class _Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None


def bootstrap(tmp_path, monkeypatch, missing):
    """As a Setup Flight runs it: with its own id and user."""
    monkeypatch.setattr(setup_flight, "_attach", lambda con, database: database not in missing)
    # the Dive's bundle is built by npm: only the statements that write it matter here
    monkeypatch.setattr(deploy_dive, "dive_source", lambda url: "export default 1")
    seen = Bootstrapped(tmp_path, missing)
    made = setup_flight.make_bootstrap(seen, USER, FLIGHT)("owner", "my-org")
    return seen.ran, made


def writes(ran):
    """Every statement that isn't a read; an MD_ function other than a listing or a getter is a
    write however it's called."""
    out = []
    for sql in ran:
        called = re.findall(r"\bMD_(\w+)\s*\(", sql, re.I)
        acts = [name for name in called if not name.upper().startswith(("LIST", "GET"))]
        if acts or not sql.lstrip().upper().startswith("SELECT"):
            out.append(sql.strip())
    return out


def schema_phase(tmp_path):
    """The statements the schema phase can issue, on empty databases."""
    tmp_path.mkdir()
    con = Con(tmp_path)
    deploy_dive.create_schema(con, "cdc_ops")
    setup_store.ensure(con)
    return set(writes(con.ran))


# What each missing effect may make a bootstrap write, beside the schema phase's statements.
EFFECT_WRITES = {
    "cdc_ops": r"(CREATE DATABASE IF NOT EXISTS|ATTACH IF NOT EXISTS)",
    "cdc_deploy": r"(CREATE DATABASE IF NOT EXISTS|ATTACH IF NOT EXISTS)",
    "row": r"(BEGIN TRANSACTION|COMMIT"
    r"|DELETE FROM \S*flights WHERE source_id = \? AND command = \?$"
    r"|INSERT INTO \S*flights \(source_id, command, flight_id, )",
    "share": r"CREATE SHARE",
    "dive": r"(SELECT|FROM|CALL)?.*\bMD_CREATE_DIVE\(",
}
# register_self() opens a transaction to look, and leaves it when the row is already right.
LOOKS = ("BEGIN TRANSACTION", "ROLLBACK")


@pytest.mark.parametrize(
    "missing",
    [(), *[(e,) for e in EFFECTS], EFFECTS],
    ids=["nothing", *EFFECTS, "everything"],
)
def test_a_bootstrap_writes_only_what_is_required_or_made(tmp_path, monkeypatch, missing):
    ran, made = bootstrap(tmp_path, monkeypatch, missing)
    allowed = schema_phase(tmp_path / "schema")
    used = set()
    for sql in writes(ran):
        if sql in allowed:
            continue
        kinds = [e for e in missing if re.match(EFFECT_WRITES[e], sql, re.S)]
        if not kinds and sql in LOOKS:
            continue
        assert kinds, f"a bootstrap effect an upgrade neither requires nor makes: {sql[:90]}"
        used.update(kinds)
    assert used == set(missing)
    made_names = {"row": "registry"}
    assert set(made["created"]) == {made_names.get(e, e) for e in missing}


def test_every_table_a_bootstrap_names_is_one_the_schema_phase_makes(tmp_path, monkeypatch):
    ran, _ = bootstrap(tmp_path, monkeypatch, EFFECTS)
    named = set()
    for sql in ran:
        found = re.match(r'\s*CREATE TABLE IF NOT EXISTS "(\w+)"\.(?:"?main"?\.)"?(\w+)', sql)
        if found:
            named.add(found.groups())
    wanted = {(d, t) for d, tables in sa._schema_wanted().items() for t in tables}
    assert named and named <= wanted


def test_the_bootstrap_action_does_nothing_but_call_it():
    calls = []

    class Deploy:
        def __getattr__(self, name):
            return lambda *a: calls.append(name) or dict(created=[])

    class Ctx:
        deploy = Deploy()

    class Inputs:
        confirm, visibility = "BOOTSTRAP my-org", "owner"

    read_actions.bootstrap(Ctx(), Inputs(), org="my-org", owns_flight=True)
    assert calls == ["bootstrap"]


def test_the_schema_phase_writes_through_the_guard(md):
    drop_column(md)
    seen = []

    class Guarded:
        def __init__(self, con):
            self.con = con

        def execute(self, sql, *args):
            seen.append(sql)
            return self.con.execute(sql, *args)

    sa.apply(md, approve(md), Journal(), MANAGED, guard=Guarded)
    assert any("ADD COLUMN" in sql for sql in seen)
    assert any("cdc_deploy" in sql and "CREATE TABLE" in sql for sql in seen)


def test_a_new_setup_table_column_needs_its_own_migration():
    """store.ensure() only creates tables: a column added to one is never added to an existing
    installation, and the schema phase would call it done. Changing a column list here means
    adding its ALTER and teaching missing_schema() the column."""
    columns = {
        table: hashlib.sha256(ddl.encode()).hexdigest()[:12]
        for table, ddl in setup_store.TABLES.items()
    }
    assert columns == PINNED


def test_the_plan_names_the_sources_whose_setup_is_not_finished(md):
    for source, stop in (("shop", "done"), ("web", "b_database"), ("erp", "c_running")):
        md.con.real.execute(
            "INSERT INTO cdc_ops.main.setup (source_id, body) VALUES (?, ?)",
            [source, json.dumps(dict(stop=stop))],
        )
    assert sa.planned(md, NEW, NEW, MANAGED).open_setups == ("erp", "web")


@pytest.mark.parametrize("nth, when", [(1, "before"), (1, "after"), (2, "before"), (2, "after")])
def test_a_schema_phase_cut_short_resumes(md, nth, when):
    """A column in cdc_ops and a setup table: two writes, cut before or after each."""
    drop_column(md)
    md.con.real.execute("DROP TABLE cdc_deploy.main.setup_leases")
    approval = approve(md)
    seen = []

    class Cuts:
        def __init__(self, con):
            self.con = con

        def execute(self, sql, *args):
            # The writes that change something here: the column, then the table.
            writes = "ADD COLUMN" in sql or "cdc_deploy" in sql and "setup_leases" in sql
            if not writes:
                return self.con.execute(sql, *args)
            seen.append(sql)
            if len(seen) == nth and when == "before":
                raise OSError("postgres://user:pw@host")
            out = self.con.execute(sql, *args)
            if len(seen) == nth:
                raise OSError("postgres://user:pw@host")
            return out

    journal = Journal()
    with pytest.raises(sa.Stopped) as stopped:
        sa.apply(md, approval, journal, MANAGED, guard=Cuts)
    assert stopped.value.phases[0].state == "unknown" and "pw@host" not in str(stopped.value)
    assert ("intent", "schema", None) in journal.entries
    assert not [e for e in journal.entries if e[:2] == ("done", "schema")]
    again = Journal()
    sa.apply(md, approval, again, MANAGED)
    assert sa.missing_schema(md) == () and md.updates == 1
    assert [e[1] for e in again.entries if e[0] == "done"] == ["flight", "schema"]


def _edited(md, **summary):
    md.flights_[md.fid]["summary"].update(summary)


def _someone_elses_edit(md):
    version = dict(md.flights_[md.fid]["versions"][-1], max_runtime_sec=7)
    md.flights_[md.fid]["versions"].append(version)
    _edited(md, current_version=md.flights_[md.fid]["summary"]["current_version"] + 1)


def _another_flight_is_recorded(md):
    md.create(setup_flight.definition(OLD, OLD))
    other = next(f for f in md.flights_ if f != md.fid)
    md.rows = [dict(source_id="*", command="setup", flight_id=other)]


@pytest.mark.parametrize(
    "change, approved, reason",
    [
        (_someone_elses_edit, {}, "neither as before nor as approved"),
        (_another_flight_is_recorded, {}, "another Flight than the approved one"),
        (None, {"content": "x" * 64}, "something else than was approved"),
        (lambda md: _edited(md, status="PAUSED"), {}, "isn't ACTIVE"),
    ],
    ids=["edited", "another-flight", "content", "not-active"],
)
def test_what_changed_after_approval_is_a_conflict(md, change, approved, reason):
    approval = dataclasses.replace(approve(md), **approved)
    if change:
        change(md)
    with pytest.raises(sa.Stopped, match=reason) as stopped:
        sa.apply(md, approval, Journal(), MANAGED)
    assert stopped.value.phases[0].state == "conflict" and md.updates == 0


def test_an_approval_a_journal_stored_applies(md):
    drop_column(md)
    stored = sa.Approval(**json.loads(json.dumps(dataclasses.asdict(approve(md)))))
    sa.apply(md, stored, Journal(), MANAGED)
    assert md.updates == 1 and sa.missing_schema(md) == ()
