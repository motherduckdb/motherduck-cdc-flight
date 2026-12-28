"""The Dive step's approve / compare / apply (deploy/dive_adapter.py): the Dive and the action
Flights faked over the DuckDB holding cdc_ops, MotherDuck's two update statements applied to it."""

import dataclasses
import json
import re
import uuid

import duckdb
import pytest
from test_dive_inspect import BUNDLE, DIVE, OWNER, SHARE, ReadOnly, keys

from cdc_flight.deploy import deploy_dive, installation_file, setup_adapter
from cdc_flight.deploy import dive_adapter as da

TITLE = "CDC operations"
OLD = 'const before = "__CDC_FLIGHTS__";'
SHOP = str(uuid.uuid4())
OTHER_SHARE = "md:_share/cdc_ops/" + str(uuid.uuid4())
SECRET = "postgres://user:pw@host"
COMPONENT = installation_file.Component(mode=installation_file.MANAGED, title=TITLE, share=SHARE)
TEXT = r"'((?:[^']|'')*)'"


class Md:
    """`con` is itself: reads as ReadOnly answers them, and the Dive's two updates."""

    def __init__(self, real):
        self.real, self.con = real, self
        self.dives = [(DIVE, OWNER, "an older description", 3)]
        self.content = OLD
        self.share = SHARE
        self.flights = {SHOP: (OWNER, keys("table-action"), [])}
        self.writes, self.fail = [], None

    def execute(self, sql, params=None):
        write = re.search(r"MD_UPDATE_DIVE_(CONTENT|METADATA)\(id = '([^']+)'", sql)
        if not write:
            if "MD_LIST_DIVES" in sql and "WHERE title = '" in sql:
                return ReadOnly(self.real, [(d[0],) for d in self.dives], {}).execute(sql)
            reads = ReadOnly(
                self.real, self.dives, self.flights, content=self.content, share=self.share
            )
            return reads.execute(sql, params)
        name = write[1].lower()
        if self.fail == (name, "before"):
            self.fail = None
            raise OSError(SECRET)
        assert write[2] == self.dives[0][0]
        dive, owner, description, version = self.dives[0]
        if name == "content":
            self.content = re.search(f"content = {TEXT}", sql)[1].replace("''", "'")
            self.share = re.search(r"'url': '([^']+)'", sql)[1]
            version += 1
        else:
            description = re.search(f"description = {TEXT}", sql)[1].replace("''", "'")
        self.dives = [(dive, owner, description, version)]
        self.writes.append(name)
        if self.fail == (name, "after"):
            self.fail = None
            raise OSError(SECRET)
        return duckdb.connect().execute("SELECT 1")


class Journal:
    def __init__(self, on_intent=None):
        self.entries, self.on_intent = [], on_intent

    def intent(self, phase):
        self.entries.append(("intent", phase.name))
        if self.on_intent:
            self.on_intent(phase)

    def done(self, phase, evidence):
        json.dumps(evidence)
        self.entries.append(("done", phase.name))


@pytest.fixture
def md(tmp_path, monkeypatch):
    bundle = tmp_path / "index.tsx"
    bundle.write_text(BUNDLE)
    monkeypatch.setattr(deploy_dive, "BUNDLE", bundle)
    real = duckdb.connect()
    real.execute("ATTACH ':memory:' AS cdc_ops")
    deploy_dive.create_schema(real, "cdc_ops")
    monkeypatch.setattr(setup_adapter, "missing_schema", lambda md: ())
    register_row = "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) VALUES (?,?,?)"
    real.execute(register_row, ["shop", "table-action", SHOP])
    yield Md(real)
    real.close()


def approve(md, component=COMPONENT, **kw):
    return da.approve(md, component, OWNER, **kw)


def apply(md, approval, journal=None, component=COMPONENT, **kw):
    return da.apply(md, approval, journal or Journal(), component, OWNER, **kw)


def states(phases):
    return {p.name: p.state for p in phases}


def test_approve_and_compare_only_read(md):
    approval = approve(md)
    assert states(da.compare(md, approval, COMPONENT, OWNER)) == dict(
        content="todo", metadata="todo"
    )
    assert md.writes == []
    assert SHARE not in json.dumps(dataclasses.asdict(approval))


def test_an_apply_updates_the_content_then_the_metadata_once(md):
    approval, journal = approve(md), Journal()
    result = apply(md, approval, journal)
    assert md.writes == ["content", "metadata"]
    assert states(result.phases) == dict(content="done", metadata="done")
    assert md.content == deploy_dive.render(SHARE, owner=OWNER)
    assert md.dives[0][2] == deploy_dive.description()
    assert journal.entries == [
        ("intent", "content"),
        ("done", "content"),
        ("intent", "metadata"),
        ("done", "metadata"),
    ]
    md.writes = []
    apply(md, approval)
    assert md.writes == []


@pytest.mark.parametrize("write", ["content", "metadata"])
@pytest.mark.parametrize("when", ["before", "after"])
def test_a_failure_around_a_write_resumes_with_each_effect_once(md, write, when):
    approval, journal = approve(md), Journal()
    md.fail = (write, when)
    with pytest.raises(da.Stopped) as stopped:
        apply(md, approval, journal)
    assert stopped.value.phases[0].state == "unknown" and SECRET not in str(stopped.value)
    assert ("intent", write) in journal.entries and ("done", write) not in journal.entries
    result = apply(md, approval)
    assert states(result.phases) == dict(content="done", metadata="done")
    assert md.writes == ["content", "metadata"]


def edited_source(md):
    md.content, (dive, owner, description, version) = OLD + "// the owner's edit", md.dives[0]
    md.dives = [(dive, owner, description, version + 1)]


def resaved(md):
    """The old source saved again: a new version of what was there."""
    dive, owner, description, version = md.dives[0]
    md.dives = [(dive, owner, description, version + 2)]


def moved_share(md):
    md.share = OTHER_SHARE


def another_dive(md):
    md.dives = [(str(uuid.uuid4()), *md.dives[0][1:])]


def anothers(md):
    md.dives = [(md.dives[0][0], "eve", *md.dives[0][2:])]


def gone(md):
    md.dives = []


def granted(md):
    md.flights[SHOP] = (OWNER, keys("table-action"), [("user", "eve", "RUN")])


@pytest.mark.parametrize(
    "change, reason",
    [
        (edited_source, "neither as before"),
        (resaved, "neither as before"),
        (moved_share, "neither as before"),
        (another_dive, "another Dive than the approved"),
        (anothers, "another user's"),
        (gone, "no Dive of that title"),
        (granted, "granted RUN"),
    ],
)
def test_what_changed_after_approval_is_a_conflict(md, change, reason):
    approval = approve(md)
    change(md)
    with pytest.raises(da.Stopped, match=reason) as stopped:
        apply(md, approval)
    assert stopped.value.phases[0].state == "conflict" and md.writes == []


@pytest.mark.parametrize("phase", ["content", "metadata"])
@pytest.mark.parametrize("change", [another_dive, granted], ids=["another-dive", "granted"])
def test_what_changes_while_intent_blocks_is_seen_before_the_write(md, phase, change):
    approval = approve(md)
    journal = Journal(lambda p: change(md) if p.name == phase else None)
    with pytest.raises(da.Stopped):
        apply(md, approval, journal)
    assert md.writes == ([] if phase == "content" else ["content"])


def test_an_owners_description_after_approval_is_not_overwritten(md):
    approval = approve(md)
    md.dives = [(DIVE, OWNER, "mine", 3)]
    with pytest.raises(da.Stopped, match="description is neither") as stopped:
        apply(md, approval)
    assert stopped.value.phases[0].name == "metadata" and md.writes == []


def test_another_release_or_file_is_a_conflict(md, tmp_path, monkeypatch):
    approval = approve(md)
    other = dataclasses.replace(COMPONENT, share=OTHER_SHARE)
    with pytest.raises(da.Stopped, match="something else than was approved"):
        apply(md, approval, component=other)
    (tmp_path / "index.tsx").write_text(BUNDLE + "\n// newer")
    with pytest.raises(da.Stopped, match="something else than was approved"):
        apply(md, approval)
    assert md.writes == []


def test_a_button_is_removed_only_where_the_approval_names_it(md):
    md.content = deploy_dive.inject_flights(BUNDLE, {"legacy": {"table_action": str(uuid.uuid4())}})
    with pytest.raises(da.Refused, match="remove these action buttons"):
        approve(md)
    accepted = dataclasses.replace(COMPONENT, remove_buttons=("legacy:table-action",))
    approval = approve(md, accepted)
    with pytest.raises(da.Stopped, match="remove these action buttons"):
        apply(md, approval, component=COMPONENT)
    wider = dataclasses.replace(COMPONENT, remove_buttons=("legacy:table-action", "x:epoch"))
    with pytest.raises(da.Stopped, match="remove_buttons isn't as approved"):
        apply(md, approval, component=wider)
    apply(md, approval, component=accepted)
    assert md.writes == ["content", "metadata"]


def test_a_source_the_upgrade_moves_first_does_not_block_approval(md):
    md.flights[SHOP] = (OWNER, keys("table-action", without={"CDC_TYPES"}), [])
    with pytest.raises(da.Refused, match="other action inputs"):
        approve(md)
    approval = approve(md, upgrading={"shop": {"table-action"}})
    # ... but it must have moved by the time the Dive is written
    with pytest.raises(da.Stopped, match="other action inputs"):
        apply(md, approval)
    md.flights[SHOP] = (OWNER, keys("table-action"), [])
    apply(md, approval)
    assert md.writes == ["content", "metadata"]


def test_missing_operations_columns_stop_the_content_write(md, monkeypatch):
    approval = approve(md)
    monkeypatch.setattr(
        setup_adapter, "missing_schema", lambda md: ("cdc_ops.flights.schedule", "cdc_deploy.x")
    )
    with pytest.raises(da.Stopped, match="cdc_ops.flights.schedule") as stopped:
        apply(md, approval)
    assert "cdc_deploy" not in str(stopped.value) and md.writes == []


def test_a_title_that_now_names_a_second_dive_creates_and_updates_nothing(md):
    approval = approve(md)
    journal = Journal(lambda p: md.dives.clear())
    with pytest.raises(da.Stopped):
        apply(md, approval, journal)
    assert md.writes == []


@pytest.mark.parametrize(
    "component, kw",
    [
        (dataclasses.replace(COMPONENT, share=None), {}),
        (COMPONENT, {"database": "other"}),
    ],
    ids=["no-share", "other-database"],
)
def test_what_cannot_be_applied_is_not_approved(md, component, kw):
    with pytest.raises(da.Refused, match="no title or share|only the operations database"):
        approve(md, component, **kw)


def test_the_writes_go_through_the_guard(md):
    seen = []

    class Guarded:
        def __init__(self, con):
            self.con = con

        def execute(self, sql):
            seen.append(sql)
            return self.con.execute(sql)

    apply(md, approve(md), guard=Guarded)
    assert [s.split("MD_UPDATE_DIVE_")[1].split("(")[0] for s in seen] == ["CONTENT", "METADATA"]


def test_a_journal_that_fails_stops_before_the_write(md):
    def fail(phase):
        raise KeyError("journal")

    with pytest.raises(KeyError, match="journal"):
        apply(md, approve(md), Journal(fail))
    assert md.writes == []


def another_source(md):
    flight = str(uuid.uuid4())
    md.flights[flight] = (OWNER, keys("table-action"), [])
    md.real.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) "
        "VALUES ('billing', 'table-action', ?)",
        [flight],
    )


def test_another_action_flight_after_approval_is_a_conflict(md):
    approval = approve(md)
    another_source(md)
    with pytest.raises(da.Stopped, match="action Flights the Dive can run aren't"):
        apply(md, approval)
    assert md.writes == []


def test_the_actions_a_source_gains_in_the_same_upgrade_do_not_stop_the_dive(md):
    approval = approve(md, upgrading={"shop": {"table-action", "epoch"}})
    flight = str(uuid.uuid4())
    md.flights[flight] = (OWNER, keys("epoch"), [])
    md.real.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) "
        "VALUES ('shop', 'epoch', ?)",
        [flight],
    )
    apply(md, approval)
    assert md.writes == ["content", "metadata"]


@pytest.mark.parametrize(
    "component", [COMPONENT, dataclasses.replace(COMPONENT, remove_buttons=("legacy:epoch",))]
)
def test_an_approval_a_journal_stored_applies(md, component):
    approval = approve(md, component, upgrading={"billing": {"epoch"}})
    stored = da.Approval(**json.loads(json.dumps(dataclasses.asdict(approval))))
    apply(md, stored, component=component)
    assert md.writes == ["content", "metadata"]


def test_another_releases_description_is_a_conflict(md, monkeypatch):
    approval = approve(md)
    monkeypatch.setattr(deploy_dive, "description", lambda path=None: "newer")
    with pytest.raises(da.Stopped, match="something else than was approved"):
        apply(md, approval)
    assert md.writes == []


@pytest.mark.parametrize(
    "statements",
    [
        ["SELECT id FROM MD_CREATE_DIVE(title = 'CDC operations')"],
        [f"SELECT count(*) FROM MD_UPDATE_DIVE_{p}(id = '{uuid.uuid4()}'::UUID)" for p in "CM"],
    ],
    ids=["create", "another-dive"],
)
def test_a_statement_that_does_not_name_the_approved_dive_is_not_run(md, monkeypatch, statements):
    """The Dive renamed between the check and dive_statements()'s own lookup."""
    approval, ran = approve(md), []
    monkeypatch.setattr(deploy_dive, "dive_statements", lambda *a: statements)

    class Guarded:
        def __init__(self, con):
            self.execute = ran.append

    with pytest.raises(da.Stopped, match="no longer the approved one"):
        apply(md, approval, guard=Guarded)
    assert ran == [] and md.writes == []


def test_a_write_that_does_not_read_back_is_not_recorded_done(md):
    journal = Journal()

    class Dropped:
        def __init__(self, con):
            pass

        def execute(self, sql):
            return duckdb.connect().execute("SELECT 1")

    with pytest.raises(da.Stopped, match="doesn't show what was written") as stopped:
        apply(md, approve(md), journal, guard=Dropped)
    assert stopped.value.phases[0].state == "conflict"
    assert journal.entries == [("intent", "content")]


def test_the_right_source_over_another_share_resource_is_still_to_do(md):
    md.content, md.share = deploy_dive.render(SHARE, owner=OWNER), OTHER_SHARE
    approval = approve(md)
    assert states(da.compare(md, approval, COMPONENT, OWNER))["content"] == "todo"
    apply(md, approval)
    assert md.share == SHARE and md.writes == ["content", "metadata"]
