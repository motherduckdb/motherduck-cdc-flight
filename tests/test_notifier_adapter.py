"""The notifier step's approve / compare / apply (deploy/notifier_adapter.py): the Flight in
FakeMD, cdc_ops in DuckDB, written by the deploy's own register()."""

import json

import duckdb
import pytest
from test_deploy_flights import FakeMD
from test_deploy_notifier import FILE

from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import deploy_notifier as dn
from cdc_flight.deploy import notifier_adapter as na

SECRET = "postgres://user:pw@host"


class Live(FakeMD):
    register = df.MD.register
    flight_registry = df.MD.flight_registry
    alert_settings = df.MD.alert_settings
    _has_flights = df.MD._has_flights

    def __init__(self, tmp_path):
        super().__init__(secrets=("cdc_alerts",))
        self.con = duckdb.connect()
        self.con.execute(f"ATTACH '{tmp_path / 'cdc_ops.duckdb'}' AS cdc_ops")
        self.fail, self.writes, self.databases = None, [], {"cdc_ops"}

    def _rows(self, sql, params=()):
        out = self.con.execute(sql, list(params))
        columns = [c[0] for c in out.description]
        return [dict(zip(columns, row, strict=True)) for row in out.fetchall()]

    def database_exists(self, name):
        return name in self.databases

    def _effect(self, name, call):
        if self.fail == (name, "before"):
            self.fail = None
            raise OSError(SECRET)
        out = call()
        self.writes.append(name)
        if self.fail == (name, "after"):
            self.fail = None
            raise OSError(SECRET)
        return out

    def update(self, flight_id, d, fields):
        self._effect("update", lambda: FakeMD.update(self, flight_id, d, fields))

    def create(self, d):
        assert not self.flights_, "an upgrade creates no Flight"
        FakeMD.create(self, d)

    def install_alerts_view(self, database="cdc_ops"):
        return self._effect("view", lambda: "created")


def register(md, *args, **kw):
    return md._effect("registry", lambda: df.MD.register(md, *args, **kw))


Live.register = register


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


def load(tmp_path, text=FILE):
    path = tmp_path / "notifier.toml"
    path.write_text(text)
    return dn.load(path)


@pytest.fixture
def nf(tmp_path):
    return load(tmp_path)


@pytest.fixture
def md(tmp_path, nf, capsys):
    """A notifier deployed by the release before: an older build, recorded."""
    live = Live(tmp_path)
    path = tmp_path / "notifier.toml"
    dn.main([str(path)], md=live)
    digest = capsys.readouterr().out.split("plan digest: ")[1].split()[0]
    assert dn.main([str(path), "--apply", "--expect", digest], md=live) == 0
    live.fid = next(iter(live.flights_))
    live.flights_[live.fid]["versions"][-1]["source_code"] += "# the release before\n"
    live.con.execute("UPDATE cdc_ops.main.flights SET package = 'notifier:old'")
    live.con.execute(
        "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id) "
        "VALUES ('*', 'setup', 'S')"
    )
    live.writes = []
    return live


def states(phases):
    return {p.name: p.state for p in phases}


def table(md, sql):
    return md.con.execute(sql).fetchall()


def recorded(md):
    return table(
        md,
        "SELECT command, flight_version, package FROM cdc_ops.main.flights "
        "WHERE source_id = '*' ORDER BY command",
    )


def test_approve_and_compare_only_read(md, nf):
    before = recorded(md)
    approval = na.approve(md, nf)
    assert states(na.compare(md, approval, nf)) == dict(flight="todo", registry="todo")
    assert md.writes == [] and recorded(md) == before
    json.dumps(approval.__dict__)


def test_an_apply_updates_the_flight_and_then_records_it(md, nf):
    approval = na.approve(md, nf)
    journal = Journal()
    result = na.apply(md, approval, journal, nf)
    assert md.writes == ["update", "registry", "view"] and result.alerts_view == "created"
    assert states(result.phases) == dict(flight="done", registry="done")
    assert journal.entries == [
        ("intent", "flight"),
        ("done", "flight"),
        ("intent", "registry"),
        ("done", "registry"),
    ]
    version = md.flights_[md.fid]["summary"]["current_version"]
    # The Setup Flight's row under '*' is left as it was.
    assert recorded(md) == [("notify", version, approval.package), ("setup", None, None)]
    md.writes = []
    na.apply(md, approval, Journal(), nf)
    assert md.writes == ["view"]


def test_an_unchanged_flight_still_records_a_changed_setting(md, tmp_path, nf):
    na.apply(md, na.approve(md, nf), Journal(), nf)
    muted = load(tmp_path, FILE + "muted_until = 2027-01-02T03:04:05Z\n")
    plan = na.planned(md, muted)
    assert plan.registry and plan.step.action == "update" and plan.step.changes == ()
    assert any("mirror_behind" in line for line in plan.alerts)
    md.writes = []
    result = na.apply(md, na.approve(md, muted), Journal(), muted)
    assert md.writes == ["registry", "view"]
    assert states(result.phases) == dict(flight="done", registry="done")
    again = na.planned(md, muted)
    assert not again.registry and again.step.action == "unchanged"


def test_an_owners_alert_edit_after_approval_is_not_overwritten(md, nf):
    approval = na.approve(md, nf)
    md.con.execute("UPDATE cdc_ops.main.alert_settings SET enabled = false")
    with pytest.raises(na.Stopped, match="neither as before nor as approved") as stopped:
        na.apply(md, approval, Journal(), nf)
    assert stopped.value.phases[0].name == "registry" and md.writes == []
    assert table(md, "SELECT enabled FROM cdc_ops.main.alert_settings") == [(False,)]


def roll_back(md):
    f = md.flights_[md.fid]
    f["versions"].append(dict(f["versions"][0], source_code='"""The cdc-flight notifier"""'))
    f["summary"]["current_version"] += 1


@pytest.mark.parametrize(
    "phase, change",
    [
        ("flight", roll_back),
        ("registry", roll_back),
        ("registry", lambda md: md.con.execute("DELETE FROM cdc_ops.main.alert_settings")),
    ],
    ids=["flight-edited", "flight-rolled-back", "alerts-edited"],
)
def test_what_changes_while_intent_blocks_is_seen_before_the_write(md, nf, phase, change):
    approval = na.approve(md, nf)
    journal = Journal(lambda p: change(md) if p.name == phase else None)
    with pytest.raises(na.Stopped) as stopped:
        na.apply(md, approval, journal, nf)
    assert stopped.value.phases[0].state == "conflict"
    assert md.writes == ([] if phase == "flight" else ["update"])


@pytest.mark.parametrize("write", ["update", "registry"])
@pytest.mark.parametrize("when", ["before", "after"])
def test_a_failure_around_a_write_resumes_with_each_effect_once(md, nf, write, when):
    approval = na.approve(md, nf)
    md.fail = (write, when)
    journal = Journal()
    with pytest.raises(na.Stopped) as stopped:
        na.apply(md, approval, journal, nf)
    assert stopped.value.phases[0].state == "unknown" and SECRET not in str(stopped.value)
    phase = "flight" if write == "update" else "registry"
    assert ("intent", phase) in journal.entries and ("done", phase) not in journal.entries
    result = na.apply(md, approval, Journal(), nf)
    assert states(result.phases) == dict(flight="done", registry="done")
    assert md.writes == ["update", "registry", "view"]


def test_a_registry_put_back_after_it_was_written_is_written_again(md, nf):
    approval = na.approve(md, nf)
    md.con.execute("CREATE TABLE cdc_ops.main.kept AS FROM cdc_ops.main.flights")
    na.apply(md, approval, Journal(), nf)
    md.con.execute("DELETE FROM cdc_ops.main.flights")
    md.con.execute("INSERT INTO cdc_ops.main.flights FROM cdc_ops.main.kept")
    md.writes = []
    na.apply(md, approval, Journal(), nf)
    assert md.writes == ["registry", "view"]


def edited(md, nf):
    f = md.flights_[md.fid]
    f["versions"].append(dict(f["versions"][-1], max_runtime_sec=7))
    f["summary"]["current_version"] += 1


def paused(md, nf):
    md.flights_[md.fid]["summary"]["status"] = "PAUSED"


def shared(md, nf):
    md.grants[md.fid] = 1


def gone(md, nf):
    md.secrets = ()


def recreated(md, nf):
    """Deleted and made again by hand: the same name and definition, another id."""
    md.flights_.clear()
    md.create(dn.desired(nf))
    new = next(iter(md.flights_))
    md.con.execute("UPDATE cdc_ops.main.flights SET flight_id = ? WHERE command = 'notify'", [new])


@pytest.mark.parametrize(
    "change, reason",
    [
        (edited, "neither as before nor as approved"),
        (paused, "isn't ACTIVE"),
        (shared, "shared with others"),
        (gone, "secret"),
        (recreated, "another Flight than the approved one"),
    ],
)
def test_what_changed_after_approval_is_a_conflict(md, nf, change, reason):
    approval = na.approve(md, nf)
    change(md, nf)
    with pytest.raises(na.Stopped, match=reason) as stopped:
        na.apply(md, approval, Journal(), nf)
    assert stopped.value.phases[0].state == "conflict" and md.writes == []


def test_a_file_edited_after_approval_is_a_conflict(md, tmp_path, nf):
    approval = na.approve(md, nf)
    other = load(tmp_path, FILE.replace('routes = "', 'routes = "slack:page;', 1))
    with pytest.raises(na.Stopped, match="something else than was approved"):
        na.apply(md, approval, Journal(), other)
    assert md.writes == []


def absent(md):
    md.flights_.clear()
    md.con.execute("DELETE FROM cdc_ops.main.flights")


def other_org(md):
    md.org = "someone-else"


def no_secret(md):
    md.secrets = ()


def no_database(md):
    md.databases.clear()


def not_the_notifier(md):
    md.flights_[md.fid]["versions"][-1]["source_code"] = "print()"


@pytest.mark.parametrize(
    "change, reason",
    [
        (absent, "creates none"),
        (other_org, "another organization"),
        (no_secret, "secret"),
        (no_database, "database cdc_ops is missing"),
        (not_the_notifier, "isn't a notifier build"),
        (lambda md: paused(md, None), "isn't ACTIVE"),
    ],
    ids=["absent", "org", "secret", "database", "build", "paused"],
)
def test_what_an_apply_of_the_file_would_refuse_is_not_approved(md, nf, change, reason):
    change(md)
    with pytest.raises(na.Refused, match=reason):
        na.approve(md, nf)
    assert md.writes == []


def test_another_operations_database_is_blocked(md, tmp_path):
    other = load(tmp_path, FILE.replace("[notifier]", '[notifier]\nops_database = "other"'))
    assert na.planned(md, other).step.action == "blocked"


def test_a_read_that_fails_is_unknown_with_its_type_only(md, nf, monkeypatch):
    approval = na.approve(md, nf)
    monkeypatch.setattr(md, "grantees", lambda fid: (_ for _ in ()).throw(OSError(SECRET)))
    assert na.planned(md, nf).step.action == "unknown"
    with pytest.raises(na.Stopped) as stopped:
        na.apply(md, approval, Journal(), nf)
    assert stopped.value.phases[0].state == "unknown" and SECRET not in str(stopped.value)


def test_a_journal_that_fails_stops_before_the_write(md, nf):
    def fail(phase):
        raise KeyError("journal")

    with pytest.raises(KeyError, match="journal"):
        na.apply(md, na.approve(md, nf), Journal(fail), nf)
    assert md.writes == []


def test_an_alerts_view_that_fails_is_reported_and_does_not_stop(md, nf):
    md.fail = ("view", "before")
    result = na.apply(md, na.approve(md, nf), Journal(), nf)
    assert result.alerts_view == "failed:OSError"


def test_the_row_is_to_do_while_the_flight_is(md, tmp_path, nf):
    """Only the Flight's settings change: the row and the alerts already read as a deploy of the
    old Flight would write them, but the update moves the version the row records."""
    na.apply(md, na.approve(md, nf), Journal(), nf)
    other = load(tmp_path, FILE.replace("digest_hour_utc = 7", "digest_hour_utc = 3"))
    approval = na.approve(md, other)
    assert states(na.compare(md, approval, other)) == dict(flight="todo", registry="todo")


def test_alert_settings_edited_in_the_file_after_approval_are_not_written(md, tmp_path, nf):
    approval = na.approve(md, nf)
    other = load(tmp_path, FILE.replace("threshold = 30", "threshold = 30000"))
    with pytest.raises(na.Stopped, match="alert settings aren't the approved"):
        na.apply(md, approval, Journal(), other)
    assert md.writes == []


def disable(md):
    md.flights_[md.fid]["summary"]["schedule_status"] = "DISABLED"


def schedule(md):
    return md.flights_[md.fid]["summary"]["schedule_status"]


def test_a_schedule_that_is_off_stays_off(md, nf):
    disable(md)
    plan = na.planned(md, nf)
    assert plan.schedule_off and "schedule" not in plan.step.changes
    result = na.apply(md, na.approve(md, nf), Journal(), nf)
    assert states(result.phases) == dict(flight="done", registry="done")
    assert schedule(md) == "DISABLED" and md.writes == ["update", "registry", "view"]
    again = na.planned(md, nf)
    assert again.step.action == "unchanged" and again.schedule_off and not again.registry


def test_a_schedule_turned_off_after_approval_is_a_conflict(md, nf):
    approval = na.approve(md, nf)
    disable(md)
    with pytest.raises(na.Stopped, match="neither as before nor as approved"):
        na.apply(md, approval, Journal(), nf)
    assert md.writes == [] and schedule(md) == "DISABLED"


def test_a_schedule_turned_off_after_the_update_stays_off_on_a_resume(md, nf):
    approval = na.approve(md, nf)
    md.fail = ("registry", "before")
    with pytest.raises(na.Stopped):
        na.apply(md, approval, Journal(), nf)
    disable(md)
    with pytest.raises(na.Stopped, match="neither as before nor as approved"):
        na.apply(md, approval, Journal(), nf)
    assert md.writes == ["update"] and schedule(md) == "DISABLED"


def test_a_row_naming_another_flight_than_the_one_found_blocks(md, nf):
    md.con.execute("UPDATE cdc_ops.main.flights SET flight_id = 'gone' WHERE command = 'notify'")
    assert na.planned(md, nf).step.action == "blocked"
    with pytest.raises(na.Refused, match="records another notifier Flight"):
        na.approve(md, nf)
