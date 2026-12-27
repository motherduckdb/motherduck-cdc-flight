"""The read-only inspection of the Setup and notifier Flights (deploy/inspection.py): no
write, Flight start, registration or bootstrap, and a failed read is "unknown"."""

import dataclasses
import json

import duckdb
import pytest
from test_deploy_flights import FakeMD
from test_deploy_notifier import FILE, write

from cdc_flight.core.runtime import chain
from cdc_flight.deploy import deploy_dive, inspection, setup_cli, setup_flight
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import deploy_notifier as dn

WRITES = ("create", "update", "register", "record_releases", "install_alerts_view")


class ReadOnly(FakeMD):
    """FakeMD after its fixtures are built: every write fails the test."""

    def __init__(self):
        super().__init__(secrets=("cdc_alerts",))
        self.rows, self.sources = [], []
        self.broken = set()  # reads that fail

    def _read(self, what):
        if what in self.broken:
            raise RuntimeError("boom: md:secret_host")

    def flight_registry(self, database="cdc_ops"):
        self._read("registry")
        return list(self.rows)

    def setup_sources(self, database="cdc_ops"):
        self._read("setup_sources")
        return list(self.sources)

    def flights(self, owner_only):
        self._read("flights")
        return super().flights(owner_only)

    def state(self, fid):
        self._read(fid)
        return super().state(fid)

    def freeze(self):
        def refuse(*args, **kwargs):
            pytest.fail("an inspection wrote")

        for name in WRITES:
            setattr(self, name, refuse)
        return self


def registered(source, command, flight_id):
    return dict(source_id=source, command=command, flight_id=flight_id)


def notifier_file(tmp_path):
    return dn.load(write(tmp_path, FILE))


def deployed_notifier(md, nf, owner=None):
    d = dn.desired(nf)
    fid = md.add(
        d.name,
        owner=owner,
        source_code=d.source_code,
        requirements_txt=d.requirements_txt,
        config=dict(d.config),
        flight_secret_names=list(d.secrets),
        instance_type=d.instance,
        max_runtime_sec=d.max_runtime_sec,
        metadata={"chart": d.chart},
    )
    md.flights_[fid]["summary"].update(schedule_cron=d.schedule, schedule_status="ACTIVE")
    md.rows.append(registered("*", "notify", fid))
    return fid


def source_flight(md, source, notify_id):
    fid = md.add(f"cdc-{source}-apply", config={chain.NOTIFY_KEY: notify_id})
    md.rows.append(registered(source, "apply", fid))
    return fid


def setup_deployed(md, owner=None, version="0.6.0"):
    d = setup_flight.definition(version, version)
    fid = md.add(
        d.name,
        owner=owner,
        source_code=d.source_code,
        requirements_txt=d.requirements_txt,
        config=dict(d.config),
        max_runtime_sec=d.max_runtime_sec,
        metadata={"chart": d.chart},
    )
    md.rows.append(registered("*", "setup", fid))
    return fid


def test_missing_optional_components_are_absent(tmp_path):
    md = ReadOnly().freeze()
    for found in (dn.inspect(md, notifier_file(tmp_path)), setup_cli.inspect(md)):
        assert found.state == inspection.ABSENT and found.flight_id is None
        assert found.problems == () and found.dependents == ()


@pytest.mark.parametrize("failing", ["registry", "flights"])
def test_a_failed_read_is_unknown_never_absent(tmp_path, failing):
    md = ReadOnly().freeze()
    md.broken.add(failing)
    notifier, setup = dn.inspect(md, notifier_file(tmp_path)), setup_cli.inspect(md)
    assert notifier.dependents is None  # not knowing the Flight, not knowing who uses it
    for found in (notifier, setup):
        assert found.state == inspection.UNKNOWN, found
        assert any("RuntimeError" in p for p in found.problems)
        assert "secret_host" not in repr(found)


def test_an_inaccessible_owner_is_reported_without_its_facts(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    notify = deployed_notifier(md, nf, owner="someone_else")
    setup = setup_deployed(md, owner="someone_else")
    md.freeze()
    md.broken |= {notify, setup}
    for found in (dn.inspect(md, nf), setup_cli.inspect(md)):
        assert found.state == inspection.PRESENT and found.owned is False, found
        assert "release" not in found.facts and "schedule" not in found.facts
        assert any("version" in p for p in found.problems)
        assert "someone_else" not in repr(found)


def test_the_notifier_facts_dependents_and_no_private_value(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    notify = deployed_notifier(md, nf)
    source_flight(md, "billing", notify)
    source_flight(md, "orders", "another-id")
    md.freeze()
    found = dn.inspect(md, nf)
    assert (found.state, found.flight_id, found.owned) == (inspection.PRESENT, notify, True)
    assert found.facts["matches_file"] and found.facts["recognised"]
    assert found.facts["routes"] == nf.config["CDC_ALERT_ROUTES"]
    assert found.facts["schedule"] == nf.schedule
    assert found.facts["secrets"] == (nf.secret,)
    assert found.dependents == ("billing",) and found.problems == ()
    shown = json.dumps(found.facts, default=str)
    for private in ("CDC_ALERT_EMAIL_TO", "CDC_ALERT_DIVE_URL", "smtp"):
        assert private not in shown


def test_a_renamed_file_does_not_match(tmp_path):
    md = ReadOnly()
    notify = deployed_notifier(md, notifier_file(tmp_path))
    md.freeze()
    renamed = dataclasses.replace(notifier_file(tmp_path), name="ops-notifier")
    found = dn.inspect(md, renamed)
    assert (found.state, found.flight_id) == (inspection.PRESENT, notify)
    assert not found.facts["matches_file"] and found.facts["differs"] == ("name",)


def test_a_deployed_flight_behind_an_unreadable_registry(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    notify, setup = deployed_notifier(md, nf), setup_deployed(md)
    md.freeze()
    md.broken.add("registry")
    for found, fid in ((dn.inspect(md, nf), notify), (setup_cli.inspect(md), setup)):
        assert (found.state, found.flight_id) == (inspection.PRESENT, fid)
        said = " | ".join(found.problems)
        assert "found by its name only" in said and "records" not in said


def test_grantees_are_reported(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    md.grants[deployed_notifier(md, nf)] = 2
    assert dn.inspect(md.freeze(), nf).facts["grantees"] == 2


def test_a_changed_file_and_an_unreadable_source(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    notify = deployed_notifier(md, nf)
    md.flights_[notify]["summary"]["schedule_cron"] = "*/10 * * * *"
    broken = source_flight(md, "billing", notify)
    md.freeze()
    md.broken.add(broken)
    found = dn.inspect(md, nf)
    assert not found.facts["matches_file"] and found.facts["differs"] == ("schedule",)
    assert found.dependents is None  # one source couldn't be read: not "no dependents"


def test_setup_reports_its_release_and_the_sources_it_set_up():
    md = ReadOnly()
    fid = setup_deployed(md, version="0.5.3")
    md.sources = ["billing", "orders"]
    md.freeze()
    found = setup_cli.inspect(md)
    assert (found.state, found.flight_id, found.owned) == (inspection.PRESENT, fid, True)
    assert found.facts["release"] == "0.5.3" and found.facts["setup_stub"]
    assert found.facts["visibility"] == inspection.UNKNOWN
    assert found.dependents == ("billing", "orders") and found.problems == ()


def test_an_unregistered_or_duplicated_flight_is_not_called_absent():
    md = ReadOnly()
    fid = setup_deployed(md)
    md.rows.clear()
    md.freeze()
    found = setup_cli.inspect(md)
    assert (found.state, found.flight_id) == (inspection.PRESENT, fid) and found.problems
    md.add(setup_flight.NAME)
    assert setup_cli.inspect(md).state == inspection.UNKNOWN


class Recorded:
    """A local DuckDB connection that fails anything but a SELECT."""

    def __init__(self, con):
        self.con = con

    def execute(self, statement, params=()):
        assert statement.lstrip().startswith("SELECT"), statement
        return self.con.execute(statement, params)


def test_the_motherduck_reads_only_select(tmp_path):
    with duckdb.connect() as con:
        con.execute(f"ATTACH '{tmp_path / 'ops.duckdb'}' AS cdc_ops")
        deploy_dive.create_schema(con)
        con.execute(
            "INSERT INTO cdc_ops.main.flights (source_id, command, flight_id, flight_name, "
            "package_version, written_at, schedule) "
            "VALUES ('*', 'setup', 'f1', 'cdc-setup', '0.6.0', now(), 'none')"
        )
        con.execute("INSERT INTO cdc_ops.main.setup VALUES ('shop', '{}', now(), 'x')")
        md = df.MD(Recorded(con))
        (row,) = md.flight_registry()
        assert (row["source_id"], row["command"], row["flight_id"]) == ("*", "setup", "f1")
        assert row["package_version"] == "0.6.0" and row["schedule"] == "none"
        assert md.setup_sources() == ["shop"]


def codes(problems):
    return {p.code: p.state for p in problems}


def every_problem(found, problems):
    for p in problems:
        actionable = p.state in (inspection.PROBLEM, inspection.UNCHECKED)
        assert bool(p.next_step) == bool(p.kind) == actionable, p
        for private in (found.flight_id, "someone_else", "CDC_ALERT", "cdc_alerts", "secret_host"):
            assert not private or private not in p.summary + (p.next_step or ""), p
    return codes(problems)


def test_problems_of_components_in_order(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    deployed_notifier(md, nf)
    setup_deployed(md, version="0.6.0")
    md.freeze()
    for module, found, kind in (
        (dn, dn.inspect(md, nf), "notifier"),
        (setup_cli, setup_cli.inspect(md), "setup"),
    ):
        got = every_problem(found, module.problems(found))
        assert got[f"{kind}:ok"] == inspection.OK, got


def test_problems_of_absent_unknown_and_duplicated(tmp_path):
    md = ReadOnly().freeze()
    nf = notifier_file(tmp_path)
    assert codes(dn.problems(dn.inspect(md, nf))) == {"notifier:absent": "note"}
    assert codes(setup_cli.problems(setup_cli.inspect(md))) == {"setup:absent": "note"}
    md.broken.add("flights")
    for module, found in ((dn, dn.inspect(md, nf)), (setup_cli, setup_cli.inspect(md))):
        assert "unchecked" in every_problem(found, module.problems(found)).values()
    md.broken.clear()
    md.add(setup_flight.NAME), md.add(setup_flight.NAME), md.add(nf.name), md.add(nf.name)
    assert codes(dn.problems(dn.inspect(md, nf))) == {"notifier:duplicates": "problem"}
    got = codes(setup_cli.problems(setup_cli.inspect(md)))
    assert got == {"setup:duplicates": "problem"}


def test_problems_an_owner_has_to_act_on(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    notify = deployed_notifier(md, nf, owner="someone_else")
    md.grants[notify] = 1
    setup_deployed(md, version="9.0.0")
    md.freeze()
    found = dn.inspect(md, dataclasses.replace(nf, name="ops-notifier"))
    got = every_problem(found, dn.problems(found))
    for code in ("not_owner", "grantees", "renamed"):
        assert got[f"notifier:{code}"] == inspection.PROBLEM, got
    assert "notifier:ok" not in got
    found = setup_cli.inspect(md)
    got = every_problem(found, setup_cli.problems(found, tool_version="0.6.1"))
    assert got["setup:newer_release"] == inspection.PROBLEM, got
    assert codes(setup_cli.problems(found, tool_version="9.0.1"))["setup:older_release"] == "note"


@pytest.mark.parametrize("failing", ["registry", "setup_sources", "flights", "version"])
@pytest.mark.parametrize("deployed", [True, False])
def test_a_failed_read_is_never_in_order(tmp_path, failing, deployed):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    ids = [deployed_notifier(md, nf), setup_deployed(md)] if deployed else []
    md.freeze()
    md.broken |= set(ids) if failing == "version" else {failing}
    for module, found in ((dn, dn.inspect(md, nf)), (setup_cli, setup_cli.inspect(md))):
        if not found.facts["failed_reads"]:
            continue  # this component doesn't make that read here
        got = codes(module.problems(found))
        assert inspection.UNCHECKED in got.values(), got
        assert not any(code.endswith(":ok") for code in got), got


def test_a_disabled_notifier_schedule_is_a_problem(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    fid = deployed_notifier(md, nf)
    md.flights_[fid]["summary"]["schedule_status"] = "DISABLED"
    md.freeze()
    for found in (dn.inspect(md, nf), dn.inspect(md)):
        got = codes(dn.problems(found))
        assert got["notifier:unscheduled"] == inspection.PROBLEM and "notifier:ok" not in got


def test_a_commit_built_setup_flight_is_said():
    md = ReadOnly()
    d = setup_flight.definition("a" * 40, "0.6.0")
    fid = md.add(d.name, source_code=d.source_code, config=dict(d.config))
    md.rows.append(registered("*", "setup", fid))
    found = setup_cli.inspect(md.freeze())
    assert codes(setup_cli.problems(found))["setup:commit_build"] == inspection.NOTE


def plan_setup(md, version="0.6.1", package=None):
    return setup_cli.planned(md, package or version, version)


def test_planned_setup_by_content_never_bootstrap():
    md = ReadOnly()
    fid = setup_deployed(md, version="0.6.1")
    md.freeze()
    same = plan_setup(md)
    assert (same.action, same.id) == ("unchanged", fid), same
    assert same.content and same.before["current_version"] == "1" and same.changes == ()
    newer = plan_setup(md, version="0.7.0")
    assert newer.action == "update" and "source_code" in newer.changes, newer
    assert newer.before == same.before and newer.content != same.content
    older = plan_setup(md, version="0.6.0")
    assert (older.action, older.changes) == ("blocked", ()), older
    assert "newer release" in older.reason


def test_planned_setup_blocked_and_unknown():
    md = ReadOnly().freeze()
    assert plan_setup(md).action == "blocked"  # there is none: bootstrap isn't an upgrade
    md.broken.add("flights")
    assert plan_setup(md).action == "unknown"
    md.broken.clear()
    md = ReadOnly()
    setup_deployed(md, owner="someone_else")
    assert plan_setup(md.freeze()).action == "blocked"
    md = ReadOnly()
    fid = setup_deployed(md)
    md.broken.add(fid)
    assert plan_setup(md.freeze()).action == "unknown"


def test_planned_notifier(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    assert dn.planned(md.freeze(), nf).action == "create"
    md = ReadOnly()
    fid = deployed_notifier(md, nf)
    source_flight(md, "billing", fid)
    md.freeze()
    same = dn.planned(md, nf)
    assert (same.action, same.dependents, same.id) == ("unchanged", ("billing",), fid)
    md.flights_[fid]["summary"]["schedule_cron"] = "*/10 * * * *"
    moved = dn.planned(md, nf)
    assert (moved.action, moved.changes) == ("update", ("schedule",))
    assert moved.before["fingerprint"] != same.before["fingerprint"]
    assert moved.content == same.content
    renamed = dn.planned(md, dataclasses.replace(nf, name="ops-notifier"))
    assert renamed.action == "blocked" and "another Flight" in renamed.reason
    assert "ops-notifier" not in renamed.reason


def test_planned_notifier_never_guesses(tmp_path):
    md = ReadOnly()
    nf = notifier_file(tmp_path)
    fid = deployed_notifier(md, nf)
    broken = source_flight(md, "billing", fid)
    md.grants[fid] = 1
    md.freeze()
    blocked = dn.planned(md, nf)
    assert blocked.action == "blocked" and "shared with others" in blocked.reason
    md.broken.add(broken)
    assert dn.planned(md, nf).action == "unknown"  # who it serves can't be read


def test_planned_setup_with_unreadable_dependents_is_unknown():
    md = ReadOnly()
    setup_deployed(md, version="0.6.0")
    md.freeze()
    md.broken.add("setup_sources")
    step = plan_setup(md)
    assert (step.action, step.dependents) == ("unknown", None) and step.reason


COMMIT, OTHER = "a" * 40, "b" * 40


@pytest.mark.parametrize(
    "live, target, action",
    [
        # A commit ranks just above the release of its checkout's version.
        ((COMMIT, "0.6.1"), ("0.6.1", "0.6.1"), "blocked"),
        (("0.6.1", "0.6.1"), (COMMIT, "0.6.1"), "update"),
        ((COMMIT, "0.6.1"), (OTHER, "0.6.1"), "update"),  # two commits can't be ordered
        ((COMMIT, "0.7.0"), (OTHER, "0.6.1"), "blocked"),
        ((COMMIT, "0.6.0"), ("0.6.1", "0.6.1"), "update"),
    ],
)
def test_planned_setup_orders_commits_around_releases(live, target, action):
    md = ReadOnly()
    d = setup_flight.definition(*live)
    fid = md.add(
        d.name,
        source_code=d.source_code,
        requirements_txt=d.requirements_txt,
        config=dict(d.config),
        max_runtime_sec=d.max_runtime_sec,
        metadata={"chart": d.chart},
    )
    md.rows.append(registered("*", "setup", fid))
    step = setup_cli.planned(md.freeze(), *target)
    assert step.action == action, step


def test_every_refusal_of_the_notifier_plan_has_its_own_words():
    import inspect
    import re

    said = re.findall(r'reason=\s*"([^"]+)"', inspect.getsource(dn.plan))
    assert set(said) == set(dn.PLAN_REFUSALS)
    for reason in dn.PLAN_REFUSALS.values():
        assert "--adopt" not in reason and not reason.startswith("it ")
