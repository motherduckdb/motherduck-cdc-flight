"""The Dive inspection (deploy_dive.inspect): what the deployed Dive can run, across every
source of the status database, read without changing anything."""

import json
import re
import uuid

import duckdb
import pytest

from cdc_flight.deploy import deploy_dive

OWNER = "duckdb"  # local DuckDB's current_user
# MotherDuck's functions an inspection may call. A SELECT can start a Flight (MD_RUN_FLIGHT),
# so a statement's first word proves nothing.
READS = {
    "MD_LIST_DIVES",
    "MD_GET_DIVE",
    "MD_GET_DIVE_VERSION",
    "MD_GET_FLIGHT",
    "MD_GET_FLIGHT_VERSION",
    "MD_LIST_FLIGHT_GRANTEES",
}
DIVE = str(uuid.uuid4())
SHARE = "md:_share/cdc_ops/" + str(uuid.uuid4())
SHOP, BILLING, SETUP, OLD = (str(uuid.uuid4()) for _ in range(4))
BUNDLE = (
    f"export const REQUIRED_DATABASES = [{{path: '{deploy_dive.PLACEHOLDER}'}}];\n"
    'const INJECTED = "__CDC_FLIGHTS__";\nconst INJECTED_OWNER = "__CDC_OWNER__";'
)


class Result:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None


class ReadOnly:
    """A real DuckDB holding cdc_ops.flights, with MotherDuck's functions answered from
    fixtures. Anything but a SELECT calling only READS fails: an inspection changes nothing."""

    def __init__(self, con, dives, flights, content="", share=SHARE, fail=()):
        self.con, self.dives, self.flights = con, dives, flights
        self.content, self.share, self.fail = content, share, fail
        self.statements = []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        assert sql.lstrip().upper().startswith("SELECT "), f"not a read: {sql}"
        assert ";" not in sql, f"more than one statement: {sql}"  # DuckDB would run both
        assert set(re.findall(r"\bMD_[A-Z_]+(?=\()", sql.upper())) <= READS, f"not a read: {sql}"
        for name in self.fail:
            if name in sql:
                raise duckdb.PermissionException("no access")
        if "MD_LIST_DIVES" in sql:
            return Result(self.dives)
        if "MD_GET_DIVE_VERSION" in sql:
            return Result([("ops", self.share)])
        if "MD_GET_DIVE(" in sql:
            return Result([(self.content,)])
        if "MD_" in sql:
            flight = next((f for f in self.flights if f in sql), None)
            if "MD_GET_FLIGHT_VERSION" in sql:
                return Result([(self.flights[flight][1],)])
            if "MD_LIST_FLIGHT_GRANTEES" in sql:
                return Result(self.flights[flight][2])
            return Result([(self.flights[flight][0], 1)] if flight else [])
        return self.con.execute(sql, params or [])


def keys(command, without=(), plus=()):
    return [k for k in deploy_dive.FLIGHT_CONFIG[command] if k not in without] + list(plus)


@pytest.fixture
def ops(tmp_path, monkeypatch):
    bundle = tmp_path / "index.tsx"
    bundle.write_text(BUNDLE)
    monkeypatch.setattr(deploy_dive, "BUNDLE", bundle)
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_ops")
    con.execute(
        "CREATE TABLE cdc_ops.main.flights (source_id VARCHAR, command VARCHAR, flight_id VARCHAR)"
    )
    yield con
    con.close()


def register(con, *rows):
    for row in rows:
        con.execute("INSERT INTO cdc_ops.main.flights VALUES (?, ?, ?)", list(row))


def listed(owner=OWNER, description="d"):
    return [(DIVE, owner, description, 3)]


def inspect(con, **given):
    args = dict(title="CDC operations", database="cdc_ops", share=SHARE, expect_user=OWNER)
    return deploy_dive.inspect(con, **{**args, **given})


def test_a_mixed_dive_reports_each_sources_own_action_inputs(ops):
    """Two sources whose action contracts differ: shop on this release's inputs, billing on
    an older one. Both are reported, though a deploy would refuse at billing."""
    register(
        ops,
        ("shop", "table-action", SHOP),
        ("shop", "ingest", str(uuid.uuid4())),
        ("billing", "table-action", BILLING),
        ("*", "setup", SETUP),
        ("*", "notify", str(uuid.uuid4())),
    )
    old = keys("table-action", without={"CDC_TYPES"}, plus={"CDC_LEGACY"})
    flights = {
        SHOP: (OWNER, keys("table-action"), []),
        BILLING: (OWNER, old, [("user", "eve", "RUN"), ("user", OWNER, "RUN")]),
        SETUP: (OWNER, keys("setup"), []),
    }
    content = 'const INJECTED = "__CDC_FLIGHTS__";'
    con = ReadOnly(ops, listed(), flights, content=content)
    found = inspect(con)
    assert (found.state, found.dive_ids, found.owner, found.description) == (
        "present",
        (DIVE,),
        OWNER,
        "d",
    )
    assert (found.found_by, found.owner_matches) == ("title", True)
    assert found.share == SHARE and SHARE not in repr(found)
    assert found.live_fingerprint == deploy_dive.fingerprint(content)
    assert found.rendered_fingerprint == deploy_dive.fingerprint(
        deploy_dive.render(SHARE, owner=OWNER)
    )
    assert (found.registry, found.bundle_flights, found.dropped) == ("present", {}, ())
    # every source, and the org-wide Setup Flight; ingest and the notifier aren't actions
    assert sorted(found.sources) == ["*", "billing", "shop"]
    (shop,), (billing,), (setup,) = (found.sources[s] for s in ("shop", "billing", "*"))
    assert (shop.command, shop.mapped_by, shop.state) == ("table-action", "registry", "present")
    assert (shop.missing, shop.extra, shop.other_run_grantees) == ((), (), ())
    assert billing.missing == ("CDC_TYPES",) and billing.extra == ("CDC_LEGACY",)
    assert billing.inputs == tuple(sorted(old)) and billing.inputs != shop.inputs
    assert billing.other_run_grantees == ("user eve",)
    assert (setup.command, setup.missing, setup.extra) == ("setup", (), ())


def test_ids_injected_into_the_live_dive_are_mapped_until_a_source_registers(ops):
    register(ops, ("shop", "ingest", str(uuid.uuid4())))  # registered, no action Flight
    injected = {"shop": {"table_action": SHOP}, "legacy": {"table_action": OLD}}
    content = deploy_dive.inject_flights(BUNDLE, injected)
    flights = {OLD: (OWNER, keys("table-action"), [])}
    con = ReadOnly(ops, listed(), flights, content=content)
    found = inspect(con)
    assert found.bundle_flights == injected
    # shop's rows win over its injected id; legacy has none, so the bundle's id is what runs
    assert found.sources["shop"] == ()
    assert [(f.flight_id, f.mapped_by) for f in found.sources["legacy"]] == [(OLD, "bundle")]
    # a render without legacy's id would take its buttons away
    assert found.dropped == (("legacy", "table-action"),)
    assert inspect(con, flights=injected).dropped == ()


def test_a_dive_of_the_title_owned_by_another_is_reported_as_such(ops):
    found = inspect(ReadOnly(ops, listed(owner="eve"), {}, content=BUNDLE))
    assert (found.state, found.owner, found.owner_matches) == ("present", "eve", False)


def test_an_unreadable_flight_is_unknown_and_an_unlisted_one_absent(ops):
    register(ops, ("shop", "table-action", SHOP), ("billing", "table-action", BILLING))
    flights = {SHOP: (OWNER, keys("table-action"), [])}
    found = inspect(ReadOnly(ops, listed(), flights, content=BUNDLE))
    assert found.sources["billing"][0].state == "absent"
    for name in ("MD_GET_FLIGHT(", "MD_GET_FLIGHT_VERSION", "MD_LIST_FLIGHT_GRANTEES"):
        con = ReadOnly(ops, listed(), flights, content=BUNDLE, fail=(name,))
        (shop,) = inspect(con).sources["shop"]
        assert (shop.state, shop.owner, shop.missing) == ("unknown", None, None), name


HOSTILE = f"{SHOP}'::UUID); DROP TABLE cdc_ops.main.flights; SELECT ('x"


def test_an_id_that_isnt_a_uuid_reaches_no_statement(ops):
    """Ids come from the registry's text column and the live Dive's source, and DuckDB runs
    every statement in a string."""
    register(ops, ("shop", "table-action", HOSTILE))
    content = deploy_dive.inject_flights(BUNDLE, {"legacy": {"table_action": HOSTILE}})
    con = ReadOnly(ops, listed(), {}, content=content)
    found = inspect(con)
    assert [f.state for s in ("shop", "legacy") for f in found.sources[s]] == ["unknown"] * 2
    assert not any("DROP" in sql for sql in con.statements)
    with pytest.raises(SystemExit, match="shop.table_action: its registered id is not"):
        deploy_dive.check_flights(con, {"shop": {"table_action": HOSTILE}}, OWNER)
    assert not any("DROP" in sql for sql in con.statements)


@pytest.mark.parametrize(
    "fail, unread",
    [
        ("MD_GET_DIVE(", ("live_fingerprint", "bundle_flights", "sources", "dropped")),
        ("MD_GET_DIVE_VERSION", ("share",)),
        ("main.flights", ("sources", "dropped")),
    ],
)
def test_a_failed_read_leaves_its_fields_unknown_never_empty(ops, fail, unread):
    register(ops, ("shop", "table-action", SHOP))
    flights = {SHOP: (OWNER, keys("table-action"), [])}
    found = inspect(ReadOnly(ops, listed(), flights, content=BUNDLE, fail=(fail,)))
    assert found.state == "present"
    assert [getattr(found, name) for name in unread] == [None] * len(unread)


def test_the_dive_is_absent_ambiguous_or_unknown(ops):
    register(ops, ("shop", "table-action", SHOP))
    flights = {SHOP: (OWNER, keys("table-action"), [])}
    absent = inspect(ReadOnly(ops, [], flights))
    assert (absent.state, absent.dive_ids, absent.bundle_flights) == ("absent", (), {})
    assert absent.sources["shop"][0].state == "present"
    two = [(DIVE, OWNER, "d", 1), (str(uuid.uuid4()), OWNER, "d", 1)]
    ambiguous = inspect(ReadOnly(ops, two, flights))
    assert ambiguous.state == "ambiguous" and len(ambiguous.dive_ids) == 2
    assert ambiguous.sources is None
    assert inspect(ReadOnly(ops, [], flights, fail=("MD_LIST_DIVES",))).state == "unknown"
    # connected as someone else: that user's Dive list says nothing about the owner's
    other = ReadOnly(ops, [], flights)
    found = inspect(other, expect_user="alice")
    assert (found.state, found.user, found.sources) == ("unknown", OWNER, None)
    assert not any("MD_" in sql for sql in other.statements)


def test_a_database_that_isnt_attached_is_unknown_and_a_missing_table_absent(ops):
    con = ReadOnly(ops, [], {})
    assert inspect(con, database="elsewhere").registry == "unknown"
    ops.execute("DROP TABLE cdc_ops.main.flights")
    found = inspect(con)
    assert (found.registry, found.sources) == ("absent", {})


@pytest.mark.parametrize(
    "content",
    [
        "no mapping and no placeholder",
        # two literals that both read as a mapping: which one runs can't be told
        " ".join([json.dumps(json.dumps({"a": {"table_action": "x"}}))] * 2),
    ],
)
def test_an_unrecognised_bundle_is_unknown(content):
    assert deploy_dive.bundle_flights(content) is None


def seen(found):
    out = deploy_dive.problems(found)
    for p in out:
        assert p.code.startswith("dive:")
        assert bool(p.next_step) == bool(p.kind) == (p.state in ("problem", "unchecked")), p
        for private in (SHARE, SHOP, BILLING, OLD, "eve"):
            assert private not in p.summary + str(p.next_step), p
    return {p.code.removeprefix("dive:"): (p.state, p.kind) for p in out}


def test_problems_of_a_dive_that_matches_is_one_ok_line(ops):
    register(ops, ("shop", "table-action", SHOP))
    flights = {SHOP: (OWNER, keys("table-action"), [])}
    content = deploy_dive.render(SHARE, owner=OWNER)
    found = inspect(ReadOnly(ops, listed(), flights, content=content))
    assert seen(found) == {"ok": ("ok", None)}


def test_problems_name_each_sources_blockers(ops):
    register(
        ops,
        ("shop", "table-action", SHOP),
        ("billing", "table-action", BILLING),
        ("*", "setup", SETUP),
    )
    flights = {
        SHOP: ("eve", keys("table-action"), [("user", "eve", "RUN")]),
        BILLING: (OWNER, keys("table-action", without={"CDC_TYPES"}), []),
    }
    content = deploy_dive.inject_flights(BUNDLE, {"legacy": {"table_action": OLD}})
    found = inspect(ReadOnly(ops, listed(owner="eve"), flights, content=content))
    assert seen(found) == {
        "owner": ("problem", "decision"),
        "differs": ("note", None),
        "shop:table-action:owner": ("problem", "decision"),
        "shop:table-action:grants": ("problem", "decision"),
        "billing:table-action:inputs": ("problem", "incompatible"),
        "org:setup:absent": ("problem", "verification"),
        "legacy:table-action:absent": ("problem", "verification"),
        "dropped": ("problem", "decision"),
    }


def test_an_absent_flights_line_says_what_names_it_and_the_setup_command_runs(ops):
    register(ops, ("*", "setup", SETUP))
    content = deploy_dive.inject_flights(BUNDLE, {"legacy": {"table_action": OLD}})
    lines = {p.code: p for p in deploy_dive.problems(inspect(ReadOnly(ops, listed(), {}, content)))}
    setup, legacy = lines["dive:org:setup:absent"], lines["dive:legacy:table-action:absent"]
    assert setup.summary.startswith('cdc_ops records the "Setup" Flight')
    assert legacy.summary.startswith("the Dive's source names source legacy's")
    assert '--visibility <owner|org> --confirm "BOOTSTRAP <org>"' in setup.next_step


def test_problems_never_read_an_unknown_as_fine(ops):
    register(ops, ("shop", "table-action", SHOP))
    flights = {SHOP: (OWNER, keys("table-action"), [])}
    for fail, code in (
        ("MD_LIST_DIVES", "unreadable"),
        ("MD_GET_DIVE(", "source_unreadable"),
        ("MD_GET_DIVE_VERSION", "share_unreadable"),
        ("main.flights", "registry_unreadable"),
        ("MD_GET_FLIGHT(", "shop:table-action:unreadable"),
    ):
        found = seen(inspect(ReadOnly(ops, listed(), flights, content=BUNDLE, fail=(fail,))))
        assert found[code] == ("unchecked", "verification") and "ok" not in found, fail
    assert seen(inspect(ReadOnly(ops, [], flights)))["absent"] == ("note", None)
    two = [(DIVE, OWNER, "d", 1), (str(uuid.uuid4()), OWNER, "d", 1)]
    assert seen(inspect(ReadOnly(ops, two, flights))) == {"ambiguous": ("problem", "decision")}


def plan(con, **given):
    args = dict(title="CDC operations", database="cdc_ops", share=SHARE, expect_user=OWNER)
    step = deploy_dive.planned(con, **{**args, **given})
    for private in (SHARE, SHOP, BILLING, "eve"):
        assert private not in f"{step.reason} {step.changes}", step
    return step


def a_dive(ops, billing=None, content=None, **given):
    register(ops, ("shop", "table-action", SHOP), ("billing", "table-action", BILLING))
    flights = {
        SHOP: (OWNER, keys("table-action"), []),
        BILLING: billing or (OWNER, keys("table-action"), []),
    }
    content = content or deploy_dive.render(SHARE, owner=OWNER)
    description = given.pop("description", deploy_dive.description())
    return ReadOnly(ops, listed(description=description), flights, content=content, **given)


def test_a_planned_dive_is_unchanged_or_names_what_differs(ops):
    step = plan(a_dive(ops))
    assert (step.action, step.changes, step.id) == ("unchanged", (), DIVE)
    assert step.dependents == ("billing", "shop")
    assert set(step.before) == {
        "current_version",
        "source",
        "owner",
        "share",
        "description",
        "mappings",
        "inputs",
    }
    assert SHARE not in str(step.before)
    flights = {SHOP: (OWNER, keys("table-action"), []), BILLING: (OWNER, keys("table-action"), [])}
    old = ReadOnly(ops, listed(), flights, content=BUNDLE, share=SHARE + "x")
    step_ = plan(old)
    assert (step_.action, step_.changes) == ("update", ("source", "description", "share"))
    assert step_.content == step.content and step_.before != step.before


def test_a_planned_dive_is_blocked_by_an_older_source_unless_the_plan_upgrades_it(ops):
    older = (OWNER, keys("table-action", without={"CDC_TYPES"}), [])
    con = a_dive(ops, billing=older)
    step = plan(con)
    assert step.action == "blocked" and "source billing's table-action Flight" in step.reason
    upgraded = plan(con, upgrading={"billing": ["table-action"]})
    assert (upgraded.action, upgraded.dependents) == ("unchanged", ("billing", "shop"))
    # billing's Flights are bound by billing's own step, so its upgrade moves nothing here
    assert upgraded.before["inputs"] != step.before["inputs"]
    con.flights[BILLING] = (OWNER, keys("table-action"), [])
    assert plan(con, upgrading={"billing": ["table-action"]}).before == upgraded.before


@pytest.mark.parametrize(
    "fail",
    ["MD_LIST_DIVES", "MD_GET_DIVE(", "MD_GET_DIVE_VERSION", "main.flights", "MD_GET_FLIGHT("],
)
def test_a_planned_dive_is_unknown_when_a_read_fails(ops, fail):
    step = plan(a_dive(ops, fail=(fail,)))
    assert (step.action, step.content, step.before) == ("unknown", None, None)
    assert step.reason


def test_a_planned_dive_is_blocked_where_the_deploy_would_refuse(ops):
    con = a_dive(ops, billing=("eve", keys("table-action"), []))
    assert plan(con).action == "blocked"
    assert plan(con, share="md:_share/other/" + str(uuid.uuid4())).action == "blocked"
    con.dives = []
    absent = plan(con)
    assert (absent.action, absent.id) == ("blocked", None)
    con.dives = listed(owner="eve")
    assert "another user's" in plan(con).reason


def test_a_planned_dive_checks_the_ids_a_deploy_would_inject(ops):
    """--apply checks cdc_ops.flights' ids and, for a source without rows, the given ones."""
    other = str(uuid.uuid4())
    given = {"other": {"table_action": other}, "shop": {"table_action": OLD}}
    con = a_dive(ops)
    con.flights[other] = ("eve", keys("table-action"), [])
    step = plan(con, flights=given)
    assert step.action == "blocked" and "source other's table-action Flight" in step.reason
    # shop has rows, so its given id never runs
    assert [f.flight_id for f in inspect(con, flights=given).sources["shop"]] == [SHOP]
    con.flights[other] = (OWNER, keys("table-action"), [])
    ok = plan(con, flights=given)
    assert (ok.action, ok.changes) == ("update", ("source",))
    assert ok.dependents == ("billing", "other", "shop")
    con.flights[other] = (OWNER, keys("table-action"), [("user", "eve", "RUN")])
    changed = plan(con, flights=given)
    assert changed.action == "blocked" and changed.before["inputs"] != ok.before["inputs"]
    del con.flights[other]
    absent = deploy_dive.problems(inspect(con, flights=given))
    assert any(p.summary.startswith("the --flights file names") for p in absent)


def test_an_unread_flight_makes_the_plan_unknown_even_beside_a_blocked_one(ops):
    con = a_dive(ops, billing=("eve", keys("table-action"), []))
    execute = con.execute

    def fail_shop(sql, params=None):
        if SHOP in sql:
            raise duckdb.PermissionException("no access")
        return execute(sql, params)

    con.execute = fail_shop
    step = plan(con)
    assert (step.action, step.before) == ("unknown", None)
    assert "source shop's" in step.reason


def test_a_planned_dive_names_a_button_it_would_lose_and_blocks_until_accepted(ops):
    """A source without rows whose --flights entry omits a kind the live Dive has."""
    injected = {"legacy": {"table_action": OLD, "epoch": SHOP}}
    content = deploy_dive.inject_flights(BUNDLE, injected)
    con = ReadOnly(ops, listed(), {OLD: (OWNER, keys("table-action"), [])}, content=content)
    given = {"legacy": {"table_action": OLD}}
    step = plan(con, flights=given)
    assert step.action == "blocked"
    assert 'remove_buttons = ["legacy:epoch"]' in step.reason
    assert step.changes == ()
    accepted = plan(con, flights=given, remove_buttons=("legacy:epoch",))
    assert accepted.action == "update" and "removes the legacy:epoch button" in accepted.changes
    assert accepted.content == step.content
    assert any(
        p.code == "dive:dropped" and p.summary.endswith("legacy:epoch")
        for p in deploy_dive.problems(inspect(con, flights=given))
    )


def test_a_planned_dive_names_a_button_a_sources_upgrade_would_remove(ops):
    """e.g. [destructive] enabled = false: the upgraded source registers fewer actions."""
    con = a_dive(ops)
    kept = plan(con, upgrading={"billing": ["table-action"]})
    assert kept.action == "unchanged"
    lost = plan(con, upgrading={"billing": []})
    assert lost.action == "blocked" and "billing:table-action" in lost.reason
    accepted = plan(con, upgrading={"billing": []}, remove_buttons=["billing:table-action"])
    assert (accepted.action, accepted.changes) == (
        "update",
        ("removes the billing:table-action button",),
    )
    assert accepted.content != kept.content
