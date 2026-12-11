"""setup's `start` (core/setup/write_actions.py): the plan, its approval, and the roll forward, against
a fake Deploy. The deploy-side steps themselves are tested with the entry."""

import pytest

from cdc_flight.core.actions.action_types import Refused
from cdc_flight.core.setup import inputs as setup_inputs
from cdc_flight.core.setup import plan_text, public, write_actions
from cdc_flight.core.setup.read_actions import Context

SHA = "a" * 64
SCRIPT_SHA = "b" * 64
DRAFT = dict(
    draft_sha256=SHA, script_sha256=SCRIPT_SHA, toml="org = 'o'\n",
    answers=dict(rls_opt_in=[["public", "shared"]]),
)  # fmt: skip
STEPS = [
    dict(command="preflight", name="cdc-shop-preflight", action="update", fields=["config"]),
    dict(command="ingest", name="cdc-shop-ingest", action="create", fields=[]),
    dict(command="table-action", name="cdc-shop-table-action", action="create", fields=[]),
]
INGEST_ON = [
    dict(command="preflight", name="cdc-shop-preflight", action="unchanged", fields=[]),
    dict(command="ingest", name="cdc-shop-ingest", action="update", fields=["schedule"]),
    dict(command="table-action", name="cdc-shop-table-action", action="unchanged", fields=[]),
]


class Deploy:
    def __init__(self, **over):
        self.calls = []
        self.second = over.pop("second", INGEST_ON)
        self.apply_results = over.pop("apply_results", ["ok", "ok"])
        self.preflight = over.pop("preflight", dict(status="ready", slot_created=True))
        self.backfill_ok = over.pop("backfill_ok", True)
        self.is_registered = over.pop("registered", True)
        self.refused = over.pop("refused", [])
        assert not over

    def plan(self, source, draft, *, disable_ingest):
        self.calls.append(("plan", disable_ingest))
        steps = STEPS if disable_ingest else self.second
        return dict(
            digest="first-digest" if disable_ingest else "ingest-digest", steps=steps, refused=self.refused,
            deploy_file="deploy file: first apply stores revision 1", ingest_cron="*/3 * * * *",
            slot="md_cdc_shop", tables=["public.orders", "public.shared"],
        )  # fmt: skip

    def apply(self, source, draft, *, expect, disable_ingest):
        self.calls.append(("apply", expect, disable_ingest))
        return dict(result=self.apply_results.pop(0))

    def run_preflight(self, source):
        self.calls.append(("preflight",))
        return self.preflight

    def registered(self, source):
        return self.is_registered

    def trigger_backfill(self, source, table):
        self.calls.append(("backfill", table))
        return self.backfill_ok

    def mark_running(self, source, progress, registered=False):
        self.calls.append(("running", progress["ingest_on"], registered))


def _ctx(deploy, monkeypatch, draft=DRAFT):
    monkeypatch.setattr(write_actions, "_draft", lambda ctx, source: dict(draft))
    return Context(con=None, run_id="r", user="owner_a", deploy=deploy)


def _inputs(**env):
    base = {"CDC_ACTION": "start", "CDC_SOURCE_ID": "shop"}
    base.update(env)
    return setup_inputs.parse(base)


def _decider():
    seen = []

    def decide(decided):
        seen.append(decided)

    return decide, seen


def test_the_dry_run_is_the_plan(monkeypatch):
    deploy = Deploy()
    ctx = _ctx(deploy, monkeypatch)
    decide, seen = _decider()
    out = write_actions.start(ctx, _inputs(CDC_DRY_RUN="1"), decide=decide, body={"check": []})
    wrapper = plan_text.wrapper_digest("first-digest", SHA, SCRIPT_SHA, "owner_a")
    assert out.full["status"] == "would" and out.full["confirm"] == wrapper
    assert seen == [dict(draft_sha256=SHA, wrapper=wrapper)]
    assert out.public == dict(
        stop="c_approval", state="waiting", code="plan_ready", next_actor="owner"
    )
    assert deploy.calls == [("plan", True)]  # a dry run changes nothing
    # The public audit result carries the confirm and the plan lines, nothing else of the plan.
    audited = public.audit_result(dict(out.full, run_id="6f1c0a52-3c1e-4b8e-9d0a-2f6a1c9b7e10"))
    assert audited["confirm"] == wrapper and any(
        x.startswith("rls: public.shared") for x in audited["plan_lines"]
    )
    assert not any("cdc-shop-" in line for line in audited["plan_lines"])


def test_the_real_run_needs_the_exact_confirm(monkeypatch):
    ctx = _ctx(Deploy(), monkeypatch)
    decide, seen = _decider()
    wrong = "c" * 64
    with pytest.raises(Refused, match="the plan changed"):
        write_actions.start(
            ctx, _inputs(CDC_PREVIEW_ID="6f1c0a52-3c1e-4b8e-9d0a-2f6a1c9b7e10", CDC_CONFIRM=wrong),
            decide=decide,
        )  # fmt: skip
    assert seen == []  # the preview isn't spent by a wrong confirmation


def _real(ctx):
    wrapper = plan_text.wrapper_digest("first-digest", SHA, SCRIPT_SHA, "owner_a")
    decide, _ = _decider()
    env = dict(CDC_PREVIEW_ID="6f1c0a52-3c1e-4b8e-9d0a-2f6a1c9b7e10", CDC_CONFIRM=wrapper)
    return write_actions.start(ctx, _inputs(**env), decide=decide)


def test_the_happy_path_rolls_forward_in_order(monkeypatch):
    deploy = Deploy()
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["status"] == "done" and out.full["code"] == "start_ok"
    assert (
        out.full["plan_digest"] == "first-digest"
        and out.full["ingest_plan_digest"] == "ingest-digest"
    )
    order = [c for c in deploy.calls if c[0] != "running"]
    assert order == [
        ("plan", True), ("apply", "first-digest", True), ("preflight",), ("plan", False),
        ("apply", "ingest-digest", False), ("backfill", "public.orders"), ("backfill", "public.shared"),
    ]  # fmt: skip
    assert out.public["stop"] == "done" and out.public["registered"] is True
    assert out.public["progress"] == dict(
        flights=["preflight", "ingest", "table_action"], slot=True, ingest_on=True,
        backfills=["public.orders", "public.shared"],
    )  # fmt: skip
    public.body({}, out.public, at="2026-12-11T00:00:00Z")  # the public body accepts it


def test_preflight_not_ready_never_turns_ingest_on(monkeypatch):
    deploy = Deploy(preflight=dict(status="refused", slot_created=False), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_preflight"
    assert ("plan", False) not in deploy.calls and not any(c[0] == "backfill" for c in deploy.calls)
    assert out.public["registered"] is False
    assert out.full["detail"].endswith("ask the agent beside this Dive to discard the setup.")
    assert "holds WAL" not in out.full["detail"]


def test_a_slot_without_ingest_warns_about_wal(monkeypatch):
    deploy = Deploy(preflight=dict(status="failed", slot_created=True), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert "The slot holds WAL on your server" in out.full["detail"]
    assert out.public["progress"]["slot"] is True and out.public["progress"]["ingest_on"] is False


def test_a_second_plan_beyond_the_ingest_schedule_stops_before_applying(monkeypatch):
    drift = [dict(INGEST_ON[0], action="update", fields=["source_code"]), INGEST_ON[1]]
    deploy = Deploy(second=drift)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_ingest"
    assert ("apply", "ingest-digest", False) not in deploy.calls
    assert out.public["progress"]["ingest_on"] is False and out.public["registered"] is True
    assert out.full["detail"].endswith('use the "Delete source" action.')
    assert "holds WAL" in out.full["detail"]


def test_a_failed_deploy_stops_first(monkeypatch):
    deploy = Deploy(apply_results=["registry_failed"], registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_deploy"
    assert not any(c[0] == "preflight" for c in deploy.calls)
    assert out.public["progress"]["flights"] == []


def test_preconditions(monkeypatch):
    decide, _ = _decider()
    ctx = _ctx(Deploy(), monkeypatch, draft=dict(DRAFT, toml=None))
    with pytest.raises(Refused, match="run check first"):
        write_actions.start(ctx, _inputs(CDC_DRY_RUN="1"), decide=decide)
    ctx = _ctx(Deploy(), monkeypatch)
    with pytest.raises(Refused, match="isn't the current one"):
        write_actions.start(ctx, _inputs(CDC_DRY_RUN="1", CDC_DRAFT_SHA256="d" * 64), decide=decide)
    with pytest.raises(Refused, match="set up already"):
        write_actions.start(ctx, _inputs(CDC_DRY_RUN="1"), decide=decide, body={"stop": "done"})
    out = write_actions.start(
        _ctx(Deploy(refused=["a Flight of that name is someone else's"]), monkeypatch),
        _inputs(CDC_DRY_RUN="1"), decide=decide,
    )  # fmt: skip
    assert out.full["status"] == "refused"


@pytest.mark.parametrize(
    "env, message",
    [
        (dict(CDC_DRY_RUN="1", CDC_CONFIRM="a" * 64), "real run only"),
        (dict(CDC_PREVIEW_ID="6f1c0a52-3c1e-4b8e-9d0a-2f6a1c9b7e10"), "confirm digest"),
        (dict(CDC_DRY_RUN="1", CDC_DRAFT_SHA256="xyz"), "CDC_DRAFT_SHA256"),
    ],
)
def test_start_inputs(env, message):
    with pytest.raises(setup_inputs.InputError, match=message):
        _inputs(**env)


def test_a_new_sources_plan_carries_the_password_warning_into_the_plan_lines():
    """The real deploy plan of setup's own deploy file (the password-only form) for a new source:
    its first create step carries the "set it before the first run" warning, and the public plan
    lines show it, naming the secret and never a value."""
    from test_deploy_flights import FakeMD

    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import origin, setup_flight
    from cdc_flight.deploy.setup_file import deploy_file_text

    answers = parse(
        dict(provider="rds", host="db.example.com", database="shop", tables=[["public", "orders"]],
             source_id="shop", region="us-east-1")
    )  # fmt: skip
    toml = deploy_file_text(
        answers, org="my-org", package=origin.version(), tables=[("public", "orders")]
    )
    md = FakeMD(org="my-org", secrets=("cdc_shop_pg",))
    planned = setup_flight.make_plan(None, md=md)(
        "shop", dict(toml=toml, ca_files={}), disable_ingest=True
    )
    assert not planned["refused"]
    warned = [w for s in planned["steps"] for w in s["warnings"]]
    assert (
        len(warned) == 1 and "read only a password from the Flights secret cdc_shop_pg" in warned[0]
    )
    lines = plan_text.plan_lines(
        steps=planned["steps"], slot=planned["slot"], ingest_cron=planned["ingest_cron"],
        backfills=[(t, None, False) for t in planned["tables"]],
    )  # fmt: skip
    assert sum("; warning: these Flights read only a password" in line for line in lines) == 1
    assert not any("db.example.com" in line for line in lines)
    assert planned["ingest_cron"] == "*/3 * * * *" and planned["tables"] == ["public.orders"]


# --- discard after a failed start --------------------------------------------------------------


def _deploy_db():
    import duckdb

    from cdc_flight.core.setup import store

    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS cdc_deploy")
    store.ensure(con)
    return con


def test_started_reads_what_start_did():
    from cdc_flight.core.setup import store

    con = _deploy_db()
    assert store.started(con, "shop") == dict(ran=False, reached_preflight=False, flights=[])
    # A refused start changed nothing.
    store.record_run(
        con, "r0", "shop", "start", False, {}, dict(status="refused", action="start"), "u"
    )
    assert store.started(con, "shop")["ran"] is False
    # A start that created two Flights (the second's id not recorded) and failed at the deploy.
    created = [
        dict(name="cdc-shop-preflight", flight_id="f1"),
        dict(name="cdc-shop-apply", flight_id=None),
    ]
    store.record_run(
        con, "r1:created", "shop", store.START_CREATED, False, {}, dict(created=created), "u"
    )
    store.record_run(
        con,
        "r1",
        "shop",
        "start",
        False,
        {},
        dict(status="failed", code="start_failed_deploy"),
        "u",
    )
    got = store.started(con, "shop")
    assert got["ran"] is True and got["reached_preflight"] is False
    assert got["flights"] == [
        dict(name="cdc-shop-apply", flight_id=None), dict(name="cdc-shop-preflight", flight_id="f1")
    ]  # fmt: skip
    # A second start that crashed with no record of its own: counted as having reached preflight.
    store.record_run(con, "r2:created", "shop", store.START_CREATED, False, {},
                     dict(created=[dict(name="cdc-shop-apply", flight_id="f2")]), "u")  # fmt: skip
    got = store.started(con, "shop")
    assert got["reached_preflight"] is True
    assert dict(name="cdc-shop-apply", flight_id="f2") in got["flights"]


class DiscardDeploy:
    def __init__(self, store_state="would drop"):
        self.calls, self.store_state = [], store_state

    def registered(self, source):
        return False

    def slot_drop_statement(self, slot):
        return f"SLOT({slot});"

    def publication_drop_statement(self, publication):
        return f"PUB({publication});"

    def heartbeat_statement(self, heartbeat, source_id, publication=None):
        return "HB;"

    def role_drop_statement(self, role):
        return f"ROLE({role});"

    def delete_flight(self, fid, name):
        self.calls.append(("delete", fid, name))
        return "deleted"

    def delete_flight_named(self, name):
        self.calls.append(("delete_named", name))
        return "deleted"

    def delete_registry(self, source):
        self.calls.append(("registry", source))
        return 3

    def drop_empty_store(self, source, *, dry_run):
        self.calls.append(("store", dry_run))
        return self.store_state if dry_run else "dropped"


def _discard(monkeypatch, *, dry_run, began, deploy=None):
    from cdc_flight.core.setup import read_actions, store

    deploy = deploy or DiscardDeploy()
    draft = dict(draft_sha256=SHA, answers={})
    monkeypatch.setattr(store, "current", lambda con, source: (dict(draft), "pf1"))
    monkeypatch.setattr(store, "started", lambda con, source: began)
    monkeypatch.setattr(
        store, "delete_source", lambda con, source: deploy.calls.append(("records",))
    )
    env = {"CDC_ACTION": "discard", "CDC_SOURCE_ID": "shop", "CDC_CONFIRM": "DISCARD shop"}
    env.update(
        {"CDC_DRY_RUN": "1"}
        if dry_run
        else {"CDC_PREVIEW_ID": "6f1c0a52-3c1e-4b8e-9d0a-2f6a1c9b7e10"}
    )
    decide, seen = _decider()
    ctx = Context(con=None, run_id="r", user="owner_a", deploy=deploy)
    return read_actions.discard(ctx, setup_inputs.parse(env), decide=decide), deploy, seen


BEGAN = dict(
    ran=True, reached_preflight=True,
    flights=[dict(name="cdc-shop-ingest", flight_id="f2"), dict(name="cdc-shop-apply", flight_id=None)],
)  # fmt: skip


def test_discard_after_a_failed_start_dry_run_says_what_it_deletes(monkeypatch):
    out, deploy, seen = _discard(monkeypatch, dry_run=True, began=BEGAN)
    assert out.full["status"] == "would"
    assert out.full["detail"] == (
        'Discarding the setup of shop deletes the Flights setup deployed for it (the "Preflight" '
        'Flight, the "Apply" Flight, the "Ingest" Flight), their run history, and its setup records '
        "in the MotherDuck database cdc_deploy, and the empty change-log schema cdc_internal.shop. "
        "No changes were captured into MotherDuck. Setup's preflight may have created the "
        "replication slot md_cdc_shop on your PostgreSQL server; if it exists, it holds WAL until a "
        "DBA drops it. Your PostgreSQL database also keeps what the setup script created. To remove "
        "it, a DBA runs: SLOT(md_cdc_shop);\nPUB(md_cdc_shop_pub);\nHB;\nROLE(cdc_shop);."
    )
    # The preview binds the exact Flights it will delete.
    assert seen[0]["started_flights"] == [
        "cdc-shop-apply=None", "cdc-shop-ingest=f2", "cdc-shop-preflight=pf1"
    ]  # fmt: skip
    assert [c for c in deploy.calls if c[0] != "store"] == []  # a dry run deletes nothing


def test_discard_after_a_failed_start_deletes_exactly_the_recorded_flights(monkeypatch):
    out, deploy, _ = _discard(monkeypatch, dry_run=False, began=BEGAN)
    assert out.full["code"] == "discard_ok" and out.clear
    assert sorted(c for c in deploy.calls if c[0].startswith("delete")) == [
        ("delete", "f2", "cdc-shop-ingest"), ("delete", "pf1", "cdc-shop-preflight"),
        ("delete_named", "cdc-shop-apply"),
    ]  # fmt: skip
    assert ("registry", "shop") in deploy.calls and ("store", False) in deploy.calls
    assert out.full["detail"].startswith(
        "The setup of shop is discarded: the Flights setup deployed for it and its setup records in "
        "cdc_deploy are deleted, and so is the empty change-log schema cdc_internal.shop. The table "
        "cdc_ops.audit keeps a record. The replication slot md_cdc_shop may still exist on your "
        "PostgreSQL server; if it does, it holds WAL until a DBA drops it. Your PostgreSQL database "
        "still has the publication md_cdc_shop_pub,"
    )


def test_discard_after_a_start_that_stopped_at_the_deploy_has_no_slot_sentence(monkeypatch):
    began = dict(BEGAN, reached_preflight=False)
    out, _, _ = _discard(monkeypatch, dry_run=True, began=began, deploy=DiscardDeploy("absent"))
    assert "replication slot" not in out.full["detail"] and "SLOT(" not in out.full["detail"]
    assert "change-log schema" not in out.full["detail"]


def test_discard_before_any_start_is_unchanged(monkeypatch):
    out, deploy, _ = _discard(
        monkeypatch, dry_run=True, began=dict(ran=False, reached_preflight=False, flights=[])
    )
    assert out.full["detail"].startswith(
        'Discarding the setup of shop deletes its "Preflight" Flight and its setup records'
    )
    assert "SLOT(" not in out.full["detail"]


def test_the_role_order_is_the_deploys():
    from cdc_flight.core.setup import read_actions
    from cdc_flight.deploy import deploy_flights

    assert read_actions.COMMAND_ORDER == tuple(deploy_flights.ORDER)


class RunCon:
    """A connection that answers start's run statements: a run number, then the statuses given,
    then the log lines."""

    def __init__(self, statuses, lines):
        self.statuses, self.lines, self.sent = list(statuses), lines, []

    def execute(self, sql, params=None):
        from cdc_flight.deploy import setup_flight

        self.sent.append(sql)
        if sql == setup_flight.RUN_FLIGHT_SQL:
            self.result = [(7,)]
        elif sql == setup_flight.RUN_STATUS_SQL:
            self.result = [(self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0],)]
        elif sql == setup_flight.RUN_LOG_SQL:
            self.result = [(line,) for line in self.lines]
        else:
            raise AssertionError(sql)
        return self

    def fetchone(self):
        return self.result[0]

    def fetchall(self):
        return self.result


@pytest.mark.parametrize("pending", [None, "PENDING", "RUN_STATUS_RUNNING", "SOMETHING_NEW"])
def test_start_waits_for_a_terminal_status(pending):
    """start's run helper reads on only at SUCCEEDED, FAILED or CANCELLED (with or without the
    RUN_STATUS_ prefix); anything else, unknown or NULL included, is still running."""
    from cdc_flight.deploy import setup_flight

    con = RunCon([pending, pending, "RUN_STATUS_SUCCEEDED"], ['{"status": "ready"}'])
    got = setup_flight._run_and_read(con, "f", {}, wait=5, poll=0, statuses=("ready",))
    assert got == {"status": "ready"}
    assert con.sent.count(setup_flight.RUN_STATUS_SQL) == 3
    still = RunCon([pending], [])
    assert setup_flight._run_and_read(
        still, "f", {}, wait=0.05, poll=0.01, statuses=("ready",)
    ) == {"status": "still_running"}
