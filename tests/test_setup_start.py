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
    queue_backfills = None  # no durable queue: start runs its lanes

    def __init__(self, **over):
        self.calls = []
        self.second = over.pop("second", INGEST_ON)
        self.apply_results = over.pop("apply_results", ["ok", "ok"])
        self.preflight = over.pop("preflight", dict(status="ready", slot_created=True))
        self.backfill_ok = over.pop("backfill_ok", True)
        self.is_registered = over.pop("registered", True)
        self.refused = over.pop("refused", [])
        self.left = over.pop("left", None)  # seconds left per call, or None: no limit
        self.time_left = None if self.left is None else (lambda: self.left.pop(0))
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
        n = 1 if disable_ingest else 2
        return dict(result=self.apply_results.pop(0), deploy_file=f"written:revision {n}")

    def run_preflight(self, source, wait=None):
        self.calls.append(("preflight", wait))
        # A list: one result per run, in order.
        return self.preflight.pop(0) if isinstance(self.preflight, list) else self.preflight

    def registered(self, source):
        return self.is_registered

    def trigger_backfill(self, source, table, queue=()):
        self.calls.append(("backfill", table, tuple(queue)))
        return ("backfill-flight", len(self.calls)) if self.backfill_ok else None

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
    # The one approval covers both applies, and the plan says so.
    assert any(
        x.startswith("deploy_file: ") and x.endswith(write_actions.HELD_PLAN)
        for x in audited["plan_lines"]
    )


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
        ("plan", True), ("apply", "first-digest", True), ("preflight", None), ("plan", False),
        ("apply", "ingest-digest", False),
        # Two lanes (BACKFILLS_IN_FLIGHT), one table each: no queue.
        ("backfill", "public.orders", ()), ("backfill", "public.shared", ()),
    ]  # fmt: skip
    assert out.full["lanes"] == [["public.orders"], ["public.shared"]]
    assert out.public["stop"] == "done" and out.public["registered"] is True
    assert out.full["progress"]["flights"] == ["preflight", "ingest", "table_action"]
    # The public body carries a bool for the Flights (the Dive's model reads it so).
    body = public.body({}, out.public, at="2026-12-11T00:00:00Z")
    assert body["progress"] == dict(
        flights=True, slot=True, ingest_on=True, backfills=["public.orders", "public.shared"],
    )  # fmt: skip


def test_preflight_not_ready_never_turns_ingest_on(monkeypatch):
    deploy = Deploy(preflight=dict(status="refused", slot_created=False), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_preflight"
    assert ("plan", False) not in deploy.calls and not any(c[0] == "backfill" for c in deploy.calls)
    assert out.public["registered"] is False
    assert out.full["detail"].endswith(" To stop instead, discard the setup.")
    assert "holds WAL" not in out.full["detail"]


def test_a_slot_without_ingest_warns_about_wal(monkeypatch):
    """Before preflight registered the source, the slot may not exist: "possibly the slot" and the
    conditional WAL sentence."""
    deploy = Deploy(preflight=dict(status="failed", slot_created=True), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert " Already done: the Flights, possibly the slot md_cdc_shop." in out.full["detail"]
    assert (
        " If the slot exists, it holds WAL on your server until the ingest Flight reads it, so "
        "don't leave it long." in out.full["detail"]
    )
    assert "The slot holds WAL" not in out.full["detail"]
    assert out.public["progress"]["slot"] is True and out.public["progress"]["ingest_on"] is False


def test_a_second_plan_beyond_the_ingest_schedule_stops_before_applying(monkeypatch):
    drift = [dict(INGEST_ON[0], action="update", fields=["source_code"]), INGEST_ON[1]]
    deploy = Deploy(second=drift)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_ingest"
    assert ("apply", "ingest-digest", False) not in deploy.calls
    assert out.public["progress"]["ingest_on"] is False and out.public["registered"] is True
    assert out.full["detail"].endswith('use the "Delete source" action.')
    # registered: preflight created the slot, so the plain item and the approved WAL sentence
    assert " Already done: the Flights, the slot." in out.full["detail"]
    assert (
        " The slot holds WAL on your server until the ingest Flight reads it, so don't leave it "
        "long." in out.full["detail"]
    )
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


def test_back_to_takes_the_server_steps_number_or_id():
    for given in ("A", "2"):
        got = setup_inputs.parse(
            dict(CDC_ACTION="status", CDC_SOURCE_ID="shop", CDC_BACK_TO=given, CDC_ITEMS="slots")
        )
        assert got.back_to == "A"
    with pytest.raises(setup_inputs.InputError, match='CDC_BACK_TO must be "A" or "2"'):
        setup_inputs.parse(
            dict(CDC_ACTION="status", CDC_SOURCE_ID="shop", CDC_BACK_TO="B", CDC_ITEMS="slots")
        )


def test_a_new_sources_plan_leaves_out_the_set_it_before_the_first_run_warning():
    """The real deploy plan of setup's own deploy file (the password-only form) for a new source:
    the deploy's "set it before the first run" warning isn't in setup's plan (check already ran a
    Flight with that secret), and the plan lines never name the host."""
    from test_deploy_flights import FakeMD

    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import baked_changes, origin, setup_flight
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
    assert [w for s in planned["steps"] for w in s["warnings"]] == []
    lines = plan_text.plan_lines(
        steps=planned["steps"], slot=planned["slot"], ingest_cron=planned["ingest_cron"],
        backfills=[(t, None, False) for t in planned["tables"]],
    )  # fmt: skip
    assert not any("warning" in line or "db.example.com" in line for line in lines)
    assert planned["ingest_cron"] == "*/3 * * * *" and planned["tables"] == ["public.orders"]
    # Only that warning: a changed connection's warnings stay.
    made = baked_changes.CREATE_SPLIT_WARNING.format(name="cdc_shop_pg", key="PASSWORD")
    assert baked_changes.is_create_warning(made)
    for kept in (baked_changes.SPLIT_WARNING, baked_changes.DSN_WARNING):
        assert not baked_changes.is_create_warning(kept.format(name="cdc_shop_pg", key="PASSWORD"))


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
    def __init__(self, store_state="would drop", mirror_state="would drop"):
        self.calls, self.store_state, self.mirror_state = [], store_state, mirror_state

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

    def drop_empty_mirror(self, source, *, dry_run):
        self.calls.append(("mirror", dry_run))
        if self.mirror_state != "would drop":
            return self.mirror_state
        return "would drop" if dry_run else "dropped"


def _discard(monkeypatch, *, dry_run, began, deploy=None, keep_current=False):
    from cdc_flight.core.setup import read_actions, store

    deploy = deploy or DiscardDeploy()
    draft = dict(draft_sha256=SHA, answers={})
    if not keep_current:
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
        "in the MotherDuck database cdc_deploy, and the empty change-log schema cdc_internal.shop, "
        "and the empty MotherDuck database shop_mirror. No changes were captured into MotherDuck. Setup's preflight may have created the "
        "replication slot md_cdc_shop on your PostgreSQL server; if it exists, it holds WAL until a "
        "DBA drops it. Your PostgreSQL database also keeps what the setup script created. To remove "
        "it, a DBA runs: SLOT(md_cdc_shop);\nPUB(md_cdc_shop_pub);\nHB;\nROLE(cdc_shop);."
    )
    # The preview binds the exact Flights it will delete.
    assert seen[0]["started_flights"] == [
        "cdc-shop-apply=None", "cdc-shop-ingest=f2", "cdc-shop-preflight=pf1"
    ]  # fmt: skip
    assert [c for c in deploy.calls if c[0] not in ("store", "mirror")] == []  # deletes nothing
    assert ("mirror", True) in deploy.calls and ("mirror", False) not in deploy.calls


def test_discard_after_a_failed_start_deletes_exactly_the_recorded_flights(monkeypatch):
    out, deploy, _ = _discard(monkeypatch, dry_run=False, began=BEGAN)
    assert out.full["code"] == "discard_ok" and out.clear
    assert sorted(c for c in deploy.calls if c[0].startswith("delete")) == [
        ("delete", "f2", "cdc-shop-ingest"), ("delete", "pf1", "cdc-shop-preflight"),
        ("delete_named", "cdc-shop-apply"),
    ]  # fmt: skip
    assert ("registry", "shop") in deploy.calls and ("store", False) in deploy.calls
    assert ("mirror", False) in deploy.calls and out.full["mirror"] == "dropped"
    assert out.full["detail"].startswith(
        "The setup of shop is discarded: the Flights setup deployed for it and its setup records in "
        "cdc_deploy are deleted, and so is the empty change-log schema cdc_internal.shop, and so is "
        "the empty MotherDuck database shop_mirror. The table cdc_ops.audit keeps a record. The replication slot md_cdc_shop may still exist on your "
        "PostgreSQL server; if it does, it holds WAL until a DBA drops it. Your PostgreSQL database "
        "still has the publication md_cdc_shop_pub,"
    )


def test_discard_after_a_start_that_stopped_at_the_deploy_has_no_slot_sentence(monkeypatch):
    began = dict(BEGAN, reached_preflight=False)
    deploy = DiscardDeploy("absent", "absent")
    out, _, _ = _discard(monkeypatch, dry_run=True, began=began, deploy=deploy)
    assert "replication slot" not in out.full["detail"] and "SLOT(" not in out.full["detail"]
    assert "change-log schema" not in out.full["detail"]
    assert "_mirror" not in out.full["detail"]


@pytest.mark.parametrize("state", ["absent", "kept: not empty"])
def test_discard_keeps_a_mirror_database_with_tables_and_says_nothing(monkeypatch, state):
    deploy = DiscardDeploy(mirror_state=state)
    dry, _, _ = _discard(monkeypatch, dry_run=True, began=BEGAN, deploy=deploy)
    deploy = DiscardDeploy(mirror_state=state)
    real, _, _ = _discard(monkeypatch, dry_run=False, began=BEGAN, deploy=deploy)
    assert "_mirror" not in dry.full["detail"] and "_mirror" not in real.full["detail"]
    assert real.full["mirror"] == state


def test_discard_without_a_preflight_flight_doesnt_name_one(monkeypatch):
    """check never ran: no "Preflight" Flight to delete, so the text names none."""
    from cdc_flight.core.setup import store

    monkeypatch.setattr(store, "current", lambda con, source: (dict(draft_sha256=SHA), None))
    began = dict(ran=False, reached_preflight=False, flights=[])
    out, _, _ = _discard(monkeypatch, dry_run=True, began=began, keep_current=True)
    assert out.full["detail"] == (
        "Discarding the setup of shop deletes its setup records in the MotherDuck database "
        "cdc_deploy. No Flight was deployed for it, and nothing was captured. Your PostgreSQL "
        "database keeps what the setup script created; to remove it, a DBA runs: "
        "PUB(md_cdc_shop_pub);\nHB;\nROLE(cdc_shop);."
    )
    out, deploy, _ = _discard(monkeypatch, dry_run=False, began=began, keep_current=True)
    assert out.full["detail"].startswith(
        "The setup of shop is discarded: its setup records in cdc_deploy are deleted. The table "
        "cdc_ops.audit keeps a record. Your PostgreSQL database still has"
    )
    assert out.full["preflight_flight"] is None
    assert not [c for c in deploy.calls if c[0].startswith("delete")]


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


def test_start_records_each_flight_it_creates_before_the_registry():
    """D4: start's apply, over the deploy tests' FakeMD, records each Flight's name before creating
    it and its id after, in this run's ':created' row; discard reads them back with
    store.started, every one with its id."""
    from test_deploy_flights import FakeMD

    from cdc_flight.core.setup import store
    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import origin, setup_flight
    from cdc_flight.deploy.setup_file import deploy_file_text

    class ShopMD(FakeMD):
        def __init__(self):
            super().__init__(org="my-org", secrets=("cdc_shop_pg",))

    answers = parse(
        dict(provider="rds", host="db.example.com", database="shop", tables=[["public", "orders"]],
             source_id="shop", region="us-east-1")
    )  # fmt: skip
    toml = deploy_file_text(
        answers, org="my-org", package=origin.version(), tables=[("public", "orders")]
    )
    draft = dict(toml=toml, ca_files={})
    planned = setup_flight.make_plan(None, md=ShopMD())("shop", draft, disable_ingest=True)
    con = _deploy_db()
    applied = setup_flight.make_apply(con, "run-1", "shop", "owner", md=ShopMD())(
        "shop", draft, expect=planned["digest"], disable_ingest=True
    )
    assert applied["result"] == "ok", applied
    started = store.started(con, "shop")
    assert started["ran"] is True
    names = [f["name"] for f in started["flights"]]
    assert len(names) == len(planned["steps"]) and all(f["flight_id"] for f in started["flights"])
    assert sorted(names) == sorted(f"cdc-shop-{s['command']}" for s in planned["steps"])


@pytest.mark.parametrize("stage", ["after_initialize", "before_register", "after_register"])
def test_a_failed_first_preflight_is_discardable_and_the_source_provisions_again(
    monkeypatch, stage
):
    """D5, on a local store: the first preflight (bootstrap) fails at `stage`. Before registration
    the source isn't registered and discard's store step drops the empty schema, after which the
    same source id provisions cleanly (no "incomplete bootstrap" refusal). After registration the
    source counts as registered, so discard refuses and the store is kept."""
    from dataclasses import replace

    import duckdb
    from test_format2_protocol import config
    from test_format3_protocol import binding as binding3

    from cdc_flight.core.actions.delete_source import registered as has_source_row
    from cdc_flight.core.log import bootstrap as provisioning
    from cdc_flight.deploy import setup_flight
    from cdc_flight.sources.postgres import preflight
    from cdc_flight.sources.postgres import stream as pg_stream
    from cdc_flight.sources.postgres.adapter import PostgresAdapter
    from cdc_flight.sources.postgres.preflight import SourceInfo

    monkeypatch.setattr(pg_stream, "source_binding", lambda cfg: (binding3(), 16))

    def check(configured, **kwargs):
        if kwargs.get("rehearse"):
            return None
        return SourceInfo(("system", 1), 98765, [], 900, [], created={"slot": True})

    monkeypatch.setattr(preflight, "check", check)

    def fail(current):
        if current == stage:
            raise RuntimeError(stage)

    with duckdb.connect() as con:
        cfg = replace(config(), database="memory")
        with pytest.raises(RuntimeError, match=stage):
            provisioning.bootstrap_log(
                con, cfg, create_objects=True, fault=fail, adapter=PostgresAdapter()
            )

        def registered():
            have = con.execute(
                "SELECT 1 FROM duckdb_tables() WHERE database_name = 'memory' AND schema_name = ? "
                "AND table_name = 'source'",
                [cfg.source_id],
            ).fetchall()
            prefix = f'"memory"."{cfg.source_id}".'
            return bool(have) and has_source_row(
                lambda sql: con.execute(sql.replace("{s}", prefix))
            )

        drop = setup_flight.make_drop_empty_store(con, "memory")
        if stage == "after_register":
            assert registered() is True
            assert drop(cfg.source_id, dry_run=True) == "kept: registered"
            return
        assert registered() is False
        assert drop(cfg.source_id, dry_run=True) == "would drop"
        assert drop(cfg.source_id, dry_run=False) == "dropped"
        assert drop(cfg.source_id, dry_run=False) == "absent"
        log, _ = provisioning.bootstrap_log(
            con, cfg, create_objects=True, adapter=PostgresAdapter()
        )
        assert registered() is True and log.checkpoint() == 98765


def test_a_deploy_that_fails_at_the_registry_keeps_its_record_of_the_flights():
    """D5, the deploy's fault point: the Flights are created and read back, then the registry write
    fails. start's apply reports it (not ok), and every created Flight is in the run's record,
    so discard can delete them though no registry row names them."""
    from test_deploy_flights import FakeMD

    from cdc_flight.core.setup import store
    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import origin, setup_flight
    from cdc_flight.deploy.setup_file import deploy_file_text

    class FailingRegistry(FakeMD):
        def __init__(self):
            super().__init__(org="my-org", secrets=("cdc_shop_pg",))
            self.registry = RuntimeError("injected before the registry write")

    answers = parse(
        dict(provider="rds", host="db.example.com", database="shop", tables=[["public", "orders"]],
             source_id="shop", region="us-east-1")
    )  # fmt: skip
    toml = deploy_file_text(
        answers, org="my-org", package=origin.version(), tables=[("public", "orders")]
    )
    draft = dict(toml=toml, ca_files={})
    planned = setup_flight.make_plan(None, md=FailingRegistry())("shop", draft, disable_ingest=True)
    con = _deploy_db()
    applied = setup_flight.make_apply(con, "run-2", "shop", "owner", md=FailingRegistry())(
        "shop", draft, expect=planned["digest"], disable_ingest=True
    )
    assert applied["result"] != "ok"
    flights = store.started(con, "shop")["flights"]
    assert len(flights) == len(planned["steps"]) and all(f["flight_id"] for f in flights)


def test_start_runs_only_a_flight_it_deployed(monkeypatch):
    """A registry id is run only if MotherDuck still shows it with the deployed name and this user
    as owner (as discard's delete checks): a stale or tampered row can't make start run another
    Flight."""
    from cdc_flight.core.runtime import flight_schedules
    from cdc_flight.deploy import setup_flight

    class Con:
        def execute(self, sql, params=None):
            assert sql.startswith("SELECT flight_id FROM")
            self.row = ("f-1",)
            return self

        def fetchone(self):
            return self.row

    for shown, expect in [
        (("cdc-shop-backfill", "owner_a", "ACTIVE"), "f-1"),
        (("cdc-shop-backfill", "someone_else", "ACTIVE"), None),
        (("cdc-other-backfill", "owner_a", "ACTIVE"), None),
    ]:
        monkeypatch.setattr(flight_schedules, "_get", lambda con, fid, shown=shown: shown)
        assert setup_flight._flight_of(Con(), "shop", "backfill", "owner_a") == expect

    def gone(con, fid):
        raise RuntimeError("Flight not found")

    monkeypatch.setattr(flight_schedules, "_get", gone)
    assert setup_flight._flight_of(Con(), "shop", "backfill", "owner_a") is None


def test_the_slot_drop_touches_only_this_databases_pgoutput_slot(pg_dsn):
    """Slot names are cluster-wide: discard's guarded slot drop, run in another database, leaves a
    same-named slot alone; run in the slot's own database, it drops it."""
    import uuid

    import psycopg2
    from conftest import private_database

    from cdc_flight.sources.postgres.capture_objects import slot_drop_statement

    slot = f"md_cdc_t{uuid.uuid4().hex[:10]}"
    with (
        private_database(pg_dsn, "cdc_p0_slot_a") as dsn_a,
        private_database(pg_dsn, "cdc_p0_slot_b") as dsn_b,
    ):
        a = psycopg2.connect(dsn_a)
        a.autocommit = True
        b = psycopg2.connect(dsn_b)
        b.autocommit = True
        try:
            a.cursor().execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", [slot])
            b.cursor().execute(slot_drop_statement(slot))  # another database: kept
            cur = a.cursor()
            cur.execute("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", [slot])
            assert cur.fetchone()[0] == 1
            cur.execute(slot_drop_statement(slot))  # its own database: dropped
            cur.execute("SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s", [slot])
            assert cur.fetchone()[0] == 0
        finally:
            a.close()
            b.close()


def test_a_deploy_refusal_in_the_plan_is_a_refusal_not_an_escape():
    """The deploy's refusals are SystemExit (a missing Flights secret here): make_plan returns them
    as `refused`, so start records the run instead of escaping main's handling."""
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
    planned = setup_flight.make_plan(None, md=FakeMD(org="my-org", secrets=()))(
        "shop", dict(toml=toml, ca_files={}), disable_ingest=True
    )
    assert planned["digest"] is None and planned["steps"] == []
    assert len(planned["refused"]) == 1 and "cdc_shop_pg" in planned["refused"][0]


def _shop_setup():
    from test_deploy_flights import FakeMD

    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import origin
    from cdc_flight.deploy.setup_file import deploy_file_text

    class ShopMD(FakeMD):
        def __init__(self):
            super().__init__(org="my-org", secrets=("cdc_shop_pg",))

    answers = parse(
        dict(provider="rds", host="db.example.com", database="shop", tables=[["public", "orders"]],
             source_id="shop", region="us-east-1")
    )  # fmt: skip
    toml = deploy_file_text(
        answers, org="my-org", package=origin.version(), tables=[("public", "orders")]
    )
    return ShopMD(), dict(toml=toml, ca_files={})


def _ingest(md):
    [flight] = [f for f in md.flights_.values() if f["summary"]["flight_name"] == "cdc-shop-ingest"]
    return flight["summary"]["schedule_cron"]


def test_starts_two_applies_end_to_end_over_one_md():
    """Over ONE FakeMD: the held plan's apply creates the ingest Flight with no schedule and saves
    the held revision (its first line says what it is; exported, it plans to the same digest);
    the real file's plan is then exactly the ingest Flight's schedule update, and its apply turns
    ingest on and saves the real file as the latest revision."""
    from cdc_flight.deploy import deploy_flights, origin, setup_flight
    from cdc_flight.deploy.setup_file import HELD_MARK

    md, draft = _shop_setup()
    con = _deploy_db()
    plan = setup_flight.make_plan(None, md=md)
    apply = setup_flight.make_apply(con, "run-e2e", "shop", "owner", md=md)

    first = plan("shop", draft, disable_ingest=True)
    assert first["ingest_cron"] == "*/3 * * * *"  # plan_lines show the real cron
    # setup's file names no slot: the plan shows the one preflight creates, the Flights' default
    assert "slot" not in draft["toml"] and first["slot"] == "md_cdc_shop"
    lines = write_actions._lines(draft, first, [])
    assert (
        "slot: creates the slot md_cdc_shop, which holds WAL until the ingest Flight reads it"
        in lines
    )
    [file_line] = [x for x in lines if x.startswith("deploy_file: ")]
    assert file_line == (
        "deploy_file: deploy file: this --apply saves the deploy file as revision 1 of source "
        "shop's deploy file, in the table cdc_deploy.deploy_files" + write_actions.HELD_PLAN
    )
    assert apply("shop", draft, expect=first["digest"], disable_ingest=True)["result"] == "ok"
    assert _ingest(md) is None  # unscheduled until preflight is ready
    [held] = md.files["shop"]
    assert held.toml.startswith(HELD_MARK + "\n") and "enabled = false" in held.toml
    # The mark is the held copy's alone: once, as its first line; never in the owner's file.
    assert held.toml.count(HELD_MARK) == 1 and HELD_MARK not in draft["toml"]
    # The held revision, exported, plans to the digest the owner approved.
    exported = deploy_flights.load_source_text(held.toml, {})
    md2, _ = _shop_setup()
    assert (
        deploy_flights.run(md2, exported, origin.version(), apply=False, diff=False).summary[
            "digest"
        ]
        == first["digest"]
    )

    second = plan("shop", draft, disable_ingest=False)
    changed = [s for s in second["steps"] if s["action"] != "unchanged"]
    assert [(s["command"], s["action"], s["fields"]) for s in changed] == [
        ("ingest", "update", ["schedule"])
    ]
    assert apply("shop", draft, expect=second["digest"], disable_ingest=False)["result"] == "ok"
    assert _ingest(md) == "*/3 * * * *"
    assert [r.toml for r in md.files["shop"]] == [held.toml, draft["toml"]]


def test_a_failure_between_the_applies_leaves_the_self_describing_held_revision():
    """start fails after the held apply (preflight not ready): the latest saved revision is the
    held copy, whose first line says it isn't the owner's file; the registry rows exist (discard
    removes them). A later start's real apply saves the real file."""
    from cdc_flight.deploy import setup_flight
    from cdc_flight.deploy.setup_file import HELD_MARK

    md, draft = _shop_setup()
    con = _deploy_db()
    first = setup_flight.make_plan(None, md=md)("shop", draft, disable_ingest=True)
    setup_flight.make_apply(con, "r1", "shop", "owner", md=md)(
        "shop", draft, expect=first["digest"], disable_ingest=True
    )
    # ... preflight fails here: the exported latest revision is the held copy, and says so.
    latest = md.files["shop"][-1]
    assert latest.toml.splitlines()[0] == HELD_MARK
    assert md.registered and md.registered[-1][0] == "shop"
    # A fresh start: its held plan is unchanged, then the real apply saves the real file.
    again = setup_flight.make_plan(None, md=md)("shop", draft, disable_ingest=False)
    setup_flight.make_apply(con, "r2", "shop", "owner", md=md)(
        "shop", draft, expect=again["digest"], disable_ingest=False
    )
    assert md.files["shop"][-1].toml == draft["toml"] and _ingest(md) == "*/3 * * * *"


@pytest.mark.parametrize(
    "text, message",
    [
        ("[ingest]\nenabled = false\n", "doesn't enable the ingest Flight once"),
        ("[logs]\nenabled = true\n", "has no \\[ingest\\] section"),
        ("[ingest]\nenabled = true\n[ingest2]\n[ingest]\nenabled = true\n", "more than one"),
        (
            __import__("cdc_flight.deploy.setup_file", fromlist=["x"]).HELD_MARK
            + "\n[ingest]\nenabled = true\n",
            "already setup's held step",
        ),
    ],
)
def test_hold_ingest_is_strict(text, message):
    from cdc_flight.deploy.setup_file import SetupFileError, hold_ingest

    with pytest.raises(SetupFileError, match=message):
        hold_ingest(text)


def test_hold_ingest_touches_only_the_ingest_section():
    """Only [ingest]'s enabled changes: a [logs] or [destructive] `enabled = true` stays."""
    from cdc_flight.deploy.setup_file import HELD_MARK, hold_ingest

    text = (
        "a = 1\n[logs]\nenabled = true\n[ingest]\nenabled = true\n[destructive]\nenabled = true\n"
    )
    assert hold_ingest(text) == HELD_MARK + "\n" + text.replace(
        "[ingest]\nenabled = true", "[ingest]\nenabled = false"
    )


def test_a_hand_edited_file_whose_held_copy_differs_more_is_refused(monkeypatch):
    """Canary: if the held transform ever changed more than ingest.enabled, start refuses."""
    from cdc_flight.deploy import setup_file, setup_flight

    md, draft = _shop_setup()
    monkeypatch.setattr(
        setup_file, "hold_ingest",
        lambda toml: toml.replace("enabled = true", "enabled = false"),  # also turns [destructive] off
    )  # fmt: skip
    with pytest.raises(Refused, match="differs from the draft's beyond the ingest Flight"):
        setup_flight.make_plan(None, md=md)("shop", draft, disable_ingest=True)


def test_preflight_waits_only_for_the_runs_time_left(monkeypatch):
    """The preflight wait is the run's time left minus what the rest of start needs."""
    deploy = Deploy(left=[400, 400, 400, 400])
    _real(_ctx(deploy, monkeypatch))
    assert ("preflight", 400 - write_actions.RESERVE_S) in deploy.calls


def test_no_time_left_for_preflight_stops_with_a_recorded_failure(monkeypatch):
    deploy = Deploy(left=[write_actions.RESERVE_S + 10], registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_preflight" and out.public["state"] == "failed"
    assert not any(c[0] == "preflight" for c in deploy.calls)
    assert "no time left to wait for preflight" in out.full["detail"]


def test_preflight_still_running_says_it_may_still_finish(monkeypatch):
    deploy = Deploy(preflight=dict(status="still_running", slot_created=True), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert (
        "preflight was still running when this run's wait ended; it may still finish"
        in (out.full["detail"])
    )


def test_a_failure_between_the_applies_names_the_held_revision(monkeypatch):
    deploy = Deploy(preflight=dict(status="failed", slot_created=True), registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["held_revision"] == "1"
    assert write_actions.HELD_NOTE.format(n="1") in out.full["detail"]
    # Once the ingest Flight is on, the real file is the latest revision: no note.
    on = Deploy(apply_results=["ok", "ok"], backfill_ok=False)
    assert "held step" not in _real(_ctx(on, monkeypatch)).full["detail"]


def test_a_failed_deploy_with_nothing_done_leaves_out_already_done(monkeypatch):
    deploy = Deploy(apply_results=["failed"], registered=False)
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["detail"].startswith("Setup stopped at the deploy: the deploy ended failed. ")
    assert "Already done" not in out.full["detail"] and "nothing" not in out.full["detail"]


def test_preflight_wait_never_exceeds_its_budget(monkeypatch):
    from cdc_flight.deploy import setup_flight

    seen = []
    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: "f")
    monkeypatch.setattr(
        setup_flight,
        "_run_and_read",
        lambda con, f, c, *, wait, poll, statuses: seen.append(wait) or {},
    )
    run = setup_flight.make_run_preflight(None, "owner", wait=300)
    run("shop")
    run("shop", wait=1000)
    run("shop", wait=90)
    assert seen == [300, 300, 90]


def test_the_held_text_passes_the_deploys_own_credential_scan(monkeypatch):
    """The held text (HELD_MARK line included) is what's loaded, so the deploy's raw-line
    credential scan runs on it: a scan hit in the held text refuses the plan."""
    from cdc_flight.deploy import deploy_flights, setup_file, setup_flight

    md, draft = _shop_setup()
    scanned = []
    real_scan = deploy_flights.scan_text
    monkeypatch.setattr(
        deploy_flights, "scan_text", lambda t, e=(): scanned.append(t) or real_scan(t, e)
    )
    setup_flight.make_plan(None, md=md)("shop", draft, disable_ingest=True)
    assert any(t.startswith(setup_file.HELD_MARK) for t in scanned)


# ---- status's fail-safe for start's backfills ---------------------------------------------------


def _done_body(code="start_ok", unconfirmed=()):
    from cdc_flight.core.setup import public

    update = dict(
        stop="done", state="ok", code=code, next_actor="owner", registered=True,
        progress=dict(flights=True, slot=True, ingest_on=True, backfills=["public.orders", "public.shared"]),
        unconfirmed=list(unconfirmed),
    )  # fmt: skip
    return public.body({}, update, at="2026-12-11 00:00:00+00")


class StatusDeploy:
    def __init__(self, answer):
        self.answer, self.asked = answer, []

    def backfills_unconfirmed(self, source, lanes, *, since):
        self.asked.append((source, tuple(tuple(lane) for lane in lanes), since))
        return self.answer


def _status(deploy, body):
    from cdc_flight.core.setup import read_actions

    ctx = Context(con=None, run_id="r", user="owner_a", deploy=read_actions.Deploy(**{
        "backfills_unconfirmed": deploy.backfills_unconfirmed,
    }))  # fmt: skip
    inputs = setup_inputs.parse({"CDC_ACTION": "status", "CDC_SOURCE_ID": "shop"})
    return read_actions.status(ctx, inputs, rows={"shop": body})


def test_status_flags_a_backfill_that_never_started():
    from cdc_flight.core.setup import public, read_actions

    deploy = StatusDeploy(["public.shared"])
    out = _status(deploy, _done_body())
    # The lanes status rebuilds from progress.backfills (plan order).
    assert deploy.asked == [
        ("shop", (("public.orders",), ("public.shared",)), "2026-12-11 00:00:00+00")
    ]
    assert (
        out.full["code"] == "backfill_unconfirmed" and out.public["code"] == "backfill_unconfirmed"
    )
    assert out.public["unconfirmed"] == ["public.shared"]
    assert out.full["detail"] == read_actions.BACKFILL_UNCONFIRMED.format(table="public.shared")
    assert public.body(_done_body(), out.public, at="x")["unconfirmed"] == ["public.shared"]


def test_status_waits_30_minutes_and_says_nothing_when_all_started():
    assert _status(StatusDeploy(None), _done_body()).public is None  # under 30 minutes
    assert _status(StatusDeploy([]), _done_body()).public is None  # all started


def test_status_clears_the_flag_once_every_backfill_started():
    deploy = StatusDeploy([])
    out = _status(deploy, _done_body("backfill_unconfirmed", ["public.shared"]))
    assert deploy.asked[0][2] is None  # no age check once flagged
    assert out.public == dict(code="start_ok", unconfirmed=[]) and out.full["code"] == "start_ok"


def _ops_store():
    """A local DuckDB with cdc_ops built from ops_schema's real DDL (a renamed column fails here)."""
    import duckdb

    from cdc_flight import ops_schema
    from cdc_flight.deploy import setup_flight

    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {setup_flight.OPS}")
    for name, cols in {**ops_schema.APPLY, **ops_schema.BACKFILL, **ops_schema.FLIGHTS}.items():
        con.execute(f"CREATE TABLE {setup_flight.OPS}.main.{name} ({cols})")
    return con, setup_flight.OPS


def test_the_lane_rule_flags_only_an_idle_lanes_current_table():
    from cdc_flight.deploy.setup_flight import lane_rule

    lanes = [["a.1", "a.3", "a.5"], ["a.2", "a.4"]]
    # Lane 1 is busy on a.3 (it ran lately): its queued a.5 isn't flagged. Lane 2 started a.2,
    # which has stopped, and nothing ran lately: its current table a.4 is.
    seen = {"a.1": (True, False), "a.3": (True, True), "a.2": (True, False)}
    assert lane_rule(lanes, seen) == ["a.4"]
    # Every table started: nothing to flag, busy or not.
    done = {t: (True, False) for lane in lanes for t in lane}
    assert lane_rule(lanes, done) == []
    # Nothing ran at all: each lane's head.
    assert lane_rule(lanes, {}) == ["a.1", "a.2"]


def test_backfills_unconfirmed_reads_cdc_ops(monkeypatch):
    """On cdc_ops's real tables: started = an apply_status row that isn't not_started, or a
    generation in backfill_status; a lane runs = a backfill_runs row in the last 30 minutes."""
    from cdc_flight.deploy import setup_flight

    con, ops = _ops_store()
    con.execute(
        f"INSERT INTO {ops}.main.apply_status (source_id, relation_id, schema_name, table_name, "
        "state) VALUES ('shop',1,'public','orders','applying'), ('shop',2,'public','b','not_started')"
    )
    con.execute(
        f"INSERT INTO {ops}.main.backfill_status (source_id, generation_id, table_name) VALUES "
        "('shop','g1','public.c')"
    )
    con.execute(
        f"INSERT INTO {ops}.main.backfill_runs (source_id, run_id, written_at, table_name) VALUES "
        "('shop','r1',current_timestamp,'public.c'), "
        "('shop','r0',current_timestamp - INTERVAL 2 HOUR,'public.orders')"
    )
    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
    check = setup_flight.make_backfills_unconfirmed(con)
    # Lane 1 (orders, then b): orders started, ran 2 h ago; idle, so b is flagged. Lane 2 (c, d):
    # c is running now, so d waits its turn.
    lanes = [["public.orders", "public.b"], ["public.c", "public.d"]]
    assert check("shop", lanes) == ["public.b"]
    assert check("shop", lanes, since="2999-01-01 00:00:00+00") is None
    assert check("shop", lanes, since="2000-01-01 00:00:00+00") == ["public.b"]


def test_start_statements_on_cdc_ops_bind_to_its_real_tables():
    """The START_STATEMENTS that read cdc_ops tables (not MD_* functions, so the remote binding
    check doesn't DESCRIBE them) bind here against ops_schema's own DDL."""
    from cdc_flight.deploy import setup_flight

    con, ops = _ops_store()
    con.execute(
        f"INSERT INTO {ops}.main.apply_status (source_id, relation_id, schema_name, table_name, "
        "state) VALUES ('shop',1,'public','orders','applying'), ('shop',2,'public','t','not_started')"
    )
    con.execute(
        f"INSERT INTO {ops}.main.flights (source_id, command, flight_id) VALUES "
        "('shop','preflight','00000000-0000-0000-0000-000000000001'), "
        "('shop','ingest','00000000-0000-0000-0000-000000000002')"
    )

    def run(key, params=None):
        sql, sample = setup_flight.START_STATEMENTS[key]
        return con.execute(sql.replace("{ops}", ops), params or sample).fetchall()

    assert run("backfill_seen", ["shop", "shop", "shop", ["public.orders", "public.t"]]) == [
        ("public.orders", True, False), ("public.t", False, False),
    ]  # fmt: skip
    assert run("flight_of") == [("00000000-0000-0000-0000-000000000001",)]
    assert run("since", ["2000-01-01 00:00:00+00"]) == [(True,)]
    assert run("since", ["2999-01-01 00:00:00+00"]) == [(False,)]


# ---- status's per-table progress of start's backfills ------------------------------------------

T6 = ["public.a", "public.b", "public.c", "public.d", "public.e", "public.f"]


def test_backfill_states_says_each_tables_state_in_plan_order():
    from cdc_flight.core.setup import read_actions as ra

    seen = {
        # copied wins, even with a later resync running
        "public.a": dict(copied=True, state="snapshotting", chunks=1, chunks_total=9),
        # chunks past the estimate: the total never reads below the chunks done (the clamp)
        "public.b": dict(copied=False, state="snapshotting", chunks=1200, chunks_total=1000),
        "public.c": dict(copied=False, state="catching_up", chunks=4, chunks_total=4),
        "public.d": dict(
            copied=False, state="failed", error="the snapshot is too large.", mirrored=True
        ),
    }
    states = ra.backfill_states(T6, seen, ["public.f"])
    assert [(s["table"], s["lane"], s["state"]) for s in states] == [
        ("public.a", 0, "copied"), ("public.b", 1, "copying"), ("public.c", 0, "catching_up"),
        ("public.d", 1, "failed"), ("public.e", 0, "waiting"), ("public.f", 1, "not_started"),
    ]  # fmt: skip
    assert states[1]["chunks_total"] == 1200
    assert [s["text"] for s in states] == [
        "The table public.a is copied.",
        "The backfill is copying the table public.b: 1,200 of ~1,200 chunks.",
        "The backfill has copied the table public.c and is applying the changes made since it "
        "started.",
        "The backfill of the table public.d failed: the snapshot is too large. Use the "
        '"Resync" action on it to try again.',
        "The backfill of the table public.e is waiting to start.",
        ra.BACKFILL_UNCONFIRMED.format(table="public.f"),
    ]


def test_backfill_states_without_a_total_a_reason_or_with_a_replica_wait():
    from cdc_flight.core.setup import read_actions as ra

    seen = {
        "public.a": dict(state="snapshotting", chunks=None, chunks_total=None),
        "public.b": dict(state="snapshotting", chunks=3, chunks_total=None),
        "public.c": dict(mirrored=True, state="abandoned", error=None),
        "public.d": dict(state="snapshotting", chunks=0, chunks_total=5,
                         run_status="waiting_for_replay"),
        "public.e": dict(state="catching_up", run_status="waiting_past_replay"),
        # a wait on a run of a generation that has ended isn't shown
        "public.f": dict(state="failed", mirrored=True, run_status="waiting_for_primary",
                         error="x.\nTraceback (most recent call last):\n  ..."),
    }  # fmt: skip
    states = ra.backfill_states(T6, seen, [])
    assert [s["text"] for s in states] == [
        "The backfill is copying the table public.a: 0 chunks so far.",
        "The backfill is copying the table public.b: 3 chunks so far.",
        'The backfill of the table public.c failed: unknown error. Use the "Resync" action on '
        "it to try again.",
        "public.d: Waiting for the read replica to replay up to the backfill’s start",
        "public.e: Waiting for a commit past the read replica’s replay position",
        'The backfill of the table public.f failed: x. Use the "Resync" action on it to try again.',
    ]
    assert [s["state"] for s in states] == [
        "copying", "copying", "failed", "copying", "catching_up", "failed",
    ]  # fmt: skip
    assert [s["wait"] for s in states][3:5] == ["waiting_for_replay", "waiting_past_replay"]


def test_backfill_summary_is_the_dives_progress_line():
    from cdc_flight.core.setup import read_actions as ra

    def summary(seen, unconfirmed=()):
        return ra.backfill_summary(ra.backfill_states(T6[:3], seen, list(unconfirmed)), unconfirmed)

    copied = dict(copied=True)
    assert summary({}) == "Setup is done. The backfills are copying the tables: 0 of 3 copied."
    assert summary({"public.a": copied, "public.b": dict(state="failed")}) == (
        "Setup is done. The backfills are copying the tables: 1 of 3 copied."
    )
    # a table flagged as not started: that line says it instead (as the Dive's card)
    assert summary({}, ["public.a"]) is None
    # nothing ahead: all copied, or the rest can't be copied (failed) - the line settles
    assert summary({t: copied for t in T6[:3]}) is None
    assert summary({"public.a": copied, "public.b": dict(state="failed"),
                    "public.c": dict(state="abandoned")}) is None  # fmt: skip


class ProgressDeploy(StatusDeploy):
    def __init__(self, answer, seen):
        super().__init__(answer)
        self.seen, self.progress_asked = seen, []

    def backfills_progress(self, source, tables):
        self.progress_asked.append((source, tuple(tables)))
        return self.seen


def _status_with_progress(deploy, body):
    from cdc_flight.core.setup import read_actions

    ctx = Context(con=None, run_id="r", user="owner_a", deploy=read_actions.Deploy(
        backfills_unconfirmed=deploy.backfills_unconfirmed,
        backfills_progress=deploy.backfills_progress,
    ))  # fmt: skip
    inputs = setup_inputs.parse({"CDC_ACTION": "status", "CDC_SOURCE_ID": "shop"})
    return read_actions.status(ctx, inputs, rows={"shop": body})


def test_status_shows_each_start_tables_backfill_in_the_full_result_only():
    seen = {"public.orders": dict(copied=False, state="snapshotting", chunks=2, chunks_total=8)}
    # under 30 minutes: no lane check yet, public.shared simply waits
    deploy = ProgressDeploy(None, seen)
    out = _status_with_progress(deploy, _done_body())
    assert deploy.progress_asked == [("shop", ("public.orders", "public.shared"))]
    assert out.public is None  # the public body is unchanged
    assert out.full["backfill_lines"] == [
        "Setup is done. The backfills are copying the tables: 0 of 2 copied.",
        "The backfill is copying the table public.orders: 2 of ~8 chunks.",
        "The backfill of the table public.shared is waiting to start.",
    ]
    assert [b["state"] for b in out.full["backfills"]] == ["copying", "waiting"]
    # the lane rule flags public.shared: its line is the fail-safe's, and no summary line
    out = _status_with_progress(ProgressDeploy(["public.shared"], seen), _done_body())
    assert out.public["code"] == "backfill_unconfirmed"
    assert out.full["backfill_lines"] == [
        "The backfill is copying the table public.orders: 2 of ~8 chunks.",
        "The backfill of the table public.shared hasn't started yet. If it doesn't start within "
        'the hour, ask the agent to run the "Start first copy" action on it.',
    ]
    # already flagged and still not started: no change to the public body, same lines
    out = _status_with_progress(
        ProgressDeploy(["public.shared"], seen),
        _done_body("backfill_unconfirmed", ["public.shared"]),
    )
    assert out.full["backfills"][1]["state"] == "not_started"


def test_status_still_updates_when_the_progress_cant_be_read():
    """The progress is display only: its query failing leaves status's own result and the
    fail-safe's code update as they are."""

    class Failing(ProgressDeploy):
        def backfills_progress(self, source, tables):
            raise RuntimeError("connection lost")

    out = _status_with_progress(Failing(["public.shared"], {}), _done_body())
    assert out.public["code"] == "backfill_unconfirmed"
    assert "backfills" not in out.full and "backfill_lines" not in out.full


def test_status_shows_no_backfills_before_done_or_without_any():
    from cdc_flight.core.setup import public

    running = public.body(
        {}, dict(stop="c_running", state="running", code=None, next_actor="owner",
                 progress=dict(flights=True, slot=True, ingest_on=False, backfills=["public.a"])),
        at="x",
    )  # fmt: skip
    deploy = ProgressDeploy(None, {})
    assert "backfills" not in _status_with_progress(deploy, running).full
    none = public.body({}, dict(stop="done", state="ok", code="start_ok", next_actor="owner",
                                progress=dict(flights=True, slot=True, ingest_on=True,
                                              backfills=[])), at="x")  # fmt: skip
    assert "backfills" not in _status_with_progress(deploy, none).full
    assert deploy.progress_asked == []


def _ops_store_v2():
    """cdc_ops from ops_schema's current DDL (backfill_runs with detail)."""
    import duckdb

    from cdc_flight import ops_schema
    from cdc_flight.deploy import setup_flight

    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {setup_flight.OPS}")
    for name, cols in {**ops_schema.APPLY, **ops_schema.BACKFILL_V2}.items():
        con.execute(f"CREATE TABLE {setup_flight.OPS}.main.{name} ({cols})")
    return con, setup_flight.OPS


def _seed_progress(con, ops, *, detail=True):
    gens = [
        # (generation, table, state, chunks, chunks_total, seconds after a base time)
        ("g1", "public.a", "published", 5, 5, 1),
        ("g2", "public.a", "snapshotting", 1, 5, 2),  # a later resync: a stays copied
        ("g3", "public.b", "snapshotting", 7, 6, 3),
        ("g4", "public.c", "failed", 0, 9, 4),
        ("g5", "public.d", "snapshotting", 0, None, 5),
        ("g6", "public.b", "published", 1, 1, 0),  # another source's: see below
    ]
    for gen, table, state, chunks, total, at in gens:
        con.execute(
            f"INSERT INTO {ops}.main.backfill_status (source_id, generation_id, table_name, state, "
            "chunks, chunks_total, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, TIMESTAMPTZ '2026-12-01 00:00:00+00' + to_seconds(?))",
            ["other" if gen == "g6" else "shop", gen, table, state, chunks, total, at],
        )
    runs = [
        ("r1", "g4", "failed", "Traceback: KeyError", "the snapshot is too large", 1),
        ("r2", "g4", "failed", "older", None, 0),
        ("r3", "g5", "waiting_for_replay", None, None, 1),
    ]
    cols = "source_id, run_id, generation_id, status, error, written_at" + (
        ", detail" if detail else ""
    )
    for run, gen, status, error, why, at in runs:
        values = ["shop", run, gen, status, error, at] + ([why] if detail else [])
        marks = ", ".join(["?"] * 5 + ["TIMESTAMPTZ '2026-12-01 00:00:00+00' + to_seconds(?)"])
        con.execute(
            f"INSERT INTO {ops}.main.backfill_runs ({cols}) VALUES ({marks}"
            + (", ?)" if detail else ")"),
            values,
        )


def test_backfills_progress_reads_cdc_ops(monkeypatch):
    """On cdc_ops's real tables: copied by any published generation; the newest generation's
    state and chunks; its newest run's status and reason (detail, else error)."""
    from cdc_flight.core.setup import read_actions as ra
    from cdc_flight.deploy import setup_flight

    con, ops = _ops_store_v2()
    _seed_progress(con, ops)
    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
    tables = ["public.a", "public.b", "public.c", "public.d", "public.e"]
    seen = setup_flight.make_backfills_progress(con)("shop", tables)
    assert seen == {
        "public.a": dict(copied=True, state="snapshotting", chunks=1, chunks_total=5,
                         run_status=None, error=None, mirrored=False),
        "public.b": dict(copied=False, state="snapshotting", chunks=7, chunks_total=6,
                         run_status=None, error=None, mirrored=False),
        "public.c": dict(copied=False, state="failed", chunks=0, chunks_total=9,
                         run_status="failed", error="the snapshot is too large",
                         mirrored=False),
        "public.d": dict(copied=False, state="snapshotting", chunks=0, chunks_total=None,
                         run_status="waiting_for_replay", error=None, mirrored=False),
        "public.e": dict(copied=False, state=None, chunks=None, chunks_total=None,
                         run_status=None, error=None, mirrored=False),
    }  # fmt: skip
    assert [s["text"] for s in ra.backfill_states(tables, seen, [])] == [
        "The table public.a is copied.",
        "The backfill is copying the table public.b: 7 of ~7 chunks.",
        "The backfill of the table public.c failed: the snapshot is too large. Ask the agent to "
        'run the "Start first copy" action on it to try again.',
        "public.d: Waiting for the read replica to replay up to the backfill’s start",
        "The backfill of the table public.e is waiting to start.",
    ]


@pytest.mark.parametrize(
    ("apply_state", "mirrored"),
    [(None, False), ("not_started", False), ("live", True), ("needs_resync", True)],
)
def test_a_failed_backfill_names_the_action_that_applies(monkeypatch, apply_state, mirrored):
    """Never started or a failed first copy: "Start first copy" (resync_check refuses a table
    with no replica). With a replica, a failed rebuild or "Start from log" after a failed first
    copy (the status still says failed): "Resync"."""
    from cdc_flight.core.setup import read_actions as ra
    from cdc_flight.deploy import setup_flight

    con, ops = _ops_store_v2()
    _seed_progress(con, ops)
    if apply_state:
        con.execute(
            f"INSERT INTO {ops}.main.apply_status (source_id, relation_id, schema_name, "
            "table_name, state) VALUES ('shop', 1, 'public', 'c', ?)",
            [apply_state],
        )
    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
    seen = setup_flight.make_backfills_progress(con)("shop", ["public.c"])
    assert seen["public.c"]["mirrored"] is mirrored
    (state,) = ra.backfill_states(["public.c"], seen, [])
    assert state["state"] == "failed"
    assert ('"Resync"' in state["text"]) is mirrored
    assert ('"Start first copy"' in state["text"]) is not mirrored


def test_backfills_progress_on_an_ops_db_without_detail(monkeypatch):
    """An older writer's backfill_runs has no detail column: the reason is error."""
    import duckdb

    from cdc_flight import ops_schema
    from cdc_flight.deploy import setup_flight

    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {setup_flight.OPS}")
    for name, cols in {**ops_schema.APPLY, **ops_schema.BACKFILL}.items():
        con.execute(f"CREATE TABLE {setup_flight.OPS}.main.{name} ({cols})")
    _seed_progress(con, setup_flight.OPS, detail=False)
    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: True)
    seen = setup_flight.make_backfills_progress(con)("shop", ["public.c"])
    assert seen["public.c"]["error"] == "Traceback: KeyError"


def test_backfills_progress_without_cdc_ops_is_empty(monkeypatch):
    from cdc_flight.deploy import setup_flight

    monkeypatch.setattr(setup_flight, "_attach", lambda con, db: False)
    assert setup_flight.make_backfills_progress(object())("shop", ["public.a"]) == {}


def test_progress_statements_bind_to_cdc_ops_real_tables():
    from cdc_flight.deploy import setup_flight

    con, ops = _ops_store_v2()
    for key in ("backfill_progress", "runs_detail"):
        sql, sample = setup_flight.START_STATEMENTS[key]
        con.execute(sql.replace("{ops}", ops), sample).fetchall()
    assert con.execute(setup_flight.RUNS_DETAIL_SQL, [ops]).fetchone() == (True,)
    con, ops = _ops_store()  # the older DDL: no detail
    sql, sample = setup_flight.START_STATEMENTS["backfill_progress_old"]
    con.execute(sql.replace("{ops}", ops), sample).fetchall()
    assert con.execute(setup_flight.RUNS_DETAIL_SQL, [ops]).fetchone() == (False,)


def test_replica_waits_are_the_dives_verbatim():
    """status's replica-wait lines are the Dive's REPLICA_WAITS `why` texts (dive/src/model.ts)."""
    import re
    from pathlib import Path

    from cdc_flight.core.setup import read_actions

    text = (Path(__file__).resolve().parents[1] / "dive/src/model.ts").read_text()
    found = dict(re.findall(r"^  (\w+): \{ why: '([^']*)'", text, re.M))
    assert found == read_actions.REPLICA_WAITS


def test_the_dives_progress_line_is_status_summary():
    """BACKFILL_PROGRESS is the Dive's backfillProgress (dive/src/setup/text.ts)."""
    from pathlib import Path

    from cdc_flight.core.setup import read_actions

    text = (Path(__file__).resolve().parents[1] / "dive/src/setup/text.ts").read_text()
    dive = "`Setup is done. The backfills are copying the tables: ${n} of ${m} copied.`"
    assert dive in text
    assert read_actions.BACKFILL_PROGRESS == dive.strip("`").replace("${", "{")


def test_hold_ingest_of_setups_own_file_adds_exactly_the_mark_and_the_one_value():
    """On deploy_file_text's real output: no mark in the owner's file; the held copy is it with
    HELD_MARK as a new first line and only [ingest]'s enabled changed."""
    from cdc_flight.deploy.setup_file import HELD_MARK, hold_ingest

    _, draft = _shop_setup()
    real = draft["toml"]
    held = hold_ingest(real)
    assert HELD_MARK not in real and held.count(HELD_MARK) == 1
    first, rest = held.split("\n", 1)
    assert first == HELD_MARK
    changed = [(a, b) for a, b in zip(real.split("\n"), rest.split("\n"), strict=True) if a != b]
    assert changed == [("enabled = true", "enabled = false")]
    start = real.split("\n").index("[ingest]")
    assert rest.split("\n").index("enabled = false") > start


def test_the_owner_texts_are_the_approved_wording():
    """The user's approved wording (2026-12-12), word for word."""
    from cdc_flight.core.setup import read_actions
    from cdc_flight.deploy.setup_file import HELD_MARK

    assert HELD_MARK == (
        "# Setup's held step: this deploy file was applied with the ingest Flight off until "
        "preflight passed, so `[ingest] enabled` is false here. Your approved file has `enabled = "
        'true`: run the "Setup" Flight\'s start action again to apply it, or set `enabled = true` '
        "before applying this one."
    )
    assert "\n" not in HELD_MARK  # one TOML comment line
    assert write_actions.HELD_NOTE.format(n=3) == (
        " The deploy file saved as revision 3 is setup's held step, with the ingest Flight off; "
        'running the "Setup" Flight\'s start action again applies your file.'
    )
    assert write_actions.HELD_PLAN == (
        "; this approval covers two applies: setup's held step (the ingest Flight off) first, "
        "then your deploy file once preflight passes, each saved as a revision"
    )
    assert read_actions.BACKFILL_UNCONFIRMED.format(table="public.orders") == (
        "The backfill of the table public.orders hasn't started yet. If it doesn't start within "
        'the hour, ask the agent to run the "Start first copy" action on it.'
    )


def test_start_splits_the_tables_into_lanes_and_triggers_each_head_with_its_queue(monkeypatch):
    from cdc_flight.core.setup import read_actions

    assert read_actions.BACKFILLS_IN_FLIGHT == 2  # the user's ruling
    assert read_actions.lanes_of(["a.1", "a.2", "a.3", "a.4", "a.5"]) == [
        ["a.1", "a.3", "a.5"], ["a.2", "a.4"],
    ]  # fmt: skip
    assert read_actions.lanes_of(["a.1"]) == [["a.1"]]
    deploy = Deploy()
    tables = ["public.a", "public.b", "public.c", "public.d", "public.e"]
    monkeypatch.setattr(Deploy, "plan", _plan_with(Deploy.plan, tables))
    out = _real(_ctx(deploy, monkeypatch))
    assert [c for c in deploy.calls if c[0] == "backfill"] == [
        ("backfill", "public.a", ("public.c", "public.e")),
        ("backfill", "public.b", ("public.d",)),
    ]
    assert out.public["progress"]["backfills"] == tables  # plan order: status rebuilds the lanes


def _plan_with(plan, tables):
    def patched(self, source, draft, *, disable_ingest):
        return dict(plan(self, source, draft, disable_ingest=disable_ingest), tables=tables)

    return patched


def test_a_backfill_flight_from_an_older_release_refuses_the_queue(monkeypatch):
    """MD rejects an undeclared config key: start stops, naming the old Flight."""
    deploy = Deploy()

    def refuse(source, table, queue=()):
        raise Refused("the backfill Flight is from an older release; apply the deploy file again")

    deploy.trigger_backfill = refuse
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_backfill"
    assert "older release" in out.full["detail"]


def test_trigger_backfill_maps_mds_undeclared_key_refusal(monkeypatch):
    import duckdb

    from cdc_flight.deploy import setup_flight

    class Con:
        def execute(self, sql, params=None):
            assert params[1] == ["CDC_BACKFILL_TABLE", "CDC_BACKFILL_QUEUE"]
            assert params[2] == ["public.a", "public.c,public.e"]
            raise duckdb.InvalidInputException(
                'config key "CDC_BACKFILL_QUEUE" is not defined on this Flight (defined keys: ...)'
            )

    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: "f")
    with pytest.raises(Refused, match="older release"):
        setup_flight.make_trigger_backfill(Con(), "owner")(
            "shop", "public.a", ("public.c", "public.e")
        )


def test_start_refuses_a_table_set_its_lanes_cant_carry(monkeypatch):
    """Before anything is deployed: a lane whose queue is exactly the byte cap goes on; one byte
    more and start (dry run and real run alike) refuses, naming how many fit and how many there
    are."""
    from test_backfill_lanes import queue_of

    from cdc_flight.core.runtime.chain import QUEUE_MAX_BYTES

    def interleaved(queue0):
        # lanes_of deals round-robin, so a pad between each name keeps lane 0's queue exactly
        # `queue0` (lane 1 gets the pads).
        out = ["h0.a", "h1.b"]
        for name in queue0:
            out += [name, "z.pad"]
        return out[:-1] if out[-1] == "z.pad" else out

    from cdc_flight.core.setup.read_actions import lanes_of

    # A release below the queue's level: only there do lanes carry the tables up front.
    monkeypatch.setitem(write_actions.STAMP, "backfill", write_actions.QUEUE - 1)
    at_cap = interleaved(queue_of(QUEUE_MAX_BYTES))
    assert len(",".join(lanes_of(at_cap)[0][1:])) == QUEUE_MAX_BYTES
    write_actions._lanes_fit(at_cap)  # exactly the cap: fine
    over = interleaved(queue_of(QUEUE_MAX_BYTES + 1))
    with pytest.raises(Refused) as refused:
        write_actions._lanes_fit(over)
    assert str(refused.value).startswith('The "Setup" Flight\'s start action can backfill about ')
    assert f"this source has {len(over)}." in str(refused.value)
    deploy = Deploy()
    monkeypatch.setattr(Deploy, "plan", _plan_with(Deploy.plan, over))
    with pytest.raises(Refused, match="can backfill about"):
        write_actions.start(
            _ctx(deploy, monkeypatch), _inputs(CDC_DRY_RUN="1"), decide=_decider()[0]
        )
    assert not any(c[0] == "apply" for c in deploy.calls)  # nothing deployed


def test_too_many_tables_is_the_approved_wording():
    """Word for word (the user's approval, 2026-12-13)."""
    assert write_actions.TOO_MANY_TABLES.format(fits=1400, count=1500) == (
        'The "Setup" Flight\'s start action can backfill about 1400 of these tables, and this '
        "source has 1500. Choose fewer tables (run draft again), or set the source up by hand "
        "with docs/setup-manual.md."
    )


class _MirrorCon:
    """A local DuckDB connection standing in for MotherDuck's: DROP DATABASE (MotherDuck-only)
    becomes a DETACH, recorded."""

    def __init__(self):
        import duckdb

        self.con, self.dropped = duckdb.connect(), []

    refuse = None  # an exception the next DROP DATABASE raises

    def execute(self, sql, params=None):
        if sql.startswith("DROP DATABASE "):
            if self.refuse is not None:
                raise self.refuse
            self.dropped.append(sql)
            return self.con.execute("DETACH " + sql.removeprefix("DROP DATABASE "))
        return self.con.execute(sql, params) if params is not None else self.con.execute(sql)


def test_the_mirror_database_is_dropped_only_when_empty(monkeypatch):
    """discard's drop of the mirror database a failed start left: {source}_mirror, only with no
    table or view in it; absent when it doesn't exist."""
    from cdc_flight.deploy import setup_flight

    con = _MirrorCon()
    present = set()
    monkeypatch.setattr(setup_flight, "_attach", lambda c, db: db in present)
    drop = setup_flight.make_drop_empty_mirror(con)
    assert drop("shop", dry_run=True) == "absent"

    con.execute("ATTACH ':memory:' AS shop_mirror")
    present.add("shop_mirror")
    con.execute("CREATE TABLE shop_mirror.main.orders (id INTEGER)")
    assert drop("shop", dry_run=False) == "kept: not empty"
    con.execute("DROP TABLE shop_mirror.main.orders")
    con.execute("CREATE VIEW shop_mirror.main.v AS SELECT 1 AS x")
    assert drop("shop", dry_run=False) == "kept: not empty"
    con.execute("DROP VIEW shop_mirror.main.v")
    con.execute("CREATE SEQUENCE shop_mirror.main.s")
    assert drop("shop", dry_run=False) == "kept: not empty"
    con.execute("DROP SEQUENCE shop_mirror.main.s")
    con.execute("CREATE MACRO shop_mirror.main.f(x) AS x + 1")
    assert drop("shop", dry_run=False) == "kept: not empty"
    con.execute("DROP MACRO shop_mirror.main.f")
    con.execute("CREATE SCHEMA shop_mirror._cdc")  # an empty schema doesn't count
    assert con.dropped == []

    # A drop MotherDuck refuses keeps the database, and discard goes on.
    import duckdb

    con.refuse = duckdb.CatalogException("shared")
    assert drop("shop", dry_run=False) == "kept: CatalogException" and con.dropped == []
    con.refuse = None

    assert drop("shop", dry_run=True) == "would drop" and con.dropped == []
    assert drop("shop", dry_run=False) == "dropped"
    assert con.dropped == ['DROP DATABASE "shop_mirror"']
    # another source's mirror is never touched
    con.execute("ATTACH ':memory:' AS other_mirror")
    present.add("other_mirror")
    present.discard("shop_mirror")
    assert drop("shop", dry_run=False) == "absent" and len(con.dropped) == 1


@pytest.mark.motherduck
def test_the_mirror_drop_on_motherduck():
    """make_drop_empty_mirror over a real MotherDuck connection, on a scratch database: absent,
    kept with a table, then would drop, dropped, and gone from MD_ALL_DATABASES()."""
    import os
    import uuid

    import duckdb

    if os.getenv("CDC_TEST_MD") != "1":
        pytest.skip("set CDC_TEST_MD=1 to run real MotherDuck probes")
    import conftest

    from cdc_flight.deploy import setup_flight

    conftest.md_token()
    source = "cdc_p0_" + uuid.uuid4().hex[:12]
    name = f"{source}_mirror"

    def databases(con):
        return {r[0] for r in con.execute("SELECT alias FROM MD_ALL_DATABASES()").fetchall()}

    with duckdb.connect("md:") as con:
        drop = setup_flight.make_drop_empty_mirror(con)
        assert drop(source, dry_run=False) == "absent"
        conftest.admin_ddl(f'CREATE DATABASE IF NOT EXISTS "{name}"')
        try:
            assert setup_flight._attach(con, name)
            con.execute(f'CREATE TABLE "{name}".main.t (id INTEGER)')
            assert drop(source, dry_run=False) == "kept: not empty"
            con.execute(f'DROP TABLE "{name}".main.t')
            assert drop(source, dry_run=True) == "would drop"
            assert name in databases(con)
            assert drop(source, dry_run=False) == "dropped"
            assert name not in databases(con)
        finally:
            conftest.admin_ddl(f'DROP DATABASE IF EXISTS "{name}"')


# ---- a read replica's slot wait (setup-replica design 6.1) ---------------------------------------

WAITING = dict(status="waiting_for_primary", slot_created=False)
T9 = (
    "Setup stopped at preflight: the slot on the read replica waits for the primary to log a standby "
    "snapshot. Check that the heartbeat job runs on the primary, or have the DBA run SELECT "
    "pg_log_standby_snapshot(); there once no transaction is open, then run start again."
)


def test_run_preflight_sets_the_slot_wait_and_reads_waiting_for_primary(monkeypatch):
    from cdc_flight.deploy import setup_flight

    seen = []

    def run_and_read(con, f, config, *, wait, poll, statuses):
        seen.append((config, wait, statuses))
        return dict(status="waiting_for_primary")

    monkeypatch.setattr(setup_flight, "_flight_of", lambda *a: "f")
    monkeypatch.setattr(setup_flight, "_run_and_read", run_and_read)
    run = setup_flight.make_run_preflight(None, "owner", wait=300)
    out = run("shop")
    run("shop", wait=150)
    run("shop", wait=30)
    margin = write_actions.SLOT_WAIT_MARGIN_S
    assert [(c["CDC_SLOT_WAIT_SECONDS"], w) for c, w, _ in seen] == [
        (str(300 - margin), 300), (str(150 - margin), 150), ("1", 30),
    ]  # fmt: skip
    # The invariant: start's wait for the run is at least the slot wait plus the margin, while the
    # wait leaves room for any slot wait.
    for config, wait, _ in seen[:2]:
        assert wait >= int(config["CDC_SLOT_WAIT_SECONDS"]) + margin
    assert "waiting_for_primary" in seen[0][2]
    # A cancelled slot creation leaves no slot.
    assert out["slot_created"] is False


def test_start_tries_once_more_after_waiting_for_primary_when_time_fits(monkeypatch):
    margin = write_actions.SLOT_WAIT_MARGIN_S
    reserve = write_actions.RESERVE_S
    fits = reserve + write_actions.RETRY_SLOT_WAIT_S + margin
    ready = dict(status="ready", slot_created=True)
    deploy = Deploy(preflight=[WAITING, ready], left=[500, fits, 100, 100, 100, 100])
    out = _real(_ctx(deploy, monkeypatch))
    assert [c for c in deploy.calls if c[0] == "preflight"] == [
        ("preflight", 500 - reserve), ("preflight", fits - reserve),
    ]  # fmt: skip
    assert out.public["stop"] == "done"


def test_start_stops_with_t9_when_the_slot_still_waits(monkeypatch):
    deploy = Deploy(preflight=[WAITING, WAITING], registered=False, left=[500, 400])
    out = _real(_ctx(deploy, monkeypatch))
    assert len([c for c in deploy.calls if c[0] == "preflight"]) == 2
    detail = out.full["detail"]
    assert out.public["code"] == "start_failed_waiting_for_primary"
    assert detail.startswith(T9)
    assert detail.endswith(write_actions.STOP_DISCARD)
    # No slot was created, so no WAL warning, and T9 replaces the fix-and-replan sentence.
    assert write_actions.WAL_POSSIBLE not in detail and write_actions.FIX_AND_REPLAN not in detail
    assert out.public["progress"]["slot"] is False


def test_no_second_try_when_the_time_left_cant_fit_one(monkeypatch):
    margin = write_actions.SLOT_WAIT_MARGIN_S
    short = write_actions.RESERVE_S + write_actions.RETRY_SLOT_WAIT_S + margin - 1
    deploy = Deploy(preflight=[WAITING], registered=False, left=[500, short])
    out = _real(_ctx(deploy, monkeypatch))
    assert len([c for c in deploy.calls if c[0] == "preflight"]) == 1
    assert out.full["detail"].startswith(T9)


def test_still_running_is_never_tried_again(monkeypatch):
    running = dict(status="still_running", slot_created=True)
    deploy = Deploy(preflight=[running], registered=False, left=[500, 400])
    out = _real(_ctx(deploy, monkeypatch))
    assert len([c for c in deploy.calls if c[0] == "preflight"]) == 1
    assert "it may still finish" in out.full["detail"]


# ---- a read replica's texts in start (T10, T11, T18 and the short wait) ----------------------------

REPLICA_DRAFT = dict(DRAFT, answers=dict(DRAFT.get("answers") or {}, mode="replica"))


def test_a_read_replicas_plan_names_the_slot_on_the_read_replica():
    lines = plan_text.plan_lines(
        steps=[], slot="md_cdc_shop", ingest_cron="*/3 * * * *", backfills=[], replica=True
    )
    assert (
        "slot: creates the slot md_cdc_shop on the read replica, which holds WAL there until the ingest Flight reads it"
        in lines
    )
    primary = plan_text.plan_lines(
        steps=[], slot="md_cdc_shop", ingest_cron="*/3 * * * *", backfills=[]
    )
    assert (
        "slot: creates the slot md_cdc_shop, which holds WAL until the ingest Flight reads it"
        in primary
    )


def test_a_read_replicas_failed_start_names_the_slot_on_the_read_replica(monkeypatch):
    deploy = Deploy(preflight=dict(status="failed", slot_created=True), registered=False)
    out = _real(_ctx(deploy, monkeypatch, draft=REPLICA_DRAFT))
    detail = out.full["detail"]
    assert "possibly the slot md_cdc_shop on the read replica" in detail
    assert (
        " If the slot exists, it holds WAL on the read replica until the ingest Flight reads it, so "
        "don't leave it long." in detail
    )


def test_a_short_slot_wait_blames_starts_time_not_the_primary(monkeypatch):
    short = dict(WAITING, slot_wait=30)
    deploy = Deploy(preflight=[short], registered=False, left=[500, 100])
    out = _real(_ctx(deploy, monkeypatch, draft=REPLICA_DRAFT))
    assert out.public["code"] == "start_failed_slot_wait_short"
    assert out.full["detail"].startswith(
        "Setup stopped at preflight: this run had too little time left to wait for the slot on the "
        "read replica. Run start again."
    )
    assert out.full["detail"].endswith(write_actions.STOP_DISCARD)


class QueueDeploy(Deploy):
    """A source that uses the rebuild queue."""

    def __init__(self, *, asked=("public.orders", "public.shared"), worker=("f", 1), **over):
        super().__init__(**over)
        self.asked, self.worker = list(asked), worker

    def queue_backfills(self, source, tables, batch_id):
        self.calls.append(("queue", tuple(tables), batch_id))
        if isinstance(self.asked[0] if self.asked else None, Exception):
            raise self.asked[0]
        return self.asked, [t for t in tables if t not in self.asked], {}

    def trigger_worker(self, source):
        self.calls.append(("worker", source))
        if isinstance(self.worker, Exception):
            raise self.worker
        return self.worker


def test_start_with_the_queue_stores_every_table_then_starts_one_worker(monkeypatch):
    deploy = QueueDeploy()
    out = _real(_ctx(deploy, monkeypatch))
    wrapper = plan_text.wrapper_digest("first-digest", SHA, SCRIPT_SHA, "owner_a")
    assert out.full["status"] == "done" and out.full["code"] == "start_ok", out.full
    assert [c[0] for c in deploy.calls if c[0] in ("queue", "worker", "backfill")] == [
        "queue",
        "worker",
    ]
    assert ("queue", ("public.orders", "public.shared"), wrapper) in deploy.calls
    assert out.public["progress"]["queue"] is True
    assert out.public["progress"]["backfills"] == ["public.orders", "public.shared"]
    assert "detail" not in out.full and out.full["not_queued"] == []


@pytest.mark.parametrize("worker", [None, RuntimeError("no")])
def test_a_worker_that_does_not_start_is_not_a_failed_start(monkeypatch, worker):
    out = _real(_ctx(QueueDeploy(worker=worker), monkeypatch))
    assert out.full["status"] == "done", out.full
    assert out.full["detail"] == write_actions.QUEUE_NOT_STARTED


def test_a_resumed_start_with_nothing_left_to_ask_starts_no_worker(monkeypatch):
    deploy = QueueDeploy(asked=())
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["status"] == "done" and out.full["queued"] == [], out.full
    assert not [c for c in deploy.calls if c[0] == "worker"]


def test_a_queue_that_cannot_store_the_requests_fails_the_start(monkeypatch):
    deploy = QueueDeploy(asked=(RuntimeError("secret"),))
    out = _real(_ctx(deploy, monkeypatch))
    assert out.full["code"] == "start_failed_backfill", out.full
    assert "queuing the backfills failed (RuntimeError)" in out.full["detail"]
    assert "secret" not in out.full["detail"]


def test_a_release_with_the_queue_checks_the_lanes_only_when_the_source_has_none(monkeypatch):
    fitted = []
    monkeypatch.setattr(write_actions, "_lanes_fit", lambda tables: fitted.append(list(tables)))
    monkeypatch.setitem(write_actions.STAMP, "backfill", write_actions.QUEUE)
    _real(_ctx(QueueDeploy(), monkeypatch))
    assert fitted == []
    _real(_ctx(Deploy(), monkeypatch))  # the store reads the queue off
    assert fitted == [["public.orders", "public.shared"]]


def queued_body():
    body = _done_body()
    return dict(body, progress=dict(body["progress"], queue=True))


class QueuedProgress(ProgressDeploy):
    def __init__(self, requests, seen):
        super().__init__(["public.shared"], seen)
        self.requests = requests

    def queue_requests(self, source):
        return self.requests


def test_status_of_a_queued_start_shows_the_requests_and_flags_nothing():
    from cdc_flight.core.setup import read_actions

    def status(requests, seen=()):
        deploy = QueuedProgress(requests, dict(seen))
        ctx = Context(con=None, run_id="r", user="owner_a", deploy=read_actions.Deploy(
            backfills_unconfirmed=deploy.backfills_unconfirmed,
            backfills_progress=deploy.backfills_progress,
            queue_requests=deploy.queue_requests,
        ))  # fmt: skip
        inputs = setup_inputs.parse({"CDC_ACTION": "status", "CDC_SOURCE_ID": "shop"})
        out = read_actions.status(ctx, inputs, rows={"shop": queued_body()})
        assert not deploy.asked  # the lane rule isn't consulted
        return [(b["state"], b["text"]) for b in out.full["backfills"]]

    waiting = "The backfill of the table public.{} is waiting to start."
    queued = ("queued", None, None)
    retrying = ("retry_wait", "connection_lost", "x")
    assert status({"public.orders": queued, "public.shared": retrying}) == [
        ("waiting", waiting.format("orders")),
        ("waiting", waiting.format("shared")),
    ]
    ended = {"public.orders": dict(copied=False, state="failed", error="boom")}

    def blocked(code, reason=None):
        states = status(
            {"public.orders": queued, "public.shared": ("blocked", code, reason)}, ended
        )
        assert states[0][0] == "waiting"  # asked again since the generation failed
        assert states[1][0] == "failed"
        return states[1][1]

    line = (
        "The backfill of the table public.shared failed: {}. Ask the agent to run the "
        '"Start first copy" action on it to try again.'
    )
    assert blocked("out_of_memory") == line.format(
        "the copy ran out of memory (first: give the backfill Flight a larger instance in your "
        "deploy file)"
    )
    assert blocked("copy_interrupted") == line.format("the copy was interrupted")
    # never the stored text, but for a refusal's first line
    assert "secret" not in blocked("data_error", "secret\nmore")
    assert blocked("refused", "the table has no key.\ndetail") == line.format(
        "the table has no key"
    )
    assert blocked("refused") == line.format(
        "the table can't be rebuilt as it is (first: open the backfill Flight's run log)"
    )
    assert blocked("new_code") == line.format(
        "it failed (first: open the backfill Flight's run log)"
    )
    # no request and no generation: nothing will copy it, so it never reads as waiting
    assert status({"public.shared": ("held", None, "dropped")}) == [
        ("failed", read_actions.BACKFILL_NOT_QUEUED.format(table="public.orders")),
        ("failed", read_actions.BACKFILL_HELD.format(table="public.shared")),
    ]
    assert status({"public.orders": ("cancelled", None, None)})[0] == (
        "failed",
        read_actions.BACKFILL_CANCELLED.format(table="public.orders"),
    )


@pytest.mark.parametrize("made_by", ["0.0.1", "99.0.0"])
def test_a_draft_another_release_made_is_refused(made_by):
    """An upgraded (or rolled back) Setup Flight: the stored file pins the release that made it,
    and the stubs would expect this one."""
    from cdc_flight.core.setup.answers import parse
    from cdc_flight.deploy import setup_flight
    from cdc_flight.deploy.setup_file import deploy_file_text

    answers = parse(
        dict(provider="rds", host="db.example.com", database="shop", tables=[["public", "orders"]],
             source_id="shop", region="us-east-1")
    )  # fmt: skip
    toml = deploy_file_text(answers, org="my-org", package=made_by, tables=[("public", "orders")])
    md, _ = _shop_setup()
    draft = dict(toml=toml, ca_files={})
    plan = setup_flight.make_plan(None, md=md)
    apply = setup_flight.make_apply(_deploy_db(), "r", "shop", "owner", md=md)
    for call in (
        lambda: plan("shop", draft, disable_ingest=True),
        lambda: apply("shop", draft, expect="x", disable_ingest=True),
    ):
        with pytest.raises(Refused, match=f"made for release {made_by}, .*run draft and check"):
            call()
    assert not md.flights_  # nothing was created
