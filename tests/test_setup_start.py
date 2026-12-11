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
