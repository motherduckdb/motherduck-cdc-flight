"""The upgrade executor (deploy/upgrade_apply.py) over fake components: the approval
checks, the claims, the order, the waits, and failure before and after every kind of write."""

import collections
from types import SimpleNamespace

import pytest
from test_journal import Clock, journal, tables

from cdc_flight.deploy import journal as jn
from cdc_flight.deploy import upgrade_apply as ua

Phase = collections.namedtuple("Phase", "name command")
DATABASES = dict(database="cdc_internal", ops_database="cdc_ops")
IDENTITY = SimpleNamespace(org_id="o1", region="r1", username="owner")
SOURCE = (("flight", "apply"), ("file", None), ("registry", None), ("releases", None))
# Every kind of write the proposal's failure matrix names, in two sources and the rest.
COMPONENTS = {
    "source:a": SOURCE,
    "source:b": SOURCE,
    "setup": (("flight", "setup"), ("schema", None)),
    "notifier:cdc_ops": (("flight", "notifier"),),
    "dive:cdc_ops": (("dive", None),),
}
EFFECTS = [(name, phase) for name, phases in COMPONENTS.items() for phase, _ in phases]


class Died(BaseException):
    """The process is gone: no release, no further journal write."""


class World:
    """Live state: each effect is "before" or "after". `fault`: ((component, phase), how)."""

    def __init__(self, journal_of=None):
        self.state = {effect: "before" for effect in EFFECTS}
        self.writes = []
        self.fault, self.dead = None, False
        self.on_second_read = None

    def read(self, effect):
        return self.state[effect]

    def write(self, effect):
        how = self.fault[1] if self.fault and self.fault[0] == effect else None
        if how:
            self.fault = None
        if how == "raises before the call":
            raise ConnectionError("no")
        self.writes.append(effect)
        self.state[effect] = "after"
        if how == "lands, then raises":
            raise ConnectionError("lost reply")
        if how == "lands, then the process dies":
            self.dead = True
            raise Died


class Fake:
    """A component as the source adapter behaves: read, intent, read again, write, done."""

    def __init__(self, world, name, on_before_write=None):
        self.world, self.name = world, name
        self.approval = dict(component=name)
        self.on_before_write = on_before_write

    def apply(self, journal, guard):
        md = guard(self.world)
        for phase_name, command in COMPONENTS[self.name]:
            phase, effect = Phase(phase_name, command), (self.name, phase_name)
            state = md.read(effect)
            if state == "after":
                journal.done(phase, {"found": True})
                continue
            if state != "before":
                raise ua.ComponentStopped("conflict", "neither as approved nor as before")
            journal.intent(phase)
            if md.read(effect) != "before":
                raise ua.ComponentStopped("conflict", "it changed")
            if self.on_before_write:
                self.on_before_write(effect)
            md.write(effect)
            journal.done(phase, {})


def fakes(world, **kwargs):
    # Given in another order than they run in.
    return [Fake(world, name, **kwargs) for name in reversed(list(COMPONENTS))]


def a_plan(digest="u1:approved", **changes):
    plan = dict(
        blocked=[], unknown=[], digest=digest, target="9.9.9",
        observed=dict(org_id=IDENTITY.org_id, region=IDENTITY.region, user=IDENTITY.username),
        sources=[dict(source="a", action="update")], shared=[],
    )  # fmt: skip
    return {**plan, **changes}


@pytest.fixture
def clients(stores, monkeypatch):
    """(this client's journal, a second client's); one clock, as time passes for both."""
    first, second = stores
    clock = Clock()
    return journal(first, clock), journal(second, clock)


@pytest.fixture
def mine(clients):
    return clients[0]


def run(mine, components, **kwargs):
    kwargs.setdefault("expect", "u1:approved")
    plan = kwargs.pop("plan", a_plan())
    return ua.apply(
        mine, plan, components, databases=DATABASES, say=kwargs.pop("say", lambda _: None), **kwargs
    )


def again(mine, upgrade_id, components, **kwargs):
    arguments = dict(
        expect="u1:approved", identity=IDENTITY, databases=DATABASES, target="9.9.9"
    )  # fmt: skip
    arguments.update(kwargs)
    return ua.resume(mine, upgrade_id, lambda _: components, say=lambda _: None, **arguments)


def stopped(call):
    with pytest.raises(ua.Stop) as caught:
        call()
    return caught.value


def only_upgrade(mine):
    ((upgrade_id, _, _),) = mine.unfinished()
    return upgrade_id


def done(world):
    return set(world.state.values()) == {"after"}


def test_an_approved_upgrade_runs_once_in_order(mine):
    world = World()
    upgrade_id = run(mine, fakes(world))
    assert done(world) and world.writes == [
        (name, phase)
        for name in ["source:b", "source:a", "setup", "notifier:cdc_ops", "dive:cdc_ops"]
        for phase, _ in COMPONENTS[name]
    ]  # sources in the order given, then Setup, the notifier, the Dive
    assert mine.upgrade(upgrade_id)["state"] == "finished" and mine.unfinished() == []
    assert run(mine, [], plan=a_plan(sources=[])) is None


@pytest.mark.parametrize(
    "arguments, state",
    [
        (dict(plan=a_plan(blocked=[1], digest=None)), "conflict"),
        (dict(plan=a_plan(unknown=[1], digest=None)), "unknown"),
        (dict(expect="u1:other"), "conflict"),  # the plan moved since it was reviewed
        (dict(plan=a_plan(sources=[dict(source="a", action="create")])), "conflict"),
    ],
)
def test_a_refused_approval_writes_nothing_and_creates_no_table(stores, mine, arguments, state):
    world, before = World(), tables(stores[0])
    assert stopped(lambda: run(mine, fakes(world), **arguments)).state == state
    assert world.writes == [] and tables(stores[0]) == before


def test_sources_need_the_operations_database_their_deploy_writes(stores, mine):
    world, before = World(), tables(stores[0])
    other = dict(database="cdc_internal", ops_database="elsewhere")
    call = lambda: ua.apply(  # noqa: E731
        mine, a_plan(), fakes(world), expect="u1:approved", databases=other
    )
    assert stopped(call).code == 2 and world.writes == [] and tables(stores[0]) == before


@pytest.mark.parametrize("how", [
    "raises before the call", "lands, then raises", "lands, then the process dies",
    "the claim is lost just before the call",
])  # fmt: skip
@pytest.mark.parametrize("effect", EFFECTS, ids=lambda e: f"{e[0]}-{e[1]}")
def test_resume_converges_after_a_failure_at_every_write(clients, monkeypatch, effect, how):
    mine, other = clients
    world, taken = World(), []

    def lose(at):
        if at == effect and how.startswith("the claim") and not taken:
            taken.append(other.take(only_upgrade(other)))  # watches a full TTL first
            taken[0].release()

    for method in ("record", "release"):
        real = getattr(jn.Claim, method)

        def alive(self, *args, real=real, **kwargs):
            if world.dead:
                self.stop()  # a dead process beats no more
            else:
                real(self, *args, **kwargs)

        monkeypatch.setattr(jn.Claim, method, alive)
    if not how.startswith("the claim"):
        world.fault = (effect, how)
    first = lambda: run(mine, fakes(world, on_before_write=lose))  # noqa: E731
    if how == "lands, then the process dies":
        with pytest.raises(Died):
            first()
        world.dead = False
    else:
        assert stopped(first).state == "unknown"
    sent = world.writes.count(effect)
    assert sent == (1 if how.startswith("lands") else 0), "a lost claim sends nothing"
    upgrade_id, started = only_upgrade(mine), mine.clock()
    again(mine, upgrade_id, fakes(world))
    assert done(world) and mine.upgrade(upgrade_id)["state"] == "finished"
    assert collections.Counter(world.writes) == {e: 1 for e in EFFECTS}  # once each
    if how != "the claim is lost just before the call":  # its intent was left open too
        assert mine.clock() - started >= ua.SETTLE_S
    assert mine.open_intents(list(COMPONENTS)) == []


def test_a_clean_resume_neither_waits_nor_repeats(mine):
    world = World()
    world.state["setup", "schema"] = "changed by someone"
    assert stopped(lambda: run(mine, fakes(world))).code == 2
    upgrade_id, writes = only_upgrade(mine), list(world.writes)
    assert mine.unfinished() == [(upgrade_id, "9.9.9", True)]  # released
    # Still neither: a conflict again, and nothing further is sent.
    assert stopped(lambda: again(mine, upgrade_id, fakes(world))).code == 2
    assert world.writes == writes
    world.state["setup", "schema"] = "before"
    started = mine.clock()
    again(mine, upgrade_id, fakes(world))
    assert done(world) and mine.clock() == started and len(set(world.writes)) == len(world.writes)


def test_live_state_wins_over_the_journal(mine):
    world = World()
    world.state["dive:cdc_ops", "dive"] = "changed by someone"
    stopped(lambda: run(mine, fakes(world)))
    upgrade_id = only_upgrade(mine)
    world.state["source:a", "file"] = "before"  # the journal says done
    world.state["dive:cdc_ops", "dive"] = "before"
    again(mine, upgrade_id, fakes(world))
    assert done(world) and world.writes.count(("source:a", "file")) == 2


@pytest.mark.parametrize(
    "change",
    [
        dict(expect="u1:other"),
        dict(target="9.9.10"),
        dict(identity=SimpleNamespace(org_id="o2", region="r1", username="owner")),
        dict(databases=dict(database="other", ops_database="cdc_ops")),
        dict(components=1),
        dict(identity=SimpleNamespace(org_id="o1", region="r1", username="someone")),
    ],
    ids=["digest", "release", "organization", "databases", "component removed", "user"],
)
def test_resume_refuses_and_sends_nothing(mine, change):
    world = World()
    world.fault = (("source:b", "flight"), "raises before the call")
    stopped(lambda: run(mine, fakes(world)))
    upgrade_id, events = only_upgrade(mine), mine.events(only_upgrade(mine))
    components = fakes(world)[change.pop("components", 0) :]
    assert stopped(lambda: again(mine, upgrade_id, components, **change)).code == 2
    assert world.writes == [] and mine.events(upgrade_id) == events
    assert stopped(lambda: again(mine, "nope", fakes(world))).code == 2


def test_two_clients_on_a_shared_component_one_proceeds_one_stops(clients):
    mine, other = clients
    world, theirs, outcome = World(), World(), []

    def second(effect):
        if not outcome:
            only_setup = [Fake(theirs, "setup")]
            outcome.append(stopped(lambda: run(other, only_setup, plan=a_plan(sources=[]))))

    run(mine, fakes(world, on_before_write=second))
    assert done(world) and theirs.writes == []
    assert outcome[0].code == 2 and outcome[0].upgrade_id is not None


def test_abandon_writes_only_the_journal_and_the_next_upgrade_waits(mine):
    world = World()
    world.fault = (("source:b", "registry"), "lands, then raises")
    stopped(lambda: run(mine, fakes(world)))
    upgrade_id, writes = only_upgrade(mine), list(world.writes)
    carried = ua.abandon(mine, upgrade_id)
    assert [(e["component"], e["phase"]) for e in carried] == [
        ("source:b", "flight"), ("source:b", "file"),
    ]  # fmt: skip
    assert world.writes == writes and mine.upgrade(upgrade_id)["state"] == "abandoned"
    assert stopped(lambda: ua.abandon(mine, upgrade_id)).code == 2
    started = mine.clock()
    run(mine, fakes(world))  # the abandoned upgrade's open effect is watched first
    assert mine.clock() - started >= ua.SETTLE_S and done(world)
    assert len(set(world.writes)) == len(world.writes)


def test_a_guarded_object_checks_before_every_call():
    class Claim:
        held = True

        def check(self):
            if not self.held:
                raise jn.Lost("x")

    claim, world = Claim(), World()
    guarded = ua.Guarded(world, claim)
    assert guarded.read(("setup", "schema")) == "before" and guarded.writes == []
    claim.held = False
    with pytest.raises(jn.Lost):
        guarded.write(("setup", "schema"))
    assert world.writes == []


@pytest.mark.parametrize("part", [
    dict(sources=[dict(source="c", action="update")]),
    dict(shared=[dict(component="dive", action="update")]),
    dict(shared=[dict(component="setup", action="update")]),
])  # fmt: skip
def test_an_update_without_a_component_refuses_the_whole_plan(stores, mine, part):
    world, before = World(), tables(stores[0])
    only_source = [Fake(world, "source:a")]
    assert stopped(lambda: run(mine, only_source, plan=a_plan(**part))).code == 2
    assert world.writes == [] and tables(stores[0]) == before


def test_a_component_named_twice_is_refused(stores, mine):
    world, before = World(), tables(stores[0])
    twice = [Fake(world, "setup"), Fake(world, "setup")]
    assert stopped(lambda: run(mine, twice, plan=a_plan(sources=[]))).code == 2
    assert world.writes == [] and tables(stores[0]) == before


def test_a_component_that_swallows_a_lost_claim_is_not_reported_done(mine):
    class Swallows(Fake):
        def apply(self, journal, guard):
            try:
                super().apply(journal, guard)
            except jn.Lost:  # as a write whose failure is only a warning might
                pass

    world, said = World(), []
    lose = lambda _: mine.sleep(jn.TTL_S)  # noqa: E731
    dive = Swallows(world, "dive:cdc_ops", on_before_write=lose)
    stop = stopped(lambda: run(mine, [dive], plan=a_plan(sources=[]), say=said.append))
    assert stop.state == "unknown" and "lost its claim" in stop.reason
    assert world.writes == [] and "dive:cdc_ops: done" not in said
    assert mine.upgrade(only_upgrade(mine))["state"] == "open"


def test_a_flight_recorded_done_is_never_written_again(mine):
    """A schedule-only step: switched off again by the owner, the Flight reads as before."""
    world = World()
    world.fault = (("dive:cdc_ops", "dive"), "raises before the call")
    stopped(lambda: run(mine, fakes(world)))
    upgrade_id, writes = only_upgrade(mine), list(world.writes)
    world.state["notifier:cdc_ops", "flight"] = "before"
    stop = stopped(lambda: again(mine, upgrade_id, fakes(world)))
    assert (stop.state, stop.code) == ("conflict", 2)
    assert stop.reason.startswith("the notifier: its Flight was upgraded")
    assert "abandon" in stop.reason
    assert world.writes == writes and world.state["notifier:cdc_ops", "flight"] == "before"
    assert mine.upgrade(upgrade_id)["state"] == "open"


@pytest.mark.parametrize(
    "plan, expect, said",
    [
        (a_plan("u2:approved"), "u1:approved", "another release's preview: preview again"),
        (
            a_plan(sources=[dict(source="shop", action="update", by_hand="0.5.3")]),
            "u1:approved",
            "upgrade these sources by hand first (docs/upgrading.md): shop",
        ),
    ],
)
def test_an_older_releases_digest_or_source_is_refused(plan, expect, said):
    with pytest.raises(ua.Stop) as raised:
        ua.apply(None, plan, [], expect=expect, databases=DATABASES)
    assert raised.value.code == 2 and said in str(raised.value)


@pytest.mark.parametrize(
    "component, phase, command, said",
    [
        ("source:orders", "flight", "apply", "source orders: its apply Flight"),
        ("source:orders", "file", None, "source orders: its saved deploy file"),
        ("source:orders", "releases", None, "source orders: its release records"),
        ("setup", "flight", "setup", 'the "Setup" Flight'),
        ("setup", "schema", None, 'the "Setup" Flight: the operations tables and columns'),
        ("notifier:cdc_ops", "registry", None, "the notifier: its rows in cdc_ops"),
        ("dive:cdc_ops", "content", None, "the Dive: its source and share"),
        ("dive:cdc_ops", "inventory", None, "the Dive"),
    ],
)
def test_a_component_and_a_phase_are_named_in_owner_words(component, phase, command, said):
    of = ua.thing(component, phase, command)
    assert ": ".join(filter(None, (ua.named(component), of))) == said


@pytest.mark.parametrize(
    "state, line",
    [
        (ua.CONFLICT, "Put it back as approved and resume, or abandon this upgrade"),
        (ua.UNKNOWN, "Resume to check again."),
    ],
)
def test_a_stop_ends_by_saying_what_to_do(state, line):
    assert ua.CLOSING[state].startswith("Nothing more will be written. ")
    assert line in ua.CLOSING[state]
