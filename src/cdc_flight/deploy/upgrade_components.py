"""The upgrade's four components, over the adapters that carry each part out.

build() makes the plan and the approvals, and plans once more to see that nothing moved meanwhile;
rebuild() makes the same components again from the approvals the journal stored. Nothing here is a command."""

import dataclasses
import time

from cdc_flight.deploy import (
    deploy_flights,
    deploy_notifier,
    deploy_store,
    dive_adapter,
    installation_file,
    installation_identity,
    installation_plan,
    manifest,
    notifier_adapter,
    setup_adapter,
    source_adapter,
    source_inventory,
    transitions,
)
from cdc_flight.deploy.upgrade_apply import (
    CONFLICT,
    UNKNOWN,
    ComponentStopped,
    Stop,
    named,
    thing,
)

ADAPTERS = {
    "source": source_adapter,
    "setup": setup_adapter,
    "notifier": notifier_adapter,
    "dive": dive_adapter,
}


@dataclasses.dataclass(frozen=True)
class Env:
    """What the components write through, and how they wait."""

    motherduck: object
    store: object
    installation: object
    clock: object = time.monotonic
    sleep: object = time.sleep
    say: object = print


class Component:
    def __init__(self, env, name, approval, approved):
        """`approval`: what the journal stores. `approved`: the adapter's Approval in it."""
        self.env, self.name, self.approval, self.approved = env, name, approval, approved

    def apply(self, journal, guard):
        try:
            self._apply(journal, guard)
        except (
            source_adapter.Stopped,
            setup_adapter.Stopped,
            notifier_adapter.Stopped,
            dive_adapter.Stopped,
        ) as exc:
            state = CONFLICT if any(p.state == CONFLICT for p in exc.phases) else UNKNOWN
            reason = "; ".join(self._said(phase) for phase in exc.phases)
            raise ComponentStopped(state, reason) from None

    def _said(self, phase):
        what = thing(self.name, phase.name, phase.command)
        return f"{what}: {phase.reason}" if what else phase.reason


class Source(Component):
    """A source's Flights, saved file and records."""

    def __init__(self, env, name, approval, approved, override):
        super().__init__(env, name, approval, approved)
        self.override = override

    def _gates(self):
        """What this upgrade switches on: the approved release records against the target's."""
        recorded = self.approved.releases
        if recorded is None:  # no store: nothing runs that a level would switch
            return []
        levels = manifest.facts(self.approved.version)["levels"]
        after = {command: levels[command] for command in self.approved.steps if command in levels}
        return transitions.crossed({c: level for c, (level, _) in recorded.items()}, after)

    def _apply(self, journal, guard):
        first, later = transitions.waited_for(self._gates())
        self._wait(journal, first)
        source_adapter.apply(
            guard(self.env.motherduck),
            guard(self.env.store),
            self.approved,
            _BeforeReleases(journal, lambda: self._wait(journal, later)),
            org=self.env.installation.org,
            override=self.override,
        )

    def _new_code(self, commands):
        """{flight id: the first version with the new code, None while it has none yet}."""
        out = {}
        for command in commands:
            step = self.approved.steps.get(command)
            if not (step and step["flight_id"]):
                continue
            current = self.env.motherduck.state(step["flight_id"])[0]["current_version"]
            # The approval holds the version as text (inspection.before), md.state an int.
            waiting = step["action"] == "update" and str(current) == step["version"]
            out[step["flight_id"]] = None if waiting else current
        return out

    def _wait(self, journal, commands):
        flights = self._new_code(commands)
        if not flights:
            return
        its = {
            step["flight_id"]: f"{command} Flight" for command, step in self.approved.steps.items()
        }
        try:
            transitions.wait_for_old_runs(
                self.env.motherduck.runs,
                flights,
                clock=self.env.clock,
                sleep=self.env.sleep,
                beat=journal.beat,
                say=self.env.say,
                name=lambda flight: f"{named(self.name)}'s {its[flight]}",
            )
        except transitions.StillRunning as exc:
            # The stop is already under the source's name.
            left = transitions.StillRunning(exc.runs, lambda flight: f"its {its[flight]}")
            raise ComponentStopped(
                CONFLICT,
                f"old code is still running: {left}",
                closing="Nothing more will be written. Resume when it has ended.",
            ) from None


class _BeforeReleases:
    """The component's journal, waiting before the releases records are written."""

    def __init__(self, journal, wait):
        self.journal, self.wait = journal, wait

    def intent(self, phase):
        if phase.name == "releases":
            self.wait()
        self.journal.intent(phase)

    def done(self, phase, evidence):
        self.journal.done(phase, evidence)


class Setup(Component):
    def _apply(self, journal, guard):
        dive = self.env.installation.dive
        setup_adapter.apply(guard(self.env.motherduck), self.approved, journal, dive, guard=guard)


class Notifier(Component):
    def _apply(self, journal, guard):
        nf = deploy_notifier.load(self.env.installation.notifier.file)
        notifier_adapter.apply(guard(self.env.motherduck), self.approved, journal, nf)


class Dive(Component):
    def _apply(self, journal, guard):
        dive, owner = self.env.installation.dive, self.env.installation.owner
        md = guard(self.env.motherduck)
        dive_adapter.apply(md, self.approved, journal, dive, owner, guard=guard)


def _override(installation, source):
    path = installation.overrides.get(source)
    return None if path is None else path.read_text()


def _source(env, name, record):
    approved = source_adapter.Approval(**record["approval"])
    return Source(env, name, record, approved, _override(env.installation, approved.source))


SHARED = {"setup": Setup, "notifier": Notifier, "dive": Dive}


def rebuild(env, approvals):
    """The components of the journal's stored `approvals`, for the parts the installation file
    still manages."""
    out = []
    for name, record in approvals.items():
        if name.startswith("source:"):
            if name.removeprefix("source:") in env.installation.sources:
                out.append(_source(env, name, record))
            continue
        kind = name.split(":")[0]
        if getattr(env.installation, kind).mode == installation_file.MANAGED:
            approved = ADAPTERS[kind].Approval(**record["approval"])
            out.append(SHARED[kind](env, name, record, approved))
    return out


def _as_shown(approved, step, binds):
    """Whether an approval holds what the plan showed: the content and the live state before,
    of each Flight or of the Dive, and the columns Setup adds."""
    if hasattr(approved, "content") and approved.content != step.content:
        return False
    if hasattr(approved, "schema") and list(approved.schema) != list(binds["schema"]):
        return False
    if hasattr(approved, "steps"):  # a source: a version and a fingerprint of each Flight
        return all(
            (one["version"], one["fingerprint"])
            == (step.before.get(f"{command}:version"), step.before.get(f"{command}:live"))
            for command, one in approved.steps.items()
        )
    return all(step.before.get(key) == value for key, value in approved.before.items())


def _approval(name, step, binds, approve):
    """approve(), Stop when it refuses or approves other than what the plan showed."""
    try:
        approved = approve()
    except (source_adapter.Refused, setup_adapter.Refused, notifier_adapter.Refused,
            dive_adapter.Refused) as exc:  # fmt: skip
        raise Stop(CONFLICT, f"{named(name)}: {exc}") from None
    if not _as_shown(approved, step, binds):
        raise Stop(CONFLICT, f"{named(name)} changed while it was being approved: preview again")
    return approved


def build(con, installation, version, **waiting):
    """(the plan, its components) on an open connection: what `upgrade_apply.apply()` takes.
    A part the plan doesn't update gets no component. An unapprovable plan has none."""
    identity = installation_identity.check(con, installation)
    env = Env(deploy_flights.MD(con), deploy_store.Store(con), installation, **waiting)
    md, store = env.motherduck, env.store

    def look():
        sources, registers, unselected = installation_plan.source_steps(
            md, store, installation, version
        )
        shared = installation_plan.shared_steps(md, installation, version, version, registers)
        plan = installation_plan.assemble(
            identity, installation, version, sources, shared, unselected
        )
        return plan, sources, registers, shared

    plan, sources, registers, shared = look()
    if not plan["digest"]:
        return plan, []
    ops = installation.ops_database
    moving = [source for source, step, _ in sources if step.action == "update"]
    found = {}
    if moving:
        found = {
            one.source: one
            for one in source_inventory.inventory(
                md,
                store,
                moving,
                org=installation.org,
                target=version,
                ops_database=ops,
                database=installation.database,
                overrides=installation.overrides,
            ).sources
        }
    out = []
    steps = {source: step for source, step, _ in sources}
    for source in moving:
        name, one = f"source:{source}", found[source]
        approved = _approval(
            name, steps[source], {}, lambda one=one: source_adapter.approve(md, store, one, version)
        )
        out.append(_source(env, name, dict(approval=dataclasses.asdict(approved))))
    upgrading = dict(registers)
    parts = {name: step for name, _, step, _ in shared if step is not None}
    bound = {name: binds for name, _, _, binds in shared}
    if "setup" in parts and parts["setup"].action != "unchanged":
        upgrading["*"] = {"setup"}
    approvers = {
        "setup": lambda: setup_adapter.approve(md, version, version, installation.dive),
        "notifier": lambda: notifier_adapter.approve(
            md, deploy_notifier.load(installation.notifier.file)
        ),
        "dive": lambda: dive_adapter.approve(
            md,
            installation.dive,
            installation.owner,
            database=ops,
            upgrading=upgrading,
        ),
    }
    for kind, step in parts.items():
        if step.action != "update":
            continue
        name = kind if kind == "setup" else f"{kind}:{ops}"
        approved = _approval(name, step, bound[kind], approvers[kind])
        record = dict(approval=dataclasses.asdict(approved))
        out.append(SHARED[kind](env, name, record, approved))
    # An approval reads again: an edit made meanwhile would be approved without being shown.
    if look()[0]["digest"] != plan["digest"]:
        raise Stop(CONFLICT, "the installation changed while it was being approved: preview again")
    return plan, out
