"""Carry out an approved installation upgrade, finish one, or close one, over the upgrade
journal (deploy/journal.py). No command calls it yet (dev-docs/installation.md, "The upgrade
journal").

A component is one thing that is upgraded: `name` ("source:<id>", "setup", "notifier:<db>"
or "dive:<db>", which is also the resource it claims) and `apply(journal, guard)`. It writes
only through objects passed through `guard`, records `journal.intent(phase)` before each
write and `journal.done(phase, evidence)` after reading it back, compares live state itself,
and raises ComponentStopped on anything it can't prove. The executor adds the order, the
approval checks, the claims and the waits."""

import uuid

from cdc_flight.deploy import journal as jn

CONFLICT, UNKNOWN = "conflict", "unknown"
EXITS = {CONFLICT: 2, UNKNOWN: 3}
# How long an effect another attempt left open is watched before anything writes there.
SETTLE_S = 300
ORDER = ("source", "setup", "notifier", "dive")
_REFUSED = {
    "no_database": (CONFLICT, "there is no cdc_deploy database (docs/setup-manual.md, step 7)"),
    "unknown_schema": (CONFLICT, "another release wrote the upgrade journal"),
    "unknown_upgrade": (CONFLICT, "there is no such upgrade"),
    "closed": (CONFLICT, "the upgrade is already closed"),
    "claimed": (CONFLICT, "an unfinished upgrade has one of these components"),
    "held": (UNKNOWN, "another process is working on it"),
}


class Stop(Exception):
    """The command ends here: `state` conflict (exit 2) or unknown (exit 3)."""

    def __init__(self, state, reason, upgrade_id=None):
        super().__init__(reason)
        self.state, self.reason, self.upgrade_id = state, reason, upgrade_id
        self.code = EXITS[state]


class ComponentStopped(Exception):
    """A component couldn't go on: `state` conflict or unknown, and why, in our own words."""

    def __init__(self, state, reason):
        super().__init__(reason)
        self.state, self.reason = state, reason


class Guarded:
    """`target` for a component's use: every method call first checks that this process
    still holds its claim (jn.Claim.check)."""

    def __init__(self, target, claim):
        self._target, self._claim = target, claim

    def __getattr__(self, name):
        value = getattr(self._target, name)
        if not callable(value):
            return value

        def call(*args, **kwargs):
            self._claim.check()
            return value(*args, **kwargs)

        return call


class ComponentJournal:
    """A component's journal: its events carry the component's name."""

    def __init__(self, claim, component):
        self.claim, self.component = claim, component

    def beat(self):
        """Keep the claim while a component waits."""
        self.claim.renew()

    def intent(self, phase):
        command = phase.command or ""
        if phase.name == "flight" and self._done(phase.name, command):
            # Someone changed it back after this upgrade wrote it (a schedule makes no new
            # version, so it can read as not yet done): the owner decides. The journal never
            # lets anything pass; it may only make a decision stricter.
            what = f"the {command} Flight" if command else "its Flight"
            raise ComponentStopped(
                CONFLICT,
                f"{what} was upgraded and has since been changed back: put it back as upgraded "
                "and resume, or abandon this upgrade, preview and apply again",
            )
        self.claim.record("intent", self.component, phase.name, command)

    def _done(self, phase, command):
        return any(
            (e["component"], e["phase"], e["command"], e["kind"])
            == (self.component, phase, command, "done")
            for e in self.claim.journal.events(self.claim.upgrade_id)
        )

    def done(self, phase, evidence):
        self.claim.record("done", self.component, phase.name, phase.command or "", evidence)


def ordered(components):
    """Sources in the order given, then Setup, the notifier and the Dive."""
    return sorted(components, key=lambda c: ORDER.index(c.name.split(":")[0]))


def _refused(exc, upgrade_id=None):
    state, reason = _REFUSED[exc.code]
    return Stop(state, reason, exc.upgrade_id or upgrade_id)


def _uncovered(plan, names, ops_database):
    """The resources the plan would update that no component carries out."""
    updated = [f"source:{p['source']}" for p in plan["sources"] if p["action"] == "update"]
    updated += [
        p["component"] if p["component"] == "setup" else f"{p['component']}:{ops_database}"
        for p in plan["shared"]
        if p["action"] == "update"
    ]
    return sorted(set(updated) - set(names))


def apply(journal, plan, components, *, expect, databases, say=print):
    """Approve `plan` (installation_plan.assemble()'s, from the same pass as `components`,
    which carry their approval records as `.approval`) and carry it out. `databases`: the
    installation's {database, ops_database}. Every refusal here creates no table. Returns the
    upgrade's id, or None when there was nothing to upgrade."""
    if plan["blocked"]:
        raise Stop(CONFLICT, "the plan has blocked components")
    if plan["unknown"] or not plan["digest"]:
        raise Stop(UNKNOWN, "the plan has components it couldn't read")
    if expect and expect.split(":")[0] != plan["digest"].split(":")[0]:
        reason = "that digest is from another release's preview: preview again"
        raise Stop(CONFLICT, reason)
    if plan["digest"] != expect:
        raise Stop(CONFLICT, "the plan differs from the approved digest: review it again")
    parts = [*plan["sources"], *plan["shared"]]
    if any(part["action"] == "create" for part in parts):
        raise Stop(CONFLICT, "an upgrade creates nothing: install what the plan would create first")
    if by_hand := [p["source"] for p in plan["sources"] if p.get("by_hand")]:
        raise Stop(CONFLICT, f"upgrade by hand first (docs/upgrading.md): {', '.join(by_hand)}")
    names = [c.name for c in components]
    if len(set(names)) != len(names):
        raise Stop(CONFLICT, "a component is named twice")
    if missing := _uncovered(plan, names, databases["ops_database"]):
        raise Stop(CONFLICT, f"this release can't carry out: {', '.join(missing)}")
    if not components:
        return None
    if databases["ops_database"] != "cdc_ops" and any(
        c.name.startswith("source:") for c in components
    ):
        raise Stop(CONFLICT, "a source's deploy writes cdc_ops only: ops_database names another")
    upgrade_id = uuid.uuid4().hex[:12]
    seen = plan["observed"]
    record = dict(
        org_id=seen["org_id"],
        region=seen["region"],
        actor=seen["user"],
        target=plan["target"],
        digest=plan["digest"],
        plan=dict(envelope=plan, databases=databases),
        approvals={c.name: c.approval for c in components},
    )
    first_seen = journal.clock()
    try:
        claim = journal.open(upgrade_id, record, names)
    except jn.Refused as exc:
        raise _refused(exc) from None
    say(f"upgrade {upgrade_id}: approved")
    _run(journal, claim, components, first_seen, say)
    return upgrade_id


def resume(journal, upgrade_id, build, *, expect, identity, databases, target, say=print):
    """Finish an open upgrade. `build(approvals)` gives its components from the installation
    file as it is now; `expect` is the digest that was approved. Nothing compares a fresh
    digest: each component proves that what is left is what was approved, or stops."""
    try:
        row = journal.upgrade(upgrade_id) if journal.exists() else None
    except jn.Refused as exc:
        raise _refused(exc, upgrade_id) from None
    if row is None:
        raise Stop(CONFLICT, "there is no such upgrade", upgrade_id)
    if row["state"] != "open":
        raise Stop(CONFLICT, "the upgrade is already closed", upgrade_id)
    if row["digest"] != expect:
        raise Stop(CONFLICT, "--expect isn't the digest that was approved", upgrade_id)
    if row["target"] != target:
        raise Stop(CONFLICT, f"it upgrades to {row['target']}: run that release", upgrade_id)
    if (row["org_id"], row["region"]) != (identity.org_id, identity.region):
        raise Stop(CONFLICT, "it was approved in another organization or region", upgrade_id)
    if row["actor"] != identity.username:
        raise Stop(CONFLICT, "another user approved it", upgrade_id)
    if row["plan"]["databases"] != databases:
        raise Stop(CONFLICT, "the installation file names other databases", upgrade_id)
    components = build(row["approvals"])
    missing = sorted(set(row["approvals"]) - {c.name for c in components})
    if missing:
        reason = f"the installation file no longer manages: {', '.join(missing)}"
        raise Stop(CONFLICT, reason, upgrade_id)
    first_seen = journal.clock()
    try:
        claim = journal.take(upgrade_id)
    except jn.Refused as exc:
        raise _refused(exc, upgrade_id) from None
    _run(journal, claim, [c for c in components if c.name in row["approvals"]], first_seen, say)


def abandon(journal, upgrade_id):
    """Close an open upgrade without finishing it. It writes only the journal and undoes
    nothing. Returns its `done` events, what had been carried out."""
    try:
        claim = journal.take(upgrade_id)
        claim.close("abandoned")
    except jn.Refused as exc:
        raise _refused(exc, upgrade_id) from None
    except jn.Lost:
        raise Stop(UNKNOWN, "another process is working on it", upgrade_id) from None
    return [e for e in journal.events(upgrade_id) if e["kind"] == "done"]


def _settle(journal, claim, names, first_seen, say):
    """Watch the effects earlier attempts left open for SETTLE_S before writing anything."""
    intents = journal.open_intents(names)
    if not intents:
        return
    for e in intents:
        what = " ".join(filter(None, (e["component"], e["phase"], e["command"])))
        say(f"waiting: {what} was left open at {e['recorded_at']} (its writer's clock)")
    while (left := first_seen + SETTLE_S - journal.clock()) > 0:
        say(f"waiting {int(left)} s more for it to settle")
        journal.sleep(min(jn.BEAT_S, left))
        claim.renew()
    for e in intents:
        of = dict(upgrade_id=e["upgrade_id"], seq=e["seq"])
        claim.record("settled", e["component"], e["phase"], e["command"], of)


def _run(journal, claim, components, first_seen, say):
    upgrade_id, current = claim.upgrade_id, None

    def lost():
        claim.stop()
        return Stop(UNKNOWN, "this process lost its claim; nothing more was sent", upgrade_id)

    def stop(evidence):
        """Record why and give the claims up, so the next run needn't wait for them."""
        try:
            if current is not None:
                claim.record("stopped", current, "apply", evidence=evidence)
            claim.release()
        except Exception:  # the next run takes the claims after watching them
            claim.stop()

    claim.start()
    try:
        _settle(journal, claim, [c.name for c in components], first_seen, say)
        for component in ordered(components):
            current = component.name
            component.apply(ComponentJournal(claim, current), lambda t: Guarded(t, claim))
            if claim.lost:  # a component may report a refused write as its own stop
                raise jn.Lost(upgrade_id)
            say(f"{current}: done")
        claim.close("finished")
    except jn.Lost:
        raise lost() from None
    except ComponentStopped as exc:
        if claim.lost:
            raise lost() from None
        stop(dict(state=exc.state, reason=exc.reason))
        raise Stop(exc.state, f"{current}: {exc.reason}", upgrade_id) from None
    except BaseException as exc:
        if claim.lost:
            raise lost() from None
        stop(dict(error=type(exc).__name__))
        if not isinstance(exc, Exception):
            raise
        reason = f"{current or 'the upgrade'}: failed ({type(exc).__name__})"
        raise Stop(UNKNOWN, reason, upgrade_id) from None
