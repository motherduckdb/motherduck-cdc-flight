"""The operations Dive's upgrade as an approval, a comparison with it and its apply, in the source
adapter's terms (deploy/source_adapter.py). `deploy_dive.dive_statements()` updates a Dive in two
statements, so there are two phases, each judged alone: "content" (the source and the share it
reads) and "metadata" (title and description). An upgrade never creates a Dive: the approval binds
its id. `deploy_dive.planned()` (the installation's plan) is the preview and the gate before each
write; `approve()` and `compare()` only read."""

import dataclasses

from cdc_flight.deploy import deploy_dive, inspection, setup_adapter
from cdc_flight.deploy.source_adapter import (
    CONFLICT,
    DONE,
    OPS_DATABASE,
    TODO,
    UNKNOWN,
    Phase,
    Refused,
    Result,
    Stopped,
    _read_back,
    _still_to_do,
    _Told,
    _write,
)

# What of deploy_dive.planned()'s `before` an approval binds.
BEFORE = ("current_version", "source", "share", "description")


@dataclasses.dataclass(frozen=True)
class Approval:
    """Plain values only: a journal can store them. No share URL: a fingerprint of it."""

    dive_id: str
    rendered: str  # fingerprint of the source a deploy of this release writes
    description: str  # fingerprint of the description it writes
    share: str  # fingerprint of the share it binds
    remove_buttons: tuple  # [dive] remove_buttons as approved
    upgrading: tuple  # the sources ("*": Setup) the same upgrade moves first
    mappings: str  # fingerprint of the action Flights of every other source (_mappings)
    before: dict  # the live Dive's {current_version, source, share, description}


def _rendered(component, owner):
    return deploy_dive.fingerprint(deploy_dive.render(component.share, owner=owner))


def _description():
    return deploy_dive._digest(deploy_dive.description())


def _planned(md, component, owner, database, upgrading):
    """deploy_dive's planned step, BLOCKED where an upgrade can't apply it."""
    if database != OPS_DATABASE:
        reason = f"an upgrade writes only the operations database {OPS_DATABASE}"
        return inspection.PlannedStep(inspection.BLOCKED, reason)
    if component.title is None or component.share is None:
        reason = "the installation file's [dive] has no title or share"
        return inspection.PlannedStep(inspection.BLOCKED, reason)
    return deploy_dive.planned(
        md.con,
        title=component.title,
        database=database,
        share=component.share,
        expect_user=owner,
        upgrading=upgrading,
        remove_buttons=component.remove_buttons,
    )


def _mappings(md, component, owner, upgrading):
    """Which Flights the Dive runs for the sources not in `upgrading`, or None where unread.
    Ids built into the live Dive are left out: rewriting its source drops them, which is what
    [dive] remove_buttons governs."""
    found = deploy_dive.inspect(
        md.con,
        title=component.title,
        database=OPS_DATABASE,
        share=component.share,
        expect_user=owner,
    )
    if found.sources is None:
        return None
    return deploy_dive._digest(
        sorted(
            (source, flight.command, flight.flight_id)
            for source, flights in found.sources.items()
            if source not in upgrading
            for flight in flights
            if flight.mapped_by != "bundle"
        )
    )


def approve(md, component, owner, *, database=OPS_DATABASE, upgrading=None):
    """The Approval of the Dive step of an upgrade; Refused unless it can be applied.
    `component`: the installation file's [dive]. `upgrading`: deploy_dive.planned()'s, the
    sources the same upgrade moves first."""
    step = _planned(md, component, owner, database, upgrading)
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        raise Refused(step.reason or "the Dive can't be upgraded: preview shows why")
    mappings = _mappings(md, component, owner, upgrading or ())
    if mappings is None:
        raise Refused("couldn't read the action Flights")
    return Approval(
        dive_id=step.id,
        rendered=_rendered(component, owner),
        description=_description(),
        share=deploy_dive._digest(component.share),
        remove_buttons=tuple(component.remove_buttons),
        upgrading=tuple(sorted(upgrading or ())),
        mappings=mappings,
        before={k: step.before[k] for k in BEFORE},
    )


def _live(md, approval, component, owner):
    """(state, reason, the planned step): whether the Dive may be written now. Checked with
    nothing left to upgrade: the sources and the Setup Flight go first."""
    step = _planned(md, component, owner, OPS_DATABASE, None)
    if step.action == inspection.UNKNOWN:
        return UNKNOWN, step.reason, step
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        return CONFLICT, step.reason, step
    reason = None
    if step.id != approval.dive_id:
        reason = "it's another Dive than the approved one"
    elif tuple(component.remove_buttons) != tuple(approval.remove_buttons):  # a list once stored
        reason = "[dive] remove_buttons isn't as approved"
    elif (  # the rendered source holds the share
        _rendered(component, owner) != approval.rendered or _description() != approval.description
    ):
        reason = "this tool or the file would deploy something else than was approved"
    else:
        # The Flights of what this upgrade doesn't move, as approved: which the Dive runs.
        mappings = _mappings(md, component, owner, approval.upgrading)
        if mappings is None:
            return UNKNOWN, "couldn't read the action Flights", step
        if mappings != approval.mappings:
            reason = "the action Flights the Dive can run aren't as approved"
    return (CONFLICT, reason, step) if reason else (None, None, step)


def _content(md, approval, component, owner):
    state, reason, step = _live(md, approval, component, owner)
    if state:
        return state, reason
    now = step.before
    if now["source"] == approval.rendered and now["share"] == approval.share:
        return DONE, None
    if all(now[k] == approval.before[k] for k in ("current_version", "source", "share")):
        # the Dive names every operations column of this release: the Setup step makes them
        missing = [n for n in setup_adapter.missing_schema(md) if n.startswith(f"{OPS_DATABASE}.")]
        if missing:
            return CONFLICT, f"the Dive would read what is missing: {', '.join(missing)}"
        return TODO, None
    return CONFLICT, "the Dive's source or share is neither as before nor as approved"


def _metadata(md, approval, component, owner):
    state, reason, step = _live(md, approval, component, owner)
    if state:
        return state, reason
    if step.before["description"] == approval.description:
        return DONE, None
    if step.before["description"] == approval.before["description"]:
        return TODO, None
    return CONFLICT, "the Dive's description is neither as before nor as approved"


PHASES = {"content": _content, "metadata": _metadata}


def compare(md, approval, component, owner):
    """[Phase] of the Dive step against the live state: "content", then "metadata"."""
    try:
        return [
            Phase(name, None, *judge(md, approval, component, owner))
            for name, judge in PHASES.items()
        ]
    except (Exception, SystemExit) as exc:
        reason = f"a read failed ({type(exc).__name__})"
        return [Phase("inventory", None, UNKNOWN, reason)]


def apply(md, approval, journal, component, owner, *, guard=lambda con: con):
    """Do what compare() says is still to do, and return the Result. The journal and Stopped are
    the source adapter's apply()'s. `guard(con)` wraps the connection the writes go through."""
    told = _Told(journal)
    try:
        return _apply(md, approval, told, component, owner, guard)
    except Stopped:
        raise
    except (Exception, SystemExit) as exc:
        if exc is told.raised:
            raise
        reason = f"a read failed while applying ({type(exc).__name__})"
        raise Stopped([Phase("inventory", None, UNKNOWN, reason)]) from None


def _statement(md, approval, component, owner, phase):
    """dive_statements()'s statement for `phase`. It picks the Dive by title, so the statement
    must name the approved id: anything else (a create above all) stops."""
    statements = deploy_dive.dive_statements(
        md.con,
        component.title,
        deploy_dive.render(component.share, owner=owner),
        component.share,
    )
    dive = f"id = {deploy_dive.literal(approval.dive_id)}::UUID"
    if len(statements) != len(PHASES) or not all(dive in s for s in statements):
        reason = "the Dive of that title is no longer the approved one"
        raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])
    return statements[list(PHASES).index(phase.name)]


def _apply(md, approval, journal, component, owner, guard):
    phases = compare(md, approval, component, owner)
    stops = [p for p in phases if p.state in (CONFLICT, UNKNOWN)]
    if stops:
        raise Stopped(stops)
    for phase in phases:
        judge = PHASES[phase.name]

        def judged(judge=judge):
            return judge(md, approval, component, owner)

        wrote = False
        if _still_to_do(phase, *judged()):
            statement = _statement(md, approval, component, owner, phase)

            def write(statement=statement):
                guard(md.con).execute(statement).fetchall()

            wrote = _write(journal, phase, judged, write)
        if wrote:
            state, reason = judged()
            _read_back(
                phase, state == DONE, reason or "reading it back doesn't show what was written"
            )
            journal.done(phase, dict(dive_id=approval.dive_id))
        else:
            journal.done(phase, dict(found=True))
    after = compare(md, approval, component, owner)
    stops = [p for p in after if p.state != DONE]
    if stops:
        raise Stopped(stops)
    return Result(after, "skipped")
