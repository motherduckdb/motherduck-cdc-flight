"""The notifier's upgrade as an approval, a comparison with it and its apply, in the source
adapter's terms (deploy/source_adapter.py). `deploy_notifier.main` writes three things, and the
last two even when the Flight is unchanged: the Flight ("flight"), its row in cdc_ops.flights
with the alert settings every source defaults to ("registry", one transaction) and the alerts
view (best effort). An upgrade never creates the notifier: source Flights hold its id.
`planned()`, `approve()` and `compare()` only read."""

import dataclasses

from cdc_flight.deploy import build_notifier, deploy_store, inspection
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import deploy_notifier as dn
from cdc_flight.deploy.source_adapter import (
    CONFLICT,
    DONE,
    OPS_DATABASE,
    ROW,
    TODO,
    UNKNOWN,
    Phase,
    Refused,
    Result,
    Stopped,
    _alerts,
    _hash,
    _read_back,
    _still_to_do,
    _Told,
    _write,
)


@dataclasses.dataclass(frozen=True)
class Planned:
    """What the upgrade's preview shows of the notifier step. `step`: deploy_notifier.planned()'s,
    made BLOCKED where its apply would refuse, and "update" while `registry` is true. `registry`:
    the notifier's row or the alert settings will be written. `alerts`: the file's alert lines,
    which that write makes every source's defaults. `schedule_off`: the live Flight's schedule is
    off, and the upgrade leaves it off."""

    step: inspection.PlannedStep
    registry: bool = False
    alerts: tuple = ()
    schedule_off: bool = False


@dataclasses.dataclass(frozen=True)
class Approval:
    """Plain values only: a journal can store them."""

    flight_id: str
    content: str
    before: dict  # the Flight's {version, fingerprint} as approved
    package: str  # the registry row's: "notifier:<build digest>"
    registry: str  # fingerprint of the notifier's row and the '*' alert settings
    alerts: str  # fingerprint of the file's alert settings, which the apply writes
    schedule_off: bool  # the schedule was off: the apply neither turns it on nor off


def _package():
    return "notifier:" + build_notifier.digest()


def _rows(md):
    """(the notifier's registry rows, the '*' alert rows) as compared."""
    rows = [
        {column: r.get(column) for column in ROW}
        for r in md.flight_registry(OPS_DATABASE)
        if (r["source_id"], r["command"]) == (dn.SOURCE, dn.COMMAND)
    ]
    return rows, _alerts(md.alert_settings(dn.SOURCE, OPS_DATABASE))


def _row(md, nf, flight_id):
    """The registry row a deploy of the Flight as it is now records (read_back()'s)."""
    summary, _ = md.state(flight_id)
    return dict(
        command=dn.COMMAND,
        name=nf.name,
        id=flight_id,
        version=int(summary["current_version"]),
        schedule=nf.schedule,
        interval_s=df.cron_interval(nf.schedule),
        max_runtime_sec=dn.MAX_RUNTIME_S,
    )


def _recorded(md, nf, flight_id):
    """Whether the registry and the alert settings are what a deploy would write now."""
    row = _row(md, nf, flight_id)
    wanted = {column: row.get(column) for column in ROW}
    wanted.update(
        flight_id=row["id"],
        flight_name=row["name"],
        flight_version=row["version"],
        package=_package(),
        package_version="",
    )
    return _hash(_rows(md)) == _hash(([wanted], _alerts(nf.alerts)))


def _differences(nf, now, schedule_off):
    """The fields an upgrade would update: never the schedule of a Flight whose schedule is off
    (deploy_notifier's own apply turns it on)."""
    fields = df.differences(dn.desired(nf), now)
    return [f for f in fields if not (schedule_off and f == "schedule")]


def _schedule_off(md, flight_id):
    return df.observed(*md.state(flight_id))["schedule"] is None


def _refusals(md, nf):
    """Why `deploy_notifier.main` would refuse this file before planning anything."""
    if nf.database != OPS_DATABASE:
        return f"an upgrade writes only the operations database {OPS_DATABASE}"
    if md.user_info()[0] != nf.org:
        return "the notifier file names another organization than this token's"
    if nf.secret and nf.secret not in md.secret_names():
        return f"the Flights secret {nf.secret!r} is missing"
    if not md.database_exists(OPS_DATABASE):
        return f"the operations database {OPS_DATABASE} is missing"
    return None


def _step(md, nf):
    """deploy_notifier's planned step, made BLOCKED where an upgrade can't apply it."""
    reason = _refusals(md, nf)
    if reason:
        return inspection.PlannedStep(inspection.BLOCKED, reason)
    step = dn.planned(md, nf)
    if step.action == "create":
        reason = "no notifier Flight was found, and an upgrade creates none"
        return dataclasses.replace(step, action=inspection.BLOCKED, reason=reason)
    recorded = [r["flight_id"] for r in _rows(md)[0]]
    if step.id and recorded and recorded != [step.id]:
        # Source Flights start the recorded id: recording this one wouldn't change what they do.
        reason = "cdc_ops records another notifier Flight than the one found"
        return dataclasses.replace(step, action=inspection.BLOCKED, reason=reason)
    return step


def planned(md, nf):
    """Planned: what an upgrade would do to the notifier. Read only."""
    try:
        step = _step(md, nf)
        if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
            return Planned(step)
        off = _schedule_off(md, step.id)
        if off:
            changes = tuple(c for c in step.changes if c != "schedule")
            action = inspection.UPDATE if changes else inspection.UNCHANGED
            step = dataclasses.replace(step, action=action, changes=changes)
        # An update moves the Flight's version, which the row records.
        registry = step.action == inspection.UPDATE or not _recorded(md, nf, step.id)
    except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
        reason = f"couldn't plan the notifier ({type(exc).__name__})"
        return Planned(inspection.PlannedStep(inspection.UNKNOWN, reason))
    if registry:
        step = dataclasses.replace(step, action=inspection.UPDATE)
    return Planned(step, registry, tuple(df.alert_lines(nf.alerts)), off)


def approve(md, nf):
    """The Approval of the notifier step of an upgrade; Refused unless it can be applied."""
    step = planned(md, nf).step
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        raise Refused(step.reason or "the notifier can't be upgraded: preview shows why")
    summary, _ = md.state(step.id)
    if str(summary.get("status", "ACTIVE")) != "ACTIVE":
        raise Refused("the notifier Flight isn't ACTIVE")
    return Approval(
        flight_id=step.id,
        content=step.content,
        before=dict(step.before),
        package=_package(),
        registry=_hash(_rows(md)),
        alerts=_hash(_alerts(nf.alerts)),
        schedule_off=_schedule_off(md, step.id),
    )


def _flight(md, approval, nf):
    step = _step(md, nf)
    if step.action == inspection.UNKNOWN:
        return UNKNOWN, step.reason
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        return CONFLICT, step.reason
    if step.id != approval.flight_id:
        return CONFLICT, "it's another Flight than the approved one"
    if step.content != approval.content or _package() != approval.package:
        return CONFLICT, "this tool or the file would deploy something else than was approved"
    if _hash(_alerts(nf.alerts)) != approval.alerts:
        return CONFLICT, "the file's alert settings aren't the approved ones"
    summary, live = md.state(step.id)
    if str(summary.get("status", "ACTIVE")) != "ACTIVE":
        return CONFLICT, "the notifier Flight isn't ACTIVE"
    now = df.observed(summary, live)
    if not _differences(nf, now, approval.schedule_off):
        return DONE, None
    if inspection.before(summary, now) == approval.before:
        return TODO, None
    return CONFLICT, "the notifier Flight is neither as before nor as approved"


def _registry_state(md, approval, nf, flight):
    if flight == DONE and _recorded(md, nf, approval.flight_id):
        return DONE, None
    if _hash(_rows(md)) == approval.registry:
        return TODO, None
    return CONFLICT, "its row or the alert settings are neither as before nor as approved"


def compare(md, approval, nf):
    """[Phase] of the notifier step against the live state: "flight", then "registry"."""
    try:
        state, reason = _flight(md, approval, nf)
        return [
            Phase("flight", dn.COMMAND, state, reason),
            Phase("registry", None, *_registry_state(md, approval, nf, state)),
        ]
    except (Exception, SystemExit) as exc:
        reason = f"a read failed ({type(exc).__name__})"
        return [Phase("inventory", None, UNKNOWN, reason)]


def apply(md, approval, journal, nf):
    """Do what compare() says is still to do, and return the Result. The journal and Stopped are
    the source adapter's apply()'s. Never creates a Flight."""
    told = _Told(journal)
    try:
        return _apply(md, approval, told, nf)
    except Stopped:
        raise
    except (Exception, SystemExit) as exc:
        if exc is told.raised:
            raise
        reason = f"a read failed while applying ({type(exc).__name__})"
        raise Stopped([Phase("inventory", None, UNKNOWN, reason)]) from None


def _apply(md, approval, journal, nf):
    phases = compare(md, approval, nf)
    stops = [p for p in phases if p.state in (CONFLICT, UNKNOWN)]
    if stops:
        raise Stopped(stops)
    flight, registry = phases

    def update():
        desired = dn.desired(nf)
        summary, live = md.state(approval.flight_id)
        fields = _differences(nf, df.observed(summary, live), approval.schedule_off)
        md.update(approval.flight_id, desired, fields)

    if flight.state == TODO and _write(journal, flight, lambda: _flight(md, approval, nf), update):
        state, reason = _flight(md, approval, nf)
        _read_back(flight, state == DONE, reason or "reading it back doesn't show what was written")
        summary, live = md.state(approval.flight_id)
        journal.done(
            flight,
            dict(
                version=int(summary["current_version"]),
                source_sha256=deploy_store.sha256(live.get("source_code") or ""),
            ),
        )
    else:
        journal.done(flight, dict(found=True))

    def judged():
        state, reason = _flight(md, approval, nf)
        if state != DONE:  # the row records the Flight: never for one that isn't as approved
            return CONFLICT, reason or "the notifier Flight changed while applying"
        return _registry_state(md, approval, nf, state)

    def register():
        md.register(
            dn.SOURCE,
            [_row(md, nf, approval.flight_id)],
            approval.package,
            "",
            md.user_info()[1],
            nf.alerts,
            database=OPS_DATABASE,
        )

    if _still_to_do(registry, *judged()) and _write(journal, registry, judged, register):
        state, reason = judged()
        _read_back(
            registry, state == DONE, reason or "reading it back doesn't show what was written"
        )
        journal.done(registry, dict(alerts=len(nf.alerts)))
    else:
        journal.done(registry, dict(found=True))

    # No read can check the alerts view, so it has no intent and no done: best effort, again
    # on a resume.
    view = dict(registry="written")
    df.record_view(md, view)
    after = compare(md, approval, nf)
    stops = [p for p in after if p.state != DONE]
    if stops:
        raise Stopped(stops)
    return Result(after, view["alerts_view"])
