"""One source's upgrade as an approval, a comparison with it and its apply (dev-docs/design.md,
"Source adapter"). `approve()` and `compare()` only read; `approve()` records what an owner approves, the states a source starts
from and the ones it must end in; `compare()` says of each phase of the deploy, in its order,
whether it is done, still to do, or neither. A partly applied source is judged by that record,
never by a new plan's digest. `apply()` writes only what compare() says is still to do, telling
a journal before and after each write. The record holds no file text, setting value or secret."""

import dataclasses
import hashlib
import json

from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy import deploy_store, inspection, manifest, source_inventory

DONE, TODO, CONFLICT, UNKNOWN = "done", "todo", "conflict", "unknown"
NOT_APPLICABLE = "not_applicable"  # its database or table didn't exist at approval
# The inventory's findings a partly applied upgrade produces: each value they are about is
# judged by a phase below. So are the ones marked `partial`; every other one stops.
PARTIAL_CODES = (source_inventory.UNRECORDED, source_inventory.DRIFT)
# cdc_ops.flights' columns a deploy writes, but for its timestamps and its writer.
ROW = ("command", "flight_id", "flight_name", "flight_version", "package", "package_version",
       "schedule", "interval_s", "max_runtime_sec", "logs_enabled", "logs_days")  # fmt: skip


class Refused(ValueError):
    """There is nothing to approve: the reason holds no value of a file or secret."""


class Stopped(Exception):
    """apply() went no further: `phases` say where and why (a conflict, an unknown, or a write
    that failed or whose reply was lost)."""

    def __init__(self, phases):
        self.phases = tuple(phases)
        super().__init__("; ".join(f"{p.name} {p.command or ''}: {p.reason}" for p in self.phases))


@dataclasses.dataclass(frozen=True)
class Phase:
    name: str  # inventory, flight, file, registry or releases
    command: str | None
    state: str
    reason: str | None = None


@dataclasses.dataclass(frozen=True)
class Approval:
    """Plain values only: the upgrade journal stores it as JSON."""

    source: str
    version: str  # the target release
    digest: str  # plan_source()'s
    content: str  # planned()'s
    package: str  # the release the source was on
    # {command: {key, action, content, version, fingerprint}}; the last two None for no Flight.
    steps: dict
    # The target file: {sha256, ca, database (cdc_deploy exists), revision (the saved one it
    # was rebuilt from; None: an override file)}.
    file: dict
    registry: str | None  # fingerprint of the rows and alert settings; None with no database
    releases: dict | None  # {command: [level, declared]}; None with no releases table
    levels: dict  # {command: level} of the release the source was on
    target_levels: dict


def _hash(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode()).hexdigest()


def _ca(src):
    return {path: deploy_store.sha256(pem) for path, pem in src.ca_files.items()}


def _key(step):
    return json.loads(json.dumps(step.key(), default=str))  # as the journal reads it back


def _alerts(rows):
    """alert_settings rows in one form: a file's muted_until is a datetime, the table's (as
    md.alert_settings reads it) epoch seconds."""
    out = []
    for rule, threshold, enabled, muted in rows:
        if muted is not None:
            muted = float(muted.timestamp() if hasattr(muted, "timestamp") else muted)
        out.append([rule, None if threshold is None else float(threshold), bool(enabled), muted])
    return sorted(out, key=lambda row: row[0])


def _registry(md, source, ops_database):
    """(rows, alert rows) of the source as compared."""
    rows = [
        {column: r.get(column) for column in ROW}
        for r in md.flight_registry(ops_database)
        if r["source_id"] == source
    ]
    rows = sorted(rows, key=lambda r: r["command"])
    return rows, _alerts(md.alert_settings(source, ops_database))


def approve(md, store, found, version, *, ops_database="cdc_ops"):
    """The Approval of a SourceInventory's upgrade to `version`; Refused unless its planned step
    can be approved and creates no Flight."""
    step, plan, before = source_inventory.planning(md, found, version)
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        raise Refused(step.reason or "the source's step isn't one to approve")
    if any(s.action == "create" for s in plan.steps):
        raise Refused("an upgrade creates no Flight, and this plan would")
    src = plan.src
    steps = {}
    for s in plan.steps:
        if s.action == "opted out":
            continue
        steps[s.command] = dict(
            key=_key(s),
            action=s.action,
            content=s.content,
            version=before.get(f"{s.command}:version"),
            fingerprint=before.get(f"{s.command}:live"),
        )
    file = dict(
        sha256=deploy_store.sha256(src.text),
        ca=_ca(src),
        database=bool(store.attach()),
        revision=found.revision,
    )
    registry = None
    if md.database_exists(ops_database):
        registry = _hash(_registry(md, found.source, ops_database))
    levels = md.release_levels(found.source)
    old = manifest.load(found.package)
    return Approval(
        source=found.source,
        version=version,
        digest=plan.digest,
        content=step.content,
        package=found.package,
        steps=steps,
        file=file,
        registry=registry,
        releases=None if levels is None else {c: list(v) for c, v in levels.items()},
        levels=old["levels"] if old else {},
        target_levels=manifest.facts(src.package)["levels"],
    )


def _flight(md, approved, step):
    """(state, reason) of one Flight against its approved step and the replanned one."""
    if step is None or step.flight_id is None or step.action not in ("update", "unchanged"):
        return CONFLICT, "its plan is no longer the approved update"
    if step.content != approved["content"]:
        return CONFLICT, "this tool would deploy something else than was approved"
    summary, live = md.state(step.flight_id)
    healthy = str(summary.get("status", "ACTIVE")) == "ACTIVE" and md.grantees(step.flight_id) == 0
    if step.action == "unchanged":
        return (DONE, None) if healthy else (CONFLICT, "it isn't active, or has grantees")
    state = inspection.before(summary, df.observed(summary, live))
    before = (state["current_version"], state["fingerprint"])
    if (
        healthy
        and _key(step) == approved["key"]
        and before == (approved["version"], approved["fingerprint"])
    ):
        return TODO, None
    return CONFLICT, "it is neither as approved nor as it was before"


def _file(store, approval):
    exists = bool(store.attach())
    if not approval.file["database"] or not exists:
        if approval.file["database"] == exists:
            return NOT_APPLICABLE, None
        return CONFLICT, "the deploy file database appeared or disappeared"
    saved = store.latest(approval.source)
    if (
        saved is not None
        and saved.toml_sha256 == approval.file["sha256"]
        and {p: deploy_store.sha256(pem) for p, pem in saved.ca_files.items()}
        == approval.file["ca"]
    ):
        return DONE, None
    if (None if saved is None else saved.revision) == approval.file["revision"]:
        return TODO, None
    return CONFLICT, "another revision of the deploy file was saved"


def _registry_state(md, approval, src, plan, flights, ops_database):
    exists = md.database_exists(ops_database)
    if approval.registry is None or not exists:
        if approval.registry is None and not exists:
            return NOT_APPLICABLE, None
        return CONFLICT, "the operations database appeared or disappeared"
    rows, alerts = _registry(md, approval.source, ops_database)
    if all(state == DONE for state in flights.values()):
        ids = {s.command: s.flight_id for s in plan.steps if s.command in flights}
        read = [
            dict(
                command=c,
                name=src.flights[c].name,
                id=ids[c],
                version=int(md.state(ids[c])[0]["current_version"]),
            )
            for c in flights
        ]
        wanted = [
            {
                **{column: r.get(column) for column in ROW},
                "flight_id": r["id"],
                "flight_name": r["name"],
                "flight_version": r["version"],
                "package": src.package,
                "package_version": approval.version,
            }
            for r in df.registry_rows(src, read)
        ]
        wanted = sorted(wanted, key=lambda r: r["command"])
        if _hash((rows, alerts)) == _hash((wanted, _alerts(src.alerts))):
            return DONE, None
    if _hash((rows, alerts)) == approval.registry:
        return TODO, None
    return CONFLICT, "its rows or alert settings are neither as before nor as approved"


def _releases(md, approval, flights, plan):
    levels = md.release_levels(approval.source)
    if approval.releases is None or levels is None:
        if approval.releases is None and levels is None:
            return NOT_APPLICABLE, None
        return CONFLICT, "the release records appeared or disappeared"
    todo, odd = False, []
    for step in plan.steps:
        command = step.command
        level, declared = levels.get(command, (None, False))
        before = tuple(approval.releases.get(command, (None, False)))
        if step.action == "opted out":
            # An apply declares a log reader with no Flight as not deployed.
            if command not in df.manifest.facts(plan.src.package)["log_readers"]:
                continue
            if step.flight_id or level is not None or declared:
                continue
            if before == (None, False):
                todo = True
            else:
                odd.append(command)
            continue
        target = approval.target_levels.get(command)
        if target is None:
            continue
        old = approval.levels.get(command)
        # A Flight that ran records its own level: the target's once it is updated, and before
        # that the level of the release it was on.
        if level == target and (flights.get(command) == DONE or target in (before[0], old)):
            continue
        if (level, declared) == before or (level is not None and level == old):
            todo = True
        else:
            odd.append(command)
    if odd:
        return CONFLICT, f"another release is recorded for: {', '.join(sorted(odd))}"
    return (TODO, None) if todo else (DONE, None)


def compare(md, store, approval, *, org, override=None, ops_database="cdc_ops",
            database="cdc_internal"):  # fmt: skip
    """The Phases of an approved source upgrade, in the deploy's order, as things are now.
    `override`: the source's override file, when the installation file names one. A CONFLICT
    or UNKNOWN anywhere means nothing more may be written."""
    return _looked(md, store, approval, org, override, ops_database, database)[0]


def _looked(md, store, approval, org, override, ops_database, database):
    """(compare()'s phases, the plan, {command: replanned step}); the last two None when
    something stopped the comparison."""
    try:
        return _compare(md, store, approval, org, override, ops_database, database)
    except (Exception, SystemExit) as exc:  # the type only: a message can hold a value
        stop = Phase("inventory", None, UNKNOWN, f"couldn't compare ({type(exc).__name__})")
        return (stop,), None, None


def _compare(md, store, approval, org, override, ops_database, database):
    source = approval.source
    # An override file is for a source with nothing saved; once the file phase has run, the
    # saved revision is the file.
    saved = store.attach() and store.latest(source) is not None
    found = source_inventory.inventory(
        md,
        store,
        [source],
        org=org,
        target=approval.version,
        ops_database=ops_database,
        database=database,
        overrides={source: override} if override and not saved else {},
    ).sources[0]
    stops = [
        p for p in found.problems if p.blocks and not p.partial and p.code not in PARTIAL_CODES
    ]
    if stops:
        return (
            tuple(
                Phase(
                    "inventory",
                    p.command,
                    UNKNOWN if p.code == source_inventory.UNREADABLE else CONFLICT,
                    p.detail,
                )
                for p in stops
            ),
            None,
            None,
        )
    src = found.desired
    target = (approval.file["sha256"], approval.file["ca"])
    if src is None or (deploy_store.sha256(src.text), _ca(src)) != target:
        stop = Phase("inventory", None, CONFLICT, "the deploy file isn't the approved one")
        return (stop,), None, None
    try:
        plan = df.plan_source(md, src, approval.version)
    except SystemExit as exc:  # the deploy's own refusals; their text can hold values
        if source_inventory.failed_read(exc):
            stop = Phase("inventory", None, UNKNOWN, "a read the source's plan needs failed")
        else:
            stop = Phase("inventory", None, CONFLICT, "the deploy's checks now refuse the source")
        return (stop,), None, None
    replanned = {s.command: s for s in plan.steps if s.action != "opted out"}
    phases, flights = [], {}
    for command, approved in approval.steps.items():
        state, reason = _flight(md, approved, replanned.get(command))
        flights[command] = state
        phases.append(Phase("flight", command, state, reason))
    for command in sorted(set(replanned) - set(approval.steps)):
        phases.append(Phase("flight", command, CONFLICT, "it wasn't in the approved plan"))
    phases.append(Phase("file", None, *_file(store, approval)))
    registry = _registry_state(md, approval, plan.src, plan, flights, ops_database)
    phases.append(Phase("registry", None, *registry))
    phases.append(Phase("releases", None, *_releases(md, approval, flights, plan)))
    return tuple(phases), plan, replanned


@dataclasses.dataclass(frozen=True)
class Result:
    phases: tuple  # compare()'s after the writes: each done or not_applicable
    alerts_view: str  # what installing it returned; "skipped" or "failed:<type>" is a warning


def _write(journal, phase, judge, call):
    """call() after journal.intent(phase), and True; False when the target turned out done
    meanwhile. intent() may block (a journal can wait there), so `judge` reads the target
    again after it. A journal that raises stops before the write and passes through; a write
    that raises leaves the intent open."""
    journal.intent(phase)
    if not _still_to_do(phase, *judge()):
        return False
    try:
        call()
    except (Exception, SystemExit) as exc:  # the type only: a message can hold a value
        reason = f"the write failed or its reply was lost ({type(exc).__name__})"
        raise Stopped([dataclasses.replace(phase, state=UNKNOWN, reason=reason)]) from None
    return True


def _still_to_do(phase, state, reason):
    """The re-read just before a write (a manual deploy can race any of them): False when
    there is nothing to write, True when it is as before; anything else stops the apply."""
    if state in (DONE, NOT_APPLICABLE):
        return False
    if state != TODO:
        raise Stopped([dataclasses.replace(phase, state=state, reason=reason)])
    return True


def _read_back(phase, ok, reason):
    if not ok:
        raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])


def _apply_flight(md, approval, journal, src, step, phase):
    approved = approval.steps[phase.command]
    sent = []

    def judged():
        state, reason = _flight(md, approved, step)
        if state != TODO:
            reason = reason or "it changed while applying"
            raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])

    def guard(step, d):
        judged()
        if df.content(d) != approved["content"]:
            reason = "this tool would deploy something else than was approved"
            raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])
        journal.intent(phase)
        judged()  # intent() may block: read the Flight again after it
        sent.append(d)

    try:
        df.execute(md, src, approval.version, [step], guard=guard)
    except (Exception, SystemExit) as exc:
        if not sent:  # nothing was written: the guard, the journal or a read before the write
            raise
        reason = f"the write failed or its reply was lost ({type(exc).__name__})"
        raise Stopped([dataclasses.replace(phase, state=UNKNOWN, reason=reason)]) from None
    summary, live = md.state(step.flight_id)
    ok = (
        not df.differences(sent[0], df.observed(summary, live))
        and str(summary.get("status", "ACTIVE")) == "ACTIVE"
        and md.grantees(step.flight_id) == 0
    )
    _read_back(phase, ok, "it doesn't read back as approved")
    source_sha = deploy_store.sha256(live.get("source_code") or "")
    journal.done(phase, dict(version=int(summary["current_version"]), source_sha256=source_sha))


class _Told:
    """The journal, remembering what it raised: its errors pass through apply() as they are."""

    def __init__(self, journal):
        self.journal, self.raised = journal, None

    def _call(self, method, *args):
        try:
            method(*args)
        except BaseException as exc:
            self.raised = exc
            raise

    def intent(self, phase):
        self._call(self.journal.intent, phase)

    def done(self, phase, evidence):
        self._call(self.journal.done, phase, evidence)


def apply(md, store, approval, journal, *, org, override=None, ops_database="cdc_ops",
          database="cdc_internal"):  # fmt: skip
    """Do what compare() says is still to do, in the deploy's order, and return the Result.
    `journal.intent(phase)` is told before each write and `journal.done(phase, evidence)` once
    it is read back, or for a phase found already done (no intent need precede it). Stopped on
    anything that isn't as approved, or any read or write that fails, before writing more. A
    first apply and a resume are the same call."""
    look = dict(org=org, override=override, ops_database=ops_database, database=database)
    told = _Told(journal)
    try:
        return _apply(md, store, approval, told, look)
    except Stopped:
        raise
    except (Exception, SystemExit) as exc:
        if exc is told.raised:
            raise
        reason = f"a read failed while applying ({type(exc).__name__})"
        raise Stopped([Phase("inventory", None, UNKNOWN, reason)]) from None


def _apply(md, store, approval, journal, look):
    phases, plan, replanned = _looked(md, store, approval, **look)
    stops = [p for p in phases if p.state in (CONFLICT, UNKNOWN)]
    if stops:
        raise Stopped(stops)
    src, version = plan.src, approval.version
    ops_database = look["ops_database"]
    states = {(p.name, p.command): p for p in phases}
    found = dict(found=True)
    for command in [s.command for s in plan.steps if s.command in approval.steps]:
        phase = states[("flight", command)]
        if phase.state == TODO:
            _apply_flight(md, approval, journal, src, replanned[command], phase)
        else:
            journal.done(phase, found)
    flights = dict.fromkeys(approval.steps, DONE)
    rows = []

    def approved_flights(phase):
        """The read-back rows, only while every Flight is still the approved one: nothing is
        recorded about Flights that were changed or rolled back meanwhile."""
        ok, read = df.read_back(md, src, version)
        ids = {r["command"]: r.get("id") for r in read}
        if ok:
            ok = all(
                ids.get(c) == replanned[c].flight_id
                and df.content(df.desired(src, c, ids, version)) == approved["content"]
                for c, approved in approval.steps.items()
            )
        if not ok:
            reason = "the Flights don't read back as approved"
            raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])
        rows[:] = read

    approved_flights(Phase("flight", None, DONE))
    user = md.user_info()[1]
    summary = dict(result="ok")

    def registry():
        return _registry_state(md, approval, src, plan, flights, ops_database)

    # Each of these is judged again at its turn, and again after intent: a conflict stops
    # everything after it.
    def file_target():
        approved_flights(states[("file", None)])
        return _file(store, approval)

    def registry_target():
        approved_flights(states[("registry", None)])
        return registry()

    def releases_target():
        phase = states[("releases", None)]
        approved_flights(phase)
        state, reason = registry()
        if state not in (DONE, NOT_APPLICABLE):
            reason = reason or "the registry isn't as approved"
            raise Stopped([dataclasses.replace(phase, state=CONFLICT, reason=reason)])
        return _releases(md, approval, flights, plan)

    phase = states[("file", None)]
    wrote = _still_to_do(phase, *file_target()) and _write(
        journal,
        phase,
        file_target,
        lambda: md.store_deploy_file(src, approval.digest, version, user),
    )
    if wrote:
        state, reason = _file(store, approval)
        _read_back(phase, state == DONE, reason or "the saved revision doesn't read back")
        journal.done(phase, dict(revision=store.latest(approval.source).revision))
    elif phase.state != NOT_APPLICABLE:
        journal.done(phase, found)

    phase = states[("registry", None)]
    wrote = _still_to_do(phase, *registry_target()) and _write(
        journal,
        phase,
        registry_target,
        lambda: md.register(
            approval.source, df.registry_rows(src, rows), src.package, version, user, src.alerts
        ),
    )
    if wrote:
        state, reason = registry()
        _read_back(phase, state == DONE, reason or "the rows don't read back")
        journal.done(phase, dict(rows=len(rows)))
    elif approval.registry is not None:
        journal.done(phase, found)

    def record():
        if not df.record_levels(md, src, plan.steps, rows, summary, True):
            raise RuntimeError(summary["releases"])

    phase = states[("releases", None)]
    wrote = _still_to_do(phase, *releases_target()) and _write(
        journal, phase, releases_target, record
    )
    if wrote:
        state, reason = _releases(md, approval, flights, plan)
        _read_back(phase, state == DONE, reason or "the release records don't read back")
        journal.done(phase, dict(releases=summary["releases"]))
    elif approval.releases is not None:
        journal.done(phase, found)

    # No read can check the alerts view, so it has no intent and no done: best effort, again
    # on a resume.
    registered = dict(registry="written" if approval.registry is not None else "skipped")
    df.record_view(md, registered)
    after = compare(md, store, approval, **look)
    stops = [p for p in after if p.state not in (DONE, NOT_APPLICABLE)]
    if stops:
        raise Stopped(stops)
    return Result(after, registered["alerts_view"])
