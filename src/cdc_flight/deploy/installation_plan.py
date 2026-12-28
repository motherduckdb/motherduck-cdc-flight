"""`cdc-flight-deploy upgrade <installation file>`: what an installation upgrade to this release
would do, and the digest an owner approves (dev-docs/installation.md). Read only: there is no
apply yet. Each component's step comes from that component's own
planner; this puts them in one envelope. Only source ids, the org, the user and the steps'
safe strings are printed."""

import dataclasses
import hashlib
import json
from pathlib import Path

from cdc_flight.core.ops import doctor_cli
from cdc_flight.deploy import (
    deploy_dive,
    deploy_flights,
    deploy_notifier,
    deploy_store,
    inspection,
    installation_file,
    installation_identity,
    manifest,
    notifier_adapter,
    origin,
    setup_adapter,
    source_inventory,
    support,
    transitions,
)

VERSION = 2  # of the envelope and of the digest's input
PREFIX = "u2:"
NARROW = (
    "fix each cause, or plan part of the installation: take sources out of the installation "
    'file and set the shared components you leave for later to mode = "inspect-only"'
)
SHARED_NAMES = {
    "setup": 'The "Setup" Flight',
    "notifier": "The notifier Flight",
    "dive": "The operations Dive",
}


def _unplanned(action, reason):
    return inspection.PlannedStep(action, reason)


def _notifier(md, component, installation):
    """(step, what the digest binds besides the step) of a managed notifier."""
    try:
        nf = deploy_notifier.load(component.file)
        # The whole file: it also holds the alert settings an apply writes.
        binds = dict(file=hashlib.sha256(component.file.read_bytes()).hexdigest())
    except Exception as exc:  # the type only: a parse error quotes the file
        return _unplanned(
            inspection.UNKNOWN, f"couldn't read the notifier file ({type(exc).__name__})"
        ), {}
    if nf.org != installation.org:
        return _unplanned(
            inspection.BLOCKED, "the notifier file names another org than the installation file"
        ), binds
    planned = notifier_adapter.planned(md, nf)
    step, notes = planned.step, []
    if planned.registry:
        row = "writes the notifier's registry row in cdc_ops and every source's default alert settings"
        step = dataclasses.replace(step, changes=(*step.changes, row))
        notes += planned.alerts
    if planned.schedule_off:
        notes.append("its schedule is off, and the upgrade leaves it off")
    return step, dict(binds, notes=notes)


def _setup(md, component, installation, dive, package, version):
    """(step, binds) of a managed Setup, from the adapter that applies it: it also says the
    operations tables and columns the upgrade adds."""
    planned = setup_adapter.planned(md, package, version, dive, installation.ops_database)
    step, notes = planned.step, list(planned.unchecked)
    if planned.schema:
        added = tuple(f"adds {name}" for name in planned.schema)
        step = dataclasses.replace(step, changes=(*step.changes, *added))
    if planned.open_setups and step.action == inspection.UPDATE:
        names = ", ".join(planned.open_setups)
        notes.append(
            'after the "Setup" Flight is upgraded, run its `draft` and `check` again for the '
            f"unfinished setup of: {names}"
        )
    binds = dict(visibility=component.visibility, schema=list(planned.schema))
    return step, dict(binds, notes=notes)


def _moves(step):
    return step.action in (inspection.UNCHANGED, inspection.UPDATE, inspection.CREATE)


def _override(installation, source):
    """What the digest binds of a source's override file: an apply saves its text, also the
    parts that render nothing."""
    path = installation.overrides.get(source)
    if path is None:
        return {}
    return dict(override=hashlib.sha256(path.read_bytes()).hexdigest())


def _checked(md, installation, one, step, commands, version):
    """(a source's step, its notes, the recognised release it is on or None): the step names what
    the upgrade switches on, and is BLOCKED where its release can't be upgraded from. A
    recognised release keeps its plan, with a note that it is upgraded by hand."""
    notes, by_hand = [], None
    if step.action != inspection.UPDATE:
        return step, notes, by_hand
    # A Flight the source no longer deploys keeps an old pin: only the ones it moves count.
    pins = {one.package, *(f.package for f in one.flights if f.command in commands)} - {None}
    for pin in sorted(pins) or [None]:
        if pin and support.tier(pin, version) == support.RECOGNISED:
            by_hand = pin
            notes.append(
                f"upgrade this source by hand from {pin}: follow the 0.6.0 steps in "
                "docs/upgrading.md"
            )
            continue
        try:
            transitions.check(pin, version, version)
        except transitions.Unsupported as exc:
            reason = f"{exc}: upgrade this source by hand first (docs/upgrading.md)"
            return (
                dataclasses.replace(step, action=inspection.BLOCKED, reason=reason),
                notes,
                by_hand,
            )
    recorded = md.release_levels(one.source, installation.database)
    if recorded is None:  # no store yet: nothing runs that a level would switch
        return step, notes, by_hand
    levels = manifest.facts(version)["levels"]
    after = {command: levels[command] for command in commands if command in levels}
    before = {command: level for command, (level, _) in recorded.items()}
    lines = tuple(f"this switches on {g.feature}" for g in transitions.crossed(before, after))
    return dataclasses.replace(step, changes=(*step.changes, *lines)), notes, by_hand


def source_steps(md, store, installation, version):
    """([(source id, PlannedStep, binds)] in the file's order, each from the source inventory,
    {source: the commands its step registers} for the sources that step moves, the recorded
    sources the file doesn't list)."""
    refusal = installation_file.source_ops_refusal(installation)
    if refusal:  # reading another database would call deployed sources unrecorded
        step = _unplanned(inspection.BLOCKED, ": ".join(refusal))
        return [(source, step, {}) for source in installation.sources], {}, ()
    try:
        found = source_inventory.inventory(
            md,
            store,
            installation.sources,
            org=installation.org,
            target=version,
            ops_database=installation.ops_database,
            database=installation.database,
            overrides=installation.overrides,
        )
        steps, registers = [], {}
        for one in found.sources:
            step = source_inventory.planned(md, one, version)
            commands = one.desired.commands() if _moves(step) else ()
            step, notes, by_hand = _checked(md, installation, one, step, commands, version)
            binds = {}
            if _moves(step):
                try:
                    binds = _override(installation, one.source)
                except OSError as exc:
                    reason = f"couldn't read its override file ({type(exc).__name__})"
                    step = _unplanned(inspection.UNKNOWN, reason)
            if by_hand:
                binds = dict(binds, by_hand=by_hand)
            steps.append((one.source, step, dict(binds, notes=notes)))
            if _moves(step):
                registers[one.source] = set(one.desired.commands())
        return steps, registers, found.unselected
    except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
        step = _unplanned(inspection.UNKNOWN, f"couldn't plan it ({type(exc).__name__})")
        return [(source, step, {}) for source in installation.sources], {}, ()


def _dive(md, component, installation, upgrading):
    if component.title is None or component.share is None:
        return _unplanned(
            inspection.UNKNOWN, "add the Dive's title and share under [dive] to plan it"
        )
    return deploy_dive.planned(
        md.con,
        title=component.title,
        database=installation.ops_database,
        share=component.share,
        expect_user=installation.owner,
        upgrading=upgrading,
        remove_buttons=installation.dive.remove_buttons,
    )


def _readable(md, step):
    """The Dive's step, BLOCKED while it would read an operations column nothing here adds."""
    try:
        ops = setup_adapter.missing_schema(md, only=setup_adapter.OPS)
    except LookupError:  # no cdc_ops: the Dive's own step says so
        return step
    if not ops:
        return step
    reason = (
        f"it would read what is missing: {', '.join(ops)} "
        "(`cdc-flight-deploy dive … --apply` adds it)"
    )
    return dataclasses.replace(step, action=inspection.BLOCKED, reason=reason)


def shared_steps(md, installation, package, version, registers=None):
    """[(component, mode, PlannedStep or None, binds)] of Setup, the notifier and the Dive,
    in that order. Only a `managed` component has a step. `registers`: source_steps()'s second
    value: the Dive doesn't wait for what the same plan moves first."""
    out = []
    upgrading = dict(registers or {})
    for name in installation_file.OPTIONAL:
        component = getattr(installation, name)
        step, binds = None, {}
        if component.mode == installation_file.MANAGED:
            try:
                if name == "setup":
                    step, binds = _setup(
                        md, component, installation, installation.dive, package, version
                    )
                elif name == "notifier":
                    step, binds = _notifier(md, component, installation)
                else:
                    step = _dive(md, component, installation, upgrading)
                    ours = installation.ops_database == setup_adapter.OPS
                    if _moves(step) and "*" not in upgrading and ours:
                        step = _readable(md, step)
            except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
                step = _unplanned(inspection.UNKNOWN, f"couldn't plan it ({type(exc).__name__})")
        if name == "setup" and step is not None and _moves(step):
            upgrading["*"] = {"setup"}
        out.append((name, component.mode, step, binds))
    return out


def _bound(name, step, binds):
    """One step as the digest's input holds it. `binds["notes"]` is only printed."""
    binds = {key: value for key, value in binds.items() if key != "notes"}
    return dict(
        component=name,
        action=step.action,
        content=step.content,
        before=step.before,
        id=step.id,
        dependents=None if step.dependents is None else sorted(step.dependents),
        changes=list(step.changes),
        binds=binds,
    )


def encoded(document):
    """The digest input's one encoding. A change to it is a new PREFIX."""
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def digest(document):
    return PREFIX + hashlib.sha256(encoded(document)).hexdigest()[:32]


def _fingerprint(part):
    return hashlib.sha256(encoded(part)).hexdigest()[:16]


def _said(step):
    return dict(action=step.action, reason=step.reason, changes=list(step.changes))


def assemble(identity, installation, version, sources, shared, unselected=()):
    """The plan's envelope. `sources`: [(source id, PlannedStep, binds)] in the file's order;
    `shared`: shared_steps(). `digest` is None unless every step is known and none is blocked:
    nothing partial can be approved, so a source of the file without a step is unknown."""
    planned = {source for source, _, _ in sources}
    sources = [
        *sources,
        *(
            (source, _unplanned(inspection.UNKNOWN, "it wasn't planned"), {})
            for source in installation.sources
            if source not in planned
        ),
    ]
    steps = [(f"source {source}", step, binds) for source, step, binds in sources]
    steps += [(name, step, binds) for name, _, step, binds in shared if step is not None]
    blocked = [(n, s.reason) for n, s, _ in steps if s.action == inspection.BLOCKED]
    unknown = [(n, s.reason) for n, s, _ in steps if s.action == inspection.UNKNOWN]
    # What the digest covers beside the steps.
    around = dict(
        schema=VERSION,
        identity=dict(org_id=identity.org_id, region=identity.region, user=identity.username),
        databases=dict(database=installation.database, ops_database=installation.ops_database),
        target=version,
        modes={name: mode for name, mode, _, _ in shared},
        unselected=sorted(unselected),
    )
    approvable = None
    if not blocked and not unknown:
        approvable = digest(dict(around, steps=[_bound(*entry) for entry in steps]))
    return dict(
        upgrade_plan=VERSION,
        target=version,
        observed=dict(
            org=identity.org_name,
            org_id=identity.org_id,
            region=identity.region,
            user=identity.username,
        ),
        sources=[
            dict(
                source=source,
                **_said(step),
                notes=list(binds.get("notes", ())),
                by_hand=binds.get("by_hand"),
            )
            for source, step, binds in sources
        ],
        unselected=sorted(unselected),
        shared=[
            dict(
                component=name,
                mode=mode,
                **(_said(step) if step else dict(action=None, reason=None, changes=[])),
                notes=list(binds.get("notes", ())),
                dependents=None
                if step is None or step.dependents is None
                else sorted(step.dependents),
                # Who else this component serves: a change here reaches them too.
                unlisted_dependents=[]
                if step is None or step.dependents is None
                else sorted(set(step.dependents) - set(installation.sources)),
            )
            for name, mode, step, binds in shared
        ],
        blocked=[dict(component=n, reason=r) for n, r in blocked],
        unknown=[dict(component=n, reason=r) for n, r in unknown],
        # Each part of the digest's input, so two plans show which one moved.
        fingerprints={
            "installation": _fingerprint(around),
            **{name: _fingerprint(_bound(name, step, binds)) for name, step, binds in steps},
        },
        digest=approvable,
    )


def exit_code(plan):
    return 2 if plan["blocked"] else 3 if plan["unknown"] else 0


def _lines(title, part):
    reason = f": {part['reason']}" if part["reason"] else ""
    yield f"{title}: {part['action']}{reason}"
    yield from (f"  {change}" for change in part["changes"])


def as_text(plan):
    seen = plan["observed"]
    lines = [
        f"Plan to upgrade {seen['user']}'s installation in {seen['org']} to {plan['target']} "
        f"(org id {seen['org_id']}, region {seen['region'] or 'unknown'}). Nothing was changed."
    ]
    for part in plan["sources"]:
        lines += _lines(f"Source {part['source']}", part)
        lines += [f"  note: {note}" for note in part["notes"]]
    for part in plan["shared"]:
        name = SHARED_NAMES[part["component"]]
        if part["action"] is None:
            said = {
                installation_file.UNSPECIFIED: "not in the installation file",
                installation_file.ABSENT: "marked absent in the installation file",
            }.get(part["mode"], f"{part['mode']} in the installation file")
            lines.append(f"{name}: left as it is ({said})")
            continue
        lines += _lines(name, part)
        lines += [f"  note: {note}" for note in part["notes"]]
        if part["dependents"]:
            lines.append(f"  used by: {', '.join(part['dependents'])}")
        if part["unlisted_dependents"] and part["action"] != inspection.UNCHANGED:
            names = ", ".join(part["unlisted_dependents"])
            lines.append(f"  this reaches sources the installation file doesn't list: {names}")
    if plan["unselected"]:
        lines.append(
            "Sources with records that the installation file doesn't list (not planned): "
            + ", ".join(plan["unselected"])
        )
    lines.append("fingerprints (compare two plans to see which part moved):")
    lines += [f"  {name}: {value}" for name, value in plan["fingerprints"].items()]
    if plan["digest"]:
        lines.append(f"installation digest: {plan['digest']}")
    else:
        lines.append(f"No digest, so nothing to approve: {NARROW}.")
    return "\n".join(lines)


def plan(con, installation, version):
    """The envelope, on an open connection with the status and change-log databases.
    installation_identity.IdentityError before anything else is read."""
    identity = installation_identity.check(con, installation)
    md = deploy_flights.MD(con)
    store = deploy_store.Store(con)
    sources, registers, unselected = source_steps(md, store, installation, version)
    shared = shared_steps(md, installation, version, version, registers)
    return assemble(identity, installation, version, sources, shared, unselected)


def main(argv=None):
    """`cdc-flight-deploy upgrade`: the plan, exit 0 complete, 2 blocked, 3 unknown, 1 error."""
    parser = doctor_cli.Parser(  # a usage error is exit 1: 2 means blocked
        description="Preview an upgrade of an installation to this release. Changes nothing."
    )
    parser.add_argument("file", type=Path, help="the installation file (TOML)")
    parser.add_argument("--json", action="store_true", help="print the plan as JSON")
    args = parser.parse_args(argv)
    if origin.checkout_root() is not None:
        raise SystemExit("upgrade: run it from an installed release, not a checkout")
    try:
        described = installation_file.load(args.file)
    except installation_file.DescriptorError as exc:
        raise SystemExit(f"upgrade: {exc}") from None
    doctor_cli.require_token()
    try:
        con = doctor_cli.connect(described.database, described.ops_database)
    except Exception as exc:
        raise SystemExit(
            f"upgrade: could not open the status database ({type(exc).__name__})"
        ) from None
    try:
        out = plan(con, described, origin.version())
    except installation_identity.IdentityError as exc:
        raise SystemExit(f"upgrade: {exc}") from None
    except Exception as exc:  # the type only: a message can name a connection
        raise SystemExit(f"upgrade: could not plan ({type(exc).__name__})") from None
    finally:
        con.close()
    print(json.dumps(out) if args.json else as_text(out))
    return exit_code(out)
