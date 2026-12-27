"""What an installation upgrade would do, and the digest an owner approves
(dev-docs/installation.md). Read only. Each component's step comes from that component's own
planner; this puts them in one envelope. Only source ids, the org, the user and the steps'
safe strings are printed."""

import hashlib
import json

from cdc_flight.deploy import deploy_notifier, inspection, installation_file, setup_cli

VERSION = 1  # of the envelope and of the digest's input
PREFIX = "u1:"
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
    return deploy_notifier.planned(md, nf), binds


def shared_steps(md, installation, package, version):
    """[(component, mode, PlannedStep or None, binds)] of Setup, the notifier and the Dive,
    in that order. Only a `managed` component has a step."""
    out = []
    for name in installation_file.OPTIONAL:
        component = getattr(installation, name)
        step, binds = None, {}
        if component.mode == installation_file.MANAGED:
            try:
                if name == "setup":
                    step = setup_cli.planned(md, package, version, installation.ops_database)
                    binds = dict(visibility=component.visibility)
                elif name == "notifier":
                    step, binds = _notifier(md, component, installation)
                else:  # a managed component without a plan is never covered by a digest
                    step = _unplanned(
                        inspection.UNKNOWN, "this release can't plan the operations Dive yet"
                    )
            except Exception as exc:  # the type only: a message can name a connection
                step = _unplanned(inspection.UNKNOWN, f"couldn't plan it ({type(exc).__name__})")
        out.append((name, component.mode, step, binds))
    return out


def _bound(name, step, binds):
    """One step as the digest's input holds it."""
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


def _said(step):
    return dict(action=step.action, reason=step.reason, changes=list(step.changes))


def assemble(identity, installation, version, sources, shared):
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
    approvable = None
    if not blocked and not unknown:
        approvable = digest(
            dict(
                schema=VERSION,
                identity=dict(
                    org_id=identity.org_id, region=identity.region, user=identity.username
                ),
                databases=dict(
                    database=installation.database, ops_database=installation.ops_database
                ),
                target=version,
                modes={name: mode for name, mode, _, _ in shared},
                steps=[_bound(*entry) for entry in steps],
            )
        )
    return dict(
        upgrade_plan=VERSION,
        target=version,
        observed=dict(
            org=identity.org_name,
            org_id=identity.org_id,
            region=identity.region,
            user=identity.username,
        ),
        sources=[dict(source=source, **_said(step)) for source, step, _ in sources],
        shared=[
            dict(
                component=name,
                mode=mode,
                **(_said(step) if step else dict(action=None, reason=None, changes=[])),
                dependents=None
                if step is None or step.dependents is None
                else sorted(step.dependents),
            )
            for name, mode, step, _ in shared
        ],
        blocked=[dict(component=n, reason=r) for n, r in blocked],
        unknown=[dict(component=n, reason=r) for n, r in unknown],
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
        if part["dependents"]:
            lines.append(f"  used by: {', '.join(part['dependents'])}")
    if plan["digest"]:
        lines.append(f"installation digest: {plan['digest']}")
    else:
        lines.append(f"No digest, so nothing to approve: {NARROW}.")
    return "\n".join(lines)
