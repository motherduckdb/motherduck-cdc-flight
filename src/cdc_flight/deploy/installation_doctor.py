"""`cdc-flight-doctor --installation`'s report: the identity check, then each source the
descriptor lists through doctor.diagnose, as one envelope with its own version
(dev-docs/installation.md). Reads only. From the file it prints source ids and, once the
connection matches them, the org and user; doctor's summaries can name the two databases. No
other value of the file, and no path, share or title, is printed."""

import json

from cdc_flight.core.ops import doctor, doctor_cli
from cdc_flight.deploy import (
    build_flight,
    deploy_dive,
    deploy_flights,
    deploy_notifier,
    deploy_store,
    inspection,
    installation_file,
    installation_identity,
    manifest,
    origin,
    setup_cli,
    source_inventory,
    upgrade_apply,
)
from cdc_flight.deploy import journal as jn

VERSION = 1
RETRY, APPROVAL, VERIFICATION, INCOMPATIBLE, DECISION = (
    inspection.RETRY,
    inspection.APPROVAL,
    inspection.VERIFICATION,
    inspection.INCOMPATIBLE,
    inspection.DECISION,
)
# What a problem or an unchecked line asks of the owner, by doctor check id (the part before
# ":"). A test holds that every id doctor.py writes is here.
KINDS = {
    "source": VERIFICATION,
    "alerts": VERIFICATION,
    "alerts_view": INCOMPATIBLE,
    "muted_rules": VERIFICATION,
    "notifier": VERIFICATION,
    "flights": VERIFICATION,
    "flight": VERIFICATION,
    "flight_change-log_database": VERIFICATION,
    "flight_status_database": VERIFICATION,
    "last_ingest_run": RETRY,
    "last_apply_run": RETRY,
    "last_backfill_run": RETRY,
    "last_compaction_run": RETRY,
    "last_preflight_run": RETRY,
    "tables": VERIFICATION,
    "rebuilds": VERIFICATION,
    "queue": VERIFICATION,
    "release_levels": INCOMPATIBLE,
}
# An `alert:<rule>` line is its rule's kind; a rule not named is VERIFICATION.
ALERT_KINDS = {
    **dict.fromkeys(
        (
            "slot_lost",
            "new_epoch",
            "table_needs_action",
            "table_held",
            "backfill_blocked",
            "backfill_failed",
            "paused_expiring",
            "consumer_expiry",
            "storage_budget",
        ),
        DECISION,
    ),
    **dict.fromkeys(
        (
            "ingest_failing",
            "apply_failing",
            "backfill_stalled",
            "backfill_not_progressing",
            "backfill_queue_stuck",
            "mirror_behind",
            "mirror_behind_page",
            "notifier_failing",
            "replica_lag",
        ),
        RETRY,
    ),
}
READ_AGAIN = inspection.READ_AGAIN
# How each optional component is named to the owner.
COMPONENTS = {
    "setup": 'the "Setup" Flight',
    "notifier": "the notifier Flight",
    "dive": "the operations Dive",
}
UNCHECKED_ALWAYS = (
    *doctor.NOT_CHECKED,
    "whether a database was dropped and created again: databases are matched by name and the "
    "connected owner (Flights and Dives by id)",
)


def release_levels(package):
    """{command: level} a deploy of release `package` records, from its committed manifest;
    None for a commit pin or a release this package has no manifest of."""
    found = manifest.load(package) if build_flight.released(package) else None
    return found["levels"] if found else None


def kind_of(check_id):
    family, _, rest = check_id.partition(":")
    if family == "alert":
        return ALERT_KINDS.get(rest, VERIFICATION)
    return KINDS.get(family, VERIFICATION)


def problem(check):
    """doctor.Check as the envelope holds it: no `details` (rows), and a kind."""
    kind, step = None, check.next_step
    if check.state in (doctor.PROBLEM, doctor.UNCHECKED):
        kind = kind_of(check.id)
        if step is None:  # a read that failed
            kind, step = RETRY, READ_AGAIN
    return dict(id=check.id, state=check.state, summary=check.summary, next_step=step, kind=kind)


def source_report(con, source, installation):
    """One source: `present`, `absent`, `deleted`, or `unknown` when a read failed."""
    database, ops_database = installation.database, installation.ops_database
    try:
        known, deleted, unreadable = doctor.known_source(
            doctor.Source(con, source, database, ops_database)
        )
        if not (known or deleted or unreadable):
            state = "absent"
            checks = [
                doctor.Check(
                    "source",
                    doctor.PROBLEM,
                    f"nothing records the source {source} in the status database",
                    "deploy it, or take it out of the installation file's sources",
                )
            ]
        else:
            # Unread deletion records: a source seen elsewhere may have been deleted.
            no_record = any(
                u.startswith(("deleted_sources ", "ingest_status ")) for u in unreadable
            )
            state = "deleted" if deleted else "present" if known and not no_record else "unknown"
            checks = doctor.diagnose(con, source, database, ops_database, release_levels)
    except doctor.ReadOnlyError:
        raise
    except Exception as exc:  # the type only: a message can name a connection
        state = "unknown"
        checks = [
            doctor.Check("source", doctor.UNCHECKED, f"could not be checked ({type(exc).__name__})")
        ]
    return dict(source=source, state=state, checks=[problem(c) for c in checks])


def _line(id, state, summary, next_step=None, kind=None):
    return dict(id=id, state=state, summary=summary, next_step=next_step, kind=kind)


def _inspected(name, component, md, installation):
    """The component's state and lines, from its own read-only inspection."""
    out = []
    if name == "dive":
        if component.title is None or component.share is None:
            step = "add the Dive's title and share under [dive] in the installation file"
            summary = f"{COMPONENTS[name]} can't be looked at without its title and share"
            return "unknown", [_line(name, doctor.UNCHECKED, summary, step, DECISION)]
        found = deploy_dive.inspect(
            md.con,
            title=component.title,
            database=installation.ops_database,
            share=component.share,
            expect_user=installation.owner,
        )
        lines = deploy_dive.problems(found)
    elif name == "setup":
        found = setup_cli.inspect(md, installation.ops_database)
        lines = setup_cli.problems(found)
    else:
        nf = None
        if component.file is not None:
            try:
                nf = deploy_notifier.load(component.file)
            except Exception as exc:  # the type only: a parse error quotes the file
                out.append(
                    _line(
                        "notifier:file",
                        doctor.UNCHECKED,
                        f"couldn't read the notifier file ({type(exc).__name__})",
                        "check it with `cdc-flight-deploy notifier <file>`",
                        VERIFICATION,
                    )
                )
        if nf is not None and nf.org != installation.org:
            out.append(
                _line(
                    "notifier:org",
                    doctor.PROBLEM,
                    "the notifier file names another org than the installation file",
                    "set [notifier] file to this installation's notifier file",
                    DECISION,
                )
            )
        found = deploy_notifier.inspect(md, nf, installation.ops_database)
        lines = deploy_notifier.problems(found)
    out += _lines_of(lines)
    if found.state == inspection.ABSENT:  # the file says there is one
        out = [c for c in out if c["id"] != f"{name}:absent"]
        out.append(
            _line(
                f"{name}:missing",
                doctor.PROBLEM,
                f"{COMPONENTS[name]} is {component.mode} in the installation file, "
                "but wasn't found",
                'deploy it, or set its mode to "absent"',
                DECISION,
            )
        )
    return found.state, out


def shared_report(name, component, md, installation):
    state, checks = "unknown", []
    if component.mode in (installation_file.INSPECT_ONLY, installation_file.MANAGED):
        try:
            state, checks = _inspected(name, component, md, installation)
        except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
            checks = [
                _line(
                    name,
                    doctor.UNCHECKED,
                    f"{COMPONENTS[name]} could not be checked ({type(exc).__name__})",
                    READ_AGAIN,
                    VERIFICATION,
                )
            ]
    return dict(component=name, mode=component.mode, state=state, checks=checks)


def _inventory(con, installation, md):
    """({source: its inventory lines}, the lines about no one source)."""
    try:
        found = source_inventory.inventory(
            md,
            deploy_store.Store(con),  # saved files: cdc_deploy, not the change-log database
            installation.sources,
            org=installation.org,
            target=origin.version(),
            ops_database=installation.ops_database,
            database=installation.database,
            overrides=installation.overrides,
        )
        return (
            {s.source: _lines_of(source_inventory.problems(s)) for s in found.sources},
            _lines_of(source_inventory.shared_problems(found)),
        )
    except doctor.ReadOnlyError:
        raise
    except (Exception, SystemExit) as exc:  # the type only
        line = _line(
            "inventory",
            doctor.UNCHECKED,
            f"the Flights couldn't be compared with what was deployed ({type(exc).__name__})",
            READ_AGAIN,
            VERIFICATION,
        )
        return {source: [line] for source in installation.sources}, []


def _lines_of(problems):
    return [_line(p.code, p.state, p.summary, p.next_step, p.kind) for p in problems]


def _upgrades(con):
    """(the unfinished upgrades of the journal, their lines). None when it can't be read."""
    try:
        found = upgrade_apply.unfinished(con)
    except doctor.ReadOnlyError:
        raise
    except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
        reason = f"{type(exc).__name__}"
        if isinstance(exc, jn.Refused):
            reason = upgrade_apply.refusal(exc).reason
        summary = f"unfinished upgrades could not be read ({reason})"
        return None, [_line("upgrade", doctor.UNCHECKED, summary, READ_AGAIN, RETRY)]
    step = "see `cdc-flight-deploy upgrade <installation file>`, which prints how to resume it"
    return found, [
        _line(
            f"upgrade:{one['id']}",
            doctor.PROBLEM,
            f"upgrade {one['id']} to {one['target']} is unfinished: {', '.join(one['covers'])}",
            step,
            DECISION,
        )
        for one in found
    ]


def report(con, installation, md=None):
    """The envelope, on an open connection that has the status, change-log and mirror
    databases. installation_identity.IdentityError before anything else is read."""
    identity = installation_identity.check(con, installation)
    md = md or deploy_flights.MD(con)
    refusal = installation_file.source_ops_refusal(installation)
    if refusal:  # reading another database would call deployed sources missing
        sources = [
            dict(
                source=source,
                state="unknown",
                checks=[_line("source:ops_database", doctor.PROBLEM, *refusal, DECISION)],
            )
            for source in installation.sources
        ]
        compared, shared_lines = {source: [] for source in installation.sources}, []
    else:
        sources = [source_report(con, source, installation) for source in installation.sources]
        compared, shared_lines = _inventory(con, installation, md)
    for part in sources:
        lines = compared[part["source"]]
        if part["state"] == "absent":  # already said by the line about the status database
            lines = [c for c in lines if c["id"] != "inventory:absent"]
        part["checks"] += lines
    upgrades, upgrade_checks = _upgrades(con)
    return dict(
        installation=VERSION,
        observed=dict(
            org=identity.org_name,
            org_id=identity.org_id,
            region=identity.region,
            user=identity.username,
        ),
        checks=[*shared_lines, *upgrade_checks],
        sources=sources,
        shared=[
            shared_report(name, getattr(installation, name), md, installation)
            for name in installation_file.OPTIONAL
        ],
        upgrades=upgrades,
        unchecked=list(UNCHECKED_ALWAYS),
    )


def _every_check(out):
    yield from out["checks"]
    for part in (*out["sources"], *out["shared"]):
        yield from part["checks"]


def exit_code(out):
    states = {c["state"] for c in _every_check(out)}
    return 2 if doctor.PROBLEM in states else 3 if doctor.UNCHECKED in states else 0


def _lines(checks):
    for check in sorted(checks, key=lambda c: doctor.ORDER.index(c["state"])):
        yield f"  {check['state']:<9}  {check['summary']}"
        if check["next_step"]:
            kind = f" ({check['kind']})" if check["kind"] else ""
            yield f"  {'':<9}  next: {check['next_step']}{kind}"


def as_text(out):
    seen = out["observed"]
    lines = [
        f"Installation of {seen['user']} in {seen['org']} "
        f"(org id {seen['org_id']}, region {seen['region'] or 'unknown'})"
    ]
    lines += _lines(out["checks"])
    for part in out["sources"]:
        lines.append(f"Source {part['source']}: {part['state']}")
        lines += _lines(part["checks"])
    for part in out["shared"]:
        name = COMPONENTS[part["component"]]
        mode = part["mode"]
        said = {
            installation_file.UNSPECIFIED: "not in the installation file",
            installation_file.ABSENT: "marked absent in the installation file",
        }.get(mode, mode)
        if part["state"] != "unknown":
            said = f"{said}, {part['state']}"
        lines.append(f"{name[0].upper()}{name[1:]}: {said}")
        lines += _lines(part["checks"])
    lines.append("Not checked by this command:")
    lines += [f"  - {line}" for line in out["unchecked"]]
    return "\n".join(lines)


def command(path, as_json):
    """--installation: always exits (0, 2, 3, or 1 by SystemExit's message)."""
    try:
        described = installation_file.load(path)
    except installation_file.DescriptorError as exc:
        raise SystemExit(f"cdc-flight-doctor: {exc}") from None
    doctor_cli.require_token()
    first, *others = described.sources
    try:
        con = doctor_cli.connect(described.database, described.ops_database, f"{first}_mirror")
    except Exception as exc:
        raise SystemExit(
            f"cdc-flight-doctor: could not open the status database ({type(exc).__name__})"
        ) from None
    try:
        for source in others:
            doctor_cli.attach_mirror(con, f"{source}_mirror")
        out = report(con, described)
    except installation_identity.IdentityError as exc:
        raise SystemExit(f"cdc-flight-doctor: {exc}") from None
    except Exception as exc:  # the type only: a message can name a connection
        raise SystemExit(
            f"cdc-flight-doctor: could not check the installation ({type(exc).__name__})"
        ) from None
    finally:
        con.close()
    print(json.dumps(out, default=str) if as_json else as_text(out))
    raise SystemExit(exit_code(out))


def main(argv=None):
    """The `cdc-flight-doctor` command: doctor_cli's, with --installation."""
    doctor_cli.main(argv, installation=command, levels_of=release_levels)
