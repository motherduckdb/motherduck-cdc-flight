"""The "Setup" Flight's upgrade as an approval, a comparison with it and its apply, in the source
adapter's terms (deploy/source_adapter.py). An upgrade starts no Setup run: what a `setup
bootstrap` would make is either required to exist already (refused when missing) or made here, by
the `schema` phase (the operations tables and columns, and the setup tables: add-only DDL).
`planned()`, `approve()` and `compare()` only read."""

import dataclasses

from cdc_flight.core.setup import store as setup_store
from cdc_flight.deploy import (
    deploy_dive,
    deploy_store,
    inspection,
    installation_file,
    setup_cli,
    setup_flight,
)
from cdc_flight.deploy import (
    deploy_flights as df,
)
from cdc_flight.deploy.source_adapter import (
    CONFLICT,
    DONE,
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

OPS = setup_flight.OPS
DEPLOY = setup_flight.DEPLOY
COMMAND = "setup"
BOOTSTRAP = '`cdc-flight-deploy setup bootstrap --visibility owner|org --confirm "BOOTSTRAP <org>"`'


@dataclasses.dataclass(frozen=True)
class Planned:
    """What the upgrade's preview shows of the Setup step. `step`: setup_cli.planned()'s, made
    BLOCKED when something only a bootstrap makes is missing, and "update" while `schema` isn't
    empty. `schema`: the missing tables and columns, which the preview prints and the digest
    binds. `unchecked`: what wasn't checked. `open_setups`: the sources whose setup isn't finished,
    which need `draft` and `check` again once the Flight is updated."""

    step: inspection.PlannedStep
    schema: tuple = ()
    unchecked: tuple = ()
    open_setups: tuple = ()


@dataclasses.dataclass(frozen=True)
class Approval:
    """Plain values only: a journal can store them."""

    version: str
    package: str
    flight_id: str
    content: str
    before: dict  # the Flight's {version, fingerprint} as approved
    schema: tuple  # the tables and columns that may be made


def _schema_wanted():
    """{database: {table: columns, or None where only the table is made}}: what create_schema()
    and store.ensure() can make. ensure() never adds a column."""
    ops = {}
    for table, ddl in deploy_dive.TABLES.items():
        body = ddl.split(",PRIMARY KEY(")[0]
        ops[table] = tuple(c.split(" ", 1)[0].strip('"') for c in body.split(","))
    return {OPS: ops, DEPLOY: dict.fromkeys(setup_store.TABLES)}


def missing_schema(md, only=None):
    """The missing "database.table" and "database.table.column" names, sorted, of both databases
    or of `only`. Read only; a database that doesn't exist, or a failed read, raises."""
    out = []
    for database, tables in _schema_wanted().items():
        if only not in (None, database):
            continue
        if not setup_flight._attach(md.con, database):
            raise LookupError(database)
        have = {}
        for table, column in md.con.execute(
            "SELECT table_name, column_name FROM duckdb_columns() "
            "WHERE database_name = ? AND schema_name = 'main'",
            [database],
        ).fetchall():
            have.setdefault(table, set()).add(column)
        for table, columns in tables.items():
            if table not in have:
                out.append(f"{database}.{table}")
                continue
            out += [f"{database}.{table}.{c}" for c in columns or () if c not in have[table]]
    return tuple(sorted(out))


def missing_effects(md, dive):
    """(refusals, unchecked): what only a bootstrap makes and this installation lacks. `dive`: the
    installation file's [dive] component. A Dive the file doesn't manage is never required. A
    failed read raises."""
    missing = [f"the database {name}" for name in (OPS, DEPLOY) if not md.database_exists(name)]
    key = (setup_flight.REGISTRY_SOURCE, setup_flight.REGISTRY_COMMAND)
    if md.database_exists(OPS):
        if not any((r["source_id"], r["command"]) == key for r in md.flight_registry(OPS)):
            missing.append('the "Setup" Flight\'s row in cdc_ops')
    shares = md.con.execute(
        "SELECT count(*) FROM MD_LIST_DATABASE_SHARES() WHERE name = ?", [OPS]
    ).fetchone()
    if not shares[0]:
        missing.append(f"the {OPS} share")
    unchecked = []
    if dive.mode == installation_file.MANAGED:
        titled = md.con.execute(
            "SELECT count(*) FROM MD_LIST_DIVES() WHERE title = ?", [dive.title]
        ).fetchone()
        if not titled[0]:
            missing.append("the operations Dive")
    elif dive.mode != installation_file.ABSENT:
        unchecked.append(
            "the operations Dive wasn't checked: the installation file doesn't mark it managed"
        )
    refusals = tuple(f"{what} is missing: run {BOOTSTRAP}" for what in missing)
    return refusals, tuple(unchecked)


def planned(md, package, version, dive, ops_database=OPS):
    """The Planned Setup step of an upgrade. Read only; a failed read is an UNKNOWN step."""
    if ops_database != OPS:
        reason = f"this release upgrades an installation on the operations database {OPS} only"
        return Planned(inspection.PlannedStep(inspection.BLOCKED, reason))
    try:
        refusals, unchecked = missing_effects(md, dive)
        if refusals:
            blocked = inspection.PlannedStep(inspection.BLOCKED, "; ".join(refusals))
            return Planned(blocked, unchecked=unchecked)
        step = setup_cli.planned(md, package, version, ops_database)
        if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
            return Planned(step, unchecked=unchecked)
        schema = missing_schema(md)
        open_setups = tuple(
            sorted(
                source
                for source, body in setup_flight.setup_rows(md.con).items()
                if body.get("stop") != "done"
            )
        )
    except (Exception, SystemExit) as exc:  # the type only: a message can name a connection
        reason = f'couldn\'t plan the "Setup" Flight ({type(exc).__name__})'
        return Planned(inspection.PlannedStep(inspection.UNKNOWN, reason))
    if schema:
        step = dataclasses.replace(step, action=inspection.UPDATE)
    return Planned(step, schema, unchecked, open_setups)


def _usable(md, flight_id, summary):
    """Why this Flight can't be updated as approved, or None."""
    if str(summary.get("status", "ACTIVE")) != "ACTIVE":
        return "the Flight isn't ACTIVE"
    if md.grantees(flight_id):
        return "others are granted access to the Flight: revoke those grants"
    return None


def approve(md, package, version, dive):
    """The Approval of the Setup step of an upgrade; Refused unless it can be applied."""
    plan = planned(md, package, version, dive)
    step = plan.step
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        raise Refused(step.reason or 'the "Setup" Flight can\'t be upgraded: preview shows why')
    summary, live = md.state(step.id)
    reason = _usable(md, step.id, summary)
    if reason:
        raise Refused(reason)
    return Approval(
        version=version,
        package=package,
        flight_id=step.id,
        content=step.content,
        before=dict(step.before),
        schema=plan.schema,
    )


def _flight(md, approval):
    step = setup_cli.planned(md, approval.package, approval.version, OPS)
    if step.action == inspection.UNKNOWN:
        return UNKNOWN, step.reason
    if step.action not in (inspection.UPDATE, inspection.UNCHANGED):
        return CONFLICT, step.reason
    if step.id != approval.flight_id:
        return CONFLICT, "it's another Flight than the approved one"
    if step.content != approval.content:
        return CONFLICT, "this tool would deploy something else than was approved"
    summary, live = md.state(step.id)
    reason = _usable(md, step.id, summary)
    if reason:
        return CONFLICT, reason
    now = df.observed(summary, live)
    if not df.differences(setup_flight.definition(approval.package, approval.version), now):
        return DONE, None
    if inspection.before(summary, now) == approval.before:
        return TODO, None
    return CONFLICT, "the Flight is neither as before nor as approved"


def _schema_state(md, approval):
    missing = missing_schema(md)
    if not missing:
        return DONE, None
    extra = sorted(set(missing) - set(approval.schema))
    if extra:
        return CONFLICT, f"missing and not in the approved plan: {', '.join(extra)}"
    return TODO, None


def compare(md, approval, dive):
    """[Phase] of the Setup step against the live state: "flight", then "schema"; and an
    "inventory" phase first when something only a bootstrap makes is missing."""
    try:
        refusals, _ = missing_effects(md, dive)
        if refusals:
            return [Phase("inventory", None, CONFLICT, "; ".join(refusals))]
        return [
            Phase("flight", COMMAND, *_flight(md, approval)),
            Phase("schema", None, *_schema_state(md, approval)),
        ]
    except (Exception, SystemExit) as exc:
        reason = f"a read failed ({type(exc).__name__})"
        return [Phase("inventory", None, UNKNOWN, reason)]


def apply(md, approval, journal, dive, *, guard=lambda con: con):
    """Do what compare() says is still to do, and return the Result. The journal and Stopped are
    the source adapter's apply()'s. `guard(con)` wraps the connection the schema phase writes
    through (the upgrade's claim check). Never creates a Flight and never starts a run."""
    told = _Told(journal)
    try:
        return _apply(md, approval, told, dive, guard)
    except Stopped:
        raise
    except (Exception, SystemExit) as exc:
        if exc is told.raised:
            raise
        reason = f"a read failed while applying ({type(exc).__name__})"
        raise Stopped([Phase("inventory", None, UNKNOWN, reason)]) from None


def _apply(md, approval, journal, dive, guard):
    phases = compare(md, approval, dive)
    stops = [p for p in phases if p.state in (CONFLICT, UNKNOWN)]
    if stops:
        raise Stopped(stops)
    flight, schema = phases

    def update():
        desired = setup_flight.definition(approval.package, approval.version)
        summary, live = md.state(approval.flight_id)
        fields = df.differences(desired, df.observed(summary, live))
        md.update(approval.flight_id, desired, fields)

    if flight.state == TODO and _write(journal, flight, lambda: _flight(md, approval), update):
        state, reason = _flight(md, approval)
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

    def make():
        con = guard(md.con)
        deploy_dive.create_schema(con, OPS)
        setup_store.ensure(con)

    def judged():
        return _schema_state(md, approval)

    added = []

    def make_counted():
        added.extend(missing_schema(md))
        make()

    if _still_to_do(schema, *judged()) and _write(journal, schema, judged, make_counted):
        missing = missing_schema(md)
        _read_back(schema, not missing, f"still missing: {', '.join(missing)}")
        journal.done(schema, dict(added=len(added)))
    else:
        journal.done(schema, dict(found=True))

    after = compare(md, approval, dive)
    stops = [p for p in after if p.state != DONE]
    if stops:
        raise Stopped(stops)
    return Result(after, "skipped")
