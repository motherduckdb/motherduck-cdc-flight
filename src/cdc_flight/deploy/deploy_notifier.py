"""Create or update the notifier Flight from one file (docs/alerting.md, "Deploy the
notifier"): plan, then --apply --expect <digest>, as scripts/deploy_flights.py does.

    uv run python scripts/deploy_notifier.py <notifier.toml> [--apply --expect <digest>] [--adopt]

- One notifier per ops database, owner-only (no grantees), scheduled `*/5` by default.
- The Flight is the self-contained build (scripts/build_notifier.py) with a pinned duckdb.
- After a clean read-back it writes the Flight to `cdc_ops.flights` (source '*', command
  'notify', where the other Flights' deploys find its id for the immediate kicks), replaces
  the '*' rows of `cdc_ops.alert_settings` with the file's [alerts] (every source's
  defaults) and installs the alerts view.
- The file holds names, never secret values; the channels' keys are in a Flights secret,
  checked by name only.
- `routes = "none"` deploys it with no channels: alerts are evaluated and recorded in
  `alert_state`, nothing is sent, and no secret is needed (one is attached only if the file
  names it, for HEARTBEAT_URL). An empty or missing `routes` is refused, so that's never an
  accident.
"""

import argparse
import dataclasses
import json
import re
import sys
import tomllib
from pathlib import Path

from cdc_flight import notifier
from cdc_flight.core.runtime import chain
from cdc_flight.deploy import build_notifier, inspection, origin
from cdc_flight.deploy import deploy_flights as df

COMMAND = "notify"
SOURCE = "*"
DEFAULT_SCHEDULE = "*/5 * * * *"
MAX_RUNTIME_S = 240  # below the notifier's lease (notifier.LEASE_S)
NO_CHANNELS_LINE = "channels: none (alerts recorded only)"
CHART = Path(__file__).resolve().parent / "charts" / "notify.mmd"
SCHEMA = {
    "": {"org", "notifier", "alerts"},
    "notifier": {
        "name",
        "schedule",
        "instance",
        "secret",
        "routes",
        "dive_url",
        "digest_hour_utc",
        "message_detail",
        "ops_database",
        "email",
    },  # fmt: skip
    "email": {"to", "from", "smtp_host", "smtp_port"},
}


class SourceError(ValueError):
    pass


@dataclasses.dataclass(frozen=True)
class NotifierFile:
    org: str
    name: str
    schedule: str
    instance: str | None
    secret: str | None  # None: no channels and no secret named
    config: dict
    alerts: tuple
    database: str


def load(path):
    """The validated notifier file. Pure: no network."""
    try:
        raw = tomllib.loads(Path(path).read_text())
    except tomllib.TOMLDecodeError as exc:
        raise SourceError(f"not valid TOML: {exc}") from None
    for section, allowed in (("", SCHEMA[""]), ("notifier", SCHEMA["notifier"])):
        table = raw if section == "" else raw.get(section, {})
        unknown = set(table) - allowed
        if unknown:
            raise SourceError(f"unknown key(s) in {section or 'the file'}: {sorted(unknown)}")
    n = raw.get("notifier", {})
    email = n.get("email", {})
    if set(email) - SCHEMA["email"]:
        raise SourceError(
            f"unknown key(s) in [notifier.email]: {sorted(set(email) - SCHEMA['email'])}"
        )
    try:  # every string, lists included (email.to), as deploy_flights checks its file
        df._no_secret(raw.get("org"), "org")
        for k, v in n.items():
            if k != "email":
                df._no_secret(v, f"notifier.{k}")
        for k, v in email.items():
            df._no_secret(v, f"notifier.email.{k}")
    except df.SourceError as exc:
        raise SourceError(str(exc)) from None
    org = raw.get("org")
    if not isinstance(org, str) or not org:
        raise SourceError("org is required")
    name = n.get("name", DEFAULT_NAME)
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
        raise SourceError("notifier.name: letters, digits, '-', '_', '.'")
    schedule = n.get("schedule", DEFAULT_SCHEDULE)
    if not isinstance(schedule, str) or not df.CRON.fullmatch(schedule):
        raise SourceError("notifier.schedule must be a 5-field cron")
    instance = n.get("instance", "F4")
    if instance not in df.INSTANCES:
        raise SourceError(f"notifier.instance must be one of {df.INSTANCES}")
    routes = n.get("routes", "")
    if not isinstance(routes, str) or not routes.strip():
        raise SourceError(
            'notifier.routes is required, for example "slack:page,notify,digest", '
            'or "none" for no channels'
        )
    no_channels = routes.strip() == notifier.NO_CHANNELS
    # No channels: no secret unless named (it can hold HEARTBEAT_URL).
    secret = n.get("secret", None if no_channels else notifier.SECRET)
    if secret is not None and (
        not isinstance(secret, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", secret)
    ):
        raise SourceError("notifier.secret must be a Flights secret name")
    database = n.get("ops_database", notifier.DATABASE)
    config = {
        "CDC_OPS_DATABASE": database,
        "CDC_ALERT_SECRET": secret or "",
        "CDC_ALERT_ROUTES": routes.strip(),
        "CDC_ALERT_DIVE_URL": n.get("dive_url", ""),
        "CDC_ALERT_DIGEST_HOUR_UTC": str(n.get("digest_hour_utc", 8)),
        "CDC_ALERT_MESSAGE_DETAIL": n.get("message_detail", "names"),
        "CDC_ALERT_EMAIL_TO": ",".join(email.get("to", []))
        if isinstance(email.get("to", []), list)
        else "",
        "CDC_ALERT_EMAIL_FROM": email.get("from", ""),
        "CDC_ALERT_SMTP_HOST": email.get("smtp_host", ""),
        "CDC_ALERT_SMTP_PORT": str(email.get("smtp_port", 587)),
    }
    if not all(isinstance(v, str) for v in config.values()):
        raise SourceError(
            "notifier settings must be strings (digest_hour_utc and smtp_port numbers)"
        )
    # The notifier validates its config the same way at run time; refuse it here first.
    # Secrets are checked by name (preconditions); here they're stand-ins.
    probe = {**config, **{f"{secret}_{k}": "set" for k in notifier.SECRET_KEYS}}
    try:
        notifier.Settings(probe)
    except SystemExit as exc:
        raise SourceError(str(exc)) from None
    try:
        alerts = df.alert_settings(raw.get("alerts", {}))
    except df.SourceError as exc:
        raise SourceError(str(exc)) from None
    return NotifierFile(org, name, schedule, instance, secret, config, alerts, database)


def desired(nf):
    return df.Desired(
        command=COMMAND,
        name=nf.name,
        source_code=build_notifier.source(),
        requirements_txt=build_notifier.requirements(),
        config=dict(nf.config),
        secrets=(nf.secret,) if nf.secret else (),
        instance=nf.instance,
        max_runtime_sec=MAX_RUNTIME_S,
        schedule=nf.schedule,
        chart=CHART.read_text(),
    )


def recognised(current):
    return current.get("source_code", "").startswith('"""The cdc-flight notifier')


def plan(md, nf, adopt=False):
    """One Step for the notifier Flight. Reads only."""
    mine = [f for f in md.flights(True) if f["flight_name"] == nf.name]
    others = [f for f in md.flights(False) if f["flight_name"] == nf.name and f not in mine]
    d = desired(nf)
    if others and not mine:
        return df.Step(COMMAND, nf.name, "REFUSE", reason="a Flight of that name is someone else's")
    if len(mine) > 1:
        return df.Step(COMMAND, nf.name, "REFUSE", reason="you own two Flights of that name")
    if not mine:
        return df.Step(COMMAND, nf.name, "create", content=df.content(d))
    fid = mine[0]["flight_id"]
    if md.grantees(fid):
        return df.Step(
            COMMAND, nf.name, "REFUSE", reason="it has grantees (owner-only)", flight_id=fid
        )
    summary, current = md.state(fid)
    if not adopt and not recognised(current):
        return df.Step(COMMAND, nf.name, "REFUSE", flight_id=fid,
                       reason="not the notifier build (pass --adopt to take it over)")  # fmt: skip
    fields = df.differences(d, df.observed(summary, current))
    return df.Step(
        COMMAND,
        nf.name,
        "update" if fields else "unchanged",
        fields,
        flight_id=fid,
        content=df.content(d),
    )


def read_back(md, nf):
    mine = {f["flight_name"]: f for f in md.flights(True)}
    if nf.name not in mine:
        return False, dict(command=COMMAND, name=nf.name, ok=False, missing=True)
    fid = mine[nf.name]["flight_id"]
    summary, current = md.state(fid)
    fields = df.differences(desired(nf), df.observed(summary, current))
    check = dict(fields=not fields, grantees=md.grantees(fid) == 0,
                 status=str(summary.get("status", "ACTIVE")) == "ACTIVE")  # fmt: skip
    row = dict(command=COMMAND, name=nf.name, id=fid, version=int(summary["current_version"]),
               check=check, ok=all(check.values()), schedule=nf.schedule,
               interval_s=df.cron_interval(nf.schedule), max_runtime_sec=MAX_RUNTIME_S)  # fmt: skip
    if fields:
        row["differs"] = fields
    return row["ok"], row


DEFAULT_NAME = "cdc-notifier"


def _dependents(md, rows, flight_id, problems):
    """The sources whose Flights, as cdc_ops.flights records them, bake `flight_id` live for
    their immediate kicks; None when any of them can't be read."""
    out, complete = set(), rows is not None
    for row in rows or ():
        source, command, source_flight = row["source_id"], row["command"], row["flight_id"]
        if source == SOURCE or chain.NOTIFY_KEY not in chain.FLIGHT_CONFIG.get(command, ()):
            continue
        current = problems.read(
            f"{source}'s {command} Flight", lambda: df.observed(*md.state(source_flight))
        )
        if current is None:
            complete = False
        elif current["config"].get(chain.NOTIFY_KEY) == flight_id:
            out.add(source)
    return tuple(sorted(out)) if complete else None


def inspect(md, nf=None, database=None):
    """The notifier Flight as it is, read only (inspection.Component). `md`:
    deploy_flights.MD. `nf`: the notifier file, when the owner has it; then the facts say
    whether the live Flight matches it. "absent" assumes the caller can see the database of
    cdc_ops.flights: one it can't see reads as one that isn't there. Secrets are named, never read; addresses and the
    Dive link are left out."""
    database = database or (nf.database if nf else notifier.DATABASE)
    problems = inspection.Problems()
    rows = problems.read("cdc_ops.flights", lambda: md.flight_registry(database))
    registered = None
    if rows is not None:
        registered = next(
            (r["flight_id"] for r in rows if (r["source_id"], r["command"]) == (SOURCE, COMMAND)),
            "",
        )
    name = nf.name if nf else DEFAULT_NAME
    found = inspection.find_flight(md, name, registered, problems)
    facts, dependents = dict(registered=found.registered, duplicates=found.duplicates), ()
    if nf:
        facts["file_fingerprint"] = df.content(desired(nf))
    if found.state == inspection.PRESENT:
        # plan() refuses a notifier with grantees: it is owner-only.
        facts["grantees"] = problems.read("its grantees", lambda: md.grantees(found.flight_id))
        current = problems.read(
            "the Flight's version", lambda: df.observed(*md.state(found.flight_id))
        )
        if current is not None:
            facts.update(
                recognised=recognised(current),
                schedule=current["schedule"],
                routes=current["config"].get("CDC_ALERT_ROUTES"),
                secrets=current["secrets"],
            )
            if nf:
                differs = df.differences(desired(nf), current)
                if found.name != nf.name:  # plan() looks by name: it would create another
                    differs = ["name", *differs]
                facts.update(matches_file=not differs, differs=tuple(differs))
        dependents = _dependents(md, rows, found.flight_id, problems)
    elif found.state == inspection.UNKNOWN:
        dependents = None
    facts["failed_reads"] = problems.failed_reads
    return inspection.Component(
        "notifier", found.state, found.flight_id, found.owned, facts, dependents, tuple(problems)
    )


def problems(found):
    """What a report says about inspect()'s result: inspection.Problem tuples."""
    P = inspection.Problem
    flight = "the notifier Flight"
    out = []

    def add(code, state, summary, next_step=None, kind=None):
        out.append(P(f"notifier:{code}", state, summary, next_step, kind))

    def unchecked(code, summary):
        add(code, inspection.UNCHECKED, summary, inspection.READ_AGAIN, inspection.VERIFICATION)

    def decide(code, summary, next_step):
        add(code, inspection.PROBLEM, summary, next_step, inspection.DECISION)

    facts = found.facts
    if found.state == inspection.UNKNOWN:
        if facts.get("duplicates"):
            decide(
                "duplicates",
                f"more than one Flight has {flight}'s name",
                "keep one in MotherDuck and delete or rename the others",
            )
        else:
            unchecked("unreadable", f"couldn't tell whether {flight} exists")
    elif found.state == inspection.ABSENT:
        add("absent", inspection.NOTE, "no notifier Flight was found")
    else:
        if not found.owned:
            decide("not_owner", f"{flight} isn't yours", "connect as its owner to change it")
        if facts.get("registered") is False:
            add(
                "not_recorded",
                inspection.PROBLEM,
                f"cdc_ops doesn't record {flight}",
                "apply the notifier file, which records it",
                inspection.VERIFICATION,
            )
        grantees = facts.get("grantees")
        if grantees is None:
            unchecked("grantees_unreadable", f"couldn't read who {flight} is shared with")
        elif grantees:
            decide(
                "grantees",
                f"{flight} is shared with others; it must be its owner's alone",
                "remove the grants on it in MotherDuck",
            )
        if "recognised" not in facts:
            unchecked("version_unreadable", f"couldn't read what {flight} runs")
        elif not facts["recognised"]:
            decide(
                "not_notifier",
                "the Flight under the notifier's name isn't a notifier build",
                "rename it, or plan taking it over with `cdc-flight-deploy notifier <file> --adopt`, "
                "then apply that plan",
            )
        differs = facts.get("differs") or ()
        # With a file, only when the file wants a schedule.
        unscheduled = "schedule" in facts and facts["schedule"] is None
        if unscheduled and ("matches_file" not in facts or "schedule" in differs):
            add(
                "unscheduled",
                inspection.PROBLEM,
                f"{flight}'s schedule is off, so it sends no retries, digest or heartbeat",
                "turn its schedule on, or apply the notifier file",
                inspection.DECISION,
            )
        if "name" in differs:
            decide(
                "renamed",
                "the notifier file names another Flight than the deployed notifier: applying "
                "it would create a second one",
                "give the file the deployed Flight's name",
            )
        elif differs:
            add(
                "differs",
                inspection.NOTE,
                f"{flight} differs from the notifier file in: {', '.join(differs)}",
            )
        if found.dependents is None:
            unchecked("sources_unreadable", f"couldn't read which sources start {flight}")
    if facts.get("failed_reads") and not any(p.state == inspection.UNCHECKED for p in out):
        unchecked("incomplete", f"couldn't read everything about {flight}")
    if found.state == inspection.PRESENT:
        if not any(p.state in (inspection.PROBLEM, inspection.UNCHECKED) for p in out):
            add("ok", inspection.OK, f"{flight} is in order")
    return tuple(out)


# plan()'s refusals as the installation's plan says them: its own name the notifier command's
# flags and a Flight already in the line's subject.
PLAN_REFUSALS = {
    "a Flight of that name is someone else's": "the Flight under the notifier's name isn't yours",
    "you own two Flights of that name": "more than one Flight goes by the notifier's name",
    "it has grantees (owner-only)": "the notifier Flight is shared with others",
    "not the notifier build (pass --adopt to take it over)": (
        "the Flight under the notifier's name isn't a notifier build"
    ),
}


def planned(md, nf):
    """What applying the notifier file would do (inspection.PlannedStep): plan()'s step, blocked or
    unknown where plan(), which looks by name, can't be trusted. Read only."""
    found = inspect(md, nf)

    def result(action, reason=None, **more):
        return inspection.PlannedStep(
            action, reason, id=found.flight_id, dependents=found.dependents, **more
        )

    flight = "the notifier Flight"
    if found.state == inspection.UNKNOWN:
        if found.facts.get("duplicates"):
            return result(inspection.BLOCKED, "more than one Flight goes by the notifier's name")
        return result(inspection.UNKNOWN, f"couldn't tell whether {flight} exists")
    if found.dependents is None:
        return result(inspection.UNKNOWN, f"couldn't read which sources start {flight}")
    if "name" in found.facts.get("differs", ()):
        return result(
            inspection.BLOCKED,
            "the notifier file names another Flight than the deployed notifier",
        )
    try:
        step = plan(md, nf)
        state = None
        if step.flight_id:
            summary, live = md.state(step.flight_id)
            state = inspection.before(summary, df.observed(summary, live))
        content = df.content(desired(nf))
    except (Exception, SystemExit) as exc:
        return result(inspection.UNKNOWN, f"couldn't plan {flight} ({type(exc).__name__})")
    if step.action == "REFUSE":
        reason = PLAN_REFUSALS.get(step.reason, "the notifier's own plan refuses it")
        return result(inspection.BLOCKED, reason, content=content, before=state)
    return result(step.action, content=content, before=state, changes=tuple(step.fields))


def main(argv=None, md=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("file", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect", help="the plan digest the approved plan printed")
    parser.add_argument("--adopt", action="store_true", help="take over a same-named Flight")
    args = parser.parse_args(argv)
    if args.apply and not args.expect:
        raise SystemExit("--apply needs --expect <digest>: the digest the approved plan printed")
    try:
        nf = load(args.file)
    except SourceError as exc:
        raise SystemExit(f"{args.file}: {exc}") from None
    except OSError as exc:
        raise SystemExit(f"{args.file}: {exc.strerror}") from None
    md = md or df.MD(df.connect())
    org, user = md.user_info()
    if org != nf.org:
        raise SystemExit(
            f"refused: this token is signed in to the organization {org!r}, the file names {nf.org!r}"
        )
    if nf.secret and nf.secret not in md.secret_names():
        raise SystemExit(
            f"refused: missing Flights secret {nf.secret!r} (create it in the MotherDuck UI)"
        )
    step = plan(md, nf, adopt=args.adopt)
    print(f"notifier, {origin.describe()}:")
    print(
        f"notifier in {nf.org} ({len(build_notifier.source().encode())} bytes, {build_notifier.requirements().strip()}):"
    )
    print("  " + step.line())
    if nf.config["CDC_ALERT_ROUTES"] == notifier.NO_CHANNELS:
        print("  " + NO_CHANNELS_LINE)
    for line in df.alert_lines(nf.alerts):
        print("  " + line.replace("alerts:", "alerts (every source's defaults):", 1))
    dig = df.digest(nf.org, [step], nf.alerts)
    print(f"plan digest: {dig}")
    summary = dict(org=nf.org, digest=dig, plan=dict(name=step.name, action=step.action, fields=step.fields),
                   alerts=df.alert_lines(nf.alerts))  # fmt: skip
    if step.action == "REFUSE" or not args.apply:
        summary["result"] = "refused" if step.action == "REFUSE" else "plan"
        print(json.dumps(summary))
        return 1 if step.action == "REFUSE" else 0
    again = plan(md, nf, adopt=args.adopt)
    if df.digest(nf.org, [again], nf.alerts) != args.expect:
        raise SystemExit("refused: the plan differs from the approved one (digest); plan again")
    d = desired(nf)
    if again.action == "create":
        md.create(d)
    elif again.action == "update":
        md.update(again.flight_id, d, again.fields)
    summary["applied"] = again.action
    ok, row = read_back(md, nf)
    summary.update(read_back=row, result="ok" if ok else "read_back_failed")
    summary["registry"] = "skipped:read_back_failed"
    if ok:
        try:
            summary["registry"] = md.register(
                SOURCE,
                [row],
                "notifier:" + build_notifier.digest(),
                "",
                user,
                nf.alerts,
                database=nf.database,
            )
        except Exception as exc:
            summary.update(registry=f"failed:{type(exc).__name__}", result="registry_failed")
            ok = False
    summary["alerts_view"] = "skipped"
    if summary["registry"] == "written":
        try:
            summary["alerts_view"] = md.install_alerts_view(database=nf.database)
        except Exception as exc:
            summary["alerts_view"] = f"failed:{type(exc).__name__}"
    print(json.dumps(summary))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
