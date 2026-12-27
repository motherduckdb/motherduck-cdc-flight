"""cdc-flight-deploy setup: drive the org's "Setup" Flight from a terminal.

    cdc-flight-deploy setup bootstrap --visibility owner|org --confirm "BOOTSTRAP <org>"
    cdc-flight-deploy setup draft --source <id> --answers <answers.json>
    cdc-flight-deploy setup reach --source <id>
    cdc-flight-deploy setup check --source <id> [--preview <run id>]
    cdc-flight-deploy setup start --source <id> [--preview <run id> --confirm <digest>]
    cdc-flight-deploy setup status [--source <id>] [--back-to 2 --items <id,...>]
    cdc-flight-deploy setup discard --source <id> --confirm "DISCARD <source>" [--preview <run id>]

It runs the Setup Flight in MotherDuck, as the Flights' owner (motherduck_token in the
environment), and never runs setup's own logic. Each run's full result is read back from the
run's log and printed, never written anywhere. An action that changes something is two
invocations: without --preview it's the dry run, which changes nothing and prints the preview
id (and, for start, the plan and its confirmation); the real run passes them back. With
--expect-user, it refuses to run as any other MotherDuck user, as the deploy tools do.

No password, token or connection string is ever an argument: the database role's password goes
only into psql and MotherDuck's secret form.
"""

import argparse
import json
import re
import sys
import time
import uuid
from pathlib import Path

from cdc_flight.core.release_version import RELEASE, release_key  # noqa: F401

ACTIONS = ("bootstrap", "draft", "reach", "check", "start", "status", "discard")
# The Setup Flight's config keys (its stub defines each, blank): a run sends every one.
KEYS = (
    "CDC_ACTION", "CDC_DRY_RUN", "CDC_PREVIEW_ID", "CDC_REQUEST_ID", "CDC_SOURCE_ID",
    "CDC_CONFIRM", "CDC_ANSWERS", "CDC_VISIBILITY", "CDC_DRAFT_SHA256", "CDC_BACK_TO", "CDC_ITEMS",
)  # fmt: skip
# --back-to's values: the server step, by its id or its number (core/setup/inputs.py).
BACK_TO_SERVER = ("A", "2")
# The actions with a dry run the next invocation's --preview spends.
PREVIEWED = ("check", "start", "discard")
# A run's exit code, as every action Flight sets it.
EXIT = {0: "ok", 2: "refused", 3: "busy"}

FIND = (
    "SELECT flight_id::VARCHAR FROM cdc_ops.main.flights "
    "WHERE source_id = '*' AND command = 'setup'"
)
RUN = (
    "SELECT run_id::VARCHAR, run_number FROM MD_RUN_FLIGHT(flight_id := ?::UUID, "
    "config := map(?::VARCHAR[], ?::VARCHAR[]))"
)
STATE = (
    "SELECT status::VARCHAR, exit_code FROM MD_GET_FLIGHT_RUN(flight_id := ?::UUID, "
    "run_number := ?)"
)
# The run's newest lines, newest first (as setup_flight's run_report reads them): the result is the
# first JSON object among them, so a trailing non-JSON line can't hide it.
TAIL = 20
LAST_LINES = (
    "SELECT line FROM MD_GET_FLIGHT_LOGS(flight_id := ?::UUID, run_number := ?) "
    f"ORDER BY line_number DESC LIMIT {TAIL}"
)

# A Setup Flight's stub (build_flight.stub("setup", ...)): its first line and its command.
SETUP_STUB = re.compile(r"\A# cdc_flight Flight stub\.(?s:.*)^COMMAND = 'setup'$", re.M)

NO_FLIGHT = (
    'No "Setup" Flight is registered in cdc_ops.flights. Create it first: cdc-flight-deploy '
    'setup bootstrap --visibility owner|org --confirm "BOOTSTRAP <org>".'
)


# A release as the stub bakes it (EXPECTED_VERSION): X.Y.Z, or X.Y.ZrcN before X.Y.Z.


class SetupError(SystemExit):
    """A refusal before any run: its message names the problem, never a value."""


def config(action, *, source="", dry_run=False, preview="", confirm="", answers="", visibility="",
           back_to="", items="", request_id=None):  # fmt: skip
    """The run's config: every key, as strings, blank meaning unset."""
    values = dict.fromkeys(KEYS, "")
    values.update(
        CDC_ACTION=action, CDC_SOURCE_ID=source, CDC_DRY_RUN="1" if dry_run else "",
        CDC_PREVIEW_ID=preview, CDC_CONFIRM=confirm, CDC_ANSWERS=answers,
        CDC_VISIBILITY=visibility, CDC_BACK_TO=back_to, CDC_ITEMS=items,
        CDC_REQUEST_ID=request_id or uuid.uuid4().hex,
    )  # fmt: skip
    return values


def find_flight(con):
    """The org's Setup Flight id, or None (no cdc_ops yet, or no registry row)."""
    try:
        rows = con.execute(FIND).fetchall()
    except Exception:  # cdc_ops doesn't exist before bootstrap
        return None
    return rows[0][0] if rows else None


def create_flight(con, out=sys.stdout, registered=None):
    """The org's Setup Flight for `setup bootstrap`, on this installed release
    (setup_flight.definition): owner-only, no schedule, no secret.

    - `registered` (cdc_ops.flights' id), when this user owns it: that Flight.
    - Else an existing Flight of that name owned by this user (a bootstrap that stopped before
      registering it, or one from a release whose bootstrap registered nothing), never
      duplicated. A registered id that no longer names any Flight (deleted) falls through to
      this, and the new Flight's bootstrap replaces the row.
    - Else a new Flight.

    An existing one is first brought to this release, so the bootstrap that follows is this
    release's and registers it. Never downgrades: one on a newer release, or one whose release
    can't be compared, is refused unchanged. A registered Flight another user owns is returned
    unchanged: its bootstrap refuses this user."""
    from cdc_flight.deploy import baked_changes, deploy_flights, origin, setup_flight
    from cdc_flight.deploy.deploy_flights import MD

    try:
        version = origin.installed_version()
    except origin.OriginError as exc:
        raise SetupError(f"setup bootstrap: {exc}") from None
    md = MD(con)

    def mine():
        return [
            r["flight_id"]
            for r in md.flights(owner_only=True)
            if r["flight_name"] == setup_flight.NAME
        ]

    # the release to pin, twice: the Flight runs the CLI's own installed release
    desired = setup_flight.definition(version, version)
    if registered:
        if registered in {r["flight_id"] for r in md.flights(owner_only=True)}:
            found = [registered]
        elif registered in {r["flight_id"] for r in md.flights(owner_only=False)}:
            return registered
        else:
            found = mine()
    else:
        found = mine()
    reused = bool(found)
    if not found:
        md.create(desired)
        found = mine()
    if len(found) != 1:
        raise SetupError(
            f"setup bootstrap: expected one Flight named {setup_flight.NAME}, found {len(found)}"
        )
    if reused:
        now = deploy_flights.observed(*md.state(found[0]))
        if SETUP_STUB.search(now["source_code"]) is None:
            raise SetupError(
                f"setup bootstrap: the Flight {setup_flight.NAME} isn't a Setup Flight; "
                "rename or delete it, then run bootstrap again"
            )
        fields = deploy_flights.differences(desired, now)
        if fields:
            baked = baked_changes.baked(now["source_code"]) or {}
            flight, sha = baked.get("EXPECTED_VERSION"), baked.get("EXPECTED_SHA")
            label = f"commit {sha[:12]} (version {flight})" if sha else f"release {flight}"
            against = against_release(flight, sha, version)
            if against is None:
                raise SetupError(
                    f"setup bootstrap: can't compare the Flight {setup_flight.NAME}'s {label} "
                    f"with this client's release {version}, so it wasn't changed; run bootstrap "
                    f"with a client of the Flight's release, or delete "
                    f"{setup_flight.NAME}, then run bootstrap again"
                )
            if against > 0:
                raise SetupError(
                    f"setup bootstrap: the Flight {setup_flight.NAME} runs {label}, newer than "
                    f"this client's release {version}; run bootstrap with a newer client, or "
                    f"delete {setup_flight.NAME}, then run bootstrap again"
                )
            md.update(found[0], desired, fields)
            print(f"Updated the Flight {setup_flight.NAME} from {label} to release {version}.",
                  file=out)  # fmt: skip
    return found[0]


def against_release(flight, sha, version):
    """How a Setup Flight's baked release compares with `version`: 1 newer, 0 the same, -1
    older, None when they can't be compared. A commit pin bakes its checkout's pyproject
    version, the release it follows, so it ranks just above that release."""
    theirs, ours = release_key(flight), release_key(version)
    if theirs is None or ours is None:
        return None
    theirs, ours = (*theirs, bool(sha)), (*ours, False)
    return (theirs > ours) - (theirs < ours)


def planned(md, package, version, database="cdc_ops"):
    """What an upgrade to `package` (a release X.Y.Z of `version`, or a merged commit) would do
    to the Setup Flight (inspection.PlannedStep). Read only: never bootstrap, so the share and
    its visibility are never touched."""
    from cdc_flight.deploy import baked_changes, deploy_flights, inspection, setup_flight

    found = inspect(md, database)

    def result(action, reason=None, **more):
        return inspection.PlannedStep(
            action, reason, id=found.flight_id, dependents=found.dependents, **more
        )

    flight = 'the "Setup" Flight'
    if found.state == inspection.UNKNOWN:
        if found.facts.get("duplicates"):
            return result(inspection.BLOCKED, 'more than one Flight is named for "Setup"')
        return result(inspection.UNKNOWN, f"couldn't tell whether {flight} exists")
    if found.state == inspection.ABSENT:
        return result(
            inspection.BLOCKED,
            'there is no "Setup" Flight: create it with `cdc-flight-deploy setup bootstrap '
            '--visibility owner|org --confirm "BOOTSTRAP <org>"`',
        )
    if found.owned is not True:
        return result(inspection.BLOCKED, f"{flight} isn't yours")
    if found.facts.get("registered") is None:
        return result(inspection.UNKNOWN, f"couldn't read what cdc_ops records of {flight}")
    if not found.facts["registered"]:
        return result(inspection.BLOCKED, f"cdc_ops doesn't record {flight}")
    if found.dependents is None:
        return result(inspection.UNKNOWN, f"couldn't read which sources {flight} set up")
    try:
        desired = setup_flight.definition(package, version)
        summary, live = md.state(found.flight_id)
        now = deploy_flights.observed(summary, live)
    except (Exception, SystemExit) as exc:
        return result(inspection.UNKNOWN, f"couldn't compare {flight} ({type(exc).__name__})")
    more = dict(content=deploy_flights.content(desired), before=inspection.before(summary, now))
    if SETUP_STUB.search(now["source_code"]) is None:
        return result(
            inspection.BLOCKED,
            "the Flight under the Setup Flight's name isn't one this tool built",
            **more,
        )
    fields = deploy_flights.differences(desired, now)
    if not fields:
        return result(inspection.UNCHANGED, **more)
    baked = baked_changes.baked(now["source_code"]) or {}
    against = against_release(baked.get("EXPECTED_VERSION"), baked.get("EXPECTED_SHA"), version)
    if against is None:
        return result(inspection.UNKNOWN, f"can't compare {flight}'s release", **more)
    # Two commits of one release can't be ordered: moving between them isn't a downgrade.
    commits = package != version and baked.get("EXPECTED_VERSION") == version
    if against > 0 and not (commits and baked.get("EXPECTED_SHA")):
        return result(inspection.BLOCKED, f"{flight} runs a newer release", **more)
    return result(inspection.UPDATE, changes=tuple(fields), **more)


def inspect(md, database="cdc_ops"):
    """The org's Setup Flight as it is, read only (inspection.Component): never bootstrap,
    which creates or updates the Flight before its run. `md`: deploy_flights.MD. The
    dependents are the sources it set up. Its visibility (owner or org) isn't recorded
    anywhere this reads."""
    from cdc_flight.deploy import baked_changes, deploy_flights, inspection, setup_flight

    problems = inspection.Problems()
    rows = problems.read("cdc_ops.flights", lambda: md.flight_registry(database))
    registered = None
    if rows is not None:
        key = (setup_flight.REGISTRY_SOURCE, setup_flight.REGISTRY_COMMAND)
        registered = next(
            (r["flight_id"] for r in rows if (r["source_id"], r["command"]) == key), ""
        )
    found = inspection.find_flight(md, setup_flight.NAME, registered, problems)
    facts = dict(
        visibility=inspection.UNKNOWN, registered=found.registered, duplicates=found.duplicates
    )
    if found.state == inspection.PRESENT:
        now = problems.read(
            "the Flight's version",
            lambda: deploy_flights.observed(*md.state(found.flight_id)),
        )
        if now is not None:
            baked = baked_changes.baked(now["source_code"]) or {}
            facts.update(
                setup_stub=SETUP_STUB.search(now["source_code"]) is not None,
                release=baked.get("EXPECTED_VERSION"),
                commit=baked.get("EXPECTED_SHA"),
            )
    sources = problems.read("cdc_ops.setup", lambda: md.setup_sources(database))
    facts["failed_reads"] = problems.failed_reads
    return inspection.Component(
        "setup",
        found.state,
        found.flight_id,
        found.owned,
        facts,
        None if sources is None else tuple(sources),
        tuple(problems),
    )


def problems(found, tool_version=None):
    """What a report says about inspect()'s result: inspection.Problem tuples."""
    from cdc_flight.deploy import inspection, origin

    P = inspection.Problem
    flight = 'the "Setup" Flight'
    out = []

    def add(code, state, summary, next_step=None, kind=None):
        out.append(P(f"setup:{code}", state, summary, next_step, kind))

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
        add("absent", inspection.NOTE, f"{flight} wasn't found")
    else:
        if not found.owned:
            decide("not_owner", f"{flight} isn't yours", "connect as its owner to change it")
        if facts.get("registered") is False:
            add(
                "not_recorded",
                inspection.PROBLEM,
                f"cdc_ops doesn't record {flight}",
                "check in MotherDuck that this is the Flight you mean",
                inspection.VERIFICATION,
            )
        if "setup_stub" not in facts:
            unchecked("version_unreadable", f"couldn't read what {flight} runs")
        elif not facts["setup_stub"]:
            decide(
                "not_setup_flight",
                "the Flight under the Setup Flight's name isn't one this tool built",
                'check it in MotherDuck; rename it if it isn\'t the "Setup" Flight',
            )
        elif facts.get("commit"):
            add("commit_build", inspection.NOTE, f"{flight} was built from a commit, not a release")
        else:
            _release(facts.get("release"), tool_version or origin.version(), add)
        add(
            "visibility",
            inspection.NOTE,
            "who can see the operations Dive can't be read here; check it in MotherDuck",
        )
    if found.dependents is None and found.state != inspection.UNKNOWN:
        unchecked("sources_unreadable", f"couldn't read which sources {flight} set up")
    _incomplete(facts, out, unchecked, flight)
    if not any(p.state in (inspection.PROBLEM, inspection.UNCHECKED) for p in out):
        if found.state == inspection.PRESENT:
            add("ok", inspection.OK, f"{flight} is in order")
    return tuple(out)


def _incomplete(facts, out, unchecked, flight):
    """A read that failed and that no other line says."""
    from cdc_flight.deploy import inspection

    if facts.get("failed_reads") and not any(p.state == inspection.UNCHECKED for p in out):
        unchecked("incomplete", f"couldn't read everything about {flight}")


def _release(release, tool, add):
    from cdc_flight.deploy import inspection

    if not release or tool in (None, "unknown") or release == tool:
        return
    if release_key(release) > release_key(tool):
        add(
            "newer_release",
            inspection.PROBLEM,
            f'the "Setup" Flight runs release {release}, newer than this tool ({tool})',
            "run this command with that release or a later one",
            inspection.INCOMPATIBLE,
        )
    else:
        add(
            "older_release",
            inspection.NOTE,
            f'the "Setup" Flight runs release {release}; this tool is {tool}',
        )


def run(con, flight_id, values, *, wait_s=900, sleep=time.sleep, clock=time.monotonic):
    """Start one run, wait for it to end, and return (outcome, result): the outcome from its
    exit code (ok, refused, busy, failed, cancelled, timeout) and its full result, the JSON
    object on its last log line (None when that line isn't one)."""
    from cdc_flight.deploy.setup_flight import RUN_TERMINAL

    keys = list(values)
    try:
        run_id, number = con.execute(RUN, [flight_id, keys, [values[k] for k in keys]]).fetchone()
    except Exception as exc:  # its message may quote the config, answers included
        raise SetupError(
            f'setup: MotherDuck didn\'t start the run of the "Setup" Flight ({type(exc).__name__}). A very long answers '
            "file can exceed MotherDuck's limit on a run's config."
        ) from None
    run_id = str(run_id)
    deadline = clock() + wait_s
    status = code = None
    while True:
        status, code = con.execute(STATE, [flight_id, number]).fetchone()
        # A NULL status (none yet) counts as running; MotherDuck may prefix it with RUN_STATUS_.
        status = (status or "").removeprefix("RUN_STATUS_")
        if status in RUN_TERMINAL or clock() >= deadline:
            break
        sleep(5)
    if status not in RUN_TERMINAL:
        return "timeout", {"run_id": run_id, "run_number": number}
    if status == "CANCELLED":
        return "cancelled", None
    result = None
    for (line,) in con.execute(LAST_LINES, [flight_id, number]).fetchall():
        try:
            value = json.loads(line)
        except (TypeError, ValueError):
            continue
        if isinstance(value, dict):
            result = value
            break
    if result is None:
        # the run died before it could print its result (a traceback is its last line)
        return "failed", None
    return EXIT.get(code, "failed"), result


def load_answers(path):
    """The answers file as JSON text, after setup's own checks, so a refused field never
    reaches a run's history. A refusal names the field and why, never the value."""
    from cdc_flight.core.setup import answers

    try:
        raw = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise SetupError(f"setup: can't read the answers file: {type(exc).__name__}") from None
    try:
        answers.parse(raw)
    except answers.AnswerError as exc:
        raise SetupError(f"setup: answer refused: {exc}") from None
    return json.dumps(raw, sort_keys=True, separators=(",", ":"))


def parser():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("action", choices=ACTIONS)
    p.add_argument("--source", help="the source id")
    p.add_argument("--answers", type=Path, help="draft: the setup answers, a JSON file")
    p.add_argument("--visibility", choices=("owner", "org"), help="bootstrap: who sees the Dive")
    p.add_argument("--confirm", help="the confirmation text a dry run printed or the action needs")
    p.add_argument("--preview", help="the dry run's run id: makes this the real run")
    p.add_argument(
        "--back-to",
        choices=BACK_TO_SERVER,
        help="status: send the setup back to step 2, the server (2 or A)",
    )
    p.add_argument("--items", help="status --back-to: the failing checklist ids, comma-separated")
    p.add_argument(
        "--wait", type=int, default=900, help="seconds to wait for the run (default 900)"
    )
    p.add_argument(
        "--expect-user",
        help="the MotherDuck user the token must be (the Flights' owner): refuse any other",
    )
    return p


def check_user(con, expect_user):
    """Refuse, before any statement that changes or runs anything, when the token isn't
    `expect_user`'s (deploy_dive's check and words): a wrong token would act in another org."""
    if expect_user is None:
        return
    user = con.execute("SELECT current_user").fetchone()[0]
    if user != expect_user:
        raise SetupError(f"connected as {user!r}, not --expect-user {expect_user!r}: refusing")


def check_args(args):
    """The combinations the Flight would surely refuse, refused before any run."""
    if args.action not in ("bootstrap", "status") and not args.source:
        raise SetupError(f"setup {args.action}: --source is required")
    if args.action == "bootstrap" and not (args.visibility and args.confirm):
        raise SetupError(
            'setup bootstrap: --visibility and --confirm "BOOTSTRAP <org>" are required'
        )
    if args.action == "draft" and not args.answers:
        raise SetupError("setup draft: --answers is required")
    if args.preview and args.action not in PREVIEWED:
        raise SetupError(f"setup {args.action}: --preview applies to {', '.join(PREVIEWED)}")
    if args.action == "start" and args.preview and not args.confirm:
        raise SetupError(
            "setup start: the real run needs --confirm <the digest the dry run printed>"
        )
    if args.action == "discard" and not args.confirm:
        raise SetupError('setup discard: --confirm "DISCARD <source>" is required')
    if bool(args.back_to) != bool(args.items):
        raise SetupError("setup status: --back-to A and --items go together")
    if args.back_to and args.action != "status":
        raise SetupError("--back-to applies to status")


def show(outcome, result, out=sys.stdout):
    """Print the run's outcome and its full result."""
    print(f"outcome: {outcome}", file=out)
    # start's dry run: the plan, line by line, as the agent and the Dive show it
    for line in (result or {}).get("plan_lines") or ():
        print(f"  {line}", file=out)
    # status on a done setup: each of start's tables' backfill, one line each
    for line in (result or {}).get("backfill_lines") or ():
        print(f"  {line}", file=out)
    if result is not None:
        print(json.dumps(result, indent=2, sort_keys=True), file=out)


def next_command(args, result):
    """After a dry run that recorded a preview: the exact invocation that runs it."""
    if args.preview or not result or result.get("status") != "would":
        return None
    preview = result.get("run_id") or result.get("preview_id")
    if not preview:
        return None
    parts = [
        "cdc-flight-deploy setup",
        args.action,
        f"--source {args.source}",
        f"--preview {preview}",
    ]
    confirm = result.get("confirm") or (result.get("observed") or {}).get("confirm")
    if args.action == "start" and confirm:
        parts.append(f"--confirm {confirm}")
    if args.action == "discard":
        parts.append(f'--confirm "{args.confirm}"')
    return " ".join(parts)


def main(argv=None, con=None, create=None, out=sys.stdout, sleep=time.sleep):
    args = parser().parse_args(argv)
    check_args(args)
    answers = load_answers(args.answers) if args.action == "draft" else ""
    if con is None:
        from cdc_flight.deploy.deploy_flights import connect

        con = connect()
    check_user(con, args.expect_user)
    flight_id = find_flight(con)
    if args.action == "bootstrap":
        # only bootstrap, which the owner confirms, creates or changes the Setup Flight
        flight_id = create(con, flight_id) if create else create_flight(con, out, flight_id)
    elif flight_id is None:
        raise SetupError(NO_FLIGHT)
    common = dict(source=args.source or "", confirm=args.confirm or "")
    if args.action == "bootstrap":
        runs = [config("bootstrap", visibility=args.visibility, confirm=args.confirm)]
    elif args.action == "draft":
        # no confirmation: draft stores the answers and connects to nothing (stop 0's yes)
        runs = [config("draft", source=args.source, answers=answers, dry_run=True), "real"]
    elif args.action in ("reach", "status"):
        runs = [
            config(
                args.action,
                source=args.source or "",
                # "A" for either spelling: a Flight of an earlier release knows only "A".
                back_to="A" if args.back_to else "",
                items=args.items or "",
            )
        ]
    else:
        runs = [config(args.action, dry_run=not args.preview, preview=args.preview or "", **common)]
    outcome, result = "failed", None
    for values in runs:
        if values == "real":
            if outcome != "ok" or not result or result.get("status") != "would":
                break
            values = config(
                "draft", source=args.source, answers=answers, preview=result.get("run_id", "")
            )
        outcome, result = run(con, flight_id, values, wait_s=args.wait, sleep=sleep)
        show(outcome, result, out)
    command = next_command(args, result) if outcome == "ok" else None
    if command:
        print(f"\nTo run it: {command}", file=out)
    return {"ok": 0, "refused": 2, "busy": 3}.get(outcome, 1)


if __name__ == "__main__":
    sys.exit(main())
