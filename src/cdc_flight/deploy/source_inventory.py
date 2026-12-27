"""The source inventory of an explicit list of sources, read only (dev-docs/design.md).

For each selected source it compares the saved deploy file (deploy_store), the registry
(cdc_ops.flights), the deletion records and the live owned Flights, rebuilds the desired file
with only the package pin changed, and reports what differs as structured results. It writes,
starts, registers and bootstraps nothing.

Every read either answers or is "unknown": a failed read is never "absent", and never clean.
Nothing in a result comes from a deploy file, a CA file or a secret's value: a problem holds a
code, a command and fixed words or field names. The rebuilt file itself (`desired`) is kept
for the planner, out of every repr.

Drift is judged without rendering another release's stubs, which this tool can't do. A
Flight's version covers its code, config, secrets, runtime and instance, so a version other
than the registered one means a change since the last recorded deploy. The saved file is then
checked against the live Flights on what doesn't depend on the release, since the file can be
older than the last apply."""

import ast
import dataclasses
import hashlib
import json
import re
import tomllib
import types
from pathlib import Path

import duckdb

from cdc_flight.deploy import baked_changes, build_flight, inspection, manifest, origin, support
from cdc_flight.deploy import deploy_flights as df
from cdc_flight.deploy.inspection import (
    ABSENT,
    DECISION,
    INCOMPATIBLE,
    NOTE,
    OK,
    PRESENT,
    PROBLEM,
    READ_AGAIN,
    UNCHECKED,
    UNKNOWN,
    VERIFICATION,
)
from cdc_flight.deploy.inspection import Problem as Line

# Problem codes.
DELETED = "deleted"
UNREGISTERED = "unregistered"
MISSING = "missing"
INACCESSIBLE = "inaccessible"
DUPLICATE = "duplicate"
CONFLICTING = "conflicting"
NO_REVISION = "no_revision"
INVALID_FILE = "invalid_file"
COMMIT_PIN = "commit_pin"
DRIFT = "drift"
# A live Flight changed with no registry record of it: an interrupted deploy or a manual change.
UNRECORDED = "unrecorded_change"
OPTED_OUT = "opted_out"  # a leftover Flight of a command the file opts out of: never blocks
NOT_COMPARED = "not_compared"  # a recognised release's settings: this tool can't render them
UNKNOWN_RELEASE = "unknown_release"  # in no tier: inspect what is readable, change nothing
UNREADABLE = "unknown"

# The registry columns a result keeps (written_by is a user name, often an email).
REGISTERED = (
    "command", "flight_id", "flight_name", "flight_version", "package", "package_version",
    "schedule", "max_runtime_sec",
)  # fmt: skip

# A stub's baked constants that differ between releases or are compared elsewhere. Every other
# module-level constant is the owner's setting (a default bakes none, on both sides).
UNCOMPARED = ("COMMAND", "EXPECTED_SHA", "EXPECTED_VERSION", "OWNER")
PACKAGE_LINE = re.compile(r"""(?m)^[ \t]*package[ \t]*=[ \t]*(["'])(?P<pin>[^"'\r\n]*)\1""")


@dataclasses.dataclass(frozen=True)
class Problem:
    code: str
    detail: str  # fixed words
    command: str | None = None
    fields: tuple = ()  # the names of the settings or properties that differ
    blocks: bool = True
    shared: bool = False  # from a read every source depends on
    step: str | None = None  # a next step that fits this finding better than its code's
    partial: bool = False  # a partly applied upgrade can produce it (source_adapter)


@dataclasses.dataclass(frozen=True)
class SeenFlight:
    """One registered or recognised Flight. `live`: PRESENT, ABSENT, UNKNOWN or
    "inaccessible". `package` and `version` are the live ones, when read."""

    command: str
    flight_id: str
    live: str
    registered: bool | None  # None: the registry couldn't be read
    package: str | None = None
    version: int | None = None


@dataclasses.dataclass(frozen=True)
class SourceInventory:
    source: str
    state: str  # PRESENT, ABSENT or UNKNOWN
    deleted: bool | None  # None: not known
    revision: int | None = None  # the saved revision the desired file was rebuilt from
    package: str | None = None  # that revision's pin
    registered: tuple = ()  # the registry rows: REGISTERED, and written_by_you
    flights: tuple = ()  # SeenFlight
    problems: tuple = ()
    # The validated Source of the file with the pin changed, or None. Never for output.
    desired: object = dataclasses.field(default=None, repr=False, compare=False)

    @property
    def blocked(self):
        """Whether anything here stops an upgrade of this source."""
        return any(p.blocks for p in self.problems)


@dataclasses.dataclass(frozen=True)
class Inventory:
    sources: tuple  # SourceInventory, in the selected order
    # Sources with a registry row or a saved file that weren't selected: never acted on.
    unselected: tuple = ()
    problems: tuple = ()  # about no one source (a listing that failed)


def repin(text, target):
    """`text` with only the top-level `package` value changed to `target`, every other byte
    kept, or None when that can't be done: the result must parse to the same TOML but for
    `package`."""
    try:
        before = tomllib.loads(text)
    except tomllib.TOMLDecodeError:
        return None
    if not isinstance(before.get("package"), str):
        return None
    wanted = dict(before, package=target)
    found = []
    for match in PACKAGE_LINE.finditer(text):
        new = text[: match.start("pin")] + target + text[match.end("pin") :]
        try:
            if tomllib.loads(new) == wanted:
                found.append(new)
        except tomllib.TOMLDecodeError:
            pass
    return found[0] if len(found) == 1 else None


def baked(code):
    """{name: literal} of a stub's module-level settings."""
    lines = re.findall(r"^([A-Z_]+) = (.+)$", code, re.M)
    return {name: value for name, value in lines if name not in UNCOMPARED}


def owner_of(code):
    found = re.search(r"^OWNER = (.+)$", code, re.M)
    if not found:
        return {}
    value = json.loads(ast.literal_eval(found.group(1)))
    return value if isinstance(value, dict) else {}


def live_pin(requirements):
    """The release or commit a requirements_txt installs, or None."""
    found = re.search(r"==\s*([^\s;]+)\s*$|@([0-9a-f]{40})\s*$", requirements.strip())
    return (found.group(1) or found.group(2)) if found else None


def differing(wanted, live):
    """The names whose values differ, among those both sides have. Flight ids are not the
    file's settings (a redeploy bakes the current ones)."""
    return sorted(
        k
        for k in set(wanted) & set(live)
        if not k.endswith(("_FLIGHT_ID", "_flight")) and wanted[k] != live[k]
    )


class _Listing:
    """The owned and visible Flights, read once. `ok` False: a read failed."""

    def __init__(self, md, problems):
        self.client, self.ok, self.mine, self.every, self._states = md, True, {}, {}, {}
        self.me = None
        try:
            self.me = md.user_info()[1]
            self.mine = {f["flight_id"]: f for f in md.flights(True)}
            self.every = {f["flight_id"]: f for f in md.flights(False)}
        except (Exception, SystemExit) as exc:  # a partial listing is a SystemExit
            self.ok = False
            detail = f"can't list the Flights ({type(exc).__name__})"
            problems.append(Problem(UNREADABLE, detail, shared=True))

    def state(self, flight_id):
        """(summary, version), or None when MotherDuck has no such Flight for this token;
        any other failure raises."""
        if flight_id not in self._states:
            try:
                self._states[flight_id] = self.client.state(flight_id)
            except (duckdb.CatalogException, IndexError):
                self._states[flight_id] = None
        return self._states[flight_id]

    def twice(self):
        names = [f["flight_name"] for f in self.mine.values()]
        return {n for n in names if names.count(n) > 1}


def _recognised(listing, sources, problems):
    """{(source, command): [flight_id]} of the owned Flights that are a selected source's
    stubs, and whether every owned Flight could be read."""
    found, complete = {}, listing.ok
    for fid in sorted(listing.mine):
        try:
            state = listing.state(fid)
            if state is None:
                continue
            now = df.observed(*state)
        except Exception as exc:
            complete = False
            detail = f"can't read a Flight ({type(exc).__name__})"
            problems.append(Problem(UNREADABLE, detail, shared=True))
            continue
        for source in sources:
            for command in df.ORDER:
                if df.recognised(types.SimpleNamespace(source=source), command, now):
                    found.setdefault((source, command), []).append(fid)
    return found, complete


def _deleted(md, source, ops_database, database):
    """(deleted True/False/None, problems): delete-source's tombstone, the ingest status or
    the store's lifecycle say so; a read that fails leaves it unknown."""
    reads = (
        ("the deleted-source record", lambda: md.deleted_source(source, ops_database)),
        ("the ingest status", lambda: md.ingest_deleting(source, ops_database)),
        ("the source's store", lambda: md.store_lifecycle(source, database) in ("deleting", "deleted")),
    )  # fmt: skip
    answers, problems = [], []
    for what, call in reads:
        try:
            answers.append(call())
        except Exception as exc:
            problems.append(Problem(UNREADABLE, f"can't read {what} ({type(exc).__name__})"))
    if any(answers):
        return True, problems
    return (None if problems else False), problems


def _saved(store, source, revisions, override, org):
    """(text, ca_files, revision number, problems) of the file to rebuild from."""
    if override is not None:
        if revisions is None:
            return None, None, None, [Problem(UNREADABLE, "can't tell whether a file is saved")]
        if source in revisions:
            step = "remove the source's [source.<id>] entry from the installation file"
            return (
                None,
                None,
                None,
                [Problem(CONFLICTING, "an override file, and a saved one", step=step)],
            )
        try:
            src = df.load_source(Path(override))
        except (OSError, ValueError) as exc:
            return None, None, None, [Problem(INVALID_FILE, f"the override ({type(exc).__name__})")]
        return src.text, src.ca_files, None, []
    if revisions is None:
        return None, None, None, []
    if source not in revisions:
        return None, None, None, [Problem(NO_REVISION, "no saved deploy file")]
    try:
        last = store.latest(source)
    except Exception as exc:
        return None, None, None, [Problem(UNREADABLE, f"can't read the saved file ({type(exc).__name__})")]  # fmt: skip
    problems = []
    if last.org != org:
        problems.append(Problem(CONFLICTING, "the saved file's organization is another one"))
    return last.toml, last.ca_files, last.revision, problems


def _load(text, ca_files):
    """(Source or None, problems). No exception text: it can quote the file."""
    try:
        return df.load_source_text(text, ca_files), []
    except Exception as exc:
        return None, [Problem(INVALID_FILE, f"the file doesn't validate ({type(exc).__name__})")]


def _alerts(md, src, source, ops_database, problems):
    """The saved file's [alerts] against the rows the last apply wrote: an older file would
    reset thresholds, disables and mutes, which live in no Flight."""
    try:
        live = md.alert_settings(source, ops_database)
    except Exception as exc:
        problems.append(Problem(UNREADABLE, f"can't read the alert settings ({type(exc).__name__})"))  # fmt: skip
        return
    wanted = [
        (rule, threshold, enabled, None if muted is None else muted.timestamp())
        for rule, threshold, enabled, muted in src.alerts
    ]
    if sorted(map(repr, wanted)) != sorted(map(repr, live)):
        problems.append(Problem(DRIFT, "differs from the saved file", fields=("alerts",)))


def _saved_secrets(src, command):
    """The Flights secrets deploy_flights.desired() gives `command`, without rendering a stub
    (a test holds them equal)."""
    source_command = command in src.spec.source_commands
    secrets = [src.package_secret] if src.package_secret else []
    if source_command:
        secrets.append(src.secret_for(command))
        if src.ssh is not None:
            secrets.append(src.ssh["secret"])
    return tuple(sorted(secrets))


def release_tier(package):
    """`package`'s support tier for this tool, or None for a commit."""
    if not build_flight.released(package):
        return None
    return support.tier(package, origin.version())


def _compare(src, command, ids, row, listing, flight_id, problems):
    """The registered Flight `flight_id` against the registry row and the saved file `src`
    (None: the registry only). Appends to `problems`."""

    def add(code, detail, fields=(), step=None, partial=False):
        problems.append(Problem(code, detail, command, tuple(fields), step=step, partial=partial))

    summary, version = listing.state(flight_id)
    now = df.observed(summary, version)
    # What the registry and MotherDuck keep outside a Flight's version.
    outside = []
    if str(summary.get("status", "ACTIVE")) != "ACTIVE":
        outside.append("status")
    if row.get("flight_name") and summary.get("flight_name") != row["flight_name"]:
        outside.append("name")
    if row.get("schedule") is not None and (now["schedule"] or "none") != row["schedule"]:
        outside.append("schedule")
    if outside:
        add(DRIFT, "differs from the registry", outside)
    if listing.client.grantees(flight_id):
        add(DRIFT, "the Flight has grantees", ("grantees",))
    changed = False
    if row.get("flight_version") is None:
        add(UNREADABLE, "the registry doesn't record the Flight's version", step=_REDEPLOY)
    else:
        changed = int(summary["current_version"]) != int(row["flight_version"])
    # What a Flight's version covers: with an unrecorded change, part of that one finding.
    versioned = []
    if row.get("package") and live_pin(now["requirements_txt"]) != row["package"]:
        versioned.append("package")
        if not changed:
            detail = "the live requirements pin differs from the registry"
            add(CONFLICTING, detail, ("package",), partial=True)
    if src is not None:
        # What needs no render: the schedule, size, runtime and secret names the file gives.
        flight = src.flights[command]
        schedule = df.schedule_of(src, command)
        if (None if schedule == "none" else schedule) != now["schedule"]:
            add(DRIFT, "differs from the saved file", ("schedule",))
        saved = [
            name
            for name, differs in (
                ("instance", flight.instance is not None and flight.instance != now["instance"]),
                ("max_runtime_sec", flight.max_runtime_sec != now["max_runtime_sec"]),
                ("secrets", _saved_secrets(src, command) != now["secrets"]),
            )
            if differs
        ]
        if release_tier(src.package) == support.DEPLOY:
            d = df.desired(src, command, ids, src.package)
            saved += [f"config {k}" for k in differing(d.config, now["config"])]
            wanted, live = baked(d.source_code), baked(now["source_code"])
            saved += sorted(k for k in set(wanted) | set(live) if wanted.get(k) != live.get(k))
            try:
                owners = owner_of(d.source_code), owner_of(now["source_code"])
                saved += [f"owner {k}" for k in differing(*owners)]
            except (ValueError, SyntaxError):
                add(UNREADABLE, "the Flight's OWNER can't be read", step=_REDEPLOY)
        if saved and not changed:
            add(DRIFT, "differs from the saved file", saved)
        versioned += saved
    if changed:
        add(UNRECORDED, "changed since the last recorded deploy (an interrupted deploy or a manual change)", versioned)  # fmt: skip


def _source(md, store, source, rows, recognised, complete, listing, revisions, override, org,
            ops_database, database, target, notify):  # fmt: skip
    deleted, problems = _deleted(md, source, ops_database, database)
    mine = [r for r in rows or () if r["source_id"] == source]
    commands = [r["command"] for r in mine]
    for command in sorted({c for c in commands if commands.count(c) > 1}):
        problems.append(Problem(DUPLICATE, "two registry rows", command, step=_REWRITE_ROWS))
    for r in mine:
        if any(o["flight_id"] == r["flight_id"] and o["source_id"] != source for o in rows):
            problems.append(Problem(DUPLICATE, "another source's row names the Flight", r["command"], step=_REWRITE_ROWS))  # fmt: skip
    if len({(r.get("package"), r.get("package_version")) for r in mine}) > 1:
        problems.append(Problem(CONFLICTING, "the registry's rows have different packages"))

    # The saved file, its pin, and the file to deploy. A deleted source is never rebuilt.
    src = desired = number = package = None
    if deleted is False:
        text, ca_files, number, found = _saved(store, source, revisions, override, org)
        problems += found
        if text is not None:
            src, found = _load(text, ca_files)
            problems += found
        if src is not None:
            package = src.package
            if src.source != source or src.org != org:
                problems.append(Problem(CONFLICTING, "the file names another source or organization"))  # fmt: skip
                src = None
        if src is not None:
            src = dataclasses.replace(src, notify_flight=notify)
            if release_tier(package) == support.RECOGNISED:
                detail = f"settings not compared: this tool can't render release {package}"
                problems.append(Problem(NOT_COMPARED, detail, blocks=False))
            if not build_flight.released(package):
                problems.append(Problem(COMMIT_PIN, "the file pins a commit"))
            new = repin(text, target)
            if new is None:
                problems.append(Problem(INVALID_FILE, "the package pin can't be changed alone"))
            else:
                desired, found = _load(new, ca_files)
                problems += found
            if any(r.get("package") and r["package"] != package for r in mine):
                detail = "the saved file's pin differs from the registry"
                problems.append(Problem(CONFLICTING, detail, partial=True))
    elif deleted:
        problems.append(Problem(DELETED, "the source was deleted: nothing is rebuilt for it"))

    ids = {r["command"]: r["flight_id"] for r in mine}
    expected = set(src.commands()) if src is not None else set(commands)
    seen, twice = [], listing.twice()

    def flight(command, fid, live, registered):
        package = version = None
        if live in (PRESENT, "inaccessible") and listing.state(fid) is not None:
            summary, current = listing.state(fid)
            package = live_pin(current.get("requirements_txt") or "")
            version = int(summary["current_version"])
        seen.append(SeenFlight(command, fid, live, registered, package, version))

    for r in mine:
        command, fid = r["command"], r["flight_id"]
        if src is not None and command not in expected:
            problems.append(Problem(CONFLICTING, "a registry row for a command not in the file", command))  # fmt: skip
        live = UNKNOWN
        if listing.ok:
            try:
                state = listing.state(fid)
                if state is None:
                    live = ABSENT if r.get("written_by") == listing.me else "inaccessible"
                elif fid not in listing.mine:
                    live = "inaccessible"
                else:
                    live = PRESENT
            except Exception as exc:
                problems.append(Problem(UNREADABLE, f"can't read the Flight ({type(exc).__name__})", command))  # fmt: skip
        try:
            flight(command, fid, live, True)
        except Exception as exc:
            problems.append(Problem(UNREADABLE, f"can't read the Flight ({type(exc).__name__})", command))  # fmt: skip
            seen.append(SeenFlight(command, fid, UNKNOWN, True))
        if live == ABSENT:
            problems.append(Problem(MISSING, "the registered Flight doesn't exist", command))
        elif live == "inaccessible":
            problems.append(Problem(INACCESSIBLE, "this user can't manage the Flight", command))
        elif live == UNKNOWN:
            problems.append(Problem(UNREADABLE, "the registered Flight wasn't checked", command))
        else:
            now = df.observed(*listing.state(fid))
            if listing.mine[fid]["flight_name"] in twice:
                problems.append(Problem(DUPLICATE, "two Flights of one name", command))
            checker = types.SimpleNamespace(source=source)
            if df.foreign(checker, command, now) or not df.recognised(checker, command, now):
                problems.append(Problem(CONFLICTING, "the Flight isn't this source's stub", command))  # fmt: skip
                continue
            if deleted:  # delete-source changed it: nothing here to reconcile
                continue
            try:
                _compare(src if command in expected else None, command, ids, r, listing, fid, problems)  # fmt: skip
            except Exception as exc:
                problems.append(Problem(UNREADABLE, f"can't compare the Flight ({type(exc).__name__})", command))  # fmt: skip

    registered_ids = {r["flight_id"] for r in mine}
    for (owner, command), flight_ids in sorted(recognised.items()):
        if owner != source:
            continue
        if len(flight_ids) > 1:
            problems.append(Problem(DUPLICATE, "two Flights of this source's command", command))
        for fid in flight_ids:
            if fid not in registered_ids:
                flight(command, fid, PRESENT, None if rows is None else False)
                if rows is None:  # not known to be unregistered
                    continue
                if src is not None and command not in expected:
                    problems.append(Problem(OPTED_OUT, "a Flight of a command the file opts out of", command, blocks=False))  # fmt: skip
                else:
                    problems.append(Problem(UNREGISTERED, "a Flight the registry doesn't name", command))  # fmt: skip
    if src is not None and mine:
        _alerts(md, src, source, ops_database, problems)
    if src is not None and rows is not None and complete:
        for command in sorted(expected - set(commands)):
            if (source, command) not in recognised:
                problems.append(Problem(MISSING, "no Flight is recorded or found", command))

    if seen or mine or number is not None or deleted:
        state = PRESENT
    elif (
        rows is None
        or not complete
        or revisions is None
        or deleted is None
        or any(p.code == UNREADABLE for p in problems)
    ):
        state = UNKNOWN
    else:
        state = ABSENT
    # Every release the source is at, by its file, registry and live Flights.
    pins = {package, *(r.get("package") for r in mine), *(f.package for f in seen)}
    for pin in sorted(p for p in pins if p and release_tier(p) == support.UNKNOWN):
        detail = f"this tool doesn't know release {pin}"
        problems.append(Problem(UNKNOWN_RELEASE, detail))
    if any(p.code in (COMMIT_PIN, UNKNOWN_RELEASE) for p in problems):
        desired = None  # nothing to deploy for a release this tool doesn't deploy from
    registered = tuple(
        {**{k: r.get(k) for k in REGISTERED}, "written_by_you": r.get("written_by") == listing.me}
        for r in mine
    )
    return SourceInventory(source, state, deleted, number, package, registered, tuple(seen),
                           tuple(problems), desired)  # fmt: skip


# How a report words each code: (state, kind, next step). No step for a note.
_DEPLOY = "plan the source's deploy file with `cdc-flight-deploy flights <file>`"
_APPLY = _DEPLOY + " and apply that plan"
_REDEPLOY = "plan and apply the source's deploy file, which records it"
_REWRITE_ROWS = "plan and apply the source's deploy file, which rewrites its registry rows"
REPORTED = {
    DELETED: (PROBLEM, DECISION, "take the source out of the installation file's sources"),
    UNREGISTERED: (PROBLEM, DECISION, "check the Flight in MotherDuck, then " + _APPLY),
    MISSING: (PROBLEM, DECISION, _DEPLOY + " to see what it would create, then apply that plan"),
    INACCESSIBLE: (PROBLEM, DECISION, "connect as the Flight's owner to change it"),
    DUPLICATE: (PROBLEM, DECISION, "keep one in MotherDuck and remove the other"),
    CONFLICTING: (PROBLEM, DECISION, "find which record is right, then " + _APPLY),
    NO_REVISION: (
        PROBLEM,
        DECISION,
        'name the source\'s deploy file in the installation file: file = "<deploy file>" under '
        "[source.<id>]",
    ),
    INVALID_FILE: (PROBLEM, DECISION, "correct the deploy file, then " + _APPLY),
    COMMIT_PIN: (PROBLEM, INCOMPATIBLE, "set the file's package to a release, then " + _APPLY),
    DRIFT: (PROBLEM, DECISION, None),  # by field: _drift_step
    UNRECORDED: (PROBLEM, VERIFICATION, "check what changed, then " + _APPLY),
    OPTED_OUT: (NOTE, None, None),
    UNKNOWN_RELEASE: (
        PROBLEM,
        INCOMPATIBLE,
        "run this command with a tool that knows that release, or upgrade through an "
        "intermediate release",
    ),
    NOT_COMPARED: (UNCHECKED, VERIFICATION, "review every setting an upgrade changes"),
    UNREADABLE: (UNCHECKED, VERIFICATION, READ_AGAIN),
}


def _drift_step(fields):
    """What undoes each difference: an apply can't rename a Flight back (it would create a
    second one) or remove a grant."""
    steps = []
    if "name" in fields:
        steps.append("rename the Flight back in MotherDuck")
    if "grantees" in fields:
        steps.append("remove the grant on the Flight in MotherDuck")
    if "status" in fields:
        steps.append("check the Flight's status in MotherDuck")
    if set(fields) - {"name", "grantees", "status"}:
        steps.append("change the deploy file to match, or " + _APPLY + " to overwrite it")
    return "; ".join(steps)


def _line(code, found):
    """One line for the findings `found`, which share a code and a command."""
    state, kind, next_step = REPORTED[found[0].code]
    command = found[0].command
    subject = f"the {command} command's Flight: " if command else ""
    said = [p.detail + (f" ({', '.join(p.fields)})" if p.fields else "") for p in found]
    if state != NOTE:
        steps = [p.step or (_drift_step(p.fields) if p.code == DRIFT else next_step) for p in found]
        next_step = "; ".join(dict.fromkeys(steps))
    return Line(code, state, subject + "; ".join(dict.fromkeys(said)), next_step, kind)


def _lines(found):
    grouped = {}
    for p in found:
        code = f"inventory:{p.code}" + (f":{p.command}" if p.command else "")
        grouped.setdefault(code, []).append(p)
    return [_line(code, same) for code, same in grouped.items()]


def problems(found):
    """What a report says about one SourceInventory: inspection.Problem tuples, one per code
    and command. A summary names commands and settings, never a Flight's id or name or a value
    of the file. The reads shared by every source are shared_problems'."""
    own = [p for p in found.problems if not p.shared]
    if found.state == ABSENT and all(p.code == NO_REVISION for p in own):
        step = "deploy it, or take it out of the installation file's sources"
        return (Line("inventory:absent", PROBLEM, "nothing records the source", step, DECISION),)
    out = _lines(own)
    unchecked = any(line.state == UNCHECKED for line in out)
    if found.state == PRESENT and not found.blocked and not unchecked:
        out.append(Line("inventory:ok", OK, "the source's Flights match what was deployed"))
    return tuple(out)


def shared_problems(found):
    """What a report says about an Inventory beside its sources."""
    out = _lines(found.problems)
    if found.unselected:
        names = ", ".join(found.unselected)
        note = f"sources with records that the installation file doesn't list: {names}"
        out.append(Line("inventory:unselected", NOTE, note))
    return tuple(out)


def inventory(md, store, sources, *, org, target, ops_database="cdc_ops",
              database="cdc_internal", overrides=None):  # fmt: skip
    """The Inventory of `sources` in the organization `org` (its identity already checked),
    with the desired files pinned to `target`. `md`: deploy_flights.MD; `store`:
    deploy_store.Store. `overrides`: {source: path of a deploy file} for sources with no saved
    one."""
    overrides = overrides or {}
    problems = []

    def read(what, call):
        try:
            return call()
        except (Exception, SystemExit) as exc:
            detail = f"can't read {what} ({type(exc).__name__})"
            problems.append(Problem(UNREADABLE, detail, shared=True))
            return None

    rows = read("the registry", lambda: md.flight_registry(ops_database))
    revisions = read("the saved deploy files", lambda: store.sources() if store.attach() else {})
    notify = read("the notifier's id", lambda: md.notify_flight_id(ops_database)) or ""
    listing = _Listing(md, problems)
    recognised, complete = _recognised(listing, list(sources), problems)
    found = []
    for source in sources:
        one = _source(md, store, source, rows, recognised, complete, listing, revisions,
                      overrides.get(source), org, ops_database, database, target, notify)  # fmt: skip
        # A failed shared read is every source's unknown.
        found.append(dataclasses.replace(one, problems=one.problems + tuple(problems)))
    others = {r["source_id"] for r in rows or ()} | set(revisions or ())
    unselected = tuple(sorted(others - set(sources) - {"*"}))
    return Inventory(tuple(found), unselected, tuple(problems))


# --- what an upgrade would do ----------------------------------------------------------------


def _moved(command, kind, live, wanted):
    """ "<command>: <kind> <NAME> changed|added|removed", sorted by name; never a value."""
    out = []
    for name in sorted(set(live) | set(wanted)):
        if name not in live:
            out.append(f"{command}: {kind} {name} added")
        elif name not in wanted:
            out.append(f"{command}: {kind} {name} removed")
        elif live[name] != wanted[name]:
            out.append(f"{command}: {kind} {name} changed")
    return out


def _settings(code):
    """{name: value} of a stub's settings, its OWNER's keys one by one; None when unreadable."""
    found = baked_changes.baked(code)
    if found is None:
        return None
    try:
        owner = json.loads(found.get("OWNER") or "{}")
    except (TypeError, ValueError):
        owner = None
    if not isinstance(owner, dict):
        return found
    found.pop("OWNER", None)
    return found | {f"OWNER.{key}": value for key, value in owner.items()}


def _overwritten(command, now, wanted):
    """Every config key and baked setting the target changes on the live Flight: what a hand
    edit there loses."""
    out = _moved(command, "config", now["config"], dict(wanted.config))
    if now["source_code"] == wanted.source_code:
        return out
    live, target = _settings(now["source_code"]), _settings(wanted.source_code)
    if live is None or target is None:
        return [*out, f"{command}: the live code's settings can't be read; it is replaced"]
    return out + _moved(command, "setting", live, target)


def _recorded(level, declared):
    """A release record as the plan shows it."""
    if level is not None:
        return str(level)
    return "not deployed" if declared else "none"


def failed_read(refusal):
    """Whether a deploy's refusal (SystemExit) is a read that failed rather than a finding."""
    return bool(re.search(r"(?:couldn't|can't) (?:read|list)", str(refusal)))


def planned(md, found, version):
    """What deploying a SourceInventory's desired file would do (inspection.PlannedStep), by the
    same plan_source() `cdc-flight-deploy flights` approves. Read only."""
    return planning(md, found, version)[0]


def planning(md, found, version):
    """(planned()'s step, its plan_source() plan or None, its `before`), from one pass."""

    def stopped(action, reason):
        return inspection.PlannedStep(action, reason), None, {}

    own = [p for p in found.problems if p.blocks]
    if own:
        refused = [p for p in own if p.code != UNREADABLE]
        action = inspection.BLOCKED if refused else inspection.UNKNOWN
        return stopped(action, "; ".join(line.summary for line in _lines(refused or own)))
    if found.desired is None:
        return stopped(inspection.UNKNOWN, "there is no deploy file to plan from")
    try:
        step, plan = _planned(md, found, version)
    except SystemExit as exc:  # the deploy's own refusals; their text can hold values
        if failed_read(exc):
            return stopped(inspection.UNKNOWN, "a read the source's plan needs failed")
        reason = "the source's deploy checks refuse it: plan its deploy file to see why"
        return stopped(inspection.BLOCKED, reason)
    except Exception as exc:
        return stopped(inspection.UNKNOWN, f"couldn't plan the source ({type(exc).__name__})")
    return step, plan, step.before


def _planned(md, found, version):
    plan = df.plan_source(md, found.desired, version)
    # What an apply records is the target release's, never this tool's.
    release = manifest.facts(plan.src.package)
    ids = {s.command: s.flight_id for s in plan.steps if s.flight_id}
    levels = md.release_levels(plan.src.source)
    before, actions, refused = {}, set(), []
    # What the inventory couldn't compare is said here too, though it stops nothing.
    changes = [p.detail for p in found.problems if p.code == NOT_COMPARED]
    before["revision"] = "none" if found.revision is None else str(found.revision)
    for step in plan.steps:
        command = step.command
        if step.action == "opted out":
            # An apply declares a log reader with no Flight as not deployed (declare_absent).
            if levels is not None and command in release["log_readers"] and not step.flight_id:
                level, declared = levels.get(command, (None, False))
                before[f"{command}:level"] = _recorded(level, declared)
                if level is None and not declared:
                    changes.append(f"{command}: release record none -> not deployed")
                    actions.add("update")
            continue
        actions.add(step.action)
        now = None
        if step.flight_id:
            summary, live = md.state(step.flight_id)
            now = df.observed(summary, live)
            state = inspection.before(summary, now)
            before[f"{command}:version"] = state["current_version"]
            before[f"{command}:live"] = state["fingerprint"]
        if step.action == "REFUSE":
            refused.append(command)
            continue
        if step.action != "unchanged":
            changes.append(f"{command}: {step.action} {', '.join(step.fields)}".rstrip())
        if step.action == "update":
            changes += _overwritten(command, now, df.desired(plan.src, command, ids, version))
        changes += [f"{command}: {warning}" for warning in step.warnings]
        # A deploy records the release's level over whatever is there: a write of its own
        # (a raise opens a gate, a lower level closes one).
        target = release["levels"].get(command)
        if levels is not None and target is not None:
            recorded, declared = levels.get(command, (None, False))
            before[f"{command}:level"] = shown = _recorded(recorded, declared)
            if recorded != target:
                changes.append(f"{command}: release level {shown} -> {target}")
                actions.add("update")
    deployed = [[s.command, s.content] for s in plan.steps if s.action != "opted out"]
    content = hashlib.sha256(json.dumps([plan.digest, deployed]).encode()).hexdigest()
    reason = None
    if refused:
        action = inspection.BLOCKED
        reason = (
            f"the source's own plan refuses the Flight of: {', '.join(refused)}; "
            "plan its deploy file to see why"
        )
    elif actions & {"create", "update"}:
        action = inspection.UPDATE
    else:
        action = inspection.UNCHANGED
    step = inspection.PlannedStep(
        action, reason, content=content, before=before, changes=tuple(changes)
    )
    return step, plan
