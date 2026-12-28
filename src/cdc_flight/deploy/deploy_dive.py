"""Deploy the operations Dive (docs/dive.md): create or update it by title, over the share
of `cdc_ops`.

    cd dive && npm ci && npm run bundle && cd ..
    python scripts/deploy_dive.py --share md:_share/cdc_ops/<id>          # dry run: prints the plan
    python scripts/deploy_dive.py --share … --expect-user <owner> --apply  # with approval only

The dry run connects to nothing and needs no token. `--expect-user` is also the owner the
Dive is built for: only that user can act from it, and everyone else sees it read-only
(dive/src/owner.ts). `--apply`, as the owner of `cdc_ops` and its Flights:
1. checks the token is set (a missing token would open a browser login) and that
   `current_user` is `--expect-user`;
2. creates `cdc_ops` if it doesn't exist (the Flights never do) and attaches it, then
   every status table and column the Dive reads, add-only (the writers' own DDL), so the
   Dive never names a missing table or column;
3. creates the Dive, or updates the one with the same title, with the bundled source
   and the share as its only resource.

`inspect` reads what is deployed and returns it as fields, changing nothing
(dev-docs/dive.md); `cdc-flight-doctor --installation` reports its problems.

Making the Dive and the share viewable by the whole org is a separate owner step (docs/dive.md).
Mirrors motherduckdb/md-migration-assessment's `publish.py` (MD_CREATE_DIVE /
MD_UPDATE_DIVE_CONTENT by title).
"""

import argparse
import hashlib
import json
import os
import re
import sys
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from cdc_flight.core.ops import ops, ops_init
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
from cdc_flight.core.runtime.config import quoted
from cdc_flight.deploy import inspection, origin

# The bundled Dive source and its description: the checkout's npm build (dive/.build) and
# dive/src/meta.ts, or the copies a release ships as package data (cdc_flight/deploy/dive/).
CHECKOUT = origin.checkout_root()
if CHECKOUT is not None:
    BUNDLE = CHECKOUT / "dive" / ".build" / "index.tsx"
    META = CHECKOUT / "dive" / "src" / "meta.ts"
else:
    BUNDLE = origin.HERE / "dive" / "index.tsx"
    META = origin.HERE / "dive" / "meta.ts"
PLACEHOLDER = "md:_share/cdc_ops/REPLACE_WITH_SHARE_ID"  # dive/src/share.ts
ALIAS = "ops"
TITLE = "CDC operations"


def description(path=None):
    """The Dive's description: DESCRIPTION in dive/src/meta.ts, one double-quoted line."""
    text = Path(path or META).read_text()
    match = re.search(r'^export const DESCRIPTION = ("(?:[^"\\]|\\.)*");$', text, re.M)
    if not match:
        raise SystemExit(f"{path or META}: no one-line DESCRIPTION")
    return json.loads(match.group(1))


SHARE = re.compile(r"md:_share/[A-Za-z0-9_]+/[0-9a-fA-F-]{36}")
# Every table the Dive reads, with the writers' own format-2 DDL (columns are only ever
# added): the deploy creates any missing table or column, so every query runs on an empty
# or an older cdc_ops (no Flight has reported yet, or one from before a column existed).
TABLES = ops_init.TABLES_V2


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


FLIGHTS_PLACEHOLDER = '"__CDC_FLIGHTS__"'  # dive/src/flights.ts, as esbuild writes it
OWNER_PLACEHOLDER = '"__CDC_OWNER__"'  # dive/src/owner.ts
FLIGHT_KINDS = {
    "table_action": "table-action",
    "table_membership": "table-membership",
    "quarantine": "quarantine",
    "epoch": "epoch",
    "delete_source": "delete-source",
}


def load_flights(path):
    """`{source: {"table_action": uuid, "table_membership": uuid}}`, validated."""
    try:
        flights = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise SystemExit(f"--flights: can't read {path}: {type(exc).__name__}") from None
    if not isinstance(flights, dict) or not flights:
        raise SystemExit("--flights: expected a non-empty JSON object of sources")
    for source, kinds in flights.items():
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", source) or not isinstance(kinds, dict):
            raise SystemExit(f"--flights: bad source entry {source!r}")
        for kind, flight in kinds.items():
            if kind not in FLIGHT_KINDS:
                raise SystemExit(f"--flights: {source}: unknown kind {kind!r}")
            try:
                kinds[kind] = str(uuid.UUID(flight))
            except (ValueError, TypeError, AttributeError):
                raise SystemExit(f"--flights: {source}.{kind} is not a Flight id") from None
    return flights


def inject_flights(source, flights):
    if source.count(FLIGHTS_PLACEHOLDER) != 1:
        raise SystemExit("the bundle must contain the Flights placeholder exactly once")
    return source.replace(FLIGHTS_PLACEHOLDER, json.dumps(json.dumps(flights, sort_keys=True)))


def inject_owner(source, owner):
    """The owner's user name as the bundle's owner literal: the one viewer who can act."""
    if not owner or owner.startswith("__"):
        raise SystemExit(f"--expect-user: not a user name: {owner!r}")
    if source.count(OWNER_PLACEHOLDER) != 1:
        raise SystemExit("the bundle must contain the owner placeholder exactly once")
    return source.replace(OWNER_PLACEHOLDER, json.dumps(owner))


# Actions are owner-only, enforced by RUN: the grant check guards every Flight the Dive can
# run. The Dive reads each source's action Flights from cdc_ops.flights at runtime (rows
# written by deploy_flights.py --apply), falling back to the ids --flights injects for a
# source without rows (dive/src/flights.ts mergeFlights); --apply checks the same set. With
# neither there is nothing to check (and it says so).
NO_ACTIONS = (
    "no action Flights: neither --flights nor cdc_ops.flights names one, so the RUN grant "
    "check is skipped (read-only Dive)"
)
KIND_OF = {command: kind for kind, command in FLIGHT_KINDS.items()}


def registered_flights(con, database):
    """{source: {kind: id}} from `database`.main.flights, or {} where the database or the
    table doesn't exist yet (a source deployed before it: --flights covers it)."""
    import duckdb

    try:
        rows = con.execute(
            f"SELECT source_id, command, flight_id FROM {quoted(database)}.main.flights"
        ).fetchall()
    except (duckdb.CatalogException, duckdb.BinderException):  # no table / no database
        return {}
    found = {}
    for source, command, flight in rows:
        kinds = found.setdefault(source, {})
        if command in KIND_OF and flight:
            kinds[KIND_OF[command]] = flight
    return found


def effective_flights(injected, registered):
    """What the Dive runs: a source with cdc_ops.flights rows uses those only; any other
    keeps its --flights ids (dive/src/flights.ts mergeFlights)."""
    out = {source: dict(kinds) for source, kinds in registered.items()}
    for source, kinds in (injected or {}).items():
        out.setdefault(source, dict(kinds))
    return {source: kinds for source, kinds in out.items() if kinds}


def flight_literal(flight):
    """A Flight id as a SQL literal. Ids come from cdc_ops.flights and from the live Dive's
    source, and a statement can't take them as parameters: anything but a UUID raises
    ValueError before a statement is built."""
    return f"'{uuid.UUID(str(flight))}'::UUID"


def flight_record(con, flight):
    """(owner, current version) of a Flight, or None where MotherDuck lists none."""
    return con.execute(
        "SELECT owner_name,current_version "
        f"FROM MD_GET_FLIGHT(flight_id := {flight_literal(flight)})"
    ).fetchone()


def declared_inputs(con, flight, version):
    """The config keys a Flight's version declares: the inputs a run of it accepts."""
    return con.execute(
        "SELECT map_keys(config) FROM MD_GET_FLIGHT_VERSION("
        f"flight_id := {flight_literal(flight)}, version_number := {int(version)})"
    ).fetchone()[0]


def other_run_grantees(con, flight, owner):
    """Who besides `owner` is granted RUN on a Flight."""
    grants = con.execute(
        "SELECT grantee_type,grantee_name,privilege "
        f"FROM MD_LIST_FLIGHT_GRANTEES({flight_literal(flight)})"
    ).fetchall()
    return sorted(
        f"{(kind or '').lower()} {who}"
        for kind, who, privilege in grants
        if (privilege or "").lower() == "run"
        and not ((kind or "").lower() == "user" and who == owner)
    )


def input_differences(command, keys):
    """(missing, extra): how declared `keys` differ from this release's for `command`."""
    expected = set(FLIGHT_CONFIG[command])
    return sorted(expected - set(keys)), sorted(set(keys) - expected)


def check_flights(con, flights, owner):
    """Each Flight exists, is `owner`'s, declares exactly its kind's inputs, and is
    runnable by its owner only: actions are owner-only, enforced by RUN, so a RUN grant
    to anyone else refuses the deploy. Raises on a mismatch; returns warnings."""
    warnings = []
    for source, kinds in flights.items():
        for kind, flight in kinds.items():
            name = f"{source}.{kind}"
            try:
                flight_literal(flight)
            except ValueError:
                raise SystemExit(f"{name}: its registered id is not a Flight id") from None
            row = flight_record(con, flight)
            if row is None:
                raise SystemExit(f"{name}: no Flight {flight}")
            if row[0] != owner:
                raise SystemExit(f"{name}: owned by {row[0]!r}, not {owner!r}")
            keys = declared_inputs(con, flight, row[1])
            missing, extra = input_differences(FLIGHT_KINDS[kind], keys)
            if missing or extra:
                raise SystemExit(
                    f"{name}: declared inputs differ (missing {missing}: an older bundle; "
                    f"extra {extra}: a newer one)"
                )
            others = other_run_grantees(con, flight, owner)
            if others:
                raise SystemExit(
                    f"{name}: granted RUN to {', '.join(others)}: actions are owner-only; "
                    f"revoke it (REVOKE RUN ON FLIGHT '{flight}' FROM …)"
                )
    return warnings


def check_share_database(share, database):
    """The deploy adds missing tables and columns to `database`, and the Dive reads the
    share: they must be the same database, or the Dive reads one the DDL never reached.
    The share URL names the share, not its database, so the share must be named after its
    database (`CREATE SHARE cdc_ops FROM cdc_ops`); this checks that name."""
    shared = share.split("/")[1]
    if shared != database:
        raise SystemExit(
            f"--share is named {shared!r}, but --database is {database!r}: the share must be "
            f"named after the database it shares (CREATE SHARE {database} FROM {database}), "
            "so the DDL reaches the database the Dive reads"
        )


def dive_source(share, path=None):
    path = path or BUNDLE
    if not SHARE.fullmatch(share):
        raise SystemExit(f"--share must look like md:_share/<database>/<uuid>, not {share!r}")
    if not path.is_file():
        released = f"uvx --from {origin.PACKAGE}=={origin.version()} cdc-flight-deploy dive …"
        if CHECKOUT is not None:
            raise SystemExit(
                f"dive/.build/index.tsx is missing: run `npm ci && npm run bundle` in dive/, "
                f"or use the released command ({released})"
            )
        raise SystemExit(f"this install has no Dive bundle; use the released command ({released})")
    source = path.read_text(encoding="utf-8")
    if source.count(PLACEHOLDER) != 1:
        raise SystemExit(f"{path} must contain the share placeholder exactly once")
    return source.replace(PLACEHOLDER, share)


def render(share, *, owner=None, flights=None):
    """The Dive source a deploy writes: the bundle over `share`, with the action Flights
    and the owner a deploy was given."""
    content = dive_source(share)
    if flights:
        content = inject_flights(content, flights)
    if owner:
        content = inject_owner(content, owner)
    return content


def create_database(con, database):
    """`cdc_ops` itself, then attached: in workspace mode `md:` attaches only the
    databases that existed at connect, and the DDL reads the client catalog."""
    statements = [
        f"CREATE DATABASE IF NOT EXISTS {quoted(database)}",
        f"ATTACH IF NOT EXISTS 'md:{database}' AS {quoted(database)}",
    ]
    for statement in statements:
        con.execute(statement)
    return statements


def create_schema(con, database="cdc_ops"):
    """The writers' add-only DDL, on an attached `database`: every table and column
    exists afterwards. Returns the statements it ran."""
    seen = []
    writer = ops.Ops(con, None, None, database)
    execute = writer.execute

    def record(statement, parameters=None):
        seen.append(statement.replace("{o}", writer.prefix))
        return execute(statement, parameters)

    writer.execute = record
    writer._schema(TABLES)
    return seen


def dive_statements(con, title, content, share):
    """The statements that create the Dive, or update the one titled `title`."""
    resources = f"[{{'url': {literal(share)}, 'alias': {literal(ALIAS)}}}]"
    rows = con.execute(f"SELECT id FROM MD_LIST_DIVES() WHERE title = {literal(title)}").fetchall()
    if len(rows) > 1:
        raise SystemExit(f"{len(rows)} Dives are titled {title!r}; pass a unique --title")
    if rows:
        dive = literal(rows[0][0])
        # count(*): the result rows carry TIMESTAMPTZ columns, which fetching would
        # convert with pytz (not a dependency); only that the update ran matters.
        return [
            f"SELECT count(*) FROM MD_UPDATE_DIVE_CONTENT(id = {dive}::UUID, "
            f"content = {literal(content)}, api_version = 1, required_resources = {resources})",
            f"SELECT count(*) FROM MD_UPDATE_DIVE_METADATA(id = {dive}::UUID, "
            f"title = {literal(title)}, description = {literal(description())})",
        ]
    return [
        f"SELECT id FROM MD_CREATE_DIVE(title = {literal(title)}, content = {literal(content)}, "
        f"description = {literal(description())}, api_version = 1, required_resources = {resources})"
    ]


# ---- inspection: what the Dive is and what it can run now, without changing anything ------

# The org-wide Setup Flight's registry row: the Dive runs it too (dive/src/flights.ts).
ORG_WIDE, SETUP = "*", "setup"
PRESENT, ABSENT, UNKNOWN = inspection.PRESENT, inspection.ABSENT, inspection.UNKNOWN
AMBIGUOUS = "ambiguous"


@dataclass(frozen=True)
class ActionFlight:
    """One action Flight the Dive can run. `state`: "present", "absent" (MotherDuck lists
    none) or "unknown" (it couldn't be read; the fields after it are then None)."""

    command: str
    flight_id: str
    # "registry" (cdc_ops.flights), "bundle" (ids injected into the live Dive) or "given"
    # (ids a deploy would inject: its --flights)
    mapped_by: str
    state: str
    owner: str | None = None
    inputs: tuple | None = None  # the action inputs the Flight declares, sorted
    missing: tuple | None = None  # this release's inputs it doesn't declare
    extra: tuple | None = None  # inputs it declares that this release doesn't
    other_run_grantees: tuple | None = None


@dataclass(frozen=True)
class DiveInspection:
    """The deployed Dive and the action Flights behind it, across every source of the
    status database. A field is None where it couldn't be read, never a guess. The live
    share URL is left out of repr: don't print it."""

    state: str  # "present", "absent", "ambiguous" (several of the title) or "unknown"
    user: str
    dive_ids: tuple = ()
    found_by: str = "title"  # a Dive of this title; nothing ties it to this installation
    version: int | None = None  # the live Dive's current version
    owner: str | None = None
    owner_matches: bool | None = None  # its owner is the expected one (--apply doesn't check)
    description: str | None = None
    share: str | None = field(default=None, repr=False)  # the live Dive's `ops` resource
    live_fingerprint: str | None = None
    rendered_fingerprint: str | None = None  # what a deploy of this release would write
    registry: str = UNKNOWN  # cdc_ops.flights: "present", "absent" (no table) or "unknown"
    bundle_flights: dict | None = None  # the ids injected into the live Dive
    sources: dict | None = None  # {source: (ActionFlight, ...)}; "*" holds Setup's
    # The action buttons the live Dive shows, and those a deploy of it alone would remove:
    # (source, command) pairs.
    buttons: tuple | None = None
    dropped: tuple | None = None


def fingerprint(content):
    return "sha256:" + hashlib.sha256(content.encode("utf-8")).hexdigest()


def _is_mapping(value):
    return (
        isinstance(value, dict)
        and bool(value)
        and all(
            isinstance(kinds, dict) and set(kinds) <= set(FLIGHT_KINDS) for kinds in value.values()
        )
        and all(isinstance(i, str) for kinds in value.values() for i in kinds.values())
    )


def bundle_flights(content):
    """The action Flights injected into a deployed Dive's source (inject_flights): {} where
    the placeholder is still there, None where neither can be recognised."""
    if FLIGHTS_PLACEHOLDER in content:
        return {}
    found = []
    for literal_ in re.findall(r'"\{(?:[^"\\\n]|\\.)*\}"', content):
        try:
            value = json.loads(json.loads(literal_))
        except (ValueError, TypeError):
            continue
        if _is_mapping(value):
            found.append(value)
    return found[0] if len(found) == 1 else None


def registry_rows(con, database):
    """(state, rows) of `database`.main.flights: (source, command, flight id)."""
    try:
        if not con.execute(
            "SELECT 1 FROM duckdb_databases() WHERE database_name = ?", [database]
        ).fetchall():
            return UNKNOWN, None  # not attached: that says nothing about its rows
        if not con.execute(
            "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = 'flights'",
            [database],
        ).fetchall():
            return ABSENT, []
        return PRESENT, con.execute(
            f"SELECT source_id, command, flight_id FROM {quoted(database)}.main.flights"
        ).fetchall()
    except Exception:
        return UNKNOWN, None


def inspect_flight(con, command, flight, mapped_by, owner):
    try:
        row = flight_record(con, flight)
        if row is None:
            return ActionFlight(command, flight, mapped_by, ABSENT)
        keys = declared_inputs(con, flight, row[1])
        missing, extra = input_differences(command, keys)
        others = other_run_grantees(con, flight, owner)
    except Exception:
        return ActionFlight(command, flight, mapped_by, UNKNOWN)
    return ActionFlight(
        command,
        flight,
        mapped_by,
        PRESENT,
        owner=row[0],
        inputs=tuple(sorted(keys)),
        missing=tuple(missing),
        extra=tuple(extra),
        other_run_grantees=tuple(others),
    )


def _live_dive(con, title):
    """The DiveInspection fields the deployed Dive titled `title` gives."""
    try:
        rows = con.execute(
            "SELECT id, owner_name, description, current_version FROM MD_LIST_DIVES() "
            "WHERE title = ?",
            [title],
        ).fetchall()
    except Exception:
        return {"state": UNKNOWN}
    ids = tuple(str(row[0]) for row in rows)
    if len(rows) != 1:
        return {"state": AMBIGUOUS if rows else ABSENT, "dive_ids": ids}
    dive, version = literal(ids[0]), int(rows[0][3])
    out = dict(
        state=PRESENT, dive_ids=ids, owner=rows[0][1], description=rows[0][2], version=version
    )
    try:
        content = con.execute(f"SELECT content FROM MD_GET_DIVE(id := {dive}::UUID)").fetchone()[0]
        out.update(live_fingerprint=fingerprint(content), bundle_flights=bundle_flights(content))
    except Exception:
        pass
    try:
        resources = con.execute(
            "SELECT r.alias, r.url FROM (SELECT unnest(required_resources) AS r "
            f"FROM MD_GET_DIVE_VERSION(id := {dive}::UUID, version := {version}))"
        ).fetchall()
        out["share"] = next((url for alias, url in resources if alias == ALIAS), None)
    except Exception:
        pass
    return out


def inspect(con, *, title, database, share, expect_user, flights=None):
    """Read the deployed Dive and every action Flight it can run. Only SELECTs: nothing is
    created, attached, updated or run, so `database` must already be attached. `share` and
    `flights` are what a deploy would be given, for the rendered fingerprint."""
    user = con.execute("SELECT current_user").fetchone()[0]
    try:
        rendered = fingerprint(render(share, owner=expect_user, flights=flights))
    except SystemExit:  # no bundle in this install
        rendered = None
    # MD_LIST_DIVES lists the connected user's own Dives: another user's answer isn't ours
    if user != expect_user:
        return DiveInspection(UNKNOWN, user, rendered_fingerprint=rendered)
    live = _live_dive(con, title)
    if live.get("owner") is not None:
        live["owner_matches"] = live["owner"] == expect_user
    registry, rows = registry_rows(con, database)
    # an absent Dive injects nothing; an unread one may
    injected = {} if live["state"] == ABSENT else live.get("bundle_flights")
    live["bundle_flights"] = injected
    sources = buttons = dropped = None
    if rows is not None and injected is not None:
        registered, setup = {}, {}
        for source, command, flight in rows:
            if source == ORG_WIDE:
                if command == SETUP and flight:
                    setup[SETUP] = str(flight)
                continue
            kinds = registered.setdefault(source, {})
            if command in KIND_OF and flight:
                kinds[command] = str(flight)
        sources = {}
        for source, kinds in {**registered, **({ORG_WIDE: setup} if setup else {})}.items():
            sources[source] = tuple(
                inspect_flight(con, command, flight, "registry", expect_user)
                for command, flight in sorted(kinds.items())
            )
        # a source without rows runs the live Dive's ids now, and the given ones once deployed
        for source in sorted(set(injected) | set(flights or {})):
            if source in registered:
                continue
            mapped = {(kind, i): "bundle" for kind, i in injected.get(source, {}).items()}
            mapped.update(
                {(kind, i): "given" for kind, i in (flights or {}).get(source, {}).items()}
            )
            sources[source] = tuple(
                inspect_flight(con, FLIGHT_KINDS[kind], flight, by, expect_user)
                for (kind, flight), by in sorted(mapped.items())
            )
        # shown now: a source's rows, else the live Dive's ids; after: its rows, else the given
        bundled = {s: [FLIGHT_KINDS[k] for k in kinds] for s, kinds in injected.items()}
        shown = {**bundled, **registered}
        buttons = tuple(sorted((s, c) for s, commands in shown.items() for c in commands))
        dropped = tuple(
            (s, c)
            for s, c in buttons
            if s not in registered and KIND_OF[c] not in (flights or {}).get(s, {})
        )
    return DiveInspection(
        user=user,
        rendered_fingerprint=rendered,
        registry=registry,
        sources=sources,
        buttons=buttons,
        dropped=dropped,
        **live,
    )


def _flight_problems(add, unchecked, source, flight, owner):
    """What one action Flight of the inspection asks of the owner."""
    where = "org" if source == ORG_WIDE else source
    what = (
        'the "Setup" Flight' if source == ORG_WIDE else f"source {source}'s {flight.command} Flight"
    )
    code = f"{where}:{flight.command}"
    again = (
        'run `cdc-flight-deploy setup bootstrap --visibility <owner|org> --confirm "BOOTSTRAP <org>"` '
        "with this release and the visibility used before"
        if source == ORG_WIDE
        else "plan and apply the source with this release"
    )
    if flight.state == UNKNOWN:
        unchecked(f"{code}:unreadable", f"couldn't read {what}")
        return
    if flight.state == ABSENT:
        named = {
            "registry": "cdc_ops records",
            "bundle": "the Dive's source names",
            "given": "the --flights file names",
        }[flight.mapped_by]
        add(
            f"{code}:absent",
            inspection.PROBLEM,
            f"{named} {what}, which MotherDuck doesn't list",
            again,
            inspection.VERIFICATION,
        )
        return
    if flight.owner != owner:
        add(
            f"{code}:owner",
            inspection.PROBLEM,
            f"{what} isn't the Dive owner's, so the Dive's deploy refuses it",
            "have one owner own the Dive and its action Flights",
            inspection.DECISION,
        )
    if flight.other_run_grantees:
        add(
            f"{code}:grants",
            inspection.PROBLEM,
            f"others are granted RUN on {what}: actions are the owner's only",
            "revoke the RUN grants on it in MotherDuck",
            inspection.DECISION,
        )
    if flight.missing or flight.extra:
        add(
            f"{code}:inputs",
            inspection.PROBLEM,
            f"{what} takes other action inputs than this release's Dive sends",
            again if not flight.extra else "use the release that deployed it, or a newer one",
            inspection.INCOMPATIBLE,
        )


def _named(buttons):
    return ", ".join(f"{source}:{command}" for source, command in buttons)


def problems(found):
    """What a report says about inspect()'s result: inspection.Problem tuples. A summary
    names sources and commands, never a share, a Flight id or a user."""
    out = []
    # inspect reads nothing more unless connected as the expected owner
    expect_user = found.user

    def add(code, state, summary, next_step=None, kind=None):
        out.append(inspection.Problem(f"dive:{code}", state, summary, next_step, kind))

    def unchecked(code, summary, next_step=inspection.READ_AGAIN):
        add(code, inspection.UNCHECKED, summary, next_step, inspection.VERIFICATION)

    if found.state == UNKNOWN:
        unchecked(
            "unreadable",
            "couldn't read the Dive",
            "run this command as the Dive's owner; if it fails again, check what this token can read",
        )
    elif found.state == AMBIGUOUS:
        add(
            "ambiguous",
            inspection.PROBLEM,
            "more than one Dive has the Dive's title",
            "keep one in MotherDuck and delete or rename the others",
            inspection.DECISION,
        )
    elif found.state == ABSENT:
        add("absent", inspection.NOTE, "no Dive of that title was found")
    else:
        if found.owner_matches is None:
            unchecked("owner_unknown", "couldn't read who owns the Dive")
        elif not found.owner_matches:
            add(
                "owner",
                inspection.PROBLEM,
                "the Dive of that title is another user's",
                "connect as its owner, or give this installation's Dive another title",
                inspection.DECISION,
            )
        if found.live_fingerprint is None:
            unchecked("source_unreadable", "couldn't read the Dive's source")
        elif found.bundle_flights is None:
            unchecked(
                "source_unrecognised",
                "couldn't tell which action Flights are written into the Dive's source",
                "deploy the Dive again with this release, with the --flights file it was "
                "deployed with, if any",
            )
        elif found.rendered_fingerprint not in (None, found.live_fingerprint):
            add(
                "differs",
                inspection.NOTE,
                "the Dive differs from what this release would deploy",
            )
        if found.share is None:
            unchecked("share_unreadable", "couldn't read which share the Dive reads")
    if found.rendered_fingerprint is None:
        unchecked(
            "no_bundle",
            "this install can't build the Dive",
            "run the released command, which ships the Dive",
        )
    if found.state not in (UNKNOWN, AMBIGUOUS):
        if found.registry == UNKNOWN:
            unchecked("registry_unreadable", "couldn't read cdc_ops.flights")
        for source, flights in sorted((found.sources or {}).items()):
            for flight in flights:
                _flight_problems(add, unchecked, source, flight, expect_user)
        if found.dropped:
            add(
                "dropped",
                inspection.PROBLEM,
                "deploying the Dive would remove these action buttons: " + _named(found.dropped),
                "plan and apply those sources first, or pass their ids with --flights",
                inspection.DECISION,
            )
    if not any(p.state in (inspection.PROBLEM, inspection.UNCHECKED) for p in out):
        if found.state == PRESENT:
            add("ok", inspection.OK, "the Dive and its action Flights were read and agree")
    return tuple(out)


def _digest(value):
    return fingerprint(json.dumps(value, sort_keys=True, separators=(",", ":"), default=list))


def _blocker(found, upgrading, refused):
    """(action, reason) where the Dive can't be planned over `found`, else None. Only the
    Flights a deploy would run count: the live Dive's own ids are replaced by it. A source in
    `upgrading` takes this release's inputs before the Dive is deployed."""
    runs = [
        (
            source,
            flight,
            'the "Setup" Flight'
            if source == ORG_WIDE
            else f"source {source}'s {flight.command} Flight",
        )
        for source, entries in sorted((found.sources or {}).items())
        for flight in entries
        if flight.mapped_by != "bundle"
    ]
    # an unread Flight first: a blocked one mustn't hide that the plan is incomplete
    for _, flight, what in runs:
        if flight.state == UNKNOWN:
            return inspection.UNKNOWN, f"couldn't read {what}"
    for source, flight, what in runs:
        if flight.state == ABSENT:
            return inspection.BLOCKED, f"MotherDuck doesn't list {what}"
        if flight.owner != found.user:
            return inspection.BLOCKED, f"{what} isn't the Dive owner's"
        if flight.other_run_grantees:
            return inspection.BLOCKED, f"others are granted RUN on {what}"
        if (flight.missing or flight.extra) and source not in upgrading:
            return (
                inspection.BLOCKED,
                f"{what} takes other action inputs than this release's Dive sends, and "
                "this plan doesn't upgrade it",
            )
    if refused:
        names = ", ".join(f'"{source}:{command}"' for source, command in refused)
        return (
            inspection.BLOCKED,
            f"the upgrade would remove these action buttons from the Dive: {_named(refused)}. "
            "To keep them, their source's deploy file must deploy those actions and the source "
            f"must be applied; to remove them, add remove_buttons = [{names}] under [dive] in "
            "the installation file",
        )
    return None


def _lost(found, upgrading):
    """The buttons the Dive shows now and wouldn't after the upgrade."""
    return tuple(
        (source, command)
        for source, command in found.buttons or ()
        if (
            command not in upgrading[source]
            if source in upgrading
            else (source, command) in found.dropped
        )
    )


def planned(
    con,
    *,
    title,
    database,
    share,
    expect_user,
    flights=None,
    upgrading=None,
    remove_buttons=(),
):
    """What an upgrade to this release would do to the Dive (inspection.PlannedStep), read
    only. `upgrading`: {source: the commands that source's step registers} for the sources
    ("*" for the Setup Flight) the same plan moves to this release before the Dive; their
    input differences don't block, and `before` leaves their Flights to their own steps.
    A button the upgrade would remove blocks, unless `remove_buttons` names it as
    "source:command" (the installation file's [dive] remove_buttons); `changes` names each.
    `content` covers the source, description and share this release would deploy, and those
    removals."""
    upgrading = upgrading or {}
    found = inspect(
        con,
        title=title,
        database=database,
        share=share,
        expect_user=expect_user,
        flights=flights,
    )
    dependents = None
    if found.sources is not None:
        dependents = tuple(sorted(set(found.sources) - {ORG_WIDE}))
    dive = found.dive_ids[0] if len(found.dive_ids) == 1 else None

    def result(action, reason=None, **more):
        return inspection.PlannedStep(action, reason, id=dive, dependents=dependents, **more)

    if found.state == UNKNOWN:
        return result(inspection.UNKNOWN, "couldn't read the Dive as its owner")
    if found.state == AMBIGUOUS:
        return result(inspection.BLOCKED, "more than one Dive has the Dive's title")
    if found.state == ABSENT:
        return result(
            inspection.BLOCKED,
            "there is no Dive of that title: create it with `cdc-flight-deploy dive "
            "--share md:_share/cdc_ops/<id> --expect-user <owner> --apply`",
        )
    if not SHARE.fullmatch(share) or share.split("/")[1] != database:
        return result(inspection.BLOCKED, "the share isn't one named after the status database")
    if found.rendered_fingerprint is None:
        return result(inspection.UNKNOWN, "this install can't build the Dive")
    if found.owner_matches is False:
        return result(inspection.BLOCKED, "the Dive of that title is another user's")
    unread = [
        name
        for name, value in (
            ("its owner", found.owner_matches),
            ("its source", found.live_fingerprint),
            ("its share", found.share),
            ("its action Flights", found.sources),
        )
        if value is None
    ]
    if found.registry == UNKNOWN:
        unread.append("cdc_ops.flights")
    if unread:
        return result(inspection.UNKNOWN, "couldn't read " + ", ".join(unread))
    target = description()
    own = [
        (source, flight)
        for source, entries in sorted(found.sources.items())
        for flight in entries
        if source not in upgrading
    ]
    lost = _lost(found, upgrading)
    refused = tuple(b for b in lost if f"{b[0]}:{b[1]}" not in remove_buttons)
    desired = [found.rendered_fingerprint, target, _digest(share)]
    more = dict(
        content=_digest(desired + ([lost] if lost else [])),
        before=dict(
            current_version=str(found.version),
            source=found.live_fingerprint,
            owner=_digest(found.owner),
            share=_digest(found.share),
            description=_digest(found.description),
            mappings=_digest([(s, f.command, f.flight_id, f.mapped_by) for s, f in own]),
            inputs=_digest(
                [(s, f.command, f.inputs, f.owner, f.other_run_grantees) for s, f in own]
            ),
        ),
    )
    blocked = _blocker(found, upgrading, refused)
    if blocked:
        # nothing to approve over a Flight that couldn't be read
        return result(*blocked, **({} if blocked[0] == inspection.UNKNOWN else more))
    changes = tuple(
        name
        for name, differs in (
            ("source", found.live_fingerprint != found.rendered_fingerprint),
            ("description", found.description != target),
            ("share", found.share != share),
        )
        if differs
    ) + tuple(f"removes the {source}:{command} button" for source, command in lost)
    return result(inspection.UPDATE if changes else inspection.UNCHANGED, changes=changes, **more)


def token():
    value = os.environ.get("MOTHERDUCK_TOKEN") or os.environ.get("motherduck_token")
    if not value:
        raise SystemExit("MOTHERDUCK_TOKEN is not set: refusing to connect to md:")
    return value


def deploy(con, *, share, title, expect_user, database, content, flights=None):
    user = con.execute("SELECT current_user").fetchone()[0]
    if user != expect_user:
        raise SystemExit(f"connected as {user!r}, not --expect-user {expect_user!r}: refusing")
    runnable = effective_flights(flights, registered_flights(con, database))
    if runnable:
        for warning in check_flights(con, runnable, expect_user):
            print(f"warning: {warning}")
    else:
        print(NO_ACTIONS)
    ran = create_database(con, database) + create_schema(con, database)
    statements = dive_statements(con, title, content, share)
    result = None
    for statement in statements:
        result = con.execute(statement).fetchall()
    return ran, statements, result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--share", required=True, help="the cdc_ops share URL (md:_share/…)")
    parser.add_argument("--title", default=TITLE)
    parser.add_argument("--database", default=ops.DATABASE, help="the status database")
    parser.add_argument(
        "--expect-user",
        help="the owner's user name: required with --apply, the only one who can act",
    )
    parser.add_argument("--flights", help="JSON: {source: {table_action, table_membership}}")
    parser.add_argument("--apply", action="store_true", help="deploy (only with approval)")
    args = parser.parse_args(argv)
    dive_source(args.share)  # refuses a malformed share or a missing bundle first
    check_share_database(args.share, args.database)
    flights = load_flights(args.flights) if args.flights else None
    content = render(args.share, owner=args.expect_user, flights=flights)
    if not args.apply:
        print(f"dry run: Dive {args.title!r} over {args.share} as {ALIAS!r}")
        print(f"  {len(content) / 1024:.1f} KB of Dive source, {origin.describe()}")
        print(f"  then: CREATE DATABASE IF NOT EXISTS {args.database}, ATTACH it")
        print(f"  then: the add-only DDL for {', '.join(TABLES)} on {args.database}")
        print(
            f"  action Flights: read from {args.database}.main.flights at runtime, per source "
            "(checked with --apply)"
        )
        for source, kinds in sorted((flights or {}).items()):
            for kind, flight in sorted(kinds.items()):
                print(
                    f"  action Flight {source}.{kind} = {flight}, for a source without rows "
                    "there (checked with --apply)"
                )
        if args.expect_user:
            print(
                f"  actions: {args.expect_user} only, where a source has action Flights; "
                "read-only for every other viewer"
            )
        else:
            print("  no --expect-user: read-only for every viewer")
        print("  then: MD_CREATE_DIVE, or MD_UPDATE_DIVE_CONTENT if the title exists")
        print(
            "  the share must be UPDATE AUTOMATIC (viewers then lag the Flights by about a "
            "minute); org-wide viewing is a separate owner step (docs/dive.md)"
        )
        return 0
    if not args.expect_user:
        raise SystemExit("--apply needs --expect-user")
    import duckdb

    with duckdb.connect("md:", config={"motherduck_token": token()}) as con:
        ran, statements, result = deploy(
            con,
            share=args.share,
            title=args.title,
            expect_user=args.expect_user,
            database=args.database,
            content=content,
            flights=flights,
        )
    print(f"ran {len(ran)} DDL statements; {statements[0].split('(')[0]}: {result}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
