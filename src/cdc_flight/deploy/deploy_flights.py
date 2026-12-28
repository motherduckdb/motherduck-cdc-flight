"""Create or update all of a source's Flights from one source file (docs/flights.md, "Deploy
a source's Flights").

usage: uv run python scripts/deploy_flights.py <source.toml> [--adopt] [--disable-ingest]
       [--apply --expect <digest>]

Without --apply it only prints the plan: each Flight is `create`, `update: <fields>`,
`unchanged`, `opted out` or `REFUSE: <why>`, and the plan's digest. With --apply --expect
<digest> it recomputes the plan, whose digest must equal the approved one, creates and updates the Flights in dependency order (apply before
ingest, backfill and compact before the action Flights, which bake their ids), then reads
every Flight back. After a clean read-back it saves the source file's text as a revision in
`cdc_deploy.deploy_files` (deploy_store), then replaces the source's rows in
`cdc_ops.flights` (each Flight's id); it creates neither database. A second run plans
`unchanged` for all. run() does all of it in process and prints nothing (main() prints its
Report), for a caller that holds the file's text (load_source_text) and its own connection.

- MotherDuck SQL functions (MD_CREATE_FLIGHT, MD_UPDATE_FLIGHT, MD_GET_FLIGHT, ...) over a
  `md:` connection with the token from the environment (motherduck_token). The token, DSNs
  and secret values are never read into output: secrets are checked by name only.
- It refuses unless md_user_info()'s organization is the file's `org`.
- Owner-only: it never grants, never deletes a Flight, never runs one, and refuses a Flight
  that has grantees or that someone else owns. A same-named Flight that isn't this
  source's package stub of that command is refused unless --adopt.
- The ingest schedule is set only when `[ingest] enabled = true`; an existing schedule is
  cleared only with --disable-ingest.
- Every Flight is a package stub pinned to `package` (build_flight.py --package): a merged
  commit (installed from GitHub) or a PyPI release X.Y.Z (installed from PyPI; the checkout
  is its tag vX.Y.Z). Either way the checkout must be clean at that commit. The install is
  anonymous unless `[secrets] package` names the Flights secret of a read-only GitHub
  token (a private copy of the repository; never with a release).

The source file (TOML) holds names, never secrets; docs/deploy_flights.example.toml shows
every key. Its top-level `source_database_type` (absent: postgres) is the source's database
type: it sets the connection section and the source's Flights, and it never changes once the
Flights are deployed.
"""

import argparse
import ast
import dataclasses
import datetime
import difflib
import hashlib
import importlib
import json
import math
import os
import re
import sys
import tomllib
from pathlib import Path

from cdc_flight import alert_rules, delete_source_flight
from cdc_flight.core import kinds
from cdc_flight.core.apply import deletes_mode, drop_mode
from cdc_flight.core.apply import schema_policy as policy
from cdc_flight.core.backfill import concurrency as slots
from cdc_flight.core.ops import ops_cleanup
from cdc_flight.core.runtime import flight_schedules, run_logs
from cdc_flight.core.runtime.chain import FLIGHT_CONFIG
from cdc_flight.core.runtime.config import DEFAULT_DATABASE, identifier
from cdc_flight.deploy import baked_changes, build_flight, deploy_store, manifest, origin
from cdc_flight.ops_schema import ALERT_SETTINGS, FLIGHTS
from cdc_flight.sources.postgres import ssh_tunnel

# Creation order: a Flight's dependencies come first (the action Flights bake backfill's and
# compact's ids into their OWNER; apply bakes backfill's and table-membership's into its config,
# and ingest apply's).
ORDER = (
    "preflight",
    "backfill",
    "compact",
    "table-action",
    "table-membership",
    "apply",
    "ingest",
    "quarantine",
    "epoch",
    "delete-source",
)
# PostgreSQL's deploy spec (core.deploy_spec), from the registry. A source's own spec is
# Source.spec, chosen by its source_database_type.
SPEC = kinds.get(kinds.POSTGRES).deploy()
DESTRUCTIVE = SPEC.destructive
# The deploy file's source database type key: absent means postgres. It's spelled differently from
# the internal name (protocol_v2.source_kind, core.kinds) on purpose: it's the owner-facing name.
KIND_KEY = "source_database_type"
# Owner-facing strings (the deploy-by-kind design, frozen: the user approved them on 2026-12-06).
# None names the internal "source_kind" (tests/test_deploy_kind.py checks every one).
UNSUPPORTED_TYPE = (
    "source_database_type: unsupported source database type {value!r}; this build supports: {known}"
)
TYPE_NOT_STRING = 'source_database_type must be a string, such as "postgres"'
NEEDS_TYPE = '[{section}] needs source_database_type = "{kind}"'
SECTION_OF_OTHER = (
    '[{section}] is for {label} sources, but this file\'s source_database_type is "{kind}": move '
    "the connection settings to [{own}]"
)
KEY_OF_OTHER = (
    '{key} is a {label} setting, but this file\'s source_database_type is "{kind}": set [{own}] '
    "ca or ca_file instead"
)
FLIGHT_OF_OTHER = "[flights.{command}]: {command} isn't a Flight for {label} sources"
RULE_OF_OTHER = "[alerts.{rule}]: {rule} isn't an alert rule for {label} sources"
KIND_CHANGED = (
    'this source\'s Flights were deployed for source_database_type "{deployed}", but the file says '
    '"{new}": a source\'s database type never changes. To switch, deploy it under a new source '
    "id; delete-source removes the old one."
)
STORE_KIND_CHANGED = (
    'refused: source {source}\'s store holds a "{stored}" source, but the file says '
    'source_database_type "{new}": a source\'s database type never changes; nothing was changed'
)
STORE_KIND_UNREADABLE = (
    "refused: couldn't read the database type of source {source}'s store ({error}); retry"
)
HEADER_TYPE = ", source database type {kind}"
# The deploy file in MotherDuck (deploy_store). Owner-facing, approved by the user on
# 2026-12-10: every name says what kind of object it is, and each line says what the --apply does.
CREDENTIAL_LINE = (
    "line {n} looks like a credential (comments too): a copy of the deploy file is saved in the "
    "MotherDuck table cdc_deploy.deploy_files, so the file must hold secret names only, never "
    "values"
)
# The plan's deploy-file lines (outside the digest): this file against the latest revision.
SAVED_BY = "saved in the table cdc_deploy.deploy_files by the --apply of {date}, by {user}"
DEPLOY_FILE_NO_DATABASE = (
    "deploy file: the MotherDuck database cdc_deploy doesn't exist, so this --apply won't save a "
    "copy of the deploy file. Create the database first (docs/setup-manual.md, step 7)."
)
DEPLOY_FILE_FIRST = (
    "deploy file: this --apply saves the deploy file as revision 1 of source {source}'s deploy "
    "file, in the table cdc_deploy.deploy_files."
)
DEPLOY_FILE_SAME = (
    "deploy file: identical to revision {n} of source {source}'s deploy file (" + SAVED_BY + "); "
    "this --apply saves no new revision."
)
DEPLOY_FILE_DIFFERS = (
    "deploy file: differs in {lines} from revision {n} of source {source}'s deploy file ("
    + SAVED_BY
    + "); this --apply saves it as revision {next}."
)
DEPLOY_FILE_CA_DIFFERS = (
    "deploy file: the same lines as revision {n} of source {source}'s deploy file, but the CA "
    "certificate file {path} it names has changed (" + SAVED_BY + "); this --apply saves it as "
    "revision {next}."
)
# {name}: the ingest Flight's name (cdc-<source>-ingest unless [flights.ingest] name sets one).
LIVE_SCHEDULE_CHANGED = (
    "the ingest Flight {name} runs on schedule {live}, but revision {n} of the deploy file set "
    "{applied}: the schedule was changed outside the deploy file (for example in the MotherDuck "
    "UI). This --apply sets it back to {applied}; to keep {live}, set [ingest] schedule in the "
    "deploy file."
)
DEPLOY_FILE_UNREADABLE = (
    "deploy file: couldn't read the table cdc_deploy.deploy_files ({error}), so this plan can't "
    "compare the deploy file with its saved revisions."
)
INGEST_SCHEDULE = "*/3 * * * *"
# [ingest] schedule: the bounds on the gap between ingest runs, in minutes. Faster, runs overlap
# (the lease makes the later one busy, still billed); slower, the source keeps its WAL (or
# binlog) between runs that long.
INGEST_GAP_MIN, INGEST_GAP_MAX = 2, 60
INGEST_SCHEDULE_FLIGHTS_KEY = (
    "[flights.ingest] schedule: the ingest schedule is [ingest] schedule (used while [ingest] "
    "enabled = true)"
)
INGEST_SCHEDULE_CRON = 'ingest.schedule must be a 5-field cron, such as "*/3 * * * *"'
INGEST_SCHEDULE_FAST = (
    "ingest.schedule runs ingest more often than every 2 minutes: runs would overlap and each is "
    "billed"
)
INGEST_SCHEDULE_SLOW = (
    "ingest.schedule leaves more than 60 minutes between runs: the source keeps its WAL (or "
    "binlog) that long; use a shorter interval"
)


@dataclasses.dataclass(frozen=True)
class Defaults:
    schedule: str | None
    max_runtime_sec: int
    instance: str | None  # None: MotherDuck's default size (never sent or compared)


# The setup table (docs/setup-manual.md, step 5): one place, read by the tests too.
# delete-source's floor: its lease wait, turning off its Flights' schedules and the cdc_ops
# cleanup must fit before its audit row is written (docs/operations.md, the delete-source Flight).
DELETE_SOURCE_MIN_RUNTIME = 300

DEFAULTS = {
    "preflight": Defaults(None, 600, None),
    "ingest": Defaults(None, 900, "F16"),  # [ingest] schedule (INGEST_SCHEDULE) only when enabled
    "apply": Defaults("*/10 * * * *", 900, "F16"),
    "backfill": Defaults(None, 1800, None),
    "compact": Defaults("0 3 * * *", 900, None),
    "table-action": Defaults(None, 300, None),
    "table-membership": Defaults(None, 300, None),
    "quarantine": Defaults(None, 300, None),
    "epoch": Defaults(None, 600, None),
    "delete-source": Defaults(None, 600, None),
}
INSTANCES = ("F4", "F16", "F32")
CRON = re.compile(r"(\S+\s+){4}\S+")
# Values that look like a credential: the file holds names only.
# A private key pasted into the file: PEM text, or the base64 the secret holds (of
# "-----BEGIN" and of an OpenSSH key's "openssh-key-v1" header).
PRIVATE_KEY_MARKS = ("PRIVATE KEY", "LS0tLS1CRUdJTi", "b3BlbnNzaC1rZXktdjE")
SECRET_LIKE = re.compile(r"password\s*=|postgres(ql)?://|://[^/\s]*@", re.I)
# Case-sensitive shapes: a JWT (three dotted base64url parts), an AWS access key id, and any
# run of 64+ token characters (PostgreSQL identifiers stop at 63).
TOKEN_LIKE = re.compile(
    r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.|\bAKIA[0-9A-Z]{16}\b|[A-Za-z0-9_-]{64,}"
)


# A run of separator characters only, as in a comment ruler: removed before the raw scan.
RULER = re.compile(r"[-_=#*~]{8,}")


class SourceError(ValueError):
    """The source file is invalid: raised before any network call."""


@dataclasses.dataclass(frozen=True)
class FlightSettings:
    name: str
    schedule: str | None
    max_runtime_sec: int
    instance: str | None


@dataclasses.dataclass(frozen=True)
class Source:
    org: str
    source: str
    package: str
    pg_ca: str | None
    pg_secret: str
    pg_key: str
    membership_secret: str  # "" = the [postgres] secret (one role)
    membership_key: str
    package_secret: str  # "" = an anonymous install (no token)
    publication: str
    heartbeat: str
    slot: str
    tables: tuple
    # Replica capture: "self" (a primary) or "external" (a standby; the DBA's job on the
    # primary writes the heartbeat). Passed to the Flights only when external.
    heartbeat_writer: str
    heartbeat_interval_seconds: int  # 0 = unset (the Flights' default, 60)
    create_objects: bool
    ingest_enabled: bool
    destructive: bool
    flights: dict  # command -> FlightSettings
    # [apply] dropped_columns: what apply does with a column dropped at the source (retire,
    # the default, or remove; drop_mode.py), baked into the apply and table-action stubs.
    dropped_columns: str | None = None
    # [apply] deletes: what a source delete does to the mirror row (hard, the default, or
    # soft; deletes_mode.py), baked into the apply, backfill and table-action stubs.
    deletes: str | None = None
    # [apply] type_widening and table_renames: what apply does with a type widening the mirror
    # can take in place (in_place, the default, or hold) and a table renamed at the source
    # (follow, the default, or hold); schema_policy.py, baked into the apply and table-action
    # stubs.
    type_widening: str | None = None
    table_renames: str | None = None
    # [backfill] concurrency: how many tables the backfill queue rebuilds at once (1 to 4,
    # default 2; core/backfill/concurrency.py), baked into the backfill stub.
    concurrency: int | None = None  # None: not stated, so the pinned release's default
    # [alerts]: (rule, threshold, enabled, muted_until) rows for cdc_ops.alert_settings; rule
    # '*' carries a source-wide muted_until. Not a Flight setting: no plan or stub changes.
    alerts: tuple = ()
    # The notifier Flight's id (cdc_ops.flights, source '*', command 'notify'), read at
    # plan time: ingest, apply, backfill (config) and epoch (OWNER) start it at once on a
    # transition. "" when no notifier is deployed: no kicks, the notifier's schedule only.
    notify_flight: str = ""
    # [logs]: each run's structured log lines in cdc_ops.run_logs (run_logs.py), kept
    # logs_days days. On by default; baked into every stub, never a Flight config key.
    logs_enabled: bool = True
    logs_days: int | None = None
    # [ssh]: an SSH tunnel through a bastion (ssh_tunnel.SETTINGS), baked into the PostgreSQL
    # commands' stubs with the `[ssh]` extra in their requirements; None = direct.
    ssh: dict | None = None
    # pg_ca_file: a CA file's normalized PEM (pg_ca.check_file), read from the path the file
    # names, baked into the PostgreSQL commands in place of pg_ca; None = none. The deploy
    # file holds the path only.
    pg_ca_file: str | None = None
    # [ingest] schedule: ingest's cron while [ingest] enabled = true (ingest_schedule()).
    ingest_schedule: str = INGEST_SCHEDULE
    # The source database type (core.kinds' name; the deploy file's source_database_type), and
    # its spec's validated section fields (for a type other than postgres, whose are the fields above).
    kind: str = kinds.POSTGRES
    settings: dict = dataclasses.field(default_factory=dict)
    # The file as written (comments and layout kept) and its CA files' normalized PEMs by the
    # relative path it names them with: what the apply stores in cdc_deploy (deploy_store).
    text: str = dataclasses.field(default="", compare=False, repr=False)
    ca_files: dict = dataclasses.field(default_factory=dict, compare=False, repr=False)

    @property
    def spec(self):
        return kinds.get(self.kind).deploy()

    @property
    def baked_logs_days(self):
        """What the stubs bake: the retention, or None (logs off)."""
        if not self.logs_enabled:
            return None
        if self.logs_days is not None:
            return self.logs_days
        release = manifest.facts(self.package)
        return bake_default(release, "logs_days", run_logs.DEFAULT_DAYS)

    @property
    def dsn_env(self):
        return f"{self.pg_secret}_{self.pg_key}"

    def secret_for(self, command):
        """The source secret a command reads (the kind's spec: PostgreSQL's table-membership
        may have its own read-only role)."""
        return self.spec.secret_for(self, command)

    def dsn_env_for(self, command):
        return self.spec.dsn_env_for(self, command)

    def commands(self):
        """The Flights this source deploys: the pinned release's commands for its type, less
        the destructive ones when [destructive] enabled = false. Inspection lists them too, for
        any pin, so this never refuses: without the release's manifest it names this code's
        commands (what to look for). Rendering one (desired) still refuses."""
        try:
            release = manifest.facts(self.package)
        except manifest.UnknownRelease:
            allowed, destructive = kinds.get(self.kind).commands, self.spec.destructive
            listed = [c for c in ORDER if c in allowed]
        else:
            listed, destructive = kind_commands(release, self.kind), release["destructive"]
        return [c for c in listed if self.destructive or c not in destructive]


def _of_kind(release, key, kind, running):
    found = release[key].get(kind)
    if found is None and release.get("running"):
        return running()  # a type the manifests don't record: this code's
    if found is None:
        raise SystemExit(
            f"refused: release {release['version']} doesn't deploy {kind} sources; pin a release that does"
        )
    return found


def kind_commands(release, kind):
    """The release's Flight commands for a source type, in deploy order."""
    allowed = _of_kind(release, "kinds", kind, lambda: kinds.get(kind).commands)
    return [c for c in release["order"] if c in allowed]


SCHEMA = {
    "": {
        "org",
        "source",
        "package",
        KIND_KEY,
        "secrets",
        "preflight",
        "ingest",
        "destructive",
        "apply",
        "backfill",
        "flights",
        "alerts",
        "logs",
        "ssh",
    },  # fmt: skip
    "secrets": {"package"},
    "preflight": {"tables", "create_objects"},
    "ingest": {"enabled", "schedule"},
    "destructive": {"enabled"},
    "apply": {"dropped_columns", "deletes", "type_widening", "table_renames"},
    "backfill": {"concurrency"},
    "logs": {"enabled", "days"},
    "ssh": {"host", "port", "user", "host_key", "secret"},
    "flight": {"name", "schedule", "max_runtime_sec", "instance"},
    # [alerts]: muted_until for every rule, or [alerts.<rule>] (alert_rules.RULES).
    "alert": {"threshold", "enabled", "muted_until"},
}


def _keys(table, allowed, where):
    if not isinstance(table, dict):
        raise SourceError(f"{where or 'the file'} must be a table")
    unknown = set(table) - allowed
    if unknown:
        raise SourceError(f"unknown key(s) in {where or 'the file'}: {sorted(unknown)}")


def _no_secret(value, where):
    for text in value if isinstance(value, list) else [value]:
        if isinstance(text, str) and (SECRET_LIKE.search(text) or TOKEN_LIKE.search(text)):
            raise SourceError(f"{where} looks like a credential: the file holds names only")


def source_kind(raw):
    """The file's source database type (core.kinds.Kind): absent means postgres. Refused before
    anything else is read when it isn't a string or this build can't deploy it."""
    value = raw.get(KIND_KEY, kinds.POSTGRES)
    if not isinstance(value, str):
        raise SourceError(TYPE_NOT_STRING)
    deployable = sorted(name for name, k in kinds.KINDS.items() if k.deploy is not None)
    if value not in deployable:
        raise SourceError(UNSUPPORTED_TYPE.format(value=value, known=", ".join(deployable)))
    return kinds.KINDS[value]


def other_kind_keys(raw, kind):
    """Refuse another type's section or top-level key with a message that says what to change,
    before the generic unknown-key check."""
    spec = kind.deploy()
    for other in kinds.KINDS.values():
        if other.name == kind.name or other.deploy is None:
            continue
        theirs = other.deploy()
        if other.section in raw:
            if kind.name == kinds.POSTGRES:
                raise SourceError(NEEDS_TYPE.format(section=other.section, kind=other.name))
            raise SourceError(
                SECTION_OF_OTHER.format(
                    section=other.section, label=other.label, kind=kind.name, own=kind.section
                )
            )
        for key in sorted(theirs.top_level_keys - spec.top_level_keys):
            if key in raw:
                raise SourceError(
                    KEY_OF_OTHER.format(
                        key=key, label=other.label, kind=kind.name, own=kind.section
                    )
                )


def load_source(path):
    """The validated source file at `path`, its CA files read relative to it. Pure: no
    network, no checkout reads."""
    path = Path(path)
    return load_source_text(path.read_text(), lambda rel: (path.parent / rel).read_text())


def scan_text(text, exempt=()):
    """Refuse a line of the raw file that looks like a credential, comments included (S1): the
    file is stored in MotherDuck as written. `exempt`: the parsed values the key walk allows
    (a host key, Flight names), removed from each line before the scan only where quoted as a
    TOML string, so a short name can't erase part of a token elsewhere on the line."""
    for n, line in enumerate(text.splitlines(), 1):
        for value in exempt:  # only the quoted value, as the key assigns it
            line = line.replace(f'"{value}"', '""').replace(f"'{value}'", "''")
        line = RULER.sub(" ", line)  # a comment's ruler (----) isn't a token
        if (
            SECRET_LIKE.search(line)
            or TOKEN_LIKE.search(line)
            or any(mark in line for mark in PRIVATE_KEY_MARKS)
        ):
            raise SourceError(CREDENTIAL_LINE.format(n=n))


def load_source_text(file_text, read_ca, *, for_check=False):
    """The validated source file from its text. `read_ca(relative path)` returns the text of a
    CA file the file names (raising OSError when it can't), or is a {relative path: PEM} dict
    (an exported revision's ca_files). Pure: no network.

    `for_check`: the Setup Flight's provisional file for its check, which may name no tables (the
    Preflight Flight's report mode then reports on the publication's tables). Only a caller's
    argument: no file key sets it, and load_source (the deploy CLI) never passes it, so a file
    that's deployed still needs its tables."""
    if isinstance(read_ca, dict):
        stored = read_ca

        def read_ca(rel):
            if rel not in stored:
                raise FileNotFoundError(2, "No such file or directory")
            return stored[rel]

    try:
        raw = tomllib.loads(file_text)
    except tomllib.TOMLDecodeError as exc:
        raise SourceError(f"not valid TOML: {exc}") from None
    ca_files = {}

    def read_ca_file(value, key):
        found = ca_file(value, read_ca, key)
        if found is not None:
            ca_files[value] = found[0]
        return found

    kind = source_kind(raw)
    spec = kind.deploy()
    other_kind_keys(raw, kind)
    _keys(raw, SCHEMA[""] | spec.top_level_keys | {kind.section}, "")
    _keys(raw.get(kind.section, {}), spec.section_keys, f"[{kind.section}]")
    sections = ("secrets", "preflight", "ingest", "destructive", "apply", "backfill", "logs", "ssh")
    for section in sections:
        _keys(raw.get(section, {}), SCHEMA[section], f"[{section}]")
    flights = raw.get("flights", {})
    if isinstance(flights, dict):
        for command in flights:
            if command in ORDER and command not in kind.commands:
                raise SourceError(FLIGHT_OF_OTHER.format(command=command, label=kind.label))
    _keys(flights, set(ORDER), "[flights]")
    for command, table in flights.items():
        _keys(table, SCHEMA["flight"], f"[flights.{command}]")

    def walk(value, where):
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, f"{where}.{k}" if where else k)
        elif isinstance(value, str) and any(mark in value for mark in PRIVATE_KEY_MARKS):
            raise SourceError(f"{where} looks like a private key: the file holds names only")
        elif where == "ssh.host_key":
            pass  # a public key (base64), checked by ssh_tunnel.check_settings below
        elif not re.fullmatch(r"flights\.[a-z-]+\.name", where):
            # Names have their own rule (letters, digits, '-', '_', '.').
            _no_secret(value, where)

    walk(raw, "")
    exempt = [raw["ssh"].get("host_key")] if isinstance(raw.get("ssh"), dict) else []
    exempt += [t.get("name") for t in flights.values() if isinstance(t, dict)]
    scan_text(file_text, [v for v in exempt if isinstance(v, str) and v])

    def text(value, where, default=None):
        if value is None:
            if default is None:
                raise SourceError(f"{where} is required")
            return default
        if not isinstance(value, str):
            raise SourceError(f"{where} must be a string")
        return value

    def flag(value, where, default):
        if value is None:
            return default
        if not isinstance(value, bool):
            raise SourceError(f"{where} must be true or false")
        return value

    def dropped_columns(value):
        if value is None:
            return None
        if value not in drop_mode.MODES:
            raise SourceError(f"apply.dropped_columns must be one of {', '.join(drop_mode.MODES)}")
        return value

    def deletes(value):
        if value is None:
            return None
        if value not in deletes_mode.MODES:
            raise SourceError(f"apply.deletes must be one of {', '.join(deletes_mode.MODES)}")
        return value

    def concurrency(value):
        if value is None:
            return None
        try:
            return slots.check(value)
        except ValueError as exc:
            raise SourceError(f"backfill.{exc}") from None

    def schema_policy(setting, value):
        if value is None:
            return None
        if value not in policy.MODES[setting]:
            raise SourceError(f"apply.{setting} must be one of {', '.join(policy.MODES[setting])}")
        return value

    def logs_days(value):
        if value is None:
            return None
        try:
            return run_logs.check(value)
        except ValueError:
            raise SourceError(
                f"logs.days must be a whole number of days from {run_logs.DAYS_MIN} "
                f"to {run_logs.DAYS_MAX}"
            ) from None

    try:
        source = identifier(text(raw.get("source"), "source"))
        org = text(raw.get("org"), "org")
        if not org.strip():
            raise SourceError("org is required")
        package = text(raw.get("package"), "package")
        if not (re.fullmatch(r"[0-9a-f]{40}", package) or build_flight.released(package)):
            raise SourceError(
                "package must be a full 40-hex commit SHA merged to main, or a PyPI release X.Y.Z"
            )
        pg_ca = raw.get("pg_ca") if "pg_ca" in spec.top_level_keys else None
        if pg_ca is not None:
            from cdc_flight.sources.postgres import ca as cas

            if pg_ca not in cas.CAS:
                raise SourceError(f"pg_ca: unknown CA {pg_ca!r}; known: {sorted(cas.CAS)}")
        pg_ca_file = (
            read_ca_file(raw.get("pg_ca_file"), "pg_ca_file")[0]
            if "pg_ca_file" in spec.top_level_keys and raw.get("pg_ca_file") is not None
            else None
        )
        if pg_ca is not None and pg_ca_file is not None:
            raise SourceError("pg_ca and pg_ca_file are exclusive: name one CA")
        fields = spec.validate(raw.get(kind.section, {}))
        if spec.ca_file_key and fields.get(spec.ca_file_key) is not None:
            fields["ca_pem"] = read_ca_file(
                fields[spec.ca_file_key], f"{kind.section}.{spec.ca_file_key}"
            )
        connect = fields.get("connect")
        if connect is not None and kind.name == kinds.POSTGRES:
            # The split form's sslmode: verify-full with a CA (pg_ca or pg_ca_file), which forces
            # it anyway; else the file's, default require.
            has_ca = pg_ca is not None or pg_ca_file is not None
            if has_ca and connect["sslmode"] not in (None, "verify-full"):
                from cdc_flight.sources.postgres.deploy_spec import SSLMODE_RULE

                raise SourceError(SSLMODE_RULE)
            fields["connect"] = dict(
                connect, sslmode="verify-full" if has_ca else (connect["sslmode"] or "require")
            )
        source_secrets = spec.secret_names(fields)
        package_secret = text(raw.get("secrets", {}).get("package"), "secrets.package", "")
        if package_secret:
            identifier(package_secret)
            if package_secret in source_secrets:
                raise SourceError(f"secrets.package must differ from the {kind.label} secrets")
            if build_flight.released(package):
                raise SourceError(
                    "secrets.package is for a private copy on GitHub; a PyPI release "
                    "installs anonymously"
                )
        ssh = raw.get("ssh")
        if ssh is not None:
            ssh = ssh_tunnel.check_settings(
                dict(
                    host=ssh.get("host"),
                    port=ssh.get("port", 22),
                    user=ssh.get("user"),
                    host_key=ssh.get("host_key"),
                    secret=ssh.get("secret"),
                )
            )
            if ssh["secret"] in source_secrets | {package_secret}:
                raise SourceError("ssh.secret must be its own Flights secret")
        pre = raw.get("preflight", {})
        tables = pre.get("tables", [])
        if (
            not isinstance(tables, list)
            or (not tables and not for_check)
            or not all(isinstance(t, str) and re.fullmatch(r"[^.\s]+\.[^.\s]+", t) for t in tables)
        ):
            raise SourceError("preflight.tables must be a non-empty list of schema.table")
    except ValueError as exc:
        raise SourceError(str(exc)) from None
    settings = {}
    try:
        release = manifest.facts(package)
    except manifest.UnknownRelease:
        release = None  # the version check refuses the pin, saying what to set
    for command in ORDER:
        of_release = release and release["commands"].get(command)
        d = Defaults(**of_release["defaults"]) if of_release else DEFAULTS[command]
        table = flights.get(command, {})
        name = text(table.get("name"), f"flights.{command}.name", f"cdc-{source}-{command}")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
            raise SourceError(f"flights.{command}.name: letters, digits, '-', '_', '.'")
        schedule = table.get("schedule", d.schedule)
        if command == "ingest" and "schedule" in table:
            raise SourceError(INGEST_SCHEDULE_FLIGHTS_KEY)
        if schedule == "":
            schedule = None
        if schedule is not None and (not isinstance(schedule, str) or not CRON.fullmatch(schedule)):
            raise SourceError(f"flights.{command}.schedule must be a 5-field cron")
        runtime = table.get("max_runtime_sec", d.max_runtime_sec)
        if not isinstance(runtime, int) or isinstance(runtime, bool) or not 60 <= runtime <= 86400:
            raise SourceError(f"flights.{command}.max_runtime_sec must be 60..86400")
        if command == "delete-source" and runtime < DELETE_SOURCE_MIN_RUNTIME:
            raise SourceError(
                f"flights.delete-source.max_runtime_sec must be at least "
                f"{DELETE_SOURCE_MIN_RUNTIME}: it waits up to {delete_source_flight.WAIT} s "
                f"for the ingest lease, turns off its Flights' schedules (up to "
                f"{flight_schedules.DEADLINE} s), then removes the source's cdc_ops rows (up to "
                f"{ops_cleanup.LARGE_SECONDS} s for the run logs) before its audit row is written"
            )
        instance = table.get("instance", d.instance)
        if instance is not None and instance not in INSTANCES:
            raise SourceError(f"flights.{command}.instance must be one of {INSTANCES}")
        settings[command] = FlightSettings(name, schedule, runtime, instance)
    names = [s.name for s in settings.values()]
    if len(set(names)) != len(names):
        raise SourceError("two Flights share a name")
    return Source(
        org=org,
        source=source,
        package=package,
        pg_ca=pg_ca,
        pg_secret=fields.get("pg_secret", ""),
        pg_key=fields.get("pg_key", ""),
        membership_secret=fields.get("membership_secret", ""),
        membership_key=fields.get("membership_key", ""),
        package_secret=package_secret,
        publication=fields.get("publication", ""),
        heartbeat=fields.get("heartbeat", ""),
        slot=fields.get("slot", ""),
        tables=tuple(tables),
        heartbeat_writer=fields.get("heartbeat_writer", "self"),
        heartbeat_interval_seconds=fields.get("heartbeat_interval_seconds", 0),
        create_objects=flag(pre.get("create_objects"), "preflight.create_objects", True),
        ingest_enabled=flag(raw.get("ingest", {}).get("enabled"), "ingest.enabled", False),
        ingest_schedule=ingest_schedule(raw.get("ingest", {}).get("schedule")),
        destructive=flag(raw.get("destructive", {}).get("enabled"), "destructive.enabled", True),
        dropped_columns=dropped_columns(raw.get("apply", {}).get("dropped_columns")),
        deletes=deletes(raw.get("apply", {}).get("deletes")),
        concurrency=concurrency(raw.get("backfill", {}).get("concurrency")),
        type_widening=schema_policy(
            policy.TYPE_WIDENING, raw.get("apply", {}).get("type_widening")
        ),
        table_renames=schema_policy(
            policy.TABLE_RENAMES, raw.get("apply", {}).get("table_renames")
        ),
        flights=settings,
        alerts=alert_settings(raw.get("alerts", {}), kind.name),
        ssh=ssh,
        pg_ca_file=pg_ca_file,
        logs_enabled=flag(raw.get("logs", {}).get("enabled"), "logs.enabled", True),
        logs_days=logs_days(raw.get("logs", {}).get("days")),
        kind=kind.name,
        settings=fields,
        text=file_text,
        ca_files=ca_files,
    )


def ca_file(value, read_ca, key="pg_ca_file"):
    """The CA file a deploy file names (`key`: pg_ca_file, or a type's DeploySpec.ca_file_key such
    as mysql.ca_file; a path relative to the deploy file, read by `read_ca`): (normalized PEM,
    its sha256) (core.tls.cas.check_file), or None. Read here, never kept in the parsed TOML,
    so the credential walk sees only the path."""
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise SourceError(f"{key} must be a path")
    from cdc_flight.core.tls import cas

    try:
        text = read_ca(value)
    except OSError as exc:
        raise SourceError(f"{key}: {exc.strerror}") from None
    try:
        pem, sha, _ = cas.check_file(text)
    except cas.CAError as exc:
        raise SourceError(f"{key}: {exc}") from None
    return pem, sha


def _muted_until(value, where):
    if value is None:
        return None
    if not isinstance(value, datetime.datetime) or value.tzinfo is None:
        raise SourceError(f"{where} must be a date-time with an offset (2026-12-01T06:00:00Z)")
    return value.astimezone(datetime.timezone.utc)


def alert_settings(raw, kind=None):
    """[alerts] as cdc_ops.alert_settings rows: (rule, threshold, enabled, muted_until). `kind`: the
    source's type, whose rules only it may set (alert_rules.RULE_KIND); None for the organization's
    defaults (deploy_notifier), which cover every type."""
    if not isinstance(raw, dict):
        raise SourceError("[alerts] must be a table")
    rows = []
    for key, value in raw.items():
        if key == "muted_until":
            rows.append(("*", None, True, _muted_until(value, "alerts.muted_until")))
            continue
        if key not in alert_rules.RULES:
            raise SourceError(
                f"unknown alert rule [alerts.{key}]: one of {sorted(alert_rules.RULES)}"
            )
        if kind is not None and not alert_rules.applies(key, kind):
            label = kinds.get(kind).label
            raise SourceError(RULE_OF_OTHER.format(rule=key, label=label))
        _keys(value, SCHEMA["alert"], f"[alerts.{key}]")
        threshold = value.get("threshold")
        if threshold is not None:
            if alert_rules.RULES[key][1] is None:
                raise SourceError(f"alerts.{key} has no threshold")
            unit = alert_rules.threshold_unit(key)
            # A fraction can't pass 1, nor a share of a budget 100 %: such a rule never fires.
            ceiling = (
                1
                if unit.startswith("fraction")
                else 100
                if unit.startswith("percent of")
                else math.inf
            )
            if (
                isinstance(threshold, bool)
                or not isinstance(threshold, (int, float))
                or not math.isfinite(threshold)
                or not 0 <= threshold <= ceiling
            ):
                raise SourceError(
                    f"alerts.{key}.threshold must be a finite number "
                    + (">= 0" if ceiling == math.inf else f"from 0 to {ceiling:g}")
                    + f" ({unit})"
                )
            if unit == "runs" and threshold != int(threshold):
                raise SourceError(f"alerts.{key}.threshold must be a whole number of runs")
            threshold = float(threshold)
        enabled = value.get("enabled", True)
        if not isinstance(enabled, bool):
            raise SourceError(f"alerts.{key}.enabled must be true or false")
        rows.append(
            (
                key,
                threshold,
                enabled,
                _muted_until(value.get("muted_until"), f"alerts.{key}.muted_until"),
            )
        )
    return tuple(sorted(rows, key=lambda r: r[0]))


def _cron_field(field, low, high):
    """The values a cron field matches (*, a, a-b, */n, a-b/n, lists), or None if unparsed."""
    values = set()
    for part in field.split(","):
        base, _, step = part.partition("/")
        if base == "*":
            start, end = low, high
        elif re.fullmatch(r"\d+-\d+", base):
            start, end = map(int, base.split("-"))
        elif re.fullmatch(r"\d+", base):
            start = end = int(base)
            if step:
                end = high
        else:
            return None
        if not (low <= start <= end <= high) or (step and not step.isdigit()) or step == "0":
            return None
        values.update(range(start, end + 1, int(step or 1)))
    return values


def cron_interval(cron):
    """The longest wait in seconds between a cron's runs over a day: its interval when they're
    evenly spaced, else its largest gap, so alerting judges an absence against the longest
    legitimate wait from the first run (MotherDuck reads crons in UTC; a UTC day has no DST gaps).
    None for a day-of-month, month or weekday field (alerting infers it from the runs), or an
    unparsed cron."""
    if cron is None:
        return None
    fields = cron.split()
    if len(fields) != 5 or fields[2:] != ["*", "*", "*"]:
        return None
    gaps = cron_gaps(cron)
    return None if gaps is None else gaps[1] * 60


def cron_gaps(cron):
    """(smallest, largest) minutes between a cron's runs over a UTC day, or None when its minute
    or hour field isn't parsed. A day-of-month, month or weekday field leaves days without runs:
    its largest gap is a day or more (1440)."""
    fields = cron.split()
    if len(fields) != 5:
        return None
    minutes, hours = _cron_field(fields[0], 0, 59), _cron_field(fields[1], 0, 23)
    if not minutes or not hours:
        return None
    times = sorted(h * 60 + m for h in hours for m in minutes)
    gaps = [b - a for a, b in zip(times, times[1:])] + [times[0] + 1440 - times[-1]]
    largest = max(gaps) if fields[2:] == ["*", "*", "*"] else max(max(gaps), 1440)
    return min(gaps), largest


def ingest_schedule(value):
    """[ingest] schedule: a 5-field cron whose runs are INGEST_GAP_MIN to INGEST_GAP_MAX minutes
    apart (an irregular cron by its largest gap), or the default INGEST_SCHEDULE when absent."""
    if value is None:
        return INGEST_SCHEDULE
    if not isinstance(value, str) or not CRON.fullmatch(value.strip()):
        raise SourceError(INGEST_SCHEDULE_CRON)
    value = " ".join(value.split())
    gaps = cron_gaps(value)
    if gaps is None:
        raise SourceError(INGEST_SCHEDULE_CRON)
    if gaps[0] < INGEST_GAP_MIN:
        raise SourceError(INGEST_SCHEDULE_FAST)
    if gaps[1] > INGEST_GAP_MAX:
        raise SourceError(INGEST_SCHEDULE_SLOW)
    return value


def schedule_of(src, command):
    """The deployed schedule of `command`, as cdc_ops.flights.schedule records it: its cron,
    or 'none' when unscheduled (ingest until [ingest] enabled; an action Flight). Ingest's cron is
    [ingest] schedule, the default INGEST_SCHEDULE."""
    if command == "ingest":
        return src.ingest_schedule if src.ingest_enabled else "none"
    return src.flights[command].schedule or "none"


# --- the desired Flights --------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class Desired:
    command: str
    name: str
    source_code: str
    requirements_txt: str
    config: dict
    secrets: tuple
    instance: str | None
    max_runtime_sec: int
    schedule: str | None
    chart: str
    pending: tuple = ()  # dependencies not created yet (plan mode): ids are placeholders


PLACEHOLDER = "00000000-0000-0000-0000-000000000000"


def config_values(src, command, ids, release=None):
    """The Flight's config: its declared template (every key, "" meaning the default) with
    the values this source sets. Action Flights take their settings in OWNER instead."""
    release = release or manifest.facts(src.package)
    keys = release["commands"][command]["config_keys"]
    # This code's order first (the manifest's list is sorted).
    own = [k for k in FLIGHT_CONFIG[command] if k in keys]
    values = dict.fromkeys(own + [k for k in keys if k not in own], "")
    if command in build_flight.ACTION_COMMANDS:
        return values
    sets = {"CDC_SOURCE_ID": src.source, **src.spec.config_values(src, command)}
    if command == "preflight":
        if src.tables:  # none only in the Setup Flight's provisional file: CDC_TABLES unset
            sets["CDC_TABLES"] = json.dumps(list(src.tables))
        if src.create_objects:
            sets["CDC_CREATE_OBJECTS"] = "1"
    if command == "ingest":
        sets["CDC_APPLY_FLIGHT_ID"] = ids.get("apply", PLACEHOLDER)
    if command == "apply":
        sets["CDC_BACKFILL_FLIGHT_ID"] = ids.get("backfill", PLACEHOLDER)
        sets["CDC_MEMBERSHIP_FLIGHT_ID"] = ids.get("table-membership", PLACEHOLDER)
    if src.notify_flight:
        sets["CDC_NOTIFY_FLIGHT_ID"] = src.notify_flight
    for key, value in sets.items():
        if key in values:
            values[key] = value
    return values


def owner_values(src, command, ids, release=None):
    """The OWNER settings an action Flight bakes in: only its Owner class's fields."""
    if command not in build_flight.ACTION_COMMANDS:
        return None
    module = importlib.import_module(f"cdc_flight.{build_flight.ACTION_COMMANDS[command]}")
    names = {f.name for f in dataclasses.fields(module.Owner)}
    release = release or manifest.facts(src.package)
    names &= set(release["commands"][command]["owner_fields"])
    candidates = dict(
        source_id=src.source,
        backfill_flight=ids.get("backfill", PLACEHOLDER),
        compact_flight=ids.get("compact", PLACEHOLDER),
        **src.spec.owner_values(src, command),
        notify_flight=src.notify_flight,
    )
    return {k: v for k, v in candidates.items() if k in names and v != ""}


def depends(command):
    """The Flights whose ids this one bakes in."""
    if command == "ingest":
        return ("apply",)
    if command == "apply":
        return ("backfill", "table-membership")
    if command not in build_flight.ACTION_COMMANDS:
        return ()
    module = importlib.import_module(f"cdc_flight.{build_flight.ACTION_COMMANDS[command]}")
    names = {f.name for f in dataclasses.fields(module.Owner)}
    return tuple(c for c in ("backfill", "compact") if f"{c}_flight" in names)


def desired(src, command, ids, version):
    """What the Flight should be, given the ids of the Flights it depends on."""
    release = manifest.facts(src.package)
    of_release = release["commands"][command]
    s = src.flights[command]
    spec = src.spec
    source_commands = _of_kind(release, "source_commands", src.kind, lambda: spec.source_commands)
    source_command = command in source_commands
    pg_ca = src.pg_ca if source_command else None
    pg_ca_file = src.pg_ca_file if source_command else None
    ssh = src.ssh if source_command else None
    token = src.package_secret or None
    code = build_flight.stub(
        command,
        src.package,
        version,
        owner_values(src, command, ids, release),
        pg_ca=pg_ca,
        token=token,
        dropped_columns=src.dropped_columns if "dropped_columns" in of_release["bake"] else None,
        deletes=src.deletes if "deletes" in of_release["bake"] else None,
        logs_days=src.baked_logs_days,
        ssh=ssh,
        pg_ca_file=pg_ca_file,
        concurrency=src.concurrency if "concurrency" in of_release["bake"] else None,
        source_kind=src.kind if spec.bake_kind else None,
        kind_lines=spec.bake_lines(src, command) if spec.bake_lines else None,
        connect=spec.connect_for(src, command) if spec.connect_for else None,
        schema_policy={
            setting: mode
            for setting, mode in (
                (policy.TYPE_WIDENING, src.type_widening),
                (policy.TABLE_RENAMES, src.table_renames),
            )
            if mode is not None and setting in of_release["bake"]
        },
        release=release,
    )
    secrets = [token] if token else []
    if source_command:
        secrets.insert(0, src.secret_for(command))
    if ssh is not None:
        secrets.append(ssh["secret"])
    schedule = schedule_of(src, command)
    schedule = None if schedule == "none" else schedule
    return Desired(
        command=command,
        name=s.name,
        source_code=code,
        requirements_txt=build_flight.requirements(
            src.package,
            token=token,
            ssh=ssh is not None,
            extra=release["extras"].get(src.kind, spec.extra),
        ),
        config=config_values(src, command, ids, release),
        secrets=tuple(sorted(secrets)),
        instance=s.instance,
        max_runtime_sec=s.max_runtime_sec,
        schedule=schedule,
        chart=manifest.flight_chart(release, command),
        pending=tuple(d for d in of_release["depends"] if d not in ids),
    )


# --- MotherDuck --------------------------------------------------------------------------


def _mapping(value):
    if value is None:
        return {}
    if isinstance(value, str):
        return json.loads(value) if value else {}
    if isinstance(value, list):  # a MAP as a list of {key, value}
        return {item["key"]: item["value"] for item in value}
    return dict(value)


class MD:
    """The MotherDuck SQL functions this script uses, over one md: connection."""

    LIMIT = 10000

    def __init__(self, con):
        self.con = con

    def _rows(self, sql, params=()):
        cur = self.con.execute(sql, list(params))
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row)) for row in cur.fetchall()]

    def user_info(self):
        row = self._rows("SELECT org_name, username FROM md_user_info()")[0]
        return row["org_name"], row["username"]

    def register(
        self, source, rows, package, version, user, alerts=(), database="cdc_ops", reuse=False
    ):
        """Replace `source`'s rows in `database`.main.flights with the read-back Flights
        (each row's `schedule` and `interval_s` too: registry_rows), and its
        alert_settings rows with `alerts` (Source.alerts), in one transaction, then
        snapshot it for share readers. 'written', or
        'skipped:no_database' when MotherDuck confirms the database doesn't exist (a
        deploy never creates it: docs/setup-manual.md, step 7). `user`: md_user_info()'s username,
        as audit.token_user records it."""
        from cdc_flight.core.apply.attach import attach_motherduck
        from cdc_flight.core.ops import ops
        from cdc_flight.core.runtime.config import quoted

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return "skipped:no_database"
        writer = ops.Ops(self.con, None, source, database)
        writer._schema({**FLIGHTS, **ALERT_SETTINGS})
        writer.execute("BEGIN TRANSACTION")
        try:
            # A schedule unchanged since the last deploy keeps its schedule_since (kept in
            # SQL: a TIMESTAMPTZ fetched into Python needs pytz).
            # The org-wide source '*' holds one row per org-wide Flight (the notifier's, the
            # Setup Flight's): a deploy there replaces only its own commands' rows.
            scope, scoped = "source_id = ?", [source]
            if source == "*":
                commands = sorted({row["command"] for row in rows})
                scope += f" AND command IN ({', '.join('?' * len(commands)) or 'NULL'})"
                scoped += commands
            writer.execute(
                "CREATE OR REPLACE TEMP TABLE cdc_deploy_prev AS SELECT command, schedule, "
                "schedule_since FROM {o}flights WHERE " + scope,
                scoped,
            )
            writer.execute("DELETE FROM {o}flights WHERE " + scope, scoped)
            for row in rows:
                writer.execute(
                    "INSERT INTO {o}flights (source_id, command, flight_id, flight_name, "
                    "flight_version, package, package_version, written_at, written_by, "
                    "schedule, interval_s, schedule_since, max_runtime_sec, logs_enabled, "
                    "logs_days) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp, ?, ?, ?, coalesce(("
                    "SELECT p.schedule_since FROM cdc_deploy_prev p WHERE p.command = ? "
                    "AND p.schedule = ?), current_timestamp), ?, ?, ?)",
                    [source, row["command"], row["id"], row["name"], row["version"],
                     package, version, user, row.get("schedule"), row.get("interval_s"),
                     row["command"], row.get("schedule"), row.get("max_runtime_sec"),
                     row.get("logs_enabled"), row.get("logs_days")],
                )  # fmt: skip
            if reuse:  # --reuse-deleted-source: approved in the plan, cleared with the registry
                writer.execute("DELETE FROM {o}deleted_sources WHERE source_id = ?", [source])
            writer.execute("DELETE FROM {o}alert_settings WHERE source_id = ?", [source])
            for rule, threshold, enabled, muted_until in alerts:
                writer.execute(
                    "INSERT INTO {o}alert_settings (source_id, rule, threshold, enabled, "
                    "muted_until, written_at, written_by) "
                    "VALUES (?, ?, ?, ?, ?, current_timestamp, ?)",
                    [source, rule, threshold, enabled, muted_until, user],
                )
            writer.execute("COMMIT")
        except BaseException:
            try:  # a failed COMMIT or a lost connection has no transaction left to roll back
                writer.execute("ROLLBACK")
            except Exception:
                pass
            raise  # the original error: its type is all the deploy reports
        try:
            self.con.execute(f"CREATE SNAPSHOT OF {quoted(database)}")
        except Exception:  # best effort: a share sees the rows at its next refresh
            pass
        return "written"

    def deploy_file(self, source):
        """('no_database', None), or ('ok', the source's latest stored revision or None):
        deploy_store, read only."""
        store = deploy_store.Store(self.con)
        if not store.attach():
            return "no_database", None
        return "ok", store.latest(source)

    def store_deploy_file(self, src, plan_digest, version, user):
        """Store the applied file as the source's next revision (deploy_store.Store.store),
        in its own transaction."""
        return deploy_store.Store(self.con).store(
            src.source, src.org, src.text, src.ca_files, plan_digest, src.package, version, user
        )

    def notify_flight_id(self, database="cdc_ops"):
        """The deployed notifier's Flight id (scripts/deploy_notifier.py), or "" when there
        is none or no cdc_ops. Read only."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return ""
        rows = (
            self._rows(
                f"SELECT flight_id FROM {quoted_name(database)}.main.flights "
                "WHERE source_id = '*' AND command = 'notify'"
            )
            if self._has_flights(database)
            else []
        )
        return rows[0]["flight_id"] if rows else ""

    def flight_registry(self, database="cdc_ops"):
        """The rows of `database`.main.flights as dicts (every column the table has); [] when
        MotherDuck confirms there is no database or table. A failed read raises. Read only."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database) or not self._has_flights(database):
            return []
        # Never the timestamps: DuckDB converts TIMESTAMPTZ with pytz, not installed.
        return self._rows(
            f"SELECT COLUMNS(lambda c: c NOT IN ('written_at', 'schedule_since')) "
            f"FROM {quoted_name(database)}.main.flights ORDER BY source_id, command"
        )

    def setup_sources(self, database="cdc_ops"):
        """The sources with a row in `database`.main.setup (those set up, or being set up,
        through the Setup Flight); [] when there is no database or table. A failed read
        raises. Read only."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return []
        if not self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = 'setup'",
            [database],
        ):
            return []
        rows = self._rows(
            f"SELECT source_id FROM {quoted_name(database)}.main.setup "
            "WHERE source_id <> '*' ORDER BY source_id"
        )
        return [r["source_id"] for r in rows]

    def _has_flights(self, database):
        return bool(self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = 'flights'",
            [database],
        ))  # fmt: skip

    def deleted_source(self, source, database="cdc_ops"):
        """Whether `source` is in `database`.main.deleted_sources (delete-source's tombstone).
        False when the database or the table doesn't exist; a failed read raises."""
        from cdc_flight.core.apply.attach import attach_motherduck
        from cdc_flight.core.runtime.config import quoted

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return False
        have = self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name=? AND schema_name='main' "
            "AND table_name='deleted_sources'",
            [database],
        )
        if not have:
            return False
        return bool(
            self._rows(
                f"SELECT 1 AS x FROM {quoted(database)}.main.deleted_sources WHERE source_id=?",
                [source],
            )
        )

    def ingest_deleting(self, source, database="cdc_ops"):
        """Whether `database`.main.ingest_status says `source` is being or was deleted. False
        when there is no database or table; a failed read raises. Read only."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return False
        if not self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = 'ingest_status'",
            [database],
        ):
            return False
        return bool(
            self._rows(
                f"SELECT 1 AS x FROM {quoted_name(database)}.main.ingest_status "
                "WHERE source_id = ? AND lifecycle = 'deleting_or_deleted'",
                [source],
            )
        )

    def alert_settings(self, source, database="cdc_ops"):
        """[(rule, threshold, enabled, muted_until as epoch seconds)] of `source`'s rows in
        `database`.main.alert_settings; [] when there is no database or table. A failed read
        raises. Read only."""
        from cdc_flight.core.apply.attach import attach_motherduck

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return []
        if not self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' "
            "AND table_name = 'alert_settings'",
            [database],
        ):
            return []
        rows = self._rows(
            "SELECT rule, threshold, enabled, epoch(muted_until) AS muted "
            f"FROM {quoted_name(database)}.main.alert_settings WHERE source_id = ?",
            [source],
        )
        return [(r["rule"], r["threshold"], r["enabled"], r["muted"]) for r in rows]

    def store_lifecycle(self, source, database=DEFAULT_DATABASE):
        """The source store's lifecycle (`deleting`, `deleted` or None), or "absent" when the
        database, the source's schema or its `source` table isn't in the catalog. Fails
        closed: any read error raises (the caller refuses)."""
        from cdc_flight.core.runtime.config import quoted

        listed = self._rows("SELECT 1 AS x FROM md_all_databases() WHERE alias=?", [database])
        if not listed:
            return "absent"
        self.con.execute(f"ATTACH IF NOT EXISTS 'md:{database}' AS {quoted(database)}")
        have = self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name='source'",
            [database, source],
        )
        if not have:
            return "absent"
        rows = self._rows(
            f"SELECT lifecycle FROM {quoted(database)}.{quoted(source)}.source WHERE id=1"
        )
        return rows[0]["lifecycle"] if rows else "absent"

    def store_kind(self, source, database=DEFAULT_DATABASE):
        """The source store's protocol_v2.source_kind (None meaning postgres), or "absent" when
        the database, the source's schema or its protocol_v2 table isn't in the catalog. Fails
        closed: any read error raises, and so does a protocol_v2 without its row (a broken store
        is never taken for no store); the caller refuses. Like store_lifecycle, it reads
        DEFAULT_DATABASE: keep the two in step if the store database ever becomes configurable."""
        from cdc_flight.core.runtime.config import quoted

        listed = self._rows("SELECT 1 AS x FROM md_all_databases() WHERE alias=?", [database])
        if not listed:
            return "absent"
        self.con.execute(f"ATTACH IF NOT EXISTS 'md:{database}' AS {quoted(database)}")
        have = self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name='protocol_v2'",
            [database, source],
        )
        if not have:
            return "absent"
        rows = self._rows(
            f"SELECT {kinds.SQL} AS kind FROM {quoted(database)}.{quoted(source)}.protocol_v2 p "
            "WHERE id=1"
        )
        if not rows:
            raise LookupError("the store's protocol_v2 has no row")
        return rows[0]["kind"]

    def release_levels(self, source, database=DEFAULT_DATABASE):
        """{command: (recorded release level or None, declared not deployed)} from the source's
        change log, or None when it has no releases table yet. Read only; a read error raises."""
        from cdc_flight.core.runtime.config import quoted

        if not self._rows("SELECT 1 AS x FROM md_all_databases() WHERE alias=?", [database]):
            return None
        self.con.execute(f"ATTACH IF NOT EXISTS 'md:{database}' AS {quoted(database)}")
        have = self._rows(
            "SELECT 1 AS x FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name='releases'",
            [database, source],
        )
        if not have:
            return None
        rows = self._rows(
            "SELECT command, keyless_guard AS level, not_deployed_by IS NOT NULL AS declared "
            f"FROM {quoted(database)}.{quoted(source)}.releases"
        )
        return {r["command"]: (r["level"], r["declared"]) for r in rows}

    def database_exists(self, database):
        """Whether MotherDuck lists `database`. Read only; a failed read raises."""
        return bool(self._rows("SELECT 1 AS x FROM md_all_databases() WHERE alias=?", [database]))

    def install_alerts_view(self, database="cdc_ops"):
        """Create or upgrade `database`.main.alerts (alert_view.install), then snapshot it
        for share readers. Never downgrades a newer view."""
        from cdc_flight import alert_view
        from cdc_flight.core.apply.attach import attach_motherduck
        from cdc_flight.core.runtime.config import quoted

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return "skipped:no_database"
        result = alert_view.install(self.con, database)
        if result in ("created", "replaced"):
            try:
                self.con.execute(f"CREATE SNAPSHOT OF {quoted(database)}")
            except Exception:  # best effort, as register's
                pass
        return result

    def record_releases(self, source, rows, release, database=DEFAULT_DATABASE, absent=()):
        """Record each deployed stamped command's release level in the source's change log
        (releases.record_deployed), in one transaction: 'written', or 'skipped:no_store'
        when the source has no change log yet (its first preflight creates it, and its
        Flights' runs record their levels)."""
        from cdc_flight.core.apply.attach import attach_motherduck
        from cdc_flight.core.ops import releases
        from cdc_flight.core.runtime.config import quoted

        # The level recorded is the deployed release's (`release`: its facts), never this
        # tool's. The recording code is this tool's own, never some other copy.
        # releases lives in a subpackage since the 0.4.0 refactor (core/ops): the module
        # imported (never an alias shim's file) must resolve inside this package, at any depth;
        # a path comparison, so a sibling like cdc_flight_old/ is outside.
        root = origin.HERE.parent.resolve()
        here = Path(releases.__file__).resolve()
        if not here.is_relative_to(root):
            raise RuntimeError(f"cdc_flight is imported from {here}, not {root}")

        store = self._rows("SELECT current_database() AS name")[0]["name"]
        if not attach_motherduck(self.con, store, database):
            return "skipped:no_store"
        exists = self.con.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE database_name=? AND schema_name=? "
            "AND table_name='releases'",
            [database, source],
        ).fetchone()[0]
        if not exists:
            return "skipped:no_store"
        prefix = f"{quoted(database)}.{quoted(source)}."

        def execute(sql, params):
            return self.con.execute(sql.replace("{s}", prefix), params)

        self.con.execute("BEGIN TRANSACTION")
        try:
            for row in rows:
                command = row["command"]
                if command in release["log_readers"]:
                    releases.record_deployed(
                        execute, command, row["id"], release["levels"][command]
                    )
            # A log reader this source opted out of ([destructive]): declared not
            # deployed, so the format-3 cutover's gate needn't wait for its Flight.
            for command in absent:
                releases.declare_absent(execute, command, "deploy")
            self.con.execute("COMMIT")
        except BaseException:
            try:
                self.con.execute("ROLLBACK")
            except Exception:
                pass
            raise
        return "written"

    def flights(self, owner_only):
        """Every visible Flight, in one page: MD_LIST_FLIGHTS has no stated order, so OFFSET
        paging could skip a row (and a skipped Flight would be created twice)."""
        rows = self._rows(
            "SELECT flight_id::VARCHAR AS flight_id, flight_name, owner_name FROM MD_LIST_FLIGHTS("
            '"LIMIT" := ?, "OFFSET" := 0, owner_only := ?)',
            [self.LIMIT, owner_only],
        )
        if len(rows) >= self.LIMIT or len({r["flight_id"] for r in rows}) != len(rows):
            raise SystemExit(f"refused: can't list every Flight in one page of {self.LIMIT}")
        return rows

    def state(self, flight_id):
        """(summary, current version) of a Flight."""
        # Named columns, never the timestamps: DuckDB converts TIMESTAMPTZ with pytz,
        # which this project doesn't install.
        f = self._rows(
            "SELECT flight_name, current_version, schedule_cron, schedule_status::VARCHAR AS "
            "schedule_status, status::VARCHAR AS status, owner_name "
            "FROM MD_GET_FLIGHT(flight_id := ?::UUID)",
            [flight_id],
        )[0]
        v = self._rows(
            "SELECT source_code, requirements_txt, config, flight_secret_names, instance_type, "
            "max_runtime_sec, metadata, access_token_name FROM MD_GET_FLIGHT_VERSION("
            "flight_id := ?::UUID, version_number := ?::UINTEGER)",
            [flight_id, int(f["current_version"])],
        )[0]
        return f, v

    def runs(self, flight_id):
        """Every run of a Flight as {run_number, status, flight_version}: all pages, since an
        old run that hasn't ended can be behind newer ones."""
        found, offset = {}, 0
        while True:
            page = self._rows(
                "SELECT run_number, status::VARCHAR AS status, flight_version "
                'FROM MD_LIST_FLIGHT_RUNS(flight_id := ?::UUID, "limit" := 500, "offset" := ?)',
                [flight_id, offset],
            )
            if not page:  # not a short page: the service may cap "limit" lower
                return list(found.values())
            found.update({row["run_number"]: row for row in page})
            offset += len(page)

    def grantees(self, flight_id):
        return self._rows(
            "SELECT count(*) AS n FROM MD_LIST_FLIGHT_GRANTEES(?::UUID)", [flight_id]
        )[0]["n"]

    def secret_names(self):
        return {
            r["name"]
            for r in self._rows("SELECT name FROM duckdb_secrets() WHERE type = 'flights'")
        }

    def create(self, d):
        args = [
            ("name", "?", d.name),
            ("source_code", "?", d.source_code),
            ("requirements_txt", "?", d.requirements_txt),
            ("config", "?::MAP(VARCHAR, VARCHAR)", d.config),
            ("flight_secret_names", "?::VARCHAR[]", list(d.secrets)),
            ("metadata", "MAP {'chart': ?}", d.chart),
            ("max_runtime_sec", "?::UINTEGER", d.max_runtime_sec),
        ]
        if d.instance:
            args.append(("instance_type", "?", d.instance))
        if d.schedule:
            args.append(("schedule_cron", "?", d.schedule))
        sql = ", ".join(f"{k} := {p}" for k, p, _ in args)
        self._rows(
            f"SELECT flight_id::VARCHAR AS flight_id FROM MD_CREATE_FLIGHT({sql})",
            [v for _, _, v in args],
        )

    def update(self, flight_id, d, fields):
        """MD_UPDATE_FLIGHT with only `fields` (PATCH); source always with its chart."""
        cols = {
            "source_code": ("source_code", "?", d.source_code),
            "requirements_txt": ("requirements_txt", "?", d.requirements_txt),
            "config": ("config", "?::MAP(VARCHAR, VARCHAR)", d.config),
            "secrets": ("flight_secret_names", "?::VARCHAR[]", list(d.secrets)),
            "instance": ("instance_type", "?", d.instance),
            "max_runtime_sec": ("max_runtime_sec", "?::UINTEGER", d.max_runtime_sec),
            "schedule": ("schedule_cron", "?", d.schedule or ""),
            "chart": ("metadata", "MAP {'chart': ?}", d.chart),
        }
        wanted = set(fields) | ({"chart"} if "source_code" in fields else set())
        args = [("flight_id", "?::UUID", flight_id)] + [cols[f] for f in sorted(wanted)]
        sql = ", ".join(f"{k} := {p}" for k, p, _ in args)
        self._rows(
            f"SELECT flight_id::VARCHAR AS flight_id FROM MD_UPDATE_FLIGHT({sql})",
            [v for _, _, v in args],
        )


# --- plan ------------------------------------------------------------------------------


def observed(summary, version):
    """A Flight's current values, in Desired's terms."""
    metadata = _mapping(version.get("metadata"))
    return dict(
        source_code=version.get("source_code") or "",
        requirements_txt=version.get("requirements_txt") or "",
        config={k: str(v) for k, v in _mapping(version.get("config")).items()},
        secrets=tuple(sorted(version.get("flight_secret_names") or ())),
        instance=version.get("instance_type"),
        max_runtime_sec=int(version.get("max_runtime_sec") or 0),
        # MD_UPDATE_FLIGHT(schedule_cron := '') disables a schedule but keeps its cron
        # (live test, 2026-11-14): only an ACTIVE schedule counts as one.
        schedule=(summary.get("schedule_cron") or None)
        if str(summary.get("schedule_status")) == "ACTIVE"
        else None,
        chart=metadata.get("chart"),
    )


def differences(d, now):
    """The fields to update, in a fixed order."""
    out = []
    for field in (
        "source_code",
        "requirements_txt",
        "config",
        "secrets",
        "max_runtime_sec",
        "chart",
    ):
        if getattr(d, field) != now[field]:
            out.append(field)
    if d.instance is not None and d.instance != now["instance"]:
        out.append("instance")
    if d.schedule != now["schedule"]:
        out.append("schedule")
    return out


def foreign(src, command, now):
    """Why even --adopt must not take this Flight: a stub of another command, or another
    source's (its CDC_SOURCE_ID config or OWNER source_id). None if adoptable."""
    code = now["source_code"]
    stub = re.search(r"^COMMAND = '([a-z-]+)'$", code, re.M)
    if code.startswith("# cdc_flight Flight stub.") and stub and stub.group(1) != command:
        return f"it is a {stub.group(1)} stub"
    source = now["config"].get("CDC_SOURCE_ID", "")
    if source and source != src.source:
        return f"it belongs to source {source!r}"
    owner = re.search(r"^OWNER = (.+)$", code, re.M)
    if owner:
        try:
            values = json.loads(ast.literal_eval(owner.group(1)))
        except (ValueError, SyntaxError):
            return "its OWNER can't be read"
        if isinstance(values, dict) and values.get("source_id", src.source) != src.source:
            return f"it belongs to source {values['source_id']!r}"
    return None


def secret_change(src, command, now, d):
    """Why table-membership must not be re-pointed: its PostgreSQL secret differs from the
    file's. A hardened Flight (the read-only role's secret) is never moved to the
    replication secret by a run, with or without --adopt, nor the other way round: the
    file must name the secret the Flight already uses. PostgreSQL's only: no other type has a
    membership role."""
    if command != "table-membership" or src.kind != kinds.POSTGRES:
        return None
    # The token's secret isn't a PostgreSQL secret. Anonymous, a Flight may still carry the
    # default-named one from a token install: that run drops it.
    token = {src.package_secret or build_flight.TOKEN_SECRET}
    current = sorted(set(now["secrets"]) - token)
    wanted = sorted(set(d.secrets) - token)
    if current == wanted:
        return None
    return (
        f"it reads the PostgreSQL secret {', '.join(current) or '(none)'}, the file says "
        f"{', '.join(wanted)}: name the secret it uses ([postgres] membership_secret for a "
        "read-only role), or change the Flight by hand"
    )


def recognised(src, command, now):
    """Whether a Flight is this source's package stub of this command: the stub's COMMAND,
    and the source in its OWNER (action Flights) or its CDC_SOURCE_ID config (the rest)."""
    code = now["source_code"]
    if not code.startswith("# cdc_flight Flight stub.") or f"COMMAND = {command!r}\n" not in code:
        return False
    owner = re.search(r"^OWNER = (.+)$", code, re.M)
    if command not in build_flight.ACTION_COMMANDS:
        return owner is None and now["config"].get("CDC_SOURCE_ID") == src.source
    try:
        values = json.loads(ast.literal_eval(owner.group(1))) if owner else {}
    except (ValueError, SyntaxError):
        return False
    return isinstance(values, dict) and values.get("source_id") == src.source


@dataclasses.dataclass
class Step:
    command: str
    name: str
    action: str  # create | update | unchanged | opted out | REFUSE
    fields: list = dataclasses.field(default_factory=list)
    reason: str = ""
    flight_id: str | None = None
    pending: tuple = ()
    content: str = ""  # sha256 of the desired Flight (digest input)
    note: str = ""
    # A consequence the owner approves with the plan (in its digest): the source's deletes
    # default changing on a deployed apply Flight (DELETES_TO_HARD, DELETES_TO_SOFT).
    warning: str = ""
    # With `schedule` in fields: the live cron ('none' when unscheduled), for D4.
    live_schedule: str | None = None
    # What this update changes inside the Flight (baked_changes: notes, outside the digest),
    # and every warning, one per item (`warning` is them joined: the digest's input).
    changes: tuple = ()
    warnings: tuple = ()

    def line(self):
        what = self.action
        if self.action == "update":
            what = "update: " + ", ".join(self.fields)
        if self.note:
            what += f" ({self.note})"
        if self.warning:
            what += f"; {self.warning}"
        if self.action == "REFUSE":
            what = f"REFUSE: {self.reason}"
        if self.pending:
            what += f" (after {', '.join(self.pending)} exist)"
        return f"{self.command:<17} {self.name:<40} {what}"

    def key(self):
        key = (
            self.command,
            self.name,
            self.action,
            tuple(self.fields),
            self.flight_id,
            self.content,
        )
        return key + (self.warning,) if self.warning else key


DELETES_TO_HARD = (
    "source default for deletes changes soft → hard: rows marked deleted will be removed "
    "from the tables that follow it"
)
DELETES_TO_SOFT = (
    "source default for deletes changes hard → soft: tables that follow it keep deleted rows "
    "from the next apply run on; this is one-way for the source: once a table keeps deleted "
    "rows, older releases without soft delete can no longer run this source"
)


# The source's schema policy defaults (schema_policy.py): the approved plan lines, in the shape
# of DELETES_TO_*. The step doesn't read the Flights' release levels, so the gate clause goes
# on both lines that turn a policy on, always.
SCHEMA_FOLLOW_CLAUSE = policy.GATE_CLAUSE
SCHEMA_POLICY_LINES = {
    ("type_widening", "hold"): (
        "source default for type widening changes in_place → hold: in the tables that follow it, "
        "a type widening the replica table could make in place holds the table until the "
        '"Resync" action'
    ),
    ("type_widening", "in_place"): (
        "source default for type widening changes hold → in_place: in the tables that follow "
        "it, a type widening the replica table can make in place changes the column's type "
        "there, values kept (a key column still holds)" + SCHEMA_FOLLOW_CLAUSE
    ),
    ("table_renames", "hold"): (
        "source default for table renames changes follow → hold: a table that follows it and "
        'is renamed at the source holds until the "Enable" action under its new name'
    ),
    ("table_renames", "follow"): (
        "source default for table renames changes hold → follow: a table that follows it and "
        "is renamed at the source, within its schema and onto a free name, has its replica "
        "table renamed to match, with no resync" + SCHEMA_FOLLOW_CLAUSE
    ),
}


def bake_default(release, setting, own):
    """The release's default for a bake setting (`own`, this code's, when it has none or no
    release is given)."""
    if release is None:
        return own
    found = (c["bake"].get(setting) for c in release["commands"].values())
    return next((entry["default"] for entry in found if entry), own)


def baked_schema_policy(source_code, release=None):
    """{setting: mode} an apply stub bakes (build_flight.stub): each setting's baked mode,
    else its default."""
    out = {}
    for setting, default in policy.DEFAULTS.items():
        found = re.search(rf"^{setting.upper()} = '([a-z_]+)'$", source_code, re.M)
        out[setting] = found.group(1) if found else bake_default(release, setting, default)
    return out


def schema_policy_warnings(live_code, desired_code, release):
    """The plan lines for each schema policy default an apply update changes."""
    before = baked_schema_policy(live_code, release)
    after = baked_schema_policy(desired_code, release)
    return [
        SCHEMA_POLICY_LINES[(setting, after[setting])]
        for setting in policy.DEFAULTS
        if before[setting] != after[setting]
    ]


def baked_deletes(source_code, release=None):
    """The deletes default an apply stub bakes (build_flight.stub), else the release's."""
    found = re.search(r"^DELETES = '([a-z]+)'$", source_code, re.M)
    return found.group(1) if found else bake_default(release, "deletes", deletes_mode.DEFAULT)


def content(d):
    """sha256 over everything a Flight is created or updated with."""
    fields = dataclasses.asdict(d)
    fields["config"] = sorted(fields["config"].items())
    return hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()


def alert_lines(alerts):
    """The plan's [alerts] section: the alert_settings rows the deploy will write."""
    if not alerts:
        return ["alerts: defaults (no [alerts]; replaces any earlier settings of this source)"]
    out = []
    for rule, threshold, enabled, muted_until in alerts:
        parts = [] if threshold is None else [f"threshold={threshold:g}"]
        parts += [] if enabled else ["enabled=false"]
        parts += [] if muted_until is None else [f"muted_until={muted_until.isoformat()}"]
        out.append(f"alerts: {rule} {' '.join(parts)}")
    return out


def digest(org, steps, alerts=(), reuse=None, kind=kinds.POSTGRES):
    """The approval handle: --apply --expect must match the printed plan's digest. The org
    is in it too: a plan of creates only has no Flight ids to tie it to one. The [alerts]
    rows are in it when the file has any, so a mute or a disabled rule is approved like a
    Flight change (a file without [alerts] keeps the digest it had before alerting)."""
    key = [org, *(s.key() for s in steps)]
    if alerts:  # exact values (repr), not the plan's rounded text
        key.append(["alerts", [[r, repr(t), e, m and m.isoformat()] for r, t, e, m in alerts]])
    if reuse:  # --reuse-deleted-source: only then, so every other plan keeps its digest
        key.append(["reuse_deleted_source", reuse])
    if kind != kinds.POSTGRES:  # a non-PostgreSQL type only, so no PostgreSQL digest moves
        key.append(["source_kind", kind])
    text = json.dumps(key)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def deployed_kind(source_code):
    """The source database type a deployed stub bakes: its SOURCE_KIND, absent meaning postgres."""
    found = re.search(r"^SOURCE_KIND = '([a-z0-9_]+)'$", source_code, re.M)
    return found.group(1) if found else kinds.POSTGRES


def replica_clash_check(md, src, listed):
    """Refuse a replica id (DeploySpec.replica_literal, MySQL's server_id) that another of the
    deployer's sources already bakes. A guard, not the authority: it reads only the deployer's own
    Flights (`listed`, through md.state), so two people's sources in one organization aren't
    compared, and it can't see which server a DSN names; the type's preflight checks the server."""
    spec = src.spec
    if not spec.replica_literal:
        return
    pattern = re.compile(rf"^{re.escape(spec.replica_literal)} = (\d+)$", re.M)
    own = next(
        (
            m.group(1)
            for command in spec.source_commands
            if (m := pattern.search(spec.bake_lines(src, command)[0]))
        ),
        None,
    )
    if own is None:
        return
    names = {s.name for s in src.flights.values()}
    for flight in listed:
        if flight["flight_name"] in names:
            continue
        _, current = md.state(flight["flight_id"])
        code = current.get("source_code") or ""
        if not code.startswith("# cdc_flight Flight stub."):
            continue
        found = pattern.search(code)
        if found and found.group(1) == own:
            message = spec.replica_clash.format(value=own, flight=flight["flight_name"])
            raise SystemExit(f"refused: {message}; nothing was changed")


def store_kind_check(md, src):
    """Refuse a file whose type differs from the source's existing store (protocol_v2.source_kind,
    NULL meaning postgres). No store yet passes. Fails closed: an unreadable store refuses."""
    try:
        stored = md.store_kind(src.source)
    except Exception as exc:
        raise SystemExit(
            STORE_KIND_UNREADABLE.format(source=src.source, error=type(exc).__name__)
        ) from None
    if stored == "absent":
        return
    stored = kinds.POSTGRES if stored is None else stored
    if stored != src.kind:
        raise SystemExit(STORE_KIND_CHANGED.format(source=src.source, stored=stored, new=src.kind))


def refuse_unknown_settings(src, release):
    """A stated setting the pinned release can't take is refused, never silently dropped:
    one it doesn't have, or a value it doesn't accept."""
    stated = {
        "apply.dropped_columns": ("dropped_columns", src.dropped_columns),
        "apply.deletes": ("deletes", src.deletes),
        "apply.type_widening": (policy.TYPE_WIDENING, src.type_widening),
        "apply.table_renames": (policy.TABLE_RENAMES, src.table_renames),
        "backfill.concurrency": ("concurrency", src.concurrency),
        "logs.days": ("logs_days", src.logs_days if src.logs_enabled else None),
        "pg_ca": ("pg_ca", src.pg_ca),
        "pg_ca_file": ("pg_ca_file", src.pg_ca_file),
        "[ssh]": ("ssh", src.ssh),
    }
    for key, (setting, value) in stated.items():
        if value is None:
            continue
        entry = next(
            (c["bake"][setting] for c in release["commands"].values() if setting in c["bake"]), None
        )
        if entry is None:
            raise SystemExit(
                f"refused: release {src.package[:12]} has no {key} setting; remove it, or pin a "
                "release that has it"
            )
        low, high = entry.get("range", (None, None))
        if ("values" in entry and value not in entry["values"]) or (
            low is not None and not low <= value <= high
        ):
            raise SystemExit(
                f"refused: release {src.package[:12]} doesn't accept this value of {key}; change "
                "it, or pin a release that accepts it"
            )


def plan(md, src, version, *, adopt=False, disable_ingest=False, mine=None, everyone=None):
    """One Step per Flight of the source, in ORDER. Reads only. `md` None plans offline against
    the given listings (an empty organization), without reading a store.

    A store of another source database type stops the whole plan (SystemExit: nothing can be
    deployed for that source); a deployed Flight of another type refuses its own step."""
    if md is not None:
        store_kind_check(md, src)
    listed = mine if mine is not None else md.flights(True)
    names = [f["flight_name"] for f in listed]
    twice = {n for n in names if names.count(n) > 1}
    mine = {f["flight_name"]: f for f in listed}
    everyone = everyone if everyone is not None else md.flights(False)
    others = {f["flight_name"]: f for f in everyone if f["flight_name"] not in mine}
    if md is not None:
        replica_clash_check(md, src, listed)
    ids = {c: mine[src.flights[c].name]["flight_id"] for c in ORDER if src.flights[c].name in mine}
    steps, warned = [], False  # warned: the new password-only source's warning is given once
    release = manifest.facts(src.package)
    refuse_unknown_settings(src, release)
    # A command the source's type or the pinned release doesn't have gets no step at all.
    for command in kind_commands(release, src.kind):
        name = src.flights[command].name
        if command not in src.commands():
            steps.append(
                Step(
                    command,
                    name,
                    "opted out",
                    reason="[destructive] enabled = false",
                    flight_id=ids.get(command),
                )  # fmt: skip
            )
            continue
        if name in others:
            steps.append(
                Step(command, name, "REFUSE", reason="a Flight of that name is someone else's")
            )
            continue
        if name in twice:
            steps.append(Step(command, name, "REFUSE", reason="you own two Flights of that name"))
            continue
        d = desired(src, command, ids, version)
        if name not in mine:
            warning = "" if warned else baked_changes.create_warning(d)
            warned = warned or bool(warning)
            steps.append(
                Step(command, name, "create", pending=d.pending, content=content(d),
                     warning=warning, warnings=(warning,) if warning else ())
            )  # fmt: skip
            continue
        fid = ids[command]
        summary, current = md.state(fid)
        now = observed(summary, current)
        code = now["source_code"]
        if code.startswith("# cdc_flight Flight stub.") and deployed_kind(code) != src.kind:
            steps.append(
                Step(
                    command,
                    name,
                    "REFUSE",
                    flight_id=fid,
                    reason=KIND_CHANGED.format(deployed=deployed_kind(code), new=src.kind),
                )
            )
            continue
        if md.grantees(fid):
            steps.append(
                Step(command, name, "REFUSE", reason="it has grantees (owner-only)", flight_id=fid)
            )
            continue
        alien = foreign(src, command, now)
        if alien:
            steps.append(
                Step(command, name, "REFUSE", flight_id=fid, reason=f"{alien} (not even --adopt)")
            )
            continue
        moved = secret_change(src, command, now, d)
        if moved:
            steps.append(Step(command, name, "REFUSE", flight_id=fid, reason=moved))
            continue
        if not adopt and not recognised(src, command, now):
            steps.append(
                Step(
                    command,
                    name,
                    "REFUSE",
                    flight_id=fid,
                    reason=f"not this source's {command} package stub (pass --adopt to take it over)",
                )  # fmt: skip
            )
            continue
        fields = differences(d, now)
        if command == "ingest" and now["schedule"] and d.schedule is None and not disable_ingest:
            steps.append(
                Step(
                    command,
                    name,
                    "REFUSE",
                    flight_id=fid,
                    reason="ingest is scheduled: set [ingest] enabled = true, or pass --disable-ingest",
                )  # fmt: skip
            )
            continue
        note, live = "", None
        if "schedule" in fields:
            live = now["schedule"] or "none"
            note = f"schedule {live} -> {d.schedule or 'none'}"
        flips = []
        if command == "apply":
            before = baked_deletes(now["source_code"], release)
            after = baked_deletes(d.source_code, release)
            if before != after:
                flips.append(DELETES_TO_HARD if after == "hard" else DELETES_TO_SOFT)
            flips += schema_policy_warnings(now["source_code"], d.source_code, release)
        warning = "; ".join(flips)
        changes, warnings = baked_changes.describe(fields, now, d, warning)
        warnings = flips + warnings
        if changes:
            note = baked_changes.PREFIX + "; ".join(changes + ([note] if note else []))
        steps.append(
            Step(
                command,
                name,
                "update" if fields else "unchanged",
                fields,
                flight_id=fid,
                pending=d.pending,
                content=content(d),
                note=note,
                warning="; ".join(warnings),
                live_schedule=live,
                changes=tuple(changes),
                warnings=tuple(warnings),
            )
        )
    return steps


def preconditions(md, src):
    """Refusals that stop everything: the wrong org, missing secrets."""
    org, user = md.user_info()
    if org != src.org:
        raise SystemExit(
            f"refused: this token is signed in to the organization {org!r}, the file names "
            f"{src.org!r}; nothing was read or changed"
        )
    # The source secret (preflight always connects), and the package token's.
    need = {src.secret_for("preflight")} | ({src.package_secret} - {""})
    if src.ssh is not None:
        need.add(src.ssh["secret"])
    if "table-membership" in src.commands():
        need.add(src.secret_for("table-membership"))
    missing = sorted(need - md.secret_names())
    if missing:
        raise SystemExit(
            f"refused: missing Flights secret(s) {missing} (create them in the MotherDuck UI)"
        )
    return user


def deleted_check(md, src, reuse_ids):
    """The source id this deploy clears from the tombstone (--reuse-deleted-source), or
    None. A deleted source is refused unless the flag names it and its store no longer
    reads `deleted` (else a scheduled Flight's status write would bring its rows back);
    that store check fails closed."""
    for other in sorted(set(reuse_ids) - {src.source}):
        raise SystemExit(f"refused: --reuse-deleted-source {other} isn't this file's source")
    try:
        deleted = md.deleted_source(src.source)
    except Exception as exc:
        raise SystemExit(
            f"refused: couldn't read cdc_ops.deleted_sources ({type(exc).__name__}); retry"
        ) from None
    if not deleted:
        if reuse_ids:
            raise SystemExit(f"refused: source {src.source} isn't a deleted source; drop the flag")
        return None
    if src.source not in reuse_ids:
        raise SystemExit(
            f"refused: source {src.source} was deleted (delete-source); a deleted source id is "
            "final. To reuse the id once its store has been dropped and recreated, pass "
            f"--reuse-deleted-source {src.source}"
        )
    try:
        lifecycle = md.store_lifecycle(src.source)
    except Exception as exc:
        raise SystemExit(
            f"refused: couldn't read the source's store ({type(exc).__name__}); retry"
        ) from None
    if lifecycle == "deleted":
        raise SystemExit(
            f"refused: source {src.source}'s store still reads deleted: drop and recreate it "
            "(then preflight) before reusing the id"
        )
    return src.source


# --- apply and read back -----------------------------------------------------------------


def apply(md, src, version, expect, *, adopt=False, disable_ingest=False, reuse=None):
    """Create/update in ORDER, recomputing each Flight with the ids created so far. The plan
    (actions, fields, Flight ids and the desired content) must hash to `expect`, the digest
    the approved plan printed, or nothing is changed."""
    again = plan(md, src, version, adopt=adopt, disable_ingest=disable_ingest)
    if digest(src.org, again, src.alerts, reuse, src.kind) != expect:
        raise SystemExit("refused: the plan differs from the approved one (digest); plan again")
    return execute(md, src, version, again)


def execute(md, src, version, steps, *, guard=None):
    """The writes of an already approved plan: create or update each of `steps`' Flights, in
    order, and return their commands. It checks no digest: the caller approves `steps`.
    `guard(step, d)`: called with the desired Flight before its write; raising stops there."""
    done = []
    for step in steps:
        if step.action not in ("create", "update"):
            continue
        mine = {f["flight_name"]: f for f in md.flights(True)}
        ids = {
            c: mine[src.flights[c].name]["flight_id"] for c in ORDER if src.flights[c].name in mine
        }
        d = desired(src, step.command, ids, version)
        if d.pending:
            raise SystemExit(f"refused: {step.command} needs {', '.join(d.pending)} first")
        if guard is not None:
            guard(step, d)
        if step.action == "create":
            md.create(d)
        else:
            summary, current = md.state(step.flight_id)
            fields = differences(d, observed(summary, current))
            if fields:
                md.update(step.flight_id, d, fields)
        done.append(step.command)
    return done


# run()'s `apply` flag shadows apply() there.
apply_plan = apply


def quoted_name(name):
    return '"' + name.replace('"', '""') + '"'


def registry_rows(src, rows):
    """The read-back rows with each Flight's schedule ('none' when unscheduled) and its
    interval in seconds (NULL when irregular), as cdc_ops.flights records them."""
    out = []
    for row in rows:
        schedule = schedule_of(src, row["command"])
        interval = None if schedule == "none" else cron_interval(schedule)
        out.append(
            dict(
                row,
                schedule=schedule,
                interval_s=interval,
                max_runtime_sec=src.flights[row["command"]].max_runtime_sec,
                logs_enabled=src.logs_enabled,
                logs_days=src.baked_logs_days,
            )
        )
    return out


def read_back(md, src, version):
    """Every Flight of the source against its desired values; (ok, rows)."""
    mine = {f["flight_name"]: f for f in md.flights(True)}
    ids = {c: mine[src.flights[c].name]["flight_id"] for c in ORDER if src.flights[c].name in mine}
    rows, ok = [], True
    for command in src.commands():
        name = src.flights[command].name
        if name not in mine:
            rows.append(dict(command=command, name=name, ok=False, missing=True))
            ok = False
            continue
        fid = ids[command]
        summary, current = md.state(fid)
        d = desired(src, command, ids, version)
        fields = differences(d, observed(summary, current))
        check = dict(
            fields=not fields,
            grantees=md.grantees(fid) == 0,
            status=str(summary.get("status", "ACTIVE")) == "ACTIVE",
        )
        row = dict(command=command, name=name, id=fid, version=int(summary["current_version"]),
                   source_sha256=hashlib.sha256(current.get("source_code", "").encode()).hexdigest(),
                   check=check, ok=all(check.values()))  # fmt: skip
        if fields:
            row["differs"] = fields
        ok &= row["ok"]
        rows.append(row)
    return ok, rows


def connect():
    if not (os.getenv("motherduck_token") or os.getenv("MOTHERDUCK_TOKEN")):
        raise SystemExit("set motherduck_token (the Flights owner's token) in the environment")
    import duckdb

    return duckdb.connect("md:")


@dataclasses.dataclass
class Report:
    """What a plan or an apply reports: the plan's text lines and the JSON summary main()
    prints last, and the exit code."""

    lines: list
    summary: dict
    code: int


class _Lines(list):
    """The Report's lines, each passed to `emit` as it's added (main() prints them before an
    apply starts, so a refused or failing apply still shows its plan)."""

    def __init__(self, emit):
        super().__init__()
        self.emit = emit

    def append(self, line):
        super().append(line)
        if self.emit is not None:
            self.emit(line)

    def __iadd__(self, more):
        for line in more:
            self.append(line)
        return self


def deploy_file_drift(md, src, steps, *, diff):
    """The plan's deploy-file lines (D0–D5; outside the digest) and the JSON's
    `deploy_file_drift`: this file against the latest revision stored in cdc_deploy. With
    `diff`, D3 is followed by a unified diff of the two texts and the CA files that changed."""
    try:
        status, last = md.deploy_file(src.source)
    except Exception as exc:  # a plan never fails on it; the apply's store reports its own
        name = type(exc).__name__
        return [DEPLOY_FILE_UNREADABLE.format(error=name)], f"unreadable:{name}"
    if status == "no_database":
        return [DEPLOY_FILE_NO_DATABASE], "no_database"
    if last is None:
        return [DEPLOY_FILE_FIRST.format(source=src.source)], "first"
    when = dict(source=src.source, n=last.revision, date=last.applied_at, user=last.applied_by)
    # Lines with their endings, so a changed line ending (or final newline) is a changed line,
    # as the store sees it (its sha256 is of the exact text).
    before, after = last.toml.splitlines(keepends=True), src.text.splitlines(keepends=True)
    changed = difflib.unified_diff(
        before, after, f"revision {last.revision}", "this file", lineterm="", n=1
    )
    changed = [d.rstrip("\r\n") for d in changed]
    # Changed lines, not diff lines: an edited line is one change (its - and + pair).
    opcodes = difflib.SequenceMatcher(None, before, after)
    k = sum(max(i2 - i1, j2 - j1) for op, i1, i2, j1, j2 in opcodes.get_opcodes() if op != "equal")
    cas = [
        f"CA file {path}: " + ("added" if path not in last.ca_files else
                               "removed" if path not in src.ca_files else "changed")
        for path in sorted(set(last.ca_files) | set(src.ca_files))
        if last.ca_files.get(path) != src.ca_files.get(path)
    ]  # fmt: skip
    same = deploy_store.sha256(src.text) == last.toml_sha256 and not cas
    if not same:
        if changed:
            count = f"{k} line" if k == 1 else f"{k} lines"
            lines = [DEPLOY_FILE_DIFFERS.format(lines=count, next=last.revision + 1, **when)]
        else:  # the same lines; a CA file it names differs
            paths = sorted(set(last.ca_files) | set(src.ca_files))
            paths = [p for p in paths if last.ca_files.get(p) != src.ca_files.get(p)]
            lines = [
                DEPLOY_FILE_CA_DIFFERS.format(path=", ".join(paths), next=last.revision + 1, **when)
            ]
        if diff:
            lines += ["  " + d for d in changed] + ["  " + c for c in cas]
        return lines, f"differs:revision {last.revision}"
    lines = [DEPLOY_FILE_SAME.format(**when)]
    for step in steps:
        if step.command == "ingest" and step.live_schedule is not None:
            lines.append(
                LIVE_SCHEDULE_CHANGED.format(
                    name=step.name,
                    live=step.live_schedule,
                    n=last.revision,
                    applied=schedule_of(src, "ingest"),
                )
            )
    return lines, f"same:revision {last.revision}"


@dataclasses.dataclass(frozen=True)
class Planned:
    """A source's plan and what an apply approves (plan_source)."""

    src: object  # the source file as planned: with the notifier's id
    user: str
    reuse: str | None  # the deleted-source record to clear
    steps: list
    digest: str


def plan_source(md, src, version, *, adopt=False, disable_ingest=False, reuse_ids=()):
    """Everything a source's plan digest comes from, read only. Every preview of a source
    goes through here, so two of them can't approve different things. SystemExit refuses."""
    user = preconditions(md, src)
    reuse = deleted_check(md, src, list(reuse_ids))
    # The notifier's id, for the kicks; part of the desired config, so in the plan digest.
    src = dataclasses.replace(src, notify_flight=md.notify_flight_id())
    steps = plan(md, src, version, adopt=adopt, disable_ingest=disable_ingest)
    return Planned(src, user, reuse, steps, digest(src.org, steps, src.alerts, reuse, src.kind))


def run(md, src, version, *, apply=False, expect=None, adopt=False, disable_ingest=False,
        reuse_ids=(), diff=None, emit=None):  # fmt: skip
    """Plan, or with `apply` apply the plan whose digest is `expect`, for the loaded source
    file `src` (load_source, load_source_text) at release or pin `version`, over `md` (MD
    over the deploy tool's md: connection, or a Flight's own). Prints nothing: main() prints
    the Report's lines, then its summary as the JSON line. A refusal raises SystemExit with
    its message, as main() reports it. `diff`: follow a changed deploy file's line with the
    unified diff against its saved revision (default: in a plan, not in an apply). The diff
    shows the file's text (hosts, comments): pass False wherever readers other than the
    owner see the lines. `emit(line)`: called with each line as it's added, so a caller that
    prints them (main()) shows the plan before the apply starts, and before any refusal."""
    lines = _Lines(emit)
    planned = plan_source(
        md, src, version, adopt=adopt, disable_ingest=disable_ingest, reuse_ids=reuse_ids
    )
    src, user, reuse, steps = planned.src, planned.user, planned.reuse, planned.steps
    if origin.checkout_root() is None:
        tool = origin.version()
        by = "installed package" if version == tool else f"deployed by release {tool}"
        head = f"source {src.source} in {src.org}, release {version} ({by})"
    else:
        head = f"source {src.source} in {src.org} at {src.package[:12]} (version {version})"
    lines.append(head + HEADER_TYPE.format(kind=src.kind) + ":")
    if src.ssh is not None:
        s = src.ssh
        _, blob = ssh_tunnel.parse_host_key(s["host_key"])
        # Names no host or user: the plan can reach the Dive (approved by the user, 2026-12-10).
        lines.append(f"  ssh: through a bastion host, host key {ssh_tunnel.fingerprint(blob)}")
    if src.pg_ca_file is not None:
        from cdc_flight.sources.postgres import ca as cas

        pem, sha = cas.normalize_pem(src.pg_ca_file)
        _, _, warnings = cas.check_file(pem)
        lines.append(f"  pg_ca_file: {cas.summary(pem, sha)}")
        for warning in warnings:
            lines.append(f"  pg_ca_file: warning: {warning}")
    for step in steps:
        lines.append("  " + step.line())
    refused = [s for s in steps if s.action == "REFUSE"]
    for line in alert_lines(src.alerts):
        lines.append("  " + line)
    if reuse:
        lines.append(f"  clear deleted-source record for {reuse}")
    drift, drift_state = deploy_file_drift(md, src, steps, diff=not apply if diff is None else diff)
    lines += ["  " + line for line in drift]
    the_digest = planned.digest
    lines.append(f"plan digest: {the_digest}")
    summary = dict(source=src.source, org=src.org, package=src.package, digest=the_digest,
                   plan=[dict(command=s.command, name=s.name, action=s.action, fields=s.fields,
                              changes=list(s.changes), warnings=list(s.warnings)) for s in steps],
                   alerts=alert_lines(src.alerts), deploy_file_drift=drift_state)  # fmt: skip
    if reuse:
        summary["clear_deleted_source"] = reuse
    if refused or not apply:
        summary["result"] = "refused" if refused else "plan"
        return Report(lines, summary, 1 if refused else 0)
    summary["applied"] = apply_plan(
        md, src, version, expect, adopt=adopt, disable_ingest=disable_ingest, reuse=reuse
    )
    ok, rows = read_back(md, src, version)
    summary.update(read_back=rows, result="ok" if ok else "read_back_failed")
    ok = record_file(md, src, expect, version, user, summary, ok)
    ok = record_registry(md, src, rows, version, user, reuse, summary, ok)
    ok = record_levels(md, src, steps, rows, summary, ok)
    record_view(md, summary)
    if summary["registry"] == "skipped:no_database":
        lines.append(
            "cdc_ops doesn't exist: create it (docs/setup-manual.md, step 7), then plan and apply "
            "again (an all-unchanged apply writes the rows)"
        )
    return Report(lines, summary, 0 if ok else 1)


# --- what an apply records after a clean read-back, in this order -----------------------
# Each takes the apply's summary and whether everything so far succeeded, writes its own keys
# and returns whether it still does.


def record_file(md, src, expect, version, user, summary, ok):
    """The deploy file (cdc_deploy), only from a clean read-back, and before the registry: a
    registry row never lacks its file (MotherDuck writes one database per transaction)."""
    summary["deploy_file"] = "skipped:read_back_failed"
    if ok:
        try:
            summary["deploy_file"] = md.store_deploy_file(src, expect, version, user)
        except Exception as exc:
            summary.update(deploy_file=f"failed:{type(exc).__name__}", result="deploy_file_failed")
            ok = False
    return ok


def record_registry(md, src, rows, version, user, reuse, summary, ok):
    """The Flight ids for the Dive and agents (cdc_ops.flights), only from a clean
    read-back."""
    summary["registry"] = (
        "skipped:read_back_failed" if summary["deploy_file"] == "skipped:read_back_failed"
        else "skipped:deploy_file_failed"
    )  # fmt: skip
    if ok:
        try:
            summary["registry"] = md.register(
                src.source,
                registry_rows(src, rows),
                src.package,
                version,
                user,
                src.alerts,
                reuse=bool(reuse),
            )
        except Exception as exc:
            summary.update(registry=f"failed:{type(exc).__name__}", result="registry_failed")
            ok = False
    return ok


def record_levels(md, src, steps, rows, summary, ok):
    """Each deployed Flight's release level, so a gated feature activates on the deploy
    (releases.record_deployed); only from a clean read-back, only the Flights read back."""
    summary["releases"] = {
        "read_back_failed": "skipped:read_back_failed",
        "deploy_file_failed": "skipped:deploy_file_failed",
        "registry_failed": "skipped:registry_failed",
    }.get(summary["result"], "skipped")
    if ok:
        try:
            release = manifest.facts(src.package)
            readers = release["log_readers"]

            # An opted-out log reader is declared not deployed only when it has no Flight:
            # one left from an earlier deploy may still run (an older build would refuse a
            # format-3 store), so the format-3 cutover's gate keeps waiting for it.
            skipped = [s for s in steps if s.action == "opted out" and s.command in readers]
            opted_out = tuple(s.command for s in skipped if s.flight_id is None)
            waiting = [s.command for s in skipped if s.flight_id is not None]
            if waiting:
                summary["format3_gate"] = (
                    "may wait for " + ", ".join(waiting) + ": opted out, but its Flight exists; "
                    "unless it already runs release level 5, redeploy it with this release or "
                    "delete it"
                )
            summary["releases"] = md.record_releases(src.source, rows, release, absent=opted_out)
        except Exception as exc:
            summary.update(releases=f"failed:{type(exc).__name__}", result="releases_failed")
            ok = False
    return ok


def record_view(md, summary):
    """The alerts view (docs/alerting.md): derived from the tables, so best effort; a failure
    is reported and never fails the deploy (the notifier installs it too)."""
    summary["alerts_view"] = "skipped"
    if summary["registry"] == "written":
        try:
            summary["alerts_view"] = md.install_alerts_view()
        except Exception as exc:
            summary["alerts_view"] = f"failed:{type(exc).__name__}"


def resolve_version(src, file_name, *, check_index=True):
    """The version a deploy of `src` builds (build_flight.release_version). With
    `check_index`, a release must be installable from PyPI before a plan; a caller running
    that very release installed (a Flight) passes False. ValueError says why not."""
    version = build_flight.release_version(src.package, file_name)
    if check_index and build_flight.released(src.package):
        build_flight.on_pypi(src.package)
    return version


def main(argv=None, md=None, version=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "source_file",
        type=Path,
        help="the source file (TOML); its source_database_type is the source's database type "
        "(absent: postgres)",
    )
    parser.add_argument(
        "--apply", action="store_true", help="create and update (default: plan only)"
    )
    parser.add_argument(
        "--adopt",
        action="store_true",
        help="take over same-named Flights that aren't this source's stubs",
    )
    parser.add_argument(
        "--disable-ingest", action="store_true", help="clear a live ingest schedule"
    )
    parser.add_argument("--expect", help="with --apply: the approved plan's digest")
    parser.add_argument(
        "--reuse-deleted-source",
        action="append",
        default=[],
        metavar="ID",
        help="clear delete-source's record of this source id (its store recreated first)",
    )
    args = parser.parse_args(argv)
    if args.apply and not args.expect:
        raise SystemExit("--apply needs --expect <digest>: the digest the approved plan printed")
    try:
        src = load_source(args.source_file)
    except SourceError as exc:
        raise SystemExit(f"{args.source_file}: {exc}") from None
    except OSError as exc:
        raise SystemExit(f"{args.source_file}: {exc.strerror}") from None
    try:
        if version is None:
            version = resolve_version(src, args.source_file.name)
        elif build_flight.released(src.package):
            build_flight.on_pypi(src.package)  # a release must be installable before a plan
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    report = run(
        md or MD(connect()),
        src,
        version,
        apply=args.apply,
        expect=args.expect,
        adopt=args.adopt,
        disable_ingest=args.disable_ingest,
        reuse_ids=args.reuse_deleted_source,
        emit=print,
    )
    print(json.dumps(report.summary))
    return report.code


if __name__ == "__main__":
    sys.exit(main())
