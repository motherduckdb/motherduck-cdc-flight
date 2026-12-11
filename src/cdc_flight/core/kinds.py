"""Source kinds: the registry and the store's kind (R7 of the 0.4.0 refactor; the kind dispatch).

**The store's kind** is protocol_v2.source_kind. Every opener reads it beside its min_reader gate.
NULL is PostgreSQL, and so is a store whose protocol_v2 doesn't have the column yet (one from
before 0.4.0, until its ingest adds it; an apply or backfill can open it first), and a hand-written
'postgres'. A PostgreSQL store keeps NULL, so no store's bytes change. A kind this build doesn't
register is refused before anything is written.

**The registry** (KINDS) has one `Kind` record per supported kind: what bootstrap stores, its
deploy section, its capabilities (names a core check asks for, never `if kind ==`), the Flight
commands a source of the kind may deploy, and factories for its type mapping, credential
parser and deploy spec (core.deploy_spec; a pure module, so it adds no driver or TLS module to any
command's reach), and its adapter. Each factory imports its source package statically inside the
function, so the layout closure and the authority scan see every edge (never importlib).

**The adapter factory** is the one path to a kind's adapter: `kind.adapter()`, called in a cli
ENTRY function, its result bound to `adapter`. The authority scan doesn't follow its import from
here, which would put every member's imports in every command's reach. A command reaches the
adapter module's module-level imports where it builds one, and each member's imports where it uses
`adapter.<member>` (tests/authority_scan.py). The factory stays a bare import and `return Class()`. Its formats come
from the format registry (core/log/formats.py, FORMATS[(kind, version)]), not from here.

**The baked kind** (`bake`, `baked`): a non-PostgreSQL stub carries `SOURCE_KIND = '<kind>'` and
`from cdc_flight.core import kinds` / `kinds.bake(SOURCE_KIND)`, as pg_ca.bake bakes PG_CA. A
PostgreSQL stub bakes nothing, so no PostgreSQL stub changes. That import path and `bake` are a
deployed contract (tests/test_deployed_contracts.py). Commands read `baked()`, never the
environment.
"""

from dataclasses import dataclass
from typing import Callable

from cdc_flight.core.errors import SourceMismatch

POSTGRES = "postgres"
# The kind as an opener selects it, never naming the column, which a store from before 0.4.0
# lacks (naming it there is a binder error): NULL when absent or unset.
SQL = "to_json(p)->>'source_kind'"
# Whether the column exists (ingest adds it once, under its lease).
PRESENT_SQL = "list_contains(json_keys(to_json(p)),'source_kind')"

# A source's Flight commands (build_flight.ENTRY's keys but the org-wide ORG_COMMANDS;
# tests/test_kinds.py holds them equal).
COMMANDS = frozenset(
    {
        "preflight",
        "ingest",
        "apply",
        "backfill",
        "compact",
        "table-action",
        "table-membership",
        "quarantine",
        "epoch",
        "delete-source",
    }
)
# The capability names. A core check asks `name in kind.capabilities`, never compares a kind's name.
CAPABILITIES = frozenset(
    {
        "stream",
        "snapshot",
        "marker",
        "catalog",
        "retention",
        "recover_epoch",
        "credentials",
        "capture_objects",
        "skip_to_position",
        "standby",
        "toast_unchanged",
        "append_snapshot",
        "row_security",
        "type_identity",
        "resume_token",
        "server_confirm",
    }
)
# Every registered kind provides these (recover_epoch included: a lost position must have a way out).
REQUIRED = frozenset(
    {"stream", "snapshot", "marker", "catalog", "retention", "recover_epoch", "credentials"}
)


@dataclass(frozen=True)
class Kind:
    name: str  # the value protocol_v2.source_kind holds; NULL means postgres
    stored: str | None  # what bootstrap writes: None for postgres (no stored byte changes)
    label: str  # the kind's name in owner-facing text ("PostgreSQL"); equal to its deploy spec's
    section: str  # the deploy file's section for this kind
    capabilities: frozenset
    commands: frozenset
    types: Callable  # () -> TypeMapping, with no source connection (apply and compaction need it)
    credentials: Callable  # () -> dsn_parts(value) -> (passwords, hosts, users), never raising
    # () -> the kind's DeploySpec (core.deploy_spec), for the deploy tools; None for a kind that
    # isn't deployable (a test-only kind without one).
    deploy: Callable | None = None
    # () -> the kind's SourceAdapter: the registry factory (the authority scan counts its reach by
    # the members each command uses); None for a test-only kind without one.
    adapter: Callable | None = None

    @property
    def formats(self):
        """The format versions this kind's stores can record: derived from the format registry
        (core/log/formats.py, the single source), never stated here."""
        from cdc_flight.core.log import formats

        return formats.versions(self.name)

    def __post_init__(self):
        if not self.capabilities <= CAPABILITIES:
            raise ValueError(f"unknown capabilities {sorted(self.capabilities - CAPABILITIES)}")
        if not REQUIRED <= self.capabilities:
            raise ValueError(f"kind {self.name!r} lacks {sorted(REQUIRED - self.capabilities)}")
        if not self.commands <= COMMANDS:
            raise ValueError(f"unknown commands {sorted(self.commands - COMMANDS)}")


def _postgres_types():
    from cdc_flight.sources.postgres.types import PostgresTypes

    return PostgresTypes()


def _postgres_credentials():
    from cdc_flight.sources.postgres import credentials

    return credentials.dsn_parts


def _postgres_adapter():
    from cdc_flight.sources.postgres.adapter import PostgresAdapter

    return PostgresAdapter()


def _postgres_deploy():
    from cdc_flight.sources.postgres.deploy_spec import SPEC

    return SPEC


KINDS = {
    POSTGRES: Kind(
        name=POSTGRES,
        stored=None,
        label="PostgreSQL",
        section="postgres",
        capabilities=CAPABILITIES - {"resume_token"},
        commands=COMMANDS,
        types=_postgres_types,
        credentials=_postgres_credentials,
        deploy=_postgres_deploy,
        adapter=_postgres_adapter,
    ),
}

_MAPPINGS = {}
_baked = None


def get(name):
    """The registered kind `name`; SourceMismatch for one this build doesn't register."""
    found = KINDS.get(name)
    if found is None:
        raise SourceMismatch(
            f"unsupported source kind {name!r}: this build supports {', '.join(sorted(KINDS))}"
        )
    return found


def of_store(value):
    """A store's kind from its protocol_v2.source_kind: NULL (or a missing column, which the
    openers' SQL reads as NULL) is postgres. Refuses an unregistered kind."""
    return get(POSTGRES if value is None else value)


def supported(kind):
    return kind is None or kind in KINDS


def check(kind):
    """The store's kind name, as every store opener reads it beside its min_reader gate: refused
    unless registered (SourceMismatch, as the reader gates), then refused when this process's
    Flight was baked for another kind. With nothing baked (a PostgreSQL stub, an owner CLI) only
    the first check applies."""
    stored = of_store(kind).name
    if _baked is not None and _baked != stored:
        raise SourceMismatch(
            f"this Flight was deployed for a {_baked!r} source, but the store's kind is {stored!r}"
        )
    return stored


def consistent(kind):
    """Whether check(kind) would pass: registered, and the baked kind's if one is baked. For a
    reader that reports instead of refusing (the invariant audits)."""
    return supported(kind) and (_baked is None or _baked == of_store(kind).name)


def carry(holder, kind, attr="kind"):
    """Keep a store's kind on the object that read it (D2 step 4h): the reader, the log. Set
    once from `check`'s normalized name, never a default; a later read that names another kind
    refuses (the store changed under an open object). Returns the kind."""
    held = holder.__dict__.get(attr)
    if held is not None and held != kind:
        raise SourceMismatch(f"the store's kind changed from {held!r} to {kind!r}")
    holder.__dict__[attr] = kind
    return kind


def same(adapter_kind, store_kind):
    """A source adapter may serve only a store of its own kind (D2 step 4h): SourceMismatch
    otherwise, before any source read or store write."""
    if adapter_kind != store_kind:
        raise SourceMismatch(
            f"this source's adapter is {adapter_kind!r}, but the store's kind is {store_kind!r}"
        )


def resolved():
    """This process's kind: the baked one, else postgres."""
    return get(_baked or POSTGRES)


def mapping(kind):
    """A kind's TypeMapping, one instance per kind. `kind` is required (D2 step 4h): the
    store's recorded kind, as its opener normalized it (`check`); None raises, so a lookup that
    lost the store's kind fails instead of using PostgreSQL's. ValueError for an unregistered
    kind. core.adapter.mapping keeps 0.4.0's None-is-PostgreSQL for outside callers."""
    if kind is None:
        raise ValueError("a TypeMapping lookup needs the store's kind")
    name = kind
    found = _MAPPINGS.get(name)
    if found is None:
        if name not in KINDS:
            raise ValueError(f"unknown source kind {name!r}")
        found = _MAPPINGS[name] = KINDS[name].types()
    return found


def credential_parsers():
    """Each registered kind's credential parser, for the run-log redaction (logredact):
    `dsn_parts(value) -> (passwords, hosts, users)`, never raising (the contract is in
    sources/postgres/credentials.py)."""
    return tuple(kind.credentials() for kind in KINDS.values())


def bake(name):
    """The stub's baked kind, once per process: a non-PostgreSQL stub calls it after its
    SOURCE_KIND literal. A second, different bake raises, as pg_ca.bake does."""
    global _baked
    get(name)  # an unregistered kind fails the stub before anything runs
    if _baked is not None and _baked != name:
        raise SourceMismatch(f"source kind already baked as {_baked!r}")
    _baked = name


def baked():
    """The baked kind's name, or None (nothing baked: postgres)."""
    return _baked
