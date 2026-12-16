"""The setup form's answers: shapes checked before any run, since a Flight run's inputs stay in
its run history.

None of the answers is secret. A field that looks like a connection string or holds a password
assignment is refused before anything else sees it, and the refusal names the field, never its
value. Ordinary names that merely contain a word such as "password" pass.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from cdc_flight.core.runtime.config import identifier

PROVIDERS = ("rds", "aurora", "self_managed", "supabase")
MODES = ("primary", "replica")
VISIBILITIES = ("owner", "org")
ALL_TABLES = "*"

# Connection-string forms: a URI scheme, a password keyword, URI userinfo, or a run of libpq
# keyword=value pairs.
_CONNECTION_FORMS = (
    re.compile(r"://"),
    re.compile(r"(?i)\b(ssl)?password\s*="),
    re.compile(r"[^\s/@:]+:[^\s/@]*@[^\s@]+"),
    re.compile(r"\b\w+=\S+\s+\w+=\S+"),
)
_HOST_LABEL = re.compile(r"(?!-)[A-Za-z0-9-]{1,63}(?<!-)")
_IPV4 = re.compile(r"\d{1,3}(\.\d{1,3}){3}")
# An AWS region (us-east-1) or an Azure one (eastus, uksouth, westeurope): Azure names carry a
# compass word, so a stray word such as "mars" is still refused.
REGION = re.compile(r"[a-z]{2}-[a-z]+-\d|[a-z]*(north|south|east|west|central)[a-z]*\d?")


class AnswerError(ValueError):
    """A refused answer. The message names the field and why, never the value."""

    def __init__(self, name, reason):
        super().__init__(f"{name}: {reason}")
        self.field = name
        self.reason = reason


def _text(raw, name, *, required=True):
    value = raw.get(name)
    if value is None or value == "":
        if required:
            raise AnswerError(name, "is required")
        return None
    if not isinstance(value, str):
        raise AnswerError(name, "must be text")
    if any(form.search(value) for form in _CONNECTION_FORMS):
        raise AnswerError(name, "looks like a connection string or a password: give names only")
    if "\x00" in value or "\n" in value or "\r" in value:
        raise AnswerError(name, "must be one line of text")
    return value


def _choice(raw, name, choices, default=None):
    value = raw.get(name, default)
    if value not in choices:
        raise AnswerError(name, f"must be one of {', '.join(choices)}")
    return value


def _host(raw):
    value = _text(raw, "host")
    if any(c in value for c in "@/: =") or any(c.isspace() for c in value):
        raise AnswerError("host", "must be a host name only (no scheme, user, port or path)")
    if _IPV4.fullmatch(value):
        raise AnswerError("host", "must be a host name, not an IP address: TLS checks the name")
    labels = value.rstrip(".").split(".")
    if len(value) > 253 or len(labels) < 2 or not all(_HOST_LABEL.fullmatch(x) for x in labels):
        raise AnswerError("host", "must be a host name such as db.example.com")
    return value.rstrip(".").lower()


def _pg_name(value, name):
    """A PostgreSQL identifier as typed (any characters; quoted wherever it's used)."""
    if not isinstance(value, str) or not value:
        raise AnswerError(name, "must be a non-empty name")
    if len(value.encode()) > 63:
        raise AnswerError(name, "must be at most 63 bytes (PostgreSQL's limit)")
    if "\x00" in value or "\n" in value or "\r" in value:
        raise AnswerError(name, "must be one line of text")
    if any(form.search(value) for form in _CONNECTION_FORMS):
        raise AnswerError(name, "looks like a connection string or a password: give names only")
    return value


def _pairs(raw, name, *, wildcard):
    value = raw.get(name, [])
    if not isinstance(value, list):
        raise AnswerError(name, "must be a list of [schema, table] pairs")
    out = []
    for i, pair in enumerate(value):
        where = f"{name}[{i}]"
        if not (isinstance(pair, (list, tuple)) and len(pair) == 2):
            raise AnswerError(where, "must be a [schema, table] pair")
        schema = _pg_name(pair[0], f"{where}.schema")
        table = pair[1]
        if table == ALL_TABLES and not wildcard:
            raise AnswerError(f"{where}.table", "must name one table")
        if table != ALL_TABLES:
            table = _pg_name(table, f"{where}.table")
        if (schema, table) not in out:
            out.append((schema, table))
    return tuple(out)


@dataclass(frozen=True)
class Answers:
    """The short form (setup-design, section 1). `tables` holds (schema, table) pairs, a table
    of "*" meaning every table in that schema; `rls_opt_in` lists tables whose row-level
    security the owner chose to read past (every row is mirrored)."""

    provider: str
    host: str
    database: str
    tables: tuple
    mode: str
    source_id: str
    dive_visibility: str
    port: int = 5432
    region: str | None = None
    role: str = ""
    secret: str = ""
    rls_opt_in: tuple = field(default_factory=tuple)
    # The org's URL slug (https://app.motherduck.com/org/<slug>/...), optional: with it, setup
    # returns the full secret link and records the slug in its public progress.
    org_slug: str | None = None

    def __post_init__(self):
        if not self.role:
            object.__setattr__(self, "role", f"cdc_{self.source_id}")
        if not self.secret:
            object.__setattr__(self, "secret", f"cdc_{self.source_id}_pg")


def parse(raw):
    """Answers from a dict of plain values; AnswerError on the first refused field."""
    if not isinstance(raw, dict):
        raise AnswerError("answers", "must be an object")
    known = {
        "provider", "host", "port", "database", "tables", "mode", "source_id",
        "dive_visibility", "region", "role", "secret", "rls_opt_in", "org_slug",
    }  # fmt: skip
    for key in raw:
        if key not in known:
            # Echo a key only when it's a plain name: a pasted connection string as a key
            # would otherwise come back in the refusal.
            if isinstance(key, str) and re.fullmatch(r"[a-z_]{1,40}", key):
                raise AnswerError(key, "isn't a setup answer")
            raise AnswerError("answers", "has a key that isn't a setup answer")
    provider = _choice(raw, "provider", PROVIDERS)
    host = _host(raw)
    port = raw.get("port", 5432)
    if type(port) is not int or not 0 < port < 65536:
        raise AnswerError("port", "must be a port number")
    database = _pg_name(raw.get("database"), "database")
    tables = _pairs(raw, "tables", wildcard=True)
    if not tables:
        raise AnswerError("tables", "name at least one table or schema")
    mode = _choice(raw, "mode", MODES, "primary")
    try:
        source_id = identifier(_text(raw, "source_id"))
    except ValueError as exc:
        if isinstance(exc, AnswerError):
            raise
        raise AnswerError("source_id", str(exc)) from None
    visibility = _choice(raw, "dive_visibility", VISIBILITIES, "owner")
    # Optional: draft fills in the org's own region when it's missing (read_actions.draft).
    region = _text(raw, "region", required=False)
    if region is not None and not REGION.fullmatch(region):
        raise AnswerError("region", "must be a MotherDuck region such as us-east-1 or eastus")
    role = raw.get("role") or ""
    if role:
        role = _pg_name(role, "role")
    secret = _text(raw, "secret", required=False) or ""
    if secret and not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,62}", secret):
        raise AnswerError("secret", "must be a MotherDuck secret name (letters, digits, _)")
    opt_in = _pairs(raw, "rls_opt_in", wildcard=False)
    slug = _text(raw, "org_slug", required=False)
    if slug is not None and not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", slug):
        raise AnswerError("org_slug", "must be the org's URL slug: lowercase letters, digits and -")
    return Answers(
        provider=provider,
        host=host,
        database=database,
        tables=tables,
        mode=mode,
        source_id=source_id,
        dive_visibility=visibility,
        port=port,
        region=region,
        role=role,
        secret=secret,
        rls_opt_in=opt_in,
        org_slug=slug,
    )
