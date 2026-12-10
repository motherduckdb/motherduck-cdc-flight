"""Redaction for the run logs written to `cdc_ops` (run_logs.py).

The run logs keep only structured lines whose call sites carry names, counts and type
names (flightlog's contract). This module is the second defence: every captured string
passes `Redactor.text` before it is buffered, so a call site that ever emits a secret
writes `[redacted]` instead, and the run's `redacted` count says so.

- **Secrets** (counted in `redacted`): the run's own secret values, read from the
  environment at capture start (the DSN the code reads through CDC_DSN_ENV; every
  variable whose name ends in _DSN, _TOKEN, _PASSWORD or _SECRET, in any case; the
  MotherDuck token; PGPASSWORD; each DSN's passwords; a baked connection's password
  variable, source_connect), replaced wherever they occur.
  Then patterns for values this run doesn't hold: URI userinfo, `password=`-style keys
  (a single-quoted value up to its closing quote) and JWT-shaped tokens.
- **Names** (counted in `redacted_names`): a DSN's (or a baked connection's) hosts are
  replaced wherever they occur (a host can't collide with a table name); its user only as a whole value,
  because a role is often named after its schema.

Never raises: a failure returns FAILED.
"""

import re

REDACTED = "[redacted]"
FAILED = "[redaction failed]"
MIN_LENGTH = 4
SECRET_SUFFIXES = ("_dsn", "_token", "_password", "_secret")
TOKEN_NAMES = ("MOTHERDUCK_TOKEN", "motherduck_token", "PGPASSWORD")
DEFAULT_DSN_ENV = "CDC_PG_DSN"  # config.py's default for CDC_DSN_ENV

_USERINFO = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^/@\s]+@")
_KEYWORD = re.compile(
    r"(?i)\b(password|sslpassword|passwd|pwd|token|access_token|motherduck_token|api_key|secret)"
    r"(\s*=\s*)('(?:[^'\\]|\\.)*'?|[^\s&'\"]+)"
)
_JWT = re.compile(r"eyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]+")


def _dsn_parts(value):
    """(passwords, hosts, users) of a DSN, from every supported kind's parser
    (core.kinds.credential_parsers): the environment doesn't say a DSN's kind, and redacting
    more is safe. Each parser is guarded on its own, so one failing can't drop another's
    findings (each also never raises by contract)."""
    from cdc_flight.core import kinds

    passwords, hosts, users = [], [], []
    try:
        parsers = kinds.credential_parsers()
    except Exception:
        return passwords, hosts, users
    for parse in parsers:
        try:  # the whole contract inside: a wrong-shape result is a failed parser, not a raise
            found_passwords, found_hosts, found_users = (list(part) for part in parse(value))
        except Exception:
            continue
        passwords += found_passwords
        hosts += found_hosts
        users += found_users
    return passwords, hosts, users


class Redactor:
    def __init__(self, secrets=(), hosts=(), users=()):
        def usable(values):
            return sorted(
                {v for v in values if isinstance(v, str) and len(v) >= MIN_LENGTH},
                key=lambda v: (-len(v), v),
            )

        self.secrets = usable(secrets)  # longest first, so a DSN goes before its password
        self.hosts = usable(hosts)
        self.users = set(usable(users))

    @classmethod
    def from_environ(cls, environ):
        secrets, hosts, users = [], [], []
        dsn_names = {environ.get("CDC_DSN_ENV") or DEFAULT_DSN_ENV}
        for name, value in environ.items():
            if not value:
                continue
            lower = name.lower()
            if lower.endswith(SECRET_SUFFIXES) or name in TOKEN_NAMES or name in dsn_names:
                secrets.append(value)
            if lower.endswith("_dsn") or name in dsn_names:
                passwords, more_hosts, more_users = _dsn_parts(value)
                secrets += passwords
                hosts += more_hosts
                users += more_users
        try:  # a baked connection (source_connect): its password variable, host and user
            from cdc_flight.core.runtime import source_connect

            connect = source_connect.baked()
            if connect:
                secrets.append(environ.get(connect["password_env"], ""))
                hosts.append(connect["host"])
                users.append(connect["user"])
        except Exception:
            pass
        return cls(secrets, hosts, users)

    def text(self, value):
        """(redacted text, secret hits, name hits) for one captured string."""
        try:
            text, secret_hits, name_hits = str(value), 0, 0
            if text in self.users:
                return REDACTED, 0, 1
            for secret in self.secrets:
                count = text.count(secret)
                if count:
                    text, secret_hits = text.replace(secret, REDACTED), secret_hits + count
            hits = [0]

            def replace(match, keep):
                # A value the known-values pass already replaced isn't a second hit.
                found = match.group(0).rstrip("'")  # a quoted value: 'x' -> 'x
                if found.endswith(REDACTED) or found.endswith(REDACTED + "@"):
                    return match.group(0)
                hits[0] += 1
                return keep(match)

            text = _USERINFO.sub(lambda m: replace(m, lambda m: m.group(1) + REDACTED + "@"), text)
            text = _KEYWORD.sub(
                lambda m: replace(m, lambda m: m.group(1) + m.group(2) + REDACTED), text
            )
            text = _JWT.sub(lambda m: replace(m, lambda m: REDACTED), text)
            secret_hits += hits[0]
            for host in self.hosts:
                count = text.count(host)
                if count:
                    text, name_hits = text.replace(host, REDACTED), name_hits + count
            return text, secret_hits, name_hits
        except Exception:
            return FAILED, 1, 0


def __getattr__(name):
    """v0.4.0's PASSWORD_KEYS, read here before the DSN parsing moved to PostgreSQL's credentials
    capability (tests/test_v040_names.py): imported on first access, so loading this module still
    loads no source package (the redact seam is core.kinds.credential_parsers)."""
    if name == "PASSWORD_KEYS":
        from cdc_flight.sources.postgres.credentials import PASSWORD_KEYS

        return PASSWORD_KEYS
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
