"""A source connection baked into a Flight's stub (the deploy file's split form: docs/flights.md,
"The two forms of the connection"): host, port, database, user and sslmode in the stub, and only the
password in the Flights secret.

- **The bake:** the stub calls `bake(SOURCE_CONNECT)` with a JSON literal: `form` ("libpq" for
  PostgreSQL, "mysql" for MySQL), `host`, `port`, `user`, `password_env` (the variable's name, never its
  value), and for libpq `dbname` and `sslmode`. The process keeps it; a second, different bake fails.
- **The DSN:** `dsn(environ, dsn_env)` assembles one from the bake and the password variable, or, with no
  bake (the whole-DSN form), returns the `dsn_env` variable as before. Every DSN read goes through it.
- **No repointing:** with a bake, `CDC_DSN_ENV` (run-overridable config) must be blank (`refuse_dsn_env`),
  so nobody who can only run the Flight can point it elsewhere.
- Source-neutral: no driver import. The assembled text is a secret (it holds the password): it's never
  logged or put in an error; errors name the variable only.
"""

import json
import os
import re
from urllib.parse import quote

FORMS = ("libpq", "mysql")
_KEYS = {
    "libpq": {"form", "host", "port", "dbname", "user", "sslmode", "password_env"},
    "mysql": {"form", "host", "port", "user", "password_env"},
}
SSLMODES = ("verify-full", "verify-ca", "require")
VARIABLE = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,126}")
# Owner-facing, approved by the user on 2026-12-10.
DSN_ENV_SET = (
    "CDC_DSN_ENV can't be set on this Flight: its connection (host, port, database, user) is baked "
    "into its source code, and only the password comes from the Flights secret {secret}"
)

_BAKED = None


class ConnectError(ValueError):
    """A bad bake, or a missing password: the message names variables, never values."""


def check(settings):
    """The validated settings (a dict), or ConnectError."""
    if not isinstance(settings, dict) or settings.get("form") not in FORMS:
        raise ConnectError("SOURCE_CONNECT must name its form: libpq or mysql")
    form = settings["form"]
    if set(settings) != _KEYS[form]:
        raise ConnectError(f"SOURCE_CONNECT ({form}) takes exactly {sorted(_KEYS[form])}")
    for key in _KEYS[form] - {"form", "port"}:
        if not isinstance(settings[key], str) or not settings[key]:
            raise ConnectError(f"SOURCE_CONNECT.{key} must be a non-empty string")
    port = settings["port"]
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        raise ConnectError("SOURCE_CONNECT.port must be 1..65535")
    variable = settings["password_env"]
    if not VARIABLE.fullmatch(variable) or variable.upper().startswith("MOTHERDUCK_"):
        raise ConnectError("SOURCE_CONNECT.password_env must name a Flights secret variable")
    if form == "libpq" and settings["sslmode"] not in SSLMODES:
        raise ConnectError(f"SOURCE_CONNECT.sslmode must be one of {', '.join(SSLMODES)}")
    return dict(settings)


def bake(settings):
    """Keep the stub's connection for this process (idempotent for the same settings)."""
    global _BAKED
    checked = check(settings)
    if _BAKED is not None and _BAKED != checked:
        raise ConnectError("SOURCE_CONNECT is already baked differently")
    _BAKED = checked


def baked():
    return _BAKED


def _reset():  # tests only
    global _BAKED
    _BAKED = None


def secret_of(variable):
    """The Flights secret's name in a `<secret>_<KEY>` variable, for messages (best effort)."""
    return variable.rsplit("_", 1)[0] if "_" in variable else variable


def refuse_dsn_env(environ=None):
    """With a bake, a set CDC_DSN_ENV is refused (the run override would repoint the DSN)."""
    environ = os.environ if environ is None else environ
    if _BAKED is not None and environ.get("CDC_DSN_ENV", "").strip():
        raise ConnectError(DSN_ENV_SET.format(secret=secret_of(_BAKED["password_env"])))


def _libpq_value(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def assemble(settings, password):
    """The DSN text for `settings` (checked) with `password`. A secret: never log it."""
    if settings["form"] == "libpq":
        parts = dict(
            host=settings["host"],
            port=settings["port"],
            dbname=settings["dbname"],
            user=settings["user"],
            password=password,
            sslmode=settings["sslmode"],
        )
        return " ".join(f"{k}={_libpq_value(v)}" for k, v in parts.items())
    user = quote(settings["user"], safe="")
    secret = quote(password, safe="")
    host = settings["host"]
    if ":" in host:  # an IPv6 literal
        host = f"[{host}]"
    return f"mysql://{user}:{secret}@{host}:{settings['port']}/?ssl-mode=VERIFY_IDENTITY"


def dsn(environ, dsn_env):
    """The source DSN for this run: assembled from the bake, or the whole-DSN variable `dsn_env`
    ('' when unset, as before: the caller reports its own missing-secret message)."""
    if _BAKED is None:
        return environ.get(dsn_env, "")
    refuse_dsn_env(environ)
    password = environ.get(_BAKED["password_env"], "")
    if not password:
        return ""
    return assemble(_BAKED, password)


def describe():
    """For an error message: which variable this run needs."""
    return _BAKED["password_env"] if _BAKED else None


def literal(settings):
    """The stub's literal for `settings` (sorted JSON, like SSH's)."""
    return json.dumps(check(settings), sort_keys=True)
