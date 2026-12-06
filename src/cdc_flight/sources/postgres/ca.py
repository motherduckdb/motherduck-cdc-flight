"""PostgreSQL TLS trust roots, chosen at build time (verify-full for remote sources).

A Flight stub built with `build_flight.py --pg-ca <name>` carries a literal
`PG_CA = '<name>'` and calls `bake(PG_CA)` before the CLI is imported. Then every
PostgreSQL connection (preflight.connection_options, including ingest's replication
stream) is forced to `sslmode=verify-full` against that CA's roots: the DSN, the
secret, the environment and Flight config can't change or lower it. Config is untrusted
(anyone who can run a Flight can pass overrides, which arrive as environment variables),
so nothing here reads the environment. A stub built without --pg-ca isn't baked, and
connects as before.

The certificates aren't secret; the pin stops an edit in transit or in the repo from
silently changing the trust root. See docs/flights.md, "PostgreSQL TLS (verify-full)", for
provenance, expiry and rotation.
"""

import atexit
import hashlib
import os
import sys
import tempfile

from cdc_flight.core.tls import cas

# The shared material, re-exported: this module's names are a deployed contract (pg_ca).
from cdc_flight.core.tls.cas import (  # noqa: F401
    _BLOCK,
    FILE_MAX_BYTES,
    FILE_MAX_CERTIFICATES,
    FILE_WARN_DAYS,
    RDS_GLOBAL_SHA256,
    RDS_US_EAST_1_PEM,
    RDS_US_EAST_1_SHA256,
    SUPABASE_2021_PEM,
    SUPABASE_2021_SHA256,
    CAError,
    _contexts_ca_certs,
    _day,
    check_file,
    file_label,
    normalize_pem,
    summary,
)


def _rds_global_pem():
    return cas.rds_global_pem()


# name -> (PEM, or a function returning it, sha256): another region or provider is one
# more entry.
CAS = {
    "rds-global": (_rds_global_pem, RDS_GLOBAL_SHA256),
    "rds-us-east-1": (RDS_US_EAST_1_PEM, RDS_US_EAST_1_SHA256),
    "supabase": (SUPABASE_2021_PEM, SUPABASE_2021_SHA256),
}

_baked = None
_baked_pem = None  # a file CA's PEM (bake_pem); a named CA's comes from CAS
_ca_path = None
# What this process's PostgreSQL connections asked for and got (reported in cdc_ops'
# run rows; never a path or a DSN fragment).
_requested = None  # (sslmode, ca label)
_in_use = None  # True when every connection negotiated TLS, False if any didn't
_logged = False


def _checked(name):
    if name not in CAS:
        raise CAError(f"unknown PostgreSQL CA {name!r}; known: {sorted(CAS)}")
    pem, pin = CAS[name]
    if callable(pem):
        try:
            pem = pem()
        except ImportError:
            # A broken install without the global CA's module: fail closed, before
            # connecting.
            raise CAError(f"PostgreSQL CA {name!r} is missing from this install") from None
    if hashlib.sha256(pem.encode()).hexdigest() != pin:
        raise CAError(f"PostgreSQL CA {name!r} does not match its pinned sha256")
    return pem


def bake(name):
    """Called once by a stub built with --pg-ca, before anything connects. Repeating
    the same name is a no-op; a different one raises."""
    global _baked
    _checked(name)
    if _baked is not None and _baked != name:
        raise CAError(f"PostgreSQL CA already baked as {_baked!r}")
    _baked = name


def bake_pem(pem, sha256):
    """Called once by a stub built with --pg-ca-file, before anything connects: the
    stub's PEM must be normalized and match its sha256 (an integrity check against a
    corrupted stub; the reviewed plan's digest is the trust anchor). Repeating the same
    call is a no-op; a different CA raises."""
    global _baked, _baked_pem
    if normalize_pem(pem) != (pem, sha256):
        raise CAError("the baked CA file does not match its pinned sha256")
    label = file_label(sha256)
    if _baked is not None and (_baked, _baked_pem) != (label, pem):
        raise CAError(f"PostgreSQL CA already baked as {_baked!r}")
    _baked, _baked_pem = label, pem


def _baked_bytes():
    """The baked CA's PEM, re-checked: a file CA's against its pin, a named one's in CAS."""
    if _baked_pem is not None:
        if file_label(hashlib.sha256(_baked_pem.encode()).hexdigest()) != _baked:
            raise CAError("the baked CA file does not match its pinned sha256")
        return _baked_pem
    return _checked(_baked)


def baked():
    return _baked


def ca_file():
    """The baked CA as a file libpq can read (sslrootcert): written once per process,
    mode 0600, removed at exit. libpq reads it on every connect, so it lives as long
    as the process."""
    global _ca_path
    if _baked is None:
        raise CAError("no PostgreSQL CA is baked into this Flight")
    if _ca_path is None:
        pem = _baked_bytes()
        fd, path = tempfile.mkstemp(prefix="cdc_pg_ca_", suffix=".pem")
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, pem.encode())
        finally:
            os.close(fd)
        atexit.register(_remove, path)
        _ca_path = path
    return _ca_path


def _remove(path):
    try:
        os.unlink(path)
    except OSError:
        pass


def label(options):
    """The trust root's label for connection `options` (never a path): the baked name,
    `system` or `dsn` for a DSN's own verify-* setting, `default` for libpq's default
    root file, None unless the mode verifies the server."""
    if not str(options.get("sslmode", "")).startswith("verify-"):
        return None
    if _baked is not None:
        return _baked
    root = options.get("sslrootcert")
    return "system" if root == "system" else "dsn" if root else "default"


def note_options(options, via=None):
    """Record what a connection asks for; the first time, log one line (stderr, never
    the DSN): `postgres tls=<sslmode> ca=<label>`, plus ` via=ssh` through a tunnel."""
    global _requested, _logged
    _requested = (options.get("sslmode"), label(options))
    if not _logged:
        _logged = True
        mode, ca = _requested
        line = f"postgres tls={mode} ca={ca or 'none'}" + (f" via={via}" if via else "")
        print(line, file=sys.stderr, flush=True)


def note_in_use(in_use):
    """Record whether a connection that opened negotiated TLS."""
    global _in_use
    _in_use = bool(in_use) if _in_use is None else _in_use and bool(in_use)


def fields():
    """This process's TLS state for a cdc_ops run row: tls_mode, tls_ca, tls_in_use
    (NULL when nothing connected)."""
    mode, ca = _requested or (None, None)
    return dict(tls_mode=mode, tls_ca=ca, tls_in_use=_in_use)


def _reset():  # tests only
    global _baked, _baked_pem, _ca_path, _requested, _in_use, _logged
    if _ca_path is not None:
        _remove(_ca_path)
    _baked = _baked_pem = _ca_path = _requested = _in_use = None
    _logged = False
