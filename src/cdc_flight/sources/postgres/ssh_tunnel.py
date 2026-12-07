"""PostgreSQL's facade over the shared SSH tunnel engine (core/tunnel/ssh.py; docs/flights.md,
"SSH tunnel").

A Flight stub built with `build_flight.py --ssh-*` carries a literal `SSH = {...}` and calls
`ssh_tunnel.bake(SSH)` (this module, through the `cdc_flight.ssh_tunnel` alias) before the CLI is
imported. Every PostgreSQL connection then goes through one local forward: `pg_connect.connection_options`
sets `hostaddr=127.0.0.1` and the forward's port, and keeps `host`, so `verify-full` and SNI still
check the database's own name. Like pg_ca, the settings are baked, never config.

What's PostgreSQL's here, and nowhere else:
- the forward's target from libpq's connection options (`check_target`: one host name, one port,
  no hostaddr or service), and a provider host with a CA option must be baked with one (pg_ca);
- the E8 and E9 texts;
- the error classes PostgreSQL's connection code catches. TunnelError is both the engine's and a
  psycopg2.OperationalError, so a tunnel failure is handled exactly like a refused connection. Every
  call into the engine that can raise is converted here (outside the except block, so no engine or
  library exception rides along as context), and PostgreSQL code reaches the engine only through
  this module.

This module holds no state: the one baked state is the engine's, so a bake through either name is
seen by both.
"""

import os

import psycopg2

from cdc_flight.core.tunnel import ssh as engine

# The engine's constants and pure functions, unchanged: this module's names are a deployed contract
# (stubs call ssh_tunnel.bake; deploy and build call check_settings and key_variable).
from cdc_flight.core.tunnel.ssh import (  # noqa: F401
    E1,
    E2,
    E3,
    E4,
    E5,
    E6,
    E7,
    E10,
    HOST_KEY_TYPES,
    KEX_WARNING,
    KEY_SUFFIX,
    LOCAL,
    PING_EVERY,
    PING_TIMEOUT,
    POST_QUANTUM_KEX,
    SETTINGS,
    TIMEOUT,
    Tunnel,  # v0.4.0's name here, before the engine moved to core (tests/test_v040_names.py)
    check_settings,
    fingerprint,
    key_variable,
    parse_host_key,
)

LABEL = "postgres"  # the engine's open line: "postgres via=ssh bastion_port=..."
# Hosts whose provider has a CA option: behind a tunnel they must be baked with one
# (pg_ca, or a CA file), so the connection verifies the server.
TUNNEL_CA_REQUIRED = (".rds.amazonaws.com", ".rds.amazonaws.com.cn", ".supabase.co")
E8 = "with an SSH tunnel the DSN needs one host name (no hostaddr, no host list)"
E9 = (
    "this database's provider has a CA option: with an SSH tunnel, set pg_ca or pg_ca_file in the "
    "deploy file so the connection verifies the server (verify-full)"
)


class TunnelError(engine.TunnelError, psycopg2.OperationalError):
    """The tunnel failed to open or dropped: at each connection site, exactly what a refused
    PostgreSQL connection does there. The message is one of the fixed texts."""


class TunnelConfigError(engine.TunnelConfigError, TunnelError):
    """A setting, key or DSN that can't work (E5, E6, E8, E9, E10): a refusal, never retried."""


def _convert(error):
    """The PostgreSQL class for an engine error, with the same fixed text (E8 for a changed target)."""
    if isinstance(error, engine.TargetChanged):
        return TunnelConfigError(E8)
    cls = TunnelConfigError if isinstance(error, engine.TunnelConfigError) else TunnelError
    return cls(str(error))


def _call(function, *args):
    failure = None
    try:
        return function(*args)
    except engine.TunnelError as error:
        failure = error
    raise _convert(failure)  # outside the except block: no context rides along


def bake(settings):
    """Called once by a stub built with --ssh-*, before anything connects. Repeating the same
    settings is a no-op; different ones raise."""
    _call(engine.bake, settings)


def baked():
    return engine.baked()


def load_key(secret, environ=os.environ):
    """The private key from `<secret>_SSH_PRIVATE_KEY`, popped from the environment (E5, E6, E10)."""
    return _call(engine.load_key, secret, environ)


def check_target(options, allow_local=False):
    """(host, port) for the forward, from connection `options` (parse_dsn): one host name,
    one port, no hostaddr or service; a provider host with a CA option must be baked with one."""
    from cdc_flight.sources.postgres import ca as pg_ca

    host = str(options.get("host") or "")
    port = str(options.get("port") or "5432")
    if (
        not host
        or host.startswith("/")
        or "," in host
        or "," in port
        or options.get("hostaddr")
        or options.get("service")
        or (host.lower() in LOCAL and not allow_local)
        or not port.isdigit()
    ):
        raise TunnelConfigError(E8)
    name = host.lower().rstrip(".")
    if not pg_ca.baked() and name.endswith(TUNNEL_CA_REQUIRED):
        raise TunnelConfigError(E9)
    return host, int(port)


def local_port(host, port):
    """The local forward's port to (host, port), opening the tunnel on first use."""
    return _call(engine.local_port, host, port, LABEL)


def probe(host, port):
    """preflight: open the tunnel (E1, E2, E3, E5, E6, E10), then one channel (E4)."""
    _call(engine.probe, host, port, LABEL)


def kex_warning():
    """preflight's warning when the open tunnel's key exchange isn't post-quantum, else None."""
    return engine.kex_warning()


def refusals():
    """Channel opens the bastion refused so far (0 without a tunnel). A connection that fails
    after this rose was refused by the bastion (E4), not by the database."""
    return engine.refusals()


def forward_refused(before):
    """E4 as a TunnelError if a channel was refused since `before`, else None."""
    error = engine.forward_refused(before)
    return None if error is None else _convert(error)


def _reset():  # tests only
    engine._reset()
