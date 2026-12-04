"""An SSH tunnel to a bastion host, for a database without a public endpoint (docs/flights.md,
"SSH tunnel").

A Flight stub built with `build_flight.py --ssh-*` carries a literal `SSH = {...}` and calls
`bake(SSH)` before the CLI is imported. Every PostgreSQL connection then goes through one local
forward: `pg_connect.connection_options` sets `hostaddr=127.0.0.1` and the forward's port, and
keeps `host`, so `verify-full` and SNI still check the database's own name. Like pg_ca, the
settings are baked, never config: anyone who can run a Flight can override its config, and a
bastion they chose could read the password under `sslmode=require`.

- The bastion's host key is pinned (`host_key`, one known_hosts-style line). Only that key type
  is negotiated, and the key is compared before authenticating.
- The private key is read once from the Flights secret (`<secret>_SSH_PRIVATE_KEY`, the base64
  of an OpenSSH private key file on one line), removed from the environment, kept in memory and
  never written anywhere. A passphrase-protected key is refused.
- Public-key auth only: no agent, no password, no other forwarding, no shell.
- No reconnect inside a run. When the tunnel drops, every PostgreSQL connection fails, as a
  network drop does today; the next run opens a new tunnel.

Messages are fixed texts, never paramiko's (it can echo key material or host names). paramiko
is the `[ssh]` extra, imported only when a tunnel opens.
"""

import base64
import binascii
import hashlib
import os
import re
import select
import socket
import struct
import sys
import threading
import time

import psycopg2

KEY_SUFFIX = "SSH_PRIVATE_KEY"
TIMEOUT = 10  # seconds: TCP connect, key exchange, auth, each channel open
# An SSH keepalive that needs the bastion's reply, every PING_EVERY seconds: an sshd that stops
# answering (its host still ACKing TCP) ends the tunnel within PING_EVERY + PING_TIMEOUT.
PING_EVERY = 15
PING_TIMEOUT = 30
SETTINGS = ("host", "host_key", "port", "secret", "user")
# A pinned key's type -> the host-key algorithms negotiated for it. An `ssh-rsa` key is
# negotiated with the SHA-2 signature algorithms (the SHA-1 one is off in paramiko and OpenSSH).
HOST_KEY_TYPES = {
    "ssh-ed25519": ("ssh-ed25519",),
    "ecdsa-sha2-nistp256": ("ecdsa-sha2-nistp256",),
    "ecdsa-sha2-nistp384": ("ecdsa-sha2-nistp384",),
    "ecdsa-sha2-nistp521": ("ecdsa-sha2-nistp521",),
    "ssh-rsa": ("rsa-sha2-512", "rsa-sha2-256"),
}
# Hosts whose provider has a CA option: behind a tunnel they must be baked with one
# (pg_ca, or a CA file), so the connection verifies the server.
TUNNEL_CA_REQUIRED = (".rds.amazonaws.com", ".rds.amazonaws.com.cn", ".supabase.co")
LOCAL = ("localhost", "127.0.0.1", "::1")
_HOST = re.compile(
    r"(?=.{1,253}\Z)[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*\.?"
)
_USER = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,31}")
_SECRET = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,126}")

E1 = (
    "can't reach the SSH bastion on port {port} from the Flight: admit MotherDuck's Flight "
    "egress addresses for this region on that port"
)
E2 = (
    "the SSH bastion's host key doesn't match the deploy file: it presented {presented}, [ssh] "
    "host_key pins {pinned}. If the bastion's key was changed on purpose, confirm the new "
    "fingerprint with its administrator, then update host_key and redeploy"
)
E3 = (
    "the SSH bastion rejected the tunnel key for user {user}: add the key's public half to that "
    "user's authorized_keys"
)
E4 = (
    "the SSH bastion refused to forward to the database: allow forwarding to the database's host "
    "and port for {user} (PermitOpen)"
)
E5 = (
    "the SSH private key in {secret} is passphrase-protected: store an unencrypted ed25519 key "
    "(base64, one line)"
)
E6 = (
    "the SSH private key in {secret} can't be read: store the base64 of an OpenSSH private key, "
    "on one line"
)
E7 = "the SSH tunnel closed during the run; the next run reconnects"
E8 = "with an SSH tunnel the DSN needs one host name (no hostaddr, no host list)"
E9 = (
    "this database's provider has a CA option: with an SSH tunnel, set pg_ca or pg_ca_file in the "
    "deploy file so the connection verifies the server (verify-full)"
)
E10 = "this Flight's install lacks the ssh extra: redeploy the source's Flights"
# Post-quantum hybrid key exchanges: the internet path to the bastion resists traffic recorded now
# and decrypted later. paramiko offers mlkem768x25519-sha256 first; OpenSSH 9.9 and later agree.
POST_QUANTUM_KEX = (
    "mlkem768x25519-sha256",
    "sntrup761x25519-sha512",
    "sntrup761x25519-sha512@openssh.com",
)
KEX_WARNING = (
    "the SSH tunnel's key exchange ({kex}) isn't post-quantum: an OpenSSH 9.9 or later bastion "
    "uses mlkem768x25519-sha256 (docs/setup.md, Bastion host)"
)


class TunnelError(psycopg2.OperationalError):
    """The tunnel failed to open or dropped: at each connection site, exactly what a refused
    PostgreSQL connection does there. The message is one of the fixed texts above."""


class TunnelConfigError(TunnelError):
    """A setting, key or DSN that can't work (E5, E6, E8, E9, E10): a refusal, never retried."""


_baked = None
_tunnel = None
_failed = None  # the first open's TunnelError: re-raised, never retried in the same run
_lock = threading.Lock()


def parse_host_key(line):
    """(type, blob) of a known_hosts-style `<type> <base64>` line: exactly one key, a type in
    HOST_KEY_TYPES, and a blob that names the same type. ValueError otherwise."""
    fields = str(line).split()
    if len(fields) != 2:
        raise ValueError("ssh host_key must be one '<type> <base64>' line (one key)")
    kind, data = fields
    if kind not in HOST_KEY_TYPES:
        raise ValueError(f"ssh host_key type must be one of {sorted(HOST_KEY_TYPES)}")
    try:
        blob = base64.b64decode(data, validate=True)
        (length,) = struct.unpack(">I", blob[:4])
        named = blob[4 : 4 + length].decode("ascii")
    except (binascii.Error, ValueError, struct.error, UnicodeDecodeError):
        raise ValueError("ssh host_key isn't a valid public key") from None
    if named != kind or len(blob) <= 4 + length:
        raise ValueError("ssh host_key isn't a valid public key")
    return kind, blob


def fingerprint(blob):
    """OpenSSH's SHA256 fingerprint of a public key blob (public: safe to print)."""
    return "SHA256:" + base64.b64encode(hashlib.sha256(blob).digest()).decode().rstrip("=")


def check_settings(settings):
    """The settings, checked and normalised (build and deploy time). ValueError otherwise."""
    if not isinstance(settings, dict) or set(settings) != set(SETTINGS):
        raise ValueError(f"ssh settings must be exactly {list(SETTINGS)}")
    host, port, user, secret = (settings[k] for k in ("host", "port", "user", "secret"))
    if not isinstance(host, str) or not _HOST.fullmatch(host):
        raise ValueError("ssh host must be the bastion's DNS name or IPv4 address")
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError("ssh port must be an integer from 1 to 65535")
    if not isinstance(user, str) or not _USER.fullmatch(user):
        raise ValueError("ssh user must be a user name (letters, digits, _ . -)")
    if not isinstance(secret, str) or not _SECRET.fullmatch(secret):
        raise ValueError("ssh secret must be a Flights secret name")
    kind, blob = parse_host_key(settings["host_key"])
    host_key = f"{kind} {base64.b64encode(blob).decode()}"
    return dict(host=host, host_key=host_key, port=port, secret=secret, user=user)


def key_variable(secret):
    """The environment variable the private key arrives in (the secret's key, prefixed)."""
    return f"{secret}_{KEY_SUFFIX}"


def bake(settings):
    """Called once by a stub built with --ssh-*, before anything connects. Repeating the same
    settings is a no-op; different ones raise."""
    global _baked
    try:
        checked = check_settings(settings)
    except ValueError as exc:
        raise TunnelConfigError(str(exc)) from None
    if _baked is not None and _baked != checked:
        raise TunnelConfigError("ssh tunnel settings already baked differently")
    _baked = checked


def baked():
    return _baked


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


def _paramiko():
    try:
        import paramiko
    except ImportError:
        paramiko = None
    if paramiko is None:
        raise TunnelConfigError(E10)
    # Nothing of paramiko's reaches stderr or run logs (its records can carry key material).
    import logging

    logger = logging.getLogger("paramiko")
    logger.setLevel(logging.CRITICAL)
    logger.propagate = False
    if not logger.handlers:
        logger.addHandler(logging.NullHandler())
    return paramiko


def load_key(secret, environ=os.environ):
    """The private key from `<secret>_SSH_PRIVATE_KEY`, popped from the environment. Errors
    are raised outside any except block, so no library exception rides along as context."""
    paramiko = _paramiko()
    value = environ.pop(key_variable(secret), None)
    key, protected = None, False
    text = None
    if value:
        try:
            text = base64.b64decode("".join(value.split()), validate=True).decode("ascii")
        except (binascii.Error, ValueError, UnicodeDecodeError):
            text = None
    if text:
        import io

        for cls in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
            try:
                key = cls.from_private_key(io.StringIO(text))
                break
            except paramiko.PasswordRequiredException:
                protected = True
                break
            except Exception:  # noqa: BLE001 - any parse failure is E6, never its text
                continue
    if protected:
        raise TunnelConfigError(E5.format(secret=secret))
    if key is None:
        raise TunnelConfigError(E6.format(secret=secret))
    return key


def _transport_class(paramiko):
    """paramiko's Transport, recording the key exchange it agrees on. paramiko keeps the agreed
    engine only until the new keys are in use, then drops it (and both KEXINITs), so the name is
    read right after it picks the engine: the first name we offered whose engine that is
    (curve25519's two names share one). paramiko is pinned exactly; tests cover this."""

    class Transport(paramiko.Transport):
        agreed_kex = "unknown"

        def _parse_kex_init(self, m):
            super()._parse_kex_init(m)
            # This runs on paramiko's thread: a failure here would abort the connection, so
            # the report never raises (it stays "unknown", which preflight warns about).
            try:
                engine = type(self.kex_engine)
                for name in self.get_security_options().kex:
                    if self._kex_info.get(name) is engine:
                        self.agreed_kex = name
                        break
            except Exception:  # noqa: BLE001 - reporting only
                pass

    return Transport


def _keepalive(sock):
    """TCP keepalives on the bastion socket: a silent bastion fails the run in about a minute,
    not at the Flight's runtime limit (paramiko's own keepalive expects no reply)."""
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    for name, value in (
        ("TCP_KEEPIDLE", 30),
        ("TCP_KEEPINTVL", 10),
        ("TCP_KEEPCNT", 3),
        ("TCP_USER_TIMEOUT", 60_000),
    ):
        if hasattr(socket, name):
            sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, name), value)


class Tunnel:
    """One SSH transport and one local listener forwarding to (db_host, db_port)."""

    def __init__(self, settings, key, target):
        self.settings = settings
        self.key = key
        self.target = target
        self.transport = None
        self.listener = None
        self.port = None
        self.refusals = 0
        self.dead = False
        self.kex = None  # the agreed key exchange's name, once open
        self._closing = threading.Event()
        self._clients = set()
        self._clients_lock = threading.Lock()

    def open(self):
        paramiko = _paramiko()
        s = self.settings
        kind, pinned = parse_host_key(s["host_key"])
        reached, sock = False, None
        try:
            # IPv4 only (Flights have no IPv6 egress), resolved once.
            family, kind_, proto, _, address = socket.getaddrinfo(
                s["host"], s["port"], socket.AF_INET, socket.SOCK_STREAM
            )[0]
            sock = socket.socket(family, kind_, proto)
            sock.settimeout(TIMEOUT)
            sock.connect(address)
            reached = True
        except OSError:
            if sock is not None:
                sock.close()
        if not reached:
            raise TunnelError(E1.format(port=s["port"]))
        _keepalive(sock)
        transport = _transport_class(paramiko)(sock)
        self.transport = transport
        transport.get_security_options().key_types = HOST_KEY_TYPES[kind]
        failure = None
        try:
            transport.start_client(timeout=TIMEOUT)
        except paramiko.SSHException as exc:
            # The text is only inspected, never shown: no key of the pinned type is on offer.
            failure = "no_key" if "host key" in str(exc) else "kex"
        except (OSError, EOFError):
            failure = "io"
        if failure == "no_key":
            self.close()
            raise TunnelError(E2.format(presented=f"no {kind} key", pinned=fingerprint(pinned)))
        if failure:
            self.close()
            raise TunnelError(E1.format(port=s["port"]))
        self.kex = transport.agreed_kex
        remote = transport.get_remote_server_key()
        name = "ssh-rsa" if remote.get_name().startswith("rsa-sha2-") else remote.get_name()
        if (name, remote.asbytes()) != (kind, pinned):
            presented = fingerprint(remote.asbytes())
            self.close()
            raise TunnelError(E2.format(presented=presented, pinned=fingerprint(pinned)))
        authenticated = False
        try:
            transport.auth_publickey(s["user"], self.key)
            authenticated = transport.is_authenticated()
        except (paramiko.SSHException, OSError, EOFError):
            pass
        if not authenticated:
            self.close()
            raise TunnelError(E3.format(user=s["user"]))
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(16)
        self.listener = listener
        self.port = listener.getsockname()[1]
        for target in (self._accept, self._monitor):
            threading.Thread(target=target, daemon=True).start()
        print(
            f"postgres via=ssh bastion_port={s['port']} host_key={fingerprint(pinned)} "
            f"kex={self.kex}",
            file=sys.stderr,
            flush=True,
        )
        return self

    def channel(self):
        """A direct-tcpip channel to the target, or None (counted as a refusal)."""
        try:
            return self.transport.open_channel(
                "direct-tcpip", self.target, ("127.0.0.1", self.port or 0), timeout=TIMEOUT
            )
        except Exception:  # noqa: BLE001 - ChannelException, SSHException, EOF: refused
            if self.transport.is_active():
                with self._clients_lock:
                    self.refusals += 1
            else:
                self.died()  # a dropped tunnel (E7), not a refused forward (E4)
            return None

    def probe(self):
        """Open and close one channel: E4 when the bastion won't forward to the database."""
        chan = self.channel()
        if chan is None and self.dead:
            raise TunnelError(E7)
        if chan is None:
            raise TunnelError(E4.format(user=self.settings["user"]))
        chan.close()

    def _accept(self):
        while not self._closing.is_set():
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            chan = self.channel()
            if chan is None:
                client.close()
                continue
            with self._clients_lock:
                self._clients.add(client)
            threading.Thread(target=self._pump, args=(client, chan), daemon=True).start()

    def _pump(self, client, chan):
        ends = {client: chan, chan: client}
        try:
            while ends and not self._closing.is_set():
                ready, _, _ = select.select(list(ends), [], [], 1.0)
                for source in ready:
                    data = source.recv(65536)
                    target = ends[source]
                    if data:
                        target.sendall(data)
                        continue
                    del ends[source]
                    if target is chan:
                        chan.shutdown_write()
                    else:
                        target.shutdown(socket.SHUT_WR)
        except (OSError, EOFError, ValueError):
            pass
        except Exception:  # noqa: BLE001 - a paramiko error ends this connection only
            pass
        finally:
            for end in (chan, client):
                try:
                    end.close()
                except Exception:  # noqa: BLE001
                    pass
            with self._clients_lock:
                self._clients.discard(client)

    def _monitor(self):
        """When the transport dies or the bastion stops answering, close every forwarded
        socket, so libpq sees EOF at once rather than waiting out the Flight's runtime."""
        due = time.monotonic() + PING_EVERY
        while not self._closing.wait(1.0):
            if self.transport.is_active() and time.monotonic() >= due:
                if not self._ping():
                    self.transport.close()
                due = time.monotonic() + PING_EVERY
            if not self.transport.is_active():
                self.died()
                return

    def _ping(self):
        """True if the bastion answers a keepalive@openssh.com request within PING_TIMEOUT
        (sshd answers with a failure, which counts: any reply means it's alive)."""
        answered = threading.Event()

        def ask():
            try:
                self.transport.global_request("keepalive@openssh.com", wait=True)
            except Exception:  # noqa: BLE001 - a dead transport: no answer
                return
            answered.set()

        threading.Thread(target=ask, daemon=True).start()
        return answered.wait(PING_TIMEOUT)

    def died(self):
        """The transport is gone: say so once (E7) and close every forwarded socket."""
        with self._clients_lock:
            first, self.dead = not self.dead, True
        if first:
            print(E7, file=sys.stderr, flush=True)
        self._close_clients()

    def _close_clients(self):
        with self._clients_lock:
            clients, self._clients = list(self._clients), set()
        for client in clients:
            try:
                client.shutdown(socket.SHUT_RDWR)
                client.close()
            except OSError:
                pass

    def close(self):
        self._closing.set()
        if self.listener is not None:
            try:
                self.listener.close()
            except OSError:
                pass
        self._close_clients()
        if self.transport is not None:
            self.transport.close()


def _open(target):
    global _tunnel, _failed
    if _baked is None:
        raise TunnelConfigError("no SSH tunnel is baked into this Flight")
    with _lock:
        if _failed is not None:
            # The key left the environment at the first attempt: report that attempt's
            # failure again rather than a missing key, and don't knock on the bastion twice.
            raise _failed
        if _tunnel is None:
            try:
                key = load_key(_baked["secret"])
                tunnel = Tunnel(_baked, key, target)
                tunnel.open()
            except TunnelError as exc:
                _failed = exc
                raise
            import atexit

            atexit.register(tunnel.close)
            _tunnel = tunnel
        elif _tunnel.target != target:
            raise TunnelConfigError(E8)
        if _tunnel.dead or not _tunnel.transport.is_active():
            _tunnel.died()
            raise TunnelError(E7)
        return _tunnel


def local_port(host, port):
    """The local forward's port to (host, port), opening the tunnel on first use."""
    return _open((host, port)).port


def probe(host, port):
    """preflight: open the tunnel (E1, E2, E3, E5, E6, E10), then one channel (E4)."""
    _open((host, port)).probe()


def kex_warning():
    """preflight's warning when the open tunnel's key exchange isn't post-quantum, else None."""
    if _tunnel is None or _tunnel.kex in POST_QUANTUM_KEX:
        return None
    return KEX_WARNING.format(kex=_tunnel.kex)


def refusals():
    """Channel opens the bastion refused so far (0 without a tunnel). A connection that fails
    after this rose was refused by the bastion (E4), not by the database."""
    return _tunnel.refusals if _tunnel is not None else 0


def forward_refused(before):
    """E4 as a TunnelError if a channel was refused since `before`, else None."""
    if _tunnel is not None and _tunnel.refusals > before:
        return TunnelError(E4.format(user=_baked["user"]))
    return None


def _reset():  # tests only
    global _baked, _tunnel, _failed
    if _tunnel is not None:
        _tunnel.close()
    _baked = _tunnel = _failed = None
