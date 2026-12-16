"""The SSH tunnel (cdc_flight/sources/postgres/ssh_tunnel.py) against an in-process SSH server (paramiko's
server mode): host-key pinning, key handling, the forward, its failures and their fixed
messages. The documented sshd configuration is tested by the ssh-tunnel CI job
(tests/test_ssh_sshd.py)."""

import base64
import io
import logging
import os
import socket
import threading
import time
from dataclasses import dataclass

import paramiko
import pytest
from conftest import FAILURE_SECTIONS
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from cdc_flight.core.runtime import fdwait
from cdc_flight.core.tunnel import ssh as engine
from cdc_flight.sources.postgres import ca as pg_ca
from cdc_flight.sources.postgres import connect as pg_connect
from cdc_flight.sources.postgres import ssh_tunnel

USER = "cdc_tunnel"
SECRET = "cdc_ssh"


def ed25519_pem(password=None):
    encryption = (
        serialization.BestAvailableEncryption(password)
        if password
        else serialization.NoEncryption()
    )
    return (
        ed25519.Ed25519PrivateKey.generate()
        .private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, encryption)
        .decode()
    )


def paramiko_key(pem):
    return paramiko.Ed25519Key.from_private_key(io.StringIO(pem))


def pem_of(key):
    out = io.StringIO()
    key.write_private_key(out)
    return out.getvalue()


def line(key):
    """A known_hosts-style line for a host key; RSA keys are named ssh-rsa there."""
    return f"{key.get_name().replace('rsa-sha2-512', 'ssh-rsa')} {key.get_base64()}"


def b64(text):
    return base64.b64encode(text.encode()).decode()


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    ssh_tunnel._reset()
    pg_ca._reset()
    monkeypatch.delenv(ssh_tunnel.key_variable(SECRET), raising=False)
    yield
    ssh_tunnel._reset()
    pg_ca._reset()


class Echo:
    """A TCP server echoing each connection: the "database"."""

    def __init__(self):
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.peers = []
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                conn, peer = self.sock.accept()
            except OSError:
                return
            self.peers.append(peer)
            threading.Thread(target=self.echo, args=(conn,), daemon=True).start()

    @staticmethod
    def echo(conn):
        with conn:
            try:
                while data := conn.recv(65536):
                    conn.sendall(data)
            except OSError:  # the tunnel closed the connection (a test's point)
                pass


class Handler(paramiko.ServerInterface):
    def __init__(self, server):
        self.server = server
        self.dest = {}

    def get_allowed_auths(self, username):
        return "publickey"

    def check_auth_publickey(self, username, key):
        self.server.auth_attempts += 1
        ok = username == USER and key.asbytes() == self.server.authorized.asbytes()
        return paramiko.AUTH_SUCCESSFUL if ok else paramiko.AUTH_FAILED

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def check_channel_direct_tcpip_request(self, chanid, origin, destination):
        if tuple(destination) not in self.server.permit:
            return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED
        self.dest[chanid] = tuple(destination)
        return paramiko.OPEN_SUCCEEDED


SERVERS = []  # every bastion this worker started, for paramiko_trace's failure report


class Server:
    """An SSH server with these host keys, one authorized key and a permitopen list."""

    def __init__(self, host_keys, authorized, permit, kex=None):
        SERVERS.append(self)
        self.host_keys, self.authorized, self.permit = host_keys, authorized, set(permit)
        self.kex = kex  # the key exchanges this server offers (None: paramiko's defaults)
        self.auth_attempts = 0
        self.transports = []
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self.session, args=(conn,), daemon=True).start()

    def session(self, conn):
        transport = paramiko.Transport(conn)
        self.transports.append(transport)
        for key in self.host_keys:
            transport.add_server_key(key)
        if self.kex:
            transport.get_security_options().kex = self.kex
        handler = Handler(self)
        try:
            transport.start_server(server=handler)
        except (paramiko.SSHException, EOFError, OSError):
            return
        while transport.is_active():
            chan = transport.accept(timeout=0.5)
            if chan is None:
                continue
            dest = handler.dest[chan.get_id()]
            try:
                upstream = socket.create_connection(dest)
            except OSError:
                chan.close()
                continue
            threading.Thread(target=pump, args=(chan, upstream), daemon=True).start()

    def kill(self):
        for transport in self.transports:
            transport.close()


def pump(chan, sock):
    ends = {chan: sock, sock: chan}
    poller = fdwait.Poller(ends)  # poll: test_fdwait runs this bastion with fds above 1023
    try:
        while ends:
            for src in poller.ready(0.5):
                if src not in ends:
                    continue
                data = src.recv(65536)
                if not data:
                    del ends[src]
                    poller.remove(src)
                    continue
                ends[src].sendall(data)
    except (OSError, EOFError):
        pass
    finally:
        for end in (chan, sock):
            try:
                end.close()
            except (OSError, EOFError):
                pass


@dataclass
class Setup:
    server: Server
    echo: Echo
    client_pem: str

    def settings(self, host_key=None, port=None, user=USER):
        return dict(
            host="127.0.0.1",
            port=port or self.server.port,
            user=user,
            host_key=host_key or line(self.server.host_keys[0]),
            secret=SECRET,
        )

    def bake(self, monkeypatch, **kw):
        ssh_tunnel.bake(self.settings(**kw))
        monkeypatch.setenv(ssh_tunnel.key_variable(SECRET), b64(self.client_pem))


def setup(host_keys=None, permit=None, authorized=None, kex=None):
    client_pem = ed25519_pem()
    host_keys = host_keys or [paramiko_key(ed25519_pem())]
    echo = Echo()
    authorized = authorized or paramiko_key(client_pem)
    permit = permit if permit is not None else [("127.0.0.1", echo.port)]
    return Setup(Server(host_keys, authorized, permit, kex), echo, client_pem)


def roundtrip(port, payload=b"select 1"):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(payload)
        return sock.recv(65536)


# --- settings ---------------------------------------------------------------------------


def test_settings_are_checked_and_normalised():
    key = paramiko_key(ed25519_pem())
    good = dict(host="bastion.example.com", port=22, user=USER, host_key=line(key), secret=SECRET)
    assert ssh_tunnel.check_settings(good) == good
    spaced = dict(good, host_key=f"  {line(key)}\n")
    assert ssh_tunnel.check_settings(spaced)["host_key"] == line(key)
    bad = [
        dict(good, host="bad host"),
        dict(good, host=""),
        dict(good, port=0),
        dict(good, port=70000),
        dict(good, port="22"),
        dict(good, port=True),
        dict(good, user="-root"),
        dict(good, user="a b"),
        dict(good, secret="cdc-ssh"),
        dict(good, host_key=line(key) + "\n" + line(key)),
        dict(good, host_key=line(key) + " comment"),
        dict(good, host_key="rsa-sha2-512 " + key.get_base64()),
        dict(good, host_key="ssh-ed25519 notbase64!"),
        dict(good, host_key="ssh-rsa " + key.get_base64()),  # the blob names ssh-ed25519
        {k: v for k, v in good.items() if k != "secret"},
        dict(good, extra=1),
    ]
    for settings in bad:
        with pytest.raises(ValueError):
            ssh_tunnel.check_settings(settings)


def test_the_fingerprint_is_openssh_s():
    key = paramiko.RSAKey.generate(2048)
    kind, blob = ssh_tunnel.parse_host_key(line(key))
    assert kind == "ssh-rsa"
    assert ssh_tunnel.fingerprint(blob) == key.fingerprint


def test_bake_repeats_only_identically():
    s = setup()
    ssh_tunnel.bake(s.settings())
    ssh_tunnel.bake(s.settings())
    with pytest.raises(ssh_tunnel.TunnelConfigError, match="already baked"):
        ssh_tunnel.bake(s.settings(port=2222))


# --- the key -------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["ed25519", "rsa", "rsa3072", "ecdsa", "ecdsa384"])
def test_a_key_is_read_once_and_removed_from_the_environment(kind):
    """Ed25519 (the default), and the types setup-manual.md offers for stricter policies."""
    pem = {
        "ed25519": ed25519_pem,
        "rsa": lambda: pem_of(paramiko.RSAKey.generate(2048)),
        "rsa3072": lambda: pem_of(paramiko.RSAKey.generate(3072)),
        "ecdsa": lambda: pem_of(paramiko.ECDSAKey.generate()),
        "ecdsa384": lambda: pem_of(paramiko.ECDSAKey.generate(bits=384)),
    }[kind]()
    environ = {ssh_tunnel.key_variable(SECRET): b64(pem)}
    key = ssh_tunnel.load_key(SECRET, environ)
    assert key.can_sign()
    assert environ == {}


def errors(value):
    environ = {ssh_tunnel.key_variable(SECRET): value} if value is not None else {}
    with pytest.raises(ssh_tunnel.TunnelConfigError) as exc:
        ssh_tunnel.load_key(SECRET, environ)
    return exc.value


def test_a_protected_key_is_refused_with_e5():
    pem = ed25519_pem(password=b"secret")
    error = errors(b64(pem))
    assert str(error) == ssh_tunnel.E5.format(secret=SECRET)
    assert error.__context__ is None and error.__cause__ is None


@pytest.mark.parametrize(
    "value",
    [None, "", "not base64!", b64("garbage"), b64(ed25519_pem()[:200]), b64("\x00\x01")],
)
def test_an_unreadable_key_is_refused_with_e6(value):
    error = errors(value)
    assert str(error) == ssh_tunnel.E6.format(secret=SECRET)
    assert error.__context__ is None and error.__cause__ is None


def test_no_key_material_reaches_any_output(capsys, caplog):
    """E5 and E6 with a canary key: no base64 or PEM fragment of it in stdout, stderr or logs."""
    pem = ed25519_pem(password=b"pw")
    for value in (b64(pem), b64(pem[:300]), b64(pem.replace("A", "!"))):
        error = errors(value)
        text = str(error) + repr(error.args)
        out = capsys.readouterr()
        captured = text + out.out + out.err + caplog.text
        body = "".join(pem.splitlines()[1:-1])
        for i in range(0, len(body) - 16, 16):
            assert body[i : i + 16] not in captured
        assert value[8:40] not in captured


# --- paramiko's records on a failed forward (the E7 triage) -------------------------------------


def _state(transport):
    if transport is None:
        return "none"
    error = transport.saved_exception
    # Type and repr only: how the transport's thread ended (EOFError: the peer's EOF or a local
    # close(); ConnectionResetError, SSHException and the like: what broke it).
    return f"active={transport.is_active()} saved_exception={type(error).__name__}: {error!r}"


@pytest.fixture
def paramiko_trace(monkeypatch, request):
    """paramiko's DEBUG records and both transports' state, shown only if the test fails.

    The tunnel silences the "paramiko" logger on every open (engine._paramiko: CRITICAL, no
    propagation), because its records can carry key material. This wraps that call and re-enables
    DEBUG into a per-test buffer afterwards. Propagation stays off, so nothing reaches pytest's log
    capture or stderr, and the buffer holds only this test's throwaway keys' sessions. Teardown
    restores the logger. DEBUG formatting on paramiko's threads shifts timing: if E7 stops
    appearing once this is on, record that rather than calling it fixed."""
    logger = logging.getLogger("paramiko")
    saved = (logger.level, logger.propagate)
    buffer = io.StringIO()
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(
        logging.Formatter(
            "%(relativeCreated)9.1f %(threadName)s %(name)s %(levelname)s %(message)s"
        )
    )
    real = engine._paramiko

    def traced():
        module = real()
        logger.setLevel(logging.DEBUG)
        if handler not in logger.handlers:
            logger.addHandler(handler)
        return module

    monkeypatch.setattr(engine, "_paramiko", traced)
    first = len(SERVERS)

    def report():
        tunnel = engine._tunnel
        lines = [f"client: {_state(tunnel.transport if tunnel else None)}"]
        for i, server in enumerate(SERVERS[first:]):
            lines += [f"bastion {i}.{j}: {_state(t)}" for j, t in enumerate(server.transports)]
        return "\n".join(lines) + "\n" + buffer.getvalue()

    request.node.stash.setdefault(FAILURE_SECTIONS, []).append(("paramiko trace", report))
    yield buffer
    logger.removeHandler(handler)
    logger.setLevel(saved[0])
    logger.propagate = saved[1]


def test_the_tunnel_silences_paramiko_after_it_opens(monkeypatch):
    """No paramiko record leaves the process: its records can carry key material."""
    s = setup()
    s.bake(monkeypatch)
    ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    logger = logging.getLogger("paramiko")
    assert logger.level == logging.CRITICAL and logger.propagate is False


def test_paramiko_trace_records_a_thread_error_after_the_open(monkeypatch, paramiko_trace):
    """The trace sees what the silenced logger would drop: an ERROR from another thread, after
    the open, as paramiko's transport thread logs a socket exception."""
    s = setup()
    s.bake(monkeypatch)
    assert roundtrip(ssh_tunnel.local_port("127.0.0.1", s.echo.port)) == b"select 1"
    thread = threading.Thread(
        target=logging.getLogger("paramiko.transport").error, args=("Socket exception: probe",)
    )
    thread.start()
    thread.join()
    assert "ERROR Socket exception: probe" in paramiko_trace.getvalue()
    assert "DEBUG" in paramiko_trace.getvalue()  # the transport threads' own records


def test_without_the_trace_a_thread_error_after_the_open_is_dropped(monkeypatch, caplog):
    s = setup()
    s.bake(monkeypatch)
    ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    logging.getLogger("paramiko.transport").error("Socket exception: probe")
    assert "probe" not in caplog.text


# --- the forward ---------------------------------------------------------------------------


def test_the_forward_carries_bytes_both_ways(monkeypatch, capsys, paramiko_trace):
    s = setup()
    s.bake(monkeypatch)
    port = ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert roundtrip(port) == b"select 1"
    assert roundtrip(port, b"x" * 200_000 + b"!")[:5] == b"xxxxx"
    assert ssh_tunnel.local_port("127.0.0.1", s.echo.port) == port  # one tunnel per process
    assert os.environ.get(ssh_tunnel.key_variable(SECRET)) is None
    _, blob = ssh_tunnel.parse_host_key(s.settings()["host_key"])
    assert capsys.readouterr().err == (
        f"postgres via=ssh bastion_port={s.server.port} host_key={ssh_tunnel.fingerprint(blob)} "
        "kex=mlkem768x25519-sha256\n"
    )


def test_a_large_transfer_arrives_whole(monkeypatch):
    s = setup()
    s.bake(monkeypatch)
    port = ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    payload = os.urandom(3_000_000)
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        threading.Thread(target=sock.sendall, args=(payload,), daemon=True).start()
        got = b""
        while len(got) < len(payload):
            got += sock.recv(1 << 20)
    assert got == payload


@pytest.mark.parametrize("pinned", ["ssh-ed25519", "ssh-rsa"])
def test_the_pinned_type_is_negotiated_on_a_multi_key_server(monkeypatch, pinned):
    ed, rsa = paramiko_key(ed25519_pem()), paramiko.RSAKey.generate(2048)
    s = setup(host_keys=[rsa, ed])
    key = ed if pinned == "ssh-ed25519" else rsa
    s.bake(monkeypatch, host_key=line(key))
    assert roundtrip(ssh_tunnel.local_port("127.0.0.1", s.echo.port)) == b"select 1"


def test_a_wrong_host_key_is_refused_before_auth(monkeypatch):
    s = setup()
    other = paramiko_key(ed25519_pem())
    s.bake(monkeypatch, host_key=line(other))
    with pytest.raises(ssh_tunnel.TunnelError) as exc:
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    presented = ssh_tunnel.fingerprint(s.server.host_keys[0].asbytes())
    pinned = ssh_tunnel.fingerprint(other.asbytes())
    assert str(exc.value) == ssh_tunnel.E2.format(presented=presented, pinned=pinned)
    assert s.server.auth_attempts == 0
    assert not isinstance(exc.value, ssh_tunnel.TunnelConfigError)


def test_a_bastion_without_the_pinned_type_is_e2(monkeypatch):
    s = setup(host_keys=[paramiko.RSAKey.generate(2048)])
    pinned = paramiko_key(ed25519_pem())
    s.bake(monkeypatch, host_key=line(pinned))
    with pytest.raises(ssh_tunnel.TunnelError) as exc:
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert str(exc.value) == ssh_tunnel.E2.format(
        presented="no ssh-ed25519 key", pinned=ssh_tunnel.fingerprint(pinned.asbytes())
    )
    assert s.server.auth_attempts == 0


def test_a_rejected_key_is_e3(monkeypatch):
    s = setup(authorized=paramiko_key(ed25519_pem()))
    s.bake(monkeypatch)
    with pytest.raises(ssh_tunnel.TunnelError, match="rejected the tunnel key for user cdc_tunnel"):
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)


def test_an_unreachable_bastion_is_e1(monkeypatch):
    s = setup()
    closed = socket.create_server(("127.0.0.1", 0))
    port = closed.getsockname()[1]
    closed.close()
    s.bake(monkeypatch, port=port)
    with pytest.raises(ssh_tunnel.TunnelError) as exc:
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert str(exc.value) == ssh_tunnel.E1.format(port=port)


def test_a_refused_forward_is_e4(monkeypatch):
    s = setup(permit=[])
    s.bake(monkeypatch)
    with pytest.raises(ssh_tunnel.TunnelError) as exc:
        ssh_tunnel.probe("127.0.0.1", s.echo.port)
    assert str(exc.value) == ssh_tunnel.E4.format(user=USER)
    # A connection through the forward: libpq would see a closed socket; the refusal count
    # rose, so connect names the bastion.
    before = ssh_tunnel.refusals()
    with socket.create_connection(("127.0.0.1", engine._tunnel.port), timeout=5) as sock:
        assert sock.recv(10) == b""
    deadline = time.monotonic() + 5
    while ssh_tunnel.forward_refused(before) is None and time.monotonic() < deadline:
        time.sleep(0.05)
    assert str(ssh_tunnel.forward_refused(before)) == ssh_tunnel.E4.format(user=USER)


def test_a_dead_transport_closes_every_forwarded_socket(monkeypatch, capsys, paramiko_trace):
    s = setup()
    s.bake(monkeypatch)
    port = ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    sock.sendall(b"ping")
    assert sock.recv(10) == b"ping"
    s.server.kill()
    started = time.monotonic()
    assert sock.recv(10) == b""  # EOF, not a hang
    assert time.monotonic() - started < 5
    with pytest.raises(ssh_tunnel.TunnelError, match="closed during the run"):
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert ssh_tunnel.E7 in capsys.readouterr().err


def test_a_second_target_is_refused(monkeypatch):
    s = setup()
    s.bake(monkeypatch)
    ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    with pytest.raises(ssh_tunnel.TunnelConfigError):
        ssh_tunnel.local_port("127.0.0.2", s.echo.port)


def test_without_the_extra_the_tunnel_is_e10(monkeypatch):
    import builtins

    real = builtins.__import__

    def no_paramiko(name, *args, **kwargs):
        if name == "paramiko":
            raise ImportError(name)
        return real(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_paramiko)
    with pytest.raises(ssh_tunnel.TunnelConfigError) as exc:
        ssh_tunnel.load_key(SECRET, {})
    assert str(exc.value) == ssh_tunnel.E10


# --- the DSN target and the connection options ---------------------------------------------


@pytest.mark.parametrize(
    "options",
    [
        {"host": "a.example.com,b.example.com"},
        {"host": "db.example.com", "port": "5432,5433"},
        {"host": "db.example.com", "hostaddr": "10.0.0.1"},
        {"host": "db.example.com", "service": "x"},
        {"host": ""},
        {"host": "/var/run/postgresql"},
        {"host": "localhost"},
        {"host": "db.example.com", "port": "abc"},
    ],
)
def test_the_dsn_needs_one_host_name(options):
    with pytest.raises(ssh_tunnel.TunnelConfigError) as exc:
        ssh_tunnel.check_target(options)
    assert str(exc.value) == ssh_tunnel.E8


@pytest.mark.parametrize(
    "host",
    [
        "db.abc.us-east-1.rds.amazonaws.com",
        "DB.ABC.US-EAST-1.RDS.AMAZONAWS.COM",
        "db.abc.us-east-1.rds.amazonaws.com.",
        "db.abc.cn-north-1.rds.amazonaws.com.cn",
        "db.abcdefghij.supabase.co",
    ],
)
def test_a_provider_host_behind_a_tunnel_needs_a_ca(host):
    with pytest.raises(ssh_tunnel.TunnelConfigError) as exc:
        ssh_tunnel.check_target({"host": host})
    assert str(exc.value) == ssh_tunnel.E9
    pg_ca.bake(next(iter(pg_ca.CAS)))
    assert ssh_tunnel.check_target({"host": host}) == (host, 5432)


def test_other_hosts_keep_the_require_floor():
    assert ssh_tunnel.check_target({"host": "db.internal", "port": "6000"}) == ("db.internal", 6000)
    assert ssh_tunnel.check_target({"host": "127.0.0.1"}, allow_local=True) == ("127.0.0.1", 5432)


@dataclass
class Config:
    dsn: str
    allow_local: bool = False


def options_for(monkeypatch, dsn, settings=None):
    s = settings or dict(
        host="bastion.example.com",
        port=22,
        user=USER,
        host_key=line(paramiko_key(ed25519_pem())),
        secret=SECRET,
    )
    ssh_tunnel.bake(s)
    monkeypatch.setattr(ssh_tunnel, "local_port", lambda host, port: 61234)
    monkeypatch.setattr(pg_connect, "connection_settings", lambda config, options: options)
    return pg_connect.connection_options(Config(dsn))


def test_the_options_go_to_the_forward_and_keep_the_host(monkeypatch, capsys):
    options = options_for(
        monkeypatch, "host=db.internal port=5433 dbname=d channel_binding=require"
    )
    assert options["host"] == "db.internal"
    assert options["hostaddr"] == "127.0.0.1"
    assert options["port"] == "61234"
    assert options["sslmode"] == "require"
    assert options["channel_binding"] == "require"
    assert capsys.readouterr().err == "postgres tls=require ca=none via=ssh\n"


def test_a_baked_ca_still_forces_verify_full_through_the_tunnel(monkeypatch):
    pg_ca.bake(next(iter(pg_ca.CAS)))
    options = options_for(monkeypatch, "host=db.abc.us-east-1.rds.amazonaws.com sslmode=disable")
    assert options["sslmode"] == "verify-full"
    assert options["sslrootcert"] == pg_ca.ca_file()
    assert options["host"] == "db.abc.us-east-1.rds.amazonaws.com"
    assert options["hostaddr"] == "127.0.0.1"


def test_without_a_tunnel_the_options_are_unchanged(monkeypatch):
    monkeypatch.setattr(pg_connect, "connection_settings", lambda config, options: options)
    options = pg_connect.connection_options(Config("host=db.internal"))
    assert "hostaddr" not in options and "port" not in options


def test_the_tunnel_errors_are_refused_connections():
    """psycopg2.OperationalError: every handler treats a tunnel failure as it treats a
    refused PostgreSQL connection today."""
    import psycopg2

    assert issubclass(ssh_tunnel.TunnelError, psycopg2.OperationalError)
    assert issubclass(ssh_tunnel.TunnelConfigError, ssh_tunnel.TunnelError)


# --- PostgreSQL through the tunnel ---------------------------------------------------------


@pytest.mark.postgres
def test_postgres_through_the_tunnel(monkeypatch, pg_dsn):
    from psycopg2.extensions import parse_dsn

    target = parse_dsn(pg_dsn)
    host, port = target.get("host", "127.0.0.1"), int(target.get("port", 5432))
    s = setup(permit=[(host, port)])
    s.bake(monkeypatch)
    monkeypatch.setattr(pg_connect, "connection_settings", lambda config, options: options)
    con = pg_connect.connect(Config(pg_dsn, allow_local=True))
    try:
        assert pg_connect.query(con, "SELECT 1") == [(1,)]
        assert con.info.host == host
    finally:
        con.close()
    assert engine._tunnel is not None and engine._tunnel.port is not None


def test_a_failed_first_open_is_reported_again_not_as_a_missing_key(monkeypatch):
    """The key leaves the environment at the first attempt: a later connection in the same
    run gets that attempt's error again (E1 here), with no second knock on the bastion."""
    s = setup()
    closed = socket.create_server(("127.0.0.1", 0))
    port = closed.getsockname()[1]
    closed.close()
    s.bake(monkeypatch, port=port)
    with pytest.raises(ssh_tunnel.TunnelError) as first:
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    attempts = []
    monkeypatch.setattr(engine.Tunnel, "open", lambda self: attempts.append(1))
    with pytest.raises(ssh_tunnel.TunnelError) as second:
        ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert str(second.value) == str(first.value) == ssh_tunnel.E1.format(port=port)
    assert attempts == []


def test_a_channel_on_a_dead_transport_is_a_drop_not_a_refusal(monkeypatch):
    s = setup()
    s.bake(monkeypatch)
    ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    tunnel = engine._tunnel
    tunnel.transport.close()
    before = ssh_tunnel.refusals()
    assert tunnel.channel() is None
    assert ssh_tunnel.refusals() == before and tunnel.dead
    with pytest.raises(engine.TunnelError) as exc:  # the engine's own Tunnel, not the facade
        tunnel.probe()
    assert str(exc.value) == ssh_tunnel.E7


def test_the_base_package_imports_without_the_extra():
    """A source without a tunnel installs no paramiko: every module still imports."""
    import subprocess
    import sys

    probe = (
        "import builtins, importlib, pkgutil\n"
        "real = builtins.__import__\n"
        "def block(name, *a, **k):\n"
        "    if name.split('.')[0] in ('paramiko', 'cryptography', 'nacl', 'bcrypt'):\n"
        "        raise ImportError(name)\n"
        "    return real(name, *a, **k)\n"
        "builtins.__import__ = block\n"
        "import cdc_flight\n"
        "for m in pkgutil.iter_modules(cdc_flight.__path__):\n"
        "    if not m.ispkg:\n"
        "        importlib.import_module('cdc_flight.' + m.name)\n"
        "print('ok')\n"
    )
    out = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True)
    assert out.stdout.strip() == "ok", out.stderr[-2000:]


def test_preflight_probes_the_tunnel_instead_of_resolving_the_host(monkeypatch):
    """With a tunnel, the bastion resolves the database host (often a private name): preflight
    never runs its Flight-side IPv4 check of the host, and probes the tunnel first instead."""
    from cdc_flight.core.runtime.config import IngestConfig
    from cdc_flight.sources.postgres import preflight

    ssh_tunnel.bake(
        dict(
            host="bastion.example.com",
            port=22,
            user=USER,
            host_key=line(paramiko_key(ed25519_pem())),
            secret=SECRET,
        )
    )
    probed = []

    def probe(host, port):
        probed.append((host, port))
        raise ssh_tunnel.TunnelError(ssh_tunnel.E1.format(port=22))

    monkeypatch.setattr(ssh_tunnel, "probe", probe)
    monkeypatch.setattr(preflight, "ipv4_refusal", lambda *a: pytest.fail("resolved the host"))
    monkeypatch.setattr(preflight, "connect", lambda *a, **k: pytest.fail("connected"))
    dsn = "host=db.internal.example port=5432 dbname=shop user=cdc password=x"
    config = IngestConfig("shop", "slot", "pub", ("public.t",), dsn=dsn)
    with pytest.raises(preflight.PreflightError) as exc:
        preflight.check(config)
    assert str(exc.value) == ssh_tunnel.E1.format(port=22)
    assert probed == [("db.internal.example", 5432)]


def test_a_post_quantum_key_exchange_raises_no_warning(monkeypatch):
    """paramiko offers mlkem768x25519-sha256 first: a server that has it agrees on it."""
    s = setup()
    s.bake(monkeypatch)
    ssh_tunnel.local_port("127.0.0.1", s.echo.port)
    assert engine._tunnel.kex == "mlkem768x25519-sha256"
    assert ssh_tunnel.kex_warning() is None


def test_a_classical_key_exchange_is_reported_and_warned(monkeypatch, capsys):
    """A bastion without ML-KEM (OpenSSH before 9.9) still works; the log line names its key
    exchange and preflight's warnings say it isn't post-quantum."""
    s = setup(kex=("curve25519-sha256@libssh.org",))
    s.bake(monkeypatch)
    assert roundtrip(ssh_tunnel.local_port("127.0.0.1", s.echo.port)) == b"select 1"
    assert engine._tunnel.kex == "curve25519-sha256@libssh.org"
    assert "kex=curve25519-sha256@libssh.org\n" in capsys.readouterr().err
    assert ssh_tunnel.kex_warning() == (
        "the SSH tunnel's key exchange (curve25519-sha256@libssh.org) isn't post-quantum: an "
        "OpenSSH 9.9 or later bastion uses mlkem768x25519-sha256 (docs/setup-manual.md, Bastion host)"
    )


def test_without_a_tunnel_there_is_no_kex_warning():
    assert ssh_tunnel.kex_warning() is None


@pytest.mark.parametrize("kind", ["ecdsa384", "rsa3072"])
def test_the_stricter_key_types_authenticate(monkeypatch, kind):
    """setup-manual.md's alternatives to Ed25519 work end to end, not just load."""
    key = (
        paramiko.ECDSAKey.generate(bits=384)
        if kind == "ecdsa384"
        else paramiko.RSAKey.generate(3072)
    )
    s = setup(authorized=key)
    s.client_pem = pem_of(key)
    s.bake(monkeypatch)
    assert roundtrip(ssh_tunnel.local_port("127.0.0.1", s.echo.port)) == b"select 1"


def test_a_failing_kex_report_never_breaks_the_connection(monkeypatch, paramiko_trace):
    """The report runs on paramiko's thread: if it fails, the tunnel still opens, and the
    name stays unknown (which preflight warns about)."""
    s = setup()
    s.bake(monkeypatch)
    real = engine._transport_class

    def failing(paramiko_module):
        class Failing(real(paramiko_module)):
            @property
            def _kex_info(self):  # what the report reads after paramiko picks the engine
                if self.kex_engine is not None:
                    raise RuntimeError("boom")
                return paramiko_module.Transport._kex_info

        return Failing

    monkeypatch.setattr(engine, "_transport_class", failing)
    assert roundtrip(ssh_tunnel.local_port("127.0.0.1", s.echo.port)) == b"select 1"
    assert engine._tunnel.kex == "unknown"
    assert "(unknown) isn't post-quantum" in ssh_tunnel.kex_warning()
