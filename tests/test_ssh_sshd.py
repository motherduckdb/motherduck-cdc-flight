"""The SSH tunnel through OpenSSH configured as docs/setup-manual.md documents (compose profile `ssh`,
tests/ssh/): a PostgreSQL server only the compose network reaches, verify-full through the
tunnel, the path proven by the server's own view of its client, and each failure's message.

Runs with CDC_TEST_SSH_DIR (tests/ssh/make-keys.sh's output) and CDC_TEST_SSH_PROJECT (the
compose project); CDC_TEST_SSH_PORT is the bastion's published port (default 55722). The
ssh-tunnel CI job sets them; skipped otherwise.
"""

import base64
import os
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import psycopg2
import pytest

from cdc_flight.core.tunnel import ssh as engine
from cdc_flight.sources.postgres import connect as pg_connect
from cdc_flight.sources.postgres import ssh_tunnel
from cdc_flight.sources.postgres.replication import ReplicationStream

pytestmark = pytest.mark.ssh

DIR = os.environ.get("CDC_TEST_SSH_DIR")
PROJECT = os.environ.get("CDC_TEST_SSH_PROJECT")
PORT = int(os.environ.get("CDC_TEST_SSH_PORT", "55722"))
if not (DIR and PROJECT):
    # The ssh-tunnel CI job sets CDC_REQUIRE_SSH=1: missing settings fail there, never skip.
    if os.environ.get("CDC_REQUIRE_SSH") == "1":
        pytest.fail(
            "CDC_REQUIRE_SSH=1 but CDC_TEST_SSH_DIR or CDC_TEST_SSH_PROJECT is unset", pytrace=False
        )
    pytest.skip(
        "needs the ssh compose profile (CDC_TEST_SSH_DIR, CDC_TEST_SSH_PROJECT)",
        allow_module_level=True,
    )

USER, SECRET = "cdc_tunnel", "cdc_ssh"
PASSWORD = "dbname=cdc_phase0 user=postgres password=phase0-local-only"


def dsn(host="pg.test", port=5432, sslmode="verify-full"):
    return f"host={host} port={port} {PASSWORD} sslmode={sslmode} sslrootcert={DIR}/ca.crt"


@dataclass
class Config:
    dsn: str
    allow_local: bool = False


def compose(*args):
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, "--profile", "ssh", *args],
        capture_output=True, text=True, check=True, timeout=120,
    ).stdout  # fmt: skip


def host_key(kind):
    return " ".join(
        compose("exec", "-T", "ssh-bastion", "cat", f"/etc/ssh/ssh_host_{kind}_key.pub").split()[:2]
    )


def network_ip(service):
    (cid,) = compose("ps", "-q", service).split()
    template = "{{range $k, $v := .NetworkSettings.Networks}}{{$k}}={{$v.IPAddress}} {{end}}"
    out = subprocess.run(
        ["docker", "inspect", "-f", template, cid], capture_output=True, text=True, check=True
    ).stdout
    return dict(pair.split("=") for pair in out.split())[f"{PROJECT}_sshnet"]


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    ssh_tunnel._reset()
    monkeypatch.setattr(pg_connect, "connection_settings", lambda config, options: options)
    yield
    ssh_tunnel._reset()


def bake(monkeypatch, kind="ed25519", key_file="client", line=None):
    ssh_tunnel.bake(
        dict(host="127.0.0.1", port=PORT, user=USER, host_key=line or host_key(kind), secret=SECRET)
    )
    key = base64.b64encode(Path(DIR, key_file).read_bytes()).decode()
    monkeypatch.setenv(ssh_tunnel.key_variable(SECRET), key)


def test_verify_full_through_the_tunnel_reaches_the_unpublished_server(monkeypatch):
    bake(monkeypatch)
    con = pg_connect.connect(Config(dsn()))
    try:
        client, server = pg_connect.query(
            con, "SELECT host(inet_client_addr()), host(inet_server_addr())"
        )[0]
        assert con.info.ssl_in_use
    finally:
        con.close()
    # The server's own view: its client is the bastion, and its address is its own (the
    # standby same-server check compares this), never the Flight's loopback forward.
    assert client == network_ip("ssh-bastion")
    # OpenSSH 9.9 offers ML-KEM, which paramiko prefers: the tunnel is post-quantum.
    assert engine._tunnel.kex == "mlkem768x25519-sha256"
    assert ssh_tunnel.kex_warning() is None
    assert server == network_ip("ssh-pg") and server != "127.0.0.1"


def test_a_direct_connection_is_not_the_bastion(monkeypatch):
    """The negative control: without the tunnel, the server sees another client address (on
    Linux a runner can route to the bridge, so the address, not reachability, is the proof)."""
    try:
        con = psycopg2.connect(dsn(host=network_ip("ssh-pg"), sslmode="require"), connect_timeout=5)
    except psycopg2.OperationalError:
        pytest.skip("the compose network isn't routable from here")
    try:
        (client,) = pg_connect.query(con, "SELECT host(inet_client_addr())")[0]
    finally:
        con.close()
    assert client != network_ip("ssh-bastion")


def test_a_replication_session_goes_through_the_tunnel(monkeypatch):
    bake(monkeypatch)
    stream = ReplicationStream(pg_connect.connection_options(Config(dsn())))
    try:
        assert stream.show("wal_level") == "logical"
    finally:
        stream.conn.finish()


def test_verify_full_checks_the_dsn_host_through_the_tunnel(monkeypatch):
    bake(monkeypatch)
    with pytest.raises(psycopg2.OperationalError) as exc:
        pg_connect.connect(Config(dsn(host="wrong.test")))
    assert not isinstance(exc.value, ssh_tunnel.TunnelError)  # the certificate, not the tunnel


@pytest.mark.parametrize("kind", ["ed25519", "rsa"])
def test_either_pinned_type_connects_to_the_multi_key_bastion(monkeypatch, kind):
    bake(monkeypatch, kind=kind)
    con = pg_connect.connect(Config(dsn()))
    con.close()


def auth_lines():
    return compose("logs", "ssh-bastion").count("publickey")


def test_a_wrong_pin_is_refused_before_any_auth(monkeypatch):
    rsa = host_key("rsa")
    before = auth_lines()
    bake(monkeypatch, line="ssh-ed25519 " + host_key("ed25519").split()[1][:-8] + "AAAAAAAA")
    with pytest.raises(ssh_tunnel.TunnelError, match="host key doesn't match"):
        pg_connect.connect(Config(dsn()))
    time.sleep(1)
    assert auth_lines() == before
    assert rsa  # the bastion has both types


def test_an_unauthorized_key_is_e3(monkeypatch, tmp_path):
    other = tmp_path / "other"
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(other)], check=True)
    ssh_tunnel.bake(
        dict(host="127.0.0.1", port=PORT, user=USER, host_key=host_key("ed25519"), secret=SECRET)
    )
    monkeypatch.setenv(
        ssh_tunnel.key_variable(SECRET), base64.b64encode(other.read_bytes()).decode()
    )
    with pytest.raises(ssh_tunnel.TunnelError, match="rejected the tunnel key"):
        pg_connect.connect(Config(dsn()))


def test_a_port_permitopen_doesnt_name_is_e4(monkeypatch):
    bake(monkeypatch)
    with pytest.raises(ssh_tunnel.TunnelError) as exc:
        pg_connect.connect(Config(dsn(port=5433)))
    assert str(exc.value) == ssh_tunnel.E4.format(user=USER)


def test_a_silent_bastion_fails_the_connection_within_a_bound(monkeypatch):
    """docker pause: sshd stops answering while its kernel still ACKs TCP, so TCP keepalives
    see nothing. The SSH keepalive that needs a reply ends the transport, and the forward
    closes the client: libpq fails, never hangs."""
    bake(monkeypatch)
    con = pg_connect.connect(Config(dsn()))
    failed = {}

    def sleep():
        try:
            pg_connect.query(con, "SET statement_timeout = 0")
            pg_connect.query(con, "SELECT pg_sleep(600)")
        except psycopg2.Error as exc:
            failed["after"] = time.monotonic() - started
            failed["error"] = exc

    started = time.monotonic()
    worker = threading.Thread(target=sleep, daemon=True)
    worker.start()
    time.sleep(2)
    compose("pause", "ssh-bastion")
    try:
        worker.join(120)
    finally:
        compose("unpause", "ssh-bastion")
    assert "after" in failed, "the connection hung behind a silent bastion"
    assert failed["after"] < ssh_tunnel.PING_EVERY + ssh_tunnel.PING_TIMEOUT + 15


def test_a_logical_stream_starts_reads_and_closes_through_the_tunnel(monkeypatch):
    """START_REPLICATION, the XLogData of an insert committed after it on a second tunnelled
    connection, and close(): every libpq wait of the stream, through the in-process forward,
    within a bound (a blocking call holding the GIL would stall the forward)."""
    bake(monkeypatch)
    options = pg_connect.connection_options(Config(dsn()))
    setup = pg_connect.connect(Config(dsn()))
    slot, publication = "cdc_ssh_stream", "cdc_ssh_pub"
    try:
        pg_connect.query(setup, "DROP TABLE IF EXISTS ssh_stream")
        pg_connect.query(setup, "CREATE TABLE ssh_stream (id int PRIMARY KEY)")
        pg_connect.query(setup, f"DROP PUBLICATION IF EXISTS {publication}")
        pg_connect.query(setup, f"CREATE PUBLICATION {publication} FOR TABLE ssh_stream")
        pg_connect.query(
            setup,
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name = %s",
            [slot],
        )
        pg_connect.query(setup, "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", [slot])
        stream = ReplicationStream(options)
        started = time.monotonic()
        try:
            stream.start(slot, 0, publication)
            # Ingest's pattern: a change committed on another tunnelled connection while
            # the stream is open arrives through the same forward.
            pg_connect.query(setup, "INSERT INTO ssh_stream VALUES (1)")
            messages = []
            while time.monotonic() - started < 30 and not any(
                m.payload[:1] == b"I" for m in messages
            ):
                message = stream.read(timeout=1.0)
                if message is not None:
                    messages.append(message)
            assert any(m.payload[:1] == b"I" for m in messages), [m.payload[:1] for m in messages]
        finally:
            stream.close()
        assert not stream.streaming
        assert time.monotonic() - started < 30
    finally:
        pg_connect.query(
            setup,
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name = %s",
            [slot],
        )
        pg_connect.query(setup, f"DROP PUBLICATION IF EXISTS {publication}")
        pg_connect.query(setup, "DROP TABLE IF EXISTS ssh_stream")
        setup.close()
