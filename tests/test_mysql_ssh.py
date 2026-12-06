"""The MySQL lane through the SSH bastion (compose profile `ssh`, service ssh-mysql): TLS verifies
the DSN's host name through the tunnel, never the forward's address.

A MySQL client dials and verifies the same `host`, so a naive tunnel would verify "127.0.0.1".
The mechanism MySQL sources use instead: a PyMySQL Connection whose host is the DSN's name, built
with defer_connect=True, then connect(sock=<a socket to the tunnel>), so TLS checks the
certificate against that name. Proven here against mysql.test, with two negatives: a target the
certificate doesn't name (wrong-mysql.test), and verifying the forward's own address.

Runs with the ssh-tunnel CI job's CDC_TEST_SSH_DIR and CDC_TEST_SSH_PROJECT (tests/ssh/make-keys.sh
also writes mysql.test's certificate); CDC_TEST_SSH_PORT is the bastion's port (default 55722).
"""

import base64
import os
import socket
import ssl
import subprocess
import threading

import pytest

pytestmark = [pytest.mark.ssh, pytest.mark.mysql]

DIR = os.environ.get("CDC_TEST_SSH_DIR")
PROJECT = os.environ.get("CDC_TEST_SSH_PROJECT")
PORT = int(os.environ.get("CDC_TEST_SSH_PORT", "55722"))

USER = "cdc_tunnel"
ARGS = dict(user="root", password="phase0-local-only", database="cdc_phase0", port=3306)


def compose(*args):
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, "--profile", "ssh", *args],
        capture_output=True, text=True, check=True, timeout=120,
    ).stdout  # fmt: skip


def network_ip(service):
    (cid,) = compose("ps", "-q", service).split()
    template = "{{range $k, $v := .NetworkSettings.Networks}}{{$k}}={{$v.IPAddress}} {{end}}"
    out = subprocess.run(
        ["docker", "inspect", "-f", template, cid], capture_output=True, text=True, check=True
    ).stdout
    return dict(pair.split("=") for pair in out.split())[f"{PROJECT}_sshnet"]


@pytest.fixture(scope="module")
def transport():
    """An SSH session to the bastion as the tunnel user, its ed25519 host key pinned. Skipped
    here, not at module level: a module-level skip is reported even where the markers deselect
    these tests, and the nightly and replica jobs fail on any unexpected skip."""
    if not (DIR and PROJECT):
        # The ssh-tunnel CI job sets CDC_REQUIRE_SSH=1: missing settings fail there, never skip.
        if os.environ.get("CDC_REQUIRE_SSH") == "1":
            pytest.fail("CDC_REQUIRE_SSH=1 but CDC_TEST_SSH_DIR or CDC_TEST_SSH_PROJECT is unset")
        pytest.skip("needs the ssh compose profile (CDC_TEST_SSH_DIR, CDC_TEST_SSH_PROJECT)")
    import paramiko

    line = compose("exec", "-T", "ssh-bastion", "cat", "/etc/ssh/ssh_host_ed25519_key.pub")
    kind, blob = line.split()[:2]
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.RejectPolicy())
    key = paramiko.PKey.from_type_string(kind, base64.b64decode(blob))
    client.get_host_keys().add(f"[127.0.0.1]:{PORT}", kind, key)
    client.connect(
        "127.0.0.1",
        port=PORT,
        username=USER,
        key_filename=os.path.join(DIR, "client"),
        allow_agent=False,
        look_for_keys=False,
        timeout=15,
    )
    yield client.get_transport()
    client.close()


def forward(transport, target):
    """A connected local socket whose bytes go to target:3306 through the bastion (direct-tcpip)."""
    channel = transport.open_channel("direct-tcpip", (target, 3306), ("127.0.0.1", 0), timeout=15)
    ours, theirs = socket.socketpair()

    def pump(read, write):
        try:
            while data := read(65536):
                write(data)
        except OSError:
            pass
        finally:
            for close in (channel.close, theirs.close):
                try:
                    close()
                except OSError:
                    pass

    threading.Thread(target=pump, args=(theirs.recv, channel.sendall), daemon=True).start()
    threading.Thread(target=pump, args=(channel.recv, theirs.sendall), daemon=True).start()
    return ours


def connect_through(sock, host):
    import pymysql

    context = ssl.create_default_context(cafile=os.path.join(DIR, "ca.crt"))
    conn = pymysql.Connection(host=host, ssl=context, defer_connect=True, **ARGS)
    conn.connect(sock=sock)
    return conn


def test_tls_verifies_the_dsn_name_through_the_tunnel(transport):
    with connect_through(forward(transport, "mysql.test"), "mysql.test") as conn:
        with conn.cursor() as cur:
            cur.execute("SHOW SESSION STATUS LIKE 'Ssl_version'")
            assert cur.fetchone()[1].startswith("TLSv1.")
            # The server sees the bastion as its client: the path really is the tunnel.
            cur.execute(
                "SELECT host FROM information_schema.processlist WHERE id = CONNECTION_ID()"
            )
            assert cur.fetchone()[0].rsplit(":", 1)[0] == network_ip("ssh-bastion")


@pytest.mark.parametrize(
    "target,host",
    [
        ("wrong-mysql.test", "wrong-mysql.test"),  # a name the certificate doesn't carry
        ("mysql.test", "127.0.0.1"),  # a naive tunnel verifying the forward's address
    ],
)
def test_a_name_the_certificate_lacks_is_refused_through_the_tunnel(transport, target, host):
    import pymysql

    with pytest.raises(pymysql.err.OperationalError) as refused:
        connect_through(forward(transport, target), host)
    assert "CERTIFICATE_VERIFY_FAILED" in refused.value.args[1]
