"""The Setup Flight's `reach` probe (sources/postgres/probe.py) against an in-process fake server:
it answers PostgreSQL's SSLRequest with S and a TLS handshake, or with N, or closes. A test CA and
certificates are made here, so nothing depends on a PostgreSQL with TLS."""

import datetime
import socket
import ssl
import threading

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from cdc_flight.sources.postgres import probe


def _name(common):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common)])


def _pem(cert):
    return cert.public_bytes(serialization.Encoding.PEM).decode()


def _key_pem(key):
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


def make_ca(common="probe test CA"):
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(common))
        .issuer_name(_name(common))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    return key, cert


def make_leaf(ca_key, ca_cert, dns_name):
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(dns_name))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(dns_name)]), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return key, cert


class FakeServer:
    """One connection at a time on 127.0.0.1: reads the 8-byte SSLRequest, then `mode`:
    "tls" (S, then a handshake with the given certificate), "no_tls" (N) or "close"."""

    def __init__(self, tmp_path, mode, leaf=None):
        self.mode = mode
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.requests = []
        self.context = None
        if leaf is not None:
            key, cert = leaf
            (tmp_path / "leaf.pem").write_text(_pem(cert) + _key_pem(key))
            self.context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            self.context.load_cert_chain(tmp_path / "leaf.pem")
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        con, _ = self.sock.accept()
        with con:
            con.settimeout(5)
            data = b""
            while len(data) < 8:
                chunk = con.recv(8 - len(data))
                if not chunk:
                    return
                data += chunk
            self.requests.append(data)
            if self.mode == "close":
                return
            if self.mode == "no_tls":
                con.sendall(b"N")
                return
            con.sendall(b"S")
            try:
                with self.context.wrap_socket(con, server_side=True) as tls:
                    self.after = tls.recv(1)  # the probe closes: nothing more arrives
            except (ssl.SSLError, OSError):
                pass

    def close(self):
        self.thread.join(5)
        self.sock.close()


@pytest.fixture
def ca():
    return make_ca()


def run_probe(tmp_path, mode, *, ca=None, leaf_name="db.example.test", host="db.example.test",
              trusted=None):  # fmt: skip
    leaf = make_leaf(*ca, leaf_name) if ca else None
    server = FakeServer(tmp_path, mode, leaf)
    real = socket.create_connection

    def connect(address, timeout=None):  # the host name resolves to the fake server
        return real(("127.0.0.1", server.port), timeout=timeout)

    pem = _pem((trusted or ca)[1]) if (trusted or ca) else None
    try:
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(probe.socket, "create_connection", connect)
            return probe.tls_probe(host, 5432, pem, timeout=5), server
    finally:
        server.close()


def test_a_trusted_certificate_for_the_host_passes(tmp_path, ca):
    out, server = run_probe(tmp_path, "tls", ca=ca)
    assert out == dict(tcp=True, tls=True, name_match=True, code="reach_ok")
    assert server.requests == [probe.SSL_REQUEST]  # SSLRequest only: no startup, no login


def test_a_certificate_for_another_name_is_a_name_mismatch(tmp_path, ca):
    out, _ = run_probe(tmp_path, "tls", ca=ca, leaf_name="other.example.test")
    assert out == dict(tcp=True, tls=True, name_match=False, code="reach_name_mismatch")


def test_a_certificate_from_another_ca_is_untrusted(tmp_path, ca):
    out, _ = run_probe(tmp_path, "tls", ca=ca, trusted=make_ca("another CA"))
    assert out == dict(tcp=True, tls=False, name_match=False, code="reach_untrusted")


def test_a_server_without_tls(tmp_path):
    out, _ = run_probe(tmp_path, "no_tls")
    assert out == dict(tcp=True, tls=False, name_match=False, code="reach_no_tls")


def test_a_server_that_closes(tmp_path):
    out, _ = run_probe(tmp_path, "close")
    assert out == dict(tcp=True, tls=False, name_match=False, code="reach_tcp_failed")


def test_a_closed_port():
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    out = probe.tls_probe("127.0.0.1", port, None, timeout=2)
    assert out == dict(tcp=False, tls=False, name_match=False, code="reach_tcp_failed")
