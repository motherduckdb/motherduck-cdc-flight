"""The password-only form end to end against real PostgreSQL: a split-mode SOURCE_CONNECT bake with
verify-full and a pg_ca_file CA, through a real TLS handshake, password authentication, and an
ingest run.

The CI and local PostgreSQL have no TLS, so a small proxy terminates TLS in front of it: it answers
PostgreSQL's SSLRequest, presents a leaf for localhost signed by a CA made here (never committed),
and forwards the decrypted stream to the real server. libpq verifies the chain and the host name
before it sends the startup message, exactly as against a TLS server.
"""

import dataclasses
import datetime
import os
import select
import socket
import ssl
import struct
import threading

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from psycopg2.extensions import parse_dsn
from test_backfill import populated  # noqa: F401 (fixture)
from test_pg_ca_file import cert, pem

from cdc_flight.core.log.ingest import run_once
from cdc_flight.core.runtime import source_connect
from cdc_flight.sources.postgres import ca as pg_ca
from cdc_flight.sources.postgres.adapter import PostgresAdapter

LOCAL = pytest.mark.parametrize("stores", ["local"], indirect=True)
SSL_REQUEST, GSSENC_REQUEST = 80877103, 80877104
NOW = datetime.datetime.now(datetime.timezone.utc)


@pytest.fixture(autouse=True)
def fresh():
    pg_ca._reset()
    source_connect._reset()
    yield
    pg_ca._reset()
    source_connect._reset()


def leaf_for_localhost(root, tmp_path):
    key = ec.generate_private_key(ec.SECP256R1())
    leaf = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(root[0].subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(NOW - datetime.timedelta(days=1))
        .not_valid_after(NOW + datetime.timedelta(days=30))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
        .sign(root[1], hashes.SHA256())
    )
    (tmp_path / "leaf.pem").write_text(pem(leaf))
    (tmp_path / "leaf.key").write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "leaf.pem", tmp_path / "leaf.key")
    context.set_alpn_protocols(["postgresql"])
    return context


class TlsProxy:
    """Terminates TLS for libpq and forwards each connection to the real server (plaintext)."""

    def __init__(self, context, backend):
        self.context, self.backend = context, backend
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.tls_sessions = 0
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            while True:  # GSSENCRequest gets 'N', then libpq sends its SSLRequest
                length, code = struct.unpack("!II", conn.recv(8, socket.MSG_WAITALL))
                if code == GSSENC_REQUEST:
                    conn.sendall(b"N")
                    continue
                if code != SSL_REQUEST:
                    conn.close()  # a client that skipped TLS: refused, as a TLS-only server
                    return
                conn.sendall(b"S")
                break
            tls = self.context.wrap_socket(conn, server_side=True)
            self.tls_sessions += 1
            backend = socket.create_connection(self.backend)
            self._pump(tls, backend)
        except (OSError, ssl.SSLError, struct.error):
            conn.close()

    @staticmethod
    def _pump(tls, backend):
        try:
            while True:
                ready = [tls] if tls.pending() else select.select([tls, backend], [], [], 30)[0]
                if not ready:
                    return
                for side in ready:
                    data = side.recv(65536)
                    if not data:
                        return
                    (backend if side is tls else tls).sendall(data)
        except (OSError, ssl.SSLError):
            return
        finally:
            backend.close()
            tls.close()

    def close(self):
        self.listener.close()


@LOCAL
@pytest.mark.postgres
def test_the_password_only_form_connects_with_verify_full_and_ingests(stores, populated, tmp_path):  # noqa: F811
    source, _, ingest, log, _ = populated
    real = parse_dsn(os.environ["CDC_TEST_PG_DSN"])
    root = cert("Split Form Test Root")
    proxy = TlsProxy(leaf_for_localhost(root, tmp_path), (real["host"], int(real["port"])))
    try:
        # The stub's bakes: the CA file (pg_ca_file) and the connection (SOURCE_CONNECT).
        text, sha, _ = pg_ca.check_file(pem(root[0]))
        pg_ca.bake_pem(text, sha)
        source_connect.bake(dict(form="libpq", host="localhost", port=proxy.port,
                                 dbname=real["dbname"], user=real["user"], sslmode="verify-full",
                                 password_env="cdc_pg_PASSWORD"))  # fmt: skip
        dsn = source_connect.dsn({"cdc_pg_PASSWORD": real["password"]}, "CDC_PG_DSN")
        assert "password" in parse_dsn(dsn)
        # allow_local only lifts the localhost host guard and the default sslmode; the bake sets
        # verify-full and the baked CA forces it, so the connection verifies the chain.
        split = dataclasses.replace(ingest, dsn=dsn, allow_local=True)
        from cdc_flight.sources.postgres.connect import connection_options

        options = connection_options(split)
        assert (options["sslmode"], options["sslrootcert"]) == ("verify-full", pg_ca.ca_file())
        assert run_once(split, log, adapter=PostgresAdapter()).status == "drained"
        assert proxy.tls_sessions >= 1  # every connection went through verified TLS
        # A wrong password is refused by the server, through the same path.
        bad = dataclasses.replace(
            split, dsn=source_connect.assemble(source_connect.baked(), "wrong-password")
        )
        with pytest.raises(Exception) as exc:
            run_once(bad, log, adapter=PostgresAdapter())
        assert "wrong-password" not in str(exc.value)
    finally:
        proxy.close()


@LOCAL
@pytest.mark.postgres
def test_another_ca_is_refused_before_any_password_is_sent(stores, populated, tmp_path):  # noqa: F811
    _, _, ingest, log, _ = populated
    real = parse_dsn(os.environ["CDC_TEST_PG_DSN"])
    proxy = TlsProxy(
        leaf_for_localhost(cert("Proxy Root"), tmp_path), (real["host"], int(real["port"]))
    )
    try:
        text, sha, _ = pg_ca.check_file(pem(cert("A Different Root")[0]))
        pg_ca.bake_pem(text, sha)
        source_connect.bake(dict(form="libpq", host="localhost", port=proxy.port,
                                 dbname=real["dbname"], user=real["user"], sslmode="verify-full",
                                 password_env="cdc_pg_PASSWORD"))  # fmt: skip
        dsn = source_connect.dsn({"cdc_pg_PASSWORD": real["password"]}, "CDC_PG_DSN")
        with pytest.raises(Exception) as exc:
            run_once(dataclasses.replace(ingest, dsn=dsn, allow_local=True), log,
                     adapter=PostgresAdapter())  # fmt: skip
        assert "certificate verify failed" in str(exc.value)
    finally:
        proxy.close()
