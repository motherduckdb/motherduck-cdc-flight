"""A customer's CA file baked into the PostgreSQL Flights (--pg-ca-file, a deploy file's
pg_ca_file; pg_ca.check_file / bake_pem). Certificates are throwaway, made here."""

import ast
import datetime
import hashlib
import ssl

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from cdc_flight.deploy import build_flight
from cdc_flight.sources.postgres import ca as pg_ca

SHA = "0" * 40
NOW = datetime.datetime.now(datetime.timezone.utc)


@pytest.fixture(autouse=True)
def fresh():
    pg_ca._reset()
    yield
    pg_ca._reset()


def cert(name, *, issuer=None, ca=True, start=-1, days=3650):
    """(certificate PEM, key): self-signed unless `issuer` (cert, key) is given."""
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    signer_name, signer_key = (subject, key) if issuer is None else (issuer[0].subject, issuer[1])
    built = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(signer_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(NOW + datetime.timedelta(days=start))
        .not_valid_after(NOW + datetime.timedelta(days=days))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        .sign(signer_key, hashes.SHA256())
    )
    return built, key


def pem(c):
    return c.public_bytes(serialization.Encoding.PEM).decode()


@pytest.fixture(scope="module")
def chain():
    root = cert("Test Root")
    inter = cert("Test Intermediate", issuer=root)
    return root, inter


def test_a_root_normalizes_pins_and_summarizes(chain):
    root, inter = chain
    text = pem(root[0]).replace("\n", "\r\n") + "# a comment\n" + pem(inter[0]) + pem(root[0])
    out, sha, warnings = pg_ca.check_file(text)
    assert out == pem(root[0]) + pem(inter[0])  # LF, re-encoded, the duplicate dropped
    assert sha == hashlib.sha256(out.encode()).hexdigest() and warnings == []
    assert pg_ca.normalize_pem(pem(root[0]) + pem(inter[0])) == (out, sha)  # CRLF = LF
    line = pg_ca.summary(out, sha)
    assert line.startswith(f"file:{sha[:12]}, 2 certificates, earliest expiry ")
    assert line.endswith(f"sha256 {sha}") and "Test Root" not in line


def test_the_named_bundles_normalize_to_their_pinned_text():
    for name in ("rds-us-east-1", "supabase"):
        text, pin = pg_ca.CAS[name]
        assert pg_ca.normalize_pem(text) == (text, pin)


@pytest.mark.parametrize(
    "make, message",
    [
        (lambda r, i: "", "holds no certificate"),
        (lambda r, i: "junk\n", "holds no certificate"),
        (
            lambda r, i: (
                pem(r[0])
                + r[1]
                .private_bytes(
                    serialization.Encoding.PEM,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                )
                .decode()
            ),
            "may hold only certificates; it has a PRIVATE KEY block",
        ),
        (lambda r, i: pem(i[0]), "no self-signed root certificate"),
        (
            lambda r, i: pem(r[0]) + pem(cert("leaf", issuer=r, ca=False)[0]),
            "certificate 2 in the CA file is not a CA certificate",
        ),
        (
            lambda r, i: pem(cert("self-signed leaf", ca=False)[0]),
            "certificate 1 in the CA file is not a CA certificate",
        ),
        (
            lambda r, i: pem(r[0]) + pem(cert("old", start=-20, days=-1)[0]),
            "certificate 2 in the CA file expired on ",
        ),
        (
            lambda r, i: pem(cert("future", start=10)[0]) + pem(r[0]),
            "certificate 1 in the CA file is not valid until ",
        ),
    ],
)
def test_refusals_name_the_position_never_the_contents(chain, make, message):
    root, inter = chain
    with pytest.raises(pg_ca.CAError, match=message) as raised:
        pg_ca.check_file(make(root, inter))
    assert "BEGIN" not in str(raised.value) and "Test" not in str(raised.value)


def test_the_certificate_limit():
    roots = [pem(cert(f"r{i}")[0]) for i in range(pg_ca.FILE_MAX_CERTIFICATES + 1)]
    assert pg_ca.check_file("".join(roots[:-1]))  # 16 are fine
    with pytest.raises(pg_ca.CAError, match="holds 17 certificates; at most 16"):
        pg_ca.check_file("".join(roots))


def test_a_certificate_expiring_soon_builds_with_a_warning(chain):
    soon = cert("soon", days=30)
    _, _, warnings = pg_ca.check_file(pem(soon[0]))
    assert len(warnings) == 1 and warnings[0].startswith("certificate 1 in the CA file expires on ")


def test_bake_pem_checks_its_pin_and_ca_file_writes_the_pem(chain):
    out, sha, _ = pg_ca.check_file(pem(chain[0][0]))
    with pytest.raises(pg_ca.CAError, match="does not match its pinned sha256"):
        pg_ca.bake_pem(out.replace("MI", "MJ", 1), sha)
    with pytest.raises(pg_ca.CAError, match="does not match its pinned sha256"):
        pg_ca.bake_pem(out, "0" * 64)
    assert pg_ca.baked() is None
    pg_ca.bake_pem(out, sha)
    pg_ca.bake_pem(out, sha)  # the same again: a no-op
    assert pg_ca.baked() == f"file:{sha[:12]}"
    with open(pg_ca.ca_file()) as f:
        assert f.read() == out
    with pytest.raises(pg_ca.CAError, match="already baked"):
        pg_ca.bake("rds-us-east-1")


def test_a_named_ca_still_bakes_and_writes(chain):
    pg_ca.bake("supabase")
    with open(pg_ca.ca_file()) as f:
        assert f.read() == pg_ca.SUPABASE_2021_PEM
    out, sha, _ = pg_ca.check_file(pem(chain[0][0]))
    with pytest.raises(pg_ca.CAError, match="already baked"):
        pg_ca.bake_pem(out, sha)


def test_the_stub_bakes_the_file_after_the_tunnel_and_the_plan_never_prints_it(chain):
    text = pem(chain[0][0]) + pem(chain[1][0])
    from cryptography.hazmat.primitives.asymmetric import ed25519

    host_key = (
        ed25519.Ed25519PrivateKey.generate()
        .public_key()
        .public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH)
        .decode()
    )
    ssh = dict(host="bastion.example.com", port=22, user="u", host_key=host_key, secret="s")
    stub = build_flight.stub("ingest", SHA, "0.0.1", pg_ca_file=text, ssh=ssh)
    values = {
        n.targets[0].id: n.value.value
        for n in ast.parse(stub).body
        if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)
    }
    out, sha, _ = pg_ca.check_file(text)
    assert values["PG_CA_PEM"] == out and values["PG_CA_SHA256"] == sha
    assert "PG_CA" not in values  # no named CA
    assert stub.index("pg_ca.bake_pem(PG_CA_PEM, PG_CA_SHA256)") < stub.index(
        "from cdc_flight.cli import main"
    )
    assert stub.index("ssh_tunnel.bake(SSH)") < stub.index("pg_ca.bake_pem(")
    shown = "\n".join(build_flight.literals(stub))
    assert "BEGIN CERTIFICATE" not in shown and f"sha256 {sha}" in shown


def test_build_refusals():
    with pytest.raises(ValueError, match="exclusive"):
        build_flight.stub("ingest", SHA, "0.0.1", pg_ca="supabase", pg_ca_file="x")
    with pytest.raises(ValueError, match="doesn't connect to PostgreSQL"):
        build_flight.stub("apply", SHA, "0.0.1", pg_ca_file="x")
    with pytest.raises(ValueError, match="--pg-ca-file: the CA file holds no certificate"):
        build_flight.stub("ingest", SHA, "0.0.1", pg_ca_file="junk")


def test_the_largest_ca_file_fits_the_flight_source_limit():
    """16 roots, then the stub's size plus the rest of a 64 KB file (as repr() embeds it)
    and an SSH literal stays under the Flight source limit."""
    roots = "".join(pem(cert(f"root {i}")[0]) for i in range(pg_ca.FILE_MAX_CERTIFICATES))
    stub = build_flight.stub("preflight", SHA, "0.0.1", pg_ca_file=roots)
    worst = len(stub) - len(roots) + len(repr("x\n" * (pg_ca.FILE_MAX_BYTES // 2))) + 4096
    assert worst < build_flight.LIMIT


def test_ssl_accepts_the_normalized_bundle_as_cadata(chain):
    out, _, _ = pg_ca.check_file(pem(chain[0][0]) + pem(chain[1][0]))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cadata=out)
    assert len(context.get_ca_certs()) == 2


# --- the deploy file ------------------------------------------------------------------------


def deploy_file(tmp_path, ca_text, *, also=""):
    from test_deploy_flights import CA, source_file

    (tmp_path / "ca").mkdir(exist_ok=True)
    (tmp_path / "ca" / "provider.pem").write_text(ca_text)
    return source_file(tmp_path, **{f'pg_ca = "{CA}"': f'pg_ca_file = "ca/provider.pem"{also}'})


def test_the_deploy_file_names_a_path_and_bakes_the_pem(tmp_path, chain):
    from cdc_flight.deploy import deploy_flights as df

    text = pem(chain[0][0]) + pem(chain[1][0])
    src = df.load_source(deploy_file(tmp_path, text))
    assert src.pg_ca is None and src.pg_ca_file == pg_ca.check_file(text)[0]


def test_both_keys_or_a_bad_file_are_refused(tmp_path, chain):
    from cdc_flight.deploy import deploy_flights as df

    with pytest.raises(df.SourceError, match="exclusive"):
        df.load_source(deploy_file(tmp_path, pem(chain[0][0]), also='\npg_ca = "supabase"'))
    with pytest.raises(df.SourceError, match="pg_ca_file: the CA file has no self-signed root"):
        df.load_source(deploy_file(tmp_path, pem(chain[1][0])))
    path = deploy_file(tmp_path, pem(chain[0][0]))
    (tmp_path / "ca" / "provider.pem").unlink()
    with pytest.raises(df.SourceError, match="pg_ca_file: No such file"):
        df.load_source(path)


def test_the_plan_summarizes_the_ca_and_a_changed_file_changes_the_digest(tmp_path, chain, capsys):
    """C3: the plan's digest is the trust anchor. A CA file changed after the plan was
    approved makes --apply refuse."""
    import re

    from test_deploy_flights import VERSION, FakeMD, run

    from cdc_flight.deploy import deploy_flights as df

    md = FakeMD()
    path = deploy_file(tmp_path, pem(chain[0][0]))
    _, out = run(md, path, capsys=capsys)
    sha = pg_ca.check_file(pem(chain[0][0]))[1]
    assert f"  pg_ca_file: file:{sha[:12]}, 1 certificate, earliest expiry " in out
    assert f"sha256 {sha}" in out and "BEGIN CERTIFICATE" not in out
    approved = re.search(r"^plan digest: (\w+)$", out, re.M).group(1)
    (tmp_path / "ca" / "provider.pem").write_text(pem(chain[0][0]) + pem(chain[1][0]))
    with pytest.raises(SystemExit, match="differs from the approved one"):
        df.main([str(path), "--apply", "--expect", approved], md=md, version=VERSION)
    assert not [c for c in md.calls if isinstance(c, tuple)]


# --- libpq against the baked file -----------------------------------------------------------


def tls_server(tmp_path, chain):
    """A one-connection server that answers PostgreSQL's SSLRequest with 'S' and presents
    a leaf for localhost signed by the intermediate. libpq verifies the chain before it
    sends anything else, so the client's error tells verification apart from what follows."""
    import socket
    import threading

    root, inter = chain
    key = ec.generate_private_key(ec.SECP256R1())
    leaf = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(inter[0].subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(NOW - datetime.timedelta(days=1))
        .not_valid_after(NOW + datetime.timedelta(days=30))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
        .sign(inter[1], hashes.SHA256())
    )
    (tmp_path / "server.pem").write_text(pem(leaf) + pem(inter[0]))
    (tmp_path / "server.key").write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "server.pem", tmp_path / "server.key")
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)

    def serve():
        for _ in range(6):  # three connects; libpq may retry each once
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            with conn:
                try:
                    conn.recv(8)
                    conn.sendall(b"S")
                    with context.wrap_socket(conn, server_side=True) as tls:
                        tls.recv(1024)  # the startup message, if verification passed
                except (OSError, ssl.SSLError):
                    pass

    threading.Thread(target=serve, daemon=True).start()
    return listener


def libpq_verdict(port, ca_path):
    import psycopg2

    try:
        psycopg2.connect(
            host="localhost",
            port=port,
            dbname="x",
            user="x",
            sslmode="verify-full",
            sslrootcert=ca_path,
            gssencmode="disable",
            connect_timeout=5,
        ).close()
    except psycopg2.OperationalError as exc:
        text = str(exc)
        if "certificate verify failed" in text:
            return "certificate"
        # Verified, the stub server then closes after reading the startup message. Any
        # other error (refused, timed out, a dead server thread) is returned as it is.
        if "EOF detected" in text or "server closed the connection unexpectedly" in text:
            return "verified"
        return text
    return "connected"  # the stub server never completes a session


def test_libpq_verifies_through_a_baked_root_and_not_an_intermediate(tmp_path, chain):
    listener = tls_server(tmp_path, chain)
    port = listener.getsockname()[1]
    try:
        # What the build refuses, libpq refuses too: an intermediate alone anchors nothing.
        (tmp_path / "inter.pem").write_text(pem(chain[1][0]))
        assert libpq_verdict(port, str(tmp_path / "inter.pem")) == "certificate"
        (tmp_path / "other.pem").write_text(pem(cert("Another Root")[0]))
        assert libpq_verdict(port, str(tmp_path / "other.pem")) == "certificate"
        # Last, so the server is shown alive after the refusals.
        out, sha, _ = pg_ca.check_file(pem(chain[0][0]))
        pg_ca.bake_pem(out, sha)
        assert libpq_verdict(port, pg_ca.ca_file()) == "verified"
    finally:
        listener.close()


def test_a_tampered_stub_literal_is_listed_not_raised():
    """N2: literals() of a stub whose PG_CA_PEM was edited lists it as invalid."""
    stub = build_flight.stub("ingest", SHA, "0.0.1", pg_ca_file=pg_ca.SUPABASE_2021_PEM)
    broken = stub.replace("-----END CERTIFICATE-----", "-----END CERT-----", 1)
    shown = [x for x in build_flight.literals(broken) if x.startswith("PG_CA_PEM")]
    assert shown == ["PG_CA_PEM = <not a valid CA file: the CA file holds no certificate>"]
