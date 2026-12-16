"""The MySQL test lane's smoke test (compose profile `mysql`, the mysql CI job): the server is
configured for binlog CDC, TLS verifies the server's name (VERIFY_IDENTITY), plaintext is
refused, and a row round-trips with GTIDs advancing. A misconfigured image fails here, loudly,
before any MySQL source test runs on it.

Runs with CDC_TEST_MYSQL_DSN (mysql://user:password@host:port/database) and CDC_TEST_MYSQL_CA
(the test CA, tests/mysql/make-certs.sh's ca.crt); the mysql CI job sets both, plus
CDC_REQUIRE_MYSQL=1 so a missing server fails instead of skipping.
"""

import os
import re
import socket
import ssl
import uuid
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
IMAGE = re.compile(r"mysql:8\.(0|4)\.\d+@sha256:[0-9a-f]{64}")


def connection_args(dsn):
    """PyMySQL's arguments for the one DSN form MySQL sources accept."""
    url = urlsplit(dsn)
    if url.scheme != "mysql" or not url.hostname:
        raise ValueError("CDC_TEST_MYSQL_DSN must be mysql://user:password@host:port/database")
    return dict(
        host=url.hostname,
        port=url.port or 3306,
        user=unquote(url.username or ""),
        password=unquote(url.password or ""),
        database=url.path.lstrip("/") or None,
    )


def tls_context():
    ca = os.getenv("CDC_TEST_MYSQL_CA")
    if not ca:
        pytest.fail("CDC_TEST_MYSQL_CA (the test CA) is required with CDC_TEST_MYSQL_DSN")
    context = ssl.create_default_context(cafile=ca)  # CERT_REQUIRED and check_hostname
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    return context


def connect(dsn, **overrides):
    import pymysql

    return pymysql.connect(**{**connection_args(dsn), "ssl": tls_context(), **overrides})


def verified_through(sock, host, dsn):
    """Connect over an already-connected socket while verifying the certificate against `host`:
    PyMySQL wraps the socket with server_hostname=host. This is how a source verifies the DSN's
    host name through an SSH tunnel's forward (a design note for MySQL sources)."""
    import pymysql

    conn = pymysql.Connection(
        **{**connection_args(dsn), "host": host}, ssl=tls_context(), defer_connect=True
    )
    conn.connect(sock=sock)
    return conn


def variables(conn, *names):
    with conn.cursor() as cur:
        cur.execute("SELECT " + ", ".join(f"@@GLOBAL.{n}" for n in names))
        return dict(zip(names, cur.fetchone()))


def test_the_lane_images_are_pinned_by_tag_and_digest():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    prefix = "${CDC_IMAGE_PREFIX:-}"  # the registry (compose.yaml's header)
    images = {
        name: s["image"].removeprefix(prefix)
        for name, s in services.items()
        if s.get("image", "").removeprefix(prefix).startswith("mysql")
    }
    assert set(images) == {"mysql84", "mysql80", "ssh-mysql"}
    assert all(IMAGE.fullmatch(image) for image in images.values()), images
    assert images["ssh-mysql"] == images["mysql84"]


@pytest.mark.mysql
def test_the_server_is_configured_for_binlog_cdc(mysql_dsn):
    with connect(mysql_dsn) as conn:
        got = variables(
            conn,
            "log_bin",
            "binlog_format",
            "binlog_row_image",
            "binlog_row_metadata",
            "binlog_row_value_options",
            "binlog_transaction_compression",
            "gtid_mode",
            "enforce_gtid_consistency",
            "binlog_expire_logs_seconds",
            "require_secure_transport",
            "server_id",
        )
    assert got == {
        "log_bin": 1,
        "binlog_format": "ROW",
        "binlog_row_image": "FULL",
        "binlog_row_metadata": "FULL",
        "binlog_row_value_options": "",  # never PARTIAL_JSON: updates carry whole JSON values
        "binlog_transaction_compression": 0,
        "gtid_mode": "ON",
        "enforce_gtid_consistency": "ON",
        "binlog_expire_logs_seconds": 3600,
        "require_secure_transport": 1,
        "server_id": 1,
    }


@pytest.mark.mysql
def test_tls_verifies_the_server_name(mysql_dsn):
    import pymysql

    args = connection_args(mysql_dsn)
    with connect(mysql_dsn) as conn, conn.cursor() as cur:
        cur.execute("SHOW SESSION STATUS LIKE 'Ssl_version'")
        assert cur.fetchone()[1].startswith("TLSv1.")
    # The name checked is the Connection's host, not the address dialled: localhost is in the
    # certificate, wrong.invalid isn't.
    sock = socket.create_connection((args["host"], args["port"]), timeout=10)
    verified_through(sock, "localhost", mysql_dsn).close()
    sock = socket.create_connection((args["host"], args["port"]), timeout=10)
    with pytest.raises(pymysql.err.OperationalError) as refused:  # PyMySQL wraps the TLS error
        verified_through(sock, "wrong.invalid", mysql_dsn)
    assert refused.value.args[0] == 2003
    assert "CERTIFICATE_VERIFY_FAILED" in refused.value.args[1]
    assert "not valid for 'wrong.invalid'" in refused.value.args[1]


@pytest.mark.mysql
def test_a_connection_without_tls_is_refused(mysql_dsn):
    import pymysql

    # PyMySQL 1.2 negotiates TLS when the server offers it: ask for plaintext explicitly.
    with pytest.raises(pymysql.err.OperationalError) as refused:
        pymysql.connect(**connection_args(mysql_dsn), ssl_disabled=True)
    assert refused.value.args[0] == 3159  # ER_SECURE_TRANSPORT_REQUIRED


@pytest.mark.mysql
def test_a_row_round_trips_and_gtids_advance(mysql_dsn):
    table = f"lane_{uuid.uuid4().hex[:12]}"
    with connect(mysql_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT @@GLOBAL.gtid_executed")
        before = cur.fetchone()[0]
        try:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, v VARCHAR(20)) ENGINE=InnoDB")
            cur.execute(f"INSERT INTO {table} VALUES (1, %s)", ["päivää"])
            cur.execute(f"SELECT v FROM {table} WHERE id = 1")
            assert cur.fetchone() == ("päivää",)
            cur.execute("SELECT @@GLOBAL.gtid_executed")
            assert cur.fetchone()[0] != before
        finally:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
