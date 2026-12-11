"""The Setup Flight's `reach`: whether MotherDuck's Flights can reach a PostgreSQL server, before
any role exists. A TCP connect, PostgreSQL's SSLRequest, then a TLS handshake checked as
verify-full (the CA, then the host name), then close. No startup message, no login, no
credentials: the server sees a connection that ends after the handshake.

The result is public-safe: booleans and a result code, never the host, an address or the
certificate's names.
"""

import socket
import ssl
import struct

# PostgreSQL's SSLRequest: length 8, then the request code 1234 5679.
SSL_REQUEST = struct.pack("!II", 8, 80877103)
TIMEOUT_S = 10
# OpenSSL's X509_V_ERR_HOSTNAME_MISMATCH: the chain is trusted, the name isn't the host's.
HOSTNAME_MISMATCH = 62


def _context(ca_pem):
    """verify-full: the CA files the draft names (PEM text), else the system's roots."""
    context = ssl.create_default_context(cadata=ca_pem or None)
    if not ca_pem:
        context.load_default_certs()
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def tls_probe(host, port, ca_pem=None, *, timeout=TIMEOUT_S):
    """{"tcp", "tls", "name_match", "code"}: `code` is reach_ok, reach_tcp_failed (no TCP
    connection, or it closed before answering), reach_no_tls (the server answered N),
    reach_untrusted (the chain isn't from the CA) or reach_name_mismatch (trusted, but not
    for this host name)."""
    result = dict(tcp=False, tls=False, name_match=False, code="reach_tcp_failed")
    try:
        raw = socket.create_connection((host, int(port)), timeout=timeout)
    except OSError:
        return result
    result["tcp"] = True
    with raw:
        try:
            raw.sendall(SSL_REQUEST)
            answer = raw.recv(1)
        except OSError:
            return result
        if answer == b"N":
            return dict(result, code="reach_no_tls")
        if answer != b"S":
            return result  # closed, or not PostgreSQL
        try:
            with _context(ca_pem).wrap_socket(raw, server_hostname=host):
                pass
        except ssl.SSLCertVerificationError as exc:
            if exc.verify_code == HOSTNAME_MISMATCH:
                return dict(result, tls=True, code="reach_name_mismatch")
            return dict(result, code="reach_untrusted")
        except ssl.SSLError:
            # Not about the certificate (a protocol or version failure): no usable TLS, never
            # "untrusted", whose text sends the owner to a manual setup.
            return dict(result, code="reach_no_tls")
        except OSError:
            return result  # the connection closed during the handshake
    return dict(result, tls=True, name_match=True, code="reach_ok")
