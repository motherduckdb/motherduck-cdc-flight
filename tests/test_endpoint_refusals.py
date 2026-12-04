"""Preflight's endpoint refusals: IPv6-only hosts, hosts that don't resolve, and poolers.
Flights connect over IPv4 only. The DSN's host never appears in a message."""

import socket

import pytest

from cdc_flight.core.runtime.config import IngestConfig
from cdc_flight.sources.postgres import preflight

HOST = "db.secret-ref.example.com"


def config(dsn):
    return IngestConfig("shop", "slot", "pub", ("public.t",), dsn=dsn)


def resolver(families, *, temporary=(), code=socket.EAI_NONAME):
    """A fake getaddrinfo answering only for the address families given; `temporary`
    families fail with EAI_AGAIN, the others with `code`."""

    def getaddrinfo(host, port, family=0, *args, **kwargs):
        if family in temporary:
            raise socket.gaierror(socket.EAI_AGAIN, "temporary failure")
        if family not in families:
            raise socket.gaierror(code, "no address")
        return [(family, socket.SOCK_STREAM, 6, "", ("addr", port))]

    return getaddrinfo


@pytest.mark.parametrize(
    "families, expected",
    [
        ({socket.AF_INET}, None),
        ({socket.AF_INET, socket.AF_INET6}, None),
        ({socket.AF_INET6}, preflight.IPV6_ONLY),
        (set(), preflight.NO_ADDRESS),
    ],
)
def test_ipv4_refusal_tells_ipv6_only_from_unresolvable(monkeypatch, families, expected):
    monkeypatch.setattr(preflight.socket, "getaddrinfo", resolver(families))
    assert preflight.ipv4_refusal(HOST, "5432") == expected


@pytest.mark.parametrize("code", preflight.NO_SUCH_ADDRESS)
def test_every_definite_no_address_code_is_classified(monkeypatch, code):
    monkeypatch.setattr(preflight.socket, "getaddrinfo", resolver({socket.AF_INET6}, code=code))
    assert preflight.ipv4_refusal(HOST, "5432") == preflight.IPV6_ONLY


@pytest.mark.parametrize(
    "families, temporary",
    [
        (set(), {socket.AF_INET}),  # the A lookup failed temporarily
        ({socket.AF_INET6}, {socket.AF_INET}),
        (set(), {socket.AF_INET6}),  # A: none; the AAAA lookup failed temporarily
    ],
)
def test_a_temporary_lookup_failure_gets_no_advice(monkeypatch, families, temporary):
    """EAI_AGAIN (or any failure that isn't a definite "no address") keeps the general
    text: neither "IPv6 only" nor "check the host name" is known to be true."""
    monkeypatch.setattr(preflight.socket, "getaddrinfo", resolver(families, temporary=temporary))
    assert preflight.ipv4_refusal(HOST, "5432") == preflight.NO_IPV4


@pytest.mark.parametrize(
    "families, message",
    [({socket.AF_INET6}, "resolves only to IPv6"), (set(), "doesn't resolve to any address")],
)
def test_preflight_refuses_before_connecting_and_never_names_the_host(
    monkeypatch, families, message
):
    monkeypatch.setattr(preflight.socket, "getaddrinfo", resolver(families))

    def never(*a, **k):
        raise AssertionError("connected")

    monkeypatch.setattr(preflight, "connect", never)
    with pytest.raises(preflight.PreflightError, match=message) as raised:
        preflight.check(config(f"host={HOST} port=5432 dbname=d user=u sslmode=require"))
    assert HOST not in str(raised.value) and "secret-ref" not in str(raised.value)


@pytest.mark.parametrize(
    "host, port",
    [("aws-0-us-east-1.pooler.supabase.com", "5432"), (HOST, "6543"), (HOST, "6432")],
)
def test_poolers_are_refused_with_the_direct_endpoint_named(monkeypatch, host, port):
    monkeypatch.setattr(preflight.socket, "getaddrinfo", resolver({socket.AF_INET}))
    with pytest.raises(preflight.PreflightError) as raised:
        preflight.check(config(f"host={host} port={port} dbname=d user=u sslmode=require"))
    assert str(raised.value) == preflight.POOLER
    assert "can't carry logical replication" in str(raised.value)
