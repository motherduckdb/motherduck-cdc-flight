"""Waits on file descriptors numbered 1024 or higher (core/runtime/fdwait.py).

select.select() refuses any fd at or above FD_SETSIZE (1024). A Flight runs with an open-file
limit far above that, so a run holding many files can get such an fd for its replication
connection or an SSH tunnel's sockets. Every wait in src/ uses poll() instead. These tests hold
enough files that the next fd is above 1024, then use the tunnel and a replication stream there.
"""

import contextlib
import os
import re
import resource
import select
import socket
import time
from dataclasses import replace
from pathlib import Path

import pytest
from psycopg2.extensions import make_dsn
from test_feedback import KEEPALIVE_TIMEOUT, confirmed
from test_phase1 import pg_phase1  # noqa: F401

from cdc_flight.core.runtime import fdwait

ROOT = Path(__file__).resolve().parents[1]
FD_SETSIZE = 1024


@contextlib.contextmanager
def high_fds(floor=FD_SETSIZE + 64):
    """Hold files until every fd below `floor` is taken, so the next one opened is above it.
    Raises the soft open-file limit if it's too low for that (never lowers it), and restores
    it after; skips only when the hard limit can't allow it."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    cap = 4096 if hard == resource.RLIM_INFINITY else min(hard, 4096)
    want = max(soft, cap) if soft != resource.RLIM_INFINITY else soft
    if want != resource.RLIM_INFINITY and want < 2 * FD_SETSIZE:
        pytest.skip(f"the open-file limit (hard {hard}) can't reach fd {floor}")
    if want != soft:
        resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
    held = []
    try:
        while not held or held[-1] < floor:
            held.append(os.open(os.devnull, os.O_RDONLY))
        yield
    finally:
        for fd in held:
            os.close(fd)
        if want != soft:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


# --- the helper ---------------------------------------------------------------------------


def test_select_refuses_a_high_fd_and_poll_does_not():
    """The premise: without it these tests prove nothing."""
    with high_fds():
        r, w = os.pipe()
        try:
            assert r >= FD_SETSIZE and w >= FD_SETSIZE
            with pytest.raises(ValueError, match="filedescriptor out of range"):
                select.select([r], [], [], 0)
            assert fdwait.wait(w, write=True, timeout=0) is True
            assert fdwait.wait(r, timeout=0) is False
            os.write(w, b"x")
            assert fdwait.wait(r, timeout=0) is True
        finally:
            os.close(r)
            os.close(w)


def test_a_negative_timeout_returns_at_once_and_none_blocks_until_ready():
    r, w = os.pipe()
    try:
        started = time.monotonic()
        assert fdwait.wait(r, timeout=-5) is False  # a passed deadline: never poll's "forever"
        assert fdwait.wait(r, timeout=0.05) is False
        assert time.monotonic() - started < 1.0
        os.write(w, b"x")
        assert fdwait.wait(r, timeout=None) is True
    finally:
        os.close(r)
        os.close(w)


def test_a_hang_up_or_a_closed_fd_counts_as_ready():
    """POLLHUP and POLLNVAL are ready: the caller's next call reports the real error."""
    r, w = os.pipe()
    os.close(w)
    try:
        assert fdwait.wait(r, timeout=1.0) is True  # POLLHUP
    finally:
        os.close(r)
    assert fdwait.wait(r, timeout=1.0) is True  # POLLNVAL: r is closed


def test_the_poller_reports_ready_objects_and_forgets_removed_ones():
    a, b = socket.socketpair()
    try:
        poller = fdwait.Poller([a, b])
        assert poller.ready(0) == []
        a.sendall(b"x")
        assert poller.ready(1.0) == [b]
        poller.remove(b)
        assert poller.ready(0) == []
    finally:
        a.close()
        b.close()


def test_nothing_under_src_calls_select_select():
    """select.select can't take an fd above 1023; every wait goes through fdwait (poll)."""
    found = [
        f"{path.relative_to(ROOT)}:{n}"
        for path in sorted((ROOT / "src").rglob("*.py"))
        for n, line in enumerate(path.read_text().splitlines(), 1)
        if re.search(r"\bselect\.select\(", line)
    ]
    assert found == []


# --- the SSH tunnel above 1024 ---------------------------------------------------------------


def test_the_tunnel_forwards_with_its_sockets_above_fd_1024(monkeypatch):
    import test_ssh_tunnel as T

    from cdc_flight.core.tunnel import ssh as engine
    from cdc_flight.sources.postgres import ssh_tunnel

    seen = []
    pump = engine.Tunnel._pump

    def spy(self, client, chan):
        seen.append((client.fileno(), chan.fileno()))
        return pump(self, client, chan)

    monkeypatch.setattr(engine.Tunnel, "_pump", spy)
    ssh_tunnel._reset()
    try:
        with high_fds():
            s = T.setup()
            s.bake(monkeypatch)
            port = ssh_tunnel.local_port("127.0.0.1", s.echo.port)
            assert T.roundtrip(port) == b"select 1"
            assert T.roundtrip(port, b"y" * 200_000 + b"!")[:5] == b"yyyyy"
        assert len(seen) == 2
        assert all(fd >= FD_SETSIZE for pair in seen for fd in pair), seen
    finally:
        ssh_tunnel._reset()


# --- a replication stream above 1024, connect through close --------------------------------


@pytest.mark.postgres
def test_a_replication_stream_runs_above_fd_1024(private_pg_database, stores, pg_phase1):  # noqa: F811
    """A real stream above fd 1023, from connect through close. It requires only the waits that
    can't be skipped: connect's poll (connect always polls once), _result's read wait (a query the
    server takes 0.2 s to answer) and read() (on the idle slot, before anything is published).
    Whether start's or close()'s waits happen depends on how fast the server answers, so they
    aren't required here. close()'s first wait has its own test below, with no server. The static
    guard covers the two waits no test reaches: _result's write wait (only when libpq can't
    flush at once) and close()'s wait while draining the copy's results."""
    from psycopg import pq

    from cdc_flight.sources.postgres.preflight import check, connection_options
    from cdc_flight.sources.postgres.replication import ReplicationStream

    source, original = pg_phase1
    config = replace(original, dsn=make_dsn(original.dsn, options=KEEPALIVE_TIMEOUT))
    check(config, create_objects=True)
    start = confirmed(source, config.slot)
    waits, phase = [], ["connect"]
    real = fdwait.wait

    def spy(fd, **kw):
        waits.append((phase[0], fd))
        return real(fd, **kw)

    with high_fds():
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(fdwait, "wait", spy)
            stream = ReplicationStream(connection_options(config))
            fd = stream.fileno()
            try:
                assert fd >= FD_SETSIZE
                # _result's read wait: the START_REPLICATION reply can arrive before _result
                # first polls, so a query the server takes 0.2 s to answer makes it wait.
                phase[0] = "result"
                stream.conn.send_query(b"SELECT pg_sleep(0.2)")
                assert stream._result().status == pq.ExecStatus.TUPLES_OK
                assert stream._result() is None
                phase[0] = "start"
                stream.start(config.slot, start, config.publication)
                phase[0] = "read"
                # Nothing is published yet, so this read must wait on the fd. After the INSERT
                # its XLogData can already be buffered, and read() returns without waiting.
                assert stream.read(0.2) is None
                source.execute("INSERT INTO items VALUES (1, 'a', 'x')")
                deadline, inserted = time.monotonic() + 30, None
                while inserted is None and time.monotonic() < deadline:
                    message = stream.read(0.5)
                    if message and message.payload[:1] == b"I":
                        inserted = message
                assert inserted is not None
            finally:
                phase[0] = "close"
                stream.close()
    assert not stream.streaming
    phases = {p for p, waited in waits if waited == fd}
    # start's and close()'s waits depend on the server's timing: required are only the three
    # that can't be skipped.
    assert {"connect", "result", "read"} <= phases, waits


def test_close_waits_on_a_high_fd_for_the_end_of_the_copy():
    """close()'s first wait, with no server: the copy's end isn't in yet (get_copy_data says 0),
    so close() must wait on the connection's fd (above 1023) before it sees the end (-1).
    close() never raises, so a select there would fail silently: the spy is what catches it."""
    from cdc_flight.sources.postgres.replication import ReplicationStream

    class Conn:
        def __init__(self, fd):
            self.socket, self.replies, self.finished = fd, [(0, None), (-1, None)], False

        def put_copy_data(self, message):
            return 1

        def flush(self):
            return 0

        def put_copy_end(self):
            return 1

        def consume_input(self):
            pass

        def get_copy_data(self, asynchronous):
            return self.replies.pop(0) if self.replies else (-1, None)

        def is_busy(self):
            return False

        def get_result(self):
            return None

        def finish(self):
            self.finished = True

    waited = []
    real = fdwait.wait

    def spy(fd, **kw):
        waited.append(fd)
        return real(fd, **kw)

    with high_fds():
        r, w = os.pipe()
        try:
            assert r >= FD_SETSIZE
            stream = ReplicationStream.__new__(ReplicationStream)
            stream.conn, stream.fence, stream.acked, stream.fenced = Conn(r), None, 0, None
            stream.streaming = True
            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(fdwait, "wait", spy)
                stream.close(timeout=1.0)
        finally:
            os.close(r)
            os.close(w)
    assert waited == [r]
    assert not stream.streaming and stream.conn.finished
