"""Waiting on a file descriptor, with poll() rather than select().

select() refuses any file descriptor numbered 1024 or higher (FD_SETSIZE), and a Flight's
open-file limit is far above that, so a run holding many files could get such a descriptor for a
database or tunnel connection. poll() has no such limit, and unlike epoll it needs no descriptor of
its own. Nothing under src/ calls select.select (tests/test_fdwait.py checks).
"""

import math
import select

READ = select.POLLIN
WRITE = select.POLLOUT


def _ms(timeout):
    # None blocks. A negative timeout (a deadline already passed) is 0, never poll's "forever".
    return None if timeout is None else max(0, math.ceil(timeout * 1000))


def wait(fd, *, write=False, timeout=None):
    """Wait until `fd` is readable (or writable): True when it is, False on timeout.

    poll() always reports an error, a hang-up or a closed descriptor (POLLERR, POLLHUP, POLLNVAL)
    whatever was asked, and those count as ready: the caller's next read or write reports the
    real error, rather than waiting out the timeout. OSError from poll propagates."""
    poller = select.poll()
    poller.register(fd, WRITE if write else READ)
    return bool(poller.poll(_ms(timeout)))


class Poller:
    """One poll() set reused across waits, for a loop over a few descriptors (the SSH tunnel's
    pump). `ready(timeout)` returns the registered objects that are ready, errors included."""

    def __init__(self, objects=()):
        self._poll = select.poll()
        self._by_fd = {}
        for obj in objects:
            self.add(obj)

    def add(self, obj):
        fd = obj.fileno()
        self._by_fd[fd] = obj
        self._poll.register(fd, READ)

    def remove(self, obj):
        for fd, known in list(self._by_fd.items()):
            if known is obj:
                del self._by_fd[fd]
                self._poll.unregister(fd)

    def ready(self, timeout=None):
        return [self._by_fd[fd] for fd, _ in self._poll.poll(_ms(timeout)) if fd in self._by_fd]
