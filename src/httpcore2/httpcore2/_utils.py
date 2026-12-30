from __future__ import annotations

import math
import select
import socket
import sys
import time
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Generator,
    Iterable,
    Iterator,
)
from contextlib import AbstractAsyncContextManager, aclosing, contextmanager, nullcontext
from types import AsyncGeneratorType
from typing import TypeVar

T = TypeVar("T")


def time_left(deadline: float) -> float | None:
    return None if deadline == math.inf else max(deadline - time.monotonic(), 0)


def is_socket_readable(sock: socket.socket | None) -> bool:
    """
    Return whether a socket, as identified by its file descriptor, is readable.
    "A socket is readable" means that the read buffer isn't empty, i.e. that calling
    .recv() on it would immediately return some data.
    """
    # NOTE: we want check for readability without actually attempting to read, because
    # we don't want to block forever if it's not readable.

    return sock is None or wait_for_socket(sock, for_write=False, timeout=0)


def wait_for_socket(sock: socket.socket, for_write: bool, timeout: float | None) -> bool:
    """
    Wait until a socket is readable or writable, and return whether it is.
    """
    # In the case that the socket no longer exists, or cannot return a file
    # descriptor, we treat it as being ready, as if it the next operation
    # on it is ready to return the terminating `b""`.
    sock_fd = sock.fileno()
    if sock_fd is None or sock_fd < 0:  # pragma: no cover
        return True

    # The implementation below was stolen from:
    # https://github.com/python-trio/trio/blob/20ee2b1b7376db637435d80e266212a35837ddcc/trio/_socket.py#L471-L478
    # See also: https://github.com/encode/httpcore/pull/193#issuecomment-703129316

    # Use select.select on Windows, and when poll is unavailable and select.poll
    # everywhere else. (E.g. When eventlet is in use. See #327)
    if sys.platform == "win32" or getattr(select, "poll", None) is None:  # pragma: no cover
        rready, wready, _ = select.select([] if for_write else [sock_fd], [sock_fd] if for_write else [], [], timeout)
        return bool(rready or wready)
    p = select.poll()
    p.register(sock_fd, select.POLLOUT if for_write else select.POLLIN)
    return bool(p.poll(None if timeout is None else min(timeout * 1000, 2**31 - 1)))


def safe_async_iterate(
    iterable_or_iterator: AsyncIterable[T] | AsyncIterator[T], /
) -> AbstractAsyncContextManager[AsyncIterator[T]]:
    iterator = (
        iterable_or_iterator if isinstance(iterable_or_iterator, AsyncIterator) else iterable_or_iterator.__aiter__()
    )
    if isinstance(iterator, AsyncGeneratorType):
        return aclosing(iterator)
    return nullcontext(iterator)


@contextmanager
def safe_iterate(iterable_or_iterator: Iterable[T] | Iterator[T], /) -> Generator[Iterator[T], None, None]:
    # This is boilerplate code, only needed to make unasync happy
    iterator = iterable_or_iterator if isinstance(iterable_or_iterator, Iterator) else iterable_or_iterator.__iter__()
    yield iterator
