from __future__ import annotations

import asyncio
import contextlib
import functools
import os
import socket
import ssl
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any, TypeVar

import anyio.from_thread
import pytest
import trustme

import httpcore2
from httpcore2._backends.sync import SyncStream

T = TypeVar("T")


@pytest.fixture(scope="module")
def tls_servers() -> Iterator[tuple[ssl.SSLContext, int, int]]:
    """
    A TLS server that echoes, and a TLS proxy that passes the bytes inside its TLS connections on to it.
    """
    ca = trustme.CA()
    client_context, server_context = ssl.create_default_context(), ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ca.configure_trust(client_context)
    ca.issue_cert("localhost").configure_cert(server_context)

    async def copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError):
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        writer.close()

    async def proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream_reader, upstream_writer = await asyncio.open_connection("127.0.0.1", echo_port)
        await asyncio.gather(copy(reader, upstream_writer), copy(upstream_reader, writer))

    with anyio.from_thread.start_blocking_portal() as portal:
        start = functools.partial(asyncio.start_server, host="127.0.0.1", port=0, ssl=server_context)
        echo_server, proxy_server = portal.call(start, copy), portal.call(start, proxy)
        echo_port = echo_server.sockets[0].getsockname()[1]
        yield client_context, echo_port, proxy_server.sockets[0].getsockname()[1]
        portal.call(echo_server.close)
        portal.call(proxy_server.close)


@pytest.mark.parametrize("tls_in_tls", [False, True])
def test_read_and_write_one_tls_connection_in_two_threads(
    tls_servers: tuple[ssl.SSLContext, int, int], tls_in_tls: bool
) -> None:
    """
    The TLS session tickets of the server arrive while both threads are at work. Without a lock, that crashes.
    """
    context, echo_port, proxy_port = tls_servers
    messages = [bytes([i]) * 250 for i in range(100)] + [bytes(range(256)) * 8192]
    size = sum(map(len, messages))

    def write(stream: httpcore2.NetworkStream) -> None:
        for message in messages:
            stream.write(message, timeout=10)

    for _ in range(20):
        stream = httpcore2.SyncBackend().connect_tcp("127.0.0.1", proxy_port if tls_in_tls else echo_port, timeout=10)
        stream = stream.start_tls(context, "localhost", timeout=10)
        if tls_in_tls:
            stream = stream.start_tls(context, "localhost", timeout=10)
        with contextlib.closing(stream):
            thread = threading.Thread(target=write, args=(stream,))
            thread.start()
            received = b""
            while len(received) < size:
                received += stream.read(65536, timeout=10)
            thread.join()
            assert received == b"".join(messages)


class ExclusiveSocket(socket.socket):
    """
    Fails if two threads use it at once. The first write asks for incoming data, and the first read asks to send
    some, as a TLS connection may do.
    """

    busy = False
    reads = 0
    writes = 0

    def recv(self, *args: Any) -> bytes:
        self.reads += 1
        if self.reads == 1:
            raise ssl.SSLWantWriteError()
        return self._exclusively(super().recv, *args)

    def send(self, *args: Any) -> int:
        self.writes += 1
        if self.writes == 1:
            raise ssl.SSLWantReadError()
        return self._exclusively(super().send, *args)

    def _exclusively(self, func: Callable[..., T], *args: Any) -> T:
        assert not self.busy
        self.busy = True
        try:
            time.sleep(0.0001)
            return func(*args)
        finally:
            self.busy = False


def test_calls_on_one_socket_do_not_overlap() -> None:
    ours, theirs = socket.socketpair()
    with theirs, contextlib.closing(SyncStream(ExclusiveSocket(fileno=ours.detach()))) as stream:

        def write() -> None:
            for _ in range(200):
                stream.write(b"x", timeout=5)
                theirs.sendall(b"y")

        thread = threading.Thread(target=write)
        thread.start()
        # The first read waits. If it kept the writer out, no answer would ever arrive.
        received = 0
        while received < 200:
            received += len(stream.read(1, timeout=5))
        thread.join()


def test_close_wakes_up_a_waiting_read() -> None:
    ours, theirs = socket.socketpair()
    with theirs, contextlib.closing(SyncStream(ours)) as stream:
        errors: list[httpcore2.ReadError] = []

        def read() -> None:
            with pytest.raises(httpcore2.ReadError) as exc_info:
                stream.read(1)
            errors.append(exc_info.value)

        thread = threading.Thread(target=read, daemon=True)
        thread.start()
        time.sleep(0.05)
        stream.close()
        thread.join(5)
        assert len(errors) == 1
        assert ours.fileno() == -1


def test_close_in_a_forked_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    The copy of the stream says that a thread waits and another one holds the lock, but both are in the parent.
    """
    ours, theirs = socket.socketpair()
    with ours, theirs:
        stream = SyncStream(ours.dup())
        stream._waiting = 1
        locked, finished = threading.Event(), threading.Event()

        def hold_lock() -> None:
            with stream._lock:
                locked.set()
                finished.wait(5)

        thread = threading.Thread(target=hold_lock)
        thread.start()
        locked.wait(5)
        with monkeypatch.context() as patch:
            patch.setattr(os, "getpid", lambda: -1)
            stream.close()
        assert not finished.is_set() and thread.is_alive()
        finished.set()
        thread.join()
        assert stream._sock.fileno() == -1
        ours.sendall(b"x")
        assert theirs.recv(1) == b"x"


def test_read_with_unsent_data_looks_again() -> None:
    """
    The peer may wait for that data before it answers, and the socket only tells that it could be sent now.
    """
    ours, theirs = socket.socketpair()
    with theirs, contextlib.closing(SyncStream(ours)) as stream:
        stream._unsent += b"x"
        calls = []

        def recv() -> bytes:
            calls.append(time.monotonic())
            return ours.recv(1)

        with pytest.raises(TimeoutError):
            stream._perform_io(recv, timeout=0.35, for_write=False)
        assert len(calls) >= 3


def test_timeouts() -> None:
    ours, theirs = socket.socketpair()
    with theirs, contextlib.closing(SyncStream(ours)) as stream:
        for timeout in (0, 0.01):
            with pytest.raises(httpcore2.ReadTimeout, match="timed out"):
                stream.read(1, timeout=timeout)
        with pytest.raises(httpcore2.WriteTimeout, match="timed out"):
            stream.write(bytes(10_000_000), timeout=0.01)
        with pytest.raises(ValueError):
            stream.write(b"x", timeout=-1)

        threading.Timer(0.05, theirs.sendall, (b"y",)).start()
        assert stream.read(1, timeout=1e7) == b"y"
