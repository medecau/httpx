from __future__ import annotations

import contextlib
import errno
import functools
import os
import socket
import ssl
import sys
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any, TypeVar

from .._exceptions import (
    ConnectError,
    ConnectTimeout,
    ReadError,
    ReadTimeout,
    WriteError,
    WriteTimeout,
    map_exceptions,
)
from .._types import SOCKET_OPTION, ExceptionMapping
from .._utils import is_socket_readable, wait_for_socket
from .base import NetworkBackend, NetworkStream

T = TypeVar("T")


class SocketStream(NetworkStream):
    """
    Lets one thread read from a socket while another one writes to it, as HTTP/2 connections and WebSocket sessions do.

    A TLS connection does not support that: OpenSSL loses track of its state, up to a crash of the process.
    So each call holds a lock and does not block. Waiting for the network happens without the lock, because
    a reader may wait for the answer to something that another thread has yet to write.
    """

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        # Garbage collection may close the stream in the middle of a call, so the lock is reentrant.
        self._lock = threading.RLock()
        self._waiting = 0
        self._unsent = bytearray()  # Only used for TLS inside TLS.
        self._closed = False
        self._pid = os.getpid()

    def _perform_io(self, func: Callable[[], T], timeout: float | None, for_write: bool) -> T:
        """
        Call `func` each time the socket is ready, until it does not have to wait for the network any more.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            wait_for_write = for_write
            with self._lock:
                if self._closed:
                    raise OSError(errno.EBADF, os.strerror(errno.EBADF))
                self._sock.settimeout(timeout)  # Refuses invalid values before anything is read or written.
                self._sock.setblocking(False)
                try:
                    return func()
                except BlockingIOError:
                    pass
                except ssl.SSLWantReadError:
                    wait_for_write = False
                except ssl.SSLWantWriteError:
                    wait_for_write = True
                finally:
                    self._sock.settimeout(timeout)
                self._waiting += 1

            try:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    raise TimeoutError("timed out")
                if wait_for_write != for_write or (self._unsent and not for_write):
                    # A write that waits for TLS handshake data, or the reverse. The thread that works in that
                    # direction may take care of it first, so do not rely on the socket alone.
                    wait_for_socket(self._sock, wait_for_write, 0.1 if remaining is None else min(remaining, 0.1))
                elif not wait_for_socket(self._sock, wait_for_write, remaining):
                    raise TimeoutError("timed out")
            finally:
                with self._lock:
                    self._waiting -= 1
                    if self._closed and not self._waiting:
                        self._sock.close()

    def close(self) -> None:
        if os.getpid() != self._pid:
            # A copy that `os.fork()` made. The connection and the threads belong to the parent process.
            self._sock.close()
            return

        with self._lock:
            self._closed = True
            if self._waiting and sys.platform != "win32":
                # Threads that wait for a socket sleep on when it is closed, but not when it is shut down.
                # The last one of them closes it, because closing it now could still get ahead of the wake-up.
                with contextlib.suppress(OSError):
                    self._sock.shutdown(socket.SHUT_RDWR)
            else:
                self._sock.close()


class TLSinTLSStream(SocketStream):  # pragma: no cover
    """
    Because the standard `SSLContext.wrap_socket` method does
    not work for `SSLSocket` objects, we need this class
    to implement TLS stream using an underlying `SSLObject`
    instance in order to support TLS on top of TLS.
    """

    # Defined in RFC 8449
    TLS_RECORD_SIZE = 16384

    def __init__(
        self,
        sock: socket.socket,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ):
        super().__init__(sock)
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()

        self.ssl_obj = ssl_context.wrap_bio(
            incoming=self._incoming,
            outgoing=self._outgoing,
            server_hostname=server_hostname,
        )

        self._perform_tls_io(self.ssl_obj.do_handshake, timeout, for_write=True)
        self._perform_io(self._flush, timeout, for_write=True)

    def _perform_tls_io(self, func: Callable[[], T], timeout: float | None, for_write: bool) -> T:
        def step() -> T:
            while True:
                try:
                    return func()
                except ssl.SSLWantReadError:
                    try:
                        self._flush()
                    except OSError:
                        # The peer may only take more data once some of its own has been read.
                        if for_write:
                            raise
                    if for_write and self._waiting:
                        # Another thread waits to read. If this one took the data, the other would not wake up.
                        raise
                    buf = self._sock.recv(self.TLS_RECORD_SIZE)
                    if buf:
                        self._incoming.write(buf)
                    else:
                        self._incoming.write_eof()

        return self._perform_io(step, timeout, for_write)

    def _flush(self) -> None:
        self._unsent += self._outgoing.read()
        while self._unsent:
            nsent = self._sock.send(self._unsent)
            del self._unsent[:nsent]

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        exc_map: ExceptionMapping = {socket.timeout: ReadTimeout, OSError: ReadError}
        with map_exceptions(exc_map):
            return self._perform_tls_io(functools.partial(self.ssl_obj.read, max_bytes), timeout, for_write=False)

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        exc_map: ExceptionMapping = {socket.timeout: WriteTimeout, OSError: WriteError}
        with map_exceptions(exc_map):
            view = memoryview(buffer)  # zero-copy slicing; avoids copies
            while view:
                nsent = self._perform_tls_io(functools.partial(self.ssl_obj.write, view), timeout, for_write=True)
                view = view[nsent:]
                self._perform_io(self._flush, timeout, for_write=True)

    def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> NetworkStream:
        raise NotImplementedError()

    def get_extra_info(self, info: str) -> Any:
        if info == "ssl_object":
            return self.ssl_obj
        if info == "client_addr":
            return self._sock.getsockname()
        if info == "server_addr":
            return self._sock.getpeername()
        if info == "socket":
            return self._sock
        if info == "is_readable":
            return is_socket_readable(self._sock)
        return None


class SyncStream(SocketStream):
    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        exc_map: ExceptionMapping = {socket.timeout: ReadTimeout, OSError: ReadError}
        with map_exceptions(exc_map):
            return self._perform_io(functools.partial(self._sock.recv, max_bytes), timeout, for_write=False)

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        if not buffer:
            return

        exc_map: ExceptionMapping = {socket.timeout: WriteTimeout, OSError: WriteError}
        with map_exceptions(exc_map):
            view = memoryview(buffer)  # zero-copy slicing; avoids copies
            while view:
                n = self._perform_io(functools.partial(self._sock.send, view), timeout, for_write=True)
                view = view[n:]

    def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> NetworkStream:
        exc_map: ExceptionMapping = {
            socket.timeout: ConnectTimeout,
            OSError: ConnectError,
        }
        with map_exceptions(exc_map):
            try:
                if isinstance(self._sock, ssl.SSLSocket):  # pragma: no cover
                    # If the underlying socket has already been upgraded
                    # to the TLS layer (i.e. is an instance of SSLSocket),
                    # we need some additional smarts to support TLS-in-TLS.
                    return TLSinTLSStream(self._sock, ssl_context, server_hostname, timeout)
                else:
                    self._sock.settimeout(timeout)
                    sock = ssl_context.wrap_socket(self._sock, server_hostname=server_hostname)
            except Exception as exc:  # pragma: no cover
                self.close()
                raise exc
        return SyncStream(sock)

    def get_extra_info(self, info: str) -> Any:
        if info == "ssl_object" and isinstance(self._sock, ssl.SSLSocket):
            return self._sock._sslobj  # type: ignore
        if info == "client_addr":
            return self._sock.getsockname()
        if info == "server_addr":
            return self._sock.getpeername()
        if info == "socket":
            return self._sock
        if info == "is_readable":
            return is_socket_readable(self._sock)
        return None


class SyncBackend(NetworkBackend):
    def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> NetworkStream:
        # Note that we automatically include `TCP_NODELAY`
        # in addition to any other custom socket options.
        if socket_options is None:
            socket_options = []  # pragma: no cover
        address = (host, port)
        source_address = None if local_address is None else (local_address, 0)
        exc_map: ExceptionMapping = {
            socket.timeout: ConnectTimeout,
            OSError: ConnectError,
        }

        with map_exceptions(exc_map):
            sock = socket.create_connection(
                address,
                timeout,
                source_address=source_address,
            )
            for option in socket_options:
                sock.setsockopt(*option)  # pragma: no cover
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return SyncStream(sock)

    def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> NetworkStream:  # pragma: no cover
        if sys.platform == "win32":
            raise RuntimeError("Attempted to connect to a UNIX socket on a Windows system.")
        if socket_options is None:
            socket_options = []

        exc_map: ExceptionMapping = {
            socket.timeout: ConnectTimeout,
            OSError: ConnectError,
        }
        with map_exceptions(exc_map):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            for option in socket_options:
                sock.setsockopt(*option)
            sock.settimeout(timeout)
            sock.connect(path)
        return SyncStream(sock)


SyncBackend.__module__ = "httpcore2"
