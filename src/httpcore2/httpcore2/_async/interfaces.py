from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from typing import Any

from .._models import (
    URL,
    Origin,
    Request,
    Response,
    enforce_bytes,
    enforce_headers,
    enforce_url,
    include_request_headers,
)
from .._types import Extensions, HeaderTypes


class AsyncRequestInterface:
    async def request(
        self,
        method: bytes | str,
        url: URL | bytes | str,
        *,
        headers: HeaderTypes = None,
        content: bytes | AsyncIterator[bytes] | None = None,
        extensions: Extensions | None = None,
    ) -> Response:
        """
        Send an HTTP request, returning the response.

        The whole response body is read, and the response is closed, before this
        returns. The body is then available as `response.content`. Use `stream()`
        to read the body in parts instead.

        A `Host` header is added unless `headers` includes one. If `content` is
        given, and `headers` includes neither `Content-Length` nor
        `Transfer-Encoding`, then `Content-Length` is added for bytes, and
        `Transfer-Encoding: chunked` for an iterator.

        Arguments:
            method: The HTTP method for the request. Typically one of `"GET"`,
                `"OPTIONS"`, `"HEAD"`, `"POST"`, `"PUT"`, `"PATCH"`, or `"DELETE"`.
            url: The URL of the HTTP request. Either as an instance of `httpcore2.URL`,
                or as str/bytes.
            headers: The HTTP request headers. Either as a dictionary of str/bytes,
                or as a list of two-tuples of str/bytes.
            content: The content of the request body. Either as bytes,
                or as an `AsyncIterator` of bytes.
            extensions: A dictionary of optional extra information included on the request.
                Possible keys include `"timeout"`.

        Returns:
            An instance of `httpcore2.Response`.
        """
        # Strict type checking on our parameters.
        method = enforce_bytes(method, name="method")
        url = enforce_url(url, name="url")
        headers = enforce_headers(headers, name="headers")

        # Include Host header, and optionally Content-Length or Transfer-Encoding.
        headers = include_request_headers(headers, url=url, content=content)

        request = Request(
            method=method,
            url=url,
            headers=headers,
            content=content,
            extensions=extensions,
        )
        response = await self.handle_async_request(request)
        try:
            await response.aread()
        finally:
            await response.aclose()
        return response

    @contextlib.asynccontextmanager
    async def stream(
        self,
        method: bytes | str,
        url: URL | bytes | str,
        *,
        headers: HeaderTypes = None,
        content: bytes | AsyncIterator[bytes] | None = None,
        extensions: Extensions | None = None,
    ) -> AsyncGenerator[Response]:
        """
        Send an HTTP request, returning the response within a context manager.

        ```python
        async with pool.stream("GET", "https://www.example.com/") as response:
            async for chunk in response.aiter_stream():
                ...
        ```

        The response body is not read automatically. Either read all of it with
        `await response.aread()`, or iterate over `response.aiter_stream()`. The
        response is closed when the context manager exits.

        A `Host` header is added unless `headers` includes one. If `content` is
        given, and `headers` includes neither `Content-Length` nor
        `Transfer-Encoding`, then `Content-Length` is added for bytes, and
        `Transfer-Encoding: chunked` for an iterator.

        Arguments:
            method: The HTTP method for the request. Typically one of `"GET"`,
                `"OPTIONS"`, `"HEAD"`, `"POST"`, `"PUT"`, `"PATCH"`, or `"DELETE"`.
            url: The URL of the HTTP request. Either as an instance of `httpcore2.URL`,
                or as str/bytes.
            headers: The HTTP request headers. Either as a dictionary of str/bytes,
                or as a list of two-tuples of str/bytes.
            content: The content of the request body. Either as bytes,
                or as an `AsyncIterator` of bytes.
            extensions: A dictionary of optional extra information included on the request.
                Possible keys include `"timeout"`.

        Returns:
            An instance of `httpcore2.Response`.
        """
        # Strict type checking on our parameters.
        method = enforce_bytes(method, name="method")
        url = enforce_url(url, name="url")
        headers = enforce_headers(headers, name="headers")

        # Include Host header, and optionally Content-Length or Transfer-Encoding.
        headers = include_request_headers(headers, url=url, content=content)

        request = Request(
            method=method,
            url=url,
            headers=headers,
            content=content,
            extensions=extensions,
        )
        response = await self.handle_async_request(request)
        try:
            yield response
        finally:
            await response.aclose()

    async def handle_async_request(self, request: Request) -> Response:
        raise NotImplementedError()  # pragma: no cover


class AsyncConnectionInterface(AsyncRequestInterface):
    # A weak reference to a method of the pool that has created the connection.
    _on_http2: Callable[[], Any] | None = None

    async def _announce_http2(self) -> None:
        """
        Tell the pool once if the new connection turned out to use HTTP/2, so
        that queued requests can share it.
        """
        # Another thread may do the same at this moment.
        reference, self._on_http2 = self._on_http2, None
        on_http2 = reference and reference()
        if on_http2 is not None and self.can_multiplex():
            await on_http2()

    async def aclose(self) -> None:
        raise NotImplementedError()  # pragma: no cover

    def info(self) -> str:
        raise NotImplementedError()  # pragma: no cover

    def can_handle_request(self, origin: Origin) -> bool:
        raise NotImplementedError()  # pragma: no cover

    def is_connected(self) -> bool:
        """
        Return `True` if the connection is open (the underlying socket has been
        established).  A connection in the NEW state (just created but not yet
        connected) returns `False`.

        Note: for some implementations `is_connected() != not is_closed()`.
        The default implementation returns `not self.is_closed()`, which is
        correct for connections that are never in the NEW (pre-TCP) state.
        """
        return not self.is_closed()  # pragma: no cover

    def is_available(self) -> bool:
        """
        Return `True` if the connection is currently able to accept an
        outgoing request.

        An HTTP/1.1 connection will only be available if it is currently idle.

        An HTTP/2 connection will be available so long as the stream ID space is
        not yet exhausted, and the connection is not in an error state.

        While the connection is being established we may not yet know if it is going
        to result in an HTTP/1.1 or HTTP/2 connection. The connection should be
        treated as being available, but might ultimately raise `ConnectionNotAvailable`
        exceptions if multiple requests are attempted over a connection
        that ends up being established as HTTP/1.1.
        """
        raise NotImplementedError()  # pragma: no cover

    def has_expired(self) -> bool:
        """
        Return `True` if the connection is idle and it has passed the expiry
        time on its keep-alive.
        """
        raise NotImplementedError()  # pragma: no cover

    def is_idle(self) -> bool:
        """
        Return `True` if the connection is currently idle.
        """
        raise NotImplementedError()  # pragma: no cover

    def can_multiplex(self) -> bool:
        """
        Return `True` if the connection can serve multiple requests
        concurrently, such as an established HTTP/2 connection.

        The default covers HTTP/1.1-style implementations, which serve a
        single request at a time.
        """
        return False

    def is_closed(self) -> bool:
        """
        Return `True` if the connection has been closed.

        Used when a response is closed to determine if the connection may be
        returned to the connection pool or not.
        """
        raise NotImplementedError()  # pragma: no cover


AsyncConnectionInterface.__module__ = "httpcore2"
