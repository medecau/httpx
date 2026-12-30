import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Iterable
from functools import partial
from typing import Any
from unittest.mock import patch

import anyio
import h2.config
import h2.connection
import h2.events
import hpack
import hyperframe.frame
import pytest
from trio.testing import MockClock

import httpcore2
from httpcore2._async import http2
from httpcore2._async.connection_pool import AsyncPoolRequest
from httpcore2._synchronization import AsyncEvent

from ._async.test_connection_pool import ROUTES
from ._async.test_http_proxy import HTTP1ThenHTTP2Backend


@pytest.fixture(params=["asyncio", "trio"])
def anyio_backend(request: pytest.FixtureRequest) -> str | tuple[str, dict[str, MockClock]]:
    if request.param == "trio":
        return "trio", {"clock": MockClock(autojump_threshold=0)}
    return "asyncio"


class SlowWriteStream(httpcore2.AsyncNetworkStream):
    """
    A stream that we can use to test cancellations during
    the request writing.
    """

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await anyio.sleep(999)

    async def aclose(self) -> None:
        await anyio.sleep(0)


class HandshakeThenSlowWriteStream(httpcore2.AsyncNetworkStream):
    """
    A stream that we can use to test cancellations during
    the HTTP/2 request writing, after allowing the initial
    handshake to complete.
    """

    def __init__(self) -> None:
        self._handshake_complete = False

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        if not self._handshake_complete:
            self._handshake_complete = True
        else:
            await anyio.sleep(999)

    async def aclose(self) -> None:
        await anyio.sleep(0)


class SlowReadStream(httpcore2.AsyncNetworkStream):
    """
    A stream that we can use to test cancellations during
    the response reading.
    """

    def __init__(self, buffer: list[bytes]):
        self._buffer = buffer

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        pass

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        if not self._buffer:
            await anyio.sleep(999)
        return self._buffer.pop(0)

    async def aclose(self) -> None:
        await anyio.sleep(0)


class SlowWriteBackend(httpcore2.AsyncNetworkBackend):
    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore2.SOCKET_OPTION] | None = None,
    ) -> httpcore2.AsyncNetworkStream:
        return SlowWriteStream()


class SlowReadBackend(httpcore2.AsyncNetworkBackend):
    def __init__(self, buffer: list[bytes]):
        self._buffer = buffer

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore2.SOCKET_OPTION] | None = None,
    ) -> httpcore2.AsyncNetworkStream:
        # Like a real connect, let other tasks run and then return without a cancellation point.
        await anyio.lowlevel.cancel_shielded_checkpoint()
        return SlowReadStream(self._buffer)


@pytest.mark.anyio
async def test_connection_pool_timeout_during_request() -> None:
    """
    An async timeout when writing an HTTP/1.1 response on the connection pool
    should leave the pool in a consistent state.

    In this case, that means the connection will become closed, and no
    longer remain in the pool.
    """
    network_backend = SlowWriteBackend()
    async with httpcore2.AsyncConnectionPool(network_backend=network_backend) as pool:
        with anyio.move_on_after(0.01):
            await pool.request("GET", "http://example.com")
        assert not pool.connections


@pytest.mark.anyio
async def test_connection_pool_timeout_during_response() -> None:
    """
    An async timeout when reading an HTTP/1.1 response on the connection pool
    should leave the pool in a consistent state.

    In this case, that means the connection will become closed, and no
    longer remain in the pool.
    """
    network_backend = SlowReadBackend(
        [
            b"HTTP/1.1 200 OK\r\n",
            b"Content-Type: plain/text\r\n",
            b"Content-Length: 1000\r\n",
            b"\r\n",
            b"Hello, world!...",
        ]
    )
    async with httpcore2.AsyncConnectionPool(network_backend=network_backend) as pool:
        with anyio.move_on_after(0.01):
            await pool.request("GET", "http://example.com")
        assert not pool.connections


@pytest.mark.anyio
async def test_connection_pool_cancellation_during_waiting_for_connection() -> None:
    """
    A cancellation while a request is waiting for a connection should leave
    the pool in a consistent state.

    In this case, that means the new (not-yet-connected) connection is
    discarded and no longer remains in the pool.
    """

    async def wait_for_connection(self: Any, *args: Any, **kwargs: Any) -> None:
        await anyio.sleep(999)

    with patch(
        "httpcore2._async.connection_pool.AsyncPoolRequest.wait_for_connection",
        new=wait_for_connection,
    ):
        async with httpcore2.AsyncConnectionPool() as pool:
            with anyio.move_on_after(0.01):
                await pool.request("GET", "http://example.com")
            assert not pool.connections


@pytest.mark.anyio
@pytest.mark.parametrize("http2", [False, True])
async def test_connection_pool_cancellation_does_not_strand_connection(http2: bool) -> None:
    """
    Wherever a request is cancelled, the pool must not keep a connection that no request uses and that is not idle,
    since nothing would ever remove it.
    """
    for checkpoints in range(130):
        async with httpcore2.AsyncConnectionPool(
            network_backend=SlowReadBackend([]), http1=not http2, http2=http2
        ) as pool:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(pool.request, "GET", "http://example.com/")
                for _ in range(checkpoints):
                    await anyio.lowlevel.checkpoint()
                task_group.cancel_scope.cancel()
            assert all(connection.is_idle() for connection in pool.connections)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_connection_pool_task_cancellation_during_response_close_trace() -> None:
    """
    `Task.cancel()` bypasses AnyIO's shielding. When it stops the clean-up of a connection, the pool closes it.
    """

    async def trace(name: str, info: dict[str, Any]) -> None:
        if name == "http11.response_closed.started":
            await anyio.sleep(999)

    network_backend = SlowReadBackend([b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"])
    async with httpcore2.AsyncConnectionPool(network_backend=network_backend) as pool:
        request = asyncio.create_task(pool.request("GET", "http://example.com/", extensions={"trace": trace}))
        await anyio.wait_all_tasks_blocked()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        assert not pool.connections


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_connection_pool_task_cancellation_during_response_close() -> None:
    """
    `Task.cancel()` bypasses AnyIO's shielding, and should not stop a waiting request from getting the connection slot.
    """
    network_backend = SlowReadBackend(
        [b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n", b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK"]
    )
    async with httpcore2.AsyncConnectionPool(network_backend=network_backend, max_connections=1) as pool:
        request = httpcore2.Request("GET", "http://example.com/", headers={"Host": "example.com"})
        response = await pool.handle_async_request(request)
        waiting = asyncio.create_task(pool.request("GET", "http://example.com/", extensions={"timeout": {"pool": 1}}))
        closing = asyncio.create_task(response.aclose())
        await asyncio.sleep(0)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert (await waiting).content == b"OK"


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_connection_pool_task_cancellation_before_a_new_http2_connection_is_used() -> None:
    """
    `Task.cancel()` may end a request while the pool closes other connections for it. Its own connection, which no
    request has used, has to expire then like any other.
    """

    class Stream(httpcore2.AsyncMockStream):
        async def aclose(self) -> None:
            if requests:
                requests.pop().cancel()
            await asyncio.sleep(0)

    class SlowConnectBackend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            await anyio.sleep(0.05)
            return Stream([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1) + end], http2=True)

    end = hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize()
    requests: list[asyncio.Task[Any]] = []
    network_backend = SlowConnectBackend([])
    async with httpcore2.AsyncConnectionPool(
        network_backend=network_backend, http2=True, keepalive_expiry=0.01
    ) as pool:
        await pool.request("GET", "https://a.example.com/")
        # The first connection expires while this one is established.
        request = asyncio.create_task(pool.request("GET", "https://b.example.com/"))
        requests.append(request)
        with pytest.raises(asyncio.CancelledError):
            await request
        assert [connection.is_idle() for connection in pool.connections] == [True]
        await anyio.sleep(0.02)
        assert [connection.has_expired() for connection in pool.connections] == [True]


@pytest.mark.anyio
async def test_connection_pool_cancellation_of_waiting_request() -> None:
    """
    A cancelled request that only waits for another one to connect must not make the pool forget the connection.
    """

    class SlowConnectBackend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            await anyio.sleep(0.05)
            return await super().connect_tcp(*args, **kwargs)

    network_backend = SlowConnectBackend([b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"])
    async with httpcore2.AsyncConnectionPool(network_backend=network_backend, http2=True) as pool:
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(pool.request, "GET", "https://example.com/")
            await anyio.wait_all_tasks_blocked()
            with anyio.move_on_after(0.01):
                await pool.request("GET", "https://example.com/")
        assert len(pool.connections) == 1


@pytest.mark.anyio
async def test_h11_timeout_during_request() -> None:
    """
    An async timeout on an HTTP/1.1 during the request writing
    should leave the connection in a neatly closed state.
    """
    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = SlowWriteStream()
    async with httpcore2.AsyncHTTP11Connection(origin, stream) as conn:
        with anyio.move_on_after(0.01):
            await conn.request("GET", "http://example.com")
        assert conn.is_closed()


@pytest.mark.anyio
async def test_h11_cancellation_while_closing_disconnected_idle_connection() -> None:
    """
    A cancellation while closing an idle HTTP/1.1 connection that the server
    disconnected should still close the network stream.
    """
    scope = anyio.CancelScope()
    closed = False

    class DisconnectedStream(httpcore2.AsyncMockStream):
        def get_extra_info(self, info: str) -> Any:
            return True if info == "is_readable" else super().get_extra_info(info)

        async def aclose(self) -> None:
            scope.cancel()
            await anyio.lowlevel.checkpoint()
            nonlocal closed
            closed = True

    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = DisconnectedStream([b"HTTP/1.1 200 OK\r\n", b"Content-Length: 0\r\n", b"\r\n"])
    conn = httpcore2.AsyncHTTP11Connection(origin, stream)
    await conn.request("GET", "http://example.com")
    with scope:
        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "http://example.com")
    assert closed


@pytest.mark.anyio
async def test_h11_timeout_during_response() -> None:
    """
    An async timeout on an HTTP/1.1 during the response reading
    should leave the connection in a neatly closed state.
    """
    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = SlowReadStream(
        [
            b"HTTP/1.1 200 OK\r\n",
            b"Content-Type: plain/text\r\n",
            b"Content-Length: 1000\r\n",
            b"\r\n",
            b"Hello, world!...",
        ]
    )
    async with httpcore2.AsyncHTTP11Connection(origin, stream) as conn:
        with anyio.move_on_after(0.01):
            await conn.request("GET", "http://example.com")
        assert conn.is_closed()


@pytest.mark.anyio
@pytest.mark.parametrize("cancel_waiter", [False, True])
@pytest.mark.parametrize("close_before_settings", [False, True])
async def test_h2_queued_request_after_stream_limit_decrease(cancel_waiter: bool, close_before_settings: bool) -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}
            ).serialize(),
            *[
                hyperframe.frame.HeadersFrame(
                    stream_id=stream_id,
                    data=hpack.Encoder().encode([(b":status", b"200")]),
                    flags=["END_HEADERS"],
                ).serialize()
                for stream_id in (1, 3)
            ],
            hyperframe.frame.DataFrame(stream_id=1, data=b"response a", flags=["END_STREAM"]).serialize(),
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1}
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=3, data=b"response b").serialize(),
            hyperframe.frame.DataFrame(stream_id=3, flags=["END_STREAM"]).serialize(),
            *[
                hyperframe.frame.HeadersFrame(
                    stream_id=stream_id,
                    data=hpack.Encoder().encode([(b":status", b"200")]),
                    flags=["END_HEADERS", "END_STREAM"],
                ).serialize()
                for stream_id in (5, 7)
            ],
        ]
    )
    statuses: list[int] = []
    waiter_scope = anyio.CancelScope()

    async def fetch(conn: httpcore2.AsyncHTTP2Connection) -> None:
        with waiter_scope:
            response = await conn.request("GET", "https://example.com/queued")
            statuses.append(response.status)

    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with anyio.fail_after(2):
            async with conn.stream("GET", "https://example.com/a") as response_a:

                async def trace(name: str, info: dict[str, Any]) -> None:
                    if name == "http2.receive_remote_settings.started" and not close_before_settings:
                        await response_a.aclose()
                        await anyio.wait_all_tasks_blocked()

                async with conn.stream("GET", "https://example.com/b", extensions={"trace": trace}) as response_b:
                    async with anyio.create_task_group() as task_group:
                        task_group.start_soon(fetch, conn)
                        await anyio.wait_all_tasks_blocked()
                        assert await response_a.aread() == b"response a"
                        if close_before_settings:
                            await response_a.aclose()

                        iterator = response_b.aiter_stream()
                        assert await anext(iterator) == b"response b"
                        await anyio.wait_all_tasks_blocked()
                        if not close_before_settings:
                            assert statuses == []
                        expected_statuses = statuses.copy() if cancel_waiter else [200]
                        if cancel_waiter:
                            waiter_scope.cancel()
                            await anyio.wait_all_tasks_blocked()
                        async for chunk in iterator:
                            assert chunk == b""
                        await response_b.aclose()

            assert statuses == expected_statuses
            response = await conn.request("GET", "https://example.com/reused")
            assert response.status == 200
            assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_stream_limit_capacity() -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    buffer = [
        hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}).serialize(),
        *[
            hyperframe.frame.HeadersFrame(
                stream_id=stream_id,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize()
            for stream_id in (1, 3)
        ],
        hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1}).serialize(),
        hyperframe.frame.DataFrame(stream_id=3, data=b"response b").serialize(),
        hyperframe.frame.DataFrame(stream_id=1, data=b"response a", flags=["END_STREAM"]).serialize(),
        hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}).serialize(),
        hyperframe.frame.DataFrame(stream_id=3, data=b"more").serialize(),
        hyperframe.frame.HeadersFrame(
            stream_id=5,
            data=hpack.Encoder().encode([(b":status", b"200")]),
            flags=["END_HEADERS", "END_STREAM"],
        ).serialize(),
    ]
    stream = httpcore2.AsyncMockStream(buffer)
    statuses: list[int] = []

    async def fetch(conn: httpcore2.AsyncHTTP2Connection) -> None:
        response = await conn.request("GET", "https://example.com/queued")
        statuses.append(response.status)

    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with anyio.fail_after(2):
            async with conn.stream("GET", "https://example.com/a") as response_a:
                async with conn.stream("GET", "https://example.com/b") as response_b:
                    iterator = response_b.aiter_stream()
                    assert await anext(iterator) == b"response b"
                    assert await response_a.aread() == b"response a"
                    await response_a.aclose()

                    async with anyio.create_task_group() as task_group:
                        task_group.start_soon(fetch, conn)
                        await anyio.wait_all_tasks_blocked()
                        assert statuses == []

                        assert await anext(iterator) == b"more"
                        await anyio.wait_all_tasks_blocked()
                        assert statuses == [200]

                    buffer.append(hyperframe.frame.DataFrame(stream_id=3, flags=["END_STREAM"]).serialize())
                    async for chunk in iterator:
                        assert chunk == b""

            assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_timeout_during_handshake() -> None:
    """
    An async timeout on an HTTP/2 during the initial handshake
    should leave the connection in a neatly closed state.
    """
    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = SlowWriteStream()
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        with anyio.move_on_after(0.01):
            await conn.request("GET", "http://example.com")
        assert conn.is_closed()


@pytest.mark.anyio
async def test_h2_timeout_during_request() -> None:
    """
    An async timeout on an HTTP/2 connection while it is writing should close the connection
    once no other request uses it.

    Nobody knows how much of the data was sent, so nothing else may be written.
    """
    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = HandshakeThenSlowWriteStream()
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        with anyio.move_on_after(0.01):
            await conn.request("GET", "http://example.com")

        assert conn.is_closed()


class SteppedHTTP2Stream(httpcore2.AsyncMockStream):
    """
    Allows two streams at a time, answers each request, and starts every write at a cancellation point,
    as the real streams do. Writes wait while `writable` is not set.
    """

    def __init__(self) -> None:
        super().__init__(
            [
                hyperframe.frame.SettingsFrame(
                    settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}
                ).serialize(),
                *[
                    hyperframe.frame.HeadersFrame(
                        stream_id=stream_id,
                        data=hpack.Encoder().encode([(b":status", b"200")]),
                        flags=["END_HEADERS", "END_STREAM"],
                    ).serialize()
                    for stream_id in (1, 3, 5, 7)
                ],
            ]
        )
        self.written = b""
        self.writable = anyio.Event()
        self.writable.set()

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await anyio.lowlevel.checkpoint_if_cancelled()
        await self.writable.wait()
        self.written += buffer


@pytest.mark.anyio
async def test_h2_cancellation_during_write_fails_other_requests() -> None:
    """
    A cancelled write may have lost frames of other requests. They should fail, and not wait for an answer.
    """
    stream = SteppedHTTP2Stream()
    async with httpcore2.AsyncHTTP2Connection(httpcore2.Origin(b"https", b"example.com", 443), stream) as conn:
        await conn.request("GET", "https://example.com/")
        stream.writable = anyio.Event()
        with anyio.fail_after(2):
            async with anyio.create_task_group() as task_group:
                scope = anyio.CancelScope()

                async def cancelled() -> None:
                    with scope:
                        await conn.request("GET", "https://example.com/")

                async def waiting() -> None:
                    with pytest.raises(httpcore2.WriteError):
                        await conn.request("GET", "https://example.com/")

                task_group.start_soon(cancelled)
                await anyio.wait_all_tasks_blocked()
                task_group.start_soon(waiting)
                await anyio.wait_all_tasks_blocked()
                scope.cancel()
                await anyio.wait_all_tasks_blocked()
                stream.writable.set()
        assert conn.is_closed()


@pytest.mark.anyio
async def test_h2_cancellation_while_waiting_to_write_keeps_connection() -> None:
    """
    A cancellation that arrives together with the write lock should not lose data. The connection stays usable.
    """
    stream = SteppedHTTP2Stream()
    scope = anyio.CancelScope()

    async def trace(name: str, info: dict[str, Any]) -> None:
        if name == "http2.send_request_headers.complete":  # The lock has just been handed over.
            scope.cancel()

    async with httpcore2.AsyncHTTP2Connection(httpcore2.Origin(b"https", b"example.com", 443), stream) as conn:
        await conn.request("GET", "https://example.com/")
        stream.writable = anyio.Event()
        with anyio.fail_after(2):
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(partial(conn.request, "GET", "https://example.com/", extensions={"trace": trace}))
                await anyio.wait_all_tasks_blocked()

                async def cancelled() -> None:
                    with scope:
                        await conn.request("GET", "https://example.com/")

                task_group.start_soon(cancelled)
                await anyio.wait_all_tasks_blocked()
                stream.writable.set()
        assert scope.cancelled_caught
        await conn.request("GET", "https://example.com/")

    server = h2.connection.H2Connection(h2.config.H2Configuration(client_side=False))
    events = server.receive_data(stream.written)
    assert [event.stream_id for event in events if isinstance(event, h2.events.RequestReceived)] == [1, 3, 5, 7]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "failure, limit_known",
    [(httpcore2.ReadError, True), (httpcore2.ReadError, False), (httpcore2.ReadTimeout, True)],
)
async def test_h2_request_waiting_for_stream_of_failed_connection(failure: type[Exception], limit_known: bool) -> None:
    """
    A request that waits for a free stream on a connection that fails should be sent on a new connection.
    After a timeout it should fail as well. Otherwise, the waiting requests time out one after another.
    """
    connected = 0

    class Stream(SteppedHTTP2Stream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            nonlocal limit_known
            if connected == 1:
                await anyio.wait_all_tasks_blocked()
                if not limit_known:
                    raise failure()
                limit_known = False
                return hyperframe.frame.SettingsFrame(
                    settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1}
                ).serialize()
            return await super().read(max_bytes, timeout)

    class Backend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            nonlocal connected
            connected += 1
            return Stream()

    results: list[Any] = []

    async def fetch(pool: httpcore2.AsyncConnectionPool) -> None:
        try:
            results.append((await pool.request("GET", "http://example.com/")).status)
        except failure as exc:
            results.append(type(exc))

    async with httpcore2.AsyncConnectionPool(network_backend=Backend([]), http1=False, http2=True) as pool:
        async with anyio.create_task_group() as task_group:
            for _ in range(3):
                task_group.start_soon(fetch, pool)
    assert results == ([failure, 200, 200] if failure is httpcore2.ReadError else [failure] * 3)


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_h2_task_cancellation_of_waiting_request_while_closing() -> None:
    """
    `Task.cancel()` of a waiting request while its connection is being closed should not keep the next one waiting.
    """
    closing = anyio.Event()

    class FailedStream(httpcore2.AsyncMockStream):
        async def aclose(self) -> None:
            await closing.wait()

    conn = httpcore2.AsyncHTTP2Connection(httpcore2.Origin(b"https", b"example.com", 443), FailedStream([]))
    requests = [asyncio.create_task(conn.request("GET", "https://example.com/")) for _ in range(3)]
    await anyio.wait_all_tasks_blocked()
    requests[1].cancel()
    await anyio.wait_all_tasks_blocked()
    closing.set()
    with anyio.fail_after(2):
        with pytest.raises(httpcore2.RemoteProtocolError):
            await requests[0]
        for request in requests[1:]:
            with pytest.raises(httpcore2.ConnectionNotAvailable):
                await request


@pytest.mark.anyio
async def test_h2_request_waiting_for_cancelled_handshake() -> None:
    """
    A request that waits while another one opens the connection should be sent on a new connection
    if that one is cancelled.
    """
    streams: list[httpcore2.AsyncNetworkStream] = [SlowWriteStream(), SteppedHTTP2Stream()]

    class Backend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            return streams.pop(0)

    async with httpcore2.AsyncConnectionPool(network_backend=Backend([]), http1=False, http2=True) as pool:
        async with anyio.create_task_group() as task_group:
            scope = anyio.CancelScope()

            async def cancelled() -> None:
                with scope:
                    await pool.request("GET", "http://example.com/")

            task_group.start_soon(cancelled)
            await anyio.wait_all_tasks_blocked()
            task_group.start_soon(pool.request, "GET", "http://example.com/")
            await anyio.wait_all_tasks_blocked()
            scope.cancel()
        assert streams == []


@pytest.mark.anyio
async def test_h2_timeout_during_response() -> None:
    """
    An async timeout on an HTTP/2 during the response reading
    should leave the connection in a neatly idle state.

    The connection is not closed because it is multiplexed,
    and a timeout on one request does not require the entire
    connection be closed.
    """
    origin = httpcore2.Origin(b"http", b"example.com", 80)
    stream = SlowReadStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=1,
                data=hpack.Encoder().encode(
                    [
                        (b":status", b"200"),
                        (b"content-type", b"plain/text"),
                    ]
                ),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!...", flags=[]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        with anyio.move_on_after(0.01):
            await conn.request("GET", "http://example.com")

        assert not conn.is_closed()
        assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_cancellation_during_handshake_keeps_stream_limit() -> None:
    """
    Wherever the first request on a connection is cancelled, only one stream may be open until the server has sent
    its limit.
    """

    class SilentStream(httpcore2.AsyncMockStream):
        async def write(self, buffer: bytes, timeout: float | None = None) -> None:
            frame, _ = hyperframe.frame.Frame.parse_frame_header(memoryview(buffer[:9]))
            opened.append(isinstance(frame, hyperframe.frame.HeadersFrame))

        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            await anyio.sleep_forever()
            raise NotImplementedError

    origin = httpcore2.Origin(b"https", b"example.com", 443)
    for checkpoints in range(130):
        opened: list[bool] = []
        conn = httpcore2.AsyncHTTP2Connection(origin=origin, stream=SilentStream([]))
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(conn.request, "GET", "https://example.com/")
            for _ in range(checkpoints):
                await anyio.lowlevel.checkpoint()
            task_group.cancel_scope.cancel()
        if not conn.is_closed():  # It closes if the connection preface was not sent completely.
            opened.clear()
            async with anyio.create_task_group() as task_group:
                for _ in range(2):
                    task_group.start_soon(conn.request, "GET", "https://example.com/")
                await anyio.wait_all_tasks_blocked()
                task_group.cancel_scope.cancel()
            assert sum(opened) == 1, checkpoints


class GatedWriteStream(SlowReadStream):
    """
    A stream whose writes wait while the server does not read.
    """

    reading = True

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        with anyio.move_on_after(timeout):
            while not self.reading:
                await anyio.sleep(0.001)
            self.written = buffer
            return
        raise httpcore2.WriteTimeout


def h2_response_headers(stream_id: int) -> bytes:
    data = hpack.Encoder().encode([(b":status", b"200")])
    return hyperframe.frame.HeadersFrame(stream_id=stream_id, data=data, flags=["END_HEADERS"]).serialize()


@pytest.mark.anyio
async def test_h2_close_response_when_server_does_not_read() -> None:
    """
    Closing a response tells the server, but it neither waits without a limit nor fails if that is impossible. Requests
    that are queued on the connection then need another one.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    settings = {hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1}
    stream = GatedWriteStream([hyperframe.frame.SettingsFrame(settings=settings).serialize(), h2_response_headers(1)])

    async def queued_request() -> None:
        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "https://example.com/")

    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        conn.CANCEL_STREAM_TIMEOUT = 0.01
        with anyio.fail_after(1):
            async with anyio.create_task_group() as task_group:
                async with conn.stream("GET", "https://example.com/", extensions={"timeout": {"write": None}}):
                    task_group.start_soon(queued_request)
                    await anyio.wait_all_tasks_blocked()
                    stream.reading = False
        assert conn.is_closed()


@pytest.mark.anyio
async def test_h2_close_response_during_a_write() -> None:
    """
    Closing a response does not wait for another request that is writing. That request tells the server instead.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = GatedWriteStream([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        async with anyio.create_task_group() as task_group:
            async with conn.stream("GET", "https://example.com/"):
                stream.reading = False
                task_group.start_soon(conn.request, "GET", "https://example.com/")
                await anyio.wait_all_tasks_blocked()
            assert not conn.is_idle()
            stream.reading = True
            await anyio.sleep(0.1)
            assert stream.written == hyperframe.frame.RstStreamFrame(stream_id=1, error_code=8).serialize()
            task_group.cancel_scope.cancel()


@pytest.mark.anyio
async def test_h2_read_timeout_while_another_request_reads() -> None:
    """
    The read timeout of a request applies while another one, which has more time, reads for both. Any data starts the
    time again.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    buffer = [hyperframe.frame.SettingsFrame().serialize()]

    class Stream(SlowReadStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            with anyio.move_on_after(timeout):
                await anyio.sleep(0.03)
                return await super().read(max_bytes, timeout)
            raise httpcore2.ReadTimeout()  # pragma: no cover

    async with httpcore2.AsyncHTTP2Connection(origin, Stream(buffer)) as conn:
        with anyio.fail_after(5):
            async with anyio.create_task_group() as task_group:
                for _ in range(2):
                    task_group.start_soon(conn.request, "GET", "https://example.com/")
                await anyio.sleep(0.04)
                # Frames that need no answer. The request that reads now would let another one read before it writes.
                buffer.extend([hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=1).serialize()] * 4)
                with pytest.raises(httpcore2.ReadTimeout):
                    await conn.request("GET", "https://example.com/", extensions={"timeout": {"read": 0.05}})
                assert buffer == []
                assert not conn.is_available() and not conn.is_closed()
                task_group.cancel_scope.cancel()


@pytest.mark.anyio
async def test_h2_connection_is_not_idle_after_a_request_waited_for_a_stream() -> None:
    """
    The pool may close an idle connection, so a connection must not count as idle while a request runs that had to wait
    until the one before it ended.
    """
    settings = hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1})
    buffer = [settings.serialize(), h2_response_headers(1), h2_response_headers(3)]
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, SlowReadStream(buffer), keepalive_expiry=0) as conn:

        async def wait_for_stream() -> None:
            async with conn.stream("GET", "https://example.com/"):
                assert not conn.is_idle() and not conn.has_expired()

        async with anyio.create_task_group() as task_group:
            async with conn.stream("GET", "https://example.com/"):
                task_group.start_soon(wait_for_stream)
                await anyio.wait_all_tasks_blocked()
        assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_invalid_frame_fails_all_requests() -> None:
    """
    If the server sends an invalid frame, all requests should fail at once, not only the one that read it.
    """
    data_without_stream = b"\x00\x00\x00\x00\x00\x00\x00\x00\x00"
    buffer = [hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1), h2_response_headers(3)]
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, SlowReadStream(buffer)) as conn:

        async def read(response: httpcore2.Response) -> None:
            with pytest.raises(httpcore2.RemoteProtocolError):
                await response.aread()

        async with conn.stream("GET", "https://example.com/") as first:
            async with conn.stream("GET", "https://example.com/") as second:
                buffer.append(data_without_stream)
                with anyio.fail_after(2):
                    async with anyio.create_task_group() as task_group:
                        task_group.start_soon(read, first)
                        task_group.start_soon(read, second)
        assert conn.is_closed()


@pytest.mark.anyio
async def test_h2_cancellation_in_trace_callback_keeps_events_of_other_requests() -> None:
    """
    A request that is cancelled in its trace callback has read data for another one, which should still receive it.
    """
    settings = hyperframe.frame.SettingsFrame().serialize()
    data = hyperframe.frame.DataFrame(stream_id=3, data=b"data", flags=["END_STREAM"]).serialize()
    buffer = [settings, h2_response_headers(1), h2_response_headers(3)]
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    scope = anyio.CancelScope()

    async def trace(name: str, info: dict[str, Any]) -> None:
        if name == "http2.receive_remote_settings.started" and not buffer:
            scope.cancel()
            await anyio.lowlevel.checkpoint()

    async with httpcore2.AsyncHTTP2Connection(origin, SlowReadStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/", extensions={"trace": trace}) as first:
            async with conn.stream("GET", "https://example.com/") as second:
                buffer.append(settings + data)
                with scope:
                    await first.aread()
                assert scope.cancelled_caught
                with anyio.fail_after(2):
                    assert await second.aread() == b"data"


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
async def test_h2_read_timeout_after_another_request_stops_reading() -> None:
    """
    A request that waited while another one read has only the rest of its time when it reads itself.
    """
    timeouts: list[float | None] = []

    class SilentStream(SlowReadStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            timeouts.append(timeout)
            with anyio.move_on_after(timeout):
                await anyio.sleep_forever()
            raise httpcore2.ReadTimeout()

    async with httpcore2.AsyncHTTP2Connection(
        httpcore2.Origin(b"https", b"example.com", 443), SilentStream([])
    ) as conn:

        async def wait_for_stream(timeout: float) -> None:
            with pytest.raises(httpcore2.PoolTimeout):
                await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": timeout}})

        async def body() -> AsyncIterator[bytes]:
            for timeout in (0.1, 0.05):
                task_group.start_soon(wait_for_stream, timeout)
                await anyio.wait_all_tasks_blocked()
            yield b"data"

        async with anyio.create_task_group() as task_group:
            with pytest.raises(httpcore2.ReadTimeout):
                await conn.request(
                    "POST", "https://example.com/", content=body(), extensions={"timeout": {"read": 0.2}}
                )
    assert timeouts[-1] is not None and timeouts[-1] < 0.15


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_h2_task_cancellation_of_the_next_reader() -> None:
    """
    `Task.cancel()` of the request that was just woken to read next should wake another one.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    end = hyperframe.frame.DataFrame(stream_id=5, data=b"", flags=["END_STREAM"]).serialize()
    readable = anyio.Event()

    class Stream(httpcore2.AsyncMockStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            if self._buffer[0] is answer:
                await readable.wait()
            return await super().read(max_bytes, timeout)

    answer = h2_response_headers(1)
    stream = Stream([hyperframe.frame.SettingsFrame().serialize(), answer, h2_response_headers(5) + end])
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:

        async def trace(name: str, info: dict[str, Any]) -> None:
            if name == "http2.receive_response_headers.complete":
                requests[1].cancel()

        async def first() -> None:
            async with conn.stream("GET", "https://example.com/", extensions={"trace": trace}):
                pass

        async def get() -> int:
            return (await conn.request("GET", "https://example.com/")).status

        requests: list[asyncio.Task[int | None]] = [asyncio.create_task(first())]
        await anyio.wait_all_tasks_blocked()
        requests += [asyncio.create_task(get()) for _ in range(2)]
        await anyio.wait_all_tasks_blocked()
        readable.set()
        with anyio.fail_after(2):
            await requests[0]
            with pytest.raises(asyncio.CancelledError):
                await requests[1]
            assert await requests[2] == 200


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
async def test_pool_timeout_includes_the_wait_for_a_connection_that_cannot_be_used(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    With `http2=True`, requests wait for a connection that may turn out to use HTTP/1.1, and then they need another
    one. This should not give them the whole pool timeout again.
    """
    timeouts: list[float | None] = []
    wait_for_connection = AsyncPoolRequest.wait_for_connection

    async def recorded_wait(self: AsyncPoolRequest, timeout: float | None = None) -> Any:
        timeouts.append(timeout)
        return await wait_for_connection(self, timeout)

    monkeypatch.setattr(AsyncPoolRequest, "wait_for_connection", recorded_wait)

    class SlowConnectBackend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            await anyio.sleep(0.1)
            return await super().connect_tcp(*args, **kwargs)

    async def wait_for_first() -> None:
        with pytest.raises(httpcore2.PoolTimeout):
            await pool.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0.2}})

    backend = SlowConnectBackend([b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"])
    async with httpcore2.AsyncConnectionPool(network_backend=backend, max_connections=1, http2=True) as pool:
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(wait_for_first)
            async with pool.stream("GET", "https://example.com/"):
                await anyio.sleep(0.3)
    assert len(timeouts) == 3
    assert timeouts[-1] is not None and timeouts[-1] < 0.15


class PushBuffer(list[bytes]):
    """
    The buffer of a `PushStream`, which tells it about new data.

    If the stream looked for data in intervals instead, it could stay in step with `anyio.wait_all_tasks_blocked()`,
    which looks every 100 ms on asyncio, and would then never find it blocked.
    """

    changed: anyio.Event | None = None

    def append(self, data: bytes) -> None:
        super().append(data)
        if self.changed is not None:
            self.changed.set()


class PushStream(SlowReadStream):
    """
    A stream whose reads wait until the test has put something into the buffer, or until their timeout ends.
    """

    _buffer: PushBuffer

    def __init__(self, buffer: PushBuffer) -> None:
        super().__init__(buffer)
        self.written: list[bytes] = []

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.written.append(buffer)

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        with anyio.move_on_after(timeout):
            while not self._buffer:
                self._buffer.changed = anyio.Event()
                await self._buffer.changed.wait()
            return self._buffer.pop(0)
        raise httpcore2.ReadTimeout()


@pytest.mark.anyio
async def test_h2_stream_is_cancelled_after_a_read_timeout() -> None:
    """
    After a read timeout, the connection takes no new requests, but a running one may go on. The server should not send
    it the answers that nobody waits for any more, because they would use up the flow-control window.
    """
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    stream = PushStream(buffer)
    async with httpcore2.AsyncHTTP2Connection(httpcore2.Origin(b"https", b"example.com", 443), stream) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(response.aread)
                await anyio.wait_all_tasks_blocked()
                with pytest.raises(httpcore2.ReadTimeout):
                    await conn.request("GET", "https://example.com/", extensions={"timeout": {"read": 0.05}})
                assert not conn.is_available()
                assert stream.written[-1] == hyperframe.frame.RstStreamFrame(stream_id=3, error_code=8).serialize()
                buffer.append(hyperframe.frame.DataFrame(stream_id=1, data=b"data", flags=["END_STREAM"]).serialize())
        assert response.content == b"data"


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", [("trio", {"clock": MockClock(autojump_threshold=0)})])
async def test_h2_read_timeout_while_the_answer_is_read() -> None:
    """
    If the whole program was paused, the time of a waiting request may be over just before the request that reads for
    all receives the answer.
    """
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    end = hyperframe.frame.DataFrame(stream_id=3, data=b"", flags=["END_STREAM"]).serialize()
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:

                async def get() -> None:
                    result = await conn.request("GET", "https://example.com/", extensions={"timeout": {"read": 0.05}})
                    assert result.status == 200
                    task_group.cancel_scope.cancel()

                task_group.start_soon(response.aread)
                await anyio.wait_all_tasks_blocked()
                task_group.start_soon(get)
                await anyio.sleep(0.1)
                buffer.append(h2_response_headers(3) + end)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "reads_for_all, answers_ping, error",
    [(False, False, httpcore2.ReadError), (True, True, httpcore2.ReadError), (True, False, httpcore2.ReadTimeout)],
)
async def test_h2_response_closed_while_another_task_reads_it(
    reads_for_all: bool, answers_ping: bool, error: type[Exception]
) -> None:
    """
    The task that reads should notice it, and its timeout must not affect the other requests.
    """
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1), h2_response_headers(3)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = PushStream(buffer)
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        async with conn.stream("GET", "https://example.com/") as other:
            extensions = {"timeout": {"read": 0.05}}
            async with conn.stream("GET", "https://example.com/", extensions=extensions) as closed:

                async def read() -> None:
                    with pytest.raises(error):
                        await closed.aread()

                async with anyio.create_task_group() as task_group:
                    for start in (read, other.aread) if reads_for_all else (other.aread, read):
                        task_group.start_soon(start)
                        await anyio.wait_all_tasks_blocked()
                    await closed.aclose()
                    ping = hyperframe.frame.PingFrame(stream_id=0, opaque_data=bytes(8))
                    assert stream.written[-1].endswith(ping.serialize()) == reads_for_all
                    if answers_ping:
                        ping.flags.add("ACK")
                        buffer.append(ping.serialize())
                    await anyio.sleep(0.1)
                    data = hyperframe.frame.DataFrame(stream_id=1, data=b"data", flags=["END_STREAM"])
                    buffer.append(data.serialize())
        assert other.content == b"data"
        assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_refused_request_does_not_share_its_stream_id() -> None:
    """
    A refused request may not be cleaned up yet when the next one starts, for example because its trace callback waits.
    """
    end = [hyperframe.frame.DataFrame(stream_id=i, data=b"", flags=["END_STREAM"]).serialize() for i in (1, 5)]
    settings = hyperframe.frame.SettingsFrame().serialize()
    buffer = PushBuffer([settings, h2_response_headers(1) + end[0], h2_response_headers(5) + end[1]])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    go_on = anyio.Event()

    async def trace(name: str, info: dict[str, Any]) -> None:
        await go_on.wait()

    async def refused() -> None:
        with pytest.raises(httpcore2.LocalProtocolError):
            await conn.request("GET", "https://example.com/", headers={"x": "a\nb"}, extensions={"trace": trace})

    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        assert (await conn.request("GET", "https://example.com/")).status == 200
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(refused)
            await anyio.wait_all_tasks_blocked()
            async with conn.stream("GET", "https://example.com/", extensions={"timeout": {"read": 5}}) as response:
                go_on.set()
                await anyio.wait_all_tasks_blocked()
                await response.aread()
        assert response.status == 200
        assert conn.is_idle()


@pytest.mark.anyio
@pytest.mark.parametrize("timeout, error", [("pool", httpcore2.PoolTimeout), ("read", httpcore2.ReadTimeout)])
async def test_h2_request_waiting_for_a_silent_server(timeout: str, error: type[Exception]) -> None:
    """
    A request that waits for a stream has its pool timeout, and without one the read timeout.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = PushStream(PushBuffer([hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=1).serialize()]))
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:

        async def body() -> AsyncIterator[bytes]:
            with pytest.raises(error):
                await conn.request("GET", "https://example.com/", extensions={"timeout": {timeout: 0.05}})
            raise ZeroDivisionError
            yield b""  # pragma: no cover

        with pytest.raises(ZeroDivisionError):
            await conn.request("POST", "https://example.com/", headers={"content-length": "1"}, content=body())


@pytest.mark.anyio
async def test_h2_trace_callback_of_a_request_waiting_for_a_stream() -> None:
    """
    An error in a trace callback is not a reason to try another connection.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)

    async def trace(name: str, info: dict[str, Any]) -> None:
        raise ZeroDivisionError

    async def body() -> AsyncIterator[bytes]:
        await conn.request("GET", "https://example.com/", extensions={"trace": trace})
        yield b""  # pragma: no cover

    stream = PushStream(PushBuffer([hyperframe.frame.SettingsFrame().serialize()]))
    async with httpcore2.AsyncHTTP2Connection(origin, stream) as conn:
        with pytest.raises(ZeroDivisionError):
            await conn.request("POST", "https://example.com/", headers={"content-length": "1"}, content=body())


@pytest.mark.anyio
async def test_h2_upload_after_another_request_read_invalid_data() -> None:
    """
    An upload should report what ended the connection, and not that h2 refuses to send more on it.
    """
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:

        async def body() -> AsyncIterator[bytes]:
            buffer.append(b"\x00\x00\x00\x00\x00\x00\x00\x00\x00")  # DATA without a stream
            with pytest.raises(httpcore2.RemoteProtocolError):
                await response.aread()
            yield b"x"

        async with conn.stream("GET", "https://example.com/") as response:
            with pytest.raises(httpcore2.RemoteProtocolError):
                await conn.request("POST", "https://example.com/", headers={"content-length": "1"}, content=body())


@pytest.mark.anyio
async def test_connection_pool_replaces_unusable_connection_of_a_waiting_request() -> None:
    """
    A connection may fail while its only request waits for a stream. It must not keep its slot of the pool.
    """
    end = hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize()
    first = PushBuffer()
    buffers = [first, PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1) + end])]

    class Backend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            return PushStream(buffers.pop(0))

    async with httpcore2.AsyncConnectionPool(
        http1=False, http2=True, max_connections=1, network_backend=Backend([])
    ) as pool:

        async def get(scope: anyio.CancelScope) -> None:
            with scope:
                response = await pool.request("GET", "http://example.com/", extensions={"timeout": {"pool": 1}})
                assert response.status == 200

        cancelled, waiting = anyio.CancelScope(), anyio.CancelScope()
        async with anyio.create_task_group() as task_group:
            for scope in (cancelled, waiting):
                task_group.start_soon(get, scope)
                await anyio.wait_all_tasks_blocked()
            cancelled.cancel()
            await anyio.wait_all_tasks_blocked()
            first.append(b"")
        assert not buffers


@pytest.mark.anyio
async def test_connection_pool_keeps_idle_connection_of_a_starting_request() -> None:
    """
    An HTTP/2 connection is still idle when a request has just been assigned to it. The pool must not close it to make
    room for another host, which only threads are fast enough to ask for.
    """
    end = hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize()
    network_backend = SlowReadBackend([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1) + end])
    async with httpcore2.AsyncConnectionPool(
        http1=False, http2=True, max_connections=1, network_backend=network_backend
    ) as pool:
        await pool.request("GET", "http://example.com/")
        connections = pool.connections
        for url in ("http://example.com/", "http://example.org/"):
            pool._requests.append(AsyncPoolRequest(httpcore2.Request("GET", url)))
        assert pool._assign_requests_to_connections() == []
        assert pool.connections == connections
        assert [request.is_queued() for request in pool._requests] == [False, True]


@pytest.mark.anyio
async def test_h2_reads_do_not_wake_requests_that_cannot_go_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Uploads that wait for the flow-control window should not wake up each time that another request reads.
    """
    waits = 0

    class CountedEvent(AsyncEvent):
        async def wait(self, timeout: float | None = None) -> None:
            nonlocal waits
            waits += 1
            await super().wait(timeout)

    monkeypatch.setattr(http2, "AsyncEvent", CountedEvent)
    settings = hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.INITIAL_WINDOW_SIZE: 0})
    buffer = PushBuffer([settings.serialize(), h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:
                for _ in range(10):
                    task_group.start_soon(partial(conn.request, "POST", "https://example.com/", content=b"x"))
                await anyio.wait_all_tasks_blocked()
                buffer += [hyperframe.frame.DataFrame(stream_id=1, data=b"x" * 2000).serialize()] * 50
                buffer.append(hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize())
                assert len(await response.aread()) == 100_000
                task_group.cancel_scope.cancel()
    # Without the uploads, this is 0. If each of the 50 reads woke all uploads, it would be almost 500.
    assert waits < 50


@pytest.mark.anyio
async def test_h2_reset_of_an_upload_that_waits() -> None:
    """
    An upload whose stream the server has closed must not disturb the request that reads for both.
    """
    settings = hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.INITIAL_WINDOW_SIZE: 0})
    end = [hyperframe.frame.DataFrame(stream_id=i, data=b"", flags=["END_STREAM"]).serialize() for i in (1, 5)]
    buffer = PushBuffer([settings.serialize(), h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)

    async def upload() -> None:
        with pytest.raises(httpcore2.ProtocolError):
            await conn.request("POST", "https://example.com/", content=b"x")

    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(response.aread)
                await anyio.wait_all_tasks_blocked()
                task_group.start_soon(upload)
                await anyio.wait_all_tasks_blocked()
                buffer.append(hyperframe.frame.RstStreamFrame(stream_id=3).serialize())
                await anyio.sleep(0.1)
                # h2 forgets closed streams when a new one starts.
                task_group.start_soon(conn.request, "GET", "https://example.com/")
                await anyio.wait_all_tasks_blocked()
                buffer.append(h2_response_headers(5) + end[1])
                buffer.append(end[0])
        assert response.content == b""
        assert conn.is_idle()


@pytest.mark.anyio
@pytest.mark.parametrize("proxy, proxy_answers", ROUTES)
async def test_connection_pool_queued_requests_share_a_new_http2_connection(
    proxy: httpcore2.Proxy | None, proxy_answers: list[bytes]
) -> None:
    """
    If the first request in the queue of a full pool gets a new connection, and this turns out to use HTTP/2, the other
    requests to the same host should not have to wait until the first one ends.
    """
    settings = hyperframe.frame.SettingsFrame().serialize()
    buffer = [*proxy_answers, settings, h2_response_headers(1), h2_response_headers(3)]
    pool = httpcore2.AsyncConnectionPool(
        http2=True, proxy=proxy, max_connections=1, network_backend=HTTP1ThenHTTP2Backend(buffer)
    )
    opened: list[int] = []
    both_opened = anyio.Event()

    async def fetch() -> None:
        async with pool.stream("GET", "https://example.com/") as response:
            opened.append(response.status)
            if len(opened) == 2:
                both_opened.set()
            await both_opened.wait()

    with anyio.fail_after(5):
        async with pool, anyio.create_task_group() as task_group:
            async with pool.stream("GET", "https://other.example.com/"):
                task_group.start_soon(fetch)
                task_group.start_soon(fetch)
                await anyio.wait_all_tasks_blocked()
    assert opened == [200, 200]


@pytest.mark.anyio
@pytest.mark.parametrize("http2", [False, True])
async def test_connection_pool_close_ends_waiting_requests(http2: bool) -> None:
    """
    A request that waits when the pool is closed should not be sent afterwards, on a connection that nothing closes.
    """
    limit = hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1})
    answer = [limit.serialize(), h2_response_headers(1)] if http2 else [b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n"]
    buffers = [PushBuffer(answer)]

    class Backend(httpcore2.AsyncMockBackend):
        async def connect_tcp(self, *args: Any, **kwargs: Any) -> httpcore2.AsyncNetworkStream:
            return PushStream(buffers.pop())

    pool = httpcore2.AsyncConnectionPool(http1=not http2, http2=http2, max_connections=1, network_backend=Backend([]))

    async def wait() -> None:
        with pytest.raises(httpcore2.ConnectError):
            await pool.request("GET", "http://example.com/")

    async with pool.stream("GET", "http://example.com/"):
        with anyio.fail_after(5):
            async with anyio.create_task_group() as task_group:
                task_group.start_soon(wait)
                task_group.start_soon(wait)
                await anyio.wait_all_tasks_blocked()
                await pool.aclose()
    assert not pool.connections


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
async def test_h2_read_timeout_counts_from_the_last_data() -> None:
    """
    A request that waits for another one to read should not start its time again later than the data arrived.
    """
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:

                async def push() -> None:
                    await anyio.sleep(0.1)
                    buffer.append(hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=1).serialize())

                task_group.start_soon(response.aread)
                await anyio.wait_all_tasks_blocked()
                task_group.start_soon(push)
                started = time.monotonic()
                with pytest.raises(httpcore2.ReadTimeout):
                    await conn.request("GET", "https://example.com/", extensions={"timeout": {"read": 0.5}})
                assert 0.6 <= time.monotonic() - started < 0.9
                task_group.cancel_scope.cancel()


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
async def test_h2_answer_arrives_while_the_program_is_busy() -> None:
    """
    If the program is busy for longer than the read timeout, a request should still get an answer that has arrived.
    """

    class Stream(PushStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            assert timeout != 0  # A real stream would not even look for data.
            return await super().read(max_bytes, timeout)

    end, other_end = (
        hyperframe.frame.DataFrame(stream_id=stream_id, data=b"", flags=["END_STREAM"]).serialize()
        for stream_id in (1, 3)
    )
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    extensions = {"timeout": {"read": 0.2}}
    async with httpcore2.AsyncHTTP2Connection(origin, Stream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/", extensions=extensions) as response:
            async with anyio.create_task_group() as task_group:

                async def work() -> None:
                    await response.aread()
                    buffer.append(h2_response_headers(3) + other_end)
                    time.sleep(0.3)

                task_group.start_soon(work)
                await anyio.wait_all_tasks_blocked()
                buffer.append(end)
                other_response = await conn.request("GET", "https://example.com/", extensions=extensions)
                assert other_response.status == 200


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
@pytest.mark.parametrize("other_request_reads", [False, True])
@pytest.mark.parametrize("silent", [False, True])
async def test_h2_write_timeout_of_a_stalled_upload(silent: bool, other_request_reads: bool) -> None:
    """
    An upload that waits until the server allows more data has the write timeout, even if the server sends other frames.
    This must not fail the other requests. The connection takes new ones unless the server is silent, or allows no
    data for another upload either.
    """

    class PingStream(PushStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            await anyio.sleep(0.05)
            if not self._buffer and not silent:
                return hyperframe.frame.PingFrame(opaque_data=bytes(8)).serialize()
            return await super().read(max_bytes, timeout)

    settings = hyperframe.frame.SettingsFrame().serialize()
    buffer = PushBuffer([settings, h2_response_headers(1)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PingStream(buffer)) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with anyio.create_task_group() as task_group:
                if other_request_reads:
                    task_group.start_soon(response.aread)
                    await anyio.wait_all_tasks_blocked()
                for available in [False] if silent else [True, False]:
                    started = time.monotonic()
                    with pytest.raises(httpcore2.WriteTimeout):
                        await conn.request(
                            "POST",
                            "https://example.com/",
                            headers={"content-length": "70000"},
                            content=bytes(70000),
                            extensions={"timeout": {"write": 0.3}},
                        )
                    assert 0.3 <= time.monotonic() - started < 0.9
                    assert conn.is_available() is available
                buffer.append(hyperframe.frame.DataFrame(stream_id=1, data=b"OK", flags=["END_STREAM"]).serialize())
            assert await response.aread() == b"OK"


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])  # On trio, the tests do not use the real clock.
async def test_h2_write_timeout_of_uploads_that_share_a_slow_connection() -> None:
    """
    All requests share one window. An upload may have to wait until the others have sent their data, and should not time
    out as long as the server goes on.
    """

    class SlowStream(PushStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            await anyio.sleep(0.2)
            return self._buffer.pop(0)

    async def upload(size: int) -> None:
        response = await conn.request(
            "POST",
            "https://example.com/",
            headers={"content-length": str(size)},
            content=bytes(size),
            extensions={"timeout": {"write": 0.3}},
        )
        assert response.status == 200

    end = [
        hyperframe.frame.DataFrame(stream_id, data=b"", flags=["END_STREAM"]).serialize() for stream_id in (1, 3, 5, 7)
    ]
    answers = [h2_response_headers(stream_id) for stream_id in (1, 3, 5, 7)]
    update = hyperframe.frame.WindowUpdateFrame(0, window_increment=1000).serialize()
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), update, update, update, b"".join(answers + end)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, SlowStream(buffer)) as conn:
        async with anyio.create_task_group() as task_group:
            for size in (65535, 1000, 1000, 1000):
                task_group.start_soon(upload, size)
    assert not buffer


@pytest.mark.anyio
@pytest.mark.parametrize("answered", [True, False])
@pytest.mark.parametrize("size", [70000, 1])
async def test_h2_upload_ends_when_the_server_resets_the_stream(answered: bool, size: int) -> None:
    """
    A server that does not want the rest of an upload may answer early, and reset the stream then. The upload should
    end at once, whether it waits for the server or for the application, and the answer should not get lost.
    """
    end = hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize()
    reset = hyperframe.frame.RstStreamFrame(stream_id=3).serialize()
    buffer = PushBuffer([hyperframe.frame.SettingsFrame().serialize(), h2_response_headers(1)])
    answer = h2_response_headers(3) + hyperframe.frame.DataFrame(3, data=b"no", flags=["END_STREAM"]).serialize()

    async def body() -> AsyncIterator[bytes]:
        yield bytes(size)
        buffer.append(answer + reset if answered else reset)
        await anyio.sleep(0.05)

    async def large_body() -> AsyncIterator[bytes]:
        buffer.append(answer + reset if answered else reset)
        yield bytes(size)
        raise AssertionError("Nobody needs more.")  # pragma: no cover

    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer)) as conn:
        with anyio.fail_after(5):
            async with conn.stream("GET", "https://example.com/") as response:
                async with anyio.create_task_group() as task_group:
                    task_group.start_soon(response.aread)
                    await anyio.wait_all_tasks_blocked()
                    with contextlib.nullcontext() if answered else pytest.raises(httpcore2.RemoteProtocolError):
                        content = body() if size == 1 else large_body()
                        other_response = await conn.request("POST", "https://example.com/", content=content)
                        assert other_response.content == b"no"
                    buffer.append(end)
        assert conn.is_idle()


@pytest.mark.anyio
async def test_h2_request_woken_to_read_leaves_without_reading() -> None:
    """
    A request that was woken to read next may find that it does not have to, here because the connection was closed. It
    must then wake another one, or the running request would wait forever.
    """
    buffer = PushBuffer([hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=1).serialize()])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    conn = httpcore2.AsyncHTTP2Connection(origin, PushStream(buffer))
    go_on = anyio.Event()

    async def body() -> AsyncIterator[bytes]:
        await go_on.wait()
        yield b"x"

    async def upload() -> None:
        with pytest.raises(httpcore2.RemoteProtocolError):
            await conn.request("POST", "https://example.com/", headers={"content-length": "1"}, content=body())

    async def wait() -> None:
        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "https://example.com/")

    with anyio.fail_after(5):
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(upload)
            await anyio.wait_all_tasks_blocked()

            async def read() -> None:
                # The server has not sent its settings yet, so this request waits for a stream, and reads for all.
                with pytest.raises(httpcore2.PoolTimeout):
                    await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0.1}})
                await conn.aclose()
                buffer.append(b"")

            for request in (read, wait, wait):
                task_group.start_soon(request)
                await anyio.wait_all_tasks_blocked()
            go_on.set()
