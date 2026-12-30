from collections.abc import AsyncIterator
from typing import Any

import h2.errors
import h2.settings
import hpack
import hyperframe.frame
import pytest
import trio as concurrency

import httpcore2


@pytest.mark.anyio
async def test_http2_connection() -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream, keepalive_expiry=5.0) as conn:
        response = await conn.request("GET", "https://example.com/")
        assert response.status == 200
        assert response.content == b"Hello, world!"

        assert conn.is_idle()
        assert conn.is_available()
        assert not conn.is_closed()
        assert not conn.has_expired()
        assert conn.is_connected()
        assert conn.info() == "'https://example.com:443', HTTP/2, IDLE, Request Count: 1"
        assert repr(conn) == "<AsyncHTTP2Connection ['https://example.com:443', IDLE, Request Count: 1]>"


@pytest.mark.anyio
async def test_http2_connection_closed() -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
            # Connection is closed after the first response
            hyperframe.frame.GoAwayFrame(stream_id=0, error_code=0, last_stream_id=1).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream, keepalive_expiry=5.0) as conn:
        await conn.request("GET", "https://example.com/")

        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "https://example.com/")

        assert not conn.is_available()


@pytest.mark.anyio
async def test_http2_response_closed_twice() -> None:
    """
    Closing a response for a stream that has already been removed should be
    a no-op, rather than raising a `KeyError` that masks the exception which
    triggered the cleanup. See https://github.com/encode/httpx/issues/3072
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream, keepalive_expiry=5.0) as conn:
        await conn.request("GET", "https://example.com/")

        # The stream was closed when the response completed.
        await conn._response_closed(stream_id=1)


@pytest.mark.anyio
async def test_http2_connection_post_request() -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        response = await conn.request(
            "POST",
            "https://example.com/",
            headers={b"content-length": b"18"},
            content=b'{"data": "upload"}',
        )
        assert response.status == 200
        assert response.content == b"Hello, world!"


@pytest.mark.anyio
async def test_http2_connection_with_remote_protocol_error() -> None:
    """
    If a remote protocol error occurs, then no response will be returned,
    and the connection will not be reusable.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream([b"Wait, this isn't valid HTTP!", b""])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with pytest.raises(httpcore2.RemoteProtocolError):
            await conn.request("GET", "https://example.com/")


@pytest.mark.anyio
async def test_http2_connection_with_rst_stream() -> None:
    """
    If a stream reset occurs, then no response will be returned,
    but the connection will remain reusable for other requests.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            # Stream is closed midway through the first response...
            hyperframe.frame.RstStreamFrame(stream_id=1, error_code=8).serialize(),
            # ...Which doesn't prevent the second response.
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=hpack.Encoder().encode(
                    [
                        (b":status", b"200"),
                        (b"content-type", b"plain/text"),
                    ]
                ),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=3, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
            b"",
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with pytest.raises(httpcore2.RemoteProtocolError):
            await conn.request("GET", "https://example.com/")
        response = await conn.request("GET", "https://example.com/")
        assert response.status == 200


@pytest.mark.anyio
async def test_http2_connection_with_goaway() -> None:
    """
    If a GoAway frame occurs, then no response will be returned,
    and the connection will not be reusable for other requests.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            # Connection is closed midway through the first response...
            hyperframe.frame.GoAwayFrame(stream_id=0, error_code=0).serialize(),
            # ...We'll never get to this second response.
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=hpack.Encoder().encode(
                    [
                        (b":status", b"200"),
                        (b"content-type", b"plain/text"),
                    ]
                ),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=3, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
            b"",
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        # The initial request has been closed midway, with an unrecoverable error.
        with pytest.raises(httpcore2.RemoteProtocolError):
            await conn.request("GET", "https://example.com/")

        # The second request can receive a graceful `ConnectionNotAvailable`,
        # and may be retried on a new connection.
        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "https://example.com/")


@pytest.mark.anyio
async def test_http2_goaway_that_disowns_a_running_response() -> None:
    """
    A request cannot be sent again if the application already has the start of its answer.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    headers = hyperframe.frame.HeadersFrame(
        stream_id=3, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
    ).serialize()
    goaway = hyperframe.frame.GoAwayFrame(stream_id=0, last_stream_id=1, error_code=0).serialize()
    stream = httpcore2.AsyncMockStream([hyperframe.frame.SettingsFrame().serialize(), h2_response(1), headers, goaway])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        await conn.request("GET", "https://example.com/")
        async with conn.stream("GET", "https://example.com/") as response:
            with pytest.raises(httpcore2.RemoteProtocolError):
                await response.aread()


@pytest.mark.anyio
async def test_http2_connection_with_negative_flow_control_window() -> None:
    """A negative stream flow-control window must be awaited, not sent into.

    After the 65535-byte window is exhausted, the server reduces INITIAL_WINDOW_SIZE
    by 32767, which adjusts the just-exhausted stream window from 0 to -32767.
    `_wait_for_outgoing_flow` must park the stream until WINDOW_UPDATE restores
    positive credit; otherwise `h2` raises `LocalProtocolError` on the next send_data.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    reduce_settings = hyperframe.frame.SettingsFrame(stream_id=0)
    reduce_settings.settings = {hyperframe.frame.SettingsFrame.INITIAL_WINDOW_SIZE: 32768}
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame(stream_id=0).serialize(),
            # This frame reduces INITIAL_WINDOW_SIZE to 32768, which adjusts the just-exhausted stream window to -32767.
            reduce_settings.serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=100_000).serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=100_000).serialize(),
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"response", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        response = await conn.request("POST", "https://example.com/", content=b"x" * 100_000)
        assert response.status == 200
        assert response.content == b"response"


@pytest.mark.anyio
async def test_http2_connection_with_flow_control() -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            # Available flow: 65,535
            hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=10_000).serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=10_000).serialize(),
            # Available flow: 75,535
            hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=10_000).serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=10_000).serialize(),
            # Available flow: 85,535
            hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=10_000).serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=10_000).serialize(),
            # Available flow: 95,535
            hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=10_000).serialize(),
            hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=10_000).serialize(),
            # Available flow: 105,535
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"100,000 bytes received", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        response = await conn.request(
            "POST",
            "https://example.com/",
            content=b"x" * 100_000,
        )
        assert response.status == 200
        assert response.content == b"100,000 bytes received"


class AsyncSlowServerStream(httpcore2.AsyncMockStream):
    """
    A mock stream where reads yield to the scheduler, as a socket read would,
    and the final chunk is only readable once two request streams have been opened.
    """

    def __init__(self, buffer: list[bytes]) -> None:
        super().__init__(buffer, http2=True)
        self.headers_frames_received = 0

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        while len(self._buffer) == 1 and self.headers_frames_received < 2:
            await concurrency.sleep(0)  # pragma: no cover
        await concurrency.sleep(0)
        return await super().read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        data = memoryview(buffer.removeprefix(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
        while data:
            frame, length = hyperframe.frame.Frame.parse_frame_header(data[:9])
            if isinstance(frame, hyperframe.frame.HeadersFrame):
                self.headers_frames_received += 1
            data = data[9 + length :]


@pytest.mark.trio
async def test_http2_connection_with_concurrent_uploads() -> None:
    """
    Two uploads exhaust the connection flow control window, and both wait for the
    server to extend it. A single read returns the WINDOW_UPDATE for both streams,
    together with the responses. The upload that was queued behind that read
    should not then block on a further read, since the server has nothing more to send.

    See https://github.com/pydantic/httpx2/issues/1133
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = AsyncSlowServerStream(
        [
            hyperframe.frame.SettingsFrame(settings={h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS: 100}).serialize(),
            b"".join(
                [
                    hyperframe.frame.WindowUpdateFrame(stream_id=0, window_increment=2**20).serialize(),
                    hyperframe.frame.WindowUpdateFrame(stream_id=1, window_increment=2**20).serialize(),
                    hyperframe.frame.WindowUpdateFrame(stream_id=3, window_increment=2**20).serialize(),
                    hyperframe.frame.HeadersFrame(
                        stream_id=1, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
                    ).serialize(),
                    hyperframe.frame.DataFrame(stream_id=1, data=b"", flags=["END_STREAM"]).serialize(),
                    hyperframe.frame.HeadersFrame(
                        stream_id=3, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
                    ).serialize(),
                    hyperframe.frame.DataFrame(stream_id=3, data=b"", flags=["END_STREAM"]).serialize(),
                ]
            ),
        ]
    )
    # Each upload is larger than the 65,535 byte initial connection window.
    content = b"x" * 100_000

    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:

        async def upload() -> None:
            response = await conn.request("POST", "https://example.com/", content=content)
            assert response.status == 200

        async with concurrency.open_nursery() as nursery:
            nursery.start_soon(upload)
            nursery.start_soon(upload)


def h2_response(stream_id: int) -> bytes:
    return hyperframe.frame.HeadersFrame(
        stream_id=stream_id,
        data=hpack.Encoder().encode([(b":status", b"200")]),
        flags=["END_HEADERS", "END_STREAM"],
    ).serialize()


class AsyncOneAnswerStream(AsyncSlowServerStream):
    """
    Answers the last of three requests, and the other two only after the client has delivered that answer.
    """

    delivered = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        while len(self._buffer) == 2 and self.headers_frames_received < 4:
            await concurrency.sleep(0)  # pragma: no cover
        if len(self._buffer) == 2:
            await concurrency.sleep(0.05)  # By now, all requests wait.
        attempts = 0
        while len(self._buffer) == 1 and not self.delivered:
            await concurrency.sleep(0.01)
            attempts += 1
            assert attempts < 200, "The answer was held back"
        return await super().read(max_bytes, timeout)


@pytest.mark.trio
async def test_http2_answer_is_not_held_back() -> None:
    """
    An answer that has arrived is delivered at once, even if other requests have waited longer for theirs.
    """

    settings = hyperframe.frame.SettingsFrame().serialize()
    stream = AsyncOneAnswerStream([settings + h2_response(1), h2_response(7), h2_response(3) + h2_response(5)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        await conn.request("GET", "https://example.com/")

        async def fetch() -> None:
            response = await conn.request("GET", "https://example.com/")
            assert response.status == 200
            stream.delivered = True

        async with concurrency.open_nursery() as nursery:
            for _ in range(3):
                nursery.start_soon(fetch)

    assert stream.headers_frames_received == 4


@pytest.mark.anyio
async def test_http2_upload_that_depends_on_another_request() -> None:
    """
    Only one stream is allowed until the server's limit is known. The body of the first request may wait for a
    second one, so the second one has to read the limit itself.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    settings = hyperframe.frame.SettingsFrame().serialize()
    # The settings may arrive in pieces.
    stream = httpcore2.AsyncMockStream([settings[:5], settings[5:], h2_response(3), h2_response(1)])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:

        async def body() -> AsyncIterator[bytes]:
            response = await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 1, "read": 1}})
            yield str(response.status).encode()

        response = await conn.request("POST", "https://example.com/", content=body())
        assert response.status == 200


@pytest.mark.anyio
async def test_http2_pool_timeout_before_the_stream_limit_is_known() -> None:
    """
    A request that gives up waiting for a stream does not fail the request that has one.
    """

    class SilentStream(httpcore2.AsyncMockStream):
        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            if not buffer:
                raise httpcore2.ReadTimeout()
            return await super().read(max_bytes, timeout)

    origin = httpcore2.Origin(b"https", b"example.com", 443)
    buffer: list[bytes] = []
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=SilentStream(buffer)) as conn:

        async def body() -> AsyncIterator[bytes]:
            with pytest.raises(httpcore2.PoolTimeout):
                await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0.01}})
            buffer.extend([hyperframe.frame.SettingsFrame().serialize(), h2_response(1)])
            yield b"data"

        response = await conn.request("POST", "https://example.com/", content=body())
        assert response.status == 200
        assert conn.is_available()


@pytest.mark.anyio
async def test_http2_pool_timeout_at_the_stream_limit() -> None:
    """
    A request does not wait longer than its pool timeout for a stream. A free stream does not need any time.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    settings = hyperframe.frame.SettingsFrame(
        settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1}
    ).serialize()
    stream = httpcore2.AsyncMockStream([settings, h2_response(1), h2_response(3)])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/"):
            with pytest.raises(httpcore2.PoolTimeout):
                await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0.01}})
        response = await conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0}})
        assert response.status == 200


@pytest.mark.anyio
async def test_http2_connection_attempt_close() -> None:
    """
    A connection can only be closed when it is idle.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            await response.aread()
            assert response.status == 200
            assert response.content == b"Hello, world!"

        await conn.aclose()
        with pytest.raises(httpcore2.ConnectionNotAvailable):
            await conn.request("GET", "https://example.com/")


@pytest.mark.anyio
async def test_http2_request_to_incorrect_origin() -> None:
    """
    A connection can only send requests to whichever origin it is connected to.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream([])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with pytest.raises(RuntimeError):
            await conn.request("GET", "https://other.com/")


@pytest.mark.anyio
async def test_http2_request_without_host_header() -> None:
    """
    Requests sent directly to a connection must include a `Host` header,
    which is used for the `:authority` pseudo-header.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream([])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        request = httpcore2.Request("GET", "https://example.com/")
        with pytest.raises(httpcore2.LocalProtocolError, match="Missing mandatory Host: header"):
            await conn.handle_async_request(request)


@pytest.mark.anyio
async def test_http2_remote_max_streams_update() -> None:
    """
    If the remote server updates the maximum concurrent streams value, we should
    be adjusting how many streams we will allow.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 1000}
            ).serialize(),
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
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world!").serialize(),
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 50}
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=1, data=b"Hello, world...again!", flags=["END_STREAM"]).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            i = 0
            async for chunk in response.aiter_stream():
                if i == 0:
                    assert chunk == b"Hello, world!"
                    assert conn._h2_state.remote_settings.max_concurrent_streams == 1000
                    assert conn._max_streams == min(
                        conn._h2_state.remote_settings.max_concurrent_streams,
                        conn._h2_state.local_settings.max_concurrent_streams,
                    )
                elif i == 1:
                    assert chunk == b"Hello, world...again!"
                    assert conn._h2_state.remote_settings.max_concurrent_streams == 50
                    assert conn._max_streams == min(
                        conn._h2_state.remote_settings.max_concurrent_streams,
                        conn._h2_state.local_settings.max_concurrent_streams,
                    )
                i += 1


@pytest.mark.anyio
async def test_http2_unknown_remote_settings_are_not_kept() -> None:
    """
    h2 walks over all the settings it keeps for each SETTINGS frame, so a server must not be able to add any.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame(
                settings={**dict.fromkeys(range(100, 200), 1), hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 7}
            ).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=1,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        response = await conn.request("GET", "https://example.com/")
        assert response.status == 200
        remote_settings = conn._h2_state.remote_settings
        assert remote_settings.max_concurrent_streams == 7
        assert not set(range(100, 200)) & set(remote_settings)


@pytest.mark.anyio
async def test_http2_remote_max_streams_omitted() -> None:
    """
    When the server's initial SETTINGS frame omits MAX_CONCURRENT_STREAMS,
    concurrent streams should not remain serialized at 1.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=1,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=1, data=b"response a", flags=["END_STREAM"]).serialize(),
            hyperframe.frame.DataFrame(stream_id=3, data=b"response b", flags=["END_STREAM"]).serialize(),
        ]
    )

    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/a") as response_a:
            assert conn._max_streams == 100
            async with conn.stream("GET", "https://example.com/b") as response_b:
                assert response_a.status == response_b.status == 200
                assert await response_a.aread() == b"response a"
                assert await response_b.aread() == b"response b"

        assert conn.is_idle()


@pytest.mark.anyio
@pytest.mark.parametrize("limits", [[1], [1, 2], [1, 100], [1, 2, 1]])
async def test_http2_remote_max_streams_decrease_below_in_flight(limits: list[int]) -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 100}
            ).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=1,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize(),
            *[
                hyperframe.frame.SettingsFrame(
                    settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: limit}
                ).serialize()
                for limit in limits
            ],
            hyperframe.frame.DataFrame(stream_id=1, data=b"response a", flags=["END_STREAM"]).serialize(),
            hyperframe.frame.DataFrame(stream_id=3, data=b"response b", flags=["END_STREAM"]).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=5,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS"],
            ).serialize(),
            hyperframe.frame.DataFrame(stream_id=5, data=b"response c", flags=["END_STREAM"]).serialize(),
        ]
    )

    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/a") as response_a:
            async with conn.stream("GET", "https://example.com/b") as response_b:
                assert response_a.status == response_b.status == 200
                assert await response_a.aread() == b"response a"
                assert await response_b.aread() == b"response b"

        response_c = await conn.request("GET", "https://example.com/c")
        assert response_c.status == 200
        assert response_c.content == b"response c"
        assert conn.is_idle()


@pytest.mark.parametrize(
    "header",
    [
        (b"x", b"a\r\nb: c"),
        (b"x", b"a\0"),
        (b"x", b"a\x0bb"),
        (b"bad name", b"a"),
        (b"", b"a"),
        (b":status", b"+200"),
        (b":status", b""),
    ],
)
@pytest.mark.anyio
async def test_http2_illegal_response_header(header: tuple[bytes, bytes]) -> None:
    """
    A response that h11 would refuse over HTTP/1.1 fails, but the connection survives.
    """
    encoder = hpack.Encoder()
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=1,
                data=encoder.encode([(b":status", b"200"), header]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=encoder.encode([(b":status", b"200"), (b"X-Upper", b" caf\xe9\t")]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize(),
        ]
    )
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with pytest.raises(httpcore2.RemoteProtocolError, match="Illegal"):
            await conn.request("GET", "https://example.com/")
        response = await conn.request("GET", "https://example.com/")
        assert response.headers == [(b"X-Upper", b"caf\xe9")]


class RecordingStream(httpcore2.AsyncMockStream):
    """
    A mock stream that keeps the frames that the client sends.
    """

    def __init__(self, buffer: list[bytes]) -> None:
        super().__init__(buffer)
        self.frames: list[hyperframe.frame.Frame] = []

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        data = memoryview(buffer.removeprefix(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
        while data:
            frame, length = hyperframe.frame.Frame.parse_frame_header(data[:9])
            frame.parse_body(data[9 : 9 + length])
            self.frames.append(frame)
            data = data[9 + length :]


@pytest.mark.anyio
async def test_http2_response_closed_early() -> None:
    """
    Closing a response before its end cancels the stream at the server and gives its unread data back to the
    flow-control window, at once even if another stream is active.
    """
    headers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
        ).serialize()
        for stream_id in (1, 3, 5)
    ]
    data = hyperframe.frame.DataFrame(stream_id=3, data=b"x" * 16384).serialize()
    stream = RecordingStream(
        [
            hyperframe.frame.SettingsFrame(
                settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}
            ).serialize(),
            headers[0],
            headers[1] + data * 600,
            # Sent before the server knew.
            data,
            headers[2],
            hyperframe.frame.DataFrame(stream_id=5, data=b"response c", flags=["END_STREAM"]).serialize(),
            hyperframe.frame.DataFrame(stream_id=1, data=b"response a", flags=["END_STREAM"]).serialize(),
        ]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/a") as response_a:
            async with conn.stream("GET", "https://example.com/b"):
                pass
            reset, window_update = stream.frames[-2:]
            assert isinstance(reset, hyperframe.frame.RstStreamFrame)
            assert (reset.stream_id, reset.error_code) == (3, h2.errors.ErrorCodes.CANCEL)
            assert isinstance(window_update, hyperframe.frame.WindowUpdateFrame)
            assert (window_update.stream_id, window_update.window_increment) == (0, 514 * 16384)

            response_c = await conn.request("GET", "https://example.com/c")
            assert response_c.content == b"response c"
            assert await response_a.aread() == b"response a"

        assert sum(isinstance(frame, hyperframe.frame.RstStreamFrame) for frame in stream.frames) == 1
        assert conn.is_idle()


@pytest.mark.anyio
async def test_http2_response_closed_before_an_informational_answer_arrives() -> None:
    """
    An informational answer may be on its way when a response is closed. It must not fail the other requests.
    """
    late = hyperframe.frame.HeadersFrame(
        stream_id=3, data=hpack.Encoder().encode([(b":status", b"103")]), flags=["END_HEADERS"]
    )
    headers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
        ).serialize()
        for stream_id in (1, 3)
    ]
    data = hyperframe.frame.DataFrame(stream_id=1, data=b"OK", flags=["END_STREAM"])
    stream = httpcore2.AsyncMockStream(
        [hyperframe.frame.SettingsFrame().serialize(), *headers, late.serialize(), data.serialize()]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            async with conn.stream("GET", "https://example.com/"):
                pass
            assert await response.aread() == b"OK"


@pytest.mark.anyio
async def test_http2_upload_ends_when_the_server_answers_and_closes_the_connection() -> None:
    """
    After a GOAWAY frame, no more data can be sent. If the server has sent a complete answer before, it should not get
    lost.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    goaway = hyperframe.frame.GoAwayFrame(stream_id=0, last_stream_id=1, error_code=0).serialize()
    stream = httpcore2.AsyncMockStream([hyperframe.frame.SettingsFrame().serialize(), h2_response(1), goaway])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        response = await conn.request("POST", "https://example.com/", content=bytes(70000))
        assert response.status == 200
        assert conn.is_closed()


@pytest.mark.anyio
async def test_http2_response_closed_while_its_data_arrives() -> None:
    """
    Data that was read just before its response was closed goes back to the flow-control window as well.
    """
    headers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
        ).serialize()
        for stream_id in (1, 3)
    ]
    settings = hyperframe.frame.SettingsFrame(
        settings={hyperframe.frame.SettingsFrame.MAX_CONCURRENT_STREAMS: 2}
    ).serialize()
    data = hyperframe.frame.DataFrame(stream_id=1, data=b"x" * 16384).serialize()
    stream = RecordingStream(
        [
            settings,
            headers[0],
            headers[1],
            settings + data * 600,
            hyperframe.frame.DataFrame(stream_id=3, data=b"", flags=["END_STREAM"]).serialize(),
        ]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/a") as response_a:

            async def trace(name: str, info: dict[str, Any]) -> None:
                if name == "http2.receive_remote_settings.started":
                    await response_a.aclose()

            await conn.request("GET", "https://example.com/b", extensions={"trace": trace})

    increments = [
        frame.window_increment
        for frame in stream.frames
        if isinstance(frame, hyperframe.frame.WindowUpdateFrame) and frame.stream_id == 0
    ]
    assert increments == [2**24, 514 * 16384]


@pytest.mark.anyio
async def test_http2_refused_request_headers() -> None:
    """
    A request that h2 refuses must not change the state that the connection shares with the server.
    """
    stream = RecordingStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            hyperframe.frame.HeadersFrame(
                stream_id=3,
                data=hpack.Encoder().encode([(b":status", b"200")]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize(),
        ]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        with pytest.raises(httpcore2.LocalProtocolError):
            await conn.request("GET", "https://example.com/", headers={"x-new": "1", "te": "gzip"})
        assert conn._h2_state.open_outbound_streams == 0

        response = await conn.request("GET", "https://example.com/", headers={"x-new": "1"})
        assert response.status == 200

    [headers] = [frame for frame in stream.frames if isinstance(frame, hyperframe.frame.HeadersFrame)]
    assert dict(hpack.Decoder().decode(headers.data, raw=True))[b"x-new"] == b"1"


@pytest.mark.parametrize(
    "announced, used",
    [([0], [0]), ([1000, 1000], [1000]), ([2, 0, 1, 4096], [0, 4096]), ([2**32 - 1], []), ([2**32 - 1, 5000] * 9, [])],
)
@pytest.mark.anyio
async def test_http2_header_table_size(announced: list[int], used: list[int]) -> None:
    """
    The server may lower the size of our header table, but not raise it above the default. The next request announces
    the smallest and the last size.
    """
    settings = [
        hyperframe.frame.SettingsFrame(settings={hyperframe.frame.SettingsFrame.HEADER_TABLE_SIZE: size}).serialize()
        for size in announced
    ]
    stream = RecordingStream([b"".join(settings) + h2_response(1), h2_response(3)])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    decoder = hpack.Decoder()
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        for _ in range(2):
            await conn.request("GET", "https://example.com/", headers={"x-name": "value"})
            assert conn._h2_state.encoder.header_table_size <= 4096

    first, second = [frame for frame in stream.frames if isinstance(frame, hyperframe.frame.HeadersFrame)]
    expected = decoder.decode(first.data)
    decoder.max_allowed_table_size = announced[-1]
    assert decoder.decode(second.data) == expected
    updates, data = [], second.data
    while data[0] & 0xE0 == 0x20:  # An announcement of a new size.
        size, length = hpack.hpack.decode_integer(data, 5)
        updates.append(size)
        data = data[length:]
    assert updates == used


@pytest.mark.anyio
async def test_http2_small_data_frames_are_joined() -> None:
    """
    The flow-control window limits the bytes of a response that wait to be read, but not the number of its frames.
    """
    frames = [hyperframe.frame.DataFrame(stream_id=1, data=data).serialize() for data in [b"", b"x"] * 3000]
    end = hyperframe.frame.DataFrame(stream_id=1, data=b"end", flags=["END_STREAM"]).serialize()
    headers = hyperframe.frame.HeadersFrame(
        stream_id=1, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
    ).serialize()
    stream = httpcore2.AsyncMockStream(
        [hyperframe.frame.SettingsFrame().serialize(), headers, b"".join(frames) + end, h2_response(3)]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        async with conn.stream("GET", "https://example.com/") as response:
            await conn.request("GET", "https://example.com/")
            assert len(conn._events[1]) == 4
            assert await response.aread() == b"x" * 3000 + b"end"


@pytest.mark.parametrize(
    "header",
    [
        (b"x", b"a\r\nb: c"),
        (b"bad name", b"a"),
        (b"content-length", b"abc"),
        (b"content-length", b"3"),
        (b"content-length", b"5"),
        (b"x", b"a body without a length header"),
    ],
)
@pytest.mark.anyio
async def test_http2_invalid_request(header: tuple[bytes, bytes]) -> None:
    """
    The rules for HTTP/1.1 requests also apply to HTTP/2 requests.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.AsyncMockStream([hyperframe.frame.SettingsFrame().serialize()])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        headers = [(b"host", b"example.com"), header]
        request = httpcore2.Request("POST", "https://example.com/", headers=headers, content=b"1234")
        with pytest.raises(httpcore2.LocalProtocolError):
            await conn.handle_async_request(request)


@pytest.mark.anyio
async def test_http2_request_header_format() -> None:
    """
    HTTP/2 does not need the whitespace around a value, or more than one length. The method may be any token.
    """
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = RecordingStream([hyperframe.frame.SettingsFrame().serialize(), h2_response(1)])
    async with httpcore2.AsyncHTTP2Connection(origin=origin, stream=stream) as conn:
        headers = [("X-Name", " value\t"), ("Content-Length", "4, 4")]
        response = await conn.request("PURGE", "https://example.com/", headers=headers, content=b"1234")
        assert response.status == 200
    sent = next(frame for frame in stream.frames if isinstance(frame, hyperframe.frame.HeadersFrame))
    assert hpack.Decoder().decode(sent.data, raw=True) == [
        (b":method", b"PURGE"),
        (b":authority", b"example.com"),
        (b":scheme", b"https"),
        (b":path", b"/"),
        (b"x-name", b"value"),
        (b"content-length", b"4"),
    ]
