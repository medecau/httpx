from __future__ import annotations

import enum
import logging
import math
import re
import time
import types
from collections.abc import AsyncGenerator, AsyncIterable, Callable
from typing import Any, Self

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions
import h2.settings
import h11
import hpack

from .._backends.base import AsyncNetworkStream
from .._exceptions import (
    ConnectionNotAvailable,
    LocalProtocolError,
    PoolTimeout,
    ReadError,
    ReadTimeout,
    RemoteProtocolError,
    TimeoutException,
    WriteError,
    WriteTimeout,
    map_exceptions,
)
from .._models import Origin, Request, Response
from .._synchronization import AsyncEvent, AsyncLock, AsyncSemaphore, AsyncShieldCancellation, AsyncThreadLock
from .._trace import Trace
from .._utils import safe_async_iterate, time_left
from .interfaces import AsyncConnectionInterface

logger = logging.getLogger("httpcore2.http2")

# What h11 accepts in a response over HTTP/1.1.
STATUS_REGEX = re.compile(rb"[2-9][0-9]{2}")
HEADER_NAME_REGEX = re.compile(rb"[-!#$%&'*+.^_`|~0-9A-Za-z]+")
ILLEGAL_HEADER_VALUE_REGEX = re.compile(rb"[\0\r\n\v\f]")


def has_body_headers(request: Request) -> bool:
    return any(k.lower() == b"content-length" or k.lower() == b"transfer-encoding" for k, _v in request.headers)


class HTTPConnectionState(enum.IntEnum):
    ACTIVE = 1
    IDLE = 2
    CLOSED = 3


class RemoteSettings(h2.settings.Settings):
    """
    The settings of the server, without the ones that HTTP/2 does not define.

    RFC 9113, section 6.5.2, requires to ignore unknown settings. h2 4.4.1 keeps them all, and walks over
    them for each SETTINGS frame, so 450 KB of frames could block the client for 12 seconds.
    Remove this class once the minimum version of h2 has https://github.com/python-hyper/h2/commit/caff980.
    """

    KNOWN_SETTINGS = frozenset(h2.settings.SettingCodes)

    def __setitem__(self, key: h2.settings.SettingCodes | int, value: int) -> None:
        if key in self.KNOWN_SETTINGS:
            super().__setitem__(key, value)


class CheckedEncoder(hpack.Encoder):
    """
    Lets h2 check all headers of a request before the first one changes the compression table.

    h2 checks each header just before it is encoded. If it refuses one, the headers before it would stay in the
    table, and the server, which never hears of them, would read the headers of later requests wrongly.
    """

    def encode(self, headers: Any, huffman: bool = True) -> bytes:
        return super().encode(list(headers), huffman)

    @property
    def header_table_size(self) -> int:
        return self.header_table.maxsize

    @header_table_size.setter
    def header_table_size(self, value: int) -> None:
        """
        Handle a new upper limit from the server for the size of the compression table.

        hpack searches the whole table for each header, so use at most the default size. It also keeps every change
        until the next request, and forgets to announce them if the last one repeats the same size. The server needs
        only the smallest and the last size (RFC 7541, section 4.2).
        """
        size = min(value, self.header_table.DEFAULT_SIZE)
        if size != self.header_table.maxsize:
            self.header_table.maxsize = size
            smallest = min(self.table_size_changes, default=size)
            self.table_size_changes = [smallest, size] if smallest < size else [size]


class H2Connection(h2.connection.H2Connection):
    def _handle_data_on_closed_stream(self, events: Any, exc: Any, frame: Any) -> Any:
        """
        Ignore late DATA frames of a stream that was reset, as RFC 9113, section 5.1, requires.

        h2 answers each of them with one more RST_STREAM. When a response is closed, hundreds of its frames can be on
        their way, and Node.js closes the connection after about 1000 resets.
        """
        frames, events = super()._handle_data_on_closed_stream(events, exc, frame)
        return [f for f in frames if f.stream_id == 0], events

    def _receive_headers_frame(self, frame: Any) -> Any:
        """
        Ignore late informational answers of a stream that was reset, as RFC 9113, section 5.1, requires.

        h2 does so only once it has forgotten the stream, which happens when it counts the open ones. Before that, it
        takes them for an error of the connection.
        """
        self._open_streams(1)
        return super()._receive_headers_frame(frame)

    def _prepare_for_sending(self, frames: Any) -> None:
        """
        Serialize the frames before touching the buffer.

        h2 does both in one statement. If the garbage collector closes a response in the middle of it, the frames that
        this sends or queues would be sent twice or lost.
        """
        data = b"".join([frame.serialize() for frame in frames])
        self._data_to_send += data


class AsyncHTTP2Connection(AsyncConnectionInterface):
    READ_NUM_BYTES = 64 * 1024
    CONFIG = h2.config.H2Configuration(validate_inbound_headers=False)
    # How much longer a request waits for the one that reads than for the server.
    LAST_CHANCE = 0.1
    # A queued piece of a response that is smaller than this is joined with the next one.
    SMALL_DATA_SIZE = 1024
    # How long closing a response may take to tell the server that nobody reads the rest.
    CANCEL_STREAM_TIMEOUT = 1.0

    def __init__(
        self,
        origin: Origin,
        stream: AsyncNetworkStream,
        keepalive_expiry: float | None = None,
    ):
        self._origin = origin
        self._network_stream = stream
        self._keepalive_expiry: float | None = keepalive_expiry
        self._h2_state = H2Connection(config=self.CONFIG)
        self._h2_state.remote_settings = RemoteSettings(client=False)
        self._h2_state.encoder = CheckedEncoder()
        self._state = HTTPConnectionState.IDLE
        # The request that opened the connection may be cancelled before it uses it.
        self._expire_at: float | None = None if keepalive_expiry is None else time.monotonic() + keepalive_expiry
        self._request_count = 0
        self._init_lock = AsyncLock()
        self._write_lock = AsyncLock()
        # Held for each use of `_h2_state`, which is not thread-safe, and for each change of the state of this object.
        # Never do I/O while holding it.
        self._h2_lock = AsyncThreadLock()
        self._sent_connection_init = False
        self._settings_received = False
        self._used_all_stream_ids = False
        self._connection_error = False

        # Mapping from stream ID to response stream events.
        self._events: dict[
            int,
            list[h2.events.ResponseReceived | h2.events.DataReceived | h2.events.StreamEnded | h2.events.StreamReset,],
        ] = {}

        # One request at a time reads from the network, for all of them. The others wait for an event of their own,
        # which is stored with the condition that they wait for. `_h2_lock` guards all of these.
        self._reading = False
        self._reading_stream_id: int | None = None
        self._waiting: dict[AsyncEvent, Callable[[], bool]] = {}
        self._read_count = 0
        self._last_read = 0.0
        # How often the server has allowed more data to be sent.
        self._window_updates = 0

        # Connection terminated events are stored as state since
        # we need to handle them for all streams.
        self._connection_terminated: h2.events.ConnectionTerminated | None = None

        self._read_exception: Exception | None = None
        self._write_exception: Exception | None = None

    async def handle_async_request(self, request: Request) -> Response:
        if not self.can_handle_request(request.url.origin):
            # This cannot occur in normal operation, since the connection pool
            # will only send requests on connections that handle them.
            # It's in place simply for resilience as a guard against incorrect
            # usage, for anyone working directly with httpcore connections.
            raise RuntimeError(f"Attempted to send request to {request.url.origin} on connection to {self._origin}")

        with self._h2_lock:
            if self._state in (HTTPConnectionState.ACTIVE, HTTPConnectionState.IDLE):
                self._request_count += 1
                self._expire_at = None
                self._state = HTTPConnectionState.ACTIVE
            else:
                raise ConnectionNotAvailable()

        async with self._init_lock:
            if self.is_closed():
                # The request that opened the connection failed or was cancelled.
                raise ConnectionNotAvailable()
            if not self._sent_connection_init:
                try:
                    sci_kwargs = {"request": request}
                    async with Trace("send_connection_init", logger, request, sci_kwargs):
                        await self._send_connection_init(**sci_kwargs)
                except BaseException as exc:
                    with AsyncShieldCancellation():
                        await self.aclose()
                    raise exc

                # Start at 1 until the server's initial SETTINGS frame arrives.
                self._max_streams = 1

                # Revoked permits still held by active or queued requests.
                self._max_streams_deficit = 0

                local_settings_max_streams = self._h2_state.local_settings.max_concurrent_streams
                self._max_streams_semaphore = AsyncSemaphore(local_settings_max_streams)
                self._sent_connection_init = True

                # A cancellation halfway would leave more permits than `_max_streams`.
                with AsyncShieldCancellation():
                    for _ in range(local_settings_max_streams - self._max_streams):
                        await self._max_streams_semaphore.acquire()

        # The pool's own timeout ended when it assigned this connection, but the wait goes on here.
        pool_timeout = request.extensions.get("timeout", {}).get("pool")
        deadline = math.inf if pool_timeout is None else time.monotonic() + pool_timeout

        # A queued request may receive a permit just before the limit drops.
        while True:
            if not self._max_streams_semaphore.acquire_if_available():
                await self._wait_for_stream_permit(request, deadline)
            with self._h2_lock:
                if not self._max_streams_deficit or not self.is_available():
                    break
                self._max_streams_deficit -= 1

        headers_exc: Exception | None = None
        try:
            # Threads have to open their streams one at a time: the server expects increasing stream IDs, and each
            # block of headers depends on the ones before it.
            with self._h2_lock:
                if not self.is_available():
                    raise self._failure_before_request()
                stream_id = self._h2_state.get_next_available_stream_id()
                self._events[stream_id] = []
                if self._state == HTTPConnectionState.IDLE:
                    # The last running request ended while this one waited. The pool may close an idle connection.
                    self._state = HTTPConnectionState.ACTIVE
                    self._expire_at = None
                try:
                    self._queue_request_headers(request, stream_id)
                except Exception as exc:
                    headers_exc = exc
                    # Until this request is cleaned up, no other one may get the same ID.
                    self._h2_state.highest_outbound_stream_id = stream_id
        except h2.exceptions.NoAvailableStreamIDError:  # pragma: no cover
            self._used_all_stream_ids = True
            self._request_count -= 1
            self._max_streams_semaphore.release()
            raise ConnectionNotAvailable()
        except (ConnectionNotAvailable, TimeoutException):
            self._max_streams_semaphore.release()
            raise

        try:
            kwargs = {"request": request, "stream_id": stream_id}
            async with Trace("send_request_headers", logger, request, kwargs):
                if headers_exc is not None:
                    raise headers_exc
                await self._write_outgoing_data(request)
            async with Trace("send_request_body", logger, request, kwargs):
                await self._send_request_body(request=request, stream_id=stream_id)
            async with Trace("receive_response_headers", logger, request, kwargs) as trace:
                status, headers = await self._receive_response(request=request, stream_id=stream_id)
                trace.return_value = (status, headers)

            return Response(
                status=status,
                headers=headers,
                content=HTTP2ConnectionByteStream(self, request, stream_id=stream_id),
                extensions={
                    "http_version": b"HTTP/2",
                    "network_stream": self._network_stream,
                    "stream_id": stream_id,
                },
            )
        except BaseException as exc:
            with AsyncShieldCancellation():
                kwargs = {"stream_id": stream_id}
                async with Trace("response_closed", logger, request, kwargs):
                    await self._response_closed(stream_id=stream_id)

            if isinstance(exc, h2.exceptions.ProtocolError):
                # One case where h2 can raise a protocol error is when a
                # closed frame has been seen by the state machine.
                #
                # This happens when one stream is reading, and encounters
                # a GOAWAY event. Other flows of control may then raise
                # a protocol error at any point they interact with the 'h2_state'.
                #
                # In this case we'll have stored the event, and should raise
                # it as a RemoteProtocolError.
                if self._connection_terminated:  # pragma: no cover
                    raise RemoteProtocolError(self._connection_terminated)
                # The same goes for other errors that ended the connection.
                if self._read_exception is not None:
                    raise self._read_exception
                # If h2 raises a protocol error in some other state then we
                # must somehow have made a protocol violation.
                raise LocalProtocolError(exc)  # pragma: no cover

            raise exc

    async def _send_connection_init(self, request: Request) -> None:
        """
        The HTTP/2 connection requires some initial setup before we can start
        using individual request/response streams on it.
        """
        # Need to set these manually here instead of manipulating via
        # __setitem__() otherwise the H2Connection will emit SettingsUpdate
        # frames in addition to sending the undesired defaults.
        self._h2_state.local_settings = h2.settings.Settings(
            client=True,
            initial_values={
                # Disable PUSH_PROMISE frames from the server since we don't do anything
                # with them for now.  Maybe when we support caching?
                h2.settings.SettingCodes.ENABLE_PUSH: 0,
                # These two are taken from h2 for safe defaults
                h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS: 100,
                h2.settings.SettingCodes.MAX_HEADER_LIST_SIZE: 65536,
            },
        )

        # Some websites (*cough* Yahoo *cough*) balk at this setting being
        # present in the initial handshake since it's not defined in the original
        # RFC despite the RFC mandating ignoring settings you don't know about.
        del self._h2_state.local_settings[h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL]

        self._h2_state.initiate_connection()
        self._h2_state.increment_flow_control_window(2**24)
        await self._write_outgoing_data(request)

    async def _wait_for_stream_permit(self, request: Request, deadline: float) -> None:
        """
        Wait until the server allows another stream, and raise `PoolTimeout` at the deadline.

        Only one stream is allowed until the server's limit is known. The request that has it may be busy sending, and
        its body may even wait for this request, so this one has to read the limit itself if nobody else does.
        """
        try:
            await self._wait_for_data(
                request, lambda: self._settings_received or not self.is_available(), permit_deadline=deadline
            )
        except PoolTimeout as exc:
            if deadline == math.inf:
                raise ReadTimeout(str(exc)) from exc
            raise
        except Exception:
            if self.is_available():
                raise
        if not self.is_available():
            raise self._failure_before_request()
        await self._max_streams_semaphore.acquire(time_left(deadline))

    def _failure_before_request(self) -> Exception:
        """
        The connection failed while a request waited. Nothing of it was sent, so it can use another connection, except
        after a timeout: the waiting requests would go through it again, one by one.
        """
        self._request_count -= 1
        failure = self._read_exception or self._write_exception
        return failure if isinstance(failure, TimeoutException) else ConnectionNotAvailable()

    # Sending the request...

    def _queue_request_headers(self, request: Request, stream_id: int) -> None:
        """
        Queue the request headers for a given stream ID.
        """
        end_stream = not has_body_headers(request)

        # h2 does not check most of what a request contains, so apply the rules for HTTP/1.1. Only the whitespace
        # around a value, which h11 refuses, may stay in the request, because HTTP/2 always removes it.
        with map_exceptions({h11.LocalProtocolError: LocalProtocolError}):
            request_headers = h11.Request(
                method=request.method,
                target=request.url.target,
                headers=[(k, v.strip(b" \t")) for k, v in request.headers],
            ).headers

        # In HTTP/2 the ':authority' pseudo-header is used instead of 'Host'.
        # In order to gracefully handle HTTP/1.1 and HTTP/2 we always require
        # HTTP/1.1 style headers, and map them appropriately if we end up on
        # an HTTP/2 connection.
        headers = [
            (b":method", request.method),
            (b":authority", dict(request_headers)[b"host"]),
            (b":scheme", request.url.scheme),
            (b":path", request.url.target),
        ] + [(k, v) for k, v in request_headers if k not in (b"host", b"transfer-encoding")]

        try:
            self._h2_state.send_headers(stream_id, headers, end_stream=end_stream)
        except Exception:
            # h2 opens the stream before it checks the headers. The server never sees it, so nothing would close it.
            self._h2_state.streams.pop(stream_id, None)
            raise
        self._h2_state.increment_flow_control_window(2**24, stream_id=stream_id)

    async def _send_request_body(self, request: Request, stream_id: int) -> None:
        """
        Iterate over the request body sending it to a given stream ID.
        """
        has_body = has_body_headers(request)
        lengths = [v for k, v in request.headers if k.lower() == b"content-length"]
        # h11 has checked the value. It may be a list of equal numbers.
        remaining = int(lengths[0].split(b",")[0]) if lengths else math.inf if has_body else 0

        assert isinstance(request.stream, AsyncIterable)
        async with safe_async_iterate(request.stream) as iterator:
            async for chunk in iterator:
                remaining -= len(chunk)
                if remaining < 0:
                    raise LocalProtocolError("Too much data for declared Content-Length")
                await self._send_stream_data(request, stream_id, chunk)
                if self._upload_is_over(stream_id):
                    return

        if 0 < remaining < math.inf:
            raise LocalProtocolError("Too little data for declared Content-Length")

        if has_body:
            await self._send_end_stream(request, stream_id)

    async def _send_stream_data(self, request: Request, stream_id: int, data: bytes) -> None:
        """
        Send a single chunk of data in one or more data frames.
        """
        position = 0
        while position < len(data):
            await self._wait_for_outgoing_flow(request, stream_id)
            with self._h2_lock:
                if self._upload_is_over(stream_id):
                    return
                # Another thread may have used up the flow in the meantime.
                chunk = data[position : position + max(0, self._outgoing_flow(stream_id))]
                if chunk:
                    self._h2_state.send_data(stream_id, chunk)
            position += len(chunk)
            await self._write_outgoing_data(request)

    async def _send_end_stream(self, request: Request, stream_id: int) -> None:
        """
        Send an empty data frame on on a given stream ID with the END_STREAM flag set.
        """
        with self._h2_lock:
            if self._upload_is_over(stream_id):
                return
            self._h2_state.end_stream(stream_id)
        await self._write_outgoing_data(request)

    # Receiving the response...

    async def _receive_response(self, request: Request, stream_id: int) -> tuple[int, list[tuple[bytes, bytes]]]:
        """
        Return the response status code and headers for a given stream ID.
        """
        while True:
            event = await self._receive_stream_event(request, stream_id)
            if isinstance(event, h2.events.ResponseReceived):
                break

        status = b""
        headers: list[tuple[bytes, bytes]] = []
        assert event.headers is not None
        # `CONFIG` turns off the checks of h2, because a header that h2 refuses ends the whole connection.
        for k, v in event.headers:
            if k == b":status":
                status = v
            elif not k.startswith(b":"):
                if not HEADER_NAME_REGEX.fullmatch(k) or ILLEGAL_HEADER_VALUE_REGEX.search(v):
                    raise RemoteProtocolError(f"Illegal header in response: {k!r}")
                headers.append((k, v.strip(b" \t")))
        if not STATUS_REGEX.fullmatch(status):
            raise RemoteProtocolError(f"Illegal status in response: {status!r}")

        return (int(status), headers)

    async def _receive_response_body(self, request: Request, stream_id: int) -> AsyncGenerator[bytes]:
        """
        Iterator that returns the bytes of the response body for a given stream ID.
        """
        while True:
            try:
                event = await self._receive_stream_event(request, stream_id)
            except ConnectionNotAvailable:
                # The server claims that it has not seen the request, but the application has the start of the answer.
                raise RemoteProtocolError(self._connection_terminated) from None
            if isinstance(event, h2.events.DataReceived):
                assert event.flow_controlled_length is not None
                assert event.data is not None
                amount = event.flow_controlled_length
                with self._h2_lock:
                    self._h2_state.acknowledge_received_data(amount, stream_id)
                await self._write_outgoing_data(request)
                yield event.data
            elif isinstance(event, h2.events.StreamEnded):
                break

    async def _receive_stream_event(
        self, request: Request, stream_id: int
    ) -> h2.events.ResponseReceived | h2.events.DataReceived | h2.events.StreamEnded:
        """
        Return the next available event for a given stream ID.

        Will read more data from the network if required.
        """
        if not self._events.get(stream_id):
            await self._wait_for_data(request, lambda: self._events.get(stream_id) != [], stream_id)
        with self._h2_lock:
            events = self._events.get(stream_id)
            if events is None:
                raise ReadError("The response was closed while it was read")
            event = events.pop(0)
        if isinstance(event, h2.events.StreamReset):
            raise RemoteProtocolError(event)
        return event

    async def _wait_for_data(
        self,
        request: Request,
        ready: Callable[[], bool],
        stream_id: int | None = None,
        permit_deadline: float | None = None,
        sending: bool = False,
    ) -> None:
        """
        Wait until data from the network makes `ready()` true.

        Requests do not queue for their turn to read. The answer to one of them may arrive while it is in the queue,
        and it would get it only after all requests in front of it had received something too.

        A request that still waits for a stream passes a deadline. It gets a `PoolTimeout`, which does not affect the
        requests that have one.

        With `sending`, the request waits until it may send more data. It has the write timeout, which only a permission
        for any stream starts again, and it gets a `PoolTimeout` too.
        """
        limit = request.extensions.get("timeout", {}).get("write" if sending else "read")
        seen = -1
        deadline = math.inf
        last_chance = False
        reads = False  # Whether this request is the one that reads.
        has_read = False
        try:
            while True:
                with self._h2_lock:
                    if ready():
                        return
                    if reads:
                        self._wake_waiting()
                    elif self._reading:
                        turn = AsyncEvent()
                        self._waiting[turn] = ready
                    else:
                        reads = self._reading = True
                        self._reading_stream_id = stream_id
                    current = self._window_updates if sending else self._read_count
                    if current != seen:
                        # Data for any request starts the time again.
                        started = time.monotonic() if seen == -1 else self._last_read
                        seen = current
                        last_chance = False
                        deadline = math.inf if limit is None else started + limit
                    if reads and limit is not None and not last_chance:
                        # The program may have been busy since the last data, so look at least once for new data.
                        earliest = time.monotonic() + min(limit, self.LAST_CHANCE)
                        if deadline < earliest:
                            last_chance = True
                            deadline = earliest
                timeout = time_left(deadline if permit_deadline is None else min(deadline, permit_deadline))

                if reads:
                    fatal = permit_deadline is None and not sending
                    if timeout == 0 and not fatal and has_read:
                        # Some streams still return data then, and the server may send other frames without end.
                        raise PoolTimeout()
                    has_read = True
                    await self._receive_events(request, timeout, stream_id, fatal)
                    with self._h2_lock:
                        if not self._h2_state._data_to_send:
                            continue
                        # Writing may take long, so let another request read in the meantime.
                        self._reading = reads = False
                        self._wake_waiting()
                    await self._write_outgoing_data(request)
                    continue

                try:
                    await turn.wait(timeout)
                except BaseException as exc:
                    with self._h2_lock:
                        self._waiting.pop(turn, None)
                    if not isinstance(exc, PoolTimeout):
                        raise
                    if seen == (self._window_updates if sending else self._read_count):
                        if permit_deadline is not None:
                            raise
                        if not last_chance:
                            # If the whole program was paused, the data may be there, but the request that reads had no
                            # time to receive it yet.
                            last_chance = True
                            deadline = time.monotonic() + self.LAST_CHANCE
                            continue
                        if sending:
                            raise
                        # The request that reads may have more time, but no new ones should join it on this connection.
                        self._connection_error = True
                        raise ReadTimeout("The server sent nothing on a shared connection") from None
        finally:
            with self._h2_lock:
                if reads:
                    self._reading = False
                if not self._reading:
                    # Even if this request did not read, it may be the one that was woken to do so.
                    self._wake_waiting()

    def _wake_waiting(self) -> None:
        """
        Wake the requests that have received what they wait for, and one more, which reads next if nobody else does.
        """
        reader_found = self._reading
        for turn, ready in list(self._waiting.items()):
            can_go_on = ready()
            # The garbage collector may close a response in the middle of this loop, which wakes requests too.
            if (can_go_on or not reader_found) and self._waiting.pop(turn, None) is not None:
                reader_found = reader_found or not can_go_on
                turn.set()

    async def _receive_events(
        self, request: Request, timeout: float | None, stream_id: int | None = None, fatal: bool = True
    ) -> None:
        """
        Read some data from the network and dispatch the resulting events.
        """
        if self._connection_terminated is not None:
            last_stream_id = self._connection_terminated.last_stream_id
            if stream_id and last_stream_id and stream_id > last_stream_id:
                self._request_count -= 1
                raise ConnectionNotAvailable()
            raise RemoteProtocolError(self._connection_terminated)

        events = await self._read_incoming_data(timeout, stream_id, fatal)
        for event in events:
            if isinstance(event, h2.events.RemoteSettingsChanged):
                async with Trace("receive_remote_settings", logger, request) as trace:
                    trace.return_value = event

    def _store_events(self, events: list[h2.events.Event]) -> None:
        for event in events:
            if isinstance(
                event,
                (
                    h2.events.ResponseReceived,
                    h2.events.DataReceived,
                    h2.events.StreamEnded,
                    h2.events.StreamReset,
                ),
            ):
                queue = self._events.get(event.stream_id, [])
                last = queue[-1] if queue else None
                if (
                    isinstance(event, h2.events.DataReceived)
                    and isinstance(last, h2.events.DataReceived)
                    and len(last.data) < self.SMALL_DATA_SIZE
                ):
                    # Flow control limits only the bytes that wait here, not the number of frames.
                    last.data += event.data
                    last.flow_controlled_length += event.flow_controlled_length
                else:
                    queue.append(event)

            elif isinstance(event, h2.events.WindowUpdated):
                self._window_updates += 1

            elif isinstance(event, h2.events.ConnectionTerminated):
                self._connection_terminated = event

    def _receive_remote_settings_change(self, event: h2.events.RemoteSettingsChanged) -> None:
        max_concurrent_streams = event.changed_settings.get(h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS)
        remote_max_streams = (
            max_concurrent_streams.new_value
            if max_concurrent_streams is not None
            else self._h2_state.remote_settings.max_concurrent_streams
        )
        new_max_streams = min(
            remote_max_streams,
            self._h2_state.local_settings.max_concurrent_streams,
        )
        if new_max_streams and new_max_streams != self._max_streams:
            # Never wait for permits here: no other request can read in the meantime.
            while new_max_streams > self._max_streams:
                if self._max_streams_deficit > 0:
                    self._max_streams_deficit -= 1
                else:
                    self._max_streams_semaphore.release()
                self._max_streams += 1
            while new_max_streams < self._max_streams:
                if not self._max_streams_semaphore.acquire_if_available():
                    self._max_streams_deficit += 1
                self._max_streams -= 1

    async def _response_closed(self, stream_id: int) -> None:
        with self._h2_lock:
            events = self._events.pop(stream_id, None)
            if events is None:
                return
            self._wake_waiting()
            cancelled = self._is_alive() and self._cancel_stream(stream_id, events)
            if cancelled and self._reading and self._reading_stream_id == stream_id:
                # Another task still reads this response, and waits for the network. The answer to a PING lets it go on.
                self._h2_state.ping(bytes(8))
        try:
            # If a request is writing at the moment, it sends the new frames as well. (If a thread finishes its write
            # at this very moment, they wait for the next one.)
            if cancelled and self._write_lock.acquire(blocking=False):
                # Do not leave it to a later write: the server goes on sending until it knows, and other streams may
                # wait for the flow-control window that this one used up.
                try:
                    await self._write_queued_data(self.CANCEL_STREAM_TIMEOUT)
                except Exception as exc:
                    # The connection is not usable any more, but that is no problem of the caller. It is no timeout
                    # of the other requests either.
                    self._write_exception = WriteError(str(exc))
                finally:
                    self._write_lock.release()
        finally:
            await self._release_stream()

    def _cancel_stream(self, stream_id: int, unread: list[Any]) -> bool:
        """
        Tell h2 that nobody reads the rest of a stream, and return whether there was a rest.

        Without this, the stream would count against the server's stream limit, and its unread data against the
        flow-control window of the connection, for as long as the connection lives.
        """
        stream = self._h2_state.streams.get(stream_id)
        unfinished = stream is not None and stream.open
        if unfinished:
            self._h2_state.reset_stream(stream_id, h2.errors.ErrorCodes.CANCEL)
        lengths = [event.flow_controlled_length for event in unread if isinstance(event, h2.events.DataReceived)]
        for length in lengths:
            self._h2_state.acknowledge_received_data(length, stream_id)
        return unfinished or bool(lengths)

    async def _release_stream(self) -> None:
        with self._h2_lock:
            if self._max_streams_deficit > 0:
                self._max_streams_deficit -= 1
            else:
                self._max_streams_semaphore.release()

            closing = not self._events and not self.is_available()
            if closing:
                # The connection was terminated, failed, or has no stream IDs left.
                self._state = HTTPConnectionState.CLOSED

            elif self._state == HTTPConnectionState.ACTIVE and not self._events:
                self._state = HTTPConnectionState.IDLE
                if self._keepalive_expiry is not None:
                    now = time.monotonic()
                    self._expire_at = now + self._keepalive_expiry

        if closing:
            await self.aclose()

    async def aclose(self) -> None:
        # Note that this method unilaterally closes the connection, and does
        # not have any kind of locking in place around it.
        with self._h2_lock:
            self._h2_state.close_connection()
            self._state = HTTPConnectionState.CLOSED
            if self._sent_connection_init:
                # Lend a permit to the requests that wait for a stream. Each one that finds out passes it on.
                if not self._max_streams_semaphore.acquire_if_available():
                    self._max_streams_deficit += 1
                self._max_streams_semaphore.release()
        await self._network_stream.aclose()

    # Wrappers around network read/write operations...

    async def _read_incoming_data(
        self, timeout: float | None, stream_id: int | None, fatal: bool
    ) -> list[h2.events.Event]:
        if self._read_exception is not None:
            raise self._read_exception  # pragma: no cover

        try:
            data = await self._network_stream.read(self.READ_NUM_BYTES, timeout)
            self._last_read = time.monotonic()
            self._read_count += 1
            if data == b"":
                raise RemoteProtocolError("Server disconnected")

            # Apply settings and stream admission limits atomically.
            with self._h2_lock:
                try:
                    events: list[h2.events.Event] = self._h2_state.receive_data(data)
                except h2.exceptions.ProtocolError as exc:
                    raise RemoteProtocolError(exc) from exc
                self._store_events(events)
                for event in events:
                    if isinstance(event, h2.events.RemoteSettingsChanged):
                        self._receive_remote_settings_change(event)
                        self._settings_received = True

            return events
        except Exception as exc:
            if isinstance(exc, ReadTimeout):
                # A request that does not wait for an answer yet, or not any more, must not fail the others. They may
                # have more time.
                if not fatal:
                    raise PoolTimeout(exc) from exc
                if stream_id is not None and stream_id not in self._events:
                    raise exc

            # If we get a network error, or data that is not valid HTTP/2, we should:
            #
            # 1. Save the exception and just raise it immediately on any future reads.
            #    (For example, this means that a single read timeout or disconnect will
            #    immediately close all pending streams. Without requiring multiple
            #    sequential timeouts.)
            # 2. Mark the connection as errored, so that we don't accept any other
            #    incoming requests.
            self._read_exception = exc
            self._connection_error = True
            raise exc

    async def _write_outgoing_data(self, request: Request) -> None:
        timeouts = request.extensions.get("timeout", {})
        async with self._write_lock:
            await self._write_queued_data(timeouts.get("write", None))

    async def _write_queued_data(self, timeout: float | None) -> None:
        # Repeat for the frames of streams that are closed during the write.
        while True:
            if self._write_exception is not None:
                raise self._write_exception

            with self._h2_lock:
                data_to_send = self._h2_state.data_to_send()
            if not data_to_send:
                break

            try:
                await self._network_stream.write(data_to_send, timeout)
            except BaseException as exc:
                # If we get a network error we should:
                #
                # 1. Save the exception and just raise it immediately on any future write.
                #    (For example, this means that a single write timeout or disconnect will
                #    immediately close all pending streams. Without requiring multiple
                #    sequential timeouts.)
                # 2. Mark the connection as errored, so that we don't accept any other
                #    incoming requests.
                #
                # A cancellation counts too: nobody knows how much was sent, and `data_to_send` may hold frames
                # of other requests, which must not go on as if the server had them.
                error = exc if isinstance(exc, Exception) else WriteError("Cancelled during a write")
                self._write_exception = error
                self._connection_error = True
                raise exc

    # Flow control...

    def _outgoing_flow(self, stream_id: int) -> int:
        """
        Returns the maximum allowable outgoing flow for a given stream.
        """
        with self._h2_lock:
            local_flow: int = self._h2_state.local_flow_control_window(stream_id)
            max_frame_size: int = self._h2_state.max_outbound_frame_size
        return min(local_flow, max_frame_size)

    async def _wait_for_outgoing_flow(self, request: Request, stream_id: int) -> None:
        """
        If the allowable flow is zero, then waits on the network until
        WindowUpdated frames have increased the flow rate.
        https://tools.ietf.org/html/rfc7540#section-6.9
        """
        read_count = self._read_count
        try:
            await self._wait_for_data(
                request, lambda: self._upload_is_over(stream_id) or self._outgoing_flow(stream_id) > 0, sending=True
            )
        except PoolTimeout as exc:
            with self._h2_lock:
                stream = self._h2_state.streams.get(stream_id)
                shared_window = self._h2_state.outbound_flow_control_window
                if self._read_count == read_count or (stream and shared_window < stream.outbound_flow_control_window):
                    # The server is silent, or holds up all uploads. The other requests may have more time, but no new
                    # ones should join them on this connection.
                    self._connection_error = True
            raise WriteTimeout("The server did not allow more data to be sent") from exc

    def _upload_is_over(self, stream_id: int) -> bool:
        """
        Whether the server takes no more data for a stream. It may have sent an answer before.
        """
        events = self._events.get(stream_id)
        last = events[-1] if events else None
        return isinstance(last, h2.events.StreamReset) or (
            isinstance(last, h2.events.StreamEnded) and not self._is_alive()
        )

    # Interface for connection pooling...

    def can_handle_request(self, origin: Origin) -> bool:
        return origin == self._origin

    def is_connected(self) -> bool:
        return not self.is_closed()

    def is_available(self) -> bool:
        return self._is_alive() and not self._connection_error and not self._used_all_stream_ids

    def _is_alive(self) -> bool:
        """
        Whether the running requests can go on, even if the connection does not take new ones.
        """
        return (
            self._state != HTTPConnectionState.CLOSED
            and self._read_exception is None
            and self._write_exception is None
            and self._h2_state.state_machine.state != h2.connection.ConnectionState.CLOSED
        )

    def has_expired(self) -> bool:
        now = time.monotonic()
        # Read `_expire_at` once into a local: on free-threaded builds another
        # thread may reset it to `None` between the check and the comparison.
        expire_at = self._expire_at
        return expire_at is not None and now > expire_at

    def is_idle(self) -> bool:
        # The pool closes a connection that no request uses and that is not idle, as when it failed without a stream.
        return self._state == HTTPConnectionState.IDLE and self.is_available()

    def can_multiplex(self) -> bool:
        return True

    def is_closed(self) -> bool:
        return self._state == HTTPConnectionState.CLOSED

    def info(self) -> str:
        origin = str(self._origin)
        return f"{origin!r}, HTTP/2, {self._state.name}, Request Count: {self._request_count}"

    def __repr__(self) -> str:
        class_name = self.__class__.__name__
        origin = str(self._origin)
        return f"<{class_name} [{origin!r}, {self._state.name}, Request Count: {self._request_count}]>"

    # These context managers are not used in the standard flow, but are
    # useful for testing or working with connection instances directly.

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: types.TracebackType | None = None,
    ) -> None:
        await self.aclose()


class HTTP2ConnectionByteStream:
    def __init__(self, connection: AsyncHTTP2Connection, request: Request, stream_id: int) -> None:
        self._connection = connection
        self._request = request
        self._stream_id = stream_id
        self._closed = False

    async def __aiter__(self) -> AsyncGenerator[bytes]:
        kwargs = {"request": self._request, "stream_id": self._stream_id}
        try:
            async with Trace("receive_response_body", logger, self._request, kwargs):
                async with safe_async_iterate(
                    self._connection._receive_response_body(request=self._request, stream_id=self._stream_id)
                ) as iterator:
                    async for chunk in iterator:
                        yield chunk
        except BaseException as exc:
            # If we get an exception while streaming the response,
            # we want to close the response (and possibly the connection)
            # before raising that exception.
            with AsyncShieldCancellation():
                await self.aclose()
            raise exc

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            kwargs = {"stream_id": self._stream_id}
            async with Trace("response_closed", logger, self._request, kwargs):
                await self._connection._response_closed(stream_id=self._stream_id)


AsyncHTTP2Connection.__module__ = "httpcore2"
