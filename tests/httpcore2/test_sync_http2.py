"""
The sync HTTP/2 connection when several threads share it. Tests of its other behavior are generated from `_async/`.
"""

import threading
import time
from collections.abc import Iterable, Iterator
from typing import Any

import hpack
import hyperframe.frame
import pytest

import httpcore2
from httpcore2._synchronization import Event, Semaphore


def test_h2_threads_open_streams_in_order() -> None:
    """
    The stream IDs have to reach the server in increasing order, even if a thread is slow to encode its headers.
    """
    opened: list[int] = []

    class RecordingStream(httpcore2.MockStream):
        def write(self, buffer: bytes, timeout: float | None = None) -> None:
            data = memoryview(buffer.removeprefix(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
            while data:
                frame, length = hyperframe.frame.Frame.parse_frame_header(data[:9])
                if isinstance(frame, hyperframe.frame.HeadersFrame):
                    opened.append(frame.stream_id)
                data = data[9 + length :]

    class SlowEncoder(hpack.Encoder):
        def encode(self, headers: Iterable[Any], huffman: bool = True) -> bytes:
            if not encoding.is_set():
                encoding.set()
                # Time for the other thread, which has to wait.
                other_done.wait(0.1)
            return super().encode(headers, huffman)

    encoding, other_done = threading.Event(), threading.Event()
    response_headers = hpack.Encoder().encode([(b":status", b"200")])
    stream = RecordingStream(
        [
            hyperframe.frame.SettingsFrame().serialize(),
            *[
                hyperframe.frame.HeadersFrame(
                    stream_id=stream_id, data=response_headers, flags=["END_HEADERS", "END_STREAM"]
                ).serialize()
                for stream_id in (1, 3, 5)
            ],
        ]
    )
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    with httpcore2.HTTP2Connection(origin=origin, stream=stream) as conn:
        conn.request("GET", "https://example.com/")

        conn._h2_state.encoder = SlowEncoder()
        thread = threading.Thread(target=conn.request, args=("GET", "https://example.com/"))
        thread.start()
        encoding.wait()
        conn.request("GET", "https://example.com/")
        other_done.set()
        thread.join()

    assert opened == [1, 3, 5]


def test_h2_response_closed_by_the_garbage_collector() -> None:
    """
    The garbage collector may close a dropped response in a thread that is in the middle of other work with the
    connection. This must not wait for a thread that waits for this work to end.
    """
    received, go_on = threading.Event(), threading.Event()
    headers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
        ).serialize()
        for stream_id in (1, 3)
    ]

    class Stream(httpcore2.MockStream):
        def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            if len(self._buffer) == 1:
                received.set()
                go_on.wait()
            return super().read(max_bytes, timeout)

    end = hyperframe.frame.DataFrame(stream_id=3, data=b"", flags=["END_STREAM"]).serialize()
    stream = Stream([hyperframe.frame.SettingsFrame().serialize(), *headers, end])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    conn = httpcore2.HTTP2Connection(origin=origin, stream=stream)
    request = httpcore2.Request("GET", "https://example.com/", headers={"host": "example.com"})
    dropped, response = conn.handle_request(request), conn.handle_request(request)

    def work() -> None:
        with conn._h2_lock:
            go_on.set()
            time.sleep(0.05)  # The other thread has something to store, and waits for the lock.
            dropped.close()

    threads = [threading.Thread(target=target, daemon=True) for target in (response.read, work)]
    threads[0].start()
    received.wait()
    threads[1].start()
    for thread in threads:
        thread.join(5)
    assert not any(thread.is_alive() for thread in threads)
    response.close()
    assert conn.is_idle()
    conn.close()


def test_h2_response_closed_in_the_middle_of_other_work(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    The garbage collector may also close a dropped response in the same thread, while this sends a request or wakes the
    requests that wait. Each frame must still be sent once.
    """
    written: list[bytes] = []

    class Stream(httpcore2.MockStream):
        def write(self, buffer: bytes, timeout: float | None = None) -> None:
            written.append(buffer)

    headers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id, data=hpack.Encoder().encode([(b":status", b"200")]), flags=["END_HEADERS"]
        ).serialize()
        for stream_id in (1, 3, 5)
    ]
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    request = httpcore2.Request("GET", "https://example.com/", headers={"host": "example.com"})
    with httpcore2.HTTP2Connection(origin, Stream([hyperframe.frame.SettingsFrame().serialize(), *headers])) as conn:
        first, second = conn.handle_request(request), conn.handle_request(request)
        written.clear()

        serialize = hyperframe.frame.HeadersFrame.serialize

        def serialize_and_close(frame: hyperframe.frame.HeadersFrame) -> bytes:
            first.close()
            return serialize(frame)

        monkeypatch.setattr(hyperframe.frame.HeadersFrame, "serialize", serialize_and_close)
        third = conn.handle_request(request)
        frames = []
        data = memoryview(b"".join(written))
        while data:
            frame, length = hyperframe.frame.Frame.parse_frame_header(data[:9])
            frames.append((type(frame), frame.stream_id))
            data = data[9 + length :]
        assert sorted(frames, key=lambda frame: frame[1]) == [
            (hyperframe.frame.RstStreamFrame, 1),
            (hyperframe.frame.HeadersFrame, 5),
            (hyperframe.frame.WindowUpdateFrame, 5),
        ]

        def ready() -> bool:
            second.close()
            return True

        turn = Event()
        conn._waiting[turn] = ready
        third.close()
        turn.wait(0)
        assert conn.is_idle()


def test_h2_pool_timeout_of_zero() -> None:
    """
    A request without any time to wait for a stream can still use the server's limit if that has already arrived.
    """
    answers = [
        hyperframe.frame.HeadersFrame(
            stream_id=stream_id,
            data=hpack.Encoder().encode([(b":status", b"200")]),
            flags=["END_HEADERS", "END_STREAM"],
        ).serialize()
        for stream_id in (3, 1)
    ]
    stream = httpcore2.MockStream([hyperframe.frame.SettingsFrame().serialize(), *answers])
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    with httpcore2.HTTP2Connection(origin=origin, stream=stream) as conn:

        def body() -> Iterator[bytes]:
            response = conn.request("GET", "https://example.com/", extensions={"timeout": {"pool": 0}})
            yield str(response.status).encode()

        assert conn.request("POST", "https://example.com/", content=body()).status == 200


def test_event_set_twice() -> None:
    event = Event()
    event.set()
    event.set()
    event.wait(0)


def test_semaphore_permit_goes_to_the_thread_that_waits() -> None:
    """
    Nobody else may take a permit first: the thread would wake up in vain, and with `queue.SimpleQueue` of Python 3.11
    and 3.12 it would then wait without a timeout.
    """
    semaphore = Semaphore(1)
    semaphore.acquire()
    with pytest.raises(httpcore2.PoolTimeout):
        semaphore.acquire(timeout=0.01)

    thread = threading.Thread(target=semaphore.acquire, args=(5,))
    thread.start()
    while True:
        time.sleep(0.001)
        if semaphore._waiting:
            break
    semaphore.release()
    assert not semaphore.acquire_if_available()
    thread.join()

    semaphore.release()
    assert semaphore.acquire_if_available()


def test_semaphore_permit_arrives_at_the_last_moment(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    No permit may get lost if it arrives when the wait has just ended with a timeout or an exception.
    """
    semaphore = Semaphore(1)
    semaphore.acquire()
    wait = Event.wait
    error: type[BaseException] = httpcore2.PoolTimeout

    def wait_and_fail(event: Event, timeout: float | None = None) -> None:
        semaphore.release()
        wait(event, timeout)
        raise error()

    monkeypatch.setattr(Event, "wait", wait_and_fail)
    semaphore.acquire()
    assert not semaphore.acquire_if_available()

    error = KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        semaphore.acquire()
    assert semaphore.acquire_if_available()
