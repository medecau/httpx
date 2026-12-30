"""
The sync HTTP/2 connection when several threads share it. Tests of its other behavior are generated from `_async/`.
"""

import threading
from collections.abc import Iterable
from typing import Any

import hpack
import hyperframe.frame

import httpcore2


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
