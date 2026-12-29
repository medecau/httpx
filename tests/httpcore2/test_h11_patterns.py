import itertools
import re
import time

import pytest
from h11 import _abnf, _readers

import httpcore2


@pytest.mark.parametrize(
    "head",
    [
        b"X:" + b" " * 60_000 + b"\x00\r\n\r\n",
        b"X:" + b" " * 60_000 + b"a\x00\r\n\r\n",
        b"Transfer-Encoding: chunked\r\n\r\n5;" + b" " * 60_000 + b"\n\r\n",
        b"Transfer-Encoding: chunked\r\n\r\n0\r\nX:" + b" " * 60_000 + b"\x00\r\n\r\n",
    ],
    ids=["header", "header with value", "chunk header", "trailer"],
)
def test_long_run_of_blanks_is_rejected_quickly(head: bytes) -> None:
    origin = httpcore2.Origin(b"https", b"example.com", 443)
    stream = httpcore2.MockStream([b"HTTP/1.1 200 OK\r\n" + head, b""])
    with httpcore2.HTTP11Connection(origin=origin, stream=stream) as conn:
        start = time.perf_counter()
        with pytest.raises(httpcore2.RemoteProtocolError, match="illegal"):
            conn.request("GET", "https://example.com/")
        assert time.perf_counter() - start < 2


@pytest.mark.parametrize(
    ("ours", "original", "prefix", "alphabet"),
    [
        (_readers.header_field_re, _abnf.header_field, b"X", b": \ta\x00\r\n"),
        (_readers.chunk_header_re, _abnf.chunk_header, b"5", b"; \ta\x00\r\n"),
    ],
    ids=["header", "chunk header"],
)
def test_patterns_match_the_same_lines_as_h11(
    ours: re.Pattern[bytes], original: str, prefix: bytes, alphabet: bytes
) -> None:
    theirs = re.compile(original.encode("ascii"))
    assert ours.pattern != theirs.pattern
    for length in range(6):
        for tail in itertools.product(alphabet, repeat=length):
            line = prefix + bytes(tail)
            a, b = ours.fullmatch(line), theirs.fullmatch(line)
            assert (a and a.groupdict()) == (b and b.groupdict()), line
