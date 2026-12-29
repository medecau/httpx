"""
Replaces two patterns of h11 when it is imported.

h11 0.16 needs quadratic time to reject a long run of blanks in a header line or a chunk header: 100 KB from
a server block the process for about 30 seconds. The new patterns match the same lines, with the same groups,
but leave the blanks to one part of the pattern only. They also apply to other users of h11 in the process.

Remove this module once the minimum version of h11 has https://github.com/python-hyper/h11/pull/233.
"""

from __future__ import annotations

import re

try:
    from h11 import _readers

    _readers.header_field_re = re.compile(_readers.header_field_re.pattern.replace(rb":[ \t]*(", rb":[ \t]*+("))
    _readers.chunk_header_re = re.compile(
        _readers.chunk_header_re.pattern.replace(
            rb"(?P<chunk_ext>;.*)?[ \t]*\r\n", rb"(?:(?P<chunk_ext>;.*)|[ \t]*)\r\n"
        )
    )
except (ImportError, AttributeError):  # pragma: no cover
    # A later release may have moved its patterns. Rather use them as they are than not work at all.
    pass
