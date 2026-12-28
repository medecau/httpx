<h1 align="center">HTTPX2</h1>

<p align="center"><em>A next-generation HTTP client for Python.</em></p>

HTTPX2 is a fully featured HTTP client library for Python. It includes **an integrated command line client**, has support for both **HTTP/1.1 and HTTP/2**, supports **WebSockets**, and provides both **sync and async APIs**.

> [!NOTE]
> This is an independent fork of [pydantic/httpx2](https://github.com/pydantic/httpx2), maintained for use as a dependency in other packages. It is not published to PyPI: `pip install httpx2` installs the upstream package.
>
> HTTPX2 is Pydantic's continuation of [HTTPX](https://github.com/encode/httpx), started by [@lovelydinosaur](https://github.com/lovelydinosaur) and the HTTPX community. This fork exists thanks to the work of all of them.

## About this fork

Upstream changes are reviewed before they are pulled in, and most are expected to be. Changes that mainly serve Pydantic's business interests, such as promoting or favouring its commercial products, are left out because they do not benefit a general-purpose HTTP package.

The package names, import names, and API are the same as upstream. The version numbers are not: see [Installation](#installation).

---

[Install this fork](#installation), then get started:

```pycon
>>> import httpx2
>>> r = httpx2.get('https://www.example.org/')
>>> r
<Response [200 OK]>
>>> r.status_code
200
>>> r.headers['content-type']
'text/html; charset=UTF-8'
>>> r.text
'<!doctype html>\n<html>\n<head>\n<title>Example Domain</title>...'
```

Or, using the command-line client.

```shell
# The command line client is an optional dependency.
uv pip install 'httpx2[cli] @ git+https://github.com/medecau/httpx#subdirectory=src/httpx2'
```

Which now allows us to use HTTPX2 directly from the command-line:

```shell
httpx2 --help
```

## Features

HTTPX2 builds on the well-established usability of `requests`, and gives you:

* A broadly [requests-compatible API](https://pydantic.dev/docs/httpx2/guides/compatibility/).
* An integrated command-line client.
* HTTP/1.1 [and HTTP/2 support](https://pydantic.dev/docs/httpx2/guides/http2/).
* Standard synchronous interface, but with [async support if you need it](https://pydantic.dev/docs/httpx2/guides/async/).
* [WebSocket support](https://pydantic.dev/docs/httpx2/guides/websockets/).
* Ability to make requests directly to [WSGI applications](https://pydantic.dev/docs/httpx2/advanced/transports/#wsgi-transport) or [ASGI applications](https://pydantic.dev/docs/httpx2/advanced/transports/#asgi-transport).
* Strict timeouts everywhere.
* Fully type annotated.
* 100% test coverage.

Plus all the standard features of `requests`...

* International Domains and URLs
* Keep-Alive & Connection Pooling
* Sessions with Cookie Persistence
* Browser-style SSL Verification
* Basic/Digest Authentication
* Elegant Key/Value Cookies
* Automatic Decompression
* Automatic Content Decoding
* Unicode Response Bodies
* Multipart File Uploads
* HTTP(S) Proxy Support
* Connection Timeouts
* Streaming Downloads
* .netrc Support
* Chunked Requests

## Installation

The repository contains two packages, `httpx2` and `httpcore2`, and each `httpx2` build requires the `httpcore2` build from the same commit. Declare both, from the same revision.

With uv, in the `pyproject.toml` of the package that depends on them:

```toml
[project]
dependencies = ["httpx2", "httpcore2"]

[tool.uv.sources]
httpx2 = { git = "https://github.com/medecau/httpx", subdirectory = "src/httpx2" }
httpcore2 = { git = "https://github.com/medecau/httpx", subdirectory = "src/httpcore2" }
```

With pip:

```shell
pip install \
  'httpcore2 @ git+https://github.com/medecau/httpx#subdirectory=src/httpcore2' \
  'httpx2 @ git+https://github.com/medecau/httpx#subdirectory=src/httpx2'
```

For optional features, add the extra to `httpx2`, for example `httpx2[http2]`.

Releases are git tags with date-based versions ([CalVer](https://calver.org/)) in the form `vYYYY.M.N`, where `N` counts the releases in that month from 0. To pin one, add `tag = "vYYYY.M.N"` to both uv sources, or `@vYYYY.M.N` before `#subdirectory` in both pip URLs.

## Documentation

The upstream documentation applies to this fork, except for installation. It is available at [https://pydantic.dev/docs/httpx2/](https://pydantic.dev/docs/httpx2/).

For a run-through of all the basics, head over to the [QuickStart](https://pydantic.dev/docs/httpx2/get-started/quickstart/).

For more advanced topics, see the [Advanced Usage](https://pydantic.dev/docs/httpx2/advanced/clients/) section, the [async support](https://pydantic.dev/docs/httpx2/guides/async/) section, the [HTTP/2](https://pydantic.dev/docs/httpx2/guides/http2/) section, or the [WebSockets](https://pydantic.dev/docs/httpx2/guides/websockets/) section.

The [Developer Interface](https://pydantic.dev/docs/httpx2/api/api/) provides a comprehensive API reference.

To find out about tools that integrate with HTTPX, see [Third Party Packages](https://pydantic.dev/docs/httpx2/community/third_party_packages/).

## Contribute

To contribute to HTTPX2 itself, see the upstream [Contributing Guide](https://pydantic.dev/docs/httpx2/community/contributing/).

## Dependencies

The HTTPX2 project relies on these excellent libraries:

* `httpcore2` - The underlying transport implementation for `httpx2`.
  * `h11` - HTTP/1.1 support.
* `anyio` - Structured concurrency primitives, used to support both `asyncio` and `trio`.
* `truststore` - SSL verification using the operating system's trust store.
* `idna` - Internationalized domain name support.

As well as these optional installs:

* `h2` - HTTP/2 support. *(Optional, with `httpx2[http2]`)*
* `socksio` - SOCKS proxy support. *(Optional, with `httpx2[socks]`)*
* `wsproto` - WebSocket support. *(Optional, with `httpx2[ws]`)*
* `rich` - Rich terminal support. *(Optional, with `httpx2[cli]`)*
* `click` - Command line client support. *(Optional, with `httpx2[cli]`)*
* `brotli` or `brotlicffi` - Decoding for "brotli" compressed responses. *(Optional, with `httpx2[brotli]`)*
* `backports.zstd` - Decoding for "zstd" compressed responses on Python 3.13 and below. *(Optional, with `httpx2[zstd]`. On Python 3.14+, `zstd` is supported via the stdlib [`compression.zstd`](https://docs.python.org/3/library/compression.zstd.html) module when it is available, and the `httpx2[zstd]` extra installs nothing.)*

A huge amount of credit is due to `requests` for the API layout that
much of this work follows, as well as to `urllib3` for plenty of design
inspiration around the lower-level networking details.

---

<p align="center"><i>HTTPX2 is <a href="https://github.com/pydantic/httpx2/blob/main/LICENSE.md">BSD licensed</a> code.<br/>Designed & crafted with care.</i><br/>&mdash; 🦋 &mdash;</p>
