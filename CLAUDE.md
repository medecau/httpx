# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

@AGENTS.md

## Overview

This is an independent fork of `pydantic/httpx2`, Pydantic's continuation of HTTPX. It is maintained for use as a dependency in other packages. The repository is a uv workspace with two packages that must always come from the same commit:

- `src/httpx2`: the client (`Client`/`AsyncClient`, models, auth, redirects, decoding, SSE, WebSockets, CLI).
- `src/httpcore2`: the transport underneath it (connection pool, HTTP/1.1, HTTP/2, proxies, network backends).

Read `THREAT_MODEL.md` before changing TLS, redirects, proxies, request framing, decoding, HTTP/2, or pool limits and timeouts. It defines which guarantees must hold and what is out of scope.

## Fork policy

- Bring in all upstream changes by default, with `git merge upstream/main`. Review each one, and undo what has to stay out in the merge commit, with the reason in its message.
- Keep the fork's own changes when upstream's conflict with them: versions and git-only distribution, the documentation, the minimum versions of dependencies, public security reports, and fixes that upstream does not have. For `uv.lock`, take the fork's file and run `uv lock`.
- Leave out changes that serve Pydantic's business interests, such as promoting its products, preferring them over alternatives, or tying the package to its services. They do not benefit a generic HTTP package. Judge a change by what it does, not by who wrote it.
- If a change mixes both, or it is unclear which side it falls on, ask the user.
- Keep the package names, import names, and public API compatible with upstream. Keep the copyright notices in the `LICENSE.md` files.
- Shut out dependency releases with known security problems in the minimum versions in `src/*/pyproject.toml`, not only in `uv.lock`, which dependents do not use. Keep the higher minimum when upstream's is lower.
- Do not pin a dependency of the two packages in `[tool.uv.sources]`: uv also applies that to dependents, sometimes only once it has a cached build. Use `constraint-dependencies` under `[tool.uv]`, which affects only this repository.
- Bugs and security problems are reported as public issues on `medecau/httpx` (full disclosure). Do not add a private channel, a `SECURITY.md` that asks for one, or an embargo, and do not send reports upstream. Conduct reports in `docs/code_of_conduct.md` stay confidential.

To list the commits that only upstream has, and those that only the fork has (add the remote once with `git remote add --no-tags upstream https://github.com/pydantic/httpx2.git`; `--no-tags` keeps upstream's version tags out):

```shell
git fetch upstream main
git log --oneline main..upstream/main
git log --oneline --no-merges upstream/main..main
```

`README.md`, `docs/`, and the `httpcore2` docs describe the fork, so keep their fork notices, install commands, and version policy when upstream edits conflict with them. The fork deleted what served upstream's publishing and hosting: `.github/workflows/publish.yml`, the `deploy-docs` job in `main.yml`, `redirects/`, `wrangler.toml`, and `.github/ISSUE_TEMPLATE/`. It also deleted `.github/workflows/benchmark.yml`, which needs an account at CodSpeed that the fork does not have. Finally, it deleted what the switch from MkDocs to pdoc replaced: both `mkdocs.yml` files, `docs/overrides/`, `docs/css/`, `docs/api.md`, and `connections.md` and `table-of-contents.md` in `src/httpcore2/docs/`. Keep all of them deleted when upstream changes them, and move new text from `docs/api.md` into docstrings.

Upstream writes its guides for MkDocs. After a merge, run `scripts/docs` and fix what it reports, see [Documentation](#documentation).

Dependents install from git and must declare both `httpx2` and `httpcore2`, because `httpx2` pins the exact `httpcore2` version built from the same commit. Installing only `httpx2` from its git URL fails with pip, and with uv it fails unless a cached build hides the problem, so test install instructions with an empty cache (`UV_CACHE_DIR=$(mktemp -d)`). If another dependency requires `httpx2>=2`, a tagged fork version satisfies it. A capped requirement such as `httpx2<3` does not resolve; with uv, the dependent can bypass it with `override-dependencies = ["httpx2"]` under `[tool.uv]`.

## Keep files current

When the code, a preference, or the direction of the project changes, update every file that the change makes wrong, in the same commit. This includes preferences and decisions the user states in conversation, not only code changes.

- Check `README.md`, this file, `AGENTS.md`, `THREAT_MODEL.md`, `docs/`, the package metadata in `src/*/pyproject.toml`, and `.github/`.
- Search the repository for the old wording, command, or name before calling the work done.
- Rewrite or remove outdated text instead of adding a correction next to it.
- If a file has to stay outdated for now, tell the user and note it here.

Some references to upstream are correct and should stay: `authors` and the `LICENSE.md` files, issue and pull request links in changelogs, tests, and `benchmark/README.md`, and the `pip install httpx2` example for library authors in `docs/migration.md`.

## Commands

```shell
scripts/install      # uv sync --frozen
scripts/lint         # format, autofix, then regenerate the httpcore2 sync code
scripts/check        # read-only: lockfile, ruff, strict mypy, unasync check
scripts/test         # final gate: scripts/check, full test suite, 100% coverage
scripts/build        # build both packages
scripts/docs         # build the docs into site/, then serve them on localhost:8000 (Python 3.12+)

uv run pytest tests/httpx2/test_multipart.py                                    # one file
uv run pytest tests/httpcore2/_async/test_http11.py::test_http11_connection     # one test
uv run pytest -m "not network"                                                  # skip tests needing outbound network
```

- Use `uv run pytest <path>` while iterating. `scripts/test <path>` always fails locally, because it applies the 100% coverage gate to the subset.
- `scripts/lint` covers only the two packages, their tests, and `benchmark/`, but `scripts/check` runs ruff on the whole repository. After editing `scripts/` or `tests/test_benchmark*.py`, run `uv run ruff format` and `uv run ruff check --fix`.
- `tests/test_benchmark*.py` are benchmarks for `pytest-codspeed`. CI runs them only as tests in the normal suite. To measure locally, add `--codspeed` to `uv run pytest tests/test_benchmark.py`.

## Sync and async code

The two packages handle this in opposite ways.

**httpcore2 is generated.** `scripts/unasync.py` writes `src/httpcore2/httpcore2/_sync/` and `tests/httpcore2/_sync/` from their `_async/` siblings. Edit only `_async/`, run `scripts/lint`, and commit both trees. The script applies regexes to one line at a time, which constrains `_async/` code:

- `await (expr)` and names missing from `SUBS` (such as `aclosing`) pass through untranslated. unasync reports nothing; the error appears later, usually from mypy on `_sync/` in `scripts/check`.
- Async tests must be module-level functions: an indented `@pytest.mark.anyio` is not removed.
- Every `SUBS` pattern must match somewhere, so removing the last use of one means removing its entry.
- Renaming or deleting an `_async/` file leaves a stale `_sync/` file that `--check` does not report.
- Code that has to differ between sync and async goes in hand-written pairs outside these trees: `_synchronization.py`, `_backends/`, `_utils.py`. Async-only tests go in `tests/httpcore2/test_cancellations.py`.

**httpx2 is written by hand twice.** `BaseClient` holds the shared logic that does no I/O (merging, redirects, auth selection). Most code that does I/O exists as a pair: `Client`/`AsyncClient`, `read`/`aread`, `HTTPTransport`/`AsyncHTTPTransport`, `WebSocketSession`/`AsyncWebSocketSession`. No tool detects drift, so apply each fix to both halves and test both. `ASGITransport` is async only, `WSGITransport` is sync only, and `MockTransport` serves both.

Some differences between the halves are deliberate, so check the comments and `git log` before "fixing" one. `Response.aiter_bytes()` reads the stream directly instead of calling `aiter_raw()`, and `aiter_lines()` skips `aiter_text()`, because closing nested async generators races with asyncio finalization. `Response.aclose()` can be retried after a failure or cancellation; `close()` cannot.

## Request path

1. `Client.request()` calls `build_request()`, which merges client defaults and stores the timeout in `request.extensions["timeout"]`, then `send()`.
2. `send()` nests `_send_handling_auth` > `_send_handling_redirects` > `_send_single_request`. Event hooks run once per network hop. An auth flow sees only the final response of a redirect chain.
3. `_transport_for_url()` picks a mount or the default transport. Proxies, including those from environment variables, are mounts.
4. `HTTPTransport` converts the request to `httpcore2.Request` and passes it to a `ConnectionPool`, `HTTPProxy`, or `SOCKSProxy`.
5. The pool assigns an `HTTPConnection` (or a forward, tunnel, or SOCKS connection behind a proxy), which connects lazily. It then uses `HTTP2Connection` if ALPN selects `h2` or if `http2=True, http1=False`, and `HTTP11Connection` otherwise. That choice is repeated in `connection.py`, `http_proxy.py`, and `socks_proxy.py`.
6. The response body is a chain of stream wrappers. Closing the response is what releases the pool slot; exhausting the raw `httpcore2` stream is not enough.

`extensions` is the only side channel between the packages. Requests carry `timeout`, `trace`, `sni_hostname`, and `target`; responses carry `http_version` and `network_stream`, among others. WebSockets over the network use the normal transport: `client.websocket()` sends a streaming `GET`, requires a 101, and runs `wsproto` over `network_stream`. For in-process ASGI apps, `httpx2.websockets.ASGIWebSocketTransport` supplies a fake `network_stream`. The CLI (`_main.py`) matches `httpcore2` trace event names literally.

## Invariants

- **Pool state** (`_connections`, `_requests`) changes only inside `with self._optional_thread_lock`, which is a no-op in async. Never `await` inside that block. `_assign_requests_to_connections()` therefore does no I/O and returns the connections for the caller to close after leaving the lock.
- **Cancellation**: clean up in `except BaseException` or `finally`, with awaited cleanup inside `with AsyncShieldCancellation():`. AnyIO shields do not stop a native asyncio `Task.cancel()`, so state that must be released goes in a `finally`.
- **Abandoned connections**: a connection stays in the pool only while a request uses it or while it is idle. `_assign_requests_to_connections()` closes any other, because a cancellation can end a request before its connection is cleaned up. A new connection type must therefore report `is_idle()` only while it can still be used, and close itself when it is not usable any more and its last request has ended.
- **Sync network streams** are read by one thread while another one writes (HTTP/2, WebSocket sessions), which OpenSSL does not support for one TLS connection. `_backends/sync.py` therefore holds a lock during each socket call, but never while it waits. Do not call `recv()` or `send()` on the socket outside `_perform_io()`.
- **HTTP/2 state**: use `_h2_state` in `_async/http2.py`, and change the state of the connection, only inside `with self._h2_lock`, which is a no-op in async, and never `await` inside that block. Threads share the object in the sync client. The stream ID and the headers of a request are taken and queued in one such block.
- **Garbage collection** closes responses that a sync application dropped, in any thread and in the middle of any code, also while that thread holds `_h2_lock`. Closing an HTTP/2 response must therefore not wait for another thread that may wait for this one: it takes the write lock only if it is free, and in `_synchronization.py`, `Event.set()` never waits and `Semaphore` holds a reentrant lock, only for a moment. The code that it interrupts must cope with it, too: `_wake_waiting()` skips requests that were woken in the meantime, and `H2Connection` serializes frames before it touches the buffer of h2.
- **HTTP/2 reads**: `_wait_for_data()` in `_async/http2.py` lets one request at a time read from the network and store the events of all streams. After each read, it wakes the requests that can go on. The one that reads keeps doing so until it can go on itself or has something to write, and then wakes another one, which reads next. A request that was woken but leaves (timeout, cancellation) must do the same. Closing a response removes its stream from `_events`, which wakes the task that still reads it. If that task is the one that reads from the network, the answer to a PING does. Do not make requests queue for their turn to read: an answer that has arrived would wait for the answers of the requests in front. A request that still waits for a stream may read too, because only one stream is allowed until the server's limit has arrived. Its timeout is a `PoolTimeout`, which must not affect the connection.
- **`ConnectionNotAvailable`** is control flow, not an error: the pool catches it and assigns the request again.
- **Queued requests** are assigned to connections only when a request starts, fails, or ends. A connection that turns out to use HTTP/2 must therefore call `_announce_http2()`, or the requests in the queue of a full pool would not share it. Do not let requests wait for one tunnel that is still connecting instead: they would all depend on it, also if it hangs or ends up with HTTP/1.1.
- **Proxy connections** are created in two places that must change together: `ConnectionPool.create_connection()` and the overrides in `HTTPProxy`/`SOCKSProxy`. `httpx2` uses only the overrides.
- **Lazy imports**: `import httpx2` must not import `httpcore2` (not installed on Emscripten), `anyio`, `h2`, `socksio`, `wsproto`, or the CLI dependencies. Import them inside functions or under `TYPE_CHECKING`. Decoder packages are the exception: `_decoders.py` tries them at import time, because the default `Accept-Encoding` header is built from `SUPPORTED_DECODERS`. The existing `httpcore2` test misses regressions in submodules, so check with `uv run python -c "import sys, httpx2; assert 'httpcore2' not in sys.modules"`.
- **Decoders** yield pieces of at most `MAX_DECODE_CHUNK_SIZE`, whatever the input size, and raise `DecodingError` for bad or truncated input. The peak-memory test covers only gzip and deflate, so add a case for a new decoder. Registering one also changes the default `Accept-Encoding` header.

## Public API changes

- **httpx2**: add the name to its module's `__all__` and to `httpx2/__init__.py`; a test requires an exact match. WebSocket names are exported only from `httpx2/websockets/__init__.py`, which needs `wsproto`. `httpx2/__init__.py` sets `__module__` on every export, so exporting a plain constant or a type alias breaks `import httpx2`. Give it a docstring: that is its only entry in the API docs.
- **httpcore2**: import the name in `httpcore2/__init__.py`, add it to `__all__` there, and set `Name.__module__ = "httpcore2"` at the bottom of the defining module. No test notices a missing export.
- **A new httpcore2 exception** needs an httpx2 exception of the same name and an entry in `_load_httpcore_exceptions()` in `_transports/default.py`. Tests check the name but not the entry.
- **A new client option that reaches the pool** is forwarded by hand at every layer, for sync and async: `_init_transport` and `_init_proxy_transport`, the three pool calls in `HTTPTransport`, the `HTTPProxy`/`SOCKSProxy` constructors, and each `create_connection()`. Nothing fails if the proxy path is missed, so test the option with `proxy=` too. On Emscripten, `HTTPTransport` comes from the external `httpx2-jsfetch` package and rejects unknown keywords, so pass a new option only when it is set. CI does not test Emscripten.

## Documentation

`scripts/build_docs.py` builds the site with [medecau/pdoc](https://github.com/medecau/pdoc). `uv.lock` pins the pdoc commit; `uv lock --upgrade-package pdoc` moves it. The API pages (`httpx2`, `httpx2.websockets`, `httpcore2`) come from the docstrings, and every Markdown file in `docs/` and `src/httpcore2/docs/` is a guide with its own page. `docs/index.md` is the start page, and `src/httpcore2/docs/index.md` opens the `httpcore2` page. `.github/workflows/pages.yml` publishes the site to https://medecau.github.io/httpx/ on every push to `main`.

- To add a guide, start it with a `# Title` and list it in `MENU` in the script. The page title and the menu entry come from the heading.
- The build fails on broken links, anchors and images, guides missing from `MENU`, new pdoc warnings, and MkDocs markup. Write notes as `> [!NOTE]` instead of `!!! note`, use `*emphasis*` instead of `_emphasis_`, and replace `::: name` blocks with a mention of the full name in backticks, which pdoc links.
- Link to other guides by their `.md` path, which also works on GitHub. In docstrings, these paths start from `docs/` for `httpx2` and from `src/httpcore2/docs/` for `httpcore2`.
- Docstrings use the Google format. A line that ends in a colon and is followed by an indented block becomes a section heading, so put examples in code fences.
- Describe an attribute with a bare annotation in the class body and a docstring below it, as in `Response`. pdoc does not see attributes that are assigned inside an `if` in `__init__`.
- The script undoes the `__module__` assignments in memory, because they keep pdoc from finding the source. `docs/templates/module.html.jinja2` adds the menu to pdoc's template.

## Tests

- Coverage must be 100% on each Python version in CI (3.11 to 3.15), and the test code itself is measured. The generated `src/httpcore2/httpcore2/_sync/` is not.
- Every warning is an error, including `ResourceWarning`, so close clients, pools, and streams.
- Mark async tests with `@pytest.mark.anyio`, which runs them on asyncio and trio. Use `@pytest.mark.trio` only for `httpcore2` tests that need a nursery through `import trio as concurrency`, which unasync replaces with a thread-based version.
- In `tests/httpx2`, most client tests use `httpx2.MockTransport`. Tests that need real network I/O use the `server` fixture (uvicorn in a thread), and WebSocket tests use `server_factory`. `tests/httpcore2` mostly feeds byte lists to `AsyncMockBackend`, where each item is the result of one `read()`.
- Unset lowercase `http_proxy`, `https_proxy`, `all_proxy`, and `no_proxy` before running `tests/httpx2`: `clean_environ` strips only the uppercase names.

## Versions and releases

The fork is distributed only through git, hosted on GitHub. It is not published to PyPI, where upstream owns both package names.

- Versions are CalVer in a SemVer-compatible form, `YYYY.M.N`: year, month without a leading zero, and a release counter that restarts at 0 each month. The first release of January 2027 is `2027.1.0`.
- A release is a signed, annotated tag on `main` with a `v` prefix (`git tag -s v2027.1.0 -m "Version 2027.1.0"`). `uv-dynamic-versioning` reads the version of both packages from it, so no file needs a version bump. Commits after a tag build as `2027.1.1.devN+<sha>`.
- Never push upstream's `v2.x` tags to the fork. The nearest tag wins, so one would move the version back to 2.x.
- `CHANGELOG.md` in each package comes from upstream and keeps upstream's version headings. The `httpx2` build fails without at least one `## <number>` heading.
- Workflow actions are pinned in the generated `.github/workflows/actions.lock`. After changing a `uses:` line, run `gh actions-lock`.
