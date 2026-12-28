# Contributing

This is an independent fork of [pydantic/httpx2](https://github.com/pydantic/httpx2), maintained for use as a dependency in other packages.

## What belongs in this fork

Most upstream changes are pulled in after review. Changes that mainly serve Pydantic's business interests are left out, because they do not benefit a general-purpose HTTP package. The same applies to changes made directly in the fork.

## Reporting Bugs or Other Issues

Report bugs and security problems as public [issues](https://github.com/medecau/httpx/issues). Security problems need no private report: this project practices full disclosure. The [threat model](../THREAT_MODEL.md) describes what counts as one.

Try to be more descriptive as you can and in case of a bug report,
provide as much information as possible like:

- OS platform
- Python version
- Installed dependencies and versions (`python -m pip freeze`)
- Code snippet
- Error traceback

You should always try to reduce any examples to the *simplest possible case*
that demonstrates the issue.

Some possibly useful tips for narrowing down potential issues...

- Does the issue exist on HTTP/1.1, or HTTP/2, or both?
- Does the issue exist with `Client`, `AsyncClient`, or both?
- When using `AsyncClient` does the issue exist when using `asyncio` or `trio`, or both?

## Development

Clone the repository:

```shell
$ git clone https://github.com/medecau/httpx
```

You can now install the project and its dependencies using:

```shell
$ cd httpx
$ scripts/install
```

## Testing and Linting

We use custom shell scripts to automate testing, linting,
and documentation building workflow.

To run the tests, use:

```shell
$ scripts/test
```

Any additional arguments will be passed to `pytest`. See the [pytest documentation](https://docs.pytest.org/en/latest/how-to/usage.html) for more information.

Run on a subset, `scripts/test` fails its 100% coverage check. To run a single test script, use `pytest` directly:

```shell
$ uv run pytest tests/httpx2/test_multipart.py
```

To run the code auto-formatting:

```shell
$ scripts/lint
```

Lastly, to run code checks separately (they are also run as part of `scripts/test`), run:

```shell
$ scripts/check
```

## Documenting

The documentation is built with [pdoc](https://github.com/medecau/pdoc), and published to <https://medecau.github.io/httpx/> on every push to `main`. It consists of:

- The API pages, which come from the docstrings in `src/`.
- The guides, which are the Markdown files in `docs/` and `src/httpcore2/docs/`.

To build the documentation and preview it at <http://localhost:8000>, use:

```shell
$ scripts/docs
```

This needs Python 3.12 or newer. Run it again after a change, since the preview does not update itself.

To add a guide, create a Markdown file that starts with a `# Title`, and add it to `MENU` in `scripts/build_docs.py`. When writing one:

- Link to other guides by file name, such as `[Timeouts](timeouts.md)`. The build turns this into a link to the page.
- Link to the API by writing the full name as code, such as `httpx2.Response`.
- Write notes as `> [!NOTE]`, `> [!TIP]`, `> [!IMPORTANT]`, `> [!WARNING]` or `> [!CAUTION]`.
- Use `*` for emphasis, not `_`.

## Resolving Build / CI Failures

Once you've submitted your pull request, the test suite will automatically run, and the results will show up in GitHub.
If the test suite fails, you'll want to click through to the "Details" link, and try to identify why the test suite failed.

<p align="center" style="margin: 0 0 10px">
  <img src="https://raw.githubusercontent.com/medecau/httpx/main/docs/img/gh-actions-fail.png" alt='Failing PR commit status'>
</p>

Here are some common ways the test suite can fail:

### Check Job Failed

<p align="center" style="margin: 0 0 10px">
  <img src="https://raw.githubusercontent.com/medecau/httpx/main/docs/img/gh-actions-fail-check.png" alt='Failing GitHub action lint job'>
</p>

This job failing means there is either a code formatting issue or type-annotation issue.
You can look at the job output to figure out why it's failed or within a shell run:

```shell
$ scripts/check
```

It may be worth it to run `$ scripts/lint` to attempt auto-formatting the code
and if that job succeeds commit the changes.

### Docs Job Failed

This job failing means the documentation failed to build. The output lists the reasons,
such as a broken link or a guide that is missing from the menu. To build it within a shell run:

```shell
$ scripts/docs
```

### Python 3.X Job Failed

<p align="center" style="margin: 0 0 10px">
  <img src="https://raw.githubusercontent.com/medecau/httpx/main/docs/img/gh-actions-fail-test.png" alt='Failing GitHub action test job'>
</p>

This job failing means the unit tests failed or not all code paths are covered by unit tests.

If tests are failing you will see this message under the coverage report:

`=== 1 failed, 435 passed, 1 skipped, 1 xfailed in 11.09s ===`

If tests succeed but coverage doesn't reach our current threshold, you will see this
message under the coverage report:

`FAIL Required test coverage of 100% not reached. Total coverage: 99.00%`

## Releasing

The fork is distributed through git only and is not published to PyPI.

Versions follow [CalVer](https://calver.org/) in the form `YYYY.M.N`: the year, the month without a leading zero, and a release counter that starts at 0 each month. The version of both packages is read from the git tag by `uv-dynamic-versioning`, so there is no file to update.

To release, run `scripts/test` on `main`, then create and push a signed tag:

```shell
$ git tag -s v2027.1.0 -m "Version 2027.1.0"
$ git push origin v2027.1.0
```

Do not push upstream's `v2.x` tags to the fork. The nearest tag sets the version, so they would move it backwards.

## Development proxy setup

To test and debug requests via a proxy it's best to run a proxy server locally.
Any server should do but [`mitmproxy`](https://mitmproxy.org/) is a good
choice - it's written in Python, fully featured and has excellent UI and
tools for introspection of requests.

You can install `mitmproxy` using `pip install mitmproxy` or [several
other ways](https://docs.mitmproxy.org/stable/overview-installation/).

`mitmproxy` does require setting up local TLS certificates for HTTPS requests,
as its main purpose is to allow developers to inspect requests that pass through
it. We can set them up follows:

1. [`pip install trustme-cli`](https://github.com/sethmlarson/trustme-cli/).
2. `trustme-cli -i example.org www.example.org`, assuming you want to test
connecting to that domain, this will create three files: `server.pem`,
`server.key` and `client.pem`.
3. `mitmproxy` requires a PEM file that includes the private key and the
certificate so we need to concatenate them:
`cat server.key server.pem > server.withkey.pem`.
4. Start the proxy server `mitmproxy --certs server.withkey.pem`, or use the
[other mitmproxy commands](https://docs.mitmproxy.org/stable/) with different
UI options.

At this point the server is ready to start serving requests, you'll need to
configure HTTPX2 as described in the
[proxy section](advanced/proxies.md#http-proxies) and
the [SSL certificates section](advanced/ssl.md),
this is where our previously generated `client.pem` comes in:

```python
import ssl
import httpx2

ctx = ssl.create_default_context(cafile="/path/to/client.pem")
with httpx2.Client(proxy="http://127.0.0.1:8080/", verify=ctx) as client:
    response = client.get("https://example.org")
    print(response.status_code)  # should print 200
```

Note, however, that HTTPS requests will only succeed to the host specified
in the SSL/TLS certificate we generated, HTTPS requests to other hosts will
raise an error like:

```
ssl.SSLCertVerificationError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate
verify failed: Hostname mismatch, certificate is not valid for
'duckduckgo.com'. (_ssl.c:1108)
```

If you want to make requests to more hosts you'll need to regenerate the
certificates and include all the hosts you intend to connect to in the
seconds step, i.e.

`trustme-cli -i example.org www.example.org duckduckgo.com www.duckduckgo.com`
