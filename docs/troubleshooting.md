# Troubleshooting

This page lists some common problems or issues you could encounter while developing with HTTPX, as well as possible solutions.

## Proxies

---

### "`The handshake operation timed out`" on HTTPS requests when using a proxy

**Description**: When using a proxy and making an HTTPS request, you see an exception looking like this:

```console
httpx2.ConnectTimeout: _ssl.c:1091: The handshake operation timed out
```

**Similar issues**: [encode/httpx#1412](https://github.com/encode/httpx/issues/1412), [encode/httpx#1433](https://github.com/encode/httpx/issues/1433)

**Resolution**: it is likely that you've set up your proxies like this...

```python
mounts = {
  "http://": httpx2.HTTPTransport(proxy="http://myproxy.org"),
  "https://": httpx2.HTTPTransport(proxy="https://myproxy.org"),
}
```

Using this setup, you're telling HTTPX to connect to the proxy using HTTP for HTTP requests, and using HTTPS for HTTPS requests.

But if you get the error above, it is likely that your proxy doesn't support connecting via HTTPS. Don't worry: that's a [common gotcha](advanced/proxies.md#http-proxies).

Change the scheme of your HTTPS proxy to `http://...` instead of `https://...`:

```python
mounts = {
  "http://": httpx2.HTTPTransport(proxy="http://myproxy.org"),
  "https://": httpx2.HTTPTransport(proxy="http://myproxy.org"),
}
```

This can be simplified to:

```python
proxy = "http://myproxy.org"
with httpx2.Client(proxy=proxy) as client:
  ...
```

For more information, see [Proxies: FORWARD vs TUNNEL](advanced/proxies.md#forward-vs-tunnel).

---

### Error when making requests to an HTTPS proxy

**Description**: your proxy _does_ support connecting via HTTPS, but you are seeing errors along the lines of...

```console
httpx2.ConnectError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable to get local issuer certificate (_ssl.c:1091)
```

On macOS the message says that the certificate is not trusted instead.

**Resolution**: HTTPX supports HTTPS proxies, but the `verify=...` setting of the client does not apply to the certificate of the proxy itself. If that certificate is not trusted by default, pass an SSL context for the proxy:

```python
ctx = ssl.create_default_context(cafile="path/to/proxy-ca.pem")
proxy = httpx2.Proxy("https://myproxy.org", ssl_context=ctx)
with httpx2.Client(proxy=proxy) as client:
  ...
```
