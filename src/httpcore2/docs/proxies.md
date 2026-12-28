# Proxies

The `httpcore2` package provides support for HTTP proxies, using either "HTTP Forwarding" or "HTTP Tunnelling". Forwarding is a proxy mechanism for sending requests to `http` URLs via an intermediate proxy. Tunnelling is a proxy mechanism for sending requests to `https` URLs via an intermediate proxy.

Sending requests via a proxy is very similar to sending requests using a standard connection pool:

```python
import httpcore2

proxy = httpcore2.Proxy("http://127.0.0.1:8080/")
pool = httpcore2.ConnectionPool(proxy=proxy)
r = pool.request("GET", "https://www.example.com/")

print(r)
# <Response [200]>
```

You can test the `httpcore2` proxy support, using the Python [`proxy.py`](https://pypi.org/project/proxy.py/) tool:

```shell
pip install proxy.py
proxy --hostname 127.0.0.1 --port 8080
```

Requests will automatically use either forwarding or tunnelling, depending on if the scheme is `http` or `https`.

## Authentication

Proxy authentication can be included in the initial configuration:

```python
import httpcore2

# A `Proxy-Authorization` header will be included on every forwarded request,
# or on the initial `CONNECT` request when tunnelling.
proxy = httpcore2.Proxy(
    url="http://127.0.0.1:8080/",
    auth=("<username>", "<password>")
)
pool = httpcore2.ConnectionPool(proxy=proxy)
```

Custom headers can also be included:

```python
import httpcore2
import base64

# Construct and include a `Proxy-Authorization` header.
auth = base64.b64encode(b"<username>:<password>")
proxy = httpcore2.Proxy(
    url="http://127.0.0.1:8080/",
    headers={"Proxy-Authorization": b"Basic " + auth}
)
pool = httpcore2.ConnectionPool(proxy=proxy)
```

## Proxy SSL

The `httpcore2` package also supports HTTPS proxies for http and https destinations.

HTTPS proxies can be used in the same way that HTTP proxies are.

```python
proxy = httpcore2.Proxy(url="https://127.0.0.1:8080/")
```

Also, when using HTTPS proxies, you may need to configure the SSL context, which you can do with the `ssl_context` argument.

```python
import ssl
import httpcore2

proxy_ssl_context = ssl.create_default_context()
proxy_ssl_context.check_hostname = False

proxy = httpcore2.Proxy(
    url='https://127.0.0.1:8080/',
    ssl_context=proxy_ssl_context
)
pool = httpcore2.ConnectionPool(proxy=proxy)
```

## HTTP Versions

The `httpcore2` package always uses HTTP/1.1 to communicate with an HTTP proxy. Forwarded requests are therefore sent using HTTP/1.1, while tunnelled requests can use HTTP/2 if the connection pool is created with `http2=True` and the destination server supports it.

## SOCKS proxy support

The `httpcore2` package also supports proxies using the SOCKS5 protocol.

Make sure to install the optional dependency:

```shell
pip install 'httpcore2[socks] @ git+https://github.com/medecau/httpx#subdirectory=src/httpcore2'
```

Use a proxy URL with the `socks5` scheme:

```python
import httpcore2

# Note that the SOCKS port is 1080.
proxy = httpcore2.Proxy(url="socks5://127.0.0.1:1080/")
pool = httpcore2.ConnectionPool(proxy=proxy)
r = pool.request("GET", "https://www.example.com/")
```

Authentication via SOCKS is also supported:

```python
import httpcore2

proxy = httpcore2.Proxy(
    url="socks5://127.0.0.1:1080/",
    auth=("<username>", "<password>"),
)
pool = httpcore2.ConnectionPool(proxy=proxy)
r = pool.request("GET", "https://www.example.com/")
```

---

# Reference

## `httpcore2.Proxy`

::: httpcore2.Proxy
    handler: python
    rendering:
        show_source: False
