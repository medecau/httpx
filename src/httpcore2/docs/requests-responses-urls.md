# Requests, Responses, and URLs

## Requests

Request instances in `httpcore2` are deliberately simple, and only include the essential information required to represent an HTTP request.

Properties on the request are plain byte-wise representations.

```pycon
>>> import httpcore2
>>> request = httpcore2.Request("GET", "https://www.example.com/")
>>> request.method
b'GET'
>>> request.url
URL(scheme=b'https', host=b'www.example.com', port=None, target=b'/')
>>> request.headers
[]
>>> request.stream
<ByteStream [0 bytes]>
```

The interface is liberal in the types that it accepts, but specific in the properties that it uses to represent them. For example, headers may be specified as a dictionary of strings, but internally are represented as a list of `(bytes, bytes)` tuples.

```pycon
>>> headers = {"User-Agent": "custom"}
>>> request = httpcore2.Request("GET", "https://www.example.com/", headers=headers)
>>> request.headers
[(b'User-Agent', b'custom')]
```

The `Host` header is not added by the `Request` class. The `request()` and `stream()` methods of a connection pool include it when they build the request.

## Responses

Response instances have the integer `status`, the `headers` as a list of `(bytes, bytes)` tuples, and an `extensions` dictionary.

The body is available as `response.content` once it has been read. The `request()` method reads it for you. When using `stream()`, call `response.read()` first, or iterate over `response.iter_stream()` instead.

```pycon
>>> response = httpcore2.Response(200, headers={"Content-Type": "text/plain"}, content=b"Hello, world!")
>>> response.status
200
>>> response.headers
[(b'Content-Type', b'text/plain')]
>>> response.read()
b'Hello, world!'
>>> response.content
b'Hello, world!'
```

## URLs

A URL is represented by its `scheme`, `host`, `port` and `target`. The target is the part that is sent in the HTTP request: the path, together with any query string. The `port` is `None` unless the URL includes one.

```pycon
>>> url = httpcore2.URL("https://www.example.com/search?q=python")
>>> url
URL(scheme=b'https', host=b'www.example.com', port=None, target=b'/search?q=python')
>>> bytes(url)
b'https://www.example.com/search?q=python'
```

The four components can also be passed as keyword arguments, for URLs that have already been parsed.

---

# Reference

## `httpcore2.Request`

::: httpcore2.Request
    handler: python
    rendering:
        show_source: False

## `httpcore2.Response`

::: httpcore2.Response
    handler: python
    rendering:
        show_source: False

## `httpcore2.URL`

::: httpcore2.URL
    handler: python
    rendering:
        show_source: False
