"""Shared HTTPS fetching: few threads, one TLS setup and reused connections, for small servers."""
from __future__ import annotations

import asyncio
import gzip
import http.client
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

MAX_WORKERS = 6
MAX_BODY = 8 * 1024 * 1024
IDLE_SECONDS = 45.0

Response = tuple[int, dict[str, str], bytes]

_pool = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="net")
_tls: ssl.SSLContext | None = None
_lock = threading.Lock()
_idle: dict[tuple[str, int], list[tuple[http.client.HTTPSConnection, float]]] = {}


def tls_context() -> ssl.SSLContext:
    """Loading the certificate store is slow, so it happens once."""
    global _tls
    with _lock:
        if _tls is None:
            _tls = ssl.create_default_context()
        return _tls


async def run_blocking(func: Callable[..., Any], *args: Any) -> Any:
    return await asyncio.get_running_loop().run_in_executor(_pool, func, *args)


def _take(key: tuple[str, int]) -> http.client.HTTPSConnection | None:
    with _lock:
        waiting = _idle.get(key, [])
        while waiting:
            conn, since = waiting.pop()
            if time.monotonic() - since < IDLE_SECONDS:
                return conn
            conn.close()
    return None


def _give_back(key: tuple[str, int], conn: http.client.HTTPSConnection) -> None:
    with _lock:
        waiting = _idle.setdefault(key, [])
        if len(waiting) < 3:
            waiting.append((conn, time.monotonic()))
            return
    conn.close()


def _exchange(
    conn: http.client.HTTPSConnection, method: str, path: str, headers: dict[str, str], body: bytes | None
) -> tuple[Response, bool]:
    conn.request(method, path, body=body, headers=headers)
    resp = conn.getresponse()
    data = resp.read(MAX_BODY)
    complete = not resp.read(1)
    resp_headers = {k.lower(): v for k, v in resp.getheaders()}
    if resp_headers.get("content-encoding", "").lower() == "gzip":
        data = gzip.decompress(data) if data and complete else b""
    return (int(resp.status), resp_headers, data), complete and not resp.will_close


def fetch(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float) -> Response:
    """Send one HTTPS request, reusing an open connection to the same host when there is one."""
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "https" or urllib.request.getproxies().get("https"):
        return fetch_with_redirects(method, url, headers, body, timeout)
    key = (parts.hostname or "", parts.port or 443)
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    sent = {"Accept-Encoding": "gzip", **headers}
    conn = _take(key)
    if conn is not None:
        try:
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            response, reusable = _exchange(conn, method, path, sent, body)
        except (http.client.HTTPException, OSError):
            conn.close()  # The server had already hung up on the idle connection.
        else:
            if reusable:
                _give_back(key, conn)
            else:
                conn.close()
            return _follow(response, method, url, headers, body, timeout)
    conn = http.client.HTTPSConnection(*key, timeout=timeout, context=tls_context())
    try:
        response, reusable = _exchange(conn, method, path, sent, body)
    except BaseException:
        conn.close()
        raise
    if reusable:
        _give_back(key, conn)
    else:
        conn.close()
    return _follow(response, method, url, headers, body, timeout)


def _follow(
    response: Response, method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float
) -> Response:
    if response[0] in (301, 302, 303, 307, 308):
        return fetch_with_redirects(method, url, headers, body, timeout)
    return response


def fetch_with_redirects(
    method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float
) -> Response:
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=tls_context()) as resp:
            return int(resp.status), {k.lower(): v for k, v in resp.headers.items()}, resp.read(MAX_BODY)
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        try:
            data = exc.read(MAX_BODY)
        except Exception:
            data = b""
        return int(exc.code), resp_headers, data
