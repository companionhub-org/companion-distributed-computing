"""Bounded HTTP transport for a private, trusted-worker network."""

import hmac
import json
import logging
import os
import re
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)


class APIError(RuntimeError):
    def __init__(self, status, message):
        self.status = status
        super().__init__(f"HTTP {status}: {message}")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self, url, token=""):
        u = urlsplit(url)
        if (
            u.scheme not in ("http", "https")
            or not u.hostname
            or u.username
            or u.password
            or u.path not in ("", "/")
            or u.query
            or u.fragment
        ):
            raise ValueError("URL must be an HTTP(S) origin")
        if u.scheme == "http" and u.hostname not in ("127.0.0.1", "localhost"):
            raise ValueError("remote connections require HTTPS")
        self.url = url.rstrip("/")
        self.token = token
        context = (
            ssl.create_default_context(cafile=os.getenv("DC_CA_FILE"))
            if u.scheme == "https"
            else None
        )
        self.opener = build_opener(ProxyHandler({}), NoRedirect(), HTTPSHandler(context=context))

    def call(self, path, data=None):
        if not path.startswith("/api/") or path.startswith("//"):
            raise ValueError("invalid API path")
        request = Request(
            self.url + path,
            data=None if data is None else json.dumps(data, allow_nan=False).encode(),
            headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"},
        )
        try:
            with self.opener.open(request, timeout=3) as response:
                return json.load(response)
        except HTTPError as exc:
            with exc:
                raise APIError(exc.code, exc.read(512).decode(errors="replace")) from exc


class BoundedServer(ThreadingHTTPServer):
    daemon_threads = False
    block_on_close = True
    request_queue_size = 64

    def __init__(self, address, handler, context, limit):
        self.context = context
        self.permits = threading.BoundedSemaphore(limit)
        super().__init__(address, handler)

    def process_request(self, request, address):
        if not self.permits.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.permits.release()
            raise

    def process_request_thread(self, request, address):
        try:
            request.settimeout(5)
            if self.context:
                request = self.context.wrap_socket(request, server_side=True)
            super().process_request_thread(request, address)
        except (OSError, ssl.SSLError):
            self.shutdown_request(request)
        finally:
            self.permits.release()


def make_server(
    state,
    host,
    port,
    token,
    cert=None,
    key=None,
    *,
    worker_token=None,
    read_token=None,
    max_connections=64,
    node_tokens=None,
):
    if not 1 <= max_connections <= 512:
        raise ValueError("invalid connection limit")
    if bool(cert) != bool(key):
        raise ValueError("both TLS cert and key are required")
    if host not in ("127.0.0.1", "localhost") and (not token or not cert):
        raise ValueError("non-loopback requires authentication and TLS")
    node_tokens = dict(node_tokens or {})
    if any(
        not isinstance(n, str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", n)
        or not isinstance(v, str)
        or len(v) < 32
        or not v.isascii()
        or not v.isprintable()
        or any(c.isspace() for c in v)
        for n, v in node_tokens.items()
    ):
        raise ValueError("invalid individual node credentials")
    if node_tokens and worker_token:
        raise ValueError("individual and shared worker tokens cannot coexist")
    if host not in ("127.0.0.1", "localhost") and (
        not node_tokens
        or not read_token
        or any(
            not isinstance(v, str)
            or len(v) < 32
            or not v.isascii()
            or not v.isprintable()
            or any(c.isspace() for c in v)
            for v in (token, read_token)
        )
    ):
        raise ValueError(
            "remote service requires distinct strong admin/read and individual node tokens"
        )
    if (worker_token or read_token or node_tokens) and not token:
        raise ValueError("role separation requires admin token")
    configured = [v for v in (token, worker_token, read_token) if v] + list(node_tokens.values())
    if len(set(configured)) != len(configured):
        raise ValueError("role tokens must differ")
    context = None
    if cert:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(cert, key)
    local = host in ("127.0.0.1", "localhost")
    stats = {}
    stats_lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send(self, status, body, mime="application/json"):
            raw = json.dumps(body, allow_nan=False).encode() if mime == "application/json" else body
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
            )
            self.end_headers()
            self.wfile.write(raw)
            route = urlsplit(self.path).path
            if route in (
                "/api/register",
                "/api/claim",
                "/api/heartbeat",
                "/api/complete",
                "/api/exchange",
                "/api/status",
                "/api/submit",
                "/api/tasks",
                "/api/audit",
                "/api/cancel",
                "/api/prune",
            ):
                with stats_lock:
                    r = stats.setdefault(
                        route,
                        {
                            "requests": 0,
                            "request_body_bytes": 0,
                            "response_body_bytes": 0,
                            "errors": 0,
                        },
                    )
                    r["requests"] += 1
                    r["request_body_bytes"] += getattr(self, "body_bytes", 0)
                    r["response_body_bytes"] += len(raw)
                    r["errors"] += int(status >= 400)

        def auth(self, role):
            if local and self.headers.get("Host", "").lower() not in {
                f"localhost:{self.server.server_port}",
                f"127.0.0.1:{self.server.server_port}",
                "localhost",
                "127.0.0.1",
            }:
                self.send(400, {"error": "invalid local host"})
                return False
            if not token:
                return True
            supplied = self.headers.get("Authorization", "").encode()

            def matches(value):
                return bool(value) and hmac.compare_digest(supplied, ("Bearer " + value).encode())

            self.bound_node = None
            if role == "worker" and node_tokens:
                for node, secret in node_tokens.items():
                    if matches(secret):
                        self.bound_node = node
                        return True
                self.send(403, {"error": "individual worker credential required"})
                return False
            if (
                matches(token)
                or (role == "worker" and matches(worker_token))
                or (role == "read" and matches(read_token))
            ):
                return True
            if (
                matches(worker_token)
                or matches(read_token)
                or any(matches(v) for v in node_tokens.values())
            ):
                self.send(403, {"error": "forbidden"})
                return False
            self.send(401, {"error": "unauthorized"})
            return False

        def do_GET(self):
            route = urlsplit(self.path)
            if route.path == "/":
                self.send(
                    200,
                    Path(__file__).with_name("dashboard.html").read_bytes(),
                    "text/html; charset=utf-8",
                )
                return
            if not self.auth("admin" if route.path in ("/api/audit", "/api/metrics") else "read"):
                return
            if route.path == "/api/status":
                self.send(200, state.snapshot(parse_qs(route.query).get("job", [None])[0]))
            elif route.path == "/api/contributions":
                self.send(200, state.contributions())
            elif route.path == "/api/audit":
                self.send(200, state.audit())
            elif route.path == "/api/metrics":
                with stats_lock:
                    result = {k: dict(v) for k, v in stats.items()}
                self.send(200, result)
            elif route.path == "/api/tasks":
                try:
                    q = parse_qs(route.query)
                    self.send(
                        200,
                        state.task_page(
                            q["job"][0],
                            int(q.get("offset", ["0"])[0]),
                            int(q.get("limit", ["100"])[0]),
                        ),
                    )
                except (ValueError, KeyError):
                    self.send(400, {"error": "invalid task page"})
            else:
                self.send(404, {"error": "not found"})

        def do_POST(self):
            path = urlsplit(self.path).path
            if not self.auth(
                "worker"
                if path
                in (
                    "/api/register",
                    "/api/claim",
                    "/api/heartbeat",
                    "/api/complete",
                    "/api/exchange",
                )
                else "admin"
            ):
                return
            try:
                if (
                    self.headers.get("Transfer-Encoding")
                    or self.headers.get_content_type() != "application/json"
                ):
                    self.send(415, {"error": "JSON content type required; no transfer encoding"})
                    return
                if len(self.headers.get_all("Content-Length", [])) != 1:
                    raise ValueError("one Content-Length required")
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 65536:
                    raise ValueError("invalid body size")

                def reject_constant(x):
                    raise ValueError("non-finite JSON number")

                raw = self.rfile.read(length)
                self.body_bytes = len(raw)
                data = json.loads(raw, parse_constant=reject_constant)
                if not isinstance(data, dict):
                    raise TypeError("expected object")
                if (
                    getattr(self, "bound_node", None) is not None
                    and data.get("node") != self.bound_node
                ):
                    self.send(403, {"error": "credential/node mismatch"})
                    return
                if path == "/api/submit":
                    result = {"job": state.submit(**data)}
                elif path == "/api/cancel":
                    result = {"state": state.cancel(**data)}
                elif path == "/api/register":
                    result = state.register(**data)
                elif path == "/api/claim":
                    result = {"tasks": state.claim(**data)}
                elif path == "/api/heartbeat":
                    result = {"renewed": state.heartbeat(**data)}
                elif path == "/api/complete":
                    result = {"status": state.complete(**data)}
                elif path == "/api/exchange":
                    result = state.exchange(**data)
                elif path == "/api/prune":
                    result = state.prune(**data)
                else:
                    self.send(404, {"error": "not found"})
                    return
                self.send(200, result)
            except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
                self.send(400, {"error": "invalid request or admission limit reached"})

    server = BoundedServer((host, port), Handler, context, max_connections)

    # Socketserver's service_actions is called even in the absence of requests.
    def maintenance():
        try:
            state.maintenance()
        except Exception:
            logging.getLogger(__name__).exception("lease maintenance failed")

    server.service_actions = maintenance
    return server
