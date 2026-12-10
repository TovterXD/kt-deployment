import hmac
import json
import os
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def integer(value, name, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ApiError(400, f"{name} must be an integer in {minimum}..{maximum}")
    return value


def secret(name):
    value = os.environ.get(name, "")
    if len(value) < 24 or not value.isascii() or not value.isprintable():
        raise SystemExit(f"Set {name} to a printable ASCII secret of at least 24 characters")
    return value


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


client = build_opener(ProxyHandler({}), NoRedirects())


def request(url, *, token=None, method="GET", data=None, timeout=2):
    payload = None if data is None else json.dumps(data).encode()
    headers = {"Accept": "application/json"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        with client.open(Request(url, payload, headers, method=method), timeout=timeout) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            raise ApiError(error.code, f"upstream HTTP {error.code}") from error


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def log_message(self, *_args):
        pass

    def require(self, token):
        supplied = self.headers.get("Authorization", "").encode()
        if not hmac.compare_digest(supplied, f"Bearer {token}".encode()):
            raise ApiError(401, "authorization required")

    def body(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16_384:
                raise ValueError
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict):
                raise ValueError
        except (ValueError, TimeoutError) as error:
            raise ApiError(400, "expected a JSON object of at most 16 KiB") from error
        return body

    def handle_api(self):
        status = 200
        try:
            route = urlsplit(self.path)
            result = self.server.app.route(self, self.command, route.path, route.query)
        except ApiError as error:
            status, result = error.status, {"error": str(error)}
        except ValueError:
            status, result = 400, {"error": "invalid request"}
        body = json.dumps(result, ensure_ascii=False).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    do_GET = do_POST = do_PUT = do_DELETE = handle_api


class Server(ThreadingHTTPServer):
    request_queue_size = 128


def serve(app, bind, port):
    with Server((bind, port), Handler) as server:
        server.app = app

        def shutdown(_number, _frame):
            threading.Thread(target=server.shutdown, daemon=True).start()

        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            if hasattr(signal, name):
                signal.signal(getattr(signal, name), shutdown)
        print(f"Listening on {bind}:{server.server_port}", flush=True)
        server.serve_forever(poll_interval=0.2)
