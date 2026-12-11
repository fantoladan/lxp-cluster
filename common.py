import hmac
import json
import os
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


class APIError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def secret(name):
    value = os.environ.get(name, "")
    if len(value) < 16 or not value.isascii():
        raise SystemExit(f"{name} must contain at least 16 ASCII characters")
    return value


def integer(value, name, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise APIError(400, f"{name} must be an integer in {minimum}..{maximum}")
    return value


def read_json(path):
    with open(path, encoding="utf-8-sig") as file:
        return json.load(file)


def call(base, path, *, method="GET", body=None, token=None, timeout=1.5):
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = Request(base + path, data=data, method=method, headers=headers)
    try:
        with build_opener(ProxyHandler({})).open(request, timeout=timeout) as response:
            return json.load(response)
    except HTTPError as exc:
        raise APIError(exc.code, f"upstream HTTP {exc.code}") from exc
    except (URLError, OSError, ValueError) as exc:
        raise APIError(503, "upstream unavailable") from exc


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(8)

    def do_GET(self):
        self.dispatch()

    def do_POST(self):
        self.dispatch()

    def do_PUT(self):
        self.dispatch()

    def do_DELETE(self):
        self.dispatch()

    def require(self, token):
        actual = self.headers.get("Authorization", "").encode()
        if not hmac.compare_digest(actual, f"Bearer {token}".encode()):
            raise APIError(401, "authorization required")

    def body(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16384:
                raise ValueError
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict):
                raise ValueError
            return data
        except (ValueError, OSError) as exc:
            raise APIError(400, "expected a JSON object up to 16 KiB") from exc

    def dispatch(self):
        try:
            status, data = self.route()
        except APIError as exc:
            status, data = exc.status, {"error": str(exc)}
        except Exception:
            traceback.print_exc()
            status, data = 500, {"error": "internal error"}
        try:
            payload = json.dumps(data, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except OSError:
            pass

    def log_message(self, format, *args):
        pass


def serve(handler, host, port, shutdown=None):
    with ThreadingHTTPServer((host, port), handler) as server:
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            if shutdown:
                shutdown()
