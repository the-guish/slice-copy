import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer


class HttpApiMock:
    def __init__(self, secret_token: str, port: int):
        self.secret_token = secret_token
        self.port = port
        self.data: dict = {}
        self._server = HTTPServer(("localhost", port), self._make_handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def _make_handler(self):
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def _check_auth(self):
                token = self.headers.get("Authorization", "")
                return token == f"Bearer {mock.secret_token}"

            def _parse_path(self):
                parts = self.path.strip("/").split("/")
                if len(parts) != 2:
                    return None, None
                return parts[0], parts[1]

            def do_POST(self):
                if not self._check_auth():
                    self.send_response(401)
                    self.end_headers()
                    return

                endpoint, key = self._parse_path()
                if endpoint is None:
                    self.send_response(400)
                    self.end_headers()
                    return

                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length)) if length else {}

                mock.data.setdefault(endpoint, {})[key] = body
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())

            def do_GET(self):
                if not self._check_auth():
                    self.send_response(401)
                    self.end_headers()
                    return

                parts = self.path.strip("/").split("/")

                if len(parts) == 1:
                    records = list(mock.data.get(parts[0], {}).values())
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps(records).encode())
                    return

                endpoint, key = self._parse_path()
                if endpoint is None:
                    self.send_response(400)
                    self.end_headers()
                    return

                value = mock.data.get(endpoint, {}).get(key)
                if value is None:
                    self.send_response(404)
                    self.end_headers()
                    return

                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(value).encode())

            def log_message(self, *args):
                pass  # suppress server logs during tests

        return Handler

    def stop(self):
        self._server.shutdown()
