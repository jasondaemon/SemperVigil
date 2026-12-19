"""Private TLS bridge for CyberNews episode automation."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import re
import ssl

JOB = r"/api/v1/jobs/[a-f0-9]{32}"
GET = re.compile(rf"(?:/api/v1/(?:ready|capabilities|voices)|{JOB}(?:/dialogue|/artifacts/[a-f0-9]{{32}}(?:/mp3)?)?)")
POST = re.compile(rf"(?:/api/v1/jobs|{JOB}/resume)")


class Gateway(BaseHTTPRequestHandler):
    def serve_request(self):
        paths = GET if self.command == "GET" else POST
        if not paths.fullmatch(self.path):
            self.send_error(404)
            return
        if self.path != "/api/v1/ready" and not self.headers.get("Authorization", "").startswith("Bearer "):
            self.send_error(401)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_error(400)
            return
        if self.headers.get("Transfer-Encoding") or not 0 <= size <= 65536:
            self.send_error(413)
            return
        body = self.rfile.read(size) if size else None
        if self.command == "POST" and self.path == "/api/v1/jobs":
            import json
            try:
                if json.loads(body or b"{}").get("action") != "episode":
                    self.send_error(403)
                    return
            except (ValueError, AttributeError):
                self.send_error(400)
                return
        headers = {
            key: self.headers[key]
            for key in ("Authorization", "Content-Type", "Idempotency-Key")
            if key in self.headers
        }
        upstream = HTTPConnection(os.environ["ANVIL_LAN_HOST"], 23786, timeout=25)
        started = False
        try:
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
            self.send_response(response.status)
            for key in ("Content-Type", "Content-Length"):
                if value := response.getheader(key):
                    self.send_header(key, value)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            started = True
            while data := response.read(65536):
                self.wfile.write(data)
        except OSError:
            if not started:
                self.send_error(502)
        finally:
            upstream.close()

    do_GET = serve_request
    do_POST = serve_request


server = ThreadingHTTPServer(("", 8443), Gateway)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.minimum_version = ssl.TLSVersion.TLSv1_2
tls.load_cert_chain("/tls/tls.crt", "/tls/tls.key")
server.socket = tls.wrap_socket(server.socket, server_side=True)
server.serve_forever()
