"""Bounded, direct HTTPS reads of reviewed official authority endpoints."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPSConnection, HTTPException
from ipaddress import ip_address
import socket
import time
from urllib.parse import urljoin, urlsplit

from .breach_adapters import sha256

MAX_BYTES = 5 * 1024 * 1024
PATHS = {
    ("ca", "csv"): (("www.oag.ca.gov", "/privacy/databreach/list-export"),),
    ("ca", "html"): (("www.oag.ca.gov", "/privacy/databreach/"), ("oag.ca.gov", "/ecrime/databreach/reports/")),
    ("ca", "pdf"): (("oag.ca.gov", "/system/files/"), ("www.oag.ca.gov", "/system/files/")),
    ("de", "json"): (("data.delaware.gov", "/resource/dir6-wx8v.json"),),
    ("de", "pdf"): (("attorneygeneral.delaware.gov", "/wp-content/uploads/"),),
    ("wa", "json"): (("data.wa.gov", "/resource/sb4j-ca4h.json"),),
    ("vt", "html"): (("ago.vermont.gov", "/categories/security-breach-notices"),),
}
MIME_TYPES = {
    "html": {"text/html"},
    "csv": {"text/csv", "application/csv"},
    "json": {"application/json"},
    "pdf": {"application/pdf", "application/octet-stream"},
}


class FetchError(Exception):
    def __init__(self, message, *, transient=False, retry_after=0):
        super().__init__(message)
        self.transient = transient
        self.retry_after = retry_after


@dataclass(frozen=True)
class Response:
    url: str
    media_type: str
    body: bytes
    digest: str
    etag: str | None = None
    last_modified: str | None = None
    retrieved_at: datetime | None = None


def validate_url(source, kind, url):
    try:
        parsed = urlsplit(url)
        if (parsed.scheme != "https" or parsed.port not in (None, 443)
                or parsed.username is not None or parsed.password is not None
                or parsed.fragment or "\\" in url or any(ch.isspace() for ch in url)):
            raise ValueError
    except ValueError as exc:
        raise FetchError("Rejected unsafe authority URL") from exc
    from urllib.parse import unquote

    path = unquote(parsed.path)
    if ("\\" in path or any(p in (".", "..") for p in path.split("/"))
            or not any(parsed.hostname == host and
                       (path.startswith(prefix) if prefix.endswith("/") else path == prefix)
                       for host, prefix in PATHS.get((source, kind), ()))):
        raise FetchError("Authority URL outside reviewed host or path")
    return parsed


def validate_replay_response(source, url, kind, response):
    validate_url(source, kind, url)
    validate_url(source, kind, response.url)
    if (response.media_type not in MIME_TYPES[kind] or not isinstance(response.body, bytes)
            or not 1 <= len(response.body) <= MAX_BYTES or sha256(response.body) != response.digest
            or (kind == "pdf" and not response.body.startswith(b"%PDF-"))):
        raise FetchError("Replay evidence failed media type, size or digest validation")
    return response


def _pinned_connection(address, timeout, source_address=None):
    results = socket.getaddrinfo(address[0], address[1], type=socket.SOCK_STREAM)
    if not results or any(not ip_address(row[4][0]).is_global for row in results):
        raise FetchError("Authority hostname resolved to a non-public IP address")
    deadline = time.monotonic() + timeout
    last_error = None
    for family, socktype, proto, _, address in results:
        sock = socket.socket(family, socktype, proto)
        try:
            sock.settimeout(max(0.1, deadline - time.monotonic()))
            sock.connect(address)
            return sock
        except OSError as exc:
            sock.close()
            last_error = exc
        if time.monotonic() >= deadline:
            break
    raise last_error or TimeoutError("Authority connection timed out")


def _retry_after(value):
    if value:
        try:
            return max(0, int(value))
        except ValueError:
            try:
                return max(0, int((parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()))
            except (ValueError, OverflowError, TypeError):
                pass
    return 0


class AuthorityFetcher:
    def __init__(self, source):
        self.source = source
        self.last_request = None
        self.pacing = 10 if source == "ca" else 1

    def __call__(self, url, kind):
        for _ in range(4):
            parsed = validate_url(self.source, kind, url)
            if self.last_request is not None:
                time.sleep(max(0, self.pacing - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            conn = HTTPSConnection(parsed.hostname, timeout=10)
            conn._create_connection = _pinned_connection
            try:
                deadline = time.monotonic() + 35
                conn.request("GET", parsed.path + ("?" + parsed.query if parsed.query else ""),
                             headers={"User-Agent": "SemperVigil breach intake DEV",
                                      "Accept-Encoding": "identity"})
                reply = conn.getresponse()
                if reply.status in (301, 302, 303, 307, 308):
                    new_url = reply.getheader("Location")
                    if not new_url:
                        raise FetchError("Authority redirect without Location")
                    url = urljoin(url, new_url)
                    continue
                if reply.status != 200:
                    raise FetchError(
                        f"Authority HTTP {reply.status}",
                        transient=reply.status in (408, 425, 429, 500, 502, 503, 504),
                        retry_after=_retry_after(reply.getheader("Retry-After")),
                    )
                mime = (reply.getheader("Content-Type") or "").split(";")[0].strip().lower()
                if mime not in MIME_TYPES[kind]:
                    raise FetchError(f"Unexpected media type for expected {kind}")
                if reply.getheader("Content-Encoding", "identity").lower() != "identity":
                    raise FetchError("Unexpected compressed authority response")
                body = bytearray()
                while True:
                    if time.monotonic() >= deadline:
                        raise FetchError("Authority response timed out", transient=True)
                    chunk = reply.read1(min(65536, MAX_BYTES + 1 - len(body)))
                    if not chunk:
                        break
                    body.extend(chunk)
                    if len(body) > MAX_BYTES:
                        raise FetchError("Authority response exceeds byte limit")
                if reply.length:
                    raise FetchError("Truncated authority response", transient=True)
                if not body or (kind == "pdf" and not body.startswith(b"%PDF-")):
                    raise FetchError(f"Unexpected content for expected {kind}")
                content = bytes(body)
                return Response(url, mime, content, sha256(content),
                                reply.getheader("ETag"), reply.getheader("Last-Modified"),
                                datetime.now(timezone.utc))
            except (OSError, HTTPException) as exc:
                raise FetchError("Authority HTTPS transport failed", transient=True) from exc
            finally:
                conn.close()
        raise FetchError("Authority redirect limit exceeded")
