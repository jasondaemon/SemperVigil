"""DEV-only private read API for the Breaches MCP consumer."""

from contextlib import contextmanager
from datetime import date
from hashlib import sha256
import hmac
from importlib import import_module
import os
import re
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from psycopg.rows import tuple_row

from .investigation import postgres_reader

PREFIX = "/v1/breaches"
TOKEN_PATTERN = r"[A-Za-z0-9._~+/-]{32,256}={0,2}"
MAX_RESPONSE_BYTES = 262144
MAX_ID = 2**63 - 1
PAGE_SHA_PATTERN = r"^(?:[a-f0-9]{64})?$"
OTHER_TOKEN_NAMES = (
    "SV_RESEARCH_MCP_TOKEN", "SV_RESEARCH_REVIEWER_TOKEN",
    "SV_ANALYST_SERVICE_AGENT_TOKEN", "SV_ADMIN_TOKEN",
)
SOURCE_FIELDS = (
    "id", "source_id", "jurisdiction", "authority", "name", "method", "availability",
    "url", "enabled", "next_due_at", "last_success_at", "notice_count", "adapter_version", "cadence_days",
    "document_count", "ocr_needed_count", "extraction_counts",
)
NOTICE_FIELDS = (
    "id", "source_id", "title", "organization", "organization_role", "authority_record_key",
    "detail_url", "reported_date", "date_kind", "extraction_status",
    "first_seen_at", "last_seen_at",
)
OBSERVATION_FIELDS = (
    "id", "check_id", "raw_fields", "source_locator", "response_url", "response_sha256",
    "parser_version", "observed_at", "version_sha256",
)
DOCUMENT_FIELDS = (
    "id", "notice_id", "role", "content_sha256", "page_count", "ocr_needed",
    "extraction_status", "retrieved_at", "media_type", "byte_count",
    "extractor_version", "text_sha256", "response_url", "check_id", "imported_at", "transport",
)


def _https_reference(url):
    if not isinstance(url, str) or len(url) > 2048 or re.search(r"[\x00-\x20\x7f\\]", url):
        return None
    try:
        parts = urlsplit(url)
        if (parts.scheme == "https" and parts.hostname and "." in parts.hostname
                and not parts.username and parts.password is None and parts.port in (None, 443)):
            return url
    except ValueError:
        pass
    return None


def _project(row, fields):
    result = {key: row[key] for key in fields if key in row}
    for key in ("url", "detail_url", "response_url"):
        if key in result:
            result[key] = _https_reference(result[key])
    return result


def _source(row):
    check = row.get("last_check")
    return {
        **_project(row, SOURCE_FIELDS),
        "last_check": _project(check, ("id", "finished_at", "status", "summary")) if check else None,
        "evidence": [_project(link, ("label", "url")) for link in row.get("evidence", ())],
    }


def _facts(row):
    return [_project(fact, ("field", "value", "raw", "locator", "scope"))
            for fact in row.get("facts", ())]


def _observation(row):
    provenance = row.get("provenance") or {}
    pins = {key: _project(provenance[key], ("url", "sha256", "row"))
            for key in ("csv", "detail") if key in provenance}
    if "identity" in provenance:
        pins["identity"] = provenance["identity"]
    return {**_project(row, OBSERVATION_FIELDS), "facts": _facts(row), "provenance": pins}


def _document(row):
    return {**_project(row, DOCUMENT_FIELDS), "authority_url": _https_reference(row.get("url"))}


def _envelope(result, project):
    return {"items": [project(row) for row in result["items"]], "total": result["total"],
            "untrusted_evidence": True}


def _day(value):
    if not value:
        return value
    try:
        if date.fromisoformat(value).isoformat() == value:
            return value
    except ValueError:
        pass
    raise HTTPException(422, "invalid_date")


class BoundedResponse(JSONResponse):
    def render(self, content):
        payload = super().render(content)
        if len(payload) > MAX_RESPONSE_BYTES:
            raise HTTPException(413, "breach_response_too_large", headers={"Cache-Control": "no-store"})
        return payload


@contextmanager
def read_session(dsn):
    with postgres_reader(dsn) as conn:
        # Breach store read projections use positional single-column rows.
        conn.row_factory = tuple_row
        yield conn


def router(session) -> APIRouter:
    """Mount on the existing Admin app with a server-owned read-only session factory."""
    def authorize(request: Request, response: Response) -> None:
        token = os.getenv("SV_BREACH_MCP_TOKEN", "")
        headers = {"Cache-Control": "no-store"}
        if (os.getenv("SV_ENV") != "dev" or os.getenv("SV_BREACH_MCP_ENABLED") != "1"
                or not re.fullmatch(TOKEN_PATTERN, token)
                or any(token == os.getenv(name) for name in OTHER_TOKEN_NAMES)):
            raise HTTPException(404, "breach_mcp_unavailable", headers=headers)
        values = request.headers.getlist("authorization")
        if len(values) != 1 or not hmac.compare_digest(values[0].encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "unauthorized", headers={**headers, "WWW-Authenticate": "Bearer"})
        response.headers.update(headers)

    def read(method, *args, **kwargs):
        try:
            # The breach intake slice supplies this store. Loading it only on an
            # authorized read keeps an unconfigured app inert during integration.
            store = import_module(".breach_store", __package__)
            with session() as conn:
                return getattr(store, method)(conn, *args, **kwargs)
        except Exception:
            raise HTTPException(503, "breach_backend_unavailable",
                                headers={"Cache-Control": "no-store"}) from None

    api = APIRouter(prefix=PREFIX, dependencies=[Depends(authorize)],
                    default_response_class=BoundedResponse, include_in_schema=False)

    @api.get("/sources")
    def sources():
        return _envelope(read("list_sources"), _source)

    @api.get("/notices")
    def notices(source: str = Query("", max_length=128), q: str = Query("", max_length=200),
                date_from: str = Query("", max_length=10), date_to: str = Query("", max_length=10),
                extraction_status: str = Query("", max_length=64),
                limit: int = Query(25, ge=1, le=50), offset: int = Query(0, ge=0, le=10000)):
        start, end = _day(date_from), _day(date_to)
        if start and end and start > end:
            raise HTTPException(422, "invalid_date_range")
        if any("\x00" in value for value in (source, q, extraction_status)):
            raise HTTPException(422, "invalid_filter")
        result = read("list_notices", source=source, q=q, date_from=start, date_to=end,
                      extraction_status=extraction_status, limit=limit, offset=offset)
        return _envelope(result, lambda row: _project(row, NOTICE_FIELDS))

    @api.get("/notices/{notice_id}")
    def notice(notice_id: int = Path(ge=1, le=MAX_ID)):
        row = read("get_notice", notice_id)
        if row is None:
            raise HTTPException(404, "breach_notice_not_found")
        return {
            **_project(row, NOTICE_FIELDS),
            "facts": _facts(row),
            "observations": [_observation(obs) for obs in row.get("observations", ())],
            "documents": [_document(doc) for doc in row.get("documents", ())],
            "untrusted_evidence": True,
        }

    @api.get("/documents/{document_id}")
    def document(document_id: int = Path(ge=1, le=MAX_ID), page: int = Query(1, ge=1, le=10000),
                 char_offset: int = Query(0, ge=0, le=4000000),
                 max_chars: int = Query(2048, ge=1, le=8192),
                 expected_page_sha256: str = Query("", pattern=PAGE_SHA_PATTERN)):
        if char_offset and not expected_page_sha256:
            raise HTTPException(422, "page_version_required")
        row = read("get_document", document_id)
        if row is None:
            raise HTTPException(404, "breach_document_not_found")
        result = {**_document(row), "page": page, "untrusted_evidence": True}
        pages = row.get("pages") or []
        entry = next((entry for entry in pages if entry["page"] == page), None)
        text = entry["text"] if entry else None
        if text is None:
            if expected_page_sha256:
                raise HTTPException(409, "page_version_changed")
            return {**result, "text": None, "next_char_offset": None}
        digest = sha256(text.encode()).hexdigest()
        if expected_page_sha256 and not hmac.compare_digest(expected_page_sha256, digest):
            raise HTTPException(409, "page_version_changed")
        if char_offset > len(text):
            raise HTTPException(422, "invalid_char_offset")
        end = min(len(text), char_offset + max_chars)
        return {**result, "text": text[char_offset:end], "page_sha256": digest,
                **_project(entry, ("has_embedded_text", "text_truncated")),
                "char_offset": char_offset, "next_char_offset": end if end < len(text) else None}

    return api
