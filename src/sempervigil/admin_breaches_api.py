"""Private read-only API for the DEV breach intake workspace."""

from collections.abc import Callable
from contextlib import closing
from datetime import date
from typing import Annotated
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from . import event_attention

from .admin_oidc import PRIVATE_HEADERS

SOURCE_FIELDS = (
    "id", "source_id", "jurisdiction", "authority", "name", "method", "availability", "enabled",
    "next_due_at", "last_success_at", "notice_count", "document_count", "ocr_needed_count",
    "extraction_counts", "availability_note", "cadence_days", "adapter_version", "evidence_date", "notes",
)
CHECK_FIELDS = (
    "id", "status", "started_at", "finished_at", "rows_seen", "new_count", "changed_count",
    "http_status", "error", "error_category", "summary", "job_id", "attempt_no",
)
NOTICE_FIELDS = (
    "id", "source_id", "title", "organization", "organization_role", "authority_record_key",
    "breach_dates", "reported_date", "date_kind", "extraction_status", "first_seen_at", "last_seen_at",
)
OBSERVATION_FIELDS = (
    "id", "observed_at", "check_id", "source_locator", "locator", "parser_version",
    "response_sha256", "version_sha256", "raw_fields", "facts", "provenance",
)
DOCUMENT_FIELDS = (
    "id", "document_id", "role", "content_sha256", "extraction_status", "page_count",
    "retrieved_at", "byte_count", "media_type", "extractor_version", "notice_id", "check_id",
    "ocr_needed", "text_sha256", "imported_at", "transport",
)
BREACH_HEADERS = {**PRIVATE_HEADERS, "X-Content-Type-Options": "nosniff"}
MAX_DETAIL_ITEMS = 25
MAX_TEXT = 4000

RecordId = Annotated[int, Path(ge=1, le=2**63 - 1)]
PageLimit = Annotated[int, Query(ge=1, le=100)]
PageOffset = Annotated[int, Query(ge=0, le=100_000)]


class AdvanceEventRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    observation_id: int = Field(gt=0, le=2**63 - 1, strict=True)
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]


def _bounded(value, depth=0):
    if isinstance(value, str):
        return value[:512]
    if depth < 3 and isinstance(value, dict):
        return {str(key)[:80]: _bounded(value[key], depth + 1) for key in list(value)[:12]}
    if depth < 3 and isinstance(value, (list, tuple)):
        return [_bounded(item, depth + 1) for item in value[:12]]
    if isinstance(value, (dict, list, tuple, bytes, memoryview)):
        return None
    return value


def _fields(row, fields):
    return {key: _bounded(row[key]) for key in fields if key in row}


def _https_reference(value):
    if not isinstance(value, str) or len(value) > 2048 or any(
        character.isspace() or ord(character) < 32 or character == "\\" for character in value
    ):
        return None
    try:
        parsed = urlsplit(value)
        if parsed.scheme == "https" and parsed.hostname and parsed.username is None and parsed.password is None:
            return value
    except ValueError:
        pass
    return None


def _source(row):
    check = row.get("last_check")
    return {
        **_fields(row, SOURCE_FIELDS),
        "url": _https_reference(row.get("url")),
        "last_check": _fields(check, CHECK_FIELDS) if isinstance(check, dict) else _bounded(check),
        "evidence": [
            {"label": _bounded(item.get("label")), "url": url}
            for item in (row.get("evidence") or [])[:8]
            if (url := _https_reference(item.get("url"))) is not None
        ],
    }


def _notice(row):
    return {**_fields(row, NOTICE_FIELDS), "detail_url": _https_reference(row.get("detail_url"))}


def _document(row):
    return {
        **_fields(row, DOCUMENT_FIELDS),
        "url": _https_reference(row.get("url")),
        "response_url": _https_reference(row.get("response_url")),
    }


def _excerpt(value):
    return value[:MAX_TEXT] if isinstance(value, str) else ""


def router(authorize: Callable, connect: Callable) -> APIRouter:
    api = APIRouter(prefix="/api/v1/admin-workspace/breaches", dependencies=[Depends(authorize)])

    @api.get("/sources")
    def sources(response: Response, limit: PageLimit = 25, offset: PageOffset = 0):
        from . import breach_store

        response.headers.update(BREACH_HEADERS)
        with closing(connect()) as conn:
            result = breach_store.list_sources(conn)
        return {"items": [_source(row) for row in result["items"][offset:offset + limit]], "total": result["total"]}

    @api.get("/notices")
    def notices(
        response: Response,
        source: Annotated[str, Query(max_length=160)] = "",
        q: Annotated[str, Query(max_length=160)] = "",
        date_from: date | None = None,
        date_to: date | None = None,
        breach_from: date | None = None,
        breach_to: date | None = None,
        extraction_status: Annotated[str, Query(max_length=80)] = "",
        limit: PageLimit = 25,
        offset: PageOffset = 0,
    ):
        from . import breach_store

        if date_from and date_to and date_from > date_to:
            raise HTTPException(422, "Start date must precede or equal end date", headers=BREACH_HEADERS)
        if breach_from and breach_to and breach_from > breach_to:
            raise HTTPException(422, "Breach start must precede or equal breach end", headers=BREACH_HEADERS)
        response.headers.update(BREACH_HEADERS)
        with closing(connect()) as conn:
            result = breach_store.list_notices(
                conn, source=source, q=q, date_from=date_from.isoformat() if date_from else "",
                date_to=date_to.isoformat() if date_to else "",
                breach_from=breach_from.isoformat() if breach_from else "",
                breach_to=breach_to.isoformat() if breach_to else "", extraction_status=extraction_status,
                limit=limit, offset=offset,
            )
        return {"items": [_notice(row) for row in result["items"]], "total": result["total"]}

    @api.get("/notices/{notice_id}")
    def notice(response: Response, notice_id: RecordId):
        from . import breach_store, breach_summary
        from .services.inference_config import get_current

        response.headers.update(BREACH_HEADERS)
        with closing(connect()) as conn:
            row = breach_store.get_notice(conn, notice_id)
            event_review = None
            if row is not None and event_attention.enabled() and event_attention.breach_advance_enabled(conn):
                event_review = event_attention.breach_review_status(conn, notice_id)
            summary = None
            if row is not None and breach_summary.enabled():
                revision = get_current(conn, breach_summary.STAGE)["revision_id"]
                summary = breach_summary.read(conn, notice_id, revision)
        if row is None:
            raise HTTPException(404, "Notice not found", headers=BREACH_HEADERS)
        observations = row.get("observations") or []
        documents = row.get("documents") or []
        return {
            **_notice(row),
            **({"breach_summary": summary} if summary is not None else {}),
            **({"event_review": event_review} if event_review is not None else {}),
            "facts": _bounded(row.get("facts")),
            "observations": [
                {**_fields(item, OBSERVATION_FIELDS), "response_url": _https_reference(item.get("response_url"))}
                for item in observations[:MAX_DETAIL_ITEMS]
            ],
            "observation_total": row.get("observation_total", len(observations)),
            "documents": [{**_document(item), "text_preview": _excerpt(item.get("text_preview"))}
                          for item in documents[:MAX_DETAIL_ITEMS]],
            "document_total": row.get("document_total", len(documents)),
        }

    @api.post("/notices/{notice_id}/event-request")
    def request_event(notice_id: RecordId, payload: AdvanceEventRequest, response: Response,
                      actor=Depends(authorize)):
        response.headers.update(BREACH_HEADERS)
        subject = getattr(actor, "subject", None)
        if not isinstance(subject, str) or not 1 <= len(subject) <= 200:
            raise HTTPException(403, "An authenticated editor is required", headers=BREACH_HEADERS)
        with closing(connect()) as conn:
            try:
                with conn.transaction():
                    if not event_attention.enabled() or not event_attention.breach_advance_enabled(conn):
                        raise HTTPException(404, "Event requests are unavailable", headers=BREACH_HEADERS)
                    return event_attention.advance_breach(
                        conn, notice_id, payload.observation_id, subject, payload.reason,
                    )
            except LookupError as exc:
                raise HTTPException(404, str(exc), headers=BREACH_HEADERS) from None
            except ValueError as exc:
                raise HTTPException(409, str(exc), headers=BREACH_HEADERS) from None

    @api.get("/documents/{document_id}")
    def document(
        response: Response,
        document_id: RecordId,
        page_offset: Annotated[int, Query(ge=0, le=100_000)] = 0,
        page_limit: Annotated[int, Query(ge=1, le=5)] = 5,
    ):
        from . import breach_store

        response.headers.update(BREACH_HEADERS)
        with closing(connect()) as conn:
            row = breach_store.get_document(conn, document_id)
        if row is None:
            raise HTTPException(404, "Document not found", headers=BREACH_HEADERS)
        preview = row.get("text_preview")
        pages = row.get("pages") or []
        return {
            **_document(row),
            "text_preview": _excerpt(preview),
            "text_preview_truncated": isinstance(preview, str) and len(preview) > MAX_TEXT,
            "pages_total": len(pages),
            "pages": [
                {
                    "page": _bounded(item.get("page", item.get("page_number"))),
                    "text": _excerpt(item.get("text")),
                    "has_embedded_text": item.get("has_embedded_text"),
                    "ocr_status": item.get("ocr_status"),
                    "text_truncated": item.get("text_truncated"),
                    "truncated": isinstance(item.get("text"), str) and len(item["text"]) > MAX_TEXT,
                }
                for item in pages[page_offset:page_offset + page_limit]
            ],
        }

    @api.get("/documents/{document_id}/pdf")
    def download_pdf(document_id: RecordId):
        from . import breach_store

        with closing(connect()) as conn:
            try:
                pdf = breach_store.get_document_pdf(conn, document_id)
            except ValueError:
                raise HTTPException(409, "Retained PDF failed integrity verification", headers=BREACH_HEADERS) from None
        if pdf is None:
            raise HTTPException(404, "Retained PDF not found", headers=BREACH_HEADERS)
        return Response(
            pdf,
            media_type="application/pdf",
            headers={
                **BREACH_HEADERS,
                "Content-Disposition": f'attachment; filename="breach-notice-{document_id}.pdf"',
                "Cross-Origin-Resource-Policy": "same-origin",
            },
        )

    return api
