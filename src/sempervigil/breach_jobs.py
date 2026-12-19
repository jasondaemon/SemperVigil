"""DEV-only recurring breach checks on the normal job queue."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import csv
import json
import os
import subprocess
import sys

from . import breach_adapters as adapters
from .breach_fetch import AuthorityFetcher, FetchError, validate_replay_response
from .storage import enqueue_job, is_job_canceled, requeue_job

JOB_TYPE = "breach_check"
DEFAULT_LIMIT = 6
MAX_ATTEMPTS = 3
MAX_RETAINED_PDF_BYTES = 128 * 1024 * 1024
CHECK_ERRORS = (FetchError, ValueError, csv.Error)
RETRY_BACKOFF = (300, 900)
SCHEDULE_LOCK = 81440231
PDF_BUDGET_LOCK = 81440232
SOURCE_LOCK = 81440240


def dev_enabled():
    return os.environ.get("SV_ENV") == "dev" and os.environ.get("SV_BREACH_INTAKE_DEV") == "1"


def enqueue_due(conn):
    if not dev_enabled():
        return []
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEDULE_LOCK,))
    results = []
    rows = conn.execute("""
        SELECT s.id FROM breach_sources s
        WHERE s.enabled AND s.id = ANY(%s) AND s.next_due_at <= now()
          AND NOT EXISTS (
            SELECT 1 FROM jobs j WHERE j.job_type = %s AND j.status IN ('queued', 'running')
            AND j.payload_json::jsonb->>'source_id' = s.id
          )
        ORDER BY s.next_due_at, s.id LIMIT 1
    """, (list(adapters.SOURCE_IDS), JOB_TYPE)).fetchall()
    for source_id, in rows:
        results.append(enqueue_job(conn, JOB_TYPE, {"source_id": source_id},
                                   max_attempts=MAX_ATTEMPTS, commit=False))
    conn.commit()
    return results


def _pdf_version():
    from importlib.metadata import PackageNotFoundError, version

    try:
        return "pypdf:" + version("pypdf") + ":embedded-text-v2"
    except PackageNotFoundError:
        return None


def _extract_pdf(body, extractor):
    if extractor is None:
        return {"extraction_status": "extract_failed", "page_count": None, "pages": []}
    try:
        result = subprocess.run(
            [sys.executable, "-m", "sempervigil.breach_pdf"], input=body,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=20, check=True,
            env={"PATH": os.defpath, "PYTHONPATH": os.path.dirname(os.path.dirname(__file__)),
                 "PYTHONDONTWRITEBYTECODE": "1"},
        )
        return json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        return {"extraction_status": "extract_failed", "page_count": None, "pages": []}


def _prior_extraction(conn, source, key, digest, extractor):
    if extractor is None:
        return None
    return conn.execute("""
        SELECT e.extraction_status FROM breach_extractions e
        JOIN breach_document_versions d ON d.id = e.document_id
        JOIN breach_notices n ON n.id = d.notice_id
        WHERE n.source_id = %s AND n.authority_record_key = %s AND d.content_sha256 = %s
          AND e.extractor_version = %s AND e.extraction_status <> 'extract_failed'
    """, (source, key, digest, extractor)).fetchone()


def _fetch_documents(conn, source, notice, fetch, extractor):
    documents = []
    errors = []
    if source == "ca":
        try:
            adapters.california_detail(notice, fetch)
        except CHECK_ERRORS as exc:
            errors.append(exc)
    for url in notice.document_urls:
        try:
            response = fetch(url, "pdf")
        except FetchError as exc:
            errors.append(exc)
            if exc.transient or exc.retry_after:
                break
            continue
        previous = _prior_extraction(conn, source, notice.key, response.digest, extractor)
        extraction = {"extraction_status": previous[0]} if previous else _extract_pdf(response.body, extractor)
        documents.append((url, response, extraction))
    return documents, errors


def _save_document(conn, notice_id, check_id, document, extractor):
    url, response, extraction = document
    known = conn.execute(
        "SELECT 1 FROM breach_document_objects WHERE content_sha256 = %s", (response.digest,)
    ).fetchone()
    if not known:
        retained = conn.execute(
            "SELECT coalesce(sum(octet_length(content)), 0) FROM breach_document_objects"
        ).fetchone()[0]
        if retained + len(response.body) > MAX_RETAINED_PDF_BYTES:
            return "retention_limit"
        conn.execute("INSERT INTO breach_document_objects VALUES (%s, %s)",
                     (response.digest, response.body))
    row = conn.execute("""
        INSERT INTO breach_document_versions
            (notice_id, check_id, role, url, response_url, content_sha256, media_type, byte_count, retrieved_at)
        VALUES (%s, %s, 'sample_notice', %s, %s, %s, %s, %s, COALESCE(%s::timestamptz, now()))
        ON CONFLICT (notice_id, role, content_sha256) DO NOTHING RETURNING id
    """, (notice_id, check_id, url, response.url, response.digest, response.media_type,
          len(response.body), response.retrieved_at)).fetchone()
    if row is None:
        row = conn.execute("""
            SELECT id FROM breach_document_versions WHERE notice_id = %s
                AND role = 'sample_notice' AND content_sha256 = %s
        """, (notice_id, response.digest)).fetchone()
    status = extraction["extraction_status"]
    if "pages" in extraction:
        pages = extraction["pages"]
        conn.execute("""
            INSERT INTO breach_extractions
                (document_id, check_id, extractor_version, extraction_status, page_count, pages, text_sha256)
            VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s)
            ON CONFLICT DO NOTHING
        """, (row[0], check_id, extractor or "pypdf:unavailable", status, extraction["page_count"], json.dumps(pages),
              adapters.version_hash(pages) if any(p["text"] for p in pages) else None))
    return status


def _save_notice(conn, source, check_id, notice, documents, errors, extractor, *, admit_event=False):
    existing = conn.execute("""
        SELECT id FROM breach_notices WHERE source_id = %s AND authority_record_key = %s
    """, (source, notice.key)).fetchone()
    row = conn.execute("""
        INSERT INTO breach_notices
            (source_id, authority_record_key, organization, organization_role, detail_url,
             reported_date, date_kind, facts, extraction_status)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, 'not_applicable')
        ON CONFLICT (source_id, authority_record_key) DO UPDATE SET
            organization = excluded.organization, organization_role = excluded.organization_role,
            detail_url = excluded.detail_url, reported_date = excluded.reported_date,
            date_kind = excluded.date_kind, facts = excluded.facts, last_seen_at = now()
        RETURNING id
    """, (source, notice.key, notice.organization, notice.organization_role, notice.detail_url,
          notice.reported_date, notice.date_kind, json.dumps(notice.facts))).fetchone()
    notice_id = row[0]
    statuses = [_save_document(conn, notice_id, check_id, doc, extractor) for doc in documents]
    if errors:
        statuses.append("fetch_failed")
    status = next((s for s in (
        "retention_limit", "fetch_failed", "extract_failed", "partial_text", "ocr_needed",
        "text_truncated", "unsupported", "text_ready",
    ) if s in statuses), "not_applicable")
    version = {
        "raw": notice.raw_fields, "facts": notice.facts, "detail_url": notice.detail_url,
        "document_urls": notice.document_urls, "parser_version": adapters.PARSER_VERSION,
        "documents": [{"url": doc[0], "response_url": doc[1].url, "sha256": doc[1].digest}
                      for doc in documents],
        "errors": [str(error)[:200] for error in errors],
    }
    version_sha = adapters.version_hash(version)
    observation = conn.execute("""
        INSERT INTO breach_observations
            (notice_id, check_id, source_locator, response_url, response_sha256, version_sha256,
             parser_version, raw_fields, facts, provenance)
        SELECT %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb
        WHERE %s IS DISTINCT FROM (
            SELECT version_sha256 FROM breach_observations WHERE notice_id = %s
            ORDER BY id DESC LIMIT 1
        ) RETURNING id
    """, (notice_id, check_id, notice.source_locator, notice.response_url, notice.response_sha256,
          version_sha, adapters.PARSER_VERSION, json.dumps(notice.raw_fields),
          json.dumps(notice.facts), json.dumps({
              **notice.provenance, "documents": version["documents"], "errors": version["errors"],
          }), version_sha, notice_id)).fetchone()
    conn.execute("UPDATE breach_notices SET extraction_status = %s WHERE id = %s", (status, notice_id))
    if admit_event and observation is not None:
        from .event_followup import admit_breach_observation

        admit_breach_observation(conn, observation[0], notice_id)
    return {"new": existing is None, "changed": existing is not None and observation is not None,
            "extraction_status": status}


def _retry_or_raise(conn, job, source, error, attempt):
    if isinstance(error, FetchError) and error.transient and attempt < MAX_ATTEMPTS:
        delay = min(max(RETRY_BACKOFF[attempt - 1], error.retry_after), 7 * 86400)
        due = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
        payload = {**job.payload, "breach_attempt": attempt + 1}
        if requeue_job(conn, job.id, payload, due):
            return {"source_id": source, "requeued": True, "attempt": attempt + 1,
                    "reason": "authority_transient_failure"}
    raise error


def _record_check(conn, job_id, source, attempt, status, summary):
    return conn.execute("""
        INSERT INTO breach_checks (source_id, job_id, attempt_no, status, summary)
        VALUES (%s, %s, %s, %s, %s::jsonb) RETURNING id
    """, (source, job_id, attempt, status, json.dumps(summary))).fetchone()[0]


def _advance_due(conn, source, success, retry_after=0):
    conn.execute("""
        UPDATE breach_sources SET
            next_due_at = now() + greatest(
                make_interval(days => (metadata->>'cadence_days')::int),
                make_interval(secs => %s)
            ),
            last_success_at = CASE WHEN %s THEN now() ELSE last_success_at END
        WHERE id = %s
    """, (min(retry_after, 7 * 86400), success, source))


def _check_locked(conn, job, source, limit, attempt, replay_fetch, replay_provenance):
    row = conn.execute("SELECT enabled FROM breach_sources WHERE id = %s", (source,)).fetchone()
    if not row or not row[0]:
        conn.commit()
        return {"source_id": source, "status": "disabled"}
    prior = conn.execute("""
        SELECT status, summary FROM breach_checks WHERE job_id = %s AND attempt_no = %s
    """, (job.id, attempt)).fetchone()
    conn.commit()
    if prior:
        if prior[1].get("transient") and replay_fetch is None:
            return _retry_or_raise(conn, job, source, FetchError(
                prior[1].get("error", "Authority document fetch failed"), transient=True,
                retry_after=prior[1].get("retry_after", 0)), attempt)
        if prior[0] == "failed":
            raise FetchError(prior[1]["error"])
        return prior[1]
    transport = "operator_replay" if replay_fetch is not None else "https"
    receipt = {"transport": transport}
    if replay_fetch is not None and replay_provenance is not None:
        receipt["capture"] = replay_provenance
    if replay_fetch is None:
        fetch = AuthorityFetcher(source)
    else:
        def fetch(url, kind):
            from .breach_fetch import validate_url

            validate_url(source, kind, url)
            return validate_replay_response(source, url, kind, replay_fetch(url, kind))

    try:
        notices = adapters.collect(source, fetch, limit)
    except CHECK_ERRORS as exc:
        error = FetchError(
            str(exc)[:200] if isinstance(exc, (FetchError, adapters.SourceFormatError)) else
            "Authority response could not be parsed",
            transient=replay_fetch is None and isinstance(exc, FetchError) and exc.transient,
            retry_after=exc.retry_after if isinstance(exc, FetchError) else 0,
        )
        _record_check(conn, job.id, source, attempt, "failed",
                      {"error": str(error), "transient": error.transient, "retry_after": error.retry_after,
                       "source_id": source, **receipt})
        if replay_fetch is None:
            _advance_due(conn, source, False, error.retry_after)
        conn.commit()
        return _retry_or_raise(conn, job, source, error, attempt)
    extractor = _pdf_version()
    acquisitions = []
    for notice in notices:
        documents, errors = _fetch_documents(conn, source, notice, fetch, extractor)
        conn.commit()
        acquisitions.append((notice, documents, errors))
        # Stop requesting this authority after a transient failure or explicit backoff.
        if any(isinstance(e, FetchError) and (e.transient or e.retry_after) for e in errors):
            break
    if replay_fetch is None and is_job_canceled(conn, job.id):
        conn.commit()
        return {"source_id": source, "status": "canceled"}
    errors = [e for _, _, errors in acquisitions for e in errors]
    transient = [e for e in errors if replay_fetch is None and isinstance(e, FetchError) and e.transient]
    retry_after = max((e.retry_after for e in errors if isinstance(e, FetchError)), default=0)
    for notice in notices[len(acquisitions):]:
        acquisitions.append((notice, [], [FetchError("Document requests deferred after authority failure")]))
    if any(documents for _, documents, _ in acquisitions):
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (PDF_BUDGET_LOCK,))
    # Allocate the check id before writing evidence while keeping the entire unit atomic.
    check_id = conn.execute("SELECT nextval(pg_get_serial_sequence('breach_checks', 'id'))").fetchone()[0]
    from .event_followup import enabled as followup_enabled

    admit_event = replay_fetch is None and followup_enabled()
    stats = [_save_notice(conn, source, check_id, notice, documents, failures, extractor, admit_event=admit_event)
             for notice, documents, failures in acquisitions]
    counts = {}
    for item in stats:
        status = item["extraction_status"]
        counts[status] = counts.get(status, 0) + 1
    degraded = bool(errors or {"extract_failed", "retention_limit"} & counts.keys())
    summary = {"source_id": source, "rows": len(stats), "new": sum(i["new"] for i in stats),
               "changed": sum(i["changed"] for i in stats), "extraction_counts": counts,
               "transient": bool(transient), "retry_after": retry_after,
               "window": "recent_overlap", "limit": limit, **receipt}
    conn.execute("""
        INSERT INTO breach_checks (id, source_id, job_id, attempt_no, status, summary)
        OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s, %s, %s::jsonb)
    """, (check_id, source, job.id, attempt, "degraded" if degraded else "succeeded",
          json.dumps(summary)))
    if replay_fetch is None:
        _advance_due(conn, source, not degraded, retry_after)
        from .breach_summary import enqueue_source

        enqueue_source(conn, source)
    conn.commit()
    if replay_fetch is None and (summary["new"] or summary["changed"]):
        from .breach_reports import enabled as reports_enabled

        if reports_enabled():
            from .storage import mark_build_dirty

            mark_build_dirty(conn, reason="breach_reports_changed")
    if transient:
        return _retry_or_raise(conn, job, source, transient[0], attempt)
    return summary


def run_check(conn, job, *, replay_fetch=None, replay_provenance=None):
    if not dev_enabled():
        raise ValueError("Breach intake requires explicit DEV activation")
    payload = job.payload or {}
    source = payload.get("source_id")
    limit = payload.get("limit", DEFAULT_LIMIT)
    attempt = payload.get("breach_attempt", 1)
    if source not in adapters.SOURCE_IDS:
        raise ValueError("Unknown or unsupported breach source")
    if type(limit) is not int or not 1 <= limit <= DEFAULT_LIMIT:
        raise ValueError("Breach check limit outside DEV bounds")
    if type(attempt) is not int or not 1 <= attempt <= MAX_ATTEMPTS:
        raise ValueError("Breach check attempt outside DEV bounds")
    key = SOURCE_LOCK + adapters.SOURCE_IDS.index(source)
    locked = conn.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0]
    conn.commit()
    if not locked:
        return {"source_id": source, "status": "source_busy"}
    try:
        return _check_locked(conn, job, source, limit, attempt, replay_fetch, replay_provenance)
    finally:
        conn.rollback()
        conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
        conn.commit()
