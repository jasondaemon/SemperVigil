"""Private, source-specific breach evidence and read projections."""
from __future__ import annotations

from datetime import date
from importlib.resources import files
import json

SCHEMA = """
CREATE TABLE breach_sources (
    id text PRIMARY KEY,
    enabled boolean NOT NULL DEFAULT false,
    next_due_at timestamptz NOT NULL DEFAULT now(),
    last_success_at timestamptz,
    metadata jsonb NOT NULL
);
CREATE TABLE breach_checks (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id text NOT NULL REFERENCES breach_sources(id),
    job_id text NOT NULL,
    attempt_no integer NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL,
    summary jsonb NOT NULL,
    UNIQUE (job_id, attempt_no)
);
CREATE INDEX breach_checks_source_idx ON breach_checks(source_id, id DESC);
CREATE TABLE breach_notices (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id text NOT NULL REFERENCES breach_sources(id),
    authority_record_key text NOT NULL,
    organization text NOT NULL,
    organization_role text NOT NULL,
    title text GENERATED ALWAYS AS (organization) STORED,
    detail_url text NOT NULL,
    reported_date date,
    date_kind text NOT NULL,
    facts jsonb NOT NULL,
    extraction_status text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_id, authority_record_key)
);
CREATE INDEX breach_notice_date_idx ON breach_notices(reported_date DESC NULLS LAST, id DESC);
CREATE TABLE breach_observations (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    notice_id bigint NOT NULL REFERENCES breach_notices(id),
    check_id bigint NOT NULL REFERENCES breach_checks(id) DEFERRABLE INITIALLY DEFERRED,
    observed_at timestamptz NOT NULL DEFAULT now(),
    source_locator text NOT NULL,
    response_url text NOT NULL,
    response_sha256 text NOT NULL,
    version_sha256 text NOT NULL,
    parser_version text NOT NULL,
    raw_fields jsonb NOT NULL,
    facts jsonb NOT NULL,
    provenance jsonb NOT NULL
);
CREATE INDEX breach_observations_notice_idx ON breach_observations(notice_id, id DESC);
CREATE TABLE breach_document_objects (
    content_sha256 text PRIMARY KEY CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    content bytea NOT NULL CHECK (octet_length(content) BETWEEN 1 AND 5242880)
);
CREATE TABLE breach_document_versions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    notice_id bigint NOT NULL REFERENCES breach_notices(id),
    check_id bigint NOT NULL REFERENCES breach_checks(id) DEFERRABLE INITIALLY DEFERRED,
    role text NOT NULL,
    url text NOT NULL,
    response_url text NOT NULL,
    content_sha256 text NOT NULL REFERENCES breach_document_objects(content_sha256),
    media_type text NOT NULL,
    byte_count integer NOT NULL,
    retrieved_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (notice_id, role, content_sha256)
);
CREATE TABLE breach_extractions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id bigint NOT NULL REFERENCES breach_document_versions(id),
    check_id bigint NOT NULL REFERENCES breach_checks(id) DEFERRABLE INITIALLY DEFERRED,
    extractor_version text NOT NULL,
    extraction_status text NOT NULL,
    page_count integer,
    pages jsonb NOT NULL,
    text_sha256 text,
    extracted_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (document_id, check_id)
);
CREATE UNIQUE INDEX breach_extractions_success_idx ON breach_extractions(document_id, extractor_version)
    WHERE extraction_status <> 'extract_failed';
CREATE INDEX breach_extractions_recent_idx ON breach_extractions(document_id, id DESC);
CREATE FUNCTION refuse_breach_evidence_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = TG_TABLE_NAME || ' is append-only';
END $$;
CREATE TRIGGER breach_checks_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON breach_checks
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_breach_evidence_mutation();
CREATE TRIGGER breach_observations_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON breach_observations
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_breach_evidence_mutation();
CREATE TRIGGER breach_objects_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON breach_document_objects
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_breach_evidence_mutation();
CREATE TRIGGER breach_versions_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON breach_document_versions
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_breach_evidence_mutation();
CREATE TRIGGER breach_extractions_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON breach_extractions
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_breach_evidence_mutation();
"""


def seed_sources(conn):
    inventory = json.loads(files("sempervigil").joinpath("data/breach_sources.json").read_text())
    for row in inventory:
        row["method"], row["authority"], row["cadence_days"] = {
            "ca": ("csv_html_pdf", "California Department of Justice", 1),
            "de": ("socrata_api", "Delaware Department of Justice", 1),
            "wa": ("socrata_api", "Washington Attorney General", 1),
            "vt": ("html_summary", "Vermont Attorney General", 7),
        }.get(row["id"], ("unsupported", row["authority"], None))
        conn.execute(
            "INSERT INTO breach_sources (id, metadata) VALUES (%s, %s::jsonb) ON CONFLICT DO NOTHING",
            (row["id"], json.dumps(row)),
        )


def list_sources(conn):
    rows = conn.execute("""
        SELECT s.metadata || jsonb_build_object(
            'id', s.id, 'source_id', s.id, 'enabled', s.enabled,
            'next_due_at', CASE WHEN s.enabled THEN s.next_due_at END,
            'last_success_at', s.last_success_at, 'last_check', latest.check_info,
            'notice_count', (SELECT count(*) FROM breach_notices n WHERE n.source_id = s.id),
            'document_count', coalesce(stats.document_count, 0),
            'ocr_needed_count', coalesce(stats.ocr_needed_count, 0),
            'extraction_counts', coalesce(stats.extraction_counts, '{}'::jsonb),
            'adapter_version', CASE WHEN s.metadata->>'method' <> 'unsupported' THEN '1' END
        )
        FROM breach_sources s
        LEFT JOIN LATERAL (
            SELECT to_jsonb(c) AS check_info FROM breach_checks c
            WHERE c.source_id = s.id ORDER BY id DESC LIMIT 1
        ) latest ON true
        LEFT JOIN LATERAL (
            SELECT sum(t.total) AS document_count,
                   sum(t.total) FILTER (WHERE t.status IN ('partial_text', 'ocr_needed')) AS ocr_needed_count,
                   jsonb_object_agg(t.status, t.total) AS extraction_counts
            FROM (
                SELECT coalesce(e.extraction_status, 'pending') AS status, count(*) AS total
                FROM breach_notices n
                JOIN breach_document_versions d ON d.notice_id = n.id
                LEFT JOIN LATERAL (
                    SELECT extraction_status FROM breach_extractions WHERE document_id = d.id
                    ORDER BY (extraction_status <> 'extract_failed') DESC, id DESC LIMIT 1
                ) e ON true
                WHERE n.source_id = s.id GROUP BY 1
            ) t
        ) stats ON true
        ORDER BY s.metadata->>'jurisdiction', s.id
    """).fetchall()
    return {"items": [row[0] for row in rows], "total": len(rows)}


# The authority facts already distinguish listed incident days and incident ranges.
# Project them here so previously collected reports need no migration or replay.
_BREACH_DATE_JOIN = """
    CROSS JOIN LATERAL (
        WITH incident_facts AS (
            SELECT f->>'field' AS field, f->'value' AS value
            FROM jsonb_array_elements(n.facts) f
        ), bounds AS (
            SELECT max(value #>> '{}') FILTER (WHERE field = 'incident_start_date') AS started,
                   max(value #>> '{}') FILTER (WHERE field = 'incident_end_date') AS ended
            FROM incident_facts
        ), spans AS (
            SELECT value #>> '{}' AS from_date, value #>> '{}' AS through_date
            FROM incident_facts
            WHERE field = 'incident_listed_date' AND jsonb_typeof(value) = 'string'
            UNION
            SELECT day, day
            FROM incident_facts f
            CROSS JOIN LATERAL jsonb_array_elements_text(CASE
                WHEN f.field = 'incident_listed_dates' AND jsonb_typeof(f.value) = 'array' THEN f.value
                ELSE '[]'::jsonb
            END) d(day)
            WHERE day IS NOT NULL
            UNION
            SELECT coalesce(started, ended), coalesce(ended, started)
            FROM bounds WHERE (started IS NOT NULL OR ended IS NOT NULL)
                              AND (started IS NULL OR ended IS NULL OR started <= ended)
            UNION
            SELECT started, started FROM bounds WHERE started > ended
            UNION
            SELECT ended, ended FROM bounds WHERE started > ended
        )
        SELECT coalesce(jsonb_agg(to_jsonb(spans) ORDER BY from_date, through_date), '[]'::jsonb) AS dates
        FROM spans
    ) breach
"""
_NOTICE_PROJECTION = "to_jsonb(n) || jsonb_build_object('breach_dates', breach.dates)"


def list_notices(conn, *, source='', q='', date_from='', date_to='', breach_from='', breach_to='',
                 extraction_status='', limit=25, offset=0):
    clauses = []
    params = []
    for value, clause in (
        (source, "n.source_id = %s"),
        (q, "strpos(lower(n.title), lower(%s)) > 0"),
        (date.fromisoformat(date_from) if date_from else None, "n.reported_date >= %s"),
        (date.fromisoformat(date_to) if date_to else None, "n.reported_date <= %s"),
        (extraction_status, "n.extraction_status = %s"),
    ):
        if value:
            clauses.append(clause)
            params.append(value)
    if breach_from or breach_to:
        overlap = []
        if breach_from:
            overlap.append("span.through_date >= %s")
            params.append(date.fromisoformat(breach_from).isoformat())
        if breach_to:
            overlap.append("span.from_date <= %s")
            params.append(date.fromisoformat(breach_to).isoformat())
        clauses.append("EXISTS (SELECT 1 FROM jsonb_to_recordset(breach.dates)"
                       " AS span(from_date text, through_date text) WHERE " + " AND ".join(overlap) + ")")
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    notices = " FROM breach_notices n"
    count_source = notices + (_BREACH_DATE_JOIN if breach_from or breach_to else "")
    total = conn.execute("SELECT count(*)" + count_source + where, params).fetchone()[0]
    rows = conn.execute(
        "SELECT " + _NOTICE_PROJECTION + notices + _BREACH_DATE_JOIN + where
        + " ORDER BY n.reported_date DESC NULLS LAST, n.id DESC LIMIT %s OFFSET %s",
        [*params, min(max(int(limit), 1), 100), max(int(offset), 0)],
    ).fetchall()
    return {"items": [row[0] for row in rows], "total": total}


_DOCUMENT_PROJECTION = """
    SELECT to_jsonb(d) || jsonb_build_object(
        'extraction_status', COALESCE(e.extraction_status, 'pending'),
        'extractor_version', e.extractor_version, 'page_count', e.page_count,
        'imported_at', c.finished_at, 'transport', c.summary->>'transport',
        'text_sha256', e.text_sha256,
        'ocr_needed', COALESCE(e.extraction_status IN ('partial_text', 'ocr_needed'), false),
        'text_preview', left((SELECT string_agg(p.value->>'text', E'\n' ORDER BY p.ordinality)
                              FROM jsonb_array_elements(e.pages) WITH ORDINALITY p), 1000)
    )
"""


def _documents(conn, key, value, *, include_pages=False):
    pages = " || jsonb_build_object('pages', COALESCE(e.pages, '[]'::jsonb))" if include_pages else ""
    return conn.execute(_DOCUMENT_PROJECTION + pages + """
        FROM breach_document_versions d JOIN breach_checks c ON c.id = d.check_id
        LEFT JOIN LATERAL (
            SELECT * FROM breach_extractions WHERE document_id = d.id
            ORDER BY (extraction_status <> 'extract_failed') DESC, id DESC LIMIT 1
        ) e ON true
        WHERE """ + key + " = %s ORDER BY d.id DESC LIMIT 25", (value,)).fetchall()


def get_notice(conn, notice_id):
    row = conn.execute(
        "SELECT " + _NOTICE_PROJECTION + " FROM breach_notices n" + _BREACH_DATE_JOIN + " WHERE n.id = %s",
        (notice_id,),
    ).fetchone()
    if row is None:
        return None
    observations = conn.execute("""
        SELECT to_jsonb(o) FROM breach_observations o
        WHERE notice_id = %s ORDER BY id DESC LIMIT 25
    """, (notice_id,)).fetchall()
    return {
        **row[0],
        "documents": [doc[0] for doc in _documents(conn, "d.notice_id", notice_id)],
        "observations": [observation[0] for observation in observations],
    }


def get_document(conn, document_id):
    rows = _documents(conn, "d.id", document_id, include_pages=True)
    return rows[0][0] if rows else None


def get_document_pdf(conn, document_id):
    """Read a verified retained PDF by version ID for an authenticated attachment."""
    if type(document_id) is not int or not 0 < document_id < 2**63:
        return None
    row = conn.execute("""
        SELECT o.content, o.content_sha256
        FROM breach_document_versions d JOIN breach_document_objects o USING (content_sha256)
        WHERE d.id = %s AND d.byte_count = octet_length(o.content)
            AND d.byte_count BETWEEN 1 AND 5242880
            AND d.media_type IN ('application/pdf', 'application/octet-stream')
    """, (document_id,)).fetchone()
    if row is None:
        return None
    from hashlib import sha256

    content = bytes(row[0])
    if not content.startswith(b"%PDF-") or sha256(content).hexdigest() != row[1]:
        raise ValueError("Stored breach document failed PDF integrity verification")
    return content
