"""Private persisted content projections. Mount only with an admin dependency."""

from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Annotated, Generic, Literal, TypeVar
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from psycopg.errors import UndefinedTable
from psycopg.rows import dict_row
from pydantic import BaseModel

from .article_publication import (
    article_edition_day,
    article_publication_reason,
    publication_policy_applies,
    publication_policy_start_day,
)
from .event_curation_status import read as read_event_curation
from .services.article_metadata_publication_read import publication_key, published_tags
from .storage import _event_summary_payload, get_setting


class State(str, Enum):
    available = "available"
    partial = "partial"
    checked_none = "checked_none"
    missing = "missing"
    error = "error"


class ComponentStatus(BaseModel):
    state: State
    has_result: bool
    recorded_at: str | None
    model: str | None
    error_kind: str | None


class ArticleActivity(BaseModel):
    state: Literal["queued", "running", "lease_expired", "failed"]
    recorded_at: str | None
    error_kind: str | None


class ArticleComponentStatus(ComponentStatus):
    activity: ArticleActivity | None = None
    applicability: Literal["requires_fetched_text"] | None = None
    freshness: Literal["fetch_marked_stale"] | None = None


class ArticleComponents(BaseModel):
    summary: ArticleComponentStatus
    fetch: ArticleComponentStatus
    products: ArticleComponentStatus
    actors: ArticleComponentStatus


class CVEComponents(BaseModel):
    description: ComponentStatus
    epss: ComponentStatus
    kev: ComponentStatus
    products: ComponentStatus
    actors: ComponentStatus


class EventComponents(BaseModel):
    summary: ComponentStatus
    articles: ComponentStatus


class ArticleRow(BaseModel):
    id: int
    title: str
    original_url: str
    source_id: str
    published_at: str | None
    ingested_at: str
    components: ArticleComponents


class ArticleClassification(BaseModel):
    kinds: list[str]
    incidents: list[str]
    jurisdictions: list[str]
    cves: list[str]
    organizations: list[str]
    products: list[str]


class ArticleDetail(ArticleRow):
    summary: str | None
    summary_bullets: list[str]
    tags: list[str]
    verified_public_tags: list[str] | None
    verified_classification: ArticleClassification | None
    suppressed: bool
    has_fetched_text: bool
    publication_reason: str | None


class CVERow(BaseModel):
    cve_id: str
    published_at: str | None
    updated_at: str
    preferred_base_severity: str | None
    preferred_base_score: float | None
    epss_score: float | None
    kev_cve_id: str | None
    components: CVEComponents


class CVEDetail(CVERow):
    description: str | None


class EventRow(BaseModel):
    id: str
    title: str
    kind: str
    severity: str | None
    last_seen_at: str
    lifecycle: str
    visibility: str
    publish_state: str
    components: EventComponents


class CurationSource(BaseModel):
    article_id: int
    title: str
    url: str | None
    source_id: str
    evidence_revision_id: str | None
    evidence_status: str | None
    candidate_id: str | None
    candidate_status: str | None
    ledger_revision_id: str | None
    ledger_status: str | None
    next_step: str


class CurationRevision(BaseModel):
    revision_id: str
    status: str
    created_at: str


class CurationComposition(BaseModel):
    composition_id: str
    status: str
    created_at: str


class CurationResearch(BaseModel):
    job_id: str
    status: str
    requested_at: str
    finished_at: str | None


class EventCuration(BaseModel):
    event_id: str
    managed: bool
    ledger_id: str | None = None
    public_revision_id: str | None = None
    public_updated_at: str | None = None
    next_step: str | None = None
    latest_research: CurationResearch | None = None
    latest_ledger: CurationRevision | None = None
    latest_composition: CurationComposition | None = None
    sources: list[CurationSource]
    pending_counts: dict[str, int] | None = None
    sources_truncated: bool | None = None


class EventDetail(EventRow):
    summary: str | None


Row = TypeVar("Row", bound=BaseModel)
ComponentName = TypeVar("ComponentName", bound=str)


class Page(BaseModel, Generic[Row, ComponentName]):
    items: list[Row]
    total: int
    page: int
    page_size: int
    counts: dict[ComponentName, dict[State, int]]


ArticleComponent = Literal["summary", "fetch", "products", "actors"]
CVEComponent = Literal["description", "epss", "kev", "products", "actors"]
EventComponent = Literal["summary", "articles"]
EventID = Annotated[str, Path(min_length=1, max_length=160, pattern=r"^[^\x00]+$")]
Search = Annotated[str | None, Query(min_length=1, max_length=160, pattern=r"^[^\x00]+$")]
Facet = Annotated[str | None, Query(min_length=1, max_length=100, pattern=r"^[^\x00]+$")]
PageNumber = Annotated[int, Query(ge=1, le=2**31 - 1)]
PageSize = Annotated[int, Query(ge=1, le=100)]


def _present(field: str) -> str:
    return f"COALESCE({field} ~ '[^[:space:]]', FALSE)"


@dataclass(frozen=True)
class _Component:
    has_result: str
    recorded_at: str = "NULL"
    model: str = "NULL"
    error: str = "NULL"
    partial: str = "FALSE"
    checked: str = "FALSE"

    @property
    def state(self) -> str:
        return f"""CASE
            WHEN {_present(self.error)} THEN 'error'
            WHEN {self.partial} THEN 'partial'
            WHEN {self.has_result} THEN 'available'
            WHEN {self.checked} THEN 'checked_none'
            ELSE 'missing'
        END"""

    def metadata(self, name: str) -> str:
        # Failure strings may embed URLs, response text or credentials.
        return f"""jsonb_build_object(
            'state', {name}_state, 'has_result', {self.has_result},
            'recorded_at', {self.recorded_at}, 'model', {self.model},
            'error_kind', {_error_kind(self.error)}
        )"""


def _error_kind(error: str) -> str:
    return f"""CASE
        WHEN {error} ~ '^http_[1-5][0-9][0-9]$' THEN {error}
        WHEN {error} IN ('max_retries_exceeded', 'stale_older_than_week',
                         'llm_enrichment_invalid_json', 'missing_content') THEN {error}
        WHEN {error} ~ '^content_guard:' THEN 'content_guard'
        WHEN {error} ~ '^fetch_failed:' THEN 'fetch_failed'
        WHEN {_present(error)} THEN 'other'
    END"""


def _links(table: str, column: str, reference: str, checked_at: str = "NULL") -> _Component:
    return _Component(
        f"EXISTS (SELECT 1 FROM {table} AS link WHERE link.{column} = {reference})",
        recorded_at=checked_at,
        checked=_present(checked_at),
    )


@dataclass(frozen=True)
class _Projection:
    table: str
    key: str
    sort: str
    columns: str
    search: str
    components: dict[str, _Component]
    detail: str
    facets: dict[str, str] = field(default_factory=dict)

    @property
    def from_sql(self) -> str:
        states = ", ".join(f"{spec.state} AS {name}_state"
                           for name, spec in self.components.items())
        return f"FROM {self.table} AS t CROSS JOIN LATERAL (SELECT {states}) AS status"

    @property
    def row_sql(self) -> str:
        pairs = ", ".join(f"'{name}', {spec.metadata(name)}"
                          for name, spec in self.components.items())
        return f"{self.columns}, jsonb_build_object({pairs}) AS components"


_FETCH_RESULT = (
    f"(t.has_full_content = 1 OR {_present('t.content_text')} "
    f"OR {_present('t.extracted_text_path')})"
)
_ARTICLE_SUPPRESSED = """(CASE WHEN pg_input_is_valid(t.meta_json, 'jsonb')
    THEN t.meta_json::jsonb -> 'suppressed' ELSE NULL END) IS NOT DISTINCT FROM 'true'::jsonb"""
_SUMMARY_ACTIONABLE = f"""(NOT ({_ARTICLE_SUPPRESSED})) AND (
        (t.has_full_content = 1 AND {_present('t.content_text')})
        OR t.ingested_at >= %s
    )"""


def source_acquisition_activity(conn, source_ids: list[str], now: datetime) -> dict[str, tuple[int, float]]:
    """Today and trailing seven complete days, by local acquisition timestamp."""
    if not source_ids:
        return {}
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    midnight = now.astimezone(ZoneInfo("America/New_York")).replace(
        hour=0, minute=0, second=0, microsecond=0,
    )
    start = midnight - timedelta(days=7)
    tomorrow = midnight + timedelta(days=1)
    rows = conn.execute(
        """SELECT a.source_id,
                  COUNT(*) FILTER (WHERE stamp >= %s AND stamp < %s),
                  COUNT(*) FILTER (WHERE stamp >= %s AND stamp < %s)
           FROM articles a
           CROSS JOIN LATERAL (
               SELECT CASE WHEN pg_input_is_valid(a.ingested_at, 'timestamptz')
                           THEN a.ingested_at::timestamptz END AS stamp
           ) AS acquisition
           WHERE a.source_id = ANY(%s)
           GROUP BY a.source_id""",
        (midnight, tomorrow, start, midnight, source_ids),
    ).fetchall()
    return {source_id: (today, prior_week / 7) for source_id, today, prior_week in rows}


def _summary_cutoff() -> str:
    now = datetime.now(timezone.utc)
    return (now - timedelta(days=7)).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()


_ARTICLES = _Projection(
    table="articles",
    key="id",
    sort="COALESCE(t.published_at, t.ingested_at)",
    columns="""t.id, t.title, t.original_url, t.source_id, t.published_at, t.ingested_at,
               COALESCE(t.content_text, '') <> '' AS has_fetched_text""",
    search="t.title",
    components={
        "summary": _Component(_present("t.summary_llm"), "t.summary_generated_at",
                              "t.summary_model", "t.summary_error"),
        "fetch": _Component(_FETCH_RESULT, "t.content_fetched_at", error="t.content_error",
                            partial=f"(t.has_full_content <> 1 AND {_FETCH_RESULT})",
                            checked=_present("t.content_fetched_at")),
        "products": _links("article_products", "article_id", "t.id",
                           "t.article_products_checked_at"),
        "actors": _links("article_threat_actors", "article_id", "t.id",
                         "t.article_threat_actors_checked_at"),
    },
    detail=f"""left(t.summary_llm, 65536) AS summary_output, ({_ARTICLE_SUPPRESSED}) AS suppressed,
               t.brief_day AS publication_day, t.meta_json AS publication_meta""",
    facets={"source_id": "t.source_id"},
)

def _attach_article_status(conn, rows: list[dict]) -> None:
    if not rows:
        return
    by_id = {str(row["id"]): row["components"] for row in rows}
    for row in rows:
        components = row["components"]
        if not row.pop("has_fetched_text"):
            for name in ("products", "actors"):
                if components[name]["state"] == State.missing:
                    components[name]["applicability"] = "requires_fetched_text"
        if components["fetch"]["error_kind"] == "stale_older_than_week":
            components["fetch"]["freshness"] = "fetch_marked_stale"

    # Only jobs for the returned articles contribute. Successful and canceled jobs can
    # supersede old failures. Prefer active work when multiple jobs coexist.
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            f"""WITH stages(job_type, component) AS (VALUES
                    ('fetch_article_content', 'fetch'),
                    ('summarize_article_llm', 'summary'),
                    ('article_enrich_products', 'products'),
                    ('article_enrich_threat_actors', 'actors')
                ), candidates AS (
                    SELECT j.id, component, j.status, j.requested_at, j.started_at,
                           j.finished_at, j.error,
                           CASE WHEN pg_input_is_valid(j.payload_json, 'jsonb')
                                THEN j.payload_json::jsonb ->> 'article_id' END AS article_id,
                           CASE WHEN j.status = 'running'
                                  AND pg_input_is_valid(j.lease_expires_at, 'timestamp with time zone')
                                THEN j.lease_expires_at::timestamptz <= CURRENT_TIMESTAMP
                                ELSE FALSE END AS expired
                    FROM jobs j JOIN stages USING (job_type)
                    WHERE j.status IN ('queued', 'running', 'failed', 'succeeded', 'canceled')
                ), latest AS (
                    SELECT DISTINCT ON (article_id, component) *
                    FROM candidates
                    WHERE article_id = ANY(%s)
                    ORDER BY article_id, component,
                             CASE WHEN status = 'running' AND NOT expired THEN 0
                                  WHEN status = 'queued' THEN 1
                                  WHEN status = 'running' THEN 2 ELSE 3 END,
                             requested_at DESC, id DESC
                )
                SELECT article_id, component,
                       CASE WHEN expired THEN 'lease_expired' ELSE status END AS state,
                       CASE WHEN pg_input_is_valid(activity_at, 'timestamp with time zone')
                            THEN activity_at END AS recorded_at,
                       CASE WHEN status = 'failed' THEN {_error_kind('error')} END AS error_kind
                FROM latest CROSS JOIN LATERAL (
                    SELECT CASE status WHEN 'running' THEN COALESCE(started_at, requested_at)
                                       WHEN 'failed' THEN COALESCE(finished_at, requested_at)
                                       ELSE requested_at END AS activity_at
                ) AS timing
                WHERE status IN ('queued', 'running', 'failed')""",
            (list(by_id),),
        )
        for job in cursor:
            article_id = job.pop("article_id")
            component = job.pop("component")
            by_id[article_id][component]["activity"] = job


_CVES = _Projection(
    table="cves",
    key="cve_id",
    sort="COALESCE(t.published_at, t.updated_at)",
    columns="""t.cve_id, t.published_at, t.updated_at, t.preferred_base_severity,
               t.preferred_base_score, t.epss_score, t.kev_cve_id""",
    search="t.cve_id",
    components={
        "description": _Component(_present("t.description_text")),
        "epss": _Component("t.epss_score IS NOT NULL", "t.epss_checked_at",
                           checked=_present("t.epss_checked_at")),
        "kev": _Component(_present("t.kev_cve_id"), "t.kev_checked_at",
                          checked=_present("t.kev_checked_at")),
        "products": _links("cve_products", "cve_id", "t.cve_id", "t.cve_products_checked_at"),
        "actors": _links("cve_threat_actors", "cve_id", "t.cve_id", "t.cve_threat_actors_checked_at"),
    },
    detail="left(t.description_text, 12000) AS description",
    facets={"severity": "upper(t.preferred_base_severity)"},
)

_EVENTS = _Projection(
    table="events",
    key="id",
    sort="t.last_seen_at",
    columns="""t.id, t.title, t.kind, t.severity, t.last_seen_at, t.lifecycle,
               t.visibility, t.publish_state""",
    search="t.title",
    components={
        "summary": _Component(_present("t.summary"), "t.summary_updated_at"),
        "articles": _links("event_articles", "event_id", "t.id"),
    },
    detail="left(t.summary, 12000) AS summary",
    facets={"kind": "t.kind", "lifecycle": "t.lifecycle", "visibility": "t.visibility"},
)


@contextmanager
def _snapshot(connect: Callable) -> Iterator:
    with closing(connect()) as conn:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '5s'")
            yield conn


def _literal_substring(value: str) -> str:
    return "%" + value.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"


def _page(connect, projection, query, component, state, page, page_size, *,
          summary_scope=None, tag=None, visibility_filter=None, product=None, vendor=None,
          kev=None, **facets):
    if (component is None) != (state is None):
        raise HTTPException(422, "component_and_state_required_together")
    clauses = []
    params = []
    if query is not None:
        # Treat percent and underscore literally.
        clauses.append(f"{projection.search} ILIKE %s ESCAPE '!'")
        params.append(_literal_substring(query))
    if component is not None:
        clauses.append(f"{component}_state = %s")
        params.append(state.value)
    for name, value in facets.items():
        if value is not None:
            clauses.append(f"{projection.facets[name]} = %s")
            params.append(value)
    if tag is not None:
        clauses.append("EXISTS (SELECT 1 FROM article_tags a WHERE a.article_id=t.id AND lower(a.tag)=lower(%s))")
        params.append(tag)
    if visibility_filter is not None:
        clauses.append(f"({_ARTICLE_SUPPRESSED}) IS {'TRUE' if visibility_filter == 'suppressed' else 'FALSE'}")
    if product is not None or vendor is not None:
        conditions = ["cp.cve_id=t.cve_id"]
        if product is not None:
            conditions.append("p.display_name ILIKE %s ESCAPE '!'")
            params.append(_literal_substring(product))
        if vendor is not None:
            conditions.append("v.display_name ILIKE %s ESCAPE '!'")
            params.append(_literal_substring(vendor))
        clauses.append("""EXISTS (SELECT 1 FROM cve_products cp
                                  JOIN products p ON p.id=cp.product_id
                                  JOIN vendors v ON v.id=p.vendor_id
                                  WHERE """ + " AND ".join(conditions) + ")")
    if kev == "listed":
        clauses.append(_present("t.kev_cve_id"))
    elif kev == "not_listed":
        clauses.append(f"NOT {_present('t.kev_cve_id')} AND {_present('t.kev_checked_at')}")
    elif kev == "unchecked":
        clauses.append(f"NOT {_present('t.kev_cve_id')} AND NOT {_present('t.kev_checked_at')}")
    if summary_scope is not None:
        clauses.append(f"NOT {_present('t.summary_llm')}")
        if summary_scope != "all":
            clauses.append(f"({_SUMMARY_ACTIONABLE}) IS {'TRUE' if summary_scope == 'actionable' else 'NOT TRUE'}")
            params.append(_summary_cutoff())
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    source = projection.from_sql + where
    columns = ", ".join(f"{name}_state" for name in projection.components)
    counts = {name: dict.fromkeys(State, 0) for name in projection.components}
    total = 0
    with _snapshot(connect) as conn, conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(f"SELECT {columns}, count(*) AS n {source} GROUP BY {columns}", params)
        for bucket in cursor:
            total += bucket["n"]
            for name in counts:
                counts[name][State(bucket[f"{name}_state"])] += bucket["n"]
        cursor.execute(
            f"""SELECT {projection.row_sql} {source}
                ORDER BY {projection.sort} DESC NULLS LAST, t.{projection.key} DESC
                LIMIT %s OFFSET %s""",
            (*params, page_size, (page - 1) * page_size),
        )
        items = cursor.fetchall()
        if projection is _ARTICLES:
            _attach_article_status(conn, items)
    return {"items": items, "total": total, "page": page, "page_size": page_size, "counts": counts}


def _detail(conn, projection: _Projection, key: int | str) -> dict:
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            f"""SELECT {projection.row_sql}, {projection.detail} {projection.from_sql}
                WHERE t.{projection.key} = %s""",
            (key,),
        )
        row = cursor.fetchone()
    if row is None:
        raise HTTPException(404, "content_not_found")
    return row


def _attach_publication_reason(conn, row: dict) -> None:
    evidence = {
        name: row[name] for name in ("source_id", "title", "original_url", "published_at", "ingested_at")
    }
    evidence["brief_day"] = row.pop("publication_day")
    evidence["meta_json"] = row.pop("publication_meta")
    applies = publication_policy_applies(
        article_edition_day(evidence), start_day=publication_policy_start_day(),
    )
    reason = article_publication_reason(evidence, enforce_source_policy=False, require_summary=False)
    if applies and not reason:
        with conn.cursor(row_factory=dict_row) as cursor:
            # Only the protected detail view for an in-policy edition needs the source evidence.
            cursor.execute("""
                SELECT content_text, extracted_text_path, content_fetched_at, content_error, summary_llm
                FROM articles WHERE id = %s
            """, (row["id"],))
            evidence.update(cursor.fetchone() or {})
        reason = article_publication_reason(evidence)
    row["publication_reason"] = reason


def _classification(record: object) -> dict[str, list[str]] | None:
    metadata = record.get("metadata") if isinstance(record, dict) else None
    if not isinstance(metadata, dict):
        return None

    def values(group, *fields, optional=None):
        rows = metadata.get(group)
        if not isinstance(rows, list):
            return []
        def text(row):
            parts = [row[field] for field in fields]
            extra = row.get(optional) if optional else None
            if isinstance(extra, str) and 0 < len(extra) <= 160:
                parts.append(extra)
            return " · ".join(parts)
        return list(dict.fromkeys(
            text(row)
            for row in rows[:20]
            if isinstance(row, dict)
            and all(isinstance(row.get(field), str) and 0 < len(row[field]) <= 160 for field in fields)
        ))

    return {
        "kinds": values("kinds", "type"),
        "incidents": values("incidents", "type", "status"),
        "jurisdictions": values("jurisdictions", "code", "role"),
        "cves": values("cves", "id"),
        "organizations": values("organizations", "name", "role"),
        "products": values("products", "name", "role", optional="vendor_name"),
    }


def router(authorize: Callable, connect: Callable, *, prefix: str = "/api/v1/admin/content") -> APIRouter:
    """Inject an admin dependency that raises on denial and a fresh, idle PG connection."""

    def private_response(response: Response) -> None:
        response.headers["Cache-Control"] = "no-store"

    api = APIRouter(prefix=prefix,
                    dependencies=[Depends(authorize), Depends(private_response)])

    @api.get("/articles", response_model=Page[ArticleRow, ArticleComponent])
    def articles(query: Search = None, source_id: Facet = None, tag: Facet = None,
                 visibility_filter: Literal["active", "suppressed"] | None = None,
                 summary_scope: Literal["actionable", "historical", "all"] | None = None,
                 component: ArticleComponent | None = None, state: State | None = None,
                 page: PageNumber = 1, page_size: PageSize = 25):
        return _page(connect, _ARTICLES, query, component, state, page, page_size,
                     source_id=source_id, summary_scope=summary_scope, tag=tag,
                     visibility_filter=visibility_filter)

    @api.get("/articles/summary-coverage")
    def article_summary_coverage() -> dict[str, int]:
        with _snapshot(connect) as conn:
            actionable, total = conn.execute(
                f"""SELECT COUNT(*) FILTER (WHERE {_SUMMARY_ACTIONABLE}), COUNT(*)
                    FROM articles AS t WHERE NOT {_present('t.summary_llm')}""",
                (_summary_cutoff(),),
            ).fetchone()
        return {"actionable": actionable, "historical": total - actionable, "all": total}

    @api.get("/articles/{article_id}", response_model=ArticleDetail)
    def article(article_id: Annotated[int, Path(ge=1, le=2**63 - 1)]):
        with _snapshot(connect) as conn:
            row = _detail(conn, _ARTICLES, article_id)
            has_fetched_text = row["has_fetched_text"]
            _attach_article_status(conn, [row])
            row["has_fetched_text"] = has_fetched_text
            _attach_publication_reason(conn, row)
            row["tags"] = [tag for (tag,) in conn.execute(
                "SELECT tag FROM article_tags WHERE article_id = %s ORDER BY tag", (article_id,),
            ).fetchall() if tag]
            verified = published_tags(conn, article_id)
            row["verified_public_tags"] = sorted(verified) if verified is not None else None
            # Same repeatable-read snapshot as the validated publication tags.
            row["verified_classification"] = (
                _classification(get_setting(conn, publication_key(article_id), None))
                if verified is not None else None
            )
        summary, bullets = _event_summary_payload(row.pop("summary_output"))
        return {**row, "summary": summary[:12000] or None,
                "summary_bullets": [bullet[:2000] for bullet in bullets[:20]]}

    @api.get("/cves", response_model=Page[CVERow, CVEComponent])
    def cves(query: Search = None, severity: Facet = None, product: Facet = None,
             vendor: Facet = None, kev: Literal["listed", "not_listed", "unchecked"] | None = None,
             component: CVEComponent | None = None, state: State | None = None,
             page: PageNumber = 1, page_size: PageSize = 25):
        return _page(connect, _CVES, query, component, state, page, page_size,
                     severity=severity.upper() if severity is not None else None,
                     product=product, vendor=vendor, kev=kev)

    @api.get("/cves/{cve_id}", response_model=CVEDetail)
    def cve(cve_id: Annotated[str, Path(pattern=r"(?i)^CVE-[0-9]{4}-[0-9]{4,}$", max_length=40)]):
        with _snapshot(connect) as conn:
            return _detail(conn, _CVES, cve_id.upper())

    @api.get("/events", response_model=Page[EventRow, EventComponent])
    def events(query: Search = None, kind: Facet = None, lifecycle: Facet = None,
               visibility: Facet = None, component: EventComponent | None = None,
               state: State | None = None, page: PageNumber = 1, page_size: PageSize = 50):
        return _page(connect, _EVENTS, query, component, state, page, page_size,
                     kind=kind, lifecycle=lifecycle, visibility=visibility)

    @api.get("/events/{event_id}", response_model=EventDetail)
    def event(event_id: EventID):
        with _snapshot(connect) as conn:
            return _detail(conn, _EVENTS, event_id)

    @api.get("/events/{event_id}/curation", response_model=EventCuration)
    def event_curation(event_id: EventID):
        try:
            with _snapshot(connect) as conn:
                return read_event_curation(conn, event_id)
        except ValueError as exc:
            if str(exc) != "event_not_found":
                raise
            raise HTTPException(404, "content_not_found") from None
        except UndefinedTable:
            raise HTTPException(503, "event_curation_storage_unavailable") from None

    return api
