"""Evidence-pinned editorial submissions for SemperVigil Research."""

from hashlib import sha256
from datetime import date, datetime, timezone
import json
import os
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, StringConstraints, field_validator, model_validator

from .research_arxiv import VERSION, verify_passages
from .research_arxiv_acquisition import OVERRIDE, effective_decision
from .research_arxiv_store import get_snapshot, latest_decision, latest_versions, list_snapshots
from .storage import _brief_day_from, get_setting, has_pending_queue_job, mark_build_dirty, set_setting


SOURCE_NAME = "SemperVigil Research"
SOURCE_ID = "sempervigil-research"
SCHEMA = """
CREATE TABLE IF NOT EXISTS research_editorial_drafts (
    digest TEXT PRIMARY KEY CHECK (digest ~ '^[a-f0-9]{64}$'),
    source_snapshot_sha256 TEXT NOT NULL REFERENCES research_arxiv_snapshots(digest),
    draft JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
)
"""

Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Passage = Annotated[str, StringConstraints(pattern=r"^p[0-9]{4,}$")]


class EvidencePoint(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    text: str = Field(min_length=1, max_length=1600)
    passage_ids: list[Passage] = Field(min_length=1, max_length=8)


class ExternalCitation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    title: str = Field(min_length=1, max_length=240)
    publisher: str = Field(min_length=1, max_length=120)
    url: HttpUrl
    published_on: date | None = None

    @field_validator("url")
    @classmethod
    def public_link(cls, value: HttpUrl) -> HttpUrl:
        if value.username is not None or value.password is not None:
            raise ValueError("Citation links must not contain credentials")
        return value


class CitedPoint(EvidencePoint):
    external_sources: list[ExternalCitation] = Field(default_factory=list, max_length=3)


class Distillation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    snapshot_sha256: Digest
    title: str = Field(min_length=1, max_length=180)
    findings: list[CitedPoint] = Field(min_length=1, max_length=10)
    applicability: list[CitedPoint] = Field(min_length=1, max_length=8)
    limitations: list[CitedPoint] = Field(min_length=1, max_length=8)


class Rejection(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    snapshot_sha256: Digest
    rationale: EvidencePoint


class DraftReview(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    draft_sha256: Digest
    snapshot_sha256: Digest
    publication_sha256: Digest
    verdict: Literal["pass", "hold"]
    reason: str = Field(min_length=1, max_length=1600)
    paper_evidence_verified: bool
    external_sources_verified: bool
    editorial_quality_verified: bool
    practical_applicability_verified: bool

    @model_validator(mode="after")
    def verify_pass(self):
        if self.verdict == "pass" and not all((
            self.paper_evidence_verified, self.external_sources_verified, self.editorial_quality_verified,
            self.practical_applicability_verified,
        )):
            raise ValueError("A passing review requires every editorial check")
        return self


def ready_papers(conn, *, after: str = "", limit: int = 20, ready_only: bool = True) -> dict:
    if not 1 <= limit <= 50 or (after and not VERSION.fullmatch(after)):
        raise ValueError("Invalid research page")
    rows = list_snapshots(conn)
    latest = latest_versions(rows)
    assessed = {row[0] for row in conn.execute(
        "SELECT DISTINCT source_snapshot_sha256 FROM research_editorial_drafts"
    ).fetchall()} if ready_only else set()
    ready = []
    for digest, record in sorted(rows, key=lambda item: item[1]["paper"]["version"]):
        version = record["paper"]["version"]
        if version <= after or version not in latest:
            continue
        decision = effective_decision(conn, record)
        if ready_only and (digest in assessed or record["status"] != "html_ready"
                           or (decision or {}).get("status") != "selected"):
            continue
        ready.append({"snapshot_sha256": digest, "version": version, "title": record["paper"]["title"],
                      "evidence_status": record["status"], "decision": decision})
        if len(ready) > limit:
            break
    return {"papers": ready[:limit], "next_after": ready[limit - 1]["version"] if len(ready) > limit else None}


def _ready_snapshot(conn, digest: str) -> dict:
    record = get_snapshot(conn, digest)
    rows = list_snapshots(conn)
    version = record["paper"]["version"]
    if version not in latest_versions(rows) or not any(key == digest for key, _ in rows):
        raise ValueError("Research snapshot has been superseded")
    decision = latest_decision(conn, version)
    if decision:
        record = {**record, "decision": decision}
    if (effective_decision(conn, record) or {}).get("status") != "selected":
        raise ValueError("Research snapshot is not selected")
    verify_passages(record)
    return record


def read_paper(conn, digest: str, *, offset: int = 0, limit: int = 8, char_offset: int = 0) -> dict:
    if offset < 0 or char_offset < 0 or not 1 <= limit <= 12 or (char_offset and limit != 1):
        raise ValueError("Invalid passage page")
    record = _ready_snapshot(conn, digest)
    page = record["passages"][offset:offset + limit]
    # A passage may contain a large table. Bound the transport while preserving its ID.
    bounded = [
        {**passage, "text": passage["text"][char_offset:char_offset + 3000],
         "offset": index, "next_char_offset": char_offset + 3000
         if len(passage["text"]) > char_offset + 3000 else None}
        for index, passage in enumerate(page, start=offset)
    ]
    return {"snapshot_sha256": digest, "paper": record["paper"], "passages": bounded,
            "source_format": record.get("source_format", "html"),
            "next_offset": offset + limit if offset + limit < len(record["passages"]) else None}


def save_distillation(conn, submission: Distillation, *, commit: bool = True) -> dict:
    record = _ready_snapshot(conn, submission.snapshot_sha256)
    valid = {passage["id"] for passage in record["passages"]}
    points = [*submission.findings, *submission.applicability, *submission.limitations]
    for point in points:
        if not set(point.passage_ids) <= valid:
            raise ValueError("Distillation cites an unknown passage")
    paper = record["paper"]
    draft = {
        **submission.model_dump(mode="json", exclude_defaults=True), "source": SOURCE_NAME,
        "references": [{"title": paper["title"], "authors": paper["authors"], "version": paper["version"],
                        "url": f'https://arxiv.org/abs/{paper["version"]}', "license": paper.get("license_url")}],
    }
    draft["references"].extend(
        {**citation.model_dump(mode="json", exclude_none=True), "supports": point.text}
        for point in points for citation in point.external_sources
    )
    body = json.dumps(draft, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = sha256(body.encode()).hexdigest()
    conn.execute("""
        INSERT INTO research_editorial_drafts (digest, source_snapshot_sha256, draft)
        VALUES (%s, %s, %s::jsonb) ON CONFLICT (digest) DO NOTHING
    """, (digest, submission.snapshot_sha256, body))
    if commit:
        conn.commit()
    return {"draft_sha256": digest, "snapshot_sha256": submission.snapshot_sha256, "status": "draft"}


def reject_paper(conn, submission: Rejection) -> dict:
    digest = submission.snapshot_sha256
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("research-editorial:" + digest,))
    record = get_snapshot(conn, digest)
    version = record["paper"]["version"]
    key = OVERRIDE + version
    value = {
        "status": "rejected", "editorial_reason": submission.rationale.text,
        "passage_ids": submission.rationale.passage_ids, "reviewed_digest": digest,
        "actor": "research-mcp",
    }
    existing = get_setting(conn, key, None)
    if existing and all(existing.get(field) == item for field, item in value.items()):
        conn.commit()
        return {"version": version, "snapshot_sha256": digest, "status": "rejected"}
    record = _ready_snapshot(conn, digest)
    valid = {passage["id"] for passage in record["passages"]}
    if not set(submission.rationale.passage_ids) <= valid:
        raise ValueError("Rejection cites an unknown passage")
    if conn.execute("SELECT 1 FROM articles WHERE source_id=%s AND stable_id=%s",
                    (SOURCE_ID, record["paper"]["paper_id"])).fetchone():
        raise ValueError("An editor already staged a report for this paper")
    value["recorded_at"] = datetime.now(timezone.utc).isoformat()
    set_setting(conn, key, value)
    return {"version": version, "snapshot_sha256": digest, "status": "rejected"}


def stage_report(conn, digest: str) -> dict:
    row = conn.execute("SELECT draft FROM research_editorial_drafts WHERE digest = %s", (digest,)).fetchone()
    if not row:
        raise ValueError("Research draft is unavailable")
    draft = row[0]
    snapshot = draft["snapshot_sha256"]
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("research-editorial:" + snapshot,))
    record = _ready_snapshot(conn, snapshot)
    paper = record["paper"]
    stable_id = paper["paper_id"]
    now = datetime.now(timezone.utc).isoformat()
    source_url = f'https://arxiv.org/abs/{paper["version"]}'
    summary = json.dumps(_draft_summary(draft), ensure_ascii=False)
    metadata = {
        "suppressed": True,
        "primary_research": {"source_snapshot_sha256": snapshot, "draft_sha256": digest,
                             "references": draft["references"], "state": "awaiting_illustration"},
    }
    conn.execute("""
        INSERT INTO sources (id, name, enabled, default_frequency_minutes, created_at, updated_at)
        VALUES (%s, %s, 0, 1440, %s, %s) ON CONFLICT (id) DO NOTHING
    """, (SOURCE_ID, SOURCE_NAME, now, now))
    conn.execute("""
        INSERT INTO articles (source_id, stable_id, original_url, normalized_url, title, ingested_at,
            brief_day, summary_llm, summary_generated_at, meta_json, created_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (source_id, stable_id) DO NOTHING
    """, (SOURCE_ID, stable_id, source_url, source_url, draft["title"], now, _brief_day_from(now),
          summary, now, json.dumps(metadata), now, now))
    saved = conn.execute("""
        SELECT id, meta_json::jsonb #>> '{primary_research,draft_sha256}',
                   meta_json::jsonb #>> '{primary_research,state}'
        FROM articles WHERE source_id=%s AND stable_id=%s
    """, (SOURCE_ID, stable_id)).fetchone()
    if not saved or saved[1] != digest:
        raise ValueError("An editorial report already exists for this paper")
    conn.commit()
    return {"article_id": saved[0], "status": saved[2]}


def _draft_summary(draft: dict) -> dict:
    findings = [point["text"] for point in draft["findings"]]
    narrative = list(findings)
    for heading, section in (("Applicability", "applicability"), ("Limitations", "limitations")):
        narrative.append(f"{heading}:")
        narrative.extend(point["text"] for point in draft[section])
    return {"summary": "\n\n".join(narrative), "bullets": findings}


def _publication_sha(title, summary, source_url, research: dict) -> str:
    material = [title, json.loads(summary), source_url, research["references"]]
    return sha256(json.dumps(material, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def _review_material(conn, digest: str, *, lock: bool = False) -> tuple[dict, dict]:
    query = """
        SELECT a.id, a.title, a.summary_llm, a.original_url, a.meta_json, d.draft, d.source_snapshot_sha256
        FROM research_editorial_drafts d JOIN articles a ON a.source_id=%s
         AND a.meta_json::jsonb #>> '{primary_research,draft_sha256}'=d.digest
        WHERE d.digest=%s
    """
    row = conn.execute(query + (" FOR UPDATE OF a" if lock else ""), (SOURCE_ID, digest)).fetchone()
    if not row:
        raise ValueError("Staged research draft is unavailable")
    article_id, title, summary, source_url, metadata, draft, snapshot = row
    meta = json.loads(metadata)
    research = meta["primary_research"]
    body = json.dumps(draft, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    if (sha256(body.encode()).hexdigest() != digest
            or snapshot != research["source_snapshot_sha256"]
            or draft["snapshot_sha256"] != snapshot
            or title != draft["title"] or research["references"] != draft["references"]
            or json.loads(summary) != _draft_summary(draft)
            or source_url != draft["references"][0]["url"]):
        raise ValueError("Staged report does not match the saved research draft")
    proof = {"article_id": article_id, "draft_sha256": digest, "snapshot_sha256": snapshot,
             "publication_sha256": _publication_sha(title, summary, source_url, research), "draft": draft}
    return proof, meta


def read_review_draft(conn, digest: str) -> dict:
    proof, meta = _review_material(conn, digest)
    return {**proof, "review": meta["primary_research"].get("independent_review")}


def pending_review_drafts(conn, limit: int) -> dict:
    rows = conn.execute("""
        SELECT a.id, d.digest, d.source_snapshot_sha256
        FROM articles a
        CROSS JOIN LATERAL (SELECT CASE WHEN pg_input_is_valid(a.meta_json, 'jsonb')
                                         THEN a.meta_json::jsonb END AS metadata) m
        JOIN research_editorial_drafts d ON m.metadata #>> '{primary_research,draft_sha256}'=d.digest
        WHERE a.source_id=%s AND a.published_at IS NULL
          AND m.metadata #> '{suppressed}' = 'true'::jsonb
          AND m.metadata #>> '{primary_research,state}' = 'awaiting_illustration'
          AND m.metadata #> '{primary_research,independent_review}' IS NULL
        ORDER BY d.created_at, a.id LIMIT %s
    """, (SOURCE_ID, limit)).fetchall()
    return {"drafts": [{"article_id": article_id, "draft_sha256": draft, "snapshot_sha256": snapshot}
                       for article_id, draft, snapshot in rows]}


def save_review(conn, submission: DraftReview) -> dict:
    proof, meta = _review_material(conn, submission.draft_sha256, lock=True)
    research = meta["primary_research"]
    record = submission.model_dump()
    existing = research.get("independent_review")
    if existing:
        if all(existing.get(key) == value for key, value in record.items()):
            conn.commit()
            return existing
        raise ValueError("A review already exists for this draft")
    if (not meta.get("suppressed") or research["state"] != "awaiting_illustration"
            or any(record[key] != proof[key] for key in ("snapshot_sha256", "publication_sha256"))):
        raise ValueError("Review no longer matches the staged draft")
    _ready_snapshot(conn, submission.snapshot_sha256)
    record.update(reviewer="research-reviewer", reviewed_at=datetime.now(timezone.utc).isoformat())
    research["independent_review"] = record
    conn.execute("UPDATE articles SET meta_json=%s WHERE id=%s", (json.dumps(meta), proof["article_id"]))
    conn.commit()
    return record


def release_report(conn, article_id: int, *, automatic_at: datetime | None = None) -> dict:
    row = conn.execute("""
        SELECT meta_json FROM articles WHERE id=%s AND source_id=%s FOR UPDATE
    """, (article_id, SOURCE_ID)).fetchone()
    if not row:
        raise ValueError("Research report is unavailable")
    meta = json.loads(row[0])
    research = meta["primary_research"]
    automatic = automatic_at is not None
    if automatic and research["state"] != "awaiting_illustration":
        raise ValueError("Research report is no longer pending")
    if research["state"] != "approved_for_publication":
        if automatic:
            review = research.get("independent_review")
            if (not review or review["verdict"] != "pass" or not meta.get("suppressed")
                    or review.get("practical_applicability_verified") is not True):
                raise ValueError("A current independent passing review is required")
            proof, _ = _review_material(conn, research["draft_sha256"])
            if (proof["article_id"] != article_id or review["reviewer"] != "research-reviewer"
                    or any(review[key] != proof[key] for key in ("draft_sha256", "snapshot_sha256", "publication_sha256"))):
                raise ValueError("A current independent passing review is required")
        _ready_snapshot(conn, research["source_snapshot_sha256"])
        if not image_ready(conn, article_id):
            raise ValueError("A featured illustration must be ready before release")
        now = (automatic_at or datetime.now(timezone.utc)).isoformat()
        research["state"] = "approved_for_publication"
        if automatic:
            research["auto_published_at"] = now
        meta.pop("suppressed", None)
        conn.execute("""
            UPDATE articles SET meta_json=%s, published_at=%s, published_at_source=%s,
                                brief_day=%s, updated_at=%s WHERE id=%s
        """, (json.dumps(meta), now, SOURCE_NAME, _brief_day_from(now), now, article_id))
    mark_build_dirty(conn, reason="research_report_approved")
    return {"article_id": article_id, "status": research["state"]}


def auto_publish_ready(conn, now: datetime) -> dict | None:
    if os.getenv("SV_RESEARCH_AUTO_PUBLISH_ENABLED") != "1" or os.getenv("SV_RESEARCH_EDITORIAL_ENABLED") != "1":
        return None
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("research.auto_publish",))
    now = now.astimezone(timezone.utc)
    if has_pending_queue_job(conn, "build"):
        conn.commit()
        return None
    rows = conn.execute("""
        SELECT a.id FROM articles a JOIN article_illustration_assignments x ON x.article_id=a.id
        WHERE a.source_id=%s AND x.published_at IS NOT NULL AND x.retired_at IS NULL
        AND a.meta_json::jsonb #>> '{primary_research,state}' = 'awaiting_illustration'
        AND a.meta_json::jsonb #>> '{primary_research,independent_review,verdict}' = 'pass'
        AND a.meta_json::jsonb #> '{primary_research,independent_review,practical_applicability_verified}' = 'true'::jsonb
        ORDER BY a.id
    """, (SOURCE_ID,)).fetchall()
    for (article_id,) in rows:
        conn.execute("SAVEPOINT research_candidate")
        try:
            return release_report(conn, article_id, automatic_at=now)
        except ValueError:
            conn.execute("ROLLBACK TO SAVEPOINT research_candidate")
            conn.execute("RELEASE SAVEPOINT research_candidate")
    conn.commit()
    return None


def image_ready(conn, article_id: int) -> bool:
    return bool(conn.execute("""
        SELECT 1 FROM article_illustration_assignments
        WHERE article_id=%s AND published_at IS NOT NULL AND retired_at IS NULL
    """, (article_id,)).fetchone())


def pending_illustration_rows(conn) -> list[dict]:
    rows = conn.execute("""
        SELECT id, title, summary_llm::jsonb ->> 'summary'
        FROM articles WHERE source_id=%s
          AND meta_json::jsonb #>> '{primary_research,state}' = 'awaiting_illustration'
          AND NOT EXISTS (SELECT 1 FROM article_illustration_assignments
              WHERE article_id=articles.id AND published_at IS NOT NULL AND retired_at IS NULL)
        ORDER BY id LIMIT 20
    """, (SOURCE_ID,)).fetchall()
    return [{"kind": "article", "id": row[0], "title": row[1], "summary": row[2]} for row in rows]
